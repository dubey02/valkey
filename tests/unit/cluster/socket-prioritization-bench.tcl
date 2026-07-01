# Cluster socket prioritization benchmark (with and without TLS)
proc noop_replica_allocator {masters replicas} {}

start_cluster 3 6 {tags {socket-prioritization external:skip cluster}} {
    set val [string repeat "x" 1024]
    set pipeline ""
    for {set p 0} {$p < 100} {incr p} {
        append pipeline "*3\r\n\$3\r\nSET\r\n\$7\r\npipekey\r\n\$1024\r\n$val\r\n"
    }
    for {set p 0} {$p < 100} {incr p} {
        append pipeline "*2\r\n\$3\r\nGET\r\n\$7\r\npipekey\r\n"
    }

    test "Configure cluster quota across 9 nodes" {
        for {set i 0} {$i < 9} {incr i} {
            R $i config set event-loop-normal-events-quota-us 500
        }
    }

    test "Benchmark cluster dynamic replica attach under pipeline load" {
        set load_clients {}
        foreach idx {0 1 2} {
            for {set c 0} {$c < 5} {incr c} {
                lappend load_clients [valkey 127.0.0.1 [srv [expr -1*$idx] port] 0 $::tls]
            }
        }

        set t0 [clock milliseconds]
        R 3 CLUSTER REPLICATE [R 0 CLUSTER MYID]
        R 4 CLUSTER REPLICATE [R 0 CLUSTER MYID]
        R 5 CLUSTER REPLICATE [R 1 CLUSTER MYID]
        R 6 CLUSTER REPLICATE [R 1 CLUSTER MYID]
        R 7 CLUSTER REPLICATE [R 2 CLUSTER MYID]
        R 8 CLUSTER REPLICATE [R 2 CLUSTER MYID]

        set total_ops 0
        while 1 {
            foreach cl $load_clients {
                catch {
                    $cl write $pipeline
                    $cl flush
                    incr total_ops 200
                    for {set r 0} {$r < 200} {incr r} { $cl read }
                }
            }
            if {[status [Rn 0] connected_slaves] == 2 && [status [Rn 1] connected_slaves] == 2 && [status [Rn 2] connected_slaves] == 2} {
                set attach_ms [expr {[clock milliseconds] - $t0}]
                break
            }
            after 10
        }
        puts "CLUSTER BENCH | 6 Replicas Attached in ${attach_ms}ms | Pipeline Ops: ${total_ops}"
        foreach cl $load_clients { catch {$cl close} }
    }

    test "Benchmark cluster failover under pipeline load" {
        set load_clients {}
        for {set c 0} {$c < 5} {incr c} {
            lappend load_clients [valkey 127.0.0.1 [srv 0 port] 0 $::tls]
        }

        set t0 [clock milliseconds]
        R 3 CLUSTER FAILOVER

        set total_ops 0
        while 1 {
            foreach cl $load_clients {
                catch {
                    $cl write $pipeline
                    $cl flush
                    incr total_ops 200
                    for {set r 0} {$r < 200} {incr r} { $cl read }
                }
            }
            if {[s -3 role] eq {master} && [s 0 role] eq {slave}} {
                set failover_ms [expr {[clock milliseconds] - $t0}]
                break
            }
            after 10
        }
        puts "CLUSTER BENCH | Failover Completed in ${failover_ms}ms | Pipeline Ops: ${total_ops}"
        foreach cl $load_clients { catch {$cl close} }

        R 0 CLUSTER FAILOVER
        while 1 {
            if {[s 0 role] eq {master} && [s -3 role] eq {slave}} break
            after 10
        }
    }

    test "Benchmark atomic slot migration under pipeline load" {
        set target_id [R 1 cluster myid]

        set tag ""
        set slot 0
        for {set t 0} {$t < 100} {incr t} {
            set s [R 0 CLUSTER KEYSLOT "tag$t"]
            if {$s >= 0 && $s <= 5000} {
                set tag "tag$t"
                set slot $s
                break
            }
        }

        for {set k 0} {$k < 500} {incr k} {
            R 0 set "key:{$tag}:$k" "value:$k"
        }

        set load_clients {}
        foreach idx {0 1} {
            for {set c 0} {$c < 5} {incr c} {
                lappend load_clients [valkey 127.0.0.1 [srv [expr -1*$idx] port] 0 $::tls]
            }
        }

        set t0 [clock milliseconds]
        R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $target_id

        set total_ops 0
        while 1 {
            foreach cl $load_clients {
                catch {
                    $cl write $pipeline
                    $cl flush
                    incr total_ops 200
                    for {set r 0} {$r < 200} {incr r} { $cl read }
                }
            }
            if {[R 1 cluster countkeysinslot $slot] == 500} {
                set mig_ms [expr {[clock milliseconds] - $t0}]
                break
            }
            after 10
        }
        puts "CLUSTER BENCH | Atomic Slot Migration Completed in ${mig_ms}ms | Pipeline Ops: ${total_ops}"
        foreach cl $load_clients { catch {$cl close} }
    }

    test "Benchmark legacy slot migration under pipeline load" {
        set source_id [R 2 cluster myid]
        set target_id [R 0 cluster myid]
        set target_port [srv 0 port]

        set tag ""
        set slot 0
        for {set t 0} {$t < 100} {incr t} {
            set s [R 2 CLUSTER KEYSLOT "legacytag$t"]
            if {$s >= 10000 && $s <= 15000} {
                set tag "legacytag$t"
                set slot $s
                break
            }
        }

        for {set k 0} {$k < 500} {incr k} {
            R 2 set "key:{$tag}:$k" "value:$k"
        }

        set load_clients {}
        foreach idx {0 2} {
            for {set c 0} {$c < 5} {incr c} {
                lappend load_clients [valkey 127.0.0.1 [srv [expr -1*$idx] port] 0 $::tls]
            }
        }

        set t0 [clock milliseconds]
        R 0 CLUSTER SETSLOT $slot IMPORTING $source_id
        R 2 CLUSTER SETSLOT $slot MIGRATING $target_id

        set total_ops 0
        for {set k 0} {$k < 500} {incr k} {
            R 2 MIGRATE 127.0.0.1 $target_port "key:{$tag}:$k" 0 5000
            if {$k % 25 == 0} {
                # Dispatch heavy 1KB payload pipeline across clients periodically (every 25 keys)
                # to maintain normal event loop congestion without multi-gigabyte network explosion
                foreach cl $load_clients {
                    catch {
                        $cl write $pipeline
                        $cl flush
                        incr total_ops 200
                        for {set r 0} {$r < 200} {incr r} { $cl read }
                    }
                }
            }
        }

        R 2 CLUSTER SETSLOT $slot NODE $target_id
        R 0 CLUSTER SETSLOT $slot NODE $target_id

        set mig_ms [expr {[clock milliseconds] - $t0}]
        puts "CLUSTER BENCH | Legacy Slot Migration Completed in ${mig_ms}ms | Pipeline Ops: ${total_ops}"
        foreach cl $load_clients { catch {$cl close} }
    }
} continuous_slot_allocation noop_replica_allocator
