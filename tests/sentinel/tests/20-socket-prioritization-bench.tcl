# Sentinel socket prioritization benchmark (with and without TLS)
source "../tests/includes/init-tests.tcl"

test "Ensure 9 Valkey instances exist for 3 shards (0 initial replicas)" {
    set current_valkey [llength $::valkey_instances]
    if {$current_valkey < 9} {
        set needed [expr {9 - $current_valkey}]
        spawn_instance valkey $::valkey_base_port $needed {
            "enable-protected-configs yes"
            "enable-debug-command yes"
            "save ''"
        }
    }
    foreach_sentinel_id id {
        catch {S $id SENTINEL REMOVE mymaster}
    }
    for {set id 0} {$id < 9} {incr id} {
        R $id replicaof no one
        R $id config set event-loop-normal-events-quota-us 500
    }
    create_valkey_primary_replica_cluster 1 0
    create_valkey_primary_replica_cluster 1 3
    create_valkey_primary_replica_cluster 1 6
}

test "Configure Sentinels and benchmark dynamic replica attach and failover" {
    foreach shard {shard0 shard1 shard2} primary_id {0 3 6} {
        for {set sid 0} {$sid < 3} {incr sid} {
            S $sid SENTINEL MONITOR $shard [get_instance_attrib valkey $primary_id host] [get_instance_attrib valkey $primary_id port] 2
            S $sid SENTINEL SET $shard down-after-milliseconds 2000
            S $sid SENTINEL SET $shard failover-timeout 10000
        }
    }

    set load_clients {}
    foreach pid {0 3 6} {
        for {set c 0} {$c < 5} {incr c} {
            lappend load_clients [valkey [get_instance_attrib valkey $pid host] [get_instance_attrib valkey $pid port] 0 $::tls]
        }
    }

    set val [string repeat "x" 1024]
    set pipeline ""
    for {set p 0} {$p < 100} {incr p} {
        append pipeline "*3\r\n\$3\r\nSET\r\n\$7\r\npipekey\r\n\$1024\r\n$val\r\n"
    }
    for {set p 0} {$p < 100} {incr p} {
        append pipeline "*2\r\n\$3\r\nGET\r\n\$7\r\npipekey\r\n"
    }

    set t0 [clock milliseconds]
    R 1 replicaof [get_instance_attrib valkey 0 host] [get_instance_attrib valkey 0 port]
    R 2 replicaof [get_instance_attrib valkey 0 host] [get_instance_attrib valkey 0 port]
    R 4 replicaof [get_instance_attrib valkey 3 host] [get_instance_attrib valkey 3 port]
    R 5 replicaof [get_instance_attrib valkey 3 host] [get_instance_attrib valkey 3 port]
    R 7 replicaof [get_instance_attrib valkey 6 host] [get_instance_attrib valkey 6 port]
    R 8 replicaof [get_instance_attrib valkey 6 host] [get_instance_attrib valkey 6 port]

    set total_ops 0
    while 1 {
        foreach cl $load_clients {
            catch {
                $cl write $pipeline
                $cl flush
                for {set r 0} {$r < 200} {incr r} { $cl read }
                incr total_ops 200
            }
        }
        if {[RI 0 connected_slaves] == 2 && [RI 3 connected_slaves] == 2 && [RI 6 connected_slaves] == 2} {
            set attach_ms [expr {[clock milliseconds] - $t0}]
            break
        }
        after 10
    }
    puts "SENTINEL BENCH | 6 Replicas Attached in ${attach_ms}ms | Pipeline Ops: ${total_ops}"

    set t_failover [clock milliseconds]
    set old_port [get_instance_attrib valkey 0 port]
    S 0 SENTINEL FAILOVER shard0

    set failover_done 0
    while 1 {
        foreach cl $load_clients {
            catch {
                $cl write $pipeline
                $cl flush
                for {set r 0} {$r < 200} {incr r} { $cl read }
                incr total_ops 200
            }
        }
        if {!$failover_done} {
            set addr [S 0 SENTINEL GET-PRIMARY-ADDR-BY-NAME shard0]
            if {[lindex $addr 1] != "" && [lindex $addr 1] != $old_port} {
                set failover_done 1
            }
        } else {
            set duration_ms [expr {[clock milliseconds] - $t_failover}]
            break
        }
        after 10
    }
    foreach cl $load_clients { catch {$cl close} }
    puts "SENTINEL BENCH | Failover Completed in ${duration_ms}ms | Total Pipeline Ops: ${total_ops}"
}
