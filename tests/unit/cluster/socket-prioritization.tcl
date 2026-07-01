# Verify socket prioritization in Cluster mode (with and without TLS)
start_cluster 3 6 {tags {socket-prioritization external:skip cluster}} {

proc slot_ranges_contains_slot {slot_ranges slot} {
    set ranges [split $slot_ranges " "]
    foreach slot_range $ranges {
        lassign [split $slot_range -] start end
        if {$end == {}} {set end $start}
        if {$slot >= $start && $slot <= $end} {
            return 1
        }
    }
    return 0
}

proc is_slot_migrated {node_idx slot} {
    set target_id [R $node_idx CLUSTER MYID]
    set nodes [get_cluster_nodes $node_idx]
    foreach n $nodes {
        if {[dict get $n id] eq $target_id} {
            if {[slot_ranges_contains_slot [dict get $n slots] $slot]} {
                return 1
            }
        }
    }
    return 0
}

test "Cluster is up and quota is configured across all 9 instances" {
    wait_for_cluster_state ok
    for {set i 0} {$i < 9} {incr i} {
        R $i config set event-loop-normal-events-quota-us 500
    }
}

test "Verify CLIENT LIST qos filters for cluster bus and replica links" {
    set high_clients [R 0 client list qos high-priority]
    assert_match "*qos=high-priority*" $high_clients

    set normal_cl [valkey 127.0.0.1 [srv 0 port] 0 $::tls]
    $normal_cl write "*3\r\n\$6\r\nCLIENT\r\n\$7\r\nSETNAME\r\n\$11\r\nclusternorm\r\n"
    $normal_cl flush
    assert_equal "OK" [$normal_cl read]

    assert_match "*name=clusternorm*qos=normal-priority*" [R 0 client list qos normal-priority name clusternorm]
    assert_equal "" [R 0 client list qos high-priority name clusternorm]
    $normal_cl close
}

test "Cluster failover and replica sync are prioritized under heavy pipeline load" {
    set load_clients {}
    foreach idx {0 3 6} {
        set port [srv [expr -1*$idx] port]
        for {set c 0} {$c < 5} {incr c} {
            lappend load_clients [valkey 127.0.0.1 $port 0 $::tls]
        }
    }

    foreach idx {0 3 6} { R $idx config resetstat }

    set val [string repeat "x" 1024]
    set pipeline ""
    for {set p 0} {$p < 100} {incr p} {
        append pipeline "*3\r\n\$3\r\nSET\r\n\$7\r\npipekey\r\n\$1024\r\n$val\r\n"
    }
    for {set p 0} {$p < 100} {incr p} {
        append pipeline "*2\r\n\$3\r\nGET\r\n\$7\r\npipekey\r\n"
    }

    R 3 cluster failover

    set failover_done 0
    for {set i 0} {$i < 200} {incr i} {
        foreach cl $load_clients {
            catch {
                $cl write $pipeline
                $cl flush
                for {set r 0} {$r < 200} {incr r} { $cl read }
            }
        }
        if {[s -3 role] eq {master} && [s 0 role] eq {slave} && [s 0 master_link_status] eq {up} && [s -6 master_link_status] eq {up}} {
            set failover_done 1
            break
        }
        after 100
    }

    foreach cl $load_clients { catch {$cl close} }

    assert_equal 1 $failover_done
    wait_for_cluster_propagation

    set info3 [R 3 info stats]
    assert {[getInfoProperty $info3 event_loop_priority_events_processed_total] > 0}
    assert {[getInfoProperty $info3 event_loop_normal_events_processed_total] > 0}

    R 0 cluster failover
    wait_for_condition 1000 50 {
        [s 0 role] eq {master} && [s -3 role] eq {slave}
    } else {
        fail "Failed to failover back to R 0"
    }
    wait_for_cluster_propagation
}

test "Atomic slot migration jobs are prioritized under heavy pipeline load" {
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
        set port [srv [expr -1*$idx] port]
        for {set c 0} {$c < 5} {incr c} {
            lappend load_clients [valkey 127.0.0.1 $port 0 $::tls]
        }
    }

    R 0 config resetstat
    R 1 config resetstat

    set val [string repeat "x" 1024]
    set pipeline ""
    for {set p 0} {$p < 100} {incr p} {
        append pipeline "*3\r\n\$3\r\nSET\r\n\$7\r\npipekey\r\n\$1024\r\n$val\r\n"
    }
    for {set p 0} {$p < 100} {incr p} {
        append pipeline "*2\r\n\$3\r\nGET\r\n\$7\r\npipekey\r\n"
    }

    R 0 CLUSTER MIGRATESLOTS SLOTSRANGE $slot $slot NODE $target_id

    set migration_done 0
    for {set i 0} {$i < 200} {incr i} {
        foreach cl $load_clients {
            catch {
                $cl write $pipeline
                $cl flush
                for {set r 0} {$r < 200} {incr r} { $cl read }
            }
        }
        if {[R 1 cluster countkeysinslot $slot] == 500} {
            set migration_done 1
            break
        }
        after 100
    }

    foreach cl $load_clients { catch {$cl close} }

    assert_equal 1 $migration_done
    wait_for_cluster_propagation

    set info0 [R 0 info stats]
    set info1 [R 1 info stats]
    assert {[getInfoProperty $info0 event_loop_priority_events_processed_total] > 0}
    assert {[getInfoProperty $info0 event_loop_normal_events_processed_total] > 0}
    assert {[getInfoProperty $info1 event_loop_priority_events_processed_total] > 0}
    assert {[getInfoProperty $info1 event_loop_normal_events_processed_total] > 0}
}

test "Legacy slot migration jobs are prioritized under heavy pipeline load" {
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

    for {set k 0} {$k < 200} {incr k} {
        R 2 set "key:{$tag}:$k" "value:$k"
    }

    set load_clients {}
    foreach idx {2 0} {
        set port [srv [expr -1*$idx] port]
        for {set c 0} {$c < 5} {incr c} {
            lappend load_clients [valkey 127.0.0.1 $port 0 $::tls]
        }
    }

    R 2 config resetstat
    R 0 config resetstat

    set val [string repeat "x" 1024]
    set pipeline ""
    for {set p 0} {$p < 100} {incr p} {
        append pipeline "*3\r\n\$3\r\nSET\r\n\$7\r\npipekey\r\n\$1024\r\n$val\r\n"
    }
    for {set p 0} {$p < 100} {incr p} {
        append pipeline "*2\r\n\$3\r\nGET\r\n\$7\r\npipekey\r\n"
    }

    R 0 CLUSTER SETSLOT $slot IMPORTING $source_id
    R 2 CLUSTER SETSLOT $slot MIGRATING $target_id

    for {set k 0} {$k < 200} {incr k} {
        R 2 MIGRATE 127.0.0.1 $target_port "key:{$tag}:$k" 0 5000
        if {$k % 10 == 0} {
            # Dispatch heavy 1KB payload pipeline across clients periodically (every 10 keys)
            # to maintain normal event loop congestion without multi-gigabyte network explosion
            foreach cl $load_clients {
                catch {
                    $cl write $pipeline
                    $cl flush
                    for {set r 0} {$r < 200} {incr r} { $cl read }
                }
            }
        }
    }

    R 2 CLUSTER SETSLOT $slot NODE $target_id
    R 0 CLUSTER SETSLOT $slot NODE $target_id

    foreach cl $load_clients { catch {$cl close} }

    assert_equal 200 [R 0 cluster countkeysinslot $slot]
    wait_for_cluster_propagation

    set info2 [R 2 info stats]
    assert {[getInfoProperty $info2 event_loop_priority_events_processed_total] > 0}
}

} ;# start_cluster
