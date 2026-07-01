# Verify socket prioritization in Sentinel mode (with and without TLS)
source "../tests/includes/init-tests.tcl"

test "Ensure 9 Valkey instances exist for 3 shards (3 primaries + 6 replicas)" {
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
}

test "Initialize 3 shards each with 2 replicas and configure quota" {
    for {set id 0} {$id < 9} {incr id} {
        R $id replicaof no one
        R $id config set event-loop-normal-events-quota-us 500
    }
    create_valkey_primary_replica_cluster 3 0
    create_valkey_primary_replica_cluster 3 3
    create_valkey_primary_replica_cluster 3 6
}

test "Configure 3 Sentinels to monitor shard0, shard1, shard2" {
    foreach shard {shard0 shard1 shard2} primary_id {0 3 6} {
        for {set id 0} {$id < 3} {incr id} {
            S $id SENTINEL MONITOR $shard [get_instance_attrib valkey $primary_id host] [get_instance_attrib valkey $primary_id port] 2
            S $id SENTINEL SET $shard down-after-milliseconds 2000
            S $id SENTINEL SET $shard failover-timeout 10000
            S $id SENTINEL DEBUG tilt-period 5000
            S $id SENTINEL SET $shard parallel-syncs 10
        }
    }
    foreach shard {shard0 shard1 shard2} {
        for {set id 0} {$id < 3} {incr id} {
            wait_for_condition 1000 50 {
                [dict get [S $id SENTINEL primary $shard] num-slaves] == 2
            } else {
                fail "Sentinel $id failed to discover 2 replicas for $shard"
            }
        }
    }
}

test "Verify QoS filters in CLIENT LIST on Sentinel and Valkey primary" {
    set s_high [S 0 CLIENT LIST qos high-priority]
    assert {[string length $s_high] > 0}

    set r_high [R 0 CLIENT LIST qos high-priority]
    assert_match "*qos=high-priority*" $r_high

    set normal_cl [valkey [get_instance_attrib valkey 0 host] [get_instance_attrib valkey 0 port] 0 $::tls]
    $normal_cl write "*3\r\n\$6\r\nCLIENT\r\n\$7\r\nSETNAME\r\n\$13\r\nnormalloadcli\r\n"
    $normal_cl flush
    assert_equal "OK" [$normal_cl read]

    set res [R 0 CLIENT LIST qos normal-priority name normalloadcli]
    assert_match "*name=normalloadcli*qos=normal-priority*" $res
    assert_equal "" [R 0 CLIENT LIST qos high-priority name normalloadcli]
    $normal_cl close
}

test "Sentinel failover and replication sync are prioritized under heavy pipeline load" {
    set load_clients {}
    for {set id 0} {$id < 3} {incr id} {
        set host [get_instance_attrib valkey $id host]
        set port [get_instance_attrib valkey $id port]
        for {set c 0} {$c < 5} {incr c} {
            lappend load_clients [valkey $host $port 0 $::tls]
        }
    }

    for {set id 0} {$id < 3} {incr id} {
        R $id config resetstat
    }

    set val [string repeat "x" 1024]
    set pipeline ""
    for {set p 0} {$p < 100} {incr p} {
        append pipeline "*3\r\n\$3\r\nSET\r\n\$7\r\npipekey\r\n\$1024\r\n$val\r\n"
    }
    for {set p 0} {$p < 100} {incr p} {
        append pipeline "*2\r\n\$3\r\nGET\r\n\$7\r\npipekey\r\n"
    }

    set old_port [get_instance_attrib valkey 0 port]

    wait_for_condition 300 50 {
        [catch {S 0 SENTINEL FAILOVER shard0}] == 0
    } else {
        fail "Failed to initiate manual failover on shard0"
    }

    set failover_done 0
    set new_master_id -1

    for {set i 0} {$i < 200} {incr i} {
        foreach cl $load_clients {
            catch {
                $cl write $pipeline
                $cl flush
                for {set r 0} {$r < 200} {incr r} { $cl read }
            }
        }
        if {!$failover_done} {
            set addr [S 0 SENTINEL GET-PRIMARY-ADDR-BY-NAME shard0]
            if {[lindex $addr 1] != "" && [lindex $addr 1] != $old_port} {
                set new_master_id [get_instance_id_by_port valkey [lindex $addr 1]]
                set failover_done 1
            }
        } else {
            if {[RI $new_master_id connected_slaves] == 2} {
                break
            }
        }
        after 100
    }

    foreach cl $load_clients { catch {$cl close} }

    assert_equal 1 $failover_done
    assert_equal 2 [RI $new_master_id connected_slaves]

    set info [R $new_master_id info stats]
    assert {[getInfoProperty $info event_loop_priority_events_processed_total] > 0}
    assert {[getInfoProperty $info event_loop_normal_events_processed_total] > 0}

    for {set id 0} {$id < 3} {incr id} {
        set s_info [S $id info stats]
        assert {[getInfoProperty $s_info event_loop_priority_events_processed_total] > 0}
    }
}
