# Verify socket prioritization in Cluster mode (with and without TLS)
start_cluster 3 6 {tags {socket-prioritization external:skip cluster}} {
    test "Cluster is up and running" {
        wait_for_cluster_state ok
    }

    test "Verify CLIENT LIST qos filters for cluster bus and replica links" {
        set high_clients [R 0 client list qos prioritized]
        assert_match "*qos=prioritized*" $high_clients

        set normal_cl [valkey 127.0.0.1 [srv 0 port] 0 $::tls]
        $normal_cl client setname clusternorm

        assert_match "*name=clusternorm*qos=normal*" [R 0 client list qos normal name clusternorm]
        assert_equal "" [R 0 client list qos prioritized name clusternorm]
        $normal_cl close
    }

    test "Verify cluster slot synchronization under pipeline load" {
        wait_for_cluster_state ok

        set load_clients {}
        foreach idx {0 1 2} {
            set port [srv [expr -1*$idx] port]
            for {set c 0} {$c < 3} {incr c} {
                lappend load_clients [valkey 127.0.0.1 $port 0 $::tls]
            }
        }

        set val [string repeat "y" 128]
        set total_ops 0
        for {set iter 0} {$iter < 5} {incr iter} {
            foreach cl $load_clients {
                catch {
                    $cl write "*3\r\n\$3\r\nSET\r\n\$7\r\npipekey\r\n\$128\r\n$val\r\n"
                    $cl flush
                    $cl read
                    incr total_ops 1
                }
            }
        }

        assert {$total_ops > 0}

        wait_for_condition 100 50 {
            [R 0 dbsize] + [R 1 dbsize] + [R 2 dbsize] == 1 &&
            [R 3 dbsize] == [R 0 dbsize] && [R 6 dbsize] == [R 0 dbsize] &&
            [R 4 dbsize] == [R 1 dbsize] && [R 7 dbsize] == [R 1 dbsize] &&
            [R 5 dbsize] == [R 2 dbsize] && [R 8 dbsize] == [R 2 dbsize]
        } else {
            fail "Replicas failed to complete sync during pipelined load"
        }

        foreach cl $load_clients { catch { $cl close } }
    }
}
