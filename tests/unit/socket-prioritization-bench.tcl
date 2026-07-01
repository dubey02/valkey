# Standalone socket prioritization benchmark (with and without TLS)
start_server {tags {"socket-prioritization external:skip"}} {
    set primary [srv 0 client]
    set primary_host [srv 0 host]
    set primary_port [srv 0 port]

    test "Populate standalone primary with 5000 keys" {
        for {set k 0} {$k < 5000} {incr k} {
            $primary set "benchkey:$k" [string repeat "x" 128]
        }
    }

    start_server {} {
        set replica1 [srv 0 client]
        start_server {} {
            set replica2 [srv 0 client]

            test "Benchmark standalone dynamic replica attachment under pipeline load" {
                foreach quota {500 50000} {
                    $primary config set event-loop-normal-events-quota-us $quota
                    $primary config resetstat

                    set load_clients {}
                    for {set c 0} {$c < 10} {incr c} {
                        lappend load_clients [valkey $primary_host $primary_port 0 $::tls]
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
                    $replica1 replicaof $primary_host $primary_port
                    $replica2 replicaof $primary_host $primary_port

                    set total_ops 0
                    set total_lat_us 0

                    while 1 {
                        set b_start [clock microseconds]
                        foreach cl $load_clients {
                            catch {
                                $cl write $pipeline
                                $cl flush
                                incr total_ops 200
                                for {set r 0} {$r < 200} {incr r} { $cl read }
                            }
                        }
                        set b_end [clock microseconds]
                        incr total_lat_us [expr {$b_end - $b_start}]

                        if {[status $primary connected_slaves] == 2} {
                            set duration_ms [expr {[clock milliseconds] - $t0}]
                            if {$duration_ms >= 500} break
                        }
                        after 10
                    }

                    foreach cl $load_clients { catch {$cl close} }

                    set rps [expr {($total_ops * 1000.0) / ($duration_ms > 0 ? $duration_ms : 1)}]
                    set avg_lat [expr {($total_lat_us / 1000.0) / ($total_ops > 0 ? $total_ops : 1)}]
                    puts "STANDALONE BENCH | Quota: ${quota}us | Attach Duration: ${duration_ms}ms | Client Throughput: ${rps} ops/sec | Avg Latency: ${avg_lat}ms"

                    set info [$primary info stats]
                    assert {[getInfoProperty $info event_loop_priority_events_processed_total] > 0}

                    $replica1 replicaof no one
                    $replica2 replicaof no one
                }
            }
        }
    }
}
