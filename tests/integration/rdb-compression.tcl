tags {"rdb-compression external:skip needs:debug"} {

proc read_binary_file_prefix {path count} {
    set fd [open $path r]
    fconfigure $fd -translation binary
    set prefix [read $fd $count]
    close $fd
    return $prefix
}

proc dump_rdb_path {client} {
    return [file join [lindex [$client config get dir] 1] dump.rdb]
}

proc read_dump_rdb_header_bytes {client} {
    return [read_binary_file_prefix [dump_rdb_path $client] 8]
}

proc rdbcompression_supported {client mode} {
    set old [lindex [$client config get rdbcompression] 1]
    set supported [expr {[catch {$client config set rdbcompression $mode}] == 0}]
    catch {$client config set rdbcompression $old}
    return $supported
}

proc write_rdb_test_dataset {client prefix} {
    $client flushall
    for {set i 0} {$i < 12} {incr i} {
        $client set "${prefix}:str:$i" [string repeat "${prefix}:value:$i " 16]
    }
    $client lpush "${prefix}:list" a b c d e
    $client sadd "${prefix}:set" alpha beta gamma
    $client zadd "${prefix}:zset" 1 one 2 two 3 three
    $client hset "${prefix}:hash" f1 v1 f2 [string repeat "${prefix}:hash " 8]
    $client xadd "${prefix}:stream" * f1 s1 f2 [string repeat "${prefix}:stream " 4]
    $client xadd "${prefix}:stream" * f1 s2 f2 tail
}

proc assert_rdb_test_dataset {client prefix} {
    assert_equal [string repeat "${prefix}:value:0 " 16] [$client get "${prefix}:str:0"]
    assert_equal 17 [$client dbsize]
    assert_equal 5 [$client llen "${prefix}:list"]
    assert_equal 3 [$client scard "${prefix}:set"]
    assert_equal 3 [$client zcard "${prefix}:zset"]
    assert_equal v1 [$client hget "${prefix}:hash" f1]
    assert_equal 2 [$client xlen "${prefix}:stream"]
}

set ::rdbcompression_zstd_supported 0

start_server {overrides {save "" enable-debug-command local}} {
    set ::rdbcompression_zstd_supported [rdbcompression_supported r zstd-stream]

    test {RDB save and load round-trip with LZ4 compression} {
        set prefix "lz4-round-trip"
        r config set rdbcompression lz4-stream
        write_rdb_test_dataset r $prefix
        assert_rdb_test_dataset r $prefix
        set digest [debug_digest]

        assert_equal "OK" [r save]
        r config rewrite
        restart_server 0 true false

        assert_equal "lz4-stream" [lindex [r config get rdbcompression] 1]
        set newdigest [debug_digest]
        assert {$digest eq $newdigest}
        assert_rdb_test_dataset r $prefix
    }

    test {RDB save and load round-trip with ZSTD compression} {
        if {![rdbcompression_supported r zstd-stream]} {
            skip "zstd-stream is not supported by this build"
        }

        set prefix "zstd-round-trip"
        r config set rdbcompression zstd-stream
        write_rdb_test_dataset r $prefix
        assert_rdb_test_dataset r $prefix
        set digest [debug_digest]

        assert_equal "OK" [r save]
        r config rewrite
        assert_equal "VCS" [string range [read_dump_rdb_header_bytes r] 0 2]
        restart_server 0 true false

        assert_equal "zstd-stream" [lindex [r config get rdbcompression] 1]
        set newdigest [debug_digest]
        assert {$digest eq $newdigest}
        assert_rdb_test_dataset r $prefix
    }

    test {Empty LZ4-compressed RDB saves and loads correctly} {
        r config set rdbcompression lz4-stream
        r flushall

        assert_equal 0 [r dbsize]
        assert_equal "OK" [r save]
        r config rewrite
        assert_equal "VCS" [string range [read_dump_rdb_header_bytes r] 0 2]

        restart_server 0 true false

        assert_equal "lz4-stream" [lindex [r config get rdbcompression] 1]
        assert_equal 0 [r dbsize]
    }

    test {RDB save with LZF (default) round-trips correctly} {
        set prefix "lzf-round-trip"
        r config set rdbcompression yes
        write_rdb_test_dataset r $prefix
        assert_rdb_test_dataset r $prefix

        set digest [debug_digest]
        assert_equal "OK" [r save]
        r config rewrite
        restart_server 0 true false

        assert_equal "yes" [lindex [r config get rdbcompression] 1]
        set newdigest [debug_digest]
        assert {$digest eq $newdigest}
        assert_rdb_test_dataset r $prefix
    }

    test {Uncompressed RDB files load correctly (backward compat)} {
        set prefix "plain-rdb"
        r config set rdbcompression no
        write_rdb_test_dataset r $prefix
        assert_rdb_test_dataset r $prefix

        set digest [debug_digest]
        assert_equal "OK" [r save]
        r config rewrite
        restart_server 0 true false

        assert_equal "no" [lindex [r config get rdbcompression] 1]
        set newdigest [debug_digest]
        assert {$digest eq $newdigest}
        assert_rdb_test_dataset r $prefix
    }

    test {LZ4 compressed RDB with large dataset} {
        r config set rdbcompression lz4-stream
        r flushall
        for {set i 0} {$i < 1000} {incr i} {
            r set "bulk:$i" [string repeat "payload:$i " 32]
        }
        r lpush bulk:list a b c d e
        r hset bulk:hash f1 v1 f2 v2

        set digest [debug_digest]
        assert_equal "OK" [r save]
        r config rewrite
        restart_server 0 true false

        assert_equal "lz4-stream" [lindex [r config get rdbcompression] 1]
        set newdigest [debug_digest]
        assert {$digest eq $newdigest}
        assert_equal [string repeat "payload:42 " 32] [r get bulk:42]
        assert_equal 5 [r llen bulk:list]
        assert_equal "v1" [r hget bulk:hash f1]
        assert_equal 1002 [r dbsize]
    }

    test {Changing compression config during active BGSAVE does not affect the in-flight save} {
        r config set rdbcompression lz4-stream
        r config set rdb-key-save-delay 10000
        r flushall
        for {set i 0} {$i < 128} {incr i} {
            r set "bgsave-race:$i" [string repeat "payload:$i " 128]
        }

        assert_match {*Background saving started*} [r bgsave]
        wait_for_condition 200 10 {
            [s rdb_bgsave_in_progress] eq 1
        } else {
            r config set rdb-key-save-delay 0
            fail "BGSAVE did not start in time"
        }

        # Wait for the child to actually begin serializing keys before
        # flipping the config, otherwise the algo read in the child can
        # race the parent's CONFIG SET.
        wait_for_condition 200 10 {
            [s current_save_keys_processed] >= 1
        } else {
            r config set rdb-key-save-delay 0
            fail "BGSAVE child did not begin serializing in time"
        }

        r config set rdbcompression yes

        wait_for_condition 500 10 {
            [s rdb_bgsave_in_progress] eq 0
        } else {
            r config set rdb-key-save-delay 0
            fail "BGSAVE did not finish in time"
        }
        r config set rdb-key-save-delay 0

        assert_equal "yes" [lindex [r config get rdbcompression] 1]
        assert_equal "VCS" [string range [read_dump_rdb_header_bytes r] 0 2]

        assert_equal "OK" [r save]
        assert_equal "VALKEY" [string range [read_dump_rdb_header_bytes r] 0 5]

        r config set rdbcompression lz4-stream
    }

    test {Switching from LZ4 to LZF preserves data} {
        set prefix "lz4-to-lzf"
        r config set rdbcompression lz4-stream
        write_rdb_test_dataset r $prefix
        assert_rdb_test_dataset r $prefix
        set digest [debug_digest]

        # Save with LZ4, then restart with LZF and load the existing file.
        assert_equal "OK" [r save]
        r config set rdbcompression yes
        r config rewrite
        restart_server 0 true false

        assert_equal "yes" [lindex [r config get rdbcompression] 1]
        set newdigest [debug_digest]
        assert {$digest eq $newdigest}
        assert_rdb_test_dataset r $prefix
    }

    test {Switching from LZF to LZ4 preserves data} {
        set prefix "lzf-to-lz4"
        r config set rdbcompression yes
        write_rdb_test_dataset r $prefix
        assert_rdb_test_dataset r $prefix
        set digest [debug_digest]

        # Save with LZF, then restart with LZ4 and load the existing file.
        assert_equal "OK" [r save]
        r config set rdbcompression lz4-stream
        r config rewrite
        restart_server 0 true false

        assert_equal "lz4-stream" [lindex [r config get rdbcompression] 1]
        set newdigest [debug_digest]
        assert {$digest eq $newdigest}
        assert_rdb_test_dataset r $prefix
    }

    test {Invalid compression config is rejected} {
        set expected "no, yes, lz4-stream"
        if {[rdbcompression_supported r zstd-stream]} {
            append expected ", zstd-stream"
        }
        assert_error "*argument(s) must be one of the following: $expected*" {
            r config set rdbcompression snappy
        }
    }

    test {ZSTD compression config is rejected when unsupported} {
        if {$::rdbcompression_zstd_supported} {
            skip "zstd-stream is supported by this build"
        }
        assert_error "*argument(s) must be one of the following: no, yes, lz4-stream*" {
            r config set rdbcompression zstd-stream
        }
    }

    test {RDB compression config survives CONFIG REWRITE and restart} {
        r config set rdbcompression lz4-stream
        r config rewrite

        restart_server 0 true false

        assert_equal "lz4-stream" [lindex [r config get rdbcompression] 1]
    }

    test {LZ4 compressed RDB with rdbchecksum yes sets the VCS codec checksum flag} {
        r config set rdbcompression lz4-stream
        r flushall
        for {set i 0} {$i < 200} {incr i} {
            r set "cksum:$i" [string repeat "payload$i " 200]
        }

        r save
        set header [read_dump_rdb_header_bytes r]
        assert_equal "VCS" [string range $header 0 2]
        binary scan [string index $header 5] cu flags
        assert {$flags == 1}

        set digest [debug_digest]
        restart_server 0 true false
        set newdigest [debug_digest]
        assert {$digest eq $newdigest}
        assert_equal [string repeat "payload42 " 200] [r get cksum:42]
    }

    test {Truncated VCS snapshot is rejected on load} {
        r config set rdbcompression lz4-stream
        r flushall
        set noisy_payload ""
        for {set j 0} {$j < 32768} {incr j} {
            append noisy_payload [format %c [expr {(($j * 31) + 17) % 94 + 33}]]
        }
        for {set i 0} {$i < 128} {incr i} {
            r set "partial:$i" "${noisy_payload}:$i"
        }

        assert_equal "OK" [r save]
        set rdbfile [dump_rdb_path r]
        assert_equal "VCS" [string range [read_binary_file_prefix $rdbfile 8] 0 2]

        set truncated [read_binary_file_prefix $rdbfile [expr {[file size $rdbfile] / 2}]]
        set fd [open $rdbfile w]
        fconfigure $fd -translation binary
        puts -nonewline $fd $truncated
        close $fd

        catch {r debug reload nosave} err
        assert_match "*Error*" $err
    }

    test {LZ4 compressed RDB detects tail corruption when codec checksums are enabled} {
        r config set rdbcompression lz4-stream
        assert_equal "yes" [lindex [r config get rdbchecksum] 1]
        r flushall
        for {set i 0} {$i < 100} {incr i} {
            r set "footer:$i" [string repeat "payload$i " 100]
        }

        r save
        set rdbfile [file join [lindex [r config get dir] 1] dump.rdb]
        set fd [open $rdbfile r+]
        fconfigure $fd -translation binary
        seek $fd -8 end
        puts -nonewline $fd "foobar00"
        close $fd

        catch {r debug reload nosave} err
        assert_match "*Error*" $err
    }

    test {LZ4 compressed RDB with REPL stream kind is rejected} {
        r config set rdbcompression lz4-stream
        r flushall
        r set wrong-kind:key [string repeat "payload " 100]

        assert_equal "OK" [r save]

        set rdbfile [file join [lindex [r config get dir] 1] dump.rdb]
        set fd [open $rdbfile r+]
        fconfigure $fd -translation binary
        set data [read $fd]
        set data [string replace $data 6 6 [binary format c 0x01]]
        seek $fd 0
        puts -nonewline $fd $data
        close $fd

        catch {r debug reload nosave} err
        assert_match "*Error*" $err
        verify_log_message 0 "*Invalid or unsupported RDB stream envelope*" 0
    }

    test {LZ4 compressed RDB detects corruption in compressed payload} {
        r config set rdbcompression lz4-stream
        r flushall
        for {set i 0} {$i < 100} {incr i} {
            r set "corrupt:$i" [string repeat "testdata$i " 100]
        }

        assert_equal "OK" [r save]

        set rdbfile [file join [lindex [r config get dir] 1] dump.rdb]

        # Read the file, flip a byte in the compressed payload
        # (skip the VCS envelope at offset 0-6, corrupt somewhere in the middle)
        set fd [open $rdbfile r+]
        fconfigure $fd -translation binary
        set data [read $fd]
        set len [string length $data]
        # Corrupt a byte roughly in the middle of the compressed data
        set pos [expr {$len / 2}]
        set byte [string index $data $pos]
        binary scan $byte c val
        set newval [expr {($val + 1) & 0xFF}]
        set newbyte [binary format c $newval]
        set data [string replace $data $pos $pos $newbyte]
        seek $fd 0
        puts -nonewline $fd $data
        close $fd

        # Reload should fail due to corruption
        catch {r debug reload nosave} err
        assert_match "*Error*" $err
    }

    test {Invalid non-VCS/non-RDB file fails reload} {
        r config set rdbcompression lz4-stream
        r flushall
        r set smoke-key smoke-value

        assert_equal "OK" [r save]

        set rdbfile [file join [lindex [r config get dir] 1] dump.rdb]
        set fd [open $rdbfile w]
        fconfigure $fd -translation binary
        puts -nonewline $fd "NOTANRDB"
        close $fd

        catch {r debug reload nosave} err
        assert_match "*Error*" $err
    }
}

start_server {config "minimal.conf" args {"--rdbcompression lz4-stream"}} {
    test {Startup accepts valid LZ4 compression config} {
        assert_equal "lz4-stream" [lindex [r config get rdbcompression] 1]
    }
}

if {$::rdbcompression_zstd_supported} {
    start_server {config "minimal.conf" args {"--rdbcompression zstd-stream"}} {
        test {Startup accepts valid ZSTD compression config} {
            assert_equal "zstd-stream" [lindex [r config get rdbcompression] 1]
        }
    }
}

start_server {overrides {save "" enable-debug-command local rdbchecksum no}} {
    test {LZ4 compressed RDB with rdbchecksum no leaves VCS flags clear and loads correctly} {
        r config set rdbcompression lz4-stream
        r flushall
        for {set i 0} {$i < 50} {incr i} {
            r set "nocksum:$i" [string repeat "data$i " 100]
        }

        r save
        set header [read_dump_rdb_header_bytes r]
        assert_equal "VCS" [string range $header 0 2]
        binary scan [string index $header 5] cu flags
        assert {$flags == 0}

        set digest [debug_digest]
        restart_server 0 true false
        set newdigest [debug_digest]
        assert {$digest eq $newdigest}
        assert_equal [string repeat "data10 " 100] [r get nocksum:10]
    }
}

start_server {tags {"rdb-compression repl external:skip"}} {
    set replica [srv 0 client]
    set replica_host [srv 0 host]
    set replica_port [srv 0 port]

    start_server {overrides {save "" enable-debug-command local}} {
        set primary [srv 0 client]
        set primary_host [srv 0 host]
        set primary_port [srv 0 port]

        test {Disk-based full sync writes plain RDB when rdbcompression is lz4-stream} {
            $primary config set rdbcompression lz4-stream
            $primary config set repl-diskless-sync no
            $primary config set rdb-del-sync-files no
            $primary flushall
            for {set i 0} {$i < 500} {incr i} {
                $primary set "repl:$i" [string repeat "payload$i " 40]
            }

            $replica replicaof $primary_host $primary_port
            wait_for_sync $replica
            # wait_for_sync only checks master_link_status; the replica may
            # still be loading the RDB. Wait until loading completes before
            # comparing digests.
            wait_done_loading $replica

            wait_for_condition 50 100 {
                [status $replica master_link_status] eq "up" &&
                [$primary debug digest] eq [$replica debug digest]
            } else {
                fail "Replica digest mismatch after LZ4 RDB full sync"
            }

            assert_equal [string repeat "payload42 " 40] [$replica get repl:42]
            assert {[file exists [dump_rdb_path $primary]]}
            assert_equal "VALKEY" [string range [read_dump_rdb_header_bytes $primary] 0 5]

            $primary set repl:post-sync "after-sync"
            wait_for_condition 50 100 {
                [$replica get repl:post-sync] eq "after-sync"
            } else {
                fail "Replica did not receive post-sync write"
            }
        }

        test {Diskless full sync remains compatible when rdbcompression is lz4-stream} {
            $replica replicaof no one
            $primary config set repl-diskless-sync yes
            $primary config set repl-diskless-sync-delay 0
            $replica config set repl-diskless-load swapdb
            $primary flushall
            for {set i 0} {$i < 300} {incr i} {
                $primary set "diskless:$i" [string repeat "payload$i " 60]
            }

            $replica replicaof $primary_host $primary_port
            wait_for_sync $replica
            # wait_for_sync only checks master_link_status; the replica may
            # still be loading the RDB. Wait until loading completes before
            # comparing digests.
            wait_done_loading $replica

            wait_for_condition 50 100 {
                [status $replica master_link_status] eq "up" &&
                [$primary debug digest] eq [$replica debug digest]
            } else {
                fail "Replica digest mismatch after diskless LZ4 full sync"
            }

            assert_equal [string repeat "payload42 " 60] [$replica get diskless:42]
            $primary config set repl-diskless-sync no
        }

        $replica replicaof no one
    }
}

set cluster_bus_port [find_available_port $::baseport $::portcount]
start_server [list tags {"rdb-compression cluster external:skip singledb"} overrides [list save "" cluster-enabled yes cluster-port $cluster_bus_port]] {
    test {RDB compression config works in cluster mode} {
        r config set rdbcompression lz4-stream
        assert_equal "OK" [r cluster addslotsrange 0 16383]
        wait_for_condition 50 100 {
            [getInfoProperty [r cluster info] cluster_state] eq "ok"
        } else {
            fail "Cluster did not become writable"
        }
        assert_equal "OK" [r cluster saveconfig]
        r set cluster-rdb-compression value
        assert_equal "OK" [r save]
        assert_equal "VCS" [string range [read_dump_rdb_header_bytes r] 0 2]

        restart_server 0 true false
        wait_for_condition 50 100 {
            [getInfoProperty [r cluster info] cluster_state] eq "ok"
        } else {
            fail "Cluster did not become writable after restart"
        }

        assert_equal "value" [r get cluster-rdb-compression]
    }
}

}
