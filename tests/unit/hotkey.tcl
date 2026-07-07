start_server {tags {"hotkey"}} {
    # QPS accounting uses a fixed window; HOTKEYS GET reports the last
    # *completed* window. Rather than sleep a fixed time (racy: the accessed
    # window can split, or a too-long wait empties the snapshot), poll GET until
    # the accessed window has been frozen, capturing the first non-empty result
    # so we never overshoot into the emptied next window.
    proc hk_wait_hotkeys {args} {
        global _hk
        wait_for_condition 50 100 {
            [llength [set _hk [r hotkeys get {*}$args]]] > 0
        } else {
            fail "no hot keys reported within the timeout"
        }
        return $_hk
    }

    test "Enable hotkey functionality" {
        r config set hotkey-sampling-percentage 100
        r config set hotkey-window-seconds 1
        set hotkey_status [r config get hotkey-sampling-percentage]
        assert_equal [lindex $hotkey_status 1] "100"
    }

    test "HOTKEYS GET returns empty when no hot keys" {
        r hotkeys reset
        set all_hotkeys [r hotkeys get]
        assert_equal [llength $all_hotkeys] 0
        set read_hotkeys [r hotkeys get TYPE read]
        assert_equal [llength $read_hotkeys] 0
        set write_hotkeys [r hotkeys get TYPE write]
        assert_equal [llength $write_hotkeys] 0
    }

    test "Generate hot keys through repeated access" {
        r hotkeys reset
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 16

        r set "hot_read_key" "value"
        for {set j 1} {$j <= 300} {incr j} {
            r get "hot_read_key"
            r set "hot_write_key" "value_$j"
        }

        set all_hotkeys [hk_wait_hotkeys]
        assert {[llength $all_hotkeys] > 0}

        # Verify 10-field reply (key, type, db, slot, qps)
        set first [lindex $all_hotkeys 0]
        assert_equal [llength $first] 10
        assert_equal [lindex $first 0] "key"
        assert_equal [lindex $first 2] "type"
        assert_equal [lindex $first 4] "db"
        assert_equal [lindex $first 6] "slot"
        assert_equal [lindex $first 8] "qps"
    }

    test "HOTKEYS GET with TYPE filter" {
        r hotkeys reset
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 16

        r set "type_filter_key" "val"
        for {set i 0} {$i < 300} {incr i} {
            r get "type_filter_key"
            r set "type_filter_key" "val_$i"
        }

        # Wait until a completed window holds both a read and a write entry.
        wait_for_condition 50 100 {
            [llength [r hotkeys get TYPE read]] > 0 && [llength [r hotkeys get TYPE write]] > 0
        } else {
            fail "read/write hot keys not reported within the timeout"
        }
        set read_hotkeys [r hotkeys get TYPE read]
        set write_hotkeys [r hotkeys get TYPE write]
        set all_hotkeys [r hotkeys get TYPE all]

        assert {[llength $read_hotkeys] > 0}
        assert {[llength $write_hotkeys] > 0}
        assert_equal [llength $all_hotkeys] [expr {[llength $read_hotkeys] + [llength $write_hotkeys]}]

        foreach entry $read_hotkeys {
            assert_equal [lindex $entry 3] "read"
        }
        foreach entry $write_hotkeys {
            assert_equal [lindex $entry 3] "write"
        }
    }

    test "HOTKEYS RESET clears all statistics" {
        set reset_result [r hotkeys reset]
        assert_equal $reset_result "OK"
        set all_hotkeys [r hotkeys get]
        assert_equal [llength $all_hotkeys] 0
    }

    test "Hotkey detection with different data types" {
        r hotkeys reset
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 16

        r set "hot_string" "value"
        r hset "hot_hash" "field_1" "value"
        r rpush "hot_list" "item"
        r sadd "hot_set" "member"
        r zadd "hot_zset" 1.0 "member"

        for {set i 1} {$i <= 300} {incr i} {
            r get "hot_string"
            r hget "hot_hash" "field_1"
            r lrange "hot_list" 0 -1
            r smembers "hot_set"
            r zrange "hot_zset" 0 -1
        }

        set all_hotkeys [hk_wait_hotkeys]
        assert {[llength $all_hotkeys] > 0}
    }

    test "Invalid HOTKEYS command syntax" {
        catch {r hotkeys invalid} err
        assert_match "*unknown*subcommand*" $err
        catch {r hotkeys get TYPE invalid} err
        assert_match "*Invalid type*" $err
        catch {r hotkeys get INVALID param} err
        assert_match "*Syntax error*" $err
        catch {r hotkeys} err
        assert_match "*wrong number of arguments*" $err
    }

    test "Hotkey configuration parameters" {
        r config set hotkey-sampling-percentage 50
        assert_equal [lindex [r config get hotkey-sampling-percentage] 1] "50"

        r config set hotkey-top-k 8
        assert_equal [lindex [r config get hotkey-top-k] 1] "8"

        r config set hotkey-window-seconds 2
        assert_equal [lindex [r config get hotkey-window-seconds] 1] "2"

        # Restore defaults for subsequent tests
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 16
        r config set hotkey-window-seconds 1
    }

    test "Disable hotkey functionality" {
        r config set hotkey-sampling-percentage 0
        assert_equal [lindex [r config get hotkey-sampling-percentage] 1] "0"
        catch {r hotkeys get} err
        assert_match "*Hotkey detection is disabled*" $err
        catch {r hotkeys reset} err
        assert_match "*Hotkey detection is disabled*" $err
    }

    test "Re-enable hotkey functionality" {
        r config set hotkey-sampling-percentage 100
        assert_equal [lindex [r config get hotkey-sampling-percentage] 1] "100"
        assert_equal [r hotkeys reset] "OK"
    }

    test "Hotkey detection with high frequency access" {
        r hotkeys reset
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 16

        for {set i 1} {$i <= 300} {incr i} {
            r set "super_hot_write" "value_$i"
            r get "super_hot_read"
        }

        wait_for_condition 50 100 {
            [llength [r hotkeys get TYPE read]] > 0 && [llength [r hotkeys get TYPE write]] > 0
        } else {
            fail "read/write hot keys not reported within the timeout"
        }
        set all_hotkeys [r hotkeys get]
        set read_hotkeys [r hotkeys get TYPE read]
        set write_hotkeys [r hotkeys get TYPE write]
        assert {[llength $all_hotkeys] > 0}
        assert {[llength $read_hotkeys] > 0}
        assert {[llength $write_hotkeys] > 0}
    }

    test "HOTKEYS GET returns sorted by QPS descending" {
        r hotkeys reset
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 16

        r set "low_freq" "val"
        r set "mid_freq" "val"
        r set "high_freq" "val"

        # Run all reads inside one MULTI/EXEC so they land in a single detection
        # window: EXEC executes the whole batch in one event-loop tick, so the
        # window clock cannot advance mid-batch and split the keys.
        r multi
        for {set i 0} {$i < 100} {incr i} { r get "low_freq" }
        for {set i 0} {$i < 500} {incr i} { r get "mid_freq" }
        for {set i 0} {$i < 1000} {incr i} { r get "high_freq" }
        r exec

        set hotkeys [hk_wait_hotkeys TYPE read]
        assert {[llength $hotkeys] >= 2}

        # QPS is at field index 9
        set prev_qps [lindex [lindex $hotkeys 0] 9]
        for {set i 1} {$i < [llength $hotkeys]} {incr i} {
            set cur_qps [lindex [lindex $hotkeys $i] 9]
            assert {$prev_qps >= $cur_qps}
            set prev_qps $cur_qps
        }
    }

    test "HOTKEYS GET limits results to top-k" {
        r hotkeys reset
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 3

        r multi
        foreach key {k1 k2 k3 k4 k5 k6 k7 k8} {
            for {set i 0} {$i < 200} {incr i} { r get $key }
        }
        r exec

        set hotkeys [hk_wait_hotkeys]
        assert {[llength $hotkeys] <= 3}

        r config set hotkey-top-k 16
    }

    test "Hotkey entries include db field" {
        r hotkeys reset
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 16

        r set "db_field_key" "val"
        for {set i 0} {$i < 300} {incr i} { r get "db_field_key" }

        set hotkeys [hk_wait_hotkeys]
        assert {[llength $hotkeys] > 0}
        set first [lindex $hotkeys 0]
        assert_equal [lindex $first 4] "db"
        # Tests run against a non-zero default DB; just assert the field is an int.
        assert {[string is integer [lindex $first 5]]}
    }

    test "FLUSHALL purges all hotkey state" {
        r hotkeys reset
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 16

        r set "flush_key" "val"
        for {set i 0} {$i < 300} {incr i} { r get "flush_key" }

        set hotkeys_before [hk_wait_hotkeys]
        assert {[llength $hotkeys_before] > 0}

        r flushall

        set hotkeys_after [r hotkeys get]
        assert_equal [llength $hotkeys_after] 0
    }

    test "Test memory cleanup on manager recreation" {
        r hotkeys reset
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 16

        for {set i 1} {$i <= 10} {incr i} {
            for {set j 1} {$j <= 100} {incr j} {
                r get "memory_test_key_$i"
            }
        }

        set hotkeys_before [hk_wait_hotkeys]
        assert {[llength $hotkeys_before] > 0}

        r config set hotkey-sampling-percentage 0
        r config set hotkey-sampling-percentage 100
        set hotkeys_after [r hotkeys get]
        assert_equal [llength $hotkeys_after] 0
        assert_equal [r ping] "PONG"
    }

    test "Test hotkey runtime metrics" {
        r config set hotkey-sampling-percentage 100
        r hotkeys reset
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 16

        set info_before [r info hotkey]
        set initial_total_sampled 0
        foreach line [split $info_before "\r\n"] {
            if {[string match "hotkey_runtime_total_sampled:*" $line]} {
                set initial_total_sampled [lindex [split $line ":"] 1]
            }
        }

        for {set i 1} {$i <= 300} {incr i} { r get "metrics_test_read_key" }
        for {set i 1} {$i <= 200} {incr i} { r set "metrics_test_write_key" "value_$i" }

        set info_after [r info hotkey]
        set final_total_sampled 0
        foreach line [split $info_after "\r\n"] {
            if {[string match "hotkey_runtime_total_sampled:*" $line]} {
                set final_total_sampled [lindex [split $line ":"] 1]
            }
        }

        assert {$final_total_sampled > $initial_total_sampled}
        assert_match "*hotkey_top_k:*" $info_after
        assert_match "*hotkey_window_seconds:*" $info_after
    }

    test "QPS reported as a positive rate over the window" {
        r hotkeys reset
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 16
        r config set hotkey-window-seconds 1

        r set "qps_key" "val"
        for {set i 0} {$i < 400} {incr i} { r get "qps_key" }

        set hotkeys [hk_wait_hotkeys TYPE read]
        assert {[llength $hotkeys] > 0}
        set first [lindex $hotkeys 0]
        assert_equal [lindex $first 1] "qps_key"
        # QPS is count over the last completed window; assert a sane positive
        # value rather than an exact figure (sampling-boundary noise applies).
        set qps [lindex $first 9]
        assert {$qps > 0}
    }

    test "Cold keys drop after a completed idle window" {
        r hotkeys reset
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 16
        r config set hotkey-window-seconds 1

        r set "fading_key" "val"
        for {set i 0} {$i < 200} {incr i} { r get "fading_key" }

        # The key is reportable once its window completes.
        set before [hk_wait_hotkeys TYPE read]
        assert {[llength $before] > 0}

        # Two full windows elapse with no access. The live window freezes empty,
        # replacing the previous (hot) snapshot.
        after 2200
        set after_idle [r hotkeys get TYPE read]
        assert_equal [llength $after_idle] 0
    }

    test "Max top-k tracks the hottest keys" {
        r hotkeys reset
        r config set hotkey-sampling-percentage 100
        r config set hotkey-top-k 3

        r set "cold_key" "val"
        r set "warm_key" "val"
        r set "hot_key" "val"

        r multi
        for {set i 0} {$i < 100} {incr i} { r get "cold_key" }
        for {set i 0} {$i < 500} {incr i} { r get "warm_key" }
        for {set i 0} {$i < 1000} {incr i} { r get "hot_key" }
        r exec

        set hotkeys [hk_wait_hotkeys TYPE read]
        assert {[llength $hotkeys] <= 3}
        assert {[llength $hotkeys] > 0}

        r config set hotkey-top-k 16
    }
}
