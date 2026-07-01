# Copyright (c) Valkey Contributors
# All rights reserved.
# SPDX-License-Identifier: BSD-3-Clause

start_server {tags {"socket-prioritization"}} {
    
    test {Socket Prioritization: Get/Set Configurations} {
        # Check defaults
        assert_equal 5000 [lindex [r config get event-loop-normal-events-quota-us] 1]
        
        
        # Modify event-loop-normal-events-quota-us
        r config set event-loop-normal-events-quota-us 1000
        assert_equal 1000 [lindex [r config get event-loop-normal-events-quota-us] 1]
        
        # Reset
        r config set event-loop-normal-events-quota-us 5000
    }
    
    test {Socket Prioritization: Event Loop Throttling and Telemetry under small quota} {
        # Set quota to 1 microsecond to force throttling
        r config set event-loop-normal-events-quota-us 1
        
        # Create 250 separate client connections to trigger quota check.
        # In TLS mode, calling PING ensures the TLS handshake completes before the server enters sleep.
        set initial_clients [getInfoProperty [r info clients] connected_clients]
        set clients {}
        for {set i 0} {$i < 250} {incr i} {
            set cl [valkey [srv "host"] [srv "port"] 0 $::tls]
            if {$::tls} {
                $cl ping
            }
            lappend clients $cl
        }
        
        # Open a control client and send DEBUG SLEEP asynchronously to pause the server
        set control_cl [valkey [srv "host"] [srv "port"] 0 $::tls]

        # Polling loop: wait for all 251 client connections to be established on the server before sending SET commands
        wait_for_condition 100 20 {
            [getInfoProperty [r info clients] connected_clients] >= $initial_clients + 251
        } else {
            fail "Timeout waiting for clients to connect"
        }

        r config resetstat

        $control_cl write "*3\r\n\$5\r\nDEBUG\r\n\$5\r\nSLEEP\r\n\$3\r\n1.0\r\n"
        $control_cl flush
        
        # Write 1KB payload command to all 250 clients while the server is sleeping.
        # This forces all 250 events to accumulate concurrently in the OS kernel's epoll ready list.
        set val [string repeat "x" 1024]
        set single_cmd "*3\r\n\$3\r\nSET\r\n\$7\r\npipekey\r\n\$1024\r\n$val\r\n"
        foreach cl $clients {
            $cl write $single_cmd
            $cl flush
        }
        
        # Polling loop: wait for the server to wake up from sleep and process all 250 accumulated normal events
        wait_for_condition 200 50 {
            [getInfoProperty [r info stats] event_loop_normal_events_processed_total] >= 250
        } else {
            fail "Timeout waiting for server to process accumulated events"
        }
        
        # Read response from all of them
        foreach cl $clients {
            $cl read
            $cl close
        }
        
        # Clean up the control client
        $control_cl read
        $control_cl close
        
        # Get info stats
        set info [r info stats]
        
        # Extract our telemetry metrics
        regexp {event_loop_normal_events_deferred_total:(\d+)} $info -> throttled_events
        regexp {event_loop_normal_events_deferred_cycles_total:(\d+)} $info -> limit_exceeded
        regexp {event_loop_normal_events_processed_total:(\d+)} $info -> normal_processed
        regexp {event_loop_priority_events_processed_total:(\d+)} $info -> priority_processed
        
        # Verify that because the quota was 1us and we forced 250 concurrent client events,
        # we definitely exceeded it and throttled normal events!
        assert {$throttled_events > 0}
        assert {$limit_exceeded > 0}
        assert {$normal_processed > 0}
        assert {$priority_processed >= 0}
        
        # Reset quota to default
        r config set event-loop-normal-events-quota-us 5000
    } {OK} {needs:debug external:skip}

    test {Socket Prioritization: CLIENT LIST and CLIENT KILL QOS filter} {
        set c1 [valkey_client]
        $c1 client setname qostestclient

        # By default client is normal priority
        set res [r client list qos normal-priority name qostestclient]
        assert_match "*name=qostestclient*qos=normal-priority*" $res

        set res_high [r client list qos high-priority name qostestclient]
        assert_equal "" $res_high

        # Test invalid qos argument
        assert_error "*Unknown qos*" {r client list qos invalid_qos}

        # Kill client by qos
        set killed [r client kill qos normal-priority name qostestclient]
        assert_equal 1 $killed
        assert_error "*I/O error*" {$c1 ping}
        catch {$c1 close}
    }

    test {Socket Prioritization: Event Loop Processed Counters in INFO stats} {
        set info [r info stats]
        assert_match "*event_loop_priority_events_processed_total:*" $info
        assert_match "*event_loop_normal_events_processed_total:*" $info

        set initial_normal [getInfoProperty $info event_loop_normal_events_processed_total]
        r ping
        r ping
        set info [r info stats]
        set new_normal [getInfoProperty $info event_loop_normal_events_processed_total]
        assert {$new_normal > $initial_normal}

        r config resetstat
        set info [r info stats]
        # Processing commands over the normal connection increments event_loop_normal_events_processed_total by 1
        assert_lessthan_equal [getInfoProperty $info event_loop_normal_events_processed_total] 1
        assert_equal 0 [getInfoProperty $info event_loop_priority_events_processed_total]
    }
}
