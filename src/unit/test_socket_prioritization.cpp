/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/socket.h>
#include <unistd.h>

extern "C" {
#include "ae.h"
#include "connection.h"
#include "server.h"
}

class SocketPrioritizationTest : public ::testing::Test {
  protected:
    void SetUp() override {
        /* Initialize minimal server fields needed to prevent crashes in logging/connection layer */
        server.logfile = strdup("");
        server.syslog_enabled = 0;

        /* Initialize connection types registry ONCE */
        static bool conn_types_initialized = false;
        if (!conn_types_initialized) {
            connTypeInitialize();
            conn_types_initialized = true;
        }

        /* Initialize minimal server fields needed for tests */
        server.event_loop_normal_events_quota_us = 5000;
        server.el = aeCreateEventLoop(1024);
    }

    void TearDown() override {
        if (server.el) {
            aeDeleteEventLoop(server.el);
            server.el = nullptr;
        }
        if (server.logfile) {
            free(server.logfile);
            server.logfile = nullptr;
        }
    }
};

TEST_F(SocketPrioritizationTest, EventLoopInitialization) {
    ASSERT_NE(server.el, nullptr);
    EXPECT_EQ(server.el->normal_events_deferred_last_cycle, 0);
    EXPECT_EQ(server.el->normal_events_quota_us, 5000LL);
    EXPECT_EQ(server.el->stats_normal_events_deferred_total, 0LL);
    EXPECT_EQ(server.el->stats_normal_events_deferred_cycles_total, 0LL);
    EXPECT_STREQ(server.el->stats_normal_events_deferred_last_reason, "none");
    EXPECT_EQ(server.el->stats_priority_events_processed_total, 0ULL);
    EXPECT_EQ(server.el->stats_normal_events_processed_total, 0ULL);
}

TEST_F(SocketPrioritizationTest, SetFileEventPriority) {
    ASSERT_NE(server.el, nullptr);

    /* Use a real open FD (pipe) to avoid EBADF in epoll/kqueue */
    int fds[2];
    int ret = pipe(fds);
    ASSERT_EQ(ret, 0);
    int fd = fds[0];

    /* 1. Register a mock file event with NORMAL priority eagerly */
    ret = aeCreateFileEvent(server.el, fd, AE_READABLE, [](aeEventLoop *, int, void *, int) {}, nullptr, AE_PRIORITY_NORMAL);
    ASSERT_EQ(ret, AE_OK);

    /* Default priority should be normal */
    EXPECT_EQ(server.el->events[fd].priority, AE_PRIORITY_NORMAL);

    /* Set to high dynamically */
    aeSetFileEventPriority(server.el, fd, AE_PRIORITY_HIGH);
    EXPECT_EQ(server.el->events[fd].priority, AE_PRIORITY_HIGH);

    aeDeleteFileEvent(server.el, fd, AE_READABLE);

    /* 2. Register a mock file event with HIGH priority eagerly */
    ret = aeCreateFileEvent(server.el, fd, AE_READABLE, [](aeEventLoop *, int, void *, int) {}, nullptr, AE_PRIORITY_HIGH);
    ASSERT_EQ(ret, AE_OK);
    EXPECT_EQ(server.el->events[fd].priority, AE_PRIORITY_HIGH);

    aeDeleteFileEvent(server.el, fd, AE_READABLE);
    close(fds[0]);
    close(fds[1]);
}

TEST_F(SocketPrioritizationTest, ConnectionPriorityMetadata) {
    /* Create a socket pair to test with real FDs */
    int sv[2];
    int ret = socketpair(AF_UNIX, SOCK_STREAM, 0, sv);
    ASSERT_EQ(ret, 0);

    /* Wrap in a connection object (using TCP connection type) */
    connection *conn = connCreate(connectionTypeTcp());
    ASSERT_NE(conn, nullptr);

    /* Associate FD */
    conn->fd = sv[0];
    conn->state = CONN_STATE_CONNECTED;

    /* Default priority should be normal */
    EXPECT_EQ(connGetPriority(conn), CONN_PRIORITY_NORMAL);

    /* Set to High */
    connSetPriority(conn, CONN_PRIORITY_HIGH);
    EXPECT_EQ(connGetPriority(conn), CONN_PRIORITY_HIGH);

    /* Clean up */
    connClose(conn); /* This will close sv[0] */
    close(sv[1]);
}

TEST_F(SocketPrioritizationTest, ConnectionPriorityPropagationToEventLoop) {
    int sv[2];
    int ret = socketpair(AF_UNIX, SOCK_STREAM, 0, sv);
    ASSERT_EQ(ret, 0);

    connection *conn = connCreate(connectionTypeTcp());
    ASSERT_NE(conn, nullptr);
    conn->fd = sv[0];
    conn->state = CONN_STATE_CONNECTED;

    /* Set connection priority to High */
    connSetPriority(conn, CONN_PRIORITY_HIGH);

    /* Register read handler (this will call aeCreateFileEvent under the hood) */
    ret = connSetReadHandler(conn, [](connection *) {});
    ASSERT_EQ(ret, C_OK);

    /* Verify that the file event priority in the event loop was automatically set to HIGH! */
    EXPECT_EQ(server.el->events[conn->fd].priority, AE_PRIORITY_HIGH);

    /* Change connection priority back to Normal */
    connSetPriority(conn, CONN_PRIORITY_NORMAL);

    /* Re-register handler to trigger update */
    ret = connSetReadHandler(conn, [](connection *) {});
    ASSERT_EQ(ret, C_OK);
    EXPECT_EQ(server.el->events[conn->fd].priority, AE_PRIORITY_NORMAL);

    connClose(conn);
    close(sv[1]);
}

TEST_F(SocketPrioritizationTest, ListenerPriorityPropagationToEventLoop) {
    int sv[2];
    int ret = socketpair(AF_UNIX, SOCK_STREAM, 0, sv);
    ASSERT_EQ(ret, 0);

    connListener listener = {};
    listener.fd[0] = sv[0];
    listener.count = 1;

    /* Set listener priority to High */
    listener.priority = CONN_PRIORITY_HIGH;

    /* Register accept handler (this calls aeCreateFileEvent under the hood) */
    ret = createSocketAcceptHandler(&listener, [](aeEventLoop *, int, void *, int) {});
    ASSERT_EQ(ret, C_OK);

    /* Verify that the file event priority in the event loop was set to HIGH */
    EXPECT_EQ(server.el->events[sv[0]].priority, AE_PRIORITY_HIGH);

    /* Change listener priority back to Normal */
    listener.priority = CONN_PRIORITY_NORMAL;

    /* Re-register accept handler to trigger update */
    ret = createSocketAcceptHandler(&listener, [](aeEventLoop *, int, void *, int) {});
    ASSERT_EQ(ret, C_OK);
    EXPECT_EQ(server.el->events[sv[0]].priority, AE_PRIORITY_NORMAL);

    aeDeleteFileEvent(server.el, sv[0], AE_READABLE);
    close(sv[0]);
    close(sv[1]);
}


TEST_F(SocketPrioritizationTest, NormalEventsQuotaBatching) {
    ASSERT_NE(server.el, nullptr);
    server.el->normal_events_quota_us = 1; /* 1 microsecond quota */

    const int total_events = 85;
    int fds[total_events][2];
    int processed_count = 0;

    for (int i = 0; i < total_events; i++) {
        ASSERT_EQ(pipe(fds[i]), 0);
        ASSERT_GT(write(fds[i][1], "x", 1), 0);
        ASSERT_EQ(aeCreateFileEvent(server.el, fds[i][0], AE_READABLE, [](aeEventLoop *, int, void *clientData, int) {
                                        int *cnt = (int*)clientData;
                                        (*cnt)++;
                                        if (*cnt == 1) {
                                            usleep(50); /* Sleep 50us on first event to guarantee exceeding 1us quota */
                                        } }, &processed_count, AE_PRIORITY_NORMAL), AE_OK);
    }

    aeProcessEvents(server.el, AE_ALL_EVENTS | AE_DONT_WAIT);

    /* Because quota check happens every 64 normal events (at index 63), exactly 63 events should be processed
     * before the quota check fires and defers the remaining 22 events. */
    EXPECT_EQ(processed_count, 63);
    EXPECT_EQ(server.el->normal_events_deferred_last_cycle, 1);
    EXPECT_EQ(server.el->stats_normal_events_deferred_total, 22LL);
    EXPECT_STREQ(server.el->stats_normal_events_deferred_last_reason, "time_quota_exceeded");
    EXPECT_EQ(server.el->stats_normal_events_processed_total, 63ULL);
    EXPECT_EQ(server.el->stats_priority_events_processed_total, 0ULL);

    for (int i = 0; i < total_events; i++) {
        aeDeleteFileEvent(server.el, fds[i][0], AE_READABLE);
        close(fds[i][0]);
        close(fds[i][1]);
    }
}

TEST_F(SocketPrioritizationTest, EventLoopProcessedCounters) {
    ASSERT_NE(server.el, nullptr);

    int fds_high[2];
    int fds_normal[2];
    ASSERT_EQ(pipe(fds_high), 0);
    ASSERT_EQ(pipe(fds_normal), 0);

    ASSERT_GT(write(fds_high[1], "h", 1), 0);
    ASSERT_GT(write(fds_normal[1], "n", 1), 0);

    ASSERT_EQ(aeCreateFileEvent(server.el, fds_high[0], AE_READABLE, [](aeEventLoop *, int fd, void *, int) {
                                    char buf[10];
                                    ASSERT_GT(read(fd, buf, 1), 0); }, nullptr, AE_PRIORITY_HIGH), AE_OK);

    ASSERT_EQ(aeCreateFileEvent(server.el, fds_normal[0], AE_READABLE, [](aeEventLoop *, int fd, void *, int) {
                                    char buf[10];
                                    ASSERT_GT(read(fd, buf, 1), 0); }, nullptr, AE_PRIORITY_NORMAL), AE_OK);

    aeProcessEvents(server.el, AE_ALL_EVENTS | AE_DONT_WAIT);

    EXPECT_EQ(server.el->stats_priority_events_processed_total, 1ULL);
    EXPECT_EQ(server.el->stats_normal_events_processed_total, 1ULL);

    aeDeleteFileEvent(server.el, fds_high[0], AE_READABLE);
    aeDeleteFileEvent(server.el, fds_normal[0], AE_READABLE);
    close(fds_high[0]);
    close(fds_high[1]);
    close(fds_normal[0]);
    close(fds_normal[1]);
}

TEST_F(SocketPrioritizationTest, DeletedEventCountingPrecision) {
    ASSERT_NE(server.el, nullptr);

    int fd1[2];
    int fd2[2];
    ASSERT_EQ(pipe(fd1), 0);
    ASSERT_EQ(pipe(fd2), 0);

    ASSERT_GT(write(fd1[1], "1", 1), 0);
    ASSERT_GT(write(fd2[1], "2", 1), 0);

    server.el->stats_priority_events_processed_total = 0;

    struct TestContext {
        aeEventLoop *el;
        int target_fd;
    } ctx = {server.el, fd2[0]};

    ASSERT_EQ(aeCreateFileEvent(server.el, fd1[0], AE_READABLE, [](aeEventLoop *el, int fd, void *clientData, int) {
                                    char buf[10];
                                    ASSERT_GT(read(fd, buf, 1), 0);
                                    TestContext *c = (TestContext *)clientData;
                                    aeDeleteFileEvent(el, c->target_fd, AE_READABLE); }, &ctx, AE_PRIORITY_HIGH), AE_OK);

    ASSERT_EQ(aeCreateFileEvent(server.el, fd2[0], AE_READABLE, [](aeEventLoop *, int fd, void *, int) {
                                    char buf[10];
                                    ASSERT_GT(read(fd, buf, 1), 0); }, nullptr, AE_PRIORITY_HIGH), AE_OK);

    aeProcessEvents(server.el, AE_ALL_EVENTS | AE_DONT_WAIT);

    /* Because fd1's handler deleted fd2 before fd2 could be processed, only 1 event callback actually fired. */
    EXPECT_EQ(server.el->stats_priority_events_processed_total, 1ULL);

    aeDeleteFileEvent(server.el, fd1[0], AE_READABLE);
    aeDeleteFileEvent(server.el, fd2[0], AE_READABLE);
    close(fd1[0]);
    close(fd1[1]);
    close(fd2[0]);
    close(fd2[1]);
}
