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

/* Static tracking for preemption test callbacks */
static int g_execution_order[1024];
static int g_execution_count = 0;

static void testNormalEventCallback(aeEventLoop *el, int fd, void *privdata, int mask) {
    UNUSED(el);
    UNUSED(mask);
    UNUSED(privdata);
    if (g_execution_count < 1024) {
        g_execution_order[g_execution_count++] = fd;
    }
    /* Read 1 byte from pipe to clear the event */
    char buf[1];
    if (read(fd, buf, 1) < 0) {
        /* Ignore read error */
    }
}

static void testHighPriorityEventCallback(aeEventLoop *el, int fd, void *privdata, int mask) {
    UNUSED(el);
    UNUSED(mask);
    UNUSED(privdata);
    if (g_execution_count < 1024) {
        /* Use 999 to identify high priority execution */
        g_execution_order[g_execution_count++] = 999;
    }
    char buf[1];
    if (read(fd, buf, 1) < 0) {
        /* Ignore read error */
    }
}

static int g_hp_pipe2_write_fd = -1;
static int g_normal_cb_count = 0;
static void testNormalEventCallbackMaskCheck(aeEventLoop *el, int fd, void *privdata, int mask) {
    testNormalEventCallback(el, fd, privdata, mask);
    g_normal_cb_count++;
    /* Sleep > 1000 us on 3rd normal event (j = 2) and trigger 2nd HP pipe so (itr_cnt & 3) == 0 check at j = 4 polls hp_el */
    if (g_normal_cb_count == 3 && g_hp_pipe2_write_fd != -1) {
        usleep(1500);
        char c = 'x';
        if (write(g_hp_pipe2_write_fd, &c, 1) < 0) {
        }
    }
}

static void testLevelTriggeredCallback(aeEventLoop *el, int fd, void *privdata, int mask) {
    UNUSED(el);
    UNUSED(mask);
    if (privdata) {
        int *serve_counts = (int *)privdata;
        serve_counts[0]++;
    }
    if (g_execution_count < 1024) {
        g_execution_order[g_execution_count++] = fd;
    }
    /* Read only 1 byte per execution to test level-triggered behavior (if more data in buffer, fd remains readable) */
    char buf[1];
    if (read(fd, buf, 1) < 0) {
        /* Ignore read error */
    }
}

static void dummyConnectionHandler(struct connection *conn) {
    UNUSED(conn);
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

        server.el = aeCreateEventLoop(1024);
        server.hp_el = aeCreateEventLoop(1024);
        if (server.el && server.hp_el) {
            aeLinkHighPriorityEventLoop(server.el, server.hp_el);
        }
        g_execution_count = 0;
    }

    void TearDown() override {
        if (server.el) {
            aeDeleteEventLoop(server.el);
            server.el = NULL;
        }
        if (server.hp_el) {
            aeDeleteEventLoop(server.hp_el);
            server.hp_el = NULL;
        }
        if (server.logfile) {
            free(server.logfile);
            server.logfile = NULL;
        }
    }
};

TEST_F(SocketPrioritizationTest, EventLoopDualInitialization) {
    ASSERT_NE(server.el, (aeEventLoop *)NULL);
    ASSERT_NE(server.hp_el, (aeEventLoop *)NULL);
    EXPECT_EQ(server.el->hp_event_loop, server.hp_el);
    EXPECT_EQ(server.hp_el->hp_event_loop, (aeEventLoop *)NULL);
}

class SocketPrioritizationConnTest : public SocketPrioritizationTest, public ::testing::WithParamInterface<int> {};

TEST_P(SocketPrioritizationConnTest, ConnectionPriorityMetadataAndHelpers) {
    ConnectionType *ct = connectionByType(GetParam());
    if (ct == NULL) return;
    connection *conn = connCreate(ct);
    ASSERT_NE(conn, (connection *)NULL);

    /* Default priority should be normal */
    EXPECT_EQ(connGetPriority(conn), CONN_PRIORITY_NORMAL);

    /* Update metadata when fd is not yet set (-1) */
    connSetPriority(conn, CONN_PRIORITY_HIGH);
    EXPECT_EQ(connGetPriority(conn), CONN_PRIORITY_HIGH);

    connSetPriority(conn, CONN_PRIORITY_NORMAL);
    EXPECT_EQ(connGetPriority(conn), CONN_PRIORITY_NORMAL);

    conn->state = CONN_STATE_NONE;
    connClose(conn);
}

TEST_P(SocketPrioritizationConnTest, DynamicPriorityUpdateOnActiveConnection) {
    ConnectionType *ct = connectionByType(GetParam());
    if (ct == NULL) return;
    int fds[2];
    int ret = pipe(fds);
    ASSERT_EQ(ret, 0);
    int read_fd = fds[0];
    int write_fd = fds[1];

    connection *conn = connCreate(ct);
    ASSERT_NE(conn, (connection *)NULL);
    conn->fd = read_fd;

    /* Set a read handler while priority is normal */
    ret = connSetReadHandler(conn, dummyConnectionHandler);
    EXPECT_EQ(ret, C_OK);

    /* Event should exist in normal loop, but not in high priority loop */
    EXPECT_NE(aeGetFileEvents(server.el, read_fd) & AE_READABLE, 0);
    EXPECT_EQ(aeGetFileEvents(server.hp_el, read_fd) & AE_READABLE, 0);

    /* Dynamically upgrade connection to high priority */
    connSetPriority(conn, CONN_PRIORITY_HIGH);
    EXPECT_EQ(connGetPriority(conn), CONN_PRIORITY_HIGH);
    EXPECT_EQ(aeGetFileEvents(server.el, read_fd) & AE_READABLE, 0);
    EXPECT_NE(aeGetFileEvents(server.hp_el, read_fd) & AE_READABLE, 0);

    /* Dynamically downgrade connection back to normal priority */
    connSetPriority(conn, CONN_PRIORITY_NORMAL);
    EXPECT_EQ(connGetPriority(conn), CONN_PRIORITY_NORMAL);
    EXPECT_NE(aeGetFileEvents(server.el, read_fd) & AE_READABLE, 0);
    EXPECT_EQ(aeGetFileEvents(server.hp_el, read_fd) & AE_READABLE, 0);

    conn->state = CONN_STATE_NONE;
    connClose(conn);
    close(write_fd);
}

TEST_F(SocketPrioritizationTest, PreemptionOfNormalEventsByHighPriorityLoop) {
    int normal_pipes[2][2];
    int hp_pipe[2];
    int i;
    int ret;

    for (i = 0; i < 2; i++) {
        ret = pipe(normal_pipes[i]);
        ASSERT_EQ(ret, 0);
        /* Set non-blocking */
        fcntl(normal_pipes[i][0], F_SETFL, O_NONBLOCK);
        fcntl(normal_pipes[i][1], F_SETFL, O_NONBLOCK);
    }
    ret = pipe(hp_pipe);
    ASSERT_EQ(ret, 0);
    fcntl(hp_pipe[0], F_SETFL, O_NONBLOCK);
    fcntl(hp_pipe[1], F_SETFL, O_NONBLOCK);

    /* Register normal events on server.el */
    ret = aeCreateFileEvent(server.el, normal_pipes[0][0], AE_READABLE, testNormalEventCallback, NULL);
    EXPECT_EQ(ret, AE_OK);
    ret = aeCreateFileEvent(server.el, normal_pipes[1][0], AE_READABLE, testNormalEventCallback, NULL);
    EXPECT_EQ(ret, AE_OK);

    /* Register high priority event on server.hp_el */
    ret = aeCreateFileEvent(server.hp_el, hp_pipe[0], AE_READABLE, testHighPriorityEventCallback, NULL);
    EXPECT_EQ(ret, AE_OK);

    /* Write 1 byte to all pipes so they fire */
    char c = 'x';
    if (write(normal_pipes[0][1], &c, 1) < 0) {
    }
    if (write(normal_pipes[1][1], &c, 1) < 0) {
    }
    if (write(hp_pipe[1], &c, 1) < 0) {
    }

    /* Ensure more than HP_EVENTS_POLL_CHECK_EVERY_US (1000 us) has elapsed for hp_event_loop->last_poll_us */
    server.hp_el->last_poll_us = 0;

    g_execution_count = 0;
    /* Process events on main event loop. At iteration j = 0, PROCESS_HP_EVENTS_IF_NEEDED will trigger
     * polling of server.hp_el and execute testHighPriorityEventCallback before processing the normal events! */
    aeProcessEvents(server.el, AE_FILE_EVENTS | AE_DONT_WAIT);

    /* Verify that high priority event (id 999) executed first due to preemption */
    ASSERT_GE(g_execution_count, 1);
    EXPECT_EQ(g_execution_order[0], 999);

    /* Cleanup events and file descriptors */
    aeDeleteFileEvent(server.el, normal_pipes[0][0], AE_READABLE);
    aeDeleteFileEvent(server.el, normal_pipes[1][0], AE_READABLE);
    aeDeleteFileEvent(server.hp_el, hp_pipe[0], AE_READABLE);

    for (i = 0; i < 2; i++) {
        close(normal_pipes[i][0]);
        close(normal_pipes[i][1]);
    }
    close(hp_pipe[0]);
    close(hp_pipe[1]);
}

TEST_F(SocketPrioritizationTest, QoSCommandParsingAndNames) {
    EXPECT_EQ(getClientQoSByName((char *)"normal"), CONN_PRIORITY_NORMAL);
    EXPECT_EQ(getClientQoSByName((char *)"prioritized"), CONN_PRIORITY_HIGH);
    EXPECT_EQ(getClientQoSByName((char *)"invalid-qos"), -1);
    EXPECT_STREQ(getClientQoSName(CONN_PRIORITY_NORMAL), "normal");
    EXPECT_STREQ(getClientQoSName(CONN_PRIORITY_HIGH), "prioritized");
}

static void testHighPriorityWriteCallback(struct connection *conn) {
    if (g_execution_count < 1024) {
        g_execution_order[g_execution_count++] = 999;
    }
    connSetWriteHandler(conn, NULL);
}

TEST_P(SocketPrioritizationConnTest, WriteHandlerPriorityPreemption) {
    ConnectionType *ct = connectionByType(GetParam());
    if (ct == NULL) return;
    int normal_pipe[2];
    int hp_pipe[2];
    int ret;

    ret = pipe(normal_pipe);
    ASSERT_EQ(ret, 0);
    fcntl(normal_pipe[0], F_SETFL, O_NONBLOCK);
    fcntl(normal_pipe[1], F_SETFL, O_NONBLOCK);

    ret = pipe(hp_pipe);
    ASSERT_EQ(ret, 0);
    fcntl(hp_pipe[0], F_SETFL, O_NONBLOCK);
    fcntl(hp_pipe[1], F_SETFL, O_NONBLOCK);

    connection *hp_conn = connCreate(ct);
    ASSERT_NE(hp_conn, (connection *)NULL);
    hp_conn->state = CONN_STATE_CONNECTED;
    hp_conn->fd = hp_pipe[1];
    connSetPriority(hp_conn, CONN_PRIORITY_HIGH);

    /* Register normal read event on server.el */
    ret = aeCreateFileEvent(server.el, normal_pipe[0], AE_READABLE, testNormalEventCallback, NULL);
    EXPECT_EQ(ret, AE_OK);

    /* Register high priority write event on server.hp_el via connection wrapper */
    ret = connSetWriteHandler(hp_conn, testHighPriorityWriteCallback);
    EXPECT_EQ(ret, C_OK);

    char c = 'w';
    if (write(normal_pipe[1], &c, 1) < 0) {
    }

    server.hp_el->last_poll_us = 0;
    g_execution_count = 0;
    aeProcessEvents(server.el, AE_FILE_EVENTS | AE_DONT_WAIT);

    ASSERT_GE(g_execution_count, 1);
    EXPECT_EQ(g_execution_order[0], 999);

    aeDeleteFileEvent(server.el, normal_pipe[0], AE_READABLE);
    hp_conn->state = CONN_STATE_NONE;
    connClose(hp_conn);
    close(normal_pipe[0]);
    close(normal_pipe[1]);
    close(hp_pipe[0]);
}

TEST_F(SocketPrioritizationTest, MultiIterationPreemptionCheckMask) {
    /* Verify that PROCESS_HP_EVENTS_IF_NEEDED checks hp_el on iterations where (itr_cnt & 3) == 0 */
    int normal_pipes[5][2];
    int hp_pipe[2];
    int hp_pipe2[2];
    int i, ret;

    for (i = 0; i < 5; i++) {
        ret = pipe(normal_pipes[i]);
        ASSERT_EQ(ret, 0);
        fcntl(normal_pipes[i][0], F_SETFL, O_NONBLOCK);
        fcntl(normal_pipes[i][1], F_SETFL, O_NONBLOCK);
    }
    ret = pipe(hp_pipe);
    ASSERT_EQ(ret, 0);
    fcntl(hp_pipe[0], F_SETFL, O_NONBLOCK);
    fcntl(hp_pipe[1], F_SETFL, O_NONBLOCK);

    ret = pipe(hp_pipe2);
    ASSERT_EQ(ret, 0);
    fcntl(hp_pipe2[0], F_SETFL, O_NONBLOCK);
    fcntl(hp_pipe2[1], F_SETFL, O_NONBLOCK);

    for (i = 0; i < 5; i++) {
        ret = aeCreateFileEvent(server.el, normal_pipes[i][0], AE_READABLE, testNormalEventCallbackMaskCheck, NULL);
        EXPECT_EQ(ret, AE_OK);
    }
    ret = aeCreateFileEvent(server.hp_el, hp_pipe[0], AE_READABLE, testHighPriorityEventCallback, NULL);
    EXPECT_EQ(ret, AE_OK);
    ret = aeCreateFileEvent(server.hp_el, hp_pipe2[0], AE_READABLE, testHighPriorityEventCallback, NULL);
    EXPECT_EQ(ret, AE_OK);

    char c = 'z';
    for (i = 0; i < 5; i++) {
        if (write(normal_pipes[i][1], &c, 1) < 0) {
        }
    }
    if (write(hp_pipe[1], &c, 1) < 0) {
    }

    g_hp_pipe2_write_fd = hp_pipe2[1];
    g_normal_cb_count = 0;
    server.hp_el->last_poll_us = 0;
    g_execution_count = 0;

    aeProcessEvents(server.el, AE_FILE_EVENTS | AE_DONT_WAIT);

    ASSERT_EQ(g_execution_count, 7);
    /* At iteration 0 (j = 0), hp_event_loop preempted */
    EXPECT_EQ(g_execution_order[0], 999);
    EXPECT_NE(g_execution_order[1], 999);
    EXPECT_NE(g_execution_order[2], 999);
    EXPECT_NE(g_execution_order[3], 999);
    EXPECT_NE(g_execution_order[4], 999);
    /* At iteration 4 ((j & 3) == 0 after >1000us elapsed), hp_event_loop is checked and serviced again on later masked iteration */
    EXPECT_EQ(g_execution_order[5], 999);
    EXPECT_NE(g_execution_order[6], 999);

    g_hp_pipe2_write_fd = -1;

    for (i = 0; i < 5; i++) {
        aeDeleteFileEvent(server.el, normal_pipes[i][0], AE_READABLE);
        close(normal_pipes[i][0]);
        close(normal_pipes[i][1]);
    }
    aeDeleteFileEvent(server.hp_el, hp_pipe[0], AE_READABLE);
    close(hp_pipe[0]);
    close(hp_pipe[1]);
    aeDeleteFileEvent(server.hp_el, hp_pipe2[0], AE_READABLE);
    close(hp_pipe2[0]);
    close(hp_pipe2[1]);
}

TEST_F(SocketPrioritizationTest, LevelTriggeredEventsFairnessAndOrdering) {
    const int NUM_FDS = 20;
    const int BYTES_PER_FD = 5;
    int pipes[NUM_FDS][2];
    int counts[NUM_FDS];
    int i, ret;

    g_execution_count = 0;
    for (i = 0; i < NUM_FDS; i++) {
        counts[i] = 0;
        ret = pipe(pipes[i]);
        ASSERT_EQ(ret, 0);
        fcntl(pipes[i][0], F_SETFL, O_NONBLOCK);
        fcntl(pipes[i][1], F_SETFL, O_NONBLOCK);

        ret = aeCreateFileEvent(server.hp_el, pipes[i][0], AE_READABLE, testLevelTriggeredCallback, &counts[i]);
        EXPECT_EQ(ret, AE_OK);

        char data[BYTES_PER_FD] = {'a', 'b', 'c', 'd', 'e'};
        if (write(pipes[i][1], data, BYTES_PER_FD) < 0) {
        }
    }

    /* Run iterations until all FDs drain their BYTES_PER_FD bytes */
    int max_iterations = NUM_FDS * BYTES_PER_FD + 50;
    for (int iter = 0; iter < max_iterations; iter++) {
        int total_served = 0;
        for (i = 0; i < NUM_FDS; i++) total_served += counts[i];
        if (total_served >= NUM_FDS * BYTES_PER_FD) break;

        aeProcessEvents(server.hp_el, AE_FILE_EVENTS | AE_DONT_WAIT);
    }

    /* Verify all FDs were served exactly BYTES_PER_FD times without any level-triggered event being lost or starved */
    for (i = 0; i < NUM_FDS; i++) {
        EXPECT_EQ(counts[i], BYTES_PER_FD);
        aeDeleteFileEvent(server.hp_el, pipes[i][0], AE_READABLE);
        close(pipes[i][0]);
        close(pipes[i][1]);
    }
}

TEST_F(SocketPrioritizationTest, LevelTriggeredBatchProcessingAndStarvationPrevention) {
    const int NUM_FDS = 20;
    int pipes[NUM_FDS][2];
    int counts[NUM_FDS];
    int i, ret;

    g_execution_count = 0;
    for (i = 0; i < NUM_FDS; i++) {
        counts[i] = 0;
        ret = pipe(pipes[i]);
        ASSERT_EQ(ret, 0);
        fcntl(pipes[i][0], F_SETFL, O_NONBLOCK);
        fcntl(pipes[i][1], F_SETFL, O_NONBLOCK);
    }

    /* 1. Register Head FDs (0..6) with 3 bytes (unprocessed at the head) and Tail FDs (14..19) with 5 bytes */
    for (i = 0; i <= 6; i++) {
        ret = aeCreateFileEvent(server.hp_el, pipes[i][0], AE_READABLE, testLevelTriggeredCallback, &counts[i]);
        EXPECT_EQ(ret, AE_OK);
        char data[3] = {'h', 'e', 'a'};
        if (write(pipes[i][1], data, 3) < 0) {
        }
    }
    for (i = 14; i <= 19; i++) {
        ret = aeCreateFileEvent(server.hp_el, pipes[i][0], AE_READABLE, testLevelTriggeredCallback, &counts[i]);
        EXPECT_EQ(ret, AE_OK);
        char data[5] = {'t', 'a', 'i', 'l', 's'};
        if (write(pipes[i][1], data, 5) < 0) {
        }
    }

    /* Process batch 1: Head and Tail FDs each fire once (reading 1 byte due to level trigger) */
    aeProcessEvents(server.hp_el, AE_FILE_EVENTS | AE_DONT_WAIT);
    for (i = 0; i <= 6; i++) EXPECT_GE(counts[i], 1);
    for (i = 14; i <= 19; i++) EXPECT_GE(counts[i], 1);

    /* 2. Register Middle FDs (7..13) with 3 bytes (new events in the middle while head/tail have remaining level-triggered data) */
    for (i = 7; i <= 13; i++) {
        ret = aeCreateFileEvent(server.hp_el, pipes[i][0], AE_READABLE, testLevelTriggeredCallback, &counts[i]);
        EXPECT_EQ(ret, AE_OK);
        char data[3] = {'m', 'i', 'd'};
        if (write(pipes[i][1], data, 3) < 0) {
        }
    }

    /* Process remaining batches until all buffers across all groups are completely drained */
    for (int iter = 0; iter < 200; iter++) {
        int total_served = 0;
        for (i = 0; i < NUM_FDS; i++) total_served += counts[i];
        /* 7 head FDs x 3 + 7 middle FDs x 3 + 6 tail FDs x 5 = 21 + 21 + 30 = 72 total bytes */
        if (total_served >= 72) break;

        aeProcessEvents(server.hp_el, AE_FILE_EVENTS | AE_DONT_WAIT);
    }

    /* Verify every single FD across head (unprocessed), middle (new), and tail (level-triggered remaining data) was fully served */
    for (i = 0; i <= 6; i++) EXPECT_EQ(counts[i], 3);
    for (i = 7; i <= 13; i++) EXPECT_EQ(counts[i], 3);
    for (i = 14; i <= 19; i++) EXPECT_EQ(counts[i], 5);

    for (i = 0; i < NUM_FDS; i++) {
        aeDeleteFileEvent(server.hp_el, pipes[i][0], AE_READABLE);
        close(pipes[i][0]);
        close(pipes[i][1]);
    }
}

INSTANTIATE_TEST_SUITE_P(
    ConnTypes,
    SocketPrioritizationConnTest,
    ::testing::Values(CONN_TYPE_SOCKET, CONN_TYPE_TLS));
