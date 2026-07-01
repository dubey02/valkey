#include "server.h"

/* ---------------------------------------------------------------------------
 * Frozen-window QPS accounting
 *
 * Each Space-Saving summary accumulates exact integer counts during a fixed
 * window of `hotkey-window-seconds`. When a window boundary is crossed (checked
 * lazily on every observe and on HOTKEYS GET, anchored to the monotonic clock),
 * the live summary is *frozen* into an immutable snapshot and a fresh window
 * starts empty. HOTKEYS GET reports the last fully-completed window only, so:
 *
 *   - the reported QPS is never the partial, in-progress window divided by a
 *     full window length (which would understate the rate), and
 *   - it is robust to cron jitter / slow commands, since rotation is driven by
 *     real elapsed time, not by a nominal timer tick.
 *
 *   qps = (count - error/2) * (100 / sampling_ratio) / window_seconds
 *
 * computed with exact integer arithmetic — no floating point, no decay.
 * --------------------------------------------------------------------------*/

/* ===========================================================================
 * Space-Saving algorithm for Top-K heavy hitters
 *
 * Reference: Metwally, Agrawal, El Abbadi (2005),
 *   "Efficient Computation of Frequent and Top-k Elements in Data Streams".
 *
 * Maintains K (key, count, error) entries in the live window. Per observation:
 *   1. If key already tracked: count++.
 *   2. Else if room available (size < K): insert with count=1, error=0.
 *   3. Else: replace the entry with the smallest count; new entry takes
 *      count = min_count + 1, error = min_count.
 *
 * Guarantees (within a window):
 *   - For any tracked key: true_count is in [count - error, count].
 *   - Any key with true frequency f > N/K is guaranteed to be tracked.
 *
 * Storage: a flat unordered array of `capacity` live entries plus a `frozen`
 * snapshot array of the previous window. K is small (default 16) so linear
 * scans for membership / min are a few cache lines.
 * ==========================================================================*/

static hotkeySS *hotkeySSNew(int capacity) {
    hotkeySS *ss = zcalloc(sizeof(hotkeySS));
    ss->entries = zcalloc(capacity * sizeof(hotkeySSEntry));
    ss->frozen = zcalloc(capacity * sizeof(hotkeySSEntry));
    ss->capacity = capacity;
    ss->size = 0;
    ss->frozen_size = 0;
    return ss;
}

static void hotkeySSFree(hotkeySS *ss) {
    if (!ss) return;
    for (int i = 0; i < ss->size; i++) {
        if (ss->entries[i].key) sdsfree(ss->entries[i].key);
    }
    for (int i = 0; i < ss->frozen_size; i++) {
        if (ss->frozen[i].key) sdsfree(ss->frozen[i].key);
    }
    zfree(ss->entries);
    zfree(ss->frozen);
    zfree(ss);
}

static void hotkeySSReset(hotkeySS *ss) {
    if (!ss) return;
    for (int i = 0; i < ss->size; i++) {
        if (ss->entries[i].key) sdsfree(ss->entries[i].key);
        ss->entries[i].key = NULL;
    }
    for (int i = 0; i < ss->frozen_size; i++) {
        if (ss->frozen[i].key) sdsfree(ss->frozen[i].key);
        ss->frozen[i].key = NULL;
    }
    ss->size = 0;
    ss->frozen_size = 0;
}

/* Freeze the live window into the snapshot and start a fresh empty window.
 * Key ownership is moved (not copied) from the live array to the frozen array,
 * so this is O(K) with no extra allocations. */
static void hotkeySSRotate(hotkeySS *ss) {
    if (!ss) return;
    /* Release the previous snapshot. */
    for (int i = 0; i < ss->frozen_size; i++) {
        if (ss->frozen[i].key) sdsfree(ss->frozen[i].key);
        ss->frozen[i].key = NULL;
    }
    /* Move the live entries into the snapshot, relinquishing ownership. */
    for (int i = 0; i < ss->size; i++) {
        ss->frozen[i] = ss->entries[i];
        ss->entries[i].key = NULL;
    }
    ss->frozen_size = ss->size;
    ss->size = 0;
}

/* Find (key, dbid) index in the live summary by linear scan. -1 if not found. */
static int hotkeySSFind(hotkeySS *ss, const char *k, size_t klen, int dbid) {
    for (int i = 0; i < ss->size; i++) {
        if (ss->entries[i].key &&
            ss->entries[i].dbid == dbid &&
            ss->entries[i].klen == klen &&
            memcmp(ss->entries[i].key, k, klen) == 0) {
            return i;
        }
    }
    return -1;
}

/* Find the index of the live entry with the smallest count by linear scan. */
static int hotkeySSMinIdx(hotkeySS *ss) {
    int min_idx = 0;
    uint64_t min_count = ss->entries[0].count;
    for (int i = 1; i < ss->size; i++) {
        if (ss->entries[i].count < min_count) {
            min_count = ss->entries[i].count;
            min_idx = i;
        }
    }
    return min_idx;
}

/* Add a single observation of `key` to the live summary. */
static void hotkeySSAdd(hotkeySS *ss, robj *key, int dbid, int slot) {
    if (!ss || !key || !objectGetVal(key)) return;
    sds k = objectGetVal(key);
    size_t klen = sdslen(k);

    /* Prefetch only keys that pass the fast-reject (matching length + db)
     * so we don't waste cache lines on entries we'll skip. */
    for (int i = 0; i < ss->size; i++) {
        if (ss->entries[i].key && ss->entries[i].klen == klen && ss->entries[i].dbid == dbid)
            valkey_prefetch(ss->entries[i].key);
    }

    /* Case 1: key already tracked — increment its count. */
    int idx = hotkeySSFind(ss, k, klen, dbid);
    if (idx >= 0) {
        ss->entries[idx].count += 1;
        ss->entries[idx].slot = slot;
        return;
    }

    /* Case 2: room available — append with count=1, error=0. */
    if (ss->size < ss->capacity) {
        idx = ss->size;
        ss->entries[idx].key = sdsnewlen(k, klen);
        ss->entries[idx].klen = klen;
        ss->entries[idx].count = 1;
        ss->entries[idx].error = 0;
        ss->entries[idx].dbid = dbid;
        ss->entries[idx].slot = slot;
        ss->size++;
        return;
    }

    /* Case 3: full — replace the entry with the smallest count. The new
     * entry inherits the evicted count + 1; `error` records the maximum
     * possible overestimate vs. true count. */
    int min_idx = hotkeySSMinIdx(ss);
    uint64_t min_count = ss->entries[min_idx].count;
    sdsfree(ss->entries[min_idx].key);
    ss->entries[min_idx].key = sdsnewlen(k, klen);
    ss->entries[min_idx].klen = klen;
    ss->entries[min_idx].count = min_count + 1;
    ss->entries[min_idx].error = min_count;
    ss->entries[min_idx].dbid = dbid;
    ss->entries[min_idx].slot = slot;
}

/* ===========================================================================
 * Hotkey manager lifecycle
 * ==========================================================================*/

hotkeyManager *hotkeyManagerInit(int top_k) {
    hotkeyManager *m = zcalloc(sizeof(hotkeyManager));
    m->read_ss = hotkeySSNew(top_k);
    m->write_ss = hotkeySSNew(top_k);
    m->window_start_us = getMonotonicUs();
    return m;
}

void hotkeyManagerFree(hotkeyManager *m) {
    if (!m) return;
    if (m->read_ss) hotkeySSFree(m->read_ss);
    if (m->write_ss) hotkeySSFree(m->write_ss);
    zfree(m);
}

void hotkeyManagerReset(hotkeyManager *m) {
    if (!m) return;
    if (m->read_ss) hotkeySSReset(m->read_ss);
    if (m->write_ss) hotkeySSReset(m->write_ss);
    m->window_start_us = getMonotonicUs();
}

/* Rotate the window(s) that have fully elapsed since `window_start_us`.
 *
 * Driven by real elapsed time, so it is immune to cron jitter / slow commands.
 * If several windows elapsed since the last observe/query (an idle gap), each
 * boundary is rotated: the first freezes whatever the live window held, and the
 * rest freeze an empty window — so a stale snapshot never lingers past one idle
 * window. Called lazily on every observe and on HOTKEYS GET. */
static void hotkeyManagerRotateIfDue(hotkeyManager *m, uint64_t now_us) {
    uint64_t window_us, elapsed, windows;
    if (!m || server.hotkey_window_seconds <= 0) return;
    if (now_us <= m->window_start_us) return; /* monotonic guard */
    window_us = (uint64_t)server.hotkey_window_seconds * 1000000ULL;
    elapsed = now_us - m->window_start_us;
    if (elapsed < window_us) return; /* current window still open */
    windows = elapsed / window_us;   /* full windows elapsed */

    /* Freezing the live window, then (only if at least two windows elapsed)
     * freezing the now-empty window, reaches exactly the same state as
     * rotating `windows` times: any rotation past the second is a no-op on an
     * already-empty summary. Capping at two keeps this O(K) instead of
     * O(elapsed / window) after a long idle gap. */
    hotkeySSRotate(m->read_ss);
    hotkeySSRotate(m->write_ss);
    if (windows >= 2) {
        hotkeySSRotate(m->read_ss);
        hotkeySSRotate(m->write_ss);
    }
    m->window_start_us += windows * window_us;
}

void hotkeyPurgeAll(void) {
    hotkeyManagerReset(server.hotkey_manager);
}

/* Drop every entry on `slot` (from both the live and frozen arrays) and
 * compact, so a removed slot's keys disappear from reports immediately and do
 * not reappear when the window rotates. */
static void hotkeySSInvalidateSlot(hotkeySS *ss, int slot) {
    if (!ss) return;
    int w = 0;
    for (int i = 0; i < ss->size; i++) {
        if (ss->entries[i].key && ss->entries[i].slot == slot) {
            sdsfree(ss->entries[i].key);
            ss->entries[i].key = NULL;
            continue;
        }
        if (w != i) ss->entries[w] = ss->entries[i];
        w++;
    }
    ss->size = w;
    w = 0;
    for (int i = 0; i < ss->frozen_size; i++) {
        if (ss->frozen[i].key && ss->frozen[i].slot == slot) {
            sdsfree(ss->frozen[i].key);
            ss->frozen[i].key = NULL;
            continue;
        }
        if (w != i) ss->frozen[w] = ss->frozen[i];
        w++;
    }
    ss->frozen_size = w;
}

/* Drop every entry in database `dbid` (from both the live and frozen arrays). */
static void hotkeySSInvalidateDb(hotkeySS *ss, int dbid) {
    if (!ss) return;
    int w = 0;
    for (int i = 0; i < ss->size; i++) {
        if (ss->entries[i].key && ss->entries[i].dbid == dbid) {
            sdsfree(ss->entries[i].key);
            ss->entries[i].key = NULL;
            continue;
        }
        if (w != i) ss->entries[w] = ss->entries[i];
        w++;
    }
    ss->size = w;
    w = 0;
    for (int i = 0; i < ss->frozen_size; i++) {
        if (ss->frozen[i].key && ss->frozen[i].dbid == dbid) {
            sdsfree(ss->frozen[i].key);
            ss->frozen[i].key = NULL;
            continue;
        }
        if (w != i) ss->frozen[w] = ss->frozen[i];
        w++;
    }
    ss->frozen_size = w;
}

void hotkeyPurgeSlot(int slot) {
    hotkeyManager *m = server.hotkey_manager;
    if (!m) return;
    hotkeySSInvalidateSlot(m->read_ss, slot);
    hotkeySSInvalidateSlot(m->write_ss, slot);
}

void hotkeyPurgeDb(int dbid) {
    hotkeyManager *m = server.hotkey_manager;
    if (!m) return;
    hotkeySSInvalidateDb(m->read_ss, dbid);
    hotkeySSInvalidateDb(m->write_ss, dbid);
}

/* ===========================================================================
 * Per-access detection hooks
 * ==========================================================================*/

void readHotKeyDetection(robj *key, int slot, int dbid) {
    hotkeyManager *m = server.hotkey_manager;
    if (!m || !key) return;
    server.hotkey_runtime_total_sampled++;
    hotkeyManagerRotateIfDue(m, getMonotonicUs());
    hotkeySSAdd(m->read_ss, key, dbid, slot);
}

void writeHotKeyDetection(robj *key, int slot, int dbid) {
    hotkeyManager *m = server.hotkey_manager;
    if (!m || !key) return;
    server.hotkey_runtime_total_sampled++;
    hotkeyManagerRotateIfDue(m, getMonotonicUs());
    hotkeySSAdd(m->write_ss, key, dbid, slot);
}

/* ===========================================================================
 * HOTKEYS commands
 * ==========================================================================*/

typedef struct {
    sds key;
    uint64_t qps;
    int is_read;
    int dbid;
    int slot;
} hotkeyCollected;

static int hotkeyCollectedCmpDesc(const void *a, const void *b) {
    const hotkeyCollected *ea = a;
    const hotkeyCollected *eb = b;
    if (eb->qps > ea->qps) return 1;
    if (eb->qps < ea->qps) return -1;
    return 0;
}

/* Recover the access rate from a frozen Space-Saving entry using the midpoint
 * of the [count-error, count] band over the completed window:
 *   qps = (count - error/2) * (100 / sampling_ratio) / window_seconds
 * Computed with integer arithmetic (the *2 keeps the error/2 exact). */
static uint64_t hotkeyEstimateQPS(uint64_t count, uint64_t error) {
    if (server.hotkey_sampling_ratio <= 0 || server.hotkey_window_seconds <= 0) return 0;
    /* midpoint*2 = 2*count - error (error <= count, so this is >= count >= 0). */
    uint64_t num = (2 * count - error) * 100;
    uint64_t den = 2ULL * (uint64_t)server.hotkey_sampling_ratio * (uint64_t)server.hotkey_window_seconds;
    if (den == 0) return 0;
    return (num + den / 2) / den; /* rounded to nearest */
}

/* Collect the frozen (last completed window) entries of a summary. */
static int hotkeyCollectFromSS(hotkeySS *ss, hotkeyCollected *arr, int n, int is_read) {
    if (!ss) return n;
    for (int j = 0; j < ss->frozen_size; j++) {
        if (!ss->frozen[j].key) continue;
        arr[n].key = ss->frozen[j].key;
        arr[n].qps = hotkeyEstimateQPS(ss->frozen[j].count, ss->frozen[j].error);
        arr[n].is_read = is_read;
        arr[n].dbid = ss->frozen[j].dbid;
        arr[n].slot = ss->frozen[j].slot;
        n++;
    }
    return n;
}

void hotkeysGetCommand(client *c) {
    if (!server.hotkey_enabled) {
        addReplyError(c, "Hotkey detection is disabled");
        return;
    }
    hotkeyManager *m = server.hotkey_manager;
    if (!m) {
        addReplyArrayLen(c, 0);
        return;
    }

    /* Close any window that has fully elapsed so we report the latest
     * completed window. */
    hotkeyManagerRotateIfDue(m, getMonotonicUs());

    int filter_type = -1;
    int i = 2;
    while (i < c->argc) {
        if (!strcasecmp(objectGetVal(c->argv[i]), "TYPE") && i + 1 < c->argc) {
            char *t = objectGetVal(c->argv[i + 1]);
            if (!strcasecmp(t, "read"))
                filter_type = 1;
            else if (!strcasecmp(t, "write"))
                filter_type = 0;
            else if (!strcasecmp(t, "all"))
                filter_type = -1;
            else {
                addReplyError(c, "Invalid type. Use 'read', 'write', or 'all'");
                return;
            }
            i += 2;
        } else {
            addReplyError(c, "Syntax error. Usage: HOTKEYS GET [TYPE {read|write|all}]");
            return;
        }
    }

    int cap = 0;
    if (filter_type != 0 && m->read_ss) cap += m->read_ss->frozen_size;
    if (filter_type != 1 && m->write_ss) cap += m->write_ss->frozen_size;

    if (cap == 0) {
        addReplyArrayLen(c, 0);
        return;
    }

    hotkeyCollected *arr = zmalloc(cap * sizeof(hotkeyCollected));
    int n = 0;
    if (filter_type != 0) n = hotkeyCollectFromSS(m->read_ss, arr, n, 1);
    if (filter_type != 1) n = hotkeyCollectFromSS(m->write_ss, arr, n, 0);

    if (n == 0) {
        zfree(arr);
        addReplyArrayLen(c, 0);
        return;
    }

    qsort(arr, n, sizeof(hotkeyCollected), hotkeyCollectedCmpDesc);

    int limit = n < server.hotkey_top_k ? n : server.hotkey_top_k;
    addReplyArrayLen(c, limit);
    for (int j = 0; j < limit; j++) {
        addReplyArrayLen(c, 10);
        addReplyBulkCString(c, "key");
        addReplyBulkCBuffer(c, arr[j].key, sdslen(arr[j].key));
        addReplyBulkCString(c, "type");
        addReplyBulkCString(c, arr[j].is_read ? "read" : "write");
        addReplyBulkCString(c, "db");
        addReplyLongLong(c, arr[j].dbid);
        addReplyBulkCString(c, "slot");
        addReplyLongLong(c, arr[j].slot);
        addReplyBulkCString(c, "qps");
        addReplyLongLong(c, arr[j].qps);
    }
    zfree(arr);
}

void hotkeysResetCommand(client *c) {
    if (!server.hotkey_enabled) {
        addReplyError(c, "Hotkey detection is disabled");
        return;
    }
    if (server.hotkey_manager)
        hotkeyManagerReset(server.hotkey_manager);
    addReply(c, shared.ok);
}

void hotkeysCommand(client *c) {
    if (c->argc < 2) {
        addReplyError(c, "Wrong number of arguments for 'HOTKEYS' command");
        return;
    }
    char *subcmd = objectGetVal(c->argv[1]);
    if (!strcasecmp(subcmd, "get"))
        hotkeysGetCommand(c);
    else if (!strcasecmp(subcmd, "reset"))
        hotkeysResetCommand(c);
    else
        addReplyErrorFormat(c, "Unknown HOTKEYS subcommand '%s'", subcmd);
}

/* ===========================================================================
 * Config callbacks
 * ==========================================================================*/

int hotKeyEnabledCallback(const char **err) {
    UNUSED(err);
    if (server.hotkey_enabled) {
        if (!server.hotkey_manager)
            server.hotkey_manager = hotkeyManagerInit(server.hotkey_top_k);
    } else {
        if (server.hotkey_manager) {
            hotkeyManagerFree(server.hotkey_manager);
            server.hotkey_manager = NULL;
        }
    }
    return 1;
}

int hotKeyTopKCallback(const char **err) {
    UNUSED(err);
    if (!server.hotkey_enabled) return 1;
    /* Recreate the manager with the new K. */
    if (server.hotkey_manager) {
        hotkeyManagerFree(server.hotkey_manager);
        server.hotkey_manager = NULL;
    }
    server.hotkey_manager = hotkeyManagerInit(server.hotkey_top_k);
    return 1;
}
