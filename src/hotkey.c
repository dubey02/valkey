#include "server.h"
#include <math.h>

/* ---------------------------------------------------------------------------
 * Misra-Gries hot key detection with lazy time-anchored exponential decay
 *
 * Uses a fixed-size array of k entries per slot. For small k (default 16),
 * linear scan is faster than dict hash+pointer-chase and the entire working
 * set fits in L1 cache (~1KB).
 *
 * Instead of resetting the summary on a fixed window boundary, counts decay
 * exponentially toward zero over time. Decay is applied lazily (at most once
 * per tick) on access and on query, anchored to the monotonic clock — so a
 * stalled cron has no effect on accuracy. The decayed count of a key arriving
 * at a steady sampled rate r converges to r/lambda, so the access rate is
 * recovered as: qps = count * lambda * (100 / sampling_ratio).
 *
 * Theoretical guarantee: any key with a sustained share above 1/(k+1) of the
 * decayed traffic stays resident (no false negatives for true heavy hitters).
 * --------------------------------------------------------------------------*/

/* ln(2), used to convert a half-life into a decay rate lambda = ln2/half_life. */
#define HOTKEY_LN2 0.6931471805599453
/* Amortize the O(k) decay sweep: advance decay at most once per this interval. */
#define HOTKEY_DECAY_TICK_US 100000 /* 100ms */
/* Evict an entry once its decayed effective count falls below this floor
 * (less than half a sampled hit) so faded keys release their slot. */
#define HOTKEY_MIN_COUNT 0.5

/* ===========================================================================
 * Command argument parsing helpers
 * ==========================================================================*/
/* Hotkey filter type constants used by parseHotkeyFilterArgs / hotkeysGetCommand. */
#define HOTKEY_FILTER_ALL   -1
#define HOTKEY_FILTER_WRITE  0
#define HOTKEY_FILTER_READ   1
/* Parse [TYPE {read|write|all}] argument.
 * Returns C_OK on success, C_ERR on error (error reply already sent). */
static int parseHotkeyFilterArgs(client *c, int start_idx, int *filter_type) {
    int i = start_idx;

    *filter_type = HOTKEY_FILTER_ALL;

    while (i < c->argc) {
        if (!strcasecmp(objectGetVal(c->argv[i]), "TYPE") && i + 1 < c->argc) {
            char *t = objectGetVal(c->argv[i + 1]);
            if (!strcasecmp(t, "read"))
                *filter_type = HOTKEY_FILTER_READ;
            else if (!strcasecmp(t, "write"))
                *filter_type = HOTKEY_FILTER_WRITE;
            else if (!strcasecmp(t, "all"))
                *filter_type = HOTKEY_FILTER_ALL;
            else {
                addReplyError(c, "Invalid type. Use 'read', 'write', or 'all'");
                return C_ERR;
            }
            i += 2;
        } else {
            addReplyError(c, "Syntax error. Use [TYPE {read|write|all}]");
            return C_ERR;
        }
    }
    return C_OK;
}


/* ===========================================================================
 * Misra-Gries summary operations
 * ==========================================================================*/

hotkeyMGSummary *hotkeyMGSummaryNew(int max_keys) {
    hotkeyMGSummary *s = zcalloc(sizeof(hotkeyMGSummary));
    s->keys = zcalloc(max_keys * sizeof(sds));
    s->key_lens = zcalloc(max_keys * sizeof(uint32_t));
    s->counters = zcalloc(max_keys * sizeof(double));
    s->decrements = zcalloc(max_keys * sizeof(double));
    s->dbs = zcalloc(max_keys * sizeof(int));
    s->slots = zcalloc(max_keys * sizeof(int));
    s->max_keys = max_keys;
    s->size = 0;
    s->total = 0;
    s->last_decay_us = getMonotonicUs();
    return s;
}

void hotkeyMGSummaryFree(hotkeyMGSummary *s) {
    int i;

    if (!s) return;
    for (i = 0; i < s->size; i++) {
        if (s->keys[i]) sdsfree(s->keys[i]);
    }
    zfree(s->keys);
    zfree(s->key_lens);
    zfree(s->counters);
    zfree(s->decrements);
    zfree(s->dbs);
    zfree(s->slots);
    zfree(s);
}

static void hotkeyMGSummaryReset(hotkeyMGSummary *s) {
    int i;

    if (!s) return;
    for (i = 0; i < s->size; i++) {
        if (s->keys[i]) sdsfree(s->keys[i]);
        s->keys[i] = NULL;
        s->key_lens[i] = 0;
        s->counters[i] = 0;
        s->decrements[i] = 0;
        s->dbs[i] = 0;
        s->slots[i] = 0;
    }
    s->size = 0;
    s->total = 0;
    s->last_decay_us = getMonotonicUs();
}

/* Lazy, time-anchored exponential decay.
 *
 * Advances all entries to `now_us` by multiplying their (counter, decrement)
 * pair by f = exp(-lambda * elapsed_seconds), at most once per tick so the
 * O(k) sweep is amortized and immune to cron stalls. Because both fields are
 * scaled equally, the effective Misra-Gries value (counter - decrement) is
 * scaled by the same f, preserving the algorithm's increment/decrement-by-1
 * semantics on the effective count. Entries whose effective count fades below
 * HOTKEY_MIN_COUNT are evicted to free their slot. */
static void hotkeyDecayToNow(hotkeyMGSummary *s, uint64_t now_us) {
    uint64_t dt;
    double f, lambda;
    int i;

    if (!s || server.hotkey_half_life_seconds <= 0) return;
    if (now_us <= s->last_decay_us) return; /* monotonic guard */
    dt = now_us - s->last_decay_us;
    if (dt < HOTKEY_DECAY_TICK_US) return; /* amortize the sweep */

    lambda = HOTKEY_LN2 / (double)server.hotkey_half_life_seconds;
    f = exp(-lambda * ((double)dt / 1e6));
    for (i = 0; i < s->size; i++) {
        if (!s->keys[i]) continue;
        s->counters[i] *= f;
        s->decrements[i] *= f;
        if (s->counters[i] - s->decrements[i] < HOTKEY_MIN_COUNT) {
            sdsfree(s->keys[i]);
            s->keys[i] = NULL;
        }
    }
    s->last_decay_us = now_us;
}

/* Add a key observation to the Misra-Gries summary.
 *
 * The summary is first decayed to `now_us`, then the observation is applied:
 * 1. Key already tracked: increment its counter by 1.
 * 2. Empty slot available: insert new entry with counter 1.
 * 3. No empty slot: increment decrements for all by 1, evict any whose
 *    effective count (counter - decrement) drops to zero. */
static void hotkeyMGSummaryAdd(hotkeyMGSummary *s, robj *key, int dbid, int slot) {
    const char *k;
    uint32_t klen;
    int i, empty_idx;
    uint64_t now_us;

    if (!s || !key || !objectGetVal(key)) return;

    now_us = getMonotonicUs();
    hotkeyDecayToNow(s, now_us);

    s->total++;
    k = objectGetVal(key);
    klen = (uint32_t)sdslen(objectGetVal(key));

    /* Prefetch only keys that pass the fast-reject (matching length + db)
     * so we don't waste cache lines on entries we'll skip. */
    for (i = 0; i < s->size; i++) {
        if (s->keys[i] && s->key_lens[i] == klen && s->dbs[i] == dbid)
            valkey_prefetch(s->keys[i]);
    }

    /* Case 1: key already tracked — increment its access counter.
     * Uses cached key_lens for fast-reject to avoid unnecessary memcmp. */
    empty_idx = -1;
    for (i = 0; i < s->size; i++) {
        if (!s->keys[i]) {
            if (empty_idx == -1) empty_idx = i;
            continue;
        }
        /* Fast-reject: check cached length and db before memcmp. */
        if (s->key_lens[i] != klen || s->dbs[i] != dbid) continue;
        if (memcmp(s->keys[i], k, klen) == 0) {
            s->counters[i] += 1.0;
            return;
        }
    }

    /* Case 2: empty slot available. */
    if (s->size < s->max_keys) {
        s->keys[s->size] = sdsnewlen(k, klen);
        s->key_lens[s->size] = klen;
        s->counters[s->size] = 1.0;
        s->decrements[s->size] = 0.0;
        s->dbs[s->size] = dbid;
        s->slots[s->size] = slot;
        s->size++;
        return;
    }
    if (empty_idx != -1) {
        s->keys[empty_idx] = sdsnewlen(k, klen);
        s->key_lens[empty_idx] = klen;
        s->counters[empty_idx] = 1.0;
        s->decrements[empty_idx] = 0.0;
        s->dbs[empty_idx] = dbid;
        s->slots[empty_idx] = slot;
        return;
    }

    /* Case 3: no empty slot — increment decrements, evict zeros. */
    for (i = 0; i < s->size; i++) {
        s->decrements[i] += 1.0;
        if (s->counters[i] - s->decrements[i] <= 0.0) {
            sdsfree(s->keys[i]);
            s->keys[i] = NULL;
        }
    }
}

/* ===========================================================================
 * Hotkey manager lifecycle
 * ==========================================================================*/

hotkeyManager *hotkeyManagerInit(int max_keys) {
    hotkeyManager *m = zcalloc(sizeof(hotkeyManager));
    m->read_summary = hotkeyMGSummaryNew(max_keys);
    m->write_summary = hotkeyMGSummaryNew(max_keys);
    return m;
}

void hotkeyManagerFree(hotkeyManager *m) {
    if (!m) return;
    if (m->read_summary) hotkeyMGSummaryFree(m->read_summary);
    if (m->write_summary) hotkeyMGSummaryFree(m->write_summary);
    zfree(m);
}

void hotkeyManagerReset(hotkeyManager *m) {
    if (!m) return;
    if (m->read_summary) hotkeyMGSummaryReset(m->read_summary);
    if (m->write_summary) hotkeyMGSummaryReset(m->write_summary);
}

/* ===========================================================================
 * Per-access detection hooks (called from lookupKey)
 * ==========================================================================*/

void readHotKeyDetection(robj *key, int slot, int dbid) {
    hotkeyManager *m = server.hotkey_manager;

    if (!m || !key) return;
    server.hotkey_runtime_total_sampled++;
    hotkeyMGSummaryAdd(m->read_summary, key, dbid, slot);
}

void writeHotKeyDetection(robj *key, int slot, int dbid) {
    hotkeyManager *m = server.hotkey_manager;

    if (!m || !key) return;
    server.hotkey_runtime_total_sampled++;
    hotkeyMGSummaryAdd(m->write_summary, key, dbid, slot);
}


/* ===========================================================================
 * HOTKEYS commands
 * ==========================================================================*/

/* Entry used for collecting and sorting active MG slots. */
typedef struct {
    sds key;
    uint64_t qps;
    int slot;
    int is_read;
    int dbid;
} hotkeyMGCollected;

static int hotkeyMGCollectedCmp(const void *a, const void *b) {
    const hotkeyMGCollected *ea = a;
    const hotkeyMGCollected *eb = b;
    if (eb->qps > ea->qps) return 1;
    if (eb->qps < ea->qps) return -1;
    return 0;
}

/* Recover access rate from a decayed effective count:
 *   qps = effective_count * lambda * (100 / sampling_ratio)
 * where lambda = ln2 / half_life. A key arriving at a steady sampled rate r
 * settles at effective_count = r/lambda, so this returns the true rate. */
static uint64_t hotkeyEstimateQPS(double effective_count) {
    double lambda, scale;

    if (server.hotkey_sampling_ratio <= 0 || server.hotkey_half_life_seconds <= 0) return 0;
    if (effective_count <= 0.0) return 0;
    lambda = HOTKEY_LN2 / (double)server.hotkey_half_life_seconds;
    scale = 100.0 / (double)server.hotkey_sampling_ratio;
    return (uint64_t)(effective_count * lambda * scale + 0.5);
}

static int hotkeyCountActive(hotkeyMGSummary *s) {
    int count = 0, i;
    if (!s) return 0;
    for (i = 0; i < s->size; i++) {
        if (s->keys[i]) count++;
    }
    return count;
}

static int hotkeyCollectEntries(hotkeyMGSummary *s, hotkeyMGCollected *arr, int n, int is_read) {
    int i;
    if (!s) return n;
    for (i = 0; i < s->size; i++) {
        if (!s->keys[i]) continue;
        arr[n].key = s->keys[i];
        arr[n].qps = hotkeyEstimateQPS(s->counters[i] - s->decrements[i]);
        arr[n].slot = s->slots[i];
        arr[n].is_read = is_read;
        arr[n].dbid = s->dbs[i];
        n++;
    }
    return n;
}

void hotkeysGetCommand(client *c) {
    int filter_type, i, n, limit;
    hotkeyManager *m;
    hotkeyMGCollected *collected;
    int count;

    if (!server.hotkey_enabled) {
        addReplyError(c, "Hotkey detection is disabled");
        return;
    }
    m = server.hotkey_manager;
    if (!m) {
        addReplyArrayLen(c, 0);
        return;
    }
    if (parseHotkeyFilterArgs(c, 2, &filter_type) == C_ERR) return;

    /* Advance decay so the reported counts reflect the current instant. */
    {
        uint64_t now_us = getMonotonicUs();
        hotkeyDecayToNow(m->read_summary, now_us);
        hotkeyDecayToNow(m->write_summary, now_us);
    }

    count = 0;
    if (filter_type == HOTKEY_FILTER_ALL || filter_type == HOTKEY_FILTER_READ)
        count += hotkeyCountActive(m->read_summary);
    if (filter_type == HOTKEY_FILTER_ALL || filter_type == HOTKEY_FILTER_WRITE)
        count += hotkeyCountActive(m->write_summary);

    if (count == 0) {
        addReplyArrayLen(c, 0);
        return;
    }

    collected = zmalloc(count * sizeof(hotkeyMGCollected));
    n = 0;
    if (filter_type == HOTKEY_FILTER_ALL || filter_type == HOTKEY_FILTER_READ)
        n = hotkeyCollectEntries(m->read_summary, collected, n, 1);
    if (filter_type == HOTKEY_FILTER_ALL || filter_type == HOTKEY_FILTER_WRITE)
        n = hotkeyCollectEntries(m->write_summary, collected, n, 0);

    if (n > 0) qsort(collected, n, sizeof(hotkeyMGCollected), hotkeyMGCollectedCmp);

    limit = n < server.hotkey_max_keys ? n : server.hotkey_max_keys;
    addReplyArrayLen(c, limit);
    for (i = 0; i < limit; i++) {
        addReplyArrayLen(c, 10);
        addReplyBulkCString(c, "key");
        addReplyBulkCBuffer(c, collected[i].key, sdslen(collected[i].key));
        addReplyBulkCString(c, "type");
        addReplyBulkCString(c, collected[i].is_read ? "read" : "write");
        addReplyBulkCString(c, "db");
        addReplyLongLong(c, collected[i].dbid);
        addReplyBulkCString(c, "slot");
        addReplyLongLong(c, collected[i].slot);
        addReplyBulkCString(c, "qps");
        addReplyLongLong(c, collected[i].qps);
    }
    zfree(collected);
}

void hotkeysResetCommand(client *c) {
    if (!server.hotkey_enabled) {
        addReplyError(c, "Hotkey detection is disabled");
        return;
    }
    if (server.hotkey_manager) {
        hotkeyManagerReset(server.hotkey_manager);
    }
    addReply(c, shared.ok);
}

/* HOTKEYS command dispatcher. */
void hotkeysCommand(client *c) {
    char *subcmd;

    if (c->argc < 2) {
        addReplyError(c, "Wrong number of arguments for 'HOTKEYS' command");
        return;
    }
    subcmd = objectGetVal(c->argv[1]);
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
            server.hotkey_manager = hotkeyManagerInit(server.hotkey_max_keys);
    } else {
        if (server.hotkey_manager) {
            hotkeyManagerFree(server.hotkey_manager);
            server.hotkey_manager = NULL;
        }
    }
    return 1;
}

int hotKeyMaxKeysCallback(const char **err) {
    UNUSED(err);
    if (!server.hotkey_enabled) return 1;
    if (server.hotkey_manager) {
        hotkeyManagerFree(server.hotkey_manager);
        server.hotkey_manager = NULL;
    }
    server.hotkey_manager = hotkeyManagerInit(server.hotkey_max_keys);
    return 1;
}

/* ===========================================================================
 * Invalidation (slot purge, flush, key deletion)
 * ==========================================================================*/

/* Invalidate entries matching a specific slot in a summary. */
static void hotkeyMGSummaryInvalidateSlot(hotkeyMGSummary *s, int slot) {
    int i;
    if (!s) return;
    for (i = 0; i < s->size; i++) {
        if (s->keys[i] && s->slots[i] == slot) {
            sdsfree(s->keys[i]);
            s->keys[i] = NULL;
        }
    }
}

/* Invalidate a specific key+db combination in a summary. */
static void hotkeyMGSummaryInvalidateKey(hotkeyMGSummary *s, const char *k, size_t klen, int dbid) {
    int i;
    if (!s) return;
    for (i = 0; i < s->size; i++) {
        if (s->keys[i] && s->dbs[i] == dbid &&
            sdslen(s->keys[i]) == klen &&
            memcmp(s->keys[i], k, klen) == 0) {
            sdsfree(s->keys[i]);
            s->keys[i] = NULL;
            return;
        }
    }
}

void hotkeyPurgeSlot(int slot) {
    hotkeyManager *m = server.hotkey_manager;
    if (!m) return;
    hotkeyMGSummaryInvalidateSlot(m->read_summary, slot);
    hotkeyMGSummaryInvalidateSlot(m->write_summary, slot);
}

void hotkeyPurgeAll(void) {
    hotkeyManager *m = server.hotkey_manager;
    if (!m) return;
    hotkeyMGSummaryReset(m->read_summary);
    hotkeyMGSummaryReset(m->write_summary);
}

static void hotkeyMGSummaryInvalidateDb(hotkeyMGSummary *s, int dbid) {
    int i;
    if (!s) return;
    for (i = 0; i < s->size; i++) {
        if (s->keys[i] && s->dbs[i] == dbid) {
            sdsfree(s->keys[i]);
            s->keys[i] = NULL;
        }
    }
}

void hotkeyPurgeDb(int dbid) {
    hotkeyManager *m = server.hotkey_manager;
    if (!m) return;
    hotkeyMGSummaryInvalidateDb(m->read_summary, dbid);
    hotkeyMGSummaryInvalidateDb(m->write_summary, dbid);
}

void hotkeyInvalidateKey(robj *key, int dbid) {
    hotkeyManager *m = server.hotkey_manager;
    const char *k;
    size_t klen;

    if (!m || !key || !objectGetVal(key)) return;
    k = objectGetVal(key);
    klen = sdslen(objectGetVal(key));
    hotkeyMGSummaryInvalidateKey(m->read_summary, k, klen, dbid);
    hotkeyMGSummaryInvalidateKey(m->write_summary, k, klen, dbid);
}

