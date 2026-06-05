> **LOCAL WORKING COPY** — source: Chorus doc `MK7GZAECOvpP` (owner `ranshid`), title "Hot-Key Observability — Two Approaches and How Each Algorithm Behaves".
> Pulled fresh from the live doc; edits here do **not** touch it.

# Hot-Key Observability — Two Approaches and How Each Algorithm Behaves

**Why this feature exists.** A customer notices that **one node in their cluster is running at much higher CPU** than its peers. They want to find the **root cause** — in particular, is a *hot key* (a single key getting a disproportionate share of requests) overloading that node, and if so, which key? This document lays out the **two ways** we can answer that, in plain language, then shows how each candidate algorithm behaves under each approach. It does not pick a winner — the trade-offs are scoped in Part 4.

## Part 1 — The two approaches

> **Scope of this document:** although both approaches are described below for context, we will concentrate **only on the first one — Approach A (TOP-K), ranking the top-K keys by their decayed QPS.** Approach B (HOT / threshold) is included only to frame the contrast.

### Approach A: TOP-K analysis ("the leaderboard")

**Question answered:** "Show me the K busiest keys on this node, ranked busiest first." It *always* returns K keys, whatever the traffic looks like.

**In the CPU investigation:** the customer opens the hot-node report and sees, say, the top 10 keys by access rate — a breakdown of what the node is spending requests on. If one key dominates, it sits at #1. If the load is evenly spread, the top 10 come back roughly equal. The list is always populated, so it shows the *shape* of the traffic but does not, by itself, declare whether any key is "the problem."

### Approach B: HOT-key analysis ("the "more than x% of the load" check")

**Question answered:** "Is any key taking more than θ of this node's requests? If yes, name it. If none qualify, report nothing." It returns **0 to ~1/θ** keys depending on how concentrated the traffic is.

**In the CPU investigation:** if one key is dominating, it gets named. If no key crosses the θ bar, the report is **empty** — signalling "no single key dominates." The output size tracks how concentrated the traffic actually is, and the bar (θ) encodes what the customer considers "disproportionate."

### The two side by side (in the CPU-investigation context)

|  | TOP-K ("leaderboard") | HOT ("threshold check") |
|---|---|---|
| Output size | always K | 0 to ~1/θ (data-dependent) |
| What "interesting" means | relative rank | absolute share > θ |
| High CPU but **no** dominant key | shows K near-equal keys (a breakdown) | empty (signals "no single dominant key") |
| High CPU from **one** dominant key | names it at #1 (plus filler) | names exactly it |
| Many moderately-busy keys | shows the busiest K | empty + overflow flag |
| Operator knob | K (list length) | θ (how dominant = hot); K = 1/θ |

## Part 2 — The algorithms (plain language)

- **Misra-Gries (MG)** — Keep K counters. A known key bumps its counter. An unknown key, when all counters are taken, **decrements every counter by 1** (freeing any that hit zero). Survivors are the frequent ones. *Never overcounts.*
  - *Intuition:* think of the decrement as cancelling keys against each other. Each time we decrement, we throw away K+1 different keys in one go — the new key plus one hit from each of the K keys we're holding. To cancel out a key completely, you need other keys to cancel it against. A key that is truly hot shows up so often that there just aren't enough other keys to cancel all its hits, so some of it always survives and it keeps its slot.
- **Space-Saving (SS)** — Keep K counters. Unknown key, table full → **evict the smallest, give the newcomer that count + 1**, and remember how much it "inherited" (`error`). Each key carries a range `[count−error, count]` with the true access rate inside.
  - *Intuition:* the slots are always full, so a new key kicks out the smallest one (the least busy). The newcomer keeps that key's count and adds 1, so we never undercount it — but we also remember that borrowed count as `error`, the most we could be off by, so the history is preserved. Hot keys keep climbing and never become the smallest, so they stay; cold keys land at the bottom and get kicked out again soon.
- **Count-Min Sketch + heap (CMS)** — A grid of counters; hash each key to a few cells and bump them; the access rate is the minimum along all the counters incremented on the way. a side heap keeps the biggest. Collisions make counts **over-estimate** (cold keys can look big).
  - *Intuition:* we don't have room for one counter per key, so keys share counters by hashing — and different keys sometimes land on the same counter, which only ever makes a count too big, never too small. To fight that, each key is hashed to a few different counters; some of them will be shared with a busy key and look too high, but it's unlikely that *all* of them collide with something busy, so the **smallest** of them is the closest to the truth. The heap on the side just keeps track of the biggest keys so we can list them.
- **HeavyKeeper (HK)** — Like CMS, but each cell *guards* its occupant: a colliding newcomer only knocks the resident down **with a probability that shrinks as the count grows**, so heavy keys become nearly unevictable and cold keys fade out.
  - *Intuition:* plain CMS lets every colliding key add to a counter, which is why cold keys look bigger than they are. HeavyKeeper flips this: a counter "belongs" to whoever is sitting in it, and a colliding key has to knock that owner down before it can take over. The catch is that the higher the owner's count, the smaller the chance any single collision lowers it — so a truly hot key is almost impossible to evict, while cold keys (which never build up a count) get pushed down and disappear. The result is much less of CMS's over-counting.
- **Cuckoo Heavy Keeper (CHK)** — HeavyKeeper + cuckoo hashing: each key has several possible homes, so two heavy keys don't fight over one cell. Best when *many* keys are similarly busy.
- **WavingSketch (Waving)** — Each bucket has a few "VIP" slots + one signed counter. Random +/- signs make cold keys **cancel out** eachother, so a consistently busy key drifts the tally and gets promoted. Estimates are **unbiased** (not systematically high or low).
  - *Intuition:* each key is permanently assigned a + or − sign, and every hit adds its sign to the bucket's shared counter. Lots of different cold keys land in the same counter, but since their signs are random, their +1s and −1s mostly cancel and the counter stays near zero. A busy key keeps adding the *same* sign over and over, so it pushes the counter steadily away from zero — that's the signal that it's hot, and it gets moved into a VIP slot to be tracked exactly. Because the cold-key noise cancels instead of always piling on, the estimate isn't biased too high (like CMS) or too low (like MG) — it's just centered on the truth, with some wobble.

## Part 3 — How each algorithm behaves, per approach

Scenarios, described as what's happening on the high-CPU node:

- **Uniform** — many keys, all roughly equal. No single key dominates.
- **Single hot** — one key dominates the node's requests.
- **Few hot (j < K)** — a handful of keys share most of the load.
- **Many hot (j > K)** — more dominant keys than we have slots (load broadly spread).

### Under Approach A — TOP-K (always return K, ranked)

| Scenario | MG / SS | CMS + heap | HeavyKeeper / CHK | WavingSketch |
|---|---|---|---|---|
| 1. Uniform | Returns K near-equal keys (their near-equality is itself a hint that load is spread) | Collision-inflated, less reliable values | Returns K faded near-equal keys | Near-equal; unbiased values |
| 2. Single hot | #1 correct; #2–K are filler | #1 correct (slightly inflated) + filler | #1 correct, very stable | #1 correct, unbiased value |
| 3. Few hot (j<K) | Top j correct; rest filler | Top j correct + inflation; filler | Top j correct, stable | Top j correct, unbiased |
| 4. Many hot (j>K) | Show K of j, **rotating/flapping**, incomplete | K shown, inflated, + collision false entries | **Best** — retain the true top-K stably | Good — unbiased, stable-ish |

*Within TOP-K:* HeavyKeeper/CHK are the most stable when many keys are similarly busy; MG/SS are simplest and adequate for small K; CMS adds collision noise to the values.

### Under Approach B — HOT (threshold: report share>θ, else empty)

| Scenario | MG / SS | CMS + heap | HeavyKeeper / CHK | WavingSketch |
|---|---|---|---|---|
| 1. Uniform | **Empty** (correct); SS/MG **guarantee** no false positive | **False positives** — inflated cold keys cross the bar | **Empty** — FP only *probably* avoided | **Empty** — FP only *probably* avoided |
| 2. Single hot | Names the 1 key; **hard** no-FP guarantee | Names it **+ possible false extras** | Names it; FP very unlikely (not guaranteed) | Names it; unbiased value, FP unlikely (not guaranteed) |
| 3. Few hot (j<K) | Names exactly the j; hard no-FP | Names j **+ collision false positives** | Names j; probabilistic no-FP | Names j; probabilistic no-FP |
| 4. Many hot (j>K) | With **K=1/θ this can't happen**; if K under-sized → **empty + overflow flag** | Over-reports, inflated, no clean overflow signal | Collapses similarly; probabilistic | Collapses similarly; probabilistic |

*Within HOT:* MG/SS give a hard, deterministic no-false-positive guarantee (gate on the lower bound `count−error`); HeavyKeeper/CHK/Waving give only a probabilistic one and add hashing (+RNG) on the hot path; CMS over-reports and is a poor fit for a threshold. The threshold bounds the qualifying set at `j ≤ 1/θ`, so `K = 1/θ` makes scenario 4 a non-issue by construction.

## Part 3b — QPS accuracy and reporting delay

Two cross-cutting dimensions that apply to both approaches.

### QPS report accuracy

Two independent error sources stack:

- **Sampling error** — both approaches sample ~1 access in N and extrapolate. Relative error ≈ `1/√(rate · p · W_eff)`. **Identical across all algorithms** (sampling is upstream). Dominates for low-rate keys; negligible for very hot ones.
- **Structural error** — differs by algorithm:

- **MG** — one-sided **under**-estimate (decrement erosion); gross `counters` is *exact* for a continuously-resident heavy hitter.
- **SS** — two-sided band `[count−error, count]`; midpoint ≈ **unbiased** (±error/2); tight for long-resident dominant keys.
- **CMS** — one-sided **over**-estimate (collision inflation); loosest.
- **HeavyKeeper / CHK** — high accuracy, one-sided, **probabilistic** bound.
- **WavingSketch** — **unbiased**, error `√(F2/w)`.

*Approach effect:* under **HOT**, only above-threshold keys are reported, and those sit in the high-sample regime → their QPS is reliable by construction. Under **TOP-K**, K keys are returned regardless of rate, so the lower-ranked / filler entries can carry large relative error; the genuinely hot top entries are as accurate as the algorithm allows.

### Reporting delay (responsiveness)

How quickly a newly-hot key is reflected, and how quickly a key that stops fades.

- **Shared dials (both approaches):**

- *Sample accrual* — need ~`MIN_EARNED` samples → delay ≈ `MIN_EARNED/(rate·p)`; faster for hotter keys.
- *Decay horizon *`W_eff` — QPS is an average over ~`W_eff`: a new hotspot takes ~`W_eff` to fully register, a stopped key ~`W_eff` to fade. Short `W_eff` = responsive but noisier; long = smoother but laggier. (Lazy decay reconstructs the value at GET, so there is no extra read-time staleness — only this smoothing.)
- *Approach effect:* **TOP-K** surfaces a ramping key as soon as it enters the ranking (slightly more responsive to an *emerging* hotspot); **HOT** waits until the key clearly crosses θ (marginally more delay near the bar, in exchange for not surfacing borderline keys).
- *Algorithm effect:* **CMS** registers fastest (counts only rise — but noisy); **HeavyKeeper/CHK/Waving** need to win entry (fast for clearly-hot keys, slightly stochastic); **MG/SS** detection delay grows under heavy churn (a new key may be evicted and re-admitted a few times before establishing).

*Net:* for a CPU investigation on an already-hot node, with `W_eff` of a couple seconds the report reflects the current hotspot within ~`W_eff` for every candidate. The main delay/accuracy dials are `W_eff` (responsiveness vs smoothness) and the sampling rate `p` (accuracy vs hot-path cost) — both **independent of the A-vs-B choice**.

## Part 4 — Putting it together: pros and cons of each approach

The two approaches answer **different questions**, and each has real strengths and real costs. The right choice depends on what the customer most needs from the high-CPU investigation.

### TOP-K — "what are the busiest keys on this node?"

**Pros**

- Always returns a **load breakdown** — useful even when no single key dominates (e.g. many moderately-busy keys collectively driving CPU): the customer still sees what the node is spending requests on.
- **No threshold to choose** — nothing to mis-configure about "what counts as hot."
- Good for capacity planning, comparing keys, and seeing the **shape** of traffic.
- Handles broad/many-hot distributions well (with HeavyKeeper/CHK).

**Cons**

- Cannot, by itself, say **"no key is to blame"** — it always returns a list, so on a node that's hot for non-key reasons (uniform load, expensive O(N) commands, fork/copy-on-write) the list can be read as a culprit when there isn't one.
- Under uniform load the values are near-equal and low-information.
- Keys beyond K are invisible; with MG/SS there's no signal that more exist (HK/CHK handle this better at higher cost).

**Best engines:** HeavyKeeper/CHK for stability under many-hot; MG/SS for small K and simplicity.

### HOT — "is there a disproportionate key to blame, and which one?"

**Pros**

- A **blank report is itself an answer** ("no single dominant key") — a crisp yes/no culprit verdict.
- **Self-limiting output** (0 to 1/θ) — won't flood the customer with a list.
- Can be made **false-positive-free** (SS/MG): a named key is trustworthy.

**Cons**

- Requires choosing **θ** ("how dominant = hot") — a judgment the customer may not have. Set θ too low → floods; too high → hides real contributors.
- **By design hides keys just under θ.** If the high CPU comes from *several* moderately busy keys (each below θ), HOT reports empty — correct that there's no single culprit, but it does **not** show the breakdown the customer might want.
- The empty result is **ambiguous without the overflow flag** (calm vs too-many-to-list).
- Threshold semantics (share vs absolute, load-relative) need explaining.

**Best engines:** SS (+threshold+decay) or MG for a deterministic, FP-free verdict; sketches add cost and only a probabilistic guarantee; CMS is a poor fit.

### Choosing between them

- **TOP-K** is the better fit when the customer wants to **see the load distribution** and always have something to inspect — at the cost of never being able to say "no hot key," and of showing noise when load is even.
- **HOT** is the better fit when the customer wants a **direct culprit-or-not verdict** with trustworthy (FP-free) naming — at the cost of choosing θ and of going silent when the load is real but spread across many sub-threshold keys.
- They are **complementary**: a tool could surface the HOT verdict ("one key is/ isn't dominating") *and* offer the TOP-K breakdown on demand. The decision hinges on whether the primary need is a **yes/no culprit answer** (HOT) or a **view of the load distribution** (TOP-K).

**Shared knob note:** whichever approach, K is the cost/resolution dial (memory and hot-path scan length). For HOT it is derived from θ (`K = ⌈1/θ⌉` × a small margin); smaller θ (1%) → larger K (~100), larger θ (50%) → tiny K (~2). For TOP-K, K is the list length the operator picks directly.

# Hot-Key Observability — Algorithm Comparison & Recommendation

## Target definition

Report genuinely **HOT keys** — keys taking a disproportionate share of traffic (> θ share, or > a min-QPS bar) — and report **nothing** when no key qualifies. This is the φ-heavy-hitter (threshold) problem, NOT top-K ranking.

Design assumptions baked into the comparison:

- Size `K ≥ 1/θ` (θ=1% → K≈100). This bounds the hot set: at most 1/θ keys can exceed θ share, so "more hot keys than K" is impossible by construction.
- Report gate on `earned = count − error` (lower bound).
- Per-access sampling (scale = 100 / sampling_ratio).
- A lazy, time-anchored decay layer for recency QPS (monotonic clock; decay count AND error together; advanced lazily on access/GET so cron stalls are harmless).

## Algorithm comparison (for the HOT-keys target)

| Algorithm | False positives | False negatives | Simplicity | Performance (hot path) | Guarantees |
|---|---|---|---|---|---|
| Misra-Gries (PR #3708) | None structurally (count is a lower bound: count>T ⟹ true>T); only sampling-boundary noise | Moderate — count underestimates (global decrement erodes); no upper bound → can't offer a no-FN mode; + eviction FN if K<1/θ | Highest — 1 counter/slot, no error array | O(K)/sampled access; no hashing; smallest memory | Catches any key > N/(K+1); one-sided lower bound; no per-key band |
| Space-Saving (recommended) | None on earned=count−error gate; only sampling-boundary noise | Tunable — gate on count(upper)→no FN, earned(lower)→no FP, midpoint→balanced; + eviction FN if K<1/θ | High — replace-min + one error array | O(K)/sampled access; no hashing; tiny (~2× MG) | Catches > N/(K+1); per-key band [count−error, count] → midpoint QPS + confirmed/possible tiers |
| CMS + heap (#2965) | Yes — collision inflation promotes cold keys (tunable by width, never 0); + multi-DB keying bug | Low — counts monotonic, never erode; heap keeps early-hot keys | Moderate — sketch + heap + hashing | O(d) hashes + O(log K) heap/access; hashing on hot path; tens of KB (~100–1000× MG/SS) | One-sided over-estimate, err ≤ εN whp; over-reports at a threshold |
| HeavyKeeper (Redis/Valkey TOPK) | Very low — exponential decay suppresses mice; tiny fingerprint-collision residual | Low — protects elephants; small RNG-unlucky chance; + eviction FN if hot-set > heap | Moderate–high — d rows, fingerprints, probabilistic decay (RNG), heap | O(d) hashes + RNG draw/access; small memory (fingerprints) | ~99.99% precision empirically; one-sided. Decay is eviction, NOT time → still needs the time-decay layer |
| Cuckoo Heavy Keeper (VLDB'25) | Very low (best even at low skew) | Lowest among hash-based (cuckoo relocation protects competing hitters) | Lowest — cuckoo + relocation + inverted decay + parallel framework; hardest to review | Multi-hash + RNG + relocation writes/access (heaviest); parallel-friendly; small memory | SOTA accuracy, concurrency-safe; needs time-decay layer; IP/maturity unvetted |
| WavingSketch (KDD'20) | Low if w wide (sign cancellation); rises if w under-provisioned | Moderate — promotion threshold can miss; no per-key band to tune; + eviction FN | Moderate — buckets + signed light counter + sign hashes + swap; no copy license (clean-room) + no production track record | 1 hash + sign/access + O(d) bucket scan; wide memory (tens–hundreds KB); decay sweep O(w·d) | Unbiased estimate + err √(F2/w); needs wide w or degrades below SS; needs time-decay layer |

## Reading the table

- Two families: evicting counters (MG, SS) vs hash sketches (CMS, HeavyKeeper, CHK, WavingSketch). For a thresholded problem the hot set is bounded (j ≤ 1/θ), so a K = 1/θ evicting counter is exactly sized — the hash sketches' extra machinery and per-access hashing buy little.
- MG and SS are detection-equivalent (formal duals; confirmed empirically). SS wins here because the error band lets you pick FP-free / FN-free / midpoint and report honest QPS. MG offers only the FP-free, FN-prone side and no band.
- CMS is the wrong direction for HOT — it over-reports (collision FPs), is the heaviest/largest, and has the multi-DB keying bug.
- HeavyKeeper / CHK are better detectors (churn-robust) but reintroduce hot-path hashing + RNG that the PR avoided, and their native decay is eviction, not time, so recency QPS still needs the added time-decay layer.
- WavingSketch uniquely gives unbiased QPS but needs a wide structure, has no per-key band, and carries license (clean-room only) + zero-production-use risk.

## Recommendation

Space-Saving + threshold gate + lazy time-decay:

- Zero structural false positives (earned > threshold gate).
- Tunable false negatives via the [count−error, count] band (confirmed vs possible).
- Simplest after MG; no hashing on lookupKey; tiny O(K) memory.
- K = 1/θ makes "more hot keys than K" impossible; the collapse-to-empty under a diffuse hot set is then a correct signal — guarded by a count-based overflow flag so "no hot keys" (low floor) is never confused with "too many hot keys" (high floor).
- Expose θ (or min-QPS) as the operator knob; derive K from it. Cap K to protect the hot path. Do not let K be set defensively — that taxes lookupKey (O(K), cache misses) and erases the useful diffuse→empty signal.

QPS calculation (under decay):

```
earned = count − error
scale  = 100 / sampling_ratio
qps    = (count − error/2) × scale × λ        // midpoint headline; λ = ln2/half_life
report iff (earned × scale × λ) > threshold   // FP-free lower-bound gate
```

Sampling error ±qps/√earned stacks on the structural band; gate earned ≥ MIN_EARNED and add small hysteresis to stop boundary flapping.

## Appendix — Space-Saving sketch (C)

Illustrative, not wired to Valkey RESP/config. Space-Saving core + lazy time-anchored decay + sampling + threshold gate with the `alpha` FP/FN knob.

```
#include <math.h>
#include <stdint.h>

#define HK_SLOTS      128       /* K >= ceil(1/theta); theta=1% -> 100, rounded up */
#define HK_TICK_US    100000    /* 100ms: amortize the O(K) decay sweep */
#define HK_MIN_EARNED 20.0      /* min sampled hits before a QPS is trusted */

typedef struct {
    uint64_t key;               /* key identity (hash or interned ptr) */
    double   count;             /* SS over-estimate (decayed)            */
    double   error;             /* inherited floor at admission (decayed)*/
    int      valid;
} hkSlot;

typedef struct {
    hkSlot   slots[HK_SLOTS];
    uint64_t last_decay_us;     /* global decay epoch (monotonic clock)  */
    double   lambda;            /* ln(2)/half_life_seconds: decay rate   */
    int      sampling_ratio;    /* percent 1..100; p = ratio/100         */
} hkSummary;

typedef struct { uint64_t key; double qps; double qps_err; } hkReport;

/* Lazy, time-anchored decay: advance ALL slots to `now` at most once per tick,
 * so the O(K) sweep is amortized and immune to cron stalls. Decay BOTH fields. */
static void hkDecayToNow(hkSummary *s, uint64_t now_us) {
    if (now_us <= s->last_decay_us) return;                 /* monotonic guard */
    uint64_t dt = now_us - s->last_decay_us;
    if (dt < HK_TICK_US) return;                            /* amortize */
    double f = exp(-s->lambda * (dt / 1e6));                /* d^elapsed */
    for (int i = 0; i < HK_SLOTS; i++) {
        s->slots[i].count *= f;
        s->slots[i].error *= f;
    }
    s->last_decay_us = now_us;
}

/* Hot-path observe: sample, then Space-Saving update. `r` is uniform [0,100)
 * from Valkey's PRNG (NOT rand()); `now_us` is monotonic. */
void hkObserve(hkSummary *s, uint64_t key, uint64_t now_us, int r) {
    if (r >= s->sampling_ratio) return;                     /* per-access Bernoulli sample */
    hkDecayToNow(s, now_us);                                /* one shared time reference */

    int min_i = 0;
    for (int i = 0; i < HK_SLOTS; i++) {
        hkSlot *sl = &s->slots[i];
        if (sl->valid && sl->key == key) { sl->count += 1.0; return; }   /* real hit */
        if (!sl->valid) min_i = i;                          /* empty beats any */
        else if (s->slots[min_i].valid && sl->count < s->slots[min_i].count) min_i = i;
    }

    hkSlot *m = &s->slots[min_i];
    if (!m->valid) {                                        /* free slot */
        m->key = key; m->count = 1.0; m->error = 0.0; m->valid = 1;
    } else {                                                /* replace-min */
        m->error = m->count;                                /* inherited floor */
        m->count = m->count + 1.0;                          /* count = min+1 */
        m->key   = key;
    }
}

/* GET: report keys above threshold_qps.
 * alpha in [0,1]: report gate = count - alpha*error.
 *   alpha=1 -> lower bound -> FP-free (max FN);  alpha=0 -> upper bound -> FN-free (max FP).
 * Headline QPS = midpoint (independent of alpha). overflow => hot set may exceed K. */
int hkGet(hkSummary *s, uint64_t now_us, double threshold_qps, double alpha,
          hkReport *out, int out_max, int *overflow) {
    hkDecayToNow(s, now_us);
    double scale = 100.0 / s->sampling_ratio;
    double k     = scale * s->lambda;                       /* sampled count -> real qps */
    double min_count = 1.0/0.0;                             /* INFINITY */
    int n_valid = 0, n = 0;

    for (int i = 0; i < HK_SLOTS && n < out_max; i++) {
        hkSlot *sl = &s->slots[i];
        if (!sl->valid) continue;
        n_valid++;
        if (sl->count < min_count) min_count = sl->count;

        double earned = sl->count - sl->error;              /* lower bound */
        if (earned < HK_MIN_EARNED) continue;               /* sampling-noise guard */

        double gate = sl->count - alpha * sl->error;        /* the alpha knob */
        if (gate * k <= threshold_qps) continue;            /* below the bar */

        out[n].key     = sl->key;
        out[n].qps     = (sl->count - sl->error/2.0) * k;   /* midpoint headline */
        out[n].qps_err = (sl->error / 2.0) * k;             /* structural band ± */
        n++;
    }

    *overflow = (n_valid == HK_SLOTS) && (min_count * k > threshold_qps);
    return n;   /* n==0 && !*overflow -> genuinely no hot keys */
}
```
