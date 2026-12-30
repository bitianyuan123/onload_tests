// SPDX-License-Identifier: Apache-2.0
// Isolated B089 RM probe. Never recycle an ambiguous prefix or a failed connection.
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <poll.h>
#include <fcntl.h>
#include <limits.h>
#include <unistd.h>
#include <pthread.h>
#include <sched.h>
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "urma_api.h"
#include "urma_perf.h"
#pragma weak urma_start_perf
#pragma weak urma_stop_perf
#pragma weak urma_get_perf_info
#include "urma_ubagg.h"
#include "perftest_resources.h"
#include "bw8_perftest.h"
#include "bw8_provider.h"
#include "bw9_barrier.h"

#ifdef SPARSE_FAKE
#define HS_BACKEND "cpu_mock"
#else
#define HS_BACKEND "urma"
#endif

enum { MAX_ROWS = 65536, MAX_WINDOW = 262144, MAX_PAGES = 4096, WARM = 4,
       MAX_STEPS = 4096, MAX_STREAM_STEPS = 262144, GUARD = 64, POLL = 64, MAX_CHAIN = 256, MAX_SQ = 8 };
typedef struct {
    unsigned rows, bytes, steps, stride, slots, chain, depth, group, split, write, scatter;
    unsigned stream, issuers, seed, source_order;
    unsigned progress, linear_cq, order_bits, isolate_order;
    unsigned exclusive, cqe_group, order_group, wqe_replay, sq_reuse, db_group;
    unsigned schedule, queue_stats, pack_rows, shared_jfc;
    unsigned plan_banks, repeat_bank, source_offset, refill_posts;
    unsigned page_kib, page_count, unique_rows, page_order;
    unsigned burst, pattern, gap, requests, pages, poll, trace, windows, reuse, replay, backoff;
    unsigned jfs, jfc, lock_free, enabled, active, nwr, wire_rows, trial, bond, jettys;
    const char *level;
} shape;

typedef struct sample {
    struct sample *lanes;
    unsigned lane_cqes[MAX_SQ];
    uint64_t last_post, first_cr, last_cr;
    uint64_t crossings, slot_stalls, issuer_overlap, issuer_begin, lane_begin;
    uint64_t pending_sum, drains, full_polls;
    uint64_t start, elapsed, cpu, post_ns, poll_ns, reap_ns, polls, empty, reordered;
    uint64_t prepare_ns, verify_ns, sync_ns, overlap_ns, dispatch_ns;
    uint64_t stamp_ns, backoff_ns, backoff_events, pack_ns, pack_cpu_ns;
    unsigned posts, submissions, peak, max_polled, completed, cqes;
} sample;

static void fail(const char *stage, unsigned step, int detail)
{
    fprintf(stderr, "SPARSE_FAILURE stage=%s step=%u detail=%d\n", stage, step, detail);
    fflush(stderr);
    _Exit(2);
}

static void provider_error(const char *stage, unsigned step, unsigned rank, int rc)
{
    fprintf(stderr, "SPARSE_PROVIDER_ERROR lane=%u rc=%d\n", rank, rc);
    fail(stage, step, rc);
}

static uint64_t tick(clockid_t clk)
{
    struct timespec t;
    if (clock_gettime(clk, &t)) fail("clock", 0, 0);
    return t.tv_sec * UINT64_C(1000000000) + t.tv_nsec;
}

static uint64_t number(const char *name, uint64_t def, uint64_t lo, uint64_t hi)
{
    const char *s = getenv(name);
    if (!s) return def;
    char *end;
    errno = 0;
    unsigned long long v = strtoull(s, &end, 10);
    if (errno || *s < '0' || *s > '9' || *end || v < lo || v > hi) fail(name, 0, -1);
    return v;
}

static unsigned option(const char *name, unsigned def, unsigned lo, unsigned hi)
{
    return (unsigned)number(name, def, lo, hi);
}

static unsigned shared_issuers;

unsigned sparse_send_jfc(unsigned sq)
{
    return shared_issuers ? sq % shared_issuers : sq;
}

static void experiment(shape *s)
{
    s->page_kib = option("HS_PAGE_KIB", 0, 0, 64);
    s->page_count = option("HS_PAGE_COUNT", 0, 0, MAX_ROWS);
    s->unique_rows = option("HS_UNIQUE_ROWS", 0, 0, MAX_ROWS);
    s->page_order = option("HS_PAGE_ORDER", 0, 0, 2);
    s->refill_posts = option("HS_REFILL_POSTS", 0, 0, 64);
    s->plan_banks = option("HS_PLAN_BANKS", 1, 1, 64);
    s->repeat_bank = option("HS_REPEAT_BANK", 0, 0, 1);
    s->source_offset = option("HS_SOURCE_OFFSET", 0, 0, 63);
    s->schedule = option("HS_SCHEDULE", 0, 0, 2);
    s->pack_rows = option("HS_PACK_ROWS", 0, 0, 1024);
    s->queue_stats = option("HS_QUEUE_STATS", 0, 0, 1);
    s->exclusive = option("HS_BW8_EXCLUSIVE", 0, 0, 1);
    s->wqe_replay = option("HS_WQE_REPLAY", 0, 0, 1);
    s->linear_cq = option("HS_LINEAR_CQ", 0, 0, 1);
    s->progress = option("HS_PROGRESS", 0, 0, 1);
    s->sq_reuse = option("HS_SQ_REUSE", 0, 0, BW8_STATIC_ID);
    s->shared_jfc = option("HS_SHARED_JFC", 0, 0, 1);
    if (s->shared_jfc && (!s->schedule || !s->exclusive || s->issuers >= s->jettys ||
        s->wqe_replay || getenv("HS_BW8_PROVIDER_SO"))) fail("shared_jfc", 0, 0);
    shared_issuers = s->shared_jfc ? s->issuers : 0;
    s->cqe_group = option("HS_CQE_GROUP", 0, 0, 64);
    s->order_group = option("HS_ORDER_GROUP", 0, 0, 64);
    s->db_group = option("HS_DB_GROUP", 1, 1, 8);
    if ((s->db_group & (s->db_group - 1)) || (!s->exclusive && s->db_group != 1))
        fail("db_group", 0, s->db_group);
    if ((s->progress || s->linear_cq) && (!s->exclusive || !s->stream || s->schedule ||
        (s->linear_cq && !s->order_group))) fail("stream_policy", 0, 0);
    if (s->sq_reuse && (!s->exclusive || !s->wqe_replay || !s->cqe_group || s->shared_jfc ||
        s->plan_banks != 1 || s->repeat_bank || s->source_offset)) fail("resident_mode", 0, s->sq_reuse);
    s->isolate_order = getenv("HS_ORDER_BITS") != NULL;
    s->order_bits = option("HS_ORDER_BITS", 7, 0, 7);
    if (s->isolate_order && (!s->order_group || !s->stream || !s->exclusive || s->schedule ||
                            s->linear_cq || getenv("HS_BW8_PROVIDER_SO"))) fail("order_bits", 0, 0);
    unsigned k = s->cqe_group | s->order_group;
    if ((k & (k - 1)) || (s->cqe_group && s->order_group)) fail("cqe_group", 0, k);
    if (s->refill_posts && (s->schedule || !s->replay || s->issuers >= s->jettys ||
        s->db_group != 1 || (k && s->refill_posts % k))) fail("refill_shape", 0, s->refill_posts);
    if (!s->exclusive) {
        if (k || s->schedule || s->wqe_replay || getenv("HS_BW8_PROVIDER_SO")) fail("exclusive", 0, 0);
        return;
    }
    if ((!s->schedule && (!s->stream || s->burst < 2)) || !s->replay || !s->reuse || s->split || s->gap ||
        s->group != 1 || getenv("HS_PROVIDER_PERF") || option("HS_DISPATCH", 0, 0, 1))
        fail("exclusive_mode", 0, 0);
}

static void check_group(const shape *s)
{
    if (!s->exclusive) return;
    if (s->write || s->bond) fail("exclusive_read", 0, 0);
    if ((s->progress || s->linear_cq) &&
        (s->nwr % (s->jettys * s->chain) || s->depth > s->nwr * s->burst))
        fail("stream_credits", 0, s->depth);
    if (s->sq_reuse) {
        unsigned g = s->chain * s->cqe_group;
        unsigned period = s->nwr / s->jettys * s->burst;
        if (g < 2 || s->nwr % (g * s->jettys) || !period || (period & (period - 1)) ||
            period > 65536 || s->depth / s->jettys > period)
            fail("resident_shape", 0, period);
    }
    unsigned k = s->cqe_group | s->order_group;
    if (s->schedule) {
        unsigned slots = s->schedule == 1 ? 2 : 1;
        if (!s->stream && s->burst == 1 && s->nwr == s->depth && s->nwr == k * s->jettys * s->chain)
            slots = 1;
        if (!k || s->db_group != 1 || s->chain != (s->schedule == 1 ? 128U : 32U) ||
            s->nwr % (s->jettys * s->chain) || s->depth / s->jettys != slots * k * s->chain)
            fail("schedule_shape", 0, s->schedule);
    }
    if (k < s->db_group) k = s->db_group;
    unsigned count = (s->nwr + s->chain - 1) / s->chain;
    for (unsigned i = 0; i < s->jettys; ++i) {
        unsigned first = count * i / s->jettys * s->chain;
        unsigned end = i + 1 == s->jettys ? s->nwr : count * (i + 1) / s->jettys * s->chain;
        if (end - first > s->depth / s->jettys && k * s->chain > s->depth / s->jettys)
            fail("group_depth", 0, i);
    }
}

uint64_t sparse_registered_bytes(uint64_t minimum)
{
    uint64_t requested = number("HS_REG_MIB", 0, 0, 16384) << 20;
    if (getenv("HS_DEST_REG_MIB")) {
        if (requested) fail("registration_role", 0, 0);
        requested = number("HS_DEST_REG_MIB", 0, 1, 16384) << 20;
    }
    if (requested && option("HS_HUGE_MIB", 0, 0, 1024) == 1024 && minimum == (2ull << 30)) {
        // Sparse READ uses one MR, not perftest's two huge send/receive buffers.
        minimum = 1ull << 30;
    }
    if (requested && requested < minimum) fail("registration_size", 0, 0);
    return requested ? requested : minimum;
}

static void begin_perf(void)
{
    if (!urma_start_perf || !urma_stop_perf || !urma_get_perf_info || urma_start_perf() != URMA_SUCCESS)
        fail("provider_perf_start", 0, 0);
}

static void report_perf(void)
{
    char buf[8192];
    uint32_t length = sizeof(buf);
    if (urma_get_perf_info(buf, &length) != URMA_SUCCESS ||
        !length || length > sizeof(buf) || buf[length - 1]) fail("provider_perf_read", 0, 0);
    puts("SPARSE_PERF_BEGIN");
    puts(buf);
    puts("SPARSE_PERF_END");
}

typedef struct {
    int command, ack;
} perf_control;

static perf_control perf_fds(int issuer)
{
    perf_control f = {(int)number("HS_PERF_CTL_FD", 0, 3, INT_MAX),
                      (int)number("HS_PERF_ACK_FD", 0, 3, INT_MAX)};
    if (!f.command && !f.ack) return f;
    if (!issuer || !f.command || !f.ack || f.command == f.ack) fail("perf_pair", 0, 0);
    int tx = fcntl(f.command, F_GETFL), rx = fcntl(f.ack, F_GETFL);
    if (tx < 0 || rx < 0 || (tx & O_ACCMODE) == O_RDONLY || (rx & O_ACCMODE) == O_WRONLY)
        fail("perf_fd", 0, 0);
    return f;
}

static void wait_fd(int fd, short events, uint64_t deadline)
{
    struct pollfd pfd = {.fd = fd, .events = events};
    for (;;) {
        uint64_t now = tick(CLOCK_MONOTONIC);
        if (now >= deadline) fail("perf_timeout", 0, events);
        int ms = (int)((deadline - now + 999999) / 1000000);
        int n = poll(&pfd, 1, ms);
        if (n < 0 && errno == EINTR) continue;
        if (!n) fail("perf_timeout", 0, events);
        if (n < 0 || !(pfd.revents & events)) fail("perf_poll", 0, pfd.revents);
        return;
    }
}

static void toggle_perf(perf_control f, int enable)
{
    const char *command = enable ? "enable\n" : "disable\n";
    const char expected[] = "ack\n";
    uint64_t deadline = tick(CLOCK_MONOTONIC) + UINT64_C(5000000000);
    size_t len = strlen(command);
    while (len) {
        wait_fd(f.command, POLLOUT, deadline);
        ssize_t n = write(f.command, command, len);
        if (n < 0 && (errno == EINTR || errno == EAGAIN)) continue;
        if (n <= 0) fail("perf_write", 0, errno);
        len -= n;
        command += n;
    }
    // perf evlist__ctlfd_ack may include the string terminator in its write.
    char ack[sizeof(expected)];
    size_t used = 0;
    int allow_nul = !enable;
    while (used < sizeof(expected) - 1) {
        wait_fd(f.ack, POLLIN, deadline);
        ssize_t n = read(f.ack, ack + used, sizeof(ack) - used);
        if (n < 0 && (errno == EINTR || errno == EAGAIN)) continue;
        if (n <= 0) fail("perf_read", 0, errno);
        used += n;
        if (allow_nul && !ack[0]) {
            --used;
            memmove(ack, ack + 1, used);
        }
        allow_nul = 0;
    }
    if (memcmp(ack, expected, used)) fail("perf_ack", 0, enable);
}

static void wait_start(void)
{
    uint64_t ns = number("HS_START_NS", 0, 0, INT64_MAX);
    if (!ns) return;
    uint64_t now = tick(CLOCK_REALTIME);
    if (ns <= now || ns - now > UINT64_C(300000000000)) fail("start_time", 0, 0);
    struct timespec t = { .tv_sec = ns / 1000000000, .tv_nsec = ns % 1000000000 };
    int rc;
    do {
        rc = clock_nanosleep(CLOCK_REALTIME, TIMER_ABSTIME, &t, NULL);
    } while (rc == EINTR);
    if (rc) fail("start_time", 0, rc);
}

static int cmp(const void *a, const void *b)
{
    uint64_t l = *(const uint64_t *)a, r = *(const uint64_t *)b;
    return (l > r) - (l < r);
}

static void fill(unsigned char *p, size_t bytes)
{
    uint32_t x = 73;
    for (size_t i = 0; i < bytes; ++i) {
        x = x * 1664525u + 1013904223u;
        p[i] = (unsigned char)(x >> 24);
    }
}

#ifdef SPARSE_FAKE
#include "urma_sparse_fake.h"
#else
#include "urma_sparse_dispatch.h"
#endif

typedef struct {
    unsigned generation, pending, first, count;
} chain_slot;

typedef struct {
    unsigned slot, completed;
} wr_slot;

typedef struct {
    uint64_t active_ns, initial_post_ns, pending_wr_ns, starved_ns, max_starved_ns, starvations;
    uint64_t group_tails, max_group_skew_ns, updated, tail_ns[2];
    unsigned enabled, pending, peak_wr, first;
    uint64_t origin, time_ns[16];
    unsigned next_mark, marks, retired[16];
} sq_clock;

typedef struct {
    pthread_t thread;
    pthread_barrier_t *gate;
    perftest_context_t *ctx;
    urma_jfs_wr_t *wrs;
    const uint64_t *bank_addr;
    const shape *s;
    unsigned rank, first, span, depth;
    int cpu;
    unsigned char *seen;
    chain_slot *chains;
    wr_slot *records;
    struct bw16_mark *marks;
    unsigned nmarks, next_mark;
    sample x;
    sq_clock clock;
    uint64_t wrs_done, posts, cqes;
    void *wqe_plan;
    uint32_t physical_slots;
    unsigned expected_cqes;
    uint64_t issuer_start, issuer_end, issuer_cpu, turns;
    unsigned next_poll, peak_turn_posts;
    uint64_t refill_limit_hits;
} __attribute__((aligned(128))) lane;

#include "bw11_banks.h"
#include "bw16_progress.h"

static inline void sq_begin(lane *l, unsigned step, uint64_t now)
{
    sq_clock *q = &l->clock;
    q->enabled = l->s->queue_stats && step >= WARM && step < WARM + l->s->steps;
    q->updated = now;
    q->first = 1;
    if (q->enabled && l->s->stream) {
        q->origin = now;
        q->next_mark = 1 + (l->span * l->s->burst * l->s->steps - 1) / 16;
    }
}

static inline void sq_post(sq_clock *q, uint64_t now, unsigned pending)
{
    uint64_t dt = now - q->updated;
    if (q->first) {
        q->initial_post_ns += dt;
        q->first = 0;
    } else if (!q->pending) {
        ++q->starvations;
        q->starved_ns += dt;
        if (dt > q->max_starved_ns) q->max_starved_ns = dt;
    }
    q->pending_wr_ns += dt * q->pending;
    q->updated = now;
    q->pending = pending;
    if (pending > q->peak_wr) q->peak_wr = pending;
}

static inline void sq_reap(sq_clock *q, uint64_t now, unsigned pending, unsigned done, unsigned count)
{
    if (q->next_mark && done >= q->next_mark) {
        unsigned i = q->marks;
        if (i && q->time_ns[i - 1] == now - q->origin) --i;
        if (i >= 16) fail("retirement", 0, done);
        q->time_ns[i] = now - q->origin;
        q->retired[i] = done;
        q->marks = i + 1;
        const uint64_t next = (uint64_t)done * 16 / count + 1;
        q->next_mark = done == count ? 0 : (unsigned)((next * count + 15) / 16);
    }
    q->pending_wr_ns += (now - q->updated) * q->pending;
    q->updated = now;
    q->pending = pending;
}

static inline void sq_end(lane *l, const sample *x)
{
    if (l->clock.pending) fail("queue_clock", 0, l->rank);
    l->clock.active_ns += x->elapsed;
}

#ifdef SPARSE_FAKE
static int schedule_audit;
#endif
static bw8_api api;
static int private_provider;

static uint64_t tag(unsigned step, unsigned rank)
{
    return (uint64_t)((step + 1) * MAX_SQ + rank) << 32;
}

static inline uint64_t tail_token(const lane *l, unsigned step, unsigned period, unsigned last)
{
    if (l->s->sq_reuse == BW8_STATIC_ID)
        return bw8_slot_id(l->rank, ((uint64_t)step * period + last) & (l->physical_slots - 1));
    return tag(step + last / period, l->rank) + last % period;
}

static inline void relax_cpu(unsigned cycles)
{
    for (unsigned i = 0; i < cycles; ++i) {
#if defined(__aarch64__)
        __asm__ volatile ("yield" ::: "memory");
#elif defined(__x86_64__)
        __asm__ volatile ("pause" ::: "memory");
#else
        __asm__ volatile ("" ::: "memory");
#endif
    }
}

static unsigned rounds(const shape *s, unsigned step)
{
    return s->stream && step == WARM ? s->steps : 1;
}

static void allocate_ring(lane *l)
{
    const shape *s = l->s;
    unsigned width = s->chain * (s->cqe_group > s->db_group ? s->cqe_group : s->db_group);
    unsigned chains = (l->span + width - 1) / width;
    unsigned cqe_width = s->cqe_group * s->chain;
    l->expected_cqes = s->burst * (cqe_width ? (l->span + cqe_width - 1) / cqe_width : l->span);
    if (s->linear_cq) return;
    l->chains = calloc((size_t)chains * s->burst, sizeof(*l->chains));
    l->records = calloc((size_t)l->span * s->burst, sizeof(*l->records));
    if (!l->chains || !l->records) fail("ring", 0, l->rank);
    for (unsigned b = 0; b < s->burst; ++b) {
        for (unsigned i = 0; i < l->span; ++i) {
            unsigned slot = b * chains + i / width;
            unsigned id = b * l->span + i;
            l->records[id].slot = slot;
            if (!l->chains[slot].count) l->chains[slot].first = id;
            ++l->chains[slot].count;
        }
    }
}

static inline unsigned stream_completion(lane *l, uint64_t token, unsigned period)
{
    const unsigned id = (uint32_t)token;
    const unsigned generation = token >> 32;
    if (id >= period) fail("completion", WARM, id);
    wr_slot *wr = &l->records[id];
    chain_slot *slot = &l->chains[wr->slot];
    if (!slot->pending || slot->generation != generation || wr->completed == generation)
        fail("completion", WARM, id);
    wr->completed = generation;
    --slot->pending;
    return id + ((generation / MAX_SQ) - 1 - WARM) * period;
}

// Isolated experiment only. A successful tail gives no individual status for its prefix.
static inline unsigned retire_group(lane *l, unsigned step, uint64_t token, unsigned period,
                                    unsigned done, unsigned issued)
{
    const unsigned first = done % period;
    chain_slot *g = l->chains + l->records[first].slot;
    unsigned width = l->s->cqe_group * l->s->chain;
    unsigned n = g->pending < width ? g->pending : width;
    const unsigned id = first + n - 1;
    if (!n || id >= period || g->generation != tag(step + done / period, l->rank) >> 32 ||
        token != tail_token(l, step, period, done + n - 1) ||
        g->first + g->count - g->pending != first || n > issued - done)
        fail("group_completion", step, id);
    g->pending -= n;
    return n;
}

typedef struct {
    unsigned base, issued, boundary, pos, progress;
    uint64_t epoch, progress_ns, expected;
    unsigned next_period;
} cursor;

static inline void poll_delay(const shape *s, sample *x, unsigned *delay, int progress)
{
    if (progress) {
        *delay = 0;
    } else if (!*delay) {
        *delay = 1;
    } else {
        uint64_t t = s->trace ? tick(CLOCK_MONOTONIC) : 0;
        relax_cpu(*delay);
        ++x->backoff_events;
        *delay = *delay * 2 < s->backoff ? *delay * 2 : s->backoff;
        if (s->trace) x->backoff_ns += tick(CLOCK_MONOTONIC) - t;
    }
}

// With a cursor, yield to the next SQ after one refill and one poll.
static inline __attribute__((always_inline)) void drive(lane *l, unsigned step, sample *x, cursor *resume)
{
    const shape *s = l->s;
    const unsigned period = l->span * s->burst;
    const unsigned max_post = s->chain * s->db_group;
    const unsigned count = period * rounds(s, step);
    const int stream = s->stream && step == WARM;
    uint64_t epoch = tag(step, l->rank);
    uint64_t expected = epoch;
    unsigned next_period = period;
    unsigned base = 0;
    urma_jetty_t *jetty = l->ctx->jetty[l->rank];
    urma_jfc_t *jfc = l->ctx->jfc_s[l->rank];
    const unsigned local_id = jetty->jetty_id.id;
    unsigned char *seen = l->seen;
    if (!stream && (!resume || !resume->issued)) memset(seen, 0, count);
    unsigned issued = 0, done = 0, boundary = l->span, pos = l->first, delay = 0;
    const int replay = s->replay && step >= WARM && step < WARM + s->steps;
    urma_cr_t cr[POLL];
    uint64_t cpu = resume ? 0 : tick(CLOCK_THREAD_CPUTIME_ID);
    if (!resume || !x->start) x->start = tick(CLOCK_MONOTONIC);
    if ((!resume || !resume->issued) && s->queue_stats) sq_begin(l, step, x->start);
    uint64_t progress_ns = x->start;
    unsigned progress = 0;
    if (resume && resume->issued) {
        issued = resume->issued;
        done = x->completed;
        epoch = resume->epoch;
        expected = resume->expected;
        next_period = resume->next_period;
        pos = resume->pos;
        base = resume->base;
        boundary = resume->boundary;
        progress = resume->progress;
        progress_ns = resume->progress_ns;
    }
    if (stream && l->marks && !l->nmarks) bw16_mark(l, x, 0, 0, count);
    const unsigned turn = resume && s->refill_posts ? x->submissions + s->refill_posts : UINT_MAX;
    while (done < count) {
        unsigned start_posts = x->submissions;
        while (issued < count) {
            unsigned n = boundary - issued < max_post ? boundary - issued : max_post;
            if (issued - done + n > l->depth) break;
            const unsigned id = issued - base;
            if (s->cqe_group) {
                chain_slot *g = l->chains + l->records[id].slot;
                if (id == g->first) {
                    if (issued - done + g->count > l->depth) break;
                    if (g->pending) {
                        ++x->slot_stalls;
                        break;
                    }
                    if (turn != UINT_MAX && g->count > (turn - x->submissions) * s->chain) {
                        ++l->refill_limit_hits;
                        break;
                    }
                    if (stream && !id && issued > done) ++x->crossings;
                    g->generation = epoch >> 32;
                    g->pending = g->count;
                }
            } else if (stream && s->linear_cq) {
                if (x->submissions == turn) {
                    ++l->refill_limit_hits;
                    break;
                }
                if (!id && issued > done) ++x->crossings;
            } else if (stream) {
                chain_slot *slot = &l->chains[l->records[id].slot];
                if (slot->pending) {
                    ++x->slot_stalls;
                    break;
                }
                if (x->submissions == turn) {
                    ++l->refill_limit_hits;
                    break;
                }
                if (!id && issued > done) ++x->crossings;
                slot->generation = epoch >> 32;
                slot->pending = n;
            } else if (x->submissions == turn) {
                ++l->refill_limit_hits;
                break;
            }
            urma_jfs_wr_t *bad = NULL;
            uint64_t t = s->trace ? tick(CLOCK_MONOTONIC) : 0;
            if ((replay && !l->wqe_plan) || l->bank_addr) {
                stamp_chain(l, l->wrs + pos, n, epoch + id);
                if (s->trace) {
                    uint64_t now = tick(CLOCK_MONOTONIC);
                    x->stamp_ns += now - t;
                    t = now;
                }
            }
            if (l->wqe_plan) {
                int rc = api.post(l->wqe_plan, id, n, epoch + id);
                if (rc) provider_error("wqe_post", step, l->rank, rc);
            } else if (post_list(jetty, l->wrs + pos, &bad) != URMA_SUCCESS || bad) {
                for (unsigned i = pos; i < pos + n; ++i)
                    if (bad == l->wrs + i) fail("partial", step, i);
                fail("post", step, issued);
            }
            if (s->trace) {
                x->last_post = tick(CLOCK_MONOTONIC);
                x->post_ns += x->last_post - t;
            }
            if (l->clock.enabled)
                sq_post(&l->clock, s->trace ? x->last_post : tick(CLOCK_MONOTONIC), issued + n - done);
            ++x->submissions;
            x->posts += s->db_group == 1 ? 1 : (n + s->chain - 1) / s->chain;
            issued += n;
            pos += n;
            if (issued == boundary) {
                boundary += l->span;
                pos += s->nwr - l->span;
                if (stream && issued - base == period) {
                    base = issued;
                    pos = l->first;
                    epoch += (uint64_t)MAX_SQ << 32;
                }
            }
            if (issued - done > x->peak) x->peak = issued - done;
        }
        if (turn != UINT_MAX) {
            unsigned posted = x->submissions - start_posts;
            if (posted > l->peak_turn_posts) l->peak_turn_posts = posted;
        }
        uint64_t t = s->trace ? tick(CLOCK_MONOTONIC) : 0;
        int n = poll_cq(jfc, s->poll, cr);
        if (s->trace) {
            uint64_t now = tick(CLOCK_MONOTONIC);
            x->pending_sum += issued - done;
            if (n > 0) {
                x->full_polls += (unsigned)n == s->poll;
                if (!done) x->first_cr = now;
                x->last_cr = now;
            }
            x->poll_ns += now - t;
            t = now;
        }
        if (n < 0 || n > (int)s->poll) fail("poll", step, n);
        uint64_t received = n && l->clock.enabled ? (s->trace ? t : tick(CLOCK_MONOTONIC)) : 0;
        ++x->polls;
        x->cqes += (unsigned)n;
        x->empty += n == 0;
        if ((unsigned)n > x->max_polled) x->max_polled = n;
        for (int j = 0; j < n; ++j) {
            if (cr[j].status != URMA_CR_SUCCESS) fail("status", step, cr[j].status);
            if (cr[j].flag.bs.s_r || !cr[j].flag.bs.jetty || cr[j].local_id != local_id)
                fail("completion", step, j);
            if (s->cqe_group) {
                done += retire_group(l, step, cr[j].user_ctx, period, done, issued);
                continue;
            }
            if (s->linear_cq) {
                if (done == issued || cr[j].user_ctx != expected) fail("linear_completion", step, done);
                ++expected;
                if (++done == next_period) {
                    expected += ((uint64_t)MAX_SQ << 32) - period;
                    next_period += period;
                }
                continue;
            }
            uint64_t id;
            if (stream) {
                id = stream_completion(l, cr[j].user_ctx, period);
            } else {
                id = cr[j].user_ctx - epoch;
                if (id >= issued || seen[id]) fail("completion", step, j);
                seen[id] = 1;
            }
            if (s->order_group && (s->order_bits & 1) && id != done) fail("order_completion", step, j);
            x->reordered += id != done;
            ++done;
        }
        if (stream && l->marks && done >= l->next_mark) bw16_mark(l, x, issued, done, count);
        if (n && l->clock.enabled) {
            sq_reap(&l->clock, received, issued - done, done, count);
            if (s->cqe_group) l->clock.group_tails += n;
            if (s->order_group) {
                unsigned width = s->order_group * s->chain;
                for (unsigned k = done - n + 1; k <= done; ++k)
                    l->clock.group_tails += !((k % l->span) % width);
            }
        }
        if ((s->cqe_group || s->order_group) && n) {
#if defined(__aarch64__)
            __asm__ volatile("dmb oshld" ::: "memory");
#else
            __atomic_thread_fence(__ATOMIC_ACQUIRE);
#endif
        }
        if (s->trace) {
            x->drains += n && issued == done && issued < count;
            x->reap_ns += tick(CLOCK_MONOTONIC) - t;
        }
        if (!resume && s->backoff) poll_delay(s, x, &delay, n);
        if (!(x->polls & 1023)) {
            uint64_t now = tick(CLOCK_MONOTONIC);
            if (stream && progress != done) {
                progress_ns = now;
                progress = done;
            } else if (now - progress_ns > UINT64_C(5000000000)) {
                fail("timeout", step, done);
            }
        }
        if (resume && done < count) {
            *resume = (cursor){.issued = issued, .epoch = epoch, .pos = pos, .base = base,
                               .expected = expected, .next_period = next_period,
                               .boundary = boundary, .progress = progress, .progress_ns = progress_ns};
            x->completed = done;
            return;
        }
    }
    __atomic_thread_fence(__ATOMIC_SEQ_CST);
    x->elapsed = tick(CLOCK_MONOTONIC) - x->start;
    if (l->clock.enabled) sq_end(l, x);
    if (!resume) x->cpu = tick(CLOCK_THREAD_CPUTIME_ID) - cpu;
    x->completed = done;
    if (x->cqes != (s->stream ? l->expected_cqes * rounds(s, step) : count))
        fail("cqe_count", step, x->cqes);
    if (poll_cq(jfc, s->poll, cr) != 0) fail("residual", step, 0);
}

static void transfer(lane *l, unsigned step, sample *x)
{
    drive(l, step, x, NULL);
}

#include "bw10_schedule.h"

static void run_issuer(lane *leader, unsigned step)
{
    if (leader->s->schedule) {
        bw10_issue(leader, step);
        return;
    }
    const shape *s = leader->s;
    lane *lanes = leader - leader->rank;
    const unsigned k = s->issuers;
    if (k == s->jettys || step < WARM || step >= WARM + s->steps) {
        for (unsigned i = leader->rank; i < s->jettys; i += k) {
            lanes[i].x = (sample){0};
            transfer(&lanes[i], step, &lanes[i].x);
        }
        if (s->stream && step == WARM) {
            leader->issuer_start = leader->x.start;
            leader->issuer_end = leader->x.start + leader->x.elapsed;
            leader->issuer_cpu = leader->x.cpu;
        }
        return;
    }

    cursor state[MAX_SQ] = {0};
    unsigned delay = 0, pending = s->jettys / k;
    for (unsigned i = leader->rank; i < s->jettys; i += k) lanes[i].x = (sample){0};
    uint64_t cpu = tick(CLOCK_THREAD_CPUTIME_ID);
    leader->issuer_start = tick(CLOCK_MONOTONIC);
    while (pending) {
        int progress = 0;
        sample *idle = NULL;
        for (unsigned i = leader->rank; i < s->jettys; i += k) {
            lane *l = lanes + i;
            sample *x = &l->x;
            unsigned goal = l->span * s->burst * rounds(s, step);
            if (x->completed == goal) continue;
            unsigned before = x->completed;
            drive(l, step, x, &state[i]);
            progress |= x->completed != before;
            if (x->completed == goal) --pending;
            else idle = x;
        }
        if (pending && s->backoff) poll_delay(s, idle, &delay, progress);
    }
    leader->issuer_end = tick(CLOCK_MONOTONIC);
    leader->issuer_cpu = tick(CLOCK_THREAD_CPUTIME_ID) - cpu;
}

static void meet(lane *l)
{
    int rc = pthread_barrier_wait(l->gate);
    if (rc && rc != PTHREAD_BARRIER_SERIAL_THREAD) fail("barrier", 0, rc);
}

static void pin(lane *l)
{
    if (l->cpu < 0) return;
    cpu_set_t mask;
    CPU_ZERO(&mask);
    CPU_SET(l->cpu, &mask);
    if (pthread_setaffinity_np(pthread_self(), sizeof(mask), &mask) || sched_getcpu() != l->cpu)
        fail("pin", 0, l->rank);
}

// With a resident plan, poison and verify every physical slot in both owner phases.
static unsigned postflight_count(const lane *l)
{
    return l->s->sq_reuse ? 2 * l->physical_slots / (l->span * l->s->burst) : l->s->replay;
}

static void *submitter(void *arg)
{
    lane *l = arg;
    pin(l);
    unsigned stop = WARM + l->s->steps + l->s->replay + validation_rounds(l->s);
    for (unsigned step = 0; step < stop; step += rounds(l->s, step)) {
        if (l->s->stream && step == WARM) meet(l);
        meet(l);
        run_issuer(l, step);
        meet(l);
        if (!step && l->s->sq_reuse) stop += postflight_count(l) - 1;
    }
    meet(l);
    return NULL;
}

static void start_pool(lane *lanes, pthread_barrier_t *gate, const shape *s, perftest_context_t *ctx,
                       urma_jfs_wr_t *wrs)
{
    const unsigned n = s->jettys, k = s->issuers, chains = (s->nwr + s->chain - 1) / s->chain;
    const char *cpus = getenv("HS_CPUS");
#ifndef SPARSE_FAKE
    if (!cpus && k > 1) fail("HS_CPUS", 0, 0);
#endif
    cpu_set_t allowed;
    if (cpus && sched_getaffinity(0, sizeof(allowed), &allowed)) fail("affinity", 0, errno);
    if (!n || n > MAX_SQ || chains < n || s->depth % n || s->depth / n < s->chain)
        fail("shards", 0, n);
    if (!k || k > n || n % k) fail("HS_ISSUERS", 0, k);
    if (k > 1 && pthread_barrier_init(gate, NULL, k)) fail("barrier_init", 0, k);
    for (unsigned i = 0; i < n; ++i) {
        unsigned first = (chains * i / n) * s->chain;
        unsigned end = i + 1 == n ? s->nwr : (chains * (i + 1) / n) * s->chain;
        lane *l = lanes + i;
        *l = (lane){.s=s, .ctx=ctx, .wrs=wrs, .gate=gate, .rank=i, .first=first,
                    .span=end-first, .depth=s->depth/n, .cpu=-1};
        l->seen = malloc(l->span * s->burst);
        if (!l->seen) fail("allocate", 0, i);
        if (s->progress) {
            l->marks = calloc(BW16_MARKS + 1, sizeof(*l->marks));
            if (!l->marks) fail("progress_alloc", 0, i);
        }
        if (s->schedule) {
            unsigned width = s->cqe_group * s->chain;
            l->expected_cqes = s->burst * (width ? (l->span + width - 1) / width : l->span);
        } else if (s->stream) allocate_ring(l);
        if (cpus && i < k) {
            char *next;
            long core = strtol(cpus, &next, 10);
            if (*cpus < '0' || *cpus > '9' || core < 0 || core >= CPU_SETSIZE ||
                !CPU_ISSET(core, &allowed) || *next != (i + 1 < k ? ',' : '\0')) fail("HS_CPUS", 0, i);
            CPU_CLR(core, &allowed);
            cpus = next + 1;
            l->cpu = (int)core;
        }
    }
    for (unsigned i = 1; i < k; ++i)
        if (pthread_create(&lanes[i].thread, NULL, submitter, lanes + i)) fail("pthread_create", 0, i);
    pin(lanes);
}

static void stop_pool(lane *lanes, unsigned n)
{
    unsigned k = lanes->s->issuers;
    if (k > 1) {
        meet(lanes);
        for (unsigned i = 1; i < k; ++i)
            if (pthread_join(lanes[i].thread, NULL)) fail("pthread_join", 0, i);
        if (pthread_barrier_destroy(lanes->gate)) fail("barrier_destroy", 0, 0);
    }
    for (unsigned i = 0; i < n; ++i) {
        free(lanes[i].marks);
        free(lanes[i].records);
        free(lanes[i].chains);
        free(lanes[i].seen);
    }
}

static void stamp(const lane *lanes, const shape *s, unsigned step)
{
    for (unsigned i = 0; i < s->jettys; ++i) {
        const lane *l = lanes + i;
        uint64_t id = tag(step, i);
        for (unsigned b = 0; b < s->burst; ++b) {
            urma_jfs_wr_t *w = l->wrs + b * s->nwr + l->first;
            for (unsigned k = 0; k < l->span; ++k) {
                if (!step) {
                    w[k].tjetty = l->ctx->import_tjetty[i];
                    if (s->db_group > 1 && !s->wqe_replay) {
                        int link = k + 1 < l->span && (k + 1) % (s->chain * s->db_group);
                        w[k].next = link ? &w[k + 1] : NULL;
                    }
                    unsigned width = (s->order_group | s->cqe_group) * s->chain;
                    if (width) {
                        int last = k + 1 == l->span || (k + 1) % width == 0;
                        w[k].flag.bs.comp_order = s->order_bits & 1;
                        w[k].flag.bs.place_order = (s->order_bits & 2) ?
                            (last ? URMA_STRONG_ORDER : URMA_RELAX_ORDER) : 0;
                        w[k].flag.bs.fence = (s->order_bits & 4) && last && k % width != 0;
                        w[k].flag.bs.complete_enable = !s->cqe_group || last;
                    }
                }
                w[k].user_ctx = id++;
            }
        }
    }
}

static void prepare_wqes(lane *lanes, const shape *s)
{
    for (unsigned i = 0; i < s->jettys; ++i) {
        lane *l = lanes + i;
        unsigned count = l->span * s->burst;
        urma_jfs_wr_t *w = malloc(count * sizeof(*w));
        if (!w) fail("wqe_alloc", 0, i);
        for (unsigned b = 0; b < s->burst; ++b)
            memcpy(w + b * l->span, l->wrs + b * s->nwr + l->first, l->span * sizeof(*w));
        for (unsigned j = 0; j < count; ++j) w[j].next = NULL;
        int rc = api.prepare(l->ctx->jetty[i], w, count, &l->wqe_plan);
        if (rc || !l->wqe_plan) provider_error("wqe_prepare", 0, i, rc ? rc : EPROTO);
        free(w);
        if (s->sq_reuse) {
            rc = api.prefill(l->wqe_plan, s->sq_reuse, s->chain * s->cqe_group, i, &l->physical_slots);
            if (rc) provider_error("sq_prefill", 0, i, rc);
            if (!l->physical_slots || l->physical_slots % count || l->physical_slots != lanes[0].physical_slots)
                fail("sq_period", 0, i);
        }
    }
}

static bw8_stats finish_experiment(lane *lanes, const shape *s)
{
    bw8_stats total = {0};
    for (unsigned i = 0; i < s->jettys; ++i) {
        lane *l = lanes + i;
        urma_cr_t cr[POLL];
        if (poll_cq(l->ctx->jfc_s[i], s->poll, cr) != 0) fail("late_completion", 0, i);
        if (!s->wqe_replay) continue;
        bw8_stats t = {0};
        unsigned n = l->span * s->burst;
        unsigned width = s->chain * s->db_group;
        unsigned posts = (l->span + width - 1) / width * s->burst;
        unsigned runs = WARM + s->steps + postflight_count(l);
        int rc = api.stats(l->wqe_plan, &t);
        if (rc) provider_error("wqe_stats", 0, i, rc);
        if (t.prepared != n || t.wrs != n * runs ||
            t.posts != posts * runs || t.doorbells != t.posts || t.rejected || t.deferred)
            fail("wqe_stats", 0, i);
        if (s->sq_reuse) {
            uint64_t ids = s->sq_reuse == BW8_TAIL_ID ? t.wrs / (s->chain * s->cqe_group) : 0;
            if (t.reuse != s->sq_reuse || t.ring_slots != l->physical_slots || t.prefilled != t.ring_slots ||
                t.owner_stores != t.wrs || t.wrid_stores != ids || t.wraps != t.wrs / t.ring_slots)
                fail("sq_reuse_stats", 0, i);
            total.reuse = t.reuse;
            total.ring_slots += t.ring_slots;
            total.prefilled += t.prefilled;
            total.owner_stores += t.owner_stores;
            total.wrid_stores += t.wrid_stores;
        }
        rc = api.release(l->wqe_plan);
        if (rc) provider_error("wqe_release", 0, i, rc);
        l->wqe_plan = NULL;
        total.prepared += t.prepared;
        total.posts += t.posts;
        total.wrs += t.wrs;
        total.doorbells += t.doorbells;
        total.wraps += t.wraps;
        total.rejected += t.rejected;
        total.deferred += t.deferred;
    }
    return total;
}

static void dispatch(lane *lanes, unsigned step, sample *x)
{
    unsigned n = lanes->s->jettys, k = lanes->s->issuers;
    if (n == 1 && !lanes->s->schedule) {
        transfer(lanes, step, x);
        x->overlap_ns = x->elapsed;
        if (lanes->s->stream && step == WARM) {
            lanes->issuer_cpu = x->cpu;
            x->issuer_begin = x->lane_begin = x->start;
            x->issuer_overlap = x->elapsed;
        }
    } else {
        x->start = tick(CLOCK_MONOTONIC);
        if (k > 1) meet(lanes);
        run_issuer(lanes, step);
        if (k > 1) meet(lanes);
        uint64_t end = tick(CLOCK_MONOTONIC);
        uint64_t earliest = end, latest = 0, first_done = end, last_done = 0;
        x->elapsed = end - x->start;
        for (unsigned i = 0; i < n; ++i) {
            const sample *r = &lanes[i].x;
            uint64_t stop = r->start + r->elapsed;
            if (r->start < x->start || stop > end || r->completed != lanes[i].span * lanes->s->burst * rounds(lanes->s, step) ||
                r->peak > lanes[i].depth ||
                r->post_ns + r->poll_ns + r->reap_ns + r->stamp_ns + r->backoff_ns > r->elapsed)
                fail("lane", step, i);
            if (earliest > r->start) earliest = r->start;
            if (latest < r->start) latest = r->start;
            if (first_done > stop) first_done = stop;
            if (last_done < stop) last_done = stop;
            x->cpu += r->cpu;
            x->crossings += r->crossings;
            x->slot_stalls += r->slot_stalls;
            x->stamp_ns += r->stamp_ns;
            x->backoff_ns += r->backoff_ns;
            x->backoff_events += r->backoff_events;
            x->post_ns += r->post_ns;
            x->poll_ns += r->poll_ns;
            x->reap_ns += r->reap_ns;
            x->posts += r->posts;
            x->submissions += r->submissions;
            x->polls += r->polls;
            x->empty += r->empty;
            x->reordered += r->reordered;
            x->completed += r->completed;
            x->cqes += r->cqes;
            x->peak += r->peak;
            if (r->max_polled > x->max_polled) x->max_polled = r->max_polled;
        }
        x->overlap_ns = first_done > latest ? first_done - latest : 0;
        x->dispatch_ns = x->elapsed - (last_done - earliest);
        if ((lanes->s->stream || k < n) && step >= WARM && step < WARM + lanes->s->steps) {
            uint64_t last_start = 0, first_stop = end;
            x->cpu = 0;
            for (unsigned i = 0; i < k; ++i) {
                if (lanes[i].issuer_start > last_start) last_start = lanes[i].issuer_start;
                if (lanes[i].issuer_end < first_stop) first_stop = lanes[i].issuer_end;
                x->cpu += lanes[i].issuer_cpu;
            }
            x->lane_begin = latest;
            x->issuer_begin = last_start;
            x->issuer_overlap = first_stop > last_start ? first_stop - last_start : 0;
        }
    }
    if (step >= WARM && step < WARM + lanes->s->steps) {
        for (unsigned i = 0; i < n; ++i) {
            const sample *r = n == 1 && !lanes->s->schedule ? x : &lanes[i].x;
            if (x->lanes) x->lanes[i] = *r;
            if (lanes->s->schedule && !lanes->s->stream) x->lane_cqes[i] = r->cqes;
            lanes[i].turns += r->polls;
            lanes[i].wrs_done += r->completed;
            lanes[i].posts += r->posts;
            lanes[i].cqes += r->cqes;
        }
    }
}

static void gate(int fd, char *tag)
{
#if !defined(SPARSE_FAKE) || defined(SPARSE_PEER)
    if (HS_SYNC(fd, tag)) fail("sync", 0, 0);
#else
    (void)fd;
    (void)tag;
#endif
}

static unsigned permute_slot(unsigned index, unsigned slots, unsigned seed)
{
    unsigned mask = slots - 1;
    unsigned shift = 1 + __builtin_ctz(slots) / 2;
    unsigned x = (index + seed) & mask;
    x = ((x ^ (x >> shift)) * 0x85ebca6bu) & mask;
    x = (((x ^ (x >> shift)) + (seed >> 8)) * 0xc2b2ae35u) & mask;
    return x ^ (x >> shift);
}

#include "bw17_source.h"

// indexed_bandwidth.py orders selected parents by first occurrence, then rows by source address.
static void positions(const shape *s, unsigned step, unsigned *pos)
{
    if (s->page_kib) {
        page_positions(s, pos);
        return;
    }
    if (!s->pattern) {
        for (unsigned i = 0; i < s->rows; ++i)
            pos[i] = s->seed ? permute_slot(i + step * s->rows, s->slots, s->seed) :
                     (i * (s->scatter ? 2654435761u : 1u) + step * 8191u) & (s->slots - 1);
        return;
    }
    unsigned per = s->rows / s->requests, used = 0;
    for (unsigned slot = 0; slot < s->requests; ++slot) {
        uint64_t mask[MAX_PAGES];
        unsigned parents[MAX_PAGES / 64], count = 0;
        unsigned char seen[MAX_PAGES / 64] = {0};
        memset(mask, 0, s->pages * sizeof(mask[0]));
        for (unsigned i = 0; i < per; ++i) {
            unsigned page = (step * 17 + i * 67) & (s->pages - 1);
            unsigned row = (step + slot + i * 13 + i / s->pages * 31) & 63;
            if (s->pattern == 1) {
                pos[used++] = (slot * s->pages + page) * 64 + row;
                continue;
            }
            if (!seen[page / 64]) {
                seen[page / 64] = 1;
                parents[count++] = page / 64;
            }
            mask[page] |= UINT64_C(1) << row;
        }
        for (unsigned k = 0; k < count; ++k) {
            unsigned first = parents[k] * 64;
            for (unsigned p = first; p < first + 64; ++p) {
                for (uint64_t bits = mask[p]; bits; bits &= bits - 1)
                    pos[used++] = (slot * s->pages + p) * 64 + __builtin_ctzll(bits);
            }
        }
    }
    if (used != s->rows) fail("trace", step, used);
}

typedef struct {
    urma_jfs_wr_t *wr;
    urma_sge_t *src, *dst;
    unsigned *pos;
    unsigned char *gold, *expected, *out;
    uint64_t from, to;
    size_t payload, span;
} plan;

static void fill_slot(unsigned char *p, size_t n, unsigned row)
{
    uint32_t v = row + 73;
    for (size_t i = 0; i < n; ++i) {
        v = 1664525u * v + 1013904223u;
        p[i] = (unsigned char)(v >> 24);
    }
}

static void fill_source(const shape *s, unsigned char *base, size_t n)
{
    if (s->pattern || !s->reuse) {
        fill(base, n);
        return;
    }
    unsigned *pos = malloc(s->rows * sizeof(*pos));
    if (!pos) fail("source_plan", 0, 0);
    unsigned batches = s->burst * (s->repeat_bank ? 1 : s->plan_banks);
    for (unsigned b = 0; b < batches; ++b) {
        positions(s, b, pos);
        for (unsigned i = 0; i < s->rows; ++i)
            fill_slot(base + (size_t)pos[i] * s->stride, s->bytes, pos[i]);
    }
    free(pos);
}

#include "bw11_source.h"
#include "urma_sparse_memory.h"
#include "bw10_pack.h"

static void prepare(perftest_context_t *c, const shape *s, plan *p, unsigned phase, int init, int issuer)
{
    if (s->pack_rows) {
        prepare_packed(c, s, p, issuer);
        return;
    }
    uint64_t *order = NULL;
    if (issuer && s->source_order) {
        order = malloc(sizeof(*order) * s->rows);
        if (!order) fail("order_allocate", phase, 0);
    }
    for (unsigned b = 0; b < s->burst; ++b) {
        positions(s, phase * s->burst + b, p->pos);
        if (order) {
            for (unsigned i = 0; i < s->rows; ++i) order[i] = ((uint64_t)p->pos[i] << 32) | i;
            qsort(order, s->rows, sizeof(*order), cmp);
            if (s->source_order == 1)
                for (unsigned i = 0; i < s->rows; ++i) p->pos[i] = order[i] >> 32;
        }
        unsigned cursor = 0, wire = 0;
        for (unsigned k = 0; k < s->nwr; ++k) {
            unsigned i = b * s->nwr + k;
            if (cursor >= s->rows) fail("plan", phase, k);
            unsigned n = s->rows - cursor < s->group ? s->rows - cursor : s->group;
            const unsigned start = p->pos[cursor];
            unsigned hole = s->gap && cursor + 1 < s->rows && p->pos[cursor + 1] == start + 2 &&
                            start / 64 == (start + 2) / 64;
            const unsigned len = hole ? 3 : n;
            size_t off = b * p->span + GUARD;
            if (issuer && init) {
                urma_jfs_wr_t *wr = &p->wr[i];
                wr->opcode = s->write ? URMA_OPC_WRITE : URMA_OPC_READ;
                wr->flag.bs.complete_enable = 1;
                wr->next = k + 1 < s->nwr && (k + 1) % s->chain ? wr + 1 : NULL;
                wr->rw.src = (urma_sg_t){p->src + b * s->rows + cursor, n};
                wr->rw.dst = (urma_sg_t){p->dst + i * (1 + s->split), 1 + s->split};
            }
            if (issuer) {
                urma_sge_t *d = p->wr[i].rw.dst.sge;
                d[0].tseg = s->write ? c->import_tseg[0] : c->local_tseg[0];
                unsigned dst = s->source_order == 2 ? (uint32_t)order[k] : wire;
                d[0].addr = p->to + off + dst * (s->split ? 576 : s->bytes);
                d[0].len = s->split ? 576 : len * s->bytes;
                if (s->split) {
                    d[1].tseg = d[0].tseg;
                    d[1].addr = p->to + off + s->rows * 576 + wire * 8;
                    d[1].len = 8;
                }
            }
            for (unsigned j = 0; j < n; ++j) {
                size_t raw = (size_t)p->pos[cursor + j] * s->stride;
                if (issuer) {
                    urma_sge_t *src = p->wr[i].rw.src.sge + j;
                    // Mapped READ sorts only submissions. The golden destination stays in original request order.
                    src->addr = p->from + (s->source_order == 2 ? (order[k] >> 32) * s->stride : raw);
                    src->tseg = s->write ? c->local_tseg[0] : c->import_tseg[0];
                    src->len = hole ? 3 * s->bytes : s->bytes;
                }
                if (!p->expected) continue;
                if (!s->pattern && s->reuse) {
                    fill_slot(p->gold, s->bytes, p->pos[cursor + j]);
                    raw = 0;
                }
                unsigned char *e = p->expected + b * p->payload;
                if (s->split) {
                    memcpy(e + wire * 576, p->gold + raw, 576);
                    memcpy(e + s->rows * 576 + wire * 8, p->gold + raw + 576, 8);
                } else {
                    memcpy(e + (wire + j) * s->bytes, p->gold + raw, (hole ? 3 : 1) * s->bytes);
                }
            }
            wire += len;
            cursor += n + hole;
        }
        if (cursor != s->rows || wire != s->wire_rows) fail("plan", phase, cursor);
    }
    free(order);
}

static void poison(const plan *p, unsigned burst)
{
    for (unsigned b = 0; b < burst; ++b) {
        unsigned char *dest = p->out + b * p->span;
        memset(dest, 0x5a, GUARD);
        memset(dest + GUARD + p->payload, 0x5a, GUARD);
        for (size_t i = 0; i < p->payload; ++i) dest[GUARD + i] = p->expected[b * p->payload + i] ^ 0xff;
    }
}

static void verify(const plan *p, unsigned burst, unsigned step)
{
    for (unsigned b = 0; b < burst; ++b) {
        unsigned char *dest = p->out + b * p->span;
        if (memcmp(dest + GUARD, p->expected + b * p->payload, p->payload)) fail("content", step, b);
        for (unsigned j = 0; j < GUARD; ++j)
            if (dest[j] != 0x5a || dest[GUARD + p->payload + j] != 0x5a) fail("guard", step, b);
    }
}

static const char *bond_name(const shape *s)
{
    switch (s->bond) {
        case BONDP_BONDING_MODE_STANDALONE + 1: return "standalone";
        case BONDP_BONDING_MODE_BALANCE + 1: return "balance";
        case BONDP_BONDING_MODE_ACTIVE_BACKUP + 1: return "active_backup";
        default: return "none";
    }
}

typedef struct {
    uint64_t final_ns, postflight_ns;
    unsigned postflight_steps;
    bw8_stats wqe;
    uint64_t encode_ns;
} checks;

static void report_checks(const shape *s, checks verified)
{
    if (s->isolate_order) printf("\"order_bits\":%u,", s->order_bits);
    printf("\"exclusive\":%s,\"wqe_replay\":%s,\"db_group\":%u,\"cqe_group\":%u,\"order_group\":%u,\"per_wr_status\":%s,",
           s->exclusive ? "true" : "false", s->wqe_replay ? "true" : "false", s->db_group,
           s->cqe_group, s->order_group, s->cqe_group ? "false" : "true");
    if (s->progress || s->linear_cq) printf("\"progress\":%u,\"linear_cq\":%u,", s->progress, s->linear_cq);
    printf("\"stream\":%u,\"issuers\":%u,", s->stream, s->issuers);
    printf("\"shared_jfc\":%u,\"send_jfc_owner\":[", s->shared_jfc);
    for (unsigned i = 0; i < s->jettys; ++i) printf("%s%u", i ? "," : "", sparse_send_jfc(i));
    printf("],");
    if (s->pack_rows) printf("\"pack_rows\":%u,", s->pack_rows);
    printf("\"schedule\":%u,\"queue_stats\":%u,", s->schedule, s->queue_stats);
    printf("\"refill_posts\":%u,", s->refill_posts);
    printf("\"plan_banks\":%u,\"repeat_bank\":%u,\"source_offset\":%u,\"bank_validation_steps\":%u,",
           s->plan_banks, s->repeat_bank, s->source_offset, validation_rounds(s));
    printf("\"replay\":%u,\"backoff\":%u,\"warmup_steps\":%u,\"verified_steps\":%u,"
           "\"postflight_steps\":%u,\"final_verify_ns\":%" PRIu64 ",\"postflight_verify_ns\":%" PRIu64
           ",\"final_verified\":true,\"verified\":%s}\n", s->replay, s->backoff, WARM,
           s->replay ? 0 : s->steps, verified.postflight_steps, verified.final_ns, verified.postflight_ns,
           s->replay ? "false" : "true");
}

static void report_issuers(const shape *s, const lane *lanes, const sample *x)
{
    printf(",\"all_issuers_ns\":%" PRIu64 ",\"issuer_cpu_ns_list\":[", x->issuer_overlap);
    for (unsigned i = 0; i < s->issuers; ++i) printf("%s%" PRIu64, i ? "," : "", lanes[i].issuer_cpu);
    printf("],\"lane_turns\":[");
    for (unsigned i = 0; i < s->jettys; ++i) printf("%s%" PRIu64, i ? "," : "", lanes[i].turns);
    printf("],\"submit_calls\":%u,\"lane_cqes\":[", x->submissions);
    for (unsigned i = 0; i < s->jettys; ++i) printf("%s%" PRIu64, i ? "," : "", lanes[i].cqes);
    printf("],\"inferred_wrs\":%u", x->completed - x->cqes);
}

static void report_queue_stats(const shape *s, const lane *lanes)
{
    printf("\"sq_timing\":[");
    for (unsigned i = 0; i < s->jettys; ++i) {
        const sq_clock *q = &lanes[i].clock;
        printf("%s{\"sq\":%u,\"active_ns\":%" PRIu64 ",\"initial_post_ns\":%" PRIu64 ",\"pending_wr_ns\":%" PRIu64
               ",\"starved_ns\":%" PRIu64 ",\"max_starved_ns\":%" PRIu64 ",\"starvations\":%" PRIu64
               ",\"peak_wr\":%u,\"group_tails\":%" PRIu64 ",\"max_group_skew_ns\":%" PRIu64,
               i ? "," : "", i, q->active_ns, q->initial_post_ns, q->pending_wr_ns, q->starved_ns, q->max_starved_ns,
               q->starvations, q->peak_wr, q->group_tails, q->max_group_skew_ns);
        if (s->stream) {
            printf(",\"retire_ns_wr\":[");
            for (unsigned j = 0; j < q->marks; ++j)
                printf("%s[%" PRIu64 ",%u]", j ? "," : "", q->time_ns[j], q->retired[j]);
            printf("]");
        }
        printf("}");
    }
    printf("],");
}

static void report_batch_cqes(const shape *s, const sample *x)
{
    printf(",\"submit_calls\":%u,\"inferred_wrs\":%u,\"lane_cqes\":[", x->submissions,
           x->completed - x->cqes);
    for (unsigned i = 0; i < s->jettys; ++i) printf("%s%u", i ? "," : "", x->lane_cqes[i]);
    putchar(']');
}

static void report(const shape *s, const sample *samples, uint64_t begin, uint64_t end, uint64_t wall,
                   uint64_t finish, uint64_t acknowledged, const lane *lanes, checks verified, int perf_enabled)
{
    uint64_t times[MAX_STEPS];
    sample total = {0};
    unsigned overlap_windows = 0;
    unsigned frames = s->stream ? 1 : s->steps;
    unsigned batches = s->burst * rounds(s, WARM);
    uint64_t useful = (uint64_t)s->rows * s->bytes * batches;
    uint64_t bytes = (uint64_t)s->wire_rows * s->bytes * batches;
    for (unsigned i = 0; i < frames; ++i) {
        const sample *x = samples + i;
        times[i] = x->elapsed;
        if (!x->elapsed || x->completed != s->nwr * batches ||
            x->posts != ((s->nwr + s->chain - 1) / s->chain) * batches ||
            x->crossings > (rounds(s, WARM) - 1) * s->jettys || x->slot_stalls > x->polls ||
            x->peak > s->depth || x->max_polled > s->poll ||
            x->post_ns + x->poll_ns + x->reap_ns + x->stamp_ns + x->backoff_ns > x->elapsed * s->issuers ||
            x->backoff_events > x->empty) fail("accounting", i, 0);
        total.elapsed += x->elapsed;
        total.issuer_overlap += x->issuer_overlap;
        total.crossings += x->crossings;
        total.slot_stalls += x->slot_stalls;
        overlap_windows += x->overlap_ns > 0;
        total.overlap_ns += x->overlap_ns;
        total.dispatch_ns += x->dispatch_ns;
        total.cpu += x->cpu;
        total.stamp_ns += x->stamp_ns;
        total.pack_ns += x->pack_ns;
        total.pack_cpu_ns += x->pack_cpu_ns;
        total.backoff_ns += x->backoff_ns;
        total.backoff_events += x->backoff_events;
        total.post_ns += x->post_ns;
        total.poll_ns += x->poll_ns;
        total.reap_ns += x->reap_ns;
        total.posts += x->posts;
        total.submissions += x->submissions;
        total.polls += x->polls;
        total.empty += x->empty;
        total.reordered += x->reordered;
        total.completed += x->completed;
        total.cqes += x->cqes;
        if (s->schedule && !s->stream)
            for (unsigned j = 0; j < s->jettys; ++j) total.lane_cqes[j] += x->lane_cqes[j];
        total.prepare_ns += x->prepare_ns;
        total.verify_ns += x->verify_ns;
        total.sync_ns += x->sync_ns;
        if (x->peak > total.peak) total.peak = x->peak;
        if (x->max_polled > total.max_polled) total.max_polled = x->max_polled;
        if (s->windows || s->stream) {
            fputs(s->stream ? "SPARSE_STREAM " : "SPARSE_WINDOW ", stdout);
            printf("{\"index\":%u,\"start_ns\":%" PRIu64 ",\"elapsed_ns\":%" PRIu64
                   ",\"wrs\":%u,\"posts\":%u,\"bytes\":%" PRIu64 ",\"useful_bytes\":%" PRIu64
                   ",\"polls\":%" PRIu64 ",\"empty_polls\":%" PRIu64 ",\"issuer_cpu_ns\":%" PRIu64
                   ",\"post_ns\":%" PRIu64 ",\"poll_ns\":%" PRIu64 ",\"reap_ns\":%" PRIu64
                   ",\"prepare_ns\":%" PRIu64 ",\"verify_ns\":%" PRIu64 ",\"sync_ns\":%" PRIu64
                   ",\"all_lanes_ns\":%" PRIu64 ",\"dispatch_ns\":%" PRIu64
                   ",\"stamp_ns\":%" PRIu64 ",\"backoff_ns\":%" PRIu64 ",\"backoff_events\":%" PRIu64,
                   i, x->start, x->elapsed, x->completed, x->posts, bytes, useful, x->polls, x->empty,
                   x->cpu, x->post_ns, x->poll_ns, x->reap_ns, x->prepare_ns, x->verify_ns, x->sync_ns,
                   x->overlap_ns, x->dispatch_ns, x->stamp_ns, x->backoff_ns, x->backoff_events);
            if (s->pack_rows) {
                putchar(',');
                report_pack(x, useful);
            }
            if (s->stream) {
                printf(",\"steps\":%u,\"ring_slots\":%u,\"crossings\":%" PRIu64 ",\"slot_stalls\":%" PRIu64,
                       s->steps, s->burst, x->crossings, x->slot_stalls);
                printf(",\"issuer_begin_ns\":%" PRIu64 ",\"lane_begin_ns\":%" PRIu64,
                       x->issuer_begin, x->lane_begin);
                printf(",\"cqes\":%u", x->cqes);
                report_issuers(s, lanes, x);
            } else if (s->schedule) {
                printf(",\"cqes\":%u", x->cqes);
                report_batch_cqes(s, x);
            }
            if (x->lanes) {
                fputs(",\"lanes\":[", stdout);
                for (unsigned j = 0; j < s->jettys; ++j) {
                    const sample *t = x->lanes + j;
                    char cpu[24] = "null";
                    if (s->issuers == s->jettys) snprintf(cpu, sizeof(cpu), "%" PRIu64, t->cpu);
                    printf("%s{\"entry\":%" PRIu64 ",\"last_post\":%" PRIu64 ",\"first_cr\":%" PRIu64
                           ",\"last_cr\":%" PRIu64 ",\"exit\":%" PRIu64 ",\"cpu_ns\":%s"
                           ",\"peak\":%u,\"polls\":%" PRIu64 ",\"empty\":%" PRIu64 ",\"wrs\":%u",
                           j ? "," : "", t->start - x->start, t->last_post - x->start, t->first_cr - x->start,
                           t->last_cr - x->start, t->start + t->elapsed - x->start, cpu, t->peak,
                           t->polls, t->empty, t->completed);
                    if (!s->stream && s->issuers < s->jettys) printf(",\"issuer\":%u", j % s->issuers);
                    if (s->schedule && !s->stream) printf(",\"cqes\":%u", t->cqes);
                    if (s->stream) {
                        printf(",\"issuer\":%u,\"crossed\":%" PRIu64 ",\"pending_sum\":%" PRIu64
                               ",\"drains\":%" PRIu64 ",\"full_polls\":%" PRIu64, j % s->issuers,
                               t->crossings, t->pending_sum, t->drains, t->full_polls);
                        printf(",\"cqes\":%u", t->cqes);
                    }
                    putchar('}');
                }
                putchar(']');
            }
            puts("}");
        }
    }
    char p50[24] = "null", p99[24] = "null";
    if (!s->stream) {
        qsort(times, frames, sizeof(*times), cmp);
        snprintf(p50, sizeof(p50), "%" PRIu64, times[(frames*50-1)/100]);
        snprintf(p99, sizeof(p99), "%" PRIu64, times[(frames*99-1)/100]);
    }
    bytes *= frames;
    useful *= frames;
    printf("SPARSE_RESULT {\"jettys\":%u,\"lane_depth\":%u,\"overlap_windows\":%u,\"all_lanes_ns\":%" PRIu64
           ",\"dispatch_ns\":%" PRIu64 ",\"lane_wrs\":[", s->jettys, s->depth / s->jettys,
           overlap_windows, total.overlap_ns, total.dispatch_ns);
    for (unsigned i = 0; i < s->jettys; ++i) printf("%s%" PRIu64, i ? "," : "", lanes[i].wrs_done);
    printf("],\"lane_posts\":[");
    for (unsigned i = 0; i < s->jettys; ++i) printf("%s%" PRIu64, i ? "," : "", lanes[i].posts);
    printf("],\"backend\":\"" HS_BACKEND "\",\"op\":\"%s\",\"rows\":%u,\"row_bytes\":%u,\"split\":%u,\"scatter\":%u,"
           "\"slots\":%u,\"stride\":%u,\"group\":%u,\"chain\":%u,\"depth\":%u,\"peak\":%u,\"steps\":%u,"
           "\"burst\":%u,\"pattern\":%u,\"gap\":%u,\"requests\":%u,\"pages\":%u,\"reuse\":%u,\"trace\":%u,"
           "\"jfs_depth\":%u,\"jfc_depth\":%u,\"lock_free\":%u,\"level\":\"%s\",\"bond_mode\":\"%s\",\"enabled_ports\":%u,\"active_ports\":%u,"
           "\"bytes\":%" PRIu64 ",\"useful_bytes\":%" PRIu64 ",\"wrs\":%u,\"completed\":%u,\"cqes\":%u,"
           "\"posts\":%u,\"polls\":%" PRIu64 ",\"poll_batch\":%u,\"empty_polls\":%" PRIu64 ",\"max_polled\":%u,"
           "\"out_of_order\":%" PRIu64 ",\"active_ns\":%" PRIu64 ",\"issuer_cpu_ns\":%" PRIu64 ",\"series_ns\":%" PRIu64
           ",\"verified_series_ns\":%" PRIu64 ",\"post_ns\":%" PRIu64 ",\"poll_ns\":%" PRIu64 ",\"reap_ns\":%" PRIu64
           ",\"prepare_ns\":%" PRIu64 ",\"verify_ns\":%" PRIu64 ",\"sync_ns\":%" PRIu64
           ",\"begin_wall_ns\":%" PRIu64 ",\"end_wall_ns\":%" PRIu64 ",\"begin_monotonic_ns\":%" PRIu64
           ",\"end_monotonic_ns\":%" PRIu64 ",\"p50_ns\":%s,\"p99_ns\":%s"
           ",\"GBps\":%.6f,\"series_GBps\":%.6f,\"useful_GBps\":%.6f,\"useful_series_GBps\":%.6f,"
           "\"million_wrs_per_second\":%.6f,\"trial\":%u,\"stamp_ns\":%" PRIu64
           ",\"backoff_ns\":%" PRIu64 ",\"backoff_events\":%" PRIu64 ",\"perf_control\":%d,",
           s->write ? "write" : "read", s->rows, s->bytes, s->split, s->scatter, s->slots, s->stride, s->group,
           s->chain, s->depth, total.peak, s->steps, s->burst, s->pattern, s->gap, s->requests, s->pages, s->reuse,
           s->trace, s->jfs, s->jfc, s->lock_free, s->level, bond_name(s), s->enabled, s->active,
           bytes, useful, total.completed, total.completed, total.cqes, total.posts, total.polls,
           s->poll, total.empty, total.max_polled, total.reordered, total.elapsed, total.cpu, end - begin,
           acknowledged - begin, total.post_ns, total.poll_ns, total.reap_ns, total.prepare_ns, total.verify_ns,
           total.sync_ns, wall, finish, begin, end, p50, p99,
           (double)bytes / total.elapsed, (double)bytes / (end - begin), (double)useful / total.elapsed,
           (double)useful / (end - begin), 1000.0 * total.completed / total.elapsed, s->trial,
           total.stamp_ns, total.backoff_ns, total.backoff_events, perf_enabled);
    if (s->stream) {
        printf("\"ring_slots\":%u,\"crossings\":%" PRIu64 ",\"slot_stalls\":%" PRIu64,
               s->burst, total.crossings, total.slot_stalls);
        report_issuers(s, lanes, &total);
        putchar(',');
    }
    if (s->schedule && !s->stream) {
        printf("\"batch_stats\":true");
        report_batch_cqes(s, &total);
        putchar(',');
    }
    if (s->pack_rows) {
        report_pack(&total, useful);
        putchar(',');
    }
    if (s->refill_posts) {
        unsigned peak = 0;
        uint64_t hits = 0;
        for (unsigned i = 0; i < s->jettys; ++i) {
            if (lanes[i].peak_turn_posts > peak) peak = lanes[i].peak_turn_posts;
            hits += lanes[i].refill_limit_hits;
        }
        if (!peak || peak > s->refill_posts) fail("refill_limit", 0, peak);
        printf("\"peak_turn_posts\":%u,\"refill_limit_hits\":%" PRIu64 ",", peak, hits);
    }
    if (s->progress) bw16_report(s, lanes);
    if (s->queue_stats) report_queue_stats(s, lanes);
    if (s->exclusive) printf("\"encode_ns\":%" PRIu64 ",", verified.encode_ns);
    printf("\"private_provider\":%s,\"wqe_stats\":", private_provider ? "true" : "false");
    if (s->wqe_replay) {
        bw8_stats t = verified.wqe;
        printf("{\"prepared\":%" PRIu64 ",\"posts\":%" PRIu64 ",\"wrs\":%" PRIu64
               ",\"doorbells\":%" PRIu64 ",\"wraps\":%" PRIu64 ",\"rejected\":%" PRIu64
               ",\"deferred\":%" PRIu64, t.prepared, t.posts, t.wrs, t.doorbells, t.wraps, t.rejected, t.deferred);
        if (t.reuse)
            printf(",\"reuse\":%" PRIu64 ",\"ring_slots\":%" PRIu64 ",\"prefilled\":%" PRIu64
                   ",\"owner_stores\":%" PRIu64 ",\"wrid_stores\":%" PRIu64,
                   t.reuse, t.ring_slots, t.prefilled, t.owner_stores, t.wrid_stores);
        printf("},");
    } else printf("null,");
    report_checks(s, verified);
}

static void negotiate(int fd, shape s)
{
    char marker[160];
    snprintf(marker, sizeof(marker), "SP8-%u-%05u-%07u-%05u-%02u-%u-%u-%06u-%03u-%08u-%02u-%03u-%u-%02u-%04u-%u-%u-%010u-%u-%u-%03u",
             s.write, s.rows, s.bytes, s.steps, s.group, s.split, s.scatter, s.depth, s.chain, s.slots,
             s.burst, s.gap, s.pattern, s.requests, s.pages, s.reuse, 2 * s.bond + !strcmp(s.level, "port"), s.trial,
             s.jettys, s.replay, s.backoff);
    gate(fd, marker);
    snprintf(marker, sizeof(marker), "stream-%u-%u-%u-%02u-%02u-%u-%u-%u-%u-%04u", s.stream, s.issuers,
             s.exclusive, s.cqe_group, s.order_group, s.wqe_replay + s.sq_reuse, s.db_group, s.schedule, s.queue_stats, s.pack_rows);
    gate(fd, marker);
    snprintf(marker, sizeof(marker), "banks-%02u-%u-%02u-%02u-%u-%u-%u", s.plan_banks, s.repeat_bank, s.source_offset,
             s.refill_posts, s.shared_jfc, s.progress, s.linear_cq);
    gate(fd, marker);
    snprintf(marker, sizeof(marker), "pages-%02u-%05u-%05u-%u", s.page_kib, s.page_count, s.unique_rows, s.page_order);
    gate(fd, marker);
}

static void report_peer(const shape *s, uint64_t checked, checks verified)
{
    printf("SPARSE_RECEIVER {\"jettys\":%u,\"steps\":%u,\"trial\":%u,\"role\":\"%s\",\"verify_ns\":%" PRIu64
           ",\"level\":\"%s\",\"bond_mode\":\"%s\",\"enabled_ports\":%u,\"active_ports\":%u,",
           s->jettys, s->steps, s->trial, s->write ? "destination" : "source", checked, s->level, bond_name(s), s->enabled, s->active);
    report_checks(s, verified);
}

static void run(perftest_context_t *c, const shape *s, int fd, int issuer)
{
    static sample samples[MAX_STEPS];
    checks verified = {.postflight_steps = s->replay};
    if (s->exclusive && issuer && (s->wqe_replay || getenv("HS_BW8_PROVIDER_SO"))) {
#ifdef SPARSE_FAKE
        int rc = fake_provider(&api);
#else
        int rc = bw8_load(&api);
#endif
        if (rc || !api.prepare || !api.post || !api.stats || !api.release || !api.prefill)
            provider_error("wqe_load", 0, 0, rc ? rc : EPROTO);
        private_provider = 1;
    }
    perf_control control = perf_fds(issuer);
    size_t size = (size_t)s->slots * s->stride;
    unsigned count = s->nwr * s->burst;
    unsigned char *local = c->local_buf[0];
    int check = issuer != (int)s->write;
    uint64_t remote = c->remote_seg[0].ubva.va;
    plan p = { .from = s->write ? (uintptr_t)local : remote, .to = s->write ? remote : (uintptr_t)local,
               .payload = s->wire_rows * (size_t)s->bytes, .out = local };
    p.span = p.payload + 2 * GUARD;
    p.from += s->source_offset;
    if (!check) fill_source(s, local + s->source_offset, size);
#if defined(SPARSE_FAKE) && !defined(SPARSE_PEER)
    if (!s->write) fill_source(s, (void *)(uintptr_t)p.from, size);
    if (schedule_audit && s->seed && s->replay && !s->write) {
        size_t page = (size_t)sysconf(_SC_PAGESIZE);
        printf("BW11_SOURCE {\"page_bytes\":%zu,\"offset_64k\":%zu", page, (size_t)(remote % 65536));
        report_footprint(s, remote, page, page);
        puts("}");
    }
    p.out = (void *)(uintptr_t)p.to;
    check = 1;
#endif
    if (!issuer && !check) {
        gate(fd, "sparse-ready");
        gate(fd, "sparse-verified");
        report_peer(s, 0, verified);
        return;
    }
    if (issuer) {
        p.wr = calloc(count, sizeof(*p.wr));
        p.src = calloc((size_t)s->rows * s->burst, sizeof(*p.src));
        p.dst = calloc(count * (1 + s->split), sizeof(*p.dst));
        if (!p.wr || !p.src || !p.dst) fail("allocate", 0, 0);
    }
    p.pos = malloc(s->rows * sizeof(*p.pos));
    if (!p.pos) fail("allocate", 0, 0);
    if (check) {
        size_t gold_size = !s->pattern && s->reuse ? s->bytes : size;
        p.gold = malloc(gold_size);
        p.expected = malloc(p.payload * s->burst);
        if (!p.gold || !p.expected) fail("allocate", 0, 0);
        if (s->pattern || !s->reuse) fill(p.gold, size);
    }
    if (issuer && s->trace && (s->windows || s->stream)) {
        unsigned frames = s->stream ? 1 : s->steps;
        sample *timeline = calloc((size_t)s->jettys * frames, sizeof(sample));
        if (!timeline) fail("timeline", 0, 0);
        for (unsigned i = 0; i < frames; ++i) samples[i].lanes = timeline + i * s->jettys;
    }
    lane lanes[MAX_SQ];
    pthread_barrier_t barrier;
    if (issuer) start_pool(lanes, &barrier, s, c, p.wr);
    int profile = issuer && option("HS_PROVIDER_PERF", 0, 0, 1);
    uint64_t begin = 0, wall = 0, end = 0, finish = 0, cpu_begin = 0, cpu_end = 0;
    unsigned limit = WARM + s->steps;
    uint64_t *banks = NULL;
    for (unsigned step = 0; step < limit + verified.postflight_steps + validation_rounds(s); step += rounds(s, step)) {
        int timed = step >= WARM && step < limit;
        int replay = s->replay && timed;
        int first = step == WARM, last = step + rounds(s, step) == limit;
        sample scratch = {0};
        sample *x = timed ? &samples[step - WARM] : &scratch;
        if (!replay || first) {
            uint64_t t = tick(CLOCK_MONOTONIC);
            unsigned phase = s->reuse ? 0 : (step < WARM ? WARM - step : step - WARM);
            if (!s->reuse || !step) prepare(c, s, &p, phase, !step, issuer);
            if (issuer && s->schedule && !step) bw10_layout(s, p.wr);
            if (issuer && s->plan_banks > 1 && !step) {
                banks = prepare_banks(s, &p);
                for (unsigned i = 0; i < s->jettys; ++i) lanes[i].bank_addr = banks;
            }
            if (banks && step >= limit) bank_expected(s, &p, source_bank(s, step));
            if (issuer && !replay && (!s->wqe_replay || !step)) stamp(lanes, s, step);
            if (issuer && s->wqe_replay && !step) {
                uint64_t start = tick(CLOCK_MONOTONIC);
                prepare_wqes(lanes, s);
                verified.postflight_steps = postflight_count(lanes);
                verified.encode_ns = tick(CLOCK_MONOTONIC) - start;
            }
            if (check) poison(&p, s->burst);
            __atomic_thread_fence(__ATOMIC_SEQ_CST);
            if (!replay) x->prepare_ns = tick(CLOCK_MONOTONIC) - t;
            if (s->write || !step) {
                t = tick(CLOCK_MONOTONIC);
                gate(fd, "sparse-ready");
                if (!replay) x->sync_ns = tick(CLOCK_MONOTONIC) - t;
            }
        }
        if (issuer) {
            if (first) {
                if (s->stream && s->issuers > 1) meet(lanes);
                bw9_enter(s->stream, s->steps);
                if (profile) begin_perf();
                wait_start();
                if (control.command) toggle_perf(control, 1);
            }
            if (timed) bw9_wait(step - WARM);
            if (first) {
                cpu_begin = tick(CLOCK_PROCESS_CPUTIME_ID);
                wall = tick(CLOCK_REALTIME);
                begin = tick(CLOCK_MONOTONIC);
            }
            if (s->pack_rows) dispatch_packed(lanes, &p, step, x);
            else dispatch(lanes, step, x);
            if (replay && last) {
                end = tick(CLOCK_MONOTONIC);
                finish = tick(CLOCK_REALTIME);
                cpu_end = tick(CLOCK_PROCESS_CPUTIME_ID);
                if (control.command) toggle_perf(control, 0);
                if (profile && urma_stop_perf() != URMA_SUCCESS) fail("provider_perf_stop", step, 0);
            }
        }
        if (replay && !last) continue;
        if (s->write) {
            uint64_t t = tick(CLOCK_MONOTONIC);
            gate(fd, "sparse-arrived");
            if (!replay) x->sync_ns += tick(CLOCK_MONOTONIC) - t;
        }
        if (check) {
            uint64_t t = tick(CLOCK_MONOTONIC);
            if (replay && banks) bank_expected(s, &p, source_bank(s, limit - 1));
            __atomic_thread_fence(__ATOMIC_SEQ_CST);
            verify(&p, s->burst, step);
            uint64_t elapsed = tick(CLOCK_MONOTONIC) - t;
            if (replay) verified.final_ns = elapsed;
            else if (step >= limit && step - limit < verified.postflight_steps) verified.postflight_ns += elapsed;
            else x->verify_ns = elapsed;
        }
        if (issuer && last && !replay) {
            end = tick(CLOCK_MONOTONIC);
            finish = tick(CLOCK_REALTIME);
            cpu_end = tick(CLOCK_PROCESS_CPUTIME_ID);
            if (control.command) toggle_perf(control, 0);
            if (profile && urma_stop_perf() != URMA_SUCCESS) fail("provider_perf_stop", step, 0);
        }
    }
    if (issuer) {
        bw9_leave();
#ifdef BW14_CLOCKS
        BW14_CLOCKS(cpu_begin, cpu_end);
#else
        printf("SPARSE_PROCESS cpu_ns=%llu\n", (unsigned long long)(cpu_end - cpu_begin));
#endif
    }
    if (issuer && s->exclusive) verified.wqe = finish_experiment(lanes, s);
    gate(fd, "sparse-verified");
    if (issuer) report(s, samples, begin, end, wall, finish, tick(CLOCK_MONOTONIC), lanes, verified, !!control.command);
    if (profile) report_perf();
    if (issuer) stop_pool(lanes, s->jettys);
    if (!issuer) {
        uint64_t checked = 0;
        for (unsigned i = 0; i < (s->stream ? 1u : s->steps); ++i) checked += samples[i].verify_ns;
        report_peer(s, checked, verified);
    }
    free(banks);
    free(samples[0].lanes);
    free(p.gold); free(p.expected); free(p.wr); free(p.src); free(p.dst); free(p.pos);
}

#ifndef SPARSE_FAKE
static void inspect_bond(perftest_context_t *ctx, shape *s)
{
    if (!ctx->jfr || !ctx->jfr[0]) fail("bond_jfr", 0, 0);
    bondp_query_port_in_t query = { .jfr = ctx->jfr[0] };
    bondp_query_port_out_t ports = {0};
    urma_user_ctl_in_t in = { .addr = (uintptr_t)&query, .len = sizeof(query), .opcode = BONDP_USER_CTL_QUERY_PORT };
    urma_user_ctl_out_t out = { .addr = (uintptr_t)&ports, .len = sizeof(ports) };
    unsigned minimum = option("HS_MIN_ACTIVE", 1, 1, URMA_UBAGG_DEV_MAX_NUM);
    if (urma_user_ctl(ctx->urma_ctx, &in, &out) != URMA_SUCCESS ||
        ports.active_count < minimum || ports.active_count > ports.enabled_count ||
        ports.enabled_count > URMA_UBAGG_DEV_MAX_NUM) fail("bond_ports", 0, ports.active_count);
    s->enabled = ports.enabled_count;
    s->active = ports.active_count;
}
#endif

int main(int argc, char **argv)
{
    shape s = {0};
    s.jettys = option("HS_JETTYS", 1, 1, MAX_SQ);
    if (s.jettys & (s.jettys - 1)) fail("HS_JETTYS", 0, s.jettys);
    s.trial = option("HS_TRIAL", 0, 0, UINT32_MAX);
    s.rows = option("HS_ROWS", 744, 1, MAX_ROWS);
    s.bytes = option("HS_BYTES", 584, 64, 2u << 20);
    s.scatter = option("HS_SCATTER", 1, 0, 1);
    s.split = option("HS_SPLIT", 0, 0, 1);
    s.group = option("HS_GROUP", 1, 1, 13);
    s.depth = option("HS_DEPTH", 128, 1, 15000 * s.jettys);
    s.burst = option("HS_BURST", 1, 1, 64);
    s.poll = option("HS_POLL", 16, 1, POLL);
    s.trace = option("HS_TRACE", 0, 0, 1);
    s.windows = option("HS_WINDOWS", 0, 0, 1);
    s.reuse = option("HS_REUSE", 0, 0, 1);
    s.replay = option("HS_REPLAY", 0, 0, 1);
    s.stream = option("HS_STREAM", 0, 0, 1);
    s.issuers = option("HS_ISSUERS", s.jettys, 1, MAX_SQ);
    if (s.jettys % s.issuers) fail("HS_ISSUERS", 0, s.issuers);
    s.backoff = option("HS_BACKOFF", 0, 0, 256);
    s.pattern = option("HS_PATTERN", 0, 0, 2);
    s.gap = option("HS_GAP", 0, 0, 584);
    s.pages = option("HS_PAGES", s.pattern ? 2048 : 0, 64, MAX_PAGES);
    s.requests = option("HS_REQUESTS", 1, 1, 64);
    s.level = "none";
    s.stride = s.scatter && !s.pattern ? (s.bytes + 63) & ~63u : s.bytes;
    unsigned stride = option("HS_STRIDE", 0, 0, 2u << 20);
    unsigned slots = option("HS_SLOTS", 0, 0, 1u << 24);
    s.seed = option("HS_SOURCE_SEED", 0, 0, UINT32_MAX);
    s.source_order = option("HS_SOURCE_ORDER", 0, 0, 2);
    if ((s.seed && (!s.scatter || s.pattern)) || (s.pattern && (stride || slots)) || (slots & (slots - 1)) ||
        (stride && (!s.scatter || stride < s.bytes))) fail("source_layout", 0, 0);
    if (stride) s.stride = stride;
    experiment(&s);
    unsigned dispatch = option("HS_DISPATCH", 0, 0, 1);
    unsigned huge = option("HS_HUGE_MIB", 0, 0, 1024);
    unsigned memory = option("HS_MEMORY", 0, 0, 1);
    if ((huge && huge != 2 && huge != 32 && huge != 512 && huge != 1024) || (!memory && (stride || slots || huge || dispatch || s.seed)))
        fail("memory_options", 0, 0);
    if (dispatch && (getenv("HS_PROVIDER_PERF") || !s.replay)) fail("provider_mode", 0, 0);
#if !defined(HS_ENABLE_PROVIDER) || defined(SPARSE_FAKE)
    if (dispatch) fail("provider_disabled", 0, 0);
#endif
    perftest_context_t ctx = {0};
    int fd = -1, issuer = 1;
#ifndef SPARSE_FAKE
    perftest_config_t cfg = {0};
    if (perftest_parse_args(argc, argv, &cfg) || !cfg.sge_num || check_local_cfg(&cfg) || !HS_TCP(cfg) ||
        (cfg.cmd != PERFTEST_READ_BW && cfg.cmd != PERFTEST_WRITE_BW) || cfg.jetty_mode != PERFTEST_JETTY_DUPLEX ||
        cfg.jettys != s.jettys || cfg.seg_pre_jetty || cfg.pair_num != 1 || cfg.trans_mode != URMA_TM_RM || cfg.use_jfce || cfg.bidirection ||
        cfg.enable_write_dirty || cfg.use_flat_api || cfg.enable_credit || cfg.enable_user_tp || cfg.all ||
        cfg.sge_num > 13 || cfg.size > (1u << 28) || !cfg.time_type.bs.iterations || cfg.iters > 16384 ||
        !cfg.jfs_post_list || cfg.jfs_post_list > MAX_CHAIN || cfg.cq_mod != 1 ||
        (strncmp(cfg.dev_name, "udma", 4) && (strncmp(cfg.dev_name, "bonding_dev_", 12) ||
         !HS_MODE_SET(cfg) || !cfg.use_ctp || HS_RAW(cfg)))) fail("arguments", 0, 0);
    int bond = !strncmp(cfg.dev_name, "bonding_dev_", 12);
    const unsigned ds_jfs = option("HS_DS_JFS", 0, 0, 1);
    const unsigned send_cap = option("HS_JFS_CAP", 0, 0, 13);
    const unsigned receive = option("HS_JFR_DEPTH", 0, 0, 32768);
    if (send_cap || receive) {
        if (!send_cap || !receive || cfg.jfr_depth != receive || ds_jfs || bond || !cfg.use_ctp ||
            !HS_RAW(cfg) || cfg.cmd != PERFTEST_READ_BW || cfg.sge_num != 1 || s.group != 1 || s.split)
            fail("resource_mode", 0, 0);
        cfg.sge_num = send_cap;
        cfg.inline_size = 0;
    }
    if (ds_jfs) {
        if (bond || cfg.use_bonding || !cfg.use_ctp || HS_RAW(cfg) || cfg.lock_free ||
            s.exclusive || cfg.cmd != PERFTEST_READ_BW || s.pattern != 2 || s.group != 1 || s.split)
            fail("ds_jfs_mode", 0, 0);
        hs_set_ds_send_cfg(&cfg);
    }
    if (getenv("HS_DEST_REG_MIB") && (!memory || !s.reuse || !slots ||
        !HS_TARGET(cfg) || cfg.cmd != PERFTEST_READ_BW)) fail("destination_registration", 0, 0);
    if (getenv("HS_REG_MIB") && (!memory || !s.reuse || !slots ||
        ((HS_TARGET(cfg) != NULL) != (cfg.cmd == PERFTEST_WRITE_BW)))) fail("source_registration", 0, 0);
    if (dispatch && bond) fail("provider_bond", 0, 0);
    if (s.exclusive && (bond || cfg.use_bonding || !cfg.use_ctp || !HS_RAW(cfg) || cfg.cmd != PERFTEST_READ_BW))
        fail("exclusive_device", 0, 0);
    if (cfg.use_huge_page != !!huge ||
        (huge && cfg.huge_page != (huge == 2 ? UB_HUGE_PAGE_SIZE_2MB :
                                   (huge == 32 || huge == 512) ? UB_HUGE_PAGE_SIZE_ANY : UB_HUGE_PAGE_SIZE_1GB)))
        fail("huge_config", 0, 0);
    const char *level = getenv("HS_LEVEL");
    s.bond = bond ? (unsigned)HS_BOND_MODE(cfg) + 1 : 0;
    if (bond && HS_BOND_MODE(cfg) == BONDP_BONDING_MODE_STANDALONE) {
        if (level && strcmp(level, "iodie")) fail("bond_level", 0, 0);
        s.level = "iodie";
    } else if (bond && HS_BOND_MODE(cfg) == BONDP_BONDING_MODE_BALANCE) {
        s.level = level ? level : "iodie";
        if (strcmp(s.level, "port") && strcmp(s.level, "iodie")) fail("bond_level", 0, 0);
    } else if (level || (!bond && getenv("HS_MIN_ACTIVE"))) fail("bond_level", 0, 0);
    s.write = cfg.cmd == PERFTEST_WRITE_BW;
    s.chain = cfg.jfs_post_list;
    s.steps = (unsigned)cfg.iters;
    if (establish_connection(&cfg) || check_remote_cfg(&cfg) || create_ctx(&ctx, &cfg)) fail("setup", 0, 0);
    fd = HS_CONTROL(cfg);
    issuer = HS_TARGET(cfg) != NULL;
    if (!ctx.urma_ctx || !ctx.urma_ctx->dev || strcmp(cfg.dev_name, ctx.urma_ctx->dev->name)) fail("device", 0, 0);
#ifdef BW14_CLOCKS
    if (ctx.urma_ctx->eid_index != cfg.eid_idx) fail("context_eid", 0, 0);
#endif
    if (!ctx.jetty || !ctx.jetty[0] || !ctx.jfc_s || !ctx.jfc_s[0] || !ctx.local_buf || !ctx.local_buf[0] ||
        !ctx.remote_seg || !ctx.import_tseg || !ctx.import_tseg[0] || !ctx.import_tjetty || !ctx.import_tjetty[0] ||
        !ctx.local_tseg || !ctx.local_tseg[0]) fail("resources", 0, 0);
    const urma_jfs_cfg_t *j = &ctx.jetty[0]->jetty_cfg.jfs_cfg;
    if (s.depth % s.jettys || s.depth / s.jettys < s.chain ||
        j->max_rsge < 1 || j->max_sge < s.group || j->max_sge < 1 + s.split || j->trans_mode != URMA_TM_RM ||
        cfg.sge_num < s.group || cfg.sge_num < 1 + s.split) fail("queue_config", 0, 0);
    for (unsigned i = 0; i < s.jettys; ++i) {
        if (!ctx.jetty[i] || !ctx.jfc_s[i] || !ctx.import_tjetty[i]) fail("resources", 0, i);
        const urma_jfs_cfg_t *sq = &ctx.jetty[i]->jetty_cfg.jfs_cfg;
        if (s.schedule == 1 && sq->depth <= s.depth / s.jettys) fail("aiv_sq_credit", 0, i);
        if (send_cap) {
            const urma_jetty_cfg_t *jetty = &ctx.jetty[i]->jetty_cfg;
            if (!jetty->flag.bs.share_jfr || !jetty->shared.jfr ||
                jetty->shared.jfr->jfr_cfg.depth != receive || sq->max_sge != send_cap || sq->max_rsge != 1 ||
                sq->flag.bs.outorder_comp != j->flag.bs.outorder_comp || sq->flag.bs.order_type != j->flag.bs.order_type ||
                sq->rnr_retry != j->rnr_retry || sq->err_timeout != j->err_timeout ||
                sq->max_inline_data != j->max_inline_data || jetty->shared.jfr->jfr_cfg.max_sge != 1)
                fail("resource_readback", 0, i);
        }
        /* B131 provider readback returns order_type=URMA_OI(2) for DS and this probe alike; require every SQ to match the recorded first SQ. */
        if (ds_jfs && (sq->max_sge != 13 || sq->max_rsge != 1 || !sq->flag.bs.multi_path ||
                       sq->err_timeout || sq->max_inline_data || sq->flag.bs.outorder_comp ||
                       sq->rnr_retry != URMA_TYPICAL_RNR_RETRY ||
                       sq->flag.bs.order_type != j->flag.bs.order_type || sq->flag.bs.lock_free || sq->trans_mode != URMA_TM_RM))
            fail("ds_jfs_readback", 0, i);
        if (s.exclusive && (sq->flag.bs.outorder_comp || sq->flag.bs.multi_path)) fail("exclusive_sq", 0, i);
        if (sq->jfc != ctx.jfc_s[sparse_send_jfc(i)] || sq->depth != j->depth ||
            sq->jfc->jfc_cfg.depth != j->jfc->jfc_cfg.depth ||
            sq->depth < s.depth / s.jettys || sq->jfc->jfc_cfg.depth < s.depth / (s.shared_jfc ? s.issuers : s.jettys) ||
            sq->max_sge != j->max_sge || sq->max_rsge != j->max_rsge || sq->trans_mode != URMA_TM_RM ||
            sq->priority != cfg.priority || sq->flag.bs.multi_path != j->flag.bs.multi_path ||
            sq->jfc->jfc_cfg.flag.bs.lock_free != j->flag.bs.lock_free ||
            sq->flag.bs.lock_free != j->flag.bs.lock_free) fail("queue_config", 0, i);
        for (unsigned k = 0; k < i; ++k) {
            if (ctx.jetty[k]->jetty_id.id == ctx.jetty[i]->jetty_id.id ||
                ctx.jfc_s[k] == ctx.jfc_s[i] || ctx.import_tjetty[k] == ctx.import_tjetty[i])
                fail("shared_queue", 0, i);
        }
    }
    if (bond) inspect_bond(&ctx, &s);
#ifdef HS_ENABLE_PROVIDER
    if (dispatch && issuer) use_provider(&ctx, s.jettys);
#endif
    s.jfs = j->depth;
    s.jfc = j->jfc->jfc_cfg.depth;
    s.lock_free = j->flag.bs.lock_free;
    printf("SPARSE_CONFIG pt_version=%u ctp=%u priority=%u multi_path=%u jfs=%u jfc=%u max_sge=%u max_rsge=%u "
           "bond_mode=%s level=%s enabled_ports=%u active_ports=%u lock_free=%u ds_jfs=%u ds_contract=23 "
           "jfr=%u share_jfr=%u inline_bytes=%u order_type=%u outorder_comp=%u err_timeout=%u rnr_retry=%u\n",
           HS_PT_VERSION, cfg.use_ctp, j->priority, j->flag.bs.multi_path, s.jfs, s.jfc, j->max_sge, j->max_rsge,
           bond_name(&s), s.level, s.enabled, s.active, s.lock_free, ds_jfs,
           ctx.jetty[0]->jetty_cfg.flag.bs.share_jfr && ctx.jetty[0]->jetty_cfg.shared.jfr ?
               ctx.jetty[0]->jetty_cfg.shared.jfr->jfr_cfg.depth : 0,
           (unsigned)ctx.jetty[0]->jetty_cfg.flag.bs.share_jfr, j->max_inline_data, (unsigned)j->flag.bs.order_type,
           (unsigned)j->flag.bs.outorder_comp, (unsigned)j->err_timeout, (unsigned)j->rnr_retry);
    size_t pool = cfg.size;
#else
    schedule_audit = option("HS_SCHEDULE_AUDIT", 0, 0, 1);
    size_t pool = fake_setup(argc, argv, &ctx, &s);
    sparse_place_buffer(ctx.local_buf[0], ctx.buf_len);
#endif
    s.steps = option("HS_STEPS", s.steps, 1, s.stream ? MAX_STREAM_STEPS : MAX_STEPS);
    if (s.refill_posts && s.write) fail("refill_shape", 0, s.refill_posts);
    if (s.replay && (!s.reuse || s.steps < 2)) fail("replay", 0, 0);
    if (s.stream && (!s.replay || s.burst < 2)) fail("stream", 0, 0);
    if (s.source_order && (!s.seed || !s.replay || !memory || s.write || s.split || s.group != 1 || s.gap))
        fail("source_order", 0, s.source_order);
    if (!memory && getenv("HS_PLACE_CPU")) fail("placement", 0, 0);
    if ((!s.write && s.group != 1) || (s.split && (s.write || s.bytes != 584)) ||
        s.chain > s.depth || !s.steps || (uint64_t)s.rows * s.burst * s.steps > (1ull << 30) || !s.chain || ctx.buf_len < pool ||
        ctx.remote_seg[0].len < pool || s.rows * s.burst > MAX_WINDOW ||
        (!s.pattern && s.requests != 1) ||
        (s.pattern && (!s.scatter || s.bytes != 584 || (s.pages & (s.pages - 1)) ||
                       s.rows % s.requests || s.rows / s.requests > s.pages * 64)) ||
        (s.gap && (s.gap != 584 || s.pattern != 2 || s.pages != 2048 || s.requests != 1 ||
                   s.rows != 8192 || s.split || s.write))) fail("shape", 0, 0);
    s.nwr = s.gap ? 4224 : (s.rows + s.group - 1) / s.group;
    if (s.pack_rows) {
        if (!s.write || !s.replay || !s.reuse || s.stream || s.burst != 1 || s.jettys != 1 ||
            s.issuers != 1 || s.group != 1 || s.split || s.gap || s.pattern || !s.scatter ||
            s.source_order || !slots || s.pack_rows > s.rows || s.pack_rows > 65536U / s.bytes)
            fail("pack_shape", 0, s.pack_rows);
#ifndef SPARSE_FAKE
        if (s.pack_rows * s.bytes > ctx.dev_attr.dev_cap.max_msg_size) fail("pack_msg", 0, s.pack_rows);
#endif
        s.nwr = (s.rows + s.pack_rows - 1) / s.pack_rows;
    }
    if (s.depth % s.jettys || s.depth / s.jettys < s.chain || (s.nwr + s.chain - 1) / s.chain < s.jettys)
        fail("shards", 0, s.jettys);
    check_group(&s);
    s.wire_rows = s.gap ? 12160 : s.rows;
    int source = issuer == (int)s.write;
    size_t source_limit = slots && s.reuse ? (source ? ctx.buf_len : ctx.remote_seg[0].len) : pool;
    if (source_limit > (16ULL << 30)) source_limit = 16ULL << 30;
    if (((size_t)s.wire_rows * s.bytes + 2 * GUARD) * s.burst > pool || (size_t)s.rows * s.stride > source_limit)
        fail("working_set", 0, 0);
    s.slots = 1;
    while ((size_t)s.slots * 2 * s.stride <= pool) s.slots *= 2;
    if (slots) s.slots = slots;
    if (s.pattern) s.slots = s.requests * s.pages * 64;
    check_banks(&s, slots);
    check_pages(&s, slots);
    if (s.slots < s.rows || (size_t)s.slots * s.stride + s.source_offset > source_limit)
        fail("working_set", 0, 0);
    if (s.pack_rows && pack_offset(&s) + (size_t)s.rows * s.bytes > pool)
        fail("pack_region", 0, s.pack_rows);
    negotiate(fd, s);
    char layout[64];
    snprintf(layout, sizeof(layout), "SP9-%07u-%u-%u-%010u-%u", s.stride, dispatch, memory, s.seed, s.source_order);
    if (option("HS_DS_JFS", 0, 0, 1)) strcat(layout, "-DS");
#ifndef SPARSE_FAKE
    if (send_cap) {
        size_t used = strlen(layout);
        snprintf(layout + used, sizeof(layout) - used, "-%u-%u", send_cap, receive);
    }
#endif
    gate(fd, layout);
    if (memory) report_memory(&s, &ctx, source, huge, dispatch && issuer);
    run(&ctx, &s, fd, issuer);
    if (option("HS_DS_JFS", 0, 0, 1)) {
        unsigned *order = malloc(s.rows * sizeof(*order));
        if (!order) fail("ordinal_hash", 0, 0);
        uint64_t tag = UINT64_C(14695981039346656037);
        for (unsigned step = 0; step < (s.reuse ? 1 : s.steps); ++step) {
            positions(&s, step, order);
            for (unsigned i = 0; i < s.rows; ++i)
                tag = (tag ^ order[i]) * UINT64_C(1099511628211);
        }
        free(order);
        printf("SPARSE_DS_ORDER %016" PRIx64 "\n", tag);
    }
#ifndef SPARSE_FAKE
    destroy_ctx(&ctx, &cfg);
    close_connection(&cfg);
    destroy_cfg(&cfg);
#endif
    puts("SPARSE_CLOSED");
    return 0;
}
