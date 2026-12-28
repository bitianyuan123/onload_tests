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
#include "perftest_communication.h"

#ifdef SPARSE_FAKE
#define HS_BACKEND "cpu_mock"
#else
#define HS_BACKEND "urma"
#endif

enum { MAX_ROWS = 65536, MAX_WINDOW = 262144, MAX_PAGES = 4096, WARM = 4,
       MAX_STEPS = 4096, GUARD = 64, POLL = 64, MAX_CHAIN = 256, MAX_SQ = 8 };
typedef struct {
    unsigned rows, bytes, steps, stride, slots, chain, depth, group, split, write, scatter;
    unsigned burst, pattern, gap, requests, pages, poll, trace, windows, reuse, replay, backoff;
    unsigned jfs, jfc, lock_free, enabled, active, nwr, wire_rows, trial, bond, jettys;
    const char *level;
} shape;

typedef struct sample {
    struct sample *lanes;
    uint64_t last_post, first_cr, last_cr;
    uint64_t start, elapsed, cpu, post_ns, poll_ns, reap_ns, polls, empty, reordered;
    uint64_t prepare_ns, verify_ns, sync_ns, overlap_ns, dispatch_ns;
    uint64_t stamp_ns, backoff_ns, backoff_events;
    unsigned posts, peak, max_polled, completed;
} sample;

static void fail(const char *stage, unsigned step, int detail)
{
    fprintf(stderr, "SPARSE_FAILURE stage=%s step=%u detail=%d\n", stage, step, detail);
    fflush(stderr);
    _Exit(2);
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
#define post_list urma_post_jetty_send_wr
#define poll_cq urma_poll_jfc
#endif

typedef struct {
    pthread_t thread;
    pthread_barrier_t *gate;
    perftest_context_t *ctx;
    urma_jfs_wr_t *wrs;
    const shape *s;
    unsigned rank, first, span, depth;
    int cpu;
    unsigned char *seen;
    sample x;
    uint64_t wrs_done, posts;
} __attribute__((aligned(128))) lane;

static uint64_t tag(unsigned step, unsigned rank)
{
    return (uint64_t)((step + 1) * MAX_SQ + rank) << 32;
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

static void transfer(lane *l, unsigned step, sample *x)
{
    const shape *s = l->s;
    const unsigned count = l->span * s->burst;
    const uint64_t epoch = tag(step, l->rank);
    urma_jetty_t *jetty = l->ctx->jetty[l->rank];
    urma_jfc_t *jfc = l->ctx->jfc_s[l->rank];
    const unsigned local_id = jetty->jetty_id.id;
    unsigned char *seen = l->seen;
    memset(seen, 0, count);
    unsigned issued = 0, done = 0, boundary = l->span, pos = l->first, delay = 0;
    const int replay = s->replay && step >= WARM && step < WARM + s->steps;
    urma_cr_t cr[POLL];
    uint64_t cpu = tick(CLOCK_THREAD_CPUTIME_ID);
    x->start = tick(CLOCK_MONOTONIC);
    while (done < count) {
        while (issued < count) {
            unsigned n = boundary - issued < s->chain ? boundary - issued : s->chain;
            if (issued - done + n > l->depth) break;
            urma_jfs_wr_t *bad = NULL;
            uint64_t t = s->trace ? tick(CLOCK_MONOTONIC) : 0;
            if (replay) {
                for (unsigned k = 0; k < n; ++k) l->wrs[pos + k].user_ctx = epoch + issued + k;
                if (s->trace) {
                    uint64_t now = tick(CLOCK_MONOTONIC);
                    x->stamp_ns += now - t;
                    t = now;
                }
            }
            if (post_list(jetty, l->wrs + pos, &bad) != URMA_SUCCESS || bad) {
                for (unsigned i = pos; i < pos + n; ++i)
                    if (bad == l->wrs + i) fail("partial", step, i);
                fail("post", step, issued);
            }
            if (s->trace) {
                x->last_post = tick(CLOCK_MONOTONIC);
                x->post_ns += x->last_post - t;
            }
            ++x->posts;
            issued += n;
            pos += n;
            if (issued == boundary) {
                boundary += l->span;
                pos += s->nwr - l->span;
            }
            if (issued - done > x->peak) x->peak = issued - done;
        }
        uint64_t t = s->trace ? tick(CLOCK_MONOTONIC) : 0;
        int n = poll_cq(jfc, s->poll, cr);
        if (s->trace) {
            uint64_t now = tick(CLOCK_MONOTONIC);
            if (n > 0) {
                if (!done) x->first_cr = now;
                x->last_cr = now;
            }
            x->poll_ns += now - t;
            t = now;
        }
        if (n < 0 || n > (int)s->poll) fail("poll", step, n);
        ++x->polls;
        x->empty += n == 0;
        if ((unsigned)n > x->max_polled) x->max_polled = n;
        for (int j = 0; j < n; ++j) {
            if (cr[j].status != URMA_CR_SUCCESS) fail("status", step, cr[j].status);
            const uint64_t id = cr[j].user_ctx - epoch;
            if (id >= issued || seen[id] || cr[j].flag.bs.s_r || !cr[j].flag.bs.jetty ||
                cr[j].local_id != local_id) fail("completion", step, j);
            seen[id] = 1;
            x->reordered += id != done;
            ++done;
        }
        if (s->trace) x->reap_ns += tick(CLOCK_MONOTONIC) - t;
        if (s->backoff) {
            if (n) {
                delay = 0;
            } else if (!delay) {
                delay = 1;
            } else {
                t = s->trace ? tick(CLOCK_MONOTONIC) : 0;
                relax_cpu(delay);
                ++x->backoff_events;
                delay = delay * 2 < s->backoff ? delay * 2 : s->backoff;
                if (s->trace) x->backoff_ns += tick(CLOCK_MONOTONIC) - t;
            }
        }
        if (!(x->polls & 1023) && tick(CLOCK_MONOTONIC) - x->start > UINT64_C(5000000000))
            fail("timeout", step, done);
    }
    __atomic_thread_fence(__ATOMIC_SEQ_CST);
    x->elapsed = tick(CLOCK_MONOTONIC) - x->start;
    x->cpu = tick(CLOCK_THREAD_CPUTIME_ID) - cpu;
    x->completed = done;
    if (poll_cq(jfc, s->poll, cr) != 0) fail("residual", step, 0);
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

static void *submitter(void *arg)
{
    lane *l = arg;
    pin(l);
    for (unsigned step = 0; step < WARM + l->s->steps + l->s->replay; ++step) {
        meet(l);
        l->x = (sample){0};
        transfer(l, step, &l->x);
        meet(l);
    }
    meet(l);
    return NULL;
}

static void start_pool(lane *lanes, pthread_barrier_t *gate, const shape *s, perftest_context_t *ctx,
                       urma_jfs_wr_t *wrs)
{
    const unsigned n = s->jettys, chains = (s->nwr + s->chain - 1) / s->chain;
    const char *cpus = getenv("HS_CPUS");
#ifndef SPARSE_FAKE
    if (!cpus && n > 1) fail("HS_CPUS", 0, 0);
#endif
    cpu_set_t allowed;
    if (cpus && sched_getaffinity(0, sizeof(allowed), &allowed)) fail("affinity", 0, errno);
    if (!n || n > MAX_SQ || chains < n || s->depth % n || s->depth / n < s->chain)
        fail("shards", 0, n);
    if (n > 1 && pthread_barrier_init(gate, NULL, n)) fail("barrier_init", 0, n);
    for (unsigned i = 0; i < n; ++i) {
        unsigned first = (chains * i / n) * s->chain;
        unsigned end = i + 1 == n ? s->nwr : (chains * (i + 1) / n) * s->chain;
        lane *l = lanes + i;
        *l = (lane){.s=s, .ctx=ctx, .wrs=wrs, .gate=gate, .rank=i, .first=first,
                    .span=end-first, .depth=s->depth/n, .cpu=-1};
        l->seen = malloc(l->span * s->burst);
        if (!l->seen) fail("allocate", 0, i);
        if (cpus) {
            char *next;
            long core = strtol(cpus, &next, 10);
            if (*cpus < '0' || *cpus > '9' || core < 0 || core >= CPU_SETSIZE ||
                !CPU_ISSET(core, &allowed) || *next != (i + 1 < n ? ',' : '\0')) fail("HS_CPUS", 0, i);
            CPU_CLR(core, &allowed);
            cpus = next + 1;
            l->cpu = (int)core;
        }
    }
    for (unsigned i = 1; i < n; ++i)
        if (pthread_create(&lanes[i].thread, NULL, submitter, lanes + i)) fail("pthread_create", 0, i);
    pin(lanes);
}

static void stop_pool(lane *lanes, unsigned n)
{
    if (n > 1) {
        meet(lanes);
        for (unsigned i = 1; i < n; ++i)
            if (pthread_join(lanes[i].thread, NULL)) fail("pthread_join", 0, i);
        if (pthread_barrier_destroy(lanes->gate)) fail("barrier_destroy", 0, 0);
    }
    for (unsigned i = 0; i < n; ++i) free(lanes[i].seen);
}

static void stamp(const lane *lanes, const shape *s, unsigned step)
{
    for (unsigned i = 0; i < s->jettys; ++i) {
        const lane *l = lanes + i;
        uint64_t id = tag(step, i);
        for (unsigned b = 0; b < s->burst; ++b) {
            urma_jfs_wr_t *w = l->wrs + b * s->nwr + l->first;
            for (unsigned k = 0; k < l->span; ++k) {
                if (!step) w[k].tjetty = l->ctx->import_tjetty[i];
                w[k].user_ctx = id++;
            }
        }
    }
}

static void dispatch(lane *lanes, unsigned step, sample *x)
{
    unsigned n = lanes->s->jettys;
    if (n == 1) {
        transfer(lanes, step, x);
        x->overlap_ns = x->elapsed;
    } else {
        x->start = tick(CLOCK_MONOTONIC);
        meet(lanes);
        lanes->x = (sample){0};
        transfer(lanes, step, &lanes->x);
        meet(lanes);
        uint64_t end = tick(CLOCK_MONOTONIC);
        uint64_t earliest = end, latest = 0, first_done = end, last_done = 0;
        x->elapsed = end - x->start;
        for (unsigned i = 0; i < n; ++i) {
            const sample *r = &lanes[i].x;
            uint64_t stop = r->start + r->elapsed;
            if (r->start < x->start || stop > end || r->completed != lanes[i].span * lanes->s->burst ||
                r->peak > lanes[i].depth ||
                r->post_ns + r->poll_ns + r->reap_ns + r->stamp_ns + r->backoff_ns > r->elapsed)
                fail("lane", step, i);
            if (earliest > r->start) earliest = r->start;
            if (latest < r->start) latest = r->start;
            if (first_done > stop) first_done = stop;
            if (last_done < stop) last_done = stop;
            x->cpu += r->cpu;
            x->stamp_ns += r->stamp_ns;
            x->backoff_ns += r->backoff_ns;
            x->backoff_events += r->backoff_events;
            x->post_ns += r->post_ns;
            x->poll_ns += r->poll_ns;
            x->reap_ns += r->reap_ns;
            x->posts += r->posts;
            x->polls += r->polls;
            x->empty += r->empty;
            x->reordered += r->reordered;
            x->completed += r->completed;
            x->peak += r->peak;
            if (r->max_polled > x->max_polled) x->max_polled = r->max_polled;
        }
        x->overlap_ns = first_done > latest ? first_done - latest : 0;
        x->dispatch_ns = x->elapsed - (last_done - earliest);
    }
    if (step >= WARM && step < WARM + lanes->s->steps) {
        for (unsigned i = 0; i < n; ++i) {
            const sample *r = n == 1 ? x : &lanes[i].x;
            if (x->lanes) x->lanes[i] = *r;
            lanes[i].wrs_done += r->completed;
            lanes[i].posts += r->posts;
        }
    }
}

static void gate(int fd, char *tag)
{
#if !defined(SPARSE_FAKE) || defined(SPARSE_PEER)
    if (sync_time(fd, tag)) fail("sync", 0, 0);
#else
    (void)fd;
    (void)tag;
#endif
}

// indexed_bandwidth.py orders selected parents by first occurrence, then rows by source address.
static void positions(const shape *s, unsigned step, unsigned *pos)
{
    if (!s->pattern) {
        for (unsigned i = 0; i < s->rows; ++i)
            pos[i] = (i * (s->scatter ? 2654435761u : 1u) + step * 8191u) & (s->slots - 1);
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

static void prepare(perftest_context_t *c, const shape *s, plan *p, unsigned phase, int init, int issuer)
{
    for (unsigned b = 0; b < s->burst; ++b) {
        positions(s, phase * s->burst + b, p->pos);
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
                d[0].addr = p->to + off + wire * (s->split ? 576 : s->bytes);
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
                    src->addr = p->from + raw;
                    src->tseg = s->write ? c->local_tseg[0] : c->import_tseg[0];
                    src->len = hole ? 3 * s->bytes : s->bytes;
                }
                if (!p->expected) continue;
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
} checks;

static void report_checks(const shape *s, checks verified)
{
    printf("\"replay\":%u,\"backoff\":%u,\"warmup_steps\":%u,\"verified_steps\":%u,"
           "\"postflight_steps\":%u,\"final_verify_ns\":%" PRIu64 ",\"postflight_verify_ns\":%" PRIu64
           ",\"final_verified\":true,\"verified\":%s}\n", s->replay, s->backoff, WARM,
           s->replay ? 0 : s->steps, s->replay, verified.final_ns, verified.postflight_ns,
           s->replay ? "false" : "true");
}

static void report(const shape *s, const sample *samples, uint64_t begin, uint64_t end, uint64_t wall,
                   uint64_t finish, uint64_t acknowledged, const lane *lanes, checks verified, int perf_enabled)
{
    uint64_t times[MAX_STEPS];
    sample total = {0};
    unsigned overlap_windows = 0;
    uint64_t useful = (uint64_t)s->rows * s->bytes * s->burst;
    uint64_t bytes = (uint64_t)s->wire_rows * s->bytes * s->burst;
    for (unsigned i = 0; i < s->steps; ++i) {
        const sample *x = samples + i;
        times[i] = x->elapsed;
        if (!x->elapsed || x->completed != s->nwr * s->burst ||
            x->posts != ((s->nwr + s->chain - 1) / s->chain) * s->burst ||
            x->peak > s->depth || x->max_polled > s->poll ||
            x->post_ns + x->poll_ns + x->reap_ns + x->stamp_ns + x->backoff_ns > x->elapsed * s->jettys ||
            x->backoff_events > x->empty) fail("accounting", i, 0);
        total.elapsed += x->elapsed;
        overlap_windows += x->overlap_ns > 0;
        total.overlap_ns += x->overlap_ns;
        total.dispatch_ns += x->dispatch_ns;
        total.cpu += x->cpu;
        total.stamp_ns += x->stamp_ns;
        total.backoff_ns += x->backoff_ns;
        total.backoff_events += x->backoff_events;
        total.post_ns += x->post_ns;
        total.poll_ns += x->poll_ns;
        total.reap_ns += x->reap_ns;
        total.posts += x->posts;
        total.polls += x->polls;
        total.empty += x->empty;
        total.reordered += x->reordered;
        total.completed += x->completed;
        total.prepare_ns += x->prepare_ns;
        total.verify_ns += x->verify_ns;
        total.sync_ns += x->sync_ns;
        if (x->peak > total.peak) total.peak = x->peak;
        if (x->max_polled > total.max_polled) total.max_polled = x->max_polled;
        if (s->windows) {
            printf("SPARSE_WINDOW {\"index\":%u,\"start_ns\":%" PRIu64 ",\"elapsed_ns\":%" PRIu64
                   ",\"wrs\":%u,\"posts\":%u,\"bytes\":%" PRIu64 ",\"useful_bytes\":%" PRIu64
                   ",\"polls\":%" PRIu64 ",\"empty_polls\":%" PRIu64 ",\"issuer_cpu_ns\":%" PRIu64
                   ",\"post_ns\":%" PRIu64 ",\"poll_ns\":%" PRIu64 ",\"reap_ns\":%" PRIu64
                   ",\"prepare_ns\":%" PRIu64 ",\"verify_ns\":%" PRIu64 ",\"sync_ns\":%" PRIu64
                   ",\"all_lanes_ns\":%" PRIu64 ",\"dispatch_ns\":%" PRIu64
                   ",\"stamp_ns\":%" PRIu64 ",\"backoff_ns\":%" PRIu64 ",\"backoff_events\":%" PRIu64,
                   i, x->start, x->elapsed, x->completed, x->posts, bytes, useful, x->polls, x->empty,
                   x->cpu, x->post_ns, x->poll_ns, x->reap_ns, x->prepare_ns, x->verify_ns, x->sync_ns,
                   x->overlap_ns, x->dispatch_ns, x->stamp_ns, x->backoff_ns, x->backoff_events);
            if (x->lanes) {
                fputs(",\"lanes\":[", stdout);
                for (unsigned j = 0; j < s->jettys; ++j) {
                    const sample *t = x->lanes + j;
                    printf("%s{\"entry\":%" PRIu64 ",\"last_post\":%" PRIu64 ",\"first_cr\":%" PRIu64
                           ",\"last_cr\":%" PRIu64 ",\"exit\":%" PRIu64 ",\"cpu_ns\":%" PRIu64
                           ",\"peak\":%u,\"polls\":%" PRIu64 ",\"empty\":%" PRIu64 ",\"wrs\":%u}",
                           j ? "," : "", t->start - x->start, t->last_post - x->start, t->first_cr - x->start,
                           t->last_cr - x->start, t->start + t->elapsed - x->start, t->cpu, t->peak,
                           t->polls, t->empty, t->completed);
                }
                putchar(']');
            }
            puts("}");
        }
    }
    qsort(times, s->steps, sizeof(*times), cmp);
    bytes *= s->steps;
    useful *= s->steps;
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
           ",\"end_monotonic_ns\":%" PRIu64 ",\"p50_ns\":%" PRIu64 ",\"p99_ns\":%" PRIu64
           ",\"GBps\":%.6f,\"series_GBps\":%.6f,\"useful_GBps\":%.6f,\"useful_series_GBps\":%.6f,"
           "\"million_wrs_per_second\":%.6f,\"trial\":%u,\"stamp_ns\":%" PRIu64
           ",\"backoff_ns\":%" PRIu64 ",\"backoff_events\":%" PRIu64 ",\"perf_control\":%d,",
           s->write ? "write" : "read", s->rows, s->bytes, s->split, s->scatter, s->slots, s->stride, s->group,
           s->chain, s->depth, total.peak, s->steps, s->burst, s->pattern, s->gap, s->requests, s->pages, s->reuse,
           s->trace, s->jfs, s->jfc, s->lock_free, s->level, bond_name(s), s->enabled, s->active,
           bytes, useful, total.completed, total.completed, total.completed, total.posts, total.polls,
           s->poll, total.empty, total.max_polled, total.reordered, total.elapsed, total.cpu, end - begin,
           acknowledged - begin, total.post_ns, total.poll_ns, total.reap_ns, total.prepare_ns, total.verify_ns,
           total.sync_ns, wall, finish, begin, end, times[(s->steps*50-1)/100], times[(s->steps*99-1)/100],
           (double)bytes / total.elapsed, (double)bytes / (end - begin), (double)useful / total.elapsed,
           (double)useful / (end - begin), 1000.0 * total.completed / total.elapsed, s->trial,
           total.stamp_ns, total.backoff_ns, total.backoff_events, perf_enabled);
    report_checks(s, verified);
}

static void negotiate(int fd, shape s)
{
    char marker[160];
    snprintf(marker, sizeof(marker), "SP6-%u-%05u-%07u-%04u-%02u-%u-%u-%05u-%03u-%08u-%02u-%03u-%u-%02u-%04u-%u-%u-%010u-%u-%u-%03u",
             s.write, s.rows, s.bytes, s.steps, s.group, s.split, s.scatter, s.depth, s.chain, s.slots,
             s.burst, s.gap, s.pattern, s.requests, s.pages, s.reuse, 2 * s.bond + !strcmp(s.level, "port"), s.trial,
             s.jettys, s.replay, s.backoff);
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
    checks verified = {0};
    perf_control control = perf_fds(issuer);
    size_t size = (size_t)s->slots * s->stride;
    unsigned count = s->nwr * s->burst;
    unsigned char *local = c->local_buf[0];
    int check = issuer != (int)s->write;
    uint64_t remote = c->remote_seg[0].ubva.va;
    plan p = { .from = s->write ? (uintptr_t)local : remote, .to = s->write ? remote : (uintptr_t)local,
               .payload = s->wire_rows * (size_t)s->bytes, .out = local };
    p.span = p.payload + 2 * GUARD;
    if (!check) fill(local, size);
#if defined(SPARSE_FAKE) && !defined(SPARSE_PEER)
    if (!s->write) fill((void *)(uintptr_t)p.from, size);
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
        p.gold = malloc(size);
        p.expected = malloc(p.payload * s->burst);
        if (!p.gold || !p.expected) fail("allocate", 0, 0);
        fill(p.gold, size);
    }
    if (issuer && s->trace && s->windows) {
        sample *timeline = calloc((size_t)s->jettys * s->steps, sizeof(sample));
        if (!timeline) fail("timeline", 0, 0);
        for (unsigned i = 0; i < s->steps; ++i) samples[i].lanes = timeline + i * s->jettys;
    }
    lane lanes[MAX_SQ];
    pthread_barrier_t barrier;
    if (issuer) start_pool(lanes, &barrier, s, c, p.wr);
    int profile = issuer && option("HS_PROVIDER_PERF", 0, 0, 1);
    uint64_t begin = 0, wall = 0, end = 0, finish = 0;
    unsigned limit = WARM + s->steps;
    for (unsigned step = 0; step < limit + s->replay; ++step) {
        int timed = step >= WARM && step < limit;
        int replay = s->replay && timed;
        int first = step == WARM, last = step + 1 == limit;
        sample scratch = {0};
        sample *x = timed ? &samples[step - WARM] : &scratch;
        if (!replay || first) {
            uint64_t t = tick(CLOCK_MONOTONIC);
            unsigned phase = s->reuse ? 0 : (step < WARM ? WARM - step : step - WARM);
            if (!s->reuse || !step) prepare(c, s, &p, phase, !step, issuer);
            if (issuer && !replay) stamp(lanes, s, step);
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
                if (profile) begin_perf();
                wait_start();
                if (control.command) toggle_perf(control, 1);
                wall = tick(CLOCK_REALTIME);
                begin = tick(CLOCK_MONOTONIC);
            }
            dispatch(lanes, step, x);
            if (replay && last) {
                end = tick(CLOCK_MONOTONIC);
                finish = tick(CLOCK_REALTIME);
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
            __atomic_thread_fence(__ATOMIC_SEQ_CST);
            verify(&p, s->burst, step);
            uint64_t elapsed = tick(CLOCK_MONOTONIC) - t;
            if (replay) verified.final_ns = elapsed;
            else if (step == limit) verified.postflight_ns = elapsed;
            else x->verify_ns = elapsed;
        }
        if (issuer && last && !replay) {
            end = tick(CLOCK_MONOTONIC);
            finish = tick(CLOCK_REALTIME);
            if (control.command) toggle_perf(control, 0);
            if (profile && urma_stop_perf() != URMA_SUCCESS) fail("provider_perf_stop", step, 0);
        }
    }
    gate(fd, "sparse-verified");
    if (issuer) report(s, samples, begin, end, wall, finish, tick(CLOCK_MONOTONIC), lanes, verified, !!control.command);
    if (profile) report_perf();
    if (issuer) stop_pool(lanes, s->jettys);
    if (!issuer) {
        uint64_t checked = 0;
        for (unsigned i = 0; i < s->steps; ++i) checked += samples[i].verify_ns;
        report_peer(s, checked, verified);
    }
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
    s.depth = option("HS_DEPTH", 128, 1, 15000);
    s.burst = option("HS_BURST", 1, 1, 64);
    s.poll = option("HS_POLL", 16, 1, POLL);
    s.trace = option("HS_TRACE", 0, 0, 1);
    s.windows = option("HS_WINDOWS", 0, 0, 1);
    s.reuse = option("HS_REUSE", 0, 0, 1);
    s.replay = option("HS_REPLAY", 0, 0, 1);
    s.backoff = option("HS_BACKOFF", 0, 0, 256);
    s.pattern = option("HS_PATTERN", 0, 0, 2);
    s.gap = option("HS_GAP", 0, 0, 584);
    s.pages = option("HS_PAGES", s.pattern ? 2048 : 0, 64, MAX_PAGES);
    s.requests = option("HS_REQUESTS", 1, 1, 64);
    s.level = "none";
    s.stride = s.scatter && !s.pattern ? (s.bytes + 63) & ~63u : s.bytes;
    perftest_context_t ctx = {0};
    int fd = -1, issuer = 1;
#ifndef SPARSE_FAKE
    perftest_config_t cfg = {0};
    if (perftest_parse_args(argc, argv, &cfg) || !cfg.sge_num || check_local_cfg(&cfg) ||
        (cfg.cmd != PERFTEST_READ_BW && cfg.cmd != PERFTEST_WRITE_BW) || cfg.jetty_mode != PERFTEST_JETTY_DUPLEX ||
        cfg.jettys != s.jettys || cfg.seg_pre_jetty || cfg.pair_num != 1 || cfg.trans_mode != URMA_TM_RM || cfg.use_jfce || cfg.bidirection ||
        cfg.enable_write_dirty || cfg.use_flat_api || cfg.enable_credit || cfg.enable_user_tp || cfg.all ||
        cfg.sge_num > 13 || cfg.size > (1u << 28) || !cfg.time_type.bs.iterations || cfg.iters > 16384 ||
        !cfg.jfs_post_list || cfg.jfs_post_list > MAX_CHAIN || cfg.cq_mod != 1 ||
        (strncmp(cfg.dev_name, "udma", 4) && (strncmp(cfg.dev_name, "bonding_dev_", 12) ||
         !cfg.enable_aggr_mode || !cfg.use_ctp || cfg.single_path))) fail("arguments", 0, 0);
    int bond = !strncmp(cfg.dev_name, "bonding_dev_", 12);
    const char *level = getenv("HS_LEVEL");
    s.bond = bond ? (unsigned)cfg.aggr_mode + 1 : 0;
    if (bond && cfg.aggr_mode == BONDP_BONDING_MODE_STANDALONE) {
        if (level && strcmp(level, "iodie")) fail("bond_level", 0, 0);
        s.level = "iodie";
    } else if (bond && cfg.aggr_mode == BONDP_BONDING_MODE_BALANCE) {
        s.level = level ? level : "iodie";
        if (strcmp(s.level, "port") && strcmp(s.level, "iodie")) fail("bond_level", 0, 0);
    } else if (level || (!bond && getenv("HS_MIN_ACTIVE"))) fail("bond_level", 0, 0);
    s.write = cfg.cmd == PERFTEST_WRITE_BW;
    s.chain = cfg.jfs_post_list;
    s.steps = (unsigned)cfg.iters;
    if (establish_connection(&cfg) || check_remote_cfg(&cfg) || create_ctx(&ctx, &cfg)) fail("setup", 0, 0);
    fd = cfg.comm.sock_fd[0];
    issuer = cfg.comm.server_ip != NULL;
    if (!ctx.urma_ctx || !ctx.urma_ctx->dev || strcmp(cfg.dev_name, ctx.urma_ctx->dev->name)) fail("device", 0, 0);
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
        if (sq->jfc != ctx.jfc_s[i] || sq->depth != j->depth || sq->jfc->jfc_cfg.depth != j->jfc->jfc_cfg.depth ||
            sq->depth < s.depth / s.jettys || sq->jfc->jfc_cfg.depth < s.depth / s.jettys ||
            sq->max_sge != j->max_sge || sq->max_rsge != j->max_rsge || sq->trans_mode != URMA_TM_RM ||
            sq->priority != cfg.priority || sq->flag.bs.multi_path != j->flag.bs.multi_path ||
            sq->flag.bs.lock_free != j->flag.bs.lock_free) fail("queue_config", 0, i);
        for (unsigned k = 0; k < i; ++k) {
            if (ctx.jetty[k]->jetty_id.id == ctx.jetty[i]->jetty_id.id ||
                ctx.jfc_s[k] == ctx.jfc_s[i] || ctx.import_tjetty[k] == ctx.import_tjetty[i])
                fail("shared_queue", 0, i);
        }
    }
    if (bond) inspect_bond(&ctx, &s);
    s.jfs = j->depth;
    s.jfc = j->jfc->jfc_cfg.depth;
    s.lock_free = j->flag.bs.lock_free;
    printf("SPARSE_CONFIG ctp=%u priority=%u multi_path=%u jfs=%u jfc=%u max_sge=%u max_rsge=%u "
           "bond_mode=%s level=%s enabled_ports=%u active_ports=%u lock_free=%u\n",
           cfg.use_ctp, j->priority, j->flag.bs.multi_path, s.jfs, s.jfc, j->max_sge, j->max_rsge,
           bond_name(&s), s.level, s.enabled, s.active, s.lock_free);
    size_t pool = cfg.size;
#else
    size_t pool = fake_setup(argc, argv, &ctx, &s);
#endif
    s.steps = option("HS_STEPS", s.steps, 1, MAX_STEPS);
    if (s.replay && (!s.reuse || s.steps < 2)) fail("replay", 0, 0);
    if ((!s.write && s.group != 1) || (s.split && (s.write || s.bytes != 584)) ||
        s.chain > s.depth || !s.steps || s.steps > MAX_STEPS || !s.chain || ctx.buf_len < pool ||
        ctx.remote_seg[0].len < pool || s.rows * s.burst > MAX_WINDOW ||
        (!s.pattern && s.requests != 1) ||
        (s.pattern && (!s.scatter || s.bytes != 584 || (s.pages & (s.pages - 1)) ||
                       s.rows % s.requests || s.rows / s.requests > s.pages * 64)) ||
        (s.gap && (s.gap != 584 || s.pattern != 2 || s.pages != 2048 || s.requests != 1 ||
                   s.rows != 8192 || s.split || s.write))) fail("shape", 0, 0);
    s.nwr = s.gap ? 4224 : (s.rows + s.group - 1) / s.group;
    if (s.depth % s.jettys || s.depth / s.jettys < s.chain || (s.nwr + s.chain - 1) / s.chain < s.jettys)
        fail("shards", 0, s.jettys);
    s.wire_rows = s.gap ? 12160 : s.rows;
    if (((size_t)s.wire_rows * s.bytes + 2 * GUARD) * s.burst > pool || (size_t)s.rows * s.stride > pool)
        fail("working_set", 0, 0);
    s.slots = 1;
    while ((size_t)s.slots * 2 * s.stride <= pool) s.slots *= 2;
    if (s.pattern) s.slots = s.requests * s.pages * 64;
    if (s.slots < s.rows || (size_t)s.slots * s.stride > pool) fail("working_set", 0, 0);
    negotiate(fd, s);
    run(&ctx, &s, fd, issuer);
#ifndef SPARSE_FAKE
    destroy_ctx(&ctx, &cfg);
    close_connection(&cfg);
    destroy_cfg(&cfg);
#endif
    puts("SPARSE_CLOSED");
    return 0;
}
