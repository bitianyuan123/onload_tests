// SPDX-License-Identifier: Apache-2.0
// Isolated B089 RM probe. A bad completion or an unknown prefix terminates the process.
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "urma_api.h"
#include "perftest_resources.h"
#include "perftest_communication.h"

#ifdef SPARSE_FAKE
#define HS_BACKEND "cpu_mock"
#else
#define HS_BACKEND "urma"
#endif

enum { MAX_ROWS = 65536, WARM = 4, MAX_STEPS = 4096, GUARD = 64, POLL = 16 };
typedef struct {
    unsigned rows, bytes, steps, stride, slots, chain, depth, group, split, write, scatter;
} shape;
typedef struct {
    uint64_t posts, polls, elapsed, cpu, completed;
    unsigned peak;
} counters;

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

static unsigned option(const char *name, unsigned def, unsigned lo, unsigned hi)
{
    const char *s = getenv(name);
    if (!s) return def;
    char *end;
    unsigned long v = strtoul(s, &end, 10);
    if (*s < '0' || *s > '9' || *end || v < lo || v > hi) fail(name, 0, -1);
    return (unsigned)v;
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

static void transfer(perftest_context_t *ctx, urma_jfs_wr_t *wrs, const shape *s, unsigned step, counters *sum)
{
    static unsigned char seen[MAX_ROWS];
    const unsigned count = (s->rows + s->group - 1) / s->group;
    memset(seen, 0, count);
    unsigned issued = 0, done = 0;
    urma_cr_t cr[POLL];
    uint64_t cpu = tick(CLOCK_THREAD_CPUTIME_ID), start = tick(CLOCK_MONOTONIC);
    while (done < count) {
        while (issued < count) {
            unsigned n = count - issued < s->chain ? count - issued : s->chain;
            if (issued - done + n > s->depth) break;
            urma_jfs_wr_t *bad = NULL;
            if (post_list(ctx->jetty[0], wrs + issued, &bad) != URMA_SUCCESS || bad) {
                for (unsigned i = issued; i < issued + n; ++i)
                    if (bad == wrs + i) fail("partial", step, i);
                fail("post", step, issued);
            }
            ++sum->posts;
            issued += n;
            if (issued - done > sum->peak) sum->peak = issued - done;
        }
        int n = poll_cq(ctx->jfc_s[0], POLL, cr);
        if (n < 0 || n > POLL) fail("poll", step, n);
        ++sum->polls;
        for (int j = 0; j < n; ++j) {
            if (cr[j].status != URMA_CR_SUCCESS) fail("status", step, cr[j].status);
            const uint64_t id = cr[j].user_ctx - ((uint64_t)(step + 1) << 32);
            if (id >= issued || seen[id] || cr[j].flag.bs.s_r || !cr[j].flag.bs.jetty ||
                cr[j].local_id != ctx->jetty[0]->jetty_id.id) fail("completion", step, j);
            seen[id] = 1;
            ++done;
        }
        if (!(sum->polls & 1023) && tick(CLOCK_MONOTONIC) - start > UINT64_C(5000000000))
            fail("timeout", step, done);
    }
    __atomic_thread_fence(__ATOMIC_SEQ_CST);
    sum->elapsed += tick(CLOCK_MONOTONIC) - start;
    sum->cpu += tick(CLOCK_THREAD_CPUTIME_ID) - cpu;
    sum->completed += done;
    if (poll_cq(ctx->jfc_s[0], POLL, cr) != 0) fail("residual", step, 0);
}

static void gate(int fd, char *tag)
{
#ifndef SPARSE_FAKE
    if (sync_time(fd, tag)) fail("sync", 0, 0);
#else
    (void)fd;
    (void)tag;
#endif
}

static void run(perftest_context_t *c, shape s, int fd, int issuer)
{
    static uint64_t samples[MAX_STEPS];
    const unsigned count = (s.rows + s.group - 1) / s.group;
    const size_t payload = (size_t)s.rows * s.bytes, src_size = (size_t)s.slots * s.stride;
    const int source = issuer == (int)s.write;
    unsigned char *local = c->local_buf[0], *out = local, *gold = malloc(src_size);
    unsigned char *expected = malloc(payload);
    urma_jfs_wr_t *wr = calloc(count, sizeof(*wr));
    urma_sge_t *src = calloc(s.rows, sizeof(*src)), *dst = calloc(count * (1 + s.split), sizeof(*dst));
    if (!wr || !src || !dst || !gold || !expected) fail("allocate", 0, 0);
    fill(gold, src_size);
    if (source) memcpy(local, gold, src_size);
    uint64_t remote = c->remote_seg[0].ubva.va;
    uint64_t from = s.write ? (uintptr_t)local : remote;
    uint64_t to = (s.write ? remote : (uintptr_t)local) + GUARD;
    int check = !source;
#ifdef SPARSE_FAKE
    out = (void *)(uintptr_t)(to - GUARD);
    memcpy((void *)(uintptr_t)from, gold, src_size);
    check = 1;
#endif
    for (unsigned i = 0; i < count; ++i) {
        const unsigned row = i * s.group;
        unsigned n = s.rows - row < s.group ? s.rows - row : s.group;
        urma_sge_t *d = dst + i * (1 + s.split);
        wr[i].opcode = s.write ? URMA_OPC_WRITE : URMA_OPC_READ;
        wr[i].flag.bs.complete_enable = 1;
        wr[i].next = i + 1 < count && (i + 1) % s.chain ? wr + i + 1 : NULL;
        wr[i].tjetty = c->import_tjetty[0];
        wr[i].rw.src = (urma_sg_t){src + row, n};
        wr[i].rw.dst = (urma_sg_t){d, 1 + s.split};
        for (unsigned j = row; j < row + n; ++j) {
            src[j].len = s.bytes;
            src[j].tseg = s.write ? c->local_tseg[0] : c->import_tseg[0];
        }
        d->tseg = s.write ? c->import_tseg[0] : c->local_tseg[0];
        d->addr = to + row * (s.split ? 576 : s.bytes);
        d->len = s.split ? 576 : s.bytes * n;
        if (s.split) {
            d[1].tseg = d->tseg;
            d[1].addr = to + s.rows * 576 + row * 8;
            d[1].len = 8;
        }
    }
    counters sum = {0};
    uint64_t wall = 0;
    for (unsigned step = 0; step < WARM + s.steps; ++step) {
        if (step == WARM) {
            memset(&sum, 0, sizeof(sum));
            wall = tick(CLOCK_MONOTONIC);
        }
        for (unsigned i = 0; i < count; ++i) wr[i].user_ctx = ((uint64_t)(step + 1) << 32) + i;
        for (unsigned row = 0; row < s.rows; ++row) {
            // Odd multiplicative permutation avoids duplicate inputs even on a partial final batch.
            unsigned slot = (row * (s.scatter ? 2654435761u : 1u) + step * 8191u) & (s.slots - 1);
            size_t offset = (size_t)slot * s.stride;
            src[row].addr = from + offset;
            if (!check) continue;
            if (s.split) {
                memcpy(expected + row * 576, gold + offset, 576);
                memcpy(expected + 576 * s.rows + row * 8, gold + offset + 576, 8);
            } else {
                memcpy(expected + row * s.bytes, gold + offset, s.bytes);
            }
        }
        if (check) {
            memset(out, 0x5a, payload + 2 * GUARD);
            for (size_t i = 0; i < payload; ++i) out[GUARD + i] = expected[i] ^ 0xff;
        }
        __atomic_thread_fence(__ATOMIC_SEQ_CST);
        if (s.write || !step) gate(fd, "sparse-ready");
        if (issuer) {
            uint64_t prev = sum.elapsed;
            transfer(c, wr, &s, step, &sum);
            if (step >= WARM) samples[step-WARM] = sum.elapsed - prev;
        }
        if (s.write) gate(fd, "sparse-arrived");
        __atomic_thread_fence(__ATOMIC_SEQ_CST);
        if (check) {
            if (memcmp(out + GUARD, expected, payload)) fail("content", step, 0);
            for (unsigned j = 0; j < GUARD; ++j)
                if (out[j] != 0x5a || out[GUARD + payload + j] != 0x5a) fail("guard", step, j);
        }
    }
    wall = tick(CLOCK_MONOTONIC) - wall;
    gate(fd, "sparse-verified");
    if (issuer) {
        qsort(samples, s.steps, sizeof(samples[0]), cmp);
        printf("SPARSE_RESULT {\"backend\":\"" HS_BACKEND "\",\"op\":\"%s\",\"rows\":%u,\"row_bytes\":%u,\"split\":%u,\"scatter\":%u,"
               "\"slots\":%u,\"group\":%u,\"chain\":%u,\"depth\":%u,\"peak\":%u,\"steps\":%u,"
               "\"wrs\":%" PRIu64 ",\"posts\":%" PRIu64 ",\"polls\":%" PRIu64 ",\"active_ns\":%" PRIu64
               ",\"issuer_cpu_ns\":%" PRIu64 ",\"series_ns\":%" PRIu64 ",\"p50_ns\":%" PRIu64
               ",\"p99_ns\":%" PRIu64 ",\"GBps\":%.6f,\"verified\":true}\n",
               s.write ? "write" : "read", s.rows, s.bytes, s.split, s.scatter, s.slots, s.group, s.chain,
               s.depth, sum.peak, s.steps, sum.completed, sum.posts, sum.polls, sum.elapsed, sum.cpu, wall,
               samples[(s.steps*50-1)/100], samples[(s.steps*99-1)/100], (double)payload*s.steps/sum.elapsed);
    }
    free(gold); free(expected); free(wr); free(src); free(dst);
}

int main(int argc, char **argv)
{
    shape s = {0};
    s.rows = option("HS_ROWS", 744, 1, MAX_ROWS);
    s.bytes = option("HS_BYTES", 584, 64, 2u << 20);
    s.scatter = option("HS_SCATTER", 1, 0, 1);
    s.split = option("HS_SPLIT", 0, 0, 1);
    s.group = option("HS_GROUP", 1, 1, 13);
    s.depth = option("HS_DEPTH", 128, 1, 8192);
    s.stride = s.scatter ? (s.bytes + 63) & ~63u : s.bytes;
    perftest_context_t ctx = {0};
    int fd = -1, issuer = 1;
#ifndef SPARSE_FAKE
    perftest_config_t cfg = {0};
    if (perftest_parse_args(argc, argv, &cfg) || !cfg.sge_num || check_local_cfg(&cfg) ||
        (cfg.cmd != PERFTEST_READ_BW && cfg.cmd != PERFTEST_WRITE_BW) || cfg.jetty_mode != PERFTEST_JETTY_DUPLEX ||
        cfg.jettys != 1 || cfg.pair_num != 1 || cfg.trans_mode != URMA_TM_RM || cfg.use_jfce || cfg.bidirection ||
        cfg.enable_write_dirty || cfg.use_flat_api || cfg.enable_credit || cfg.enable_user_tp || cfg.all ||
        cfg.sge_num > 13 || cfg.size > (1u << 28) || !cfg.time_type.bs.iterations || cfg.iters > MAX_STEPS ||
        !cfg.jfs_post_list || cfg.jfs_post_list > 32 || cfg.cq_mod != 1 ||
        (strncmp(cfg.dev_name, "udma", 4) && (strncmp(cfg.dev_name, "bonding_dev_", 12) ||
         !cfg.enable_aggr_mode || !cfg.use_ctp || cfg.single_path))) fail("arguments", 0, 0);
    s.write = cfg.cmd == PERFTEST_WRITE_BW;
    s.chain = cfg.jfs_post_list;
    s.steps = (unsigned)cfg.iters;
    if (establish_connection(&cfg) || check_remote_cfg(&cfg) || create_ctx(&ctx, &cfg)) fail("setup", 0, 0);
    fd = cfg.comm.sock_fd[0];
    issuer = cfg.comm.server_ip != NULL;
    if (!ctx.jetty || !ctx.jetty[0] || !ctx.jfc_s || !ctx.jfc_s[0] || !ctx.local_buf || !ctx.local_buf[0] ||
        !ctx.remote_seg || !ctx.import_tseg || !ctx.import_tseg[0] || !ctx.import_tjetty || !ctx.import_tjetty[0] ||
        !ctx.local_tseg || !ctx.local_tseg[0]) fail("resources", 0, 0);
    const urma_jfs_cfg_t *j = &ctx.jetty[0]->jetty_cfg.jfs_cfg;
    if (s.depth > j->depth || s.depth > ctx.jfc_s[0]->jfc_cfg.depth || j->jfc != ctx.jfc_s[0] ||
        j->max_rsge < 1 || j->max_sge < s.group || j->max_sge < 1 + s.split || j->trans_mode != URMA_TM_RM ||
        cfg.sge_num < s.group || cfg.sge_num < 1 + s.split) fail("queue_config", 0, 0);
    printf("SPARSE_CONFIG ctp=%u priority=%u multi_path=%u jfs=%u jfc=%u max_sge=%u max_rsge=%u\n",
           cfg.use_ctp, j->priority, j->flag.bs.multi_path, j->depth, j->jfc->jfc_cfg.depth, j->max_sge, j->max_rsge);
    size_t pool = cfg.size;
#else
    size_t pool = fake_setup(argc, argv, &ctx, &s);
#endif
    if ((!s.write && s.group != 1) || (s.split && (s.write || s.bytes != 584)) ||
        s.chain > s.depth || !s.steps || !s.chain || ctx.buf_len < pool || ctx.remote_seg[0].len < pool ||
        (size_t)s.rows * s.bytes + 2 * GUARD > pool || (size_t)s.rows * s.stride > pool)
        fail("shape", 0, 0);
    s.slots = 1;
    while ((size_t)s.slots * 2 * s.stride <= pool) s.slots *= 2;
    if (s.slots < s.rows) fail("working_set", 0, 0);
    char marker[112];
    snprintf(marker, sizeof(marker), "SP3-%u-%05u-%07u-%04u-%02u-%u-%u-%04u-%02u-%08u", s.write, s.rows, s.bytes,
             s.steps, s.group, s.split, s.scatter, s.depth, s.chain, s.slots);
    gate(fd, marker);
    run(&ctx, s, fd, issuer);
#ifndef SPARSE_FAKE
    destroy_ctx(&ctx, &cfg);
    close_connection(&cfg);
    destroy_cfg(&cfg);
#endif
    puts("SPARSE_CLOSED");
    return 0;
}
