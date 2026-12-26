// SPDX-License-Identifier: Apache-2.0
// Dedicated synthetic buffers. Any uncertain DMA terminates this process without reusing its window.
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "urma_api.h"
#include "urma_provider.h"
#include "perftest_resources.h"
#include "perftest_communication.h"

enum { ROW = 584, STRIDE = 640, SOURCE_ROWS = 64, WIDTH = 32, WARMUP = 32, MAX_CHAINS = 32768 };
enum policy { PLAIN, ORDERED, TAIL };
static const char *const names[] = { "plain", "ordered", "tail" };

static uint64_t ns(void)
{
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t) != 0)
        _Exit(2);
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

static void stop(const char *why, unsigned wave, int detail)
{
    fprintf(stderr, "TAIL_PROBE_FAILURE stage=%s wave=%u detail=%d\n", why, wave, detail);
    fflush(stderr);
    _Exit(2);
}

static void make_source(unsigned char *p)
{
    uint32_t x = 73;
    for (size_t i = 0; i < SOURCE_ROWS * STRIDE; i++) {
        x = x * 1664525u + 1013904223u;
        p[i] = (unsigned char)(x >> 24);
    }
}

static int compare(const void *a, const void *b)
{
    const uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

#ifdef CPU_TAIL_TEST
#include "urma_tail_fake.h"
#else
#define post_chain urma_post_jetty_send_wr
#define read_cq urma_poll_jfc
#endif

static void run_chains(perftest_context_t *ctx, enum policy mode, unsigned n, unsigned iters)
{
    urma_jfs_wr_t wr[WIDTH] = {0};
    urma_sge_t src[WIDTH] = {0}, dst[WIDTH] = {0};
    static unsigned char source[SOURCE_ROWS * STRIDE], expected[WIDTH * STRIDE];
    static uint64_t latency[MAX_CHAINS];
    uint64_t elapsed = 0, post = 0, received = 0;
    unsigned char *buf = (unsigned char *)ctx->local_buf[0] + ctx->buf_size;
    uint64_t remote = ctx->remote_seg[0].ubva.va;
    urma_jetty_t *jetty = ctx->jetty[0];
    urma_jfc_t *cq = ctx->jfc_s[0];
    make_source(source);
    for (unsigned i = 0; i < n; i++) {
        int last = i + 1 == n;
        wr[i].opcode = URMA_OPC_READ;
        wr[i].flag.bs.comp_order = mode != PLAIN;
        wr[i].flag.bs.place_order = mode == PLAIN ? URMA_NO_ORDER :
                                    (last ? URMA_STRONG_ORDER : URMA_RELAX_ORDER);
        wr[i].flag.bs.fence = mode != PLAIN && last && n > 1;
        wr[i].flag.bs.complete_enable = mode != TAIL || last;
        wr[i].tjetty = ctx->import_tjetty[0];
        wr[i].rw.src = (urma_sg_t){ &src[i], 1 };
        wr[i].rw.dst = (urma_sg_t){ &dst[i], 1 };
        wr[i].next = last ? NULL : &wr[i+1];
        src[i].tseg = ctx->import_tseg[0];
        dst[i].tseg = ctx->local_tseg[0];
        dst[i].addr = (uintptr_t)(buf + i*STRIDE);
        src[i].len = dst[i].len = ROW;
    }

    const uint64_t tail = UINT64_C(1) << (n-1);
    const uint64_t desired = mode == TAIL ? tail : (tail << 1) - 1;
    for (unsigned wave = 0; wave < iters + WARMUP; wave++) {
        uint64_t base = (uint64_t)(wave+1) * 64;
        memset(expected, 0x6d, STRIDE * n);
        memset(buf, 0x6d, STRIDE * n);
        for (unsigned i = 0; i < n; i++) {
            unsigned offset = ((wave*37 + i*19) % SOURCE_ROWS) * STRIDE;
            wr[i].user_ctx = base + i;
            src[i].addr = remote + offset;
            memcpy(expected + i*STRIDE, source + offset, ROW);
            for (unsigned j = 0; j < ROW; j++)
                buf[i*STRIDE+j] = expected[i*STRIDE+j] ^ 0xff;
        }
        __atomic_thread_fence(__ATOMIC_SEQ_CST);
        urma_jfs_wr_t *bad = NULL;
        urma_cr_t cr[WIDTH];
        uint64_t mask = 0;
        unsigned polls = 0, events = 0;
        uint64_t start = ns();
        if (post_chain(jetty, wr, &bad) != URMA_SUCCESS || bad != NULL) {
            for (unsigned i = 0; i < n; i++)
                if (bad == &wr[i])
                    stop("bad_wr_index", wave, (int)i);
            stop("post_unknown_prefix", wave, -1);
        }
        uint64_t submitted = ns();
        while (mask != desired) {
            int k = read_cq(cq, WIDTH, cr);
            if (k < 0 || k > WIDTH)
                stop("poll", wave, k);
            for (int j = 0; j < k; j++) {
                if (cr[j].status != URMA_CR_SUCCESS)
                    stop("status", wave, (int)cr[j].status);
                uint64_t i = cr[j].user_ctx - base;
                if (cr[j].flag.bs.s_r || !cr[j].flag.bs.jetty || cr[j].local_id != jetty->jetty_id.id ||
                    i >= n || ((desired & ~mask) & (UINT64_C(1) << i)) == 0)
                    stop("wrong_cqe", wave, j);
                mask |= UINT64_C(1) << i;
                events++;
            }
            if ((++polls & 255) == 0 && ns() - start > UINT64_C(2000000000))
                stop("timeout", wave, (int)events);
        }
#ifdef __aarch64__
        __asm__ __volatile__("dmb oshld" ::: "memory");
#else
        __atomic_thread_fence(__ATOMIC_SEQ_CST);
#endif
        uint64_t end = ns();
        if (memcmp(buf, expected, n*STRIDE))
            stop("data_or_guard", wave, -1);
        if (read_cq(cq, WIDTH, cr) != 0)
            stop("unexpected_cqe", wave, -1);
        if (wave >= WARMUP) {
            latency[wave - WARMUP] = end - start;
            elapsed += end - start;
            post += submitted - start;
            received += events;
        }
    }
    qsort(latency, iters, sizeof(*latency), compare);
    printf("TAIL_PROBE_RESULT {\"policy\":\"%s\",\"row_bytes\":%u,\"chain\":%u,\"warmup\":%u,"
           "\"windows\":%u,\"wrs\":%u,\"cqes\":%" PRIu64 ",\"elapsed_ns\":%" PRIu64
           ",\"post_ns\":%" PRIu64 ",\"p50_ns\":%" PRIu64 ",\"p99_ns\":%" PRIu64
           ",\"max_ns\":%" PRIu64 ",\"verified\":true}\n",
           names[mode], ROW, n, WARMUP, iters, n*iters, received, elapsed, post,
           latency[(iters*50-1)/100], latency[(iters*99-1)/100], latency[iters-1]);
    fflush(stdout);
}

#ifndef CPU_TAIL_TEST
static int check_device(const perftest_context_t *ctx)
{
    const urma_context_t *c = ctx->urma_ctx;
    if (!c || !c->dev || !c->dev->ops || !c->dev->ops->name || strcmp(c->dev->ops->name, "udma") ||
        !c->ops || !c->ops->name || strcmp(c->ops->name, "UDMA_OPS") ||
        ctx->jetty_num != 1 || !ctx->jetty || !ctx->jetty[0] || !ctx->import_tjetty || !ctx->import_tjetty[0] ||
        !ctx->jfc_s || !ctx->jfc_s[0] || !ctx->local_tseg || !ctx->local_tseg[0] ||
        !ctx->import_tseg || !ctx->import_tseg[0] || !ctx->local_buf || !ctx->local_buf[0] ||
        !ctx->remote_seg || ctx->buf_size < SOURCE_ROWS*STRIDE || ctx->buf_len < 2*ctx->buf_size ||
        ctx->remote_seg[0].len < SOURCE_ROWS*STRIDE)
        return -1;
    const urma_jfs_cfg_t *j = &ctx->jetty[0]->jetty_cfg.jfs_cfg;
    return j->trans_mode == URMA_TM_RM && j->depth >= WIDTH && !j->flag.bs.outorder_comp &&
           !j->flag.bs.multi_path && j->jfc == ctx->jfc_s[0] ? 0 : -1;
}

int main(int argc, char **argv)
{
    perftest_config_t cfg = {0};
    perftest_context_t ctx = {0};
    const char *style = getenv("HS_TAIL_STYLE");
    int mode = 0;
    while (mode <= TAIL && (!style || strcmp(names[mode], style)))
        mode++;
    if (mode > TAIL || perftest_parse_args(argc, argv, &cfg) || check_local_cfg(&cfg) ||
        cfg.cmd != PERFTEST_READ_BW || cfg.jetty_mode != PERFTEST_JETTY_DUPLEX ||
        cfg.jettys != 1 || cfg.pair_num != 1 || cfg.trans_mode != URMA_TM_RM || !cfg.use_ctp ||
        cfg.use_bonding || !cfg.single_path || cfg.use_jfce || cfg.bidirection || cfg.enable_write_dirty ||
        cfg.use_flat_api || cfg.enable_credit || cfg.enable_user_tp || cfg.sge_num != 1 || cfg.all ||
        cfg.size != 65536 || !cfg.time_type.bs.iterations || cfg.iters > MAX_CHAINS || cfg.iters < 64 ||
        !cfg.jfs_post_list || cfg.jfs_post_list > WIDTH || cfg.jfs_depth < WIDTH ||
        strncmp(cfg.dev_name, "udma", 4) || cfg.cq_mod != 1)
        stop("arguments", 0, -1);
    if (establish_connection(&cfg) || check_remote_cfg(&cfg) || create_ctx(&ctx, &cfg))
        stop("setup", 0, -1);
    if (check_device(&ctx))
        stop("require_raw_udma", 0, -1);
    char marker[80];
    snprintf(marker, sizeof(marker), "TAIL1-%d-%02u-%08u", mode, cfg.jfs_post_list, (unsigned)cfg.iters);
    if (cfg.comm.server_ip == NULL) {
        make_source(ctx.local_buf[0]);
        __atomic_thread_fence(__ATOMIC_SEQ_CST);
    }
    if (sync_time(cfg.comm.sock_fd[0], marker))
        stop("config_sync", 0, -1);
    if (cfg.comm.server_ip != NULL)
        run_chains(&ctx, (enum policy)mode, cfg.jfs_post_list, (unsigned)cfg.iters);
    if (sync_time(cfg.comm.sock_fd[0], "TAIL1-done"))
        stop("peer", 0, -1);
    destroy_ctx(&ctx, &cfg);
    close_connection(&cfg);
    destroy_cfg(&cfg);
    puts("TAIL_PROBE_CLOSED");
    return 0;
}
#else
int main(int argc, char **argv)
{
    if (argc != 3)
        return 3;
    fake_case = argv[1];
    fake_policy = (enum policy)atoi(argv[2]);
    static unsigned char local[131072], remote[65536];
    make_source(remote);
    void *local_p = local;
    urma_jetty_t jetty = {0}, *jetty_p = &jetty;
    urma_seg_t seg = {0};
    seg.ubva.va = (uintptr_t)remote;
    urma_target_jetty_t *target = NULL;
    urma_target_seg_t *tseg = NULL;
    urma_jfc_t *jfc = NULL;
    perftest_context_t ctx = {.local_buf = &local_p, .remote_seg = &seg, .jetty = &jetty_p,
        .import_tjetty = &target, .local_tseg = &tseg, .import_tseg = &tseg, .jfc_s = &jfc, .buf_size = 65536};
    run_chains(&ctx, fake_policy, WIDTH, 64);
    return 0;
}
#endif
