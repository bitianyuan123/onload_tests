// SPDX-License-Identifier: Apache-2.0
// Exercise both roles, including the final visibility acknowledgement, without a URMA device.
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#define SPARSE_FAKE
#define SPARSE_PEER
#define main sparse_cli_main
#include "urma_sparse_probe.c"
#undef main

int mock_sync(int fd, char *tag)
{
    char buffer[128];
    size_t n = strlen(tag);
    return n > sizeof(buffer) || send(fd, tag, n, MSG_NOSIGNAL) != (ssize_t)n ||
           recv(fd, buffer, n, MSG_WAITALL) != (ssize_t)n || memcmp(tag, buffer, n);
}

int main(int argc, char **argv)
{
    int fds[2], status;
    if (setvbuf(stdout, NULL, _IOLBF, 0)) return 1;
    size_t bytes = 32 << 20;
    unsigned char *memory = mmap(NULL, 2 * bytes, PROT_READ | PROT_WRITE, MAP_ANONYMOUS | MAP_SHARED, -1, 0);
    if (memory == MAP_FAILED || socketpair(AF_UNIX, SOCK_STREAM, 0, fds)) return 1;
    shape s = { .rows = 256, .requests = 4, .pages = 128, .bytes = 584, .stride = 584, .slots = 32768,
                .pattern = 2, .scatter = 1, .burst = 3, .poll = 32, .depth = 64, .level = "none", .wire_rows = 256 };
    s.sq_reuse = option("HS_SQ_REUSE", 0, 0, BW8_STATIC_ID);
    if (s.sq_reuse) s.burst = 2;
    const int banks = option("HS_PLAN_BANKS", 1, 1, 64) > 1;
    const int pages = option("HS_PAGE_KIB", 0, 0, 64) > 0;
    if (banks || pages) {
        s.depth = 1024;
        s.seed = 1337;
        s.requests = 1;
        s.pattern = s.pages = 0;
        s.stride = pages ? 1024 : 640;
        s.burst = 2;
    }
    perftest_context_t ctx = {0};
    fake_setup(argc, argv, &ctx, &s);
    s.group = s.write ? 13 : 1;
    s.nwr = (s.rows + s.group - 1) / s.group;
    s.split = !pages && !banks && !s.write && !option("HS_BW8_EXCLUSIVE", 0, 0, 1);
    s.windows = option("HS_WINDOWS", 0, 0, 1);
    s.trace = option("HS_TRACE", 0, 0, 1);
    s.reuse = option("HS_REUSE", 0, 0, 1);
    s.replay = option("HS_REPLAY", 0, 0, 1);
    s.stream = option("HS_STREAM", 0, 0, 1);
    s.issuers = option("HS_ISSUERS", s.jettys, 1, MAX_SQ);
    if (s.jettys % s.issuers || (!s.stream && s.jettys != s.issuers)) fail("HS_ISSUERS", 0, s.issuers);
    if (s.stream && !s.replay) fail("stream", 0, 0);
    s.backoff = option("HS_BACKOFF", 0, 0, 256);
    if (s.replay && (!s.reuse || s.steps < 2)) fail("replay", 0, 0);
    experiment(&s);
    check_banks(&s, s.slots);
    check_pages(&s, s.slots);
    check_group(&s);
    s.trial = option("HS_TRIAL", 0, 0, UINT32_MAX);
    uint64_t start = tick(CLOCK_REALTIME) + 1000000000;
    char ns[32];
    snprintf(ns, sizeof(ns), "%" PRIu64, start);
    if (s.write && !strcmp(fault, "ok") && setenv("HS_START_NS", ns, 1)) return 1;
    // Keep the two endpoint logs separate even when a milestone line exceeds PIPE_BUF.
    FILE *peer = tmpfile();
    if (!peer) return 1;
    pid_t child = fork();
    if (child < 0) return 1;
    if (!child && dup2(fileno(peer), STDOUT_FILENO) < 0) return 1;
    alarm(10);
    close(fds[child != 0]);
    *ctx.local_buf = memory + (child ? 0 : bytes);
    ctx.remote_seg[0].ubva.va = (uintptr_t)(memory + (child ? bytes : 0));
    if (!child && !strcmp(fault, "mismatch")) ++s.trial;
    if (!child && !strcmp(fault, "mode_mismatch")) s.replay ^= 1;
    if (!child && !strcmp(fault, "stream_mismatch")) s.stream ^= 1;
    if (!child && !strcmp(fault, "progress_mismatch")) s.progress ^= 1;
    if (!child && !strcmp(fault, "linear_mismatch")) s.linear_cq ^= 1;
    if (!child && !strcmp(fault, "jfc_mismatch")) s.shared_jfc ^= 1;
    if (!child && !strcmp(fault, "issuer_mismatch")) ++s.issuers;
    if (!child && !strcmp(fault, "group_mismatch")) ++s.cqe_group;
    if (!child && !strcmp(fault, "db_mismatch")) ++s.db_group;
    if (!child && !strcmp(fault, "reuse_mismatch")) s.sq_reuse = 3 - s.sq_reuse;
    if (!child && !strcmp(fault, "wqe_mismatch")) s.wqe_replay ^= 1;
    if (!child && !strcmp(fault, "page_mismatch")) ++s.page_count;
    if (!child && !strcmp(fault, "bank_mismatch")) ++s.plan_banks;
    negotiate(fds[child == 0], s);
    if (banks || pages) report_memory(&s, &ctx, !child, 0, 0);
    run(&ctx, &s, fds[child == 0], child != 0);
    close(fds[child == 0]);
    if (child && (waitpid(child, &status, 0) != child || status != 0)) return 1;
    if (child) {
        char buffer[4096];
        if (fseek(peer, 0, SEEK_SET)) return 1;
        while (fgets(buffer, sizeof(buffer), peer)) if (fputs(buffer, stdout) == EOF) return 1;
        if (ferror(peer)) return 1;
    }
    fclose(peer);
    return munmap(memory, 2 * bytes) != 0;
}
