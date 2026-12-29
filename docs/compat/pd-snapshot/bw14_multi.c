// SPDX-License-Identifier: Apache-2.0
// Each mapping owns the probe and perftest globals. liburma and the provider are process-wide.
#define _GNU_SOURCE
#include <stdio.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>

#define BW14_PUBLIC __attribute__((visibility("default")))
static FILE *flow_log;
static char **flow_env;
#ifndef SPARSE_FAKE
static unsigned init_count, release_count;
#endif
static uint64_t process_begin, process_end;

static char *flow_getenv(const char *key)
{
    if (strncmp(key, "HS_", 3)) return getenv(key);
    size_t length = strlen(key);
    for (char **p = flow_env; *p; ++p)
        if (!strncmp(*p, key, length) && (*p)[length] == '=') return *p + length + 1;
    return NULL;
}

#undef stdout
#define stdout flow_log
#define printf(...) fprintf(flow_log, __VA_ARGS__)
#define putchar(c) fputc((c), flow_log)
#define puts(s) fprintf(flow_log, "%s\n", (s))
#define getenv flow_getenv
#define main run_probe
#define BW14_CLOCKS(first, last) do { process_begin = (first); process_end = (last); } while (0)
#include "urma_sparse_probe.c"

#ifndef SPARSE_FAKE
extern urma_status_t __real_urma_init(urma_init_attr_t *);
extern urma_status_t __real_urma_uninit(void);
extern int __real_perftest_parse_args(int, char **, perftest_config_t *);

urma_status_t __wrap_urma_init(urma_init_attr_t *attr)
{
    if (!attr || attr->token || attr->uasid || ++init_count != 1) fail("multi_init", 0, 0);
    return URMA_SUCCESS;
}

urma_status_t __wrap_urma_uninit(void)
{
    if (++release_count != 1 || !init_count) fail("multi_release", 0, 0);
    return URMA_SUCCESS;
}

int __wrap_perftest_parse_args(int argc, char **argv, perftest_config_t *cfg)
{
    // libc getopt(3) state is process-wide. Only serialize argument parsing.
    flockfile(stderr);
    optind = 0;
    char *empty[] = {argv[0], NULL};
    (void)getopt(1, empty, "");
    int ret = __real_perftest_parse_args(argc, argv, cfg);
    funlockfile(stderr);
    return ret;
}
#endif

BW14_PUBLIC int bw14_lifecycle(unsigned opening)
{
#ifdef SPARSE_FAKE
    return 0;
#else
    urma_init_attr_t attr = {0};
    return opening ? __real_urma_init(&attr) : __real_urma_uninit();
#endif
}

BW14_PUBLIC int bw14_run(int argc, char **argv, char **env, int fd)
{
    if (flow_log || !(flow_log = fdopen(fd, "w"))) return 1;
    flow_env = env;
    int rc = run_probe(argc, argv);
#ifndef SPARSE_FAKE
    if (init_count != 1 || release_count != 1) fail("multi_lifetime", 0, 0);
#endif
    printf("SPARSE_CONTEXT pid=%ld tid=%ld cpu_begin=%" PRIu64 " cpu_end=%" PRIu64 " device=%u\n",
           (long)getpid(), syscall(SYS_gettid), process_begin, process_end, option("HS_BW14_DEVICE", 0, 0, 3));
    return fclose(flow_log) || rc;
}
