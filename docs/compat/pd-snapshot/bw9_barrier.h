// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>

typedef struct {
    uint32_t owner, seq, finished, reserved;
    uint64_t spins;
    char pad[104];
} bw9_slot;
_Static_assert(sizeof(bw9_slot) == 128, "one slot per issuer");
static bw9_slot *bw9_slots;
static unsigned bw9_rank, bw9_size, bw9_rounds, bw9_arrived;
static uint64_t bw9_spins;

static inline void bw9_stop(const char *reason)
{
    fprintf(stderr, "SPARSE_FAILURE stage=bw9_%s rank=%u epoch=%u\n", reason, bw9_rank, bw9_arrived);
    _exit(3);
}

static inline unsigned bw9_number(const char *name)
{
    const char *v = getenv(name);
    char *end;
    if (!v || *v < '0' || *v > '9') bw9_stop("config");
    unsigned long n = strtoul(v, &end, 10);
    if (*end || n > 16) bw9_stop("config");
    return (unsigned)n;
}

static inline void bw9_arrive(unsigned seq)
{
    __atomic_store_n(&bw9_slots[bw9_rank].seq, seq, __ATOMIC_RELEASE);
    struct timespec start = {0};
    for (unsigned i = 0; i < bw9_size; ++i) {
        unsigned spins = 0;
        while (__atomic_load_n(&bw9_slots[i].seq, __ATOMIC_ACQUIRE) < seq) {
            if (!(++spins & 4095u)) {
                struct timespec now;
                if (clock_gettime(CLOCK_MONOTONIC, &now)) bw9_stop("clock");
                if (!start.tv_sec) start = now;
                if (now.tv_sec - start.tv_sec > 30) bw9_stop("timeout");
            }
#if defined(__aarch64__)
            __asm__ volatile("yield" ::: "memory");
#elif defined(__x86_64__)
            __asm__ volatile("pause" ::: "memory");
#endif
        }
        bw9_spins += spins;
    }
}

static inline void bw9_enter(unsigned stream, unsigned steps)
{
    const char *path = getenv("HS_BW9_FILE");
    if (!path) return;
    bw9_size = bw9_number("HS_BW9_COUNT");
    bw9_rank = bw9_number("HS_BW9_RANK");
    bw9_rounds = stream ? 1u : steps;
    if (bw9_slots || bw9_rank >= bw9_size || bw9_size < 2 || !steps) bw9_stop("config");
    int fd = open(path, O_RDWR | O_NOFOLLOW | O_CLOEXEC);
    struct stat st;
    if (fd < 0 || fstat(fd, &st) || !S_ISREG(st.st_mode) || st.st_uid != geteuid() ||
        (st.st_mode & 077) || st.st_size != (off_t)(bw9_size * sizeof(bw9_slot))) bw9_stop("file");
    bw9_slots = mmap(NULL, st.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (bw9_slots == MAP_FAILED) bw9_stop("map");
    if (__atomic_exchange_n(&bw9_slots[bw9_rank].owner, (uint32_t)getpid(), __ATOMIC_ACQ_REL))
        bw9_stop("duplicate");
    bw9_arrive(1);
}

static inline void bw9_wait(unsigned step)
{
    if (!bw9_slots) return;
    if (step != bw9_arrived || step >= bw9_rounds) bw9_stop("order");
    bw9_arrive(step + 2u);
    ++bw9_arrived;
}

static inline void bw9_leave(void)
{
    if (!bw9_slots) return;
    if (bw9_arrived != bw9_rounds) bw9_stop("missing");
    bw9_slots[bw9_rank].spins = bw9_spins;
    __atomic_store_n(&bw9_slots[bw9_rank].finished, 1u, __ATOMIC_RELEASE);
    printf("SPARSE_ALIGN rank=%u count=%u rounds=%u spins=%llu\n", bw9_rank, bw9_size, bw9_rounds,
           (unsigned long long)bw9_spins);
    munmap(bw9_slots, bw9_size * sizeof(bw9_slot));
    bw9_slots = NULL;
    bw9_arrived = 0;
    bw9_spins = 0;
}
