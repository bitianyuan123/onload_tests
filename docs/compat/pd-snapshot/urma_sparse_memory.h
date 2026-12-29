// SPDX-License-Identifier: Apache-2.0
// Report the first timed plan in units of host VM pages. Never log buffer addresses.
#include <sys/syscall.h>
#include <sys/mman.h>

void *sparse_huge_alloc(uint64_t length)
{
    unsigned mib = option("HS_HUGE_MIB", 0, 0, 1024);
    if ((mib != 2 && mib != 32 && mib != 512 && mib != 1024) || !length || length % ((uint64_t)mib << 20))
        fail("huge_length", 0, mib);
#if defined(MAP_HUGETLB) && defined(MAP_HUGE_SHIFT)
    unsigned shift = 20 + __builtin_ctz(mib);
    void *p = mmap(NULL, length, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS |
                   MAP_HUGETLB | (shift << MAP_HUGE_SHIFT), -1, 0);
    if (p == MAP_FAILED) fail("huge_mmap", mib, errno);
    return p;
#else
    fail("huge_unsupported", 0, mib);
    return NULL;
#endif
}

int sparse_huge_free(void *addr, uint64_t length)
{
    return munmap(addr, length);
}

size_t sparse_buffer_alignment(size_t alignment)
{
    if (!getenv("HS_THP_POLICY")) return alignment;
    FILE *fp = fopen("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size", "r");
    size_t pmd = 0;
    if (!fp || fscanf(fp, "%zu", &pmd) != 1 || pmd < alignment || (pmd & (pmd - 1)))
        fail("thp_alignment", 0, 0);
    fclose(fp);
    return pmd;
}
#include <linux/mempolicy.h>

static struct {
    int cpu, target;
    size_t page, pages, stride;
    uint64_t prepare_ns;
} placement;

void sparse_place_buffer(void *base, uint64_t length)
{
    if (!getenv("HS_PLACE_CPU")) {
        if (getenv("HS_NUMA_NODE")) fail("HS_PLACE_CPU", 0, 0);
        return;
    }
    uint64_t start = tick(CLOCK_MONOTONIC);
    long page = sysconf(_SC_PAGESIZE);
    if (placement.page || page <= 0 || !length || length > (16ULL << 30) || (uintptr_t)base % page)
        fail("placement_range", 0, 0);
    placement.cpu = (int)option("HS_PLACE_CPU", 0, 0, CPU_SETSIZE - 1);
    placement.target = getenv("HS_NUMA_NODE") ? (int)option("HS_NUMA_NODE", 0, 0, 1023) : -1;
    const unsigned thp = option("HS_THP_POLICY", 0, 0, 2);
    if (thp && (option("HS_HUGE_MIB", 0, 0, 1024) || length % page ||
                madvise(base, length, thp == 2 ? MADV_HUGEPAGE : MADV_NOHUGEPAGE)))
        fail("thp_advice", 0, errno);
    placement.page = page;
    placement.pages = (length + page - 1) / page;
    cpu_set_t previous, first;
    if (sched_getaffinity(0, sizeof(previous), &previous) || !CPU_ISSET(placement.cpu, &previous))
        fail("placement_cpu", 0, placement.cpu);
    CPU_ZERO(&first);
    CPU_SET(placement.cpu, &first);
    if (sched_setaffinity(0, sizeof(first), &first) || sched_getcpu() != placement.cpu)
        fail("placement_pin", 0, placement.cpu);
    if (placement.target >= 0) {
        enum { BITS = sizeof(unsigned long) * CHAR_BIT };
        unsigned long nodes[1024 / BITS] = {0};
        nodes[placement.target / BITS] = 1UL << (placement.target % BITS);
        if (length % page) fail("bind_alignment", 0, page);
        if (syscall(SYS_mbind, base, length, MPOL_BIND, nodes, sizeof(nodes) * CHAR_BIT + 1, 0))
            fail("mbind", 0, errno);
    }
    const size_t huge = (size_t)option("HS_HUGE_MIB", 0, 0, 1024) << 20;
    placement.stride = huge ? huge : placement.page;
    if ((uintptr_t)base % placement.stride || length % placement.stride) fail("page_extent", 0, 0);
    for (size_t i = 0; i < length; i += placement.stride) ((volatile unsigned char *)base)[i] = 0;
    if (sched_setaffinity(0, sizeof(previous), &previous)) fail("placement_restore", 0, errno);
    placement.prepare_ns = tick(CLOCK_MONOTONIC) - start;
}

// Query only. Never migrate or rebind memory once it has been registered.
static int observed_node(uintptr_t base, int *error)
{
    int node = -1;
    size_t probes = placement.pages * placement.page / placement.stride;
    for (size_t off = 0; off < probes;) {
        void *addresses[512];
        int status[512];
        unsigned n = probes - off > 512 ? 512 : (unsigned)(probes - off);
        for (unsigned i = 0; i < n; ++i) addresses[i] = (void *)(base + (off + i) * placement.stride);
        long rc = syscall(SYS_move_pages, 0, (unsigned long)n, addresses, NULL, status, 0);
        if (rc) {
            *error = rc < 0 ? errno : EIO;
            return -1;
        }
        for (unsigned i = 0; i < n; ++i) {
            if (status[i] < 0) {
                *error = -status[i];
                return -1;
            }
            if (node == -1) node = status[i];
            if (node != status[i]) node = -2;
        }
        off += n;
    }
    return node;
}

static void report_placement(uintptr_t base)
{
    if (!placement.page) return;
    int error = 0, node = observed_node(base, &error);
    printf(",\"numa_stride\":%zu,\"numa_samples\":%zu", placement.stride,
           placement.pages * placement.page / placement.stride);
    if (placement.target >= 0 && node != placement.target)
        fail("numa_residency", 0, error ? error : node);
    printf(",\"placement\":{\"mode\":\"%s\",\"cpu\":%d,\"target_node\":%d,\"observed_node\":%d,"
           "\"page_bytes\":%zu,\"pages\":%zu,\"prepare_ns\":%" PRIu64 ",\"query_errno\":%d,\"cpus\":[",
           placement.target < 0 ? "first-touch" : "bind", placement.cpu, placement.target, node,
           placement.page, placement.pages, placement.prepare_ns, error);
    const char *cpus = getenv("HS_CPUS");
    if (cpus) {
        if (!*cpus || strspn(cpus, "0123456789,") != strlen(cpus)) fail("HS_CPUS", 0, 0);
        fputs(cpus, stdout);
    } else {
        printf("%d", placement.cpu);
    }
    fputs("]}", stdout);
}

typedef struct {
    unsigned kernel_kib, mmu_kib, hugetlb;
    uint64_t anon_huge_kib, vma_kib, huge_kib;
    int has_anon_huge;
} page_info;

static page_info inspect_mapping(uintptr_t base, size_t length)
{
    page_info info = {0};
    FILE *fp = fopen("/proc/self/smaps", "r");
    if (!fp) fail("smaps_open", 0, errno);
    char line[512];
    int found = 0;
    while (fgets(line, sizeof(line), fp)) {
        uintptr_t start, end;
        if (sscanf(line, "%" SCNxPTR "-%" SCNxPTR, &start, &end) == 2) {
            if (found) break;
            found = start <= base && base < end && end - base >= length;
            if (found) info.vma_kib = (end-start)/1024;
        } else if (found) {
            if (sscanf(line, "KernelPageSize: %u", &info.kernel_kib) == 1 ||
                sscanf(line, "MMUPageSize: %u", &info.mmu_kib) == 1) continue;
            if (sscanf(line, "AnonHugePages: %" SCNu64, &info.anon_huge_kib) == 1)
                info.has_anon_huge = 1;
            uint64_t kib;
            if (sscanf(line, "Private_Hugetlb: %" SCNu64, &kib) == 1 ||
                sscanf(line, "Shared_Hugetlb: %" SCNu64, &kib) == 1)
                info.huge_kib += kib;
            if (!strncmp(line, "VmFlags:", 8)) {
                info.hugetlb = !!strstr(line, " ht ") || !!strstr(line, " ht\n");
                break;
            }
        }
    }
    fclose(fp);
    if (!found || !info.kernel_kib || !info.mmu_kib) fail("smaps_range", 0, 0);
    return info;
}

static const char *thp_coverage(const page_info *info, uint64_t bytes)
{
    if (info->hugetlb) return "hugetlb";
    if (!info->has_anon_huge) return "unknown";
    if (!info->anon_huge_kib) return "none";
    if (info->anon_huge_kib == info->vma_kib) return "full";
    return info->vma_kib * 1024 == bytes ? "partial" : "unknown";
}

static void report_memory(const shape *s, perftest_context_t *ctx, int source, unsigned huge, unsigned dispatch)
{
    size_t span = (size_t)s->wire_rows * s->bytes + 2 * GUARD;
    size_t region = source ? (size_t)s->slots * s->stride + s->source_offset : s->burst * span;
    uintptr_t base = (uintptr_t)ctx->local_buf[0];
    page_info info = inspect_mapping(base, ctx->buf_len);
    if (huge && (!info.hugetlb || info.kernel_kib != huge * 1024)) fail("hugetlb", 0, info.kernel_kib);
    if (huge && (base % ((uint64_t)huge << 20) || info.huge_kib < ctx->buf_len / 1024))
        fail("huge_coverage", 0, huge);
    size_t page = (size_t)info.kernel_kib * 1024, shift = base % page;
    unsigned *pos = malloc(sizeof(*pos) * s->rows);
    unsigned char *bitmap = calloc((region + shift) / page + 1, 1);
    if (!pos || !bitmap) fail("footprint", 0, 0);
    size_t count = 0, crossings = 0;
    for (unsigned b = 0; b < s->burst; ++b) {
        if (source) positions(s, b, pos);
        for (unsigned i = 0; i < (source ? s->rows : 1); ++i) {
            size_t offset = source ? (size_t)pos[i] * s->stride + s->source_offset : b * span + GUARD;
            size_t bytes = source ? s->bytes : span - 2 * GUARD;
            if (source && s->gap && i+1 < s->rows && pos[i+1] == pos[i]+2 && pos[i]/64 == pos[i+1]/64) {
                bytes *= 3;
                ++i;
            }
            if (offset + bytes > region) fail("footprint_range", 0, b);
            size_t first = (shift + offset) / page, last = (shift + offset + bytes - 1) / page;
            crossings += last - first;
            for (size_t k = first; k <= last; ++k) {
                count += !bitmap[k];
                bitmap[k] = 1;
            }
        }
    }
    printf("SPARSE_MEMORY {\"role\":\"%s\",\"dispatch\":%u,\"slots\":%u,\"stride\":%u,"
           "\"seed\":%u,\"region_bytes\":%zu,\"buffer_bytes\":%" PRIu64 ",\"kernel_kib\":%u,\"mmu_kib\":%u,"
           "\"hugetlb\":%u,\"vma_anon_huge_kib\":%" PRIu64 ",\"plan_pages\":%zu,\"page_crossings\":%zu",
           source ? "source" : "destination", dispatch, s->slots, s->stride, s->seed, region, (uint64_t)ctx->buf_len,
           info.kernel_kib, info.mmu_kib, info.hugetlb, info.anon_huge_kib, count, crossings);
    printf(",\"hugetlb_kib\":%" PRIu64 ",\"aligned_1g\":%u,\"aligned_512m\":%u",
           info.huge_kib, (unsigned)!(base % (1UL << 30)), (unsigned)!(base % (1UL << 29)));
    printf(",\"thp_policy\":%u", option("HS_THP_POLICY", 0, 0, 2));
    printf(",\"vma_kib\":%" PRIu64 ",\"has_anon_huge\":%d,\"thp_coverage\":\"%s\"",
           info.vma_kib, info.has_anon_huge, thp_coverage(&info, ctx->buf_len));
    const char *orders[] = {"input", "sorted", "mapped"};
    printf(",\"source_order\":\"%s\"", orders[s->source_order]);
    long os_page = sysconf(_SC_PAGESIZE);
    if (os_page <= 0) fail("os_page", 0, errno);
    printf(",\"os_page_bytes\":%ld,\"plan_banks\":%u,\"repeat_bank\":%u,\"source_offset\":%u",
           os_page, s->plan_banks, s->repeat_bank, s->source_offset);
    if (source && s->replay && s->seed && !s->write)
        report_footprint(s, base, (size_t)os_page, page);
    report_page_plan(s, pos);
    report_placement(base);
    puts("}");
    free(bitmap);
    free(pos);
}
