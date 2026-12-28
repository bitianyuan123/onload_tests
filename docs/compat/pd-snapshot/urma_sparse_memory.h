// SPDX-License-Identifier: Apache-2.0
// Report the first timed plan in units of host VM pages. Never log buffer addresses.
typedef struct {
    unsigned kernel_kib, mmu_kib, hugetlb;
    uint64_t anon_huge_kib;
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
        } else if (found) {
            if (sscanf(line, "KernelPageSize: %u", &info.kernel_kib) == 1 ||
                sscanf(line, "MMUPageSize: %u", &info.mmu_kib) == 1 ||
                sscanf(line, "AnonHugePages: %" SCNu64, &info.anon_huge_kib) == 1) continue;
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

static void report_memory(const shape *s, perftest_context_t *ctx, int source, unsigned huge, unsigned dispatch)
{
    size_t span = (size_t)s->wire_rows * s->bytes + 2 * GUARD;
    size_t region = source ? (size_t)s->slots * s->stride : s->burst * span;
    uintptr_t base = (uintptr_t)ctx->local_buf[0];
    page_info info = inspect_mapping(base, region);
    if (huge && (!info.hugetlb || info.kernel_kib != huge * 1024)) fail("hugetlb", 0, info.kernel_kib);
    size_t page = (size_t)info.kernel_kib * 1024, shift = base % page;
    unsigned *pos = malloc(sizeof(*pos) * s->rows);
    unsigned char *bitmap = calloc((region + shift) / page + 1, 1);
    if (!pos || !bitmap) fail("footprint", 0, 0);
    size_t count = 0, crossings = 0;
    for (unsigned b = 0; b < s->burst; ++b) {
        if (source) positions(s, b, pos);
        for (unsigned i = 0; i < (source ? s->rows : 1); ++i) {
            size_t offset = source ? (size_t)pos[i] * s->stride : b * span + GUARD;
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
           "\"hugetlb\":%u,\"vma_anon_huge_kib\":%" PRIu64 ",\"plan_pages\":%zu,\"page_crossings\":%zu}\n",
           source ? "source" : "destination", dispatch, s->slots, s->stride, s->seed, region, (uint64_t)ctx->buf_len,
           info.kernel_kib, info.mmu_kib, info.hugetlb, info.anon_huge_kib, count, crossings);
    free(bitmap);
    free(pos);
}
