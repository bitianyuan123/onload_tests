// SPDX-License-Identifier: Apache-2.0
#ifndef BW11_SOURCE_H
#define BW11_SOURCE_H

static void check_banks(const shape *s, unsigned explicit_slots)
{
    if (s->repeat_bank && s->plan_banks < 2) fail("repeat_bank", 0, 0);
    if (s->plan_banks == 1 && !s->source_offset) return;
    if (!s->replay || s->write || !explicit_slots || !s->seed || s->pattern || !s->scatter ||
        s->source_order || s->split || s->gap || s->wqe_replay || s->group != 1 || s->pack_rows)
        fail("bank_shape", 0, s->plan_banks);
    if (s->plan_banks > 1 && (s->plan_banks > s->steps || s->rows * s->burst * s->plan_banks > s->slots))
        fail("bank_window", 0, s->plan_banks);
}

static uint64_t *prepare_banks(const shape *s, const plan *p)
{
    const unsigned n = s->burst * s->rows;
    uint64_t *addr = malloc(sizeof(*addr) * n * s->plan_banks);
    if (!addr) fail("bank_allocate", 0, s->plan_banks);
    // After SQ routing the WR order may differ from the logical destination order.
    for (unsigned b = 0; b < s->plan_banks; ++b) {
        const unsigned phase = s->repeat_bank ? 0 : b * n;
        for (unsigned i = 0; i < n; ++i) {
            unsigned logical = (unsigned)(p->wr[i].rw.src.sge - p->src);
            if (logical >= n) fail("bank_mapping", b, i);
            unsigned pos = permute_slot(phase + logical, s->slots, s->seed);
            addr[b * n + i] = p->from + (uint64_t)pos * s->stride;
        }
    }
    return addr;
}

static void bank_expected(const shape *s, const plan *p, unsigned bank)
{
    for (unsigned b = 0; b < s->burst; ++b) {
        positions(s, (s->repeat_bank ? 0 : bank * s->burst) + b, p->pos);
        for (unsigned i = 0; i < s->rows; ++i)
            fill_slot(p->expected + (b * (size_t)s->rows + i) * s->bytes, s->bytes, p->pos[i]);
    }
}

typedef struct {
    size_t count, next;
} source_pages;

static void add_span(source_pages *pages, size_t page, uintptr_t start, uintptr_t end)
{
    size_t first = start / page, next = (end - 1) / page + 1;
    if (first < pages->next) first = pages->next;
    if (next > first) pages->count += next - first;
    pages->next = next;
}

// Seeded permutation is bijective modulo the power-of-two slot count. Count touched ranges once.
static void report_footprint(const shape *s, uintptr_t base, size_t os_page, size_t kernel_page)
{
    const unsigned rows = s->rows * s->burst;
    unsigned total = rows * (s->repeat_bank ? 1 : s->plan_banks);
    if (total > s->slots) total = s->slots;
    if (s->page_kib) total = s->unique_rows;
    unsigned char *seen = calloc(s->slots, 1);
    if (!seen) fail("footprint_bitmap", 0, 0);
    for (unsigned i = 0; i < total; ++i) {
        unsigned pos = s->page_kib ? page_slot(s, i) : permute_slot(i, s->slots, s->seed);
        if (seen[pos]) fail("footprint_duplicate", 0, i);
        seen[pos] = 1;
    }
    source_pages os = {0}, kernel = {0}, lines = {0};
    unsigned aligned = 0, crossed = 0;
    uintptr_t start = UINTPTR_MAX, end = 0;
    for (unsigned i = 0; i < s->slots; ++i) {
        if (!seen[i]) continue;
        uintptr_t addr = base + s->source_offset + (size_t)i * s->stride;
        end = addr + s->bytes;
        if (addr < start) start = addr;
        aligned += !(addr % 64);
        crossed += addr / 65536 != (end - 1) / 65536;
        add_span(&os, os_page, addr, end);
        add_span(&kernel, kernel_page, addr, end);
        add_span(&lines, 64, addr, end);
    }
    free(seen);
    printf(",\"footprint\":{\"plan_rows\":%u,\"unique_rows\":%u,\"unique_bytes\":%zu,\"span_bytes\":%zu,"
           "\"os_pages\":%zu,\"kernel_pages\":%zu,\"aligned64_rows\":%u,\"cross64k_rows\":%u,\"line64_count\":%zu}",
           rows * s->plan_banks, total, (size_t)total * s->bytes, (size_t)(end - start),
           os.count, kernel.count, aligned, crossed, lines.count);
}

#endif
