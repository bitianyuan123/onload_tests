// SPDX-License-Identifier: Apache-2.0
#ifndef BW17_SOURCE_H
#define BW17_SOURCE_H

static void check_pages(const shape *s, unsigned explicit_slots)
{
    unsigned n = s->unique_rows, count = s->page_count, kib = s->page_kib;
    if (!(kib || count || n || s->page_order)) return;
    if ((kib != 4 && kib != 64) || !count || count > n || n > s->rows || (n & (n-1)) ||
        s->rows % n || n > count*kib || count*kib > explicit_slots || s->stride != 1024 ||
        !s->replay || !s->reuse || s->write || !s->seed || s->pattern || !s->scatter ||
        s->source_order || s->source_offset || s->plan_banks != 1 || s->group != 1 || s->split ||
        s->gap || s->pack_rows || s->bytes > 1024) fail("page_shape", 0, count);
}

static unsigned page_slot(const shape *s, unsigned rank)
{
    unsigned page = permute_slot(rank % s->page_count, s->slots / s->page_kib, s->seed ^ 0x9e3779b9u);
    return page * s->page_kib + rank / s->page_count;
}

static int by_slot(const void *a, const void *b)
{
    unsigned x = *(const unsigned *)a, y = *(const unsigned *)b;
    return (x > y) - (x < y);
}

// One traversal per unique set, repeated evenly. No sorting or address work inside timed replay.
static void page_positions(const shape *s, unsigned *pos)
{
    unsigned n = s->unique_rows;
    if (!s->page_order) {
        for (unsigned i = 0; i < n; ++i) pos[i] = page_slot(s, permute_slot(i, n, s->seed));
    } else {
        unsigned index = 0;
        for (unsigned p = 0; p < s->page_count; ++p)
            for (unsigned i = p; i < n; i += s->page_count) pos[index++] = page_slot(s, i);
        if (s->page_order == 2) qsort(pos, n, sizeof(*pos), by_slot);
    }
    for (unsigned i = n; i < s->rows; i += n) memcpy(pos+i, pos, n*sizeof(*pos));
}

static void report_page_plan(const shape *s, unsigned *pos)
{
    if (!s->page_kib) return;
    page_positions(s, pos);
    unsigned runs = 1;
    uint64_t sequence = 0;
    for (unsigned i = 0; i < s->unique_rows; ++i) {
        sequence = (sequence ^ pos[i]) * UINT64_C(1099511628211);
        if (i && pos[i]/s->page_kib != pos[i-1]/s->page_kib) ++runs;
    }
    const char *names[] = {"random","bucket","sorted"};
    printf(",\"page_plan\":{\"page_kib\":%u,\"page_count\":%u,\"unique_rows\":%u,"
           "\"page_order\":\"%s\",\"sequence\":\"%016" PRIx64 "\",\"page_runs\":%u}",
           s->page_kib, s->page_count, s->unique_rows, names[s->page_order], sequence, runs);
}
#endif
