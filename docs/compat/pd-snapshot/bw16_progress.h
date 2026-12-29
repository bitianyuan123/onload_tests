// SPDX-License-Identifier: Apache-2.0
#pragma once
enum { BW16_MARKS = 128 };

struct bw16_mark {
    uint64_t ns, cpu, polls, empty;
    unsigned issued, done, submits;
};

static void bw16_mark(lane *l, const sample *x, unsigned issued, unsigned done, unsigned count)
{
    if (l->nmarks > BW16_MARKS) fail("progress_overflow", 0, done);
    struct bw16_mark *m = &l->marks[l->nmarks++];
    m->ns = tick(CLOCK_MONOTONIC);
    m->cpu = tick(CLOCK_THREAD_CPUTIME_ID);
    m->polls = x->polls;
    m->empty = x->empty;
    m->issued = issued;
    m->done = done;
    m->submits = x->submissions;
    uint64_t next = (uint64_t)done * BW16_MARKS / count + 1;
    l->next_mark = (unsigned)((next * count + BW16_MARKS - 1) / BW16_MARKS);
}

static void bw16_report(const shape *s, const lane *lanes)
{
    printf("\"milestones\":[");
    for (unsigned i = 0; i < s->jettys; ++i) {
        const lane *l = &lanes[i];
        printf("%s[", i ? "," : "");
        for (unsigned j = 0; j < l->nmarks; ++j) {
            const struct bw16_mark *m = &l->marks[j];
            printf("%s[%" PRIu64 ",%" PRIu64 ",%u,%u,%u,%" PRIu64 ",%" PRIu64 "]",
                   j ? "," : "", m->ns, m->cpu - l->marks[0].cpu, m->issued, m->done, m->submits,
                   m->polls, m->empty);
        }
        putchar(']');
    }
    printf("],");
}
