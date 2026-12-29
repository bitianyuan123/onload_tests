// SPDX-License-Identifier: Apache-2.0
#ifndef BW11_BANKS_H
#define BW11_BANKS_H

static unsigned validation_rounds(const shape *s)
{
    return s->plan_banks > 1 ? s->plan_banks : 0;
}

static unsigned source_bank(const shape *s, unsigned step)
{
    if (step < WARM) return 0;
    const unsigned first_check = WARM + s->steps + 1;
    if (step >= first_check) return step - first_check;
    return (step - WARM) % s->plan_banks;
}

// The chain's destination slots and SGEs are already safe to reuse when its generation advances.
static inline void stamp_chain(const lane *l, urma_jfs_wr_t *wr, unsigned n, uint64_t token)
{
    if (!l->bank_addr) {
        for (unsigned i = 0; i < n; ++i) wr[i].user_ctx = token + i;
        return;
    }
    const shape *s = l->s;
    const unsigned bank = source_bank(s, (unsigned)(token >> 32) / MAX_SQ - 1);
    const uint64_t *addr = l->bank_addr + bank * s->burst * s->rows + (wr - l->wrs);
    for (unsigned i = 0; i < n; ++i) {
        wr[i].user_ctx = token + i;
        wr[i].rw.src.sge->addr = addr[i];
    }
}

#endif
