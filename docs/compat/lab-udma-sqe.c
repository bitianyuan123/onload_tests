/* Offline encoder test only. No device, MMIO, registered memory or real transport. */
#include <assert.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "udma_u_jfs.h"

#ifdef NDEBUG
#error "This probe requires assertions."
#endif

bool udma_log_drop(enum udma_vlog_level level) { (void)level; return true; }
void udma_log(const char *func, int line, enum udma_vlog_level level, const char *format, ...)
{
    (void)func; (void)line; (void)level; (void)format;
}
#ifdef UDMA_RATELIMIT_INTERVAL
bool udma_ratelimit(struct udma_ratelimit_state *r, const char *f, int l)
{
    (void)r; (void)f; (void)l;
    return false;
}

#endif
enum { BLOCKS = 32, BYTES = BLOCKS * UDMA_JFS_WQEBB };
struct image {
    _Alignas(64) unsigned char bytes[BYTES];
    uint32_t blocks;
};

static struct image encode(urma_jfs_wr_t *first, urma_jfs_wr_t *expected_bad)
{
    struct udma_u_context ctx = {0};
    struct image result = {0};
    uint32_t db[UDMA_DOORBELL_OFFSET / 4 + 1] = {0};
    uintptr_t ids[BLOCKS] = {0};
    struct udma_u_jetty_queue sq = {
        .qbuf = result.bytes, .qbuf_curr = result.bytes, .qbuf_end = result.bytes + BYTES,
        .qbuf_size = BYTES, .max_sge_num = 13, .baseblk_cnt = BLOCKS, .baseblk_shift = 6,
        .baseblk_mask = BLOCKS - 1, .wrid = ids, .trans_mode = URMA_TM_RM,
        .lock_free = true, .db = {.addr = db},
    };
#ifdef PROBE_TP_TYPE
    sq.bind_tp_type.value = 1u << first->tjetty->tp_type;
#endif
    urma_jfs_wr_t *bad = NULL;
    urma_status_t rc = udma_u_post_sq_wr(&ctx, &sq, first, &bad);
    assert(bad == expected_bad && (rc == URMA_SUCCESS) == !expected_bad);
    assert(db[UDMA_DOORBELL_OFFSET / 4] == sq.pi);
    result.blocks = sq.pi;
    return result;
}

static uint64_t remote(struct image *img, int block)
{
    struct udma_jfs_sqe_ctl h;
    memcpy(&h, img->bytes + block * UDMA_JFS_WQEBB, sizeof(h));
    return (uint64_t)h.rmt_addr_h_or_token_value << 32 | h.rmt_addr_l_or_token_id;
}

static bool equal(const struct image *a, const struct image *b)
{
    return a->blocks == b->blocks && !memcmp(a->bytes, b->bytes, BYTES);
}

int main(void)
{
    struct udma_u_segment l = {.tid = 1}, r = {.tid = 2};
    struct udma_u_target_jetty peer = {0};
#ifdef PROBE_TP_TYPE
    peer.urma_tjetty.tp_type = URMA_RTP;
#endif
    urma_sge_t src[] = {{.addr = 0x100000, .len = 96, .tseg = &r.urma_tseg},
                        {.addr = 0x150000, .len = 32, .tseg = &r.urma_tseg}};
    urma_sge_t dst[7] = {0};
    for (unsigned i = 0; i < 7; i++)
        dst[i] = (urma_sge_t){.addr = 0x300000 + i * 4096, .len = i ? 32 : 64, .tseg = &l.urma_tseg};
    urma_jfs_wr_t wr = {.tjetty = &peer.urma_tjetty, .opcode = URMA_OPC_READ, .user_ctx = 1,
                        .rw = {.src = {.sge = src, .num_sge = 1}, .dst = {.sge = dst, .num_sge = 2}}};
    wr.flag.bs.complete_enable = 1;
    struct image a = encode(&wr, NULL);
    struct udma_jfs_sqe_ctl h;
    struct udma_wqe_sge areas[2];
    memcpy(&h, a.bytes, sizeof(h));
    memcpy(areas, a.bytes + sizeof(h), sizeof(areas));
    assert(h.sge_num == 2 && remote(&a, 0) == src[0].addr);
    for (int i = 0; i < 2; i++)
        assert(areas[i].va == dst[i].addr && areas[i].length == dst[i].len);
    printf("READ 1->2  remote=%#" PRIx64 "  local=%#lx/%u,%#lx/%u  blocks=%u\n",
           remote(&a, 0), (unsigned long)areas[0].va, areas[0].length,
           (unsigned long)areas[1].va, areas[1].length, a.blocks);

    /* Intentionally out of contract, strictly confined to the RAM queue. */
    src[0].len = 64;
    wr.rw.src.num_sge = 2;
    struct image b = encode(&wr, NULL);
    src[1].addr += 0x8000;
    struct image c = encode(&wr, NULL);
    dst[1].addr += 0x4000;
    struct image d = encode(&wr, NULL);
    assert(equal(&a, &b) && equal(&b, &c) && !equal(&c, &d));
    printf("READ 2->2  invalid input: same as 1->2, src[1] ignored, dst[1] encoded\n");

    dst[1].addr = 0x301000;
    wr.rw.src.num_sge = wr.rw.dst.num_sge = 1;
    urma_jfs_wr_t second = wr;
    second.user_ctx = 2;
    second.rw.src.sge++;
    second.rw.dst.sge++;
    wr.next = &second;
    struct image chain = encode(&wr, NULL);
    assert(chain.blocks == 2 && remote(&chain, 0) == src[0].addr && remote(&chain, 1) == src[1].addr);
    printf("READ chain remote=%#" PRIx64 ",%#" PRIx64 "  blocks=%u\n",
           remote(&chain, 0), remote(&chain, 1), chain.blocks);
    src[1].len = 64 + 6 * 32;
    second.rw.dst.sge = dst;
    second.rw.dst.num_sge = 7;
    struct image prefix = encode(&wr, &second);
    assert(prefix.blocks == 1 && remote(&prefix, 0) == src[0].addr);
    wr.next = NULL;
    wr.rw.dst.num_sge = 6;
    src[0].len = 224;
    assert(encode(&wr, NULL).blocks > 0);
    printf("READ dst[6] accepted, dst[7] rejected, prior WR retained\n");

    wr.opcode = URMA_OPC_WRITE;
    wr.rw.src = (urma_sg_t){.sge = dst, .num_sge = 2};
    src[0].len = 96;
    wr.rw.dst = (urma_sg_t){.sge = src, .num_sge = 1};
    struct image w = encode(&wr, NULL);
    dst[1].addr += 0x4000;
    struct image x = encode(&wr, NULL);
    assert(!equal(&w, &x) && remote(&w, 0) == src[0].addr);
    printf("WRITE 2->1 local src[1] encoded\n");
    return 0;
}
