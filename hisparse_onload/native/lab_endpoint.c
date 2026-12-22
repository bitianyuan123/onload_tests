#include "lab_endpoint.h"

#include <arpa/inet.h>
#include <errno.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    urma_context_t *ctx;
    urma_jfce_t *events;
    urma_jfr_t *recv;
    hso_urma_lane lane;
    size_t segments;
    bool closing, bonding;
} endpoint;

typedef struct registration {
    struct registration *next;
    endpoint *owner;
    urma_target_seg_t *segment;
    bool imported;
} registration;

static pthread_mutex_t guard = PTHREAD_MUTEX_INITIALIZER;
static unsigned users;
static bool own_driver;
static registration *live[257];
static const uint8_t version[8] = {'H', 'S', 'O', 'R', 'M', 1, 0, 0};

static int start_driver(void)
{
    int rc = 0;
    pthread_mutex_lock(&guard);
    if (!users) {
        urma_init_attr_t cfg = {0};
        urma_status_t status = urma_init(&cfg);
        /* Older liburma does not take another reference on EEXIST. */
        own_driver = status == URMA_SUCCESS;
        if (!own_driver && status != URMA_EEXIST)
            rc = -ENODEV;
    }
    if (!rc)
        ++users;
    pthread_mutex_unlock(&guard);
    return rc;
}

static int create_queue(endpoint *e, const char *name, uint32_t index, uint32_t depth, uint32_t sge,
                        uint32_t priority)
{
    urma_device_t *dev = urma_get_device_by_name((char *)name);
    urma_device_attr_t attr = {0};
    if (!dev || dev->type != URMA_TRANSPORT_UB || urma_query_device(dev, &attr) != URMA_SUCCESS)
        return -ENODEV;
    const urma_device_cap_t *cap = &attr.dev_cap;
    if (depth > cap->max_jfc_depth || depth > cap->max_jfs_depth || depth > cap->max_jfr_depth ||
        sge > cap->max_jfs_sge || !cap->max_jfr_sge)
        return -E2BIG;
    uint64_t read_limit = cap->max_read_size ? cap->max_read_size : cap->max_msg_size;
    uint64_t write_limit = cap->max_write_size ? cap->max_write_size : cap->max_msg_size;
    uint64_t limit = read_limit < write_limit ? read_limit : write_limit;
    if (!limit)
        return -ENOTSUP;
    e->lane.max_write_bytes = limit > UINT32_MAX ? UINT32_MAX : (uint32_t)limit;
    e->lane.max_src_sge = sge;
    e->ctx = urma_create_context(dev, index);
    if (!e->ctx || e->ctx->eid_index != index)
        return -EADDRNOTAVAIL;
    e->events = urma_create_jfce(e->ctx);
    if (!e->events)
        return -EIO;
    urma_jfc_cfg_t cq = {.depth = depth, .flag.bs.lock_free = 1, .jfce = e->events};
    e->lane.cq = urma_create_jfc(e->ctx, &cq);
    if (!e->lane.cq)
        return -EIO;
    urma_jfr_cfg_t recv = {.depth = depth, .trans_mode = URMA_TM_RM, .max_sge = 1,
                            .min_rnr_timer = URMA_TYPICAL_MIN_RNR_TIMER, .jfc = e->lane.cq};
    e->recv = urma_create_jfr(e->ctx, &recv);
    if (!e->recv)
        return -EIO;
    urma_jetty_cfg_t cfg = {
        .flag.bs.share_jfr = 1, .shared.jfr = e->recv,
        .jfs_cfg = {.depth = depth, .trans_mode = URMA_TM_RM, .max_sge = (uint8_t)sge,
                    .priority = priority, .flag.bs.lock_free = 1,
                    .err_timeout = URMA_TYPICAL_ERR_TIMEOUT, .rnr_retry = URMA_TYPICAL_RNR_RETRY,
                    .jfc = e->lane.cq},
    };
    e->lane.send = urma_create_jetty(e->ctx, &cfg);
    if (!e->lane.send)
        return -EIO;
    const urma_jetty_id_t *id = &e->lane.send->jetty_id;
    if (id->uasid != e->ctx->uasid || memcmp(id->eid.raw, e->ctx->eid.raw, URMA_EID_SIZE))
        return -EXDEV;
    return 0;
}

static int open_endpoint(const char *device, uint32_t eid_index, uint32_t depth, uint32_t max_sge,
                         uint32_t priority, bool bonding, void **handle, uint8_t *local_info)
{
    if (!handle || !local_info)
        return -EINVAL;
    *handle = NULL;
    memset(local_info, 0, HSO_LAB_HELLO_BYTES);
    if (!device || !*device || strlen(device) >= URMA_MAX_DEV_NAME || !depth || !max_sge ||
        max_sge > 13 || priority > URMA_MAX_PRIORITY)
        return -EINVAL;
    endpoint *e = calloc(1, sizeof(*e));
    if (!e)
        return -ENOMEM;
    int rc = start_driver();
    if (rc) {
        free(e);
        return rc;
    }
    e->bonding = bonding;
    rc = create_queue(e, device, eid_index, depth, max_sge, priority);
    if (rc) {
        if (hso_lab_close(e))
            *handle = e;
        return rc;
    }
    const urma_jetty_id_t *id = &e->lane.send->jetty_id;
    const uint32_t fields[] = {htonl(id->uasid), htonl(id->id), htonl(e->lane.max_write_bytes)};
    memcpy(local_info, version, sizeof(version));
    memcpy(local_info + 8, id->eid.raw, URMA_EID_SIZE);
    memcpy(local_info + 24, fields, sizeof(fields));
    *handle = e;
    return 0;
}

int hso_lab_open(const char *device, uint32_t eid_index, uint32_t depth, uint32_t max_sge,
                 void **handle, uint8_t *local_info)
{
    return open_endpoint(device, eid_index, depth, max_sge, URMA_MAX_PRIORITY, false, handle, local_info);
}

int hso_lab_connect(void *handle, const uint8_t *peer_info)
{
    return hso_lab_connect_tp(handle, peer_info, 0);
}

static bool same_jetty(const urma_jetty_id_t *a, const urma_jetty_id_t *b)
{
    return a->uasid == b->uasid && a->id == b->id && !memcmp(a->eid.raw, b->eid.raw, URMA_EID_SIZE);
}

static int connect_peer(endpoint *e, const uint8_t *hello, urma_rjetty_t *peer, bool bonding)
{
    if (!e || !hello || e->closing || e->lane.peer || e->bonding != bonding)
        return -EINVAL;
    if (memcmp(hello, version, sizeof(version)))
        return -EPROTO;
    uint32_t fields[3];
    memcpy(fields, hello + 24, sizeof(fields));
    urma_jetty_id_t expected = {.uasid = ntohl(fields[0]), .id = ntohl(fields[1])};
    memcpy(expected.eid.raw, hello + 8, URMA_EID_SIZE);
    uint32_t limit = ntohl(fields[2]);
    if (!limit || (bonding && !same_jetty(&expected, &peer->jetty_id)))
        return -EPROTO;
    if (!memcmp(expected.eid.raw, e->ctx->eid.raw, URMA_EID_SIZE))
        return -ELOOP;
    if (!bonding)
        peer->jetty_id = expected;
    e->lane.peer = urma_import_jetty(e->ctx, peer, &(urma_token_t){0});
    if (!e->lane.peer)
        return -ENOTCONN;
    if (e->lane.peer->urma_ctx != e->ctx || !same_jetty(&expected, &e->lane.peer->id)) {
        e->closing = true;
        return -EXDEV;
    }
    if (limit < e->lane.max_write_bytes)
        e->lane.max_write_bytes = limit;
    return 0;
}

int hso_lab_connect_tp(void *handle, const uint8_t *peer_info, uint32_t use_ctp)
{
    if (use_ctp > 1)
        return -EINVAL;
    urma_rjetty_t peer = {.trans_mode = URMA_TM_RM, .type = URMA_JETTY,
                           .tp_type = use_ctp ? URMA_CTP : URMA_RTP};
    return connect_peer(handle, peer_info, &peer, false);
}

const hso_urma_lane *hso_lab_lane(void *handle)
{
    endpoint *e = handle;
    return e && !e->closing && e->lane.peer ? &e->lane : NULL;
}

static registration **bucket(urma_target_seg_t *seg)
{
    return &live[((uintptr_t)seg >> 4) % (sizeof(live) / sizeof(live[0]))];
}

static int retain(registration *r, endpoint *e, urma_target_seg_t *seg, bool imported)
{
    if (!seg) {
        int error = errno;
        free(r);
        return error > 0 ? -error : -EIO;
    }
    pthread_mutex_lock(&guard);
    registration **head = bucket(seg);
    *r = (registration){*head, e, seg, imported};
    *head = r;
    ++e->segments;
    pthread_mutex_unlock(&guard);
    return 0;
}

static urma_seg_attr_t segment_attr(uint32_t kind)
{
    urma_seg_attr_t attr = {0};
    attr.bs.token_policy = kind == HSO_LAB_LOCAL ? URMA_TOKEN_NONE : URMA_TOKEN_PLAIN_TEXT;
    attr.bs.access = kind == HSO_LAB_LOCAL ? URMA_ACCESS_LOCAL_ONLY :
                     kind == HSO_LAB_READ ? URMA_ACCESS_READ : URMA_ACCESS_READ | URMA_ACCESS_WRITE;
    return attr;
}

int hso_lab_register(void *handle, uint64_t address, uint64_t size, uint32_t token, uint32_t kind,
                     hso_urma_host_segment *wire, urma_target_seg_t **seg)
{
    endpoint *e = handle;
    if (!seg || !wire)
        return -EINVAL;
    *seg = NULL;
    memset(wire, 0, sizeof(*wire));
    if (!e || e->closing || !address || !size || size > UINT64_MAX - address ||
        kind > HSO_LAB_WRITE || (kind && !token) || (e->bonding && kind == HSO_LAB_WRITE))
        return -EINVAL;
    registration *r = malloc(sizeof(*r));
    if (!r)
        return -ENOMEM;
    urma_seg_attr_t attr = segment_attr(kind);
    urma_seg_cfg_t cfg = {.va = address, .len = size, .token_value.token = kind ? token : 0};
    cfg.flag.bs.access = attr.bs.access;
    cfg.flag.bs.token_policy = attr.bs.token_policy;
    errno = 0;
    *seg = urma_register_seg(e->ctx, &cfg);
    int rc = retain(r, e, *seg, false);
    if (rc)
        return rc;
    const urma_seg_t *s = &(*seg)->seg;
    if ((*seg)->urma_ctx != e->ctx || s->ubva.va != address || s->len != size ||
        s->attr.value != attr.value || s->ubva.uasid != e->ctx->uasid ||
        memcmp(s->ubva.eid.raw, e->ctx->eid.raw, URMA_EID_SIZE))
        return -EPROTO;
    if (kind) {
        memcpy(wire->eid, s->ubva.eid.raw, URMA_EID_SIZE);
        wire->uasid = s->ubva.uasid;
        wire->token_id = s->token_id;
        wire->va = address;
        wire->length = size;
        wire->attr = attr.value;
        wire->token = token;
    }
    return 0;
}

int hso_lab_import(void *handle, const hso_urma_host_segment *wire, uint32_t kind, urma_target_seg_t **seg)
{
    endpoint *e = handle;
    if (!seg)
        return -EINVAL;
    *seg = NULL;
    if (!hso_lab_lane(e) || e->bonding || !wire || !wire->token || !wire->va || !wire->length ||
        wire->length > UINT64_MAX - wire->va || (kind != HSO_LAB_READ && kind != HSO_LAB_WRITE))
        return -EINVAL;
    const urma_jetty_id_t *id = &e->lane.peer->id;
    if (wire->uasid != id->uasid || memcmp(wire->eid, id->eid.raw, URMA_EID_SIZE))
        return -EXDEV;
    if (wire->attr != segment_attr(kind).value)
        return -EACCES;
    registration *r = malloc(sizeof(*r));
    if (!r)
        return -ENOMEM;
    urma_seg_t remote = {.ubva = {.eid = id->eid, .uasid = id->uasid, .va = wire->va},
                         .len = wire->length, .token_id = wire->token_id, .attr.value = wire->attr};
    urma_token_t token = {.token = wire->token};
    urma_import_seg_flag_t flags = {.bs = {.access = kind == HSO_LAB_READ ? URMA_ACCESS_READ : URMA_ACCESS_WRITE,
                                           .mapping = URMA_SEG_NOMAP}};
    errno = 0;
    *seg = urma_import_seg(e->ctx, &remote, &token, 0, flags);
    int rc = retain(r, e, *seg, true);
    if (rc)
        return rc;
    const urma_seg_t *s = &(*seg)->seg;
    if ((*seg)->urma_ctx != e->ctx || s->ubva.va != wire->va || s->len != wire->length ||
        s->token_id != wire->token_id || s->attr.value != wire->attr || s->ubva.uasid != wire->uasid ||
        memcmp(s->ubva.eid.raw, wire->eid, URMA_EID_SIZE))
        return -EPROTO;
    return 0;
}

int hso_lab_release_segment(urma_target_seg_t *seg, int imported)
{
    if (!seg || (imported != 0 && imported != 1))
        return -EINVAL;
    pthread_mutex_lock(&guard);
    registration **link = bucket(seg);
    while (*link && (*link)->segment != seg)
        link = &(*link)->next;
    registration *r = *link;
    int rc = -EINVAL;
    if (r && r->imported == imported) {
        errno = 0;
        urma_status_t status = imported ? urma_unimport_seg(seg) : urma_unregister_seg(seg);
        rc = status == URMA_SUCCESS ? 0 : -(errno > 0 ? errno : EIO);
        if (!rc) {
            *link = r->next;
            --r->owner->segments;
            free(r);
        }
    }
    pthread_mutex_unlock(&guard);
    return rc;
}

int hso_lab_close(void *handle)
{
    endpoint *e = handle;
    if (!e || e->segments)
        return e ? -EBUSY : -EINVAL;
    e->closing = true;
#define DROP(member, fn) do {                           \
    if (e->member && fn(e->member) != URMA_SUCCESS)     \
        return -EIO;                                    \
    e->member = NULL;                                   \
} while (0)
    DROP(lane.peer, urma_unimport_jetty);
    DROP(lane.send, urma_delete_jetty);
    DROP(recv, urma_delete_jfr);
    DROP(lane.cq, urma_delete_jfc);
    DROP(events, urma_delete_jfce);
    DROP(ctx, urma_delete_context);
#undef DROP
    pthread_mutex_lock(&guard);
    int rc = 0;
    if (users == 1 && own_driver && urma_uninit() != URMA_SUCCESS)
        rc = -EIO;
    else
        --users;
    pthread_mutex_unlock(&guard);
    if (!rc)
        free(e);
    return rc;
}

#ifdef HISPARSE_WITH_LAB_BONDING
#include "bonding_context.inc"
#endif
