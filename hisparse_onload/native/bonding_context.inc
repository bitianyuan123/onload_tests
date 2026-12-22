/* The UMDK provider owns the opaque suffix. Both peers must use the same provider ABI. */
_Static_assert(_Generic(&urma_get_rjetty,
    urma_status_t (*)(urma_jetty_t *, urma_rjetty_t **, uint32_t *): 1, default: 0), "urma_get_rjetty ABI");
_Static_assert(_Generic(&urma_put_rjetty, void (*)(urma_rjetty_t *): 1, default: 0), "urma_put_rjetty ABI");
_Static_assert(_Generic(&urma_get_seg_ctx,
    urma_status_t (*)(urma_target_seg_t *, urma_seg_t **, uint32_t *): 1, default: 0), "urma_get_seg_ctx ABI");
_Static_assert(_Generic(&urma_put_seg_ctx, void (*)(urma_seg_t *): 1, default: 0), "urma_put_seg_ctx ABI");
_Static_assert(sizeof(hso_urma_host_segment) == 48, "READ authorization header size");
_Static_assert(sizeof(urma_rjetty_t) <= UINT16_MAX && sizeof(urma_seg_t) <= UINT16_MAX, "context ABI");

uint32_t hso_lab_bonding_abi(void)
{
    return ((uint32_t)sizeof(urma_rjetty_t) << 16) | (uint32_t)sizeof(urma_seg_t);
}

int hso_lab_open_bonding(const char *device, uint32_t eid_index, uint32_t depth, uint32_t max_sge,
                         uint32_t priority, void **handle, uint8_t *local_info)
{
    return open_endpoint(device, eid_index, depth, max_sge, priority, true, handle, local_info);
}

static int check_extension(const void *desc, uint32_t size, size_t header)
{
    uint32_t len;
    if (!desc || size <= header + sizeof(len))
        return -EPROTO;
    memcpy(&len, (const uint8_t *)desc + header, sizeof(len));
    return len == size - header - sizeof(len) ? 0 : -EMSGSIZE;
}

static int check_jetty(const urma_rjetty_t *r, uint32_t size)
{
    int rc = check_extension(r, size, sizeof(*r));
    if (rc)
        return rc;
    if (!r->flag.bs.has_user_info || r->flag.bs.has_drv_ext ||
        r->trans_mode != URMA_TM_RM || r->type != URMA_JETTY)
        return -EPROTO;
    return 0;
}

int hso_lab_export_jetty(void *handle, void *out, uint32_t capacity, uint32_t *size)
{
    endpoint *e = handle;
    if (!e || !e->bonding || e->closing || !e->lane.send || !out || !size)
        return -EINVAL;
    urma_rjetty_t *desc = NULL;
    *size = 0;
    if (urma_get_rjetty(e->lane.send, &desc, size) != URMA_SUCCESS)
        return -EIO;
    int rc = *size > capacity ? -E2BIG : check_jetty(desc, *size);
    if (!rc && !same_jetty(&desc->jetty_id, &e->lane.send->jetty_id))
        rc = -EXDEV;
    if (!rc)
        memcpy(out, desc, *size);
    urma_put_rjetty(desc);
    return rc;
}

int hso_lab_import_jetty(void *handle, const uint8_t *hello, urma_rjetty_t *peer, uint32_t size)
{
    int rc = check_jetty(peer, size);
    if (rc)
        return rc;
    peer->tp_type = URMA_CTP;
    return connect_peer(handle, hello, peer, true);
}

static int read_identity(const urma_seg_t *s, const hso_urma_host_segment *grant)
{
    if (!grant->token || !grant->va || !grant->length || grant->va > UINT64_MAX - grant->length ||
        grant->attr != segment_attr(HSO_LAB_READ).value)
        return -EACCES;
    urma_seg_attr_t attr = s->attr;
    attr.bs.has_user_info = 0;
    if (attr.value != grant->attr || s->ubva.va != grant->va || s->len != grant->length ||
        s->token_id != grant->token_id || s->ubva.uasid != grant->uasid ||
        memcmp(s->ubva.eid.raw, grant->eid, URMA_EID_SIZE))
        return -EPROTO;
    return 0;
}

static int check_segment(const urma_seg_t *s, uint32_t size, const hso_urma_host_segment *grant)
{
    int rc = check_extension(s, size, sizeof(*s));
    if (rc)
        return rc;
    return s->attr.bs.has_user_info ? read_identity(s, grant) : -EPROTO;
}

int hso_lab_export_read(urma_target_seg_t *local, const hso_urma_host_segment *grant,
                        void *out, uint32_t capacity, uint32_t *size)
{
    if (!local || !grant || !out || !size)
        return -EINVAL;
    int rc = read_identity(&local->seg, grant);
    if (rc)
        return rc;
    urma_seg_t *desc = NULL;
    *size = 0;
    if (urma_get_seg_ctx(local, &desc, size) != URMA_SUCCESS)
        return -EIO;
    rc = *size > capacity ? -E2BIG : check_segment(desc, *size, grant);
    if (!rc)
        memcpy(out, desc, *size);
    urma_put_seg_ctx(desc);
    return rc;
}

int hso_lab_import_read(void *handle, const hso_urma_host_segment *grant, urma_seg_t *desc,
                        uint32_t size, urma_target_seg_t **result)
{
    endpoint *e = handle;
    if (!result)
        return -EINVAL;
    *result = NULL;
    if (!grant || !hso_lab_lane(e) || !e->bonding)
        return -EINVAL;
    int rc = check_segment(desc, size, grant);
    if (rc)
        return rc;
    const urma_jetty_id_t *id = &e->lane.peer->id;
    if (id->uasid != grant->uasid || memcmp(id->eid.raw, grant->eid, URMA_EID_SIZE))
        return -EXDEV;
    registration *reg = malloc(sizeof(*reg));
    if (!reg)
        return -ENOMEM;
    urma_token_t token = {.token = grant->token};
    urma_import_seg_flag_t flags = {.bs = {.access = URMA_ACCESS_READ, .mapping = URMA_SEG_NOMAP}};
    errno = 0;
    *result = urma_import_seg(e->ctx, desc, &token, 0, flags);
    rc = retain(reg, e, *result, true);
    if (rc)
        return rc;
    if ((*result)->urma_ctx != e->ctx)
        return -EXDEV;
    return read_identity(&(*result)->seg, grant);
}
