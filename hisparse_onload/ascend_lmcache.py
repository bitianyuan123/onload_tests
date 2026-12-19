"""Exchange complete pages with materialized LMCache NPU single-plane kernel groups."""

from contextlib import contextmanager


@contextmanager
def _layer(source, memory_obj, *, group_index, layer_ids, prefixes, spec, dcp_size=1, get_tokens_per_block=None):
    if get_tokens_per_block is None:
        from lmcache.integration.vllm.kv_cache_groups import get_tokens_per_block

    if type(group_index) is not int or group_index < 0 or dcp_size != 1:
        raise ValueError("expected one local LMCache kernel group without DCP")
    if (
        get_tokens_per_block(spec, dcp_size) != source.schema.page_tokens
        or (getattr(spec, "compress_ratio", None) or 1) != source.schema.compression
    ):
        raise ValueError("LMCache logical block size or compression mismatch")
    layers = tuple(layer_ids)
    if (
        len(set(layers)) != len(layers)
        or source.schema.layer not in layers
        or any(type(i) is not int or i < 0 for i in layers)
    ):
        raise ValueError("invalid LMCache layer mapping")
    if isinstance(prefixes, (str, bytes)):
        raise TypeError("expected a prefix per completed page")
    prefixes = tuple(prefixes)
    if not prefixes:
        raise ValueError("empty LMCache layer")
    for prefix in prefixes:
        source.schema.page_key(prefix)
    memory_obj.ref_count_up()
    try:
        group = memory_obj.get_tensor(group_index)
        if (
            group is None
            or group.ndim != 3
            or group.shape[0] != len(layers)
            or group.shape[1] != len(prefixes) * source.page_rows
        ):
            raise ValueError("expected a complete [layers, slots, width] CPU group")
        rows = group[layers.index(source.schema.layer)]
        source.validate_host(rows)
        yield prefixes, rows
    finally:
        memory_obj.ref_count_down()


def publish_lmcache_group(source, memory_obj, **geometry):
    """Call with a materialized, read-locked CPU group, before LMCache finish_read."""
    with _layer(source, memory_obj, **geometry) as (prefixes, rows):
        return [
            source.publish(prefix, page, valid_rows=source.page_rows)
            for prefix, page in zip(prefixes, rows.split(source.page_rows), strict=True)
        ]


def restore_lmcache_group(source, memory_obj, **geometry):
    """Populate one layer of a reserved write. The caller must abort the whole group on failure."""
    with _layer(source, memory_obj, **geometry) as (prefixes, rows):
        source.restore(prefixes, rows)
