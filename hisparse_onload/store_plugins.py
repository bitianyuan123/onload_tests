"""Optional, explicitly installed stores. No imports from a configuration path."""

from dataclasses import dataclass
from types import MappingProxyType
from typing import Mapping

from .providers import _installed_factory


@dataclass(frozen=True, slots=True)
class StoreRequest:
    namespace: str
    window_bytes: int
    durable: bool
    route: str
    host_only: bool
    require_prefix_candidate: bool
    profile: bool
    options: Mapping
    version: int = 1


def open_plugin(config, *, require_prefix_candidate, host_only, profile):
    allowed = {"backend", "store_plugin", "namespace", "window_bytes", "durable", "profile",
               "rh2d_mode", "store_options"}
    if set(config) - allowed:
        raise ValueError("supply plugin-specific settings under store_options")
    name, ns = config["store_plugin"], config["namespace"]
    capacity, durable = config["window_bytes"], config.get("durable", False)
    opts = config.get("store_options", {})
    route = "staged" if host_only else config.get("rh2d_mode", "staged")
    if (not isinstance(ns, str) or not ns.strip() or type(capacity) is not int or capacity < 1
            or not isinstance(opts, dict) or route not in ("staged", "required")
            or any(type(v) is not bool for v in (durable, host_only, require_prefix_candidate, profile))):
        raise ValueError("invalid plugin store request")
    request = StoreRequest(ns, capacity, durable, route, host_only, require_prefix_candidate,
                           profile, MappingProxyType(dict(opts)))
    factory = _installed_factory("hisparse_onload.stores.v1", name)
    store = factory(request)
    try:
        methods = ["resolve_snapshot", "put", "publish_manifest", "acquire_read", "acquire_reads", "close"]
        if require_prefix_candidate:
            methods.extend(("prefix_candidate", "resolve", "put_batch"))
        if route == "required":
            methods.append("acquire_device_read")
        for method in methods:
            if not callable(getattr(store, method, None)):
                raise TypeError(f"store plugin missing {method}")
        if (getattr(store, "rh2d_mode", None) != route or getattr(store, "durable", None) is not durable
                or type(getattr(store, "window_bytes", None)) is not int or store.window_bytes != capacity):
            raise ValueError("store plugin did not honor requested route, durability or window")
        return store
    except BaseException:
        close = getattr(store, "close", None)
        if callable(close):
            close()
        raise
