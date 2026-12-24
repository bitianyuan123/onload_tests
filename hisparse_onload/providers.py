from importlib.metadata import entry_points


class MissingProviderEntry(RuntimeError):
    """No installed distribution declares the selected provider entry."""


def _installed_factory(group, name):
    if not isinstance(name, str) or not name:
        raise ValueError(f"expected an installed entry point name in {group}")
    matches = list(entry_points(group=group, name=name))
    if not matches:
        raise MissingProviderEntry(f"Expected one installed {group} entry named {name!r}, found 0")
    if len(matches) != 1:
        raise RuntimeError(f"Expected one installed {group} entry named {name!r}, found {len(matches)}")
    return matches[0].load()


def resolve_device_read_provider(name, reader, owner):
    """Bind an installed device-read transport to this authenticated SDK session."""
    factory = _installed_factory("hisparse_onload.device_reads", name)
    provider = factory(reader=reader, owner=owner)
    if not callable(getattr(provider, "acquire_verified_device_read", None)):
        raise TypeError(f"RH2D provider {name!r} must implement acquire_verified_device_read")
    return provider


def registered_binding_entries(transport_options):
    """Return the two installed site entries needed by the registered transport."""
    if not isinstance(transport_options, dict):
        raise ValueError("registered requires transport_options with owner_endpoint and destination_exporter")
    roles = {"owner_endpoint": "hisparse_onload.owner_endpoints",
             "destination_exporter": "hisparse_onload.destination_exporters"}
    unknown = transport_options.keys() - roles.keys()
    if unknown:
        raise ValueError(f"unknown registered transport_options: {sorted(unknown)}")
    entries = []
    for role, group in roles.items():
        name = transport_options.get(role)
        if not isinstance(name, str) or not name or name != name.strip():
            raise ValueError(f"registered transport_options.{role} must name an installed entry in {group}")
        entries.append((group, name))
    return tuple(entries)


def open_registered_transport(*, reader, owner, rails, transport_options=None):
    """Open the installed authenticated owner connection and local allocation exporter."""
    from .multirail import _optional_method
    from .registered_transport import RegisteredRailTransport

    factories = []
    for group, name in registered_binding_entries(transport_options):
        factory = _installed_factory(group, name)
        if not callable(factory):
            raise TypeError(f"installed {group} entry {name!r} must be a factory")
        factories.append(factory)
    open_endpoint, open_exporter = factories
    session = dict(reader=reader, owner=owner, rails=rails)
    endpoint = open_endpoint(**session)
    try:
        if not all(callable(getattr(endpoint, method, None)) for method in ("limits", "acquire_verified_source")):
            raise TypeError("owner_endpoint must provide limits and acquire_verified_source")
        export = open_exporter(**session, owner_endpoint=endpoint)
        if not callable(export):
            raise TypeError("destination_exporter must return a callable allocation exporter")
        return RegisteredRailTransport(endpoint, export)
    except BaseException as startup_error:
        if endpoint is not reader and endpoint is not owner:
            try:
                close = _optional_method(endpoint, "close")
                if close is not None:
                    close()
            except Exception as close_error:
                raise startup_error from close_error
        raise


def multirail_settings(settings):
    """Separate connection and scheduling options without loading site code."""
    if not isinstance(settings, dict):
        raise ValueError("multirail requires a rh2d_multirail configuration object")
    options = dict(settings)
    transport_name = options.pop("transport", None)
    if not isinstance(transport_name, str) or not transport_name:
        raise ValueError("transport must name an installed rail transport")
    rails = options.pop("rails", None)
    if not isinstance(rails, list) or not rails or not all(isinstance(r, str) and r for r in rails):
        raise ValueError("rails must list at least one named connection")
    if len(set(rails)) != len(rails):
        raise ValueError("each rails entry must identify a distinct connection")
    transport_settings = {}
    if "transport_options" in options:
        per_transport = options.pop("transport_options")
        if not isinstance(per_transport, dict):
            raise ValueError("transport_options must be an object of settings for the selected transport")
        transport_settings["transport_options"] = dict(per_transport)
    defaults = dict(stripe_threshold_bytes=65536, max_wr_bytes=262144, max_src_sge=8,
                    queue_depth=8, completion_timeout_s=30.0, require_queue_depth=False, batch_control=True,
                    time_control_calls=False, owner_fill=False, grouped_post=False, device_gather_limit=0)
    if "gather_plan_cache_spans" in options:
        spans = options["gather_plan_cache_spans"]
        if type(spans) is not int or not 0 <= spans <= 65536 or (spans and not options.get("device_gather_limit")):
            raise ValueError("gather_plan_cache_spans requires a bounded batch gather")
        defaults["gather_plan_cache_spans"] = 0
    if "owner_aggregation" in options:
        defaults["owner_aggregation"] = None
    if "batch_routing" in options:
        routing = options["batch_routing"]
        if routing not in ("legacy", "contiguous") or (routing == "contiguous" and (
                not options.get("device_gather_limit") or not isinstance(options.get("owner_aggregation"), dict))):
            raise ValueError("unsupported batch_routing or missing owner_aggregation")
        defaults["batch_routing"] = "legacy"
    if options.keys() - defaults.keys():
        raise ValueError(f"unknown rh2d_multirail settings: {sorted(options.keys() - defaults.keys())}")
    limit = options.get("device_gather_limit", 0)
    if type(limit) is not int or not 0 <= limit <= 64:
        raise ValueError("device_gather_limit must be an integer in [0,64]")
    return transport_name, tuple(rails), transport_settings, defaults | options


def open_multirail_provider(settings, reader, owner, *, profile, integrity_mode=None, integrity_sample_bps=None,
                            read_policy=None):
    from .multirail import MultiRailProvider

    transport_name, rails, transport_settings, provider_options = multirail_settings(settings)
    factory = _installed_factory("hisparse_onload.rail_transports", transport_name)
    transport = factory(reader=reader, owner=owner, rails=rails, **transport_settings)
    return MultiRailProvider(transport, rails, profile=profile, integrity_mode=integrity_mode,
                             integrity_sample_bps=integrity_sample_bps, read_policy=read_policy, **provider_options)


def open_pull_transport(config, reader, owner, *, mode, profile, namespace):
    from .pull_transport import PullTransport

    options = config.get("options", {})
    if not isinstance(options, dict):
        raise ValueError("read_transport.options must be an object")
    if config.get("provider") == "datasystem":
        from .ds_direct import open_direct

        if config.get("foreground", "read") != "read":
            raise ValueError("DataSystem client READ requires foreground=read")
        return open_direct(reader, mode=mode, options=dict(options))
    factory = _installed_factory("hisparse_onload.pull_transports", config.get("provider"))
    tx = factory(reader=reader, owner=owner, mode=mode, profile=profile, namespace=namespace,
                 options=dict(options))
    if not isinstance(tx, PullTransport):
        raise TypeError("pull provider must return a PullTransport")
    return tx
