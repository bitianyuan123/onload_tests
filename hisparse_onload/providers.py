from importlib.metadata import entry_points


def _installed_factory(group, name):
    if not isinstance(name, str) or not name:
        raise ValueError(f"expected an installed entry point name in {group}")
    matches = list(entry_points(group=group, name=name))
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


def open_multirail_provider(settings, reader, owner, *, profile):
    from .multirail import MultiRailProvider

    if not isinstance(settings, dict):
        raise ValueError("multirail requires a rh2d_multirail configuration object")
    options = dict(settings)
    transport_name = options.pop("transport", None)
    rails = options.pop("rails", None)
    if not isinstance(rails, list) or not rails or not all(isinstance(r, str) and r for r in rails):
        raise ValueError("rails must list at least one named connection")
    if len(set(rails)) != len(rails):
        raise ValueError("each rails entry must identify a distinct connection")
    defaults = dict(stripe_threshold_bytes=65536, max_wr_bytes=262144, max_src_sge=8,
                    queue_depth=8, completion_timeout_s=30.0, require_queue_depth=False, batch_control=True)
    if options.keys() - defaults.keys():
        raise ValueError(f"unknown rh2d_multirail settings: {sorted(options.keys() - defaults.keys())}")
    factory = _installed_factory("hisparse_onload.rail_transports", transport_name)
    transport = factory(reader=reader, owner=owner, rails=tuple(rails))
    return MultiRailProvider(transport, tuple(rails), profile=profile, **(defaults | options))
