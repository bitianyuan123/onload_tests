from importlib.metadata import entry_points


def resolve_device_read_provider(name, reader, owner):
    """Bind an installed device-read transport to this authenticated SDK session."""
    if not isinstance(name, str) or not name:
        raise ValueError("rh2d_provider must name an installed device-read provider")
    matches = list(entry_points(group="hisparse_onload.device_reads", name=name))
    if len(matches) != 1:
        raise RuntimeError(f"Expected one installed RH2D provider named {name!r}, found {len(matches)}")
    provider = matches[0].load()(reader=reader, owner=owner)
    if not callable(getattr(provider, "acquire_verified_device_read", None)):
        raise TypeError(f"RH2D provider {name!r} must implement acquire_verified_device_read")
    return provider
