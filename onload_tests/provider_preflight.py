"""Inspect prerequisites on the GPU reader without connecting to a worker or loading site plugins."""

import argparse
import json
import platform
from importlib import import_module, metadata
from pathlib import Path


EXIT = {"PREFLIGHT_OK": 0, "BLOCKED": 77, "FAILED": 1}


def _check(checks, name, status, detail=None, **evidence):
    checks.append({"check": name, "status": status, **({"detail": detail} if detail else {}), **evidence})


def _module(checks, name):
    try:
        return import_module(name)
    except ModuleNotFoundError:
        _check(checks, name, "BLOCKED", "module_or_dependency_missing")
    except Exception:
        _check(checks, name, "FAILED", "module_import_failed")
    return None


def _api(checks, name, target, methods):
    missing = [method for method in methods if not callable(getattr(target, method, None))]
    if missing:
        _check(checks, name, "BLOCKED", "sdk_or_package_lacks_api", missing=missing)
    else:
        _check(checks, name, "OK")


def _entry(checks, group, name):
    matches = list(metadata.entry_points(group=group, name=name))
    if len(matches) == 1:
        _check(checks, group, "OK", "entry_point_metadata", version=matches[0].dist.version)
    elif matches:
        _check(checks, group, "FAILED", "ambiguous_entry_point", count=len(matches))
    else:
        _check(checks, group, "BLOCKED", "entry_point_missing")


def _provider(checks, config, kv):
    name = config.get("rh2d_provider")
    if name is None:
        if kv and callable(getattr(getattr(kv, "KVClient", None), "acquire_verified_device_read", None)):
            _check(checks, "native_device_reader", "OK", "class_api")
        else:
            _check(checks, "native_device_reader", "BLOCKED", "native_capability_unconfirmed_without_session")
        return
    if name != "multirail":
        _entry(checks, "hisparse_onload.device_reads", name)
        return

    providers = _module(checks, "hisparse_onload.providers")
    if providers is None:
        return
    if not callable(getattr(providers, "multirail_settings", None)):
        _check(checks, "rail_settings_api", "BLOCKED", "upgrade_shared_package")
        return
    transport, rails, settings, _ = providers.multirail_settings(config.get("rh2d_multirail"))
    _check(checks, "rail_selection", "OK", count=len(rails))
    _entry(checks, "hisparse_onload.rail_transports", transport)
    if transport == "registered":
        entries = getattr(providers, "registered_binding_entries", None)
        if not callable(entries):
            _check(checks, "registered_transport_contract", "BLOCKED", "upgrade_shared_package")
            return
        for group, entry_name in entries(settings.get("transport_options")):
            _entry(checks, group, entry_name)


def _runtime(checks, config, mode):
    for dist in ("hisparse-onload", "openyuanrong-datasystem"):
        try:
            version = metadata.version(dist)
        except metadata.PackageNotFoundError:
            version = None  # Also support source checkouts.
        _check(checks, dist, "INFO", version=version)

    bridge = _module(checks, "hisparse_onload.bridge")
    if bridge:
        _api(checks, "bridge_api", bridge, ("open_store", "PageTransfer"))
    sdk = _module(checks, "yr.datasystem.hisparse")
    if sdk:
        methods = ["private_request", "acquire_read"]
        if mode == "required":
            methods.append("acquire_device_read")
            if config.get("rh2d_provider") == "multirail":
                methods.append("device_read_stats")
                settings = config.get("rh2d_multirail")
                if isinstance(settings, dict) and settings.get("device_gather_limit"):
                    methods.append("gather_device_batch")
        _api(checks, "hisparse_store_api", getattr(sdk, "HiSparseStore", None), methods)
    kv = _module(checks, "yr.datasystem.kv_client")
    if kv:
        _api(checks, "kv_client_api", kv, ("KVClient",))
    torch = _module(checks, "torch")
    if torch:
        try:
            available = torch.cuda.is_available()
        except Exception:
            _check(checks, "cuda_runtime", "FAILED", "cuda_availability_query_failed")
        else:
            _check(checks, "cuda_runtime", "OK" if available else "BLOCKED", "cuda_available" if available
                   else "cuda_unavailable", torch=str(torch.__version__), cuda_build=torch.version.cuda)
    if mode == "required":
        try:
            _provider(checks, config, kv)
        except (ValueError, TypeError):
            _check(checks, "provider_config", "FAILED", "invalid_transport_or_binding_selectors")


def inspect(config_path, mode):
    checks = []
    try:
        config = json.loads(Path(config_path).read_text(encoding="utf-8"))
        if not isinstance(config, dict):
            raise ValueError
        provider = config.get("rh2d_provider")
        if (not isinstance(config.get("local"), dict) or not isinstance(config.get("owner"), dict)
                or type(config.get("window_bytes")) is not int or config["window_bytes"] <= 0
                or not isinstance(config.get("namespace"), str) or not config["namespace"]
                or ("client_options_file" in config and "client_options" in config)
                or (provider is not None and (not isinstance(provider, str) or not provider))
                or ("rh2d_multirail" in config and provider != "multirail")):
            raise ValueError
    except FileNotFoundError:
        _check(checks, "a_config", "BLOCKED", "config_file_missing")
    except (OSError, UnicodeError, ValueError):
        _check(checks, "a_config", "FAILED", "invalid_or_unreadable_two_worker_config")
    else:
        _check(checks, "a_config", "OK", "parsed_reader_and_owner_sections")
        try:
            _runtime(checks, config, mode)
        except Exception:
            _check(checks, "runtime_inspection", "FAILED", "installed_metadata_or_runtime_check_failed")
    statuses = {c["status"] for c in checks}
    status = "FAILED" if "FAILED" in statuses else "BLOCKED" if "BLOCKED" in statuses else "PREFLIGHT_OK"
    return {"status": status, "mode": mode, "python": platform.python_version(), "checks": checks,
            "evidence_level": "local_runtime_and_installation", "live_transfer_verified": False}


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", required=True, help="A reader configuration with local and owner sections")
    p.add_argument("--mode", required=True, choices=("staged", "required"), help="override mode for this inspection")
    args = p.parse_args(argv)
    report = inspect(args.config, args.mode)
    print(json.dumps(report, sort_keys=True))
    return EXIT[report["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
