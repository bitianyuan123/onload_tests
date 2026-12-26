"""Identify a field replay's actual software and private configuration without publishing either."""

import hashlib
from importlib.util import find_spec
import hmac
import json
import os
from pathlib import Path
import platform
import re
import sys

from .residency_counters import TUNING
from . import fusion_policy, step_policy


ROUTE_FIELDS = ("rh2d_mode", "rh2d_provider", "rh2d_multirail", "read_transport", "row_cache")
SOFTWARE_FIELDS = ("worker_a_sha256", "worker_b_sha256", "driver_version", "cuda_runtime_version",
                   "ub_version", "provider_build", "bindings_build")
DEPLOYMENT_FIELDS = ("worker_a_common_flags_sha256", "worker_b_common_flags_sha256",
                     "topology_id", "placement_id", "observer_profile_id")
_DIGEST = re.compile(r"[a-fA-F0-9]{64}\Z")
_SHARED_REPLAY_VARIABLES = ("HISPARSE_REPLAY_GC_POLICY", "HISPARSE_READ_TIMING", "HISPARSE_REPLAY_GC_TRACE",
                            "HISPARSE_REPLAY_BATCH_INDEX", "HISPARSE_REPLAY_HBM_UPLOAD_BYTES",
                            "HISPARSE_REPLAY_OBSERVE_EVERY", "HISPARSE_REPLAY_FENCE_LAYERS",
                            "DATASYSTEM_CLIENT_URMA_EVENT_MODE")
_TUNING_VARIABLES = (
    "HISPARSE_WORKER_READ", "HISPARSE_WORKER_PREPARE",
    "DATASYSTEM_IMMUTABLE_GROUP_MODE", "DATASYSTEM_IMMUTABLE_BATCH_WORKERS",
    "HISPARSE_PD_EXTENT_PAGES", "HISPARSE_PD_PUBLIC_PAGES", "HISPARSE_PD_GRANT_KEYS",
    "HISPARSE_PD_LAYER_KEYS", "HISPARSE_PD_PIPELINE", "HISPARSE_PD_JOIN_READS",
    "HISPARSE_PD_BATCH_SCOPES", "HISPARSE_PD_SCOPE_KEYS", "HISPARSE_PD_PUBLIC_BATCH",
    "HISPARSE_PD_INDEX_BATCH", "HISPARSE_PD_OFFER_WORKERS", "HISPARSE_PD_REUSE_COMMIT",
    "DATASYSTEM_ASYNC_RELEASE_BATCH", *_SHARED_REPLAY_VARIABLES, *TUNING, *step_policy.OPTIONS, *fusion_policy.OPTIONS, "HISPARSE_READ_ISSUER", "HISPARSE_READ_PLANNER", "HISPARSE_ROW_ENGINE", "HISPARSE_REPLAY_GPU_POOL", "HISPARSE_PREPARE_BAR1", "HISPARSE_PULL_JOIN", "HISPARSE_PULL_JOIN_REQUESTS",
    "HISPARSE_LIVE_MANIFEST_BYTES", "HISPARSE_SCOPED_READS", "HISPARSE_PRIVATE_TAIL_BYTES",
    "HISPARSE_PUBLISH_WORKERS", "HISPARSE_PUBLISH_LAYERS", "HISPARSE_CLOSE_BATCH_SIZE", "HISPARSE_ASYNC_CLOSE_DEPTH",
    "HISPARSE_ASYNC_WRITE_BYTES", "HISPARSE_CACHE_BATCH", "HISPARSE_WRITE_PIPELINE",
    "HISPARSE_DIRECT_DEPTH", "HISPARSE_DIRECT_CONCURRENT",
    "HISPARSE_CACHE_OBSERVE", "HISPARSE_PACK_READS", "HISPARSE_SMALL_PLAN", "HISPARSE_BATCH_ACQUIRE", "HISPARSE_BATCH_PLAN", "HISPARSE_MAP_HOST", "HISPARSE_PROFILE",
    "HISPARSE_STAGING_BYTES", "HISPARSE_MAX_PINNED_BYTES", "OMP_NUM_THREADS", "MKL_NUM_THREADS",
    "OPENBLAS_NUM_THREADS", "CUDA_VISIBLE_DEVICES", "CUDA_LAUNCH_BLOCKING", "CUDA_MODULE_LOADING",
)


def resolve_client_options(config):
    """Freeze external SDK options once, before constructing either client."""
    if not isinstance(config, dict):
        raise ValueError("DataSystem config must be a JSON object")
    if "client_options_file" not in config:
        return dict(config)
    if "client_options" in config:
        raise ValueError("configure only one client options source")
    inline = dict(config)
    try:
        options = json.loads(Path(inline.pop("client_options_file")).read_bytes())
    except (OSError, ValueError, TypeError):
        raise ValueError("could not load external client options") from None
    if not isinstance(options, dict):
        raise ValueError("client options must be a JSON object")
    inline["client_options"] = options
    return inline


def _file_sha(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _module_sha(name):
    module = sys.modules.get(name)
    if module is None and getattr(getattr(sys.modules.get("__main__"), "__spec__", None), "name", None) == name:
        module = sys.modules["__main__"]
    return _file_sha(module.__file__)


def _datasystem_library_sha():
    # B089 pybind loads a separate client DSO. Identify the actual mapping, including inode.
    matches = {}
    with Path("/proc/self/maps").open() as mappings:
        for line in mappings:
            fields = line.rstrip().split(maxsplit=5)
            if len(fields) != 6:
                continue
            path = fields[5]
            if re.fullmatch(r"libdatasystem\.so(?:\.[0-9]+)*", Path(path.removesuffix(" (deleted)")).name):
                if path.endswith(" (deleted)"):
                    raise ValueError("mapped client library was deleted")
                matches[path] = (fields[3], int(fields[4]))
    if len(matches) != 1:
        raise ValueError("expected one mapped DataSystem client library")
    path, (device, inode) = next(iter(matches.items()))
    stat = Path(path).stat()
    major, minor = (int(part, 16) for part in device.split(":"))
    if (os.major(stat.st_dev), os.minor(stat.st_dev), stat.st_ino) != (major, minor, inode):
        raise ValueError("mapped client library was replaced")
    return _file_sha(path)


def _runtime_identity(store):
    modules = ("onload_tests.replay", "onload_tests.replay_kv", "onload_tests.replay_workload",
               "onload_tests.replay_evidence", "hisparse_onload.bridge", "hisparse_onload.layout",
               "hisparse_onload.ops", "yr.datasystem.kv_client", "yr.datasystem.lib.libds_client_py")
    code = {name: _module_sha(name) for name in modules if store is not None or not name.startswith("yr.")}
    for name in ("replay_lifecycle", "resident_kv", "residency_matrix", "growing_replay",
                 "residency_counters", "residency_matched", "replay_observe", "system_observe",
                 "fusion_policy", "replay_misses", "step_policy", "read_replay", "replay_targets", "r9_gc", "portable_onload_probe"):
        code[name] = _file_sha(Path(__file__).with_name(name + ".py"))
    if store is not None:
        code["active_sdk"] = _module_sha(type(store).__module__)
        code["datasystem_dso"] = _datasystem_library_sha()
    else:
        kernels = {name: _module_sha(name) for name in ("vllm._C", "vllm._C_stable_libtorch")
                   if sys.modules.get(name) is not None}
        if kernels:
            code["vllm_kernel"] = kernels
            code["vllm_runtime"] = _module_sha("vllm.v1.hisparse.runtime")
    native = os.environ.get("HISPARSE_OPS_LIBRARY")
    code["copy_library"] = _file_sha(native) if native else None
    for extension in ("_hisparse_read_plan", "_hisparse_rows"):
        spec = find_spec(extension)
        code[extension] = _file_sha(spec.origin) if spec and spec.origin else None
    # Optional route modules are lazily imported. Fingerprint the installed package in both modes.
    base = Path(sys.modules["hisparse_onload.bridge"].__file__).parent
    for name in ("bound_history", "indexer_queue", "stream_signal", "joined_staging", "miss_queue", "mapped_history", "mapped_history_kernels", "native_read_issuer",
                 "row_cache", "row_io", "row_directory", "row_policy", "pull_transport", "pull_native", "private_read", "pull_control", "read_segments", "bar1_read",
                 "urma_pull", "urma_read_queue", "urma_read_segments", "private_tail", "append_log", "append_control", "append_urma", "step_delta", "retirement", "async_seal", "cache_overlap", "batch_groups", "multirail", "providers", "rail_plan", "registered_transport", "routing", "urma_owner",
                 "host_cache", "host_cache_transport", "urma_host_cache", "owner_fill", "packed_reads",
                 "direct_pipeline", "write_pipeline", "owner_gather", "prefix_snapshot", "sparse_reads", "owner_metadata"):
        source = base / (name + ".py")
        code[name] = _file_sha(source) if source.is_file() else None
    torch = sys.modules["torch"]
    return dict(code=code, python=platform.python_version(), machine=platform.machine(),
                torch=str(torch.__version__), cuda=torch.version.cuda, numpy=sys.modules["numpy"].__version__)


def _valid_section(section, fields):
    if not isinstance(section, dict):
        return False
    for name in fields:
        value = section.get(name)
        if not isinstance(value, str) or not value.strip():
            return False
        if name.endswith("_sha256") and _DIGEST.fullmatch(value) is None:
            return False
    return True


def _sealed(key, tag, value):
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
    return hmac.new(key, ("hisparse-replay-v1/" + tag + "\0" + payload).encode(), hashlib.sha256).hexdigest()


def collect_evidence(*, config, manifest_path=None, key_file=None, store=None):
    """Return keyed, comparable IDs. Missing evidence is explicit and does not stop the workload."""
    gaps = []
    result = dict(software_id=None, common_config_id=None, placement_id=None, route_config_id=None, evidence_gaps=gaps)
    try:
        key = Path(key_file).read_bytes() if key_file is not None else b""
    except (OSError, TypeError, ValueError):
        key = b""
    if len(key) < 32:
        gaps.append("missing or invalid site comparison key (at least 32 random bytes)")
        return result

    try:
        manifest = json.loads(Path(manifest_path).read_bytes()) if manifest_path is not None else None
    except (OSError, TypeError, ValueError):
        manifest = None
    if not isinstance(manifest, dict) or type(manifest.get("schema")) is not int or manifest["schema"] != 1:
        gaps.append("missing or unsupported site deployment manifest")
        manifest = {}
    software = manifest.get("software")
    deployment = manifest.get("deployment")
    if not _valid_section(software, SOFTWARE_FIELDS):
        gaps.append("incomplete site worker, driver, transport or binding build evidence")
    else:
        try:
            runtime = _runtime_identity(store)
            result["software_id"] = _sealed(key, "software", [software, runtime])
            if "code" in runtime:
                common = {k: v for k, v in runtime["code"].items() if k not in ("active_sdk", "datasystem_dso")
                          and not k.startswith(("yr.", "vllm_"))}
                env = {k: os.environ.get(k) for k in _TUNING_VARIABLES
                       if not k.startswith("HISPARSE_") or k in _SHARED_REPLAY_VARIABLES}
                affinity = sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None
                result["residency_environment_id"] = _sealed(key, "residency",
                    [software, deployment, {**runtime, "code": common}, env, affinity])
        except (AttributeError, KeyError, OSError, TypeError, ValueError):
            gaps.append("actual replay, shared operator or DataSystem SDK files could not be identified")

    if not _valid_section(deployment, DEPLOYMENT_FIELDS):
        gaps.append("incomplete site flags, topology, placement or observer evidence")
        deployment = {}
    else:
        result["placement_id"] = _sealed(key, "placement", [deployment["topology_id"], deployment["placement_id"]])

    try:
        config = resolve_client_options(config)
        route = {k: config[k] for k in ROUTE_FIELDS if k in config}
        route["rh2d_mode"] = config.pop("rh2d_mode", "staged")
        result["route_config_id"] = _sealed(key, "route", route)
        if deployment:
            flags = {k: v for k, v in deployment.items() if k not in ("topology_id", "placement_id")}
            environment = {k: os.environ.get(k) for k in _TUNING_VARIABLES}
            affinity = sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None
            service = {k: v for k, v in config.items() if k not in ROUTE_FIELDS}
            result["store_client_id"] = _sealed(key, "store-client", [service, flags, affinity])
            result["client_id"] = _sealed(key, "client", [config, flags, affinity])
            result["common_config_id"] = _sealed(key, "common", [config, flags, environment, affinity])
    except (OSError, TypeError, ValueError):
        gaps.append("effective DataSystem config could not be identified")
    return result
