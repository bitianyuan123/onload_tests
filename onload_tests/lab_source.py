"""Versioned bridge to the checked-out Lab workload. No cluster launcher or source-tree edits."""

from contextlib import contextmanager
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import os
import runpy
import subprocess
import sys

from .sparse_probe import ProbeError, Unsupported


LAB_HEAD = "45fe4a1ccdae192987f0ef3e867b910e5b80cce5"
VLLM_HEAD = "31c9d6cc8950172e767c019109c39cbb39944166"


def _validate(root, expected, files):
    root = Path(root).resolve()
    if not root.is_dir():
        raise Unsupported("missing source checkout")
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    if revision != expected:
        raise ProbeError("wrong Lab or vLLM revision")
    if any(not (root / f).is_file() for f in files):
        raise Unsupported("missing replay sources or HS-023 selection sample")
    if subprocess.run(["git", "diff", "--quiet", "HEAD", "--", *files], cwd=root).returncode:
        raise ProbeError("modified reference sources")
    return root


def _load(path, name, edits=()):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    text = path.read_text()
    for old, new in edits:
        if text.count(old) != 1:
            raise ProbeError("source injection point changed")
        text = text.replace(old, new)
    exec(compile(text, str(path), "exec"), vars(module))
    return module


@contextmanager
def source_tree(lab_root, vllm_root):
    lab = _validate(lab_root, LAB_HEAD, (
        "scripts/hs083_sequence.py", "scripts/hs084_batch.py", "scripts/hs086_cache.py",
        "scripts/unified-kernel-correctness.py", "scripts/hs076_joint.py", "scripts/v4_attention_case.py",
        "standalone/hisparse-core/src/hisparse_core/vllm_c4_layout.py",
        "reports/native-v4/hs023-native-20261204-184732-9385ab57/replay/sample/inputs-rank0.jsonl"))
    vllm = _validate(vllm_root, VLLM_HEAD, ("vllm/v1/hisparse/external_source.py",
                                          "vllm/v1/hisparse/plan_export.py")) / "vllm/v1/hisparse"
    names = ("_lab_host_plan", "_lab_source_layer")
    original, modules = sys.path[:], set(sys.modules)
    try:
        sys.path[:0] = [str(lab / "scripts"), str(lab / "standalone/hisparse-core/src")]
        _load(vllm / "plan_export.py", names[0])
        hoist = os.getenv("HISPARSE_LAB_HOIST_SHAPE", "1")
        if hoist not in ("1", "0"):
            raise ProbeError("HISPARSE_LAB_HOIST_SHAPE must be 0 or 1")
        bounds = (("        padding = []\n        for pair in pairs:",
                   "        padding = []\n        hot_slots = destination.shape[0] * destination.shape[1]\n        for pair in pairs:"),
                  ("if dst >= destination.shape[0] * destination.shape[1]:", "if dst >= hot_slots:"))
        source = _load(vllm / "external_source.py", names[1], (
            ("from vllm.v1.hisparse.plan_export import", "from _lab_host_plan import"),
            ("            gather_scoped(reads, stream=stream)",
             '            getattr(self, "private_batch", gather_scoped)(reads, stream=stream)'),
            *(bounds if hoist == "1" else ())))
        import hs083_sequence as seq
        import hs084_batch as pairs
        import hs086_cache as pins
        from hisparse_core import vllm_c4_layout, v4_attention
        from hisparse_core.dsv4 import Dsv4Resolve

        for module in (seq, pairs, pins, vllm_c4_layout, v4_attention):
            if not Path(module.__file__).resolve().is_relative_to(lab):
                raise ProbeError("shadowed Lab imports")
        fixture = runpy.run_path(str(lab / "scripts/unified-kernel-correctness.py"))
        yield seq, pairs, pins, source.SourceLayer, fixture, Dsv4Resolve, v4_attention.torch_v4_decode
    finally:
        sys.path[:] = original
        for name in set(sys.modules) - modules:
            file = getattr(sys.modules.get(name), "__file__", None)
            if name in names or (file and Path(file).is_absolute() and Path(file).is_relative_to(lab)):
                sys.modules.pop(name, None)


class Resolver:
    """Bind the original three outputs to typed views of one 6,148-byte transfer."""

    def __init__(self, native, packed):
        self.native, self.packed = native, packed
        self.device = self.host = None

    def bind(self, *, plan, **kwargs):
        import torch

        if self.packed:
            self.device = torch.empty(4096 + 2048 + 4, dtype=torch.uint8, device=plan["counts"].device)
            self.host = torch.empty_like(self.device, device="cpu", pin_memory=self.device.is_cuda)
            plan.update(sources=self.device[:4096].view(torch.int64).view(1, 512),
                        targets=self.device[4096:6144].view(torch.int32).view(1, 512),
                        counts=self.device[6144:].view(torch.int32))
        return self.native.bind(plan=plan, **kwargs) if self.native else None

    def export(self, plan):
        if self.packed:
            self.host.copy_(self.device)
            raw = self.host.numpy()
            count = int(raw[6144:].view("int32")[0])
            src, dst = raw[:4096].view("int64"), raw[4096:6144].view("int32")
        else:
            count = plan["counts"].item()
            src, dst = plan["sources"][0], plan["targets"][0]
        if not 0 <= count <= 512:
            raise ProbeError("invalid C4 plan length")
        return list(zip(src[:count].tolist(), dst[:count].tolist(), strict=True)) if count else []


def digest(tensor):
    import torch

    return sha256(tensor.detach().contiguous().cpu().view(-1).view(dtype=torch.uint8).numpy()).hexdigest()
