#!/usr/bin/env python3
"""Build a registration probe for the verified arm64 kernel. No attachment or system changes."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import platform

HERE = Path(__file__).resolve().parent
SYMBOLS = {
    "registration": ("udma_register_seg",),
    "maps": ("ummu_map_pages",),
    "roles": ("ummu_sva_matt_map", "sva_matt_inner_map"),
    "leaf": ("arm_lpae_init_pte",),
    "token": ("user_mode_device_init", "sva_separated_mode_dev_init"),
}
FEATURES = ("btf", "maps", "roles", "leaf", "token")
PREFIX = """struct bw18_cfg { unsigned long long va, len; };
struct bw18_matt { unsigned int l_tid, r_tid; };
"""
CONTEXT = """$dev = (struct udma_dev *)kptr(arg0 - offsetof(struct udma_dev, ub_dev));
        $chip = (uint64)$dev->chip_id;
        $die = (uint64)$dev->die_id;
        $sep = (uint64)$dev->caps.sva_sep_mode_en;"""
UNKNOWN = "$chip = (uint64)0; $die = (uint64)0; $sep = (uint64)2;"


def capabilities():
    for root in (Path("/sys/kernel/tracing"), Path("/sys/kernel/debug/tracing")):
        path = root / "available_filter_functions"
        if path.is_file():
            with path.open() as lines:
                return Counter(line.split()[0] for line in lines if line.strip())
    raise ValueError("cannot read tracefs available_filter_functions")


def plan(counts, prefix=False, skip=()):
    missing = {s: counts.get(s, 0) for group in SYMBOLS.values() for s in group if counts.get(s, 0) != 1}
    flags = {name: not any(s in missing for s in names) and name not in skip for name, names in SYMBOLS.items()}
    if not flags.pop("registration"):
        raise ValueError("udma_register_seg unavailable or ambiguous, use provider and CPU diagnostics")
    flags["btf"] = not prefix
    for name in ("roles", "leaf"):
        flags[name] &= flags["maps"]
    bits = sum(1 << i for i, name in enumerate(FEATURES) if flags[name])
    return dict(features=flags, bits=bits, unavailable=missing, disabled=sorted(skip))


def render(info):
    flags = info["features"]
    btf = flags["btf"]
    parts = [(HERE / "segment.bt").read_text()]
    for feature, name in (("maps", "map"), ("leaf", "leaf"), ("roles", "role"), ("token", "token")):
        if flags[feature]:
            parts.append((HERE / (name + ".inc")).read_text())
    script = ("" if btf else PREFIX) + "\n".join(parts)
    values = {
        "features": str(info["bits"]),
        "config": "ubcore_seg_cfg" if btf else "bw18_cfg",
        "context": CONTEXT if btf else UNKNOWN,
        "matt": "ummu_matt_domain" if btf else "bw18_matt",
        "domain": "((struct iommu_domain *)kptr(arg0))->pgsize_bitmap" if btf else "(uint64)0",
        "map_clean": "clear(@id); clear(@out); clear(@req); clear(@domain);" if flags["maps"] else "",
    }
    for key, val in values.items():
        script = script.replace("{{" + key + "}}", val)
    if "{{" in script:
        raise ValueError("unexpanded probe template")
    return script


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--plan", type=Path, required=True)
    p.add_argument("--verified-prefix", action="store_true",
                   help="only after checking segment and MATT prefixes in the running kernel. No mode inferred")
    p.add_argument("--without", choices=FEATURES[1:], action="append", default=[])
    args = p.parse_args()
    if platform.machine().lower() not in ("aarch64", "arm64"):
        raise ValueError("ARM64 only")
    if args.out.exists() or args.plan.exists() or args.plan.resolve() == args.out.resolve():
        raise ValueError("require distinct fresh output files")
    info = plan(capabilities(), args.verified_prefix, args.without)
    program = render(info)
    info.update(sha256=hashlib.sha256(program.encode()).hexdigest(), page_bytes=os.sysconf("SC_PAGE_SIZE"))
    with args.out.open("x") as f:
        f.write(program)
    with args.plan.open("x") as f:
        json.dump(info, f, sort_keys=True)
        f.write("\n")
    print(json.dumps(info, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError) as exc:
        raise SystemExit("inconclusive: " + str(exc)) from None
