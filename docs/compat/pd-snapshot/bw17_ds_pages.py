#!/usr/bin/env python3
"""Check DS startup pool measurements. Does not infer UMMU translation sizes."""
import argparse
import json
from pathlib import Path
import re

MARK = "[URMA_PAGE_AUDIT] "
FIELDS = ("regions", "kernel_kib", "mmu_kib", "rss_kib", "anon_huge_kib", "shmem_pmd_kib",
          "file_pmd_kib", "hugetlb_kib", "ht", "hg", "nh")
MODES = ("base", "thp", "huge:2", "huge:32", "huge:512", "huge:1024")


def pool(data, role, size, expect):
    d = {"role": role, "bytes": size, "expect": expect}
    if data.get("status") != "ok":
        return dict(d, valid=False, reason="incomplete or overlapping pool VMA")
    if not all(re.fullmatch("[0-9]+", data.get(k, "")) for k in FIELDS):
        return dict(d, valid=False, reason="missing or invalid measurement")
    d.update({k: int(data[k]) for k in FIELDS})
    n = d["regions"]
    if not (n and d["kernel_kib"] and d["mmu_kib"]) or sum(d[k] for k in ("ht", "hg", "nh")) > n:
        return dict(d, valid=False, reason="invalid VMA count or sizes")
    thp = d["anon_huge_kib"] if role == "client" else d["shmem_pmd_kib"]
    if max(thp, d["rss_kib"], d["hugetlb_kib"]) * 1024 > size:
        return dict(d, valid=False, reason="inconsistent coverage")
    d["observed_thp_fraction"] = thp * 1024 / size
    d["observed_hugetlb_fraction"] = d["hugetlb_kib"] * 1024 / size
    if expect.startswith("huge:"):
        target = int(expect.split(":")[1]) * 1024
        ok = d["ht"] == n and d["kernel_kib"] == target and size % (target * 1024) == 0
        reason = "wrong HugeTLB size or mapping"
    elif expect == "thp":
        ok = d["hg"] == n and thp > 0 and not d["hugetlb_kib"]
        reason = "missing hugepage advice or no observed THP coverage"
    else:
        ok = d["nh"] == n and not (d["hugetlb_kib"] or d["anon_huge_kib"] or
                                    d["shmem_pmd_kib"] or d["file_pmd_kib"])
        reason = "base control requires explicit THP off and no visible huge pages"
    return dict(d, valid=ok, reason=None if ok else reason)


def verify(lines, role, size, expect, require_full=False):
    if role not in ("worker", "client") or size <= 0 or expect not in MODES:
        raise ValueError("invalid pool selector")
    pools = []
    for line in lines:
        if MARK not in line:
            continue
        data = dict(re.findall(r"(\w+)=(\w+)", line.split(MARK, 1)[1]))
        if data.get("role") == role and data.get("bytes") == str(size):
            result = pool(data, role, size, expect)
            if result["valid"] and expect != "base":
                fraction = result["observed_thp_fraction" if expect == "thp" else "observed_hugetlb_fraction"]
                result["coverage"] = "full" if fraction == 1 else "partial" if fraction else "unobserved"
                if require_full and result["coverage"] != "full":
                    result.update(valid=False, reason="full huge page coverage not observed")
            pools.append(result)
    return {"pools": pools, "valid": bool(pools) and all(p["valid"] for p in pools)}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--log", required=True, type=Path)
    p.add_argument("--role", required=True, choices=("worker", "client"))
    p.add_argument("--bytes", required=True, type=int)
    p.add_argument("--expect", required=True, choices=MODES)
    p.add_argument("--require-full", action="store_true", help="require full THP or HugeTLB coverage")
    args = p.parse_args()
    with args.log.open(errors="replace") as log:
        result = verify(log, args.role, args.bytes, args.expect, args.require_full)
    print(json.dumps(result, sort_keys=True))
    return 0 if result["valid"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
