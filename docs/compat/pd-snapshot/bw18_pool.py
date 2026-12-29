#!/usr/bin/env python3
"""Check one fresh DS transport pool and optionally its same-launch UMMU capture."""
import argparse
import hashlib
import json
from pathlib import Path
import re

import bw17_ds_pages as pages
from bw18_ummu import report


MARK = re.compile(r"\[URMA_(POOL_INIT|PAGE_AUDIT|NUMA_AUDIT)\]\s+")
FIELDS = {
    "POOL_INIT": ("bind_ns", "prefault_ns", "verify_ns", "register_ns"),
    "PAGE_AUDIT": pages.FIELDS,
    "NUMA_AUDIT": ("registered_bytes", "page_bytes", "aligned_1g", "aligned_512m", "target",
                   "samples", "on_target", "unknown", "min_node", "max_node", "query_errno"),
}


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def records(lines, role, size):
    rows = {}
    for line in lines:
        marker = MARK.search(line)
        if not marker:
            continue
        kind = marker[1]
        fields = {}
        for item in line[marker.end():].split():
            key, eq, value = item.partition("=")
            check(eq and key not in fields and value, f"malformed or duplicate {kind} field")
            fields[key] = value
        if (fields.get("role"), fields.get("bytes")) != (role, str(size)):
            continue
        check(kind not in rows, f"ambiguous {kind}, isolate one startup and one pool")
        if kind != "POOL_INIT":
            check(fields.get("status") == "ok", f"{kind} did not succeed")
        check(all(re.fullmatch(r"[0-9]+", fields.get(k, "")) for k in FIELDS[kind]),
              f"missing, negative or malformed {kind} measurement")
        rows[kind] = {k: int(fields[k]) for k in FIELDS[kind]}
        if kind == "PAGE_AUDIT":
            rows[kind]["raw"] = line
    check(list(rows) == list(FIELDS), "expected one ordered POOL_INIT, PAGE_AUDIT, NUMA_AUDIT for this role and size")
    return rows


def domain_evidence(domain, size, features):
    units = domain["mapped_bytes_by_unit"]
    check(isinstance(units, dict) and units and all(
        re.fullmatch(r"[1-9][0-9]*", k) and int(k) & (int(k)-1) == 0 and type(v) is int and v > 0 and v % int(k) == 0
        for k, v in units.items()) and sum(units.values()) == size, "invalid map size or partial domain coverage")
    granule = domain["granule_bytes"]
    if features["btf"]:
        mask = int(domain["domain_bitmap"], 16)
        check(granule in report.CONT and mask > 0 and mask & -mask == granule and all(mask & int(k) for k in units),
              "invalid effective domain bitmap")
    else:
        check(granule is None and domain["domain_bitmap"] is None, "unexpected domain bitmap")
    leaves = domain["observed_leaves"]
    check(isinstance(leaves, list) and bool(leaves) == features["leaf"], "leaf probe mismatch")
    if not leaves:
        return
    check(len(leaves) == len(units) and {str(x["mapping_unit"]) for x in leaves} == set(units),
          "missing or duplicate leaf evidence")
    candidates = {granule} if granule else set(report.CONT)
    for leaf in leaves:
        s, entries = leaf["mapping_unit"], leaf["entries"]
        check(all(type(leaf[k]) is int and leaf[k] > 0 for k in ("mapping_unit", "entries", "level", "leaf_bytes"))
              and type(leaf["contiguous"]) is bool and leaf["leaf_bytes"] * entries == units[str(s)],
              "incorrect leaf coverage")
        shape = (leaf["level"], int(leaf["contiguous"]), entries)
        candidates = {g for g in candidates if report.geometry(g, s, units[str(s)]) == shape}
        check(candidates, "impossible leaf geometry")


def mapping_info(mapping, size, numa, expected, domain):
    if mapping is None:
        check(not domain and expected == 1, "mapping options require --mapping-file")
        return dict(evidence="absent", leaf_verified=False)
    check(domain in ("remote", "local"), "specify --domain remote for the source or local for the destination")
    rows, f = mapping["registrations"], mapping["features"]
    check(type(mapping["segment_bytes"]) is int and mapping["segment_bytes"] == size
          and isinstance(rows, list) and len(rows) == expected > 0, "registration length or count mismatch")
    check(all(type(f[k]) is bool for k in report.FEATURES) and mapping["token_mode_seen"] is f["token"]
          and (f["maps"] or not (f["leaf"] or f["roles"])), "invalid mapping probe capabilities")
    kinds = set()
    verified = all(f[k] for k in report.FEATURES)
    for row in rows:
        check(row["va_aligned_1GiB"] is bool(numa["aligned_1g"]) and
              row["va_aligned_512MiB"] is bool(numa["aligned_512m"]), "DS and UDMA alignment disagree")
        ctx, token, domains = row["context"], row["token_mode"], row["domains"]
        check(ctx in (("shared", "separate") if f["btf"] else ("unknown",))
              and token in (("shared", "separate") if f["token"] else ("unknown",))
              and (not f["token"] or not f["btf"] or token == ctx), "invalid context or token")
        check(isinstance(domains, list) and (not domains or f["maps"])
              and (not (f["maps"] and f["btf"]) or bool(domains) == (ctx == "separate")),
              "context and domain observations disagree")
        if ctx == "shared":
            kind = "shared_context_token" if f["token"] else "shared_context"
        elif ctx == "unknown":
            kind = "unknown_context"
        elif not domains:
            kind = "context_only"
        else:
            kind = "separate_leaves" if f["leaf"] else "separate_units"
        check(row["evidence"] == kind, "incorrect context evidence label")
        kinds.add(kind)
        for i, d in enumerate(domains, 1):
            check(d["index"] == i and d["role"] in (("remote", "local") if f["roles"] else ("unknown",)),
                  "invalid mapping domain role or index")
            domain_evidence(d, size, f)
        if domains and f["roles"]:
            check(any(d["role"] == domain for d in domains), "requested source/destination translation domain absent")
        verified &= ctx == "separate" and bool(domains)
    kind = next(iter(kinds)) if len(kinds) == 1 else "mixed"
    check(mapping["evidence"] == kind and mapping["roles_seen"] is (f["roles"] and all(r["domains"] for r in rows)),
          "inconsistent aggregate mapping evidence")
    return dict(evidence=kind, leaf_verified=verified, expected_domain=domain, registrations=expected,
                association="size_and_alignment_only")


def verify(lines, role, size, expect, node, base_kib, mapping=None, expected=1, domain=None, require_leaf=False):
    check(role in ("worker", "client") and expect in pages.MODES and 0 <= node < 255
          and base_kib in (4, 16, 64) and size > 0 and size % (base_kib * 1024) == 0, "invalid pool request")
    check(not (role == "client" and domain == "remote"), "direct Client is the local destination")
    rows = records(lines, role, size)
    result = pages.verify([rows["PAGE_AUDIT"]["raw"]], role, size, expect, require_full=True)
    check(result["valid"], "unexpected CPU mapping or incomplete page coverage")
    cpu, numa, timing = result["pools"][0], rows["NUMA_AUDIT"], rows["POOL_INIT"]
    huge = int(expect.split(":")[1]) << 20 if expect.startswith("huge:") else 0
    unit = huge or base_kib * 1024
    check(cpu["kernel_kib"] == cpu["mmu_kib"] == unit // 1024, "CPU page size mismatch")
    if not huge:
        check(cpu["rss_kib"] * 1024 == size, "incomplete resident prefix")
    check(numa["registered_bytes"] == size and numa["page_bytes"] == huge, "wrong MR length or requested page size")
    check(0 <= numa["aligned_1g"] <= numa["aligned_512m"] <= 1 and
          (huge < 1 << 30 or numa["aligned_1g"]) and (huge < 512 << 20 or numa["aligned_512m"]),
          "misaligned registration")
    check(numa["target"] == numa["min_node"] == numa["max_node"] == node and
          numa["samples"] == numa["on_target"] == min(256, size // unit) and
          not numa["unknown"] and not numa["query_errno"], "missing or off-node samples")
    check(all(n > 0 for n in timing.values()), "missing pool initialization timing")
    ummu = mapping_info(mapping, size, numa, expected, domain)
    check(not require_leaf or ummu["leaf_verified"], "verified domain leaf evidence required")
    return dict(valid=True, cpu=cpu, numa=numa, init=timing, ummu=ummu)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--log", type=Path, required=True)
    p.add_argument("--role", choices=("worker", "client"), required=True)
    p.add_argument("--bytes", type=int, required=True)
    p.add_argument("--expect", choices=pages.MODES, required=True)
    p.add_argument("--base-kib", type=int, choices=(4, 16, 64), required=True)
    p.add_argument("--node", type=int, required=True)
    p.add_argument("--mapping-file", type=Path)
    p.add_argument("--registrations", type=int, default=1)
    p.add_argument("--domain", choices=("remote", "local"))
    p.add_argument("--require-leaf", action="store_true")
    a = p.parse_args()
    try:
        raw = a.mapping_file.read_bytes() if a.mapping_file else None
        with a.log.open(errors="replace") as log:
            result = verify(log, a.role, a.bytes, a.expect, a.node, a.base_kib,
                            json.loads(raw) if raw is not None else None, a.registrations, a.domain, a.require_leaf)
        if raw is not None:
            result["ummu"]["mapping_sha256"] = hashlib.sha256(raw).hexdigest()
    except (OSError, KeyError, ValueError, TypeError, AttributeError, IndexError) as exc:
        print(json.dumps(dict(valid=False, reason=str(exc))))
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
