#!/usr/bin/env python3
"""Validate a fresh segment capture. Never extrapolate TLB coverage from a mapping."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
import re

if __package__:
    from .prepare import FEATURES
else:
    from prepare import FEATURES

WIDTH = dict(registration=7, registered=1, domains=1, mask=2, entered=2, success=2,
             bytes=3, covered=2, leaves=5, role_calls=3, token_init=2)
INTERNAL = set("id lt rt base rid sz out req domain open lr inside entries cont level invalid".split())
M = 1 << 20
G = 1 << 30
# Granule -> level -> number of contiguous descriptors, from arm_lpae_num_cont.
CONT = {4096: {1:16, 2:16, 3:16}, 16384: {2:32, 3:128}, 65536: {1:1, 2:32, 3:32}}


def check(cond, msg):
    if not cond:
        raise ValueError(msg)


def parse(text, length, plan):
    check(length > 0, "invalid length")
    check(not re.search(r"(?i)\b(lost|dropped|errors?|failures?|failed|warnings?|unresolved|faults?)\b", text),
          "probe diagnostic or lost sample")
    ready = re.findall(r"^SEG_READY (\d+) (\d+)\s*$", text, re.M)
    check(len(ready) == text.count("SEG_READY") == text.count("SEG_END") == 1
          and "SEG_END" in text.splitlines() and text.index("SEG_READY") < text.index("SEG_END"),
          "missing capture boundary")
    bits, captured_length = map(int, ready[0])
    check(bits < (1 << len(FEATURES)) and captured_length == length, "invalid probe or segment length")
    features = {key: bool(bits & (1 << i)) for i, key in enumerate(FEATURES)}
    check(features["maps"] or not (features["roles"] or features["leaf"]), "invalid probe features")
    if plan is not None:
        check(isinstance(plan, dict) and plan.get("features") == features and plan.get("bits") == bits,
              "plan does not match probe")
    maps = defaultdict(dict)
    for raw in text.splitlines():
        line = raw.strip()
        if not line.startswith("@"):
            continue
        # Some bpftrace versions also print a label for a cleared, empty map.
        if line.endswith(":") and line[1:-1] in (set(WIDTH) | INTERNAL):
            continue
        if line == "@invalid: 0":
            continue
        m = re.fullmatch(r"@(\w+)\[([0-9, ]+)\]:\s*(\d+)", line)
        check(m and m[1] in WIDTH, "invalid capture or unfinished probe")
        name = m[1]
        key = tuple(int(x) for x in m[2].split(","))
        check(len(key) == WIDTH[name] and key not in maps[name] and int(m[3]) > 0, "bad map record")
        maps[name][key] = int(m[3])
    return features, maps


def verify_domains(features, maps, expected):
    regs = maps["registration"]
    ids = {key[0] for key in regs}
    check(regs and len(regs) == len(ids) == expected and all(v == 1 for v in regs.values())
          and maps["registered"] == {(r,): 1 for r in ids}, "missing, excess or incomplete registration")
    check(len({k[1] for k in regs}) == 1, "multiple processes selected")
    for name, group in maps.items():
        if name != "token_init":
            check(all(k[0] in ids for k in group), "orphan registration")
    check(features["token"] or not maps["token_init"], "unexpected token mode")
    check(features["maps"] or not maps["domains"], "unexpected domain")
    check(all(n <= len(maps["covered"]) for n in maps["domains"].values()), "domain count mismatch")
    domains = {(r, d) for (r,), n in maps["domains"].items() for d in range(1, n + 1)}
    for name in ("mask", "entered", "success", "covered", "bytes", "role_calls", "leaves"):
        required = {"role_calls":features["roles"], "leaves":features["leaf"],
                    "mask":features["btf"]}.get(name, True)
        keys = {k[:2] for k in maps[name]}
        check(keys == (domains if required else set()), "incomplete domain evidence for " + name)
    check(maps["entered"] == maps["success"], "missing map return")
    if features["leaf"]:
        check({k[:3] for k in maps["leaves"]} == set(maps["bytes"]), "missing or orphan leaf size")


def geometry(granule, size, entries):
    for lvl, count in CONT[granule].items():
        leaf = granule * (granule // 8) ** (3 - lvl)
        if size == leaf:
            return (lvl, 0, entries // leaf)
        if size == leaf * count:
            return (lvl, 1, entries // leaf)
    return None


def domain_info(maps, r, d, length):
    key = r, d
    roles = [(t, c) for (a, b, t), c in maps["role_calls"].items() if (a, b) == key]
    role = "unknown"
    if roles:
        check(len(roles) == 1 and roles[0][0] in (1, 2) and roles[0][1] == maps["success"][key],
              "ambiguous or missing domain role")
        role = {1:"local", 2:"remote"}[roles[0][0]]
    mask = maps["mask"].get(key)
    base = mask & -mask if mask else None
    check(base is None or base in CONT, "unknown translation granule")
    units = {s: n for (a, b, s), n in maps["bytes"].items() if (a, b) == key}
    check(sum(units.values()) == maps["covered"][key] == length, "partial coverage")
    candidates = {base} if base else set(CONT)
    leaves = []
    for s, n in sorted(units.items()):
        check(s and not s & (s - 1) and (not mask or s & mask) and n % s == 0, "invalid mapping unit")
        items = [(lvl, cont, number) for (a, b, u, lvl, cont), number in maps["leaves"].items()
                 if (a, b, u) == (r, d, s)]
        check(len(items) <= 1, "ambiguous leaf evidence")
        candidates = {g for g in candidates if geometry(g, s, n) and (not items or items[0] == geometry(g, s, n))}
        check(candidates, "leaf count, contiguous hint or granule mismatch")
        if items:
            lvl, cont, number = items[0]
            leaves.append(dict(level=lvl, contiguous=bool(cont), leaf_bytes=n // number,
                               mapping_unit=s, entries=number))
    check(sum(n // s for s, n in units.items()) >= maps["success"][key], "excess map calls")
    return dict(index=d, role=role, domain_bitmap=hex(mask) if mask else None, granule_bytes=base,
                mapped_bytes_by_unit=units, observed_leaves=leaves)


def decode(text, length, plan=None, expected=1):
    features, maps = parse(text, length, plan)
    verify_domains(features, maps, expected)
    rows = []
    for r, pid, chip, die, sep, aligned, half in sorted(maps["registration"]):
        count = maps["domains"].get((r,), 0)
        check(0 <= aligned <= half <= 1 and sep in ((0, 1) if features["btf"] else (2,)), "invalid context")
        if features["maps"] and sep != 2:
            check(bool(count) == bool(sep), "context and fresh map evidence disagree, or domain reuse")
        modes = {mode for p, mode in maps["token_init"] if p == pid}
        if features["token"]:
            check(len(modes) == 1 and modes <= {0, 1} and (sep == 2 or modes == {sep}),
                  "process token mode missing, mixed or inconsistent")
        domains = [domain_info(maps, r, d, length) for d in range(1, count + 1)]
        for domain in domains:
            minimum = min(domain["mapped_bytes_by_unit"])
            check((minimum < G or aligned) and (minimum < 512*M or half), "inconsistent base alignment")
        if sep == 0:
            evidence = "shared_context_token" if modes else "shared_context"
        elif sep == 2:
            evidence = "unknown_context"
        elif domains:
            evidence = "separate_leaves" if features["leaf"] else "separate_units"
        else:
            evidence = "context_only"
        rows.append(dict(chip=chip if sep != 2 else None, die=die if sep != 2 else None,
                         va_aligned_1GiB=bool(aligned), va_aligned_512MiB=bool(half),
                         token_mode={0:"shared", 1:"separate"}.get(next(iter(modes), None), "unknown"),
                         context={0:"shared", 1:"separate", 2:"unknown"}[sep], evidence=evidence, domains=domains))
    evidence = {r["evidence"] for r in rows}
    return dict(segment_bytes=length, registrations=rows, features=features,
                evidence=next(iter(evidence)) if len(evidence) == 1 else "mixed",
                token_mode_seen=features["token"], roles_seen=features["roles"] and all(r["domains"] for r in rows))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("log", type=Path)
    p.add_argument("length", type=int)
    p.add_argument("--plan", type=Path, required=True)
    p.add_argument("--expected", type=int, default=1)
    p.add_argument("--require-role", choices=("local", "remote"))
    p.add_argument("--require-leaf", action="store_true")
    p.add_argument("--require-token", action="store_true")
    a = p.parse_args()
    plan = json.loads(a.plan.read_text())
    check(isinstance(plan, dict), "invalid plan")
    result = decode(a.log.read_text(), a.length, plan, a.expected)
    check(not a.require_token or result["token_mode_seen"], "token probe unavailable")
    for record in result["registrations"]:
        if record["context"] == "shared":
            continue
        domains = record["domains"]
        if a.require_role:
            check(any(d["role"] == a.require_role for d in domains), "required domain role not seen")
        if a.require_leaf:
            check(domains and all(d["observed_leaves"] for d in domains), "leaf evidence unavailable")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError) as exc:
        raise SystemExit("inconclusive: " + str(exc)) from None
