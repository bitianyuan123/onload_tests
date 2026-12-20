"""Generate matching consumer policies and owner service settings for a single field trial."""

import argparse
import json
from pathlib import Path

from .residency_matrix import plan

PROFILES = ("page-split", "page-batch", "page-copy", "page-lease", "page-second",
            "page-standard", "exact-split", "exact-batch", "exact-selection",
            "exact-union", "exact-owner", "exact-handles", "exact-primed", "exact-combined", "exact-strict")


def settings(profile, *, budget=8 << 20, reserve=1 << 20, width=28, tail=0):
    if (profile not in PROFILES or not 1 <= width <= 10000 or not 0 < budget < 1 << 63
            or not 0 <= reserve < 1 << 63 or not 0 <= tail < 1 << 63):
        raise ValueError("invalid lease trial settings")
    exact = profile.startswith("exact-")
    standard = profile == "page-standard" or (exact and profile != "exact-strict")
    grouped = not profile.endswith("-split")
    threshold = 2 if profile == "page-second" else 1
    whole = profile in ("page-lease", "page-second")
    handles = profile in ("exact-handles", "exact-primed")
    retained = whole or handles or profile in ("exact-owner", "exact-combined")
    common = dict(HISPARSE_READ_POLICY=3 if exact else 0, HISPARSE_INTEGRITY_MODE=int(standard),
                  HISPARSE_PACKED_INTERVALS=int(exact),
                  HISPARSE_SPARSE_CHUNK_BYTES=256 if profile == "exact-strict" else 0)
    if tail:
        common["HISPARSE_PRIVATE_TAIL_BYTES"] = tail
    staged = dict(common, HISPARSE_SCOPED_READS=int(grouped), HISPARSE_BATCH_ACQUIRE=1,
                  HISPARSE_PACK_READS=1, HISPARSE_STAGED_ACQUIRE_PAGES=width, HISPARSE_STAGED_SUBMIT_PAGES=width)
    if whole:
        staged.update(HISPARSE_STAGED_LEASE_BYTES=budget, HISPARSE_STAGED_LEASE_RESERVE_BYTES=reserve,
                      HISPARSE_STAGED_CACHE_ADMISSION_HITS=threshold)
    elif profile in ("page-copy", "exact-selection"):
        staged["HISPARSE_STAGED_CACHE_BYTES"] = budget
    elif profile in ("exact-union", "exact-combined"):
        staged["HISPARSE_STAGED_RANGE_CACHE_BYTES"] = budget
    direct = dict(common, HISPARSE_REQUIRE_OWNER_METADATA=1, HISPARSE_DIRECT_DEPTH=1,
                  HISPARSE_REQUIRE_OWNER_LEASES=int(retained))
    if handles:
        direct["HISPARSE_REQUIRE_OWNER_HANDLES"] = 1
    policies = {k: {"env": dict(staged)} for k in ("ds-local", "staged")}
    policies["required"] = {"env": direct}
    service = dict(source_cache_bytes=0, source_lease_bytes=budget if retained else 0,
                   source_lease_reserve_bytes=reserve if retained else 0,
                   admission_hits=threshold, coalesce_scopes=grouped)
    return policies, dict(env={k: str(v) for k, v in common.items() if k != "HISPARSE_PRIVATE_TAIL_BYTES"},
                          service=service, prime=profile == "exact-primed",
                          integrity_mode="standard" if standard else "strict")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", choices=PROFILES)
    parser.add_argument("--out", type=Path, required=True)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--pair", action="store_true", help="generate only staged/required policies")
    selection.add_argument("--only", choices=("staged", "required", "ds-local"), help="one replay arm")
    parser.add_argument("--budget", type=int, default=8 << 20)
    parser.add_argument("--reserve", type=int, default=1 << 20)
    parser.add_argument("--width", type=int, default=28)
    parser.add_argument("--tail", type=int, default=0, help="nonzero reserves private tails for growing replay")
    args = vars(parser.parse_args())
    root = args.pop("out")
    pair, only = args.pop("pair"), args.pop("only")
    a, b = settings(**args)
    if pair:
        del a["ds-local"]
    if only:
        a = {only: a[only]}
    work = {"decode_writeback": bool(args["tail"])}
    plan(case="smoke", arms=tuple(a), policies=a, workload=work)
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    for name, data in (("policies", a), ("owner", b), ("workload", work)):
        (root / (name + ".json")).write_text(json.dumps(data, sort_keys=True, indent=2) + "\n")


if __name__ == "__main__":
    main()
