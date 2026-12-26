"""Read Linux HugeTLB inventory and selected smaps summaries. Run outside timing windows.

--process B=PID --require-memfd-mib B=1024 checks all observed DataSystem
memfd VMAs for HugeTLB and the requested kernel page size. This does not check
residency, device page tables or URMA registration. Anonymous matches are
candidates only. No process IDs, addresses, mapping names or paths are emitted.
"""

import argparse
import json
from pathlib import Path
import re


HEADER = re.compile(r"^[0-9a-fA-F]+-[0-9a-fA-F]+\s+([-rwxps]{4})\s+\S+\s+\S+\s+\d+\s*(.*)$")
METRICS = ("Size", "Rss", "AnonHugePages", "Shared_Hugetlb", "Private_Hugetlb",
           "ShmemPmdMapped", "FilePmdMapped")
EVENTS = ("tbu_tlb_cache_hit_rate", "tcu_tptw_cache_hit_rate", "tbu_ptw_pack_rate",
          "tbu_ptw_latency", "ummu_req_average_latency")


def mappings(lines):
    current = None
    seen = False
    for line in lines:
        header = HEADER.match(line)
        if header:
            seen = True
            if current is not None:
                yield current
            current = None
            perms, path = header.groups()
            name = path.removesuffix(" (deleted)")
            if name == "/memfd:datasystem" and perms.endswith("s"):
                current = {"kind": "ds_memfd"}
            elif perms == "rw-p" and (name in ("", "/anon_hugepage") or name.startswith("[anon:")):
                current = {"kind": "anonymous"}
        elif current is not None:
            key, _, value = line.partition(":")
            if key == "VmFlags":
                current["hugetlb"] = "ht" in value.split()
            elif key in METRICS or key in ("KernelPageSize", "MMUPageSize"):
                fields = value.split()
                if len(fields) == 2 and fields[1] == "kB" and fields[0].isdecimal():
                    current[key] = int(fields[0])
    if current is not None:
        yield current
    if not seen:
        raise ValueError("empty smaps")


def summarize(lines, pool_mib=None, require_memfd_mib=None):
    groups = {}
    for item in mappings(lines):
        if "Size" not in item or "KernelPageSize" not in item or "hugetlb" not in item:
            raise ValueError("incomplete mapping")
        kind = item["kind"]
        if kind == "anonymous":
            if pool_mib is None:
                if not item["hugetlb"]:
                    continue
                kind = "anonymous_hugetlb"
            elif item["Size"] < pool_mib * 1024:
                continue
            else:
                kind = "anonymous_exact" if item["Size"] == pool_mib * 1024 else "anonymous_larger"
        key = kind, item["KernelPageSize"], item.get("MMUPageSize"), item["hugetlb"]
        if key not in groups:
            groups[key] = dict(kind=kind, kernel_page_kib=key[1], mmu_page_kib=key[2], hugetlb=key[3],
                               mappings=0, totals_kib={name: 0 for name in METRICS})
        group = groups[key]
        group["mappings"] += 1
        totals = group["totals_kib"]
        for name in METRICS:
            totals[name] = totals[name] + item[name] if totals[name] is not None and name in item else None
    result = dict(status="ok", groups=list(groups.values()))
    if require_memfd_mib is not None:
        result["required_memfd_page_mib"] = require_memfd_mib
        found = [g for g in groups.values() if g["kind"] == "ds_memfd"]
        if not found:
            result["status"] = "memfd_absent"
        elif not all(g["hugetlb"] and g["kernel_page_kib"] == require_memfd_mib * 1024 for g in found):
            result["status"] = "memfd_page_mismatch"
    return result


def read_process(root, pid, pool_mib=None, require_memfd_mib=None):
    try:
        with (root / pid / "smaps").open(encoding="ascii", errors="replace") as src:
            return summarize(src, pool_mib, require_memfd_mib)
    except PermissionError:
        return {"status": "permission_denied"}
    except (FileNotFoundError, ProcessLookupError):
        return {"status": "process_or_smaps_unavailable"}
    except (OSError, ValueError):
        return {"status": "unreadable_or_incomplete"}


def read_number(path):
    try:
        text = path.read_text(encoding="ascii").strip()
        return int(text) if text.isdecimal() else None
    except (OSError, ValueError):
        return None


def pools(directory, global_pool=False):
    result = []
    for page in sorted(directory.glob("hugepages-*kB")):
        match = re.fullmatch(r"hugepages-([0-9]+)kB", page.name)
        if not match:
            continue
        entry = dict(page_kib=int(match[1]), total=read_number(page / "nr_hugepages"),
                     free=read_number(page / "free_hugepages"), surplus=read_number(page / "surplus_hugepages"))
        if global_pool:
            entry["reserved"] = read_number(page / "resv_hugepages")
        result.append(entry)
    return result


def inventory(root, ummu=False):
    result = dict(system=pools(root / "kernel/mm/hugepages", True), nodes={})
    for node in sorted((root / "devices/system/node").glob("node[0-9]*")):
        if re.fullmatch(r"node[0-9]+", node.name):
            result["nodes"][node.name] = pools(node / "hugepages")
    if ummu:
        result["ummu_advertised_events"] = {
            pmu.name: [event for event in EVENTS if (pmu / "events" / event).is_file()]
            for pmu in sorted((root / "bus/event_source/devices").glob("ummu_pmcg_*"))
            if re.fullmatch(r"ummu_pmcg_[0-9]+", pmu.name)
        }
    return result


class Parser(argparse.ArgumentParser):
    def error(self, message):
        super().error("invalid arguments, use --help for syntax")


def options(argv):
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--process", action="append", default=[], metavar="ALIAS=PID",
                        help="repeat per local process, PID may be self")
    parser.add_argument("--pool-mib", action="append", default=[], metavar="ALIAS=MIB",
                        help="show anonymous exact-size and larger candidates for this process")
    parser.add_argument("--require-memfd-mib", action="append", default=[], metavar="ALIAS=MIB",
                        help="require shared DataSystem HugeTLB mappings with this page size")
    parser.add_argument("--ummu", action="store_true", help="list advertised UMMU PMU events only")
    args = parser.parse_args(argv)
    for attr in ("process", "pool_mib", "require_memfd_mib"):
        specs = {}
        for pair in getattr(args, attr):
            alias, _, value = pair.partition("=")
            if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]{0,15}", alias) or alias in specs:
                parser.error("bad alias")
            if not re.fullmatch(r"[1-9][0-9]{0,9}", value) and not (attr == "process" and value == "self"):
                parser.error("bad value")
            if attr != "process" and alias not in args.process:
                parser.error("unknown alias")
            specs[alias] = value if attr == "process" else int(value)
        setattr(args, attr, specs)
    return args


def main(argv=None):
    args = options(argv)
    result = inventory(Path("/sys"), args.ummu)
    result["processes"] = {
        alias: read_process(Path("/proc"), pid, args.pool_mib.get(alias), args.require_memfd_mib.get(alias))
        for alias, pid in args.process.items()
    }
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return int(any(p["status"] != "ok" for p in result["processes"].values()))


if __name__ == "__main__":
    raise SystemExit(main())
