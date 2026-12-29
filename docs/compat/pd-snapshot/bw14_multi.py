"""One or multiple processes, same native probe, contexts, workload and BW9 clock."""
import argparse
import ctypes
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from threading import Barrier

import bw5_native as native
from bw5_native import check
import bw9_matrix
from bw9_sync import aligned_windows


def vector(strings):
    return (ctypes.c_char_p * (len(strings)+1))(*(os.fsencode(s) for s in strings))


def invoke(module, task, ready):
    cmd, env, log = task
    check(cmd[:2] == ["taskset", "-c"], "expected a pinned context")
    cpus = {int(x) for x in cmd[2].split(",")}
    os.sched_setaffinity(0, cpus)
    check(os.sched_getaffinity(0) == cpus, "incomplete thread affinity")
    args = cmd[3:]
    envp = vector([k+"="+v for k,v in env.items() if k.startswith("HS_")])
    fd = os.open(log, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    fn = module.bw14_run
    fn.argtypes = [ctypes.c_int, ctypes.POINTER(ctypes.c_char_p), ctypes.POINTER(ctypes.c_char_p), ctypes.c_int]
    ready.wait(timeout=15)
    check(fn(len(args), vector(args), envp, fd) == 0, "native context failed")


def worker(tasks):
    binary = Path(tasks[0][0][3])
    mask = {int(cpu) for cmd, _, _ in tasks for cpu in cmd[2].split(",")}
    os.sched_setaffinity(0, mask)
    check(os.sched_getaffinity(0) == mask, "incomplete process affinity")
    # Load one liburma. Use different inodes to isolate only the perftest frontend's globals.
    if binary.name != "bw14_mock.so":
        ctypes.CDLL("liburma.so.0", mode=ctypes.RTLD_GLOBAL)
    with tempfile.TemporaryDirectory(dir=Path(tasks[0][2]).parent) as temp:
        modules = []
        for i, (cmd, _, _) in enumerate(tasks):
            check(cmd[3] == str(binary), "mixed binary group")
            path = Path(temp)/f"context-{i}.so"
            shutil.copyfile(binary, path)
            modules.append(ctypes.CDLL(str(path)))
            path.unlink()
        check(len({m._handle for m in modules}) == len(tasks), "shared perftest state")
        lifecycle = modules[0].bw14_lifecycle
        check(lifecycle(1) == 0, "process URMA initialization failed")
        ready = Barrier(len(tasks))
        with ThreadPoolExecutor(len(tasks)) as pool:
            list(pool.map(invoke, modules, tasks, [ready]*len(tasks)))
        check(lifecycle(0) == 0, "process URMA uninitialization failed")


def groups(items):
    ranks = {}
    return [ranks.setdefault(item, len(ranks)) for item in items]


def identify(folder, count, issuer):
    pids, tids, clocks, devices = [], set(), {}, []
    for i in range(count):
        log = (folder/f"local-{i}.log").read_text(errors="replace")
        rows = re.findall(r"^SPARSE_CONTEXT pid=(\d+) tid=(\d+) cpu_begin=(\d+) cpu_end=(\d+) device=(\d+)$",
                          log, re.M)
        check(len(rows) == 1, "missing or duplicate native context")
        pid, tid, first, last, device = map(int, rows[0])
        check(pid > 0 and tid > 0 and tid not in tids, "invalid native context thread")
        check((0 < first < last) if issuer else first == last == 0, "wrong process CPU window")
        clocks.setdefault(pid, []).append((first, last))
        pids.append(pid)
        tids.add(tid)
        devices.append(device)
    n = len(clocks)
    check(n in (1,count) and devices == groups(devices), "mixed context groups")
    result = dict(local_processes=n, local_contexts=count, process_groups=groups(pids),
                  device_groups=devices, process_model="single" if n == 1 else "split")
    if issuer:
        result["joint_process_cpu_ns"] = sum(max(y for x,y in spans)-min(x for x,y in spans)
                                              for spans in clocks.values())
    return result


def confirm(folder, report):
    info = identify(folder,report["flows"],report["issuer"])
    check(all(report.get(k)==v for k,v in info.items()), "changed process or device grouping")
    return info


def child_env(args, streams):
    env = {k:v for k,v in os.environ.items() if not k.startswith("HS_")}
    libraries = {(opts.get("HS_BW8_PROVIDER_SO"), opts.get("LD_LIBRARY_PATH")) for _,opts in streams}
    if not getattr(args, "private_provider", False) or args.side != "A":
        check(libraries == {(None, None)}, "unexpected private provider on stock endpoint")
        return env
    check(args.op == "read" and args.exclusive and
          all(opts.get("HS_BW8_EXCLUSIVE") == "1" for _,opts in streams), "exclusive READ required")
    check(len(libraries) == 1, "mixed private provider environments")
    (provider, search), = libraries
    check(provider and search and Path(provider).is_absolute() and
          Path(provider) == Path(search.split(":",1)[0])/"urma"/"liburma-udma.so", "missing or mismatched private provider")
    # native.run checks the private build. Its provider reads libc getenv, outside flow_getenv.
    env.update(LD_LIBRARY_PATH=search, HS_BW8_EXCLUSIVE="1")
    return env


class Launcher:
    def __init__(self, workers):
        self.workers = workers

    def describe(self, args, cfg):
        paths = args.paths.split(",")
        count = len(paths)
        check(args.op == "read" and args.route == "ctp" and 1 <= count <= 4 and
              (args.bw9_sync or count == 1) and not args.start, "use aligned raw CTP READ")
        check(args.perf == "off" and not args.provider_perf, "profile native threads separately")
        check(self.workers == "single" or count > 1, "split needs multiple contexts")
        self.devices = groups([cfg["paths"][p][0] for p in paths])
        self.count = count
        return dict(local_processes=1 if self.workers=="single" else count, local_contexts=count,
                    process_model=self.workers,device_groups=self.devices)

    def launch(self, args, streams, paths, procs):
        tasks = []
        env = child_env(args, streams)
        for i, (cmd, options) in enumerate(streams):
            options["HS_BW14_DEVICE"] = str(self.devices[i])
            tasks.append((cmd,options,str(paths[i])))
        for i, batch in enumerate([tasks] if self.workers == "single" else [[t] for t in tasks]):
            with (args.out/f"native-{i}.log").open("xb") as output, tempfile.TemporaryFile() as plan:
                plan.write(json.dumps(batch).encode())
                plan.seek(0)
                p = subprocess.Popen([sys.executable,"-B",__file__,"--native"],env=env,
                                     stdin=plan,stdout=output,stderr=subprocess.STDOUT,start_new_session=True)
                procs.append(p)

    def measured(self, args, report):
        info = identify(args.out,self.count,report["issuer"])
        check(info["process_model"] == self.workers and info["device_groups"] == self.devices,
              "observed grouping differs from requested")
        if report["issuer"] and self.count > 1:
            aligned = aligned_windows(args.out,report["config"],self.count,True)
            check(aligned["overlap"] > 0, "contexts never executed together")
            if args.stream:
                check(report["aggregate"]["global_issuer_fraction"] > 0,
                      "issuer threads never active together")
        return info


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__,allow_abbrev=False)
    parser.add_argument("--workers", choices=("single","split"), default="single")
    flags, rest = parser.parse_known_args(argv)
    args = bw9_matrix.plan(rest)
    args.binary = args.binary.resolve().with_name("bw14_multi.so")
    check(not json.loads(args.config.read_text()).get("bw9_sync"), "alignment is controlled by the matrix")
    if not args.plan_only:
        args.out.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    report = native.run(args,Launcher(flags.workers))
    result = dict(global_shape=bw9_matrix.totals(report["config"]))
    if args.plan_only:
        result.update(report)
        for key in ("buffer","pool"):
            result[key+"_per_context"] = result[key+"_per_process"]
            result[key+"_per_process"] *= report["flows"] // report["local_processes"]
    else:
        result.update({k:report[k] for k in ("issuer","shape_sha256","local_processes","local_contexts",
                                             "process_model","device_groups","process_groups")})
        if report["issuer"]:
            result.update(series_GBps=report["aggregate"]["series_GBps"],
                          joint_process_cpu_ns=report["joint_process_cpu_ns"])
            if args.bw9_sync:
                result["aligned"] = aligned_windows(args.out,report["config"],report["flows"],True)
                (args.out/".bw9-sync").unlink()
    print(json.dumps(result,separators=(",",":")))


if __name__ == "__main__":
    os.umask(0o077)
    if sys.argv[1:] == ["--native"]:
        worker(json.load(sys.stdin))
    else:
        main(sys.argv[1:])
