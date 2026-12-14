"""Bracket one isolated worker workload with fresh DataSystem resource-log counters."""

import argparse
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time


NAMES = ("mem_hit_num", "disk_hit_num", "l2_hit_num", "remote_hit_num", "miss_num")


def snapshot(line):
    obj = json.loads(line)
    if obj.get("event") != "resource_snapshot" or "oc_hit_num" not in obj.get("metrics", {}):
        return None
    counters = {k: obj["metrics"]["oc_hit_num"][k] for k in NAMES}
    if any(type(x) is not int or x < 0 for x in counters.values()):
        raise ValueError("invalid worker cache counters")
    return {"time": obj["time"], "counters": counters}


def delta(before, after):
    if datetime.fromisoformat(after["time"]) <= datetime.fromisoformat(before["time"]):
        raise ValueError("worker samples must be ordered")
    change = {k: after["counters"][k] - before["counters"][k] for k in NAMES}
    if min(change.values()) < 0:
        raise ValueError("worker counters reset during observation")
    total = sum(change.values())
    return {"delta": change, "total": total, "mem_fraction": change["mem_hit_num"] / total if total else None}


def writer_identity(path, pids):
    st = path.stat()
    writers = []
    for pid in set(pids):
        proc = Path("/proc") / str(pid)
        for fd in (proc / "fd").iterdir():
            try:
                opened = fd.stat()
                if (opened.st_dev, opened.st_ino) != (st.st_dev, st.st_ino):
                    continue
                info = (proc / "fdinfo" / fd.name).read_text().splitlines()
                flags = next(x.split()[1] for x in info if x.startswith("flags:"))
                if int(flags, 8) & os.O_ACCMODE == os.O_RDONLY:
                    continue
            except FileNotFoundError:
                continue
            start = (proc / "stat").read_text().rsplit(")", 1)[1].split()[19]
            writers.append((pid, start))
            break
    if len(writers) != 1:
        raise ValueError("expected exactly one supplied worker PID with this resource log open for writing")
    value = (Path("/proc/sys/kernel/random/boot_id").read_text().strip(), writers[0], st.st_dev, st.st_ino)
    return hashlib.sha256(repr(value).encode()).hexdigest()


def fresh_sample(path, timeout):
    boundary = time.time()
    deadline = time.monotonic() + timeout
    with path.open("rb") as stream:
        stream.seek(0, os.SEEK_END)
        while time.monotonic() < deadline:
            pos = stream.tell()
            line = stream.readline()
            if line.endswith(b"\n"):
                record = snapshot(line)
                if record and datetime.fromisoformat(record["time"]).timestamp() >= boundary:
                    return record
                continue
            stream.seek(pos)
            time.sleep(.2)
    raise TimeoutError("no fresh oc_hit_num sample; check the writer, log rotation, interval and worker timezone")


def observe(path, pids, timeout, run):
    worker = writer_identity(path, pids)
    before = fresh_sample(path, timeout)
    rc = run()
    after = fresh_sample(path, timeout)
    if worker != writer_identity(path, pids):
        raise ValueError("worker incarnation or log file changed")
    return rc, dict(worker_log_id=worker, before=before, after=after, **delta(before, after))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--worker-pid", action="append", type=int, required=True)
    parser.add_argument("--timeout-s", type=float, default=90)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    a = parser.parse_args(argv)
    if len(a.command) < 2 or a.command[0] != "--" or a.timeout_s <= 0:
        parser.error("supply a positive timeout and -- COMMAND [ARGS]")
    rc, report = observe(a.log, a.worker_pid, a.timeout_s, lambda: subprocess.run(a.command[1:]).returncode)
    a.out.write_text(json.dumps(dict(returncode=rc, **report), indent=2) + "\n")
    return rc


if __name__ == "__main__":
    sys.exit(main())
