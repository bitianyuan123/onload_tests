import json
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

import bw25_capacity as cap
import bw26_memory as memory
from bw20_runtime_backend import capacity_host_pool
from bw22_pool import PIN, SHM


def args(**kwargs):
    return SimpleNamespace(
        control=26,
        limit_mib=16384,
        local_mib=7168,
        remote_mib=32768,
        seed=3037,
        local_batch=64,
        pinned_batch=128,
        allocator="vllm",
        **kwargs,
    )


def create(group, version):
    group.mkdir()
    values = (
        {
            "memory.stat": "anon 512\nfile 768\nshmem 128\n",
            "memory.max": 16384 << 20,
            "memory.current": 1280,
            "memory.peak": 2048,
            "memory.events": "oom 0\noom_kill 0\n",
            "memory.swap.max": 0,
            "memory.swap.current": 0,
            "hugetlb.1GB.current": 0,
            "hugetlb.1GB.rsvd.current": 4096,
        }
        if version == 2
        else {
            "memory.stat": "rss 512\ncache 768\nshmem 128\nswap 0\n",
            "memory.oom_control": "under_oom 0\noom_kill 0\n",
            "memory.failcnt": 7,
            "memory.limit_in_bytes": 16384 << 20,
            "memory.memsw.limit_in_bytes": 16384 << 20,
            "memory.usage_in_bytes": 1280,
            "memory.max_usage_in_bytes": 2048,
            "memory.swappiness": 0,
        }
    )
    for key, value in values.items():
        (group / key).write_text(str(value))
    return memory.group_state(group)


class TestCapacity(unittest.TestCase):
    def test_memory_events(self):
        with TemporaryDirectory() as tmp:
            for v in (1, 2):
                group = Path(tmp) / str(v)
                s = create(group, v)
                self.assertEqual(s["version"], v)
                self.assertEqual(s["stat"]["anon"], 512)
                self.assertEqual(s["stat"]["shmem"], 128)
                self.assertEqual(s["hugetlb"], 0)
                if v == 1:
                    self.assertEqual(s["events"]["v1_failcnt"], 7)
                    self.assertNotIn("oom", s["events"])
                s.update(processes={"D": dict(HugetlbPages=0, VmSwap=0, AnonHugePages=1 << 30)})
                cap.validate(s, args(), "pinned")
                for bad in [
                    dict(swap=1),
                    dict(hugetlb=1),
                    dict(events=dict(s["events"], oom_kill=1)),
                    dict(processes={"D": dict(HugetlbPages=1, VmSwap=0)}),
                ]:
                    with self.assertRaises(RuntimeError):
                        cap.validate(dict(s, **bad), args(), "pinned")
                s["processes"]["A"] = s["processes"]["D"]
                s.update(worker=123, flags={PIN: 7168, SHM: 7168, "enable_huge_tlb": False})
                cap.validate(s, args(), "mixed")
                s["flags"][PIN] = 32
                with self.assertRaisesRegex(RuntimeError, "pool"):
                    cap.validate(s, args(), "mixed")

    def test_host_registration_and_cleanup(self):
        t = Mock()
        v = Mock()
        obj, pin = Mock(nbytes=1024), Mock(nbytes=4096)
        t.empty.return_value = obj
        v.allocate_pinned_host_pool.return_value = (obj, pin)
        v.release_pinned_state.side_effect = lambda pending: pending.pop()
        with patch.dict(sys.modules, {"torch": t, "vllm.v1.hisparse.runtime": v}):
            for allocator in ("torch", "vllm"):
                stages, info = [], {}
                with self.assertRaisesRegex(ValueError, "injected"):
                    with capacity_host_pool(1024, allocator, info, stages.append) as pool:
                        self.assertIs(pool[1], pin if allocator == "vllm" else None)
                        raise ValueError("injected")
                self.assertEqual(stages, ["before_allocate", "after_allocate"])
                self.assertEqual(info["allocation"]["allocator"], allocator)
            v.release_pinned_state.assert_called_once()
            t.empty.assert_called_once_with(1024, dtype=t.uint8, device="cpu", pin_memory=True)
            v.release_pinned_state.side_effect = None
            with self.assertRaisesRegex(RuntimeError, "not released"):
                with capacity_host_pool(1024, "vllm", {}):
                    pass

    def test_oom_does_not_overclaim(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            group = root / "bw26-trial"
            before = create(group, 1)
            (group / "memory.oom_control").write_text("under_oom 0\n")
            after = memory.group_state(group)
            after["events"]["v1_failcnt"] += 3
            self.assertEqual(memory.failure_report(before, after, -9)["reason"], "sigkill_unattributed")
            after["events"]["oom_kill"] = 2
            self.assertEqual(memory.failure_report(before, after, -9)["reason"], "group_oom_kill_observed")

    def test_failed_child_leaves_evidence(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            group = root / "bw26-trial"
            create(group, 1)
            a = args(action="probe", cgroup=group)

            def die(command, **kwargs):
                self.assertEqual(command[2], "exec")
                self.assertEqual(command[-1], "--probe-sample")
                (group / "memory.oom_control").write_text("under_oom 0\noom_kill 1\n")
                raise subprocess.CalledProcessError(-9, command)

            with (
                patch.object(subprocess, "run", side_effect=die),
                self.assertRaises(subprocess.CalledProcessError),
            ):
                cap.launch_waves(root, "pinned", list(cap.cases(a, "pinned"))[:1], [], a)
            self.assertFalse((root / "pinned.waves.json").exists())
            self.assertEqual(
                json.loads((root / "pinned.failure.jsonl").read_text())["event_delta"]["oom_kill"], 1
            )

    def test_allocator_proof(self):
        c = next(cap.cases(args(), "pinned"))
        n = c.footprint()["pinned"]
        allocation = dict(allocator="vllm", bytes=n, registered_bytes=(n + 4095) // 4096 * 4096)
        cap.verify_pool(allocation, c, "vllm")
        with self.assertRaisesRegex(RuntimeError, "registered|registration"):
            cap.verify_pool(dict(allocation, registered_bytes=n - 1), c, "vllm")

    def test_wave_clock_and_queue(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            a = args(out=root)
            t = 0
            for mode in cap.MODES:
                folder = root / mode
                folder.mkdir()
                ledger = []
                for c in cap.cases(a, mode):
                    pinned = mode == "pinned"
                    state = dict(
                        version=2,
                        swap=0,
                        swap_max=0,
                        group_id=1 if pinned else 2,
                        current=12 << 30,
                        peak=13 << 30,
                        stat=dict(anon=12 << 30, shmem=0),
                        limit=16 << 30,
                        hugetlb=0,
                        events=dict(oom=0, oom_kill=0),
                        processes={"D": dict(VmSwap=0, HugetlbPages=0)},
                    )
                    info = dict(probe=False, drain_cpu_ns=1, memory=[state] * 3)
                    if pinned:
                        n = c.footprint()["pinned"]
                        info.update(
                            allocation=dict(
                                allocator="vllm", bytes=n, registered_bytes=(n + 4095) // 4096 * 4096
                            )
                        )
                    else:
                        state.update(flags={PIN: 7168, SHM: 7168, "enable_huge_tlb": False}, worker=7)
                        state["processes"]["A"] = state["processes"]["D"]
                    doc = dict(
                        case=vars(c),
                        group="capacity",
                        start=t + 2,
                        stop=t + 7,
                        info=info,
                        replay_ns=5,
                        samples=[dict(misses_by_request=[1] * c.batch)] * 128,
                        device="gpu",
                        torch=1,
                        runtime_sha=2,
                        builds={},
                        settings={},
                        cpu_placement={},
                        budget={},
                    )
                    (folder / (c.key() + ".json")).write_text(json.dumps(doc))
                    ledger.append(
                        dict(
                            key=c.key(),
                            begin=t + 1,
                            end=t + 9,
                            begin_mono=t + 100,
                            end_mono=t + 108,
                            control_after=state,
                            observed=dict(samples=3, peak=12 << 30, swap=0, hugetlb=0),
                        )
                    )
                    t += 10
                (root / (mode + ".waves.json")).write_text(json.dumps(ledger))
            expected = dict(wall_ns=3, drain_ns=1, process_cpu_ns=2, evidence={})
            with patch.object(cap, "summarize", return_value=expected):
                report = cap.audit(a)
                self.assertEqual(report["modes"]["local"]["process_total_ms"], 38 / 1e6)
                self.assertEqual(report["modes"]["local"]["queue_p99_ms"], 30 / 1e6)
                self.assertEqual(report["modes"]["local"]["process_gap_ms"], 6 / 1e6)
                ledger[0]["observed"]["swap"] = 1
                (root / "mixed.waves.json").write_text(json.dumps(ledger))
                with self.assertRaisesRegex(RuntimeError, "memory observation"):
                    cap.audit(a)
