import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from bw20_runtime import cases
from bw22_pool import ARMS, PIN, SHM, audit, parse_flags, snapshot


def argv(size):
    return (
        f"datasystem_worker\0--key=private-string\0--{SHM}={size}\0--{PIN}\0"
        "32768\0"
        "--enable_urma=true\0--urma_register_whole_arena=1\0--enable_huge_tlb=false\0"
    ).encode()


class WorkerTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.proc = self.root / "123"
        self.proc.mkdir()
        exe = self.root / "datasystem_worker"
        exe.write_bytes(b"worker")
        (self.proc / "exe").symlink_to(exe)

    def test_explicit(self):
        self.assertEqual(parse_flags(argv(32768))[PIN], 32768)
        for data in (
            argv(0),
            argv(1) + b"--shared_memory_size_mb=2\0",
            argv(2).replace(b"=true", b"=0"),
            b"worker\0--flagfile=test\0",
        ):
            with self.assertRaises(ValueError):
                parse_flags(data)

    def test_snapshot_privacy(self):
        (self.proc / "cmdline").write_bytes(argv(8192))
        folder = self.root / "small-A"
        snapshot(folder, "A", 123, proc=self.root)
        result = (folder / "A.json").read_text()
        self.assertNotIn("private", result)
        self.assertNotIn(str(self.root), result)
        self.assertEqual(json.loads(result)["flags"][SHM], 8192)
        with self.assertRaises(FileExistsError):
            snapshot(folder, "A", 123, proc=self.root)

    @patch("bw20_report.metrics", side_effect=lambda doc, c: {"mode": c.mode})
    def test_control(self, _):
        tick = 100
        for arm in ARMS:
            folder = self.root / arm
            for role in ("A", "B"):
                size = 12288 if arm == "small-" + role else 32768
                (self.proc / "cmdline").write_bytes(argv(size))
                snapshot(folder, role, 123, proc=self.root)
            out = folder / "rt-pool"
            out.mkdir()
            for c in cases("pool", local_mib=32768):
                doc = dict(
                    group="pool",
                    builds={k: "a" * 40 for k in ("ONLOAD", "VLLM", "DS_B089")},
                    torch="version",
                    device="cuda",
                    runtime_sha="b" * 64,
                    settings={},
                    budget={"local_mib": 32768},
                    trace="digest",
                    start=tick,
                    stop=tick + 1,
                    samples=[{"misses_by_request": [3]}],
                )
                case_path = out / (c.key() + ".json")
                case_path.write_text(json.dumps(doc))
                tick += 2
        with patch("builtins.print"):
            audit(self.root, 32768, "packed")
            self.assertEqual(len((self.root / "pool.csv").read_text().splitlines()), 16)
            saved = case_path.read_text()
            for key, value in (("trace", "changed"), ("settings", {"depth": "2"}), ("start", 100)):
                case_path.write_text(json.dumps(dict(doc, **{key: value})))
                with self.assertRaises(ValueError):
                    audit(self.root, 32768, "packed")
            case_path.write_text(saved)
            path = self.root / "small-A" / "A.json"
            saved = path.read_text()
            for key, value in ((SHM, 32768), (PIN, 13000), ("worker_sha256", "c" * 64)):
                item = json.loads(path.read_text())
                if key == "worker_sha256":
                    item[key] = value
                else:
                    item["flags"][key] = value
                path.write_text(json.dumps(item))
                with self.assertRaises(ValueError):
                    audit(self.root, 32768, "packed")
                path.write_text(saved)
            case_path.unlink()
            with self.assertRaises(ValueError):
                audit(self.root, 32768, "packed")
