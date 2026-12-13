import os
import shlex
import sys
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().with_name("field_scope.sh")


class TestFieldScope(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.record = root / "scope.argv"
        fake = root / "systemd-run"
        fake.write_text('#!/bin/bash\nprintf "%s\\0" "$@" > "$ARG_RECORD"\nexit "${STUB_RC:-0}"\n')
        fake.chmod(0o700)
        hook = root / "test worker hook"
        hook.write_text("#!/bin/bash\nexit 93\n")
        hook.chmod(0o700)
        self.env = {
            "PATH": str(root) + os.pathsep + os.defpath,
            "ARG_RECORD": str(self.record),
            "HS_MEMORY_MAX_BYTES": "134217728",
            "HS_A_WORKER_START": str(hook),
            "HS_A_WORKER_FINISH": str(hook),
        }

    def invoke(self, args, **overrides):
        return subprocess.run(["bash", str(SCRIPT), *args], env={**self.env, **overrides},
                              capture_output=True, check=False)

    def test_shell_syntax(self):
        subprocess.run(["bash", "-n", str(SCRIPT)], check=True)

    def test_scope_limits_child_arguments_and_exit_code(self):
        command = ["/opt/test bin/python", "-m", "onload_tests.route_matrix", "run",
                   "--out", "results with spaces", "a\nb", "", "$(literal)"]
        result = self.invoke(command, STUB_RC="42")
        self.assertEqual(result.returncode, 42, result.stderr)
        argv = self.record.read_bytes().split(b"\0")
        self.assertEqual(argv, [os.fsencode(v) for v in
                                ["--scope", "--quiet", "-p", "MemoryMax=134217728",
                                 "-p", "MemorySwapMax=0", str(SCRIPT), "--inside", *command]] + [b""])

    def test_bad_inputs_are_rejected_before_launch(self):
        for args, settings in (([], {}), (["test"], {"HS_MEMORY_MAX_BYTES": "0"}),
                               (["test"], {"HS_MEMORY_MAX_BYTES": "1G"}),
                               (["test"], {"HS_A_WORKER_START": "relative"}),
                               (["test"], {"HS_A_WORKER_FINISH": str(self.record)}),
                               (["test"], {"HS_A_WORKER_START": ""})):
            with self.subTest(args=args, settings=settings):
                self.assertNotEqual(self.invoke(args, **settings).returncode, 0)
                self.assertFalse(self.record.exists())


class TestCaptureInScope(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.group = self.root / "bounded test scope"
        self.group.mkdir()
        (self.group / "memory.max").write_text("2048\n")
        (self.group / "memory.swap.max").write_text("0\n")
        self.finish_record = self.root / "finish.log"
        self.argv_file = self.root / "child.argv"

        def hook(name, script):
            path = self.root / name
            path.write_text("#!/bin/bash\nset -eu\n" + script)
            path.chmod(0o700)
            return str(path)

        self.child = hook("child", 'printf "%s\\0" "$@" > "$CHILD_ARGV"\nexit "${CHILD_RC:-0}"\n')
        start = hook("start", 'printf "%s" "$PIDS" > "$1"\n'
                     'if [[ -v CONSUMER ]]; then printf "%s" "$CONSUMER" > "$2"; fi\nexit "${START_RC:-0}"\n')
        finish = hook("finish", 'printf "%s\\n" "$1" "$2" > "$FINISH_RECORD"\nexit "${FINISH_RC:-0}"\n')
        self.env = dict(PATH=os.defpath, TMPDIR=tmp.name, HS_MEMORY_MAX_BYTES="2048",
                        HS_A_WORKER_START=start, HS_A_WORKER_FINISH=finish, CHILD_ARGV=str(self.argv_file),
                        FINISH_RECORD=str(self.finish_record), PIDS="33\n44",
                        PYTHONPATH=str(SCRIPT.parents[1]))

    def inside(self, args, **extra):
        return subprocess.run(["bash", "-c", 'source "$1"; shift; capture_in_scope "$@"', "test", str(SCRIPT),
                               str(self.group), *args], env={**self.env, **extra}, capture_output=True)

    def assert_finish(self, status, cleaned=True):
        path, rc = self.finish_record.read_text().splitlines()
        self.assertEqual(int(rc), status)
        self.assertEqual(Path(path).is_file(), not cleaned)
        self.assertEqual(Path(path).parent.is_dir(), not cleaned)

    def test_actual_route_matrix_uses_dynamic_or_fixed_worker_id(self):
        for overrides, expected in (({}, "fixed-A"), ({"CONSUMER": "fresh-uuid\n"}, "fresh-uuid")):
            with self.subTest(overrides=overrides):
                result = self.inside([sys.executable, "-S", "-m", "onload_tests.route_matrix", "run",
                                      "--out", str(self.root/"out"), "--cell", "split", "--phase", "check",
                                      "--mode", "required", "--owner-id", "B", "--consumer-id", "fixed-A",
                                      "--config", str(self.root/"cfg"), "--environment-id", "test",
                                      "--deployment-manifest", "manifest", "--evidence-key-file", "key",
                                      "--print-command"], **overrides)
                self.assertEqual(result.returncode, 0, result.stderr)
                argv = shlex.split(result.stdout.decode())
                self.assertEqual(argv[argv.index("--consumer-id") + 1], expected)
                self.assertEqual(argv[argv.index("--cgroup") + 1], str(self.group))
                self.assertEqual([argv[i+1] for i,v in enumerate(argv) if v == "--a-worker-pid"], ["33", "44"])
                self.assert_finish(0)

    def test_failed_child_or_partial_start_is_cleaned(self):
        result = self.inside([self.child, "capture"], START_RC="27")
        self.assertEqual(result.returncode, 27)
        self.assertFalse(self.argv_file.exists())
        self.assert_finish(27)
        result = self.inside([self.child, "capture"], CHILD_RC="77")
        self.assertEqual(result.returncode, 77)
        self.assertTrue(self.argv_file.exists())
        self.assert_finish(77)

    def test_invalid_worker_ids_or_pids_skip_capture(self):
        for overrides in ({"CONSUMER": ""}, {"CONSUMER": "one\ntwo\n"}, {"CONSUMER": "--override"},
                          {"CONSUMER": "   "}, {"PIDS": "33\n-4"}, {"PIDS": ""}):
            with self.subTest(overrides=overrides):
                result = self.inside([self.child, "capture"], **overrides)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.argv_file.exists())
                self.assert_finish(result.returncode)

    def test_finish_failure_preserves_reconciliation_files(self):
        result = self.inside([self.child, "capture"], CONSUMER="fresh-id", FINISH_RC="9")
        self.assertNotEqual(result.returncode, 0)
        self.assert_finish(0, cleaned=False)
        pids = Path(self.finish_record.read_text().splitlines()[0])
        self.assertIn(os.fsencode(pids), result.stderr)
        self.assertEqual(pids.with_name("consumer.id").read_text(), "fresh-id")

    def test_limits_checked_before_start(self):
        result = self.inside([self.child], HS_MEMORY_MAX_BYTES="2047")
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.finish_record.exists())
        self.assertFalse(self.argv_file.exists())
        (self.group / "memory.swap.max").write_text("max")
        result = self.inside([self.child])
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.finish_record.exists())


if __name__ == "__main__":
    unittest.main()
