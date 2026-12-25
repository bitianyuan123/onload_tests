"""Run the installed adapters in isolated processes. Keep host credentials out of result files."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

PHASES = {
    "probe": (0, 0, 1, "strict"),
    "smoke": (12, 2, 1, "strict"),
    "paired": (128, 8, 3, "light"),
    "rollover": (260, 8, 1, "strict"),
}


def conditions(path):
    config = json.loads(path.read_text(encoding="utf-8"))
    if config.get("integrity_mode") != "standard" or "host_cache" in config:
        raise ValueError("use explicit standard integrity and no host_cache in this matrix")
    if config.get("native_read_trusted", False) is not False:
        raise ValueError("keep trust disabled in the base configuration and opt in using --trusted-client")
    if "client_options_file" in config:
        config["client_options_file"] = str(Path(config["client_options_file"]).resolve(strict=True))
    if not config.get("namespace"):
        raise ValueError("missing dedicated test namespace")
    return config


def run(args):
    steps, warmup, rounds, check = PHASES[args.phase]
    if args.phase == "rollover" and args.writeback != "append":
        raise ValueError("rollover needs append")
    config = conditions(args.config)
    scripts = args.lab.resolve(strict=True) / "scripts"
    probe = args.phase == "probe"
    modes = ["worker"] if probe or args.native_only else ["off", "worker"]
    if args.trusted_client:
        modes.append("client")
    if not probe:
        for name in ("HS_NATIVE_ONLOAD_ROOT", "HS_NATIVE_SDK_ROOT", "HS_NATIVE_FRAMEWORK_ROOT"):
            if not os.environ.get(name):
                raise ValueError(f"set {name} to the expected installation")
    env = os.environ.copy()
    for key, value in (("HISPARSE_SCOPED_READS", "1"), ("HISPARSE_PROFILE", "1"),
                       ("HISPARSE_READ_POLICY", "exact")):
        env.setdefault(key, value)
    if env["HISPARSE_PROFILE"] != "1" or env["HISPARSE_READ_POLICY"] != "exact":
        raise ValueError("paired campaign requires exact reads and profiling counters")
    if "off" in modes and env.get("HISPARSE_DS_MAP_REQUIRED") == "1":
        raise ValueError("ordinary Get may use payloads; compare required mappings with --native-only")
    out = args.output.resolve()
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    results = {m: [] for m in modes}
    sequence = []
    with TemporaryDirectory(prefix="native-config-") as temp:
        private = Path(temp) / "job.json"
        for i in range(rounds):
            order = modes[i % len(modes):] + modes[:i % len(modes)]
            for mode in order:
                job = dict(config, namespace=config["namespace"] + "-" + uuid4().hex,
                           native_read_trusted=mode == "client")
                private.write_text(json.dumps(job), encoding="utf-8")
                result = out / f"{mode}-{i + 1}.json"
                command = [sys.executable, str(scripts / ("native_read_probe.py" if probe else "native_read.py")),
                           "--mode", mode, "--config", str(private), "--output", str(result)]
                if not probe:
                    command += ["--framework", args.framework, "--device", args.device,
                                "--steps", str(steps), "--warmup", str(warmup),
                                "--requests", str(args.requests), "--check", check, "--writeback", args.writeback]
                    if args.capture_steps:
                        command.append("--capture-steps")
                sequence.append(result.name)
                (out / "order.json").write_text(json.dumps(sequence), encoding="utf-8")
                subprocess.run(command, cwd=scripts.parent, env=env, check=True)
                if json.loads(result.read_text(encoding="utf-8")).get("status") != "pass":
                    raise RuntimeError(f"missing success for {result.name}")
                results[mode].append(str(result))
    if not probe:
        for i, mode in enumerate(modes):
            for candidate in modes[i + 1:]:
                with (out / f"{mode}-vs-{candidate}.json").open("x", encoding="utf-8") as stream:
                    subprocess.run([sys.executable, str(scripts / "native_read_compare.py"),
                                    "--baseline", *results[mode], "--candidate", *results[candidate]],
                                   stdout=stream, cwd=scripts.parent, env=env, check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=PHASES)
    parser.add_argument("--lab", type=Path, required=True)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--framework", choices=("vllm", "sglang"), default="vllm")
    parser.add_argument("--device", default="cuda:0")
    parser.add_argument("--requests", type=int, default=4)
    parser.add_argument("--writeback", choices=("frozen", "append"), default="append")
    parser.add_argument("--trusted-client", action="store_true")
    parser.add_argument("--native-only", action="store_true")
    parser.add_argument("--capture-steps", action="store_true")
    run(parser.parse_args())
