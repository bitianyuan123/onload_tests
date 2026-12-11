"""Exercise the native DataSystem SDK against two CPU workers on loopback."""

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, closing
from functools import partial
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
LOCAL, OWNER = "127.0.0.1", "127.0.0.2"


def executable(value):
    found = shutil.which(value)
    if found is None:
        raise argparse.ArgumentTypeError(f"executable not found: {value}")
    return Path(found).resolve()


def reserve_ports(hosts):
    with ExitStack() as stack:
        sockets = [stack.enter_context(closing(socket.socket())) for _ in hosts]
        for sock, host in zip(sockets, hosts, strict=True):
            sock.bind((host, 0))
        return [sock.getsockname()[1] for sock in sockets]


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def launch(stack, command, cwd, log, env=None):
    with log.open("ab") as output:
        process = subprocess.Popen(
            command, cwd=cwd, env=env, stdout=output, stderr=subprocess.STDOUT
        )
    stack.callback(stop, process)
    return process


def temporarily_unavailable(exc):
    return any(marker in str(exc).lower() for marker in ("not ready", "no routable workers"))


def wait_ready(process, probe, description, timeout=90, *, deadline=None):
    if deadline is None:
        deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        if process is not None and process.poll() is not None:
            raise RuntimeError(
                f"{process.args[0]} exited with {process.returncode} while waiting for {description}"
            )
        try:
            result = probe()
        except RuntimeError as exc:
            if not temporarily_unavailable(exc):
                raise
            last_error, result = exc, False
        if result:
            return result
        time.sleep(min(0.25, max(0, deadline - time.monotonic())))
    raise TimeoutError(f"timeout waiting for {description}") from last_error


def etcd_ready(url):
    try:
        with urlopen(url + "/health", timeout=2) as response:
            return json.load(response).get("health") in (True, "true")
    except (URLError, TimeoutError):
        return False


class WorkerStartupLog:
    def __init__(self, path, readiness):
        self.path = path
        self.readiness = readiness
        self.identity, self.offset = None, 0
        if path.is_file():
            stat = path.stat()
            self.identity, self.offset = (stat.st_dev, stat.st_ino), stat.st_size
        self.ready = self.joined = False
        self.trailing = b""

    def __call__(self):
        try:
            file = self.path.open("rb")
        except FileNotFoundError:
            return False
        with file:
            stat = os.fstat(file.fileno())
            identity = stat.st_dev, stat.st_ino
            if identity != self.identity or stat.st_size < self.offset:
                self.identity, self.offset, self.trailing = identity, 0, b""
            file.seek(self.offset)
            data = self.trailing + file.read()
            self.offset = file.tell()
            self.trailing = data[-32:]
        if self.readiness == "peer-readback":
            return b"Worker start success" in data
        self.ready |= b"WORKER_STARTUP state=READY" in data
        self.joined |= b"member_count=2" in data
        return self.ready and self.joined


def probe_store(config, role, owner, *, expected_id=None, process=None, deadline=None):
    from hisparse_onload import open_store

    if expected_id is None and owner != config["local"]:
        raise ValueError("Discover the worker's directory ID at its own endpoint first")
    store = open_store(dict(config, owner=owner, durable=False, namespace=f"readiness-{role}"))
    challenge = uuid4()

    def purge():
        store.purge_offline([challenge.hex])
        return True

    try:
        ref = store.put(challenge.hex, challenge.bytes)
        (size, locations), = store.locations([ref])
        if size != len(challenge.bytes) or len(locations) != 1:
            return False
        worker_id = locations[0]
        if not isinstance(worker_id, str) or not worker_id.strip():
            return False
        if expected_id is not None and worker_id != expected_id:
            return False
        with store.acquire_read(ref) as lease:
            if bytes(lease.view) != challenge.bytes:
                raise ValueError(f"{role} readiness read returned incorrect bytes")
        return worker_id
    finally:
        wait_ready(process, purge, f"purge of {role} probe {challenge.hex}", deadline=deadline)


def wait_for_store(process, config, role, owner, description, *, expected_id=None, timeout=90):
    deadline = time.monotonic() + timeout
    probe = partial(probe_store, config, role, owner, expected_id=expected_id,
                    process=process, deadline=deadline)
    return wait_ready(process, probe, description, deadline=deadline)


def probe_workers(configs, processes):
    ids = {}
    for role, process in processes.items():
        local = configs[role]["local"]
        ids[role] = wait_for_store(
            process, configs[role], role, local,
            f"{role} directory ID at {local}",
        )
    if ids["owner"] == ids["consumer"]:
        raise ValueError("Both worker endpoints report the same directory ID")
    for role, peer in (("owner", "consumer"), ("consumer", "owner")):
        wait_for_store(
            processes[role], configs[role], role, configs[peer]["local"],
            f"{role} cold read from {peer} directory ID {ids[peer]}", expected_id=ids[peer],
        )
    return ids


def start_workers(stack, worker, work, uds_dir, configs, etcd, durable, readiness):
    env = os.environ.copy()
    if "HISPARSE_WORKER_LIBRARY_PATH" in env:
        env["LD_LIBRARY_PATH"] = env["HISPARSE_WORKER_LIBRARY_PATH"]
    pending = []
    for role, config in configs.items():
        node = work / role
        endpoint = config["local"]
        address = f"{endpoint['host']}:{endpoint['port']}"
        startup = WorkerStartupLog(
            node / "logs" / "datasystem_worker.INFO.log", readiness
        )
        command = [
            worker,
            f"--etcd_address={etcd}",
            f"--worker_address={address}",
            "--shared_memory_size_mb=128",
            "--enable_urma=false",
            "--oc_thread_num=8",
            "--sc_thread_num=2",
            "--master_sc_thread_num=2",
            "--sc_scan_thread_num=2",
            "--remote_send_thread_num=2",
            "--l2_cache_delete_thread_num=2",
            "--rocksdb_background_threads=2",
            f"--unix_domain_socket_dir={uds_dir / role}",
            f"--log_dir={node / 'logs'}",
            f"--rocksdb_store_dir={node / 'rocks'}",
        ]
        if durable:
            command += [
                "--rocksdb_write_mode=sync",
                "--l2_cache_type=sfs",
                f"--sfs_path={work / 'sfs'}",
            ]
        process = launch(stack, command, node, work / f"{role}.log", env)
        pending.append((role, process, startup))
    for role, process, startup in pending:
        wait_ready(process, startup, f"{role} worker startup ({readiness})")
    processes = {role: process for role, process, _ in pending}
    return processes, probe_workers(configs, processes)


def test_sdk(work, owner_address, datasystem_source, extra_tests):
    test_dir = work / "tests" / "python"
    test_dir.mkdir(parents=True)
    service = work / "output" / "datasystem" / "service"
    service.mkdir(parents=True)
    (service / "worker_config.json").write_text(
        json.dumps({"worker_address": {"value": owner_address}})
    )
    sdk_tests = datasystem_source.resolve() / "tests" / "python"
    pythonpath = os.pathsep.join(
        filter(None, (str(sdk_tests), os.environ.get("PYTHONPATH")))
    )
    subprocess.run(
        [
            sys.executable,
            "-m",
            "unittest",
            "-v",
            "test_kv_cache_client.TestKVClientMethods.test_hisparse_immutable_owner_and_nested_refs",
            *extra_tests,
        ],
        cwd=test_dir,
        env=dict(os.environ, PYTHONPATH=pythonpath),
        check=True,
        timeout=90,
    )


def run_framework_checks(work, consumer_config, owner_id):
    cases = {
        "sglang": (
            ROOT / "sglang/test/manual/mem_cache/test_hisparse_datasystem_cpu.py",
            "TestHostOnload.test_prefill_prefix_decode_and_release",
            "TestHostOnload.test_prefix_publishers_keep_their_own_history",
        ),
        "vllm": (
            ROOT / "vllm/tests/v1/kv_connector/unit/test_hisparse_external_source.py",
            "TestExternalSource.test_cross_worker_prefix_indexer_and_sparse_decode",
            "TestExternalSource.test_concurrent_prefix_candidates",
        ),
    }
    inherited = [
        Path(entry).resolve()
        for entry in os.environ.get("PYTHONPATH", "").split(os.pathsep)
        if entry
    ]
    pythonpath = os.pathsep.join(
        str(path) for path in [ROOT, ROOT / "vllm", *inherited]
    )
    for framework, (script, *test_cases) in cases.items():
        config_path = work / f"{framework}.json"
        config = dict(
            consumer_config, namespace=f"{consumer_config['namespace']}-{framework}"
        )
        config_path.write_text(json.dumps(config))
        env = dict(
            os.environ,
            HISPARSE_DS_CONFIG=str(config_path),
            HISPARSE_TEST_DEVICE="cpu",
            HISPARSE_EXPECTED_OWNER_ID=owner_id,
            PYTHONPATH=pythonpath,
        )
        subprocess.run(
            [sys.executable, script, "-v", *test_cases],
            cwd=ROOT,
            env=env,
            check=True,
            timeout=180,
        )


def run_cluster(args, work, uds_dir, cluster):
    from onload_tests import prefix_race

    client_port, peer_port, local_port, owner_port = reserve_ports(
        [LOCAL, LOCAL, LOCAL, OWNER]
    )
    etcd = f"{LOCAL}:{client_port}"
    client_url, peer_url = f"http://{etcd}", f"http://{LOCAL}:{peer_port}"
    etcd_process = launch(
        cluster,
        [
            args.etcd,
            f"--data-dir={work / 'etcd-data'}",
            f"--listen-client-urls={client_url}",
            f"--advertise-client-urls={client_url}",
            f"--listen-peer-urls={peer_url}",
            f"--initial-advertise-peer-urls={peer_url}",
            f"--initial-cluster=default={peer_url}",
        ],
        work,
        work / "etcd.log",
    )
    wait_ready(etcd_process, lambda: etcd_ready(client_url), "etcd health")

    endpoints = {
        "owner": {"host": OWNER, "port": owner_port},
        "consumer": {"host": LOCAL, "port": local_port},
    }
    configs = {}
    (work / "sfs").mkdir()
    for role, endpoint in endpoints.items():
        (work / role).mkdir()
        config = {
            "local": endpoint,
            "owner": endpoints["owner"],
            "namespace": "local-smoke",
            "window_bytes": 8192,
            "durable": args.durable,
        }
        configs[role] = config
        (work / f"{role}.json").write_text(json.dumps(config))
    nodes = cluster.enter_context(ExitStack())
    workers, worker_ids = start_workers(
        nodes, args.worker, work, uds_dir, configs, etcd, args.durable, args.readiness
    )

    test_sdk(work, f"{OWNER}:{owner_port}", args.datasystem_source, args.sdk_test)

    def run(module, *flags):
        command = [
            sys.executable,
            "-m",
            f"onload_tests.{module}",
            "--backend=datasystem",
            "--device=cpu",
            *flags,
        ]
        subprocess.run(
            command,
            cwd=ROOT,
            env=dict(os.environ, HISPARSE_PROFILE="1"),
            check=True,
            timeout=180,
        )

    def phase(name, role, *options, run_id="smoke"):
        run(
            "two_host",
            f"--phase={name}",
            f"--config={work / (role + '.json')}",
            f"--run-id={run_id}",
            "--rows=8",
            "--width=32",
            "--pages=4",
            "--iterations=6",
            "--warmup=1",
            *options,
        )

    phase("prepare", "owner", f"--owner-id={worker_ids['owner']}")
    contested = prefix_race.prepare(configs["consumer"], configs["owner"])
    if args.durable:
        # Graceful shutdown removes the worker from the cluster and retires its metadata.
        for worker in workers.values():
            worker.kill()
        for worker in workers.values():
            worker.wait(timeout=15)
        nodes.close()
        _, worker_ids = start_workers(
            nodes, args.worker, work, uds_dir, configs, etcd, True, args.readiness
        )
    owner_id = worker_ids["owner"]
    placement = [f"--owner-id={owner_id}", f"--consumer-id={worker_ids['consumer']}"]
    # A recovered durable shard may have only an SFS copy before its first read.
    phase("check", "consumer", "--verify-all-shards", *([] if args.durable else placement))
    prefix_race.verify(configs["consumer"], contested)
    prefix_race.verify_interrupted_writer(
        configs["consumer"], work / "candidate-journal"
    )
    phase(
        "bench",
        "consumer",
        "--pattern=first-read",
        "--pages-per-step=3",
        "--bench-workload=attention",
        *placement,
    )
    run(
        "handoff",
        f"--config={work / 'consumer.json'}",
        f"--producer-config={work / 'owner.json'}",
        f"--owner-id={owner_id}",
    )
    phase("prepare", "consumer", *placement, run_id="from-consumer")
    phase(
        "check", "consumer", "--verify-all-shards", *placement, run_id="from-consumer"
    )
    phase("purge", "consumer", run_id="from-consumer")
    phase("purge", "consumer")
    if args.framework_checks:
        run_framework_checks(work, configs["consumer"], owner_id)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--worker", required=True, type=executable, help="DataSystem worker executable"
    )
    parser.add_argument(
        "--etcd", required=True, type=executable, help="etcd executable"
    )
    parser.add_argument(
        "--datasystem-source",
        type=Path,
        default=ROOT / "yuanrong-datasystem",
        help="source checkout matching the installed SDK and worker",
    )
    parser.add_argument(
        "--sdk-test",
        action="append",
        default=[],
        metavar="TEST_ID",
        help="additional unittest ID from the matching DataSystem tests/python checkout",
    )
    parser.add_argument(
        "--readiness",
        choices=("topology-log", "peer-readback"),
        default="topology-log",
        help="use peer-readback with workers that lack the two-member startup log",
    )
    parser.add_argument(
        "--durable",
        action="store_true",
        help="crash and restart both workers with their existing synchronous RocksDB and SFS",
    )
    parser.add_argument(
        "--framework-checks",
        action="store_true",
        help="run the SGLang and vLLM CPU prefill/prefix/decode integration tests against these workers",
    )
    parser.add_argument(
        "--log-dir",
        type=Path,
        help="retain logs and cluster files in a new run directory under this path",
    )
    args = parser.parse_args()
    with ExitStack() as cluster:
        if args.log_dir is None:
            work = Path(
                cluster.enter_context(tempfile.TemporaryDirectory(prefix="onload-"))
            )
        else:
            args.log_dir.mkdir(parents=True, exist_ok=True)
            work = Path(tempfile.mkdtemp(dir=args.log_dir.resolve(), prefix="onload-"))
        uds_dir = Path(
            cluster.enter_context(tempfile.TemporaryDirectory(prefix="onload-uds-"))
        )
        print(f"Cluster files: {work}", flush=True)
        run_cluster(args, work, uds_dir, cluster)


if __name__ == "__main__":
    main()
