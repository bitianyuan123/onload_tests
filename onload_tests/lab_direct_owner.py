"""Single-tenant Lab owner. A fresh endpoint and namespace are negotiated per session."""

import argparse
import json
from pathlib import Path
import socket
from threading import Event

from hisparse_onload import DrainError, open_store
from hisparse_onload.lab_control import secure
from hisparse_onload.lab_direct import PITCH, serve_session, settings


def owner_store(config, cfg, namespace):
    dst = config["owner"]
    return open_store(dict(config, local=dst, namespace=namespace, durable=False, integrity_mode="standard",
                           packed_intervals=False, rh2d_mode="staged", expected_owner_id=cfg["owner_id"],
                           window_bytes=settings(cfg)["max_pages"] * PITCH), host_only=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--direct-config", required=True, type=Path)
    parser.add_argument("--sessions", type=int, default=1)
    parser.add_argument("--local-owner", action="store_true", help="use the consumer node as DS owner for loopback")
    args = parser.parse_args()
    config = json.loads(args.config.read_text())
    cfg = json.loads(args.direct_config.read_text())
    if args.sessions < 1 or not cfg["owner_id"] or config.get("backend", "datasystem") != "datasystem":
        parser.error("supply a positive session count and an isolated B worker")
    if args.local_owner:
        config["owner"] = dict(config["local"])
    settings(cfg)
    with socket.create_server((cfg["host"], cfg["port"]), backlog=1) as server:
        print("LISTENING", flush=True)
        for i in range(args.sessions):
            raw, _ = server.accept()
            try:
                with raw, secure(raw, cfg, server=True) as sock:
                    serve_session(sock, cfg, lambda ns: owner_store(config, cfg, ns))
            except DrainError:
                print("QUARANTINED: stop submissions and isolate the peer before teardown", flush=True)
                Event().wait()
                raise
            print(f"DRAINED {i+1}", flush=True)


if __name__ == "__main__":
    main()
