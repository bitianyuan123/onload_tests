import io
import json
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import tempfile
from threading import Thread
import unittest

from onload_tests import request_timing as timing


def row():
    return dict(request_id=0, arrival_ns=0, send_ns=2_000_000, prompt_tokens=8, server_prompt_tokens=8, requested_tokens=3,
                status="OK", chunks=[[5_000_000, 1], [6_000_000, 1], [9_000_000, 1]], done_ns=10_000_000)


def client():
    return dict(schema=1, source="streaming_client", declared_mode="local", requests=[row()], workload_id="client")


def replay():
    return dict(status="OK", mode="local", workload=dict(requests=1, steps=3, context_rows=8),
                replay=dict(trace_id="trace", per_request=[dict(request_id=0, arrival_ms=0, token_ms=[4, 5, 7])]))


class RequestTimingTests(unittest.TestCase):
    def test_first_last_done_and_per_request_mean(self):
        r = timing.durations(row())
        self.assertEqual((r["dispatch_lag_ms"], r["ttft_ms"], r["scheduled_ttft_ms"], r["tpot_ms"]),
                         (2, 3, 5, 2))
        self.assertEqual((r["last_token_ms"], r["e2e_done_ms"], r["itl_ms"]), (7, 8, [1, 3]))

    def test_coalescing_and_short_outputs(self):
        grouped = {**row(), "chunks": [[5_000_000, 2], [9_000_000, 1]]}
        single = {**row(), "chunks": [[5_000_000, 1]]}
        report = timing.summarize([grouped, single, dict(status="ERROR")])
        self.assertEqual(report["coalesced_requests"], 1)
        self.assertEqual(report["errors"], 1)
        self.assertEqual(report["latency"]["single_token_chunk_itl_ms"]["samples"], 0)
        self.assertEqual(report["latency"]["tpot_ms"]["quantiles_ms"]["p99"], 2)
        self.assertEqual(report["latency"]["tpot_ms"]["samples"], 1)

    def test_pair_uses_arrival_to_last_token_excluding_done(self):
        result = timing.compare(client(), dict(returncode=0, run=replay()))
        d = result["service_minus_replay_by_request"]
        self.assertEqual([d[k]["quantiles_ms"]["p50"] for k in ("scheduled_ttft_ms", "scheduled_last_token_ms", "tpot_ms")],
                         [1, 2, 0.5])
        for field, value in (("requested_tokens", 7), ("prompt_tokens", 16), ("server_prompt_tokens", None), ("status", "ERROR"), ("arrival_ns", 1)):
            c = client()
            c["requests"][0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                timing.compare(c, replay())
        c = client()
        c["declared_mode"] = "required"
        with self.assertRaises(ValueError):
            timing.compare(c, replay())

    def test_holdout_predictions_use_only_baseline_residual_and_new_replay(self):
        control, target = replay(), replay()
        first, second = client(), client()
        for idx, (c, r) in enumerate(((first, control), (second, target))):
            c.update(run_id=str(idx), model="fixture", max_inflight=1)
            r.update(run_id=str(idx), device="cpu", shape={}, max_active=1, batch_size=1, io_workers=1)
        target["mode"] = second["declared_mode"] = "staged"
        target["replay"]["per_request"][0]["token_ms"] = [3, 4, 5]
        report = timing.validate_calibration(first, control, second, target)["metrics"]
        pred, error = report["scheduled_last_token_ms"]["predicted"], report["scheduled_last_token_ms"]["absolute_error"]
        self.assertEqual((pred["quantiles_ms"]["p99"], error["quantiles_ms"]["p99"]), (7, 2))
        second["requests"][0]["chunks"][-1][0] += 1_000_000
        again = timing.validate_calibration(first, control, second, target)["metrics"]["scheduled_last_token_ms"]
        self.assertEqual(again["predicted"], pred)
        self.assertEqual(again["absolute_error"]["quantiles_ms"]["p99"], 3)
        target["workload"]["layers"] = 7
        with self.assertRaises(ValueError):
            timing.validate_calibration(first, control, second, target)
        with self.assertRaises(ValueError):
            timing.validate_calibration(first, control, first, control)

    def test_bad_stream_has_no_usable_sample(self):
        for body in (b'data: {"choices":[{"index":0,"text":"x"}]}\n\n',
                     b'data: {"choices":[{"index":0,"token_ids":[3]}]}\n\n',
                     b'data: {"choices":[{"index":0,"finish_reason":"abort"}]}\n\ndata: [DONE]\n\n'):
            with self.subTest(body=body), self.assertRaises(ValueError):
                timing.read_stream(io.BytesIO(body), 0)
        with self.assertRaises(ValueError):
            timing.durations({**row(), "done_ns": 1})

    def test_live_sse_and_capture_workflow(self):
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                self.server.seen.append((self.path, payload["prompt"], payload["return_token_ids"]))
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(b': keepalive\r\n\r\n'
                                 b'data: {"choices":[{"index":0,"prompt_token_ids":[4,4,4,4,4,4,4,4],"token_ids":[]}]}\r\n\r\n'
                                 b'data: {"choices":[{"index":0,"token_ids":[1,2],"text":"private text"}]}\r\n\r\n'
                                 b'data: {"choices":[{"index":0,"token_ids":[3],"finish_reason":"length"}]}\r\n\r\n'
                                 b'data: {"choices":[],"usage":{"prompt_tokens":8,"completion_tokens":3}}\r\n\r\ndata: [DONE]\r\n\r\n')

            def log_message(self, *args):
                pass

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as httpd, tempfile.TemporaryDirectory() as dirname:
            httpd.seen = []
            thread = Thread(target=httpd.serve_forever, kwargs={"poll_interval": .01})
            thread.start()
            try:
                req = Path(dirname, "schedule.jsonl")
                out = Path(dirname, "client.json")
                req.write_text(json.dumps(dict(request_id=0, arrival_ms=0, max_tokens=3, prompt_token_ids=[4]*8)))
                with redirect_stdout(io.StringIO()):
                    rc = timing.main(["measure", "--endpoint", f"http://127.0.0.1:{httpd.server_port}/v1/completions",
                                      "--model", "fixture", "--requests", str(req), "--mode", "local", "--max-inflight",
                                      "1", "--output", str(out)])
                self.assertEqual(rc, 0)
                self.assertEqual(httpd.seen, [("/v1/completions", [4]*8, True)])
                self.assertNotIn("private text", out.read_text())
                captured = json.loads(out.read_text())
                self.assertEqual(captured["summary"]["coalesced_requests"], 1)
                self.assertEqual(timing.compare(captured, replay())["status"], "MATCHED_REQUEST_SHAPES")
            finally:
                httpd.shutdown()
                thread.join()


if __name__ == "__main__":
    unittest.main()
