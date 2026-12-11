"""Run the two-request CPU contract example from the workspace root."""

import json

from .framework import CacheFormat, DecodeStep, PADDING, PageData, Request
from .pool import Pool


def example_page(_page: int, tokens: tuple[int, ...]) -> PageData:
    # A token t stands for the two KV bytes [t, t+1]. The indexer is a second
    # required shard so that a KV-only commit cannot produce a prefix hit.
    kv = bytes(value for token in tokens for value in (token, token + 1))
    return PageData(kv, bytes(tokens))


def run_demo() -> dict:
    layout = CacheFormat("tenant-1", "mock-model-v1")
    prompt = (0x10, 0x12, 0x20, 0x22, 0x30, 0x32)
    local_key_prefix = layout.page_keys(prompt)[0] + "."
    pool = Pool(window_bytes=4, placement=lambda key: (
        "local" if key.startswith(local_key_prefix) else "remote"
    ))
    producer = Request(pool, "request-1", prompt, layout)
    consumer = Request(pool, "request-2", (0x10, 0x12, 0x20, 0x22, 0x40, 0x42), layout)
    try:
        cold_prefix = producer.match_prefix()
        written = producer.prefill_remaining(example_page)
        producer.close()
        reused = consumer.match_prefix()
        computed = consumer.prefill_remaining(example_page)
        before = pool.remote_read_bytes
        step = DecodeStep(consumer, [3, 0, 3, PADDING], {3: 7, 0: 2}, hot_slots=8)
        timeline = []

        def observe(stage: str, page: int) -> None:
            timeline.append({"stage": stage, "page": page, "window_bytes": pool.window_used,
                             "attention_ready": step.state == "ready"})

        step.run(observe)
        timeline.append({"stage": "attention_ready", "window_bytes": pool.window_used,
                         "attention_ready": step.state == "ready"})
        indices = list(step.attention_indices())
        rows = [row.hex(" ") if row is not None else None for row in step.attention_rows()]
        if (cold_prefix, written, reused, computed) != (0, 3, 4, 1):
            raise RuntimeError("incorrect prefix or prefill work")
        if indices != [7, 2, 7, PADDING] or rows != ["22 23", "10 11", "22 23", None]:
            raise RuntimeError("onloaded rows differ from the full-local oracle")
        return {
            "producer": producer.request_id,
            "consumer": consumer.request_id,
            "prefill_pages_written": written,
            "second_request_reused_tokens": reused,
            "second_request_prefill_pages_written": computed,
            "attention_indices": indices,
            "selected_kv_bytes": rows,
            "decode_gathered_row_bytes": step.gathered_bytes,
            "decode_remote_page_bytes": pool.remote_read_bytes - before,
            "peak_window_bytes": pool.peak_window_bytes,
            "final_window_bytes": pool.window_used,
            "waves": timeline,
        }
    finally:
        producer.close()
        consumer.close()


if __name__ == "__main__":
    print(json.dumps(run_demo(), indent=2))
