"""Emit tested DataSystem policy variants for residency_matrix. No site credentials required."""

import argparse
import json

from .residency_matrix import plan, require


def variants():
    def policy(*, cache=0, readers=1, **env):
        return dict(io_workers=readers, host_cache_bytes=cache, host_cache_group_lookahead=False,
                    env={"HISPARSE_" + k: value for k, value in env.items()})

    cached = dict(cache=262144, readers=2, CACHE_BATCH=1)
    packed = dict(**cached, PACK_READS=1)
    segmented = dict(**packed, PACK_MAX_COPIES=4)
    mixed = dict(**segmented, CACHE_OVERLAP=1)
    tail = dict(PRIVATE_TAIL_BYTES=8388608)
    publish = dict(PUBLISH_WORKERS=2)
    d1 = dict(**publish, PRIVATE_DATA_RECEIPT=1)
    combined = dict(**d1, NATIVE_NX_BATCH=1)
    entries = {
        "base": policy(), "publish2": policy(**publish), "publish4": policy(PUBLISH_WORKERS=4),
        "native": policy(**publish, NATIVE_NX_BATCH=1), "receipt": policy(**d1),
        "both": policy(**combined), "retire": policy(**combined, ASYNC_CLOSE_DEPTH=2),
        "history": policy(**combined, ASYNC_WRITE_BYTES=131072),
        "tail": policy(**tail), "pipeline": policy(**tail, WRITE_PIPELINE=2),
        "completed": policy(**cached, REPLAY_COMPLETED_READS=1),
        "cache": policy(**cached), "events": policy(**cached, REUSE_EVENTS=1),
        "pack": policy(**packed), "reuse": policy(**segmented, PACK_REUSE_BYTES=1048576),
        "overlap": policy(**mixed), "cold": policy(**cached, CACHE_OVERLAP=1),
        "scoped": policy(SCOPED_READS=1), "scoped2": policy(readers=2, SCOPED_READS=1),
        "combo": policy(**combined, **tail, **mixed, SCOPED_READS=1, PACK_REUSE_BYTES=1048576,
                        ASYNC_SEAL_DEPTH=8, ASYNC_SEAL_WORKERS=2, REUSE_EVENTS=1)
    }
    for depth in (1, 4, 8, 16):
        entries[f"seal{depth}"] = policy(**tail, ASYNC_SEAL_DEPTH=depth)
    entries["seal8w2"] = policy(**tail, ASYNC_SEAL_DEPTH=8, ASYNC_SEAL_WORKERS=2)
    entries["borrow"] = policy(**tail, ASYNC_SEAL_DEPTH=8, ASYNC_SEAL_WORKERS=2, SEAL_BORROW=1)
    entries["combo-borrow"] = dict(entries["combo"], env=dict(entries["combo"]["env"], HISPARSE_SEAL_BORROW=1))
    for copies in (2, 4, 8):
        entries[f"pack{copies}"] = policy(**packed, PACK_MAX_COPIES=copies)
    for readers in (1, 2, 4):
        entries[f"mixed{readers}"] = policy(**dict(mixed, readers=readers), SCOPED_READS=1)
    return entries


def policies(name, arms):
    require(arms and set(arms) <= {"ds-local", "staged"}, "these presets require staged reads")
    value = variants()[name]
    result = {arm: value for arm in arms}
    plan(arms=arms, workload={"decode_writeback": True}, policies=result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("name", choices=(*variants(), "list"))
    parser.add_argument("--arms", default="ds-local,staged")
    opts = parser.parse_args()
    if opts.name == "list":
        print(" ".join(variants()))
    else:
        print(json.dumps(policies(opts.name, opts.arms.split(",")), sort_keys=True))


if __name__ == "__main__":
    main()
