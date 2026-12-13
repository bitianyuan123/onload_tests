"""Correlate an isolated GPU gather with independently recorded owner WRs and device activity."""
import argparse
import hashlib
import json
from pathlib import Path
import sys


def require(condition, message):
    if not condition:
        raise ValueError(message)


def number(value, name, minimum=0):
    require(type(value) is int and value >= minimum, f"invalid {name}")
    return value


def label(value):
    require(isinstance(value, str) and value.strip(), "missing trace identifier")
    return value


def check_log(path, digest):
    with path.open("rb") as src:
        h = hashlib.sha256()
        for chunk in iter(lambda: src.read(1024 * 1024), b""):
            h.update(chunk)
    require(h.hexdigest() == digest, "raw trace digest mismatch")


def most_overlap(intervals, rails):
    # Each list is sorted by start. Only the longest-lived opposite interval can improve the overlap.
    ends = {}
    best = 0
    for start, end, rail in sorted(intervals):
        other = rails[0] if rail == rails[1] else rails[1]
        if other in ends:
            best = max(best, min(end, ends[other]) - start)
        ends[rail] = max(end, ends.get(rail, end))
    return best


def counter_bytes(counter):
    start = number(counter["start"], "counter start")
    delta = number(counter["end"], "counter end", start) - start
    return delta * number(counter["unit_bytes"], "counter byte unit", 1)


def correlate(smoke, evidence, owner_log, device_log=None, require_distinct_devices=False):
    require(smoke["status"] == "GPU_VIEW_VERIFIED" and smoke["target"] == "gpu"
            and (smoke["iterations"], smoke["warmup"], smoke["concurrency"]) == (1, 0, 1),
            "expected a verified isolated GPU view")
    rails = smoke["rails"]
    require(isinstance(rails, list) and len(rails) == len(set(rails)) == 2, "expected two distinct rails")
    require(type(evidence["schema"]) is int and evidence["schema"] == 1
            and label(evidence["run_id"]) == smoke["run_id"], "owner capture/run mismatch")
    check_log(owner_log, evidence["owner_log_sha256"])
    label(evidence["owner_monotonic_clock"])
    group = label(evidence["group_id"])
    result = smoke["result"]
    view = result["single_gpu_view"]
    size = number(result["message_bytes"], "message bytes", 1)
    require(size == view["subview_bytes"] == result["requested_row_bytes"] and view["read_rh2d_pages"] == 1
            and view["fallback_pages"] == view["materialized_bytes"] == view["window_bytes"] == 0
            and view["owner_only_before_and_after"] is True and view["consumer_kernel_checked"] is True
            and view["checked_guard_bytes"] == 2 * view["guard_bytes_each"] and view["guard_bytes_each"] > 0,
            "incomplete view, guard, delivery or placement receipt")
    target = evidence["view"]
    require(target["kind"] == "device_local" and number(target["offset_bytes"], "view offset") == view["subview_offset_bytes"]
            and target["length_bytes"] == size, "inconsistent GPU view identity or bounds")
    identities = (view["source_key_id"], view["destination_view_id"])
    require(all(isinstance(s, str) and len(s) == 64 and all(c in "0123456789abcdef" for c in s) for s in identities)
            and identities == (evidence["source_key_id"], target["destination_view_id"]), "source or destination differs from A")
    mapping = evidence["rails"]
    require(set(mapping) == set(rails), "unexpected physical rail mapping")
    devices = {}
    for side in ("owner", "consumer"):
        members = [(label(mapping[r][side]["device"]), label(mapping[r][side]["port"])) for r in rails]
        require(len(set(members)) == 2, "duplicate physical member")
        devices[side] = len({device for device, _ in members})
    distinct = all(n == 2 for n in devices.values())

    wr_ids, ranges, accepted = {}, [], []
    counts = {r: [0, 0] for r in rails}
    split = (size + 1) // 2
    stripe_bounds = {rails[0]: (0, split), rails[1]: (split, size)}
    for wr in evidence["writes"]:
        rail = wr["rail"]
        wr_id = number(wr["wr_id"], "WR ID")
        require(rail in counts and wr_id not in wr_ids and wr["group_id"] == group and wr["cqe_status"] == "success",
                "unexpected WR, registration group or CQE")
        wr_ids[wr_id] = rail
        off = number(wr["dst_offset"], "relative destination offset")
        n = number(wr["nbytes"], "WR bytes", 1)
        lower, upper = stripe_bounds[rail]
        require(lower <= off and off + n <= upper, "WR outside its rail's planned stripe")
        ranges.append((off, off + n))
        begin = number(wr["accepted_ns"], "accepted_ns")
        end = number(wr["cqe_observed_ns"], "cqe_observed_ns", begin)
        accepted.append((begin, end, rail))
        counts[rail][0] += 1
        counts[rail][1] += n
    cursor = 0
    for off, end in sorted(ranges):
        require(off == cursor and end <= size, "WR destination gap, overlap or out of bounds")
        cursor = end
    require(cursor == size, "WR coverage incomplete")
    profiles = result["rail_profile_measured"]
    for rail, (wrs, nbytes) in counts.items():
        p = profiles[rail]
        require(nbytes == view["expected_bytes_by_rail"][rail] > 0 and wrs == p["completed_wrs"] == p["posted_wrs"]
                and nbytes == p["completed_bytes"] == p["posted_bytes"] and not p.get("cq_errors"),
                "owner WR accounting differs from isolated gather")
    software_ns = most_overlap(accepted, rails)

    physical = smoke["physical_counters_requested"] is True
    if physical:
        rx = result["port_counters"]
        require(len(rx) == 2 and len({c["path"] for c in rx}) == 2, "missing independent consumer RX counters")
        by_path = {str(c["path"]): c for c in rx}
        require({mapping[r]["consumer"]["rx_counter"] for r in rails} == set(by_path), "consumer port mapping differs")
        tx_names = [label(mapping[r]["owner"].get("tx_counter")) for r in rails]
        require(len(set(tx_names)) == 2, "duplicate owner TX counter")
        for rail in rails:
            rx_sample = by_path[mapping[rail]["consumer"]["rx_counter"]]
            require(rx_sample["bytes"] == counter_bytes(rx_sample), "invalid consumer counter delta")
            tx_sample = mapping[rail]["owner"].get("tx_sample")
            if tx_sample is None:
                physical = False
                continue
            # Byte counters may round to ticks. A counter coarser than this stripe cannot attribute it.
            for sample in (tx_sample, rx_sample):
                stripe = counts[rail][1]
                unit = number(sample["unit_bytes"], "counter byte unit", 1)
                physical &= unit <= stripe and counter_bytes(sample) >= stripe - unit + 1
    hardware = []
    trace = evidence.get("device_trace")
    if trace is not None:
        require(device_log is not None, "provide raw device activity log for the supplied intervals")
        check_log(device_log, trace["log_sha256"])
        require(trace["kind"] == "payload_active" and label(trace["clock_domain"]), "expected device payload-active clock")
        uncertainty = number(trace["max_timestamp_error_ns"], "timestamp uncertainty")
        for interval in trace["intervals"]:
            wr_id = number(interval["wr_id"], "device WR ID")
            rail = interval["rail"]
            require(interval["clock_domain"] == trace["clock_domain"] and interval["group_id"] == group
                    and wr_ids.get(wr_id) == rail and rail in rails, "unmatched hardware interval or clock")
            start = number(interval["active_start_ns"], "device active start")
            end = number(interval["active_end_ns"], "device active end", start+1)
            if end - start > 2 * uncertainty:
                hardware.append((start + uncertainty, end - uncertainty, rail))
    else:
        require(device_log is None, "no normalized device activity for supplied raw log")
    hardware_overlap = most_overlap(hardware, rails)
    status = ("DEVICE_PAYLOAD_OVERLAP" if hardware_overlap and physical else
              "OWNER_OUTSTANDING_OVERLAP" if software_ns else
              "DUAL_PORT_GPU_DELIVERY" if physical else "GPU_VIEW_DELIVERED")
    qualified = status == "DEVICE_PAYLOAD_OVERLAP" and (distinct or not require_distinct_devices)
    return dict(status=status, qualified=qualified, run_id=smoke["run_id"], view_bytes=size,
                physical_counter_coverage=physical, distinct_devices_both_ends=distinct,
                max_owner_accepted_to_observed_overlap_ns=software_ns,
                max_device_payload_overlap_lower_bound_ns=hardware_overlap)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("smoke", "evidence", "owner-log"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--device-log", type=Path)
    parser.add_argument("--require-distinct-devices", action="store_true")
    args = parser.parse_args(argv)
    try:
        report = correlate(json.loads(args.smoke.read_bytes()), json.loads(args.evidence.read_bytes()),
                           args.owner_log, args.device_log, args.require_distinct_devices)
    except (AttributeError, KeyError, OSError, TypeError, ValueError) as exc:
        print(json.dumps(dict(status="INVALID", reason=str(exc))))
        return 2
    print(json.dumps(report))
    return 0 if report["qualified"] else 77


if __name__ == "__main__":
    sys.exit(main())
