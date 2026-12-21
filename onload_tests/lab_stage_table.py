"""Render a compact, text-only table from verified paired Lab Worker runs."""

import argparse
from pathlib import Path

from .lab_fair_timing import report


def _effect(item):
    if "pooled_delta_ns" not in item:
        return "—"
    point = item["pooled_delta_ns"][2] / 1000
    if "pooled_ci95_ns" not in item:
        return f"{point:+.2f}"
    low, high = item["pooled_ci95_ns"][2]
    return f"{point:+.2f} [{low/1000:+.2f}, {high/1000:+.2f}]"


def _durations(timings, fields, q="p50"):
    return [f"{timings[k][q]/1000:.2f}" if k in timings else "—" for k in fields]


def _cohort_table(data):
    gpu = {k: v for k, v in data["cases"].items() if v.get("gpu_cohorts")}
    if not gpu:
        return []
    lines = ["", "## 历史行冷热分组", "",
             "排除最新行。仅冷、混合、全热和无历史行分别计数。GPU 通知至确认的时间含 COPY 窗口和剩余等待。"
             "CPU 等待可回填信号与 GPU 时间重叠，post 和 poll 已包含在读取阶段，各列不可累加。"
             "除 wall p99 外为每步 p50。未执行某阶段的步按零计，整组未观测到的指标用 — 表示。", "",
             "|路径|分组|步数|wall p99|COPY 窗口|剩余等待|CPU 等待回填许可|计划|读至可用|post|poll|回填|",
             "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for name, case in gpu.items():
        for label, group in case["gpu_cohorts"].items():
            if not group["count"]:
                continue
            t = group["timings_ns"]
            cells = _durations(t, ("wall_ns",), "p99") + _durations(t, (
                "gpu_copy_window_ns", "gpu_exposed_wait_ns", "gpu_credit_wait_ns", "read_direct_plan_ns",
                "read_direct_visible_ns", "direct_post_ns", "direct_poll_ns", "gpu_refill_ns"))
            lines.append("|" + "|".join([name, label, str(group["count"]), *cells]) + "|")
    lines += ["", "只在两臂每一步的历史命中行数和缺失行数均相同时比较混合步。"
              "少于 8 轮、混合步不足 1,000 或每轮样本数不同，仅供探索。", "",
              "|路径|混合步|基准 wall p99|候选 wall p99|差值|口径|",
              "|---|---:|---:|---:|---:|---|"]
    for name in gpu:
        if name == data["baseline"]:
            continue
        item = data["candidate_minus_baseline"][name]["matched_mixed"]
        if not item["eligible"]:
            reason = {"different_row_counts": "冷热行数不符", "no_mixed_step": "无混合步",
                      "missing_gpu_partition": "缺分流记录"}[item["reason"]]
            lines.append(f"|{name}|—|—|—|—|{reason}|")
            continue
        a, b = (stats["p99"] / 1000 for stats in item["wall_ns"])
        status = "探索" if item["exploratory"] else "配对"
        lines.append(f"|{name}|{item['steps']}|{a:.2f}|{b:.2f}|{_effect(item)}|{status}|")
    return lines


def _resource_table(data):
    lines = ["", "## 序列和写回", "",
             "序列时间和进程 CPU 为每轮 ms 均值，含预热、校验、GC 策略处理及最终排空。"
             "进程 CPU 含后台线程。峰值 RSS 取各轮进程最大值。冻结对象数为每轮均值。", "",
             "私有回执和封存策略不同的路径单列解释。GC 重合步只统计与活跃步 wall 区间相交的记录。", "",
             "|路径|序列 ms|进程 CPU ms|GC 策略|GC 开始 ms|GC 结束 ms|冻结对象|峰值 KiB|GC 重合步|私有回执|尾页策略|",
             "|---|---:|---:|---|---:|---:|---:|---:|---:|---|---|"]
    for name, case in data["cases"].items():
        costs, res = case["lifecycle_mean_ns"], case.get("resources", {})
        cells = [f"{costs[k]/1e6:.3f}" if k in costs else "—"
                 for k in ("sequence_wall_ns", "process_cpu_ns", "gc_start_ns", "gc_end_ns")]
        cells.insert(2, case.get("gc_policy") or "—")
        frozen = f"{res['gc_frozen']['mean']:.0f}" if "gc_frozen" in res else "—"
        peak = str(res.get("peak_rss_kib", {}).get("maximum", "—"))
        overlap = str(case.get("gc_overlap", {}).get("gc_wall_ns", {}).get("steps", "—"))
        tail = f"{case['tail_mode']}/{case['seal_every']}"
        lines.append("|" + "|".join([name, *cells, frozen, peak, overlap, str(case.get("data_receipt", False)), tail]) + "|")
    writes = {k: v["write_steps"] for k, v in data["cases"].items() if v.get("write_steps", {}).get("count")}
    if writes:
        lines += ["", "以下只统计有 direct_update 的写步。异步尾部提交或排空可能在其他时刻完成。", "",
                  "|路径|写步|基页缓存命中|基页读取 p50|基页缓存 p50|commit p50|增量写 p50|增量写 p99|",
                  "|---|---:|---:|---:|---:|---:|---:|---:|"]
        for name, group in writes.items():
            t = group["timings_ns"]
            hits = group["counts"].get("write_base_cache_hits", "—")
            cells = _durations(t, ("write_base_read_ns", "write_base_cache_ns", "commit_ns", "incremental_write_ns"))
            cells += _durations(t, ("incremental_write_ns",), "p99")
            lines.append("|" + "|".join([name, str(group["count"]), str(hits), *cells]) + "|")
    return lines


def table(data):
    lines = ["# Worker 单层回放", "",
             f"轨迹 `{data['workload']}`。设备 `{data['device']}`，{data['rounds']} 轮，"
             f"基准 `{data['baseline']}`，插桩 {data['instrumented']}，"
             f"attention 前同步 {data['preattention_completion_boundary']}，"
             f"p99 仅供探索 {data['p99_exploratory']}。", "",
             "时间单位为 µs。活跃步合并取分位数，差值为候选减基准，方括号内为按整轮重采样得到的 95% 区间。"
             "无区间的差值只显示点估计。onload 可包含异步提交，未显式同步时仅比较 wall 及含写时间。", "",
             "|路径|步数|onload p50|attention 前 p50|wall p50|wall p99|含写 p99|wall p99 差|含写 p99 差|",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for name, case in data["cases"].items():
        active = case["active_ns"]
        diff = data["candidate_minus_baseline"].get(name, {}).get("effects", {})

        cells = [f"{active[key + '_ns'][q]/1000:.2f}" for key, q in (
            ("onload", "p50"), ("pre_attention", "p50"), ("wall", "p50"),
            ("wall", "p99"), ("with_write", "p99"))]
        if case.get("fused"):
            cells[:2] = ["—", "—"]
        lines.append("|" + "|".join([name, str(case["active_steps"]), *cells, _effect(diff.get("wall_ns", {})),
                                      _effect(diff.get("with_write_ns", {}))]) + "|")
    lines += ["", "历史发布、目录初始化、读租约准备、释放及异步写排空见 JSON。首步见原始轨迹。"
              "下表仅含活跃步。空白表示该路径未报告该项。", "",
              "|路径|GPU 命中行|GPU 缺行|状态读取|冷通知|最新行保留|搬运批次|源字节|WR|CQE|",
              "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for name, case in data["cases"].items():
        counts = case["active_counts"]
        fields = ("gpu_hit_rows", "gpu_miss_rows", "gpu_status_calls", "gpu_notice_calls",
                  "gpu_kept_newest", "direct_transfers", "direct_bytes", "direct_wr_count", "direct_cqe_count")
        lines.append("|" + "|".join([name, *(str(counts.get(k, "")) for k in fields)]) + "|")
    if any(case.get("queue") for case in data["cases"].values()):
        lines += ["", "融合图的提交包含 attention，表中省略无法拆分的 onload 和 attention 前时间。"
                  "后台线程 CPU 包含预热、轮询、审计期间等待与退出。冷读等待仅对有缺行的步取样。", "",
                  "|路径|提前通知|原生批次|回填许可 B|活跃步图回放|冷读步数|GPU 通知至确认 p50|服务 CPU p50|每轮后台 CPU ms|",
                  "|---|---|---:|---:|---:|---:|---:|---:|---:|"]
        for name, case in data["cases"].items():
            if not case.get("queue"):
                continue
            cold = case["cold_steps"]
            waits = [f"{cold[k]['p50']/1000:.2f}" if k in cold else "—"
                     for k in ("gpu_queue_wait_ns", "gpu_service_cpu_ns")]
            counts = case["active_counts"]
            lines.append("|" + "|".join([name, str(case.get("early", False)), str(counts.get("direct_issuer_batches", 0)),
                         str(counts.get("gpu_credit_bytes", 0)), str(counts.get("graph_replays", 0)),
                         str(cold["count"]), *waits, f"{case['lifecycle_mean_ns']['issuer_thread_ns']/1e6:.2f}"]) + "|")
    lines += _cohort_table(data)
    lines += _resource_table(data)
    if data["native_gap"]:
        lines += ["", "## 相对原生路径的差距", "",
                  "分别对各轮分位数取均值。分母不稳定或轮数不足时不估算比例。", "",
                  "|候选|指标|原差距 µs|减少 µs|缩小比例及 95% 区间|", "|---|---|---:|---:|---:|"]
        for name, metrics in data["native_gap"].items():
            for key, values in metrics.items():
                for p in ("p50", "p99"):
                    item = values[p]
                    ratio = "—"
                    if "fraction" in item:
                        lo, hi = item["fraction_ci95"]
                        ratio = f"{item['fraction']:.1%} [{lo:.1%}, {hi:.1%}]"
                    lines.append(f"|{name}|{key[:-3]} {p}|{item['initial_ns']/1000:.2f}|"
                                 f"{item['saved_ns']/1000:.2f}|{ratio}|")
    lines += ["", f"配对表摘要 `{data['paired_sha256']}`。逐步文件联合摘要 `{data['steps_sha256']}`。"]
    return "\n".join(lines) + "\n"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--baseline")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    text = table(report(args.directory, args.baseline))
    with args.out.open("x", encoding="utf-8") as out:
        out.write(text)


if __name__ == "__main__":
    main()
