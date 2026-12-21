"""Render a compact, text-only table from verified paired Lab Worker runs."""

import argparse
from pathlib import Path

from .lab_fair_timing import report


def table(data):
    lines = ["# Worker 单层回放", "",
             f"轨迹 `{data['workload']}`。设备 `{data['device']}`，{data['rounds']} 轮，"
             f"基准 `{data['baseline']}`，插桩 {data['instrumented']}，"
             f"attention 前同步 {data['preattention_completion_boundary']}，"
             f"p99 仅供探索 {data['p99_exploratory']}。", "",
             "时间单位为 µs。活跃步合并取分位数，差值为候选减基准，方括号内为按整轮重采样得到的 95% 区间。"
             "无区间的差值只显示点估计。onload 可包含异步提交。", "",
             "|路径|步数|onload p50|attention 前 p50|wall p50|wall p99|含写 p99|wall p99 差|含写 p99 差|",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for name, case in data["cases"].items():
        active = case["active_ns"]
        diff = data["candidate_minus_baseline"].get(name, {}).get("effects", {})

        def effect(metric):
            if metric not in diff:
                return "—"
            item = diff[metric]
            point = item["pooled_delta_ns"][2] / 1000
            if "pooled_ci95_ns" not in item:
                return f"{point:+.2f}"
            low, high = item["pooled_ci95_ns"][2]
            return f"{point:+.2f} [{low/1000:+.2f}, {high/1000:+.2f}]"

        cells = [f"{active[key + '_ns'][q]/1000:.2f}" for key, q in (
            ("onload", "p50"), ("pre_attention", "p50"), ("wall", "p50"),
            ("wall", "p99"), ("with_write", "p99"))]
        if case.get("fused"):
            cells[:2] = ["—", "—"]
        lines.append("|" + "|".join([name, str(case["active_steps"]), *cells, effect("wall_ns"),
                                      effect("with_write_ns")]) + "|")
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
                  "|路径|活跃步图回放|冷读步数|冷读 GPU 等待 p50 µs|服务 CPU p50 µs|每轮后台 CPU ms|",
                  "|---|---:|---:|---:|---:|---:|"]
        for name, case in data["cases"].items():
            if not case.get("queue"):
                continue
            cold = case["cold_steps"]
            waits = [f"{cold[k]['p50']/1000:.2f}" if k in cold else "—"
                     for k in ("gpu_queue_wait_ns", "gpu_service_cpu_ns")]
            lines.append("|" + "|".join([name, str(case["active_counts"].get("graph_replays", 0)),
                         str(cold["count"]), *waits, f"{case['lifecycle_mean_ns']['issuer_thread_ns']/1e6:.2f}"]) + "|")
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
