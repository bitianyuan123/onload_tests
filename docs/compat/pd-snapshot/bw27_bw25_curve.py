"""Recreate the BW25 workload and CPU curves from the verified electric matrix."""

import argparse
import csv
import json
from pathlib import Path


def read_points(path):
    docs = []
    with path.open() as stream:
        for line in stream:
            if not line.startswith('{"status": "verified", "groups":'):
                continue
            doc = json.loads(line)
            if doc.get("count") == 54 and doc.get("groups") == [
                "smoke",
                "batch",
                "mixed",
                "pressure",
                "boundary",
            ]:
                docs.append(doc)
    if len(docs) != 1 or len(docs[0]["rows"]) != 54:
        raise ValueError("need one verified electric BW25 matrix")
    rows = docs[0]["rows"]
    points = []
    for i, r in enumerate(rows):
        if i not in (*range(5, 25), *range(30, 42)):
            continue
        if r["mode"] != "remote" or r["pattern"] not in ("reuse90", "scatter"):
            continue
        a = r["phases"]["append"]
        b = r["batch"]
        n = a["n"]
        if (
            n != 122
            or r["detail"]
            or r["diag"]
            or r["context"] != 16384
            or r["topk"] != 1024
            or a["misses"] != n * b * (1024 if r["pattern"] == "scatter" else 102)
            or r["read_bytes"] != r["misses"] * 656
        ):
            raise ValueError("incompatible shape or byte denominator")
        points.append(
            dict(
                row=i,
                sha=r["sha"],
                pattern=r["pattern"],
                batch=b,
                rows=a["misses"] // n,
                wall_ms=a["wall_ns"] / n / 1e6,
                caller_ms=a["cpu_ns"] / n / 1e6,
                process_ms=a["process_cpu_ns"] / n / 1e6,
                read_ms=a["onload_ns"] / n / 1e6,
                cores=a["process_cpu_ns"] / a["wall_ns"],
                cpu_ns_per_row=a["process_cpu_ns"] / a["misses"],
                GBs=a["misses"] * 656 / a["onload_ns"],
            )
        )
    expected = [("reuse90", b) for b in (1, 4, 16, 64, 256)] + [("scatter", b) for b in (64, 256)]
    if [(p["pattern"], p["batch"]) for p in points] != expected:
        raise ValueError("matrix ordering changed")
    return points


def draw(points, path):
    import matplotlib as mpl

    mpl.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib import font_manager
    import numpy as np

    font = font_manager.FontProperties(fname="/usr/share/fonts/opentype/noto/NotoSerifCJK-Regular.ttc")
    font_manager.fontManager.addfont(font.get_file())
    mpl.rcParams.update(
        {
            "font.family": font.get_name(),
            "font.size": 10,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.spines.left": False,
            "axes.edgecolor": "#ced7e1",
            "text.color": "#142f49",
            "xtick.color": "#435e72",
            "ytick.color": "#435e72",
            "axes.titlecolor": "#142f49",
        }
    )
    fig, axes = plt.subplots(2, 2, figsize=(12, 7.9))
    fig.subplots_adjust(top=0.82, bottom=0.13, left=0.07, right=0.97, wspace=0.20, hspace=0.5)
    fig.text(0.04, 0.935, "Batch 增长时，主线程和整个进程各做了多少工作？", size=19, weight="bold")
    fig.text(
        0.04,
        0.875,
        "电组网 BW25   /   远端 DS   /   16K 上下文   /   top-k 1024   /   每行 656 B   /   122 个普通步均值",
        size=11,
    )
    colors = ["#116e98", "#bf562c"]
    for ax, group, title in zip(
        axes[0], ("reuse90", "scatter"), ("每请求缺 102 行", "每请求缺 1,024 行"), strict=True
    ):
        part = [p for p in points if p["pattern"] == group]
        ax.set_title(title + "   ·   每步毫秒", loc="left", pad=11)
        for color, k, label in zip(colors, ("wall_ms", "caller_ms"), ("经过时间", "主线程 CPU"), strict=True):
            xx = np.arange(len(part))
            yy = [r[k] for r in part]
            ax.plot(xx, yy, "-o", color=color, label=label, lw=2.3)
            ax.annotate(
                f"{yy[-1]:.2f}", (xx[-1], yy[-1]), xytext=(7, -3), textcoords="offset points", color=color
            )
        ax.set_xticks(xx, [f"B{p['batch']}" for p in part])
        ax.set_xlim(-0.1 * len(part), len(part) - 1 + 0.17 * len(part))
        ax.legend(loc="upper left", frameon=False)
    for ax, k, label in zip(
        axes[1],
        ("cores", "GBs"),
        ("进程 CPU 时间 / 经过时间   ·   等效逻辑核", "缺行字节 / 主机读取时间   ·   GB/s"),
        strict=True,
    ):
        ax.set_title(label, loc="left", pad=11)
        for j, (group, color) in enumerate(zip(("reuse90", "scatter"), colors, strict=True)):
            ys = [r[k] for r in points if r["pattern"] == group and r["batch"] in (64, 256)]
            bars = ax.bar(
                np.arange(2) + 0.35 * (j - 0.5),
                ys,
                width=0.32,
                color=color,
                label=("缺 102 行", "缺 1,024 行")[j],
            )
            ax.bar_label(bars, fmt="%.2f", padding=3)
        ax.set_xticks([0, 1], ["B64", "B256"])
        ax.legend(loc="upper left", frameon=False, ncol=2)
    for ax in axes.flat:
        ax.set_axisbelow(True)
        ax.grid(axis="y", color="#e1e8ef")
        ax.tick_params(length=0, pad=6)
        ax.set_ylim(0, ax.get_ylim()[1] * (1.32 if ax in axes[1] else 1.08))
    fig.text(
        0.04,
        0.038,
        "等效逻辑核包含轮询、后台线程和其他进程内工作。右下图为应用有效速率，物理端口利用率需要同时采集端口计数。",
        size=10,
    )
    fig.savefig(path, dpi=155)
    plt.close(fig)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("archive", type=Path)
    p.add_argument("out", type=Path)
    a = p.parse_args()
    points = read_points(a.archive)
    a.out.mkdir(parents=True, exist_ok=True)
    with (a.out / "bw25-cpu.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(points[0]))
        writer.writeheader()
        writer.writerows(points)
    draw(points, a.out / "bw25-cpu.png")
