# 把双 UDMA 的一次 GPU 写与设备记录对齐

用 `rail_field --single-gpu-view --target gpu` 在 A 采一份 `GPU_VIEW_VERIFIED` 结果。打开端点诊断的采集轮与性能轮分开。B 记录已接受的 WRITE、CQE、目的注册和实际绑定的物理成员。A 的 exporter 为这次调用方子视图生成标识，保留它与注册授权在 A/B 两端的对应。现场 agent 从这些原始记录生成下述关联 JSON，保留原始文件。工具会核对原始文件的 SHA-256、操作标识、两路 WR/字节及目的范围。摘要仅确认关联 JSON 引用的是现场保存的那一份原始文件。工具读取由现场采集者从授权日志归一化得到的事件。采集者需复核每个 WR 的原始来源、时间戳语义、时钟映射及两个物理成员的绑定，保留转换脚本和原始事件行号供复核。[检查器](../../onload_tests/rail_overlap.py)

```bash
args=(--smoke "$PROBE_OUT/gpu-both.json" --evidence "$OWNER_EVIDENCE" --owner-log "$OWNER_WR_LOG")
if [[ -n ${DEVICE_ACTIVITY_LOG:-} ]]; then args+=(--device-log "$DEVICE_ACTIVITY_LOG"); fi
rc=0
python -S -m onload_tests.rail_overlap "${args[@]}" --require-distinct-devices >"$PROBE_OUT/overlap.json" || rc=$?
cat "$PROBE_OUT/overlap.json"
case "$rc" in 0|77) ;; *) exit "$rc";; esac
```

| 证据 | 结果和适用范围 |
|---|---|
| 目标只有真 GPU 子视图、成功 CQE 与完整字节覆盖 | `GPU_VIEW_DELIVERED`。单次操作的 WR 目的区间须无空洞、无重叠，恰好拼出整个子视图。还按配置顺序逐 WR 确认第一路落入前半、第二路落入后半，奇数总字节时第一路多 1 B。 |
| 另有 B 每口 TX、A 每口 RX 在隔离窗口内覆盖相应载荷，成员口各异 | `physical_counter_coverage=true`。若没有时序重叠证据，结果为 `DUAL_PORT_GPU_DELIVERY`。记录计数单位与空闲背景，隔离其他流量。 |
| B 同一单调时钟上的“提交受理→收割到成功 CQE”区间跨连接相交 | `OWNER_OUTSTANDING_OVERLAP`。表示软件观察到两笔已受理且未收割的工作。CQE 可能早已在队列中，两路可以在设备上先后完成。独立报告物理计数覆盖。 |
| 两路实际 payload 活动区间匹配对应 WR，映射至共同硬件时间域，扣除两端点时间戳最大误差后仍有交集，且物理计数覆盖 | `DEVICE_PAYLOAD_OVERLAP`。报告最大的两 WR 跨口交集保守下界。另有 `distinct_devices_both_ends` 区分同设备的多端口与两端各有多台 UDMA。 |

指令仅在满足要求的设备重叠时返回 0。77 表示前面已具备的能力仍可报告；2 表示关联数据缺失或自相矛盾，应核对原始记录。仅作物理多端口试验时可省略 `--require-distinct-devices`。若两机各只有一个逻辑 bond 句柄，缺成员级 WR 映射，沿用单逻辑口的功能、性能及成员计数观察。若已证实双口交付而无硬件活动时间戳，可以继续对应功能或性能探索，标注证据等级。

## 私有证据 JSON

以下为格式示意。用真实的原始记录填入各值，包括两个物理成员。每个 `writes` 元素代表真实成功 CQE 对应的一条 WRITE。源标识与视图标识须从同一源租约/目的导出记录独立取得。示意中的尖括号与样例时间均需替换。

```json
{
  "schema": 1,
  "run_id": "<run-id>",
  "group_id": "<owner 注册组>",
  "owner_log_sha256": "<原始 owner 日志摘要>",
  "owner_monotonic_clock": "<B 端点单调时钟及实例>",
  "source_key_id": "<该次 B 源键标识>",
  "view": {
    "kind": "device_local",
    "destination_view_id": "<A 导出记录关联到该组的 GPU 子视图标识>",
    "offset_bytes": 64,
    "length_bytes": 1048576
  },
  "rails": {
    "rail0": {
      "owner": {"device": "B0", "port": "P0", "tx_counter": "B/P0/tx", "tx_sample": {"start": 0, "end": 524288, "unit_bytes": 1}},
      "consumer": {"device": "A0", "port": "P0", "rx_counter": "/field/A0/rx_bytes"}
    },
    "rail1": {
      "owner": {"device": "B1", "port": "P1", "tx_counter": "B/P1/tx", "tx_sample": {"start": 0, "end": 524288, "unit_bytes": 1}},
      "consumer": {"device": "A1", "port": "P1", "rx_counter": "/field/A1/rx_bytes"}
    }
  },
  "writes": [
    {"group_id": "<owner 注册组>", "wr_id": 12, "rail": "rail0", "dst_offset": 0, "nbytes": 524288, "accepted_ns": 100, "cqe_observed_ns": 300, "cqe_status": "success"},
    {"group_id": "<owner 注册组>", "wr_id": 13, "rail": "rail1", "dst_offset": 524288, "nbytes": 524288, "accepted_ns": 120, "cqe_observed_ns": 340, "cqe_status": "success"}
  ]
}
```

`rx_counter` 填 A 端 smoke 原始计数文件路径；两端逐口的单调计数快照应覆盖同一隔离传输，字节单位换算依据现场工具。B 缺 TX 快照时省略相应 `tx_sample`，物理覆盖降级。源键和子视图 SHA-256 的输入分别为 UTF-8 编码的 `run_id + NUL + "source-key" + NUL + object_key` 与 `run_id + NUL + "gpu-view" + NUL + 子视图 A CUDA 地址（小写十六进制，无前缀） + NUL + 子视图十进制字节数`。应从授权的真实导出/导入映射复算，勿从 smoke JSON 原样抄入作为旁证。每个 `dst_offset` 相对可写子视图起点。B 若采集到绝对 IOVA 或相对底层分配的偏移，先按认证的导入记录转换。原始地址、对象键、描述符及物理清单留在现场。

只有硬件能按 WR 或可无歧义关联的分片报告**实际数据传输活动**时，在顶层增加以下可选对象。每条区间有匹配的 WR、逻辑连接和注册组。可以记录同一 WR 的多个有效区间。在原始日志随附设备事件语义、端口绑定、时钟校准方法和最坏误差。若只有门铃、CQE 入队/收割、WR 生命周期或粗粒度计数轮询，省略整个对象。A 与 B 各自的 CLOCK_MONOTONIC 不能直接拼接。

```json
{
  "device_trace": {
    "kind": "payload_active",
    "clock_domain": "<设备间校准后的共同时间域>",
    "max_timestamp_error_ns": 5,
    "log_sha256": "<原始硬件活动日志摘要>",
    "intervals": [
      {"group_id": "<owner 注册组>", "wr_id": 12, "rail": "rail0", "clock_domain": "<设备间校准后的共同时间域>", "active_start_ns": 950, "active_end_ns": 1150},
      {"group_id": "<owner 注册组>", "wr_id": 13, "rail": "rail1", "clock_domain": "<设备间校准后的共同时间域>", "active_start_ns": 1040, "active_end_ns": 1250}
    ]
  }
}
```
