# P/D 交接的验证工具

[请求租约、Extent 与精准读取](../native-read/pd-extents.md) · [请求页表、API 和并发设计](../native-read/pd-runtime.md) · [NR 实测与本轮边界](../native-read/pd-results.md) · [B089 现场任务](../native-read/field.md)

| 文件 | 用途 |
|---|---|
| `checkout.sh` | 在已存在的工作目录检出固定的 B089、vLLM、SGLang 与 Lab。已有目录须为相同提交且干净，脚本不会覆盖已有修改 |
| `extent_decode.py` | 真实 DS 容量、并发与逐字节验收。P 先写入独立历史，每请求一个 D 进程，全部确认并退役后并发 READ。参数及预算见现场任务第 3A 节 |
| `compare_extents.py` | 核对 workload、rank、摘要、读取字节、完成数和样本数。输出逐组分位数和计数。必须先隔离失败样本并记录原因 |
| `test_extent_decode.py` | 用共享内存替身覆盖并发进程、两种模式、逐页与 Extent、三类轨迹、两次封页及错误摘要拒绝 |
| `measure_extents.py`、`extent_codec.json` | 仅合成逻辑索引。已安装本分支 SDK 后执行 `python measure_extents.py --extent-pages 64 --mib 10240`。峰值含 P 和 D 及两端临时对象 |
| `extent_memory.cpp`、`extent_memory.csv` | 使用 DS 原生会话测试的头文件与链接依赖单独编译合成探针。glibc 的 mallinfo2 口径。执行 `PAGES_PER_OBJECT=64 ./probe 4482`，每个配置用新进程。CSV 的 grain-analysis 是旧单组算法，extent-native-size 是本次结果 |
| `probe_pd.py` | 两个独立 Python 进程接入真实 DS。P 发布 4 个私有域，D 领取并 ACK，P 退役后 D 逐字节检查冷批和 128 次热读。IPC 只交换控制信号和统计 |
| `test_probe_pd.py` | 用共享替身复核生命周期和探针断言。仅用于 CPU 回归，不能测量 URMA |
| `summarize.py` | 读取 `run_matrix.py` 的回放结果并按运行输出 JSONL，复用固定 Lab 的签名和分位数算法。拒绝不完整计时、摘要不匹配、计数器重置和 READ 未完成 |
| `test_summarize.py` | 复核预热排除和错误输入拒绝 |

在已配置与本分支匹配的 SDK 环境内运行。`LAB` 和 `ONLOAD` 分别指向两个仓库的绝对路径。

```bash
cd "$ONLOAD/docs/compat/pd-snapshot"
PYTHONPATH="$ONLOAD${PYTHONPATH:+:$PYTHONPATH}" python -B test_probe_pd.py
PYTHONPATH="$LAB/scripts${PYTHONPATH:+:$PYTHONPATH}" python -B test_summarize.py
python -B ../native-read/test_matrix.py
```

`probe_pd.py` 的输出与 Lab `adapter-replay` 是不同数据集。前者测分离进程与物理授权，后者测框架适配层耗时。请用现场任务中的真实框架步骤另验模型和设备。

## 物理授权与封页

先读[协议与容量](../native-read/pd-grants.md)。现场只使用新构建的 B089 及配套 A、B 两端。`run_cold.py` 对每个策略启动独立子进程，`cold_decode.py` 再启动 D，交接信号中没有 KV 数据。默认仅有 Worker 对照。明确授权后才能加 `--trusted-client`。使用已设置的未授权基础配置 `$CONFIG`。原始测量目录须为新路径。

```bash
python -B test_run_cold.py
python -B test_cold_decode.py
python -B run_cold.py --config "$CONFIG" --steps 128 --rounds 3 --output "$RUN/cold-worker"
```

开发机复核 `local-evidence.json` 时设置 `HS_NATIVE_SDK` 为对应的 DataSystem 源码根，`LAB` 为配套 Lab 目录。确保当前 Python 包含 CPU torch、两个框架及其依赖，`PYTHONPATH` 包含 onload_tests、vllm 和 sglang/python，清除其他 `HISPARSE_*` 覆盖。`trace_keys.py` 会导入 Lab 的 CPU 测试模块。该脚本统计首次访问键，无法测量真实 BIND RPC。

```bash
for fmt in json compact; do
    PD_INDEX="$fmt" python -B measure_index.py
done
for split in 0 1; do
    PD_BIND_SPLIT_TAIL="$split" python -B trace_keys.py >"$RUN/128-$split.csv"
    PD_BIND_BOUNDARY=1 PD_BIND_SPLIT_TAIL="$split" python -B trace_keys.py >"$RUN/260-$split.csv"
done
```

`PD_BIND_SPLIT_TAIL=1` 关闭混合批合并。`PD_BIND_BOUNDARY=1` 让回放跨越第 256 步。逐步核对 `output_sha256`，在同一轨迹内汇总 `calls / cold_history / cold_new / mirror_bytes / gather_bytes`。不要把初次观察到键的数量替代硬件 BIND 次数。
