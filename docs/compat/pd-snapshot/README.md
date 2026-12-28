# P/D 交接的验证工具

[电组网 BW8 复核](../native-read/bw9-results.md) · [BW9 实现](../native-read/bw9-design.md) · [两套环境共同协议](../native-read/bw9-common.md) · [电组网任务](../native-read/bw9-electric.md) · [光组网任务](../native-read/bw9-optical.md)

上一轮见 [BW8 设计](../native-read/bw8-design.md)、[双机端口校准](../native-read/bw8-ports.md)、[隔离 provider](../native-read/bw8-provider.md)和[现场任务 2I](../native-read/field.md)开始。仅专用裸口基准可使用固定 WQE 与组尾通知。现场只测 DS B089。

前轮参考 [BW7 连续发流](../native-read/bw7-design.md)、[KVAF 证据](../native-read/bw7-kvaf.md) 和 [现场任务 2H](../native-read/field.md)。原生配对使用 bw7_abba.py，DS 的 WR_TEMPLATE 使用 bw6_abba.py。

前一轮看 [BW5 复算](../native-read/bw5-results.md)、[BW6 设计](../native-read/bw6-design.md)和[现场指南 2G](../native-read/field.md)。双端用 bw6_matrix.py，合验用 bw6_evidence.py。B089 用 bw5_env.sh、bw5_ds.sh 和 bw6_abba.py，按进程与计时窗口核实相同轨数与字节分布。

历史任务见 [BW4 归档复核](../native-read/bw4-results.md)、[BW5 设计](../native-read/bw5-design.md)和[原生探针](BW5_PROBE.md)。bw5_native.py 在两端分别执行，bw5_ladder.py 在现场核对两端证据。bw5_env.sh 和 bw5_ds.sh 用于 B089 同负载 Worker / Client 对照。

上轮参考[BW2 复核](../native-read/bw2-results.md)与[BW4 设计](../native-read/bw4-plan.md)，按[现场指南第 2E 节](../native-read/field.md)做同负载对照。indexed_bandwidth.py 新增离线预演、随机轨迹、完整字节与地址表校验。compare_bandwidth.py 支持独立回放和逐窗核对。

物理口证据按[双端验收第 2D 节](../native-read/field.md)。先读[四口校准](../native-read/bw-four-ports.md)和[调度器复算](../native-read/bw-streams.md)。build_urma_tail_probe.sh 同时生成两个 B089 原生探针，urma_sparse_probe 逐字节验证离散 READ 和聚合 WRITE。verify_rail_schedule.cpp 只复算 C++ 调度次数。另见[多设备并行提交与完成](../native-read/bw-control.md)、[校准步骤](../native-read/bw-topology.md)和[顺序语义](../native-read/bw-order-audit.md)。

多队列实验另见[同一批次的多 Jetty 调度](../native-read/pd-jetty.md)和[现场指南第 2J 节](../native-read/field.md)。`indexed_bandwidth.py` 可检查计时窗口内多队列、并行提交和 8192 行单计划。`hugepage_probe.py` 只读核对页池、进程页型和 UMMU 事件。

前轮新增[带宽分析和执行路径](../native-read/pd-bandwidth.md)与[B089 现场指南第 2BW 节](../native-read/field.md)。正式计时使用同一个会话内各调用的共同墙钟区间。

当前版本先看[512 周期结论与紧凑 READ](../native-read/pd-adaptive-results.md)、[常驻页表设计](../native-read/pd-index.md)和[按批配对步骤](ROWS.md)。真实链路只验收 B089。

[请求租约、Extent 与精准读取](../native-read/pd-extents.md) · [请求页表、API 和并发设计](../native-read/pd-runtime.md) · [NR 实测与本轮边界](../native-read/pd-results.md) · [B089 现场任务](../native-read/field.md)

| 文件 | 用途 |
|---|---|
| `urma_topology.py`、`test_urma_topology.py` | 双端拓扑匹配、物理端口同步采样、裸测单位核验 |
| `build_urma_tail_probe.sh`、`urma_tail_probe.c`、`urma_tail_fake.h` | B089 裸口单链通知实验和 CPU 故障模拟 |
| `indexed_bandwidth.py`、`compare_bandwidth.py` | 持续缺行、单批分片和跨批并发。区分 D 直读、A 代理、B 聚合 WRITE，按同一输入核对返回内容、吞吐、端口和 p99 |
| `test_indexed_bandwidth.py`、`verify_indexed_bandwidth.py` | CPU 单测与带编译行绑定的 SDK 主机回放，包含 65,536 行逻辑请求 |
| `checkout.sh` | 在已存在的工作目录检出固定的 B089、vLLM、SGLang 与 Lab。已有目录须为相同提交且干净，脚本不会覆盖已有修改 |
| [行计划对照](ROWS.md)、`row_decode.py`、`run_rows.sh` | B089 单线程代理和直读，同一输入分别对比常驻页表、紧凑目录和两种行计划 |
| `profile_rows.sh`、`rows_wait.bt` | 指定进程的性能计数、用户态周期、Futex 和调度延迟、可选 ARM SPE |
| `measure_rows_cpu.py`、`rows_memory.cpp.in`、`rows_cpu.jsonl`、`rows_perf.txt` | 开发机重放真实 SDK 与行绑定，内存替身不测网络 |
| `adaptive_decode.py`、`run_adaptive.sh` | 一个 forward 调用者，同一会话交替 6 种负载。按 [B089 指南](../native-read/field.md) 对比旧接口、按键分组、固定深流水、原生自适应 |
| `test_adaptive_decode.py`、`measure_plan_cpu.py`、`plan_cpu.jsonl` | 单线程与错误输入测试、主机计划处理成本及两版逐步 CPU 样本。没有真实硬件时延 |
| `shared_decode.py`、`run_shared.sh`、`compare_shared.py` | 单进程共用 D 的原生读会话，分别测顺序、多线程串行、多线程并发、一次合批和并行分片。见[配置与验收](../native-read/pd-concurrency.md) |
| `test_shared_decode.py`、`measure_shared_cpu.py`、`shared_cpu.json` | 屏障强制重叠验证与两请求 CPU 对照。注入的固定等待只用于区分并发收益和 Python 开销 |
| `probe_creation.py` | 独立 Worker 冒烟，确认新建、重复、冲突和读回。要求已升级的 B089 |
| `run_write_pairs.sh`、`compare_writes.py` | 同一 HSP4 场景交替执行 legacy、created、identity，核对真实创建证据、读回、封页时钟、授权和内容一致性。执行顺序与边界见[现场任务](../native-read/field.md) |
| `measure_creation.py`、`creation_cpu.json` | 同一线程 CPU 时钟、八对写入。使用 SDK 及内存替身，不测网络或 Worker |
| `measure_terminal.py`、`terminal_cpu.json` | 预生成冻结页，交替测原确认、首次创建回执、私有身份封页。每种策略 1,024 个单线程 CPU 样本，无真实传输和设备 |
| `test_compare_writes.py` | CPU 模拟三种写入、两种读取和随写授权。缺少首次确认或配对条件不一致会拒收 |
| `extent_decode.py` | 真实 DS 容量、并发与逐字节验收。支持串行或并发 P 写入，每请求一个 D 进程，全部确认并退役后并发 READ。参数及预算见现场任务第 3A 节 |
| `compare_extents.py` | 核对 workload、rank、摘要、读取字节、完成数和样本数。输出逐组分位数和计数。`--require-pairs` 只接受相同负载、模式和并发度的 HSP3/HSP4 成对输入。必须先隔离失败样本并记录原因 |
| `test_extent_decode.py` | 用共享内存替身覆盖并发进程、两种模式、逐页与 Extent、三类轨迹、两次封页及错误摘要拒绝 |
| `measure_extents.py`、`extent_codec.json` | 仅合成逻辑索引。加 `--index-format hsp3` 可对照旧格式。已安装本分支 SDK 后执行 `python measure_extents.py --extent-pages 64 --mib 10240`。峰值含 P 和 D 及两端临时对象 |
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

## HSP3 与 HSP4 的配对测量

现场只用本轮 B089。先按[现场执行指南](../native-read/field.md)复核 NR 读通路、配置、容量和权限，再执行下面的 64 MiB 双请求小样本。`CONFIG` 指向已核对的未授权基础配置，`RUN` 位于现场受保护的测试目录。每组创建新文件，失败后的 `*.private` 凭证只留在现场。两个进程组都在 A 侧运行，B Worker 持有真实 KV。

```bash
mkdir -m 700 "$RUN/paired"
for fmt in hsp3 hsp4; do
    python -B extent_decode.py --config "$CONFIG" --mode worker \
        --index-format "$fmt" --extent-pages 64 --parallel-publish \
        --mib 64 --max-live-mib 140 --concurrency 2 --steps 128 \
        --output "$RUN/paired/smoke-$fmt.json"
done
python -B compare_extents.py --require-pairs "$RUN"/paired/*.json
```

- `--index-format hsp4` 是默认项，传给 SDK 的 `request_index_format` 为 `compact`。`hsp3` 计算并保存逐页摘要以做对照。`--extent-pages 1` 总是产生 HSP2 单对象索引，只参加不带 `--require-pairs` 的汇总。现场工具以 SDK 计数确认实际编码，逐页 SHA 输入和摘要字节仅统计包含至少两页的 Extent。
- `--parallel-publish` 为每个请求启动独立 P 和 D，P 连接全部就绪后一起开始写入，全部发布后 D 才开始连接。D 连接全部就绪后同时 claim，各自 ACK，全部 P 结束交接后才同时读。P 与 D 用管道传控制消息和统计，KV 及页表走 DataSystem。关闭该开关时仍由一个进程顺序写入全部请求。为连接池、P/D 各自的窗口和 SDK 预留内存，`--max-live-mib` 只限制实际 KV 字节。`--commit-bind` 只影响 D 的新增尾页。
- `write_ns` 含批次封装和条目组装，排除合成数据生成。`publish_ns` 分为 `publish_request_ns` 与 `owner_close_ns`。`handoff_ns` 为 D 单请求 claim、adopt、prepare、ack 的合计，排除凭证落盘和 RSS 采样。对应的 `*_cpu_ns` 使用本进程所有线程 CPU 时间。`publish_cohort_ns` 包含数据生成，`handoff_cohort_ns` 包含凭证落盘，两者均包含进程通信。`cohort_ns` 是并发读、校验、回收和进程退出耗时。`retire_ns` 与 `purge_ns` 分别记录 P 的 finish 和最终离线清理。单条请求的 p99 等于其自身，必须同时给出请求数和重复次数。
- `publish[].memory`、`decode[].memory` 在阶段边界采样进程 VmRSS、RssAnon 和峰值。比较相同进程相对 start 的变化，区分写完、交接、close 和释放 Python 临时引用后的快照。RSS 包含解释器、共享映射和分配器保留空间，不能直接等同索引大小。`index_bytes` 是单请求序列化索引，`pd_index_parts` 是分片数。`extent_page_hash_ns` 单列逐页 SHA，不包含在 `write_checksum_ns` 内。`publish[].profile` 保留原计数。
- 严格配对按输入顺序匹配同一负载下的第 i 个 HSP3 与第 i 个 HSP4，先核对每 rank 输出摘要、实际传输字节、WR 完成数，再核对格式和逐页摘要的净字节差。使用带轮次的文件名，保证同组两侧文件排序一致，记录 AB/BA 实际执行次序。`measure_extents.py` 的 10 GiB 只测真实索引编解码，内容摘要来自合成标识，不能代表写入 KV 的 CPU 时间。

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

## 开发机小样本与现场统计

- `python -B measure_seal.py` 使用 SDK 与单进程内存替身，固定 1,024 页、每页 37,440 B，E=64。预生成约 36.56 MiB KV。每种格式预热一次，再交替执行 8 次，以本线程 CPU 时间计量写入、发布和 D 领取。D 在 P 退役后核对首尾和跨段数据。两版原始记录见 `seal_cpu.json`。没有 GPU、URMA、真实进程间传输或模型计算。
- `compare_extents.py --require-pairs` 在每个 HSP4 输出行增加 `hsp4_minus_hsp3`，保留原单位。负值表示 HSP4 对应分位数更低。内存字段后缀 `_delta` 表示先对同一进程减去 start，再取组内分位数。不同轮次使用原始样本复核，不能对 p99 求均值后视为总 p99。
- `bash run_extent_pairs.sh OUT_DIR CONFIG MAX_LIVE_MIB ROUNDS --mode worker --parallel-publish --extent-pages 64 --mib 64 --concurrency 2` 自动交替 HSP3/HSP4，保留执行顺序和每对的 `pairs.jsonl`。输出目录必须全新。任一侧失败即停止。先按现场指南核定总预算，未批准时勿运行高负载。
