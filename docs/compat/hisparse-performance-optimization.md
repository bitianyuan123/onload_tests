# 现场怎样找到稀疏换入的瓶颈并验证修改

先闭环 B089 主存池。上次双机已跑通 prefill、公共前缀和 decode，4 页、并发 2 的冷读每步选中 9,216 B，却在 A 物化了 294,912 B。按平面批读有收益，但现场每组只有 16 个样本，且有框架组合用例尚未通过。优先查小 miss 跨多个对象的控制成本，保留大 payload 的带宽对照。RH2D 的设备导出、provider 和两端物理计数可同时预检；两组正式计时独占同一对机器。[现场数据和失效记录](https://github.com/bitianyuan123/onload_tests/blob/430e3408dd7da55d99b59bf58564baa9039899e4/docs/compat/field-results-20261213.md)

## 现场 agent 的执行顺序

| 顺序 | 控制条件与测量 | 交付和进入下一项的条件 |
|---|---|---|
| 1. 复验功能 | 固定四仓提交、B089 两端 worker、SDK/算子实际加载文件、GPU 与端口。新对象先在 B 独占。跑 prefill 发布、跨请求连续前缀、decode 私有页和稀疏行、窗口回收。分别跑 vLLM 原生 resolver、SGLang 精确换入与 PD，再跑同进程先后使用；采集第一个错。 | 校验同一批全部选中行、未写区、合成 attention、按请求隔离。逐项记录通过、失败、构建覆盖或阻塞。框架组合失败须有复现和归属；发布整套框架支持前要复测通过。可先冻结已通过的传输基线。 |
| 2. 判断时间花在何处 | 同形状比较 A pinned、A 本机 DataSystem、B 冷池和 B 重读。以 1/4/8 源页、并发 1/2/4、相同有效字节对照 scalar/plane/step，再扫对象尺寸。控制暖机与实际驻留；重复读单列。 | 给出每种路径、每轮 op p50/p95/p99、共同窗口吞吐，以及每 op 的选中字节、物化字节、native 调用/键数。确认 B 冷读、worker RPC/URMA 及回退开关；介质或放置不符的样本另列。 |
| 3. 判断该瓶颈是否影响请求 | 先跑可校验的小形状；用同一个选行/到达轨迹做多请求、多步、多层回放。固定 shape，依次改变布局、miss 数、集中/跨页、热点、准入、batch、读线程数。固定布局再改行宽、dtype 和 payload。至少留全热、单页少量 miss、分散小 miss、密集大读、热点漂移、并发排队六项回归。 | 报告实际 miss/分片/批大小、TTFT 代理、逐请求 TPOT、逐间隔 ITL、decode 吞吐与 SLO goodput。慢样本可以定位到请求/步/层，或指出耗时发生在等待其他批、历史准备等。 |
| 4. 验证长上下文容量收益 | 对同一 A 内存硬上限跑 local-low、pool-low、pool-high。单请求 10 GiB 示例先用 `--describe` 核算 B 容量、GPU 热槽和 A 固定开销。到达率至少覆盖无排队和开始积压；在本机可行并发及 pinned 读法中选择合适基线。 | local-low 与 pool-low 判断固定并发代价；pool-high 判断排队减少能否抵消换入开销。检查实际并发、实分配、无 swap/OOM、A 副本和 B spill，以及满足两项 SLO 的请求数/秒。8 个大请求只报告原始分布与容量，p99 另采足量独立请求。 |
| 5. 改动、复验、交接 | 在记录的基线 SHA 新建现场开发分支，一次改一个实现因素，用下表选择观测点。重放触发慢样本、邻近负载及未命中该优化的对照形状，做同样的故障测试。 | 留下一条可反驳的归因、一个最小提交、改前/改后结果和撤销方式。达到事先约定的 p99、吞吐、内存与正确性条件即可封版。证据不足只交付可复现结果及下一个验证动作。 |

布局、轨迹录制、测量定义与三组受限内存命令分别见[工作负载矩阵](hisparse-workload-replay.md)和[受限主存操作步骤](hisparse-capacity-field.md)。先用小工作集完成第 1–3 项，再安排 10 GiB 实验。单卡回放包含真实搬运、批量稀疏 attention 和调度等待。完整模型的 prefill、indexer、FFN、采样、跨 rank 同步和服务排队须从框架端测；真实模型 TTFT/TPOT 仍需对应模型和硬件。

## 从慢请求追到实现

正式计时轮保持相同的算子、SDK、worker 计数开关，不开逐层落盘或采样 profiler。回放会打开 SDK 与 PageTransfer 的路径计数，`--no-verify` 只关闭参考结果比对。另开诊断轮，在同一形状上固定种子、到达轨迹、准入和 profiler 配置。以下可在 A 直接运行，`OUT` 为本轮新目录，`MODE=staged` 用于主存池，在 RH 发布物上也可选 `required`。

```bash
set -euo pipefail
: "${A_CONFIG:?}" "${A_WORKER_ID:?}" "${B_WORKER_ID:?}" "${OUT:?}"
mkdir -p "$OUT"
python -m onload_tests.replay --backend datasystem --device cuda --mode "${MODE:-staged}" \
  --config "$A_CONFIG" --owner-id "$B_WORKER_ID" --consumer-id "$A_WORKER_ID" \
  --layout split-kv --requests 8 --steps 16 --layers 4 --context-rows 2048 \
  --page-rows 64 --heads 4 --head-dim 128 --dtype float16 --pattern controlled \
  --topk 8 --hot-rows 32 --miss-count 2 --max-active 8 --batch-size 4 --io-workers 2 \
  --no-verify --layer-trace "$OUT/layers.jsonl" --output "$OUT/replay.json" > /dev/null
for metric in itl ttft; do
  python -m onload_tests.replay_diagnose --result "$OUT/replay.json" \
    --trace "$OUT/layers.jsonl" --metric "$metric" --limit 5 > "$OUT/slow-$metric.json"
done
```

对每个慢区间看 `own_batch_ns`、`other_batch_ns` 和 `outside_layers_ns`。第一个是该请求当前 token 所在批次各层的重叠时长，第二个是竞争批次，余量包含非层工作的时间；结合 `per_request` 的 arrival、admit、历史准备和 token 时间再归因。最慢本批层列出 request miss 行、全批实际分片和选中字节，以及规划、onload、attention、验证墙钟。一次归集只关联同一次回放的摘要和 trace；发生错误时保留最后一个 layer_start/layer_end、异常和退出码单独定位。采样轮写 JSONL 有开销。跨进程用同一轮的角色、请求批次及操作计数关联，跨机器优先用各自的耗时和事件顺序；精确对齐墙钟需要记录时钟同步误差。

| 慢样本的特征 | 如何缩小范围 | 可以改哪里；验证条件 |
|---|---|---|
| 有效字节小，acquire 高，随源对象数增长 | 对齐 `bench.sdk_profile_measured.read_native_calls/read_native_keys`、worker batch RPC 和设备 WR/CQE；按 op 和有效 KiB 归一化。固定逻辑行数，分别打在同页和多页。 | 共享层 `hisparse_onload/bridge.py` 分组、SDK `python/yr/datasystem/hisparse.py` 的窗口预留与读复用、worker `worker_oc_service_batch_get_impl.cpp` 的按 owner 合批。检查并发时缩批、部分失败回收、不同私有读会话的隔离。 |
| 相同对象数，整页物化/有效行比高，H2D 或 gather 时间长 | 查看 `data.sdk.materialized_bytes / data.selected_onload_bytes`（分母为零单列）、`data.transfer` 内 acquire/submit/drain-release、mapped/staging 和本机 pinned 对照；固定有效字节再扫页宽/布局。 | 优先核实能否复用同一窗口或合并连续 span；在 `hisparse_onload/ops.py` 对照实际 mapped 与 staging 选择。记录 pinned 配额/峰值、地址段数和 fence，核对未选行、padding、重叠与 GPU 完成后归还。 |
| 并发增大才出现长尾，低 CPU 利用率或忙轮询 | 开单独诊断轮，检查 A/B worker CPU/线程、run queue、off-CPU/唤醒、软中断、NUMA 和窗口等待；事件/轮询做等总深度对照，并测空闲后突发。用 worker 请求和 CQE 时间区分网络等待、收割延迟与调度排队。 | 现场 B089 的 `urma_manager.cpp`、worker 调度或 SDK 预算；先调绑核、批大小或 poll/event 一项。Armv9 的跨核原子、共享 cache line、锁竞争以采样/硬件计数和阻塞栈证实再改。报告 p99、总核秒/op、公平性及迟到完成。 |
| ITL 高但本批 onload 占比小；TTFT 受建历史影响 | 查看竞争批和非层时长、`queue_ms/history_setup_ms`、`build_payload_ns/publish_ns/placement_ns`、GPU attention 的占比。独立比较发布、读与本机 attention 的时间。 | 优先处理准入/批调度、prefill 写回或已证实的计算热点；回放的同步建历史和位置核验会占到 TTFT 代理。只在真框架相同调用栈复现后改生产调度。 |
| RH2D 小块多 WR，或大块双口未提速 | 先把 B→A 主存、B→A GPU、实际稀疏 onload 分开，比较口一、口二和双口。固定总深度/并发/有效字节，核对物理口 B TX/A RX、PCIe 协商、WR 字节/SGE、post、CQ 批量、fence、是否同时在途。 | 小块按请求分流及减少每源控制往返，大块扫分片阈值；改 `hisparse_onload/rail_plan.py`、`multirail.py` 或 `registered_transport.py`。保留独立授权、每 WR 终态和部分失败排空。没有成员口活动证据就只报告逻辑路径和端到端时延。 |

## 现场 agent 怎样决定保留补丁

1. 先约定主指标、保护指标和负载。例：4 页、并发 2 的冷读 op p99 为主；单页 p99、热点多步 ITL、token/s、SLO goodput、A 峰值和 worker 核秒/op 为保护项。指标、预期方向、可接受的代价在数据出来之前登记。吞吐以共同墙钟计，累计线程时间不能从端到端时间直接扣除。
2. 用原版本对自身先做 A/A，采用和候选复测相同的冷暖、重启策略和样本数。正式每形状至少三组独立配对，按 AB、BA、AB 或随机且平衡的顺序执行，独立对象和新结果目录，记录每轮实际顺序、时钟、负载和降频。微基准每轮至少 256 个 op；若报告请求 p99，每轮至少 256 个请求并另列 ITL 个数。这个下限只用于筛选，256 个样本的尾部仍很薄。预期收益小、尾波动大或各轮方向不一致时增加配对与独立请求，保留各轮值，别把串行 token 当独立请求。
3. 写出一次归因的预测，例如“相同 8 个对象、相同有效字节，整步 SDK native get 从 2 降到 1；若跨机 RPC 未降则继续看 worker 拆批”。每个补丁附触发形状、证据、修改点、影响的路径和撤回提交。用诊断轮确认机制生效，再关闭额外 trace 做正式轮。更换实现或部署后重新采 A/A。
4. 按轮列出 `候选 − 基线` 的 p99、`候选 / 基线` 的吞吐、goodput、峰值和功能断言。与同形状 A/A 的配对差范围比较；方向一致、改善超出观测噪声、保护项在约定范围内且故障回归通过，才建议采用。若性能只在一种形状改善，考虑保留显式选项或给出适用范围。一次结果或一个 profiler 热点不足以修改默认值。
5. 交付一页结果：四仓 SHA/补丁、实际制品摘要和 flags、输入形状/选行 trace_id、冷暖与样本数、逐轮指标、实测 vs 待证假设、失败复现/阻塞项、下一条实验命令。现场保留原始 trace、认证材料和部署配置，只提交脱敏指标与可审阅的最小源码补丁。容量组另附 cgroup 归属、内存/队列和实际活跃请求数；融合分支另附同发布物的 staged/required 配对报告。

同一路径对比基线 A 和候选 B 时，可直接给工具一组独立运行的 replay JSON，或统一给 capture JSON。下面的文件名按“第几对／配对角色”命名；第 2 对可先运行 B，再运行 A。A/A 也用全新的运行，不复用 A/B 中的 A 文件。

```bash
set -euo pipefail
pairs=()
for r in 1 2 3; do
  pairs+=(--aa "$OUT/aa-$r-first.json" "$OUT/aa-$r-second.json"
          --ab "$OUT/ab-$r-base.json" "$OUT/ab-$r-candidate.json")
done
python -m onload_tests.optimization_pairs "${pairs[@]}" > "$OUT/optimization.json"
```

`aa_absolute_noise` 是 A/A 各对实测绝对差的最大值；`ab` 列出候选减基线的各项差值、吞吐比和保护指标。检查方向，再逐轮看差值是否越过 A/A 幅度。输出 `OBSERVATIONS_ONLY`：它没有统计置信区间，也无法代替发布时的功能及硬件取证。换路用 RH 的 `route_compare`，改变准入上限用 `replay_pressure compare`，这样各自的比较条件才成立。

<a id="field-identity"></a>
## 如何复核现场两次运行使用同一套软件

在现场私有目录创建一个 JSON 清单、一个随机密钥。整个活动共用一个密钥；只允许测试账号读取。首次可执行 `(umask 077; set -C; openssl rand 32 > "$EVIDENCE_KEY_FILE")`。两端 worker 的 `*_sha256` 取正在运行的可执行文件（Linux 可对 `/proc/$PID/exe` 计算 `sha256sum`）。启动参数从运行进程展开，规范化可变的测试目录、PID 等，保留所有影响放置、内存、传输、回退、计时的生效值，分别计算摘要。以下是字段模板；将示意值换成现场实际值。driver/runtime 和 UB 版本取实际加载环境，provider、绑定包记录已安装制品的版本或哈希，在同台端点的两种读路径上都填同一个安装事实。

```json
{
  "schema": 1,
  "software": {
    "worker_a_sha256": "<A worker SHA-256，64 位十六进制>",
    "worker_b_sha256": "<B worker SHA-256，64 位十六进制>",
    "driver_version": "<实际驱动>", "cuda_runtime_version": "<实际 CUDA runtime>",
    "ub_version": "<实际 UB 版本>", "provider_build": "<安装的 provider，纯 staged 可记 absent>",
    "bindings_build": "<安装的绑定及版本>"
  },
  "deployment": {
    "worker_a_common_flags_sha256": "<A 生效公共参数 SHA-256>",
    "worker_b_common_flags_sha256": "<B 生效公共参数 SHA-256>",
    "topology_id": "<PCIe/NUMA/UDMA 及两机拓扑清单标识>",
    "placement_id": "<固定的 A reader、B owner 角色与放置标识>",
    "observer_profile_id": "<两端 profiler/计数器、绑核与测试策略标识>"
  }
}
```

在 DataSystem 的两个运行中同传 `--deployment-manifest "$DEPLOYMENT_MANIFEST" --evidence-key-file "$EVIDENCE_KEY_FILE"`。工具读取 Python/SDK、原生客户端和所用算子文件、解析客户端配置，结合现场清单计算带密钥的身份标识。框架及系统级清单仍应单独登记，测框架时要在实际进程核对。清单核对与物理链路取证分开；相同的标识不能证明某个端口承载了流量。现场原始 JSON、私钥及认证文件保留在本机。

## 开发机已核对的迁移结果（2026-12-13）

同一台 VM 上启动两个真实 B089 worker。先用 compat 的共享包与 SDK `153e3f226`，再用 RH 的共享包与 B089 SDK `9c214434f`，均走 staged CPU，保持相同 worker、配置、输入、窗口和单核亲和性。两次均回显各自的采集 ID，软件标识不同，配置、放置、路线标识和选行轨迹一致。跨版本的前缀与私有快照另在内存 KV 中双向读写通过。

| 观测 | compat staged | RH/B089 staged |
|---|---:|---:|
| 完成请求 / token / 通过参考校验的 attention 输出 | 3 / 9 / 18 | 3 / 9 / 18 |
| miss 行 / 实读分片 / 有效字节 | 36 / 29 / 2,304 B | 36 / 29 / 2,304 B |
| A 的 SDK 物化字节 / 窗口峰值 / 结束占用 | 14,848 B / 1,536 B / 0 | 14,848 B / 1,536 B / 0 |
| 初始仅 B 的分片 / 读后抽样中在 A 的分片 | 24/24；21/21 | 24/24；21/21 |
| 慢 ITL 和 TTFT 诊断的完整批次层区间数 | 12 | 12 |

该样本用 FP16、plane-major、2 层、2 个头、头维 8、32 行历史、每页 8 行，top-k=4，稳定段每层每步 1 行 miss，最多活跃 2、batch=2、读线程 1。此次 loopback 通过了迁移行为核对；采集记录明确缺少专用内存 cgroup，未测量 GPU、URMA、RH2D 和硬件 p99。现场仍需完成相同放置/作用域下的 staged 性能迁移复验。
