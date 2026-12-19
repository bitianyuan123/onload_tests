# R8　现场 agent 测试、分析及迭代任务

建议复用熟悉现场授权、设备恢复和 provider 的会话，另建干净工作树。新会话也可从本页开始。以下为可直接交给现场 agent 的完整指令。

## 目标和边界

在已授权的隔离环境独立完成复现、故障验证、性能定位、可逆优化和保留集复验。目标是在 A 的主机内存不足以容纳所有活跃 KV 时，利用 B 的内存维持并发，降低持续 decode 的 p99。另报完整请求生命周期与资源成本。先读 [R8 设计和开发机数据](residency-r8-design.md)、[环境恢复](rh2d-environment.md) 和 [R7 现场运行手册](residency-r7-field.md)。沿用 R7 的物理准入、容量和归档要求，版本和本轮新增实验以本页为准。

只可按现场授权 clone、fetch 或 pull 代码。禁止向外发文件、日志、截图、代码、补丁或原始数据，不可 push、上传或对外粘贴原始输出。两端及可选第三节点合计最多 50 个 UTF-8 文本交付文件，每文件不超过 5000 行，每行不超过 16 KiB，排除二进制、密钥、凭据、真实地址、租户和模型内容。原始 perf.data、设备 dump 及临时采集只在现场隔离区按规定处理。遵守 [现场留存规则](field-archive.md)。不可清理既有业务数据、重置未经授权的设备或改变全机内核参数。以下命令使用私有配置，勿将配置本身写进归档。

## 1　固定工作树并确认路径

| bitianyuan123 仓库 | 分支 | 固定提交及用途 |
|---|---|---|
| onload_tests | codex/rh2d-multirail | `0eed89d4fd9f120d4493beeac864157a2a20681a` 的代码和后续手册 |
| yuanrong-datasystem | codex/rh2d-multirail-b089 | `237c4e4f1326d73244fd0c43fdfb779ce9b5e6da`，现场优先 |
| yuanrong-datasystem | codex/rh2d-multirail-mainline | `17619dc46dab5cbacba4949ad549d70225311b49`，匹配的独立环境 |
| vllm | codex/hisparse-r8-vllm-9d96fcd | `61f82a792bb21af7b25db19c86c6a5368440c650`，新 worker 与块池 |
| sglang | codex/hisparse-r8-sglang-5a035f7 | `c50af1a2085ee5ed27703c6443196105215b6588`，新 coordinator 基线 |
| vllm-ascend | codex/rh2d-multirail | `c59a2b2590dd02b49de6bdf03a149875d8fd31a1`，有配套 NPU 时单独执行 |

Mooncake 先核对 0.3.14 wheel 和 master 是否配套，源码参照 `5370adc8975ad6971fc1fa35938d3ae5beef39e8`。不兼容时记录差异，保留能运行的稳定栈。先在原 R7 框架版本跑共享脚本，单独换 SDK，再换框架，避免把三个变量混入一个结果。不要在同一部署混用两版 DataSystem 组件。构建后核对 Python、so、worker、算子和实际 provider 的路径与摘要。

1. 按 [R7 第一节](residency-r7-field.md) 先验收单口、双连接、两独立 UDMA 口或 bond 的主存写，然后测试已获准的 GPU 子区间写和可见性。完成反序、部分失败、超时、迟到完成、注销与释放验证。观察到 nv_dma_buf_unmap_pfns 等异常先停止该设备的直写测试，隔离未决目标并按现场流程恢复。
2. 真实 required 要求授权、注册、post、完成、逐字节目标比对、保护区、流可见性、无 host fallback、最终排空均有证据。只有逻辑 rail 计数不能证明经过两个物理口。缺条件写 BLOCKED 并继续可执行的 staged、主存、软件或原生插件测试。
3. 用 [R8 验证命令](residency-r8-design.md) 先过协议及本地回归。不要把其中的临时 SDK 路径带入原生集群测试。检查 [vLLM 移植](r8-vllm-port.md) 和 [SGLang、vLLM 插件](r8-framework-upstream.md) 的配置。原版工厂单测、整块前缀恢复、逐层缺行恢复分开记录。

## 2　先定位管理开销和同键读放大

在 onload_tests 根目录运行。A_ID 和 B_ID 用本次启动取得的真实 worker ID。DS_CFG 指向 A 读 B 写、明确 owner、独立非持久化测试命名空间、没有 host_cache、足够窗口的配置。不要在配置里用相互冲突的开关。每次只操作自己生成的隔离对象。

```bash
set -eu
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
for retain in single group group single; do
  opts=()
  if [[ "$retain" == group ]]; then opts+=(--group-refs); fi
  python3 -B -m onload_tests.manifest_probe --config "$DS_CFG" \
    --owner-id "$B_ID" --consumer-id "$A_ID" --overlap --pages 8 --roles 2 \
    --requests 4 --steps 1 --live-manifest-bytes 65536 "${opts[@]}"
done
```

四个请求均解析 8 页和 16 个角色对象。验证键次数均为 96，逐页/分组验证调用应为 32/4。检查输出一致、逐层没有额外 resolve、清理后无窗口或活跃清单。再扫请求重叠度、清单预算、共享层数和热度。注入缺角色、第二层缺中间页、别名、固定失败、过期、并发取消及部分回收，确认最长连续前缀、引用归零和可重试清理。历史写、准入、持续读、增量新行、退出和离线回收分别计时。

下面是 3 组共享计划的可重放矩阵。使用 `packed_intervals=true` 的 staged 配置。开发机用 CPU、128 步、8 步预热。先核对调用数，再增加到至少 2000 个稳态步骤并换 CUDA。重复启动进程和独立部署，分开报冷启动与热态。

```bash
export HISPARSE_SPARSE_CHUNK_BYTES=576 HISPARSE_CHUNK_INDEX_MAX_BPS=0
export HISPARSE_PACKED_INTERVALS=1 HISPARSE_READ_POLICY=1
export HISPARSE_READ_MAX_RANGES=8 HISPARSE_READ_MERGE_GAP_BYTES=0
for order in ABC BCA CAB CBA BAC ACB; do
  for ((k=0;k<3;k++)); do
    arm=${order:k:1}
    case "$arm" in
      A) export HISPARSE_PACKED_REORDER=0 HISPARSE_SHARE_RANGES=0 ;;
      B) export HISPARSE_PACKED_REORDER=1 HISPARSE_SHARE_RANGES=0 ;;
      C) export HISPARSE_PACKED_REORDER=1 HISPARSE_SHARE_RANGES=1 ;;
    esac
    printf 'order=%s arm=%s\n' "$order" "$arm"
    python3 -B -m onload_tests.portable_onload_probe --config "$DS_CFG" \
      --mode staged --device "${DEVICE:-cpu}" --pattern hot --seed 1 --objects 4 \
      --fanout 2 --ranges 3 --page-rows 64 --row-bytes 576 \
      --warmup "${WARMUP:-8}" --steps "${STEPS:-128}"
  done
done
```

按每步 A、B、C 检查。实际原生读取 5、2、1 次，SDK 物化 13824、13824、9216 B，写入目标均为 13824 B。B 的 `read_reordered_calls_saved` 每步为 3，C 的 `read_joined_refs` 每步为 4。检查摘要、间隙、全命中零传输、释放及无回退。差异先查真实策略、索引、滚动升级、原生绑定及共享计划是否在同一个授权批次。逻辑读视图重复统计的字节不能用作链路流量。fanout 模拟同一源的多个消费者，真实并发请求另测。

## 3　分清硬件、存储和推理的差异

* 交叉 fanout 1/2/4、相同计划、完全不相交、部分重叠、热点轮换、均匀随机、连续和离散行。对照整页、单段、跨 gap 合并、多段和 auto。改 chunk 后重建对象。按实际占用记录元数据 B、A/B 窗口、物化 B、SGE、WR、doorbell、CQE 和实际 H2D 字节。
* 同轨迹复制为纯 required 配置，按 [R7 第四节](residency-r7-field.md) 设置 `--mode required --device cuda`。每次使 A 与 B 服务实际读取相同的策略，必要时在 B 重启相应的隔离服务。B 物化与 GPU 写分开计数。纯直写不启用本地热命中，混合策略另列。无软件或硬件证明时不能填入直写收益。
* 一个 B 上的多口只测传输层。额外存在独立 C 才按[多 owner 说明](r8-datasystem-native.md)运行 packed_owner_probe，先开 trace 验证旧版本只重试 C，再关 trace 分别跑 1、2、4 组上限。B089 需确认已有线程池开启。不能为凑两个 owner 占用业务节点。
* 按 [Mooncake 说明](r8-mooncake.md) 执行 rotating 和 fixed 的六轮快照探针。禁用、精确缓存和 `snapshot_keys=8, snapshot_cover_factor=4` 分开。后者配 `--warm-ranges` 仅用于支持原生区间的 staged 读者。用 portable_onload_probe 做八键预热时，可选 `--objects 2 --pattern cold --cold-groups 4 --fanout 1 --ranges 3`，检查 prepared_range_keys 为 8。超出预算返回 0 时不得算成预热命中。另测源池与双注册、租约过期、并发删除、重叠填槽、主机区注销。覆盖预热的成本计到准入。未知设备完成禁止转为成功。
* 按 [R7 第五节](residency-r7-field.md) 比较全量 HBM、原生框架 pinned、本机 DataSystem、远端 staged 和远端 required。附加缓存策略独立成组。固定布局、请求轨迹和命中顺序，扫 MHA 双平面、MLA、C4 分段、张量宽度、payload、层数、上下文、miss count、batch、并发和热点。固定 A 的内存上限，对照本地小批排队和远端高并发，绘制总 KV 及单请求 KV 到吞吐、排队、p50、p99 的曲线。覆盖单请求 10 GiB 以上，超容量据实标记。模型不可运行时单列逐层回放与代理 ITL，不能把合成耗时称为真实 TTFT/TPOT。

## 4　自主迭代并交付可复核证据

先做不带剖析的干净基线。独立采样轮用请求、步、层和提交批次对齐元数据、租约、排队、传输、通知、CPU 调度、GPU 执行、校验与回收。对共性慢层复查约 270 ms 周期，保留全 HBM 对照。获准时分别使用 perf、SPE、BPF、ftrace 和设备事件，输出样本数、丢样率、单位、热点函数和指令、调度等待、系统调用及 cache miss，记录采样扰动和关联误差。

按证据选择主瓶颈。冷查多就检查位置提示、TTL、失效范围与目录批次。小读慢就检查固定成本、跨 gap、SGE 及带宽。CPU 高就检查任务唤醒、锁、拷贝、校验和 NUMA。长尾就检查排队、空轮询、CQE 到达、同步和频率。仅在设备对有序完成、失败隔离和排空给出保证后改变通知策略。写路径单独看接受行、CoW、异步封页、积压和退出等待。

自行提出可被推翻的假设，每轮只改一个变量，修改实现和测试，先跑正确性及故障测试，再独立执行至少三对调序复测。保留无共享、低压力、被打散的热点和容量受限反例。记录所有失败和回滚。收益可信且无明显退化才更新基线，继续找下一个瓶颈。最后从干净提交按顺序重放补丁，在预留负载复验。提前写下停止条件和样本要求。没有可执行改进、超过授权预算或触及安全边界时记录原因。

在现场生成索引、实际提交与构建摘要、命令、矩阵覆盖与缺项、逐轮样本统计、慢层时间线、原始计数摘录、热点摘录、结论与反例、补丁顺序和复验结果。交付前合并小文件，核验总数、行数、文本编码和脱敏。只在允许的现场范围总结，禁止传出。
