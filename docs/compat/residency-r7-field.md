# R7 现场 agent 完整任务

建议沿用熟悉双机授权、provider 和设备恢复步骤的会话，在隔离工作树重新建基线。新会话从本页开始也可以。以下正文可整段交给现场 agent。

## 任务与安全边界

你负责在获准的测试环境独立完成复现、故障验证、性能分析、代码迭代、独立复测和补丁归档。目标是在 A 本机主存受限、B 供给远端容量时，让长上下文高并发 HiSparse decode 正确取回本步缺行，并降低可复现的 p99、CPU 和每个有效字节的开销。必须证明数据实际走过的路径。先读 [R7 设计和本机数据](residency-r7-design.md)、[UB 和 RH2D 重建](rh2d-environment.md)、[部署准入](rh2d-residency-field.md)、[Mooncake 注册](mooncake-transports.md)、[Ascend 限制](r7-ascend-bridge.md) 和 [归档规则](field-archive.md)。旧手册只复用明确指向的步骤，版本和判据以本页为准。

**保密要求适用于全部阶段。** 仅允许在授权环境 clone、fetch 或 pull 获准的代码。禁止推送、上传、对外传输任何文件、代码、日志、补丁或截图，不能把原始资料粘贴给外部服务。原始数据在各自机器私有目录，按现场制度处理。最终只在现场保留经过脱敏的 UTF-8 文本，所有机器合计最多 50 个文件，每个最多 5000 行、每行最多 16 KiB，包含补丁、索引、说明和失败记录。禁止二进制、压缩包、编码伪装、密钥、地址、路径、身份和真实请求数据。最终会话只回报获准的脱敏结论与阻塞项。

### 1　固定版本和物理准入

下面仓库均取 bitianyuan123 的 fork。记录实际 HEAD、子模块、构建参数和加载库摘要，脚本与二进制要同版。现场未提交改动留在原工作树，另建干净工作树。不要切换共享服务或改写他人历史。

| 仓库 | 分支 | 复测版本 |
|---|---|---|
| onload_tests | codex/rh2d-multirail | `60d67bd53acadd6c649c59bbf4e4179768daa9fa`，本手册随后的文档提交可用 |
| yuanrong-datasystem | codex/rh2d-multirail-b089 | `ca22a245f1163924b6faaf2c5b8edd384e4d3cc4` |
| yuanrong-datasystem 主线 | codex/rh2d-multirail-mainline | `871a1deb43517e2e0f68bab6a7654632f4d90663`，在适配的独立环境验证 |
| vllm | codex/rh2d-multirail | `baa782ca6cd9fa23e07b1cf8ee120ea622c62a2a` |
| sglang | codex/rh2d-multirail | `381a7c1405e0832916fd4ac6c0cdde321259204a` |
| vllm-ascend | codex/rh2d-multirail | `c59a2b2590dd02b49de6bdf03a149875d8fd31a1` |
| Mooncake | 独立原生构建 | `5370adc8975ad6971fc1fa35938d3ae5beef39e8`，记录真实 wheel 版本和差异 |
| LMCache-Ascend | 交换接口对照 | `c5eb685edf9e2e4b57b3b6b7d4fc789ede7a5276` |

1. A 挂 GPU，B 仅需供给 DRAM。沿用已稳定的 openEuler、UMDK B089、驱动和 CUDA。在 A/B 成套再生 proto、编译 SDK、原生 client、pybind、worker、master、算子和站点库，确认 Python 实际加载对应文件。主线的 Coordinator 等依赖独立运行。不能混用不同协议的 worker 或复用上次的旧 DSO。记录 A/B NUMA、绑核、实际 PCIe 协商、UDMA 设备、端口、bond、队列、GPU 拓扑、内存和锁页上限。
2. 先做单口、双口写主存，再在已有安全准入下验证单口、双口写 GPU 子区间。分别测单路、双连接同端口、双设备、bond 中可用的组合。每次核对目标摘要、未写哨兵、端口增量、WR/SGE/CQE、顺序和可见性。验证超时、单轨拒绝、部分投递、乱序、迟到、受限目标和隔离。用批准的故障注入与流量反证，不影响共享业务。不能凭连接数推断双物理口。
3. 历史出现过 `nv_dma_buf_unmap_pfns` 异常。不得擅改内核、驱动、固件、IOMMU、ACS 和安全策略。有 Xid、驱动告警、未知完成、迟到写或异常注销，立刻停止相关路径，保留源、目标和注册，按现场授权流程排空恢复。禁止重用目标、超时后直接 free 或自动改走 staged。GPU 未准入就单独做主存、SDK、CPU 和其他安全对照。
4. R7 只对分块索引的不可变内存对象做 packed 对照。A_CONFIG 指向现场新命名空间的 JSON 文件，local=A、owner=B、durable=false，无 host_cache、无显式 packed_intervals 覆盖项，默认 staged。A_ID/B_ID 从目录取得，SDK 窗口至少 2 MiB 并覆盖最大测试页和在途预算。关闭预取、整页提升和合并间隙。保证 A 的普通 worker Get 可达，停用这条对照上的内置 RemoteH2D 或其他劫持读路由的配置。要求 A/B 权限和清理范围明确。

在 onload_tests 根目录激活匹配的环境。所有示例使用 Bash，PRIVATE 每次换新的私有临时目录，临时输出只在本机使用。以下 python 指向激活环境中的 Python 3 解释器。

~~~bash
set -euo pipefail
umask 077
: "${PRIVATE:?}" "${A_CONFIG:?}" "${A_ID:?}" "${B_ID:?}"
mkdir -p -m 700 "$PRIVATE"
client=(--config "$A_CONFIG" --consumer-id "$A_ID" --owner-id "$B_ID")
export OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
export HISPARSE_REPLAY_FENCE_LAYERS=1 HISPARSE_REPLAY_OBSERVE_EVERY=0
export HISPARSE_REPLAY_BATCH_INDEX=0 HISPARSE_REPLAY_HBM_UPLOAD_BYTES=0
unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES HISPARSE_READ_TRACK_PAGES
unset HISPARSE_LIVE_MANIFEST_BYTES HISPARSE_SPARSE_CHUNK_BYTES HISPARSE_CHUNK_INDEX_MAX_BPS HISPARSE_READ_POLICY
unset HISPARSE_PACKED_INTERVALS HISPARSE_READ_RANGE_COST_BYTES HISPARSE_READ_SGE_COST_BYTES
unset HISPARSE_READ_FIXED_COST_BYTES HISPARSE_READ_MERGE_GAP_BYTES
python -B -m unittest -q onload_tests.test_packed_interval_probe onload_tests.test_owner_hint_recovery \
  onload_tests.test_session onload_tests.test_portable_onload_probe onload_tests.test_sparse_reads \
  onload_tests.test_sparse_probe onload_tests.test_owner_gather onload_tests.test_residency_matched
python -B -m onload_tests.provider_preflight --config "$A_CONFIG" --mode staged
python -B -m onload_tests.residency_smoke "${client[@]}"
for p in 0 1; do
  for c in 576 4096; do
    HISPARSE_PACKED_INTERVALS=$p python -B -m onload_tests.sparse_probe "${client[@]}" \
      --chunk-bytes "$c" --output "$PRIVATE/sparse-$p-$c.json"
  done
done
~~~

记录所有跳过项。返回 77、INCOMPLETE、缺回执和未证实的物理路径按受阻处理。修复后从新目录重跑。不能用 CPU mock 替代硬件准入。

### 2　先证明确实少查、少搬、无整页副本

A 短时启动参数为 `--hisparse_owner_hint_entries=4096 --hisparse_owner_hint_ttl_ms=2000 --hisparse_owner_hint_trace=true --enable_worker_worker_batch_get=true --v=1`，B 加 `--v=1`，确保两端日志不采样。先在隔离、可销毁的非持久命名空间运行。下列清理开关只允许删除本探针创建且排空的临时对象。A_ACCESS、A_INFO 和 B_INFO 指本机 worker 的 access 和 INFO 日志。轮转时重复提供同名参数。按现场许可只在两端同步随机测试 ID，禁止复制日志。

~~~bash
# A
python -B -m onload_tests.owner_hint_recovery run "${client[@]}" --packed --ttl-ms 2000 \
  --allow-ephemeral-purge --output "$PRIVATE/recovery.json"
ID=$(python -c 'import json,sys;print(json.load(open(sys.argv[1]))["run_id"])' "$PRIVATE/recovery.json")
python -B -m onload_tests.owner_hint_recovery scan --packed --run-id "$ID" \
  --a-access "$A_ACCESS" --a-info "$A_INFO" --output "$PRIVATE/a-audit.json"
# B，在本机准备 PRIVATE、ID、B_INFO。仅 TCP 对照去掉 --expect-dma
python -B -m onload_tests.owner_hint_recovery scan --packed --expect-dma --run-id "$ID" \
  --b-info "$B_INFO" --output "$PRIVATE/b-audit.json"
~~~

要求两端 OBSERVED 且 trace 摘要一致。冷、混合、热、重建、新提示、过期六个阶段，在同一目录分区预期 QueryMeta 事件 1/1/0/1/0/1，重建时先拒旧版本再定位，A 无整页副本。跨分区、多 owner、日志缺失或 TTL 被调度打断时，另做单分区正控，保留差异和解释。核对 B 的 dma 标记及真实端口增量。原 R6 worker_metadata_probe 只用于 packed 关闭时的分轮对照。按 [R6 诊断](r6-worker-probe.md) 留下未启用提示、冷键和整读控制。加测错租户、代次、缺对象、整批某一键失败、重复或重叠区间、越界、预算溢出、坏摘要、回收拒绝及迟到完成。

### 3　分轮、跨间隙合并、多区间直接对照

先关两端 VLOG 与提示跟踪。保持 worker 批量配置一致，按 entries=0、4096、4096、0 的顺序在独立部署和全新目录执行下列块，记录 TTL。先以每轮 120、预热 8 做短测。正式用以下各 1000 次、六种顺序，至少再以新进程和独立种子复验。控制热状态和轮间清理，不能拿 R6 历史数字做分母。

~~~bash
mkdir -m 700 "$PRIVATE/pairs"
r=0
for order in 'legacy packed merged' 'packed merged legacy' 'merged legacy packed' \
             'merged packed legacy' 'packed legacy merged' 'legacy merged packed'; do
  for mode in $order; do
    python -B -m onload_tests.packed_interval_probe "${client[@]}" --mode "$mode" \
      --objects 8 --batch 4 --ranges 3 --chunk-bytes 576 --seed 917 \
      --warmup 32 --iterations 1000 --check-every 32 --output "$PRIVATE/pairs/$r-$mode.json"
  done
  r=$((r+1))
done
python - "$PRIVATE/pairs" <<'PY'
from pathlib import Path
import sys,json,statistics
a = [json.loads(p.read_text()) for p in sorted(Path(sys.argv[1]).glob("*.json"))]
assert len(a)==18 and len({x["workload_sha256"] for x in a})==1
for m,(calls,keys,n,copy) in dict(legacy=(3,12,6912,6912),merged=(1,4,11520,0),packed=(1,4,6912,0)).items():
    b=[x for x in a if x["mode"]==m]
    assert len(b)==6
    for x in b:
        assert x["status"]=="VERIFIED" and x["consumer_replicas_observed"]==x["window_used"]==0
        assert x["selected_bytes_per_iteration"]==6912
        assert (x["native_calls_per_iteration"],x["native_keys_per_iteration"],
                x["materialized_bytes_per_iteration"],x["sdk_copy_bytes_per_iteration"])==(calls,keys,n,copy)
    print(m,[(q,statistics.median(x["wall_ns"][q] for x in b)) for q in ("p50","p95","p99")])
PY
for n in 2 8 12 13 14 26 27 64 256; do
  python -B -m onload_tests.packed_interval_probe "${client[@]}" --mode packed --objects 8 \
    --batch 2 --ranges "$n" --chunk-bytes 576 --seed 917 --warmup 4 --iterations 32 \
    --check-every 1 --output "$PRIVATE/boundary-$n.json"
done
~~~

单独补测 batch=1 的 12/13/14、26/27 段，batch=2 的 127/128/129 段，分别跨 WR 和 256 源项分组边界。扩展 1/4/16 键，1/8/64/256 活动对象，不同 gap、块宽、稀疏密度、相同有效负载和相同物化负载。单段基线用 owner_hint_bench。区分目录、每键固定、RPC 分发、临时 SHM、验证、SDK 拼接和链路的贡献。计数要分别给出有效字节、校验块覆盖、原生物化、真实链路增量、A/B CPU 和 RSS。微基准只计 SDK acquire，不能给它冠以 decode 或 GPU 延迟。

### 4　同轨迹比较 staged、required 与 Mooncake

按 [provider 接线与强制验收](residency-r5-field.md) 第二阶段恢复已获准的 registered provider。先单路，再双路。严格 required 配置无 host_cache，不允许 auto 或回退。确保 A 的目标导出绑定 CUDA 真实子区间和消费流，B 的权限服务能识别本次动态创建的隔离空间、对象与请求，提供批量源验证和回执。用 `device_gather_limit=4`、`HISPARSE_DIRECT_DEPTH=1` 起步。B 单独设置同一读策略、分块参数、packed 开关和限额，重建对应会话。A 环境不会自动更新 B。只有 B 的本地读取享受这一优化，外部直写不经过 A 的普通目录提示。B 缺少授权时停止 required，保留 staged。

在已验收部署准备 DS_REQUIRED、MC_STAGED、MC_REQUIRED 三份私有配置文件和 A_CONFIG，参数值是路径。按[注册接口](mooncake-transports.md)保证 MC 只有 B 贡献全局段，A 的 global_segment_size=0。用获准的私有 master 及同一受信租户。若要独立发布客户端，给 portable_onload_probe 加 `--writer-config "$WRITER_CONFIG"`，该客户端运行在调用进程，不能据此推断物理位置。所有路径均验证真实放置。探针会创建唯一命名空间并清理自己的合成对象，异常需人工确认设备和注册已安全排空才能恢复。站点若无法动态授权，先完成授权适配和故障测试。

~~~bash
export HISPARSE_SPARSE_CHUNK_BYTES=576 HISPARSE_CHUNK_INDEX_MAX_BPS=0 HISPARSE_READ_POLICY=2
export HISPARSE_READ_MAX_RANGES=8 HISPARSE_READ_MAX_PERCENT=65 HISPARSE_DIRECT_DEPTH=1
run_trace_r7() {
  local tag=$1 cfg=$2 mode=$3 device=$4
  shift 4
  python -B -m onload_tests.portable_onload_probe --config "$cfg" --mode "$mode" --device "$device" \
    --page-rows 64 --row-bytes 576 --objects 4 --ranges 3 --steps 1000 --warmup 32 \
    --pattern mixed --seed 42601 --cold-groups 4 "$@" >"$PRIVATE/$tag.json" 2>"$PRIVATE/$tag.private"
}
export HISPARSE_PACKED_INTERVALS=1
run_trace_r7 ds-cpu "$A_CONFIG" staged cpu
run_trace_r7 ds-staged "$A_CONFIG" staged cuda
run_trace_r7 ds-direct "$DS_REQUIRED" required cuda
unset HISPARSE_PACKED_INTERVALS
run_trace_r7 mc-staged "$MC_STAGED" staged cuda
run_trace_r7 mc-direct "$MC_REQUIRED" required cuda
~~~

按准入结果分段执行。若仅有 CPU，就使用 staged cpu。未获准的组合记受阻。对比 output_sha256、trace、selected_bytes、all_hit_unchanged 和 cleanup。每组预期选中 6912000 B，计时不含预热，分开 call_ns、wall_ns、thread_cpu_ns。先跑 DS 分轮再跑 packed，按需在 B 同步开关。比较准入和稳态的 resolve 次数、原生调用、键次、段数、owner_sparse_contiguous_bytes、sparse_contiguous_bytes 及拼接、写入和故障回执。物理证据来自独立观测，探针的 physical_transport_verified 保持 false。hot/cold 指目标工作集，另测真实缓存命中。该探针不含真实 attention 和新增行写回。

**Mooncake 独立验收。** 在具备匹配依赖的私有环境按 [原生探针](mooncake-store.md) 先验证普通 TCP。下面的 master 是本机临时进程，只验证客户端和字节协议。库与 ARM64 环境不匹配时查同源码构建，禁止替换正在使用的 UB 软件栈。

~~~bash
export HISPARSE_PROTOCOL_FILE="$DS_TREE/python/yr/datasystem/hisparse.py"
export MOONCAKE_TEST_MASTER="$MOONCAKE_MASTER"
python -B -m unittest -q onload_tests.test_mooncake onload_tests.test_mooncake_transport \
  onload_tests.test_mooncake_frameworks onload_tests.test_portable_onload_probe
python -B -m onload_tests.mooncake_probe --master-bin "$MOONCAKE_MASTER" --source-pool --native-host
~~~

- 核对实际加载的 liburma、USE_UB、protocol=ub、设备发现、注册区间和真实端口增量，排除 mock_urma.cpp。对照 TCP、UB 及可用的 RDMA。证明段属于 B 后，比较 staged copy、原生 fill_path=mooncake、站点 dualreg、纯 required 单口与多口。原生填充与站点 provider 互斥。分组比较 snapshot_keys=0/工作集一半/全部，检查 lease 过期、迁移、旧键拒绝和恢复。
- A 的 pinned 槽、B 的 BufferPool 长期源注册、自有全局存储段必须分开验。B 长期注册时先关闭其软件源缓存。对比逐次注册与整池注册，检查池高水位、切片复用、越界拒绝、校验失败及迟到完成。只有具备 CUDA、支持 buffer_ptr 重载和离线管理条件的独占节点才尝试 mount_mooncake_storage，0.3.14 的本地测试 wheel 没有该重载。普通 B 无 GPU 时允许只做 B 的 URMA 注册。未能取得原生副本的可撤销读租约时保留 B 物化，禁止直接解引用副本描述符。不得在线卸载共享段。
- 如有 NPU 节点，按 [Ascend 页接入](r7-ascend-bridge.md) 先对两个 store 跑 `python -B -m onload_tests.ascend_probe --config "$PRIVATE_STORE_CONFIG" --device npu --read-policy auto`，再做 page、sparse、原生 AIV 对照。验 3 行 1968 B、两批、目标间隙、层边界、全命中零读。LMCache 验单平面锁定 CPU 页的发布和恢复。验证 scheduler 明确下发页身份、eager 执行和模型逐层一致后再报框架接入。禁止缩减原 Host 池或宣称已实现 NPU 直写。无设备时继续 CPU 合成对照。

### 5　持续 decode、完整生命周期与容量

隔离微基准后，在干净 shell 重新执行第一阶段的环境准备，确保没有遗留调优变量。用 [R5](residency-r5-field.md) 第一阶段的 manifest_probe、sparse_layouts 和框架用例验证预填只写一次、共享前缀、缺口、CoW、私有尾页、追加、并发释放与取消。DS 真实双模式使用同部署清单、证据密钥和空命名空间。下面的 origin 使用 256 B 块，切换前先在 B 给当前组加载完全一致的策略和授权上限。R7 不要求 Mooncake 冒充 DataSystem 的目录和部署证明。

~~~bash
: "${DEPLOYMENT_MANIFEST:?}" "${EVIDENCE_KEY_FILE:?}"
common=("${client[@]}" --deployment-manifest "$DEPLOYMENT_MANIFEST" --evidence-key-file "$EVIDENCE_KEY_FILE")
printf '%s\n' '{"seed":42601}' >"$PRIVATE/train.json"
printf '%s\n' '{"seed":93143}' >"$PRIVATE/hold.json"
printf '%s\n' '{"env":{"HISPARSE_SPARSE_CHUNK_BYTES":256,"HISPARSE_CHUNK_INDEX_MAX_BPS":0,"HISPARSE_PACKED_INTERVALS":1,"HISPARSE_READ_POLICY":2,"HISPARSE_READ_MAX_RANGES":8,"HISPARSE_READ_MAX_PERCENT":65,"HISPARSE_READ_RANGE_COST_BYTES":0,"HISPARSE_READ_SGE_COST_BYTES":0,"HISPARSE_READ_MERGE_GAP_BYTES":0,"HISPARSE_READ_FIXED_COST_BYTES":0}}' >"$PRIVATE/packed.json"
run_matched_r7() {
  local label=$1 policy=$2
  shift 2
  python -S -m onload_tests.residency_matched plan --shared-policy "$policy" "$@" >"$PRIVATE/$label.plan"
  python -B -m onload_tests.residency_matched run "${common[@]}" --shared-policy "$policy" "$@" \
    --out "$PRIVATE/$label" >"$PRIVATE/$label.summary"
  python -S -m onload_tests.residency_matched compare --out "$PRIVATE/$label" >"$PRIVATE/$label.recheck"
}
run_matched_r7 smoke-r7 "$PRIVATE/packed.json" --case smoke --rounds 1
run_matched_r7 train-r7 "$PRIVATE/packed.json" --case origin --workload "$PRIVATE/train.json" --rounds 3
run_matched_r7 five-r7 "$PRIVATE/packed.json" --case origin --workload "$PRIVATE/train.json" --rounds 3 --five
~~~

1. 按 [R5 第三、四阶段](residency-r5-field.md) 的命令补齐 plain、索引整读、分轮、合并、精准、自动各组。关闭 packed 时设 0，page 组也关。required 受阻时使用其中的 staged-only 命令，分别加入相同的各组设置。不要改匹配器绕过证据、完整性或有效样本要求。如果没有真实多段命中，保留 no_verified_packed_read，换更离散的轨迹再验。不得给 EXPLORATORY_ONLY 排名。
2. 第一轮同参数只变传输路径，第二轮对比各自经过验证的最优配置并列出差异。五路覆盖全量 HBM、框架原生 pinned、本机 DS、远端 staged、远端 required。混合缓存另列。原生 pinned 限实际支持的布局，其他布局的代理不参加原生排名。另以公共回放比较 Mooncake。对每一项核对布局、调度、输入摘要、真实 miss、增量写回、结束未封存量和 drain。不要把预填历史按每步重复写入。
3. 扫描 linear、split-kv、plane-major、head-major、padding、C4 和设备允许的 C8，区分真实设备核和 CPU 映射。页 16/64/256 行、行宽和张量形状、dtype、校验块 1/2/4/8 行与 4 KiB、表预算 0/100/300/1000 bps。改变 top-k、真实 miss 0/少/多、payload、热点、滑窗、前缀复用、batch 1/4/8、活跃请求、层数、跨封页步数及客户端并发。记录实际样本分布。
4. 容量从 10 GiB 级单请求开始，先算两端 HBM、DRAM、SHM、pinned、注册和清理峰值。在获准资源预算内限制 A 主存，1/2/4 活跃逐级扩展。固定到达序列和总工作量，对比 pinned 降并发排队、池化保持并发。不可容纳要独立报告，不触发 OOM。画总 KV、单请求 KV、miss、batch、payload 对有效带宽、p99、吞吐和排队的曲线。区分全生命周期、稳态、代理 TTFT/ITL/TPOT 与真实模型值。

### 6　定位、改代码、反证与归档

按请求、步、层、批次和队列关联分段时间。拆开历史写与回收、准入、目录、固定、申请 SHM、队列等待、原生读取、校验、拼接、注册、门铃、CQ 等待、消费流可见、H2D 或直写、attention、增量写回和排空。报告关键路径与重叠区间，不累加或相减分位数来归因。计时关闭细日志。另开有限诊断窗口，按授权用 perf、SPE、BPF、ftrace 和 CUDA 事件，核对 syscall、上下文切换、唤醒、锁、NUMA、cache miss、热点指令、GPU 提交间隙及周期慢层。用无采集和全 HBM 控制区分系统干扰。权限不足时注明缺口。

| 主要证据 | 下一轮只改变一个因素 |
|---|---|
| QueryMeta 降低而耗时仍高 | 固定有效与物化字节，比较同键单段、多段与多键，分解逐键锁、序列化、跨 owner 排队、worker 到客户端的复制。若复制占主导，试有租约的紧凑 SHM 直交，验证超时及重用边界 |
| 离散读取更慢 | 各自标定分轮 R、packed S 和固定 F，按新增时间乘实测字节率换算。扫 gap=0/1/2 块、最大段数和整读阈值。跨 13 SGE 与 256 源项比较门铃、CQE 和 CPU |
| 通知或队列占主导 | 量每轨有效字节、SGE/WR、WR/post、CQE/poll、空轮询和唤醒。能力允许时先扫 SGE，再 post_chain 1/2/4/8、cq_batch 1/8/16/32、有限 spin 与并发深度。单独验证乱序和部分投递，不能取消逐项完成保证 |
| 重复读或写回占主导 | 分别试有限元数据缓存、A 热页缓存、B 源池和双注册、按需预取、私有尾页、异步封页及有界流水。统计命中、过取、抖动、注销、峰值及尾部排空。不能靠无限整页复制换速度 |

每轮写出证据、假设、可推翻条件和成功门槛，独立实现可逆改动并补测试。先做正确性和故障，再做至少三对 AB/BA 和反序交叉复测，报告每对结果、离散度、可信区间方法、CPU 和容量代价。收益超过噪声且无明显退化才更新当前基线，保留原始基线，失败记录原因并回滚自己的变更。按主瓶颈继续下一轮，直到没有可安全验证的高价值假设。最后用 seed 93143 和未调参形状做独立保留集，在干净工作树按补丁顺序执行 git apply --check、应用、重建、复验。绝不推送。

按 [field-archive](field-archive.md) 在两机独立核查及合计文件预算。建议 A 32 个、B 18 个，上限含增补材料。保留版本、命令、部署参数摘要、试验矩阵、顺序和分母、逐轮分位数、慢样本和分层正常样本、热点调用链和计数器、失败与负结果、脱敏文本补丁及重放结果。最后回答多区间在哪些负载优于整页和合并、直通是否真到 HBM、双口是否真实叠加、哪些后端可部署、何时降低并发更合算。遗漏或受阻的证据单列，给出下一步可执行的最短验证。
