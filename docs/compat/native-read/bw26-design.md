# BW26　稀疏读的窗口调度、封页与主机容量

[开发机实测数据](bw26-shm.json) · [两站起点](bw26-field.md) · [光站任务](bw26-optical.md) · [电站任务](bw26-electric.md) · [轨迹](bw26-shape.md) · [容量](bw26-capacity.md) · [系统采样](bw26-topdown.md)

## 1　需求和基线

目标是在主机无法容纳全部活跃 KV 时，维持请求并发并控制层时延、CPU 和尾部延迟。先回答同一进程何时有足够的工作可并发，再回答额外资源是否缩短了整批请求的完成时间。保持单边 Client READ 以及代理回退的协议边界、对象可见性和故障恢复。BW26 在独立分支上接续 BW25，现场只部署 B089。

| 组件 | 分支 | 本次对照 |
|---|---|---|
| onload_tests | codex/bw26-campaign | 以任务书指定的修订固定适配器、测试、分析和验收。BW25 基线 8e045506 |
| DataSystem 现场 | codex/bw26-b089 | 32070574a67dc94787818a655c69e808bd58bd93 |
| DataSystem 主线兼容 | codex/bw26-mainline | d12280660eb810475a77a68ababe2df69b9aff49，延续项目已有主线快照，仅开发机 |
| vLLM | codex/bw26-vllm | a70aec72494d5f28ee41693ae0b622147fda24bb |

### 电站 BW25 给出的优先级

来源为 electric-bw25.log 的冻结矩阵 batch 组，B256、16K、K=1024、reuse90、128 步、单层 656 B 行。时间均为 ms。活跃步不含最终排空，含排空均值为 (Σ step.wall + drain)/128。p99 是活跃步分位，末步加排空单列。没有将准入、回收和步骤之间的校验计入该均值。

| 历史所在位置 | 活跃步 p50 | 活跃步 p99 | 活跃步均值 | 最终排空 | 含排空步均 | 末步加排空 |
|---|---:|---:|---:|---:|---:|---:|
| HBM | 0.190 | 0.362 | 0.309 | 0.059 | 0.309 | 0.252 |
| 框架 pinned | 1.997 | 2.161 | 2.215 | 0.064 | 2.215 | 2.055 |
| 本地 DS | 2.759 | 12.865 | 3.221 | 430.632 | 6.585 | 436.100 |
| 远端 DS | 9.565 | 104.245 | 13.554 | 1,355.476 | 24.143 | 1,735.562 |

本地相对 pinned 多 4.370 ms/步，其中 3.364 ms 来自排空差额，约占 77%。远端相对本地多 17.558 ms/步，其中 7.225 ms 来自排空差额。剩余 10.333 ms 包含读取、CPU 计划、注册、并发写侧干扰和等待。仅有这些数不能认定 URMA 耗尽，不能把排空全部归入某个 RPC。BW25 的 D4 读策略在 B64 scatter 留出点的均值比约 0.834，收益限定在该形状。光站 BW25 的候选须用其最终原账复核，不在这里预报。

## 2　从实现选择到可证伪假设

| 可复用的经验 | BW26 落点和边界 | 如何判断有用 |
|---|---|---|
| KVAF 的 `batch_get_schedule.h` 将工作分两组，用两条 FIFO、完成点和组复用控制生产消费。`runtime/src/cpu_pull_urma.cc` 使用深度 8192、波次 1024、每门铃 32 WR，先向多队列发起再轮询 | 保留多 SQ、独立 JFC、按可用额度领取工作。签发、读者、GPU 持有分别计数。在当前行进入 GPU 处理前可补入下一窗。历史地址和目的槽随步变化，不能照搬固定 WQE 或把 KVAF 的参数当成设备规格 | 固定 miss、行宽、授权、核数和字节，比较补位、SQ 空段、CPU ns/行和已退休 WR。只有一个窗口时并发无可用工作 |
| DataSystem 原生整池注册、连接复用、发送队列和分批完成处理 | 复用 Worker 生命周期与 SDK 预绑定的真实地址、共享快照和批量归还。沿用链式 post、已有 CQE 批处理和逐 WR 错误追踪。新增读者等待与签发队唤醒可单独切换 | 每 SQ/JFC 给出实际 WR、post、CQE、积分、峰值、断供、失败与释放。软件采样不能证明设备内部占用。没有严格保序、部分提交和失败回收证据时保持组尾 CQE 关闭 |
| BW23–25 的批内页表、原池映射、历史和私有页解耦、异步封页 | 保留父槽、快照、融合授权、分批封页和数据直读。按工作量切换读者，避免小批排队。异步写回仍需汇合。原有高成本组合保持可回退 | 检查实际生效计数、平均值、p99、CPU、排空和生命周期，冻结后再看相同到达队列的容量结果 |

## 3　模块和调用关系

```mermaid
sequenceDiagram
    participant R as vLLM HiSparseRuntime
    participant T as PageTransfer
    participant I as DS Client Table
    participant Q as ReadLane / SQ
    participant B as B Worker pool
    participant G as CUDA stream
    R->>T: try_native_rows(pairs, targets, indexes)
    T->>I: acquire_indexed_rows / submit_indexed_rows
    I->>I: row to slice, grant, address, exact spans
    I->>Q: queue bounded window
    Q->>B: URMA READ (WR chain)
    B-->>Q: payload to registered window
    Q-->>T: completion and lease
    opt next window fits
        T->>I: submit_indexed_rows(next)
    end
    T->>G: hisparse_copy_registered(descriptors)
    G-->>T: completion fence
    T->>I: release / owner retire
    R->>T: mirror private row
    T->>I: commit closed pages
    I-->>T: confirmed ObjectRef
```

图中 B 是已持有授权的远端内存，单边 READ 不要求 B 的 CPU 每次接收应用请求。准备期建立对象、页表、物理授权和注册窗口。热路径命中本地页表和已有租约才允许免 BIND 与 READ RPC。撤销、冷授权、写入、清退和故障恢复仍有控制操作。使用 A Worker 代理时仍遵守 RPC 约束。没有增加应用 owner 或独立 issuer 服务。

| 所属模块和入口 | 输入及约束 | 处理与输出 |
|---|---|---|
| DS `native_row_index.h`、`native_row_plan.h` | 请求已有页表、逻辑行、页内偏移、父对象身份、长度与区间授权 | 走紧凑块的两个历史段，查例外项或稠密表，得到带范围约束的物理源。`DS_NATIVE_READ_SPARSE_TAIL=1` 每块可再保留两个例外项，碎片继续增加才退回稠密表。保存、释放和更新沿用读保护 |
| 直接物理计划 | 同一父对象可能包含超过 256 个离散区间 | `DS_NATIVE_READ_CLIENT_RANGES` 默认 1，限 Client fast rows、compact plan、已解析物理索引。每段仍校验次序、边界和授权，总量仍受 10,000 段和 64 MiB 约束。RPC、Python 区间 API、Worker 每键上限仍为 256。设 0 可复现旧计划 |
| `hisparse_onload/row_batch.py` | int32 行与目的槽、行宽、chunk、读者数、可用窗口字节 | 尾部不足一个条带时也参与均分。按实际窗口数分流单窗、短流水和原生读者。`HISPARSE_INDEX_NATIVE_MIN_WINDOWS` 选择最少窗口。`HISPARSE_INDEX_LOOKAHEAD` 允许提前补位。新增深度受工作量、读者数加预取额度和整窗字节配额限制，消费中的那一窗也占额度 |
| DS `native_row_pipeline.h` 和 `native_read_executor.h` | 原生 READ 作业、已归还任务、按 NUMA 分离的读者、签发及轮询核 | 复用读者归还资源。`DS_NATIVE_READ_LANE_SPIN_US` 取 0–100，默认 0，短暂等作业后按锁内条件休眠。`DS_NATIVE_READ_TEAM_HANDSHAKE=1` 在共享状态记录运行或等待，在需要时唤醒，优先重用上次签发队。所有参与者汇合后才允许复用。两项均不改变硬件 CQ 完成契约 |
| `mapped_read.py`、`native/spans.cpp` | 临时租约、注册别名、线性源段、目标上界、连续 pinned 描述符区 | `HISPARSE_DS_MAP_DIRECT=1` 仅在单个 compact 源、单平面、连续、同一注册块等条件成立时用 `hisparse_direct_window` 一次检查并填充描述符。检查源长度、目的重叠及边界。跨注册块仍用通用计划。小批也能使用原生窗口计划。直到流事件完成才释放映射和读租约 |
| vLLM `SourceLayer._new_tail_owner` 和 DS `HiSparseStore.private_decode_request` | 新建私有 decode 尾页，标准模式、非持久、可信逐键创建确认 | 能力可选，旧适配器沿用原申请。`HISPARSE_DECODE_DATA_RECEIPT=1` 使用既有 dr1 私有身份，保留 intent 和不可变 data，省独立 receipt。需 `HISPARSE_CONFIRM_CREATED=1`，不要与仅身份确认并用。恢复的凭据、公共发布、P/D 交接不变 |
| `async_seal.py`、DS `kv_client.py` | 64 行边界的封页组、op_id、预期引用、写线程池 | 可按 data、metadata 或 all 选择并发阶段，按实际写者数取预留核。`HISPARSE_SEAL_READY_DRAIN=1` 在多工作线程最终汇合时先处理已完成组。每项核对大小、op_id 和预期引用后安装。保留失败阶段、原始异常及恢复所需字节 |

封页状态依次为私有可读、提交中、逐键确认、写入本地页表。公共前缀还要完成 manifest 发布。丢失回执时按原操作身份查询或验证已存在对象，不能用相同键存在作为成功条件。任一结果异常必须阻止错误引用对外可见，仍然等待在途任务并保留恢复证据。按完成顺序消费能减少队首阻塞和引用滞留，无法消除最慢写入本身。

## 4　开发机证据与边界

在无 URMA、无 GPU 的开发机上，两个版本分别编译原生客户端 SHM 绑定。以下数字来自同一轮 [JSON](bw26-shm.json)。计时包含虚拟机调度，只用来筛查算法和回归。

| 验证 | B089 与主线结果 | 能得出的结论 |
|---|---|---|
| 64 请求、16K、128 步、每请求新增两页 | 两版开始均 28,864 B。关闭例外项后 155,936 B、62 个稠密块。开启后 32,928 B、0 个稠密块、124 个例外项 | 同一新构建索引统计量减少 78.9%。新增结构有固定成本，旧版初始约 26,800 B。这里不含对象数据、分配器和注册内存 |
| 16K、K=1024、B4 scatter | 128 个窗口全部超过历史上限，首步单父对象最多 266 段，最高 278。隔离关闭修复首步失败，打开后 128 步数据一致 | 可以解释特定小批旧计划失败，不能据此推断 BW25 全部失败原因。B64 两形状均最多 30 段 |
| SDK 逻辑回放，每版三组、每组 ABBA | B4 scatter、B64 reuse90、B64 scatter 每腿 128、270、2,048 窗。每版合计 25,734,848,512 B。后 127 步均值比 B089 0.797/0.774/0.874，主线 0.990/0.906/0.891 | 单次诊断的组合差异，B4 跨版本波动大，不能晋升默认值。真实 Runtime 的实际缺行由电站另采 |
| 适配器延迟完成回放 | 每版另校验 12,628,619,264 B。4,097 行从三窗降到两窗。32,768 行每个 B 腿提前补位 512 次，模拟在用上限由 3 升到 5。4 µs 等待命中 B089 2/7,691，主线 0/7,748 | 以额外窗口换重叠，收益需现场核对。维持默认不自旋。CPU 复制替代 GPU，不用该数据估算 PCIe |
| 真实 vLLM SourceLayer、SDK 和匿名 SHM 的不可变对象替身 | B256、128 步、512 页、21,495,808 B。逐键写入数 1,536 → 1,024，两个版本均完成恢复查询和回收 | 减少三分之一写键，RPC 次数、排空与吞吐收益未知。持久对象与公共前缀没有改变确认方式 |

本轮开发机检查包括两版 DS 读计划、签发线程池和 SDK、vLLM 适配器，以及 ARMv9 编译单元语法检查。测试工具回归 386 项，342 通过、44 跳过。两版适配器各 110 项，106 通过、4 跳过。SDK 写和确认相关测试 B089 199 项、主线 198 项。vLLM 35 项并含 11 个子测试。开发机验证了 cgroup v2 的小规模正常退出与 OOM 留证，v1 仅有测试夹具。开发机采样存在低符号解析率，按新规则保留缺项。没有完成 ARM 整库链接、GPU 实测、两站 URMA 或 16 GiB 容量实测。

### 复现

在 onload_tests 根目录设置 DS 为目标代码目录、INC 为含 pybind11 的头文件根、TMP 为独立空目录。两个版本分别串行编译。测试需要从目标仓库导入 yr.datasystem.hisparse。未安装 SDK 时，下面单独挂载纯 Python 模块，避免导入适配器自带的旧接口替身。封页回放单独使用能导入目标 vLLM、torch 和对应 yr.datasystem 的环境。

```bash
export PD="$PWD/docs/compat/pd-snapshot"
export PYTHONPATH="$PWD:$PD:${PYTHONPATH:-}" OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
mkdir -p "$TMP/rows" "$TMP/sdk/yr/datasystem"
ln -s "$DS/python/yr/datasystem/hisparse.py" "$TMP/sdk/yr/datasystem/hisparse.py"
export PYTHONPATH="$TMP/sdk:$PYTHONPATH"
python3 -B - "$DS" <<'PYCODE'
from pathlib import Path
from yr.datasystem import hisparse
import sys
assert Path(hisparse.__file__).resolve() == Path(sys.argv[1], "python/yr/datasystem/hisparse.py").resolve()
PYCODE
python3 -B - "$DS" "$TMP/rows" "$INC" <<'PY'
from pathlib import Path
from measure_rows_cpu import build
import sys
build(Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3]), shm=True)
PY
g++ -std=c++17 -O3 -shared -fPIC hisparse_onload/native/spans.cpp -o "$TMP/spans.so"
python3 -B "$PD/bw26_index_shm.py" "$TMP/rows" >"$TMP/index.json"
DS_NATIVE_READ_LANE_SPIN_US=4 python3 -B "$PD/bw26_replay.py" "$DS" "$TMP/rows" "$TMP/spans.so" --steps 128 >"$TMP/adapter.json"
for spec in 'scatter 4' 'reuse90 64' 'scatter 64'; do
    read -r pattern batch <<<"$spec"
    BW26_SHM_DS="$DS" BW26_SHM_BINDING="$TMP/rows" bash "$PD/bw26-shape.sh" logical "$TMP/$pattern-$batch" "$pattern" "$batch" 2027
done
python3 -B "$PD/bw26_seal_replay.py" --batch 256 >"$TMP/seal.json"
(cd "$PD" && python3 -B -m unittest discover -p 'test_bw*.py')
```

## 5　现场如何下结论

光站用单进程对齐物理资源，验证窗口数、签发和回收。电站先从实际调用采集并回放，再用一次冻结矩阵和一次 16 GiB 受限实验回答已测资源下的吞吐与请求完成时间。两站均要单列失败、空闲、CPU 代价和未生效的候选。所有诊断与计分分离。`bw26_closeout.py` 从站内原始记录重算，verified 仅说明覆盖和证据一致，是否采纳仍看配对门槛。单层 Runtime 采用真实路径和可核对的合成输入，没有调度器排队、全模型计算或真实服务的 TTFT/TPOT。
