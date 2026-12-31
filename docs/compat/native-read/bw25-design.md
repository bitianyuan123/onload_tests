# BW25　单 Worker 批量 HiSparse READ、写回与物理内存约束

适用版本见 [检出脚本](../pd-snapshot/bw25-checkout.sh)。现场只部署 B089。开发机同时验证 DataSystem 主线分支。旧版实验目录、提交和已验证参数保持不变。现场任务分别见 [光组网](bw25-optical.md)、[电组网](bw25-electric.md) 和 [分阶段观测](bw25-topdown.md)。

## 1　问题与判据

电站 BW23 的单层回放在 16K、K1024、B256、reuse90 条件下，相对 BW22，本地 DS 的步 p50 从约 4696 降至 2798 µs，远端从 14299 降至 11540 µs。按原始 final.csv 的同形状 128 步重新相减，本地相对 pinned 的累计差距仍有 549 ms，其中约 416 ms 来自排空。远端相对本地多出约 2447 ms，onload、写回、排空分别解释增量的约 45%、31%、25%（取整）。大部分普通步由读取主导，两个封页步及排空显著改变整段结果。单例 B256 的远端准入约 50 s、回收约 36 s。把这些成本全部计作一轮 READ，或把最后一次提交当作完成，都会选错优化方向。

光站 BW24 的 128K 线性历史在 B64/B256 经训练和独立留出确认了 compact + wide + scope 的收益。原始页表统计量约 17.5 MB → 0.85 MB，只计表本体。16K 未通过同等门槛。光站报告中关于原生线程更慢的判定要按 screen-lane-trials.csv 的真实配置复核。B256 单次筛选从 Python 并发到原生线程加原线程回收，读加释放约 4780 → 3519 µs，其中释放约 1528 → 196 µs。单轮、不同基线的比值不能连乘。ring 将单 SQ 平均软件可见在途从约 72–90 提到 91–109 WR，离上限 256 仍有距离。固定 5120 行下，父对象 160 → 4751，实测 3.69 → 1.76 GB/s，说明字节数相同也可能受工作集和地址组装限制。环境、调用者、工作集不同，禁止拿光站裸读给电站 Runtime 作分母。

三层验收分别针对 SDK 线性 656 B 行、真实 vLLM 稀疏 Runtime 单层 128 步、固定来流与实际 DRAM 上限。Runtime 使用真实驻留解析、HostPlanExporter、源适配、CUDA 搬移及镜像。构造的历史与逻辑 top-k 可以逐字节验证，未加载完整模型、Attention、采样器或服务调度器。结果不代表 TTFT、TPOT，也不能证明物理链路极限。

## 2　控制流与数据所有权

```mermaid
sequenceDiagram
 participant V as vLLM Worker
 participant S as SourceLayer
 participant D as DS Client
 participant Q as ReadLane / SQ
 participant B as B Worker
 participant G as CUDA stream
 V->>D: claim_request / adopt / prepare_native_reads
 D->>B: bind Extent grants
 D-->>S: PageSlice + grant + mask
 S->>D: install_page → RowIndex.set
 loop 128 steps
  V->>V: convert_logical_to_physical_topk
  V->>S: gather(miss_pairs)
  alt A immutable SHM
   S->>G: hisparse_mapped_pairs → hisparse_copy_registered
  else B history
   S->>D: submit_indexed_rows(pairs, bounds)
   D->>Q: SubmitIndexedPairs(table version)
   Q->>B: URMA READ(offset, length)
   Q-->>S: ticket.result → lease, spans
   S->>G: gather_registered / event.record
   G-->>D: event.wait → retire → drain
  end
  V->>S: mirror(new KV rows)
  S->>D: submit_many(full private pages)
  D->>B: SetImmutableEntry(NX, grant)
  D-->>S: poll_seals → _finish_seal → install_page
 end
 V->>S: poll_seals(drain=True) / drain_resident
 S->>D: release_native_reads / purge_requests_offline
```

图中 B 表示远端驻留分支。写入本地对象时由 A Worker 执行。D 进程内只有 SDK 与适配器线程，没有独立 issuer 或 owner 服务。客户端直读需要受信专用端点和有效物理授权，Worker 代理与非可信路径保留。页表本地只读并不等于永久访问权。准入、撤销、异常恢复、封页确认仍有控制面操作。

| 调用与输入 | 内部处理 | 输出与生命周期 |
|---|---|---|
| SourceLayer.install_page(block, Page) | 按层将 block 对应的 PageSlice 父对象、切片偏移、有效位和授权写入 native_rows::Table | immutable history 只在准入构造，私有页、CoW、封页增量更新 |
| gather(rows[:,2]) | 第 0 列是展平的源逻辑行，第 1 列是目标热槽。先检查全批目标不重叠，再分窗。源行除 64 得页号和页内行 | 同层线性地址为 parent_base + slice_offset + row × width。目标为 slot × width。非线性布局按原 segments 处理 |
| submit_indexed_rows | 检查范围和窗口配额。C++ 捕获输入与索引代次，在读线程上构造物理计划、取共享授权和精确 READ | ticket.done 仅提示就绪，result 校验状态和长度后发放 lease。撤销、版本变更、无效掩码不能按命中处理 |
| lease.release → retire_indexed | CUDA 消费结束后，原读线程归还计划，retire_ready 检查是否可收。额度一直记到 drain | 触及水位时优先收已完成项，无完成则等待一个保证推进。异常、会话结束和显式 drain 等所有未完成项 |
| mirror → write_tail_batch | 只追加新行，最后一行与完成页列表在同一次遍历形成。内存和线程预算限制批次 | 私有尾页只在本请求可读。完整页得到不可变对象回执后在调用线程安装。公共前缀仍由 manifest 控制可见性 |

## 3　实现与取舍

**读取调度。** KVAF 可在设备侧提前组织 WQE、以独立并行组覆盖等待；CPU SDK 还必须保证表版本、授权、接收窗与失败后清理。沿用原生 DS 的多 SQ、独立完成队列、注册池及按窗口补投。BW25 的可移植部分是固定线程、初始私有工作、按负载领取后续工作、按完成补位和批量回收。没有把设备私有 WQE 格式直接移植到共享 SQ，也没有把一个组尾 CQE 当作任意链成功。现有 CQE 合并消费与硬件减少产出是两个概念。未证明读顺序、失败前缀和超时清理前，保留逐 WR 完成核对。

- B089 和主线在创建读线程前预热签发线程池。旧实现首次从已绑单核的线程初始化，可能误判可用核。新实现按创建者允许掩码校验，失败可重试，禁止自行扩大掩码。轮询、签发、读、写、调用者和采集核分开。无独占核时先减并行度。
- DS_NATIVE_READ_LANE_BALANCE=1 按排队与运行量选择读线程，等负载保留轮转。DS_NATIVE_READ_RING_PULL=1..64 表示每次额外领取的链数。要求 SQ_PIPELINE 和 SQ_RING 同时启用。每个 rail 独立分发，SQ 所有者不变，先发私有首窗再领取后续块。小窗可能没有可领取的工作。以 sq_ring_pulls、sq_ring_pull_pieces、issuer_team_batches/dedicated/busy、每 SQ 的 post 至 CQE 在途积分核对。不能用配置深度乘队列数替代实测。
- SDK 校准用 BW25_REFILL=1。先发 W 个任务，已就绪优先，每取回一个便补入一个，校验前保留本批所有结果，窗口必须覆盖整批。它用于隔离 CPU READ 调度，禁止把这个内存占用假设带到 Runtime。Runtime 的 row_batch._pipeline 同时限制 ready 与待完成 GPU 租约总量。HISPARSE_INDEX_STAGES=8、READERS=4 提供重叠空间。HISPARSE_INDEX_READY_FIRST=1 仅在全批目标已查重后允许乱序取回，一次扫描，无就绪则阻塞等待队首。HISPARSE_INDEX_ADAPTIVE=1 对可容纳的小批直接读取，HISPARSE_INDEX_MIN_WINDOWS、HISPARSE_INDEX_MIN_BYTES 按真实缺行量触发并发。逻辑请求数与物理读窗口数没有固定换算。带尾页、多层、不支持的布局走原路径。
- DS_NATIVE_READ_RETIRE_DEPTH=0 保留旧批次排空频率，1..64 开启有界增量回收。DS_NATIVE_READ_OWNER_RETIRE=1 保持归属。表内两段连续授权不能表示第三个临时尾页时允许稠密表示，删除或替换后重新尝试压缩。检查 index_before/after 的 two_run_chunks、dense_chunks、storage_bytes。DS_NATIVE_READ_PURGE_BATCH=1..64 只批量清理双方已完成、已收集的离线票据，逐个核对作用域与 ticket，分阶段删除栅栏、控制记录、retired，最后删除 collected。未完成或恢复中的票据走逐项校验。它不合并准入，也不能免除分布式引用回收。

**本地 DS。** HISPARSE_RESIDENT_DIRECT=1 只用于本机不可变历史、64 行页、连续 int32 行对。原有路由先在普通内存生成 24 B 的 ByteSpan，再复制到已锁页的描述符槽。现在 hisparse_mapped_pairs 直接在锁页槽写描述符，检查负数、边界、重复目标和地址溢出。私有尾页在发 GPU 前回退，混合驻留仍走原分流。引用与事件保留至当前流完成。省去的是描述符中转，KV 字节本来就直接从 SHM 搬入 HBM。开关不改变 GPU kernel 和内存池归属。

**封页。** 旧入口一个 pybind 调用可包含 32 个键，内部仍逐键等待。DS_NATIVE_SEAL_WRITERS=0 默认沿用旧路径。1..16 时每个 KVClient 复用一组有界原生线程。仅冻结、独立、非持久化、达到 DS_NATIVE_SEAL_MIN_KEYS 的批量 NX 写可以并发。DS_NATIVE_SEAL_CHUNK 控制领取粒度。按原始索引放回逐键结果，所有借用者退出后再抛出局部失败。未确认状态沿用原有逐键核对。没有引入跨键事务。HISPARSE_SEAL_BALANCE=1 在剩余页、字节和提交线程预算内平衡分组，HISPARSE_SEAL_MAX_BYTES 只能收紧预算。遇到失败或撤销先排空，无法确认设备完成时隔离。异步提交不能把最后两步的工作留给下个请求。

## 4　验证与可观测性

[本地原始汇总](bw25-shm.json) 记录每次回放，固定 x86 云机 4 vCPU。读、写、路由和环形调度是独立实验，不得将以下比例相乘。下表 READ 以两条同配置腿各自的中位数取均值，每腿 128 批，每批 1024 行，分为 8 × 128。各版 W2/W4 合计 16,384 次计分读取，逐字节验证 1,375,731,712 B，另有预热和故障测试。

| CPU 回放 | 参照 → 候选 | 解读 |
|---|---|---|
| B089 读加释放 W2 / W4 | 606 → 532 / 437 → 425 µs | 同口径两腿 p99 均值 668 → 1926 / 530 → 648 µs，暂不晋升 |
| 主线 W2 / W4 | 602 → 457 / 537 → 422 µs | 主线和 B089 不跨版比较，单次 ABBA 无独立留出 |
| 26,112 个本地描述符 | 114 → 62 µs | 少搬 626,688 B 描述符，未计 CUDA、注册和实际 H2D |
| 4 签发线程，B256×656 B，静态 → pull 4 | B089 852 → 781，主线 910 → 834 µs | B16 额外领取为零。主线 584 B 830 → 847 µs，保留反例 |
| 每组 32 键，256 × 41,984 B，4 个原生写线程 | B089 0.797 → 0.995 ms，主线 0.758 → 0.707 ms | 纯 SHM 没有一致收益 |
| 同上，每键注入 100 µs 等待 | B089 41.55 → 11.01 ms，主线 40.30 → 10.78 ms | 模拟替换 SetImmutableEntry，证明可覆盖等待，不能预测真实 RPC 收益 |

两版 C++ 测试 221 / 214 项，SDK 核心 Python 182 / 181 项。vLLM 的 SourceLayer、交接、索引、计划导出和图策略各版 187 项通过。ARMv9 对 fast_transport_manager_wrapper、object_client_impl、pybind_register_kv 三个编译单元做语法检查。bw20_wiring_cpu.py 五驻留各 128 步，使用真实 Python 适配、替代传输与 CUDA，检查最终对象清空。真实 B089 URMA、GPU、NUMA 和容量留待现场。

复现时在仓库根设置 PD、DS、INC 和独立的 TMP，INC 指向含 pybind11 目录的头文件根。C++ 编译在小开发机串行执行。

```bash
export PYTHONPATH="$PWD:$PD:${PYTHONPATH:-}"
mkdir -p "$TMP/rows"
python3 -B - "$DS" "$TMP/rows" "$INC" <<'PY'
from pathlib import Path
from measure_rows_cpu import build
import sys
build(Path(sys.argv[1]),sys.argv[2],Path(sys.argv[3]),shm=True)
PY
python3 -B "$PD/bw24_shm_faults.py" "$DS" "$TMP/rows"
for w in 2 4; do
  DS_NATIVE_READ_RETIRE_DEPTH=3 DS_NATIVE_READ_LANE_BALANCE=1 python3 -B "$PD/bw25_shm.py" "$DS" "$TMP/rows" --workers "$w"
done
bash "$PD/bw24_ring_shm.sh" "$DS" --pull 4
python3 -B "$PD/bw25_seal_shm.py" --ds "$DS" --pybind-include "$INC" --writers 4 --group 32 --chunk 1 --repeats 3 --delay-us 100 --profile
g++ -std=c++17 -O3 -shared -fPIC hisparse_onload/native/spans.cpp -o "$TMP/plan.so"
python3 -B "$PD/bw25_mapped.py" "$TMP/plan.so"
python3 -B -m unittest discover -s "$PD" -p 'test_bw2*.py'
```

[观测流程](bw25-topdown.md) 把步骤、封页、排空、准入、回收分别计时。read_index_lane_jobs 包括处置任务，要减去 retire_jobs 才是读取任务。seal_native_worker_ns 为并行服务墙钟求和，不能与 wall 相加。正式数据报告每步四段之和、两次封页原值、最后一步加 drain、进程 CPU 加排空 CPU、replay 全部 CPU 和校验间隙。验证期间后台线程仍可工作，因此另报全回放和生命周期，单独做观察者效应对照。

容量实验让 256 个请求同时到达。每个请求单层 128K × 656 B，历史合计 20.5 GiB。A 的内存硬上限小于全量。框架 pinned 与本地 DS 分批执行，远端与 25% 本地混合一次执行。每个小批使用全局 rank 的同一随机序列切片与历史字节，按请求逐步核对真实 miss。A 的服务时间累计到各批完成形成排队完成分布，另计准入、验证与回收的生命周期分布。它是固定来流的批次调度对照，不代表线上连续批处理。cgroup 证据缺失时不得用预算参数代替。

## 5　现场验收与回退

四组独立提交以 [BW25 共用步骤](bw25-field.md) 为入口。脚本将 B089 固定在 35daff4ba5cb07cb4a1624a48c3ad658ba3e864f，vLLM 固定在 2dc754aa082d944c5b8f6a96e59ccc8ba7693656。开发机的主线兼容分支为 codex/bw25-mainline，提交 9d4aca71b72e833f5d74baad08807f2e06606e77。现场从同一个 onload_tests 提交构建所有对照。选出基线时须同时注明编译版本与运行开关，同版本的 bw23 参数组不能用来宣称旧二进制一定有相同耗时。

| 证据 | 检查方法 | 解释限制 |
|---|---|---|
| SDK 运行 | bw24-campaign.sh 按相反顺序复测，bw25_closeout.py 从 16 个目录重算 B256、128K 的结果 | 写着 native 或 refill 不能证明实际并发。检查活跃窗口、CPU、回收归属、队列重叠及持有量 |
| 四条发送队列 | bw25-flight.sh 在相同工作集下分别关闭和开启 SQ ring。收尾检查重读同一 PID 的原始日志，对账每 SQ 与 SDK | 分别计算工作队列可见在途量和空段的上下界，不跨并发批次直接加总，不替代设备计数 |
| 推理回放 | bw25-runtime.sh 与 bw25_accept.py 校验配对、完整步账、轨迹、错行、封页确认、排空、CPU 与生效计数 | 若某组未触发异步条件，只能证明直读分支。冻结配置后五组 54 例检查运行区间无重叠 |
| 本机容量 | bw25-limit.sh 在分配前设 memory.max 并禁 swap。bw25_capacity.py 比较 2、4、1、1 个批次下同一批 256 个请求 | 逐波保存进程外时间。finish 统计服务时间累计，lifecycle_finish 加入准入及回收，process_finish 再包含子进程启动、退出与波间间隔。固定来流下各分位数是整批完成时刻 |
| 证据缺口 | bw25_closeout.py 分别重算两个站点的原始会话、系统采集和场景结果 | verified 表示规定的记录已核验。retain 为独立的收益决策。符号受限、无可识别因果或缺少物理事件必须单列 |

运行策略默认保守。禁用新增写线程、描述符直写、持续补位和动态领取，可分别回退到顺序确认、旧描述符、分批读取、静态 SQ 分工。通过 bw25_profile 选择 bw23 可回到参考开关组。若共享底层改动出现异常，排空会话后切回原 BW23 或 BW24 的完整配套，避免跨版本混用 Worker、生成协议与 pybind。

开发机补测含协议、诊断与验收脚本 90 项，通过。适配层读取等 50 项通过、1 项缺 CUDA 跳过，封页与尾行 15 项通过、1 项缺 CUDA 跳过。容量脚本用构造记录测试完整八批的重算和缺项拒绝。真实的 cgroup 页归属、CUDA 注册和单边 URMA 必须在实机独立验收。
