# BW19　584 B 稀疏 READ 和 DataSystem 应用开销

**BW17 已验证两种可复现的优化方向。** 源地址分布和内存页型影响裸读。小包流水对每个发送队列能容纳几条链、顺序设置及提交线程数敏感。现有材料足以决定下一步实验，尚不足以给出硬件极限，或把有限批 SDK 与连续裸读的差额作为软件开销。本文只分析 BW17 已返回的两份归档。BW18.1 的新结果单独验收。

| 需要判断的量 | BW17 可支持的判断 | 需要保留的限制 |
|---|---|---|
| 电侧单设备 584 B | 34 点中最好 35.14 GB/s，60.18 M WR/s | 单点扫描，没有同窗双端原件与多种子复现 |
| 光侧 584 B 四流 | 最高两次成对记录 110.27、110.62 GB/s，约 189 M 行/s | 时长 2.843、2.834 s。前者一个进程且采样，后者每流独立进程。八条 drift 记录通过持续判据 0 条 |
| 光侧 656 B | J8/T4、W2048，逐 WR 完成加顺序控制约 40.49 GB/s | W1024 方向反转。组尾通知对比逐 WR 完成低约 15%。不可外推至 584 B |
| 电侧 B089，1×8192 行 | B 源池改 2 MiB 后 indexed p50 约 1.26 ms，调用内 3.75–3.81 GB/s | 真实 SDK 合成请求，含活跃等待，未含 attention、H2D。仅 64 窗/臂 |
| 电侧 B089，80×64 行 | 深历史 p50 5.63 ms，调用内 0.530 GB/s | 每步访问约 4900 个父键是按默认轨迹重建。未附对应 D.json，无法确认真实 RPC 和各段占比 |

[光侧逐试次分析](bw19-optical-audit.md) · [现场执行与分析规程](bw19-field.md) · [电站](bw19-electric.md) · [光站](bw19-optical.md) · [本地 CPU 明细](bw19-cpu.csv)

## 1. 指标与证据

使用十进制 GB/s。584 B 是一行紧密排列的 576 B value 和 8 B scale。读请求与返回数据方向相反，A 发起、B 提供源数据。传输有效带宽只计一次唯一行字节。四个逻辑上下文的吞吐按所有有效字节除以最早开始到最晚结束的墙钟。端口计数、硬件线速和有效负载是三个量。

```bash
python3 -B "$PD/bw19_optical.py" "$RESULTS/optical-bw17.log" >"$RUN/bw17-optical.json"
python3 -B "$PD/bw19_electric.py" "$RESULTS/electric-bw17.log" >"$RUN/bw17-electric.json"
```

[电侧脚本](../pd-snapshot/bw19_electric.py) 从原文读取 ledger、两组 ABBA、SDK 计时与 PMCG 摘要，复查速率和比值。[光侧脚本](../pd-snapshot/bw19_optical.py) 重算双端摘要并将计划推断与实际测量分开。两站结果之间有基页大小、设备、软件版本、负载和并发模型差异。不能从站间比值判断介质本身的损失。

### 电组网的有效证据

现场工具 `0b176ee`，B089 `abbfa44c`，4 KiB 基页。`bare-page-ledger.txt` 有 59 条首轮记录，11.76–11.83 GB/s，约 20 M WR/s。缺失具体页数等参数值，且只有 A 端页证据。另有 34 条 `knee`。摘要哈希中 A 151 条、B 54 条，成对 54 个编号，**与这 93 行交集为零**。可审计行率换算，无法用哈希重建端点、时长、校验和调度状态。`ds-ladder-table.txt` 和 `adapt-build-cache-decode.patch` 均为空。

J 代表发送 SQ 数，T 代表签发线程数，W 是每上下文软件在途 WR 预算，C 是链长。下表是不同 J 下的最好单次结果。中间两行为同一预算的反例。

| 试次 | J/T | W | C | W/J/C | GB/s | M WR/s |
|---|---|---:|---:|---:|---:|---:|
| 195211 | 2/2 | 4096 | 128 | 16 | 24.39 | 41.76 |
| 195212 | 4/4 | 512 | 64 | 2 | 32.72 | 56.03 |
| 195213 | 4/4 | 512 | 128 | 1 | 20.68 | 35.41 |
| 195214 | 4/4 | 1024 | 64 | 4 | 35.14 | 60.18 |
| 195227 | 8/4 | 1536 | 64 | 3 | 33.73 | 57.76 |

195212 对 195213 提高 58.2%。在每 SQ 仅容一条链时，完成回收与下一次提交难以重叠。W1024 时 C64/128 为 35.14/34.40，W2048 时反为 33.63/34.81。应检验每 SQ 断供与 post CPU 的交互。更长的链降低提交次数，也会延后补充时机。W/J/C 是容量比，不能当实测在途量。J/T 两者同时改动无法单独识别 T 效果。

### 页型、TLB 和 NUMA

- 电侧 `bare-page-abba.txt` 支持源 THP 两个 B/A 比为 3.629 和 3.641。汇总称 262144 槽从 16.1 到 58.2 M WR/s，折合 9.40 到 33.99 GB/s。显式 HugeTLB 对比被原工具以配置不一致拒绝。2 MiB 与 1 GiB 相同、目的端再加速 8%、双设备 37→83 GB/s 目前只作复测假设。需固定 MR 长度、地址生成、页覆盖、CPU 和 NUMA，分别改变源与目的页型。
- `ummu-tlb.txt` 对应 **B PMCG0** 的 active 均值 14.3%（45 个样本）→96.4%（14 个），A PMCG0 为 84.3%→75.3%。现场摘要将 B 写作 PMCG1。内核 `drivers/perf/hisilicon/ummu_pmu.c` 将 0x20 定义为 `tbu_tlb_cache_hit_rate`，0x6c 为 `tbu_ptw_latency`。B 的后者均值约 1.26×10⁸→4252，样本数 49/18，不能称为走查次数或逐 WR 延迟。缺同窗关联、计数语义和实际 UMMU 映射证据。会话中 THP 为 madvise/advise，恢复文件为 never/never。应保存修改前和恢复后同字段快照，再判恢复。
- 按 [bw9_matrix.py](../pd-snapshot/bw9_matrix.py) 的紧凑步长，65536 × 584 B 的地址范围为 36.5 MiB，262144 槽为 146 MiB。若假设 1024 个 4 KiB 项，容量为 4 MiB。不能以此推出小表完全命中。`slots` 是置换范围，触达页数还取决于行数、burst、步长、对齐和计划轮换。光侧显式页实验另用 1024 B 步长。
- 光侧按原组重算，B 端 256→4096 个 64 KiB 源页降约 30%，宽源 THP 提升约 45%，目的端 THP 至多约 2% 波动。宽源跨 NUMA 约 25 降至 16.3–16.6 GB/s。206601–08 源排序约增 17%，分臂依赖任务计划。设备映射和 PMCG 的证据要求见[映射方法](bw18-mapping.md)。主机 HugeTLB 不能单独证明 UMMU 的叶项大小。
- 假设单向四口总计 200 GB/s，持续搬运 584 B 有效行需要 342.47 M 行/s，四流 110.62 约为该假设的 55%。并未测到线速占用率。按 Little 定律，若每口目标 50 GB/s，平均 WR 完成时间为 5、10、20 µs，约需 428、856、1712 个**实际平均在途** WR/口。延迟必须用同配置有效测量。链和信用预算、消费端轮询及断供直接影响该值。不能靠调大 JFS 数字保证供给。
- [KVAF 对照](bw15-kvaf.md) 的设备执行核、内存方向、预编码和完成路径不同。光侧 656 B 证明特定形状能超过 40 GB/s。尚未在同方向、同粒度、同工作集的 CPU READ 上复现单路持续 50 GB/s。无证据锁定 UDMA 硬件、UMDK、CPU 三者之一为唯一上限。

## 2. 应用计时与真实路径

`indexed_bandwidth.totals` 的 `logical_GBps` 用逻辑字节除以调用墙钟之和，`series_GBps` 用搬移字节除以首窗起到末窗止。无重复行、无额外读取时二者相除可估计 SDK 占空比。`bw14_scope.summarize_scope` 另报含首尾准备的 `entire_harness_GBps`。诊断使用唯一有用字节，热行去重、间隙合并时不能混用这些比率。

| 请求形状 | 每窗有效行 | p50 / p99，µs | 调用内 / 串行回放 GB/s | 估计占空比 |
|---|---:|---:|---:|---:|
| 1×200 | 200 | 214.5 / 296.1 | 0.533 / 0.302 | 56.7% |
| 16×200 | 3200 | 1224.2 / 1305.2 | 1.595 / 1.193 | 74.8% |
| 64×128 | 8192 | 1637.5 / 1822.5 | 2.914 / 1.860 | 63.8% |
| 80×64，4096 页/请求 | 5120 | 5630.9 / 5780.3 | 0.530 / 0.456 | 86.0% |

四个形状同时改变请求数、父对象数和有效行数。最后一行的 11.40625 GiB 是全批历史数据，单请求约 146 MiB。每次只读 2,990,080 B。每臂 64 窗时按最近秩计算的 p99 就是最大值。成对证据还存在以下边界。

1. `ds-srcpage-abba.txt` 四臂 1380.9/1250.6/1273.9/1355.5 µs。按相邻配对，2 MiB 相对基页 p50 −7.73%，p99 −5.21%，调用内 +7.76%，串行回放 +4.88%。源局部性改善成立的可能性高，不能把裸读的 3.6 倍直接乘到 SDK。
2. `ds-abba-row_sort.txt` 两块串行吞吐改善 6.62%、1.95%，调用内 10.24%、3.49%。p99 两块比值中位 0.918，合并样本比值 0.864。每侧仅 256 个样本，尾部未过 1000 门槛。CHAIN_ROUTES 串行 +2.46% 超过现场所称 ±2%，调用内仅 +0.34%。FAST_ROWS 串行 +0.53%，WAIT_SPIN_US +0.93%。均不宜直接改默认。
3. `ds-ladder-compare.txt` 是 indexed 减 prepared 的均值。Client q2/q4/q4d384/q8 为 +59.5、+42.8、−332.1、+368.6 µs，Worker 为 +348.1、+277.5、+275.1、+278.2 µs。负差与大幅变化足以否定固定“每批索引成本”。4,784,128 B / 1.34 ms 为 3.57 GB/s，报告的 4.97 更接近除以 0.96 ms 的 prepared。未附原四段，无法重算结论。
4. [BW15 诊断](bw18-audit.md) 里 2243.6 µs 的互斥墙钟中，submit_span 1264.1 µs，SDK 计划 333.1 µs，issuer 计划 231.7 µs。submit_span 含 post 间隙、信用和等待，不能记成纯 CPU。BW17 没有同批次完整分解，不能沿用旧比例。真实模型 TTFT、TPOT、128 步 H2D/attention 的净收益仍需单列。

### 每批实际调用

```text
prepare → prebind → materialize → row_indexes                     请求准入
D  indexed_bandwidth.issue → SDK → Select → Indexed::Snapshot     每步一个 batch
   → MapParents / FlatParents → BuildSorted → ValidReadPlan
   → ObjectClientImpl::ReadNativeImpl
     client → PullNativeRanges → bindings[k] → GrantedSpans::Read
     worker → NativeReadRpc → A Worker → GrantedSpans::Read
   → UrmaReadRanges → Build → CheckNativeReadSegments → post / CQ / drain
   → lease.view + spans → verify_payload → release                回放
   → GPU 拷贝完成后 release                                      框架
```

`bw12_ds.command` 固定单进程、单提交者、inline、每批一次 SDK 调用。`indexed_bandwidth.check` 要求持续 Client READ 为零 RPC，Worker 一批一次 RPC，bind 和 refresh 均为零。`bw18_sdk.control` 还核对计数器前后值。现场“16/80 RPC”与该路径的稳态约束冲突，除非另用了逐请求测试或统计了准入。旧归档没有相应计数器，无法确认实际数值。

D 进程只枚举命中请求的表和选中页。`native_row_index.h` 中每 64 页一个 chunk，按页查索引、掩码、存活状态和授权。每批选中父键去重，并持有活动引用。`SessionAccess` 检查本批键，超出窗口才需要淘汰。预热时导入远端段，热读仍会查连接、实例和已导入段。逻辑页表常驻不等于跳过所有授权和本地元数据检查。

默认 scatter 按 `page=(17×step+67×i)%pages`。80 请求 × 4096 页共有 5120 个 64 页 Extent。每请求缺 64 行时，步 0–63 平均触达 4898.75 个父键，约占 95.7%。同样 80×64，只访问前 128 页时触达 160 键。一次简单的步长轨迹就可能近似全表读，不能用这一个结果代表真实 top-k。新增 `first128` 固定行 ID，按 128 页散读 → 4096 页仅前 128 → 4096 页散读 → 逆序重复，分开考察历史大小和本批实际触达的开销。第二个变化仍同时包含索引缓存、授权、源物理局部性和翻译，需结合诊断组、CPU-only 和 PMCG 排除其他解释。

## 3. BW19 实现与边界

[源码 B089](https://github.com/bitianyuan123/yuanrong-datasystem/tree/4790e18798c0700862f525b4438bbc7a7903e188) 和[主线适配](https://github.com/bitianyuan123/yuanrong-datasystem/tree/8365178d24f7be263376d3f2795df0d15c9adc4b) 保持相同的环境变量和对外接口。开关均默认 0，在进程首次使用时读取。本轮不改存储格式、绑定协议、访问权限、WR 完成协议、推理框架或 GPU 路径。

| 实现和位置 | 输入和条件 | 处理与输出 | 失配处理 |
|---|---|---|---|
| `DS_NATIVE_READ_ROW_MASK=1`，D，`common/object_cache/native_row_plan.h` | `DENSE_PLAN=FAST_ROWS=1`，单层 interleaved C4、584 B、64 行页、精确读、紧凑目标。128–8192 行，父对象至多 64 个，每对象至多 64 页，桶数不超过行数两倍 | 物理父序号和页号定位 64 位掩码，相同行置同一位。按父序、页序遍历置位，连续行生成紧凑 range。`popcount` 计算行在页内的秩，向原目标写 576/8 B 两条 span | 已排序走 DirectJoined。过稀或宽表走旧排序，保留重复行和共享切片。位图加起点表最多 48 KiB，另有页 ID 和输出 |
| `DS_NATIVE_READ_BOUND_PLAN=1`，D Client，`client/object_cache/object_client_impl.cpp::PullNativeRanges` | compact plan，独占 SessionAccess，全部键已绑定 | 一次查询本批各父键，临时向量按 `range.key` 借用当前 grant。每段仍经 `GrantedSpans::Append` 和 `Read` 检查边界、执行及排空 | 有冷键就清空向量，经 BIND 后走原路径。并发共享 guard 和 Worker 代理不借指针。指针不跨锁、不跨批。5120 键的 64 位指针向量约 40 KiB |
| `DS_NATIVE_READ_FUSED_PLAN=1`，签发者，`common/rdma/native_read_plan.h::BuildFlatRows` | 单平面、等长区间、紧凑占满目标、每段不超限制，多路遵守原分片边界 | 同一遍校验和构造 rail 列表。只有连续引用**同一个** remote 与实例对象时才复用 peer/segment 检查。每段仍检查偏移、溢出和传输边界。单段池的导入预检只需每活跃 rail 查一次 | 混合长度、跨界、双平面等不满足时，提交前重新构造或拒绝。已有 epoch、首次缺连接、部分提交、超时持有与 CQ 排空语义不变 |
| `DS_NATIVE_READ_FUSED_PLAN=2`，签发者，`PreferFusedPlan` | 同上，先评估授权重用 | 等距选最多 15 对相邻 span。至少 1/3 共享相同引用才尝试融合。选择失败继续旧构造 | 实验性启发式。不会抽样代替完整校验。回退日志区分低重用、形状不适合和双平面 |
| `DS_NATIVE_READ_TRACE=1` 且 `DS_NATIVE_READ_QUEUE_STATS=1`，`common/rdma/native_read_pipeline.h::SourceLocality` | 已构造的物理源 VA 区间，按计划中每条 rail 的顺序 | `URMA_NATIVE_READ_LOCALITY` 按 batch 输出校验次数、融合标志、片数、跨 4K/64K/2M/512M/1G 的 runs 与 split | 每条 rail 重设前一页，跨页累加，重访重复计数。是计划顺序，不是实际总线顺序、唯一页数或 TLB 计数。诊断开销在 scope 后但仍在 SDK 内，不能用于计分 |

行排序和位图在正确实现下生成相同传输顺序，收益预期来自 CPU 规划。源地址访问顺序变化是另一组实验，必须核对真实 source runs。传输端一项融合只优化准备，并不合并离散 READ 成一个 WR。源段不连续时维持精确读取。原会话按 fanout 和链长拆 WR 预算，再受 SQ、JFS、JFC 及可用链限制。B089 的 `nativeJfcCredits_` 仍共享主 JFC 信用，独立 poller 数不能乘到在途预算上。分片、轮询设置、CPU 亲和与数据局部性需要独立验证。

## 4. 本地验证与反例

[CPU 回放](../pd-snapshot/bw19_cpu_bench.cpp) 调用真实 `Select/Lookup/ValidReadPlan/Build`，使用长键、合成 Grant 描述和本地 map 模拟 `PullNativeRanges` 热查表。每个进程每形状预热 16 次、计时 128 次。固定 CPU，8 个独立进程，ABBA 两块。表为每块同臂 p50 的算术均值，单位 µs。基线打开 FAST_ROWS、RADIX_SORT 和 ROW_SORT，新臂叠加页掩码、授权复用和自适应融合。只统计计划生成至签发准备结束，**没有 URMA、Worker、真实 protobuf、传输、CQ、GPU 或端到端请求**。x86 虚拟机波动可见。不可用这些时间直接抵扣现场 5.63 ms。

| B089 合成轨迹 | 每步父键均值 | 第 1 块，旧→新 | 第 2 块，旧→新 |
|---|---:|---:|---:|
| 4×64×128 | 8 | 15.9→11.4 | 16.7→11.3 |
| 1×8192×2048 | 32 | 512.6→402.3 | 568.7→406.9 |
| 64×128×256 | 256 | 765.2→381.4 | 628.1→354.3 |
| 80×64×128 | 160 | 296.6→224.4 | 279.1→223.7 |
| 80×64×4096，前 128 页 | 160 | 398.0→334.5 | 391.4→337.9 |
| 80×64×4096，全范围散读 | 4898.75 | 1474.0→1195.6 | 1456.8→1236.8 |

深历史散读的模拟绑定段从 535.2/530.5 降到 271.6/281.4 µs，选行、查表、生成并验证计划仍约 812–841 µs。源授权接近每行不同，强制融合的传输构造中位从约 105 增至 113 µs，两组均退化约 8%。因此加入自适应模式。两版的前五个形状都选择融合，最后一个形状各臂 128 次均跳过。此时该段两块新旧比 0.992/1.036，收益不确定。需要在 ARM64 按形状复查。主线同负载在开发机验证，现场只测试 B089。

```bash
# 每次 OUT 是全新目录，编译与回放使用单核，避免与计分组争用
bash "$PD/bw19_cpu.sh" "$DS_B089" "$BENCH_CPU" "$OUT/forced" 1 >"$OUT/forced.csv"
bash "$PD/bw19_cpu.sh" "$DS_B089" "$BENCH_CPU" "$OUT/adaptive" 2 >"$OUT/adaptive.csv"
```

驱动以每个形状的行数、实际父键、融合命中、掩码命中和地址/长度/span 校验值一致为前提。完整两版、全部阶段和两块结果见 [CSV](bw19-cpu.csv)，`fused_mode=1/2` 是不同次实验，分别使用自己的基线。差异判断以同实验内的 A/B 为准。后续若真实现场仍受父键查找限制，优先分解 `snapshot/dedup/ValidReadPlan` 和会话查表。只有确认 CPU 收益和撤权安全后再考虑跨批复用索引。单纯扩大 Extent 会增加 CoW、尾部保活和回收粒度，不宜按一条轨迹调整。

## 5. 验证记录和版本

| 仓库 | 分支和提交 | 验证范围 |
|---|---|---|
| onload_tests | `codex/bw19-locality-read`，以现场提示中锁定的 SHA 为准 | 两个 SDK 上各跑 391 项本地测试。另对两端 540 份参数做离线预检，全部通过 |
| yuanrong-datasystem B089 | `codex/bw19-locality-b089` · `4790e18798c0700862f525b4438bbc7a7903e188` | 35 项行计划测试 × 7 种配置，107 项传输测试，ARM64 USE_URMA 两个修改单元语法检查 |
| yuanrong-datasystem 主线适配 | `codex/bw19-locality-mainline` · `8365178d24f7be263376d3f2795df0d15c9adc4b` | 同样 35 × 7，101 项传输测试，ARM64 USE_URMA 两个修改单元语法检查 |

本次按现有两条适配线开发。现场使用 [checkout 清单](../pd-snapshot/bw19-checkout.sh) 的单一 B089 版本。CPU mock 和语法检查不涉及加载真实内核驱动、现场全量链接、两机 URMA 或真实模型。完整验收需执行两站任务。
