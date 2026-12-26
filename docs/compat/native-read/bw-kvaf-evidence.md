# KVAF 离散 READ、聚合 WRITE 和多卡吞吐的证据

## 1　先区分两个带宽说法

**两颗 AIV 执行单次 BatchGet 可以超过 50 GB/s。** KVAF 的远端 A+K 提交记录中，2 核、每核 2 条 Jetty、1 个 CPU FE、每行 1968 B，Graph 平均有效带宽为 58.32 GB/s。同样的 2 核改成 656 B 行、2 个 FE，Graph 为 38.46 GB/s，kernel 为 45.10 GB/s。记录没有给出每物理口字节，无法认定为单个 400 Gbit/s 口传了 58.32 GB/s，也不能用大行数据断言 584 B 已经跑满。

**full mesh 超过 300 GB/s 仍缺可复核记录。** 已核对 [kvaf_boostkit](https://gitcode.com/hhccyyq/kvaf_boostkit) 的本地 main1@7209193、远端 main_kvaf@5944001 及可见分支。能定位到同机 NPU 之间的 full mesh 选路代码、单卡和多卡传输测量。未找到同时给出 300 GB/s、源和目的介质、同时活跃链路、卡数、方向及时间窗口的结果。该数值保留为待复现实验目标。两组材料中的“本机 A+K”“同机 NPU Pull”“同机多卡”分别描述 CPU 和 NPU 的相对位置、HBM 之间的读取、并发的设备数，含义不同。

本文中 AIV 指 NPU 上执行向量和标量代码的计算核，FE 指提供访问的前端设备。一张卡可有多核，一个核可有多条发送队列，一条虚拟队列的物理路径还取决于设备和传输实现。不能把 AIV、FE、Jetty、EID 或控制端口数直接换算成物理链路数。GB/s 使用十进制。历史测量来自 Git 合并说明及仓库文档，缺少原始样本的条目只作历史参照。

## 2　可复核的实测及其边界

### Direct 由 NPU 主动读取 CPU DDR

版本 main1，合并说明 `e71eb4d` 第 10–31、35–59 行。图模式，输入容量 32768，实际缺行 8192，每块 128 行，全局在途上限 2048。行宽为 656 或 1968 B 时每批有效载荷分别为 5.125、15.375 MiB。说明没有逐项列出随机种子、源布局和每个端口的计数。表中最后一列按每行一条 READ 从 kernel 平均带宽换算。

| 每行 B | 核 × 每核 Jetty | CPU FE | Graph 平均 GB/s | kernel 平均 GB/s | Graph p99 µs | kernel 等效 M READ/s |
|---:|---:|---:|---:|---:|---:|---:|
| 656 | 2 × 2 | 1 | 28.87 | 32.46 | 202.66 | 49.48 |
| 656 | 2 × 2 | 2 | 38.46 | 45.10 | 145.68 | 68.75 |
| 656 | 4 × 1 | 1 | 30.29 | 34.24 | 182.81 | 52.20 |
| 656 | 4 × 1 | 2 | 40.93 | 48.75 | 141.46 | 74.32 |
| 656 | 4 × 1 | 3 | 40.94 | 48.65 | 135.19 | 74.17 |
| 1968 | 2 × 2 | 1 | 58.32 | 62.75 | 280.47 | 31.89 |
| 1968 | 4 × 1 | 3 | 62.56 | 67.97 | 272.82 | 34.54 |

固定 4 核、4 条 Jetty 和 656 B，1→2 FE 的 Graph 平均吞吐提升 35.1%，第三个 FE 基本持平。相同总队列数下，双 FE 的 4×1 比 2×2 高 6.4%。保持 50 GB/s 需要每秒约 7622 万次 656 B READ 或 8562 万次 584 B READ。增加行宽可在消息率下降时提高 GB/s。不能以 GB/s 单独判断离散小包效率。

`docs/batch_get_performance.md:87–96` 定义 Graph 为 stream 上的 Event 间隔，kernel 为最早 worker 进入到最晚退出。D 端 SDK 调用墙钟还包括调用、授权和返回处理，GPU 搬运另计。四请求每请求 64 行、每行 584 B 只有 149504 B，远小于此处的 5373952 B。固定行宽再扩大批量，才容易区分每次提交开销和持续处理能力。

### 跨介质、跨卡及多种传输方向

| 传输与来源 | 历史结果 | 读数条件 |
|---|---|---|
| HBM→CPU DDR，CPU Pull，main1 的 `813f175` 第 31–46 行 | 本机 73.005、远端 23.889 GB/s | 1024 × 83968 B。包含 READ 和提交元数据。与 H2D 方向相反 |
| HBM→HBM，NPU Pull，同一提交第 48–61 行 | 本机 45.858、远端 A+K 184.877 GB/s | 2 核 × 2 Jetty，单个 256 MiB 源 MR，随机源、连续输出，1024 × 16384 B 加 1024 × 512 B，图回放到 stream 同步。未指明此次运行的实际物理路由 |
| CPU DDR→HBM，AIV Scatter 和 Gather-Scatter，main_kvaf 的 `40fffb6` 第 14–36、62–73 行 | 两卡并发时 Scatter 各 49.60 / 49.58，Gather-Scatter 各 55.06 / 55.27 GB/s | K 端两服务，默认 8 AIV，4 条共享 payload Jetty。报告给出各卡速率之和 99.18 / 110.33，未给共同时间窗。数据面是 CPU 发起 WRITE |
| CPU DDR→HBM，AIV Gather，main_kvaf 的 `c7d2a60` 第 30–36、73–80 行 | 单卡远端 4 AIV，CPU 线程 4→8，Graph 平均 33.28→38.00 GB/s，p99 928.82→148.39 µs。12 线程为 38.21 GB/s | 8192 × 656 B，随机源、连续输出，聚集后每 WR 最多 6 行。预热 100 次，采样 1000 次。不能把多线程收益直接归给原生离散 READ |
| 同一 Gather 提交第 84–155 行 | 同机四卡 154.983 GB/s，跨机两卡 87.236 GB/s | 持续回放，实际跨度 10.022 / 10.030 s，重叠 99.853% / 99.993%。两组分别为 4 核 4 线程和 4 核 8 线程。多卡在窗口前后验证内容 |

main1 的 `docs/hbm_raw_addr_read.md:31,145–153,421` 与 `f76a3e2` 说明 NPU Pull 按 boot ID、卡号、拓扑优先选同机 full mesh 或跨机 CLOS，允许显式 EID 覆盖。路径选择与能力探测不等于一次提交使用全部互联边。main_kvaf 的 `tests/python/batch_get_multicard_perf.py:178–190,207–212` 以所有卡有效字节之和除以最晚结束减最早开始，另报重叠率。将 4 卡吞吐按卡数简单翻倍不能证明 8 卡达到 300 GB/s。

在有这两条历史分支的源码仓内，用下列命令复核说明和代码行号。版本清单可由开发机查询。B089 现场无须拉取或部署 NPU 软件。

```bash
git show -s --format=%B e71eb4d | nl -ba | sed -n '29,59p'
git show -s --format=%B 813f175 | nl -ba | sed -n '29,61p'
git show -s --format=%B c7d2a60 | nl -ba | sed -n '73,80p;121p;146p'
git show 5944001:common/include/execution_config.h | nl -ba | sed -n '78,98p'
```

## 3　离散小包如何交给设备

### Direct 的主要优化是批量生成并投递独立 READ

main1 的 `runtime/peer/peer_link.cc:671–750` 和 `access_operator/include/direct_hccp/direct_hccp_remote_transport.h:106–110` 按可达设备和资源分配远端 FE。多个 FE 各自注册同一块源 DDR，按执行实体序号对 FE 数取模。4 条 Jetty 配双 FE 的映射为 0、1、0、1。单核内请求在连续区间上分组，**分到同一核的是相邻的请求编号，其源地址可以离散**。

以下相对 `access_operator/algorithms/get/direct/urma_aiv/`。main1 的 `kernel/execute_batch_get_aiv.asc:302–351,377–395,426–452,485–512,602–648,681–706` 实现了下列寻址与投递。

```text
i = request_begin + post_offset + threadIdx.x
src = address_table[indices[i]] + (registered_base - remote_host_ddr_address) + offsets[i]
dst = local_hbm_address + output_indices[i] * token_bytes

FillBatchGetReadWqes(i)     → 64 B WQE，1 个远端地址，1 个本地目的，长度 token_bytes
PreparePostVectorStage     → SIMT 并行组装至片上缓冲，最多 128 个 WQE
PreparePostMte3Stage       → 写入 SQ，跨环尾时拆分
CommitPostScalarStage      → 更新生产索引，向 SQ doorbell 写入新位置
WaitForCompletion(jetty)   → 确认本组在该 SQ 上的末项
```

核内两块片上缓冲允许准备与提交重叠。每个参与队列在本组最后一条 WQE 请求完成，末项强序。这里的“组”可包含多次 doorbell。按 `include/batch_get_schedule.h:16–70,73–109` 和上述 kernel 第 714–810 行，每核最多两个待回收组，先验 SQ 与 CQ 容量，收齐该组参与队列的全部确认后才退组。失败时有未退休项的队列会被隔离。调用者负责输入合法性，不能把该信任前提代入跨租户的存储接口。

本次在开发机调用 main_kvaf 原始调度头的 `CoreBudget / Schedule::Next / PostCount / Posted / Completed` 做 CPU 复算。假设队列容量足够、单次无额外分窗，归纳如下。数字为调度计划，未测量真实 doorbell 或硬件 CQE。

| 缺行 | 核 × Jetty | 总在途上限 | 预计 post | 预计成功 CQE | 每核退组总数 |
|---:|---:|---:|---:|---:|---:|
| 256 | 2 × 2 | 2048 | 2 | 2 | 1 |
| 256 | 4 × 1 | 2048 | 4 | 4 | 1 |
| 8192 | 2 × 2 | 2048 | 64 | 32 | 8 |
| 8192 | 4 × 1 | 2048 | 64 | 32 | 8 |
| 8192 | 4 × 1 | 2432 | 80 | 28 | 7 |

256 行分给两核后，每核 128 行只投一批，各自只使用第一条 Jetty。按上述 0、1、0、1 映射，若两核均从 Jetty 0 起步，实体 0 和 2 都访问 FE 0。四条队列已创建也可能只用一个 FE。8192 行、4 核时，总预算由 2048 调到 2432，每核组从 256 增至 304 行，会从两次 128 WQE 变成 128+128+48，减少确认次数同时增加提交次数。main_kvaf 的 `common/include/execution_config.h:81–98` 已改为本机 3×1 / 1280、远端 4×1 / 2432，`c44b0d1` 第 19–24 行明确该次变更没有做硬件性能测试。

### Gather 的连续源与 Scatter 的多源写入

- **Gather READ**。main_kvaf 的 `runtime/cpu_service/gather/cpu_gather_ready_push.h:50–89` 在 CPU 完成连续 DDR 前缀后，用 8 B 有序 WRITE 推送带序号的累计进度，保留最终或错误通知所需的空间。设备端 `access_operator/algorithms/get/gather/urma_aiv/include/gather_device.h:658–706,938–1020` 读取本地进度，将等候描述符、构建 WQE、轮询控制与数据 CQ、提交就绪部分分开推进。每路默认在途 128 WR、每批 32 WR，组装连续源与最多六个本地目的。8192 行在理想单路无边界时至少需 1366 条数据 READ，另有 CPU 搬运、描述符及 Ready 成本。实际按每路分别取整。
- **Scatter WRITE**。同版 `runtime/cpu_service/push/aiv_cpu_push_get_transport.cc:93–117,311–349,374–434,573–634` 以设备能力和 16 中较小者约束本地源 SGE 数，一条 WRITE 指向一个连续远端目的。每条队列预制多个提交链，轮流投递每条队列第一段后才发第二段。只刷新待发源，已投递的 SGE 和标志保持有效。每个计划内各队列的末项通知，按队列回收。目的 HBM 中另需 scatter。Gather-Scatter 则在 CPU 先整理连续源后 WRITE。
- **CPU Pull READ**。main1 的 `runtime/src/cpu_pull_urma.cc:22,458–496,535–563` 每条 READ 仅有一个远端源，每链至多 32 WR，波次深度上限 1024。每队列末项申请通知、强序，先前有 READ 时设置 fence。该实现的角色和队列所有权不同于共享软件 bonding，不能用它证明一个虚拟尾 CQE 覆盖多个物理 SQ。

## 4　对 DataSystem 有价值的对照

| 目标 | 实验 | 保留条件 |
|---|---|---|
| 识别小批只用首路 | 256 行分别使用 1/2/4 个物理设备，固定总在途与总提交者数，逐个设备观测首个 post 及首次完成。对照单设备多 Jetty 与逐设备首链交错 | 设备有独立注册、端口字节和实际 post 证据。小批 p99 不退化，额外线程成本可解释 |
| 分离消息率和带宽 | 裸测 584/656/1968 B，每批 256/8192 行，固定总字节另作一组。随机源、连续输出，再对照连续源。DS C4 保持 584 B 原生数据。独立工具补 656/1968 B，不改有效字节凑数 | 报 M WR/s、有效 GB/s、在途峰值、工作集、CPU ns/WR 与同窗 p99。工具重复固定内存与随机工作集分别解释 |
| 分离填充深度和提交成本 | 每路在途 WR 预算保持一致，改变链长及链数，按实际已投递和未完成项统计。再固定链长，扫描总额度，包含不能整除链长的边界 | 除硬件上限外，还须核对实际 WQEBB、共享 CQ 深度、抢占和空轮询成本。已满一条队列时其他队列能够继续发 |
| 比较减少 WR 的代价 | 逐行 READ、物理连续段合并、B 端多源 WRITE 三组，控制源行集合、目标排列、校验和可见性。必要时另做 CPU 聚集连续化实验 | 同时报 B 端 CPU、内存读写、临时空间、控制 RPC、D 端数据就绪时间，不能只比较 DMA 段 |
| 避免计划反复重建 | 交替满窗、差一行的尾窗及一行尾窗。固定形状但改变实际地址与权限代际。复用无授权的结构，重填当前地址、长度、注册句柄和上下文 | 先验证撤销、回收、失败和迟到 CQE。不得缓存跨会话物理指针。仅在 CPU 和 p99 配对均有收益时保留 |

最后一项已有工程先例。main_kvaf 的 `5548de3` 第 12–20、25–39 行记录了满窗与尾窗交替淘汰问题。增加两份计划并统一生产消费边界后，131071 行的 Graph 均值从 2.525 ms 降至 1.004 ms。该结果含多项修改。源码 `runtime/cpu_service/push/aiv_cpu_push_get_transport.h:82–84,107` 和同名 .cc 第 241–250、351–364 行在扩容和注销前清空两份计划。需要先用 perf 确认 DS 在相同问题上确有重复构造成本。

若现场只有双机 CPU 和 GPU，按[物理链路验证方法](bw-topology.md)核实 2 die × 2 port 的四条候选边。四条独立 400 Gbit/s 直连的单向名义合计是 200 GB/s。此环境不能验证 NPU 全互联的 300 GB/s 主张。另有合适 NPU 环境时，分别保留 2×2 Direct 的图和核时间、HBM→HBM 的实际路由、每卡源/目的和共同时间窗，并行测试 1/2/4/可用总卡数。每一有效字节按目的端消费一次计，排除同时统计源 TX 和目标 RX。
