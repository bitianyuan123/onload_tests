# BW7　KVAF AIV Direct 与主机离散 READ 的同口径对照

**两颗 AIV 能超过 50 GB/s，但现有记录没有证明两颗 AIV 对 584 B 或 656 B 离散行已经跑满一个物理口。** 最接近的 Direct BatchGet 记录是远端 CPU DDR 到 NPU HBM，2 个 AIV 核、每核 2 条 Jetty、2 个 CPU FE。8192 行、每行 656 B 时，图回放均值为 38.46 GB/s，算子均值为 45.10 GB/s。改成 1968 B、1 个 FE 时，分别为 58.32、62.75 GB/s。后者完成的行数反而更少。两组都没有逐端口计数，不能推出单口带宽或 full mesh 总带宽。

**对 DataSystem 最有价值的线索是每条 SQ 如何持续获得工作。** KVAF 让一个核轮流提交到两条独立队列，片上并行编码，每次发布最多 128 条 WQE，每条参与队列只取该组末项成功完成。BW5 原生探针让一个线程独占一条 SQ 和一个发送 JFC，逐 WR 核对完成。DS 还需要共享 JFC、关联请求、管理额度和异常回收。先把这几个变量拆开，才能估算逐项通知和 CPU 提交分别值多少时间。

## 一、先核对实测和时间边界

### 两核、四核、物理链路分别计数

数据出自 KVAF 合并说明 `e71eb4d` 第 31–59 行，执行代码为该提交的 `tests/python/test_npu_batch_get_perf.py`。同一组 12 行还出现在 `3c821d8` 的提交说明，两份表格逐字一致，只计一次。存档只有汇总值，以下为复算，未在开发机执行 NPU 或 UB 测试。

- `request_length=32768` 是输入容量，实际 `miss_count=8192`。每块 128 行，`max_inflight_total=2048`。两个表容量 1,277,952 和 425,984，分别乘以 128 和对应行宽，源表有效容量均为 99.9375 GiB。每次读取 5,373,952 B 或 16,121,856 B。
- `2×2` 表示 **核数 × 每核 Jetty 数**。FE 为 CPU 侧暴露源 DDR 的前端设备。FE 数、Jetty 数、地址标识 EID 数和实际承载数据的物理口数分别核对。
- 均值带宽按有效字节除以平均时延换算，GB/s 取十进制。M 行/s 按 `8192 / 平均微秒` 换算。Direct 一行一条 READ。该数与聚合多个源 SGE 的 WRITE 的 M WR/s 含义不同。

| 行宽 B | 核×队列 | FE | 图均值 µs | 算子均值 µs | 图 GB/s | 算子 GB/s | 图 p99 µs | 算子 M 行/s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 656 | 2×2 | 1 | 186.136 | 165.560 | 28.871 | 32.459 | 202.663 | 49.480 |
| 656 | 2×2 | 2 | 139.717 | 119.164 | 38.463 | 45.097 | 145.677 | 68.746 |
| 656 | 2×2 | 3 | 141.368 | 119.416 | 38.014 | 45.002 | 145.940 | 68.600 |
| 656 | 4×1 | 1 | 177.415 | 156.937 | 30.290 | 34.243 | 182.808 | 52.199 |
| 656 | 4×1 | 2 | 131.282 | 110.229 | 40.934 | 48.753 | 141.462 | 74.318 |
| 656 | 4×1 | 3 | 131.261 | 110.453 | 40.941 | 48.654 | 135.191 | 74.168 |
| 1968 | 2×2 | 1 | 276.452 | 256.907 | 58.317 | 62.754 | 280.471 | 31.887 |
| 1968 | 2×2 | 2 | 279.923 | 259.319 | 57.594 | 62.170 | 289.620 | 31.590 |
| 1968 | 2×2 | 3 | 276.500 | 255.132 | 58.307 | 63.190 | 282.914 | 32.109 |
| 1968 | 4×1 | 1 | 275.802 | 255.345 | 58.454 | 63.138 | 286.377 | 32.082 |
| 1968 | 4×1 | 2 | 264.112 | 241.326 | 61.042 | 66.805 | 286.417 | 33.946 |
| 1968 | 4×1 | 3 | 257.711 | 237.193 | 62.558 | 67.969 | 272.817 | 34.537 |

**固定两个 AIV 和四条队列**，656 B 从 1 FE 到 2 FE，算子吞吐提高 38.9%，图吞吐提高 33.2%。1968 B 时第二个 FE 没有带来正收益。**固定双 FE 和四条队列**，656 B 从 2×2 到 4×1，算子吞吐增加 8.1%，图增加 6.4%。四核并未把吞吐翻倍。两组同时改变了每核工作量、每核组宽和两条 Jetty 之间的调度，不能只归因于算力。

| 达到的有效带宽 | 每行 584 B 所需 M 行/s | 656 B | 1968 B |
|---|---:|---:|---:|
| 50 GB/s | 85.62 | 76.22 | 25.41 |
| 200 GB/s | 342.47 | 304.88 | 101.63 |
| 300 GB/s | 513.70 | 457.32 | 152.44 |

若假设设备仍能完成 74.318 M 行/s，行宽换成 584 B 只有 43.40 GB/s。这是字节换算，实际小行性能尚需测量。400 Gbit/s 对应 50 GB/s 原始速率，还要扣除链路开销。用户给出的 4 口、200 GB/s 需先在当前机器上确认链路速率、连接方向和可并行使用的集合。

### 计时器和字段有一处容易误读

`e71eb4d` 的 `tests/python/test_npu_batch_get_perf.py:193–225` 把 `end_to_end` 的计时来源写成 `host_perf_counter`。**图模式实际执行的是 404–425 行的 NPU Event**。输入准备在第一个 Event 前，`end_event.synchronize()` 等待计时结果可读，返回的时间取 `start_event.elapsed_time(end_event)`，不包含随后核对输出和读取 profile 的主机时间。

| 字段 | 计算方式 | 解释限制 |
|---|---|---|
| Graph E2E | 同一 stream 的两次 Event 之间执行一次 `graph.replay()` | 不覆盖请求准入、查目录、注册、输入更新、完整推理或连续循环的间隙 |
| Kernel | 第 137–155 行，`max(kernel_finish_cycle) - min(kernel_start_cycle)` 除以换算频率 | 第 72–75 行默认 1000 MHz，可覆盖。包含核内构造、提交和轮询。缺实际频率记录时不将其当成总线计时 |
| `mean_GBps` | `payload_bytes / mean_us / 1000` | 载荷只计一次。各次速率的算术平均通常不同 |
| `p99_GBps` | `payload_bytes / p99_us / 1000` | 慢端时延所对应的速率。例，656 B、2×2、2 FE 为 36.890 GB/s，不能当成吞吐分布的高分位 |
| 多卡持续吞吐 | `tests/python/batch_get_multicard_perf.py:123–148` 的 `concurrent_wall_GBps` | 用总载荷除以最晚结束减最早开始，并列报告重叠率。各卡独立速率相加只作参考 |

两种图内时间相差约 19.5–22.8 µs。缺少分段时间戳，无法把差值归给 CPU、调度、RPC 或某一个 Event。第 1050–1100 行支持全表随机、连续、同一连续集乱序、输入排序与输出重排。`tests/python/utils/get_options.py:62–73` 默认为源随机、目的连续。合并说明没有给出每项实际参数与逐轮输入，不能声称与 DS 用了相同的地址轨迹。

### 还有哪些数字能交叉印证

| 提交说明 | 实测范围 | 可以支持的判断 |
|---|---|---|
| `b88c2b4:22–75` | 另一组 ACL 图，4×1、656 B、在途 2048、表容量 16,384。2048/4096/8192 行的图均值分别为 23.144/28.147/40.105 GB/s，算子为 29.596/33.269/44.997 | 更大的批量能摊薄开销。这里源表只有 1.28125 GiB，不能与上表混成一条曲线 |
| `3db2d97:29–42` | 远端 A+K，8192×656 B。8 核 AIV Scatter 41.16、Gather-Push-Scatter 47.42，2 核 AIV Gather Read 33.41 GB/s | 前两种由 CPU 提交 WRITE，最后一种先在 DDR 整理源。均不能用来证明 Direct 每条 READ 可以编码多个离散远端源 |
| `813f175:48–61` | 2×2 NPU Pull，单个 256 MiB 源区，1024×16384 B 加 1024×512 B。图回放到 stream 同步，本机 45.858、远端 184.877 GB/s | 数据从 HBM 到 HBM，平均每条 8448 B。文字称核配置不同但表内两行均标 2×2。不能据此评估 DDR 到 HBM 的小行带宽 |
| `main_kvaf` 的 `40fffb6:68–73` 与 `c7d2a60:86–155` | 双卡并发 Scatter / Gather-Scatter 各卡速率之和 99.18/110.33。另一次 AIV Gather 同机四卡共窗 154.983 GB/s，10.022 s，重叠率 99.853%。远端两卡共窗 87.236 GB/s，10.030 s | 后两项有窗口证据，算法和卡数都已改变。查询到的这些版本未给出相同 Direct 负载、实际 full mesh 路由和共窗 300+ GB/s 的组合证据 |

## 二、一次 BatchGet 如何产生 8192 条 WQE、64 次门铃和 32 个完成

以下 KVAF 源码行号用 `main1@7209193`。相对于 `access_operator/algorithms/get/direct/urma_aiv/`，记 `K` 为 `kernel/execute_batch_get_aiv.asc`，`H` 为 `host/batch_get_host.cpp`，`S` 为 `include/batch_get_schedule.h`。合并说明 `5d31031` 曾描述 32 WQE、两块 2 KiB 缓冲和 mask 压缩。`c2b7da2` 已改用有效前缀和 128 WQE，`95a14f1` 又增加了关闭显式预算时的队列分窗。对比 `e71eb4d..7209193` 的 K 与 S，改动集中在队列容量校验和零预算调度。实测指定的非零预算 2048 且队列充足时，两版组宽、WQE 控制位和 SQ 分配相同。

### 1. 注册、建队与路由

- `runtime/peer/peer_link.cc:684–750` 选择 CPU FE。`KvafBatchGetTransportCreateWithPeerLinks` 在 H:470–555 校验 FE 和 EID，复用导入的远端注册信息。多个远端 FE 需要一个本地 NPU EID，每个 FE 访问同一源 DDR。只有一个远端 FE 时可让多个本地 NPU EID 分流。
- H:556–624 为每个 `entity_index = core * jettys_per_core + jetty_slot` 创建独立 CQ 和 Jetty。`access_operator/include/direct_hccp/direct_hccp_remote_transport.h:86–110` 对多远端 FE 用 `entity_index % remote_fes`。若走多本地 EID，使用 `(jetty_slot * cores + core) % local_paths`。两个分支的顺序不同。
- H:27–30 与 `access_operator/transports/direct_hccp/direct_hccp_remote_transport.cc:309–354` 设置用户控制队列、RM、错误暂停、请求 priority 15。申请深度 8192，按每单位 4 个 64 B 块预留 SQ，发布给 kernel 的环容量为 32768 个 64 B 位置，CQ 深度 16384。这里 8192、32768、全局在途 2048 是三个不同的量。不能据此把主机端 JFS 设为 32768 后直接投满。

### 2. 从缺行到一次 SQ 提交

```text
K:583–695   miss_count[0] → [N*core/cores, N*(core+1)/cores)   # 整数除法
K:302–355   i = group.begin + post_offset + threadIdx.x
            src = address_table[indices[i]] + (registered_base - remote_host_ddr_address) + offsets[i]
            dst = local_hbm_address + output_indices[i] * token_bytes
            FillBatchGetReadWqes(src,dst) → READ WQE[16 × uint32] → bank[post % 2]
K:375–453   PIPE_V → PIPE_MTE3 → CopyPreparedPostToSq() → PIPE_S
            CommitPostScalarStage() → sq_producer_index = next_head → st_dev(next_head, sq_db_va)
K:546–578   WaitForCompletion() → owner / status / sub_status → ++cq_consumer_index
            st_dev(cq_consumer_index & 0x003fffff, cq_db_va)
```

每个线程生成一条 64 B WQE。远端只有一个起点，字段含 TP、远端 EID、授权标识和远端地址，本地含长度、段标识和目的地址。128 项组成最多 8192 B 的一次 SQ 写入。跨环尾时数据分两段写入，仍只发布一次生产索引。两个 8 KiB 缓冲位于 AIV 片上 Unified Buffer，存放描述符，不存放整个 KV 载荷。此处与互联总线简称相同。

K:471–544 在准备第 `i` 批时把 `i-1` 写入 SQ，再发布 `i-2` 的门铃，收尾时排空两级。缓冲复用等待对应 MTE3 事件。另一层流水由 S:73–109 控制，每核保留至多两个已提交、尚未回收的组。**一个组可含多个 post，每个 post 只属于一条 SQ。** 两块描述符缓冲和两个在途组作用不同。

### 3. 成功通知、异常与小批偏斜

S:16–55、K:698–810 先按核划分总预算，再将每核预算交替分配给两个组。每个组的 post 按 Jetty 轮转，`post_index + jettys_per_core >= total_posts` 才为该 post 的最后一项请求完成。对每条参与 SQ 都要取到成功的完成记录，才能回收最老一组。K:546–578 检查 CQE 所有权和状态，最多探测 20000 次。错误或超时且尚有在途组时，将该核相关队列置为 `poisoned`，阻止后续图回放复用。K:695–696 将有效索引、偏移、输出行的合法性留给调用方。

| 缺行 | 核×队列 | 总预算 | 每核组划分 | 全部 SQ 发布数 | 预计成功 CQE | 每条 SQ 的请求数，按实体序 |
|---:|---:|---:|---|---:|---:|---|
| 256 | 2×2 | 2048 | 1×128 | 2 | 2 | 128, 0, 128, 0 |
| 256 | 4×1 | 2048 | 1×64 | 4 | 4 | 64, 64, 64, 64 |
| 8192 | 2×2 | 2048 | 8×512 | 64 | 32 | 2048, 2048, 2048, 2048 |
| 8192 | 4×1 | 2048 | 8×256 | 64 | 32 | 2048, 2048, 2048, 2048 |
| 8192 | 4×1 | 2432 | 6×304 + 224 | 80 | 28 | 2048, 2048, 2048, 2048 |

这些是无故障、队列容量充足时的**代码推导**。以 2×2 第三行为例，每核 4096 行，每组 512 行，提交顺序为 0、1、0、1。每个组每条 SQ 上的第二次提交才在末项请求 CQE。合计 `2 × 8 × 4 = 64` 次 SQ DB，`2 × 8 × 2 = 32` 次成功检查点，平均 256 条 READ 对应一个 CQE。CQ 消费侧另有 32 次索引更新。实际探测次数可能多于此数，失败路径另计。

- 256 行、2×2 时，两个核都只用本地槽 0。若有两个远端 FE，实体 0 和 2 同时落在 FE 0。若是单远端 FE 配两个本地 EID，这两条 SQ 分居两个本地 EID。两种配置都不能直接推出物理端口字节。
- 8192 行、四条等负载 SQ 配三个远端 FE，映射为 0、1、2、0，逻辑请求占比 50%/25%/25%。第三个 FE 不会自动均分负载。这解释了为什么需要检查分配，单凭这张表无法证明第三个 FE 无效。
- `main_kvaf@5944001` 的 `common/include/execution_config.h:78–98` 将省略预算时的默认值改为本机 3×1/1280、远端 4×1/2432。Direct 实现移至同一算法目录的 `include/kvaf_batch_get_device.h:307–344,457–551,740–845`。`c44b0d1` 合并说明第 19–24 行只记录模拟和主机检查，未做真机性能测量。表中最后一行用新预算重算，不能用于解释 `e71eb4d` 的实测。

## 三、把同一批离散行放到主机上

主机软件分四层，应用构造工作请求 WR，provider 将 WR 编码为 SQ 中的工作队列项 WQE，设备向完成队列 JFC 写入 CQE，provider 从 CQE 解析完成记录 CR 交给应用。**一次上层 post、一次物理 SQ 发布、一条完成记录、一次 CPU 唤醒是四种事件。**

### 一条 READ 实际能表达什么

以下代码行号相对应用发行补丁的 `src-openeuler/umdk@a3326ec4de8f` B089 源码 `src/urma/`。BW5 现场的 DataSystem 走 B089 兼容分支，但机器上的 URMA 库及头文件是 **25.12.0-B131**，见现场归档第 11–12、9341–9352、10567–10577 行。下表说明 B089 代码行为。对实际安装的 provider，还需要版本、符号和计数相互印证。

| 阶段 | 源码 | 本轮应测量的量 |
|---|---|---|
| 进入 provider | `lib/urma/core/urma_dp_api.c:250,360–373` 按上下文调用 `dp_ops`。裸设备进入 `hw/udma/udma_u_jetty.c:462–475` | 应用 post/s 与 UDMA 子 post/s 分开计数 |
| 分配 SQ | `hw/udma/udma_u_jfs.c:185–216` 用最大 SGE、inline 能力和配置深度估算队列字节。实际每项按所用 SGE 编码 | 记录实际 JFS/JFC 深度、max_sge、max_rsge、在途峰值。队列容量上限、软件额度、单次链长不可互换 |
| 编码 READ | `udma_u_jfs.c:573–611,839–861,870–903` 从 `src.sge[0]` 取远端地址及段，遍历本地非空 `dst.sge[]`。每个用到的基本块都记录 `user_ctx` | 单条普通 READ 可将一段连续源分散到多个本地地址。多个离散远端源须拆 WR、预排布局或由源侧 WRITE。检查返回数据和保护区，不能只看 API 返回值 |
| 发布 SQ | `udma_u_jfs.c:907–944` 非 lock-free 时每链取一次 SQ 锁，成功前缀编码完毕后执行 `UDMA_TO_DEVICE_BARRIER`。一般走 `udma_update_sq_db`，见 `udma_u_jfs.h:129–133` | 单项且可直接写时可走 `udma_write_dsqe`，DB 延迟状态会暂缓发布。需分别数普通发布、直接写、延迟和失败前缀，不能把 post 次数直接当硬件门铃数 |
| 轮询 JFC | `udma_u_jfc.c:633–667,692–703,729–768` 读 owner、执行设备读屏障、用 `entry_idx` 推进 SQ 消费索引、查 `wrid`。一轮取多条 CR，有结果才更新 CQ 消费位置 | 成功、错误、FLUSH、空 poll、每次非空 poll 的 CR 数、CQ 消费索引更新次数。批量 poll 减少函数进入和 CQ 索引更新，未减少设备产生的 CQE |
| 内核建立队列 | 历史配套 `openEuler/kernel@1c4ae507d1ee` 的 `drivers/ub/urma/hw/udma/udma_jetty.c:127–165` 填入 SL、SQ 环大小、发送 JFC、`err_mode`、`cmp_odr` | 建队时检查优先级、错误暂停和乱序完成能力。普通用户态 post/poll 直接操作映射区。只追内核发包函数会漏掉热路径 |

`hw/udma/udma_u_jfs.h:17–50,81–88,135–146` 和 `udma_u_common.h:27–37` 给出普通非 inline READ 的控制段 48 B、本地 SGE 16 B、基本块 WQEBB 64 B。每项占 `ceil((48 + 16 × 非空本地 SGE 数) / 64)` 个块。**584 B 紧凑目的占 1 块，576+8 B 双目的占 2 块。** 二者均发送 584 B 有效载荷、占一条 WR。BW5 第 1005/1007 组活跃吞吐分别为 9.899/6.118 GB/s。这个差异还包含目的地址流与访存行为，不能把差额全部归为 WQE 大小。

### 四条 SQ 的完成路径差在哪

| 组件与版本 | 提交及完成归属 | 连续 8192 个不相邻源、单目的、成功无重试时的计数 |
|---|---|---|
| KVAF `e71eb4d`，2×2、预算 2048 | 2 核，每核两条 SQ，每条独占 CQ。核内按组交替提交和收回 | 8192 WQE，64 次 SQ DB，32 个成功 CQE。控制块共 512 KiB，按 119.164 µs 折算约 4.40 GB/s 描述符写入量，不计入 KV 带宽 |
| BW5 `onload_tests@dbb4f20`，chain 32 | `docs/compat/pd-snapshot/build_urma_tail_probe.sh:119–130` 修改原生资源创建，每条 Jetty 独立发送 JFC。`urma_sparse_probe.c:145–208,231–269,303–341,426` 一线程负责一条 SQ 和 JFC，边发边收 | 8192 WR，256 次应用 post，8192 个成功 CR。4 Jetty 需要 4 个提交兼轮询线程，无法用 2 个线程覆盖 4 SQ。链长 128 可把上层 post 降到 64，仍有 8192 个成功 CR |
| DS B089 `72f00193a`，固定 chain 32 | 同一 `UrmaResource` 的发送 Jetty 指向同一个 JFC，独立轮询线程交给路由表。提交者与 Jetty 数分开配置 | 默认线性单目的、固定 32 项整链时 256 次应用 post，8192 个成功 CR，最多 256 个整链完成组。启用延迟唤醒后，已就绪的组可以不唤醒 CPU |
| DS 较新分支 `294187354` | 复用上游发送队列池和连接槽位，按可用 WR token 与队列数选择容量。每项仍请求通知 | 同样的整链条件下仍有 8192 个成功 CR。队列租用、归还和失败处理与 B089 不同，不能沿用 B089 的单 SQ 配额公式 |

上表给出可比较的**逻辑计数**，忽略尾项、重试、错误及应用合并。BW5 的实测 DS 版本是 `6ce8258e`，表中两个 DS 版本用来核对后续代码，不把新功能计入旧成绩。以下路径相对 `src/datasystem/common/rdma/`。

- B089 `urma_resource.cpp:292–345,474–532,675–712` 读取 CTP 优先级，多个发送 Jetty 共享资源的 JFC。启用扩展深度或多队列时，SQ 可用额度按请求与实际深度较小值的 3/4 计算，共用 CQ 的池上限为实际深度的 3/4。默认小队列的独立额度见 `native_read_plan.h:305–344`。不能把一个 Jetty 的空闲度视作整个上下文还有额度。
- `fast_transport_manager_wrapper.cpp:233–316,389–417` 区分 `CHAIN`、`PIPELINE`、`JETTIES`、`SUBMITTERS`、`WR_BUDGET`。在 `native_read_plan.h:660–663`，有总预算时每条活跃轨的深度上限为 `min(PIPELINE, floor(WR_BUDGET / fanout / CHAIN))`。例，512 WR、32 项、2 轨，每轨最多 8 条链。单纯把 PIPELINE 从 32 提到 64 不会扩大该上限。
- `urma_manager.cpp:1722–1799,1873–2054` 在校验导入段、源和目的边界后构造 `src.num_sge=1` 的 WR。模式 3 在有组时优先用紧凑路由，`complete_enable=1` 仍对每项生效。`1223–1278` 的 `DispatchBatch` 与 `native_read_plan.h:249–295` 的 `CompleteMask` 归并**已经收到**的 CR。延迟唤醒让等候者先登记 ARMED，最后一个完成才决定是否 `NotifyAll`。这与省略硬件通知的安全前提不同。
- `urma_manager.cpp:2067–2111` 成功后整组回收，部分提交、失败或超时转回逐项处理，未决项继续保留资源。较新分支对应 `urma_resource.cpp:471–493,796–801`、`urma_manager.cpp:3445–3518,3626–3658,3805`，主要差异包括 `ReserveWrTokens`、`AcquireSendLaneFromConnection` 和 `RegisterActiveSendLane`。

### 为什么不能直接把每组末项通知移入 DS

**先区分位置顺序、完成顺序、读屏障和请求通知。** 对照 K:325–332 与 B089 的 `lib/urma/core/include/urma_types.h:1020–1040`、`hw/udma/udma_u_jfs.h:17–26`、`udma_u_jfs.c:839–842` 可作如下位域比较。AIV 直接写设备格式，位域对照只说明编码相似性，不能据此推出两个设备或 provider 的完成保证相同。

| 控制位 | AIV Direct 普通项 / 本组该 SQ 末项 | B089 DS 设置 `ORDERED=1` 的多项链 |
|---|---|---|
| 16–17，`place_order` | 1 / 2，末项强序 | 1 / 2，末项强序 |
| 18，`comp_order` | 1 / 1 | 1 / 1 |
| 19，`fence` | 0 / 0 | 普通项 0，链末项 1 |
| 20，按 B089 解释为 `solicited_enable` | 1 / 1 | 0 / 0 |
| 21，`complete_enable` | 0 / 1 | 1 / 1 |

DS 的有序选项见 `urma_manager.cpp:2042–2052`，每条应用链均设置一次边界。不能把 AIV 末项强序描述成每条 READ 都有 fence，也不能以 DS 设置了 fence 为由删掉其他 CR。

**另一个限制来自 bonding。** B089 的 `lib/urma/bond/bondp_types.h:303–306` 仅把 STANDALONE 判作单设备模式。`bondp_datapath.c:236–285,289–385` 中 STANDALONE 保留整链提交，BALANCE 与 ACTIVE_BACKUP 循环分派每条 WR，分配跟踪表项、转换段、向子 SQ 提交。BALANCE 依据 `bondp_datapath_schedule.c:24–66,125–146` 的在途项数择路，同值时随机。物理完成后还要按 `bondp_datapath.c:768–873` 恢复上下文、扣减在途、释放跟踪项，或处理重发。

因此，应用链上只保留一个尾项通知，可能 **没有覆盖其他物理 SQ**，也可能 **没有给 provider 留下回收逐项跟踪记录的依据**。即便字节暂时正确，重试、超时、迟到写入与资源泄漏仍可能破坏后续请求。只有在独占且路径固定的队列上，明确有序完成契约、错误可见性、段和窗口保留策略后，才能独立试验稀疏通知。正式 DS 仍应逐 WR 确认。参见[顺序与异常实验](bw-order-audit.md)。

## 四、如何验证优化确实来自提交、队列或完成处理

### 从历史实测确定优先级

BW5 的数据可从 [逐组表](bw5-raw.csv) 和 [复算说明](bw5-results.md) 核对。原始汇总位于 `b089-bw5-archive.log` 第 9462 行。1005 有双方记录，1105、1106、1131、1132、1212 只保留了签发端记录。所有速率只计一次有效字节。计时单位是一次 8192 行的发流窗口。

| 试验 | CPU 线程×每线程 SQ | chain / 总在途 | 窗数 | 活跃 M WR/s | 活跃 GB/s | 整段 GB/s | 窗 p99 µs |
|---|---|---|---:|---:|---:|---:|---:|
| 1005 | 1×1 | 32 / 512 | 64 | 16.95 | 9.899 | 0.921 | 541.6 |
| 1212 | 1×1 | 128 / 2048 | 64 | 18.53 | 10.821 | 1.078 | 574.0 |
| 1105 | 2×1 | 32 / 1024 | 64 | 23.09 | 13.487 | 1.066 | 1990.4 |
| 1106 | 4×1 | 32 / 2048 | 64 | 16.17 | 9.444 | 1.056 | 6388.5 |
| 1131，固定地址 | 4×1 | 32 / 2048 | 256 | 22.01 | 12.852 | 1.759 | 489.0 |
| 1132，固定地址 | 4×1 | 32 / 2048 | 2048 | 16.67 | 9.734 | 1.688 | 4640.9 |

`dbb4f20` 的 `urma_sparse_probe.c:631–665` 在 dispatch 外准备、清空和校验。1005 仅约 9.31% 的整段时间处在发流窗口中。1212 的链长、额度和队列深度一起变了，不足以测出单独的链长收益。1106 的四线程重叠只有 61.1%。只按每秒完成的 READ 数，1106 与 KVAF 4×1、656 B、2 FE 的算子相差约 4.6 倍，**这个比值无法区分线程失衡、不同硬件、不同源布局和完成开销**。

`onload_tests@4ea303b` 已加固定计划回放。见 `docs/compat/pd-snapshot/urma_sparse_probe.c:240–321,794–850` 和 `bw5_native.py:346–390`。该模式仍逐 WR 更换标识并核查 CR，计时前后做数据检查，计时中复用计划，适合测持续负载。它不能代替动态输入逐窗验数。多流的活跃分母为窗口并集，整段分母为同机最晚结束减最早开始，另报全流同时活跃的时长。对 DS 的 SDK 调用并集、包含校验的整段时间和完整 H2D 分别报告。

### 建议的最小对照

| 需要区分的因素 | 固定项与改动 | 判据 |
|---|---|---|
| 载荷与访存 | 固定 8192 行、同一组源 token ID、同一物理口、总在途 2048。行宽 584/656/1968 各测连续、同集乱序、全表随机。分别控制表容量、有效字节和缓存冷热 | 报 M 行/s、M WR/s、GB/s、每行实际传输字节、源页数、目的页数。行宽提高而消息率下降时不得称小包效率提升 |
| 线程与队列 | 同一单口上固定 4 SQ 和每 SQ 512 项，比较 1×4、2×2、4×1，随后对固定提交核数改变 SQ 数。每 SQ 独立 JFC 与共享 JFC 另成对照 | 每 SQ 报首发、末发、首末完成、空 poll、在途、前进间隔和同时活跃比例。查慢窗线程 CPU 与墙钟之差，区分抢占、等待、轮询和负载不均 |
| WR 编码与发布 | 固定逐项 CQE，链长 32/64/128，普通构造对比复用 WR 模板。每次刷新地址、长度、段句柄与 user_ctx，重建时核对 next 和尾标志 | 应用 post 数、子 post 数、每 WR 指令与 CPU 周期、SQ 锁等待、发送屏障及普通 DB/直接写分开计数。CPU 复用 WR 后仍由 provider 构造 WQE |
| 通知与回收 | 先固定链长，逐 WR 通知下比较 poll 批次、唤醒策略和批量回收。隔离的单 SQ 才对比逐项有序与仅末项有序 | 持续检查全部目的和保护区，覆盖中间项故障、部分 post、超时、环回绕、队列重建。查 WR/CR 比、空 poll 占比、每 CR 指令、每批唤醒和回收余额 |
| 物理多口 | 两端各口独立测，再同时测相同 2/4 口与 bond。固定提交核、在途和请求流后，另测随端口扩容的核数与在途 | 对齐 B TX 与 A RX，扣独立空闲背景，记录错误/重试与每个物理口增量。按同向有效载荷除以共同墙钟，报告每口份额和最慢流。只有逻辑轨号时不作物理归因 |

**现有形状的边界。** `4ea303b` 的 `bw6_matrix.py:41–47` 配合 `bw5_native.py:46–56` 和 `urma_sparse_probe.c:480–487,907,986–989`，以默认 104 MiB 注册池运行时，`c4/c656/c1968` 分别按 640/704/1984 B 步长寻址。可寻址槽位取放得下的最大 2 的幂，覆盖 80/88/62 MiB。用乘法置换生成无重复的行，既没有复现 99.94 GiB 表的页分布，也没有构造全表独立随机输入。BW5/6 每条 Jetty 一个提交线程，不能把 `--jettys 2` 写为复现了 2×2。增加独立 SQ 或提交者数量时要逐一核对实际队列绑定。

**诊断与正式记录分开。** 用未插桩的连续组确认持续负载，用独立的逐窗组确认 p99，再在短窗口采样。用 perf stat 记录 cycles、instructions、cache-misses、dTLB 和迁移，按完成的有效行和 WR 同时归一化。perf record 定位 `udma_u_post_sq_wr`、`udma_u_post_one_wr`、`udma_u_poll_jfc`、`bondp_post_jetty_send_wr`、`UrmaManager::PostNativeReads` 和 `WaitNativeReads`。内联函数按实际构建的反汇编和行号取样。BPF/ftrace 关联运行队列、唤醒、切换、IRQ 和 futex，SPE 区分 CPU 读取描述符、完成表与用户数据的热点。CPU TLB 事件不能证明 UDMA 地址翻译未命中。普通 DB 的写入可能内联，函数调用计数不等于设备门铃计数。

## 五、开发机复算

在有 `e71eb4d` 对象的 KVAF 仓库执行。第一段核对每条实测时延的有效字节分母。第二段按默认充足队列、非零预算模拟各 SQ 分配，既不发流也不需要专用设备。

```bash
python3 -B - <<'PY'
import subprocess

lines = subprocess.check_output(
    ["git", "show", "-s", "--format=%B", "e71eb4d"], text=True
).splitlines()
for i in [*range(41, 47), *range(54, 60)]:
    cols = [v.strip() for v in lines[i - 1].strip("|").split("|")]
    row = 656 if i < 50 else 1968
    for speed, dt in [(3, 6), (4, 7), (5, 9)]:
        for g, us in zip(cols[speed].split("<br>"), cols[dt].split("<br>")):
            assert abs(8192 * row / float(us) / 1000 - float(g)) < 0.000002
    print(i, row, cols[0], cols[1], "M rows/s", 8192 / float(cols[6].split("<br>")[1]))

def plan(n, cores, queues, budget):
    sq = [0] * (cores * queues)
    db = cr = 0
    for c in range(cores):
        left = n * (c + 1) // cores - n * c // cores
        b = budget // cores + (c < budget % cores)
        seq = group = 0
        while left:
            count = min(left, b // 2 + (group % 2) * (b % 2)) if n > budget else left
            used = set()
            for pos in range(0, count, 128):
                q = c * queues + seq % queues
                sq[q] += min(128, count - pos)
                used.add(q)
                db += 1
                seq += 1
            cr += len(used)
            group += 1
            left -= count
    assert sum(sq) == n
    return db, cr, sq

for shape in [(256,2,2,2048), (256,4,1,2048), (8192,2,2,2048),
              (8192,4,1,2048), (8192,4,1,2432)]:
    print(shape, plan(*shape))
PY
```

可继续查阅[KVAF 历史架构和其他算法](bw-kvaf-evidence.md)、[主机 provider 的调用和计数方法](bw5-provider.md)、[BW6 持续负载和 DataSystem 试验](bw6-design.md)。公式只校验内在一致性。当前仍缺同机单口及多口的同形状对照、AIV 的逐轮原始记录、相同目的布局和逐端口证据。
