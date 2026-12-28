# BW7　拆分线程、发送队列和地址翻译成本

**先测相同数据路径能持续完成多少行，再讨论设备上限。** [KVAF 源码与 12 组记录](bw7-kvaf.md)里的 2×2 表示两颗 AIV 各使用两条发送队列。端点是远端 CPU DDR 与 NPU HBM。[BW5](bw5-results.md)的 1106 是四个 CPU 线程各用一条队列，在两台主机的 DDR 间传输 584 B 行。两端硬件、通知数和计时区间均不同。BW7 保留逐条完成和内容验证基线，增加一次准备、多轮连续提交的独立对照。现场执行入口见[第 2H 节](field.md)。

## BW5 提示了哪些可检验的原因

| 测量 | 1105 | 1106 | 1131 | 1132 |
|---|---:|---:|---:|---:|
| 线程 / SQ / 总在途额度 | 2 / 2 / 1024 | 4 / 4 / 2048 | 4 / 4 / 2048 | 4 / 4 / 2048 |
| 地址 / 窗数 | 变化 / 64 | 变化 / 64 | 固定 / 256 | 固定 / 2048 |
| 活跃 GB/s | 13.487 | 9.444 | 12.852 | 9.734 |
| 整段有效 GB/s | 1.066 | 1.056 | 1.759 | 1.688 |
| 每条 WR 的 CPU ns | 74.97 | 159.88 | 172.09 | 166.90 |
| 空 poll 比例 | 89.09% | 98.42% | 98.60% | 98.57% |
| 各队列服务区间交集 / 活跃 | 82.50% | 61.11% | 92.55% | 66.55% |
| 窗 p50 / p99 µs | 326.7 / 1990.4 | 357.9 / 6388.5 | 368.0 / 489.0 | 363.6 / 4640.9 |

从 1105 到 1106，活跃吞吐降低 30.0%，每条 WR 耗用的 CPU 时间超过两倍。整段吞吐仅差约 0.9%。1106 的正式发流共 32.42 ms，准备和核验分别为 229.32 和 31.95 ms。1131 与 1132 的中位数相近，运行延长后尾延迟升高。少量慢窗、每窗等最慢线程、队列空转和共享端口压力都值得查。空 poll 比例高也可能是轮询过快，不能据此断言端口空闲。这里只有签发端摘要，缺逐窗调度轨迹，归因仍待验证。

40 GB/s 的 584 B 精确 READ 要求 68.49 M WR/s。4 个核即使都在执行，每条 WR 可用的合计 CPU 时间也只有 58.4 ns。按 1106 的 159.88 ns/WR 计算，即便四核全忙且成本不变，算术估计也只有 14.61 GB/s。每批 8192 行，链长 128 时仅有 64 次上层 post，但还有 8192 个成功 CR。若只节约每条链 100 ns，每 WR 只省 0.78 ns。需要同时改进逐项处理、空轮询、访存和供给节奏。上述模型不包含 NIC 或总线带宽限制。

## 三种基准的计时和可见性

| 选项 | 正式段结构 | 证据用途 |
|---|---|---|
| 默认，或 `--reuse` 固定地址 | 逐窗准备、写反码、提交、排空、验数据及保护区。WRITE 有对端同步 | 正确性、p50/p95/p99、真实间隔。按窗和完整系列分别计时 |
| `--replay` | 预建固定计划，正式段每窗派发和排空，逐 WR 检查完成，末尾复核 | 分开观察逐窗核验和每窗同步的成本。仍有窗口样本 |
| `--stream --burst N`，N ≥ 2 | 同一组固定地址在环上轮转。各线程独立推进，正式段无逐窗全员汇合、无 Python 调度、无动态建链或控制 RPC | 一个持续区间。延迟分位数为 null。输出每秒有效行、WR、post、CPU/WR 和覆盖情况。重复写同一区域可能掩盖中间数据错误 |

`create_ctx`、段导入、传输路径建立、队列创建、内存分配、线程创建、绑核和 4 次预热均在正式计时之外。`prepare` 预建 WR/SGE 和目标位置，`stamp` 在首次准备时绑定目标 Jetty。`drive` 每次复用只刷新本链的 `user_ctx` 代际和序号。计时仍包含这些写入、真实 provider 编码、队列排队、CPU 调度、完成检查和必要屏障。它测得的是指定主机栈可持续达到的有效带宽。不能由一个平台值反推 UDMA 硅片极限。

```mermaid
sequenceDiagram
  participant P as 主线程
  participant T as 提交线程 t
  participant Q as SQ i 与 JFC i
  participant M as 另一台主机的注册段
  P->>P: create_ctx / prepare / stamp
  P->>T: start_pool / pin / 4 次预热
  P->>T: meet / wait_start / dispatch
  loop 直到每个 SQ 完成预定数量
    T->>T: run_issuer / drive / 检查链槽
    T->>Q: post_list(WR 链, bad_wr)
    Q->>M: READ(addr, len) 或 WRITE(SGE)
    Q-->>T: poll_cq(CR 批次)
    T->>T: stream_completion / 扣减 pending
  end
  T-->>P: meet / 已排空
  P->>P: verify / 重新写反码 / 额外一轮验证
```

### 同一线程轮转多条 Jetty

给定 `J=jettys`、`K=issuers`，K 整除 J。每个线程 t 独占 `i=t,t+K,…` 的队列和 JFC。4 条 Jetty、2 个线程时分别服务 0/2 和 1/3。按每批完整链的索引分区，尾链单独截短。每条 SQ 的 WR 额度为 `depth/J`，需至少容纳一条链，且不得超过该 SQ 和 JFC 实际深度。每路独立维护 `cursor`，先补满可用额度，再取至多 `poll` 个 CR，随即转到下一路。整轮所有路无进展才可退避。一个线程负责多路时，不能把线程 CPU 时间记到每条 SQ 上。

每路把 `burst` 批的目标区域和 WR 数组预先分开。第 b 批第 c 条链对应一个 `chain_slot{generation,pending}`，每条 WR 另记所属链和已完成代际。只有该槽的 pending 归零才可重用，其他链可以提前推进。提交被部分接受、错误状态、错误 Jetty、重复、迟到、未来代际、停滞超时或多余 CR 一律判失败，失败进程不得发布数据或在原连接上重试。实验程序退出并隔离工作区。DS 沿用生产路径的待完成引用与异常回收。

| 字段 | 测量与解读 |
|---|---|
| `SPARSE_STREAM.crossings / (J × (steps−1))` | 各 SQ 重新开始一轮时，上一轮仍有未回收 WR 的比例。它证明软件层跨轮存在未收割项。不能证明设备此时仍在传输 |
| `slot_stalls`、`lane_turns` | 准备覆写在途槽而转去 poll 的次数，以及各队列实际轮询次数。增加 burst 可分辨槽不足 |
| `lanes[].pending_sum / polls`、`drains`、`full_polls` | 开启 trace 后按 poll 采样的在途均值、还有数据待发却排空的次数、单次取满批量的次数。均值按 poll 加权。若设备已完成而软件晚收割，这个值仍然高 |
| `peak`、`lane_overlap_fraction` | 每路各自峰值的和、各路首末服务区间的交集占比。前者是同时在途的上界，后者包含被抢占和同核轮转等待 |
| `global_lane_fraction`、`global_issuer_fraction` | 以同一签发机 CLOCK_MONOTONIC 为准，所有进程全部 SQ 服务区间或全部签发线程区间的交集除以整段。线程内轮转也能有高交集，不能当作物理口利用率 |
| `series_GBps`、`series_million_wrs_per_second` | 所有流总有效字节或已完成 WR 数除以最早开始至最晚结束。多源 WRITE 另报有效行数，间隙合并另报传输字节 |

### 哪些 UMDK 开销可以单独去掉

B089 的 `urma_dp_api.c` 通过 `jetty->urma_ctx->ops` 和 `jfc->urma_ctx->ops` 查回调，做参数检查并包围统计宏。`HS_BUILD_PROVIDER=1` 构建的独立程序支持 `--dispatch provider`。它仅在裸 UDMA、固定计划、已核实设备与每路上下文一致时缓存两个强类型回调。沿用公开 API 建连、注册、授权、导入、建队和销毁。禁用于 bond 和 provider profiling。`ops` 在头文件中标作 Private。现场若库、头、函数声明或装载结果无法对应，仅跑默认 API。此选项不进入 DS。

| 试验 | 减少的工作 | 仍保留的工作 |
|---|---|---|
| 固定链与连续轮转 | 计划分配、填固定字段、跨窗清空和屏障 | 代际、逐 WR 完成、保护区和最终验证 |
| 同一可执行文件 `api/provider` | 最外层分发、外层统计和检查 | provider 的锁、WQE、wrid、屏障、SQ DB、CQ owner 和错误路径 |
| 独占队列 `--lock-free` | 请求关闭驱动支持的队列锁，须检查实际标志 | 单一所有者、正确性检查和设备屏障 |
| 批量 poll 与链提交 | 减少函数进入及部分索引更新 | 每 WR 请求完成。应用 post 不等于物理门铃，BALANCE 可能拆链 |

`urma_read` 的扁平接口在配套源码中是 SIMPLEX JFS 上的一项 WR。`perftest_parameters.c:1221` 限制 SIMPLEX，`perftest_run_test.c:235` 是 READ 延迟用例，`urma_dp_api.c:162` 仍组装 WR 再调 provider。不能据此主张 RM 双工批量接口能一次传入预编码 WQE。直接写私有 SQ 和 MMIO 还需要管理 owner 位、回绕、WQEBB 配额、wrid、错误恢复及设备屏障。本轮不在 DS 或探针复制这部分协议。

## 把工作集和页表成本分开

`--source-slots` 为 2 的幂。`--source-stride` 只改变 B 上合成行的间距。`--source-seed 0` 保留 BW5 的仿射排列，非零时 `permute_slot` 对 2 的幂空间做异或移位和奇数乘法置换，按批切分，不重复抽同批行。它是确定性离散访问，不代表模型热度。`--replay` 固定这些地址。`sorted/input` 保留真实索引生成逻辑，禁止改槽数、种子或步长。固定合成计划只按槽号生成选中行和期望值，避免为了检查几 MiB 载荷再遍历一份完整源池。

- 每个进程一块预注册内存。构建脚本生成独立的 `sparse_resources.c`，默认约为 `2 × max(pool, 显式页型的最小分配)`，不乘 Jetty 数。`--source-reg-mib` 仅改变 B 的注册长度，要求显式槽数、固定地址，最多 16384 MiB。A 端提交 READ 时检查真实导入段长度。预留预算要乘并发进程数，另计锁页、队列、CPU 期望数据和页表。
- `--memory` 在计时前从本进程 smaps 核对实际 VMA。分别报告两侧 `buffer_bytes`、`region_bytes`、`kernel_kib`、`mmu_kib`、`hugetlb`、`vma_anon_huge_kib`。`plan_pages` 按实际起点和 KernelPageSize 统计首个正式计划访问的不同宿主页，含跨页和允许间隙。切换位置的后续窗可能不同。AnonHugePages 是整个 VMA 的汇总。禁止输出原始地址。
- `--source-huge-mib` 与 `--dest-huge-mib` 独立。2 和 1024 对应原生 2MB/1GB，512 用 ANY 并强制实查 hugetlb 和 512 MiB。2 MiB 和 1 GiB 也验证真实映射。只用已有空闲页，不修改全机页池。64 KiB 内核不能假定支持任一指定大页。
- `span-10g` 源表是 262144 槽 × 40960 B，跨度 10 GiB。一次 8192 行只传 4,784,128 B。4 批固定回放通常只触及部分行和页。它用于研究页覆盖，既不代表每轮读 10 GiB，也不等同于 10 GiB KV 的完整对象生命周期。

内核对照取自工作区 `kernel@b348f069274e`。`drivers/ub/urma/hw/udma/udma_segment.c` 根据 `sva_sep_mode_en` 决定映射路径。分离模式经 `udma_pin_pages_and_ioummu_map`、`udma_ioummu_map`、`core_matt.c` 的 `iommu_map_sgtable` 建映射。`drivers/iommu/iommu.c` 还受域页型、长度和对齐限制。主机 smaps、CPU dTLB 和 SPE 均不能单独证明 UDMA TLB miss。精确归因需核实现场映射模式和设备 UMMU 计数。若不能读取，报告固定负载下的页型敏感性，并用 65536/65600 跨度对照排查缓存组或通道冲突。详见[已有内核和页型记录](kvaf-jetty.md)。

## 两版 DataSystem 如何复用主机描述符

`UrmaReadRanges → Execute → UrmaManager::PostNativeReads → ReadWork::Prepare → ReadDescriptors::Bind`。`DS_NATIVE_READ_WR_TEMPLATE=1` 仅在每片固定一条 READ、单目的或 C4 双目的时启用跨链复用。每线程最多缓存一个空闲描述符对象。重入临时取另一份，不能覆盖仍在提交的 WR。固定字段含 opcode、完成位、SGE 个数、数组内部指针和 next。每次按当前 Piece 重新取得导入段并检查范围，刷新源、目的、长度、目标 Jetty 和请求标识。改变链长、平面或顺序策略会重建。缓存不持有租约或注册区的所有权。可变 SGE 合并走通用路径。

B089 保留既有发送额度和 `ds_urma_post_jetty_send_wr`。主线保留 `WrToken` 和发送队列池。按 provider 实收前缀计数，遇到失败或部分提交不缓存已交给 provider 的描述符。完成路由、对象保活及 GPU 可见性条件不变。`template_posts` 与 `template_reuses` 从 NativeReadStats 进入 RPC 统计及客户端计数，开关默认关闭，现场须核对签发者实际计数。

### 本地验证与现场判据

两版都把固定布局的链初始化与可变散聚分开。关闭跨链缓存时，栈上一次性生成固定布局，不再通用分组。完整成功用构造时累加的字节和固定步长计数。部分成功仍只遍历已接受的前缀。开启缓存后复用线程内的固定字段。

在开发机单个 x86 核上，`bw7_wr_bench.py` 提取新旧 `ReadWork::Prepare`，使用 B089 公开类型、模拟的段查询与空 post。每个版本每组 15 轮，每轮 16384 条链，轮换执行次序。下表为每条 32 WR 链的中位 ns，包含刷新目标、请求标识和计数。不是 ARM、URMA 或端到端测量。

| 版本与目的布局 | BW6 基线 | BW7 关跨链复用 | BW7 开跨链复用 | 开相对关节省 |
|---|---:|---:|---:|---:|
| B089 单目的 | 321.95 | 238.69 | 128.47 | 46.2% |
| B089 C4 双目的 | 319.30 | 275.71 | 145.90 | 47.1% |
| 主线单目的 | 320.95 | 239.39 | 128.27 | 46.4% |
| 主线 C4 双目的 | 311.93 | 269.61 | 144.30 | 46.5% |

B089 每线程空闲缓存 5656 B。即使按单目的关到开的差值估算，每 WR 也只省约 3.44 ns。这个实验说明固定描述符工作可以减少，不能用该百分比推算链路增益。下例可在有父提交历史及完整配套头的开发机执行。

```bash
python3 -B "$PD/bw7_wr_bench.py" --ds "$DS_B089" --include "$URMA_INCLUDE_ROOT"
```

| 检查 | 结果和范围 |
|---|---|
| 两版 DS | B089 70、主线 66 项计划测试，分别用普通类型、配套头和 ASan/UBSan 验证。会话各 38 项。各 5 个相关翻译单元通过 ARM64 语法检查 |
| 传输与分析 | 每个 SDK 环境 113 项 Python 测试。C 对照覆盖轮转、跨代、重复、异常状态、保护区、部分 post、停滞与配对故障。28 组 CPU 合成记录核对字段，不接纳 mock 为硬件结果 |
| 构建与接口 | 默认和可选 provider 构建均完成 ARM64 交叉链接。QEMU 14 组双端实参通过解析并到达无设备的 URMA 初始化失败点，未创建真实队列。256 组索引轨迹共 1,081,344 个位置与 SDK 对齐 |
| 未验证 | 现场 B131 provider ABI、最大成功深度、物理 port 交集、设备 TLB、真实链路带宽与模型时延。需要现场回归 |

现场判断顺序为供给连续性、每 WR CPU、逐口流量、工作集、通知成本、DS 附加时间。先对未插桩基线做 A/A，随后做相同轨道的交错 A/B。持续发流快于逐窗只证明去掉空档的价值。若回到变化 top-k 和真实逐层 ready 后收益消失，保留工具，撤回生产策略。
