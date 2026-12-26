# 从 KVAF 的单批并行到 DataSystem 的多队列与大页实验

## 1　一个 BatchGet 如何使用多个发送队列

KVAF 的 Direct BatchGet 由 NPU 发起 READ，载荷从远端 CPU DDR 进入本卡 HBM。DataSystem 的 staged 路径由 CPU 发起 READ，载荷先进入本地 DRAM，随后才由 GPU 取走。前者可参考的部分是多路径初始化、单批工作分配、有界在途窗口和完成确认。两者的提交开销、目的内存、计时起点均不同。

以下源码基于 `kvaf_boostkit` 的 `main1@7209193`。性能数字来自该仓库合并提交的测试记录。原记录标为远端 A+K，未注明具体 950PR 型号。`docs/aiv_gather_scatter_performance.md:100–102` 提及 950DT 的周期换算，不能据此确定整组测试的 SKU。

| 阶段 | 源码与数据流 | 对应到单 Worker 的一个 batch |
|---|---|---|
| 建链 | `runtime/peer/peer_link.cc:671–750` 选择远端 CPU FE，即提供 URMA 访问的前端设备。默认最多选两个候选，受有效设备和 worker 数限制。`runtime/src/npu_runtime.cc:265–317` 用 `cores × jettys` 确定 Direct 的 worker 数 | 握手时核对可达设备、EID、段及实例代际。不能在访问每一行时注册或协商 |
| 分配队列 | `access_operator/algorithms/get/direct/urma_aiv/host/batch_get_host.cpp:513–580` 按路径载入远端 DDR 注册信息，创建 context、绑定、CQ 和 Jetty。`access_operator/include/direct_hccp/direct_hccp_remote_transport.h:106–110` 对多 FE 使用 `entity_index % remote_fes` | 单端多 Jetty 与多个物理设备分别配置。一个 FE 上的多队列仍可能共享物理链路 |
| 分配工作 | 同目录下 `kernel/execute_batch_get_aiv.asc:604–648,681–705` 读取有效前缀 `miss_count=M`，核 c 处理 `[floor(M×c/C), floor(M×(c+1)/C))`。各核持有独立队列状态 | 保持一次 SDK 调用，在原生计划形成后分配链。Tensor 行数只表示需求量，合并后的 WR 数与字节更直接反映传输工作量 |
| 限制在途量 | `include/batch_get_schedule.h:16–68,77–109` 将预算按核分摊。每核最多两个在途组，各 Jetty 单独检查未退休量、SQ 和 CQ 容量。每次 doorbell 至多 128 个 WQE，跨组轮转 Jetty | 先按整个调用控制在途预算，再受单 SQ 和共用 JFC 额度限制。避免将队列数与总在途深度同时成倍扩大 |
| 流水与完成 | `kernel/execute_batch_get_aiv.asc:326–333,444–512,714–815` 双缓冲准备 WQE，写 SQ 后敲门铃，组内每条参与 Jetty 的尾 WQE 申请完成并设置 `place_order=2`。必须收齐该组所有参与 Jetty 的完成。出错时未排空队列禁止复用 | 可并行挂起不同队列上的链，在全部必要完成确认后发布目标窗口。特定设备的 WQE 编码、128 条 doorbell 上限和尾 CQE 语义不可直接移植 |

例如 `M=8192, C=4, J=1, W=2048` 时，四核各处理 2048 行，各有 512 个在途名额，按两个 256 行组滚动推进。依据当前调度代码，满组需两次 128 WQE 提交。无额外切分时全批共 64 次 doorbell、32 个组尾 CQE。该值是代码推算。对于 `M=256`，每核仅有 64 行，若仍按 128 行一块，同核再增加 Jetty 也无法让该块同时走多条队列。这解释了为什么需要按实际工作量控制活跃队列数。

## 2　实测能支持哪些结论

下表来自 `git -C kvaf_boostkit show -s --format=%B e71eb4d` 的远端 A+K、Graph、Direct BatchGet。请求长度 32,768，缺行 8,192，块含 128 token，总在途预算 2,048。带宽按总有效字节除以对应耗时，单位为十进制 GB/s。P99 为图模式端到端时延，单位 µs。

| 行宽 B | 核 × Jetty/核 | 远端 FE | 端到端平均 GB/s | kernel 平均 GB/s | 端到端 p99 µs |
|---:|---:|---:|---:|---:|---:|
| 656 | 4 × 1 | 1 | 30.29 | 34.24 | 182.81 |
| 656 | 4 × 1 | 2 | 40.93 | 48.75 | 141.46 |
| 656 | 4 × 1 | 3 | 40.94 | 48.65 | 135.19 |
| 656 | 2 × 2 | 2 | 38.46 | 45.10 | 145.68 |
| 1968 | 4 × 1 | 1 | 58.45 | 63.14 | 286.38 |
| 1968 | 4 × 1 | 2 | 61.04 | 66.81 | 286.42 |
| 1968 | 4 × 1 | 3 | 62.56 | 67.97 | 272.82 |

固定四个 Jetty 及四核，656 B 时第二个 FE 的平均带宽增益为 35.1%，第三个 FE 收益很小。1968 B 时第二个 FE 的平均带宽只提高 4.4%，p99 基本持平。两个 FE、同样四 Jetty 下，四核各一条队列优于两核各两条队列，说明发起端并行度也值得单独观察。以上没有把提交核数和队列数混成一个变量。

另外两组记录可交叉检验。

- `b88c2b4` 中固定 656 B、4 核 × 1 Jetty，AIV Direct 的缺行数 2048、4096、8192 分别得到 23.14、28.15、40.11 GB/s。运行规模本身就能改变吞吐。
- `3db2d97` 中 8192 × 656 B，AIV 多源 WRITE 后 Scatter 平均 41.16 GB/s，CPU 先 Gather 再流水 WRITE 和 Scatter 为 47.42 GB/s，AIV Gather Read 为 33.41 GB/s。不同方案动用了不同核数。多一次 CPU 连续化有时可以换取更少的 WR 或更好的流水，是否值得要同时报告两端 CPU、实际字节、内存占用和整批 p99。

8192 × 656 B 的有效载荷是 4 × 64 × 584 B 的 35.95 倍。Graph 端到端以 stream 上两次 NPU Event 为边界，详见 `docs/batch_get_performance.md:87–96`。DataSystem 的 SDK wall 含调用、租约及返回处理，不含后续 CUDA Gather。不能将两个数字直接相除作为可获得的提速倍数。

## 3　为什么还需显式多设备对照

现场档案 `RH2D-final-delivery-v2-20261217/10_urma/00_usage_perf_summary.md` 第 242–267、383–391、412–429 行给出了不同的实测窗口。

| 实验 | 结果与解释 |
|---|---|
| 同进程 bonding，perftest 增加 Jetty | `-J 4` 约 46.7 GB/s，`-J 16` 约 30.1 GB/s。该窗口未证明多链路聚合 |
| 独立双流，1 MiB READ | 同一裸口约 49.0 GB/s，bonding 约 67.9 GB/s。另一个窗口的 bonding 只有 27.8 GB/s |
| 双物理设备独立进程对，2 MiB READ | 历史报告标为 92.2 GB/s。比较前核对 perftest 表头的 MB/s 或 MiB/s |

因此先做同一进程、同一会话、同一 batch、一名调用者的配对。固定 CHAIN 与全局在途预算，分别在裸口、bonding 和显式双设备上比较 1/2/4/8 条 Jetty，再独立改变预算。每组核对成功提交的不同 SQ 数、每个 SQ 的 WR/字节、共享 JFC 峰值和两端物理口差值。某一 SQ 变少、某一物理口仍无流量时，不能据 Jetty 数判定带宽已叠加。额外进程只用于检查多流上限。

## 4　1 GiB HugeTLB 的适用范围

### 4.1 已有证据

上述档案第 317–345 行 R22 使用 2 MiB 消息、深度 64、单 SGE、2000 次迭代。下表保留原始 MB/s 标签。

| 远端注册段 | 发起端注册段 | WRITE | READ |
|---|---|---:|---:|
| 4 KiB | 4 KiB | 31,971 | 16,633 |
| 4 KiB | 2 MiB | 32,842 | 16,825 |
| 2 MiB | 4 KiB | 50,006 | 49,460 |
| 2 MiB | 2 MiB | 50,279 | 49,357 |

远端段改为 2 MiB 后，发起端仍用 4 KiB，READ 提升约 2.97 倍。这里只比较了 4 KiB 和 2 MiB。远端 target 是被访问的注册段，READ 时为 B 上的源，B 发起 WRITE 时则为 A 上的接收区。现场还记录了大页服务端退出时的崩溃，验收应覆盖注销、关闭、重建和资源归还。该组数据既没有证明 1 GiB 会比 2 MiB 快，也不能定量归因到设备 TLB。

### 4.2 源码边界

- KVAF `runtime/memory/cpu_ddr_allocation.cc:84–140` 显式指定页大小，溢出检查后按物理页取整映射，在 NUMA 策略生效时预触页，退出按真实映射长度解除。`runtime/memory/execution_cpu_backend.cc:128–162` 和 `runtime/memory/cpu_ddr_registration.h:29–38` 保留逻辑长度，注册和授权不会自动扩大到整页尾部。THP 使用 `MADV_HUGEPAGE`，不保证最终页型。
- DataSystem 改造前 B089 `9acaef6a3`、主线 `73a71aed1` 的 `src/datasystem/common/shared_memory/mmap/mem_mmap.cpp:69–107` 通过 `MFD_HUGETLB` 创建共享映射，未显式选定 1 GiB。两版 `common/shared_memory/arena.cpp:379–409 / 449–509` 的对齐常量为 2 MiB。代理接收区落在 A Worker arena，Client 直读的接收池则在 `common/rdma/urma_manager.cpp:415–453 / 680–750` 单独创建匿名映射。Worker 的大页开关不能代表直读接收池已使用大页。`native_read_pool_mb` 是物理固定额度，不能据此推断 arena 的页型或实际容量。
- 本地内核 `b348f069274e` 中 `drivers/ub/urma/hw/udma/udma_segment.c:570–590` 根据 `sva_sep_mode_en` 选择用户态注册流程。分离模式经 `udma_common.c:242–252`、`drivers/iommu/hisilicon/ummu-core/core_matt.c:65–96,120–146` 调用 `iommu_map_sgtable`。`drivers/iommu/iommu.c:2448–2488,2540` 按域支持的页大小、映射长度和虚实地址共同对齐选择映射粒度。`drivers/iommu/hisilicon/ummu_main.c:290–304` 中 4 KiB granule 的能力位含 1 GiB，16 KiB 和 64 KiB 的能力组合不同。必须核实现场内核、硬件及实际注册模式。CPU 进程的 HugeTLB 只证明 backing 类型。
- UMDK `cc31636d` 的 `src/urma/tools/urma_perftest/perftest_parameters.c:1049–1057` 支持 `--hugepage_size 2MB` 或 `1GB`，`src/urma/common/ub_util.c:127–155` 显式选择对应的 MAP_HUGE 标志，失败返回空。按 `perftest_resources.c:884–930` 和 `perftest_resources.h:21`，当消息小于 1 GiB，选择 1 GiB 页时，该工具每端缓冲预算至少为 **2 GiB × Jetty 数**，单端 8 Jetty 即 16 GiB。先核实安装版和页池容量。

### 4.3 现场归因方法

1. 先单 Jetty 复现 4 KiB 与 2 MiB 对照，再试 1 GiB。保持对象、逻辑授权、设备、NUMA、实际工作集和提交节奏不变。用已有合规的独立 HugeTLB 页池，准备不足时标记未测。分别测远端段和发起端段，不能同时改两端后只报告一个收益。
2. 在 A 和 B 核对每个实际 VMA 的 `KernelPageSize`、`MMUPageSize`、`Private_Hugetlb`、`Shared_Hugetlb`、`AnonHugePages`、`VmFlags`、映射长度及 NUMA 页池变化。保留脱敏汇总，禁止导出原始地址。CPU dTLB 和 SPE 反映 CPU 访问。设备侧优先查 UMMU PMU。
3. 将 584 B 单行离散、连续小组和 2 MiB 连续请求分开，分别遍历小工作集及跨 10 GiB 的随机源。多次重复同一小片段不能检验大工作集的 TLB 压力。10 GiB 若无碎片，4 KiB、2 MiB、1 GiB 映射分别覆盖 2,621,440、5,120、10 个页面，不能直接推导硬件 TLB miss 率。
4. 如运行内核导出下列事件，用独立诊断组覆盖长时间稳定发流区间，按机器及 PMU 分别记录。需事先确认 PMU 实例与被测设备拓扑对应。下例只读现有计数器，每次传入一个本机已核实的实例名。

```bash
pmu=${PMU:?set the verified ummu_pmcg_N name}
base=/sys/bus/event_source/devices/$pmu
cpu=$(cat "$base/cpumask")
events=()
for event in tbu_tlb_cache_hit_rate tcu_tptw_cache_hit_rate tbu_ptw_pack_rate tbu_ptw_latency ummu_req_average_latency; do
    if test -r "$base/events/$event"; then events+=(-e "$pmu/$event/"); fi
done
if (( ${#events[@]} )); then
    perf stat -a -C "$cpu" "${events[@]}" -- sleep 10
fi
```

本地内核 `Documentation/admin-guide/perf/ummu-pmu.rst:16–27` 和 `drivers/perf/hisilicon/ummu_pmu.c:115,164–190,492–533,669–711` 规定最多 8 个同时事件，不能按 PID 采样。该版本对命中率等指标用 `cnt0 × 100 / cnt1` 写入当前结果。零分母也返回零。不要对比例做前后差分、跨 PMU 求和，也不要在未核实单位时把延迟原值写成 ns。若无法排除共用设备的背景负载，或 PMU 未导出，结论仅限于页型与性能的关联。
