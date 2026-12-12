# RH2D 能否用多条 UDMA 链路写入 GPU

后续开发已在新分支实现多连接分片和完成汇合。本文保留设备实测和 DataSystem 原有机制的分析。[后端设计、代码与验证](hisparse-rh2d-multirail.md) · [双机对照命令](compat/rh2d-multirail-field.md)

可以把一次稀疏读取拆成多个独立写，在设备传输后端并发提交，并向框架交付一次完成。现场已验证两条跨机链路可承载主存流量，单条链路可向指定 GPU 分配写入数据。当前缺少两条链路同时写入同一框架 GPU 分配的结果。B089 的 bonding GPU 目标在导入阶段失败。启用多连接的条件应落实到具体分配、实际可达的端口和池节点 B → 计算节点 A 的写入实测。[既有 RH2D 接口及分支](hisparse-rh2d.md)

## 同方向的带宽

表中 GB/s 为十进制。原始依据为现场 URMA 使用指南 §7.6，以及 RH2D 归档的 `p2r5c_result.md`、`p2r11_result.md`。

| 现场对照 | 单物理设备 | bonding 设备 | 可以得出的结论 |
|---|---:|---:|---|
| DRAM ↔ DRAM，1 MiB READ，单流 | 48.7 | 49.7 | 此配置下两者接近 |
| DRAM ↔ DRAM，1 MiB READ，双流 | 49.0 | 67.9 | 报告中两流各约 33.9 GB/s。相对同设备双流约增 38%，仍需共同计时窗口和成员口计数复核 |
| DRAM → DRAM，1 MiB WRITE，单流 | 11.42 | 11.35 | 与下一行的 GPU 写方向可比。16 KiB WRITE 则分别为 7.31 和 6.09 GB/s |
| B 的 DRAM → A 的 GPU，WRITE | 1 MiB 为 11.42，256 KiB 至 16 MiB 为 11.0–11.6 | GPU 目标导入失败 | 当前已验证的 onload 方向。缺少双物理设备并发 WRITE 的结果 |

单流写主存和写显存在 1 MiB 时几乎一样。因此仅凭这组结果，无法把 11.4 GB/s 归因为 PCIe、URMA 单口或写引擎。反向 GPU→DRAM READ 约 14.48 GB/s，数据方向也不同。源端普通注册 DRAM 已验证，DataSystem 实际源页的设备注册仍需核对。[单设备现场结论](hisparse-rh2d.md#现场证据能支持哪些决定)

Gen4 ×8、Gen4 ×16、Gen5 ×16 的单向编码后上限约为 **15.75、31.5、63.0 GB/s**，还要扣除协议开销。端到端带宽受独立链路的同向写入总能力、共享的源读带宽与写引擎、PCIe 上游路径和 GPU 接收能力共同限制。若两条链路单独实测都只能写 11.4 GB/s，即使理想叠加也只有约 22.8 GB/s。这是容量估算示例，升级后的同向单口和双口都应重测。[PCI-SIG 各代链路速率表，第 4 页](https://pcisig.com/sites/default/files/files/PCIe_Specification_Webinar_Rev%206_FINAL.pdf#page=4)

## DataSystem 和 UMDK 已经做了什么

| 层次及版本 | 源码行为 | RH2D 可借鉴之处 |
|---|---|---|
| DataSystem 客户端 UB PUT，两版均有 | 大对象走 `PipelineDataTransferHelper` 时，按 1 MiB 复制到有限的已注册主机槽，异步向同一逻辑目标写入，`WaitAny` 完成后回收槽位。 | 复用在途上限和完成补位思路。直接读应持有池端原始页。[现场版流水线](https://github.com/bitianyuan123/yuanrong-datasystem/blob/182d96d7449653f167d1ae42ad50c93f6728d85f/src/datasystem/client/object_cache/client_worker_api/client_worker_base_api.cpp#L213) |
| DataSystem 连续 WRITE，B089 兼容版 `182d96d74` | 按设备的 `max_write_size` 分块。一次逻辑写先取得一对 jetty，后续块复用它们，每块有独立的完成标识。Gather 可把多个源段聚到一个连续目标。 | 复用源和目的偏移推进及完成跟踪。在一个 WR（工作请求）中增加 SGE（内存段）不会给它增加成员端口。[连续写](https://github.com/bitianyuan123/yuanrong-datasystem/blob/182d96d7449653f167d1ae42ad50c93f6728d85f/src/datasystem/common/rdma/urma_manager.cpp#L1280) · [Gather](https://github.com/bitianyuan123/yuanrong-datasystem/blob/182d96d7449653f167d1ae42ad50c93f6728d85f/src/datasystem/common/rdma/urma_manager.cpp#L1504) |
| DataSystem 连续 WRITE，较新版 `49ea8597d` | **严格大于 4 MiB** 时主动分为至少两个 WR，同时满足设备单次写入上限。一次逻辑写使用一条发送 lane，默认每个 peer 可同时占用 8 条。候选设备按顺序初始化，首个成功即退出。NUMA 源芯片可以按逻辑写或按 post 选择。 | 可借鉴大写均分、有限并发和部分提交处理。候选设备数、lane 数和 `src_chip_id` 都不能单独说明实际使用了几个物理口。[拆包和 lane](https://github.com/bitianyuan123/yuanrong-datasystem/blob/49ea8597d04a1ced014aac27eb2e8afd2b5ef8c0/src/datasystem/common/rdma/urma_manager.cpp#L2617) · [候选设备](https://github.com/bitianyuan123/yuanrong-datasystem/blob/49ea8597d04a1ced014aac27eb2e8afd2b5ef8c0/src/datasystem/common/rdma/urma_manager.cpp#L377) · [队列和 NUMA 配置](https://github.com/bitianyuan123/yuanrong-datasystem/blob/49ea8597d04a1ced014aac27eb2e8afd2b5ef8c0/src/datasystem/common/flags/common_flag_define.cpp#L85) |

**选物理成员的是下一层。** 现场版 DataSystem 会尝试为 bonding 上下文设置端口级 BALANCE，该调用失败时记录日志。精确 B089 包的 `bondp_datapath.c` 在多成员发送分支逐 WR 调用 `schedule_send`，BALANCE 在符合条件的成员中按在途队列项数选路，同负载时可随机选择。每个 WR 在这层只交给一对成员。同一逻辑队列的多笔并行 WR 也可能选中不同成员。结果取决于实际模式，现场单流的表现不能推出所有连接按固定哈希选口。[DataSystem 请求 BALANCE](https://github.com/bitianyuan123/yuanrong-datasystem/blob/182d96d7449653f167d1ae42ad50c93f6728d85f/src/datasystem/common/rdma/urma_resource.cpp#L572) · [B089 包与源码复现](compat/urma-b089.md) · [B089 调度补丁](https://gitcode.com/src-openeuler/umdk/blob/a3326ec4de8fba5abf6a1aff5e03161e5564c54a/0166-umdk-urma-bonding-balance-mode-support-fallback-to-non-af.patch)

部署版本会改变分片生效的粒度。工作区较新的 UMDK `cc31636d` 在批量提交路径可为整条 WR 链选一对成员。相同的两块写，作为一条链提交或作为两批并发提交，线路分布可能不同。现场应记录实际加载的 provider、模式、每批 WR 数和同时在途批数。[较新 UMDK 批量发送源码](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urma/lib/urma/bond/bondp_datapath.c#L936)

开发机直接编译了 B089 的 `schedule_send()`。固定发送队列和目标，只把两个成员的在途数从 `[9,1]` 换成 `[1,9]`，选中的成员随之切换。禁用一个成员后只选剩余成员，全部禁用时返回失败。四项检查均通过。下面的轻量测试只使用合成队列状态。`B089_SRC` 指向按上述打包版本应用补丁之后的源码根目录，`TEST_CPU` 指定一个本机可用核。[测试程序](../onload_tests/b089_balance.c)

```bash
(
  set -e
  urma="$B089_SRC/src/urma"
  bond="$urma/lib/urma/bond"
  core="$urma/lib/urma/core"
  probe=$(mktemp)
  trap 'rm -f "$probe"' EXIT
  taskset -c "$TEST_CPU" cc -std=gnu11 -O0 -pthread \
    -I"$bond" -I"$bond/include" -I"$bond/utils" -I"$core" -I"$core/include" \
    -I"$urma/common/include" onload_tests/b089_balance.c "$bond/bondp_datapath_schedule.c" -o "$probe"
  taskset -c "$TEST_CPU" "$probe"
)
```

## 多连接如何接入一次 sparse gather

1. **设备后端选路。** 若 bonding 能导入实际源和 GPU 目标，后端可在一个逻辑设备上提交多个独立批次，由其选择成员。如果使用两个独立 UDMA 设备，需要在两端为每个设备分别确认连接、可达拓扑、该不可变源版本与 GPU 分配的授权及范围。两条路径都应先单独通过同方向 WRITE、数据校验和消费流可见性测试，再尝试同时启用。当前 SDK 提供源租约，注册和提交仍依赖设备后端。
2. **按有效字节选择粒度。** 对短小的缺行请求，整次 gather 交给一条可用路径，在已有并发请求间按可用队列与在途字节分配。大而连续的有效区间可按设备与对齐约束切块，非连续的区间按现有 span 分组，保留重复源、目的空洞和尾块。每个目的字节只交付一次。用端到端 p99 选择阈值，DataSystem 的 4 MiB 适用于它的连续对象写。本仓示例 `width=144, topk=8, pages_per_step=4` 在 float32 下每页每个 K/V 平面只取 **1,152 B**，应优先试跨请求均衡。
3. **并发提交，最后一次交付。** 一个 `submit_gather` 持有源租约、同一 GPU 子视图和消费流。后端用有界的在途窗口向选中的队列提交互不相交的子写。分别核对各路预期区间、完成状态和字节数，所有已受理写排空且对指定 CUDA 流可见后，`wait_visible()` 才能返回总有效字节。第二条路径提交失败时，第一条可能仍在写。状态不明须保留资源并隔离，整次重放会与迟到写竞争。[共享完成契约](hisparse-rh2d.md#组件与一次缺行读取) · [DataSystem 处理部分提交](https://github.com/bitianyuan123/yuanrong-datasystem/blob/49ea8597d04a1ced014aac27eb2e8afd2b5ef8c0/src/datasystem/common/rdma/urma_manager.cpp#L3439) · [CUDA 可见性](https://docs.nvidia.com/cuda/gpudirect-rdma/index.html#synchronization-and-memory-ordering)
4. **按真实并发评估框架收益。** vLLM 和 SGLang 现有适配在一层内按对象调用同步 gather。单个大 gather 可以在后端使用多连接。单请求遍历多个小页时，前一页返回后才会提交下一页。若实测瓶颈在串行碎页，可再设计跨对象的批量提交与统一完成，保留各对象的租约和故障范围。[vLLM 按页读取](https://github.com/bitianyuan123/vllm/blob/8354ee9f7e53865c8241611d6d9cb2aab6b99035/vllm/v1/hisparse/external_source.py#L276) · [SGLang 按页读取](https://github.com/bitianyuan123/sglang/blob/39e0226874aef97a9bfa939959d1481abe3c040e/python/sglang/srt/managers/hisparse_datasystem.py#L662)

实现时由 provider 同时校验两条路径的最大写入长度、可用队列深度与最小写入粒度。若某些相邻短行落入同一个不可独立并写的设备粒度，把它们分给同一路径，保留原有 padding。ARM64 上可按物理队列分开维护在途计数，按批回收完成，避免每行唤醒线程或争用同一条 cache line。现场用有效带宽和 p99 评估忙轮询、批量收割或事件通知的取舍。

## 怎样判定扩宽 PCIe 后的收益

每档 PCIe 配置记录实际协商速率、宽度、GPU 工作态和两个 UDMA 设备到 GPU 的拓扑。使用同一源数据、方向、消息尺寸、并发起点和足够长的测量窗口。先保持总在途字节和总队列深度相同做对照，再单独扫描队列深度。B 侧采每个物理口 TX，A 侧采对应物理口 RX。发送和接收各自统计，排除 bond 汇总口和成员口重复计数，另采空载背景流量。

| 实验 | 对照与判据 |
|---|---|
| 主存 WRITE | 两个可达设备各自单跑，再跑同一设备双连接、两个独立设备并发、bonding 并发流。分别测试 4 KiB、64 KiB、1 MiB 和大于 4 MiB。若双设备主存写也不扩展，优先定位共同的发送或接收资源。 |
| 直接写 GPU | 在同一已授权分配上重做上述矩阵。先分别验证每条路径，再同时写不重叠区间，核对目标与哨兵、乱序完成、单路迟到或掉线。把用例、路径和字节关联起来，同时验证计算节点零载荷物化、GPU 消费流读到正确值。记录每条路径单独注册或导入失败的位置。 |
| 稀疏 attention | 用新 run 对比 staged、单设备 RH2D、双设备 RH2D。分别测大连续页、短行离散页、全热和多请求竞争。报告有效 KV 字节、每口字节、各路在途数和完成时刻、共同墙钟吞吐、p50/p99、attention 正确性。两口都有流量只能证明窗口内有活动，还需结合在途时间重叠和端点记录判断并行。 |

聚合吞吐按“共同窗口内成功交付的有效字节 ÷ 墙钟时间”计算。端口字节可能包括重试、协议和其他业务，不能直接当作模型有效字节。若双口主存 WRITE 有增益、GPU WRITE 没有，下一步核对共享 PCIe 路径和 GPU 接收限制。若连续 GPU WRITE 提升而 attention p99 持平，优先定位碎页串行、每次提交成本和最慢路径的完成时刻。

在准备好已授权设备后端和新 run 后，于 A 使用两个同侧、同向且单位相同的成员口计数文件。先在实际 provider 上配置并确认两条路径，再用 `--concurrency` 控制测试并发。`--require-rh2d` 检查每次读取都走直通，实际使用的端口数由设备记录核对。[双机任务的配置与基线](compat/field-agent-prompt.md)

```bash
python -m onload_tests.two_host --backend datasystem --device cuda --phase bench \
  --config "$A_CONFIG" --run-id "$RUN_ID" --owner-id "$B_WORKER_ID" \
  --consumer-id "$A_WORKER_ID" --source pool --require-rh2d --pattern first-read \
  --rows 64 --width 144 --topk 8 --pages-per-step 4 --bench-workload attention \
  --warmup 4 --iterations 32 --concurrency 2 \
  --traffic-counter "$PORT_1_RX" --traffic-counter "$PORT_2_RX" \
  --counter-unit-bytes "$COUNTER_UNIT_BYTES" --min-traffic-bytes 1
```

`bench.port_counters` 给出各口起止值、单位和增量，`--min-traffic-bytes` 对每个口独立检查。示例的 1 字节只用于发现完全无流量的口。`measured_wall_ns` 包住预热后的两次快照、工作负载和正确性核对。多文件顺序采样。`wall_useful_MiB_per_s` 按这一墙钟区间计算有效载荷，`useful_MiB_per_s` 扣除了核对时间。共同窗口内的链路活跃或实际吞吐需要结合每条路径的设备记录解释。GPU 正确性读回也会引入反向 PCIe 流量。

本次开发机在 B089 和较新版 SDK 上各通过 49 项单核 CPU 回归，含 5 项端口计量用例。用合成计数器验证了逐口门槛、预热排除、重复文件、计数器复位与替换，以及有效字节和墙钟吞吐的关系。真实双路 GPU WRITE 带宽和 attention p99 留待上述现场矩阵测量。[计量回归](../onload_tests/test_port_counters.py)
