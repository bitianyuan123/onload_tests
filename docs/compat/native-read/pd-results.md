# NR 现场结果复核与 P/D 版本验收

## 1　现场已测到什么

输入为 `delivery-nr.log` 汇集的 9 个文本条目。版本为 DataSystem B089 `2833f598d`、vLLM `2aa0802ddf`、适配层 `93a38cb`、Lab `73a1a48`。日志中的主线版本未完成 URMA 构建。没有发现真实 P/D 模型测量、SGLang 成对性能结果、完整 per-step 样本或硬件采样原文。以下数值是现场报告摘录和由此计算的比值。

| 回放组 | 路径 | gather_host p50 ms | ready p50 ms | total p50 ms |
|---|---|---:|---:|---:|
| 4 请求 frozen | off | 23.42 | 23.64 | 23.64 |
| 4 请求 frozen | worker | 22.18 | 22.40 | 22.40 |
| 4 请求 frozen | client | 21.63 | 21.86 | 21.86 |
| 4 请求 append | off | 23.59 | 23.83 | 24.04 |
| 4 请求 append | worker | 21.64 | 21.86 | 21.86 |
| 4 请求 append | client | 21.92 | 22.15 | 22.43 |
| 4 请求映射 64 MiB | worker | 10.72 | 10.95 | 10.95 |
| 4 请求 RANGE_CACHE | worker | 17.40 | 17.57 | 17.57 |
| 4 请求链长 32 | worker | 21.79 | 21.99 | 21.99 |
| 1 请求映射 | worker / client | 3.10 / 2.69 | 3.25 / 2.84 | 3.25 / 2.84 |
| 16 请求映射 | worker / client | 40.48 / 37.58 | 41.57 / 38.26 | 41.57 / 38.26 |

`off` 仍使用远端 DS 常规读。`native_read.py` 固定历史 4,096 行、64 行每页、584 B 线性行、512 个热槽，循环使用两组 top-k 样本，append 每 4 步新增一行。真实框架页源和拷贝路径参与执行，计划由回放器准备，不含完整模型及服务排队。不能将这些 ms 数当作 TTFT、TPOT，不能拿来推算真实 vLLM 原生 pinned 或全 HBM 的差距。

### 正确性与失败复核

现场 B089 的严格回放在 4 请求下对齐了 off、worker、client 的输出。关闭受信直读和禁用预注册池分别得到明确拒绝。配置恢复后新探针成功。关闭授权时的超时不能算拒绝通过，现场首次超时来自 Client 未选中真实 UB 设备。设置正确的设备和 EID 后才取得有效证据。

将窗口降至 8 键后，单键探针成功只证明在容量内可以重复读取。证明轮换需要连续跨越容量并检查回收、重新绑定与结果一致性。Worker 重启后重新发起探针成功，也不足以证明在途 READ 可无损跨重启。越界和缺段主要有 SDK 级测试，现场尚缺在途故障、活跃连接失效和旧授权被拒的证据。

### 时延拆解与证据强度

```mermaid
flowchart TB
  M["mirror_ns"] -->|"新增行写回"| P["plan_export_ns"]
  P -->|"source / slot"| A["read_sparse_plan_ns"]
  A -->|"按页并集"| F["read_sparse_fetch_ns"]
  F -->|"lease.ranges"| U["read_sparse_unpack_ns"]
  U -->|"compact spans"| G["read_ds_map_prepare_ns"]
  G -->|"registered descriptors"| H["read_ds_map_submit_ns"]
  H -->|"ticket.wait"| I["read_ds_map_wait_ns"]
  I -->|"release"| E["fence_ns"]
```

`ready_ns = plan_export_ns + gather_host_ns + fence_ns`，`total_ns = mirror_ns + ready_ns`。映射准备中包含必要的首次注册，fetch 中包含 SDK 和原生调用。`post_ns` 和 `wait_ns` 是调用线程的区间，设备执行可与提交重叠，不能再加到 fetch 上。`fence_ns` 很小也不能推断设备一直空闲，`ticket.wait` 已在 gather 内部等待。

- **最大收益来自 A 端映射。** worker frozen 的 gather 中位数 22.18 → 10.72 ms，下降 51.7%。现场列出的 p95 24.01 → 11.51 ms，p99 54.33 → 38.47 ms，p99 降 29.2%。映射后 p99 仍为中位数的 3.59 倍，不能只看均值。原始逐条数据未随本次交付返回，需同配置交替复测。
- **受信 Client 免 RPC 的范围已被探针限定。** 同一键先冷读 1 B，再热读 3 批，每批 value 576 B 加 scale 8 B。总计 1,752 B、6 WR、6 完成、零新增绑定。worker 3 次 RPC，client 0 次。探针源码按 3 个独立批次计数，不能解读成每批 3 次或每键必有一次。`resident_keys=0` 对应会话关闭后的检查。真实全链路包括前缀、写入、冷绑定和释放。
- **收益未与免 RPC 同比例。** 现场混合 frozen 和 append 后报告 gather 中位数 23.47 / 21.85 / 21.74 ms。client 相对 worker 仅降 0.5%，append 还略慢。映射下 1 请求 client 比 worker 低 13.2%，16 请求低 7.2%。缺少完整 4 请求 client 同设置的配对样本，无法据此确定全局赢家。
- **主要等待在 gather 内。** 22.18 / 22.40 约 99.0%，10.72 / 10.95 约 97.9%。两者是中位数之比。精确占比要在同一批样本上用阶段时间总和相除。进程 CPU 时间与墙钟时间比值约 0.83–0.95，不能排除轮询、线程间等待、GPU 同步或 NUMA 干扰。并发从 1 增至 16 时 worker 每请求约 3.10 → 2.53 ms，指向随行数增长的工作，未能区分链接带宽上限与 CPU 批处理开销。
- **负结果需按原口径保留。** 128 MiB 的命中次数与 64 MiB 相同，worker 为 10.73 ms。RANGE_CACHE 和 mapped 的生命周期互斥，组合被拒绝。异步封页的 11.08 ms 来自 append，不能与 frozen 直接推断封页无效。应对比相同追加频率下的 mirror p99、整页边界、队列积压和最终排空。

### 优先排查的长尾

每 4 步追加一次的回放中，大多数步骤没有写回。比较 total 与 ready 两个中位数会遗漏少数昂贵追加。将步骤按无追加、普通追加、CoW 初次追加、跨页封存和排空分组，再和 bind、注册及轮换事件相交。若 frozen 组也有同周期尖峰，优先核对 host 提交、CQ 线程调度和 GPU 完成。若只有追加边界变慢，再比较异步封页、队列背压和尾页可见性。现有数据不足以把 p99 归因于写回。

## 2　本轮实现如何对应瓶颈

| 路径 | 修改及开关 | 应检查的信号 |
|---|---|---|
| 请求查表 | P 冻结已封存来源，分片索引一次性交接，D 本机安装。授权域批读前逐项检查身份 | 建表时长和索引字节单列。热读期间无请求根 Get。首绑定与轮换分开计数 |
| CPU 批量准备 | 相邻目标张量复用字节边界，成功路径避免为每个租约分配 ExitStack 回调，出错仍逐项释放 | `read_sparse_plan_ns / fetch_ns / unpack_ns`，CPU cycles 每缺行 |
| 设备映射 | 保留原 64 MiB 预算，`HISPARSE_DS_MAP_STRIDE_BYTES` 可改变单次注册覆盖范围，默认为 64 KiB 或更大的 OS 页。首次触及注册，之后命中复用 | `read_ds_map_register_ns` 包含在 prepare 内。关注 registrations、hits、evictions、fallback 及 pin 峰值。CUDA 不保证首批免注册 |
| URMA 原池 | B 必须预注册。`DS_NATIVE_READ_REQUIRE_REGISTERED=1` 要求发起方已经注册对应目的段，未注册就拒绝。默认 0 可走原来的首次注册 | 查看首次和稳态注册、fallback、源与目标内存段身份。直读目标仍是主机窗口，后续 GPU 消费 mapped 内存，本轮没有 RH2D 直写 HBM |
| 地址计划 | 保持会话锁保护，复用同键查找，借用只读授权，避免每区间复制实例字符串和 protobuf | `intervals`、冷键数、BIND 和查表 CPU 时间 |
| 链与多路 | `DS_NATIVE_READ_CHAIN=1..32`，`DS_NATIVE_READ_PIPELINE=1..4`。每个分组先提交各 rail 的多条链再统一等待，默认 32 和 1 | `posts/wrs`、`post_ns`、`wait_ns`、实际各端口计数。多条链不保证多口参与 |
| SGE | `DS_NATIVE_READ_DST_SGE=1..6`，默认 1。实测目标 provider 的 READ 只编码首个远端源 SGE，连续同段源可散布到多个目的，跨空洞继续拆 WR | `dst_sges/wrs`、字节与原计划一致。目的原本连续时可能已合并，开大上限不能保证收益 |
| CQE | `DS_NATIVE_READ_GROUP_WAIT=1` 默认开启。每个 WR 保留独立事件与完成检查。32 位完成位和 32 位错误位在一个原子字中更新，最后一个完成唤醒整组。错误、超时和部分提交回到逐项核查 | `completion_groups`、`wrs==completed`、唤醒次数、单批 p99。减少软件等待次数，不改变硬件 CQE 数量 |
| 写回 | 新页归 D。继承尾页首次追加可指定 `base_store`。索引页按块批量写或多层流水。可选异步封页仍要排空后公布 | 首次 CoW、非边界 mirror、封页、交接末端、回收分别计时。未写完的页不可作为完整公共前缀 |

上述控制项在发起 READ 的进程中读取。改代理路径时重启隔离 A Worker，改直读时重新启动 D 进程，不能只修改控制脚本的 shell 变量就宣称已切换。原子操作只用于组完成状态。真实 ARMv9 上须验证 cache line 争用和调度延迟，当前没有绑核收益证据。

## 3　版本与本地验证

| 仓库 | 分支 | 提交 | 用途 |
|---|---|---|---|
| DataSystem B089 | `codex/hisparse-extent-lease-b089` | `1f9da616a0ac` | 现场唯一 DS 版本 |
| DataSystem 主线 | `codex/hisparse-extent-lease-mainline` | `d714d5c9a8b2` | 开发机兼容验证，基于上游 `d880fd19a` |
| vLLM | `codex/hisparse-extent-lease` | `004e264cd7a0` | 联合页源与调度 |
| SGLang | `codex/hisparse-extent-lease` | `f4b7e1ff19ec` | DSA disaggregation |
| hisparse-lab | `codex/hisparse-native-read` | `73a1a4836210` | 沿用既有回放器，无新增生产进程 |
| onload_tests | `codex/hisparse-extent-lease` | 本文所在提交 | 共享适配、验证和现场任务 |

### Extent 分支开发机验证

| 验证范围 | B089 | 主线 | 证据边界 |
|---|---:|---:|---|
| SDK `test_hisparse*.py` | 173 通过 | 172 通过 | 含 9 项切片与精确读取测试、模拟真实嵌套拒删和级联、争用及恢复 |
| 原生会话 / Python 绑定 | 20 + 8 通过 | 20 + 8 通过 | CPU gtest、绑定替身。两版均对 Client、pybind、Worker Get、Publish、Worker 服务共 5 个编译单元进行 Neoverse N2、USE_URMA 语法检查 |
| vLLM P/D 和 external_source | 69 通过 | 69 通过 | 每版另有 11 个子测试。真实类与 CPU 张量 |
| SGLang | 70 通过 | 70 通过 | 每版跳过 1 项真 Worker 测试，Triton 解释执行 |
| 共享读写、映射、流水和缓存 | 63 通过 | 63 通过 | 各跳过 2 项设备测试。含 C4 三页合并写，选中三行一次批读 1,752 B |
| P/D 测试工具 / Lab 适配 | 11 + 8 通过 | 11 + 8 通过 | 含并发两个 D 进程、Client 与代理、控制计数替身。另有 3 项矩阵测试 |
| 10 GiB 等价控制面 | 6 种粒度 | 6 种粒度 | [容量表和复现口径](pd-extents.md)。合成索引和原生会话表，未运行真实 10 GiB 载荷 |

从逐键增加逻辑引用改为只持有一个根 GRef。`measure_index.py` 当前 2,048 个物理对象的 adopt 实测为 1 个 retain 键、2,051 个存在性检查键，含 gate、live 和 root。B089 用大小查询，主线用 exist。授权和校验仍按物理对象增长。第 4 节保留旧分支逐页持有的基线数据，不应用于本次回收协议。

本地 P/D 用例覆盖 128 轮新增行、尾页写时复制、精确补行、独立会话竞争、错代、损坏分片、ACK 丢失、缓存借用和读租约。`probe_pd.py` 令 P 先完成退役，再准许 D 发起读取。4 个独立私有域每批 8 个区间，热读 128 批应为 299,008 B。此处是验证目标和 CPU 结果，不是 B089 现场吞吐结论。

前版两版 `object_client_impl.cpp`、`worker_oc_service_get_impl.cpp`、Python 绑定、`fast_transport_manager_wrapper.cpp` 在启用 USE_URMA 的环境中交叉生成 AArch64 对象。发布服务及两版差异化写 RPC 另做 AArch64 语法检查。以下为上轮已有构建记录。

两版 `urma_manager.cpp`、`fast_transport_manager_wrapper.cpp`、`worker_oc_service_get_impl.cpp` 和 `object_client_impl.cpp` 已面向 AArch64 Neoverse-N2 交叉生成对象。主线现场补丁使用的枚举名不能可靠地用 `#ifdef` 探测。改为 CMake 试编译，旧头文件下物理端口仍可查询，缺少 bonding ABI 时返回不支持。使用旧头文件及引入新 bonding 头的本地组合分别通过探测和 ARM 对象编译。brpc 在动态构建检测到 Snappy 后启用链接。没有重建整套 wheel，也没有在现场部署主线。

现场工具另通过 3 个矩阵测试、5 个样本汇总测试。汇总保留每次运行的样本数、p50、p95、p99、最大值、预热后计数差值、最慢 3 步和原始文件摘要。

本版本的性能结论仍待现场验证。优先复测同一映射预算、同一回放条件下的客户端与代理 p99，然后分别评估注册步长、组等待、多链、SGE 及并发。请勿用前版性能填补 P/D 数据。

## 4　前版 P/D 单页验证基线

这一节使用 `docs/compat/pd-snapshot` 下的脚本。真实 SDK、页源和混合批由 CPU 执行，端点是内存替身。`local-evidence.json` 记录序列化长度、逐步轨迹汇总、摘要和配套版本。新版本暂无现场时延，不能套用第 1 节 NR 数字。

### 紧凑索引的收益和剩余成本

`measure_index.py` 在单私有域下使用 37,440 B 对象、相同角色和相同声明，分别切换 JSON 与 HSP2。两版 SDK 得到相同长度。

| 页数 | JSON 字节 | HSP2 字节 | 分片数变化 | D 逻辑持有批数 |
|---:|---:|---:|---:|---:|
| 256 | 133,996 | 24,187 | 1 → 1 | 1 |
| 1,024 | 536,476 | 97,195 | 1 → 1 | 3 |
| 2,048 | 1,075,101 | 196,524 | 2 → 1 | 5 |

最后一组减少 878,577 B，约 81.7%。分片在一次 Get 中可以合批，所以减少一个分片未必减少一次 RPC。两种格式仍需 5 批独立增持、5 批存活校验。B089 使用对象大小，主线使用存在性接口。域数、role 与 op_id 长度、分块摘要都会影响结果。这些数据不包含 Python 堆、DS 元数据、fence、实际对象和网络协议头。

### 真实页源的混合批

`trace_keys.py` 在相同 4 请求、每请求 4,096 行、每 4 步每请求追加 1 行的轨迹上记录 `native_read_intervals` 调用。两个框架和两个 SDK 的查询计数相同。使用线性 584 B 行，预绑定与写回授权均关闭。`cold_new` 表示首次出现在端点的新增键数，脱离真实绑定窗口，不等于实测 BIND 次数。

| 步数与配置 | 批调用 | 首见历史键 | 首见新增键 | mirror 触发的源读取 B | gather 源读取 B |
|---|---:|---:|---:|---:|---:|
| 128 冻结历史 | 128 | 120 | 0 | 0 | 32,942,272 |
| 128 追加，关闭尾页 | 252 | 120 | 128 | 4,634,624 | 33,017,024 |
| 128 追加，尾页 1 MiB，保持顺序 | 224 | 120 | 0 | 0 | 32,942,272 |
| 128 追加，尾页 1 MiB，合并远端读取 | 128 | 120 | 0 | 0 | 32,942,272 |
| 260 追加，保持顺序 / 合并 | 452 / 260 | 120 | 4 | 0 | 65,938,272 |

128 步内每请求只追加 32 行，因此看不到真正的封页。260 步实验在第 256 步同时出现 4 个新对象，两种执行次序的逐步输出摘要一致。合并使混合批调用分别减少 42.9% 和 42.5%。此表中的 mirror 字节只含在端点观察到的基页读取，不含写入字节、尾页内存访问或整条链路协议流量。

### 持续冷页与写回回授

两个框架的独立定向用例每轮都取不同历史页，并逐行写入新数据。128 次计划覆盖 257 行、两次封页。开启全量准备和写回授权后，CPU 替身没有新增未绑定的 READ，退出后集合为空。另一个 C4 端点用例 `test_cold_decode.py` 覆盖两条路径和 9 种合法组合。它每步查询 2 个历史行，封页步额外查询刚提交的一行，共 258 行。两组用例的负载和分母不同。

`run_cold.py` 对真实 Worker 做正反序配对。`test_run_cold.py` 验证未授权时不启动直读，已授权时包含 7 个对照，摘要不一致时拒绝整轮。硬件现场还要核对预绑定时长、每步缺行、真实锁页、按组清理、首次及稳态注册、失败后补偿和连接刷新。详见[现场任务](field.md)。

**性能判断。** 对不断触及新页的请求，物理预绑定才可能消除大部分 BIND 等待。重复同一小集合的负载已经受益于会话缓存，额外预绑可能增加总成本。写回回授有机会消除一次确认回读和第一次读取新页的绑定，但还需在 B 验证整个对象。若发布与 READ 争用会话锁，必须先确定读尾延迟增量是否超过这两项节省。建议把准入、常规步、封页步、退役分开报告，再按同一请求的实际时间相加。未经 B089 实测，不据此改变默认授权策略。
