# hisparse-lab 的 staged 路径与 R9 对照

> 本文保留原版本的验证范围。新一轮请使用 [v10 现场任务](r9-v10-field.md)和[多请求 READ 设计](r9-read-fusion.md)。

[R9 落地设计与本地验证](r9-staged-design.md) · [现场验收](r9-staged-field.md)

审阅对象为 GitCode [hisparse-lab · feat/hisparse-ds-4090d](https://gitcode.com/weixin_43325008/hisparse-lab/tree/45fe4a1ccdae192987f0ef3e867b910e5b80cce5) 的 [45fe4a1](https://gitcode.com/weixin_43325008/hisparse-lab/commit/45fe4a1ccdae192987f0ef3e867b910e5b80cce5)，截至 2026-12-19 可达历史共 229 个提交。本文依据固定版源码、提交、实验报告与仓内留存的结果摘要复核，未在本地重跑其双机或 GPU 实验。文中的 HS 编号沿用该仓的实验编号，R9 对照以 [onload_tests `d4c4ac5`](https://github.com/bitianyuan123/onload_tests/tree/d4c4ac5036ebb8ab641ad83228f98d7caaa4ebc9) 为准。下文只讨论数据经过本机 DRAM 的路径。

**结论。** 双方在按页管理不可变历史、只把缺行补入 GPU 热槽、完成后再消费以及失败时屏蔽未完成结果等方面一致。对方选择了一个适合定位问题的 V4 C4 单层回放环境，保留完整的 GPU 历史作为校验基准，双机 Worker 显式关闭 URMA。它能回答“本地已有副本时还要付出多少借读和提交成本”，无法证明“打开 URMA 后，受限 DRAM 可承载多少并发请求”。最值得复用的是按实际副本位置建立对照、独立改变 SDK 读批量和 GPU 提交批量、把热页复用纳入固定字节预算。实验中的速度变化只适用于相应的配对组。

## 1　先确认代码来源和链路

[固定依赖说明](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/third_party/hisparse-phase1/README.md)及[文件清单](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs044-sources.json)记录了 [vLLM `35beec2`](https://github.com/bitianyuan123/vllm/tree/35beec236f7289b5615d09d196b71e2244e396a1)、[DataSystem `153e3f2`](https://github.com/bitianyuan123/yuanrong-datasystem/tree/153e3f226b2602a402864ca40fbe04332464406a) 和 [onload_tests `b528dd7`](https://github.com/bitianyuan123/onload_tests/tree/b528dd75a2cc4ff5dec3b3f101abb9bb2404b535) 的选定文件。后续实验在这些文件和单独的脚本上增加 V4 适配、测试注入和计时。两套实现有共同的阶段一代码来源。仓库[首页](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/README.md)列出的 QSA/SGLang 研究与这组 vLLM/DataSystem 双机实验要分别判断。

| 位置 | 对方的关键实现 | 对照时应保留的边界 |
|---|---|---|
| 写端 | 写客户端连接存储节点 B，预填充镜像和尾页替换生成版本化对象。读客户端连接计算节点 A 的 Worker。两端各有 128 MiB 共享内存 | B 初始唯一持有对象与每步都走远端是两个条件。第一次读后 A 可以出现本地副本 |
| 取页 | A 的 KVClient 批量 `get_read_only_buffers`，拿到整页 Buffer，读租约涵盖校验和本次搬运。私有页按版本和作用域管理 | 客户端没有租约时，A Worker 仍可能命中。SDK 返回对象字节、跨机净荷和 PCIe 字节分别测量 |
| 入 GPU | HS-079 比较主机映射与中转。HS-083 以后计时固定 `mapped=False`，CPU 形成行计划，`gather_rows` 取选中行，等待后进入 FlashInfer | `direct` 代表同进程客户端，`mapped` 指 GPU 访问主机映射。二者都不能作为远端直写 GPU 的证据 |
| 负载 | A 保留完整历史、目标热区与参考结果。同步计时从 TopK 已就绪开始，到单层 attention 完成 | 不覆盖真实调度、在线 Indexer、模型逐层执行或采样，也没有验证缩减 HBM 或长上下文并发容量 |

**双机开关可逐级追溯。** [HS-089 入口](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs089-latency.py#L12)复用 [HS-083](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs083-latency.py#L10) 的执行器，经 [HS-082](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs082-latency.py#L19) 和 [HS-080](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs080-latency.py#L15) 取得 [HS-078 集群](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs078-native.py#L20)。[B 端](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs078-native.py#L109)和 [A 端](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs078-native.py#L224)都调用 [`worker_process`](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs063-native.py#L244)，启动参数明确包含 `--enable_urma=false --use_brpc=false`。诊断组只额外打开日志。[双机部署记录](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-18-ds-cross-node.md#L23)也写明了这两个开关。下文“远端”仅指对象放置，不能将数据冠以 URMA 实测。

## 2　框架接入、布局和正确性

### 2.1　从 Worker 到单层回放

| 事件与提交 | 验证了什么 | 仍需独立验证 |
|---|---|---|
| [HS-044 固定依赖](https://gitcode.com/weixin_43325008/hisparse-lab/commit/7cb7935a3c6e16d33d63c10a0012d5df798131fa)、[HS-045 分平面页](https://gitcode.com/weixin_43325008/hisparse-lab/commit/4be59668676ed5b785196a22f8c8e3092f85ab3d)、[HS-053 两层驻留](https://gitcode.com/weixin_43325008/hisparse-lab/commit/705147da9c15dcee18739a431dfc713d66d4e529) | 复用 `SourceLayer`、页传输及 GPU 缺行计划。C4 单独实现布局适配 | 早期算子或 Worker 测试不能替代真实分布式 DS |
| [HS-056 前缀](https://gitcode.com/weixin_43325008/hisparse-lab/commit/0946d49725b771e7db3eacc1ec490b1daeb99955)、[HS-057 部分失败](https://gitcode.com/weixin_43325008/hisparse-lab/commit/e9dfcbbd66e5ae38aeb3e6385e1b8b1fbeb97cb8)、[HS-068 真实本机 DS](https://gitcode.com/weixin_43325008/hisparse-lab/commit/2fc44d34b63616bbfc43aa18d50d7b555bfa2a42) | [前缀试验](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-17-native-ds-prefix.md)用同进程两个 Worker 实例和独立原生客户端，以 65 个合成 token 验证同盐命中 64、异盐 0。导入方私有改写后只重载被改行，发布方内容不变 | 这是独立的 BF16 前缀用例。不能把它与 C4 私有页回放拼成分布式共享前缀、多请求并发性能结论 |
| [HS-074 统一接入](https://gitcode.com/weixin_43325008/hisparse-lab/commit/4bd7f04e729773280dbea71b58741d2fe72f4fce)、[HS-075 在线入口](https://gitcode.com/weixin_43325008/hisparse-lab/commit/8cb51d823a5fad61fe256ce3fd3dc94461aa0a5f)和[验收记录](https://gitcode.com/weixin_43325008/hisparse-lab/commit/ed82a686bbd2fe70c14e2ca37fb795869fd2af64) | [小范围补丁](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/patches/vllm-phase1-c4-unified.patch)向主机池和绑定函数注入 `store_factory`，只在非 SWA-only 且 `compress_ratio == 4` 时允许替换解码准备函数。在线用例有 [8 项 CPU 测试通过](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-17-v4-model.md) | 缺模型权重，未执行完整模型。SM89 启动桥验证解码方法，未通过正式 V4 HiSparseConnector 的端到端验收 |
| [HS-076 交错和重试](https://gitcode.com/weixin_43325008/hisparse-lab/commit/8379799e156865d1ea2aeb1db9d1295468f76389)、[HS-079 双机 GPU](https://gitcode.com/weixin_43325008/hisparse-lab/commit/99817e5708dd0683e711caa9a4dc6d33c45bc68b) | [每种路径](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-18-c4-cross-node.md)写 388 页，SDK 返回 443 页次、传输完成 442 页次。一次故障在 SDK 返回后屏蔽该页，故障层未执行 attention，重试通过。每组核对 655,360 项，零差异 | 首次访问 184 个键前核实仅 B 有副本。259 次重复读取的来源和线上字节未知 |

### 2.2　C4 逻辑行与物理字节

[`validate_c4_spec` 和 `C4SourceLayer`](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/standalone/hisparse-core/src/hisparse_core/vllm_c4_layout.py#L10)同时核对模型、压缩比、编码、状态数、头数、dtype 和物理页步长。V4 C4 每 4 个原始位置产生一条压缩行，64 行对应 256 个原始位置。行号 `r` 是压缩后的编号。逻辑页号不包含脚本为保留空块而加的块号偏移。

```text
r  ->  (p, i) = divmod(r, 64)      base = p * 37,440
       value : base +       i * 576       length = 576
       scale : base + 36,864 + i * 8      length =   8

page [0, 36,864) value[64]   [36,864, 37,376) scale[64]   [37,376, 37,440) pad
hot  slot 0..511             latest 512                   9 pages = 336,960 B
```

一次逻辑读取要处理两个物理段。按 `i * 584` 从页内连续取数会读错缩放值。R9 的 [`RowLayout/Segment`](https://github.com/bitianyuan123/onload_tests/blob/d4c4ac5036ebb8ab641ad83228f98d7caaa4ebc9/hisparse_onload/layout.py#L11)可以表达该布局，但 [vLLM `SourceLayer._tensor_layout`](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/v1/hisparse/external_source.py#L311)要求三维张量、行内和行间连续，允许不同物理页步长，默认构造 `RowLayout.linear`。算子能处理分平面与模型已通过框架接入需要分开验收。适配时应由模型绑定层给出两个段、压缩倍率和最新行规则，通用 SDK 只处理对象、范围和租约。

### 2.3　一次回放的处理链

[`hs083_sequence.py`](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs083_sequence.py#L127)用种子 4090 构造查询、KV 和滑窗数据，保留完整参考，使用实采调用 1 和 22 的选集。前两步之后的 126 步交替复用这两组选择，并随压缩进度替换最新行。16,384 个输入位置对应 4,096 行历史，TopK 为 512。以下顺序对应[写回循环](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs083_sequence.py#L328)和[读及核验](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs083_sequence.py#L222)。

```text
step 0       4,096 rows -> mirror -> 64 private pages
step 4k      one new compressed row -> mirror -> new tail version
each step    TopK + tags + LRU -> bound.resolve() -> count, src[], dst[]
                                      | count.item(), src/dst.tolist()
             latest + misses -> gather_misses -> acquire -> gather_rows -> wait
             hot slots + indices -> FlashInfer -> sync -> check output, tags, LRU
```

这里每步的 `bound.resolve()` 处理 GPU 驻留和缺行，与请求准入时用页键查前缀 manifest 的 `resolve`、Worker 缺少位置时的 `QueryMeta` 分属三个层次。计时的 `decode_ns` 只覆盖驻留解析、回载和 attention。每四步追加一行，共 32 次。首个尾页为空，之后另有 31 次旧尾页读改写，不能记到历史回载中。

R9 的 [vLLM `HostPlanExporter`](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/v1/hisparse/plan_export.py#L44)提供紧凑计划导出，设备内路径有独立前提。另一个框架的 [SGLang 适配](https://github.com/bitianyuan123/sglang/blob/381a7c1405e0832916fd4ac6c0cdde321259204a/python/sglang/srt/managers/hisparse_datasystem.py#L750)按请求和页执行，eager 路径仍有掩码筛选和主机列表转换。单层同步脚本便于定位错误，不能代替二者的真实同步、图捕获和多层并发测试。

## 3　性能提交和实测证据

计时均取自对方仓内记录，单位为 ms。区分开发提交与后续归档提交。下表中的本地和远端分别表示初始放置于 A 和 B。只有注明“仅远端”且在计时前复核两端位置的样本可用来研究冷读。

### 3.1　先分离客户端、写回与持续步

[HS-063](https://gitcode.com/weixin_43325008/hisparse-lab/commit/ef883a3f1623f79f69f96bae5edbb03b96383e75)用独立客户端隔离 PyTorch 与 DS 的原生依赖。到 [HS-081](https://gitcode.com/weixin_43325008/hisparse-lab/commit/1c6c00682d0ad1ff6b20c0169e501fc4c06d12de)在指定构建的客户端副本处理了 56 对重名 Protobuf 变量，[HS-082](https://gitcode.com/weixin_43325008/hisparse-lab/commit/27b31b8462a76a243585927f61ccf800ddcfc301)才得以同轮比较两种接入。[30 轮配对](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-18-c4-paired-latency.md)中，管道减同进程的首次回载中位差，本地 0.971、远端 1.610。重复相同选集时几乎没有取页，未得到稳定收益。这个结果支持把进程边界列作控制变量。二进制符号处理依赖特定构建，在 R9 应优先按目标 wheel 与 PyTorch 做导入和真实客户端预检。

[HS-083 入口](https://gitcode.com/weixin_43325008/hisparse-lab/commit/405d5b926003ddbde028550be1fea2e917e75718)和[归档](https://gitcode.com/weixin_43325008/hisparse-lab/commit/ed4582a020d753c779595961a9f511fcae0611b1)比较四种驻留方式。[每组 30 条正式序列](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-18-c4-sequence-latency.md)，每条 128 步，下表“后续”均指第 2 至 128 步。[原结果摘要](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/evidence/2026-12-18-c4-sequence-latency-a7jqrzno-reported.json)。

| 驻留方式 | 历史写回 P50 | 首步 P50 | 后续均值 | 后续 P95 | 后续含追加均值 |
|---|---:|---:|---:|---:|---:|
| 完整 HBM | — | 0.672 | 0.663 | 0.804 | 0.663 |
| 全量 pinned DRAM | 8.834 | 3.897 | 2.168 | 2.976 | 2.362 |
| 本地 DS | 228.703 | 53.353 | 47.632 | 96.844 | 50.587 |
| 远端 DS | 227.178 | 66.734 | 45.949 | 85.109 | 48.580 |

- **写回。** 预填充写回均值本地 235.041、远端 225.146，其中对象提交分别占 75.57%、71.76%。单次追加均值 11.727、10.439，折算到 127 个后续步的增量为 2.955、2.630。未细分的尾页替换余量不能全归于对象回收。
- **持续步。** 本地/远端借读均值 22.963/21.090，其中原生读取 19.347/17.440，校验 1.274/1.262。搬运提交 20.011/20.173，等待及释放 2.611/2.659。提交段还包含主机端计划、分配和复制，无法直接推算 PCIe 时间。
- **放置。** 后续 3,525 页次中有 3,493 次重复访问已经读过的版本。远端后续均值较低、P50 反而较高。既没有逐次远端流量证据，也不能排除本地副本命中。不能据此判定远端更快。

### 3.2　批量借读与合并搬运的收益不同

早期版本的私有页分别持有自己的传输对象。即使 SDK 能批读，按传输对象分组仍会退化成单页调用。[HS-084 开发](https://gitcode.com/weixin_43325008/hisparse-lab/commit/1f225a8cde9bd46960aaca39a073decfc6d10fc0)及[归档](https://gitcode.com/weixin_43325008/hisparse-lab/commit/e78e8403943e4f5f2b78dbac65dfac73608217f0)把改动拆成两项。

1. [`acquire`](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs084_batch.py#L42)在各私有作用域检查 `ObjectRef` 和操作号，确认共享同一个父读池和客户端，再集中 `reserve/acquire_batch`。每个引用仍回到自己的作用域释放。
2. [`combined`](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs084_batch.py#L65)用 `b"".join` 拼整页，源行改写为 `page_index * 64 + i`。多个页共用一个 `gather_rows` 及一次等待。完成不确定时隔离租约、拼接缓冲和票据。

[4 轮同组配对](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-18-c4-batch-pilot.md)的后续步均值如下。[原结果摘要](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/evidence/2026-12-18-c4-batch-pilot-282pjdsm-reported.json)。

| 变化 | 每序列 SDK 调用 | 每序列提交 / 等待 | 本地 | 远端 | 相对同轮原版降幅 |
|---|---:|---:|---:|---:|---|
| 原版 | 3,556 | 3,556 / 3,556 | 50.340 | 54.146 | — |
| 两页批读 | 1,826 | 3,556 / 3,556 | 49.448 | 53.175 | 1.77% / 1.79% |
| 两页批读并合并搬运 | 1,826 | 1,826 / 1,826 | 40.468 | 41.531 | 19.61% / 23.30% |

只批读时 SDK 调用减少 48.65%，本地 P95 却从 75.837 增到 86.650。合并组另拼 129,542,400 B，按对象计仍读取 133,136,640 B，选中行仅 8,254,256 B，约 16.13 倍。该实验支持减少提交和等待次数，但没有解决整页取数放大。一次提交内部还可包含多个设备动作，不能从这张表推算 kernel、WR 或 CQE 数量。

### 3.3　跨步租约的收益依赖工作集

[HS-085 离线回放](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-18-c4-handle-cache.md)用相同轨迹测试额外保留额度。4、8 页均零命中，16 页为 3.54%，32 和 64 页同为 98.26%。热点集中在约 28 个页，存在明显容量阈值。[HS-086 实现](https://gitcode.com/weixin_43325008/hisparse-lab/commit/1366341241aae444d58c482a24fa92a74e77c558)的 [`HandleCache`](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs086_cache.py#L8)在整批校验通过后，每个不可变版本额外持有一份 `ReadLease`。搬运本身仍持独立租约。页更新、最后一个使用者退出和关闭时撤销保留。这个“句柄”会固定整页 Buffer，可用容量随之减少，不能按仅保存地址或 owner 的元数据缓存估算。

[两次试验归档](https://gitcode.com/weixin_43325008/hisparse-lab/commit/294d5b642da187366989db9f545b4f70378fd72f)中，[首个成功样本](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/evidence/2026-12-18-c4-handle-pilot-49yozgh0-reported.json)每组 4 轮。固定 4 页工作区，缓存组另有 32 页额度，合计 1,347,840 B。这个上限只约束 Store，未包括主机拼页、锁页中转区、Worker 可能保留的副本和完整参考缓存。

| 指标 | 本地合并 → 加租约 | 远端合并 → 加租约 |
|---|---:|---:|
| 后续均值 | 18.786 → 11.768 | 17.839 → 11.650 |
| 同轮降幅 | 37.36% | 34.69% |
| 后续 P95 | 28.232 → 17.197 | 29.686 → 19.814 |
| 借读均值 | 6.465 → 0.680 | 6.285 → 0.763 |
| 加租约后提交段占比 | 75.96% | 75.35% |

[原报告](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-18-c4-handle-pilot.md)记录每序列 3,556 页次有 3,494 次命中，取页调用 1,826 → 48、客户端返回对象 133,136,640 → 2,321,280 B。95 步不需要通过 SDK 取页。首步未见一致收益。每序列仍有 1,826 次提交和等待，后续平均每步 14.252 次，同组全量 DRAM 只有 1.252 次。[复测](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/evidence/2026-12-19-c4-handle-pilot-fn_2dy5c-reported.json)缓存组的后续均值变为 16.335/17.740，两轮共 8 对均有改善，但绝对值随试次变化。HS-084 和 HS-086 的基线不同，不能跨轮相减或把两个百分比相加。

### 3.4　固定同一步，定位借读到底慢在哪里

[HS-087 分组](https://gitcode.com/weixin_43325008/hisparse-lab/commit/6fd833c0f8d0227748c579fa5e032a48e3b344c9)与[归档](https://gitcode.com/weixin_43325008/hisparse-lab/commit/8ae10d204feb7632dffca1037f90e023377e1754)在每次计时前恢复同一第二步热槽、标签与 LRU，重新建立命名空间，检查两端位置。所有组都补 108 行、涉及 28 页，均执行 14 次中转提交。客户端租约缺失与 GPU 缺行是两个独立变量。[每组正式 30 次](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-19-c4-acquire-placement.md)，下表为[对应均值](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/evidence/2026-12-19-c4-acquire-placement-wy43hdup-reported.json)。

| 客户端租约初态 | A Worker 副本 | SDK 调用 | 借读 | 提交 | 单步 |
|---|---|---:|---:|---:|---:|
| 全命中 | 无需查 | 0 | 0.744 | 9.931 | 13.243 |
| 缺 1 页 | 有 | 1 | 1.355 | 10.116 | 14.082 |
| 缺 1 页 | 无，仅 B 有 | 1 | 1.845 | 10.019 | 14.428 |
| 缺 28 页 | 有 | 14 | 9.044 | 10.886 | 22.604 |
| 缺 28 页 | 无，仅 B 有 | 14 | 22.005 | 11.154 | 35.838 |
| 不保留租约 | 有 | 14 | 8.669 | 10.849 | 23.272 |
| 不保留租约 | 无，仅 B 有 | 14 | 18.505 | 10.780 | 33.030 |

全命中时仍需组织 28 个页的 108 行并提交，优化重点是主机准备、提交和等待。仅 B 持有、全部缺失时，借读占整步约 61%，优先减少冷读调用和字节。该步整页输入 `28 × 37,440 = 1,048,320 B`，选中行 `108 × 584 = 63,072 B`，比例 16.62 倍。只有全缺组的 SDK 才返回上述全部对象，物理链路字节仍未知。

[HS-088](https://gitcode.com/weixin_43325008/hisparse-lab/commit/a153a8d889dadb6b9ce1516485e7d6991f5d9176)对[旧日志](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/research/2026-12-19-c4-sdk-reads.md)逐键关联。[HS-089](https://gitcode.com/weixin_43325008/hisparse-lab/commit/bd49e52936235bee12efed2e63a4e3f4f72eab38)另做了[基准和诊断两轮](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-19-c4-acquire-breakdown.md)。每组每段 30 步，每步 14 个双页批次。[结果摘要](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/evidence/2026-12-19-c4-acquire-breakdown-0k7ufa87-reported.json)可核对各层计时。

| 基准段 | 借读均值 | 其中 SDK | 其中校验 | 其他借读 | SDK 内 A Worker | 单步 |
|---|---:|---:|---:|---:|---:|---:|
| A 有副本 | 6.673 | 4.270 | 0.805 | 1.597 | 0.768 | 16.731 |
| 仅 B 有副本 | 13.171 | 10.512 | 0.998 | 1.661 | 6.974 | 23.484 |

按未舍入样本计算，借读差额 6.499 中 A Worker 增加 6.206，约占 95.5%。诊断段远端 `worker.rpc.query_meta` 为 5.357，覆盖 420 个批次，但 B 端没有完整匹配，诊断本身又使两组借读均值较基准高 31.3% 和 23.8%。Worker 在 SDK 内、SDK 在借读内。不能重复加和，也不能把诊断段占比乘入基准或当作纯目录开销。

## 4　QueryMeta 是否会夹带整页

当 Master 与持有数据的 Worker 同机时，部分 DataSystem 版本的全对象 GET 有机会把对象数据放入 QueryMeta 响应，省去后续一次取数。对方固定版 [`153e3f2` 查询分支](https://github.com/bitianyuan123/yuanrong-datasystem/blob/153e3f226b2602a402864ca40fbe04332464406a/src/datasystem/master/object_cache/oc_metadata_manager.cpp#L1270)和 [`TryGetObjectData`](https://github.com/bitianyuan123/yuanrong-datasystem/blob/153e3f226b2602a402864ca40fbe04332464406a/src/datasystem/master/object_cache/oc_metadata_manager.cpp#L4235)要求允许增加副本位置、Master 有就绪的本地副本、本地读取成功等条件。启用 URMA 后该函数在计算字节上限前直接返回。

该版本非 URMA 路径按累计净荷限制 512 KiB。`14 × 37,440 = 524,160 B`，比上限少 128 B。第 15 个相同大小对象无法再挤入已经装入 14 页的响应。它不意味着一个大批次必然全带或全不带。一次 SDK 调用还可能按 Master、位置和请求限制拆分。HS-089 的跟踪缺失响应逐键字节数，只能证明存在这种源码路径。

| R9 对照 | 普通区间请求 | 同键多区间请求 | Master 所做的限制 |
|---|---|---|---|
| B089 `eb84ea9` | [有区间时设 `skipAddLocation`](https://github.com/bitianyuan123/yuanrong-datasystem/blob/eb84ea9f9d103afdde32a80ad6675dc9c811fd27/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L1146) | [冷键查目录时跳过登记，拒绝带 payload 索引的 owner 结果](https://github.com/bitianyuan123/yuanrong-datasystem/blob/eb84ea9f9d103afdde32a80ad6675dc9c811fd27/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L284) | [跳过取数分支](https://github.com/bitianyuan123/yuanrong-datasystem/blob/eb84ea9f9d103afdde32a80ad6675dc9c811fd27/src/datasystem/master/object_cache/oc_metadata_manager.cpp#L1270)，[URMA 另有提前返回](https://github.com/bitianyuan123/yuanrong-datasystem/blob/eb84ea9f9d103afdde32a80ad6675dc9c811fd27/src/datasystem/master/object_cache/oc_metadata_manager.cpp#L4235) |
| 较新版本 `82402aa` | [`hasReadRanges` 触发跳过登记](https://github.com/bitianyuan123/yuanrong-datasystem/blob/82402aaf00a860a0d199c0b4eb5c3bc9eba6ae9e/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L1898) | [同样要求目录结果不携带对象](https://github.com/bitianyuan123/yuanrong-datasystem/blob/82402aaf00a860a0d199c0b4eb5c3bc9eba6ae9e/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L494) | [跳过取数分支](https://github.com/bitianyuan123/yuanrong-datasystem/blob/82402aaf00a860a0d199c0b4eb5c3bc9eba6ae9e/src/datasystem/master/object_cache/oc_metadata_manager.cpp#L1478)，[URMA 另有提前返回](https://github.com/bitianyuan123/yuanrong-datasystem/blob/82402aaf00a860a0d199c0b4eb5c3bc9eba6ae9e/src/datasystem/master/object_cache/oc_metadata_manager.cpp#L4862) |

**判断。** 当前两版精准区间读无需因 HS-089 再增一层“禁止随带”开关。应在现场独立确认 Master 和 Worker 实际 URMA 开关、owner 提示命中与失效、QueryMeta 各响应的键数和 payload 字节、远端取数请求与网卡计数。若要复现 512 KiB 边界，另设非 URMA 全对象 GET 控制组，并确认批次没有被上层拆开。诊断时保留同一批次的调用关系，独立报告基准和日志扰动。

## 5　对 R9 的取舍

[HS-090 `45fe4a1`](https://gitcode.com/weixin_43325008/hisparse-lab/commit/45fe4a1ccdae192987f0ef3e867b910e5b80cce5)是审阅时的最新提交。[实验设计](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-19-c4-batch-width.md)和[本地证据](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/evidence/2026-12-19-c4-batch-width-local.json)只完成 CPU 分组核对，尚无双机收益。其思路是在同一 28 页冷读样本上分别取“每批借读页数 × 每批提交页数”，本地有副本和仅远端各九组。

| 读宽 × 提交宽 | 每步 SDK 调用 | 每步提交 | 能区分的开销 |
|---|---:|---:|---|
| 2×2 | 14 | 14 | 原有两页基线 |
| 4×2、8×2、14×2、28×2 | 7、4、2、1 | 14 | SDK、目录和等待整批就绪的代价 |
| 4×4、8×8、14×14、28×28 | 7、4、2、1 | 7、4、2、1 | 固定读宽时，主机准备、提交及归还的变化 |

这些是全缺、空闲保留额度可借用时的计划数。窗口已占用、页跨多个操作域、旧对象需整页校验或设备段数受限时，实际调用数可能变化。以下判断以 R9 审阅快照为界，便于和后续工程演进区分。

| 建议 | R9 已有基础 | 采用条件与反例 |
|---|---|---|
| 将同一请求、同一层的兼容私有页合并取数 | [`PageTransfer` 的批读与跨域资格](https://github.com/bitianyuan123/onload_tests/blob/d4c4ac5036ebb8ab641ad83228f98d7caaa4ebc9/hisparse_onload/bridge.py#L264)、[批次划分](https://github.com/bitianyuan123/onload_tests/blob/d4c4ac5036ebb8ab641ad83228f98d7caaa4ebc9/hisparse_onload/bridge.py#L692) | 该快照的跨私有作用域快捷路径限定在兼容的整页中转。精准读需要保留每个源的授权、不可变版本、覆盖范围和释放回调。不能通过放宽引用检查获得大批次 |
| 减少搬运提交，不额外拼整页 | [`packed_reads._plan`](https://github.com/bitianyuan123/onload_tests/blob/d4c4ac5036ebb8ab641ad83228f98d7caaa4ebc9/hisparse_onload/packed_reads.py#L42)按目的段组织选中数据，支持锁页缓冲复用及分段或散写。[`acquire_staged`](https://github.com/bitianyuan123/onload_tests/blob/d4c4ac5036ebb8ab641ad83228f98d7caaa4ebc9/hisparse_onload/sparse_reads.py#L241)建立逻辑区间到紧凑缓冲的映射 | 保持源页号和原始偏移，按返回覆盖重定位。分别记录有效源字节、SDK 返回、CPU 复制、H2D 计划/净荷、提交及等待数。单次整页拼接成本低也不能证明并发下可忽略 |
| 对高复用集合使用有预算的本机缓存 | [`HostPageCache`](https://github.com/bitianyuan123/onload_tests/blob/d4c4ac5036ebb8ab641ad83228f98d7caaa4ebc9/hisparse_onload/host_cache.py#L62)已有固定字节空间和租约管理。[精准读取设计](r9-exact-reads.md)将物理读取粒度与校验约束分开 | 保留引用要计入被固定的实际字节。不要一边持有 SDK 整页、一边又保留同页缓存副本。精准读不能为提高命中率静默提升为整页。跨步复用应按版本与覆盖校验，未排空的 DMA 源禁止淘汰 |
| 用真实初态隔离冷读和热读 | [本地缓存设计](hisparse-host-cache.md)、[双注册中转](staged-dualreg-design.md)、[owner 元数据](r5-owner-metadata.md) | 同一 GPU 缺行计划下分别测客户端有数据、仅 A Worker 有副本、仅 B 有副本。owner 命中只省定位，不能充作数据命中。核对实际 URMA 字节，回退、冷启动、缓存建热分项统计 |
| 优先在模型边界增加兼容性检查 | [R9 框架设计](residency-r9-design.md)与[公共页描述](portable-page-schema.md) | 模型适配器提供布局和 token 到压缩行的规则。基准按完整历史逐字节检验 value、scale、padding、最新行和槽代次。导入、改写、取消、部分失败和块号复用均需独立验收 |

在最初的容量场景中，应固定 **A 节点可用 DRAM 总额**，核算 Worker 本地副本、被租约固定的独占字节、缓存槽、临时锁页和并发在途数据，共享底层内存去重。负载至少要包含热点稳定、热点迁移、低复用和多请求交错。比较同一请求流下全量本机 pinned 小并发与 DS 有界中转较高并发的排队、吞吐、单步 p99、峰值内存和失败率。全量 HBM 能容纳时用作正确性和时延参照。模型不可用时报告单层或合成多层回放数据，真实 TTFT/TPOT 保持未测。

**采纳依据。** 在相同字节预算和正确性下，只有独立配对复测缩短了整步暴露等待或提高了容量受限时的吞吐，且未造成明显尾延迟和资源回退，才有证据改变默认策略。对方的[优化记录](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/research/2026-12-18-c4-optimizations.md)提供了可检验的方向，未给出 URMA、真实大模型或多请求高并发下的最优参数。
