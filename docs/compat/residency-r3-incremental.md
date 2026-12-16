# 从历史装入到逐行写回，HiSparse R3 设计与验证

2026-12-16　[现场 R2 逐轮复算](residency-r2-evidence.md) · [R3 现场复测任务](residency-r3-field.md) · [整体架构与故障边界](../hisparse-rh2d-design.html) · [页表和布局](../hisparse-rh2d-layout-atlas.html)

## 一、需求分析

**85.9% 的分母是旧版一次回放的整轮墙钟。** [旧记录的流水原点 copy](rh2d-field-analysis-20261215.md) 为 (151.09 s 私有历史写入 + 128.44 s 请求清理) / 325.34 s。该轮有 8,192 个独立对象。历史每请求只装一次，最后释放一次。请求短、小对象多、逐对象确认与清理串行，放大了固定成本。这个花费确实发生在当时的协议上。只有目标系统也逐请求建相同对象、同步等写和同步删对象，这个占比才有外推意义。共享前缀复用、长 decode、滚动准入、多租户争用和后台回收都会改变它。

R2 与旧版都没有把新 KV 追加进后续选择空间。R2 的 `publish_ns` 计预制历史写入私有作用域，未执行模型 prefill，未发布共享前缀 manifest。用它估算每步写回、跨请求复用或真实 TTFT 均会错位。必须同时回答以下三个问题。

| 目标 | 分子与分母 | R2 保留集 staged 冻结组 | 首先验证 |
|---|---|---|---|
| 服务吞吐和准入 | 生成 token / 整轮墙钟，另列含 backend 关闭的吞吐 | 34.38 token/s，历史发布 47.71 s，其中写元数据 32.58 s，回收 2.71 s。逐轮发布加回收占比中位 68.11% | 页数、批确认、复用、后台准入与清理 |
| 活跃 decode | 生成 token / 全部批逐层循环，含预热 | 112.36 token/s，onload 占 73.08%。R2 这里没有追加 KV | 减少真实缺页、合并 GET、拆开索引提交和流等待，补测追加 |
| 持续 decode 与长尾 | 预热后无准入释放的相邻批间隔，另列请求 ITL | 116.69 token/s，ITL p99 100.00 ms，批层换入 p99 18.10 ms | 轮换排队、周期慢层、写满页的同步尖峰 |

每列是逐轮统计后汇总。R2 单请求只有 512 KiB 历史。32 请求每请求 80 步、4 层，active=batch=4。2,272 个请求间隔仅覆盖 568 个不同批间隔。不能据此声称已验证 10 GiB/请求、内存不足时的容量收益或模型 SLO。

## 二、实现思路

对不可变的历史和共享页保留整页可见性。未共享的 decode 尾页只对串行管理它的 worker 可见，具有独立有效位图。在预算内先追加新行，满页后按原协议提交。发布共享前缀、交接快照和故障恢复需要确定的封存边界。允许丢弃的私有尾页不提供这些能力。需要逐行远端确认时关闭该优化，启用 durable 的作用域始终走原协议。

```mermaid
flowchart LR
  A[一次准入] --> B[历史页表及已确认引用]
  B --> C[每步每层先检查 HBM 热槽]
  C -->|真实缺失| D{来源}
  D -->|未满私有页| E[查有效位并搬入热槽]
  D -->|已封存| F[客户端缓存或按作用域批读]
  D -->|已封存且直写可用| G[设备直写和可见性确认]
  C -->|已命中| H[同一步 attention]
  E --> H
  F --> H
  G --> H
  H --> I[这一层新增一行]
  I --> J{允许暂存且未满}
  J -->|是| K[本地完成后更新私有页表]
  J -->|否| L[写窗口并确认整页后替换]
  K --> C
  L --> C
  K --> M[结束后丢弃私有尾页并回收对象]
  L --> M
```

**按行产生与按页提交之间存在写放大。** 设每页 P 行、每行 W 字节，不含 padding。对全新页逐行提交 P 次，逻辑新增 PW，数据对象写 P²W，最多读取旧页 P(P−1)W。用独占尾页时写满后一次提交 PW，基页读取为零。首次接续已提交的半页需读取一次基页。整页封存仍有本机尾页到写窗口的一次复制。缓存、分片、校验、注册和协议头另计，以上不能充作链路字节。

线上每请求的 KV 开销可按「不可复用历史首次写入 + 各层各步真实缺失服务 + 新增行写入和封页 + 退役」拆分。异步时取发出 token 所依赖的最长等待链。后台任务总时长属于资源成本，需分别列 CPU、窗口峰值、积压和重叠，不能从墙钟简单扣除。

## 三、实现设计

### 读写顺序与可见性

```mermaid
sequenceDiagram
  participant C as 框架或回放
  participant T as PageTransfer
  participant P as 私有尾页
  participant S as DataSystem
  C->>T: 按层分组真实 miss 和目标槽
  alt 本地未封存
    T->>P: 校验 owner 和有效行后 gather_rows
  else 已有对象
    T->>S: acquire_reads 或 acquire_scoped_reads
    S-->>T: 有序 ReadLease
    T->>T: 完成搬入后归还租约
  end
  T-->>C: 所有目标可读
  C->>C: attention 后交付新增行
  C->>T: 源张量、布局、行对、旧引用、有效位
  alt 可暂存
    T->>P: write_blocks 并等待本次搬运完成
    P-->>C: PrivateTail 和新位图
  else 必须提交
    T->>S: begin_write 并填充基页
    T->>T: write_blocks 和 Completion.wait
    T->>S: commit，疑似丢回执则 query_commit
    S-->>C: 匹配操作、长度和摘要的 ObjectRef
  end
  C->>C: 确认本组结果后切换页表，再释放旧引用
```

| 模块与入口 | 输入怎样变成输出 | 生效条件和边界 |
|---|---|---|
| vLLM `SourceLayer.mirror/_write` | runs 转成每块的源行、目标行和有效位。独占未满页只追加空位时复用 owner。组内成功后更新 `Page.ref/valid`，再递减旧页 users | 该入口只能识别私有未封闭块，可能包含 prefill 末页。克隆分叉或覆盖有效行执行 CoW。严格 decode 拒绝无效行，整块恢复对无效尾行补零。仅满页允许 share |
| SGLang `_eager_backup_previous_token → _write_rows` | 上一步设备槽映射为本步备份行。收齐各层结果后更新 `state.pages/length`，调用方再更新 `req_to_host_pool` | 只有 decode 路径启用暂存。prefill 和 P/D 交接仍用已确认对象。旧页回收应答不确定时留待下次写入或 close，无法排空的 DMA 隔离 |
| [共享写路径](../../hisparse_onload/bridge.py)和[私有尾页](../../hisparse_onload/private_tail.py) | `tail_valid` 为写后完整位图，`tail_exclusive` 表示适配器保证独占。相同尾页只改此前不可见的新行。新位图在完成后返回。旧对象通过原 reader 取得租约 | `HISPARSE_PRIVATE_TAIL_BYTES=N` 默认 0。同一个根 PageTransfer 及派生 writer 共享额度，多个根需累加。按物理页收取，释放随底层字节最后一个引用。预算不足、旧 SDK、auto 或持久化走原提交 |
| [独立写入并发](../../hisparse_onload/write_pipeline.py) | 前台投递独立页/层的行搬运，线程池等待完成，执行提交并收齐结果。故障时排空已提交项 | `HISPARSE_WRITE_PIPELINE=0/1/2/4` 默认 0，按窗口限深。单块 vLLM 写同步。不会让依赖未完成写入的下一步直接继续 |
| [跨请求批读](../../hisparse_onload/batch_groups.py)和 SDK | 相邻项的 (scope, ObjectRef) 通过 `shares_read_session` 检查，共用窗口，按原归属登记活跃访问。只取尚未读取的键，单批原生上限 10,000，逐项校验并返回原序租约 | `HISPARSE_SCOPED_READS=1`，单读线程、staged、无进程缓存且允许批读。仅未提交的窗口预留失败能拆小重试。不同会话和已认领快照仍分开 |
| [准入和退役](../../onload_tests/replay_lifecycle.py) | 具有上限的后台历史发布、首次使用前屏障、请求结束后台清理。保证活动加待退役请求受限 | 回放专用 `HISPARSE_ASYNC_WRITE_BYTES` 与 `HISPARSE_ASYNC_CLOSE_DEPTH`。为增长后的页数、批读、提示和前台写入保留窗口。查 `history_window_bypasses`，只设环境变量不代表发生重叠 |

私有尾页采用有界本机字节缓冲，未承诺 URMA 和 CUDA 双注册。尾页不是 DataSystem 对象，未封存数据不能跨进程恢复或直接交给另一台 worker。pure required 的已提交页读取仍须走设备直写。增量 required 单列本地尾页命中，要求初始页对齐、非持久化及足额预算，无法满足则停止该用例。默认 R2 静态路径不变。

### 哪些成本可以省掉

- 准入仍通过 put_batch 分组校验。单对象的 intent 和 receipt 共用一份编码，避免重复深拷贝，校验引用时直接核对字段，已读到的私有 intent 删除前省去一次重复存在性查询。SGLang 对支持批回收的请求默认每批 256 个操作。私有请求仍需处理写入冲突、部分失败和未知完成。
- **普通 MSet 不具备当前协议的等价保证。** B089 的 `worker_oc_service_multi_publish_impl.cpp` 在分布式 master 下拒绝批量 NX。主线 `object_client_impl.cpp` 的普通批写可以分组或更换 worker，部分失败需逐键判定。不能用覆盖写替代指定 owner 上的不可变写。进一步合并三阶段写 RPC 需要原生固定 owner 的批量 NX、逐项结果和恢复测试，本轮未更改服务端协议。
- 逐层查 `state.pages` 获得本地引用，前缀 resolve 在准入使用。同步单读省去一个订阅 Future，预取继续支持取消。SDK 原生 GET 时间包含目录、worker 服务、数据和等待。没有独立区间证据时不得将它全部记为元数据耗时。
- 回放的 `HISPARSE_REPLAY_BATCH_INDEX=1` 合并批内索引上传，复用计划与设备暂存，按扁平索引取行。`HISPARSE_REPLAY_HBM_UPLOAD_BYTES=8388608` 合并 HBM 初次上传。两项默认 0，只改回放。四路径共现的约 270 ms 慢层需用[独立探针](../../onload_tests/attention_probe.py)区分 CPU 提交、流等待、计算和调度。
- B089 可与主线相同用 `DATASYSTEM_CLIENT_URMA_EVENT_MODE=true` 测试通知，默认关闭。需要实际加载新 native 库并重启相应测试进程，环境不会追溯修改常驻 worker。固定 NUMA、IRQ、可用核及总在途字节，再改变轮询、CQ 批大小及读线程。没有证据支持无条件增加忙轮询、用自旋代替完成通知或减少应确认的 CQE。

## 四、详细设计与验证

[增量回放](../../onload_tests/growing_replay.py)默认关闭。单次回放传 `--decode-writeback`，矩阵工作负载填 `"decode_writeback":true`。第 t 步可选 [0, prompt+t)，每层 attention 完成后追加一行。预制新行的张量独立计入 `decode_source_prepare_ns` 和 `decode_source_peak_bytes`，不会提前映射为有效历史。该回放没有真实模型的 QKV 投影、FFN、调度器或通信。选择窗口只覆盖最后 top-k 行时，下一步必读上一行。

检查轮独立重造预期 KV，核对所选字节和 attention，额外核查写满及最后未满的整页。HBM、pinned 和私有缓冲读实际内容，已提交对象比对回执中的长度和 SHA-256，避免为校验制造 A 端副本。回执验证不能代替远端故障恢复或独立回读测试。计时轮关闭参考计算。各层 `writeback_ns` 包含提交和旧引用处理，`writeback_boundary_ns` 表示批内至少有一个请求写满一页，`writeback_partial_ns` 为其余批，分别计样本。同步准入按请求前后取 SDK 计数差，余量为 decode 的写元数据、owner 写、校验耗时。后台历史并发时仅报全程 SDK 计数，避免混算。并发 SDK 时间是线程累计时间。

### 开发机结果

两套真实 SDK，本机 CPU 回环分别用同一 worker 和两个不同 worker。每个点独立命名空间，检查结束无键、无窗口占用。共 2 版本 × 2 拓扑 × 2 步数 × 3 个策略。3 请求 active=batch=3，2 层，历史 16 行，每页 4 行，1 头 × 4 维 FP32，split-KV，窗口和 top-k 均为 4。每轮 3 个请求的历史合计创建 48 个分片对象。固定步数下每组选择轨迹、批调度、输出和有效换入量相同。8 步和 10 步分别换入 2,112 和 2,496 B。

| 步数与策略 | 新增 KV 字节 | decode 提交数 | 提交数据字节 | 基页回读字节 | SDK 原生 GET 次数 | 结束时未封存新增字节 |
|---|---:|---:|---:|---:|---:|---:|
| 8 逐行提交 | 1,536 | 96 | 6,144 | 4,608 | 120 | 0 |
| 8 尾页 8 KiB | 1,536 | 24 | 1,536 | 0 | 12 | 0 |
| 8 尾页、深度 2、跨请求批读 | 1,536 | 24 | 1,536 | 0 | 4 | 0 |
| 10 逐行提交 | 1,920 | 120 | 7,680 | 5,376 | 144 | 0 |
| 10 尾页 8 KiB | 1,920 | 24 | 1,536 | 0 | 18 | 384 |
| 10 尾页、深度 2、跨请求批读 | 1,920 | 24 | 1,536 | 0 | 6 | 384 |

8 步的完整封页对照消除了结尾差异。10 步最后 2 行 × 3 请求 × 2 层 × 32 B 在本机可读，随结束丢弃，不能按相同远端持久化量排名。8 步组另做新增行全覆盖校验，10 步组在补充该校验后以 CPU fixture 重跑。GET 次数包括基页取回和需求读，不含每条元数据 RPC。

8 步双 worker 单轮预筛，B089 的整轮墙钟依次为 41,656.7、10,237.8、9,587.9 ms，较新分支为 1,652.1、502.3、486.0 ms。较新分支同 worker 单用尾页 468.1 ms，叠加并发和批读反而 491.2 ms。开发机资源受限、版本运行环境不同，耗时仅用于发现退化，各组没有足够重复，不能当作版本优劣、GPU 收益或 URMA p99。

用已配置匹配 DataSystem SDK、PyTorch 和本仓的环境重放计数，以下使用 CPU fixture。分别将三个变量改为 0/0/0、8192/0/0、8192/2/1，并把步数改为 8 和 10。

```bash
HISPARSE_PROFILE=1 HISPARSE_PRIVATE_TAIL_BYTES=8192 HISPARSE_WRITE_PIPELINE=2 HISPARSE_SCOPED_READS=1 \
python -m onload_tests.replay --backend fixture --device cpu --verify --decode-writeback \
  --requests 3 --steps 8 --layers 2 --context-rows 16 --page-rows 4 --heads 1 --head-dim 4 \
  --dtype float32 --layout split-kv --max-active 3 --batch-size 3 --topk 4 --hot-rows 4 \
  --pattern window --locality-rows 4 --cache-warmup-steps 2
```

### 回归范围与落地版本

两套 SDK 下各运行 461 个共享测试，其中 451 通过，10 个 CUDA 用例因无 GPU 跳过。另有阶段一 mock 16 项、SGLang CPU 33 项和 vLLM 18 项通过。vLLM 在 Python 3.11 下跳过 1 项，已在 3.13 补跑完整集。DataSystem B089 和主线分别通过 53、52 项 SDK 测试。B089 的通知开关编译了标志定义单元，验证默认、真值和无效值解析，未执行硬件完成通知测试。使用现有构建的客户端与 worker 跑回环，未重编整套驱动和数据库。

| 组件 | 分支 | 配套提交 |
|---|---|---|
| DataSystem 现场 | `codex/rh2d-multirail-b089` | `6f505f9cd` |
| DataSystem 较新基线 | `codex/rh2d-multirail-mainline` | `142b635fe` |
| vLLM | `codex/rh2d-multirail` | `c24b3466bc` |
| SGLang | `codex/rh2d-multirail` | `73e935f35b` |
| onload_tests | `codex/rh2d-multirail` | 本文所在的 R3 提交 |

**尚待现场确认**　GPU 上的 D2H、批读与计算重叠，真实负载的跨请求复用率和持久化要求，ARM 线程及完成事件开销，UB 物理口归因，GPU provider 集成直写，SGLang 同进程 CUDA 和真实模型 TTFT/TPOT 均需独立验收。R3 不注册新 HiCache 工厂，也没有将尚未确认的远端提交跨步放行。
