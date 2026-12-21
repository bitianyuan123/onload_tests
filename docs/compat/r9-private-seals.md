# R9 持续 decode 的写回、封页与确认

[现场 295 ms 对账](r9-seal-evidence.md) · [本机逐轮数据](r9-seal-loopback.jsonl) · [现场执行手册](r9-pull-field.md) · [读授权与传输](r9-pull-design.md)

## 1　为什么读侧已经持有元数据，满页仍会阻塞

读侧复用的是**已有不可变版本**。共享前缀在准入时解析，之后框架页表保留逻辑页、有效行和各层的引用。普通 staged 的冷读仍可能调用 SDK，B 发起的 WRITE 仍需下发传输请求。只有持有有效 READ 授权的对象才能在稳定阶段按本地版本和已导入的地址发起 READ。升级、迁移、授权到期或回收都可能重新进入控制面。

写侧要创建**新的不可变版本**。私有尾页是可追加的本机字节和有效位，当前请求能读到已写行。填完最后一行后才能生成整页摘要、确定对象键，确认远端结果，再将页表引用换成 `ObjectRef`。引用包含作用域限定的键、长度、摘要、op_id、持久性和可选分块摘要等，不携带任意可直接使用的物理地址。前一页的 handle 无法证明新一页已写入。控制面有三个不同的完成条件。

| 操作 | 结果与可见范围 | 同步要求 |
|---|---|---|
| 设备行落到私有尾页 | 当前 worker 按有效位读取；未覆盖的字节不可读 | DMA 完成后才允许读取或复用槽位 |
| 私有页 commit | 新的版本可被该作用域读取和回收 | 后台可执行。授予新 READ、交接或销毁前等待确认 |
| 公共前缀 publish | manifest 指向完整的角色、层、版本集合 | 全部必需分片确认后发布。私有 decode 路径没有公共 manifest |

普通的 `begin_write` 在本地计入窗口并分配内存。`write_blocks` 只传输行。`commit` 才进入 SDK 的不可变写和确认协议。`query_commit` 用来消解丢回复等不确定结果。`abort` 结束本地租约，不能撤销已经到达 owner 的写。把这四个 API 都写成固定次数的同步远端 RPC 会误判成本。

### 旧测试为什么特别突出

[回放入口](../../onload_tests/growing_replay.py)每个请求只写一次历史。每步每层对每个活跃请求追加一行，页大小 16 行，起始位置 512 行恰好对齐。4 个同步请求 × 4 层 × 每层 1 个对象 = 16 个满页对象，合计仅 64 KiB。每个请求第 16、32、48、64、80 步都同时撞上边界。旧协议逐页写入意图、回读意图、写数据、写收据、回读收据。18 轮的批间隔差均值 295.858 ms，其中 292.829 ms 与前台串行提交对上。哈希仅占 0.621 ms/满页批。具体时间见[原始计数及分母](r9-seal-evidence.md)。

这个开销并非反复发布 prefill 引起。满页提交是 R9 外部存储适配器的真实分支。固定偏移、整齐入场、线性单对象、无完整模型计算和串行循环共同放大了观测值。框架默认本地池不会走这套远端提交协议。未配置尾页池、预算不足、写入覆盖已有行、共享页 CoW 等还可能退到更频繁的提交。真实请求的层间同步仍可能很强，即使请求之间错峰也要测同请求多层突发。

- vLLM R9 的 [worker._enqueue_row_dma](https://github.com/bitianyuan123/vllm/blob/bc0c5ce6da5296238aff340b3981d209461cc10c/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L760) 等待生产流事件，按层传递镜像行区间。[SourceLayer.mirror 和 _write](https://github.com/bitianyuan123/vllm/blob/bc0c5ce6da5296238aff340b3981d209461cc10c/vllm/v1/hisparse/external_source.py#L116) 按目的 block 分组，更新有效掩码。只有独占、追加、不覆盖、填满已有私有尾页才进入延后封存。新页作用域可以不同，旧 owner 依 users 和退役队列关闭。发布前强制排空。完整页的独立搬移分支仍按其原语义提交。
- SGLang 适配器 `hisparse_datasystem.py` 的 decode 镜像调用 `_write_rows(..., decode=True)`，按页偏移将多个层角色交给 `WritePipeline.write_layers`。支持的普通 decode 追加满页后可以合并层，直接交接、已导入 P/D 前缀和 handoff 场景保留原有约束。状态先指向本机尾页，完成后替换 `state.pages` 中对应层项。新分组复用这两个框架现有的 `submit/poll/drain`，无需改动其上游接口。
- 用实际物理行推导边界。若初始行数为 P、步 t 之后累计生成了 R(t) 个存储行、每页 B 行，则新增满页数为 `floor((P+R(t))/B) - floor((P+R(t-1))/B)`。分别按层、角色、TP rank 统计。只有每 token 恰产一行时才是每 B token 一个满页。若某层每四个 token 才生成一行，64 行页对应约 256 个 token。MHA 分离 K/V 还会增加对象数。推测解码、真实请求长度和调度会改变瞬时提交宽度。

## 2　执行路径和约束

```mermaid
sequenceDiagram
    participant F as Worker
    participant T as PrivateTail
    participant Q as DeferredSeals
    participant S as PrivateStore
    participant B as Owner
    F->>T: append(row, mask)
    T-->>F: DMA completed
    alt incomplete
        F->>F: update valid rows
    else exclusive full page
        F->>Q: submit(tail, op_id, install)
        Q->>S: reserve lease
        F->>T: gather valid rows
        Q->>S: commit_sealed_batch(leases)
        S->>B: intent NX + batch verify
        S->>B: payload NX
        opt explicit receipts
            S->>B: receipt NX + batch verify
        end
        S-->>Q: ordered ObjectRef[]
        opt persistent READ
            Q->>B: prepare scoped refs
        end
        F->>Q: poll or drain
        Q-->>F: install verified refs
    end
```

| 环节和源码 | 输入 | 处理与输出 |
|---|---|---|
| [append_tail](../../hisparse_onload/private_tail.py) | src、布局、行对、base、mask、exclusive | 检查所有权、有效位和重叠。独占时复用原字节，流完成后输出可读尾页。完整时禁止继续追加 |
| [DeferredSeals](../../hisparse_onload/async_seal.py) | tail、op_id、回调 | 在调用线程建立受限租约。相同父会话、同收据格式的租约才入同一组。单个剩余项走原 commit。组满、达到轮询次数、域变更、反压或 drain 时立即提交 |
| [commit_sealed_batch](../../hisparse_onload/page_store.py) | 同域 1–256 个 open 私有租约 | 按对象身份排序加锁，拒绝重复 (scope, op_id)。逐页生成引用、记录与键。按阶段写、批读比对。成功依输入顺序返回引用并释放窗口。错误由调用方对账和 abort |
| [PullTransport.prepare_scoped](../../hisparse_onload/pull_transport.py) | (store, ref) 序列 | 同一连接合并新增版本的准备，保留逐作用域的访问保护、版本和退役能力。不会把不同授权合成一份全局读权限 |
| 回调和回收 | 组结果、原页实例、读授权 | 校验尺寸、身份与作用域，准备成功后在调用线程替换。作用域退出时等待相关组，先退读授权和缓存，再删私有对象 |

分组没有跨键事务保证。未知回复逐项查询，要求 op_id、长度、摘要以及作用域吻合。任一项无法确认时，整组不向适配器返回成功，队列置为失败，相关租约按状态释放，由原作用域按意图清理残留。其他已成功的组可以已安装。设备排空不明的内存保留隔离。超时不能推断远端没有写入。

**延后的是私有提交和引用替换。** 数据进入满页后继续由本地只读尾页服务；不按计时器忙等，不在同一页上边读边追加。限制同时受页数、可用窗口和窗口四分之一的持有额度约束。超大单页走同步。组不满时以外层 poll 次数限制等待，空闲期间不会自行触发，生命周期边界必须 drain。不要以已入队代替可交接或已持久化。最后一个 token 也按相同语义提交，避免利用测试已知终点跳写。

## 3　哪些工作被实际消除

### 协议与并发

下表以 16 个满页、同一 owner、严格完整性、无失败为例。列中是 SDK 的写入及记录回读调用，未计算额外的连接、内部控制、READ 准备和清理。

| 策略 | 逻辑 NX 键 | 单键写调用 | 多键写调用 | 元数据 get 调用 | 合计 |
|---|---:|---:|---:|---:|---:|
| 旧三键逐页 | 48 | 48 | 0 | 32 | 80 |
| 三键每组 4 页 | 48 | 48 | 0 | 8 | 56 |
| 两键逐页 | 32 | 32 | 0 | 16 | 48 |
| 两键每组 4 页，兼容 NX | 32 | 32 | 0 | 4 | 36 |
| 两键每组 16 页，兼容 NX | 32 | 32 | 0 | 1 | 33 |
| 两键每组 4 页，MultiPublish | 32 | 0 | 8 | 4 | 12 |
| 两键每组 16 页，MultiPublish | 32 | 0 | 2 | 1 | 3 |

- 已有 `HISPARSE_PRIVATE_DATA_RECEIPT=1` 在新建的非持久私有作用域使用独立格式，保留 intent，利用由身份和内容派生的不可变数据对象作收据。丢回复、恢复和交接时仍需检查意图、对象存在性、长度与 owner。省去常规路径上独立 receipt 的写与回读。标准或抽样完整性模式还要确认 data3 内容，单列 `write_confirm_calls/bytes/ns`。不能套用严格模式的调用数，也不能以降低校验强度解释优化收益。此开关对该根会话下新建的私有历史也生效，必须单列历史时间。
- 原生 `SetImmutableBatch` 只在 GIL 外逐键设置。新兼容模式保留单键 NX，独立线程池限制同阶段的并发，合并 intent/receipt 回读。提交池不等待自身队列中的工作。按页先确认意图再写数据，避免竞争失败者留下无法定位的数据。不用全局读写锁。
- [B089 固定 owner 实现](https://github.com/bitianyuan123/yuanrong-datasystem/blob/e4abc8c60d0808ece9b27cb0b581005e8e406cff/src/datasystem/client/object_cache/object_client_impl.cpp)检查禁止跨节点切换及目标 Worker，调用 MultiCreate 和 MultiPublish。其[服务端显式拒绝分布式 Master 的 NX 批发布](https://github.com/bitianyuan123/yuanrong-datasystem/blob/e4abc8c60d0808ece9b27cb0b581005e8e406cff/src/datasystem/worker/object_cache/service/worker_oc_service_multi_publish_impl.cpp#L113)。此部署优先测试兼容模式。[新版固定 owner 实现](https://github.com/bitianyuan123/yuanrong-datasystem/blob/3cc528f1c426a578e22ccb9f16acde42eea6710b/src/datasystem/client/object_cache/object_client_impl.cpp)直接建立指定节点的路由，调用 ProcessTransportMSet，不进入通用失败改投。绑定存在仅说明客户端有该功能，服务端需单测。禁止用无条件覆盖替代 NX。
- MultiPublish 逐阶段发起，仍有创建、复制、提交、元数据一致性与失败处理。它不等价于单个线包。若一组中的远端页属于同一 pull 连接，新授权准备也可从每页一次变为每组一次。旧 a529585 没有这部分开销。

### 尾页内存和测试开关

| 环境变量 | 默认 | 用途 |
|---|---|---|
| `HISPARSE_PRIVATE_TAIL_BYTES` | 0 | 在途尾页预算，覆盖活跃页、已满待提交页及临时 CoW |
| `HISPARSE_ASYNC_SEAL_DEPTH` / `HISPARSE_ASYNC_SEAL_WORKERS` | 0 / 1 | 最多在途页和提交线程。required 还需 `HISPARSE_DIRECT_ASYNC_SEAL=1` |
| `HISPARSE_SEAL_BATCH_PAGES` / `HISPARSE_SEAL_BATCH_POLLS` | 1 / 1 | 组大小不能超过 depth。上限 64 次外层 poll。框架的 poll 次数和 decode 步数没有固定比例 |
| `HISPARSE_SEAL_NX_WORKERS` | 1 | 兼容模式单独的有界线程池，允许 1、2、4、8。对比时记录 CPU、绑核和抢占 |
| `HISPARSE_SEAL_MULTI_PUBLISH` | 0 | 仅多页组启用固定 owner 批发布，与多线程 NX 互斥。服务拒绝时报错 |
| `HISPARSE_SEAL_BORROW` | 0 | 只读借用完整页直到确认或 abort，仍扣窗口预算 |
| `HISPARSE_TAIL_ARENA` | 0 | 1 预分配普通主存，2 预分配 CUDA pinned 主存。支持 off、host、pinned 别名，矩阵用整数 |
| `HISPARSE_REPLAY_SEAL_FENCE` | 0 | 仅回放测试，每个有封页的层末强制排空，对照批提交和隐藏等待 |
| `HISPARSE_SEAL_TRACE_LIMIT` | 0 | 仅分组诊断，最多 4096 组，要求 SDK profile。正式性能轮关闭 |

[预分配实现](../../hisparse_onload/private_tail.py)在 slot 的最后一个导出引用消失后归还空间并合并相邻区域。新分配时清零旧字节，别名和未完成事件必须持有底层分配。pinned 模式预扣整个池的进程锁页预算，额外为其他 staging 和计划保留余量。[write_pinned_rows](../../hisparse_onload/ops.py)按相邻区间合并 D2H，完成后由 CPU 读取或借用，热尾页可从相同槽位 H2D。仍有设备传输和事件等待。它没有把 A 的尾页直接变成 B 的对象，也没有为这些字节建立 URMA MR。DataSystem 的分配与发布协议仍可能复制字节。普通主存预分配会增加空闲区管理及清零成本，应单独验证。

## 4　开发机测量与取舍

[独立探针](../../onload_tests/r9_seal_probe.py)在本机用两个隔离的 B089 Worker、etcd、真实 Python 绑定和客户端测试，合成 16 个独立私有请求，各用同一 op_id、不同内容，单页 4096 B。该探针刻意只复现一次突发的提交宽度，跨作用域数多于现场 4 请求 × 4 层。先创建租约，计时覆盖 commit 到完整确认，不含 D2H、租约预留、事后逐页读取校验、对象清理或 attention。每种配置预热一次、计时 7 次，按固定顺序运行，进程 CPU 只覆盖客户端。各行使用各自 Master 模式的对照。[84 条本机原始数据](r9-seal-loopback.jsonl)均验证 16 个对象并排空窗口。

| Master | 收据、组大小和发布方式 | 提交中位 ms | 进程 CPU 中位 ms |
|---|---|---:|---:|
| 分布式 | 独立收据，逐页 | 147.093 | 60.418 |
| 分布式 | 数据作收据，逐页 | 77.199 | 33.218 |
| 分布式 | 4 页批确认，单线程 NX | 59.942 | 24.145 |
| 分布式 | 4 页批确认，4 线程 NX | 58.036 | 32.225 |
| 分布式 | 16 页批确认，4 线程 NX | 53.383 | 30.739 |
| 单主 | 独立收据，逐页 | 107.920 | 55.381 |
| 单主 | 数据作收据，逐页 | 67.966 | 32.608 |
| 单主 | 4 页批确认，单线程 NX | 47.284 | 22.994 |
| 单主 | 4 页批确认，4 线程 NX | 43.797 | 26.526 |
| 单主 | 16 页批确认，4 线程 NX | 43.006 | 29.565 |
| 单主 | 4 页 MultiPublish | 22.437 | 10.997 |
| 单主 | 16 页 MultiPublish | 9.510 | 4.673 |

在分布式 Master 组，先减收据和合并回读的影响明显。4 页组上再加到 4 线程，中位数仅降低 1.906 ms，CPU 增加 8.080 ms。这一项优先复测单线程，避免为了很小的差值占用框架提交核。16 页组有机会继续减少调用，但更晚才能开始发送。上述样本只能筛选候选，不能证明现场收益、p99 或推荐更换 Master 拓扑。

### 验证范围

- 两版 DataSystem 各完成客户端和 pybind 变更单元的 x86 编译，客户端对象完成 AArch64 Neoverse N2、USE_URMA 交叉编译。B089 实际 Worker 验证分布式拒绝、单主接受、同 op_id 隔离、重复提交、冲突、读回与回收。新版预编译运行库的 ThreadPool 和 HixlTransport ABI 与源码不匹配，未完成真实 Worker 集成。需要同一提交配套编译。
- SDK 测试 B089 132、新版 131 通过，绑定模拟分别 13、14 项。核心仓在两版 SDK 下各 1154 通过、21 跳过；含真实适配器源码的 CPU 双块 vLLM mirror 和 SGLang 双层写入、staged 与模拟 required 增量回放、作用域混用拒绝、回执丢失、部分失败、窗口压力、槽位别名和清零。独立 vLLM 用例 434 通过、2 项预期失败，SGLang 39 通过。现场归档脚本另有 5 项测试。
- 开发机没有 CUDA GPU 和 UB。尚需在现场验证 pinned 直写、URMA 数据面、GPU 可见性、异步队列的持续服务能力与端到端 p99。分组、并发、借用、预分配和数据收据都保持显式启用。现场请先运行[第 5 节](r9-pull-field.md)，按真实 Master 模式选择对照。
