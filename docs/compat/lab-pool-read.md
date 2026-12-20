# DataSystem 共享内存的单边 READ

[现场任务](lab-pool-field-v4.md) · [本机验证](lab-pool-validation.json) · [前一版 Worker 接入](lab-worker-pipeline.md) · [原始采样复核](lab-archive02.md)

## 1　需求与方案取舍

A 根据当前层实际 miss 选行。B 保存 DataSystem 的不可变 C4 页。要求 A 在已授权页上自行发起 READ，B 不为每个缺行批次处理请求，B 也不用把每个新版本复制到专用发送池。A 保持有界的 URMA 目的缓冲和 CUDA 搬运语义。适用于同一信任域的专用测试集群。

现有聚合 WRITE 由 A 选行、B 组装和发送，需把本批的新选择和目的窗口通知 B。当前实现用同步控制请求，B 侧提交、轮询和应答均在其延迟内。WRITE 原语本身没有要求应用使用 RPC，也能另做共享命令队列或预安排推送。但选择依赖当前索引，仍要同步新计划与槽位。READ 将这一决策留在 A。此前 arena READ 已在稳定期省掉逐批控制请求，本次主要消除 B 的源复制，预期收益集中在历史授权、版本更替和内存压力。不能据此预测热读必然提速。

| 路径 | B 读源与生存期 | A 的一次热读 | 成本或局限 |
|---|---|---|---|
| `local` | A 本机 DS 的只读租约 | CPU pack 到本机槽 | 无跨机数据面 |
| `write` + arena | B 复制到发送池，释放对象租约 | 发送计划并等 B WRITE 完成 | 多段源可聚合，仍有控制延迟 |
| `read` + arena | B 每版本复制一次到注册区 | A 发起 READ | 单段便于管理，额外 B 内存及复制 |
| `read` + borrow | B 直接逐对象注册 | A 发起 READ | 注册次数多，现场曾失败 |
| `pool-read` | B 对本机 SDK 的真实 SHM 映射整段或按窗口注册，只读租约固定内容 | A 使用段索引和偏移发起 READ | 无额外 B payload 复制，须限制可读范围和资源 |

B 的授权进程用自己的 URMA context 注册 SDK 映射的原物理页。DataSystem Worker 保有自己的映射和传输上下文。没有跨进程借用其指针、队列、广权限令牌或已注册句柄。若 Worker 也做预注册，同一物理页可能被两次登记，须测设备资源。`pool` 在会话准入时按需注册，尚无跨会话常驻的 Worker 导出服务。A 仍落 DRAM，再由 CUDA 搬运或通过已有 mapped 路径消费，未实现 RH2D。

## 2　组件与时序

```mermaid
sequenceDiagram
    participant W as vLLM Worker
    participant A as A DirectSession
    participant U as A UDMA
    participant B as B Owner
    participant D as B DataSystem
    W->>A: prepare(scope, ObjectRef[])
    A->>B: mTLS prepare(additions)
    B->>D: locations + acquire_scoped_reads
    D-->>B: ReadLease[] + mapping guards
    B->>B: validate + register READ
    B-->>A: segments[] + bindings[]
    A->>A: validate + import + table
    loop 同版本的每个缺行批次
        W->>A: refs + ranges
        A->>U: READ WR chain
        U->>D: DMA from registered SHM
        U-->>A: CQE batch
        A->>W: pinned slot + scatter
        W-->>A: GPU event + release
    end
    W->>A: retire(old)
    A->>B: retire(ticket)
    B->>D: release object lease
    A->>A: unimport
    A->>B: close
    B->>D: deregister + release guards and leases
    B-->>A: remaining = 0
```

图中的 UDMA 直接访问内存。B 的 Worker 不参与这一步的软件分发。元数据仍按对象版本管理，初始 64 页一次 prepare，在 B 按最多 64 个键分组查放置，SDK 依其自身限制批量借读和校验。没有为每个 token 建对象。相同 ObjectRef 已在 A 的表里就跳过 prepare。新版本、退役、准入、关闭、应用写回、完整性校验不在热 READ 的零控制调用承诺内。

| 边界与实现 | 输入 | 处理及输出给下游的字段 |
|---|---|---|
| `Owner._open` / `prepare` | 私有 scope、ObjectRef 的 key、size、digest | 验证版本、大小、所有者独占放置。`acquire_scoped_reads` 返回完整只读视图及释放动作 |
| SDK `ReadLease.shm_region()` | 存活的原生完整只读视图 | 在释放锁内调用 `_ShmRegion`。检查 SHM、头部、数据长度、指针和连续性。返回 `(base,length,offset,guard)`，guard 保持 mmap 对象 |
| `PoolExports.install` | 多个租约、页跨度、存活绑定 | 逐项复核 `view.data == base+offset`，规划不重叠段，预检字节与数量，调用 `register_pool[_slice]`。相同段只注册一次 |
| B → A，协议 3 | 新段 `[id,size,wire]`，逐页 `[ticket,relative_offset,id]` | 只传增量，顺序对应 prepare。`wire` 属于会话机密，含段地址和权限。旧 arena/borrow 保持协议 2 |
| `PoolImports.install` | 描述符、ObjectRef 列表、存活表 | 复核编号、段长、无重叠、预算、边界、递增票号，校验 peer 与 READ 权限。一次 import 得到多页共享的 region。`table[ref] = Binding(ticket, region, offset, size)` |
| `DirectSession.transfer` | refs，`(source_index, object_offset, dst_offset, length)` | 查表，验证范围，批量提交，核对完成和字节，返回 A 的紧凑槽。事件前不得复用 |
| `retire` / `close` | 旧 ref、GPU 完成、已排空的传输 | 失效本地绑定缓存，释放对象租约。共享段保留至会话结束，A 先解除导入，B 后注销再释放映射 |

## 3　地址、权限与容量设计

```text
logical row p -> page = p // 64, row = p % 64
C4 payload    -> value [576*row, +576)   scale [36864+8*row, +8)
                 padding [37376, 37440)
lease_start   = mapping.base + payload_offset
binding.off   = lease_start - registered_start
src           = registered_start + binding.off + object_offset
dst           = A.slab + slot_offset + dst_offset
```

逻辑行、对象、注册窗口、线上的连续 READ 范围分别寻址。精确模式仅搬有效片段，区间合并由另一个策略控制。第 2 步 108 行、28 页，选中 63,072 B。整页物化 1,048,320 B 时放大约 16.62 倍。B 整页校验和预注册的覆盖范围均不计入线上 payload。当前设备路径在一个 READ WR 中使用连续远端源，离散远端区间组成多个 WR，链式 post 减少提交，批量 poll 减少查询，逐 WR 检查 CQE。不能把 poll 批量等同于免完成通知。

`pool_isolated=true` 仅表达部署方确认。相邻对象、头部、空闲区域也可能在段内，单个 ticket 的软件失效不能硬件撤销整段。必须使用整个地址范围可信的专用 Worker、隔离设备网络、双向 TLS、独占控制端口和获准凭据。禁止跨租户、借用既有生产池、绕过 VMA 权限或在日志中记录地址、票据和令牌。跨租户推广需要 Worker 按信任域分配分区、可撤销权限和故障隔离证明。

- `pool_bytes` 是单会话注册预算，按操作系统页逐段向上取整。`max_pages` 分别限制活跃页数与会话累计段数。多会话需要在部署侧合计，预算不会自动跨进程协调。
- `pool_chunk_bytes=0` 整段注册。正值要求不超过预算并按 OS 页对齐。按相对于映射起点的窗口向外覆盖整个对象，同批相邻窗口合并。末段截到 SDK 提供的真实长度，绝不扩展到下一个映射。以后完全落在旧段的对象可直接复用。
- 每个绑定只含一个段。若增量对象跨越已导出的段边界，拒绝该批并保留旧版本。停止该组，排空后用新会话重新测更大窗口或整段。没有重叠登记、跨段拼接或复制降级。未分配的新增段在预算检查后才注册，注册或导入部分失败时逆序释放。
- `ReadLease` 固定物理内容，guard 仅固定映射。对象退役后可由 DS 回收复用，段本身到 close 才注销。不得利用旧票据、断网、超时或 TTL 推断已完成。未知的在途访问、解除登记失败和失联会话进入隔离，需人工或现场规程确认硬件排空。未实现断连后的自动安全恢复。

## 4　验证与性能判定

本机采用 B089 两个真实 Worker、真实 SHM、mTLS、模拟 URMA、CPU scatter、Lab Worker 回放和 Torch 参考 attention。[结构化数据](lab-pool-validation.json)记录每组输入、摘要、计数和限制。两份 SDK 都已编译变更涉及的原生绑定。主线旧预编译库缺少匹配符号，未做主线真实 Worker 验收。

首次整段试验的 2 GiB 预算被拒绝。独立模拟测得 16 段的原始长度合计 2,753,184,160 B，按 4 KiB 计费 2,753,232,896 B，仅 64 页历史载荷为 2,396,160 B。按 2 MiB 注册窗口的样本覆盖 33,554,432 B。以上是 SDK 范围和注册请求的字节统计，真实物理锁页、IOMMU 占用、带宽和时延留待实机。现场先用预算允许的窗口，禁止为追求通过盲目上调整段额度。

`source_accounting.initial_ns` 与 `incremental_ns` 分离历史与增量。`owner_scope + owner_location + owner_lease = owner_acquire`。`owner_copy` 或 `pool_resolve + pool_register` 包含在 `owner_install` 内。`prepare_rpc` 覆盖 B 工作和控制往返，A 的 `pool_import` 包含在 `install` 内。不能把嵌套阶段重复相加。比较稳定期、追加步、历史准备、退役和排空，并分别报告 B 内容租约、注册范围及进程内存。保留 arena READ 作为独立基线。只有真实设备的正确性、生命周期、资源和配对结果同时满足要求后才考虑默认启用。

### 本机 128 步的可核对结果

16 组结果的输出摘要均为 `9556d522…`，同步组每次 288 个键、4 行封存组每次 216 个键，回收后残留均为零。下表选同一远端逻辑 owner、同步提交、相同选择轨迹，均为 CPU 模拟提交计数。

| 传输与源 | 每批控制请求合计 | B 额外源复制 B | WR | post | 数据面 B |
|---|---:|---:|---:|---:|---:|
| WRITE，arena，exact | 161 | 3,594,240 | 4,103 | 292 | 8,254,256 |
| READ，arena，exact | 0 | 3,594,240 | 23,975 | 1,583 | 8,254,256 |
| READ，pool，exact | 0 | 0 | 23,975 | 1,583 | 8,254,256 |
| READ，pool，adaptive | 0 | 0 | 16,810 | 1,127 | 8,645,928 |

同一计划下，READ exact 使用的 WR 数约为聚合 WRITE 的 5.84 倍，可能把瓶颈转移到提交和轮询。adaptive 比 READ exact 减少约 29.9% 的 WR，多搬约 4.75% 的字节。哪个组合更快需要实机配对测试。512 KiB 窗口在该批次也只注册 16 段，覆盖 8 MiB。此组分配位置碰巧集中，更长会话可能产生更多段、更多未命中或跨边界拒绝，现场需要同时记录窗口大小和真实分配散布。
