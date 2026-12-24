# 4+1 视图 · HiSparse 如何使用 DataSystem

**版本说明**　本文固定在 NR 基线。已实现的 P/D 方案见[本轮设计](pd-runtime.md)与[现场复核](pd-results.md)。

长上下文并发时，GPU 热槽和本机 DRAM 能容纳的 KV 远少于全部请求的历史。框架保留逻辑页表与近期使用的行，DataSystem 管理已提交的对象。每次 attention 前只补齐该层真正缺失的行。验收同时考察**同一步数据正确、本机内存峰值、持续解码吞吐、请求全程时延**。

以下分析采用 [B089 与主线的固定提交](README.md)。A 是推理机，B 是持有对象的机器，Master 负责对象目录。两条原生 READ 都先写 A 的 DRAM，再由 GPU 取数。本版没有独立 owner 或 issuer 进程。物理 URMA 与 GPU 联跑仍待验收，[现场数据](performance.md)按历史版本列出。

[沿一条请求读完 128 步](request-128.md)覆盖句柄、首次绑定、逐层查表、RPC 与写回。[P/D 分离](pd-handoff.md)单列原生能力、当前缺口和拟议协议。其余章节供按类、算子和 RPC 入口复核。

## 逻辑视图 · 请求、源页与读授权

推理请求的计算进度和页表保存在框架。新请求用输入 token 与模型配置查找可复用前缀，剩余部分由 prefill 建立。DataSystem 按键保存公共清单与已提交的数据对象。普通 decode 直接沿用本机请求状态，原进程丢失后没有按 `request_id` 恢复整份 KV 的入口。可选的 SGLang P/D 快照只覆盖交接时的 prompt。

框架决定“要读哪一行、填到哪个槽”，共享运行库将行号转换为对象内字节区间，SDK 校验作用域并组织批量读取，持有对象的 Worker 固定源内存。下面保留与读取直接相关的类、成员和方法，省略类型限定与可选参数。

```mermaid
classDiagram
  direction TB
  class SourceLayer {
    +dict pages
    +prepare_misses(rows, req_id_per_token, state_indices)
    +gather(destination,pairs)
  }
  class Page {
    +ref
    +int valid
    +int users
  }
  class RequestPages {
    +dict pages
    +int length
  }
  class ObjectRef {
    +str key
    +int size
    +str digest
    +bool durable
  }
  class PageTransfer {
    +gather_batch(items)
    +write(op_id,src_tensor,src_layout,dst_layout,pairs,size)
  }
  class HiSparseStore {
    +resolve_snapshot(page_keys)
    +acquire_read(ref)
    +acquire_scoped_sparse_reads(items)
    +begin_write(op_id,size)
    +commit(write)
  }
  class ReadLease {
    +view
    +ranges
    +release()
  }
  SourceLayer "1" --> "*" Page : pages[block]
  Page --> ObjectRef : ref
  Page --> PageTransfer : transfer
  RequestPages --> ObjectRef : pages[layer,page][1]
  RequestPages --> PageTransfer : pages[layer,page][0]
  PageTransfer --> HiSparseStore : store
  HiSparseStore ..> ReadLease : acquire_read
  HiSparseStore ..> ObjectRef : commit
```

图中取已提交的 KV 对象。未封存时 `ref` 还可以指向 `PrivateTail`。vLLM 的一个 `Page` 可被多个块引用。SGLang 的 `RequestPages` 按请求隔离。两者都保留读写所属的 `transfer`，用于校验作用域和选择传输配置。

| 逻辑边界 | 输入 | 处理 | 对下一层的保证 |
|---|---|---|---|
| 前缀 | token 序列、兼容身份、完整页范围 | `resolve_snapshot` 查清单，`retain` 持有依赖 | 角色名映射到 `ObjectRef`，尚未得到可解引用的地址 |
| 驻留 | 本步 top-k、请求槽、块表、热槽标签 | 解析可直读设备行，匹配热槽，导出有效缺行 | attention 索引和待搬移源、目的行。执行前仍需等数据就绪 |
| 读授权 | `ObjectRef.key`、租户、会话 | B 校验对象并固定分配，返回 `NativeReadGrantPb` | 持有者可在授权有效期内构造 READ，不保证行已在 A |
| 批次读 | `(key, offset, size)` 序列 | 读取、核对完成，按对象切出 `ReadLease.view` | 本次视图和 `ranges` 可用，最后一个使用者归还后失效 |
| 写入 | 新行、旧引用、页内偏移 | `write_blocks` 完成后提交或保持私有尾页 | 页表更新后同请求可读。联合前缀另需发布完整角色集合 |

## 进程视图 · 控制请求与数据移动

```mermaid
flowchart TB
  Q["vLLM Scheduler"] -->|"build_connector_meta · prefix_loads / row_mirrors"| F["模型执行进程"]
  F -->|"gather_scoped(reads)"| C["进程内 PageTransfer + DS SDK"]
  C -->|"worker · Get(READ)"| A["A Worker"]
  A -->|"冷键 · QueryMeta(ids)"| M["Master"]
  M -->|"QueryMetaInfoPb.address / meta.version"| A
  A -->|"BatchGetObjectRemote · BIND"| B["B Worker"]
  C -->|"client 冷键 · Get(BIND)"| B
  B -.->|"grants[] → state.bindings[K]"| A
  B -.->|"grants[] → nativeReader_.bindings[k]"| C
```

图中“冷键”专指本读会话尚未绑定的对象键，与访问热度和 HBM 是否命中无关。这里仅画**控制调用和授权返回**。上方调度命令以 vLLM 为例。SGLang 在本地由 `ScheduleBatch` 和 `DataSystemCoordinator` 管理请求状态。下方的 `worker`、`client` 是互斥配置，B 在绑定时参与对象服务调用。每个被选区间的数据流见部署视图。

| 执行位置 | 串行化与并发 | 何时允许复用 |
|---|---|---|
| 调度、模型执行与 GPU | 请求分配与执行反馈分离。计算流、搬移流以 event 排序 | 当前计划的状态槽仍属于请求，且本层数据已就绪 |
| 进程内 SDK | `_ReadPool._pending` 合并在途计划，C++ `Session.mutex` 串行化同一读会话。pybind 在底层调用期间释放 GIL | 最后用户归还窗口，DMA 完成不明则隔离目的区 |
| A 与 B Worker | A 的代理会话表、每会话互斥与 B 的导出表分别持锁 | 读取完成可交接目的窗口。B 的源分配持续到独立的 RELEASE |
| Master | 按键分片，访问器保护目录项，引用与对象版本分别处理 | 单键结果不能作为跨页事务的确认。联合清单另有发布规则 |

## 开发视图 · 仓库与调用方向

```mermaid
flowchart TB
  V["vLLM · SourceLayer"] -->|"gather(destination,pairs)"| H["batch_groups.gather_scoped"]
  S["SGLang · DataSystemPageSource"] -->|"gather(requests,plan,layer)"| H
  H -->|"_gather_scoped_chunk / gather_batch"| T["onload_tests · PageTransfer"]
  T -->|"acquire_staged → _fetch"| K["yr.datasystem · HiSparseStore"]
  K -->|"_native_batch → native_read_intervals"| C["KVClient + pybind"]
  C -->|"NativeIntervals → ReadNativeIntervals"| D["DS · ObjectClientImpl"]
  T -->|"_copy_group → gather_registered"| G["CUDA · hisparse_copy_registered"]
```

| 仓库 | 入口与职责 | 不应承担的职责 |
|---|---|---|
| vLLM | `open_source_pool → PageSourcePool.bind_layer` 绑定逻辑层。`PrefixScheduler` 与 `PrefixWorker` 分担匹配和导入 | 源块号不携带远端虚拟地址 |
| SGLang | `coordinator_factory` 选择协调器，`DataSystemPageSource` 管理每请求每层的引用 | 逻辑 host 行号不能当作 pinned 指针 |
| onload_tests | `hisparse_onload` 是框架与 SDK 共用的布局、传输编排和算子库 | 不选举数据副本，不持有 Master 目录 |
| DataSystem | SDK、Worker 和 Master 负责对象、分布式引用、物理授权和传输 | 不解释模型的 top-k、压缩规则和 attention 索引 |
| hisparse-lab | `scripts/native_read.py` 以轨迹驱动两个页源，核对结果 | 不在生产调用链内。回放未执行调度器、模型驻留内核和 attention |

## 部署视图 · B 原池到 A 的 HBM

```mermaid
flowchart TB
  subgraph B["B · DataSystem Worker"]
    O["ObjectTable[K]"] -->|"packed::Pin → ShmUnit"| P["已注册对象原分配"]
  end
  subgraph A["A · 推理机"]
    W["Worker · SHM 窗口"] -->|"SetShmObjectBuffer → GetReadMapping"| L["推理进程 · ReadLease.view"]
    D["Client · BufferHandle"] -->|"NativeReadPage.data → _IntervalSlice"| L
    L -->|"gather_registered → ticket.wait"| G["GPU · 热槽"]
    L -->|"gather_packed / gather_rows → wait"| G
  end
  P ==>|"worker · UrmaReadRanges → dest.GetPointer + meta"| W
  P ==>|"client · UrmaReadRanges → slot.GetPointer"| D
```

粗线是 DMA 字节方向，READ 的提交方在 A。B 的虚拟地址仅供已导入对应段的端点使用。两条 GPU 边分别表示已注册映射和其他搬移路径。普通 `off` 本地对象还可走 `packed::Copy` 或整对象 SHM，详见[批量寻址](topk.md)。Master 的逻辑角色可与 Worker 同进程，图中数据不经 Master 转发。

## 场景视图 · 从准入到释放

```mermaid
flowchart LR
  Q["调度端"] -->|"PrefixScheduler.match"| U(["匹配连续前缀"])
  F["执行端"] -->|"PrefixWorker.load"| I(["导入索引并绑定源页"])
  F -->|"prepare_misses / export_miss_plan"| R(["补齐本层缺行"])
  F -->|"mirror / append"| W(["保存新增 KV"])
  F -->|"PrefixWorker.flush / _publish_page"| P(["发布完整前缀"])
  X["引擎关闭或预算轮换"] -->|"CloseNativeSession"| Z(["撤销物理授权"])
  U -->|"resolve(page_keys)"| K["DS SDK"]
  I -->|"resolve_snapshot → retain"| K
  R -->|"acquire_scoped_sparse_reads"| K
  W -->|"begin_write → commit"| K
  P -->|"PrefixCandidate.publish"| K
  Z -->|"NativeReadRpc · CLOSE / RELEASE"| K
```

| 场景 | 完成判据 | 缺失或异常 |
|---|---|---|
| 首次准入 | 请求已有计算长度明确。符合条件时按完整单位查询前缀，剩余 prompt 交给 prefill | 无候选或零命中时从已知进度计算，无需预先创建 DS 请求记录 |
| 共同前缀 | 所有角色已发布，绑定后依赖复核成功，连续历史一致 | 遇缺口停止扩展。冲突或导入失败不把结果交给 attention |
| 当层补行 | 全部需消费的物理行已在设备就绪 | 禁止使用部分结果。完成未知时保留相关资源 |
| 新增行 | 私有尾页该位已完成，或已确认对象已替换到页表 | 提交状态不明要查询或排空。私有完成不触发公共前缀可见 |
| 结束或抢占 | 活跃读写、页表引用和物理授权各自完成对应回收 | 逻辑引用归零不能证明 DMA 已停止 |

建议先读[一次 128 步请求](request-128.md)和[跨进程交接边界](pd-handoff.md)。查阅细节可按[元数据与索引](catalog.md)、[一批 top-k 的物理寻址](topk.md)、[多轮 decode 调用链](decode.md)。各仓修改、配置开关、模型限制与未解决的安全边界单列在[实现范围](implementation.md)。
