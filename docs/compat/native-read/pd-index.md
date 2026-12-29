# P/D 交接后的常驻页表与批量读授权

**BW18 接续 BW17**　[下一轮计划](bw18-next.md) · [结论判据与研发设计](bw18-design.md) · [现场证据复核](bw18-audit.md) · [UMMU 映射](bw18-mapping.md) · [整池与 NUMA](bw18-pool.md) · [共同验收](bw18-field.md) · [光站](bw18-optical.md) · [电站](bw18-electric.md) · [应用分段](bw18-application.md)

[最新双机 512 周期、紧凑提交与实测范围](pd-adaptive-results.md) · [B089 复测步骤](field.md)

## 1　设计目标与实测范围

在 D 端，前缀匹配、请求交接和物理授权属于准入。一次 forward 选出冷行之后，主机只需给出缺行矩阵、目标张量布局和本批涉及的表。对已安装的历史页，**Python 每批不再逐页查找引用、校验切片、生成父键列表或管理在途计数**。vLLM 每层选一张表，SGLang 按本批去重后的请求槽和层选表。框架依然持有逻辑引用。DataSystem 仍负责对象生存期和物理授权。

开发机 B089 4×64 对照中，每批 CPU p50 从两轮平均 669.1 µs 下降至 314.4 µs。此前的 667.5 µs 是同种内存替身得到的上一轮结果。每次读取 149,504 B，计时从已有缺行矩阵到 DRAM 租约就绪。网络和 GPU 未参与。详见 [分段证据与版本](pd-results.md)。本轮没有改变分布式票据、HSP4 格式、Worker 传输协议或 GPU 算子。

| 执行点 | 旧版 native_rows | 启用 indexed |
|---|---|---|
| P/D 导入 | 生成框架页表，按配置预绑父对象 | 同时按页登记已获准的切片，在 C++ 保存压缩索引 |
| 选择一批缺行 | `SelectNativeRows → selection.pages` 回 Python 调框架 lookup | `PlanIndexedRows → Select → Lookup` 持有 C++ 快照 |
| 授权与合并 | Python 遍历各层页、验权并拼装 keys/slices，C++ 合并 | C++ 核对选中位、撤权位、域和父对象，按物理键合并区间 |
| 读与完成 | SDK 返回一份 `ReadLease` | 复用同一个窗口和租约接口，释放时 C++ 归还本批父对象引用 |
| 页变更 | 更新框架页表 | 仅同步新页、尾页、CoW、别名和删除位置 |

## 2　从请求到 128 步 decode

`HiSparseStore.publish_request(ticket, entries, metadata)` 将逻辑目录和对象清单发布到 DS。D 调 `claim_request` 和 `adopt` 校验票据、模型与分片约束，取得只读引用。`native_read_prebind=all` 的 PREPARE 只在容量足够、授权有效时免除后续首次触页 BIND。一次索引安装没有权限绕过 BIND，也不会增加一份远端授权。

```mermaid
sequenceDiagram
    participant P as Prefill
    participant F as Decode Worker
    participant S as HiSparseStore
    participant I as C++ Table
    participant C as DS Client
    participant A as A Worker
    participant B as B Worker
    P->>S: publish_request(ticket, entries, metadata)
    F->>S: claim_request(ticket, claimant) / adopt()
    S->>C: prepare_native_reads(keys)
    C->>A: PREPARE / BIND
    A->>B: BIND(parent keys)
    S-->>F: shards + adoption
    F->>I: install_page / index_pages → set(page, grant, offset, valid)
    loop step 1..128 × layer group
        F->>S: acquire_indexed_rows(rows, indexes, layouts, bounds)
        S->>I: Select / Snapshot / Build
        I-->>S: Indexed(plan, grants, tails)
        S->>C: ReadIndexedRows(mode, batch)
        alt worker
            C->>A: NativeReadRpc(READ)
            A->>B: URMA READ
            A-->>C: SHM window
        else client with live binding
            C->>B: URMA READ
        end
        C-->>S: NativeReadPage
        S-->>F: ReadLease(view, spans)
        F->>F: gather_rows / wait
        F->>I: ReadLease.release → Indexed.Release
        F->>F: gather local tails / attention
        F->>I: append / CoW / seal → set or erase
    end
    F->>S: close / drain / release grants
```

图中按有历史缺行的批次展开。零缺行直接使用热槽。混合批在提交前检查尾页，在历史行搬移后按本地尾页补齐。实际 `ReadLease.release` 在最后一次读取源窗口的搬移完成后即可执行，通常早于 attention。写回以框架的 mirror 或 append 位置为准，不能从图推断它与 attention 的固定先后。物理预绑定与异步提交是否奏效必须查计数器。

### 框架调用与增量更新

| 源文件与调用 | 读取或安装的字段 | 生效条件与变更 |
|---|---|---|
| vLLM `vllm/v1/hisparse/request_handoff.py` 的 `install / _prepare`，`external_source.SourceLayer.install_page` | `pages[block] → Page(ref, transfer, valid, users, …)` | 用实际源 block，槽号为 0。源行已含 block 编号。每层各自持表，不能把请求相对页号当成物理 block |
| `SourceLayer._write / _replace / _finish_seal` | 新 ref、有效行位图、共享 Page 的别名 | 先更新权威表。CoW 只改目标 block。封页完成后只替换仍指向同一 Page 的槽。`users` 归零后保留原有延迟回收 |
| SGLang `hisparse_datasystem_handoff._confirm` 与 `DataSystemCoordinator` 准入 | `RequestPages.pages[(layer,page)]`、`length`、`row_indexes[layer]` | `prepare_indexes` 建表。每次 `append` 只登记改动项。封页回调须核对当前 tail 身份，再替换 ref。释放请求清表 |
| vLLM `SourceLayer._gather → _try_native_rows` | `[source_row,dst_row]` 数组、同一计划的多层目标 | 要求 `require_valid`、原生数组路径和最小缺行数。适配器补 slot=0 |
| SGLang `DataSystemPageSource.gather → _try_native_rows` | `[slot,source_row,dst_row]`，`requests[slot]` | 按当前批的不同 slot 取表，不扫描所有活动请求。slot 复用后只能使用新请求的表 |

共同入口为 `hisparse_onload/bridge.py::PageTransfer.try_native_rows → row_batch.gather → _indexed`。索引里的 `PrivateTail` 只占本地标记，Python 引用仅保留在 `RowIndex.tails`。`prepare_local` 处理真正被选中的尾页，检查掩码和当前写作用域。尾页尚未 commit 时无 DS 地址。异步封页的提交结果就绪后，替换对应的本地标记。纯尾页、跨层冷热归属不一致和不支持的布局可在提交前返回旧路径。

## 3　C++ 数据结构、字段和调用契约

`src/datasystem/common/object_cache/native_row_index.h` 的 `Domain` 由一个 SDK `_ReadPool` 共享。表受该域保护，只存逻辑偏移和授权引用。远端地址、注册句柄、连接与失效恢复仍属于 `ObjectClientImpl` 的 native reader。跨作用域共享物理键时，可以合并传输，但不得合并两份独立的授权生命周期。

```mermaid
classDiagram
    Domain "1" <-- "*" Scope : domain
    Scope "1" <-- "*" Grant : scope
    Domain "1" <-- "*" Table : domain
    Table "1" *-- "*" Chunk : page / 64
    Chunk --> Entry : page % 64
    Entry --> Grant : shared_ptr
    Indexed --> Grant : pinned
    Indexed --> Plan : plan
    class Scope {
        bool closed
        size_t active
        Close()
    }
    class Grant {
        string key
        uint64 size
        uint64 pageBytes
        bitset live
        Revoke(offset)
        Retire()
    }
    class Entry {
        uint64 offset
        uint64 mask
    }
    class Table {
        Set()
        Erase()
        Clear()
    }
    class Indexed {
        Snapshot()
        Release()
    }
```

| 输入 → API | 处理及约束 | 输出 → 使用者 |
|---|---|---|
| `store.new_row_index(page_rows)` | 同一 staged 客户端和读窗口共享 Domain，每个逻辑表独立创建 Table | `_RowIndex`，由框架层或请求持有 |
| `set(page_id, owner, ref, valid_mask)` | SDK 的 owner 是 store 或 adoption。适配层的 owner 是 PageTransfer，取其 `.store`。`_check_read_scope`、`_check_ref` 校验显式授权。`_GrantedStore` 按父键和页长区分，私有写域按 op_id 区分 | `Table.Set(page,grant,offset,mask)`。独立页 offset=0。切片用 `PageSlice.offset`。未授权兄弟页不可访问 |
| `PlanIndexedRows(domain, rows, layers, source, target, bounds, capacity)` | 复制连续 int64 矩阵快照后释放 GIL。拒绝非法行、冲突目标、跨域和越界。按层选表、快照、去重、固定父对象。解锁后排序合并 | `Indexed.plan` 保存 keys、ranges、sizes、spans、size、copied。只有本地尾页的行对会返回 Python |
| `ReadIndexedRows(mode,batch)` | `ReadNativeRows → ObjectClientImpl::ReadNativeIntervals`。代理走 `NativeReadRpc(READ)`，直读走 `PullNativeRanges`。校验每个父键完成长度 | `NativeReadPage` 持有 Window，经只读 memoryview 交给 ReadLease。`spans` 是紧凑源偏移、目标偏移和字节数的 int64 三元组 |
| `ReadLease.release()` | `_ReadPool._drop → Indexed.Release`。一次归还窗口和本批所有授权引用 | 不触发每页远端释放，已有物理授权继续服务后续批次 |

**两个 64 含义不同。** 表块宽度固定为 64 个逻辑页，页内的行数由布局指定，当前索引支持 1–64 行。C++ `unordered_map` 按 `page/64` 定位块。连续且授权、掩码一致时用一个基址、锚点和存在位图表示，任意缺口均需检查存在位。离散 CoW、尾页或多个父对象落在同块时，仅该块展开为 64 个 Entry。整块清空即回收。单个父对象最多 1,024 页，`Grant.live` 逐切片登记，未因整池 URMA 注册扩大访问范围。

```text
(slot, logical, dst) → (page, row) = divmod(logical, src.rows)
layers[layer][slot] → Table.FindLocked(page) → (grant, offset, mask)
mask & (1 << row)  AND  grant.live[offset / pageBytes]  AND  !scope.closed
C4 value → (grant.key, offset + row * 576,         576)
C4 scale → (grant.key, offset + 36864 + row * 8,    8)
Compact(key, offset) → ranges + spans → Window.data + span[0] → dst_base + span[1]
```

每页 37,440 B，末尾 64 B 填充不参与选行。只合并相接或重叠的源区间。重复源行可散写多个目标，`plan.size` 统计实际取数，`plan.copied` 计目标有效字节。现有上限为每键 256 个区间、10,000 段和 64 MiB 窗口。超过限制在 I/O 前返回，不能用整页读取冒充精准读取。

## 4　并发、回收和异常

- 框架沿用 Worker 的逻辑表写入顺序。C++ 域锁只保护表项、切片活性、在途引用和关闭状态。私有写域先取 SDK 作用域锁再取域锁。C++ 不在域锁内回调 Python，不带锁排序、发 RPC、等 CQE 或等 GPU。
- 快照全量通过后，每个不同 Grant 增加一次在途引用。相同父键不同授权分别计数。已有批次保留选中时的偏移和父对象。后续槽替换只影响新批次。`Scope.active` 是在途父授权数，不等于批次数或 WR 数。
- 非末切片删除先撤销该位，既有快照可读完。最后一片和独立页必须先 `retire`。有活动读时返回 `BufferError`，由原回收队列重试。删除中断时禁止新索引再次登记该对象。移交、拒绝、关闭和离线清理必须先关闭原作用域。失败重试不得复活旧令牌。
- 计划无法覆盖、尾页准备拒绝、窗口不足和建表失败可以在提交前走安全路径。旧路径仍检查作用域，撤权不得变成可读。提交后失败直接抛错。GPU 排空状态未知时保留原租约并隔离，不能回收后再次提交。
- 物理 READ 仍受会话容量、绑定代际、节点故障和原生恢复协议制约。`client` 在授权有效时没有逐批本地 READ RPC，`worker` 每批仍有一次代理 RPC。物理授权失效、首次未预绑页和封页需要按协议重新处理。没有引入第二套分布式锁或独立服务。

## 5　启用和验证

在标准完整性、staged、exact、作用域合批、无二级缓存、无 Python 分片且使用新 SDK 和绑定时，设置 `HISPARSE_NATIVE_ROWS=required` 与 `HISPARSE_NATIVE_INDEX=required`。索引默认关闭。`required` 检查构造能力，实际是否执行必须核对 `read_index_batches`，现场脚本额外拒绝静默退回。`HISPARSE_NATIVE_ROWS_MIN` 默认 8，边界测试设 1。列表输入、严格校验、超出 64 行的页、纯本地尾页等不保证命中。关闭索引保持原生行计划可直接回滚。

尚未消除的开销包括框架导出缺行矩阵、按请求与层选择表、单批 Python 读窗口和 ReadLease、C++ 源区间排序、传输及 GPU 完成等待。C++ 读索引没有取代框架的共享页引用、请求元数据或 Python 写回控制。首次逐页授权成本需单列。现场配对、失效注入和系统剖析见 [B089 任务](field.md)。
