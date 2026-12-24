# R9 私有 decode 追加窗口与 B 端封页

A 提交新增 KV 的 URMA WRITE，B 持有专用 DRAM。租约有效期内，新行仅对同一请求可见。A 端看到成功的传输完成并满足远端可见性约束后，才能推进连续有效长度。一次传输完成、一个不可变对象提交成功、跨请求发布前缀是三个不同事件。本路径不发布共享 manifest。

## 使用范围

| 配置 | B 端行为 | 能保证的边界 |
|---|---|---|
| `HISPARSE_APPEND_MODE=private` | 验证会话后分配 DRAM，回收前可核验有效前缀 | 仅在本次请求的租约内读写，无 DataSystem 对象提交或恢复承诺 |
| `HISPARSE_APPEND_MODE=owner` | B 新建 D1 私有请求，按冻结范围在本地提交对象，退役时删除 | 仅已确认的范围有私有对象，尾段需额外封存。worker 或进程丢失时不保证恢复 |

D1 是私有请求的易失对象格式，用内容绑定的身份确认提交。启用前在创建 `HiSparseStore` 的进程中设置 `HISPARSE_PRIVATE_DATA_RECEIPT=1`。绑定写入要求 `durable=False`、固定的 `expected_owner_id`、`integrity_mode="standard"`，且必须由新建的 `private_request()` 独占写入。恢复旧 secret 的句柄不能参与绑定写入。B 在 owner 模式创建自己的请求，并通过会话映射 A 的 scope，无需传输 A 的 secret。对持久化、跨请求前缀复用或进程故障接管有要求时，继续使用原有对象提交和发布路径。

## 准入、授权与可见性

1. B 将专用、连续、可写的字节区交给 `PrivateAppendArena(buffer, slot_bytes=...)`。总长度应为槽大小的整数倍。该类管理内存切片，不做硬件注册。禁止向对端开放 DataSystem 已封存对象、Worker SHM 或其他租约的写权限。
2. `AppendOwner` 验证会话、单写者及 scope 权限后调用 `arena.reserve(scope, nbytes)`。同一 arena 中的同一 scope 只能持有一个租约。分配时清零本次授权区，容量不足时拒绝准入。按页取整后的整个区间归该租约独占，逻辑长度 `logical_bytes` 不含对齐填充。
3. `lease.offset` 相对整块内存，`lease.size` 是该租约的授权容量。`lease.view`、WRITE/READ 及 `seal` 的偏移均从该租约起点计算。provider 必须约束硬件可访问范围，按会话、scope、generation 限制授权。只检查 Python 切片或 generation 无法阻止旧 DMA。新进程需重新建立会话和授权。
4. A 保持源缓冲有效至传输完成，只在此前的所有步骤均已完成且可读后推进有效长度。缺行、部分成功、超时和可见性不明均禁止推进。读范围不能超过连续有效前缀。提交给 B 封存的字节从冻结起不得再被任何别名修改。

## 封存、确认和重试

`lease.seal(store, [(logical_id, offset, size), ...], generation=...)` 校验世代、写入者及连续前缀，在 B 端借用只读切片。SDK 转调 `store.commit_append_batch([(logical_id, frozen_view), ...])`，按输入顺序返回 `list[ObjectRef]`。后者也可由实际持有 D1 写权限和冻结副本的进程独立调用。两者均为同步 SDK 接口，异步排队和背压由上层负责。

- 每批 1～256 个不同逻辑 ID，所有冻结视图合计须满足共享 `window_bytes` 预算。SDK 在发起 I/O 前把逻辑 ID、长度、内容摘要绑定的操作 ID 记入该请求的内存账本。同 ID 更换内容会被拒绝。绑定写入省去单独的 intent，仍然需要不可变写入、读取确认和内容校验。
- 仅当批量提交多个对象、启用 `HISPARSE_SEAL_MULTI_PUBLISH=1` 且固定 owner 客户端支持 `set_immutable_group` 时，才使用一次分组写入。当前 `AppendOwner` 每次 seal 提交一个连续段，每段可以覆盖多步多层。不要把 SDK 批量能力计为现场已合并的 RPC。
- SDK 遇到可能丢失应答的异常时通过 `query_commits` 逐项核对长度、owner、内容和身份。仅当全部确认才返回成功。缺失项、冲突或权限拒绝不能推进封存位置。重试未确认的 SDK 批次须沿用原有范围、ID、顺序和字节。部分成功的对象继续受同一请求账本管理。内存账本无法在进程崩溃后自行恢复。
- 传输完成未知和 SDK 应答丢失需要分别处理。控制连接中断后，不能据 SDK 的幂等性推断 DMA 已结束，也不能推断 B 未收到 seal。无法确认旧会话时，停止提交，走隔离和排空流程。

## 退役和故障处理

正常结束先停止发新任务，等待 A 端所有读写和封存任务完成。owner 模式须确认尾段已封存。随后撤销访问权限，排空所有引用，关闭 B 的传输窗口和私有请求，再调用 `lease.close(generation=g, drained=True)`。私有请求的 `close(batch_size=1..500)` 依据操作账本回收成功和部分成功的对象，有活动访问时拒绝关闭。清理失败时保留原请求并重试。

断线、CQE 超时或撤销失败时，`lease.close(generation=g, drained=False)` 抛出 `BufferError` 并隔离窗口。保留注册、底层内存、会话及租约，直至能证明对端权限已撤销且所有 DMA 已排空。禁止根据超时、断开 TCP 或增加 generation 直接复用。无外部排空证明时，`AppendOwner.disconnect(fenced=False)` 保留隔离槽。只有完成隔离和排空后才能传入 `fenced=True`。任何租约仍存活时 `arena.close()` 均拒绝释放内存。

## 现场检查

- 按请求记录 `arena.stats()` 中的 `reservations`、`releases`、`live_leases`、`live_bytes`、`peak_bytes`、`quarantined_slots` 和 `quarantined_bytes`。live 包含隔离槽。授权字节数与常驻整池容量 `capacity_bytes` 分开报告。正常批次结束后预约数等于释放数，活跃和隔离数均归零。
- 分开记录 WRITE 提交与完成、可见前缀等待、封存排队、控制往返、B 端提交和最终排空。开启 SDK 统计时记录 `write_confirm_calls`、`write_confirm_bytes`、`write_confirm_ns`、`append_reconciled_batches`、`append_reconciled_objects`。避免将后台提交耗时直接累加到前台等待，分别报告持续 decode 和请求全生命周期。
- 在各自的 DataSystem 虚拟环境中确认 `yr.datasystem.hisparse.__file__` 指向待测版本，再从对应仓库根目录执行 `python3 -m pytest -q tests/python/test_hisparse.py -k PrivateAppendTest`。用例覆盖授权范围、陈旧世代、排空、封存冲突、应答丢失、批次部分成功、权限拒绝及回收。CPU 模拟不能证明硬件授权、写后可见性或链路故障时的排空。现场需单独验证。
- 对照 [控制面实现](../../hisparse_onload/append_control.py)、[追加调度](../../hisparse_onload/append_log.py) 和 [SDK 镜像](../../hisparse_onload/page_store.py)。严禁在结果中输出密钥、scope、授权票据和内存地址。
