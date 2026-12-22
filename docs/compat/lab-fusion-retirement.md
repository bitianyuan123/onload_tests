# Lab 融合版的批量写回与异步回收

[写入与退役实现](../../hisparse_onload/lab_retirement.py) · [单请求适配](../../onload_tests/lab_tail.py) · [故障与并发测试](../../onload_tests/test_lab_retirement.py)

## 目标与边界

同一批请求在同一层产生新的 C4 行。前台仍然等待这一批的写入确认，只把旧版删除移到后台。一次确认后，所有本地读者看到完整的新版本。写入中途失败时，即使部分对象已进入 DataSystem，读者依然只能借用完整的旧版本。

这里的可见性只覆盖同一进程中的一个 `VersionWriter`。每代一个随机的 `private_request()`，各对象独立提交，SDK 不提供跨对象的分布式原子提交。没有发布共享前缀 manifest，没有为崩溃后恢复持久化事务日志。不要把返回的私有引用当成跨进程读许可。若用于新进程或跨机转交，仍要走已有的移交、确认、栅栏和恢复协议。

## 读写配合

```mermaid
sequenceDiagram
    participant C as Decode
    participant W as VersionWriter
    participant DS as DataSystem
    participant R as Reader
    participant G as Reclaimer
    R->>W: borrow_many(ids)
    W-->>R: scope₀, refs₀
    C->>C: append + D2H completion
    C->>W: publish(items, txn_id=k)
    W->>DS: private_request + put_batch(ops)
    opt timeout / incomplete
        W->>DS: query_commit(op_id)
    end
    alt all confirmed
        DS-->>W: refs₁
        W->>W: current = group₁
        W->>G: enqueue(group₀)
        W-->>C: ordered receipts
    else unresolved
        W-->>C: UnconfirmedWrite
        Note over W: current = group₀
    end
    R->>R: CQE / CUDA event + release
    R->>W: exit borrow
    opt group₀ retired
        G->>DS: scope₀.close(batch_size)
    end
```

| 接口 | 输入 | 处理 | 输出与不变量 |
|---|---|---|---|
| `Wave.publish` | 每请求 65 × 37,440 B 的回放夹具 | 单请求的 64 个完整历史页组成一批，按请求建立独立私有作用域 | 按请求、页号排序的 `(scope, ref)`，第 65 页由私有尾页路径处理 |
| `Snapshots.commit` | `rows[n,37440]:uint8`，已生成行数 `count` | 每个请求冻结一页，`logical_id` 为批内请求编号，`txn_id=count` | 整组确认后才更新 `visible`。单次写回的有效行数与总页字节数分开统计 |
| `VersionWriter.publish` | `[(logical_id, bytes)]`，可选正整数 `txn_id` | 构造 `(snapshot-{txn_id}-{index}, image)`，写入、检查作用域、操作号、长度和摘要，锁内交换当前组 | 返回同序的 `[(scope_store, ObjectRef)]`，仅作收据。实际访问先借用 |
| `borrow_many(ids)` | 任意顺序，可重复的逻辑编号 | 在同一视图中查表并增加一次组级借用 | 上下文返回同序的 `(scope_store, ref)`。单项用 `borrow(id)` |
| `store.acquire_scoped_reads(items)` | 上述私有作用域和引用 | SDK 在同一个窗口内固定物理对象，执行批读 | 逐个检查 `lease.view`。最后一次硬件访问确认后先释放 lease，再退出借用 |
| `drain()` / `close()` | 已排队旧版 / 全部私有组 | 等待读者、完成删除并归还额度。关闭时停止新借用 | `drain` 保留当前视图，`close` 后所有作用域均释放，重复关闭安全 |

```python
from contextlib import ExitStack
from hisparse_onload.lab_retirement import VersionWriter

writer = VersionWriter(store, async_retire=True, batch_size=64,
                       max_pending_batches=2, max_pending_bytes=8 << 20)
try:
    writer.publish([(rid, bytes(row)) for rid, row in enumerate(rows)], txn_id=count)
    with writer.borrow_many(range(len(rows))) as items, ExitStack() as cleanup:
        leases = store.acquire_scoped_reads(items)
        for lease in leases:
            cleanup.callback(lease.release)
        assert [bytes(lease.view) for lease in leases] == [bytes(row) for row in rows]
    writer.drain()
finally:
    writer.close()
```

示例只做同步 CPU 校验。直接映射和单边 READ 的物理授权必须覆盖实际使用期。Lab `Wave` 等待 GPU 栅栏、关闭发行线程、确认远端访问已结束、解除映射，随后才释放历史租约和私有作用域。CQE 或 CUDA 的完成状态不明时，保留整个 `Wave`，禁止提前释放或复用源页。Python 上下文退出本身不能证明设备已停止访问。

## 版本与异常

| 条件 | 本地视图 | 后续动作 |
|---|---|---|
| 写入中或部分确认 | 旧组 | 使用原私有作用域逐个查询收据，不接受缺项、错序、跨作用域或内容不符的结果 |
| ACK 丢失，查询全部确认 | 新组 | 只切换一次，计入 `recovered_batches` |
| 查询仍无法确认 | 旧组 | 抛出 `UnconfirmedWrite`，保留冻结字节、原作用域、操作号。按原顺序和字节重试，拒绝插入下一批 |
| 最后一次成功事务重放 | 新组 | 同一正整数 ID、顺序、标识和摘要返回原收据。更早的事务被拒绝 |
| 旧版被借用 | 新组 | 后台按条件变量休眠。只有最后一个借用者退出才允许删除。当前线程等待自己的借用会收到 `BufferError` |
| 删除失败 | 新组 | 队列和额度保留。收到 `RetirementError` 后检查 `last_txn_id`，重试 `drain()` 或 `close()`，禁止回滚或重新分配版本号 |
| 带未决写入关闭 | 拒绝新访问 | 在同一作用域和操作号下重新确认后只做清理，不切换视图。再次失败时保留实例并重试关闭 |

每个 writer 固定一组逻辑编号。每次必须完整替换，允许不同代重新排列。请求退出或补入时，应在安全边界关闭原组，重新建组。跨代部分更新需要独立分组和按引用计数回收，否则一页仍在引用会钉住整组。一个 writer 只允许一条发布序列，读者可以并发借用。读者持有借用时不要阻塞等待发布或清理线程。

## 性能与预算

- `batch_size` 限制逻辑组宽度和删除操作数，范围 1 到 500，默认 64。每个组最多 `max_pending_bytes`，单页不得超过 SDK 窗口。单批并不保证只有一次 RPC。SDK 每组至多 256 个对象，还会按剩余窗口切分。
- 首次建立 store 前启用 `HISPARSE_NATIVE_NX_BATCH=1`，并检查 SDK 底层 `supports_immutable_batch is True`。从 `profile_snapshot()` 读取 `write_native_batch_calls`、`write_native_fallback_groups`、各阶段 `write_*_set_calls`，不要把逻辑组数当成网络 RPC 数。
- 访问完整历史页时，SDK 窗口至少为 `(64 × 本地持有历史的请求数 + 同窗提交的尾页数) × 37,440 B`。异步回收额度另算。默认待回收上限为 64 组及 64 MiB，在途删除和等待中的旧版均计入。超过任一额度时，下一次发布先等旧版完成。当前组和最多一个待确认组各自另占至多一组容量。元数据、SDK 额外副本和调用方快照还需单独预算。
- B089 在 `integrity_mode="standard"` 下由 SDK 计算写入摘要并读回验证。此配置可设 `verify_payload=False` 跳过正常收据上的重复哈希，仍检查作用域、操作号和长度，异常恢复始终校验完整摘要。原有双键私有格式 `HISPARSE_PRIVATE_DATA_RECEIPT=1` 只对合适的易失私有对象生效，不改变共享前缀协议。
- `step` 在每次生成压缩行后确认一批，`final` 只在末尾确认，`private` 不向 DS 发布尾页。比较同步和异步回收时保持策略相同。单流历史回放默认保持 V9 行为。显式设置 `HISPARSE_LAB_ASYNC_RETIRE=1` 可启用独立私有作用域加后台回收，多请求回放通过 `Snapshots` 参数配置。
- 线程采用单个阻塞式回收线程，空闲时无主动轮询。条件变量只保护借用与统计，网络写入和删除不持有读者锁。已确认同一 SDK 客户端可并发调用时再开启异步。若 SDK 内部串行化，需用回收线程和提交线程的等待证据确认争用。

## 验证与验收

在 onload_tests 工作树运行下列 CPU 用例。若要指定真实 SDK，先把配套的 `yr.datasystem.hisparse` 放在 Python 搜索路径，并检查 `load_test_sdk().__file__`。没有安装该模块时测试会使用仓库内的兼容实现。

```bash
export OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
python3 -m unittest onload_tests.test_lab_retirement
python3 -m unittest onload_tests.test_lab_pipeline.WriterTest \
  onload_tests.test_lab_staged.LabReplayTest.test_trace_write_read_and_warmup
PYTHONPATH="$PWD:${PYTHONPATH:-}" python3 -m unittest discover \
  -s "$LAB/tests" -p test_fusion_snapshots.py
```

本地验证使用 NativeKVFixture 作为存储传输，覆盖逻辑批写、原生批写调用形状、双键与三键确认、部分提交、丢失回执、跨请求同组可见性、在用 lease、删除失败重试、队列背压及设备状态不明确时的资源保留。CPU 用例不能证明真实 SDK 发出的网络请求数量、物理端口利用率和硬件性能。

现场先固定同一批、同一策略和相同设备路径，对比同步删除与异步删除。核对输出和尾页完整字节、发布和删除计数、`pending_bytes == pending_batches == 0`。收集步骤写入的 p50/p99、最终确认、整批服务、含排空的总时间和 CPU 时间。分别读取 `write_ns`、`retire_queue_ns`、`retire_wait_ns`、`retire_ns`、`backpressure_ns` 及三个 `max_*` 指标，检查是否仅把等待转移到结尾。后台服务可与前台重叠，不能直接相加。原单流诊断按 TID 将 `async_write`、`async_retire` 与前台 `read` 分开。短测样本不足时报告最大值和样本数，p99 只作探索性参考。

### 本地结果

| 检查 | 结果 |
|---|---|
| 真实 SDK Python 源码搭配内存 KV 替身 | B089 `5c50cdd14` 以及兼容工作树 `a6a85130e`、`a752d93c6` 各通过上面 23 项测试。兼容性验证不改变现场指定的配套版本 |
| 扩展回归 | B089 `5c50cdd14`、历史 Lab `45fe4a1`、vLLM `31c9d6cc89`，CPU 单核 55 项通过，包括源代码回放和历史耗时分析校验 |
| 单流异步回收 | CPU `local-direct`，16 步，`--tail private --seal-every 1 --window-bytes 2471040 --verify-reclaim --diagnose`，两种收据格式各确认 4 次，关闭前已退役 3 批。含历史在内各 68 个版本，三键 204 项、双键 136 项，关闭后两个客户端的剩余键均为 0 |
| 旧版配套负例 | 旧 RH2D 工作树 `17619dc46` 缺少 `integrity_mode` 构造参数。应检查 SDK 来源，禁止因导入错误而静默切换实现 |
