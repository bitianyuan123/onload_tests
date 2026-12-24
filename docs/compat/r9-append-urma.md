# R9 私有 decode 追加的 URMA 接口与验证

A 是推理进程所在主机，B 提供请求独占的 DRAM。A 先从 CUDA 取回本步新增 KV，再向 B 主动提交 WRITE。后续缺行由 A 发起 READ，可选 A 主存中转或 A 本地 GPU 映射。两条读路径使用相同的 B 端字节和只读凭据。对象提交、跨请求复用与失效边界见[私有追加与封页](r9-append-sdk.md)。

## 关键路径与可见性

```mermaid
sequenceDiagram
    participant GPU as A GPU
    participant A as A 追加器
    participant B as B 注册窗口
    participant DS as B DataSystem
    A->>B: reserve(scope, logical_bytes, mode)
    B-->>A: generation, ticket
    loop step
        GPU->>A: D2H(新增层行) + CUDA 完成
        A->>B: URMA WRITE(offset, spans)
        B-->>A: CQE + 传输可见性确认
        A->>A: written_bytes → committed
        opt 已追加区间再次缺行
            A->>B: URMA READ(i=0, src, dst, n)
            B-->>A: DRAM 或 GPU 映射
        end
        opt owner 模式冻结连续区间
            A->>B: seal(offset, size)
            B->>DS: acquire_visible + commit_append_batch
            DS-->>A: 私有对象回执
        end
    end
    A->>A: 等待 READ / WRITE / seal 并撤销导入
    A->>B: release(prefix_length, verify, abort)
    B->>B: 校验、注销、回收
```

`written_bytes` 是该 WRITE 会话累计完成且对远端读可见的字节数。`AppendRange.committed` 在调度器确认本步数据后才推进，单位是 step。只允许读取 `offset + size <= committed * stride` 的已确认行。`AppendReadView` 的静态上限是逻辑容量，动态水位由 [AppendRange.read](../../hisparse_onload/append_log.py) 检查。每次提交错位、重写、留洞或写入尾部填充都会失败。

每步仍有 D2H、WRITE、CQE 和可见性等待。若平台规定每批 WRITE 必须再向 B 发控制请求才能确认，则须单列其等待时间和次数。仅当传输栅栏可以在 A 本地确认、授权在本地检查时，正常追加才可以没有逐步控制 RPC。owner 模式仍有异步封页 RPC。主机 DMA 一致性和 GPU 消费流的可见性需要分别验收。

## 注册和权限

| 对象 | 注册和导入 | 可访问的范围与生存期 |
|---|---|---|
| A 端源环 | 连续一维 `torch.uint8`、CPU、CUDA pinned。可借用 `HostWriteQueues.source_slices`，否则按绑定注册 `URMA_ACCESS_LOCAL_ONLY` | 同一注册贯穿此次请求。D2H 完成后才能发 WRITE，WRITE 排空前禁止覆盖源字节 |
| B 端 WRITE 目标 | 每个不同上下文按 `URMA_ACCESS_READ | URMA_ACCESS_WRITE`、`URMA_TOKEN_PLAIN_TEXT` 注册，A 按 `URMA_ACCESS_WRITE`、`URMA_SEG_NOMAP` 导入 | 仅本请求独占的整页槽。逻辑大小与 A 源环独立，由 `hso_urma_bind_append_window` 分别绑定 |
| B 端 READ 源 | 同一物理范围额外按 `URMA_ACCESS_READ` 注册，A 使用单独的 READ 队列和权限导入 | 同一请求内按需读取。现有 READ ABI 拒绝含 WRITE 或 ATOMIC 的源段 |
| A 端 READ 目标 | staged 使用预注册 pinned slab。GPU 使用获得授权的本机目标切片，或经验证的 BAR1 映射 | 必须确认前一消费者已释放目标，READ 完成后对下一消费者可见。沿用 [READ 设计](r9-direct-read-design.md) |

B089 和新版 UMDK 的 `lib/urma/core/urma_cp_api.c::urma_check_seg_cfg` 均要求 WRITE 注册同时包含 READ。按每个设备上下文注册两次可以复用已有只读导入校验。B DRAM 物理容量为 `capacity = ceil(logical_bytes / PAGESIZE) * PAGESIZE`，登记字节预算为 `2 * 不同上下文数 * capacity`，同一上下文的多条连接复用注册。需要在现场验证同一范围使用独立 token 的双重注册、导入和逆序注销。若被拒绝，停止该配置，记录错误并恢复原有提交策略。不得放宽只读检查，禁止把其他请求所在的整池作为远端可写目标。

A 端普通主存的注册参数在 B089 和新版 `hw/udma/udma_u_segment.c::udma_u_check_seg_cfg` 均无整页限制，内核 `drivers/ub/urma/hw/udma/udma_segment.c::udma_align_segment` 会将普通 VMA 向外按页取整。具体 CUDA pinned 分配及 UMMU 的行为仍需现场确认。若本机源环不被接受，可用独占整页预注册 slab 并提供覆盖实际源环的借用切片，其地址、长度和上下文均须一致。B 端对外授权强制独占页、基址对齐，禁止依赖内核自动向外扩展授权。

`AppendTicket` 包含 generation、逻辑容量、对齐容量、排序后的 rail 名和两份段描述符。每个 rail 描述含 EID、UASID、token ID、VA、长度、属性、token。必须只经已认证、保密且防回放的会话传输。凭据、地址、scope 和完整消息不得写入日志。generation 只用于软件授权，不会阻止旧 DMA。硬件授予整个独占槽的权限，请求内部的顺序追加和已写前缀冻结依赖可信单写者。涉及不可信客户端时须在物理授权层拆分窗口或采用原对象提交。

## 最小接线

编译原有 `hisparse_urma_writes` 目标，设置 `HISPARSE_WITH_URMA=ON` 并链接现场同版 `liburma`。A、B 各自调用 `load_write_library(path)`。写会话使用 WRITE 队列租约，READ importer 绑定另一个独占 Jetty/JFC 组。给不同请求并发分配队列时须独占或串行化使用。同一 JFC 不得由多个消费者竞争取走完成记录。

以下展示 [AppendOwner 和 AppendProvider](../../hisparse_onload/append_control.py) 内部对应的原语。上下文、队列、会话鉴权、CUDA 事件和设备映射均由现场 provider 提供。例子中的 `g` 是窗口代次，`connection_generation` 是 READ 连接代次，二者不能互换。

```python
# B 端，在已认证会话中为唯一写者准入
from hisparse_onload.append_urma import AppendWindow
from hisparse_onload.append_control import rounded

lease = arena.reserve(scope, rounded(logical_bytes))
g = lease.generation
window = AppendWindow(lease.view, contexts=contexts, write_library=lib,
                      generation=g, logical_bytes=logical_bytes)
reply = dict(generation=g, ticket=window.ticket.to_dict())
```

```python
# A 端，验证会话、scope、nonce、逻辑大小后导入一次
from hisparse_onload.append_urma import AppendTicket, AppendReadView, bind_append_window
from hisparse_onload.pull_native import NativePullBinder
from hisparse_onload.urma_host_cache import HostWriteQueues
from hisparse_onload.urma_read_segments import NativeReadPoolImporter

ticket = AppendTicket.from_dict(reply["ticket"])
g = reply["generation"]
queues = HostWriteQueues(write_lanes, wait_activity, confirm_drained, release_write_queues)
importer = NativeReadPoolImporter(lib, lanes=read_lanes)
view = AppendReadView(ticket, importer, generation=g)
writer = bind_append_window(
    ticket, ring, queues=queues, write_library=lib, generation=g, is_live=local_grant_live,
    max_wr_bytes=max_wr_bytes, max_src_sge=max_src_sge, queue_depth=depth,
    stripe_threshold_bytes=threshold, post_chain=chain, cq_batch=cq_batch, spin_polls=spins)
binder = NativePullBinder(
    importer, generation=connection_generation, is_live=connection_live, wait_activity=read_wait,
    wait_reusable=read_reuse, confirm_drained=read_visible, max_wr_bytes=max_wr_bytes,
    queue_depth=depth, borrow_gpu=borrow_gpu)
reader, read_gen = binder(view, target, kind=kind, stream=stream)
```

```python
# A 端，完成本步 D2H 后追加。本例每步一个连续区间
result = writer.write([(0, step * stride, stride)], generation=g)
assert result.nbytes == stride and writer.written_bytes == (step + 1) * stride
# 调度器确认整步后，允许读取连续前缀
if remote_offset + size > committed * stride:
    raise PermissionError("unpublished append range")
reader.read([(0, remote_offset, target_offset, size)], generation=read_gen)
```

`kind="staged"` 使用 `stream=None`，`kind="gpu"` 使用对应消费流。使用 `map_bar1` 时省略 `borrow_gpu` 并另设 `bar1_max_bytes`。导入时按 B 端 rail 名匹配对端 EID/UASID，READ 和 WRITE 的队列可以不同。WRITE 的 `is_live(g)` 须为本地、非阻塞、只返回布尔值的权限检查。所有会话都需要站点提供可信完成语义。

- `wait_activity(timeout_s=...)` 使用电平触发或先布防再重查，不能丢失唤醒。`confirm_drained(timeout_s=...)` 只有在成功保证之后可从 B 读取时返回 `None`。
- B 读取冻结范围或最终校验前调用 `window.acquire_visible(offset, size)`。默认路径仅适用于已验证的 DMA 一致性主机，在 AArch64 上执行 `dmb oshld`。非一致性平台须传 `sync_for_cpu(view, offset, size, timeout_s=...)` 完成缓存维护。单独的 CPU 屏障不能保证远端操作已完成。
- 完成后按 `reader.close() → view.close() → writer.close()` 撤销 A 端导入，独立 binder 不再使用时关闭。B 收到已排空确认后执行 `window.close() → lease.close(generation=g, drained=True)`。正常退出、封页、连接失败和隔离均由上层控制面编排。
- 部分 WR 被接受时只排空已接受的前缀，整次提交不推进水位，禁止重发。不能判定接受数、完成超时、CQE 错误、长度异常和可见性未知时保留相关源、导入与授权并隔离。不允许通过重连、超时或递增代次直接复用槽。

## 提交、聚合与观测

`write([(src, dst, n), ...], generation=g)` 的偏移和长度均以字节计。小提交轮转单路，大提交按字节拆分。单 WR 可聚合非连续源 SGE，目的区间连续。单次 doorbell 最多 32 个 WR、256 个源 SGE，每路在途 WR 不超过 `queue_depth`。以上还受现场队列与设备能力限制。按 WR ID 匹配乱序 CQE，并检查 Jetty、方向、长度和状态。仅在已证明设备成功时报告零长度的情况下启用 `zero_length_write_cqe=True`，另报推断的次数和字节。

单个 WR 且只有一个源 SGE 时可设置 `HISPARSE_APPEND_NATIVE_SINGLE=1`，或者显式传 `native_single=True`，将提交与活跃 CQ 的有界轮询合并为一次 C 调用。默认关闭，关闭时不需要 `hso_urma_append_one` 符号。开启后若首轮没有 CQE，继续等原 WR，绝不再次提交。空转上限为 `1 + spin_polls` 次原生轮询，随后复用原有有界轮询与阻塞等待。多 WR、多 SGE 和跨设备分片走通用路径。所有路径都经过同一可见性确认。

按相同输入比较开关两组的 `plan_ns`、`post_ns`、`cq_wait_ns`、`cq_process_ns`、`visible_ns` 和端到端写等待。原生模式的 post 和首轮 poll 在 C 内计时，普通模式还包括 Python 编组时间，最终依据同口径端到端时间和线程 CPU 时间判断。另记录 `native_single_calls/hits/polls`、`post_calls`、`posted_wrs`、`posted_sges`、`completion_events`、`empty_polls`、`activity_waits`、`by_rail`、`inferred_cqes` 和 `inferred_bytes`。按单路与多路分别测试 `spin_polls=0/1/4/16`，保留 CPU 预算、配对 p99 和故障回归结果。

## 本地验证范围

设置 `HISPARSE_URMA_INCLUDE_DIR` 为对应 UMDK 的 `urma_api.h` 所在目录，分别使用 B089 和新版头文件执行以下测试。C fixture 使用同一进程中的不同地址模拟主机，按真实 WR 的 SGE 复制并反序返回完成事件。

```bash
python3 -m pytest -q onload_tests/test_append_urma.py onload_tests/test_urma_owner.py \
    onload_tests/test_read_segments.py onload_tests/test_pull_native.py
HISPARSE_APPEND_NATIVE_SINGLE=1 python3 -m pytest -q onload_tests/test_append_urma.py
```

已覆盖 128 步写后立即回读、源环回绕、双路拆分与逆序完成、部分接受、超时与丢失应答、失效、越界、拒绝重写、只读导入、注册回滚和最终回收。控制面用例通过真实 `AppendProvider` 与 `AppendOwner` 各调用一次 reserve 和 release，中间完成三次追加及两种目标 ABI 的回读。模拟 GPU 目标使用主存替身。上述结果不能证明现场 CUDA 映射、双重注册、跨设备可见性、带宽或实际请求时延。
