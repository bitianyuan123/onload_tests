# R9 共享内存注册与接收端主动 READ

> 更新　p2r23 已验证 A 主动 READ 至 GPU 的单口硬件路径。R9 新增同上下文 non_pin 注册与有界窗口复用。[详细设计和验证范围](r9-bar1-read.md) · [封页验收后执行](r9-bar1-field.md)

[现场任务](r9-pull-field.md) · [实际 B089 SDK 探针](r9-pull-shm.md) · [后台回填](r9-pull-cache.md) · [前期 READ 路径分析](r9-direct-read-design.md) · [本轮提交耗时](r9-read-submit.jsonl)

## 演进范围

[Lab 的 694b911](https://github.com/bitianyuan123/onload_tests/commit/694b911cce6a362fc3266b0570b03e7892d77326) 在独立分支把 B 端只读租约、SHM 注册、增量描述符及 A 端本地索引结合。原 R9 已有 [单对象导出](../../hisparse_onload/owner_read_exports.py)、[READ 调度](../../hisparse_onload/urma_pull.py) 和 [原生链式提交](../../hisparse_onload/native/urma_writes.c)，缺少从实际 B 端 SHM 到常驻 A 端导入段的公共接线。融合实现保留 WRITE 和单对象导出，新增按注册段复用、多口计费、多种对象长度、独立前后台目的和分批绑定。已有软件可以继续使用原接口。

| 能力 | 本轮验证范围 |
|---|---|
| B 局部 SDK 读取和 SHM 地址 | 见[实际 B089 实例结果](r9-pull-shm.md)，注册与 DMA 由 CPU 模拟 |
| 真实 C API、SGE、WR 链、反序 CQE | B089 与当前 UMDK 头文件分别编译，使用进程内软件模拟设备执行 |
| A 的本地 CPU 槽位 | 新增只允许本地访问的 URMA 注册，持有已有 CUDA 锁页张量。开发机模拟锁页，未测物理 DMA |
| A 的 GPU 目的 | 支持现场提供已注册 slice，另可提供授权 BAR1 映射并由 R9 负责注册。p2r23 已通过单口方向探针，R9 的真实目标、CQE 和消费流仍待验 |

## 交互和权限

```mermaid
sequenceDiagram
  participant A as A / PullTransport
  participant B as B / OwnerReadPool
  participant D as B / SDK
  participant Q as A / UDMA
  A->>B: prepare(refs)
  B->>D: locations + acquire_scoped_reads
  D-->>B: leases + mapping guards
  B->>B: validate and register READ
  B-->>A: new segments + bindings
  A->>A: import and retain
  loop confirmed misses
    A->>A: window + offsets
    A->>Q: READ lists
    Q-->>A: CQE + visibility
  end
  A->>A: drain + retire
  A->>B: retire(tickets)
  B->>D: release leases
  A->>A: unimport
  A->>B: close
  B->>B: unregister + release guards
```

一条会话绑定一个通过可信控制面鉴权的对端。A 与 B 预先建立各自的连接，B 在准入时用已授予的私有 scope 和短 ID 选择对象版本。客户端不能自报授权。增量准备、退役、丢失回复后的恢复和续期属于控制操作。所有源已获授权且处于有效期时，READ 数据面没有逐步 RPC 或 B 上的软件分发。

**共享段只适用于隔离的相同信任域。** READ 的硬件凭据覆盖整个注册区间，包括对象间空隙。段内对象的偏移检查和本地 ticket 失效只约束合作的 A 进程。B 对单个对象退役后，底层段仍然存活。必须确保该段的后续分配仍属于同一信任域。本模式要求 `isolated=True`，使用专用 Worker/专用池，凭据及实际地址只可经现场受保护的通道传递。需要即时硬件撤权或跨租户隔离时，先断开授权并排空、注销整个相关段，或使用隔离的逐对象导出。没有隔离和撤权条件时使用原有 WRITE 路径。

### 字段和生命周期

| 调用 | 输入和处理 | 输出与边界 |
|---|---|---|
| [OwnerReadPool.prepare](../../hisparse_onload/read_segments.py) | 同批 `(token, ref, handle)`，本机复核权限、版本、内存对象。指定 `owner_id` 后，准入时按 64 键检查 B 独占位置，按 SDK 会话合并跨 scope 读。每个对象核对连续只读视图和 SHM 地址 | 每个活跃对象一份数据租约和逻辑许可。只对尚未注册的范围调用注册。受 `max_bytes / reserve_bytes / max_entries` 限制 |
| 共享段规划 | `base, length, payload_offset, guard`。按 `chunk_bytes` 对齐覆盖完整对象并合并同批相邻块。0 表示整映射，正值必须是系统页的倍数 | 已有段上不能覆盖扩容。对象跨活跃段时拒绝，排空并增大分段后重建。总 MR 受 `max_registered_bytes / max_segments` 限制 |
| `ReadPoolImports.install` | `version=1`，`segments=[[index, size, descriptor, binary], ...]` 只列新段，`bindings=[[ticket, index, offset, key, size, digest], ...]` 与输入 refs 顺序一致。只接受递增 ticket、有效范围和相同内容身份 | 导入 B 的只读注册。按 `ObjectRef` 建本地 `ReadSlice(region,offset,size,generation,index)`。注册与导入次数独立统计 |
| `windows(refs)` | 按首次触达段号分组，单窗口最多 64 个不同段，同段可有多个对象。每个上下文提供 `regions / source_bytes / refs` | 只在活跃窗口或 `pin()` 期间绑定。多窗口不重新 import。复用 session 时核查段顺序、目标、流、授权代次 |
| `window.spans` | 输入 `(ref, src, dst, n)`，先核对对象内范围，再用切片偏移转换 | 输出 `(local_segment_index, payload_offset_in_segment + src, dst, n)`，交给 `RegisteredReadSession.read`。最终硬件源为 B 本段的注册基址加偏移 |
| `imports.retire(refs) → owner.retire(tickets)` | 停止新借用，关闭引用这些对象的 session，确认 CQ 完成、GPU 消费事件和后台任务结束 | A 删除索引，B 释放内容租约和许可。映射 guard 独立留到注销成功。最后先关 A，再关 B，核对字节余额和对象回收 |

一次 READ WR 要求连续的远端源，可写入多个本地目的 SGE。远端源有洞时拆 WR，在同口组成一条链。每个 WR 仍要求自己的成功完成。区间命中不能抵扣首次 SDK 获取整对象的处理成本。若只读一次，应比较准入、注册和生命周期成本。若按层滚动导入，先保留下一批可能触达的对象，已获知的缺行集可以批量补授权；临时缺失造成的同步准备必须在性能报告单列。

## 现场注册接口

[Python 封装](../../hisparse_onload/urma_read_segments.py) 依赖 [C 接口](../../hisparse_onload/native/urma_host_cache.h)。重建同一版本的 `libhisparse_urma_writes.so`，确认下列函数可导出。旧库缺失新符号时禁止宣称 READ 路径通过。

```bash
nm -D --defined-only "$R9_URMA_LIB" | grep -E 'hso_urma_(register_read_pool|import_read_pool|unimport_read_pool|register_read_local|bind_read_pool|post_read_vector_chain|poll_many)$'
```

B 的 `NativeReadPoolExporter(library, contexts=...)` 需要各口的 `hisparse_onload.urma_context.v1`。同一 URMA context 仅注册一次，只允许 REMOTE READ。A 的 `NativeReadPoolImporter(library, lanes=...)` 接收 `hisparse_onload.urma_lane.v1`。两侧使用相同逻辑名称，按名称排序交换描述符。C 层核验 peer EID、UASID、长度、只读权限和 token，只有通过后才能导入。不可把已有可写凭据用作只读源。

A 的 `register_host(slab)` 接受专用、页对齐、整页倍数的一维连续 CUDA pinned uint8 张量。它在各口以 LOCAL_ONLY 注册同一主机内存。调用方应保存返回的对象，使用 `.destinations` 配置会话，完成所有绑定和设备消费后再调用 `.close()`。注意 `slab` 的起始地址和总长度均需要对齐，单个槽的 payload 可以不对齐。SHM guard、CUDA 主机锁页和 URMA MR 是不同资源。

下例给出预建连接后的绑定方式。A 端 GPU 目标由现场 provider 提供同样的 `hisparse_onload.urma_slice.v1` 胶囊映射。该映射必须对应实际目标张量、设备、偏移和注册权限。

```python
from hisparse_onload.read_segments import NativeReadPoolImporter, ReadPoolImports
from hisparse_onload.urma_pull import open_read_session

adapter = NativeReadPoolImporter(library, lanes=lanes)
imports = ReadPoolImports(adapter, **pool_limits)
imports.install(authenticated_manifest, refs)
slab_handle = adapter.register_host(slab)
with imports.window(refs) as window:
    grant = adapter.bind(
        window, destinations=slab_handle.destinations, destination_bytes=slab.numel(),
        wait_activity=wait_activity, confirm_drained=confirm_host_visible,
        release=lambda: None,
    )
    session = open_read_session(
        grant, source_bytes=window.source_bytes, rails=tuple(lanes),
        read_library=library, generation=generation, is_live=local_authorization,
        wait_reusable=wait_consumer, max_wr_bytes=max_wr_bytes, queue_depth=8,
        max_dst_sge=4, post_chain=4, cq_batch=16, batch_routing="contiguous",
        stripe_threshold_bytes=8192,
    )
    session.read(window.spans(requests), generation=generation)
session.close()
slab_handle.close()
```

示例中 `imports` 必须用同一 `adapter` 构造并已完成 install。生产环境由传输层保存 session 并复用。只有外部持有并管理目的注册时才传空 release。所有确认回调成功返回 `None`，失败抛异常。平台必须单独验证主机内存一致性和 GPU 写入可见性，CQE 本身无法代替消费者屏障。确认失败时隔离相关会话、队列、源授权和目的，先做设备级排空和撤权，不要在异常处理的 finally 内无条件回收。

后台回填使用 `bind(..., lanes=fill_lanes)` 指定独立 Jetty 和独立完成队列。每口另建的队列应与原导入段的本地 context 及对端一致，名称集合一致。严格禁止同时由两个线程读取同一 CQ。不同 context 需要重新按上述流程建立独立导入。显式限制后台窗口、在途量和吞吐，持续检查前台 p99；独立队列不会自动约束总带宽。

## 本地验证和复测

[测试](../../onload_tests/test_read_segments.py) 有两组证据。67 段分为 64 和 3 两个窗口，两轮选择仍只需 67 次导入。对象越界、非 SHM、过期 ticket、错误权限、位置偏离、部分注册失败、跨 context 和未知完成均有拒绝或隔离用例。两套头文件下均完成 `urma_host_cache.c`、`urma_writes.c` 的 AArch64 Neoverse-N2 定向交叉编译。

另一组使用真实 Python SDK 控制逻辑、软件模拟 SHM、编译后的 C 提交代码和软件模拟 URMA。4 个 64 B 对象放在两个映射中，借用 256 B，一次位置查询和一次批量取数。128 步各选 8 段，每步 32 B，两口各 1 次 post、2 WR、4 个本地 SGE。累计 256 次提交、512 WR 和 CQE、1,024 个目的 SGE、4,096 B，反序完成后核对目标与保护区。稳态没有位置查询、SDK 读、B 控制调用或新增段注册。该测试不代表物理带宽。

[READ 提交探针](../../onload_tests/r9_read_submit_probe.py) 固定一个 CPU，分别运行 R9 旧队列和本轮直接填充 ctypes 数组的实现。每 WR 两个 2 B 的本地 SGE。计时包含参数检查、Python → C 提交和 C 的软件模拟拷贝。每轮 256 次，预热一轮，取 7 轮平均线程 CPU 耗时的中位数。CQE 在计时区间外逐项核对。开发机结果如下，单位 µs/post，[逐轮原始记录](r9-read-submit.jsonl)可复核。

| WR 数 | 原队列 | 新队列 |
|---:|---:|---:|
| 1 | 6.584 | 5.087 |
| 4 | 14.388 | 10.198 |
| 16 | 46.376 | 30.754 |
| 32 | 89.852 | 56.826 |

```bash
export HISPARSE_URMA_INCLUDE_DIR="$URMA_INCLUDE_DIR"
python3 -B -m pytest -q onload_tests/test_read_segments.py onload_tests/test_urma_read_queue.py
root=$PWD
scratch=$(mktemp -d)
cp -R hisparse_onload "$scratch/"
git show 1bd547c:hisparse_onload/urma_read_queue.py > "$scratch/hisparse_onload/urma_read_queue.py"
for code in "$scratch" "$root"; do
  (cd "$scratch/.." && PYTHONPATH="$code:$root${PYTHONPATH:+:$PYTHONPATH}" \
    taskset -c "$CPU" python3 -B -m onload_tests.r9_read_submit_probe)
done
```

现场要在同一编译版本上重测真实 CPU、队列排队、CQ 批量、WR 完成、目标可见性及每层端到端时延。相同口数、相同总信用和相同内存预算下先比较热读，再计入冷准入、退役和换代。不可从该软件基准推断真实双口加速、网络带宽或模型 TPOT。

## 现场工厂装配与释放

[NativePullBinder](../../hisparse_onload/pull_native.py) 可直接传给 [PullTransport](../../hisparse_onload/pull_transport.py)。下面的 `connect_site` 由现场适配器实现，负责鉴权、已有 Jetty/CQ 接入、GPU 注册和设备可见性。它应返回与本次连接同寿命的对象。库加载、目标映射和回调均须在现场验证。

```python
from hisparse_onload.pull_native import GpuReadGrant, NativePullBinder
from hisparse_onload.pull_transport import PullTransport
from hisparse_onload.read_segments import NativeReadPoolImporter, ReadPoolImports

def make_pull(*, reader, owner, mode, profile, namespace, options):
    ep = connect_site(reader, owner, mode, profile, namespace, options)
    adapter = NativeReadPoolImporter(ep.library, lanes=ep.foreground)
    imports = ReadPoolImports(adapter, **ep.pool_limits)
    binder = NativePullBinder(
        adapter, generation=ep.generation, is_live=ep.is_live,
        wait_activity=ep.wait_activity, wait_reusable=ep.wait_reusable,
        confirm_drained=ep.confirm_drained, borrow_gpu=ep.borrow_gpu,
        fill_lanes=ep.fill_lanes, fill_options={"queue_depth": 2},
        max_wr_bytes=ep.max_wr_bytes, queue_depth=8, post_chain=4,
        max_dst_sge=4, cq_batch=16, batch_routing="contiguous",
    )
    slab = ep.staging if mode == "staged" else None
    return PullTransport(ep.control, imports, binder, staging=slab)
```

* `ep.control.prepare(refs)` 返回经授权的增量 manifest，`retire(tickets)` 确认释放，`close()` 最后排空并关闭现场连接。`ep.pool_limits` 包含 `isolated, max_bytes, max_registered_bytes, max_entries, max_segments`。工厂在返回前失败时由现场关闭尚未交付的资源，状态未知时先隔离。示例中的队列参数需按实际能力下调。
* `ep.generation` 是连接代次，单对象 ticket 单独管理。`is_live(generation) -> bool` 使用本机状态和到期时间，撤权后立即返回 False。更新代次需要排空旧连接并重新建池。不能在该回调中查询远端目录。
* `ep.staging` 和后台回填各使用一个固定、不重叠的 pinned slab。首次绑定按角色注册，后续复用到 binder 关闭，也可在准入时调用 `binder.register_host("staged", slab)`。后台独立注册用 `"fill"`，只支持已提供独立 Jetty/CQ 的连接。关闭后台功能时 `ep.fill_lanes=None`。
* `ep.borrow_gpu(target, *, stream, rails, generation)` 返回 `GpuReadGrant(destinations, release, target.data_ptr(), target.nbytes)`。各口 slice 必须由映射方核对目标设备、真实地址区间、方向及权限。未支持时设 `ep.borrow_gpu=None`。映射方明确拒绝并确认未持有资源时抛 `BindRejected` 或 `BindUnsupported`，借用结果未知则隔离。
* 三个回调均接收关键字参数 `kind, target, stream, timeout_s`。每次提交前 `wait_reusable` 确认上一消费者已离开目标范围，`wait_activity` 有界等待通知，禁止代替库消费 CQE。完成后 `confirm_drained` 验证设备写入已对指定 CUDA 流或主机可见。GPU 可见性必须按真实平台做屏障并用消费核验数。确认类回调及 `release()` 成功返回 None。退出时先停后台，再关闭传输，未确认排空的目标禁止回收或重用。

[本地绑定测试](../../onload_tests/test_pull_native.py) 使用软件队列及模拟目的地址验证重复消费屏障、注册复用、无效授权回滚、共用队列拒绝和释放顺序。该结果不包含真实 GPU READ。
