# R9 在 GPU 节点主动发起 RH2D READ

> [R9 v8 已返回](r9-v8-return.md)。后续验收请使用[逐步确认与 READ 长尾任务](r9-v9-field.md)。以下保留上轮技术细节与复现命令。

接续版本见[私有页授权和持续 GPU READ](r9-private-decode-read.md)与[现场测试任务](r9-bar1-field.md)。

[封页现场复核](r9-postseal.md) · [接续任务](r9-bar1-field.md) · [原生注册和队列](r9-pull-native.md) · [授权与退役](r9-pull-control.md) · [CPU 对照记录](r9-bar1-cpu.jsonl)

## 现场证明了什么

A 是推理节点，B 持有历史 KV。交付 v2 的 `10_urma/07_a_side_initiated_read_direct.md` 第 1–4 节记录了 p2r23 的单口实验。此前 B 发起的 READ 读回 A 的 GPU 数据，方向相反。新增实验中 A 本地投递 READ，B DRAM 是远端源，A GPU HBM 是本地目的。32 MiB 是该实验已核对的 BAR1 窗口范围。不能按这个数字推定另一块卡、另一个进程或任意张量的映射。

| 现场检查 | 记录 | 工程约束 |
|---|---|---|
| READ 目的 | self-EID 导入本机段逐笔 CQE 4，A 在投递上下文注册用户态映射后 64 B 至 2 MiB 各档成功 | B WRITE 使用的导入段不能直接交给 A 当 READ 的本地目的 |
| 数据落点 | 发起侧逐笔核对，持有侧 CUDA D2H 与 BAR1 各 512 个采样点零错，B 源 524,288 个字零错 | 仍需验证 R9 使用的热槽、流、乱序、跨步复用以及撤权 |
| d1 投递至 CQE | B 使用 2 MiB 大页时，64 B 和 4 KiB 的 p50/p99 分别为 2.19/2.65 和 2.59/3.16 µs | 不包含 DataSystem 准入、行计划和消费屏障 |
| 4 KiB 深流水 | d16/32/64/128 分别约 4.50/5.67/10.77/5.59 GB/s | 深度存在拐点。按实际在途数和每批 WR 数调优 |
| 大块平台 | 64 KiB 及以上约 13.6 GB/s，B WRITE 2 MiB 约 13.61 GB/s，同窗 H2H READ 约 44.56 GB/s | 不推导双口翻倍，分开测单窗、独立窗和 H2H |

单位为十进制 GB/s。现场材料指向原始探针及日志，本次本地交付中仅见该小节汇总。上表是现场报告值，未从逐笔日志重算。这里的单边操作仍由 A 的 CPU 投递。没有证明 GPU 自主发起、CUDA Graph 可捕获、任意拓扑可用或真实模型 TPOT 收益。

## 目标与路径选择

保留封页验收的写回方案。读侧优先减少每次缺行时通知 B、B 端线程排队和组装回复的成本。把已授权的源描述符留在 A，缓存有上限的目的注册。分开比较控制面和 A 侧中转成本。

| 路径 | 请求控制 | 数据面 | 同一源行有多个消费者时 |
|---|---|---|---|
| rounds | 旧 staged 控制组，同键分段 Get 可能需要多轮调用 | B → A DRAM → SDK 压紧 → HBM | 精准策略在同批内合并同源区间 |
| packed | 区间 Get，可能访问 Worker | B → A DRAM → HBM | 按区间并集取数，本地分发 |
| pull-host | A 准入后主动 READ | B → A 双注册 DRAM → HBM | 同一批只读唯一源 |
| write | A 批量请求，B 组装并投递 WRITE | B → A BAR1 → HBM | 按实际目的收据核账 |
| pull-gpu | A 准入后主动 READ | B → A 本地注册 BAR1 → HBM | 当前按每个目的读取，重复源计入传输 |

单次耗时可以按 `计划 + 本地查表 + 等待目标可写 + 提交与完成 + 消费可见` 分解。WRITE 还含 A/B 请求往返和 B 端工作，staged 还含本地散拷。重叠区间按时间线并集计。若唯一源为 U 字节、消费者需要 S 字节，直接 READ 约传 S，主存 READ 约传 U 再向 GPU 分发 S。共享高时应实测两条路线的交点。例中 U=9,216 B、S=13,824 B，直接读取有效行仍有 1.5 倍重复源流量。这和物化未选中行引起的整页读放大分列。

## 接入边界与调用顺序

`b47ba1c` 已有已授权 B 端 SHM 导出、A 端源段导入、主动 READ、WR list、SGE、CQE、后台填充以及 `borrow_gpu` 接口。该接口要求现场直接提供每口的目的 slice。本次加入从持有方授权的线性 BAR1 用户映射到本地注册、子视图、回收的实现。已有 `borrow_gpu` 保留，不能与 `map_bar1` 同时配置。默认不会启用 GPU READ。两版 DataSystem 的对象、manifest、读租约和封页协议保持不变。

```mermaid
sequenceDiagram
    participant A as A / PageTransfer
    participant H as GPU holder
    participant B as B / OwnerReadPool
    participant Q as A / URMA
    participant G as A / CUDA
    A->>B: prepare(refs)
    B-->>A: tickets, regions, object offsets
    A->>Q: import B sources by rail
    A->>H: map_bar1(target, stream, rails, generation)
    H-->>A: Bar1Window
    A->>Q: register local mapped_va, non_pin
    loop layer with HBM misses
        A->>A: check generation, translate spans
        A->>G: wait_reusable
        A->>Q: READ list, remote source to local slices
        Q-->>A: CQEs per WR
        A->>G: confirm_drained, consumer fence
    end
    A->>A: close matching sessions
    A->>B: retire(tickets)
    A->>Q: unregister destinations
    A->>H: release()
    A->>Q: unimport sources
    A->>B: close()
```

只有已就绪的不可变源能在稳态消除逐批 B 应用 RPC。新对象、首次准入、失效、迁移和回收仍会触发控制面。B 固定源租约和段，A 每次核验本地许可与版本。退役 ticket 不会物理撤销整个共享段。保持专用隔离池，跨信任域复用前排空和注销。

### 持有方与接口

现场负责验证 CUDA 分配与 BAR1 页之间的真实关联、稳定性、权限和线性连续范围。每次成功映射移交一份独立租约。持有方在 release 之前不得回收、重映射或换代。仅凭数值相似不能建立映射。若 BAR1 只有若干不连续片段，拆成独立授权窗和不跨窗的目标，无法做到时拒绝。仓库不创建物理内存映射，不放宽驱动或系统安全策略。

```python
from hisparse_onload.bar1_read import Bar1Window
from hisparse_onload.pull_native import NativePullBinder
from hisparse_onload.urma_read_segments import NativeReadPoolImporter

def bind_gpu(ep):
    def map_bar1(target, *, stream, rails, generation):
        loan = ep.holder.acquire_linear(target, stream=stream, rails=rails, generation=generation)
        return Bar1Window(device=loan.device, generation=loan.generation,
                          cuda_base=loan.cuda_base, mapped_va=loan.mapped_va,
                          nbytes=loan.size, release=loan.release)

    adapter = NativeReadPoolImporter(ep.library, lanes=ep.foreground)
    binder = NativePullBinder(
        adapter, generation=ep.generation, is_live=ep.is_live,
        wait_reusable=ep.wait_reusable, wait_activity=ep.wait_activity,
        confirm_drained=ep.confirm_drained, map_bar1=map_bar1,
        bar1_max_bytes=ep.registered_budget, max_wr_bytes=ep.max_wr_bytes,
        queue_depth=ep.depth, post_chain=ep.chain, max_dst_sge=ep.dst_sge,
        cq_batch=ep.poll_batch, batch_routing="contiguous",
        stripe_threshold_bytes=ep.stripe_threshold)
    return adapter, binder
```

`ep.holder.acquire_linear` 是现场需要提供的接口示例。它必须保留 CUDA 分配和用户映射，`release` 成功返回 None。失败且已确认无资源时抛 `BindRejected` 或 `BindUnsupported`。未知结果隔离。连接内 `is_live` 必须覆盖持有方失效，确保失效早于回收，已投递请求仍须排空。按[工厂装配](r9-pull-native.md)将同一 adapter 传给 ReadPoolImports，binder 传给 PullTransport，前台 GPU 路径设置 `staging=None`。可在准入时调用 `binder.prepare_gpu(dst, stream=stream)`。不预注册时首次绑定触发映射。

| 输入 | 处理 | 输出与边界 |
|---|---|---|
| 真实 `target.data_ptr()`、`nbytes`、device、stream、generation | 查已持有完整覆盖的窗口，未命中时回调。验证代次、设备、区间、系统页对齐、重叠和预算 | `Bar1Window` 覆盖的映射与 CUDA 基址区分，跨窗拒绝。预算按整窗大小乘注册口数计，包含相同物理窗的重复注册 |
| `lane.send->urma_ctx`、`mapped_va`、大小 | [原生入口](../../hisparse_onload/native/urma_host_cache.c) 使用 `TOKEN_NONE / NON_CACHEABLE / READ\|WRITE\|ATOMIC / non_pin=1 / token_id_valid=0`，核对返回段 | 每口独立本机 tseg。该组权限仅用于现场已验证的本地目的，B 源仍为带凭据的只读段。禁止向其他进程导出本地目的描述符 |
| `ReadWindow`、ref、对象内 src、目标内 dst、n | 校验 ref 与源边界，按当前源段向量重排索引。每个远端连续区间可对应多个本地 SGE，离散远端区间用多 WR | `src=B.seg.va+object_offset+src`，`dst=A.mapped_va+(target.data_ptr()-cuda_base)+dst`。CUDA VA 和物理地址都不直接写入目的 SGE |
| 每口队列、WR、信用额度 | 链式提交，按已接受前缀记账。按 WR ID、口、状态、长度处理乱序完成 | 逐 WR 完成，批量 poll 不改变 CQE 数量。最终须经过 CUDA 消费屏障。异常状态可见 `read_cqe_status`，不输出地址或令牌 |

B089 和当前 UMDK 中，`urma_cp_api.c` 对 UB 的 `token_id_valid=0` 自动分配本地 token ID。UDMA 的 `udma_u_init_seg_cfg` 复制注册标志，`urma_cmd.c` 再填段属性，最后恢复用户是否提供 token 的位。专用注册同时校验本地 token 指针、non_pin、VA、大小、EID、UASID、上下文和属性。现场若有不同 provider，先查返回契约，不能将 MMIO 改走普通 pin。B WRITE 的导入能力未经此处改变。

### 稳态和异常

[窗口池](../../hisparse_onload/bar1_read.py) 持有映射到连接关闭。切层、切目标子视图和源集合变化不会重复注册同一覆盖窗。注册量超过上限时拒绝，先排空再换代，不驱逐在途目标。使用少数固定热槽分配，避免按层持续增加映射。统计中 `pull_bar1_registrations` 累计成功注册口数，`pull_bar1_window_hits` 只统计再次绑定时查到已有窗，`pull_bar1_windows` 和 `pull_bar1_registered_bytes` 为当前值。

[传输层](../../hisparse_onload/pull_transport.py) 首选完全相同的目标、流及源段集合。顺序改变或子集可复用覆盖它的同代会话，`pull_bind_remaps` 包含在 `pull_bind_hits` 中。每次用当前授权窗口验证范围，仅重排段号。物理源段相关对象退役时关闭相交会话。单口调度直接用请求队列，挂起表复用 WR 已算字节数，避免逐 WR 重算 SGE 总长。仍逐次执行消费者等待、投递许可和完成校验。

正常顺序为停止新请求、确认旧消费者、关闭会话、退役 ticket、注销每口本地段、归还映射、关闭导入和控制连接。部分注册失败先撤销已注册口。若排空、注销或归还结果未知，保留目标、会话和相关租约，禁止继续写同一区间。状态 4 优先查本地目的注册和投递上下文，再核对设备选择、授权和偏移。错误码本身不能唯一定位原因。

## 开发机对照

测试基线 `b47ba1c`，B089 SDK，CPU 单核，原生 READ 规划。每个进程预热一轮，再取五轮每次调用线程 CPU 时间的中位数。三对独立进程按旧新、新旧、旧新执行，下表是三个进程中位数的中位数。调度组模拟 CQE，C4 组经过 SDK、规划和软件字节复制。每页 1 行，共 584 B。两组均无实际网卡、GPU 和物理屏障开销。

| 工作负载 | 基线 µs | 新版 µs | 减少 |
|---|---:|---:|---:|
| 单口 32 × 4 KiB WR | 83.237 | 65.900 | 20.8% |
| 单口 128 × 4 KiB WR | 319.828 | 249.983 | 21.8% |
| 双口 128 × 4 KiB WR | 403.813 | 341.456 | 15.4% |
| C4 逐页一行，4 页 | 190.660 | 162.149 | 15.0% |
| C4 逐页一行，16 页 | 509.149 | 402.860 | 20.9% |

[基准程序](../../onload_tests/r9_read_dispatch_cost.py) 和[全部 54 条进程记录](r9-bar1-cpu.jsonl)可复核。旧实现从隔离目录导入，测试驱动和原生规划扩展保持相同。运行前准备本地 SDK 和扩展，选择可用 CPU。

```bash
base=$(mktemp -d)
git archive b47ba1c hisparse_onload | tar -x -C "$base"
for path in "$base" "$PWD" "$PWD" "$base" "$base" "$PWD"; do
  HISPARSE_READ_PLANNER=native taskset -c "$CPU" python3 -B -c \
    'import sys,json; sys.path.insert(0,sys.argv[1]); from onload_tests.r9_read_dispatch_cost import probe; [print(json.dumps(r)) for r in probe()]' "$path"
done
```

B089 和新版 SDK、UMDK 头文件各通过 1,175 项测试和 879 项子测试。每组另有 21 项依赖 CUDA 或实际 Mooncake 服务的用例跳过，vLLM 源码包读取提交号有一条告警。两套头文件下的 [C 和 Python 集成测试](../../onload_tests/test_pull_native.py) 用真实 C 队列封装、模拟注册与 DMA 检查两个目标子区间、128 步、窗口预注册、保护区、跨窗拒绝、半数注册失败、撤权和关闭。另以 37,440 B 真实 C4 布局从模拟 SDK 只读段取数，验证方向探针及 5,696 B 目的整窗。物理验收仍需现场提供持有方、队列、端口计数和实际 CUDA 屏障。
