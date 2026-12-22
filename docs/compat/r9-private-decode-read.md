# R9 持续 decode 中由 A 发起的 GPU READ

> 本文保留原版本的验证范围。新一轮请使用 [v10 现场任务](r9-v10-field.md)和[多请求 READ 设计](r9-read-fusion.md)。

[本轮现场任务](r9-v9-field.md) · [逐步增量与退役](r9-step-write.md) · [封页归档复核](r9-postseal.md) · [BAR1 注册](r9-bar1-read.md) · [V8 记录与系统剖析](r9-v8-observe.md)

## 区分四组实验

| 来源 | 已有证据 | 能回答的问题 |
|---|---|---|
| p2r23 单口硬件穿刺 | A 的 Jetty 发起 READ，B 源在 DRAM，A 本地 non-pin 目的映射至 GPU。大页源 4 KiB 单在途，投递到 CQE 的 p50/p99 为 2.59/3.16 µs | 说明该硬件路径可用。未覆盖 DS 私有对象授权、GPU 消费屏障、双口和持续回放 |
| r9-seal 实机 | 同一回放 g4d1 的 staged 与 B WRITE 整体吞吐分别为 19.638、27.649 tok/s，活跃批 p99 分别为 168.772、95.730 ms，三轮汇总 | 说明封页挪出前台后长尾明显变短。旧 staged 未开 packed，无法从差额推导 A READ 的收益 |
| [R9 v8 现场](r9-v8-return.md) | 表 09 同轨迹下 A READ 到 GPU 与到主存稳态分别为 357.90 与 267.77 token/s | 单口持续 decode 已打通，仍需复测批 p95、双口及本次改造 |
| Lab V8 实机 | 注册池源、复用槽、同一步聚合有收益。加大深度的候选 p99 从约 349.10 增至 379.73 µs。5 个 pool-read 慢调用与 GC 重叠，3 个 gen1，2 个 gen2 | 用于选择假设。负载与软件栈不同，不能与 R9 跨表排名 |

[复算入口](../../onload_tests/r9_seal_archive.py)能从各轮记录重算吞吐。原归档缺逐轮活跃批与 onload 的完整分布。新回放保存独立进程、阶段、路径、字节和分位数。CPU 验证见文末。下图对应原始按页封存回放。使用逐步确认时，历史映射不变，新增行采用独立的 [StepJournal](r9-step-write.md)。

## 数据与控制如何走

A 是推理主机，B 是存储主机。图中实线为控制流和操作，虚线为被读取的字节。

```mermaid
sequenceDiagram
    participant F as A ReplayKV
    participant P as A PullTransport
    participant B as B PrivateOwnerReadControl
    participant M as B DataSystem SHM
    participant G as A Jetty / GPU
    F->>G: allocate slots, optional prepare_gpu
    F->>M: put_batch(history)
    F->>P: prepare_reads(history)
    P->>B: prepare(scope, op_id, key, size, digest)
    B->>M: verify record, placement, lease
    B-->>P: segments, bindings, tickets
    loop step × layer
        F->>F: resident, private tail, sealed misses
        F->>P: ref, layouts, (offset, slot)
        P->>G: wait_reusable, READ WR list
        M-->>G: selected ranges to BAR1
        G-->>F: CQE validation, visibility
        F->>G: index_select, attention
        F->>F: append row, poll seals
        opt completed page on seal worker
            F->>M: commit_group
            F->>P: prepare_scoped(write)
            P->>B: incremental prepare
            B-->>P: new bindings
            P-->>F: install refs
        end
    end
    F->>P: retire scope
    P->>B: drained, retire(tickets)
    B->>M: release leases
    B-->>P: ACK
    P->>G: close bindings, unmap, release holder
```

私有回放由请求自身生成历史。没有跨请求前缀 resolve，历史 key 由 put 的返回值登记。公开前缀仍使用原有协议。跨请求合批只共享一次提交机会，每个请求单独持有身份、版本、读权限和 GPU 槽。

| 路径名 | 前台寻址与动作 | 关键成本 |
|---|---|---|
| staged | 本地 SDK 按对象与区间批读，A 的 DRAM → GPU | 多轮 Get、压紧及 H2D |
| packed | 同一对象多区间一起取 | 服务端装配、区间描述、H2D |
| pull-host | A READ → 固定双注册 pinned slab → GPU | 去重后的唯一源字节、CQ、H2D |
| required | A 发请求给 B，B 组装并发起 WRITE → GPU | 方向特有的控制请求、B 查表和投递、通知与可见性 |
| pull-gpu | A 查本地授权表，发起 READ → 本地 BAR1 → GPU | A 规划、投递、CQ 和 GPU 可见性。多个目的重复取同一源会多读 |

`required` 这个**对照臂名**始终要求 B WRITE 证据。另一个臂 `pull-gpu` 也采用 SDK 的 `rh2d_mode=required` 来禁止中转回退，同时必须协商出 `intervals=pull`。两者都可读本请求尚未发布的本地尾页。已封存冷行走直通，尾页的 D2H、局部读和更新需要独立计费。

## 接口、地址与生命周期

现场兼容模式由两端显式选择。成功 READ 可在特定 provider 上按 WR 推断零长度 CQE 的字节，重叠页注册仍需检查实际对象范围。见[新版边界](r9-step-write.md)。

| 输入 | 组件内处理 | 输出与下一使用者 |
|---|---|---|
| 请求范围、历史 ObjectRef | [ReplayKV](../../onload_tests/replay_kv.py) 在整个请求历史就绪后 prepare。A 本地 guard 从准入持有到 B 的 retire 回执 | [私有控制](../../hisparse_onload/private_read.py) 只传 key、size、digest、source_scope、op_id。会话另校验 session、generation、seq |
| B 的已认证对端、独立 SDK 根对象、授权范围 | 按 scope 分组，最多 1000 条记录一次 Get。两键写读 intent，三键写读 receipt。新绑定 D1 由操作 ID 重建期望身份，仍需验证物理数据。重建引用并核对身份，B 按至多 64 个对象一组检查唯一位置，获取 scoped read leases | [OwnerReadPool](../../hisparse_onload/read_segments.py) 持有源许可和租约。返回新增注册段、段号、偏移、大小及票据。源注册必须限定单一信任域 |
| 缺失逻辑行 p、热槽 j、层 l | page, off = divmod(p, page_rows)。state.pages[l,page,shard] → ref。每个布局片段的源偏移为 object_offset + src.offset + off × src.stride | [PullTransport](../../hisparse_onload/pull_transport.py) 校验本地作用域和版本，将行对编译成若干 (segment, src, dst, n)。每个窗口最多 64 个源段，每次规划最多 4096 段数据 |
| 槽 s、层 l、连续目标 slab | [GpuTargetPool](../../onload_tests/replay_targets.py) 复用各层视图。目的相对偏移为 (s × layers + l) × layer_bytes + dst.offset + j × dst.stride。检查设备、边界和重叠 | 同层合批以 slab 为唯一目的。按 rail 额度发 WR list，一个远端连续源可对应多个本地 SGE。投递次数、WR 数、CQE 数和轮询次数分别统计 |
| CUDA 流、完成状态 | [RegisteredReadSession](../../hisparse_onload/urma_pull.py) 等待上次消费结束，逐一校验乱序 CQE 的标识、归属、状态与长度，确认设备可见 | 按层视图以 s × layers × hot_rows + j 选择行，送入 attention。启用 batch index 时同一层只做一次批量选择 |
| 每层新增的 KV 行 | [PrivateTail](../../hisparse_onload/private_tail.py) 维护私有尾页。满页由 [DeferredSeals](../../hisparse_onload/async_seal.py) 分组提交，后台增量 prepare 成功再安装 | 过渡期读取原尾页。按实际访问分为 read_tail_selected_bytes、其中 read_sealing_bytes、pull_history_selected_bytes、pull_sealed_selected_bytes。写入 512 个对象不等于读回了 512 个对象 |

**失效与释放。** 旧 scope、版本变化、目的重叠、越界、未准备、冲突身份均拒绝。完成数不明、控制回执丢失、撤权未确认时隔离资源并停止相关请求。只在确认消费者退出后复用热槽。A 排空相关会话和窗口，B 按票据释放许可与租约，A 收到回执后才放本地 guard。连接结束时关闭导入、注册与持有方分配。独立端口必须有独立 Jetty/CQ。禁止依靠超时释放在途 DMA。

**仍有控制面。** 授权有效期内读现有对象无需为每行发送元数据 RPC 或调用 B 发起 WRITE。新页确认、源授权、退役仍有控制往返。后台工作会竞争 CPU、锁、带宽和 SDK 窗口。队列满、尾页预算不足或请求结束时仍可能前台等待。撤权必须停发并双方排空，改变 ACL 不会让已导出的段立即失效。该实现不宣称任意共享租户下的硬件页级隔离。

## 现场 provider 需要提供的接口

在已认证的私有控制连接上使用两个新工厂。公开对象探针保留原协议。切换到私有回放时双方协商独立的连接代和新会话，客户端插件按 `options.private_decode` 选择下面的接口。每个回放子进程使用新会话，不能从 JSON 中复用旧 seq、票据或进程指针。

```python
from hisparse_onload.private_read import open_private_owner, open_private_reader
from hisparse_onload.urma_read_segments import NativeReadPoolExporter, NativeReadPoolImporter
from hisparse_onload.pull_native import NativePullBinder

def owner_endpoint(root, library, contexts, *, owner_id, acl, peer, limits, reserve, chunk):
    export = NativeReadPoolExporter(library, contexts=contexts)
    return open_private_owner(
        root, export, owner_id=owner_id, authorize_scope=acl,
        session=peer.session, generation=peer.generation, limits=limits,
        reserve_bytes=reserve, chunk_bytes=chunk)

def reader_endpoint(mode, library, lanes, *, peer, callbacks, limits, queue, map_bar1, bar1_budget, slab):
    importer = NativeReadPoolImporter(library, lanes=lanes)
    direct = mode == "required"
    if mode not in ("required", "staged") or direct != (slab is None):
        raise ValueError("check READ destination")
    bind = NativePullBinder(
        importer, generation=peer.generation, is_live=callbacks.is_live,
        wait_activity=callbacks.wait_activity, wait_reusable=callbacks.wait_reusable,
        confirm_drained=callbacks.confirm_drained, map_bar1=map_bar1 if direct else None,
        bar1_max_bytes=bar1_budget if direct else 0, **queue)
    if not direct:
        bind.register_host("staged", slab)
    return open_private_reader(
        peer.exchange, importer, bind, staging=slab, limits=limits,
        session=peer.session, generation=peer.generation)
```

- B 提供同一 namespace 下独立的、指向 B 的易失 staged SDK root。授权回调由可信调度器或独占、预授权的本次 namespace 生成，只接受这个根下的 private 或 private-d1 子范围，不能由 A 自报权限。调用返回对象处理 JSON 并回传结果。关闭后取 `server.stats()`，保留 `record_get_calls`、`record_get_ns`、`authorize_ns`、`prepare_ns`、`retire_ns` 和 `pool`。其中 `owner_location_ns` 与 `owner_lease_ns` 在 `owner_acquire_ns` 内，后者还含元数据许可检查。SDK 摘要与 buffer 获取的进一步拆分需要 SDK 自身计数。
- A 插件仍注册在 `hisparse_onload.pull_transports`。入口接收 reader、owner、mode、profile、namespace、options，返回工厂创建的 PullTransport。连接、队列、BAR1、CUDA 可见性及错误回收由现场适配。参数签名参照 [NativePullBinder](../../hisparse_onload/pull_native.py) 和[原生接口](r9-pull-native.md)。`is_live` 只查本地授权状态。使用本地已授权且与 Jetty 同上下文的映射，不能用普通 cudaHostRegister 代替 BAR1 映射。
- `limits` 必填 max_entries、max_bytes、max_registered_bytes、max_segments、isolated。仅在实际单一信任域隔离时设置 isolated=True。两端的 max_entries 不小于 plan.read_capacity.objects，max_bytes 不小于 payload_bytes，B 的 SDK 窗口另加 reserve 和其他在途占用。按实际 SHM 段页对齐、上下文数和导入 rail 数分别核算注册费，注册保留到会话结束。预检值覆盖正常在途请求，延迟退役、并发发布及注册碎片需额外留量。A 的 hot_bytes 仅为 GPU 热区净大小。跨注册段的对象、超出预算及不独占的对象必须失败。
- `queue` 至少有 max_wr_bytes 和 queue_depth。post_chain、max_dst_sge、cq_batch、spin_polls 和 batch_routing 按设备能力与实测选择。禁止把单次 post 等同于单次硬件 doorbell。所有回调都要对失败负责，不能用空实现满足可见性和排空。
- 生产共租还需服务端租户认证、绑定撤销、进程崩溃对账和硬件隔离。当前读取新页控制记录依赖两版 SDK 的私有存储接口，后续上游化应把范围校验与批量解析变成公开接口。此次只接入合成回放，未改推理框架调度器或实现 CUDA Graph 捕获。

## 持续回放的证据检查

[回放矩阵](../../onload_tests/residency_matched.py)复用 r9-seal 策略。所有 DS 组共用同一个基准配置。读插件覆盖文件唯一顶层字段是 read_transport，不能覆盖 Worker、认证或写参数。对比时校验共同 SDK、部署、拓扑、进程亲和性、工作量、轨迹和最终写协议，路由配置单独生成带密钥的指纹。所有 DS 组使用相同槽池和分配工厂。[校验器](../../onload_tests/read_replay.py)按实际协议分别校验前台字节、尾页字节、各口总量、WR、CQE、增量授权、全部退役和 BAR1 注册生命周期。它不能仅凭软件计数证明 PCIe 流量或物理端口。

[慢层分析器](../../onload_tests/r9_read_profile.py)读取一轮结果和完整逐层诊断，按时间与请求顺序核对计数总量。区分完全驻留、仅私有尾页和含远端 READ 的批次，最后一类可能混合尾页，保留最慢的 12 个实际样本。B089 与新版分别用 128 步 CPU 时间线跑通 pull-host、pull-gpu 的分析和 GC 对齐。A 的 transfer_ns 包含 WR 规划、队列和等待，B 的 prepare_ns 包含授权与源池准备。不能汇总父子计数或把跨机时间相加当作前台墙钟。

## 从瓶颈到实验

| 证据与风险 | 已落地的改动 | 需要实机判定 |
|---|---|---|
| 历史对象越多，原先每批新增授权都重建活跃 key 集、重排区间 | A/B 维护活跃 key 与按段有序的区间。增量只查相邻区间，顺序追加走 extend，大批删除统一过滤 | 随机中间插入仍可能移动 O(n) 项。看授权 p99、B location、lease、登记以及 peak_live_bytes |
| 逐行短消息容易受每层固定成本限制 | 单 slab 跨请求复用，每层复用 tensor 视图，已持有 guard 的私有对象只查版本。同层合批、原生 WR 规划、批量 attention 索引均可单独控制 | 对照相同 miss、远端实际字节、扇出、分布和步数。看每层 bind、post、CQ 等待、CPU 和带宽。热点高时还要比较 HBM 全命中层 |
| 多路并发可能引入等待与 CPU 争用 | 复用队列并按额度并发，分别记录 wait_reusable、post、poll、CQE 校验和可见性。封页组批在后台执行，持有旧页到确认 | 诊断主线程和封页线程争用、NUMA、IRQ、futex 等待对象。ARM 上先隔离提交与忙轮询核，再在相同 CPU 预算下比较自旋和唤醒。不能在没有 fence 时并发复用同一槽 |
| 异步封页会改变实际取数来源 | 每组记录 submitted、confirmed、等待、反压及新增页 prepare。过渡态计入尾页 | 先对照 sync 或 g4d1fence，再做自然 g4d1。即使逻辑 miss 完全一致，两轮在途尾页字节也可能不同。等负载策略比较和等传输字节路径比较分开报告 |
| 框架、分配或 GC 可能造成共同长尾 | 分离进程 CPU、主线程 CPU、逐层边界、GC 起止与代次，诊断轮独立运行 | 对同轨迹做默认、预收集、冻结三组，包含初始化、恢复、RSS、长跑泄漏；结合调度与采样验证，不能仅凭时间重合定因 |

## 开发机证据

CPU 进程使用两份真实 SDK 的 Python 代码和本地 KV 替身、两个独立根对象、真实授权协议、原生 WR 规划与乱序完成模拟。无真实 URMA 链路或 GPU。验证代码和观测口径可用以下入口复现。

```bash
HISPARSE_REPLAY_BATCH_INDEX=1 HISPARSE_READ_PLANNER=native \
  python3 -B -m onload_tests.r9_private_loopback --steps 128 --join-read
python3 -B -m onload_tests.r9_grant_bench
python3 -B -m pytest -q onload_tests/test_private_read.py onload_tests/test_read_replay.py \
  onload_tests/test_read_extent_index.py onload_tests/test_replay_targets.py onload_tests/test_r9_gc.py
```

4 请求、同时 2 个、2 层、128 步，split-kv、每页 4 行，每行 8 B。仅为检验流程的微型张量。CPU 工具的 mode 字段指 SDK 模式，required 在此夹具里始终注入主动 READ。每个变体校验 1,024 个新增 KV 行和 1,024 次 attention 输出。历史 32 个对象，增量 512 个，峰值 272 个，544 个全部回收。历史授权 4 批，新增授权从逐对象的 512 批变为每 4 页一组的 128 批。

| 相同输入，固定同步封页 | READ 目的字节 | 批次 | post_chain 次数 | WR / 完成 | SGE |
|---|---:|---:|---:|---:|---:|
| 逐请求 | 2,240 | 256 | 512 | 512 / 512 | 560 |
| 同层合批 | 2,240 | 128 | 256 | 512 / 512 | 560 |

该轮 8,384 B 真实缺行由历史页 256 B、重新访问的新增封页 1,984 B（248 行）和私有尾页 6,144 B 组成。后台封页的其他轮次曾出现 16 B 由尚未完成的尾页提供，因此测试只对同步封页强制相同远端字节。提交次数下降不代表 DMA 或 p99 同比下降。

[增量索引微基准](../../onload_tests/r9_grant_bench.py)每次追加并撤销 4 个 4 KiB 对象，单模拟注册段，100 轮丢前 10，GC 在测量内关闭。分别通过 PYTHONPATH 加载旧版 e7911304 和本版的 read_segments，使用相同脚本，开发机一次复测中位数如下。

| A 已有对象 | 旧版 µs | 增量索引 µs |
|---:|---:|---:|
| 128 | 35.56 | 15.53 |
| 1,024 | 185.44 | 15.68 |
| 4,096 | 737.74 | 15.83 |

该数值只覆盖 A 的 install + retire，不含 RPC、硬件注册、CUDA 与真实传输。B089 和新版各通过 1,223 个测试和 962 个子测试，各跳过 21 个依赖 CUDA 或实机服务的测试。两版均出现 vLLM 测试环境缺少自动生成的版本模块警告。控制消息出错、旧授权、重叠、退役回执丢失、错误位置、供给不足和单路失败均有独立回归。参见[持续回放](../../onload_tests/test_read_replay.py)、[私有协议](../../onload_tests/test_private_read.py)、[BAR1 目标](../../onload_tests/test_replay_targets.py)与[队列测试](../../onload_tests/test_urma_pull.py)。
