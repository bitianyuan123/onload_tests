# HiSparse Lab 的本机 RPC、远端取数和 URMA 验证

[有界读租约实现与本机对照](lab-lease.md) · [现场任务](lab-staged-field.md)

本实验仅讨论 staged。A 是运行推理代码和本地 Worker 的机器，B 是远端内存对象的 owner。原始证据见 [HS-089 分解记录](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-19-c4-acquire-breakdown.md) 与[原实现评审](r9-lab-review.md)。以下区分 Lab 原始结果、R9 已有能力和本分支新增实验。本文不指定地址、网口、软件栈或机器版本。

## 3 ms 的含义

Lab `45fe4a1` 使用 DataSystem `153e3f2`。`scripts/hs078-native.py` 在两端复用 [hs063-native.py 的 Worker 启动函数](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs063-native.py#L257)，显式传入 `--enable_urma=false --use_brpc=false`。HS-089 的 D 在 A 事先建立完整副本，E 开始时历史仅在 B。二者每次都恢复同一 GPU 热槽并回放第二步，初始读句柄全缺。下表为每组 30 步、每步 14 次、每次 2 页的**单层单步均值**，单位 ms。

| 组 | Acquire | 其中 SDK | 校验 | 借读其余 | A Worker（含在 SDK） | 客户端计时减 Worker | SDK 每次均值 |
|---|---:|---:|---:|---:|---:|---:|---:|
| D | 6.673 | 4.270 | 0.805 | 1.597 | 0.768 | 3.049 | 305.0 µs |
| E | 13.171 | 10.512 | 0.998 | 1.661 | 6.974 | 3.068 | 750.9 µs |

- 3.049 ms 是 D 每步 14 批之和所对应的均值差。单独诊断轮 D 的 `dispatch − Worker` 为 3.011 ms/步，约 215 µs/批。它覆盖调用排队、IPC、线程调度、编解码和响应接收等。现有记录不足以认定单次 RPC 超过 3 ms，也不足以排除个别长尾。
- 诊断轮 D 的 SDK 分别耗时 0.202、0.416、0.957、3.011、0.816 ms，依次对应 Python 外层、绑定减原生 Client、Client 减 dispatch、dispatch 减 Worker、Worker。E 对应 0.215、0.444、0.988、2.938、7.807 ms。开启诊断后 Acquire 比基准分别高 31.3%、23.8%。禁止将不同轮的嵌套计时相减。
- E 诊断轮 `query_meta` 为 5.357 ms/步。原 DS 在启用副本、Master 有确认副本、允许添加位置、URMA 关闭等条件下，`OCMetadataManager::TryGetObjectData` 可在查询回包顺带返回累计不超过 512 KiB 的数据。2 页为 74,880 B，14 页为 524,160 B，15 页为 561,600 B。超过门槛还可能是部分对象随响应返回。原记录缺少 B 端完整关联，不能把 5.357 ms 全归到目录或传输。
- 原来一整步借读 28 × 37,440 = 1,048,320 B，有效行 108 × 584 = 63,072 B，物化比 16.62。`hs084_batch.combined` 又执行 `b"".join(lease.view ...)` 并以 `mapped=False` 提交。共享内存映射、锁页、CUDA 注册、URMA 注册是不同操作。该步骤不能证明原本拿到的 DS 视图已在 CUDA 注册。GPU 路线见 [H2D 评审和实验](lab-h2d.md)。

## R9 调用链与传输判据

复核版本为 B089 `0d7f0353c` 和主线 `adc5e5569`。这两个版本都在原始 Lab 之后。以下文件名均位于 DataSystem 仓库内。

```text
PageTransfer.gather_batch   HBM 已筛掉命中行
  acquire_staged           按 ref 合并请求，按需减掉本会话已有区间
    acquire[_scoped]_sparse_reads
      全页                 get_read_only_buffers → 普通 Get
      全为单区间           read_intervals → ReadIntervals → 普通区间 Get
      同键多区间、packed   read_intervals → ReadPackedIntervals → A.GetPacked
        A.LoadPacked
          本机已有源       Pin → Copy → output[key]
          本机无源         owner hint 或 QueryMetadataFromMaster → 按 owner 合批
            A.FetchPacked → B.ReadPackedSources
              DMA          B.Pin → GatherWrite → A.ShmUnit → ShmGuard → output[key]
              普通传输     B.Pin → Copy → RPC payload → output[key]
        A.Write + SendPayload → Client.CheckPackedReply → SetNonShmObjectBuffer
  CompactSource → 原始对象偏移映射到紧凑字节 → gather → wait → release
```

1. **SDK 调用与原生调用。** `python/yr/datasystem/{hisparse,kv_client}.py` 中的 `_read_intervals`、`read_intervals` 只有在启用 packed 且本次原生批存在重复键时才走多区间协议。单键单区间退到普通区间 API。超过每键 256 段、每批 10,000 段或 64 MiB 需分批，某些分批还会触发紧凑区重装。混合完整页和区间时分开取数。一次 Python 批、一次原生绑定、一次到 A 的 RPC、一次到 B 的 RPC、一个 WR 不等价。
2. **A 本机。** `src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp` 的 `LoadPacked` 会先查本机并固定对象，命中后仍需将若干源区间复制进紧凑结果。相反，普通完整页 Get 在满足共享内存条件时可返回共享视图。本地精准读节省的字节未必能抵消拼接成本，应在同一批宽下对比。
3. **A 目录和 B 读取。** 本机未命中才用 owner 提示，冷键批查目录，按 owner 并组。提示包含对象版本和位置，B 端重新核对版本并固定源。已确认 owner 不再持有目标时失效并重新查询一次，未知完成不能透明重写。Worker 提示命中只省目录查询，仍需 A 客户端调用和 B 取数。会话内已有足够字节才可以省去两段调用。三种命中必须分别统计。
4. **B→A。** `FetchPacked` 依据 A Worker 的 `IsUrmaEnabled()` 选择。DMA 分支预留紧凑共享内存并把目的段信息放入首个请求。B 的 `worker_worker_oc_service_impl.cpp::ReadPackedSources` 校验源和目的、固定读租约、提交并等待。成功的 DMA 响应必须是 `DATA_ALREADY_TRANSFERRED` 且 B→A 的 RPC 数据片数为零。未启用 DMA 时，B 复制为 `DATA_IN_PAYLOAD`。已选择 packed DMA 后，未确认完成须保留相关内存，不能按 TCP 成功计数。握手缺失可重连一次。旧 Worker 不支持该协议时必须报错。
5. **A→客户端。** `GetPacked` 要求请求不携带客户端 URMA 目的地，结果仍通过 `SendPayload` 发出。B 写入的 A 端 `ShmUnit` 在 `common/object_cache/shm_guard.cpp::TransferTo` 通过引用与回收回调交给消息。客户端 `client/object_cache/object_client_impl.cpp::SetNonShmObjectBuffer` 单片直接移动 `RpcMessage`，多片才显式拼接。IPC 内部是否复制仍需用采样确认。这里没有将 A 端紧凑缓冲直接映射为 CUDA 目的地的契约。客户端 `[Client/WorkerRpc] Get done ... path: TCP` 只描述客户端到 A 的 Get 报文，不会否定 B→A 走 URMA。
6. **普通 Get。** 单区间或整页可能走本机映射、元数据回包、常规远端读取或传输失败后的回退。两版都有 `--enable_transport_fallback`，普通路径需逐项查证。packed 证据不能替普通 Get 作证。双注册槽的 `registered` 组走另外的完整页接口，不能用它来认定 packed 紧凑结果也已双注册。

## 本分支新增的会话区间缓存

`hisparse_onload/lab_rpc.py::RangeCache` 是有上限的本机字节副本，作用在 HBM 未命中之后、SDK 读取之前。默认关闭。上层 `--arm exact` 不缓存，`repeat` 复用 R9 完全相同的选择，`overlap` 使用本实现。在相同预算下比较稳定热点、迁移热点、无复用和跨会话的同键访问。

| 步骤 | 输入 | 处理 | 输出或约束 |
|---|---|---|---|
| 筛选 | `ref, pairs, src, dst` | `compile_spans`，同 ref 求无间隙并集 | `[(offset,size)]`，偏移基于原始对象 |
| 查缓存 | `scope,ref,ranges` | 先取得读 guard，再按会话身份、对象和 `cached_read_version` 查找。按有序区间做差集 | 全命中不调 SDK。相同批次的别名共享一个重装计划 |
| 取数 | 缺口及原作用域 | 按原顺序调用批量 API，逐项核对返回范围和长度 | 私有请求仍经授权检查，范围缺失或短读失败 |
| 装配 | 已有字节和缺口 | 预留新缓冲，按原对象顺序归并，消除相邻边界，整个批次检查后才发布 | `lease.ranges` 表示缓存实际覆盖，经 `RangeMap` 定位本次需要的字节 |
| 回收 | 完成或错误 | 等待 H2D 并归还 guard、SDK 视图和缓存引用。清空时递增代次，迟到填充不得复活 | 未知完成隔离，已被借用的旧版本仍计入预算 |

- 例：第一次需要 [3,5)、[9,11)，第二次需要 [1,6)、[8,12)。第二次只取 [1,3)、[5,6)、[8,9)、[11,12)，即 5 B。第三次仅取 [3,5) 时不发 SDK 请求。缺口较多时成本可能高于重新取一组区间，因此必须同时报告调用数、选择字节、实际物化字节、装配 CPU 及 p99。
- `HISPARSE_LAB_RANGE_CACHE_BYTES` 控制缓存数据区预算，包含回填和被持有的旧副本。条目上限 `HISPARSE_STAGED_CACHE_ENTRIES` 默认 512，每条最多 256 个区间。SDK 在途窗口、锁页中转和 Python 元数据需另计。容量不足、重装后可能超出区间上限或请求整页时直接走原读取，保持整页校验语义。即使多步累计覆盖整页也不会主动预取间隙。
- 限定 `staged + exact + standard + packed` 的内存 `data3`。不与 host cache、R9 SelectionCache、整页提升或二次命中准入叠加。拒绝旧版分块校验对象。只在原先允许标准完整性策略的合成测试中使用，保持严格校验对照组。
- 新增计数以 `read_staged_cache_` 开头。`hits` 为完整覆盖次数，`map_hits` 为同一覆盖版本的映射表复用次数，`misses` 包含 `partial_hits`，`bypass_pages` 是未缓存的读取。`hit_bytes/cold_bytes` 按调用方统计，`read_sparse_raw_cold_bytes/planned_bytes` 对相同计划去重。实际物化看 SDK 的 `materialized_bytes`。`assemble_ns` 和兼容字段 `copy_ns` 计同一时间，不能相加。`used_bytes/peak_bytes` 仅反映数据区。

## 定位单次慢请求

使用 `python -m onload_tests.lab_staged ... --diagnose` 或只在测试进程内安装 `ClientTrace`。挂载前和退出前须停止并发发起新请求。上下文退出后还原共享 reader。默认最多保留 16,384 次调用，溢出弃最旧并累加 `dropped`。诊断样本不含对象键和地址。

```python
from hisparse_onload.lab_rpc import ClientTrace

with ClientTrace(store) as trace:
    run_one_window()
rows = trace.snapshot()
slow = [r for r in rows if r["wall_ns"] > 3_000_000]
```

`wall_ns` 包括 Python SDK 到绑定返回，`binding_ns` 为同线程进入原生绑定的耗时总和，缺失时为 null。`thread_cpu_ns`、`binding_cpu_ns` 只计当前线程。墙钟减线程 CPU 包含等待 GIL、抢占、阻塞和其他线程工作，不能直接归到网络。`ok` 表示读取接口已返回，后续校验、搬运和注意力仍应独立检查。按 `binding` 区分普通、单区间、多区间路径，按批和步骤分别计算 p50/p95/p99、超过 3 ms 的次数与分母。把预热、建连、诊断开销和持续运行分开。

### 可选的 DS 侧分段打点

两个补丁只适用于上述两个 R9 版本。先在隔离工作树中检查并按组应用。无须改变数据协议。不能直接套到原 Lab 的 `153e3f2`。以下 `LAB_ROOT` 指本分支仓库，`DS_ROOT` 指待验证的 R9 DS 工作树。

```bash
git -C "$DS_ROOT" apply --check "$LAB_ROOT/patches/lab-ds-packed-trace.patch"
git -C "$DS_ROOT" apply --check "$LAB_ROOT/patches/lab-ds-packed-gather.patch"
git -C "$DS_ROOT" apply "$LAB_ROOT/patches/lab-ds-packed-trace.patch"
# 在另一份同基线工作树中保留同样的 trace 补丁，再单独叠加 gather 做配对。
```

重建 A Worker 并确认实际进程加载了该产物。诊断组才开启 `--hisparse_owner_hint_trace=true`，按 DS trace ID 在本机关联下列成功事件，归档时将 ID 映射为短序号。失败和超时依据错误返回、隔离计数和对应调用单独统计。不得用时间相近代替一一配对。

| 日志标识 | 计时含义 |
|---|---|
| `HiSparse lab dispatch` | queued=1 才有 dispatch_us，含提交前处理、入队等待和取出后的上下文恢复。queued=0 为直接处理 |
| `HiSparse lab get` | validate_us、load_us、reply_us、send_us。send 只计 Worker 提交响应与发送接口耗时，不保证客户端已经收到 |
| `HiSparse packed keys=` | 原有 Owner 提示命中、需查目录的键数、远端分组数和 refresh |
| `HiSparse lab load` | local_probe_us 含本机固定和复制及提示查询，directory_us 含批查与结果装配，routes_us 含分组和日志，pull_us 覆盖远端组关键路径。refresh 单列 |
| `HiSparse lab owner` | 每个 owner 的 setup_us、request_us、verify_wrap_us。含建连重试次数 attempts、应交付 bytes、原始 RPC 数据片数 rpc_parts 和 dma |
| `HiSparse packed source keys=` | B 端原有 VLOG(1)，输出 dma、pin_us、copy_or_plan_us、post_wait_us。配套 gather 补丁还输出 gather_calls 和 planned_wrs |

`load` 含在 `get.load_us`，各 owner 的请求又含在 `pull_us`，跨 owner 可能并行。客户端 `dispatch` 包含 Worker 的响应过程。只能比较同批次的对应窗口。详情见[系统性能取证](lab-profile.md)。

## URMA 启用与实验

1. 使用现场匹配的 UB 软件和驱动，确认两端 Worker 构建包含 `USE_URMA`（两版 `build.sh -M on`），启动均有 `--enable_urma=true`，记录实际加载库、有效参数、连接与内存注册结果。两版 Worker 开关默认关闭。主线还检查运行时状态和对端准入。不能用 Python 的 `packed_intervals=True`、客户端环境变量或仅有成功初始化作证明。
2. 保持残余流量可量化，先关闭 URMA 建远端普通传输对照，再在两端开启。确认 A 无历史副本、B 独占源，抽取成功批次核对 B 的 `dma=1`、A 的 `dma=1 rpc_parts=0`、相等的区间字节和校验结果，外加驱动 post/completion 成功与端口收发增量。相同请求 `dma=0` 是普通回包。只有一侧日志时应注明缺证。重试、拒绝、回退、错误码、超时和无法关联的批次数不得省略。
3. A 的 `--hisparse_owner_hint_entries=0` 为目录缓存关闭对照，试验组可用 4096，固定 `--hisparse_owner_hint_ttl_ms=10000`，再做 TTL 到期、owner 迁移或受控销毁重建。对比 cold/hits/refresh 和 directory_us。B089 需 `--enable_worker_worker_batch_get=true` 才建跨 owner 线程池，主线直接创建。仅一台 B 时固定 `--packed_read_parallelism=1`，多个独立 owner 才扫 1/2/4/8。
4. 两版可分别测 `--urma_event_mode=false/true`，每轮重启并报告核占用和调度；只有 B089 扫 `--urma_poll_size=8/16`。短诊断可用 `--enable_urma_perf=true`。一轮 JFC 取多个完成记录与一个 WR 内多 SGE 的效果应分列。无硬件证据时不可宣称物理口、CQE 或带宽收益。
5. `patches/lab-ds-packed-gather.patch` 在 B 端把 NUMA→chip 查询从每段变为每键一次，并复用跨批临时向量。在每批最多 256 段且不增加提交次数的条件下，优先用 247=19×13 段分批。只在 WR 总数减少且新最大单 WR 字节数不超过原最大值时改分组。仍逐 WR 请求完成通知、各批同步等待。未改变所有权、目标偏移推进、超时和隔离规则。B089 可在同一 WR 内折叠连续 SGE，主线的设备最大写长度仍由原检查保护。

分别对原版与补丁版 B 重建、复测。以下探针使用分块校验的专用测试数据和单 owner，独立于 `overlap` 的 data3 回放。先按探针要求设置配置，`CONFIG` 指向本机私有配置，`OWNER_ID`、`CONSUMER_ID` 为现场标识。

```bash
export HISPARSE_SPARSE_CHUNK_BYTES=576 HISPARSE_CHUNK_INDEX_MAX_BPS=0
export HISPARSE_INTEGRITY_MODE=strict
for shape in 3,85 2,128 2,130 4,123 2,256 4,130; do
  n=${shape%,*}
  r=${shape#*,}
  python -m onload_tests.packed_interval_probe --config "$CONFIG" \
    --owner-id "$OWNER_ID" --consumer-id "$CONSUMER_ID" --mode packed \
    --objects "$n" --batch "$n" --ranges "$r" --chunk-bytes 576 \
    --warmup 10 --iterations 100 --check-every 1 || exit 1
done
```

260 段从 256+4 改为 247+13，计划 WR 由 21 个降至 20 个。≤256 段不改变分组。额外规划也有 CPU 开销，必须检查端到端 p99。这里给出功能和诊断样本量，正式 p99 需禁用诊断、增加样本并做独立配对。规划数不能当作硬件计数。开发机对两版同时应用上述两个补丁，复用已有依赖与生成头，AArch64 交叉编译器在 `-mcpu=neoverse-n2 -DUSE_URMA -fsyntax-only` 下检查两版各两个完整 Worker 翻译单元，均通过。另提取补丁中的 C++ 规划器逐个验证 1 至 10,000 段与等长场景动态规划结果一致，并验证混合长度的最大值保护。原生 Worker 构建、真实 URMA、CUDA 和性能收益仍待现场验证。
