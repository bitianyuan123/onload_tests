# Mooncake 的 staged、RH2D 与注册内存

> 本文记录前一阶段基线。R9 的精准读取、可信易失对象和 owner v2 以[读路径设计](r9-exact-reads.md)和[现场任务](r9-exact-field.md)为准。原有 strict 配置继续有效。

[Store 协议与源码对照](mooncake-store.md) · [会话](../../hisparse_onload/mooncake.py) · [注册实现](../../hisparse_onload/mooncake_transport.py) · [双模式测试](../../onload_tests/test_mooncake_transport.py) · [两框架接入测试](../../onload_tests/test_mooncake_frameworks.py)

## 设计目标与状态

长上下文 decode 只取模型本步选中的历史 KV。A 是挂 GPU 的消费端，B 提供容量。两端在同一受信租户内通过不可变对象键和摘要确认身份。框架沿用 `PageTransfer`，既不传主机地址，也不解析副本描述符。以下几种内存分别核算，默认都不额外开启。

| 内存及目的 | 谁分配、谁使用 | 当前实现和证据 |
|---|---|---|
| A 的热页缓存 | HostPageCache 分配 CUDA pinned slab。Mooncake 原生传输或站点 URMA 将整页写入确定槽，命中后只做选行 H2D | 两种注册接入已实现。真实 TCP 下验证原生 register_buffer、两槽定址写与注销。CUDA pin、站点注册和 H2D 用 CPU 模拟 |
| B 的原生源池 | Mooncake BufferPool 提供一个长期租约，站点对该区注册一次，逐批分配连续子区，交由已授权的队列读取 | 已运行真实 BufferPool、稀疏和整页读取及切片检查。URMA 注册、双轨 WRITE、CQ 和 GPU 可见性使用模拟 |
| 可选的原生存储池 | 有 CUDA 的供给节点用自有 pinned slab 调用 Mooncake 的 mount_segment(buffer_ptr=...)。Transfer Engine 在挂载存储段时注册相同地址 | 已实现适配和挂载、卸载、异常测试。仅在提供该重载的构建可用，开发机 0.3.14 wheel 不提供。没有实际挂载或 UB 硬件结论 |
| A 的 GPU 热槽 | 站点 destination exporter 授权精确目标区间。B 完成写和排空后，A 再验证消费流可见性 | required 的单对象和批量入口、失败隔离已通过 CPU 验证。物理端口、GPU 直写、真实 p99 仍待现场证明 |

普通 B 节点没有 GPU 时继续由 Mooncake 提供全局存储并单独注册源池，无需在 B 安装 CUDA 驱动。挂载全局存储会增加可放置容量。A 的热页缓存和 B 的源池均为有限的额外工作区。三者禁止重叠，登记给不同传输引擎的凭证不能互换。

## 按缺行选择数据路径

~~~mermaid
flowchart LR
  M[准入解析 manifest 并保留 ObjectRef] --> D[每层先判断 HBM 缺行]
  D -->|命中| F[同一步 attention]
  D -->|缺行| P{PageTransfer}
  P -->|A 热缓存命中| H[选行 H2D]
  P -->|staged 未准入| S[Mooncake 整页或校验块读到 A]
  S --> H
  P -->|staged 已准入| C{填充方式}
  C -->|copy| X[A 收到并校验后再拷入缓存]
  C -->|mooncake| N[原生范围接口按槽偏移填充 A]
  C -->|dualreg| U[B 的已验证源经站点 WRITE 填充 A]
  X --> H
  N --> V[A 校验整页与长度]
  U --> V
  V --> H
  P -->|required 冷读| G[B 取校验块并重排源字节偏移]
  G --> W[站点按 SGE 与 WR 写入 A GPU]
  W --> Q[CQ 排空和消费流可见性确认]
  H --> F
  Q --> F
~~~

`required` 默认仅走设备路径。需要显式设置 `host_cache.allow_required_hits=true` 和 `fill_path=copy` 才允许独立预热的本机页参与。严格直通对比应去掉 host_cache。RH2D 的一条 WRITE 只更新 GPU，无法随之获得 A 的主机副本。站点能力缺失、授权被撤回、摘要不符或完成不确定时，该步不能消费目标行。只在明确的 `open_store(..., host_only=True)` 元数据或主机客户端禁用设备配置。

### 配置与依赖

下面的 `cfg` 沿用 [Store 配置](mooncake-store.md)，其中 `mooncake` 是原生 setup 参数。使用受信的已安装入口名称替换示例的 site_owner 和 site_export。生产路径没有 mock 开关。

~~~python
from hisparse_onload import PageTransfer, open_store

cache = dict(capacity_bytes=64 << 20, admission_hits=2)
native = dict(cfg, rh2d_mode="staged", host_cache=dict(cache, fill_path="mooncake"))
rails = dict(
    transport="registered", rails=["u0", "u1"], queue_depth=4,
    max_src_sge=4, max_wr_bytes=65536, stripe_threshold_bytes=32768,
    transport_options=dict(owner_endpoint="site_owner", destination_exporter="site_export"),
)
site = dict(cfg, rh2d_provider="multirail")
staged = dict(site, rh2d_mode="staged", rh2d_multirail=rails, host_cache=dict(cache, fill_path="dualreg"))
direct = dict(site, rh2d_mode="required", rh2d_multirail=dict(rails, device_gather_limit=8))
tx = PageTransfer(open_store(direct), profile=True)
~~~

- 对照组 `rh2d_mode=staged` 可省略 provider，`host_cache.fill_path=copy` 保留中转复制。原生 `mooncake` 填充与显式 provider 互斥。双注册指向同一 A 端地址，原生 TCP 测试只能证明 Store 接受该地址。现场需检查 `protocol=ub` 的构建、设备发现、实际加载的 liburma、注册区间、对端计数及断链反证。
- `dualreg` 需要 multirail transport 实现 `register_host_slab`。站点 exporter 返回的句柄提供 `export_slot(offset,size,rails)`、`close`。该配置只影响已准入页的填充。第一次访问尚未准入时，staged 仍可按分块校验取少量字节。为隔离全路径注册效果，可设 admission_hits=1，并保证缓存大于单页。
- `required` 缺少设备 provider 或 CUDA 目的地会失败。除 multirail 外也可显式选择已有的 verified device provider。禁用 `auto` 回退。`device_gather_limit=0` 使用逐对象源，非零时需要 A 的 export_device_batch、B 的 gather_device_batch 以及 `HISPARSE_DIRECT_DEPTH=1`。单对象模式可另测有界 direct pipeline。对比时固定选行、队列能力、连接数和时序策略。
- `mooncake_options.ranges=required` 检查原生范围接口，与设备 required 的语义独立。A 和 B 保持 `HISPARSE_READ_POLICY` 及各成本阈值一致。建议先用 2 自动选择，对照 0 整页和 1 区间。常用优化包括 `HISPARSE_NATIVE_NX_BATCH=1` 批写、`HISPARSE_LIVE_MANIFEST_BYTES` 只读清单、`mooncake_options.snapshot_keys` 有界原生位置快照、同键多段聚合和免拼接校验。共享 PageTransfer 的异步写回、尾页与缓存流水线仍须按调用方能力开启。DataSystem worker 的整页提升开关对 Mooncake 无效且会被拒绝。

## B 的长期源注册与单次授权

~~~python
from hisparse_onload.urma_owner import open_registered_pool_endpoint

owner = open_store(owner_cfg, host_only=True)
arena = owner.register_mooncake_source_pool(owner.window_bytes, site.register_source_pool)
endpoint = open_registered_pool_endpoint(
    limits, resolve_object=trusted_resolver, register_slices=arena.register_slices,
    write_library=write_library, post_chain=1, cq_batch=16,
)
~~~

`site.register_source_pool(view)` 由部署方实现。它接收一次只读的原生 BufferPool 连续视图，注册后返回有 `bind_slice(offset,size,descriptor,rails=...)` 和 `close()` 的句柄。每次 bind 只授权本次源切片和经认证的目标、队列，返回 [OwnerRegistration](../../hisparse_onload/urma_owner.py)。其 `release` 只回收本次队列与绑定，最后由句柄 `close` 撤销整池注册并明确返回 None。站点可直接使用已接入的 URMA 队列实现。缺少站点凭证时不能通过传地址绕过。未选择长期注册时仍可由站点对每次有租约保护的 BufferHandle 做注册。

| 输入 | 处理 | 输出与约束 |
|---|---|---|
| A 的 key、size、digest、原页 spans 和目标授权 | B 的 trusted_resolver 必须完成租户、请求、版本和存续检查并返回 (owner, ObjectRef)。批量调用也可接入 OwnerMetadata 的会话授权。_PinnedSource 持有 SDK 读租约 | 未获授权不绑定，不能从客户端裸 key 推导权限 |
| B 的校验块范围 | 原生 get_into_ranges 一次提交多键多段，目标偏移是本批子区起点加分段前缀和。整页也按已校验的 data 或 data2 键中的对象大小分配 | 逐项检查完成长度并验证所有摘要。原生目标已连续时无需再做 CPU 拼接 |
| 已校验的只读子视图 | 检查所属活动批次、原始导出对象身份和实际范围。采用相对整池的偏移绑定站点注册，WR 再使用相对该源切片的偏移 | 远端不会收到可自行复用的存储指针。站点负责限缩源和目标边界 |
| 成功、超时、单轨错误 | 调用方按原协议确认完成、可见性和释放。只有原批最后一个导出视图释放，子区才合并回空闲表 | 池满立即失败，不越界分配。未确认完成持有租约并隔离。必须排空后关闭服务、释放请求与 store |

推荐将 `OwnerGatherService.source_cache_bytes=0` 与长期注册源池配套。普通 B 软件缓存复制出的视图不属于该注册池，绑定会被拒绝。需要比较 B 端软件缓存时，改用支持这些缓存页的逐次站点注册。保留 A 的缓存不受此限制。B 的源池按批分配，部分视图存活会保留整批占用，需观察 `mooncake_source_active_bytes` 和 `mooncake_source_peak_bytes`，容量不超过 SDK window_bytes。

### 可选的自有存储段

`owner.mount_mooncake_storage(capacity_bytes)` 在所有请求前调用。需要 `global_segment_size=0`，使用同一 `protocol`，容量为 16 MiB 的正整数倍。适配器分配独占 CUDA pinned CPU 字节张量，按 16 MiB 对齐后将同一地址、大小提交给 [mount_segment 的 buffer_ptr 重载](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-integration/store/store_py.cpp#L3474)。对齐最多额外占用 16 MiB 减一字节。原生 [mountSegment](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/real_client.cpp#L2529) 可以拆分存储段。[MountSegmentAndGetId](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/client_service.cpp#L4499) 向 Transfer Engine 注册同一片内存。只有实测启用了真实 URMA transport，才可把这条路径归入 URMA 与 CUDA 双注册。

供给端须由唯一管理者停止全租户工作，排空设备及所有其他客户端，回收或迁移共享对象，再显式调用 `owner.unmount_mooncake_storage_offline()`。成功前 `close()` 会拒绝释放。调用者持有的段只允许零宽限期卸载。挂载、注销或撤销不确定时隔离整个会话，保留张量和底层租约。该操作无跨客户端静默检测能力，不能在线回收。

挂载存储段解决的是分配和注册。当前 Python 接口的 [batch_get_replica_desc](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/real_client.cpp#L10046) 只交付副本描述符，没有可一直持有到外部 CQ 排空的副本锁定凭证。普通 [get_buffer_internal](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/real_client.cpp#L4217) 可能重新分配客户端缓冲。当前设备路径在 B 仍有一次原生物化。要免除它，需要原生提供绑定租户、对象版本和区间的物理副本读租约以及撤销、排空协议。现有实现禁止拿目录中的地址自行解引用。

## 开发机复验和现场验收

在 [原生 TCP 探针环境](mooncake-store.md) 额外安装 CPU PyTorch。[R8](r8-mooncake.md) 默认使用包内协议。兼容测试可按下列命令依次指定 B089 和较新开发线的纯 Python 页协议。使用未运行其他业务的独立测试环境。

~~~bash
export HISPARSE_PROTOCOL_FILE="$DS_TREE/python/yr/datasystem/hisparse.py"
export MOONCAKE_TEST_MASTER="$MOONCAKE_MASTER"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
python -B -m unittest -q onload_tests.test_mooncake onload_tests.test_mooncake_transport onload_tests.test_mooncake_frameworks
python -B -m onload_tests.mooncake_probe --master-bin "$MOONCAKE_MASTER" --source-pool --native-host
~~~

R7 开发机每版 30 项存储和传输测试、4 项框架接入测试通过。未指定 MOONCAKE_TEST_MASTER 时跳过其中一项真实 Store 组合测试，框架测试使用替身存储。缺少对应框架源码时框架项会跳过。使用 0.3.14 CPU/TCP 客户端和独立 master，真实存储配合模拟的两条 URMA 连接、目标授权、CQ 及 GPU 目的地，required 对两个对象各选两行，执行两轮，B 原生范围物化共 4,608 B，A 原生范围读取为 0。随后 staged 对同一对象读取两次，首次注册槽填充、第二次命中，B 共绑定五次源切片。故障用例包含单轨错误、短写、摘要不符、迟到完成隔离、重叠租约、非本池视图和不确定卸载。

框架用例通过 HISPARSE_DS_CONFIG 传递后端配置，实际加载检出版本的 vLLM SourceLayer、PrefixWorker 和 SGLang DataSystemCoordinator、HiCache 存储插件。两种模式下 vLLM 均完成前缀导入、index 恢复、CoW 及稀疏换入，共 5 页、80 B。SGLang 完成跨请求前缀恢复、私有追加和请求释放，另一个用例连续执行两步，第一步补 1 行 3 B，第二步均命中。HiCache 仅做主机整页往返，未打开设备 provider。框架用例在私有 master 上操作真实 Mooncake 客户端，设备路径通过 CPU provider 模拟并核对摘要和行内容。SGLang 的基础内核用 CPU 计划替身，不涉及完整模型执行或正式工厂注册。

独立探针的 decode 选中并物化 20,736 B，触及对象 221,184 B，摘要与 R6 相同。原生快照在 decode 准备 1 次、复用 11 次。计入私有 CoW 后总范围物化 48,384 B，注册源池峰值 18,432 B。独立的 8,192 B CPU slab 调用真实 register_buffer 一次、两个不同偏移共写入 2,048 B、注销一次。探针明确输出 `cuda_pin=mock` 和 `source_binding=mock`。这些数字验证机制和字节一致性，不能换算为硬件带宽、端口归因或延迟收益。

现场先验明 GPU HBM、B 本地副本及断链失效，再用同一批请求比较 staged copy、原生注册、站点双注册、required 单口和双口。逐组记录 host_cache 注册、命中、CPU copy、源池占用、B 原生物化、快照复用、owner 各阶段、每口 WR/SGE/CQ、目标可见性及 p50/p99。特别核对 `mooncake_registered_bytes` 是原生直接填入热槽的字节，与 `mooncake_range_bytes` 分列。验证实际总线需独立硬件计数、目标校验和故障实验。按选中行、物化字节、实际链路字节和新增 CPU 成本分别评估，保留所有失败记录。
