# RH2D 与主存中转的重复读边界

[有界读租约实现与本机对照](lab-lease.md) · [现场任务](lab-staged-field.md)

A 运行推理和本机 Worker，B 持有远端对象。本节追踪一次 HBM 缺行后，哪一端还需要向自己的 DataSystem Worker 借数据。只核对源码，不依据传输模式推断现场的实际开关或时延。本轮只改 Lab 独立分支。

**同样的本机等待可能出现在两个位置。** staged 的 A 即使已有共享内存副本，最后一个读者归还租约后再次读取仍可能发起 Get。required 的冷读可绕过 A 的普通 Get，但注册传输实现通常由 B 端服务向 B 的 Worker 取源对象。如果 B 没有可复用的源视图或缓存，网络直通 GPU 仍可能受 B 本机读调用影响。Lab 在 A 观测到的一次慢等待无法证明 B 也慢了相同时间。

## 代码范围

以下版本均为本轮改动前的基线。链接固定到提交，便于从不同分支核对同名函数。

| onload_tests | DataSystem B089 / 主线 | 可复用的部分及其限制 |
|---|---|---|
| [早期 rh2d-onload](https://github.com/bitianyuan123/onload_tests/blob/be94a7424894eba807ae7619e2da8b0db66a21c3/hisparse_onload/bridge.py#L172-L190) | [182d96d74](https://github.com/bitianyuan123/yuanrong-datasystem/blob/182d96d7449653f167d1ae42ad50c93f6728d85f/python/yr/datasystem/hisparse.py#L164) / [49ea8597d](https://github.com/bitianyuan123/yuanrong-datasystem/tree/49ea8597d04a1ced014aac27eb2e8afd2b5ef8c0) | staged 使用 acquire_read，设备路径经 acquire_device_read 交给 provider。没有后续主机缓存和批量 owner 服务，不宜用新分支推断早期 provider 内部行为 |
| [rh2d-multirail · 6f9b2a3](https://github.com/bitianyuan123/onload_tests/blob/6f9b2a3b11ab608e7ab21204f5b0fe341fa9c34d/hisparse_onload/bridge.py#L232-L297) | [237c4e4f1](https://github.com/bitianyuan123/yuanrong-datasystem/blob/237c4e4f1326d73244fd0c43fdfb779ce9b5e6da/python/yr/datasystem/hisparse.py#L600-L664) / [17619dc46](https://github.com/bitianyuan123/yuanrong-datasystem/tree/17619dc46dab5cbacba4949ad549d70225311b49) | A 可选整页缓存。B 可选批读、授权元数据和整页源缓存。支持 page、sparse、auto |
| [R9 · 51c8583](https://github.com/bitianyuan123/onload_tests/blob/51c8583f2d81fdeeea47906a68a218057e075f29/hisparse_onload/bridge.py#L260-L302) | [0d7f0353c](https://github.com/bitianyuan123/yuanrong-datasystem/blob/0d7f0353c8870fad21423f55273389f60b22f1d4/python/yr/datasystem/hisparse.py#L622-L659) / [adc5e5569](https://github.com/bitianyuan123/yuanrong-datasystem/tree/adc5e55691079823cca0fc8b9b4f92bd64ba5ce4) | 新增 exact，staged 可单独调读批量和提交批量、按相同选区缓存副本。required 的 exact 限制见下文 |
| [Lab · 2954c8d](https://github.com/bitianyuan123/onload_tests/blob/2954c8ddb1a6d1a7bf21b2597f5d0942e8840277/onload_tests/lab_staged.py#L147-L173) | R9 两套 SDK，另有历史 KVClient 对照 | lab-pins 试验保留读租约，overlap 保留已选字节的并集。这些试验只覆盖主存中转，不会改变已部署的 RH2D |

## 读取到哪一层可以停止

```mermaid
flowchart TD
    M[HBM miss] --> H{A cache hit}
    H -->|yes| C[Local H2D]
    H -->|no| R{Route}
    R -->|staged| L{Live lease}
    L -->|yes| C
    L -->|no| G[A Worker Get]
    G --> C
    R -->|required| O[B grant]
    O --> S{B source hit}
    S -->|no| B[B Worker Get]
    B --> T[URMA to GPU]
    S -->|yes| T
```

图中 A cache 包括存在且可用于本次请求的数据缓存。B source hit 只适用于配备这种能力的实现。图省略了预取、写回和故障路径。

| 本地持有的状态 | 避免的工作 | 仍有的工作 |
|---|---|---|
| Page、ObjectRef、共享前缀 LogicalRef | 准入后不必每步重新解析同一 manifest。逻辑引用保护共享对象生存期 | 没有提供新的有效地址，冷读仍需借数据 |
| A Worker 的 owner hint | 命中可省向 Master 查询某些区间对象的位置 | A 客户端仍向本机 Worker 发送读请求，B 仍要交付字节。R9 默认槽数为 0，TTL 默认为 10 s |
| A 的普通共享内存映射 | 已映射时可直接访问 Worker 提供的对象字节，免去相应的本机载荷复制 | Worker 仍须确认本次读取并返回有效的对象描述、引用等；映射尚在不能证明该段还属于旧版本 |
| A 仍活跃的完整页 SDK 租约 | 再次借同一会话、同一 ObjectRef 时复用已完成的组，正常命中不再 Get 或重算整页摘要 | 每位读者仍有自己的释放义务，组占用 SDK 窗口、原生 buffer 以及相应的物理引用 |
| A 自有整页或紧凑副本 | 版本、授权和覆盖条件满足时不需 Worker 读调用 | 另占 DRAM，可能还需重排和 H2D。副本释放与原对象回收可以分开处理 |
| B 的 OwnerMetadata | 用授权范围、本地对象版本和存活检查代替逐键的外部解析回调 | A→B 请求、目标授权、B 源获取、传输和完成仍存在。外部回调本身也可能是本地查表 |
| B 的 HostPageCache | 命中时复用已验证的主机副本，省去 B 本机 SDK Get | B 的授权、目的地注册和写入、完成确认都保留。B 侧复制会占用原本可用于内存池的 DRAM |

### A 的普通读与跨步复用

[SDK 的 _ReadPool](https://github.com/bitianyuan123/yuanrong-datasystem/blob/0d7f0353c8870fad21423f55273389f60b22f1d4/python/yr/datasystem/hisparse.py#L622-L695) 在 reserve 时对相同键去重，只有 fresh 项才进入原生批读。并发中的组可以共用 ready，已完成但仍有读者的组可以继续借出视图。最后一个读者释放后，_drop 移除组，释放 view、buffer 和窗口计费。相同 ObjectRef 下次可能重新走 [get_read_only_buffers](https://github.com/bitianyuan123/yuanrong-datasystem/blob/0d7f0353c8870fad21423f55273389f60b22f1d4/python/yr/datasystem/hisparse.py#L1947-L2008)。一个原生调用可含多个键，底层也可能分组、重试，不能从页数直接算出 RPC 数。

[精准读的键](https://github.com/bitianyuan123/yuanrong-datasystem/blob/0d7f0353c8870fad21423f55273389f60b22f1d4/python/yr/datasystem/hisparse.py#L2066-L2134)可能是带范围的 _SparsePlan。同一页的已有整页租约不会自动覆盖一次不同计划的精准读。需要在提交 SDK 前主动判断整页或区间覆盖，再映射该版本的有效字节。禁止把紧凑视图当作原页底址直接加行偏移。

- multirail 和 R9 默认选择 staged、page，批量 acquire 默认打开，但受调用方是否提交一组、读窗口、同一会话和作用域约束。跨作用域的 HISPARSE_SCOPED_READS 默认关闭。multirail 该通道仅支持整页，R9 增加了具备相应 SDK 能力的跨作用域精准读。
- [HostPageCache](https://github.com/bitianyuan123/onload_tests/blob/6f9b2a3b11ab608e7ab21204f5b0fe341fa9c34d/hisparse_onload/host_cache.py#L184-L214) 需要显式配置预算。默认 admission_hits=2，是准入阈值，不代表第二次访问必然已命中。copy 从完整租约复制，dualreg 需要专门的注册和填充能力，只用于 staged。仅把 A 端共享内存映射到进程不会自动获得 CUDA 注册。
- R9 的 [SelectionCache](https://github.com/bitianyuan123/onload_tests/blob/51c8583f2d81fdeeea47906a68a218057e075f29/hisparse_onload/staged_cache.py#L98-L145) 保留 bytes(view)，匹配作用域、对象、版本和区间。HISPARSE_STAGED_CACHE_BYTES 默认为 0。Lab 的 [RangeCache](https://github.com/bitianyuan123/onload_tests/blob/2954c8ddb1a6d1a7bf21b2597f5d0942e8840277/hisparse_onload/lab_rpc.py#L73-L130) 能复用相交区间，需显式设置 HISPARSE_LAB_RANGE_CACHE_BYTES，限 staged、exact、standard、packed 的受支持对象。两者和保留 SDK 租约的成本不同。

### 直通时的等价开销

1. multirail 的 [单对象注册传输](https://github.com/bitianyuan123/onload_tests/blob/6f9b2a3b11ab608e7ab21204f5b0fe341fa9c34d/hisparse_onload/registered_transport.py#L52-L71) 先在 B 解析并核对 key、size、digest，再执行 store.acquire_read。A 省去中转载荷，B 可能仍有本机 Get、读锁与同步等待。自定义 provider 可以使用不同的源固定方法，需现场核对实际绑定。
2. 批量路径的 device_gather_limit 默认 0。开启时要求 required、匹配 SDK 和 provider、直接流水深度 1，单批上限 64 个对象。B 先检查授权，将未命中项按 store 分组，再做整页或区间获取。一个 A→B 调用可能产生多次 B→Worker 调用。[B 源缓存](https://github.com/bitianyuan123/onload_tests/blob/6f9b2a3b11ab608e7ab21204f5b0fe341fa9c34d/hisparse_onload/owner_gather.py#L78-L105) 默认 source_cache_bytes=0，非零才为适用策略分配非 CUDA 锁页的整页缓存。
3. required 使用 A 的整页主机缓存时必须显式允许 allow_required_hits。热命中走 A 本地 H2D，冷读仍要求直通。符合准入条件的页可另行预取到 A，可能额外产生一次主机侧取数。一次远端写 GPU 不会顺带写 A DRAM。纯直通的统计必须排除本地热命中和额外预取。
4. **R9 exact 有额外限制。** [A 端](https://github.com/bitianyuan123/onload_tests/blob/51c8583f2d81fdeeea47906a68a218057e075f29/hisparse_onload/bridge.py#L436-L482) 不主动预取或准入整页。required 还必须匹配 device gather 策略。[B 端](https://github.com/bitianyuan123/onload_tests/blob/51c8583f2d81fdeeea47906a68a218057e075f29/hisparse_onload/owner_gather.py#L114-L142) 即使传入 source_cache_bytes 也不在 exact 下建立整页源缓存。因此重复的相同范围仍可能要求 B 本机读。把 Lab 的 A 端缓存开关搬过去不会自动解决这个问题。

## 内存、回收与定位方法

保留 32 个 C4 整页租约会占用 1,198,080 B 的 SDK 窗口额度。若还有 4 个工作页，则窗口至少需 1,347,840 B，且只剩 4 页可用于新的在途对象。需要单独预算写入、并发借读、元数据、主机副本和 CUDA 临时区。共享映射的同一批物理页不能按进程 RSS 与 Worker RSS 简单相加。应同时看窗口峰值、Worker 不可回收对象、应用私有内存与锁页占用。

- 释放顺序为停止新借读、撤销查找项、等待 H2D 或远端写完成、释放最后的读租约，再允许删除旧版本。私有对象 [discard 会拒绝活跃操作](https://github.com/bitianyuan123/yuanrong-datasystem/blob/0d7f0353c8870fad21423f55273389f60b22f1d4/python/yr/datasystem/hisparse.py#L2697-L2728)。公开前缀须维持 LogicalRef，公共读 guard 只做本地检查。完成未知时保留源和目的资源并隔离。
- B 的 [OwnerMetadata.discard / revoke](https://github.com/bitianyuan123/onload_tests/blob/51c8583f2d81fdeeea47906a68a218057e075f29/hisparse_onload/owner_metadata.py#L182-L210) 撤销授权并排空 permit。截至复核提交，未看见这两个函数通知 OwnerGatherService 内部源缓存逐项退休。后续读须先经过授权，因此失效数据不能凭缓存命中绕过该检查，但缓存副本可能留到正常淘汰或服务关闭。未来若改为保留 B 的物理读租约，须先接入主动退休和排空，再允许对象删除。
- 复测 staged 时记录 HBM 缺行、读窗口、read_requested_refs、read_joined_refs、read_native_calls、持有时长、过期和释放阻塞。一次调用内的重复键和并发加入也增加 read_joined_refs，不能直接当作跨步命中。用同一热集在归还前后及显式淘汰后对照原生 GET 数。
- 后续单独复测 required 时，在 B 服务进程采集 owner_resolve_calls、owner_local_metadata_hits、owner_cached_pages、owner_read_groups、owner_native_calls、owner_native_ns、owner_acquire_ns、owner_transfer_ns，与 A 的 device_gather_calls 和本机缓存命中配对。owner_native_ns 属于获取阶段，不能重复累加。若发生 B 本机等待，在 **B 的实际 SDK 调用线程** 采集阻塞堆栈。没有 owner 计数的 provider 必须注明不可观测，不能填零。此项不纳入当前只测 staged 的现场任务。
