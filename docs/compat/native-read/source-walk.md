# vLLM HiSparse 从请求到一行 KV 的源码

**模型层持有 `HiSparseCacheHandle`。执行进程的 `SourceLayer` 按源块号查 `Page`。实际持有 `KVClient` 的是 `HiSparseStore`。** 调度端的 `HiSparseCoordinator` 保存分配和驻留状态，调度端与执行端各自构建连接器与 Store。跨进程传递的是块号和命令。

## 模型、连接器和 SDK 分别持有什么

下面给出当前分支的定义。正文中标有仓库、路径、提交和行号的代码均逐行提取。标为“伪代码”的段落只解释调用顺序。选择“完整文件”可以离线查看片段前后的原文。

### 模型层持有的缓存句柄

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/runtime.py · L1301–1327](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/runtime.py#L1301-L1327)

```python
class HiSparseCacheHandle:
    """Attention-facing handle for device KV and sparse offload state."""

    def __init__(self, runtime: HiSparseRuntime) -> None:
        self.runtime = runtime
        # Speculator layers write their rows after the target forward.
        self.draft_layer = False
        self.index_group_caches: list[HiSparseCacheHandle] = [self]
        self._forwards: defaultdict[int | None, HiSparseForwardState] = defaultdict(
            HiSparseForwardState
        )
        self._reset_binding_state()

    def _reset_binding_state(self) -> None:
        self.view: PagedCacheView | None = None
        self.residency: torch.Tensor | None = None
        self.block_table: torch.Tensor | None = None
        self.host_block_table: torch.Tensor | None = None
        self.slot_mapping: torch.Tensor | None = None
        self.all_context_pages_on_device = True
        self.clear_forward_state()
        self.mirror_slot_mapping: torch.Tensor | None = None
        self.submit_layer_mirror: Callable[[], None] | None = None

    @property
    def requires_eager_kv_update(self) -> bool:
        return self.runtime.external_source is not None
```

| 字段 | 从哪里来，在什么范围内使用 |
|---|---|
| `runtime` | 本层跨步运行状态。`runtime.hot` 指向热槽，`runtime.external_source` 指向本层外部页源 |
| `draft_layer`、`index_group_caches` | 标记草稿层写入时序，列出同一索引组对应的层句柄。层间能共享行号计划，各层 KV 字节独立 |
| `_forwards` | 按微批键保存当次前向状态。`view` 为本层设备 KV 视图。`all_context_pages_on_device` 表示上下文是否全部可从设备访问，初值不能当作本次命中证明 |
| `residency`、`block_table` | 设备驻留状态及其查表视图，跨步应用增量。`host_block_table` 将请求内逻辑页号转成本机源块号，供缺行寻址 |
| `slot_mapping`、`mirror_slot_mapping`、`submit_layer_mirror` | 新行的设备写槽、镜像目标及按层发起镜像的回调。与历史缺行的目标热槽分开管理 |

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/runtime.py · L57–70](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/runtime.py#L57-L70)

```python
@dataclass(frozen=True)
class HiSparseForwardState:
    dummy_batch: bool = False
    decode_batch: bool = False
    prefetch_decode_group: bool = False
    host_mirror_required: bool = False
    num_actual_tokens: int = 0
    num_decode_tokens: int = 0
    req_id_per_token: torch.Tensor | None = None
    # Where the forward's rows start in buffers indexed by the whole step's
    # tokens or requests: nonzero only for a later DBO microbatch.
    microbatch: bool = False
    token_offset: int = 0
    request_offset: int = 0
```

`dummy_batch` 标识占位执行，`decode_batch`、`prefetch_decode_group` 控制本批路径，`host_mirror_required` 控制镜像。`num_actual_tokens` 与 `num_decode_tokens` 限定有效行数。`req_id_per_token` 是批内整数映射，`microbatch/token_offset/request_offset` 负责子批定位。业务字符串 `request_id` 不用作 GPU 数组下标。

### 哪个类持有客户端

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L88–90](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L88-L90)

```python
    if backend != "datasystem":
        raise ValueError("unsupported HiSparse store backend")
    from yr.datasystem.hisparse import HiSparseStore
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/kv_client.py · L229–251](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/kv_client.py#L229-L251)

```python
class KVClient:
    """
    Features: Data system State Cache Client management for python.
    """

    def __init__(
        self,
        host: str = "",
        port: int = 0,
        connect_timeout_ms=9000,
        token: str = '',
        client_public_key: str = "",
        client_private_key: str = "",
        server_public_key: str = "",
        access_key="",
        secret_key="",
        tenant_id="",
        enable_cross_node_connection=False,
        req_timeout_ms=0,
        enable_exclusive_connection=False,
        fast_transport_mem_size=DEFAULT_FAST_TRANSPORT_MEM_SIZE,
        service_discovery=None
    ):
```

`host / port / service_discovery` 选服务端。`connect_timeout_ms / req_timeout_ms` 分别控制建连与请求超时。`tenant_id` 和认证材料决定权限域，`enable_cross_node_connection / enable_exclusive_connection` 约束连接使用方式，`fast_transport_mem_size` 配置快速传输内存。部署中通过配置注入，不在前缀命令中转发密钥。

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L193–198](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L193-L198)

```python
    def connect(params):
        client = kv.KVClient(**params)
        client.init()
        return client

    reader = connect(reader_options)
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L203–204](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L203-L204)

```python
    writer = connect(writer_options)
    profile = config.get("profile", os.getenv("HISPARSE_PROFILE") == "1")
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L214–222](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L214-L222)

```python
    store = HiSparseStore(
        reader,
        config["window_bytes"],
        owner_client=writer,
        namespace=config["namespace"],
        durable=config.get("durable", False),
        profile=profile,
        **options,
    )
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1264–1265](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1264-L1265)

```python
class HiSparseStore:
    """One fixed write owner and one local reader, using the same authenticated tenant."""
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1306–1326](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1306-L1326)

```python
    def __init__(self, client, window_bytes, *, owner_client=None, namespace="hisparse", durable=False, profile=False,
                 candidate_journal_dir=None, rh2d_mode="staged", device_read_provider=None, host_cache_provider=None,
                 expected_owner_id=None, sparse_chunk_bytes=None, sparse_index_max_bps=None, live_manifest_bytes=None,
                 packed_intervals=None, integrity_mode=None, integrity_sample_bps=None,
                 native_read_mode="off", native_read_trusted=False):
        mode, self.integrity_sample_bps, self.sparse_chunk_bytes, self.sparse_index_max_bps = self.validate_read_config(
            native_read_mode=native_read_mode, native_read_trusted=native_read_trusted, durable=durable,
            packed_intervals=packed_intervals, integrity_mode=integrity_mode, integrity_sample_bps=integrity_sample_bps,
            sparse_chunk_bytes=sparse_chunk_bytes, sparse_index_max_bps=sparse_index_max_bps)
        self.integrity_mode = mode
        self._writer = client if owner_client is None else owner_client
        self._native_read_mode = native_read_mode
        self._native_read_trusted = native_read_trusted and native_read_mode == "client"
        self._native_reader = None
        if native_read_mode == "off":
            self._reader = _interval_reader(client, packed_intervals, durable)
        else:
            if rh2d_mode != "staged" or host_cache_provider is not None or device_read_provider is not None:
                raise ValueError("Native READ requires staged reads without external providers")
            self._reader = client
            self._native_reader = client if native_read_mode == "worker" else self._writer
```

`open_store` 实际导入的是 `yr.datasystem.hisparse.HiSparseStore`。不要沿着 `hisparse_onload/page_store.py` 的同名定义推断这里的分派。A 指靠近推理进程的 DS Worker，B 指写入对象所在的 DS Worker。`reader` 和 `writer` 是 SDK 客户端，按配置也可连接同一台机器。`owner_client` 只是参数名。这里没有单独的 owner 或 issuer 服务。

`host_only=True` 的调度会话做前缀操作。执行会话的 `_reader` 用于普通元数据等访问，`_writer` 写对象。`native_read_mode=worker` 的 `_native_reader` 选 A，`client` 选写端 B。`off` 不建原生 READ 会话。这里两种原生 READ 都落在本机 DRAM，再向设备搬移，构造函数明确要求 `staged`。

```mermaid
flowchart TB
  SC["HiSparseConnector · 调度端"] -->|"connector_scheduler → coordinator"| C["HiSparseCoordinator"]
  SC -->|"connector_scheduler.external"| PS["PrefixScheduler"]
  PS -->|"store.resolve(keys)"| SS["HiSparseStore · 调度端"]
  PS -->|"allocate → commands → prefix_loads"| PW["PrefixWorker · 执行端"]
  PW -->|"bind_public(block, ref, binding)"| S["SourceLayer"]
  H["HiSparseCacheHandle"] -->|"runtime.external_source"| S
  S -->|"pages[block].transfer / public"| T["PageTransfer"]
  T -->|"store.acquire_sparse_reads"| DS["HiSparseStore · 执行端"]
  DS -->|"_reader / _writer / _native_reader"| CL["KVClient"]
```

### 谁决定可读，谁负责读字节

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py · L254–275](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L254-L275)

```python
class HiSparseConnector(KVConnectorBase_V1, SupportsHMA):
    """Join the scheduler coordinator to the worker's transfer engine."""

    @classmethod
    def requires_piecewise_for_cudagraph(cls, extra_config: dict[str, Any]) -> bool:
        return requires_piecewise(extra_config)

    @classmethod
    def get_required_kvcache_layout(cls, vllm_config: VllmConfig) -> str:
        return "BLHNC" if vllm_config.model_config.use_mla else "BLNHC"

    def __init__(
        self,
        vllm_config: VllmConfig,
        role: KVConnectorRole,
        kv_cache_config: KVCacheConfig,
    ) -> None:
        super().__init__(vllm_config, role, kv_cache_config)
        if kv_cache_config.hisparse_host_num_blocks is None:
            raise ValueError("HiSparseConnector requires a HiSparse host pool")
        config = source_store_config(vllm_config)
        joint_prefix = config is not None and uses_external_prefix(vllm_config)
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/coordinator.py · L89–114](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/coordinator.py#L89-L114)

```python
class HiSparseCoordinator:
    """Own HiSparse host allocation, publication, page transfers, and GPU residency.

    Device pages are a write-back cache of the host tier. Once a page is
    host-synced and its request can read from host (it has, or has
    asked for, a hot buffer), the page's allocation reference is released with
    `BlockPool.unpin_blocks`: the block keeps being read, but the pool counts
    it as free and may hand it out, at which point the request stops reading it.
    Residency changes reach the worker through `take_residency_updates`, not
    the block table, which stays append-only.
    """

    def __init__(
        self,
        kv_cache_config: KVCacheConfig,
        managers: tuple[SingleTypeKVCacheManager, ...],
        max_model_len: int,
        *,
        num_reprefillable_tokens: int,
        import_step_tokens: int = 0,
    ) -> None:
        # Spec decode step tokens an import needs beyond its sequence.
        self.import_step_tokens = import_step_tokens
        self.prompt_prefix_only = False
        self.num_reprefillable_tokens = num_reprefillable_tokens
        groups = kv_cache_config.kv_cache_groups
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/coordinator.py · L185–193](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/coordinator.py#L185-L193)

```python
        self._on_device_requests: set[str] = set()
        self.transfers_to_send: list[HiSparsePageTransfer] = []
        self.pending_transfers: dict[int, _PendingTransfer] = {}
        self.request_states: dict[str, _HiSparseRequestState] = {}
        self.next_transfer_id = 0
        # Published host block hash -> GPU copies of that page, readable until
        # the pool evicts them. Lets a host prefix hit come back on device.
        self.gpu_copies: dict[BlockHashWithGroupId, tuple[KVCacheBlock, ...]] = {}
        self._gpu_copy_by_block: dict[int, BlockHashWithGroupId] = {}
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/coordinator.py · L49–73](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/coordinator.py#L49-L73)

```python
@dataclass(slots=True)
class _HiSparseRequestState:
    """Residency bookkeeping for one request.

    A device page moves through three states: not yet host-synced (only the GPU
    copy exists), host-synced (`host_synced_pages`: its host copy is complete) and
    released (`released_pages`: host-synced, and its allocation reference was
    released so the pool may evict it). `pinned_host_synced_pages` tracks host-synced
    pages still holding their reference, which only happens before the request
    can read from host.
    """

    host_synced_pages: set[int] = field(default_factory=set)
    num_host_synced_prefix_pages: int = 0
    in_flight_transfers: dict[int, int] = field(default_factory=dict)
    pending_publication: _PendingPublication | None = None
    gpu_copies_recorded_up_to: int = 0
    pinned_host_synced_pages: set[int] = field(default_factory=set)
    released_pages: set[int] = field(default_factory=set)
    # Prefix pages whose GPU copies are revived after the admitting allocation.
    pages_to_revive: int = 0
    # The worker holds this request's residency for every page below
    # synced_pages, except the stale pages changed since it was sent.
    synced_pages: int = 0
    stale_pages: set[int] = field(default_factory=set)
```

| `request_states[rid]` 的字段 | 用途 |
|---|---|
| `host_synced_pages`、`num_host_synced_prefix_pages` | 哪些页已有主机后备，以及从头连续满足条件的页数。后备可由外部源提供 |
| `in_flight_transfers`、`pending_publication` | 页序号到传输 ID 的字典，按 ID 回查 `pending_transfers`。未完成时延迟框架的块发布。DS 的 manifest 另行发布 |
| `gpu_copies_recorded_up_to`、`pages_to_revive` | 记录 GPU 副本时的扫描进度和准入后待恢复的页数 |
| `pinned_host_synced_pages`、`released_pages` | 已同步但仍固定的设备分配和已放开分配引用的页。释放引用之后，物理块被重用之前仍可能可读 |
| `synced_pages`、`stale_pages` | 已通知执行端的驻留范围及该范围中需要更新的页。这里的同步对象是执行端的驻留表 |

连接器负责生命周期和跨进程命令。每层真正面向稀疏运行时的接口如下。`...` 是 Python Protocol 在源文件中的原文，具体实现见后面的 `SourceLayer`。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/source.py · L18–41](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/source.py#L18-L41)

```python
class HiSparseSource(Protocol):
    """Rows are physical, including the host null block. No scheduler ownership."""

    def try_device_only(self, counts: torch.Tensor) -> bool: ...

    @property
    def poisoned(self) -> bool: ...

    def prepare_misses(
        self,
        rows: MissRows,
        *,
        req_id_per_token: torch.Tensor,
        state_indices: torch.Tensor | None,
    ) -> list[list[int]]: ...

    def gather(
        self,
        destination: torch.Tensor,
        pairs: Iterable[Sequence[int]],
        stream=None,
        *,
        require_valid: bool = True,
    ) -> None: ...
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/source.py · L43–63](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/source.py#L43-L63)

```python
    def gather_mask(
        self,
        destination: torch.Tensor,
        source_rows: torch.Tensor,
        destination_rows: torch.Tensor,
        mask: torch.Tensor,
        *,
        require_valid: bool = False,
    ) -> None: ...

    def mirror(
        self,
        source: torch.Tensor,
        runs: Iterable[tuple[int, int, int]],
        stream=None,
    ) -> None: ...

    def clone(self, copies: Iterable[tuple[int, int]]) -> None: ...
    def release(self, block: int) -> None: ...
    def retry_releases(self, *, drained: bool = False) -> None: ...
    def close(self) -> None: ...
```

| 接口 | 调用者交给它什么 | 返回或副作用 |
|---|---|---|
| `try_device_only / poisoned` | 缺行计数张量、当前传输保护状态 | 能否走纯设备路径，是否发生过无法确认完成的错误 |
| `prepare_misses → gather` | `MissRows`、请求映射、状态映射 → 热区张量、源/目的行对、流 | 将真正缺失的 KV 行填入给定槽位。`gather_mask` 另接受布尔掩码形式的计划 |
| `mirror / clone` | 设备源张量和连续行段，或源块/目标块对 | 写入新行或建立本机写时复制关系 |
| `release / retry_releases / close` | 源块号、是否排空、层结束 | 删除块映射、重试尚未完成的回收、关闭本层 |

### 跟踪同一个请求 D

采用独立连接器、`pages` 和 `joint`。先有请求 P 写入 214 行，另一请求 D 复用 192 行，后面 22 行由 D 自行补齐。下面按层 L 的一个位置贯穿各章。`K2` 表示第三个累计前缀哈希，`q=2` 是请求内源页号。两者序号相同源于本例两组的块大小都是 64。

| 何时 | 用什么查 | 得到什么 | 谁保存 |
|---|---|---|---|
| D 准入 | `layout.keys(prompt,salt)[2]` | `K2`，覆盖前 192 个 token | 调度端 `keys["D"][2]` |
| 调度端匹配 | `store.resolve([K0,K1,K2])` | 各页角色集合完整，返回 `(192,True)` | `matches["D"]=(0,3)`，不把一批对象地址交给模型 |
| 分配后 | `layout.page(K2,2,ids,"D")` | `source_blocks=(17,)`，`index_blocks=(43,)` | `PrefixPage` 交给执行端 |
| 执行端导入 | `lookup.retain(K2)` | `shards["index/I/0"]` 的数据导入块 43，`shards["source/L/0"]` 的引用绑定块 17 | `sources["L"].pages[17]` |
| 第 1 步 | 逻辑位置 `174 = 2×64+46`，源块表给出 17 | 缺行计划 `g=17×64+46=1134`，目标 `d=65` | `MissRows`，只含行号和计数 |
| 查页后 | `divmod(1134,64)`，`pages[17].valid` 的第 46 位 | `ref.key`，对象内区间 `[26864,27448)` | 执行进程与 SDK，按引用合批 |
| 读取后 | `RangeMap.offset(26864,584)` | `lease.view[584:1168]`，目标热区 `[37960,38544)` | 本次借用的视图与热槽 65 |
| 第 2 步 | 位置 174 仍命中热槽 65 | 无该行的源读。其他三行仍需读取 | 热槽的生命周期由驻留逻辑决定 |

第 174 号位置从零计数。字节计算采用 **CPU 线性样例**，不代表 CUDA 支持 584 B 的物理热行。GPU 分支按真实布局和步长计算。下文分别列出生产代码、测试输入和实测结果。

## vLLM 从引擎初始化到首个请求执行

以下按 `2aa0802ddf40` 的 GPU Runner、独立 `HiSparseConnector`、`pages` 页源和 `joint` 前缀模式展开。共同祖先 `9d96fcd576` 已有协调器、连接器、设备块表和热区。分支把主机块号保留下来，在各层绑定外部页源，又增加了联合前缀与释放通知。先看三类对象的作用域。

| 对象 | 谁持有 | 创建与释放 |
|---|---|---|
| `HiSparseCoordinator` | 调度端连接器和 HiSparse 各组管理器引用同一实例 | 每个 `KVCacheManager` 初始化一次。按请求增删 `request_states` |
| `HiSparseCacheHandle` | 执行端每层 attention、索引组和连接器 Worker 引用同一对象 | 模型构造时创建，KV 初始化时绑定张量，关闭时解绑 |
| `PageSourcePool` / `SourceLayer` | Worker 的引擎级主机池持有 provider，层运行时持有页源 | 同一引擎共享传输环境，每个源层独立维护 `pages`。块可跨请求存活 |

### 引擎创建两个角色的连接器

`EngineCore` 先创建 executor、确定 KV 配置并初始化 Worker，再用面向调度侧的配置构造 `Scheduler`。两侧的配置分别生成，哈希块大小和命中对齐量必须一致。参见 `vllm/v1/engine/core.py:172–212`。

**vllm · 2aa0802ddf40** · [vllm/v1/engine/core.py · L389–399](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/engine/core.py#L389-L399)

```python
        cache_hit_alignment_tokens = resolve_cache_hit_alignment_tokens(
            scheduler_kv_cache_config,
            vllm_config,
            scheduler_block_size,
            hash_block_size,
        )
        for config in (scheduler_kv_cache_config, *worker_configs):
            config.hash_block_size = hash_block_size
            config.cache_hit_alignment_tokens = cache_hit_alignment_tokens

        self.model_executor.initialize_from_config(worker_configs)
```

下列两个调用点都经过 `KVConnectorFactory`，注册名见 `vllm/distributed/kv_transfer/kv_connector/factory.py:233–237`。

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_transfer_state.py · L77–90](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_transfer_state.py#L77-L90)

```python
    global _KV_CONNECTOR_AGENT

    if _KV_CONNECTOR_AGENT is not None:
        return

    kv_transfer_config = vllm_config.kv_transfer_config
    if kv_transfer_config is not None and kv_transfer_config.is_kv_transfer_instance:
        _sync_engine_id_across_tp(vllm_config)

        _KV_CONNECTOR_AGENT = KVConnectorFactory.create_connector(
            config=vllm_config,
            role=KVConnectorRole.WORKER,
            kv_cache_config=kv_cache_config,
        )
```

**vllm · 2aa0802ddf40** · [vllm/v1/core/sched/scheduler.py · L194–203](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/core/sched/scheduler.py#L194-L203)

```python
        kv_transfer_config = self.vllm_config.kv_transfer_config
        if kv_transfer_config is not None:
            assert not self.is_encoder_decoder, (
                "Encoder-decoder models are not currently supported with KV connectors"
            )
            self.connector = KVConnectorFactory.create_connector(
                config=self.vllm_config,
                role=KVConnectorRole.SCHEDULER,
                kv_cache_config=self.kv_cache_config,
            )
```

`_KV_CONNECTOR_AGENT` 是执行侧模块变量。`Scheduler.connector` 是调度侧对象。`KVConnectorRole` 决定构造 `connector_worker` 或 `connector_scheduler`。这与传输配置中的 `kv_role`（生产、消费或兼任）无关。即便单进程执行，两者也分别构造。

`Scheduler` 创建 `KVCacheManager` 后调用 `bind_kv_cache_manager`。注意 `kv_cache_manager.coordinator` 管理全部 KV 分组，`connector_scheduler.coordinator` 专管 HiSparse。后者由前者的 `single_type_managers` 构造并回填，重复查找返回原对象。`get_hisparse_coordinator` 明确检查实例类型，还把 `try_preallocate_hot` 绑定给 `kv_cache_manager.reclaim_blocks`。更换页源仍沿用原生的块预算与淘汰规则。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/coordinator.py · L1174–1195](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/coordinator.py#L1174-L1195)

```python
    managers = tuple(kv_cache_manager.coordinator.single_type_managers)
    for manager in managers:
        coordinator = getattr(manager, "coordinator", None)
        if coordinator is not None:
            assert isinstance(coordinator, HiSparseCoordinator)
            assert import_step_tokens in (None, coordinator.import_step_tokens)
            assert num_reprefillable_tokens in (
                None,
                coordinator.num_reprefillable_tokens,
            )
            return coordinator
    coordinator = HiSparseCoordinator(
        kv_cache_manager.kv_cache_config,
        managers,
        kv_cache_manager.max_model_len,
        num_reprefillable_tokens=num_reprefillable_tokens or 0,
        import_step_tokens=import_step_tokens or 0,
    )
    if coordinator.host_manager is None:
        raise ValueError("No HiSparse cache group is configured.")
    kv_cache_manager.reclaim_blocks = coordinator.try_preallocate_hot
    return coordinator
```

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py · L343–362](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L343-L362)

```python
    def bind_kv_cache_manager(self, kv_cache_manager: KVCacheManager) -> None:
        assert self.connector_scheduler is not None
        if self.connector_scheduler.external is not None:
            self.connector_scheduler.external.manager = kv_cache_manager
        self.connector_scheduler.bind_coordinator(
            get_hisparse_coordinator(
                kv_cache_manager,
                import_step_tokens=self.connector_scheduler.import_step_tokens,
                num_reprefillable_tokens=self._vllm_config.num_reprefillable_tokens,
            )
        )

        if self.connector_scheduler.released_sources is not None:
            coordinator = self.connector_scheduler.coordinator
            assert coordinator is not None and coordinator.host_manager is not None
            pool = coordinator.host_manager.block_pool
            if not isinstance(pool, SharedEventQueueBlockPool):
                raise ValueError("External HiSparse requires host block release events")
            coordinator.prompt_prefix_only = True
            pool.released_sources = self.connector_scheduler.released_sources
```

`external.manager` 提供实际分配的块号。`prompt_prefix_only` 将可发布长度限制在 prompt 内。`pool.released_sources` 和调度侧连接器指向同一个 `set[int]`，本地收集块重用与回收事件。到构建命令时才复制成元组并清空集合。

### 模型层、连接器 Worker 和页源如何取得同一句柄

索引组为每层分配 `layer_index`，`create_hisparse_cache_handle` 把 `HiSparseRuntime` 包装成句柄。`cache.index_group_caches` 引用组内同一个列表，组长可以遍历组内已注册的层。

**vllm · 2aa0802ddf40** · [vllm/v1/attention/backends/mla/index_group.py · L204–219](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/attention/backends/mla/index_group.py#L204-L219)

```python
        cache = create_hisparse_cache_handle(
            vllm_config,
            self.logical_topk_indices.shape[1],
            is_index_group_leader=layer_index == 0,
            row_width=row_width,
            kv_dtype=kv_dtype,
            index_group=self,
        )
        assert cache is not None
        self.caches.append(cache)
        cache.index_group_caches = self.caches
        self.prefill_ready_events.append(torch.Event())
        return layer_index

    def cache(self, layer_index: int) -> HiSparseCacheHandle:
        return self.caches[layer_index]
```

**vllm · 2aa0802ddf40** · [vllm/model_executor/layers/attention/mla_attention.py · L691–696](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/model_executor/layers/attention/mla_attention.py#L691-L696)

```python
        index_group = getattr(impl, "index_group", None)
        self.hisparse_cache = (
            index_group.cache(cast(Any, impl).index_group_index)
            if isinstance(index_group, HiSparseMLAIndexGroup)
            else None
        )
```

模型将本层登记在 `static_forward_context[prefix]`。Worker 沿层名取回 `attention_layer.hisparse_cache`，并保存在 `self.cache_handles`。这里没有为连接器再分配一份设备缓存。参见 `vllm/model_executor/layers/attention/mla_attention.py:718–721`、`vllm/v1/hisparse/binding.py:273–279`。

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py · L250–261](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L250-L261)

```python
    def register_kv_caches(self, kv_caches: dict[str, torch.Tensor]) -> None:
        forward_context = self.vllm_config.compilation_config.static_forward_context
        cache_handles: list[HiSparseCacheHandle] = []
        cache_layer_names: list[str] = []
        for group in self.kv_cache_config.kv_cache_groups:
            if not issubclass(group.manager_cls, HiSparseHotManager):
                continue
            for cache_name in group.layer_names:
                assert cache_name.endswith(HISPARSE_HOT_SUFFIX)
                layer_name = cache_name[: -len(HISPARSE_HOT_SUFFIX)]
                cache_handles.append(_get_hisparse_cache(forward_context, layer_name))
                cache_layer_names.append(layer_name)
```

构造连接器和注册 KV 张量是两个时点。普通非伸缩路径先创建 Worker 连接器。`GPUModelRunner.initialize_kv_cache` 经 `init_kv_cache → init_hisparse_kv_cache` 分配和绑定张量。非 profiling 模式随后由 `ActiveKVConnector` 调用上面的 `register_kv_caches`。调用点见 `vllm/v1/worker/gpu_worker.py:1085`、`vllm/v1/worker/gpu/model_runner.py:917–948`、`vllm/v1/worker/gpu/kv_connector.py:145–149`。

| 句柄字段 | 赋值来源 | 消费者 |
|---|---|---|
| `view.cache / slot_mapping` | 设备组 KV 视图与该组写槽表 | 当前 KV 更新 |
| `block_table` | `residency[device_group_index]`，跨步保留 | 设备页驻留查询 |
| `host_block_table / mirror_slot_mapping` | 主机组的输入块表与行槽映射 | 源行编号与写回定位 |
| `runtime.hot / runtime.external_source` | 本层热区视图和 `pool.bind_layer(host_cache)` | 目标热槽和本层源页引用 |

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/binding.py · L356–370](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/binding.py#L356-L370)

```python
            cache_handle = _get_hisparse_cache(forward_context, layer_name)
            for handle in (cache_handle, *kv_sharing_readers[layer_name]):
                handle.bind_cache(
                    kv_caches[cache_name],
                    byte_offset=byte_offset,
                    block_stride=tensor_config.block_stride,
                    num_blocks=kv_cache_config.num_blocks,
                    block_size=group.block_size,
                    block_table=residency[device_group_index],
                    slot_mapping=block_tables.slot_mappings[group_id],
                )
                handle.residency = residency
                handle.runtime.device_group_index = device_group_index
            assert cache_handle.view is not None
            kv_caches[cache_name] = cache_handle.view.cache
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/binding.py · L429–448](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/binding.py#L429-L448)

```python
            external_source = pool.bind_layer(host_cache) if pool is not None else None
            for handle in (cache_handle, *readers):
                handle.runtime.external_source = external_source
                handle.draft_layer = forward_context[layer_name].is_draft_layer
                handle.runtime.host_pool = host_pool
                handle.runtime.bind_host_cache(
                    host_cache,
                    registered_host_pool=host_pool.registered,
                )
            cache_handles.extend((cache_handle, *readers))
            # The hot slab is raw storage owned by the runtime, not a layer
            # cache: nothing downstream binds or registers it.
            del kv_caches[cache_name]

    if hot_backing is None or not cache_handles:
        raise RuntimeError("HiSparse found no hot-cache handles.")
    for cache_handle in cache_handles:
        cache_handle.host_block_table = block_tables.input_block_tables[host_group_id]
        cache_handle.mirror_slot_mapping = block_tables.slot_mappings[host_group_id]
    return cache_handles
```

`get_hisparse_host_pool` 按 `vllm_config.instance_id` 查进程内 `_host_pools`。有外部源时 `host_cache` 来自 meta 张量，保留形状和步长，主机注册列表为空。`host_pool_gib` 依然决定调度端逻辑容量，不能用它推算常驻 DRAM。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/runtime.py · L273–285](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/runtime.py#L273-L285)

```python
        self.backing: torch.Tensor | None = None
        self.registered: torch.Tensor | None = None
        self.shared_region: SharedOffloadRegion | None = None
        self.pinned: list[torch.Tensor] = []
        self.source_pool = open_source_pool(vllm_config)

    def allocate(self, size: int) -> torch.Tensor:
        if self.backing is not None:
            assert self.backing.numel() == size, "HiSparse host pool size changed."
            return self.backing
        config = self.kv_cache_config
        if self.source_pool is not None:
            self.backing = torch.empty(size, dtype=torch.int8, device="meta")
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/binding.py · L210–225](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/binding.py#L210-L225)

```python
    (device_base,) = kv_caches.memory.base_tensors
    (device_reg,) = kv_caches.memory.registration_tensors
    if backing.is_meta:
        if getattr(host_pool, "source_pool", None) is None:
            raise ValueError("A logical host layout requires a HiSparse source")
        host_reg = ()
    else:
        assert host_pool.registered is not None
        host_reg = (host_pool.registered,)
    kv_caches.memory = replace(
        kv_caches.memory,
        base_tensors=(device_base, backing),
        registration_tensors=(device_reg, host_reg),
        segments=kv_cache_config.segments(layout),
        layer_spans=kv_cache_config.layer_spans(layout),
    )
```

### 调度侧查前缀的 Store 和执行侧读写的 Store

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py · L316–325](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L316-L325)

```python
            if config is not None:
                self.connector_scheduler.released_sources = set()
            if joint_prefix:
                from hisparse_onload import open_store

                layout = PrefixLayout.from_config(vllm_config, kv_cache_config)
                self.connector_scheduler.external = PrefixScheduler(
                    open_store(config, require_prefix_candidate=True, host_only=True),
                    layout,
                )
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L465–479](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L465-L479)

```python
        if not current_platform.is_cuda():
            raise ValueError("External HiSparse requires a CUDA worker")
        from hisparse_onload import PageTransfer, open_store

        options = source_options(config.kv_transfer_config)
        assert options is not None
        exporter = HostPlanExporter(
            options.get("hisparse_plan_export", "auto"),
            device_fast_path=options.get("hisparse_device_fast_path", True),
        )
        store = open_store(
            settings, require_prefix_candidate=uses_external_prefix(config)
        )
        try:
            return cls(PageTransfer(store), exporter)
```

调度侧 `PrefixScheduler.store` 用 `host_only=True` 打开。执行侧 `PageSourcePool.transfer.store` 由 Worker 单独打开。它们靠相同的命名空间、兼容域与页键找到同一份数据。两端不传 SDK 句柄。`PageSourcePool` 将自身的 `transfer` 和 `guard` 交给各层，页表的键是源块号。`Page.transfer` 还可指向该页所属的私有作用域。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L63–70](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L63-L70)

```python
@dataclass
class Page:
    ref: ObjectRef | PrivateTail
    transfer: PageTransfer
    valid: int
    owner: PrivateRequest | None = None
    binding: PrefixBinding | None = None
    users: int = 0
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L493–501](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L493-L501)

```python
    def bind_layer(self, host_cache: torch.Tensor) -> SourceLayer:
        blocks, rows, width = host_cache.shape
        return SourceLayer(
            self.transfer,
            rows,
            width * host_cache.element_size(),
            blocks,
            guard=self.guard,
        )
```

存储实现可以经 `open_store` 选择，页源也支持 `vllm.hisparse_sources` 插件。但联合前缀限定内置 `pages`，外部源的 `MultiConnector` 仅允许与 `OffloadingConnector` 组合并切到 `offloader`。原生 P/D 使用物理主机池的注册方案不能直接用于 meta 张量。约束见 `vllm/v1/hisparse/source.py:66–103`、`source_config.py:32–74,92–144`。

### SchedulerOutput 携带什么，Worker 在本地补什么

`HiSparseConnectorScheduler.build_connector_meta` 从新请求和续跑请求中取 `num_computed_tokens`，和 `num_scheduled_tokens[rid]` 装成 `(rid,start,count)`。先调用 `advance_scheduled`，再取这一轮的页传输、镜像、驻留增量和前缀命令。`SchedulerOutput.kv_connector_metadata` 持有下列对象，`has_sync_kv_loads=True` 要求在 forward 前处理。见 `vllm/v1/core/sched/scheduler.py:2014–2018`。

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py · L61–79](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L61-L79)

```python
@dataclass
class HiSparseConnectorMetadata(KVConnectorMetadata):
    command: HiSparseTransferCommand | None
    host_cow_copies: tuple[KVCacheBlockCopy, ...]
    host_block_ids: tuple[int, ...]
    row_mirrors: dict[str, tuple[HiSparseRowMirror, ...]]
    all_context_pages_on_device: bool
    residency_updates: dict[str, HiSparseResidencyUpdate]
    prefix_loads: dict[str, tuple[PrefixPage, ...]] | None = None
    prefix_saves: tuple[PrefixPage, ...] = ()
    released_sources: tuple[int, ...] = ()
    finished_prefix_requests: tuple[str, ...] = ()


@dataclass
class HiSparseConnectorWorkerMetadata(KVConnectorWorkerMetadata):
    enqueued_transfer_counts: dict[int, int]
    completed_transfer_counts: dict[int, int]
    completed_host_cow_dst_ids: tuple[int, ...] = ()
```

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py · L204–225](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L204-L225)

```python
        loads, saves, releases = (None, (), ())
        if self.external is not None:
            loads, saves = self.external.commands(self.requests, scheduled_requests)
        if self.released_sources:
            releases = tuple(self.released_sources)
            self.released_sources.clear()
        return HiSparseConnectorMetadata(
            command,
            host_cow_copies,
            tuple(host_block_ids),
            row_mirrors,
            self.coordinator.all_context_pages_on_device(scheduled_requests),
            self.coordinator.take_residency_updates(
                scheduler_output.num_scheduled_tokens
            ),
            loads,
            saves,
            releases,
            tuple(scheduler_output.finished_req_ids)
            if self.external is not None
            else (),
        )
```

| 调度端输出 | Worker 消费处 | 有效期与作用 |
|---|---|---|
| `command.page_transfers` | `_restore_pages / _post_forward_transfers` | `is_restore` 区分执行前恢复与后续写回。`transfer_id` 关联完成计数 |
| `host_cow_copies / released_sources` | `_release_source_blocks → _copy_host_blocks` | 先删除旧映射，再为 CoW 目的块建立引用 |
| `host_block_ids` | `_pending_invalid_block_ids → invalidate_blocks` | 新分配源块会使历史热槽标签失效。与释放页引用分开处理 |
| `row_mirrors[rid]` | `_flatten_row_mirrors → _set_row_mirrors` | 本步候选设备起点、主机目标起点与行数 |
| `all_context_pages_on_device / residency_updates[rid]` | `handle.all_context_pages_on_device / update_hisparse_residency` | 本批路径选择与设备表增量 |
| `prefix_loads / prefix_saves / finished_prefix_requests` | `prefix.load / prefix.pending / verified_pages.pop` | 导入、待发布、结束请求的核对状态清理 |

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L31–38](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L31-L38)

```python
@dataclass(frozen=True)
class PrefixPage:
    key: str
    source_blocks: tuple[int, ...]
    index_blocks: tuple[int, ...]
    request_id: str
    position: int
    verify_only: bool = False
```

`PrefixPage` 指定页键、两组目标块、请求和位置。`verify_only` 标识仅校验的本地前缀。`ObjectRef`、`ReadLease` 和 GPU 指针均不在该消息中。

`EngineCore.step` 将 `SchedulerOutput` 交给 `model_executor.execute_model`。`UniProcExecutor` 直接调用本机 Worker，`MultiprocExecutor` 通过广播队列发送参数。参见 `vllm/v1/engine/core.py:705–708`、`vllm/v1/executor/uniproc_executor.py:89–95`、`multiproc_executor.py:517`。此处的进程间通信只负责分发执行命令，DS 访问由具体的前缀、读或写操作触发。

执行侧 `ActiveKVConnector.pre_forward` 绑定消息，再从当前 `InputBatch` 补入本地张量和批次顺序。

**vllm · 2aa0802ddf40** · [vllm/v1/worker/gpu/kv_connector.py · L247–258](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/worker/gpu/kv_connector.py#L247-L258)

```python
        if input_batch is None:
            # No forward this step.
            return {}
        load_kwargs: dict[str, Any] = dict(
            scheduler_output=scheduler_output,
            request_state_indices=input_batch.idx_mapping,
            request_ids=input_batch.req_ids,
            num_tokens=input_batch.num_tokens,
        )
        if attn_metadata is not None:
            load_kwargs["attn_metadata"] = attn_metadata
        return load_kwargs
```

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py · L424–442](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L424-L442)

```python
    def start_load_kv(self, forward_context: ForwardContext, **kwargs: Any) -> None:
        assert self.connector_worker is not None
        metadata = self._get_connector_metadata()
        assert isinstance(metadata, HiSparseConnectorMetadata)
        request_state_indices = kwargs.get("request_state_indices")
        assert request_state_indices is None or isinstance(
            request_state_indices, torch.Tensor
        )
        request_ids = kwargs.get("request_ids")
        assert request_ids is None or isinstance(request_ids, list)
        attn_metadata = kwargs.get("attn_metadata")
        assert attn_metadata is None or isinstance(attn_metadata, dict)
        num_tokens = int(kwargs.get("num_tokens") or 0)
        self.connector_worker.start_step(
            metadata, request_state_indices, request_ids, num_tokens=num_tokens
        )
        self.connector_worker.prepare_forward(
            attn_metadata, num_tokens, len(request_ids or ())
        )
```

`start_step` 等待上轮写事件，按以下顺序回收旧页、处理 CoW、装入前缀和应用驻留更新。

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py · L524–551](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L524-L551)

```python
        if self.external_sources:
            self._release_source_blocks(metadata.released_sources)
        self._copy_host_blocks(metadata.host_cow_copies, previous_host_write_event)
        if self.prefix is not None:
            for req_id in metadata.finished_prefix_requests:
                self.prefix.verified_pages.pop(req_id, None)
            with self.prefix.guard:
                self.prefix.load(metadata.prefix_loads or {})
            self.prefix.pending = metadata.prefix_saves
        transfers = (
            metadata.command.page_transfers if metadata.command is not None else []
        )
        self._restore_pages([transfer for transfer in transfers if transfer.is_restore])
        self._post_forward_transfers = [
            transfer for transfer in transfers if not transfer.is_restore
        ]
        self._pending_invalid_block_ids.extend(metadata.host_block_ids)
        if request_state_indices is not None:
            self.set_request_state_indices(request_state_indices)
        if metadata.residency_updates:
            assert self.residency is not None
            assert request_state_indices is not None and request_ids is not None
            update_hisparse_residency(
                self.residency,
                metadata.residency_updates,
                request_ids,
                request_state_indices,
            )
```

`prepare_forward` 逐组调用组长句柄的 `prepare_group_for_batch`。所有层共享一个 `int32[max_num_seqs]` 的 `request_state_indices` 缓冲，随批次重排刷新。调度端按请求 ID 发更新，Worker 先换算批内行，再取跨步状态槽。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/runtime.py · L1278–1298](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/runtime.py#L1278-L1298)

```python
    batch_rows = {request_id: row for row, request_id in enumerate(request_ids)}
    num_groups = residency.shape[0]
    rows: list[int] = []
    pages: list[int] = []
    block_ids: list[list[int]] = [[] for _ in range(num_groups)]
    for request_id, update in updates.items():
        rows.append(batch_rows[request_id])
        pages.extend(update.pages)
        for group_block_ids, update_block_ids in zip(
            block_ids, update.block_ids, strict=True
        ):
            group_block_ids.extend(update_block_ids)
    host_values = np.empty((2 + num_groups, len(pages)), dtype=np.int32)
    host_values[0] = np.repeat(rows, [len(update.pages) for update in updates.values()])
    host_values[1] = pages
    host_values[2:] = block_ids
    values = async_tensor_h2d(
        host_values, device=request_state_indices.device, dtype=torch.int32
    )
    state_rows = request_state_indices[values[0]]
    residency[:, state_rows, values[1]] = values[2:]
```

`host_values` 前两行分别是批内请求号、逻辑页号，其余每行对应一个设备组。传入 GPU 后只覆盖列出的页，`block_id=0` 表示该页需走主机后备。其余页沿用上步映射。

### 谁确认导入和页传输完成

**vllm · 2aa0802ddf40** · [vllm/v1/worker/gpu/kv_connector.py · L291–297](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/worker/gpu/kv_connector.py#L291-L297)

```python
        if not defer_finalize:
            self.kv_connector.wait_for_save()
        transfer_results = self.kv_connector.get_transfer_results(finished_req_ids)
        output = self._build_transfer_output(transfer_results)
        output.kv_connector_worker_meta = (
            self.kv_connector.build_connector_worker_meta()
        )
```

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py · L235–251](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L235-L251)

```python
        for request_id in connector_output.finished_recving or ():
            self.coordinator.finish_host_import(
                request_id,
                failed=request_id in connector_output.failed_recving,
                restore=request_id in self.requests,
            )
        metadata = connector_output.kv_connector_worker_meta
        if metadata is None:
            return
        assert isinstance(metadata, HiSparseConnectorWorkerMetadata)
        self.coordinator.free_completed_host_cow_copies(
            metadata.completed_host_cow_dst_ids
        )
        self.coordinator.update_transfers(
            metadata.enqueued_transfer_counts,
            metadata.completed_transfer_counts,
        )
```

`finished_recving / failed_recving` 按请求报告导入结果。`kv_connector_worker_meta` 按传输 ID 和 CoW 目标块报告进度。`update_transfers` 用入队计数设置期望值，完成数累计达标后才归还设备块引用。更新 `host_synced_pages` 前还核对原请求状态对象，避免晚到的完成修改复用同一 ID 的新请求。见 `vllm/v1/hisparse/coordinator.py:997–1048`。

请求结束时，调度侧清理 `requests[rid]` 等记录。源页按缓存引用单独回收。引擎关闭才同步搬移流、关闭页源、解绑句柄并移除引擎池。

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py · L1149–1168](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L1149-L1168)

```python
    def shutdown(self) -> None:
        if not self._initialized:
            return
        if self._slot_mapping_staging is not None:
            self._slot_mapping_staging.stream.synchronize()
        if self.dma_stream is not None:
            self.dma_stream.synchronize()
        release_pinned_state(
            self.pinned_host_pools,
            self.shared_host_region,
        )
        with ExitStack() as cleanup:
            for source in reversed(self.external_sources):
                cleanup.callback(source.close)
        for cache in self.cache_handles:
            cache.unbind_cache()
        drop_hisparse_host_pool(self.vllm_config)
        self.prefix = None
        self.external_sources = ()
        self._initialized = False
```

## 第 1 步之前，从请求查到本层页表

### P 留下的可复用信息

`PrefixLayout` 从两个缓存组生成完整的角色集合。`rows` 取两个块大小的最小公倍数。单位覆盖多个小块时，末尾的 `i` 是该单位内的块序号。一个单位可以有多个层、多个角色和多个对象。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L41–59](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L41-L59)

```python
class PrefixLayout:
    def __init__(self, source_group, index_group, identity):
        self.source_id, self.source_rows, self.sources = source_group
        self.index_id, self.index_rows, self.indexers = index_group
        self.rows = math.lcm(self.source_rows, self.index_rows)
        self.shards = {
            f"{kind}/{layer}/{i}"
            for kind, layers, rows in [
                ("source", self.sources, self.source_rows),
                ("index", self.indexers, self.index_rows),
            ]
            for layer in layers
            for i in range(self.rows // rows)
        }
        self.identity = json.dumps(
            (identity, self.source_rows, self.index_rows, sorted(self.shards)),
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L61–84](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L61-L84)

```python
    @classmethod
    def from_config(cls, config: VllmConfig, caches: KVCacheConfig) -> PrefixLayout:
        model = config.model_config
        identity = (
            "vllm-hisparse-v1",
            model.model,
            model.revision,
            model.quantization,
            str(model.dtype),
            config.cache_config.cache_dtype,
            model.hf_config.to_json_string(use_diff=False),
            config.cache_config.get_resolved_kv_cache_layout().value,
        )
        groups = caches.kv_cache_groups
        sources = [(i, g) for i, g in enumerate(groups) if g.host_resident]
        indexers = [
            (i, g) for i, g in enumerate(groups) if g.role == "hisparse_indexer"
        ]
        if len(sources) != 1 or len(indexers) != 1 or indexers[0][1].host_resident:
            raise ValueError(
                "Joint HiSparse prefixes require one host group and one device "
                "indexer group."
            )
        (source_id, source), (index_id, index) = sources[0], indexers[0]
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L94–108](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L94-L108)

```python
        return cls(
            (source_id, source.block_size, tuple(sorted(source.layer_names))),
            (index_id, index.block_size, tuple(sorted(index.layer_names))),
            identity,
        )

    def keys(self, token_ids, cache_salt):
        prefix = hashlib.sha256(self.identity)
        prefix.update(json.dumps(cache_salt).encode())
        tokens = np.asarray(token_ids, dtype="<u4")
        keys = []
        for start in range(0, len(tokens) - self.rows + 1, self.rows):
            prefix.update(memoryview(tokens[start : start + self.rows]).cast("B"))
            keys.append(prefix.hexdigest())
        return tuple(keys)
```

`identity` 包括模型版本、量化、数据类型、布局、块长和角色集合。`keys` 从该身份开始，加入 `cache_salt`，逐个完整单位累加小端 uint32 token 字节。`K2` 因而包含第 0 至 191 号 token 的历史。相同的最后一块、不同的前文会得到不同的键。CPU 脚本用固定 `"import-example"` 代替实际模型身份。

调度器执行 `commands` 时，以 `min(start+count, num_prompt_tokens)//unit` 截断保存范围。P 的源块为 `(2,4,6,8)`。第 8 块只有 22 行，既不进入完整单位，也不能用 `share` 发布。`sent_pages` 是已发命令的进度，`verified_pages` 是执行端验证到的进度。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L201–224](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L201-L224)

```python
    def commands(self, requests, scheduled):
        saves = []
        unit = self.layout.rows
        for req_id, start, count in scheduled:
            request = requests[req_id]
            stop = min(start + count, request.num_prompt_tokens) // unit
            if stop <= start // unit:
                continue
            keys = self._keys(request)
            if keys:
                assert self.manager is not None
                ids = self.manager.get_block_ids(req_id)
                first = self.sent_pages.get(req_id, 0)
                if first > start // unit:
                    first = 0
                saves.extend(
                    self.layout.page(
                        keys[i], i, ids, req_id, verify_only=i < start // unit
                    )
                    for i in range(first, stop)
                )
                self.sent_pages[req_id] = stop
        loads, self.loads = self.loads, {}
        return loads, tuple(saves)
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L391–410](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L391-L410)

```python
    def flush(self):
        pages, self.pending = self.pending, ()
        if not pages:
            return
        from hisparse_onload.prefix_snapshot import PrefixLookup

        lookup = PrefixLookup(self.transfer.store, (p.key for p in pages))
        manifests = lookup.manifests()
        for page in pages:
            req_id = page.request_id
            verified = self.verified_pages.get(req_id, 0)
            if verified is None:
                continue
            self.verified_pages[req_id] = None
            # Recomputed requests restart verification from their first page.
            if page.position and page.position != verified:
                continue
            existing = manifests[page.key]
            if existing is None:
                if page.verify_only:
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L411–425](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L411-L425)

```python
                    continue
                manifests[page.key], matches = self._publish_candidate(page)
                if not matches:
                    continue
            elif not self._matches_local(page, existing):
                continue
            try:
                binding = PrefixBinding(lookup.retain(page.key))
            except KeyError:
                continue
            try:
                self._bind_sources(page, binding)
                self.verified_pages[req_id] = page.position + 1
            finally:
                binding.drop()
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L332–351](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L332-L351)

```python
    def _publish_candidate(self, page: PrefixPage):
        with self.transfer.store.prefix_candidate(
            page.key, roles=self.layout.shards
        ) as candidate:
            shards = {}
            for name in self.layout.sources:
                for i, block in enumerate(page.source_blocks):
                    role = f"source/{name}/{i}"
                    shards[role] = self.sources[name].share(
                        block, candidate.shard_id(role)
                    )
            for name in self.layout.indexers:
                for i, block in enumerate(page.index_blocks):
                    role = f"index/{name}/{i}"
                    data, physical, packed, pairs, size = self._index(name, block)
                    shards[role] = self.transfer.write(
                        candidate.shard_id(role), data, physical, packed, pairs, size
                    )
            winner = candidate.publish(shards, required_roles=self.layout.shards)
            return winner, candidate.matches
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L279–288](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L279-L288)

```python
    def share(self, block: int, op_id: str) -> ObjectRef:
        self.guard.poll_seals(drain=True)
        page = self.pages[block]
        if page.valid != self.full_mask:
            raise ValueError("Cannot publish a partially written HiSparse source")
        if page.owner is None:
            return page.ref
        with page.transfer.store.acquire_read(page.ref) as lease:
            data = bytes(lease.view)
        return self.public.store.put(op_id, data)
```

`source.share` 可以直接返回已有公共引用。本版本的私有完整页会经 `acquire_read → bytes → put` 另写公共对象。索引层由 `transfer.write` 写入。`candidate.publish` 以 `required_roles` 检查完整性。已存在的清单需要验证本地内容，不能盲目把已有对象当成自己的写入结果。此处存在整页读与复制，和后续 top-k 的行读成本应分开算。

### D 使用哪些键查询公共前缀

本路径能查询的根是**一组按顺序排列的公共清单键**。没有 `get(request_id) → 全请求页表` 这一步。当前请求的私有后缀由活动进程持有。若只给 D 一个 P 的请求 ID，现有流程既不具备令牌序列，也没有私有页列表和接管授权。

**vllm · 2aa0802ddf40** · [vllm/v1/core/sched/scheduler.py · L1293–1314](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/core/sched/scheduler.py#L1293-L1314)

```python
                    (
                        new_computed_blocks,
                        num_new_local_computed_tokens,
                        request.shared_prefix_boundary,
                        hit_diverged,
                    ) = self._get_local_prefix_cache_hit(request, max_cache_hit_length)

                    # Get externally-cached tokens if using a KVConnector.
                    if self.connector is not None:
                        # Present a block-aligned local hit to the connector so
                        # a strictly longer remote hit can supersede a local
                        # sub-block tail without racing its copy-on-write.
                        partial_tail = num_new_local_computed_tokens % self.block_size
                        block_aligned_local = (
                            num_new_local_computed_tokens - partial_tail
                        )
                        ext_tokens, load_kv_async = (
                            self.connector.get_num_new_matched_tokens(
                                request, block_aligned_local
                            )
                        )
                        if request.skip_reading_external_kv:
```

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py · L475–487](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L475-L487)

```python
    def get_num_new_matched_tokens(
        self, request: Request, num_computed_tokens: int
    ) -> tuple[int | None, bool]:
        assert self.connector_scheduler is not None
        external = self.connector_scheduler.external
        return external.match(request, num_computed_tokens) if external else (0, False)

    def get_loaded_kv_cache_group_ids(self, request: Request) -> tuple[int, ...]:
        assert self.connector_scheduler is not None
        external = self.connector_scheduler.external
        if external is None:
            return ()
        return external.layout.source_id, external.layout.index_id
```

**vllm · 2aa0802ddf40** · [vllm/v1/request.py · L360–370](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/request.py#L360-L370)

```python
    def get_max_cache_hit_length(self, bound: int | None = None) -> int:
        """Longest prefix cache hit allowed, optionally tightened by bound."""
        # The last token is always recomputed to produce logits.
        limits = (self.num_tokens - 1, self.prefix_cache_hit_limit, bound)
        return min(limit for limit in limits if limit is not None)

    @property
    def skip_reading_external_kv(self) -> bool:
        # KV connector hits are not bounded by prefix_cache_hit_limit, so a
        # bounded request reuses only the local prefix cache.
        return self.prefix_cache_hit_limit is not None or self.has_failed_kv_load
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L131–154](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L131-L154)

```python
class PrefixScheduler:
    def __init__(self, store: HiSparseStore, layout: PrefixLayout):
        self.store = store
        self.layout = layout
        self.keys = {}
        self.matches = {}
        self.failed = set()
        self.loads = {}
        self.sent_pages = {}
        self.manager = None

    def _keys(self, request):
        if request.request_id not in self.keys:
            tokens = request.prompt_token_ids
            self.keys[request.request_id] = (
                self.layout.keys(tokens, request.cache_salt)
                if tokens is not None
                and not request.resumable
                and not request.lora_request
                and not request.has_encoder_inputs
                and request.prompt_embeds is None
                else ()
            )
        return self.keys[request.request_id]
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L156–182](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L156-L182)

```python
    def match(self, request: Request, computed: int) -> tuple[int, bool]:
        unit = self.layout.rows
        if (
            request.skip_reading_external_kv
            or request.request_id in self.failed
            or computed % unit
        ):
            return 0, False
        keys = self._keys(request)
        start = computed // unit
        stop = request.get_max_cache_hit_length(request.num_prompt_tokens) // unit
        candidates = keys[start:stop]
        self.matches.pop(request.request_id, None)
        if not candidates:
            return 0, False
        count = self.matched_pages(candidates)
        if count:
            self.matches[request.request_id] = (start, start + count)
        return count * unit, bool(count)

    def matched_pages(self, candidates):
        count = 0
        for record in self.store.resolve(candidates):
            if record is None or record.keys() != self.layout.shards:
                break
            count += 1
        return count
```

| 输入、表或返回值 | 查找及修改过程 | D 的结果 |
|---|---|---|
| `Request`、`computed` | 先查本机 prefix cache，传块对齐的本地长度。跳过外部读取、失败请求、联合单位未对齐时提前返回 | 本地已算 0，`start=0` |
| `keys[rid]` | 首次按 prompt 与 salt 计算。可恢复请求、LoRA、编码器输入、直接 prompt 嵌入等分支不给出候选 | `(K0,K1,K2)` |
| `get_max_cache_hit_length` | 为 logits 留最后一个 token，再按单位取整。若 prompt 恰为 192，本例至多匹配 128 | 214 个 token 时 `stop=213//64=3` |
| `store.resolve(candidates)` | 依次消费 `dict[role,ObjectRef]` 或 `None`。第一个缺页或角色不匹配即停，后面的页不能跳过缺口拼接 | 三个单位命中。`matches["D"]=(0,3)`，返回 `(192,True)`。布尔量表示需要异步导入 |
| `failed / loads / sent_pages / manager` | 失败集合抑制后续尝试。待发导入命令按请求存放。发给执行端后清空 `loads`。`manager` 提供本机块 ID | 匹配阶段只记边界，未安装 `SourceLayer.pages` |

**发生哪些远程操作**　哈希、切片、角色比对是进程内操作。`resolve` 会走 SDK 的清单读取，冷清单可能触发大小探测和 Get。后面执行端还要独立读取、保留逻辑引用、导入索引。这个例子不能概括为“整个请求只有一次 RPC”。

### 把累计哈希绑定到新请求的块

**vllm · 2aa0802ddf40** · [vllm/v1/core/single_type_kv_cache_manager.py · L3216–3241](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/core/single_type_kv_cache_manager.py#L3216-L3241)

```python
    def allocate_external_computed_blocks(
        self,
        request_id: str,
        num_local_computed_tokens: int,
        num_external_computed_tokens: int,
        record_for_zeroing: bool = True,
        num_tokens_main_model: int = 0,
    ) -> None:
        if num_external_computed_tokens <= 0:
            return
        # The connector writes these pages; only a successful receive makes
        # them readable, not advancing the request's computed-token count.
        assert self.coordinator is not None
        self.coordinator.record_pending_host_import(
            request_id, num_local_computed_tokens + num_external_computed_tokens
        )
        super().allocate_external_computed_blocks(
            request_id,
            num_local_computed_tokens,
            num_external_computed_tokens,
            record_for_zeroing,
            num_tokens_main_model,
        )
        self.coordinator.update_import_reservation(
            request_id, len(self.req_to_blocks[request_id])
        )
```

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py · L501–518](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L501-L518)

```python
    def update_state_after_alloc(
        self,
        request: Request,
        blocks: KVCacheBlocks,
        num_external_tokens: int,
    ) -> None:
        assert self.connector_scheduler is not None
        if self.connector_scheduler.external is not None:
            self.connector_scheduler.external.allocate(
                request, blocks, num_external_tokens
            )
        self.connector_scheduler.requests[request.request_id] = request

    def build_connector_meta(
        self, scheduler_output: SchedulerOutput
    ) -> KVConnectorMetadata:
        assert self.connector_scheduler is not None
        return self.connector_scheduler.build_connector_meta(scheduler_output)
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L184–199](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L184-L199)

```python
    def allocate(
        self, request: Request, blocks: KVCacheBlocks, num_external: int
    ) -> None:
        if num_external:
            start, stop = self.matches.pop(request.request_id)
            if (stop - start) * self.layout.rows != num_external:
                raise RuntimeError("HiSparse import length changed after matching")
            ids = blocks.get_block_ids()
            keys = self._keys(request)
            self.loads[request.request_id] = tuple(
                self.layout.page(
                    keys[i], i, ids, request.request_id, verify_only=i < start
                )
                for i in range(stop)
            )
            self.sent_pages[request.request_id] = stop
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L110–128](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L110-L128)

```python
    def page(self, key, index, block_ids, request_id, *, verify_only=False):
        start = index * self.rows

        def blocks(group, rows):
            result = tuple(
                block_ids[group][start // rows : (start + self.rows) // rows]
            )
            if len(result) != self.rows // rows or min(result) <= 0:
                raise RuntimeError("Missing allocated HiSparse prefix blocks")
            return result

        return PrefixPage(
            key,
            blocks(self.source_id, self.source_rows),
            blocks(self.index_id, self.index_rows),
            request_id,
            index,
            verify_only,
        )
```

`blocks.get_block_ids()` 给的是 **D 的本机** 各缓存组块号数组。`PrefixPage.key` 指向公共历史，`position` 是联合单位号，`request_id` 供本地命令匹配。`source_blocks/index_blocks` 取相应分组切片。`verify_only=True` 表示还需验证本地已经覆盖的历史，不覆盖它。D 从头开始导入，三个命令都是 `False`。

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant P as PrefixScheduler
    participant A as DS SDK
    participant W as PrefixWorker
    participant L as SourceLayer
    S->>P: get_num_new_matched_tokens(D,0) → match
    P->>A: resolve([K0,K1,K2])
    A-->>P: list[shards] · 3
    P-->>S: (192, True)
    S->>P: update_state_after_alloc → allocate(D,blocks,192)
    P-->>S: commands → loads[D]
    S->>W: prefix_loads → start_step → load
    W->>A: PrefixLookup → resolve_snapshot(keys)
    W->>A: snapshot.retain(K2)
    A-->>W: LogicalRef · source/L/0 + index/I/0
    W->>W: gather_batch(_index_reads) → I[43]
    W->>L: bind_public(17,ref,binding)
    L-->>W: pages[17] installed
    W-->>S: drain → finished_recving / failed_recving
```

图中 SDK 代表两个角色各自的进程内实例。中间的 `SchedulerOutput` 传递可序列化命令。框架执行器的进程通信与 SDK 访问 DS 的 RPC 分属两条调用链。

### 执行端怎样安装可读的页

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L276–295](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L276-L295)

```python
    def __init__(
        self,
        layout: PrefixLayout,
        transfer: PageTransfer,
        sources: dict[str, SourceLayer],
        indexers: dict[str, torch.Tensor],
        num_device_blocks: int,
    ):
        self.layout = layout
        self.transfer = transfer
        if set(sources) != set(layout.sources) or set(indexers) != set(layout.indexers):
            raise ValueError(
                "HiSparse worker bindings are missing required prefix layers"
            )
        if any(layer.page_rows != layout.source_rows for layer in sources.values()):
            raise ValueError("HiSparse host block must equal the source kernel page")
        self.sources = sources
        self.guard = next(iter(sources.values())).guard
        self.indexers = indexers
        self.num_device_blocks = num_device_blocks
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L296–313](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L296-L313)

```python
        for tensor in indexers.values():
            ratio, remainder = divmod(tensor.shape[0], num_device_blocks)
            if remainder or not ratio or not tensor[0].is_contiguous():
                raise ValueError(
                    "HiSparse indexer blocks must contain contiguous kernel pages"
                )
            if (
                ratio * tensor[0].numel() * tensor.element_size()
                > transfer.store.window_bytes
            ):
                raise ValueError(
                    "DataSystem window_bytes must accommodate one indexer block"
                )
        self.pending: tuple[PrefixPage, ...] = ()
        self.verified_pages: dict[str, int | None] = {}
        self._undrained_holds: list[ExitStack] = []
        self.finished = set()
        self.failed = set()
```

`sources` 是层名到 `SourceLayer` 的字典，`indexers` 是索引层名到真实张量的字典。两者必须覆盖布局要求的层名。`num_device_blocks` 用于从索引张量求出每块包含的内核页数。`pending` 等待前向结束发布，`verified_pages` 保存连续进度，`None` 阻止沿用已分叉的历史。`finished / failed` 交回调度器，`_undrained_holds` 保留完成未知的资源。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L437–462](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L437-L462)

```python
    def _load_request(self, req_id, pages):
        from hisparse_onload import DrainError
        from hisparse_onload.prefix_snapshot import PrefixLookup

        if self.verified_pages.get(req_id, 0) is None:
            raise ValueError("Request history previously diverged")
        if any(
            req_id != page.request_id or page.position != position
            for position, page in enumerate(pages)
        ):
            raise ValueError("Noncontiguous HiSparse prefix import")
        lookup = PrefixLookup(self.transfer.store, (p.key for p in pages))
        imports = []
        with ExitStack() as holds:
            for page in pages:
                binding = PrefixBinding(lookup.retain(page.key))
                holds.callback(binding.drop)
                if binding.shards.keys() != self.layout.shards:
                    raise ValueError("Missing HiSparse prefix dependency")
                if page.verify_only:
                    if not self._matches_local(page, binding.shards):
                        raise ValueError(
                            "Local prefix bytes differ from the public history"
                        )
                else:
                    imports.append((page, binding))
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L463–473](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L463-L473)

```python
            if imports:
                try:
                    self.transfer.gather_batch(
                        self._index_reads(imports), request_id=req_id
                    )
                except DrainError:
                    self._undrained_holds.append(holds.pop_all())
                    raise
                for page, binding in imports:
                    self._bind_sources(page, binding)
            self.verified_pages[req_id] = len(pages)
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L427–435](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L427-L435)

```python
    def _index_reads(self, imports):
        for page, binding in imports:
            for name in self.layout.indexers:
                for i, block in enumerate(page.index_blocks):
                    raw, physical, packed, pairs, size = self._index(name, block)
                    ref = binding.shards[f"index/{name}/{i}"]
                    if size != ref.size:
                        raise ValueError("HiSparse indexer size mismatch")
                    yield ref, raw, packed, physical, pairs
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L353–358](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L353-L358)

```python
    def _bind_sources(self, page, binding):
        for name in self.layout.sources:
            for i, block in enumerate(page.source_blocks):
                self.sources[name].bind_public(
                    block, binding.shards[f"source/{name}/{i}"], binding
                )
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L234–245](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L234-L245)

```python
class PrefixBinding:
    def __init__(self, shards: LogicalRef):
        self.shards = shards
        self.readers = 1

    def hold(self):
        self.readers += 1

    def drop(self):
        if self.readers == 1:
            self.shards.release()
        self.readers -= 1
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L272–277](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L272-L277)

```python
    def bind_public(self, block: int, ref: ObjectRef, binding: PrefixBinding) -> None:
        self._check_page(block)
        if ref.size != self.page_bytes:
            raise ValueError("HiSparse prefix KV page size mismatch")
        binding.hold()
        self._replace(block, Page(ref, self.public, self.full_mask, binding=binding))
```

| 入口 | 输入如何组装 | 成功后保存在哪里 |
|---|---|---|
| `_load_request` | 逐个核对 `req_id、position`，用 `PrefixLookup` 去重页键。`retain` 取得逻辑引用，再查全部角色 | `PrefixBinding.shards` 为可按角色查找的 `LogicalRef`。初始 `readers=1`，各层绑定时再 `hold`，退出临时作用域时 `drop` |
| `_index_reads → gather_batch` | 取 `shards["index/I/0"]`，检查尺寸，按 `packed → physical` 行对复制 | 页 2 的索引字节在 D 的 `I[43]`。索引缺失时不能只靠主 KV 引用生成正确的 top-k |
| `_bind_sources → bind_public` | 取 `shards["source/L/0"]`，校验 `size=page_bytes`，以公共 `transfer` 和完整有效位构造 `Page` | `L.pages[17].ref` 指向 P 发布的主对象。此处不要求先把全部主 KV 复制到 HBM |
| `verified_pages / drain` | 记录连续验证数量，返回已结束和其中失败的请求 | 调度器处理完成状态。分配、计入已计算长度或提交 DMA 都不单独证明可读 |

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L475–494](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L475-L494)

```python
    def load(self, requests):
        from hisparse_onload import DrainedWriteError

        for req_id, pages in requests.items():
            try:
                self._load_request(req_id, tuple(pages))
            except (BufferError, KeyError, ValueError, DrainedWriteError) as exc:
                if (
                    isinstance(exc, BufferError)
                    and getattr(exc, "window_reservation_failed", False) is not True
                ):
                    raise
                self.verified_pages[req_id] = None
                self.failed.add(req_id)
            self.finished.add(req_id)

    def drain(self):
        result = self.finished, self.failed
        self.finished, self.failed = set(), set()
        return result
```

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py · L489–499](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L489-L499)

```python
    def get_transfer_results(
        self, finished_req_ids: set[str]
    ) -> KVConnectorTransferResults:
        assert self.connector_worker is not None
        prefix = self.connector_worker.prefix
        if prefix is None:
            return super().get_transfer_results(finished_req_ids)
        finished, failed = prefix.drain()
        return KVConnectorTransferResults(
            finished_recving=finished, failed_recving=failed
        )
```

`DrainError` 会保留无法确认已安全排空的引用。`load` 只把列出的可处理错误转成失败结果。`finished` 包含已处理的失败项，必须同时检查 `failed`。未覆盖的尾部继续计算。这里没有外部私有页的 P/D 交接协议。

### 第一轮前的伪代码

```text
# 伪代码。示例没有本机前缀，省去调度重试与失败分支。
D = Request("D", prompt[0:214], ...)
K = PrefixLayout.keys(D.prompt_token_ids, D.cache_salt)
records = scheduler_store.resolve(K[0:3])
accept only contiguous records with keys == layout.shards
blocks = allocate_for_D(source=[11,4,17,9,22,5], index=[41,42,43,...])
loads = PrefixScheduler.allocate + commands
snapshot = worker_store.resolve_snapshot(K[0:3])
for command in loads["D"]:
    binding = PrefixBinding(snapshot.retain(command.key))
    check roles and append to imports
gather_batch(index_reads(imports))
for command, binding in imports:
    sources["L"].bind_public(command.source_blocks[0],
                              binding.shards["source/L/0"], binding)
check completion and failures
compute remaining prompt rows [192,214) and make their KV readable
```

CPU 验证的最后一行只回灌已知源字节。真实推理还必须完成剩余的模型计算、索引 KV 和各层状态准备。下面的 GPU 调用链是对真实代码的静态核对。

## vLLM 怎样把候选位置 174 变成热区行 65

请求 D 的第 1 步有 214 行历史，候选为 `[171,174,182,183,5,192,213]`。跟踪第 2 个候选。它在请求中的位置为 `p=174`，在源池中的行号为 `g=1134`，本步应写入本层热区的 `d=65`。attention 还要按自身视图的块步长换算索引。

**证据范围。** `capture_import.py:150–180` 在 CPU 指定块号和热槽，构造 `MissRows` 后实际调用 `prepare_misses` 和 `gather`。`import-128.csv` 记录该结果。以下 GPU 部分按通用 MLA、BF16 FlashMLA、外部页源的 decode 源码推导。CPU 样例的 584 B 行宽不满足 `HiSparseRuntime` 和 CUDA 要求的 16 B 对齐，不能把它直接传给这里的 GPU 算子。两者只共用行号示例。见 `vllm/v1/hisparse/runtime.py:760–764`、`csrc/hisparse_kernels.cu:1103–1115`。

### 从 indexer 的输出到本层句柄

通用 MLA 层仅在需要计算 top-k 时运行 indexer。`record_logical_topk_ready` 经 `SparseMLACommonImpl` 转给索引组。只有带 indexer 的组长在非分段图模式记录事件，见 `vllm/v1/attention/backends/mla/index_group.py:54–64`。

**vllm · 2aa0802ddf40** · [vllm/model_executor/layers/mla.py · L235–238](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/model_executor/layers/mla.py#L235-L238)

```python
        if self.indexer and self.is_sparse and not self.skip_topk:
            self.indexer(hidden_states, q_c, positions, self.indexer_rope_emb)
        if self.is_sparse:
            self.mla_attn.impl.record_logical_topk_ready()  # type: ignore[attr-defined]
```

`mla_attention.py:1330–1335` 调用 `impl.forward_mqa`。`FlashMLASparseImpl` 用 `topk_start` 取本批候选矩阵。`topk_start` 是张量起始行，`topk_indices[t,c]` 才是请求内的位置。下面选 `_forward_bf16_kv` 的纯 decode 分支。

**vllm · 2aa0802ddf40** · [vllm/v1/attention/backends/mla/flashmla_sparse.py · L1727–1747](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/attention/backends/mla/flashmla_sparse.py#L1727-L1747)

```python
        num_actual_toks = q.shape[0]

        # Get topk indices
        assert self.topk_indices_buffer is not None
        topk_start = attn_metadata.topk_start
        topk_indices = self.topk_indices_buffer[
            topk_start : topk_start + num_actual_toks
        ]

        use_fp8_cache = self.kv_cache_dtype in QUANTIZED_DS_MLA_CACHE_FORMATS

        lse: torch.Tensor | None = None

        if not use_fp8_cache:
            attn_out, bf16_lse = self._forward_bf16_kv(
                q,
                kv_c_and_k_pe_cache,
                topk_indices,
                attn_metadata,
                actual_num_heads,
            )
```

**vllm · 2aa0802ddf40** · [vllm/v1/attention/backends/mla/flashmla_sparse.py · L1047–1065](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/attention/backends/mla/flashmla_sparse.py#L1047-L1065)

```python
            if num_decode_tokens > 0:
                decode_topk, decode_lengths = (
                    index_group.convert_logical_to_physical_topk(
                        self.index_group_index,
                        topk_indices[:num_decode_tokens],
                        attn_metadata,
                        block_stride_rows=None,
                        return_valid_counts=True,
                    )
                )
                decode_out, _ = self._bf16_flash_mla_kernel(
                    q[:num_decode_tokens],
                    index_group.physical_kv_cache(self.index_group_index),
                    decode_topk,
                    decode_lengths,
                    actual_num_heads,
                )
                if num_decode_tokens == q.shape[0]:
                    return decode_out, None
```

`HiSparseMLAIndexGroup.convert_logical_to_physical_topk` 以 `index_group_index` 选本层句柄。`cache.host_block_table` 提供源块号。`req_id_per_token` 的前 `T` 项把查询行映射到本微批请求行。`query_start_loc[-1:]` 限制有效查询行数，区别于返回给 attention 的逐行有效候选数 `decode_lengths[T]`。

**vllm · 2aa0802ddf40** · [vllm/v1/attention/backends/mla/index_group.py · L261–270](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/attention/backends/mla/index_group.py#L261-L270)

```python
        host_block_table = cache.host_block_table
        assert host_block_table is not None
        return cache.resolve_residency(
            req_id_per_token,
            block_table=host_block_table,
            logical_topk_indices=logical_topk_indices,
            block_size=attn_metadata.block_size,
            return_valid_counts=return_valid_counts,
            num_valid_rows=attn_metadata.query_start_loc[-1:],
        )
```

`HiSparseCacheHandle.resolve_residency` 用 `device_handle=self` 调用 `HiSparseRuntime.resolve_residency`，见 `runtime.py:1441–1463`。同组各层共享 `HiSparseIndexGroup` 的候选、热槽标签与 LRU，各自持有 KV 张量和页源。`_step_rows` 从 `token_offset` 和本次 forward 内的调用序号计算工作区切片。`begin_forward` 清除上一轮的导出计划，保留跨步驻留状态。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/runtime.py · L1191–1217](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/runtime.py#L1191-L1217)

```python
        """Resolve once per group and ensure this layer's rows are available."""
        num_tokens = logical_topk_indices.shape[0]
        shared_rows = self._step_rows(num_tokens, device_handle.forward.token_offset)
        group = self.index_group
        hot = self.hot
        assert hot.block_size == block_size
        assert hot.attention_block_stride == group.leader.hot.attention_block_stride

        if self.is_group_leader:
            self._resolve_and_stage_group(
                device_handle=device_handle,
                req_id_per_token=req_id_per_token,
                block_table=block_table,
                logical_topk_indices=logical_topk_indices,
                block_size=block_size,
                return_valid_counts=return_valid_counts,
                shared_rows=shared_rows,
                attention_indices_out=attention_indices_out,
                valid_counts_out=valid_counts_out,
                num_valid_rows=num_valid_rows,
            )

        if not self._swap_staged[_ubatch_key()]:
            self._stage_this_layer(
                shared_rows, req_id_per_token, device_handle.forward.request_offset
            )
        self.wait_for_staged_swap()
```

### 组长提交一次驻留解析，逐层提交取数

`_resolve_and_stage_group` 在复制流等候 top-k 事件，无可用事件时等待计算流已提交的工作。`prefetch_decode_group` 在普通 decode 批次为真，组长顺序调用自己和各 follower 的 `_swap_rows`。这里提前发起的是各层已知缺行的搬移，不涉及预测下一步候选。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/runtime.py · L1127–1154](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/runtime.py#L1127-L1154)

```python
        group = self.index_group
        compute_stream = torch.accelerator.current_stream()
        if group.logical_topk_ready is not None and not in_piecewise_cudagraph():
            group.copy_stream.wait_event(group.logical_topk_ready)
        else:
            group.copy_stream.wait_stream(compute_stream)
        with group.copy_stream:
            self._launch_residency_kernel(
                device_handle=device_handle,
                req_id_per_token=req_id_per_token,
                num_valid_rows=num_valid_rows,
                block_table=block_table,
                topk_indices=logical_topk_indices,
                block_size=block_size,
                return_valid_counts=return_valid_counts,
                shared_rows=shared_rows,
                first_request=device_handle.forward.request_offset,
                attention_indices_out=attention_indices_out,
                valid_counts_out=valid_counts_out,
            )
            runtimes = [self]
            if device_handle.forward.prefetch_decode_group:
                runtimes.extend(group.followers)
            for runtime in runtimes:
                runtime._swap_rows(
                    shared_rows, req_id_per_token, device_handle.forward.request_offset
                )
                runtime._mark_staged(group.copy_stream)
```

外部源绑定时只分配一行 CPU 张量并扩展形状。CUDA 启动函数用 `host_cache.size(0)` 限定源行上界。该视图没有保存完整历史 KV。下面传入的 `host_block_table` 则是 GPU 上可索引的整数表。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/runtime.py · L866–874](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/runtime.py#L866-L874)

```python
        if self.external_source is not None:
            self.index_group.shared_topk.bind_external_storage()
            rows = kv_cache.numel() // self.row_width
            self._host_cache = torch.empty(
                (1, self.row_width), dtype=self.kv_dtype, device="cpu"
            ).expand(rows, -1)
            self.registered_host_pool = None
            self.cache_ops = self.backend.create_cache_ops(self)
            return
```

`_launch_residency_kernel` 将组内本次切片划成三个连续区段，分别存放 `int32` 的 `source[T,K]`、`destination[T,K]` 和 `counts[T]`。`MissRows.bind` 只建视图，见 `plan_export.py:27–41`。缓存键为 `external_plans[微批键][(start,stop)]`。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/runtime.py · L1024–1033](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/runtime.py#L1024-L1033)

```python
        if self.external_source is not None:
            check_host_io(topk_indices)
            assert shared.external_storage is not None
            plan = MissRows.bind(shared.external_storage[shared_rows])
            group.external_plans.setdefault(_ubatch_key(), {})[
                shared_rows.start, shared_rows.stop
            ] = plan
            swap_host_physical_rows = plan.source
            swap_device_physical_rows = plan.destination
            swap_counts = plan.counts
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/runtime.py · L1040–1066](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/runtime.py#L1040-L1066)

```python
        self.cache_ops.hisparse_resolve_residency(
            host_cache,
            hot.cache,
            self.hot_block_table[first_request:],
            topk_indices,
            device_topk_rows,
            group.device_global_indices,
            group.lru_slots,
            request_state_indices[first_request:],
            self.hot_buffer_stride,
            self.max_union_rows,
            group.swap_stats,
            physical_topk_indices,
            hot.attention_block_stride,
            req_id_per_token[:num_tokens].contiguous(),
            block_table[first_request:],
            block_size,
            valid_topk_counts,
            swap_host_physical_rows,
            swap_device_physical_rows,
            swap_counts,
            device_handle.block_table if device_handle is not None else None,
            device_handle.view.block_size
            if device_handle is not None and device_handle.view is not None
            else 0,
            num_valid_rows,
        )
```

`CUDAHiSparseBackend.create_cache_ops` 返回 `torch.ops._C_cache_ops`。`csrc/torch_bindings.cpp:1297–1298` 将调用绑定到 `hisparse_resolve_residency`。启动器在所有参与的块大小均为 64 时选模板 `<64>`，其余配置走运行时块大小，见 `csrc/hisparse_kernels.cu:1321–1328,1346–1360`。这一步只查 GPU 索引并写出计划，无 DataSystem RPC。

### CUDA 怎样区分设备整页、热槽和真实缺行

先分清三个下标。令 `first=device_handle.forward.request_offset`。Python 已对三张按批排列的表切去前 `first` 项，CUDA 内的 `request_row` 从 0 开始。设备表没有切片。

| 下标 | 取得方式 | 后续索引 |
|---|---|---|
| 查询行 `t` 和候选列 `c` | `global_indices[t,c]` 接收逻辑 top-k。本例 `t=0,c=1,p=174` | `request_ids[t]` 给出微批请求行 `r` |
| 状态槽 `s` | `request_state_indices[first+r]`。本例用 `first=r=s=0` 演示。该值与页号无关 | `device_handle.block_table[s,*]`、`device_global_indices[s,*]`、`lru_slots[s,*]` |
| 源页 `q` 与页内行 `i` | `divmod(p,64)=(2,46)` | `host_block_table[first+r,q]` 取得本机源块号 `blk=17` |

**vllm · 2aa0802ddf40** · [csrc/hisparse_kernels.cu · L407–421](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/csrc/hisparse_kernels.cu#L407-L421)

```cuda
  // FULL CUDA-graph padding rows past num_valid_rows belong to no request.
  const int valid_rows = num_valid_rows != nullptr
                             ? min(*num_valid_rows, static_cast<int>(gridDim.x))
                             : static_cast<int>(gridDim.x);
  const auto request_of = [&](const int row) -> int32_t {
    if (request_ids == nullptr) return row;
    const int32_t request = request_ids[row];
    return row < valid_rows ? request : -1;
  };
  const int request_row = request_of(first_row);
  const int state_row =
      request_state_indices != nullptr && request_row >= 0 &&
              request_row < request_state_count
          ? request_state_indices[request_row]
          : (request_state_indices == nullptr ? request_row : -1);
```

`translate_topk_entry` 先计算 `g=17×64+46=1134`，再查完整设备块。若设备块 `b>0`，直接采用 `b×Bd+p%Bd`，`Bd` 为设备页行数。一个位置可以同时有两份映射。设备块为 0 时仍需检查源行的热槽。

**vllm · 2aa0802ddf40** · [csrc/hisparse_kernels.cu · L255–270](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/csrc/hisparse_kernels.cu#L255-L270)

```cuda
  int32_t g = token_index;
  device_row = -1;
  if (host_block_table != nullptr) {
    const int32_t host_block =
        token_index >= 0 ? block_div(token_index, host_block_size) : -1;
    if (request_row >= 0 && request_row < host_num_reqs && host_block >= 0 &&
        host_block < host_num_blocks) {
      const int32_t physical_block =
          host_block_table[static_cast<int64_t>(request_row) * host_bt_stride +
                           host_block];
      g = physical_block > 0 ? physical_block * host_block_size +
                                   block_mod(token_index, host_block_size)
                             : -1;
    } else {
      g = -1;
    }
```

**vllm · 2aa0802ddf40** · [csrc/hisparse_kernels.cu · L271–289](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/csrc/hisparse_kernels.cu#L271-L289)

```cuda
    if (device_block_table != nullptr) {
      const int32_t device_block =
          token_index >= 0 ? block_div(token_index, device_block_size) : -1;
      if (state_row >= 0 && state_row < device_num_reqs && device_block >= 0 &&
          device_block < device_num_blocks) {
        const int32_t physical_block =
            device_block_table[static_cast<int64_t>(state_row) *
                                   device_bt_stride +
                               device_block];
        // Block 0 marks a page read from the host.
        if (physical_block > 0) {
          device_row = physical_block * device_block_size +
                       block_mod(token_index, device_block_size);
        }
      }
    }
  }
  return g >= host_rows ? -1 : g;
}
```

`resolve_position` 将无效项写为 `-1`，仅有源行的候选暂存为 `-2-g`。若本请求没有这种候选，内核清零缺行计数后返回，跳过哈希表与 LRU。

**vllm · 2aa0802ddf40** · [csrc/hisparse_kernels.cu · L492–509](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/csrc/hisparse_kernels.cu#L492-L509)

```cuda
    int32_t device_row;
    const int32_t g = translate_topk_entry(
        token_index, request_row, state_row, host_block_table,
        device_block_table, host_rows, host_bt_stride, host_num_reqs,
        host_num_blocks, host_block_size, device_bt_stride, device_num_reqs,
        device_num_blocks, device_block_size, device_row);
    if (device_row >= 0 || g >= 0) atomicAdd(&s_row_valid[row - first_row], 1);
    if (device_row >= 0) {
      store_hot_index(row_out, row_attention, i, device_row, hot_block_size,
                      attention_block_stride);
    } else if (g < 0) {
      store_hot_index(row_out, row_attention, i, -1, hot_block_size,
                      attention_block_stride);
    } else {
      // Stash the host row in its output slot; later phases overwrite it.
      row_out[i] = encode_host_row(g);
      atomicAdd(&s_counters[3], 1);
    }
```

同一请求连续查询行的首个 CUDA block 处理这组行。它在共享内存中以 `g` 为键建开放寻址哈希表，用 `atomicMin` 保留首次出现位置。内核要求单行有效候选唯一，可合并同请求跨查询行的重复引用。当前外部源禁用投机解码，不能据此推断已验证多 token 投机批。

**vllm · 2aa0802ddf40** · [csrc/hisparse_kernels.cu · L560–588](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/csrc/hisparse_kernels.cu#L560-L588)

```cuda
  // Phase 1b: collect the union of host rows.
  for (int position = tid; position < num_positions; position += blockDim.x) {
    const int32_t stashed =
        hot_indices[static_cast<int64_t>(first_row) * top_k + position];
    if (stashed > -2) continue;
    const int32_t g = encode_host_row(stashed);
    int h = hash_slot(g, table_size);
    bool inserted = false;
    for (int probe = 0; probe < table_size; ++probe) {
      const int32_t old = atomicCAS(&s_hash_keys[h], kHashEmpty, g);
      if (old == kHashEmpty) {
        atomicAdd(&s_counters[1], 1);
        inserted = true;
        break;
      }
      if (old == g) {
        inserted = true;
        break;
      }
      h = next_slot(h, table_size);
    }
    if (inserted) {
      atomicMin(&s_hash_vals[h], position);
    } else {
      // A full table: push the union count past the cap so the check
      // below traps.
      atomicAdd(&s_counters[1], max_union_rows + 1);
    }
  }
```

接着扫描 `row_dgi[j]=device_global_indices[s,j]`，用缓存的源行反查候选集合。命中时哈希值改成带标志的槽号，位图 `s_done` 保护这些槽。内核按 `lru_slots[s,*]` 筛出可淘汰槽，优先用最旧者，见 `csrc/hisparse_kernels.cu:639–697`。

**vllm · 2aa0802ddf40** · [csrc/hisparse_kernels.cu · L618–634](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/csrc/hisparse_kernels.cu#L618-L634)

```cuda
      const int32_t g = cached_g[b];
      int h = hash_slot(g, table_size);
      int32_t k = s_hash_keys[h];
      bool is_hit = g >= 0 && k == g;
      bool probing = g >= 0 && !is_hit && k != kHashEmpty;
      while (HISPARSE_BALLOT(probing) != 0) {
        if (probing) h = next_slot(h, table_size);
        k = probing ? s_hash_keys[h] : kHashEmpty;
        const bool found = probing && k == g;
        is_hit |= found;
        probing = probing && !found && k != kHashEmpty;
      }
      if (is_hit) s_hash_vals[h] = kEntryHit | slot;
      const unsigned int hit_bits = HISPARSE_BALLOT(is_hit);
      if (lane_id == 0 && slot < hot_size) {
        s_done[slot / kWarpSize] = hit_bits;
      }
```

仍保留首次位置的表项才需要调入。`m` 是该请求按首次出现顺序压缩后的缺行序号，通常不同于候选列 `c`。`swap_counts` 记录压缩后每行可读的数量，剩余列不能消费。

**vllm · 2aa0802ddf40** · [csrc/hisparse_kernels.cu · L724–735](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/csrc/hisparse_kernels.cu#L724-L735)

```cuda
    if (has_valid_chunk && position < num_positions) {
      const int32_t stashed =
          hot_indices[static_cast<int64_t>(first_row) * top_k + position];
      if (stashed < -1) {
        g = encode_host_row(stashed);
        h = hash_slot(g, table_size);
        while (s_hash_keys[h] != g) {
          h = next_slot(h, table_size);
        }
        entry = s_hash_vals[h];
        is_miss = entry == position;
      }
```

**vllm · 2aa0802ddf40** · [csrc/hisparse_kernels.cu · L758–784](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/csrc/hisparse_kernels.cu#L758-L784)

```cuda
    if (is_miss) {
      const int m = s_chunk_off[chunk_idx] + local_miss_off;
      const int16_t evict_slot = s_lru_out[hot_size - 1 - m];
      const int64_t compact_index = static_cast<int64_t>(first_row) * top_k + m;
      if (evict_slot < 0 || evict_slot >= hot_buffer_stride) {
        // Corruption tripwire: an out-of-range slot (corrupted lru state,
        // see phase 2) must not become a hot-cache/dgi write. Resolve the
        // entry as invalid (-1, masked by attention); it re-misses on a later
        // step, and its copy is skipped.
        s_hash_vals[h] = kEntryInvalid;
        if (swap_host_physical_rows != nullptr) {
          swap_host_physical_rows[compact_index] = g;
          swap_device_physical_rows[compact_index] = -1;
        }
      } else {
        s_hash_vals[h] = kEntryMiss | evict_slot;
        if (swap_host_physical_rows != nullptr) {
          swap_host_physical_rows[compact_index] = g;
          swap_device_physical_rows[compact_index] =
              static_cast<int32_t>(get_physical_hot_row(
                  hot_block_table, request_row, hot_table_stride,
                  hot_block_size, evict_slot));
        }
        row_dgi[evict_slot] = g;
      }
      entry = s_hash_vals[h];
    }
```

`get_physical_hot_row` 将请求内热槽 `j` 换算为本层物理行。`store_hot_index` 保留原候选列，分别写出 `device_topk_rows` 和 `physical_topk_indices`。

**vllm · 2aa0802ddf40** · [csrc/hisparse_kernels.cu · L207–228](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/csrc/hisparse_kernels.cu#L207-L228)

```cuda
__device__ __forceinline__ int64_t
get_physical_hot_row(const int32_t* hot_block_table, int32_t row,
                     int64_t table_stride, int32_t block_size, int32_t slot) {
  const int32_t block =
      hot_block_table[static_cast<int64_t>(row) * table_stride +
                      block_div(slot, block_size)];
  return static_cast<int64_t>(block) * block_size + block_mod(slot, block_size);
}

__device__ __forceinline__ void store_hot_index(
    int32_t* hot_indices, int32_t* attention_indices, int32_t index,
    int32_t physical_row, int32_t hot_block_size,
    int64_t attention_block_stride) {
  hot_indices[index] = physical_row;
  if (attention_indices != nullptr) {
    attention_indices[index] =
        physical_row < 0
            ? -1
            : block_div(physical_row, hot_block_size) * attention_block_stride +
                  block_mod(physical_row, hot_block_size);
  }
}
```

| 本例的输出 | 数值及条件 |
|---|---|
| 热区目标 `d` | 若热块大小 `Bt=64`，选中 `j=1` 且 `hot_block_table[first+r,0]=1`，则 `d=1×64+1=65`。这是能产生该目标的一种映射，CPU 脚本直接指定 65 |
| 缺行计划 | 第 1 步七行均缺，此时 `m=c=1`，得到 `source[0,1]=1134`、`destination[0,1]=65`、`counts[0]=7` |
| attention 索引 `attn_idx` | `physical_topk_indices[0,1]=(65//64)×attention_block_stride+65%64`。块步长按行计，为 64 时取 65，有填充时取实际步长加 1 |

### 何时从 GPU 导出，何时允许 attention 读取

`_swap_rows` 首次看到 `MissRows` 才调 `prepare_misses` 并原位替换字典值。各 follower 复用 Python 行对列表，分别调用本层 `SourceLayer.gather(hot.cache, plans[key])`。若没有提前提交，follower 在自己执行时经 `_stage_this_layer` 补做。内核在字节到达前已改写热槽标签。异常路径向上抛错，页源未进入错误状态时清空整组标签，不能继续使用本次结果。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/runtime.py · L1085–1104](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/runtime.py#L1085-L1104)

```python
        if self.external_source is not None:
            try:
                plans = self.index_group.external_plans[_ubatch_key()]
                key = shared_rows.start, shared_rows.stop
                if isinstance(plans[key], MissRows):
                    plans[key] = self.external_source.prepare_misses(
                        plans[key],
                        req_id_per_token=req_id_per_token,
                        state_indices=(
                            self.request_state_indices[first_request:]
                            if self.request_state_indices is not None
                            else None
                        ),
                    )
                self.external_source.gather(hot.cache, plans[key])
            except Exception:
                if not self.external_source.poisoned:
                    self.index_group.device_global_indices.fill_(-1)
                raise
            return
```

`SourceLayer.prepare_misses` 只在请求亲和性开启时附加 `s`。普通输出为 `[g,d]`，该选项开启时为 `[g,d,s]`。`s` 仅在本 Worker 内有意义。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L416–429](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L416-L429)

```python
    def prepare_misses(
        self,
        rows: MissRows,
        *,
        req_id_per_token,
        state_indices,
    ):
        return self.guard.exporter.decode(
            rows,
            requests=req_id_per_token
            if getattr(self.public, "request_affinity", False)
            else None,
            states=state_indices,
        )
```

`HostPlanExporter.decode` 默认在输入不超过 128 KiB 时用 `packed`，同步复制到可复用的 pinned CPU 缓冲，再按 `counts` 和非负坐标筛选。较大计划默认先在设备压缩，再用 `tolist()` 取回。两者都要让 CPU 看到结果，见 `plan_export.py:47–53,79–92,126–152`。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/plan_export.py · L94–108](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/plan_export.py#L94-L108)

```python
        if packed is None:
            packed = torch.cat([t.reshape(-1) for t in fields])
        scratch = getattr(self._scratch, "buffer", None)
        if scratch is None or scratch.dtype != packed.dtype or scratch.numel() < size:
            scratch = torch.empty_like(packed, device="cpu", pin_memory=True)
            if size * width <= self.max_bytes:
                self._scratch.buffer = scratch
        # The returned lists own their data before the next export reuses scratch.
        snapshot = scratch[:size].copy_(packed).numpy()
        offset = 0
        arrays = []
        for t in fields:
            arrays.append(snapshot[offset : offset + t.numel()].reshape(t.shape))
            offset += t.numel()
        return arrays
```

第 2 步 `174` 改在候选列 0，仍可复用行 65，只补 `214,6,193`。第 3 步候选不变，无缺行。**热槽全命中仍可能导出空计划。** 只有 `all_context_pages_on_device` 等条件满足且启用 `try_device_only` 时，运行时才用异步断言检查零缺行，直接将计划替换为 `[]`。见 `runtime.py:1068–1078`、`plan_export.py:62–68`。

每层在自己的 `gather` 返回后记录事件。计算流等候本层事件再消费结果，无需等其他层的事件。`wait_event` 建立 GPU 流依赖，前面的同步导出另计。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/runtime.py · L1166–1176](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/runtime.py#L1166-L1176)

```python
    def _mark_staged(self, stream: torch.Stream) -> None:
        key = _ubatch_key()
        self._layer_ready_events[key].record(stream)
        self._swap_staged[key] = True

    def wait_for_staged_swap(self) -> None:
        key = _ubatch_key()
        if not self._swap_staged[key]:
            raise RuntimeError("HiSparse layer swap was not prefetched.")
        torch.accelerator.current_stream().wait_event(self._layer_ready_events[key])
        self._swap_staged[key] = False
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/runtime.py · L1219–1225](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/runtime.py#L1219-L1225)

```python
        physical_topk_indices = group.shared_topk.physical_topk_indices[shared_rows]
        if return_valid_counts:
            return (
                physical_topk_indices,
                group.shared_topk.valid_topk_counts[shared_rows],
            )
        return physical_topk_indices
```

回到 `_forward_bf16_kv`，`physical_kv_cache(layer_index)` 返回该层 `hot.attention_cache`。`_bf16_flash_mla_kernel` 将索引整理成 `[T,1,K]`，以 `decode_lengths` 为有效长度调用 `flash_mla_sparse_fwd`。attention 读取的是原候选列对应的 `attn_idx`，不读取压缩后的缺行序号或源块号。

**vllm · 2aa0802ddf40** · [vllm/v1/attention/backends/mla/flashmla_sparse.py · L1681–1689](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/attention/backends/mla/flashmla_sparse.py#L1681-L1689)

```python
        topk_indices = topk_indices.view(num_tokens, 1, -1)
        output, _, lse = flash_mla_sparse_fwd(
            q,
            kv_c_and_k_pe_cache,
            topk_indices,
            self.softmax_scale,
            topk_length=topk_length,
            out=out,
        )
```

## 每轮缺行从哪一张表取得字节

### 从 g 回到 ObjectRef

上游只传出缺行对。`g=1134`是源池行号。它既不包含层名，也不包含全局 DS 地址。使用哪一层的表，由当前 `runtime.external_source` 决定。

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L73–99](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L73-L99)

```python
class SourceLayer:
    def __init__(
        self,
        transfer: PageTransfer,
        page_rows: int,
        row_bytes: int,
        num_pages: int,
        guard: TransferGuard | None = None,
    ):
        from hisparse_onload import RowLayout

        self.public = transfer
        self.guard = guard if guard is not None else TransferGuard()
        self.layout = RowLayout.linear(page_rows, row_bytes)
        self.row_bytes = row_bytes
        self.page_rows = page_rows
        self.full_mask = (1 << page_rows) - 1
        self.page_bytes = page_rows * row_bytes
        if self.page_bytes > transfer.store.window_bytes:
            raise ValueError(
                "DataSystem window_bytes must accommodate one sparse KV page"
            )
        self.num_pages = num_pages
        self.pages: dict[int, Page] = {}
        self.retired = []
        self.writer_id = uuid4().hex
        self.sequence = count()
```

| `SourceLayer` 字段 | 含义 |
|---|---|
| `public / guard` | 公共传输对象，层间共享的安全检查、缺行导出及写流水状态 |
| `layout / page_rows / row_bytes / page_bytes / full_mask` | DS 源页的逻辑线性布局、页行数、每行字节、页长和满页有效位 |
| `num_pages / pages / retired` | 本机源块号上界、`dict[int,Page]`、最后一个别名消失后待回收的引用 |
| `writer_id / sequence` | 写操作的唯一标识前缀和本地递增序号，构造 `op_id` |

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L63–70](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L63-L70)

```python
@dataclass
class Page:
    ref: ObjectRef | PrivateTail
    transfer: PageTransfer
    valid: int
    owner: PrivateRequest | None = None
    binding: PrefixBinding | None = None
    users: int = 0
```

| `Page` 字段 | 来源和使用方式 |
|---|---|
| `ref` | 公共或已提交的私有 `ObjectRef`，或尚在本地的 `PrivateTail`。后者未必有 DS 对象键 |
| `transfer` | 公共页用本层 `public`。私有页可用 `for_store(owner.store)` 派生的写入和读取作用域 |
| `valid` | Python 整数位图。第 i 位表示本页第 i 行已写入，与本机块号、对象是否存在、设备热槽是否命中分属不同状态 |
| `owner` | 私有页的 `PrivateRequest` 生命周期。与 SDK 参数 `owner_client`、DS 对象所在 Worker 均不同 |
| `binding` | 公共页的 `PrefixBinding`，保持同一清单角色的逻辑引用 |
| `users` | 同一个 `Page` 对象被本层多少个源块条目引用。不能作为全局引用计数、请求总数或在途 DMA 数 |

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L326–351](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L326-L351)

```python
    def gather(self, destination, pairs, stream=None, *, require_valid=True):
        from hisparse_onload.private_tail import PrivateTail

        check_host_io(destination)
        self.guard.check()
        self.guard.poll_seals()
        if not pairs:
            return
        by_page = defaultdict(list)
        destinations = {}
        padding = []
        for pair in pairs:
            if len(pair) == 2:
                src, dst = pair
                request_slot = None
            else:
                src, dst, request_slot = pair
                if request_slot < 0:
                    raise ValueError("HiSparse miss has no active request slot")
            if src < 0 or dst < 0:
                continue
            if dst >= destination.shape[0] * destination.shape[1]:
                raise IndexError("HiSparse gather destination is out of range")
            if dst in destinations:
                if destinations[dst] != src:
                    raise ValueError("Different HiSparse rows target the same hot slot")
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L352–380](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L352-L380)

```python
                continue
            destinations[dst] = src
            block, row = divmod(src, self.page_rows)
            self._check_page(block)
            page = self.pages[block]
            if not page.valid & (1 << row):
                if require_valid:
                    raise ValueError("Decode requested an unwritten HiSparse row")
                if isinstance(page.ref, PrivateTail):
                    padding.append((0, dst))
                    continue
            by_page[block, request_slot].append((row, dst))
        if not by_page and not padding:
            return
        layout = self._tensor_layout(destination)
        raw = self._raw(destination)
        from hisparse_onload.batch_groups import gather_scoped

        reads = []
        for (block, request_slot), rows in by_page.items():
            page = self.pages[block]
            item = (page.ref, raw, self.layout, layout, rows)
            reads.append(
                (
                    page.ref if isinstance(page.ref, PrivateTail) else page.transfer,
                    str(request_slot) if request_slot is not None else None,
                    item,
                )
            )
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L381–393](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L381-L393)

```python
        with self.guard:
            if padding:
                from hisparse_onload import RowLayout, gather_rows

                gather_rows(
                    bytes(self.row_bytes),
                    raw,
                    RowLayout.linear(1, self.row_bytes),
                    layout,
                    padding,
                    stream=stream,
                ).wait()
            gather_scoped(reads, stream=stream)
```

`divmod(1134,64)=(17,46)`。`pages[17]` 是 Python 字典查询，`valid & (1<<46)` 是位运算。两者都没有 RPC。真实 decode 使用默认 `require_valid=True`，不存在的页或未写行会失败。恢复整块时可显式用 `False`，不能拿这条路径放宽稀疏 attention 的要求。负坐标被跳过，同一目标覆盖两个不同来源立即报错。

```mermaid
flowchart TB
  M["MissRows · (1134,65)"] -->|"prepare_misses → exporter.decode"| P["pairs"]
  P -->|"divmod(src, page_rows)"| R["block=17 · row=46"]
  R -->|"pages[17] → valid bit 46"| O["Page.ref · Page.transfer"]
  O -->|"_gather_scoped_chunk"| T["PageTransfer"]
  T -->|"compile_spans · row 46 → dst 65"| C["x=26864 · y=37960 · n=584"]
  C -->|"choose_ranges → _fetch"| S["acquire_scoped_sparse_reads"]
  S -->|"lease.view + lease.ranges"| L["compact view · 2336 B"]
  L -->|"RangeMap.offset(26864,584)"| V["view[584:1168]"]
  V -->|"gather_rows → wait"| D["hot[65]"]
```

`item=(page.ref, raw, self.layout, layout, rows)` 的五个位置依次是对象引用、**目标**张量的字节视图、页内源布局、热区目标布局、`(i,d)` 行对。`raw` 不是已取回的源字节。外层三元组另带传输作用域和可选状态槽字符串。私有尾页能从本机直接读时不经过 DS 的原生 READ。

### 这一批真正执行的函数

下面的函数名和进入次序由 `sys.setprofile` 记录，筛选源码文件和函数名后保留。相邻条目表示先后进入，调用返回后可以进入下一个同级函数。`Trace.native_read_intervals` 是本机替代端点。真实环境从同名 `KVClient` 方法进入 pybind。第一个批次包含 3 个对象、6 段、7 行，最终按对象各调一次 `_copy_read`。

```text
external_source.py:326 SourceLayer.gather
batch_groups.py:31 gather_scoped
bridge.py:824 PageTransfer._gather_scoped_chunk
bridge.py:895 PageTransfer._gather_selected
sparse_reads.py:264 acquire_staged
sparse_reads.py:241 _fetch
hisparse.py:2226 HiSparseStore.acquire_scoped_sparse_reads
hisparse.py:2230 HiSparseStore._acquire_sparse_reads
hisparse.py:742 _ReadPool.acquire_batch
hisparse.py:2272 HiSparseStore._load_sparse_batch
hisparse.py:2292 HiSparseStore._read_intervals
hisparse.py:2350 HiSparseStore._read_interval_batch
hisparse.py:2070 HiSparseStore._native_batch
capture_import.py:56 Trace.native_read_intervals
bridge.py:931 PageTransfer._copy_leases
bridge.py:957 PageTransfer._copy_group
bridge.py:481 PageTransfer._copy_read
ops.py:517 gather_rows
ops.py:345 _submit
bridge.py:481 PageTransfer._copy_read
ops.py:517 gather_rows
ops.py:345 _submit
bridge.py:481 PageTransfer._copy_read
ops.py:517 gather_rows
ops.py:345 _submit
```

### 各步骤是否产生 RPC

| 判断或操作 | 上一步交给它什么 | 本步做什么，何时再访问 DS |
|---|---|---|
| 全页驻留或热行命中 | `p`、请求索引、驻留表及热槽标签 | 选择已有物理行。该行没有 DS 查询。全命中时仍可能需要把空计划交给 CPU |
| 真实缺行 | `(g,d)` 或 `(g,d,s)` | 本层查 `pages`、校验有效位、按作用域合批。此处没有 `resolve` |
| 私有尾页、可读本机缓存、可共享的在途结果 | `Page.ref` 与所需范围 | 满足覆盖和有效性条件才可借用。复用已有字节与仅命中授权不同 |
| 需要新鲜的原生读批 | `ref.key` 和一组原对象区间 | `worker` 每批到 A，冷键才需要查目录和向源端申请绑定。`client` 冷键向指定 B 绑定，热授权可直接发起 READ。传输完成前不能复用窗口 |
| 新增行、异步封页、回收或重试 | 设备行、基页、写作用域、释放通知 | 独立于缺行数量。可能读基页、提交新对象、增加或减少引用。不能从补行次数推算整步 RPC 数 |

### 连续 128 步的伪代码

```text
# 伪代码。每一次前向都可能重排批内请求号。只展示当前组的历史读取。
for step in 1..128:
    apply_residency_updates(delta)             # 增量更新，不重新安装全部页引用
    topk = indexer(query, index_cache)
    attn_idx, MissRows = resolve_residency(topk, device_table, host_table, hot)
    pairs = prepare_misses(MissRows, req_id_per_token, request_state_indices)
    for L in layers_sharing_this_plan:
        items = []
        for g,d in pairs:
            a,i = divmod(g, B)
            page = L.pages[a]
            require page.valid & (1 << i)
            append_by_page_and_scope(items, page, i, d)
        gather_scoped(items)                   # 全命中时无需历史载荷
        wait_for_this_layer()
        consume_attention(L, attn_idx)
    finish_required_mirrors_and_account_completions()
```

伪代码按数据依赖展开。真实调用可提前提交后续层的补行，设备算子也可先写当步 KV。镜像开始时机取决于执行路径，不能由这段伪代码推断所有层都在 attention 之后同步写 DS。

## 适配层如何把公共前缀和私有尾页合成一批读取

`hisparse_onload` 在推理进程内执行。vLLM 已决定读哪些行、填哪些热槽。适配层保留每页的访问作用域，将行号换成字节区间，向 SDK 借用缓冲，等待算子用完再还。以下按请求 D 的第 1 步展开。`capture_import.py` 手工构造缺行，实际调用 `SourceLayer`、适配层和 SDK。内存字典代替 Worker，目标张量在 CPU。数据见 `import-128.csv` 第 2 至 4 行。

### 建立会话和取得公共页引用

| 入口或字段 | 控制来源与处理 | 输出与有效期 |
|---|---|---|
| `open_store(config)` | `native_read_mode=worker` 由 A Worker 代理，`client` 要求显式信任。两者均要求易失对象、`staged` 和打包区间。`host_only` 控制端只校验参数，不启用原生 READ | `HiSparseStore(reader, window_bytes, owner_client=writer, …)` 持有读写客户端。`owner_client` 是 SDK 写端句柄，不启动额外服务 |
| `PrefixLookup(store, keys)` | 按首次出现顺序去重。优先调用 `resolve_snapshot`，旧接口通过 `resolve` 查询 | `manifests()` 返回页键到清单的映射。`retain(key)` 单独取得逻辑引用。导入后按框架页表读，快照不负责固定物理内存 |
| `PageTransfer(store)` | 原生 READ 未显式指定策略时默认 `exact`。`for_store` 派生私有传输实例，替换 `store`，检查传输模式和读会话 | 同一读会话可以合批。每个页仍携带自己的 `ref` 和 `transfer`，私有访问权限不会随批次共享 |

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L65–78](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L65-L78)

```python
def open_store(config, *, require_prefix_candidate=False, host_only=False):
    """Open a session; host-only metadata and whole-page clients need no device provider."""
    backend = config.get("backend", "datasystem")
    read_mode = config.get("native_read_mode", "off")
    trusted = config.get("native_read_trusted", False)
    if read_mode not in ("off", "worker", "client") or type(trusted) is not bool:
        raise ValueError("expected native_read_mode off, worker or client and boolean native_read_trusted")
    if read_mode == "client" and not trusted:
        raise ValueError("direct client READ requires native_read_trusted=True")
    if read_mode != "off" and (backend != "datasystem" or config.get("durable", False)
                               or config.get("rh2d_mode", "staged") != "staged" or config.get("rh2d_provider")
                               or config.get("rh2d_multirail") is not None or config.get("read_transport") is not None
                               or config.get("mapped_history_bytes") or config.get("packed_intervals") is False):
        raise ValueError("native READ requires volatile staged DataSystem packed intervals")
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L107–113](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L107-L113)

```python
    if read_mode != "off":
        validate = getattr(HiSparseStore, "validate_read_config", None)
        if not callable(validate) or not callable(getattr(HiSparseStore, "release_native_reads", None)):
            raise RuntimeError("upgrade the DataSystem SDK to enable native READ")
        validate(native_read_mode=read_mode, native_read_trusted=trusted, **options)
        if not host_only:
            options.update(native_read_mode=read_mode, native_read_trusted=trusted)
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L193–203](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L193-L203)

```python
    def connect(params):
        client = kv.KVClient(**params)
        client.init()
        return client

    reader = connect(reader_options)
    if mode == "required" and provider is None and not callable(
        getattr(reader, "acquire_verified_device_read", None)
    ):
        raise RuntimeError("RH2D required: configure rh2d_provider or use a reader with verified device reads")
    writer = connect(writer_options)
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L214–224](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L214-L224)

```python
    store = HiSparseStore(
        reader,
        config["window_bytes"],
        owner_client=writer,
        namespace=config["namespace"],
        durable=config.get("durable", False),
        profile=profile,
        **options,
    )
    if not host_only and read_mode != "off" and getattr(store, "native_read_mode", None) != read_mode:
        raise RuntimeError("DataSystem SDK did not enable the requested native READ mode")
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/prefix_snapshot.py · L14–30](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/prefix_snapshot.py#L14-L30)

```python
class PrefixLookup:
    def __init__(self, store, keys):
        self._store = store
        self._keys = tuple(dict.fromkeys(keys))
        self._snapshot = None
        if self._keys and callable(getattr(type(store), "resolve_snapshot", None)):
            self._snapshot = store.resolve_snapshot(self._keys)

    def manifests(self):
        if self._snapshot is not None:
            return dict(self._snapshot)
        return dict(zip(self._keys, self._store.resolve(self._keys), strict=True))

    def retain(self, key):
        if self._snapshot is not None and self._snapshot[key] is not None:
            return self._snapshot.retain(key)
        return self._store.retain(key)
```

### 从请求位置到页内行对

D 导入 192 个公共 token，在自己的块 9 重建 22 行私有后缀。`p=174` 的逻辑页为 `174//64=2`，页内行 `i=46`。D 的源块表第 2 项为 17，导出的源行 `g=17×64+46=1134`。`SourceLayer.gather` 对 `g` 做 `divmod`，查 `pages[17]`，检查 `valid` 的第 46 位，把 `(46,65)` 加入该块及请求槽的行对列表。`65` 是热区目标行 `d`。

| `gather_scoped(reads)` 的字段 | 来源 | 下游用法 |
|---|---|---|
| `(transfer, request_id, item)` | `page.transfer`、可选请求槽字符串和本页读项。内存中的 `PrivateTail` 自己充当读者 | 决定同批资格。请求槽仅供分组，授权依赖 `transfer.store` |
| `item=(ref, dst, src, target, pairs)` | 不可变对象引用、热区字节视图、源和目标布局、`[(i,d),…]` | `ref.size` 约束源边界，`len(_bytes(dst,True))` 约束目标边界 |
| `RowLayout(page_rows,page_bytes,segments)` | 每页行数、相邻页起点距离、段描述。`Segment(offset,stride,length)` 的单位均为字节 | 任一行 `r` 的段起点为 `(r//page_rows)×page_bytes+(r%page_rows)×stride+offset`。源、目标分别计算，可有不同步长 |

**onload_tests · 93a38cbe3195** · [hisparse_onload/layout.py · L11–30](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/layout.py#L11-L30)

```python
@dataclass(frozen=True)
class Segment:
    offset: int
    stride: int
    length: int


@dataclass(frozen=True)
class RowLayout:
    page_rows: int
    page_bytes: int
    segments: tuple[Segment, ...]

    @classmethod
    def linear(cls, page_rows, row_bytes, page_bytes=None):
        return cls(
            page_rows,
            page_rows * row_bytes if page_bytes is None else page_bytes,
            (Segment(0, row_bytes, row_bytes),),
        )
```

`compile_spans` 默认对至多四个合格行对使用下面的小批实现。它拒绝不同源覆盖同一目标。D 使用 584 B 线性行，`(i,d)=(46,65)` 得到 `(x,y,n)=(26864,37960,584)`。`x` 相对该对象，`y` 相对热区视图。源块号已经用于查页，不能再加一次块偏移。

**onload_tests · 93a38cbe3195** · [hisparse_onload/layout.py · L109–132](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/layout.py#L109-L132)

```python
def _compile_small_spans(src, dst, pairs, src_size, dst_size):
    destinations = {}
    for source, target in pairs:
        if not (0 <= source <= _MAX_OFFSET and 0 <= target <= _MAX_OFFSET):
            raise ValueError("row index out of range")
        if destinations.setdefault(target, source) != source:
            raise ValueError("distinct sources write the same destination")
    if len(src.segments) != len(dst.segments):
        raise ValueError("logical segment lengths do not match")
    src_limit, dst_limit = min(src_size, _MAX_OFFSET), min(dst_size, _MAX_OFFSET)
    spans = []
    for target, source in destinations.items():
        sp, si = divmod(source, src.page_rows)
        dp, di = divmod(target, dst.page_rows)
        src_base, dst_base = sp * src.page_bytes, dp * dst.page_bytes
        for a, b in zip(src.segments, dst.segments):
            if a.length != b.length:
                raise ValueError("logical segment lengths do not match")
            src_offset = src_base + si * a.stride + a.offset
            dst_offset = dst_base + di * b.stride + b.offset
            if src_offset + a.length > src_limit or dst_offset + b.length > dst_limit:
                raise ValueError("row exceeds bound storage")
            spans.append((src_offset, dst_offset, a.length))
    return np.array(spans, dtype=np.int64)
```

### 保序合批与 SDK 调用

`scoped_reads` 受批读开关、缓存组合、SDK 能力和 `HISPARSE_SCOPED_READS` 控制。`for_store` 浅复制保留同一个 `_lock`，`_domain` 只用其对象身份分组。`groupby` 仅合并相邻项，不持锁等待传输。

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L276–293](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L276-L293)

```python
class PageTransfer:
    def __init__(self, store, *, mapped=None, profile=None, host_cache=None, admission_hits=2,
                 allow_required_hits=False, group_lookahead=True, read_policy=None, write_base=None):
        self.store = store
        self.native_read_mode = getattr(store, "native_read_mode", "off")
        self.rh2d_mode = _read_mode(getattr(store, "rh2d_mode", "staged"))
        configured = getattr(store, "_hisparse_host_cache_settings", None)
        if configured is not None:
            if host_cache is not None:
                raise ValueError("configure the host cache once per reader session")
            host_cache, admission_hits, allow_required_hits, group_lookahead = configured
        self.host_cache = host_cache
        self.admission_hits = admission_hits
        self.allow_required_hits = allow_required_hits
        if host_cache is not None:
            _validate_cache(store, self.rh2d_mode, admission_hits, allow_required_hits, group_lookahead,
                            getattr(host_cache, "reuse_window_bytes", 0))
            if host_cache.fill_path == "dualreg" and self.rh2d_mode != "staged":
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L304–317](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L304-L317)

```python
        native = self.native_read_mode != "off"
        if native and any(k.startswith("HISPARSE_LAB_") and v not in ("", "0") for k, v in os.environ.items()):
            raise ValueError("native READ does not accept legacy Lab overrides")
        if native and (self.rh2d_mode != "staged" or getattr(store, "packed_intervals", None) is not True
                       or (host_cache is not None and host_cache.fill_path == "dualreg")):
            raise ValueError("native READ requires staged packed reads without external cache fills")
        if read_policy is None and native and "HISPARSE_READ_POLICY" not in os.environ:
            read_policy = ReadPolicy(mode="exact")
        self.read_policy = ReadPolicy.from_env() if read_policy is None else read_policy
        if not isinstance(self.read_policy, ReadPolicy):
            raise TypeError("expected ReadPolicy")
        self.group_lookahead = host_cache is not None and group_lookahead and self.read_policy.mode != "exact"
        self.range_history = RangeHistory.from_env(self.read_policy, self.rh2d_mode, host_cache)
        self.sparse_staged = self.rh2d_mode == "staged" and self.read_policy.mode != "page"
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L362–369](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L362-L369)

```python
        eligible = host_cache is None or (self.cache_overlap and host_cache.fill_path == "copy")
        self.scoped_reads = (self.batch_acquire and eligible and self.rh2d_mode == "staged"
                             and (not self.sparse_staged or (host_cache is None and self.range_history is None
                                  and callable(getattr(store, "acquire_scoped_sparse_reads", None))))
                             and os.getenv("HISPARSE_SCOPED_READS", "1" if native else "0") == "1"
                             and callable(getattr(store, "acquire_scoped_reads", None))
                             and callable(getattr(store, "shares_read_session", None))
                             and store.shares_read_session(store) is True)
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L399–422](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L399-L422)

```python
    def for_store(self, store):
        mode = _read_mode(getattr(store, "rh2d_mode", self.rh2d_mode))
        if self.native_read_mode != "off" and getattr(store, "native_read_mode", None) != self.native_read_mode:
            raise ValueError("native READ mode changed across scopes")
        if self.rh2d_mode != "auto" and mode != self.rh2d_mode:
            raise ValueError(f"{self.rh2d_mode} transfer cannot bind a {mode} store")
        if self.host_cache is not None:
            _validate_cache(store, mode, self.admission_hits, self.allow_required_hits, self.group_lookahead)
        if self.staged_cache is not None:
            self.staged_cache.check(store)
        transfer = copy(self)
        transfer.store = store
        if self.write_base is not None and getattr(store, "_parent", None) is not self.store:
            transfer.write_base = None
        transfer.rh2d_mode = mode
        transfer.sparse_staged = mode == "staged" and transfer.read_policy.mode != "page"
        if self.device_gather_limit and self._device_limit(store) != self.device_gather_limit:
            raise ValueError("device gather capability changed across scopes")
        if (self.device_gather_limit and self.read_policy.mode == "exact"
                and getattr(store, "device_read_policy", None) != self.read_policy.signature()):
            raise ValueError("device gather policy changed across scopes")
        if self.scoped_reads:
            transfer.scoped_reads = self.store.shares_read_session(store) is True
        return transfer
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/batch_groups.py · L26–50](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/batch_groups.py#L26-L50)

```python
def _domain(entry):
    transfer = entry[0]
    return transfer._lock if getattr(transfer, "scoped_reads", False) is True else None


def gather_scoped(reads, *, stream=None):
    """Keep submission order and only merge staged scopes belonging to the same transfer."""
    reads = iter(reads)
    first = next(reads, None)
    if first is None:
        return
    if _domain(first) is None and getattr(getattr(first[0], "transfer", None), "scoped_reads", False) is not True:
        return _gather_separate(first, reads, stream)
    for domain, group in groupby(chain((first,), reads), key=_domain):
        first = next(group)
        if domain is None:
            _gather_separate(first, group, stream)
            continue
        transfer = first[0]
        for chunk in transfer._read_chunks(chain((first,), group), scoped=True):
            if transfer.cache_overlap:
                from .cache_overlap import gather_mixed
                gather_mixed(transfer, chunk, stream)
            else:
                transfer._gather_scoped_chunk(chunk, stream)
```

同一传输实例、同一请求走 `_gather_chunk`。D 同时访问公共和私有对象，`_gather_scoped_chunk` 逐项保留 `scopes`。`_gather_selected` 同步剔除空行对和对应作用域。只有明确的窗口预留失败才按项拆批重试。

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L814–831](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L814-L831)

```python
    def _read_chunks(self, items, *, scoped=False):
        if self.acquire_pages or (self.read_policy.mode == "exact" and self.host_cache is None):
            # Reserve the actual union. Whole-page estimates fragment sparse batches.
            from itertools import islice
            source = iter(items)
            while batch := list(islice(source, self.acquire_pages or 10000)):
                yield batch
        else:
            yield from self._window_chunks(items, self.store.window_bytes, scoped=scoped)

    def _gather_scoped_chunk(self, chunk, stream, admissions=()):
        transfer, request_id, _ = chunk[0]
        items = [entry[2] for entry in chunk]
        if all(entry[0] is transfer and entry[1] == request_id for entry in chunk):
            return transfer._gather_chunk(items, stream, request_id, admissions)
        if self.sparse_staged or self.staged_cache is not None:
            scopes = [tx.store for tx, _, _ in chunk]
            return self._gather_selected(items, stream, admissions, scopes)
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L895–919](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L895-L919)

```python
    def _gather_selected(self, items, stream, admissions, scopes=None):
        active, owners = [], [] if scopes is not None else None
        for index, item in enumerate(items):
            if len(item[4]):
                active.append(item)
                if owners is not None:
                    owners.append(scopes[index])
            else:
                compile_spans(item[2], item[3], item[4], item[0].size, 0)
        if not active:
            return
        started = perf_counter_ns() if self.profile else 0
        try:
            leases, mapped = acquire_staged(self, active, admissions, owners)
        except BufferError as exc:
            if getattr(exc, "window_reservation_failed", False) is not True:
                raise
            if len(active) > 1:
                if self.profile:
                    with self._lock:
                        key = "read_scoped_window_splits" if owners is not None else "read_window_splits"
                        self._counts[key] += 1
                mid = len(active) // 2
                self._gather_selected(active[:mid], stream, admissions, owners[:mid] if owners else None)
                return self._gather_selected(active[mid:], stream, admissions, owners[mid:] if owners else None)
```

`acquire_staged` 先保留完整搬移计划，再抽取 `(x,n)`。`exact` 按 `ObjectRef` 汇总同一对象的全部源区间，重复读项复用计划，仍保留每个目标。`choose_ranges` 先按 SDK 校验粒度对齐，后合并重叠和相邻区间。`exact` 禁止主动跨间隙，校验块仍可能扩大范围。若对象不支持局部校验，精确模式通常报错，抽样校验命中时允许整页读。`cold_union` 只用于统计。

**onload_tests · 93a38cbe3195** · [hisparse_onload/sparse_reads.py · L277–301](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/sparse_reads.py#L277-L301)

```python
    exact = policy.mode == "exact"
    sources = {} if exact or transfer.profile else None
    for ref, dst, src, target, pairs in items:
        bound = len(_bytes(dst, True))
        spans = compile_spans(src, target, pairs, ref.size, bound)
        compiled.append((bound, spans))
        coords = [(s, n) for s, _, n in spans.tolist()]
        span_lists.append(coords)
        if sources is not None:
            sources.setdefault(ref, []).extend(coords)
    plans = {}
    for index, (item, coords) in enumerate(zip(items, span_lists, strict=True)):
        owner = store if scopes is None else scopes[index]
        ref = item[0]
        admit = ref in admissions
        if exact and ref in plans:
            ranges, granularity = plans[ref]
        else:
            if scopes is not None:
                capability = owner.sparse_read_granularity
            granularity = capability(ref) if callable(capability) and callable(acquire) else 0
            ranges = choose_ranges(owner, ref, sources[ref] if exact else coords, policy,
                                   admit=admit, granularity=granularity)
            if exact:
                plans[ref] = ranges, granularity
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/sparse_reads.py · L69–82](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/sparse_reads.py#L69-L82)

```python
def choose_ranges(store, ref, ranges, policy, *, admit=False, granularity=None):
    full = ((0, ref.size),)
    exact = policy.mode == "exact"
    if policy.mode == "page" or (admit and not exact):
        return full
    if granularity is None:
        capability = getattr(store, "sparse_read_granularity", None)
        granularity = capability(ref) if callable(capability) else 0
    if type(granularity) is not int or granularity < 0:
        raise ValueError("invalid verified block granularity")
    if not granularity or (granularity >= ref.size and granularity != 1):
        if exact and not getattr(store, "is_sampled", lambda _: False)(ref):
            raise NotImplementedError("exact reads need range support and a compatible object")
        return full
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/sparse_reads.py · L83–103](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/sparse_reads.py#L83-L103)

```python
    segments = []
    packed = getattr(store, "packed_intervals", False) is True
    marginal = policy.sge_cost_bytes if packed else policy.range_cost_bytes
    gap = 0 if exact else policy.merge_gap_bytes
    if policy.mode == "auto":
        gap = max(gap, marginal)
    for start, length in sorted(ranges):
        _bounded(start, length, ref.size)
        if granularity == 1:
            lo, hi = start, start + length
        else:
            lo = start // granularity * granularity
            hi = min(ref.size, ((start + length - 1) // granularity + 1) * granularity)
        if segments and lo <= segments[-1][1] + gap:
            segments[-1][1] = max(segments[-1][1], hi)
        else:
            segments.append([lo, hi])
    if not segments:
        raise ValueError("empty page read")
    if exact:
        return tuple((lo, hi - lo) for lo, hi in segments)
```

| D 的源块 | `pairs` | `ranges=(x,n)`，按对象偏移递增 | 返回字节 |
|---|---|---|---:|
| 公共 17 | `(43,64) (46,65) (54,66) (55,67)` | `(25112,584) (26864,584) (31536,1168)` | 2,336 |
| 公共 11 | `(5,68)` | `(2920,584)` | 584 |
| 私有 9 | `(0,69) (21,70)` | `(0,584) (12264,584)` | 1,168 |

`_fetch` 对这三项调用 `acquire_scoped_sparse_reads`。每项为 `(scope,ref,ranges)`，返回的租约与请求同序。第 1 步模拟端点收到一批、六段、4,088 B。第 2 步三行缺失共 1,752 B。第 3 步全命中，无读调用。三步均未重查 manifest。一次 SDK 合批可能在下层拆为多次 RPC 或多条 WR。

**onload_tests · 93a38cbe3195** · [hisparse_onload/sparse_reads.py · L241–251](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/sparse_reads.py#L241-L251)

```python
def _fetch(store, requests, partial, scopes):
    if partial:
        if scopes is None:
            return store.acquire_sparse_reads(requests)
        return store.acquire_scoped_sparse_reads((scope, ref, ranges)
                                                 for scope, (ref, ranges) in zip(scopes, requests, strict=True))
    if scopes is not None:
        return store.acquire_scoped_reads((scope, r[0]) for scope, r in zip(scopes, requests, strict=True)), {}
    if len(requests) == 1:
        return [store.acquire_read(requests[0][0])], {}
    return store.acquire_reads([ref for ref, _ in requests]), {}
```

### 紧凑视图如何寻址和释放

`lease.ranges` 使用对象内坐标。`lease.view` 将这些区间连续存放。`RangeMap` 记录每段的起点、右开终点和偏移修正量。块 17 的第二段为 `[26864,27448)`，之前只有 584 B，因此 `bias=584−26864=−26280`。`offset(26864,584)` 返回 584。实际复制 `lease.view[584:1168]` 到 `dst[37960:38544]`。

**onload_tests · 93a38cbe3195** · [hisparse_onload/sparse_reads.py · L199–227](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/sparse_reads.py#L199-L227)

```python
class RangeMap:
    """Map original offsets to a compact concatenation of verified ranges."""

    __slots__ = ("starts", "ends", "biases", "logical_size", "packed_size")

    def __init__(self, ranges, packed_size, logical_size):
        self.starts, self.ends, self.biases = [], [], []
        self.logical_size, self.packed_size = logical_size, packed_size
        compact = 0
        for start, length in ranges:
            _bounded(start, length, logical_size)
            if self.ends and start < self.ends[-1]:
                raise ValueError("overlapping or unordered source ranges")
            if self.ends and start == self.ends[-1]:
                self.ends[-1] += length
            else:
                self.starts.append(start)
                self.ends.append(start + length)
                self.biases.append(compact - start)
            compact += length
        if not compact or compact != packed_size:
            raise ValueError("compact lease size mismatch")

    def offset(self, source_offset, size):
        _bounded(source_offset, size, self.logical_size)
        i = bisect_right(self.starts, source_offset) - 1
        if i < 0 or source_offset + size > self.ends[i]:
            raise ValueError("requested bytes missing from compact lease")
        return source_offset + self.biases[i]
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/sparse_reads.py · L368–392](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/sparse_reads.py#L368-L392)

```python
            if actual == full:
                if length != ref.size:
                    raise ValueError("short whole-page read")
                if requested != full and reuse is None:
                    if exact:
                        raise ValueError("unexpected whole-page fallback on exact read")
                    counts["read_sparse_fallback_pages"] += 1
            else:
                prior = validated.get(ref) if exact else None
                if prior is not None and actual is prior[0] and length == prior[1].packed_size:
                    mapping = prior[1]
                else:
                    if (actual != requested and reuse is None) or ref in admissions:
                        raise ValueError("unexpected sparse coverage")
                    if reuse is not None and lease.page is not None:
                        mapping = lease.page.mapping
                        if (actual is not lease.page.ranges or length != mapping.packed_size
                                or ref.size != mapping.logical_size):
                            raise ValueError("stale range mapping")
                    else:
                        mapping = RangeMap(actual, length, ref.size)
                    if exact:
                        validated[ref] = (actual, mapping)
                src = CompactSource(src, mapping)
                src._bind(target, pairs, bound, spans)
```

`CompactSource._bind` 只改源坐标。再调用 `compile_spans` 时，目标布局、行对对象和目标长度满足原条件才能复用校验后的计划。

**onload_tests · 93a38cbe3195** · [hisparse_onload/layout.py · L135–145](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/layout.py#L135-L145)

```python
@dataclass(frozen=True, slots=True)
class CompactSource:
    layout: RowLayout
    mapping: object
    _prepared: tuple = field(default=(), init=False, compare=False, repr=False)

    def _bind(self, dst, pairs, dst_size, spans):
        # A single submission owns this snapshot, including the validated destination offsets.
        for span in spans:
            span[0] = self.mapping.offset(int(span[0]), int(span[2]))
        object.__setattr__(self, "_prepared", (dst, pairs, dst_size, spans))
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/layout.py · L152–167](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/layout.py#L152-L167)

```python
def compile_spans(src, dst, pairs, src_size, dst_size):
    if type(src) is CompactSource:
        mapping = src.mapping
        if src_size != mapping.packed_size:
            raise ValueError("compact source changed after read")
        if src._prepared:
            target, rows, limit, spans = src._prepared
            if dst is target and pairs is rows and dst_size == limit:
                return spans
        spans = compile_spans(src.layout, dst, pairs, mapping.logical_size, dst_size)
        for span in spans:
            offset = mapping.offset(int(span[0]), int(span[2]))
            if type(offset) is not int or offset < 0 or offset + int(span[2]) > src_size:
                raise ValueError("invalid compact span")
            span[0] = offset
        return spans
```

`_copy_group` 可选已注册映射和批量打包。下列普通分支由 `_copy_read` 调用 `gather_rows`。`_submit` 在 CPU 同步复制，CUDA 分支返回携带事件和缓冲引用的 `Completion`。事件完成前保留源租约。完成状态未知时隔离资源并上报 `DrainError`，框架不能将该层交给 attention。

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L931–956](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L931-L956)

```python
    def _copy_leases(self, leases, items, stream, started, acquired, admissions):
        if self.profile:
            with self._lock:
                self._counts["read_staged_acquire_batches"] += 1
                self._counts["read_staged_acquire_pages"] += len(items)
        if (len(leases) != len(items)
                or (not self.ds_map_bytes and not self.submit_pages and not (self.pack_reads and self.scoped_reads))):
            return self._copy_group(leases, items, stream, started, acquired, admissions)
        begin = 0
        try:
            while begin < len(items):
                end = begin + 1
                limit = min(len(items), begin + (self.submit_pages or len(items)))
                while end < limit and items[end][1] is items[begin][1]:
                    end += 1
                group, targets = leases[begin:end], items[begin:end]
                begin = end
                self._copy_group(group, targets, stream, started, acquired, admissions)
                if self.profile:
                    started = acquired = perf_counter_ns()
        except BaseException:
            with ExitStack() as cleanup:
                for lease in leases[begin:]:
                    cleanup.callback(self._release_read, lease)
            raise

```

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L994–1019](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L994-L1019)

```python
            if self.pack_reads and self.rh2d_mode == "staged" and not self.mapped:
                from .packed_reads import gather_packed

                try:
                    packed = gather_packed(self, leases, items, stream, admissions)
                except DrainError:
                    _quarantined.append(leases)
                    remaining = ()
                    raise
                if packed is not None:
                    with ExitStack() as releases:
                        for lease in remaining:
                            releases.callback(self._release_read, lease)
                    if self.profile:
                        copied, submitted, times = packed
                        times.update(acquire_ns=acquired - started, gather_submit_ns=submitted - acquired,
                                     gather_drain_release_ns=perf_counter_ns() - submitted
                                     - times.get("host_cache_admission_ns", 0))
                        self._record("read", started, sum(item[0].size for item in items),
                                     copied, "staging", times, pages=len(items))
                    return
                if self.profile:
                    with self._lock:
                        self._counts["read_pack_fallback_batches"] += 1
            for item in items:
                self._copy_read(next(remaining), item, stream, started, acquired, item[0] in admissions)
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L481–504](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L481-L504)

```python
    def _copy_read(self, lease, item, stream, started, acquired, admit=False):
        ref, dst, src_layout, dst_layout, pairs = item
        admission_ns = 0
        try:
            done = gather_rows(
                lease.view, dst, src_layout, dst_layout, pairs, stream=stream, mapped=self.mapped
            )
            submitted = perf_counter_ns() if self.profile else 0
            if admit:
                try:
                    self.host_cache.admit(self.store, ref, lease.view)
                    if self.profile:
                        admission_ns = perf_counter_ns() - submitted
                finally:
                    done.wait()
            else:
                done.wait()
        except DrainError:
            _quarantined.append(lease)
            raise
        except BaseException:
            self._release_read(lease)
            raise
        self._release_read(lease)
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/ops.py · L517–522](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/ops.py#L517-L522)

```python
def gather_rows(
    src_buffer, dst_tensor, src_layout, dst_layout, pairs, *, stream=None, mapped=False
):
    return _submit(
        src_buffer, dst_tensor, src_layout, dst_layout, pairs, stream, mapped, False
    )
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/ops.py · L345–366](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/ops.py#L345-L366)

```python
def _submit(
    source, destination, src_layout, dst_layout, pairs, stream, mapped, writing
):
    src, dst = _bytes(source, False), _bytes(destination, True)
    device_src, device_dst = _tensor(src), _tensor(dst)
    if (writing and device_dst) or (not writing and device_src):
        raise ValueError("expected a host buffer on the store side")
    spans = compile_spans(src_layout, dst_layout, pairs, len(src), len(dst))
    if not len(spans):
        return Completion()
    copied_bytes = (
        len(spans)
        // len(src_layout.segments)
        * sum(s.length for s in src_layout.segments)
    )
    if not device_src and not device_dst:
        if np.shares_memory(src, dst):
            raise ValueError("overlapping buffers")
        _host_copy(src, dst, spans)
        done = Completion(path="host")
        done.copied_bytes = copied_bytes
        return done
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/ops.py · L262–280](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/ops.py#L262-L280)

```python
    def wait(self):
        if self._lock is not None:
            with self._lock:
                self._wait()

    def _wait(self):
        if self._error:
            raise self._error
        if self._event is None:
            return
        try:
            self._event.synchronize()
        except BaseException as exc:
            _quarantined.append(self._buffers)
            self._error = DrainError("device stream did not confirm completion")
            raise self._error from exc
        try:
            if self._finalize:
                self._finalize()
```

### 写回新行和切换可见版本

| 调用 | 输入与处理 | 此时能够读取的版本 |
|---|---|---|
| `PageTransfer.write` | `p=214` 写块 9 第 22 行，页内偏移 12,848 B。普通写时 `base_store` 提供旧版，`self.store` 接收新版。无写基页缓存时另读 37,376 B，保留原有行 | 旧页仍有效。这次整页读计入 `write_read_bytes`，不计入 4,088 B 缺行读 |
| `begin_write → write_blocks` | 按 `op_id,size` 预留本机窗口，复制基页，再按 `pairs` 覆盖新行。可由执行器接手等待和提交 | 窗口属于写租约，尚无新对象引用 |
| `_finish_write → commit_confirmed` | `done.wait()` 后提交。响应不明时以 `op_id` 复查并验证大小和摘要 | 确认后框架才安装新 `ObjectRef`，`valid` 由 `(1<<22)-1` 变为 `(1<<23)-1`。只有单独发布完整前缀清单才允许跨请求发现 |

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L1140–1168](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L1140-L1168)

```python
    def write(
        self,
        op_id,
        src_tensor,
        src_layout,
        dst_layout,
        pairs,
        size,
        *,
        stream=None,
        base_ref=None,
        base_store=None,
        executor=None,
        tail_valid=None,
        tail_exclusive=False,
        defer_seal=False,
    ):
        """Submit on the caller's stream. An executor owns wait and commit until its future resolves."""
        started = perf_counter_ns() if self.profile else 0
        original = None
        base_read_ns = 0
        if base_store is not None and base_ref is None:
            raise ValueError("base_store requires base_ref")
        reader = self.store if base_store is None else base_store
        if self.tail_pool and tail_valid is not None:
            tail = append_tail(self, src_tensor, src_layout, dst_layout, pairs, size, tail_valid, tail_exclusive,
                               base_ref, reader, stream, executor, started, defer_seal)
            if tail is not None:
                return tail
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L1189–1212](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L1189-L1212)

```python
                if self.lease_cache is not None:
                    self.lease_cache.make_space(size)
                with reader.acquire_read(base_ref) as base:
                    original = bytes(base.view)
                if self.profile:
                    base_read_ns = perf_counter_ns() - started - lookup_ns
        if self.lease_cache is not None:
            self.lease_cache.make_space(size)
        write = self.store.begin_write(op_id, size)
        try:
            if original is not None:
                write.view[:] = original
                del original
            bound = perf_counter_ns() if self.profile else 0
            done = write_blocks(
                src_tensor,
                write.view,
                src_layout,
                dst_layout,
                pairs,
                stream=stream,
                mapped=self.mapped,
            )
            submitted = perf_counter_ns() if self.profile else 0
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/ops.py · L590–595](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/ops.py#L590-L595)

```python
def write_blocks(
    src_tensor, dst_buffer, src_layout, dst_layout, pairs, *, stream=None, mapped=False
):
    return _submit(
        src_tensor, dst_buffer, src_layout, dst_layout, pairs, stream, mapped, True
    )
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/bridge.py · L1219–1243](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L1219-L1243)

```python
        args = (op_id, write, done, size, base_ref, started, base_read_ns, bound, submitted, mask, lookup_ns)
        if executor is None:
            return self._finish_write(*args)
        try:
            return executor.submit(self._finish_write, *args)
        except BaseException as exc:
            _quarantined.append((write, done))
            raise DrainError("write worker did not confirm ownership") from exc

    def _finish_write(self, op_id, write, done, size, base_ref, started, base_read_ns, bound, submitted,
                      mask=None, lookup_ns=0):
        try:
            done.wait()
            drained = perf_counter_ns() if self.profile else 0
            committing = drained
            if mask is not None:
                snapshot = self.write_base.freeze(write, mask)
                committing = perf_counter_ns() if self.profile else 0
            ref = commit_confirmed(self.store, write, op_id, size)
        except DrainError:
            _quarantined.append(write)
            raise
        except BaseException:
            self.store.abort(write)
            raise
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/async_seal.py · L12–26](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/async_seal.py#L12-L26)

```python
def commit_confirmed(store, lease, op_id, size):
    # A lost response can arrive after the SDK has already released its view.
    with memoryview(lease.view) as payload:
        try:
            return store.commit(lease)
        except (OSError, RuntimeError) as error:
            try:
                ref = store.query_commit(op_id)
            except (OSError, RuntimeError):
                raise error from None
            if (getattr(ref, "op_id", None) != op_id or ref.size != size
                    or ref.digest != sha256(payload).hexdigest()):
                raise
            store.abort(lease)
            return ref
```

若启用 `PrivateTail`，`append_tail` 可先返回本机私有页。异步封页仅接收符合条件的完整尾页。`DeferredSeals` 按队列深度和窗口预算限流，超出四分之一窗口的单页同步提交。异步分支保留 `(future,tail,install)`，由调用线程确认结果后安装，避免在提交完成前覆盖可读版本。D 的这组记录走普通写回。

**onload_tests · 93a38cbe3195** · [hisparse_onload/async_seal.py · L108–126](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/async_seal.py#L108-L126)

```python
    def _submit(self, tail, op_id, install):
        if not self.accepts(tail) or not tail.complete:
            raise ValueError("asynchronous seal requires an eligible complete private tail")
        tx = tail.transfer
        store = tx.store
        self.poll()
        start = perf_counter_ns() if tx.profile else 0
        while self.jobs and (len(self.jobs) >= self.depth or self.held + tail.size > store.window_bytes // 4
                             or store.window_bytes - store.window_used < tail.size):
            self._complete(self.jobs.popleft())
            if self.failure:
                self.poll()
        borrow = self.borrow and callable(getattr(store, "begin_sealed_write", None))
        if borrow:
            tail.data = memoryview(tail.data).toreadonly()
            lease = store.begin_sealed_write(op_id, tail.data)
        else:
            lease = store.begin_write(op_id, tail.size)
        inline = tail.size > store.window_bytes // 4
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/async_seal.py · L127–142](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/async_seal.py#L127-L142)

```python
        try:
            if not borrow:
                lease.view[:] = tail.data
            if not inline:
                if self.executor is None:
                    self.executor = ThreadPoolExecutor(min(self.workers, self.depth), thread_name_prefix="kv-seal")
                future = self.executor.submit(_commit, store, lease, op_id, tail.size)
        except BaseException:
            store.abort(lease)
            raise
        if inline:
            ref, cost = _commit(store, lease, op_id, tail.size)
            install(ref)
        else:
            self.jobs.append((future, tail, install))
            self.held += tail.size
```

**onload_tests · 93a38cbe3195** · [hisparse_onload/async_seal.py · L58–83](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/async_seal.py#L58-L83)

```python
    def _complete(self, job):
        future, tail, install = job
        tx = tail.transfer
        start = perf_counter_ns() if tx.profile else 0
        try:
            while True:
                try:
                    ref, cost = future.result()
                    break
                except BaseException as exc:
                    if future.done():
                        raise
                    self.failure = self.failure or type(exc).__name__
            if ref.size != tail.size:
                raise ValueError("decode seal size changed")
            install(ref)
            if tx.profile:
                with tx._lock:
                    tx._counts["seal_commit_ns"] += cost
                    tx._counts["seal_confirmed"] += 1
        except BaseException as exc:
            if self.failure is None:
                self.failure = type(exc).__name__
        finally:
            self.held -= tail.size
            if tx.profile:
```

## DataSystem 如何从前缀清单定位缺行并管理读租约

请求 D 的第三个完整前缀单位记为 `K2`。执行进程把它的 `source/L/0` 绑定到本机块 17。后续 `p=174` 对应 `g=1134`，查 `pages[17]` 得到 `ref`，页内行号为 46。**准入查清单，补行查对象，传输查授权**。这三次查找的键、存放位置和生命周期各不相同。

**数据单元**　DS 的基础索引是租户隔离的对象键。公共查询取一份 manifest 记录，记录的每个角色指向一个不可变对象。主 KV 的一个对象在这里装一层一个源块。索引对象的大小由索引张量决定。一个传输请求可以从一个对象读取多段，返回的每段不单独分配对象键。Master 管理普通对象的版本及位置，没有解析出第 174 行的模型含义。

### 两个客户端和一个读窗口

`HiSparseStore` 在推理进程内运行。构造参数 `client` 连接本机 A，`owner_client` 连接写入端 B。`_reader` 读取普通记录并持有逻辑引用。只有走原生 READ 的数据批才使用 `_native_reader`。`worker` 模式选 A，`client` 模式选 B。`owner_client` 是 SDK 实例，部署时无需单独启动 owner 进程。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1306–1329](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1306-L1329)

```python
    def __init__(self, client, window_bytes, *, owner_client=None, namespace="hisparse", durable=False, profile=False,
                 candidate_journal_dir=None, rh2d_mode="staged", device_read_provider=None, host_cache_provider=None,
                 expected_owner_id=None, sparse_chunk_bytes=None, sparse_index_max_bps=None, live_manifest_bytes=None,
                 packed_intervals=None, integrity_mode=None, integrity_sample_bps=None,
                 native_read_mode="off", native_read_trusted=False):
        mode, self.integrity_sample_bps, self.sparse_chunk_bytes, self.sparse_index_max_bps = self.validate_read_config(
            native_read_mode=native_read_mode, native_read_trusted=native_read_trusted, durable=durable,
            packed_intervals=packed_intervals, integrity_mode=integrity_mode, integrity_sample_bps=integrity_sample_bps,
            sparse_chunk_bytes=sparse_chunk_bytes, sparse_index_max_bps=sparse_index_max_bps)
        self.integrity_mode = mode
        self._writer = client if owner_client is None else owner_client
        self._native_read_mode = native_read_mode
        self._native_read_trusted = native_read_trusted and native_read_mode == "client"
        self._native_reader = None
        if native_read_mode == "off":
            self._reader = _interval_reader(client, packed_intervals, durable)
        else:
            if rh2d_mode != "staged" or host_cache_provider is not None or device_read_provider is not None:
                raise ValueError("Native READ requires staged reads without external providers")
            self._reader = client
            self._native_reader = client if native_read_mode == "worker" else self._writer
            supports = getattr(self._native_reader, "supports_native_reads", None)
            if not callable(supports) or supports() is not True:
                raise RuntimeError("Native READ requires matching DataSystem SDK and bindings")
```

`_window` 统计当前占用的字节额度。`_reads` 按计划合并在途读取。可选 `_live_manifests` 默认关闭，启用后只复用仍有持有者的清单。`_cached_read_epoch` 用于拒绝过期的本地快照。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1356–1366](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1356-L1366)

```python
        self._window = _Window(window_bytes)
        self._profile = _Profile() if profile else None
        self._scope_write_profile = None
        if live_manifest_bytes is None:
            live_manifest_bytes = int(os.getenv("HISPARSE_LIVE_MANIFEST_BYTES", "0"))
        if type(live_manifest_bytes) is not int or not 0 <= live_manifest_bytes <= (1 << 63) - 1:
            raise ValueError("live_manifest_bytes must be an integer in [0, 2**63 - 1]")
        self._live_manifests = _LiveManifests(live_manifest_bytes, self._profile) if live_manifest_bytes else None
        self._reads = _ReadPool(self._window, self._profile)
        self._device_gather_fault = threading.Event()
        self._cached_read_epoch = 0
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L327–347](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L327-L347)

```python
class _Window:
    def __init__(self, size):
        if type(size) is not int or size <= 0:
            raise ValueError("window_bytes must be a positive integer")
        self.limit = size
        self.used = 0
        self.peak = 0
        self.lock = threading.Lock()

    def reserve(self, size):
        if type(size) is not int or size <= 0:
            raise ValueError("empty or invalid KV object")
        with self.lock:
            if size > self.limit - self.used:
                raise ReadWindowFull("HiSparse window exhausted")
            self.used += size
            self.peak = max(self.peak, self.used)

    def release(self, size):
        with self.lock:
            self.used -= size
```

`limit / used / peak` 按字节计数。`reserve` 在锁内尝试记账，没有可用空间时先报 `ReadWindowFull`。它与底层物理内存是否连续、何时注册是两个问题。

### DS 中实际存储的键和值

令 `H(s)` 为 UTF-8 字符串的 SHA-256 十六进制。下表以 `S` 表示当前 Store 的 `_scope`，内存模式用 `.m`，持久化用 `.p`。原生 READ 只接受内存模式。Worker 鉴权后另加租户前缀。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1374–1374](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1374-L1374)

```python
        self._scope = "hs1." + _identifier(namespace) + (".p" if durable else ".m")
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1436–1437](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1436-L1437)

```python
    def _key(self, kind, identifier):
        return self._scope + "." + kind + "." + _identifier(identifier)
```

| 对象键 | 存储的值 | 生产者和消费者 |
|---|---|---|
| `S.manifest.H(K2)` | JSON，含 `type=manifest`、`page=K2`、`shards[role]` | 框架提供完整角色集合。后续准入由 `_manifest_refs` 将各角色还原为 `ObjectRef` |
| `S.data3.H(op_id).size.digest` | `size` 字节原始页数据 | standard 或 sample 写入。区间读用 `ref.key` 和字节范围访问 |
| `S.data2.H(op_id).size.binding` | 原始页数据。分块摘要表随引用序列化 | strict 的分块对象。`binding` 覆盖页长、整页摘要、分块大小及按序摘要表 |
| `S.intent.H(op_id)` 与 `S.receipt.H(op_id)` | 普通写为 `{type:"object",ref:…}`，清单发布为相应清单记录 | 操作意图用于重试与清理，回执用于 `query_commit`。私有数据确认模式省去单独的 receipt |
| `S.candidate.H(H(K2)+"/"+attempt_id)` | `{page:page_key}` | `PrefixCandidate` 隔离并发生产者，按尝试记录检查待发布分片 |

`ObjectRef` 是冻结的值对象。`size` 限制读取范围，`digest` 标识整页内容，`op_id` 区分写操作，`durable` 必须匹配作用域。它不含请求 ID、本机块号、Worker 地址或远端内存指针。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L66–81](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L66-L81)

```python
def _chunk_identity(size, digest, chunk_bytes, table):
    binding = hashlib.sha256(f"hs2:{size}:{digest}:{chunk_bytes}:".encode())
    binding.update(table)
    return binding.hexdigest()


@dataclass(frozen=True)
class ObjectRef:
    key: str
    size: int
    digest: str
    durable: bool
    op_id: str
    chunk_bytes: int = 0
    chunk_digests: bytes = field(default=b"", repr=False, hash=False)
    _binding: str = field(init=False, default="", repr=False, compare=False)
```

`key` 是 SDK 访问载荷的对象名。`chunk_bytes` 是校验单位，`chunk_digests` 拼接各块摘要，`_binding` 是派生的绑定值，防止把一份摘要表套到另一份对象描述上。它们不包含地址。实际能否读部分范围还要看对象格式与本次策略。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L82–96](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L82-L96)

```python

    def __post_init__(self):
        chunk = self.chunk_bytes
        if type(chunk) is not int or type(self.chunk_digests) is not bytes:
            raise ValueError("invalid chunk descriptor")
        if not chunk and not self.chunk_digests:
            return
        if (type(self.size) is not int or not 0 < chunk < self.size <= _MAX_CHUNK_BYTES
                or not isinstance(self.digest, str) or not _DIGEST.fullmatch(self.digest)):
            raise ValueError("invalid chunk shape")
        count = (self.size + chunk - 1) // chunk
        if count > _MAX_CHUNKS or len(self.chunk_digests) != count * _DIGEST_BYTES:
            raise ValueError("incorrect chunk checksum count")
        object.__setattr__(self, "_binding", _chunk_identity(self.size, self.digest, chunk, self.chunk_digests))

```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L97–111](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L97-L111)

```python
    def to_dict(self):
        record = dict(key=self.key, size=self.size, digest=self.digest, durable=self.durable, op_id=self.op_id)
        if self.chunk_bytes:
            record.update(chunk_bytes=self.chunk_bytes, chunk_digests=base64.b64encode(self.chunk_digests).decode())
        return record

    @classmethod
    def from_dict(cls, record):
        if "chunk_digests" in record or "chunk_bytes" in record:
            table = record.get("chunk_digests")
            if (not isinstance(table, str) or not table or not record.get("chunk_bytes")
                    or len(table) > 4 * ((_MAX_CHUNKS * _DIGEST_BYTES + 2) // 3)):
                raise ValueError("invalid chunk checksums")
            record = dict(record, chunk_digests=base64.b64decode(table, validate=True))
        return cls(**record)
```

`_payload_ref` 从写入视图生成引用。旧格式 `.data.` 缺少分块信息，原生模式在 `_check_ref` 拒绝。私有和公共对象均须按各自命名空间重算键。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1467–1495](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1467-L1495)

```python
    def _payload_ref(self, op_id, data):
        size = data.nbytes
        chunk = self._chunk_size(size) if self.integrity_mode == "strict" else 0
        digest = _digest(data)
        if self.integrity_mode != "strict":
            key = f"{self._key('data3', op_id)}.{size}.{digest}"
            return ObjectRef(key, size, digest, False, op_id)
        if not chunk:
            return ObjectRef(self._data_key(op_id, digest, size), size, digest, self.durable, op_id)
        table = b"".join(hashlib.sha256(data[i:i + chunk]).digest() for i in range(0, size, chunk))
        binding = _chunk_identity(size, digest, chunk, table)
        key = f"{self._key('data2', op_id)}.{size}.{binding}"
        return ObjectRef(key, size, digest, self.durable, op_id, chunk, table)

    def _check_ref(self, ref):
        if (type(ref) is not ObjectRef or not isinstance(ref.key, str) or type(ref.size) is not int or ref.size <= 0
                or type(ref.durable) is not bool or not isinstance(ref.digest, str)
                or not _DIGEST.fullmatch(ref.digest)):
            raise ValueError("invalid HiSparse object reference")
        if ref.chunk_bytes:
            key = f"{self._key('data2', ref.op_id)}.{ref.size}.{ref._binding}"
        elif not self.durable and ".m.data3." in ref.key:
            key = f"{self._key('data3', ref.op_id)}.{ref.size}.{ref.digest}"
        else:
            if self._native_reader is not None:
                raise ValueError("Native READ cannot import .m.data. keys. Republish this prefix as data2 or data3")
            key = self._data_key(ref.op_id, ref.digest, ref.size)
        if ref.durable != self.durable or key != ref.key:
            raise ValueError("object reference outside store scope or confirmation policy")
```

### 写入确认与公共前缀可见性

| API 和输入 | 内部处理 | 输出、可见范围 |
|---|---|---|
| `begin_write(op_id,size)` | 窗口预留，创建 `WriteLease`。框架将设备行写入 `view` 并等待完成 | 得到本进程可写字节，此时尚无 DS 对象 |
| `commit(write)` | 锁内确认所属 Store 和状态，执行 `_commit_bytes`。standard、sample 进入 `_commit_group`，写载荷后读回确认 | 返回 `ObjectRef`，重复提交同一已完成租约返回原结果。框架随后更新本地页表 |
| `query_commit(op_id) / abort(write)` | 查已确认记录，或在设备排空后归还仍开放的窗口 | `None` 表示暂未见确认。abort 不撤销已抵达 DS 的操作 |
| `PrefixCandidate.publish(shards,required_roles=…)` | 验证角色、回执和对象存在性，对清单键执行 NX 并复读 | 返回实际获选的角色表。可见性单位是这一份清单，私有追加不会改写它 |

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L813–829](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L813-L829)

```python
class WriteLease:
    def __init__(self, store, op_id, size, *, sealed=None):
        self.store = store
        self.op_id = op_id
        self.size = size
        self.view = memoryview(bytearray(size)) if sealed is None else sealed.cast("B")
        self._lock = threading.Lock()
        self._state = "open"
        self._receipt = None
        self._on_release = None

    def _finish(self, state):
        self.view.release()
        self.store._window.release(self.size)
        self._state = state
        if self._on_release:
            self._on_release()
```

`WriteLease.store` 约束提交者，`op_id` 用于重试查证，`size` 与 `view` 界定本次可写空间。`_lock` 保护 `_state` 和 `_receipt`。结束时归还额度并执行可选 `_on_release`。普通窗口的 `bytearray` 不能直接推定为注册过 URMA 或 CUDA 的内存。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1578–1587](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1578-L1587)

```python
    def begin_write(self, op_id, size):
        _identifier(op_id)
        if self._native_reader is not None and self.integrity_mode == "strict" and type(size) is int:
            self._chunk_size(size)
        self._window.reserve(size)
        try:
            return WriteLease(self, op_id, size)
        except BaseException:
            self._window.release(size)
            raise
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1626–1647](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1626-L1647)

```python
    def _commit_bytes(self, op_id, data):
        if self._profile or self.integrity_mode != "strict":
            return self._commit_group({op_id: data}, None, batch=False)[0]
        ref = self._payload_ref(op_id, data)
        record = _encode({"type": "object", "ref": ref.to_dict()})
        self._checked_bytes(self._key("intent", op_id), record)
        self._writer.set_immutable(ref.key, data, durable=self.durable)
        if not self._data_receipt:
            self._checked_bytes(self._key("receipt", op_id), record)
        return ref

    def commit(self, write):
        if write.store is not self:
            raise ValueError("write lease belongs to another session")
        with write._lock:
            if write._state == "committed":
                return write._receipt
            if write._state != "open":
                raise ValueError("write lease has been aborted")
            write._receipt = self._commit_bytes(write.op_id, write.view)
            write._finish("committed")
            return write._receipt
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1772–1780](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1772-L1780)

```python
        try:
            self._write_group(intents, executor, "intent", samples)
            sending = perf_counter_ns() if profile else 0
            self._write_group([(ref.key, pending[ref.op_id]) for ref in refs], executor, "data", samples)
            if self.integrity_mode != "strict":
                self._verify_memory_commit(refs)
            received = perf_counter_ns() if profile else 0
            if not self._data_receipt:
                self._write_group(receipts, executor, "receipt", samples)
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1649–1656](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1649-L1656)

```python
    def abort(self, write):
        """Drain device work first. An uncertain remote commit is still queryable."""
        if write.store is not self:
            raise ValueError("write lease belongs to another session")
        with write._lock:
            if write._state == "open":
                write._finish("aborted")
            return write._receipt
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1839–1857](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1839-L1857)

```python
    def query_commit(self, op_id):
        """Return a confirmed ref/manifest; None means no confirmation is visible."""
        record, = self._read_records([self._key("receipt", op_id)])
        if record is None:
            return None
        if record["type"] == "object":
            ref = ObjectRef.from_dict(record["ref"])
            self._check_ref(ref)
            return ref
        return self._manifest_refs(record)

    def _manifest_refs(self, record):
        if (record["type"] != "manifest" or not isinstance(record["shards"], dict)
                or not record["shards"] or any(not name for name in record["shards"])):
            raise ValueError("invalid page manifest")
        refs = {name: ObjectRef.from_dict(value) for name, value in record["shards"].items()}
        for ref in refs.values():
            self._check_ref(ref)
        return refs
```

候选分片的操作号含页键摘要、尝试 ID 和角色摘要。两个写者构建各自的对象集合，共同竞争同一个清单键。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1162–1166](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1162-L1166)

```python
        self.attempt_id = uuid.uuid4().hex if attempt_id is None else uuid.UUID(hex=attempt_id).hex
        self.publish_op_id = "prefix-manifest/" + page_key
        identifier = f"{_identifier(page_key)}/{self.attempt_id}"
        self._prefix = f"prefix-shard/{identifier}/"
        self._staging_key = store._key("candidate", identifier)
```

清单落库时，`dependencies` 写入分片对象键。候选路径用 `matches` 记录内容是否相同，调用方应使用返回的获选引用。直接调用 `publish_manifest` 时，内容冲突会抛出 `CommitConflict`。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1887–1910](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1887-L1910)

```python
        present = self._present(self._writer, [ref.key for ref in refs])
        if len(present) != len(refs) or not all(present):
            raise KeyError("manifest has a missing required shard")
        return {"type": "manifest", "page": page_key,
                "shards": {name: ref.to_dict() for name, ref in shards.items()}}

    def _select_manifest(self, record):
        target = self._key("manifest", record["page"])
        self._writer.set_immutable(target, _encode(record), durable=self.durable,
                                   dependencies={ref["key"] for ref in record["shards"].values()})
        existing = json.loads(self._writer.get([target])[0])
        if existing.get("page") != record["page"]:
            raise ValueError("misaddressed page manifest")
        return existing

    def publish_manifest(self, page_key, shards, *, op_id, required_roles=None):
        record = self._prepare_manifest(page_key, shards, required_roles)
        self._checked_record(self._key("intent", op_id), record)
        existing = self._select_manifest(record)
        current = self._manifest_refs(existing)
        if not _equal_content(current, shards):
            raise CommitConflict(f"page already published with different shards: {page_key}")
        self._checked_record(self._key("receipt", op_id), existing)
        return current
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1205–1214](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1205-L1214)

```python
    def publish(self, shards, *, required_roles):
        if self.roles is not None and self.roles != set(shards):
            raise ValueError("candidate shards do not match the declared role set")
        self._start()
        self._proposal = self.store._prepare_manifest(self.page_key, shards, required_roles, self._ops)
        self._confirm(self.store._select_manifest(self._proposal))
        if self._winner.keys() != shards.keys():
            raise ValueError("published manifest has incompatible shard roles")
        self.matches = _equal_content(self._winner, shards)
        return dict(self._winner)
```

### 从 K2 取得角色与逻辑引用

`resolve(page_keys)` 接收框架已计算的候选键，去重后按输入顺序返回角色表或 `None`。`_read_records` 每批探测至多 1,000 个不同键，再对存在的键执行 `get`。框架据此选择连续前缀。SDK 没有接收 D 的请求 ID 或原始 token 串来遍历页树。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1946–1968](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1946-L1968)

```python
    def _resolve_unique(self, page_keys, *, hits=None, sizes=None):
        profile = self._profile
        start = perf_counter_ns() if profile else 0
        result = dict.fromkeys(page_keys)
        fetch = result
        if hits:
            fetch = [page for page in result if page not in hits]
            for page, entry in hits.items():
                result[page] = entry.shards
                sizes[page] = entry.size
        keys = [self._key("manifest", name) for name in fetch]
        lengths = {} if sizes is not None else None
        samples = (Counter(resolve_manifest_fetch_calls=0, resolve_manifest_fetch_keys=0,
                           resolve_manifest_get_calls=0, resolve_manifest_get_keys=0) if profile else None)
        try:
            records = self._read_records(keys, sizes=lengths, samples=samples)
            for page, key, record in zip(fetch, keys, records):
                if record is not None:
                    if record.get("page") != page:
                        raise ValueError("misaddressed page manifest")
                    result[page] = self._manifest_refs(record)
                    if lengths is not None:
                        sizes[page] = lengths[key]
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1982–1991](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1982-L1991)

```python
    def resolve(self, page_keys):
        keys = self._page_keys(page_keys)
        unique = self._resolve_unique(keys)
        if len(unique) == len(keys):
            return list(unique.values())
        return [None if unique[key] is None else unique[key].copy() for key in keys]

    def resolve_snapshot(self, page_keys):
        """Resolve once for this admission, then call snapshot.retain(key) for each page in use."""
        return _ResolvedPages(self, self._page_keys(page_keys))
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1502–1528](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1502-L1528)

```python
    def _read_records(self, keys, *, sizes=None, samples=None):
        if not keys:
            return []
        unique = list(dict.fromkeys(keys))
        records = {}
        for start in range(0, len(unique), 1000):
            chunk = unique[start:start + 1000]
            present = self._present(self._reader, chunk)
            if len(present) != len(chunk):
                raise RuntimeError("incomplete directory response")
            hits = [key for key, ok in zip(chunk, present) if ok]
            if samples is not None:
                samples["resolve_manifest_fetch_calls"] += 1
                samples["resolve_manifest_fetch_keys"] += len(chunk)
                samples["resolve_manifest_get_calls"] += int(bool(hits))
                samples["resolve_manifest_get_keys"] += len(hits)
            if hits:
                values = self._reader.get(hits)
                if len(values) != len(hits):
                    raise RuntimeError("incomplete object response")
                for key, value in zip(hits, values):
                    if value is None:
                        raise RuntimeError("object disappeared during resolution")
                    records[key] = json.loads(value)
                    if sizes is not None:
                        sizes[key] = len(value)
        return [records.get(key) for key in keys]
```

执行端 `resolve_snapshot` 创建一次准入的只读映射。`snapshot.retain(K2)` 对去重的分片键增加逻辑引用，再复核分片和清单。引用保存在 `LogicalRef._shards[role]`，`_keys` 跟踪须归还的键。复核失败时释放已持有的部分，阻止安装残缺映射。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L983–1002](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L983-L1002)

```python
class _ResolvedPages(Mapping):
    """Read-only page metadata for one admission. Each retain acquires an independent logical reference."""

    def __init__(self, store, page_keys):
        self._store = store
        self._epoch = store._cached_read_epoch
        live = store._live_manifests
        if live is None:
            self._pages = MappingProxyType({
                key: None if refs is None else MappingProxyType(refs)
                for key, refs in store._resolve_unique(page_keys).items()
            })
        else:
            self._revision, hits = live.lookup(page_keys)
            self._sizes = {}
            pages = store._resolve_unique(page_keys, hits=hits, sizes=self._sizes)
            self._pages = MappingProxyType({
                key: refs if refs is None or key in hits else MappingProxyType(refs)
                for key, refs in pages.items()
            })
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1056–1074](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1056-L1074)

```python
    def retain(self, page_key):
        if self._epoch != self._store._cached_read_epoch:
            raise PrefixUnavailableError(page_key)
        store = self._store
        live = store._live_manifests
        if live is not None:
            revision = live.revision()
        if store._profile:
            store._profile.add(retain_snapshot_calls=1)
        shards = self._pages[page_key]
        if live is None or shards is None:
            return store._retain_shards(page_key, shards, check_manifest=True)
        if revision != self._revision and store.resolve([page_key])[0] != shards:
            raise PrefixUnavailableError(page_key)
        try:
            held = store._retain_shards(page_key, shards, check_manifest=True)
        except BaseException:
            live.invalidate([page_key])
            raise
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2017–2038](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2017-L2038)

```python
    def _retain_shards(self, page_key, shards, *, check_manifest):
        if shards is None:
            raise PrefixUnavailableError(page_key)
        keys = list(dict.fromkeys(ref.key for ref in shards.values()))
        held = self._hold_keys(page_key, shards, keys)
        try:
            check = keys + [self._key("manifest", page_key)] if check_manifest else keys
            self._validate_retained(page_key, check)
        except BaseException:
            held.release()
            raise
        return held

    def _hold_keys(self, page_key, shards, keys):
        failed = set(self._reader.increase_refs(keys))
        held = LogicalRef(self._reader, shards, [key for key in keys if key not in failed])
        if failed:
            held.release()
            if failed < set(keys):
                raise PrefixUnavailableError(page_key)
            raise RuntimeError("incomplete logical reference acquisition")
        return held
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2040–2055](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2040-L2055)

```python
    def _validate_retained(self, page_key, check):
        for start in range(0, len(check), _NATIVE_GET_LIMIT):
            group = check if len(check) <= _NATIVE_GET_LIMIT else check[start:start + _NATIVE_GET_LIMIT]
            if self._profile:
                started = perf_counter_ns()
                try:
                    exists = self._present(self._reader, group)
                finally:
                    self._profile.add(retain_validation_calls=1, retain_validation_keys=len(group),
                                      retain_validation_ns=perf_counter_ns() - started)
            else:
                exists = self._present(self._reader, group)
            if len(exists) != len(group):
                raise RuntimeError("incomplete directory response")
            if not all(exists):
                raise PrefixUnavailableError(page_key)
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L850–868](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L850-L868)

```python
@dataclass
class _LiveManifest:
    shards: Mapping
    size: int
    users: int = 1


class _LiveManifests:
    """One authenticated reader, one namespace. Never hold the lock across a client call."""

    def __init__(self, limit, profile):
        self._limit = limit
        self._profile = profile
        self._pid = os.getpid()
        self._lock = threading.Lock()
        self._entries = {}
        self._used = self._revision = 0
        if profile:
            profile.add(live_manifest_bytes=0, live_manifest_pages=0)
```

`_entries[page_key]` 只在同一认证会话和命名空间中复用活跃清单。`shards / size / users` 分别是角色映射、占用和正在使用的持有者数。`_limit / _used` 限制大小，`_pid` 防止跨 fork 复制客户端，`_revision` 表示本地集合的变动。快照 epoch 已失效时直接拒绝，版本变化时可能重新解析。这里没有维护其他节点全部对象的可写目录副本。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L943–960](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L943-L960)

```python
class LogicalRef(Mapping):
    """Request ownership of immutable shards, independent of physical read leases."""

    def __init__(self, client, shards, keys):
        self._client = client
        self._shards = shards
        self._keys = keys
        self._drop_manifest = None
        self._lock = threading.Lock()

    def __getitem__(self, role):
        return self._shards[role]

    def __iter__(self):
        return iter(self._shards)

    def __len__(self):
        return len(self._shards)
```

`_client` 执行减引用，`_drop_manifest` 可在最后释放时撤销本机清单持有，`_lock` 串行化清理。`LogicalRef[role]` 只是字典取值，不会在这里向 DS 获取地址。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L962–974](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L962-L974)

```python
    def release(self):
        with self._lock:
            if self._keys:
                if self._drop_manifest is not None:
                    self._drop_manifest()
                    self._drop_manifest = None
                try:
                    self._keys = self._client.decrease_refs(self._keys)
                except Exception as exc:
                    raise IncompleteRelease(self) from exc
                if self._keys:
                    raise IncompleteRelease(self)
                self._shards = {}
```

B089 用 `query_object_sizes` 的非零长度判断存在。主线在内存模式改用 `exist`，持久化模式仍查长度。两版解码都从本地已安装的引用开始，不需要为第 46 行重新解析清单。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1497–1500](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1497-L1500)

```python
    def _present(self, client, keys):
        if not keys:
            return []
        return [size > 0 for size in client.query_object_sizes(keys)]
```

**ds-mainline · 27b504399e37** · [python/yr/datasystem/hisparse.py · L1487–1490](https://github.com/bitianyuan123/yuanrong-datasystem/blob/27b504399e37dd788a9b580ed12797e9794f0af2/python/yr/datasystem/hisparse.py#L1487-L1490)

```python
    def _present(self, client, keys):
        if self.durable:
            return [size > 0 for size in client.query_object_sizes(keys)]
        return client.exist(keys)
```

### 私有写怎样与公共读共用会话

新建 `private_request()` 时，SDK 生成随机 secret 并构造子命名空间。子 Store 使用它作为 `namespace` 再计算自身 `S`。不同私有 Store 可复用父端的窗口和读池。vLLM 可以为独立写入的块新建私有作用域，不能把它的数量等同于请求数。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2599–2607](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2599-L2607)

```python
    def private_request(self, request_secret=None):
        restoring = request_secret is not None
        if not restoring:
            request_secret = ("dr1-" if self._private_data_receipts else "") + uuid.uuid4().hex
        data_receipt = isinstance(request_secret, str) and bool(_DATA_RECEIPT_SECRET.fullmatch(request_secret))
        if isinstance(request_secret, str) and re.match(r"dr[0-9]+-", request_secret) and not data_receipt:
            raise ValueError("unsupported private request secret version")
        scope = self._key("private-d1" if data_receipt else "private", request_secret)
        private = _PrivateStore(self, scope)
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2631–2644](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2631-L2644)

```python
        super().__init__(parent._reader, parent.window_bytes, owner_client=parent._writer,
                         namespace=scope, durable=parent.durable, rh2d_mode=parent.rh2d_mode,
                         device_read_provider=parent._device_read_provider,
                         host_cache_provider=parent._host_cache_provider, expected_owner_id=parent._expected_owner_id,
                         sparse_chunk_bytes=parent.sparse_chunk_bytes,
                         sparse_index_max_bps=parent.sparse_index_max_bps, live_manifest_bytes=0,
                         native_read_mode=parent.native_read_mode, native_read_trusted=parent._native_read_trusted,
                         packed_intervals=parent.packed_intervals, integrity_mode=parent.integrity_mode,
                         integrity_sample_bps=parent.integrity_sample_bps)
        self._window = parent._window
        self._reads = parent._reads
        self._device_gather_fault = parent._device_gather_fault
        self._profile = parent._profile
        self._data_receipt = data_receipt
```

| 私有 Store 本地表 | 写入和读取 | 回收 |
|---|---|---|
| `_ops: set[op_id]` | 写入登记，关闭时枚举已知操作 | 按 intent 找到目标，先删数据和适用的回执，最后删 intent |
| `_active: dict[op_id,int]` | `_enter_op / _leave_op` 在锁内跟踪在用次数 | `discard` 拒绝删除在用对象，`close` 拒绝关闭仍有活动访问的作用域 |
| `_cached_versions: WeakValueDictionary` | `cached_read_version(ref)` 返回 epoch 和操作令牌 | 删除时移除令牌，阻止旧缓存命中新版本 |

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2694–2709](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2694-L2709)

```python
    def _enter_op(self, op_id, *, writing):
        if writing:
            _identifier(op_id)
        with self._lock:
            if self._closed:
                raise ValueError("private request closed")
            self._require_mutable()
            if writing:
                self._ops.add(op_id)
            self._active[op_id] = self._active.get(op_id, 0) + 1

    def _leave_op(self, op_id):
        with self._lock:
            self._active[op_id] -= 1
            if not self._active[op_id]:
                del self._active[op_id]
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2816–2820](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2816-L2820)

```python
    def publish_manifest(self, page_key, shards, *, op_id, required_roles=None):
        raise ValueError("request-private shards cannot be published")

    def prefix_candidate(self, page_key, *, roles=None, attempt_id=None):
        raise ValueError("request-private shards cannot be published")
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2868–2881](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2868-L2881)

```python
    def _discard(self, op_id, expected=None):
        if op_id in self._active:
            raise BufferError("private object still has active accesses")
        if self._cached_versions is not None:
            self._cached_versions.pop(op_id, None)
        intent = self._key("intent", op_id)
        record, = self._owner_records(intent)
        if record is not None:
            ref = self._private_intent_ref(op_id, record)
            if expected is not None and ref != expected:
                raise CommitConflict("ref does not match the private operation")
            self._delete_existing(self._payload_keys(op_id, ref.key))
            self._delete_known([intent])
        self._ops.discard(op_id)
```

### 块 17 的四行怎样变为一个读取计划

线性页有 64 行，每行 584 B，`ref.size=37376`。令本次没有可复用的本机数据，使用 standard、data3、exact。`acquire_sparse_reads` 接收 `(ref,ranges)`，跨作用域版本多传一个 `scope`。同一读池可合并相等的计划。目标行号只用于本地回填。

| 页内行 | 原对象区间 `(offset,length)` | 紧凑 `view` 中的起点 | 目标行 |
|---|---|---|---|
| 43 | `(25112,584)` | 0 | 64 |
| 46 | `(26864,584)` | 584 | 65 |
| 54、55 | `(31536,1168)` | 1168、1752 | 66、67 |

`_SparsePlan.size=2336`。`_read_plan` 选择部分区间或整页。strict 将范围向外对齐到校验块，sample 被选中时读整页。整页计划直接使用 `ObjectRef`。

| 客户端 API | 输入与返回 | 执行点 |
|---|---|---|
| `acquire_read(ref)` | 单个对象 → 一个 `ReadLease` | 读完整对象，或复用同一项正在进行的读取 |
| `acquire_reads(refs)` | 引用序列 → 按原序的独立租约 | 批量整对象读，调用失败归还本批借用 |
| `acquire_sparse_reads(items)` | `(ref,ranges)` 序列 → `(leases,stats)` | 按策略生成整对象或区间计划。`ranges` 中保存原始对象偏移和字节数 |
| `prefetch(ref,executor=…)` | 单对象 → 可等待的异步结果 | 先预留，用提供的执行器取数。消费端仍须归还租约。D 的缺行循环未把它作为前置操作 |

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2442–2445](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2442-L2445)

```python
    def acquire_read(self, ref):
        self._check_ref(ref)
        entries, fresh = self._reserve_reads((ref,))
        return self._reads.acquire_one(ref, entries[0][1], bool(fresh), self._load_read, self._end_read)
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2152–2161](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2152-L2161)

```python
    def acquire_reads(self, refs):
        """Return independent leases in input order. Failure releases the whole caller batch."""
        return self._acquire_reads(refs, self._load_read_batch)

    def acquire_reads_with_stats(self, refs):
        """Attribute fresh SDK reads to this call, excluding joined reads and concurrent callers."""
        stats = dict(native_calls=0, native_keys=0, materialized_bytes=0, native_ns=0, checksum_ns=0,
                     verified_bytes=0, exact_bytes=0)
        leases = self._acquire_reads(refs, partial(self._load_read_batch, stats=stats))
        return leases, stats
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2534–2536](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2534-L2536)

```python
    def prefetch(self, ref, *, executor):
        """Reserve now and fetch on the supplied executor. The ticket yields a ReadLease."""
        return self._subscribe(ref, executor)
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2401–2419](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2401-L2419)

```python
    def _subscribe(self, ref, executor, on_release=None):
        self._check_ref(ref)
        return self._reads.subscribe(ref, self._load_read, executor, on_release)

    def shares_read_session(self, other):
        """Only the original staged reader and its private stores share a batch domain."""
        return (type(self) in (HiSparseStore, _PrivateStore) and type(other) in (HiSparseStore, _PrivateStore)
                and self.rh2d_mode == other.rh2d_mode == "staged"
                and self._native_reader is other._native_reader and self.native_read_mode == other.native_read_mode
                and self._reader is other._reader and self._reads is other._reads)

    def acquire_scoped_reads(self, items):
        """Read ordered (store, ref) pairs together while pinning each source's private lifetime."""
        refs, scopes = [], []
        for scope, ref in items:
            self._check_read_scope(scope)
            scope._check_ref(ref)
            scopes.append(scope)
            refs.append(ref)
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L114–125](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L114-L125)

```python
@dataclass(frozen=True)
class _SparsePlan:
    ref: ObjectRef
    ranges: tuple
    size: int
    _hash: int = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        object.__setattr__(self, "_hash", hash((self.ref, self.ranges, self.size)))

    def __hash__(self):
        return self._hash
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2198–2220](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2198-L2220)

```python
    def _read_plan(self, ref, ranges, supported, stats):
        requested = _requested_intervals(ref, ranges)
        selected = sum(end - start for start, end in requested)
        stats["sparse_selected_bytes"] += selected
        if selected == ref.size:
            return ref
        chunk = ref.chunk_bytes
        if self.requires_full_verification(ref):
            stats["sparse_sampled_pages" if self.is_sampled(ref) else "sparse_unindexed_pages"] += 1
        elif not supported:
            stats["sparse_backend_missing_pages"] += 1
        else:
            aligned = (_merge_intervals((a // chunk * chunk, min(ref.size, (b + chunk - 1) // chunk * chunk))
                                        for a, b in requested) if chunk else requested)
            intervals = tuple((a, b - a) for a, b in aligned)
            size = sum(n for _, n in intervals)
            if size < ref.size:
                stats["sparse_pages"] += 1
                stats["sparse_ranges"] += len(intervals)
                return _SparsePlan(ref, intervals, size)
            stats["sparse_aligned_full_pages"] += 1
        stats["sparse_fallback_pages"] += 1
        return ref
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2222–2228](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2222-L2228)

```python
    def acquire_sparse_reads(self, items):
        """Gather verified byte ranges in source order. Use lease.ranges to address each compact view."""
        return self._acquire_sparse_reads(items, scoped=False)

    def acquire_scoped_sparse_reads(self, items):
        """Read ordered (store, ref, ranges) triples in one staged session, with one lease per item."""
        return self._acquire_sparse_reads(items, scoped=True)
```

`_ReadPool._pending` 以 `ObjectRef` 或 `_SparsePlan` 为键，`_Fetch` 保存 Future、用户数、底层 buffer 和视图。先锁内预留新计划的字节，再锁外取数。`acquire_batch` 同步等待每项完成，失败时归还这一批的所有借用。最后一人释放后 `_drop` 删除表项，下一步不同的区间仍需另取。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L637–652](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L637-L652)

```python
@dataclass
class _Fetch:
    ready: Future = field(default_factory=Future)
    users: int = 0
    buffer: object = None
    view: memoryview = None


class _ReadPool:
    def __init__(self, window, profile):
        self._window = window
        self._profile = profile
        self._pending = {}
        self._lock = threading.Lock()
        self._draining = False
        self._mapping_cache = None
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L677–704](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L677-L704)

```python
    def reserve(self, refs):
        with self._lock:
            if self._draining:
                raise BufferError("read session is draining")
            fresh = {ref: _Fetch() for ref in dict.fromkeys(refs) if ref not in self._pending}
            entries = [(ref, self._pending.get(ref) or fresh[ref]) for ref in refs]
            if fresh:
                self._window.reserve(sum(ref.size for ref in fresh))
                self._pending.update(fresh)
            for _, group in entries:
                group.users += 1
        if self._profile and entries:
            self._profile.add(read_reservations=1, read_requested_refs=len(entries),
                              read_joined_refs=len(entries) - len(fresh))
        return entries, fresh

    def _drop(self, ref, group, on_release):
        with self._lock:
            group.users -= 1
            if not group.users:
                del self._pending[ref]
                group.ready = None
                if group.view is not None:
                    group.view.release()
                    group.view = group.buffer = None
                self._window.release(ref.size)
        if on_release is not None:
            on_release(ref)
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L742–757](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L742-L757)

```python
    def acquire_batch(self, entries, fresh, load, on_release, scoped=None):
        self._fetch_batch(fresh, load)
        leases = []
        try:
            for idx, (ref, group) in enumerate(entries):
                group.ready.result()
                release = on_release if scoped is None else scoped[idx]._end_read
                leases.append(ReadLease(group.view[:], partial(self._drop, ref, group, release)))
        except BaseException:
            for lease in leases:
                lease.release()
            for idx in range(len(leases), len(entries)):
                ref, group = entries[idx]
                self._drop(ref, group, on_release if scoped is None else scoped[idx]._end_read)
            raise
        return leases
```

`_read_interval_batch` 展开为三个 `(ref.key,offset,length)`。调用方按 `lease.ranges` 映射到 `ReadLease.view`。DataSystem packed 路径单键最多 256 个区间，每批最多 10,000 个区间、64 MiB。超限计划需要拆分，不能由页数直接推算 RPC 数。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2272–2294](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2272-L2294)

```python
    def _load_sparse_batch(self, entries, *, stats):
        partials = [p for p in entries if isinstance(p, _SparsePlan)]
        if not partials:
            return self._load_read_batch(entries, stats=stats)
        packed = self.packed_intervals
        budgets = (self.sparse_read_scratch(p.ranges) for p in partials)
        temporary = max(budgets) if self._ds_packed else sum(budgets)
        if temporary:
            self._window.reserve(temporary)
        try:
            compact = self._read_intervals(partials, stats, packed)
        finally:
            if temporary:
                self._window.release(temporary)
        if len(partials) == len(entries):
            return compact
        full = iter(self._load_read_batch([p for p in entries if isinstance(p, ObjectRef)], stats=stats))
        parts = iter(compact)
        return [next(parts) if isinstance(p, _SparsePlan) else next(full) for p in entries]

    def _read_intervals(self, plans, stats, packed):
        if not self._ds_packed:
            return self._read_interval_batch(plans, stats, packed)
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2350–2363](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2350-L2363)

```python
    def _read_interval_batch(self, plans, stats, packed):
        requests = [(p.ref.key, start, length) for p in plans for start, length in p.ranges]
        start = perf_counter_ns()
        buffers = (self._native_batch(requests) if self._native_reader is not None
                   else self._reader.read_intervals(requests))
        fetched = perf_counter_ns()
        if packed and not callable(getattr(buffers, "compact_view", None)):
            raise RuntimeError("missing packed interval view")
        calls = getattr(buffers, "native_calls", None if self._ds_packed else 1)
        keys = len(plans) if self._ds_packed else getattr(buffers, "native_keys", len(requests))
        max_calls = 1 if self._ds_packed else len(requests)
        if (len(buffers) != len(requests) or type(calls) is not int or not 1 <= calls <= max_calls
                or type(keys) is not int or not calls <= keys <= len(requests)):
            raise RuntimeError("incomplete interval response or invalid native batch count")
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2070–2081](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2070-L2081)

```python
    def _native_batch(self, intervals):
        mode = self.native_read_mode
        try:
            buffers = self._native_reader.native_read_intervals(mode, intervals, trusted=self._native_read_trusted)
        except BaseException:
            if self._profile:
                self._profile.add(**{f"read_native_{mode}_failures": 1})
            raise
        if self._profile:
            self._profile.add(**{f"read_native_{mode}_calls": 1, f"read_native_{mode}_ranges": len(intervals),
                                 f"read_native_{mode}_bytes": sum(size for _, _, size in intervals)})
        return buffers
```

传输返回后，SDK 给每个借用者标记实际覆盖的原始范围。块 17 的第 46 行在紧凑视图的偏移是 584 B，在原始页的偏移是 26,864 B。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2263–2270](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2263-L2270)

```python
        entries, fresh = self._reserve_scoped_reads(scopes, plans) if scoped else self._reserve_reads(plans)
        load = partial(self._load_sparse_batch, stats=stats)
        leases = self._reads.acquire_batch(entries, fresh, load, self._end_read, scopes)
        for lease, plan in zip(leases, plans):
            lease.ranges = plan.ranges if isinstance(plan, _SparsePlan) else ((0, plan.size),)
        if self._profile:
            self._profile.add(**{k: v for k, v in stats.items() if k.startswith("sparse_")})
        return leases, stats
```

**校验边界**　整页由 `_verified_buffer` 核对长度和整页摘要。data2 部分读取按原始偏移选取分块摘要。data3 的部分区间检查长度和覆盖，未重算整页摘要。多个区间能取得连续的 `compact_view` 时直接借用，否则可能组装副本。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2057–2068](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2057-L2068)

```python
    @staticmethod
    def _verified_buffer(ref, buffer):
        if buffer is None:
            raise KeyError(ref.key)
        view = buffer.immutable_data().cast("B").toreadonly()
        try:
            if view.nbytes != ref.size or _digest(view) != ref.digest:
                raise ValueError("KV content length or checksum mismatch")
        except BaseException:
            view.release()
            raise
        return buffer, view
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L157–169](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L157-L169)

```python
def _verify_slice(ref, view, offset, length):
    if view.nbytes != length:
        raise ValueError("short sparse read")
    chunk = ref.chunk_bytes
    if not chunk:
        if ".m.data3." not in ref.key:
            raise ValueError("unindexed range outside the memory protocol")
        return
    for pos in range(0, length, chunk):
        index = (offset + pos) // chunk * _DIGEST_BYTES
        expected = ref.chunk_digests[index:index + _DIGEST_BYTES]
        if hashlib.sha256(view[pos:pos + chunk]).digest() != expected:
            raise ValueError("sparse chunk checksum mismatch")
```

### 一次输出与长期读授权分别由谁持有

`ReadLease.release()` 要等最后一次设备访问完成。释放输出窗口不会撤销 B 的授权。SDK 只有根 Store 能排空共享会话。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L350–377](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L350-L377)

```python
class ReadLease:
    """Release only after the last device access to view has drained."""

    def __init__(self, view, release):
        self.view = view
        self._release = release
        self._lock = threading.Lock()

    def shm_region(self):
        """Return (base, size, payload_offset, guard) for a trusted, isolated SHM reader.

        Keep the lease through the last object read and the guard through device deregistration.
        The guard retains the mapping only. It does not prevent object reuse or authorize other bytes.
        """
        with self._lock:
            if self._release is None:
                raise RuntimeError("read lease released")
            export = getattr(self.view.obj, "_ShmRegion", None)
            if export is None:
                raise NotImplementedError("SHM registration requires a native DataSystem read lease")
            return export(self.view)

    def release(self):
        with self._lock:
            if self._release is not None:
                self.view.release()
                self._release()
                self._release = None
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L1406–1411](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1406-L1411)

```python
    def release_native_reads(self):
        """Release the root session after all prefetches and consuming streams have drained."""
        if isinstance(self, _PrivateStore):
            raise RuntimeError("Only the root store can drain the shared native read session")
        if self._native_reader is not None or self._reads._mapping_cache is not None:
            self._reads.drain(self._native_reader.release_native_reads if self._native_reader is not None else None)
```

| 位置和索引 | 记录内容与作用 | 后续真实缺行 |
|---|---|---|
| 推理进程，`worker` 模式的 `proxyKeys` 集合 | 记录已见的 `k=ref.key`，用于计算会话预算 | 每个实际读取批仍向 A 发 `Get(READ)` |
| A，`nativeProxies_.sessions[principal+session]` | `bindings[K]` 保存 grant，`K` 是租户隔离后的对象键。`peers[B地址]` 保存对端会话 ID | 冷键查 Master 后按 B 分组绑定，已授权键直接由 A 读取到共享窗口 |
| 推理进程，`client` 模式 `nativeReader_.bindings[k]` | 可信客户端直接向指定 B 申请授权 | 已绑定且连接有效时，SDK 发起 READ 到本进程注册窗口，不再为该批发送控制 Get |
| B，`nativeExports_.sessions_[principal+session][K]` | `Pinned` 同时保留源分配及授权。grant 带版本、大小、实例和注册段信息 | `RELEASE` 移除固定。目录删除不会自动撤销在用授权 |

**ds-b089 · 2833f598de7e** · [src/datasystem/common/object_cache/native_read.h · L48–70](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/common/object_cache/native_read.h#L48-L70)

```cpp
struct Window {
    std::shared_ptr<void> owner;
    std::shared_ptr<void> mapping;
    uintptr_t base = 0;
    uint64_t length = 0;
    const uint8_t *data = nullptr;
    std::vector<uint64_t> sizes;
};

struct Session {
    std::mutex mutex;
    std::unordered_map<std::string, NativeReadGrantPb> bindings;
    std::unordered_map<std::string, std::string> peers;
    std::unordered_set<std::string> proxyKeys;
    std::string id;
    std::string mode;
    std::string firstKey;
    std::string principal;
    std::string tenant;
    bool closed = false;
    uint64_t residentKeys = 0;
    std::shared_ptr<void> quarantine;
    std::unordered_map<std::string, uint64_t> counters;
```

**ds-b089 · 2833f598de7e** · [src/datasystem/protos/object_posix.proto · L176–181](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/protos/object_posix.proto#L176-L181)

```protobuf
message NativeReadGrantPb {
  UrmaRemoteAddrPb urma_info = 1;
  uint64 version = 2;
  uint64 size = 3;
  string instance_id = 4;
}
```

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/native_read_exports.h · L30–33](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/native_read_exports.h#L30-L33)

```cpp
struct Pinned {
    packed::Source source;
    NativeReadGrantPb grant;
};
```

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/native_read_exports.h · L120–130](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/native_read_exports.h#L120-L130)

```cpp
    std::mutex mutex_;
    std::unordered_map<std::string, std::unordered_map<std::string, Pinned>> sessions_;
    static constexpr size_t MAX_KEYS = 1U << 20;
    size_t keys_ = 0;
    uint64_t bytes_ = 0;
};

struct ProxyTable {
    std::mutex mutex;
    std::unordered_map<std::string, std::shared_ptr<Session>> sessions;
};
```

同一对象下次改读别的行，`bindings` 仍可命中。`Execute` 每次按新区间重建 `spans`，检查界限与目的总长度。传输完成未知时保留目的窗口，禁止把未确认的数据交给 attention。

**ds-b089 · 2833f598de7e** · [src/datasystem/common/object_cache/native_read.h · L142–162](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/common/object_cache/native_read.h#L142-L162)

```cpp
template <typename Ranges, typename Key, typename Offset, typename Length, typename Submit>
Status Execute(Session &state, const Ranges &ranges, Key key, Offset offset, Length length, uint64_t capacity,
               const std::shared_ptr<void> &destination, NativeReadReplyPb &reply, Submit submit)
{
    CHECK_FAIL_RETURN_STATUS(!state.closed && !state.quarantine && destination && !ranges.empty(),
                             K_INVALID, "Unavailable native read session");
    std::vector<NativeReadSpan> spans;
    spans.reserve(ranges.size());
    uint64_t total = 0;
    for (const auto &row : ranges) {
        auto it = state.bindings.find(key(row));
        CHECK_FAIL_RETURN_STATUS(it != state.bindings.end(), K_NOT_FOUND, "Missing native read grant");
        const auto &grant = it->second;
        const auto off = offset(row);
        const auto len = length(row);
        CHECK_FAIL_RETURN_STATUS(off < grant.size() && len && len <= grant.size() - off && len <= capacity - total,
                                 K_INVALID, "Invalid native read span");
        spans.push_back({ grant.urma_info(), off, len, grant.instance_id() });
        total += len;
    }
    CHECK_FAIL_RETURN_STATUS(total == capacity, K_INVALID, "Incomplete native read window");
```

**ds-b089 · 2833f598de7e** · [src/datasystem/common/object_cache/native_read.h · L163–180](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/common/object_cache/native_read.h#L163-L180)

```cpp
    auto start = Clock::now();
    state.quarantine = destination;
    NativeReadStats stats;
    auto rc = submit(spans, stats);
    if (stats.drained) {
        state.quarantine.reset();
    }
    RETURN_IF_NOT_OK(rc);
    CHECK_FAIL_RETURN_STATUS(stats.drained && stats.bytes == total && stats.wrs && stats.completed == stats.wrs,
                             K_RUNTIME_ERROR, "Missing native READ completion");
    reply.set_read_ns(Elapsed(start));
    reply.set_bytes(total);
    reply.set_wrs(stats.wrs);
    reply.set_posts(stats.posts);
    reply.set_completed(stats.completed);
    reply.set_rails(stats.rails);
    return Status::OK();
}
```

## DataSystem C++ 读调用链与 RPC 边界

沿用 D 的块 17。源对象名记为 `k`，Worker 鉴权后使用的键记为 `K`。本例一个对象、三个区间，共 2,336 B。假设推理进程需要真实取数，A 和 B 是不同 Worker，忽略轮换、重试和断线。表中的控制调用按一次已组成的 C++ 批次计算。

| 路径 | 本批含未授权对象 | 本批所有对象已授权或已在本机 | 字节落点 |
|---|---|---|---|
| `worker` | Client 调 A 的 `Get(READ)`。A 查目录，按源地址向 B 发 `BatchGetObjectRemote(BIND)` | Client 仍调用一次 A 的 `Get(READ)`，A 跳过目录和 BIND | A 发起 READ，落到 A 的临时共享窗口 |
| `client` | Client 直接向指定 B 发 `Get(BIND)`，不在此分支查 Master | 无本批原生控制 Get，仍提交 READ 并等待完成 | 推理进程发起 READ，落到其自身注册内存 |
| `off` 的本机命中 | 无原生授权步骤 | 独立部署仍调用 A 的 `Get` | 普通整页可返回 SHM 映射，packed 返回按区间复制的 RPC 数据 |

### Python 元组怎样进入 C++

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/kv_client.py · L665–686](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/kv_client.py#L665-L686)

```python
    def supports_native_reads(self) -> bool:
        """Local ABI only. The target workers must also authorize the requested route."""
        return all(callable(getattr(self._client, name, None)) for name in
                   ("ReadNativeIntervals", "NativeReadStats", "ReleaseNativeReads"))

    def native_read_intervals(self, mode: str, intervals, *, trusted=False) -> List[ReadOnlyBuffer]:
        """Require a native worker or trusted client READ. Never retry using ordinary Get."""
        if mode not in ("worker", "client") or type(trusted) is not bool:
            raise ValueError("Expected native read mode worker or client and a boolean trust setting")
        if mode == "client" and not trusted:
            raise ValueError("Client READ requires explicit trust")
        if not self.supports_native_reads():
            raise RuntimeError("Native READ is unavailable in these bindings")
        groups = {}
        for index, (key, offset, size) in enumerate(intervals):
            if (not isinstance(key, str) or type(offset) is not int or type(size) is not int
                    or offset < 0 or size <= 0 or index >= 10000):
                raise ValueError("Invalid native read interval or batch size")
            groups.setdefault(key, []).append((offset, size, index))
        if not groups:
            return _PackedIntervalBuffers()
        return _read_packed_intervals(self._client, groups, mode)
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/kv_client.py · L191–212](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/kv_client.py#L191-L212)

```python
def _read_packed_intervals(client, groups, native_mode=None):
    batch = []
    total = 0
    for key, ranges in groups.items():
        match = _PACKED_MEMORY_KEY.fullmatch(key)
        if not match or len(ranges) > 256:
            raise ValueError("Packed reads require data2 or data3 memory keys and at most 256 intervals per key")
        length = int(match.group(1))
        end = 0
        ranges.sort()
        for offset, size, _ in ranges:
            if offset < end or offset + size > length or length >= 1 << 64:
                raise ValueError("Packed intervals overlap or exceed the recorded object size")
            end = offset + size
            total += size
            batch.append((key, offset, size))
    if len(batch) > 10000 or total > 64 * 1024 * 1024:
        raise ValueError("Packed Get exceeds 10000 intervals or 64 MiB")
    if native_mode is None:
        status, buffers = client.ReadPackedIntervals(batch)
    else:
        status, buffers = client.ReadNativeIntervals(native_mode, batch)
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/kv_client.py · L213–226](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/kv_client.py#L213-L226)

```python
    if status.is_error():
        raise RuntimeError(status.to_string())
    if len(buffers) != len(groups):
        raise RuntimeError("Unexpected packed interval result count")
    result = _PackedIntervalBuffers([None] * len(batch))
    result.native_calls = 1
    for ranges, buffer in zip(groups.values(), buffers):
        cursor = 0
        for _, size, index in ranges:
            result[index] = _IntervalSlice(buffer, cursor, size)
            cursor += size
        if buffer is None or buffer.GetSize() != cursor:
            raise RuntimeError("Missing object or incomplete packed interval read")
    return result
```

`groups[k]` 保存 `(offset,size,原序号)`。同一键的区间按偏移排序，检查非重叠、对象边界以及每键 256 段、整批 10,000 段和 64 MiB 限额。返回值先按键切，再按原序号还原。一次 Python 上层调用仍可能在这之前被 SDK 拆成几批。

**ds-b089 · 2833f598de7e** · [src/datasystem/pybind_api/pybind_register_kv.cpp · L595–595](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/pybind_api/pybind_register_kv.cpp#L595-L595)

```cpp
        .def("ReadNativeIntervals", &NativeIntervals, py::call_guard<py::gil_scoped_release>())
```

**ds-b089 · 2833f598de7e** · [src/datasystem/pybind_api/pybind_register_kv.cpp · L263–284](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/pybind_api/pybind_register_kv.cpp#L263-L284)

```cpp
std::pair<Status, std::vector<std::shared_ptr<NativeReadPage>>> NativeIntervals(
    ObjectClientImpl &client, const std::string &mode, const std::vector<ByteInterval> &intervals)
{
    TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
    std::vector<ReadParam> params;
    params.reserve(intervals.size());
    for (const auto &[key, offset, size] : intervals) {
        params.push_back({ key, offset, size });
    }
    auto window = std::make_shared<object_cache::native_read::Window>();
    auto rc = client.ReadNativeIntervals(mode, params, *window);
    std::vector<std::shared_ptr<NativeReadPage>> pages;
    if (rc.IsOk()) {
        auto *data = window->data;
        pages.reserve(window->sizes.size());
        for (auto size : window->sizes) {
            pages.emplace_back(std::make_shared<NativeReadPage>(NativeReadPage{ window, data, size }));
            data += size;
        }
    }
    return { rc, std::move(pages) };
}
```

绑定层释放 GIL 并把 `ByteInterval` 转成 `ReadParam`。每个 `NativeReadPage` 引用同一批次的 `Window`，按 `sizes` 推进起点。多个页共享输出窗口的寿命，和远端源分配的固定分开管理。

**ds-b089 · 2833f598de7e** · [src/datasystem/protos/object_posix.proto · L164–174](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/protos/object_posix.proto#L164-L174)

```protobuf
message NativeReadRequestPb {
  enum Operation {
    UNSPECIFIED = 0;
    BIND = 1;
    READ = 2;
    RELEASE = 3;
    CLOSE = 4;
  }
  Operation operation = 1;
  bytes session = 2;
}
```

**ds-b089 · 2833f598de7e** · [src/datasystem/protos/object_posix.proto · L183–194](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/protos/object_posix.proto#L183-L194)

```protobuf
message NativeReadReplyPb {
  bytes session = 1;
  repeated NativeReadGrantPb grants = 2;
  uint64 hits = 3;
  uint64 binds = 4;
  uint64 posts = 5;
  uint64 wrs = 6;
  uint64 completed = 7;
  uint64 rails = 8;
  uint64 bytes = 9;
  uint64 bind_ns = 10;
  uint64 read_ns = 11;
```

`session` 是会话标识，`operation` 选择绑定、读、释放、关闭。返回 `grants` 描述各键的授权，`hits/binds` 记录绑定复用和新建，`posts/wrs/completed/rails/bytes` 表示传输提交及完成情况，`bind_ns/read_ns` 是分段计时。这里的命中不等价于 attention 的行命中。

### 从 ReadNativeIntervals 到 Worker 的 Get

`ObjectClientImpl::ReadNativeIntervals` 持有会话锁，先用 `BuildPackedRead` 生成去重键和每键输出长度，检查模式和绑定额度。下段的 `mode` 决定在哪个进程提交单边 READ。代理返回的 `objects[0]` 描述整批窗口，`keys.front()` 仅用于构造本批 Buffer。

**ds-b089 · 2833f598de7e** · [src/datasystem/client/object_cache/object_client_impl.cpp · L3280–3304](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/client/object_cache/object_client_impl.cpp#L3280-L3304)

```cpp
    ApiDeadlineGuard deadline(requestTimeoutMs_);
    NativeReadReplyPb summary;
    if (mode == "worker") {
        GetRspPb result;
        uint32_t version = 0;
        RETURN_IF_NOT_OK(NativeReadRpc(NativeReadRequestPb::READ, keys, ranges, result, version));
        CHECK_FAIL_RETURN_STATUS(result.objects_size() == 1 && native_read::ValidShmWindow(result.objects(0), total),
                                 K_INVALID, "Invalid native SHM result");
        const auto &view = result.objects(0);
        std::shared_ptr<Buffer> buffer;
        RETURN_IF_NOT_OK(SetShmObjectBuffer(keys.front(), view, version, buffer));
        window.data = static_cast<const uint8_t *>(buffer->ImmutableData());
        auto mapping = GetReadMapping(*buffer, window.data, total);
        CHECK_FAIL_RETURN_STATUS(mapping && mapping->Pointer(), K_RUNTIME_ERROR, "Missing native SHM mapping");
        window.base = reinterpret_cast<uintptr_t>(mapping->Pointer());
        window.length = view.mmap_size();
        window.owner = buffer;
        window.mapping = mapping;
        summary.Swap(result.mutable_native_read());
        if (summary.binds()) {
            state.proxyKeys.insert(keys.begin(), keys.end());
        }
    } else {
        RETURN_IF_NOT_OK(PullNativeRanges(keys, ranges, total, window, summary));
    }
```

`NativeReadRpc` 把操作码和会话 ID 放入标准 `GetParam`，拒绝切换到备用 Worker。`rpc_calls` 在调用 `worker->Get` 前增加，包含控制请求及失败尝试，不含 Worker 再发起的目录和绑定 RPC。

**ds-b089 · 2833f598de7e** · [src/datasystem/client/object_cache/object_client_impl.cpp · L3109–3136](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/client/object_cache/object_client_impl.cpp#L3109-L3136)

```cpp
Status ObjectClientImpl::NativeReadRpc(NativeReadRequestPb::Operation op, const std::vector<std::string> &keys,
                                       const std::vector<ReadParam> &ranges, GetRspPb &response, uint32_t &version)
{
    NativeReadRequestPb control;
    control.set_operation(op);
    control.set_session(nativeReader_.id);
    std::shared_ptr<IClientWorkerApi> worker;
    std::unique_ptr<Raii> raii;
    RETURN_IF_NOT_OK(GetAvailableWorkerApi(worker, raii));
    CHECK_FAIL_RETURN_STATUS(!worker->isUseStandbyWorker_, K_NOT_SUPPORTED, "Native READ cannot switch worker");
    const auto &contextTenant = g_ContextTenantId;
    CHECK_FAIL_RETURN_STATUS(nativeReader_.MatchRegistration(worker->clientId_,
                                                            contextTenant.empty() ? tenantId_ : contextTenant),
                             K_NOT_READY, "Native read registration changed");
    if (op == NativeReadRequestPb::READ) {
        CHECK_FAIL_RETURN_STATUS(worker->IsShmEnable(), K_NOT_SUPPORTED, "Proxy READ needs local SHM");
    }
    GetParam params{ .objectKeys = keys, .subTimeoutMs = 0, .readParams = ranges, .queryL2Cache = false };
    params.nativeRead = &control;
    std::vector<RpcMessage> payloads;
    ++nativeReader_.counters["rpc_calls"];
    RETURN_IF_NOT_OK(worker->Get(params, version, response, payloads));
    RETURN_IF_NOT_OK(Status(static_cast<StatusCode>(response.last_rc().error_code()), response.last_rc().error_msg()));
    CHECK_FAIL_RETURN_STATUS(response.has_native_read() && response.native_read().session() == nativeReader_.id
                                 && payloads.empty() && !response.payload_info_size(), K_NOT_SUPPORTED,
                             "Missing native READ acknowledgement");
    return Status::OK();
}
```

`ClientWorkerRemoteApi::Get → ClientWorkerBaseApi::PreGet` 生成 `GetReqPb`。本例代理读的 `object_keys=[k]`、`read_interval_counts=[3]`、`read_offset_list=[25112,26864,31536]`、`read_size_list=[584,584,1168]`。直读冷键只发 `(k,0,1)` 探测，真实区间保留在 Client。

**ds-b089 · 2833f598de7e** · [src/datasystem/client/object_cache/client_worker_api/client_worker_base_api.cpp · L390–409](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/client/object_cache/client_worker_api/client_worker_base_api.cpp#L390-L409)

```cpp
    size_t index = 0;
    for (const auto &key : objectKeys) {
        req.add_object_keys(key);
        if (packed) {
            const size_t start = index;
            while (index < readParams.size() && readParams[index].key == key) {
                ++index;
            }
            CHECK_FAIL_RETURN_STATUS(index > start, K_INVALID, "Missing packed intervals for object");
            req.add_read_interval_counts(static_cast<uint32_t>(index - start));
        }
    }
    CHECK_FAIL_RETURN_STATUS(!packed || index == readParams.size(), K_INVALID, "Ungrouped intervals");
    for (const auto &param : readParams) {
        req.add_read_offset_list(param.offset);
        req.add_read_size_list(param.size);
    }
    req.set_no_query_l2cache(!getParam.queryL2Cache);
    req.set_sub_timeout(ClientGetRequestTimeout(subTimeoutMs));
    req.set_client_id(clientId_);
```

跨进程入口为 `ClientWorkerRemoteApi::Get → GenerateSignature → DS_OC_DISPATCH(Get)`。服务端 `WorkerOCServiceImpl::Get → ValidateWorkerState → WorkerOcServiceGetImpl::Get → Authenticate`。带区间计数的请求转入 `GetPacked`，启用消息队列时可转交线程池。普通整页读绕开此分支。

**ds-b089 · 2833f598de7e** · [src/datasystem/client/object_cache/client_worker_api/client_worker_remote_api.cpp · L548–560](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/client/object_cache/client_worker_api/client_worker_remote_api.cpp#L548-L560)

```cpp
            RpcOptions opts;
            opts.SetTimeout(realRpcTimeout);
            reqTimeoutDuration.InitUs(ApiDeadline::Instance().ApiRemainingUs());
            RETURN_IF_NOT_OK_PRINT_ERROR_MSG(signature_->GenerateSignature(req),
                                             "Fail to generate signature when get date.");
            VLOG(1) << AppendSrcDstForLog(
                FormatString("Start to get object key from worker, rpc timeout: %d", realRpcTimeout), "",
                hostPort_.ToString());
            Timer timer;
            getStatus = DS_OC_DISPATCH(Get, opts, req, rsp, payloads);
            if (getStatus.IsError()) {
                getStatus = WithRpcDiag(getStatus, "Get", hostPort_);
            }
```

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp · L468–490](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L468-L490)

```cpp
Status WorkerOcServiceGetImpl::GetPacked(const GetReqPb &req, const std::string &tenantId,
                                         std::shared_ptr<ServerUnaryWriterReader<GetRspPb, GetReqPb>> api)
{
    CHECK_FAIL_RETURN_STATUS(req.no_query_l2cache() && req.return_object_index() && req.sub_timeout() == 0
                                 && req.comm_id().empty() && !req.has_urma_info() && !req.pipeline_rh2d_reqids_size()
                                 && Validator::IsBatchSizeUnderLimit(req.object_keys_size()),
                             K_NOT_SUPPORTED, "Packed reads require an immediate memory-only Get");
    auto keys = TenantAuthManager::ConstructNamespaceUriWithTenantId(tenantId, req.object_keys());
    std::vector<packed::Group> groups;
    RETURN_IF_NOT_OK(packed::Validate(req.object_keys_size(), req.read_interval_counts(), req.read_offset_list(),
                                      req.read_size_list(), [&](int i) -> const std::string & { return keys[i]; },
                                      groups));
    if (req.has_native_read()) {
        GetRspPb result;
        RETURN_IF_NOT_OK(HandleNativeRead(req, tenantId, keys, groups, result));
        std::vector<RpcMessage> empty;
        RETURN_IF_NOT_OK(api->Write(result));
        RETURN_IF_NOT_OK(api->SendPayload(empty));
        api->SetRequestComplete();
        return Status::OK();
    }
    std::vector<RpcMessage> output(keys.size());
    RETURN_IF_NOT_OK(LoadPacked(req, keys, groups, output, true));
```

`GetPacked` 先把 `k` 转为 `K`，校验区间并构造 `Group{first,count,bytes,objectSize}`。有 `native_read` 时进入 `HandleNativeRead`。直读的 BIND 在 B 上执行，期望版本填零。代理 READ 在 A 上执行，要求本地 SHM 和已注册的 URMA 内存池。

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp · L414–434](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L414-L434)

```cpp
Status WorkerOcServiceGetImpl::HandleNativeRead(const GetReqPb &req, const std::string &tenant,
                                               const std::vector<std::string> &keys,
                                               const std::vector<packed::Group> &groups, GetRspPb &rsp)
{
    using Op = NativeReadRequestPb;
    const auto &request = req.native_read();
    CHECK_FAIL_RETURN_STATUS(request.session().size() == UUID_SIZE && !req.client_id().empty(), K_INVALID,
                             "Missing native read session");
    std::string principal = "client/" + std::to_string(tenant.size()) + ":" + tenant + req.client_id();
    rsp.mutable_native_read()->set_session(request.session());
    if (request.operation() == Op::BIND || request.operation() == Op::RELEASE) {
        CHECK_FAIL_RETURN_STATUS(FLAGS_native_read_trusted_client, K_NOT_SUPPORTED, "Direct Client READ disabled");
        return nativeExports_.Apply(*objectTable_, localAddress_, ShmEnable(), principal, request, keys,
                                    std::vector<uint64_t>(keys.size(), 0), *rsp.mutable_native_read());
    }
    CHECK_FAIL_RETURN_STATUS(FLAGS_native_read_pool_mb && ShmEnable() && IsUrmaEnabled()
                                 && ClientShmEnabled(ClientKey::Intern(req.client_id()))
                                 && IsRegisterWholeArenaEnabled()
                                 && (request.operation() == Op::READ || request.operation() == Op::CLOSE),
                             K_NOT_SUPPORTED, "Native Worker READ requires local SHM and registered URMA arena");
    auto id = principal + request.session();
```

### A 的冷键怎样定位到 Master 和 B

A 按 `principal+session` 查 `nativeProxies_.sessions`，进入会话互斥区。`ReadNativeWindow` 只让缺少授权的键进入 `BindNativeSources`。`hits` 是授权命中的对象数，不能当作本机缓存命中的行数。

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp · L330–349](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L330-L349)

```cpp
Status WorkerOcServiceGetImpl::ReadNativeWindow(const GetReqPb &req, const std::vector<std::string> &keys,
                                               const std::vector<packed::Group> &groups, native_read::Session &state,
                                               GetRspPb &rsp)
{
    auto *summary = rsp.mutable_native_read();
    auto start = native_read::Clock::now();
    uint64_t total = 0;
    std::vector<std::string> cold;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!state.bindings.count(keys[i])) {
            cold.emplace_back(keys[i]);
        }
        total += groups[i].bytes;
    }
    if (!cold.empty()) {
        RETURN_IF_NOT_OK(BindNativeSources(cold, state));
        summary->set_bind_ns(native_read::Elapsed(start));
    }
    summary->set_binds(cold.size());
    summary->set_hits(keys.size() - cold.size());
```

B089 调用 `QueryMetadataFromMaster(cold,0,query,false,true,true)`，即不订阅、不另查 etcd 元数据、跳过副本登记并要求答复完整。`ClusterManager::GroupKeysByMetaOwner` 按目录节点拆批。下段展示单个目标的请求、重定向与响应处理。

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp · L2116–2140](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L2116-L2140)

```cpp
Status WorkerOcServiceGetImpl::QueryMetaDataFromMasterImpl(const HostPort &destMasterHostPort, uint64_t subTimeout,
                                                           const std::vector<std::string> &objKeysToQuery,
                                                           datasystem::master::QueryMetaRspPb &rsp,
                                                           std::vector<RpcMessage> &payloads, bool skipAddLocation)
{
    PerfPoint point(PerfKey::WORKER_QUERY_META_IMPL);
    datasystem::master::QueryMetaReqPb req;
    SetQueryMetaInfo(req, objKeysToQuery, destMasterHostPort.ToString(), true, skipAddLocation);
    std::shared_ptr<WorkerMasterOCApi> workerMasterApi =
        workerMasterApiManager_->GetWorkerMasterApi(destMasterHostPort);
    CHECK_FAIL_RETURN_STATUS(workerMasterApi != nullptr, K_RUNTIME_ERROR, "Get masterApi failed, cannot queryMeta");
    std::function<Status(QueryMetaReqPb &, QueryMetaRspPb &, std::vector<RpcMessage> &)> func =
        [&workerMasterApi, &subTimeout](QueryMetaReqPb &req, QueryMetaRspPb &rsp, std::vector<RpcMessage> &payloads) {
            Status s = workerMasterApi->QueryMeta(req, subTimeout, rsp, payloads);
            if (s.IsError()) {
                payloads.clear();
            }
            return s;
        };
    std::vector<RpcMessage> tmpPayloads;
    RETURN_IF_NOT_OK(RedirectRetryWhenMetasMoving(req, rsp, tmpPayloads, func));
    RETURN_IF_NOT_OK(CorrectQueryMetaResponse(tmpPayloads, rsp, payloads));
    RETURN_IF_NOT_OK(QueryMetadataFromRedirectMaster(rsp, subTimeout, payloads, skipAddLocation));
    return Status::OK();
}
```

`SetQueryMetaInfo` 用新 UUID 标识这次查询。请求的 `address` 填 A，`ids` 填租户键。回复中的 `QueryMetaInfoPb.address` 表示所选的数据源。两处地址含义不同。

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp · L2390–2403](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L2390-L2403)

```cpp
void WorkerOcServiceGetImpl::SetQueryMetaInfo(master::QueryMetaReqPb &req, const std::vector<std::string> &objectKeys,
                                              const std::string &masterAddr, bool redirect, bool skipAddLocation)
{
    // Get master addr successfully, query metadata by WorkerMastrOCApi.
    const std::string queryReqId = GetStringUuid();
    int64_t remainingTime = reqTimeoutDuration.CalcRealRemainingTime();
    LOG(INFO) << "Query metadata from master: " << masterAddr << ", object_count: " << objectKeys.size()
              << ", request id: " << queryReqId << ", remainingTime: " << remainingTime;
    *req.mutable_ids() = { objectKeys.begin(), objectKeys.end() };
    req.set_request_id(queryReqId);
    req.set_redirect(redirect);
    req.set_skip_add_location(skipAddLocation);
    req.set_address(localAddress_.ToString());
}
```

同进程目录走 `WorkerLocalMasterOCApi::QueryMeta → masterOC_->QueryMeta`。跨进程由 `WorkerRemoteMasterOCApi::QueryMeta` 发送签名请求，见 `worker/object_cache/worker_master_oc_api.cpp:376–389`。一个框架读批可能对应多个 Master 和多次重试。

### Master 查对象表并组织回复

`MasterOCServiceImpl::QueryMeta` 先验签再取得 `OCMetadataManager`。管理器先分离需重定向的键，调用 `QueryMetaFromMetaTable`，再检查未命中键是否发生迁移。以下为验签后的服务入口与管理器最终填入的缺失结果。

**ds-b089 · 2833f598de7e** · [src/datasystem/master/object_cache/master_oc_service_impl.cpp · L281–309](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/master/object_cache/master_oc_service_impl.cpp#L281-L309)

```cpp
    std::shared_ptr<master::OCMetadataManager> ocMetadataManager;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(metadataManagerHolder_->GetOcMetadataManager(ocMetadataManager),
                                     "GetOcMetadataManager failed");

    Status status;
    // Call MetadataManager to query object meta.
    status = ocMetadataManager->QueryMeta(req, rsp, payloads);
    if (traceEnabled) {
        Trace::Instance().AddLatencyTick(LatencyTickKey::META_QUERYMETA_END);
    }
    const auto totalUs = static_cast<uint64_t>(timer.ElapsedMicroSecond());
    if (ShouldPrintLatencySummary(totalUs, config)) {
        PhaseDurationResult result = ComputePhaseDurations(
            Trace::Instance().GetLatencyTicks(), Trace::Instance().GetLatencyTickCount(),
            Trace::Instance().GetLatencyTickDroppedCount());
        bool hasDownstream = Trace::Instance().GetDownstreamPhases().count > 0;
        MergeDownstreamPhases(result);
        bool gateHit = CheckPhaseGate(result, config);
        if (gateHit || hasDownstream) {
            EncodePhaseProto(rsp, result);
        }
    }
    const double totalMs = static_cast<double>(totalUs) / US_PER_MS;
    GetMasterTimeCost().Append("Total QueryMeta", totalMs);
    SLOW_LOG_IF_OR_VLOG(INFO, config.processSlowerThanUs > 0 && totalUs >= config.processSlowerThanUs, 1,
        FormatString("QueryMeta done, target num %d, success num %d, cost: %.3fms, %s", req.ids().size(),
                     rsp.query_metas_size(), totalMs, GetMasterTimeCost().GetInfo()));
    return Status::OK();
}
```

**ds-b089 · 2833f598de7e** · [src/datasystem/master/object_cache/oc_metadata_manager.cpp · L1221–1247](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/master/object_cache/oc_metadata_manager.cpp#L1221-L1247)

```cpp
Status OCMetadataManager::QueryMeta(const QueryMetaReqPb &req, QueryMetaRspPb &rsp, std::vector<RpcMessage> &payloads)
{
    PerfPoint point(PerfKey::MASTER_QUERY_META_FILL_REDIRECT);
    std::vector<std::string> notRedirectObjectKeys = { req.ids().begin(), req.ids().end() };
    const auto &address = req.address();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(!address.empty(), StatusCode::K_RUNTIME_ERROR, "Address is empty");
    FillRedirectResponseInfos(rsp, notRedirectObjectKeys, req.redirect());
    INJECT_POINT("OCMetadataManager.QueryMeta,wait");
    point.RecordAndReset(PerfKey::MASTER_QUERY_META_FROM_META_TABLE);
    std::vector<std::string> tmpNotExistObjectKeys;
    RETURN_IF_NOT_OK(QueryMetaFromMetaTable(req, notRedirectObjectKeys, rsp, payloads, tmpNotExistObjectKeys));
    point.RecordAndReset(PerfKey::MASTER_QUERY_META_FILL_REDIRECT_AGAIN);
    FillRedirectResponseInfos(rsp, tmpNotExistObjectKeys, req.redirect());
    point.RecordAndReset(PerfKey::MASTER_QUERY_META_SET_RSP);
    std::list<std::string> notExistObjectKeys = { tmpNotExistObjectKeys.begin(), tmpNotExistObjectKeys.end() };
    std::vector<uint64_t> deletingVersions;
    if (FLAGS_oc_io_from_l2cache_need_metadata) {
        deletingVersions.resize(notExistObjectKeys.size());
    } else {
        globalCacheDeleteManager_->GetDeletingVersions(notExistObjectKeys, deletingVersions);
    }
    *rsp.mutable_not_exist_ids() = { notExistObjectKeys.begin(), notExistObjectKeys.end() };
    *rsp.mutable_deleting_versions() = { deletingVersions.begin(), deletingVersions.end() };
    INJECT_POINT("master.slow_query_meta");
    point.RecordAndReset(PerfKey::MASTER_QUERY_META_SUBSCRIBE);
    return TryToSubscribeCache(req.sub_timeout(), req, notExistObjectKeys);
}
```

**ds-b089 · 2833f598de7e** · [src/datasystem/master/object_cache/oc_metadata_manager.h · L91–98](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/master/object_cache/oc_metadata_manager.h#L91-L98)

```cpp
enum class AckState : int { UNACK = 0, ACK = 1 };

struct ObjectMeta {
    ObjectMetaPb meta;
    int64_t value = 0;
    std::unordered_map<ImmutableString, AckState> locations;
    MULTI_SET_STATE multiSetState = MULTI_SET_STATE::IDLE;
    int64_t multiSetTimestamp = 0;
```

**ds-b089 · 2833f598de7e** · [src/datasystem/master/object_cache/oc_metadata_manager.h · L221–221](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/master/object_cache/oc_metadata_manager.h#L221-L221)

```cpp
using TbbMetaTable = tbb::concurrent_hash_map<ImmutableString, ObjectMeta>;
```

**ds-b089 · 2833f598de7e** · [src/datasystem/master/object_cache/oc_metadata_manager.h · L1089–1102](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/master/object_cache/oc_metadata_manager.h#L1089-L1102)

```cpp
    // ===== MetaTable shard infrastructure =====
    static constexpr size_t kMetaTableShardCount = 64;

    struct MetaTableShard {
        std::shared_timed_mutex mutex;
        TbbMetaTable table;
    };

    std::array<MetaTableShard, kMetaTableShardCount> metaShards_;

    size_t GetShardIndex(const std::string& key) const
    {
        return std::hash<std::string>{}(key) % kMetaTableShardCount;
    }
```

**ds-b089 · 2833f598de7e** · [src/datasystem/protos/worker_object.proto · L349–361](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/protos/worker_object.proto#L349-L361)

```protobuf
message ObjectMetaPb {
  string object_key = 1;
  uint64 data_size = 2;
  uint64 version = 3; // version control
  // For the meaning of the value, see 'ObjectLifeState' enum class.
  uint32 life_state = 4;
  ConfigPb config = 5;
  string primary_address = 6;
  uint32 ttl_second = 7;
  ExistenceOptPb existence = 8;
  DeviceMetaInfoPb device_info = 9;
  bool is_recovered = 10;
}
```

| Master 保存的字段 | 用途 |
|---|---|
| `ImmutableString K → ObjectMeta` | 分片内的并发哈希表。键是租户隔离后的对象名，`meta.object_key` 在构造响应时可以从表键补回 |
| `meta.data_size/version/life_state` | 校验对象长度、对照创建版本、过滤不可用状态 |
| `meta.config/primary_address/ttl_second/existence` | 数据格式与存储属性、主位置、过期策略和存在性条件 |
| `meta.device_info/is_recovered` | 设备对象信息和恢复标志。本链使用主机二进制对象 |
| `locations[address] → AckState` | 可选位置的确认状态。Master 选出的地址尚不包含单边 READ 所需的注册描述 |
| `value / multiSetState / multiSetTimestamp` | 普通元数据的附加整数及批量写状态和时间。`value` 不存 KV 字节。查找时不会把未完成的批量写当作有效源 |

Master 内部按 `std::hash<string>(K)%64` 选分片，查 `metaShards_[shardIdx].table`。本次 `skip_add_location=true`，B089 取 `const_accessor`。查到 `PENDING` 也不交付。`SelectObjectLocation` 过滤请求方 A、未确认副本及待失效位置，返回候选地址。

**ds-b089 · 2833f598de7e** · [src/datasystem/master/object_cache/oc_metadata_manager.cpp · L1262–1275](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/master/object_cache/oc_metadata_manager.cpp#L1262-L1275)

```cpp
        auto getMetaInfo = [&](auto &accessor, QueryMetaInfoPb &info) {
            info.mutable_meta()->CopyFrom(accessor->second.meta);
            info.mutable_meta()->set_object_key(objectKey);
            info.set_address(SelectObjectLocation(objectKey, address, accessor->second.locations));
            VLOG(1) << "select object location is: " << info.address();
            info.set_single_copy(accessor->second.IsPrimaryWithoutCopy(accessor->second.meta.primary_address()));
        };
        QueryMetaInfoPb info;
        if (!FLAGS_enable_data_replication || req.skip_add_location()) {
            TbbMetaTable::const_accessor accessor;
            size_t shardIdx = GetShardIndex(objectKey);
            if (metaShards_[shardIdx].table.find(accessor, objectKey) && accessor->second.multiSetState != PENDING) {
                getMetaInfo(accessor, info);
            }
```

`infos` 逐项移入 `rsp.query_metas`。启用 URMA 且本批超过 128 个键时，B089 可以并行查表。A 依据 `meta.object_key` 关联结果，不能假定回复顺序等于请求顺序。见 `master/object_cache/oc_metadata_manager.cpp:1296–1348`。

**需要逐键复核。** B089 的 `MasterOCServiceImpl::QueryMeta` 保存管理器返回值后，函数末尾返回 `Status::OK()`。前面的验签和获取管理器仍可直接报错。A 的 `ConfirmKeys` 和下段 `missing` 检查防止把不完整的成功回复用作读授权。

### A 向 B 绑定对象，B 只回复授权描述

`BindNativeSources` 首选回复的 `address`，为空时尝试 `primary_address`。要求目标在远端，版本非零，键内长度等于目录长度。`read_offset=data_size,read_size=1` 是本协议的识别字段，接收端必须走 BIND 分支，不能按普通读访问页尾之后的字节。

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp · L286–308](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L286-L308)

```cpp
Status WorkerOcServiceGetImpl::BindNativeSources(const std::vector<std::string> &cold, native_read::Session &state)
{
    QueryMetadataFromMasterResult query;
    RETURN_IF_NOT_OK(QueryMetadataFromMaster(cold, 0, query, false, true, true));
    std::unordered_set<std::string> missing(cold.begin(), cold.end());
    std::map<std::string, BatchGetObjectRemoteReqPb> routes;
    for (const auto &info : query.queryMetas) {
        const auto &meta = info.meta();
        const auto &key = meta.object_key();
        const auto &address = info.address().empty() ? meta.primary_address() : info.address();
        CHECK_FAIL_RETURN_STATUS(missing.erase(key) && meta.version() && IndexedMemorySize(key) == meta.data_size()
                                     && meta.config().write_mode() == static_cast<uint32_t>(WriteMode::NONE_L2_CACHE)
                                     && !info.payload_indexs_size() && !address.empty()
                                     && address != localAddress_.ToString(),
                                 K_NOT_FOUND, "Native READ requires a remote immutable memory object");
        auto *item = routes[address].add_requests();
        item->set_object_key(key);
        item->set_version(meta.version());
        item->set_data_size(meta.data_size());
        item->set_read_offset(meta.data_size());
        item->set_read_size(1);
    }
    CHECK_FAIL_RETURN_STATUS(missing.empty(), K_NOT_FOUND, "Missing native read metadata");
```

A 为每个 B 保存独立会话 ID。`NativePeerRequest` 调用 `BatchGetObjectRemoteWrite` 发送 **RPC 请求**，回复只带描述符，数据面在稍后由 A 发起 READ。

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp · L258–284](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L258-L284)

```cpp
Status WorkerOcServiceGetImpl::NativePeerRequest(const std::string &address, const std::string &session,
                                                BatchGetObjectRemoteReqPb &batch, NativeReadReplyPb &reply)
{
    std::shared_ptr<WorkerRemoteWorkerOCApi> stub;
    RETURN_IF_NOT_OK(CreateRemoteWorkerApi(address, localAddress_, akSkManager_, stub));
    auto *control = batch.mutable_native_read();
    control->set_session(session);
    bool release = !batch.requests_size();
    control->set_operation(release ? NativeReadRequestPb::RELEASE : NativeReadRequestPb::BIND);
    if (release) {
        batch.add_requests()->set_read_size(1);
    }
    RETURN_IF_NOT_OK(GetLocalTransportInstanceId(*batch.mutable_urma_instance_id()));
    std::unique_ptr<ClientUnaryWriterReader<BatchGetObjectRemoteReqPb, BatchGetObjectRemoteRspPb>> rpc;
    RETURN_IF_NOT_OK(stub->BatchGetObjectRemote(&rpc));
    bool exposed = false;
    RETURN_IF_NOT_OK(stub->BatchGetObjectRemoteWrite(rpc, batch, exposed));
    BatchGetObjectRemoteRspPb rsp;
    std::vector<RpcMessage> payload;
    RETURN_IF_NOT_OK(rpc->Read(rsp));
    RETURN_IF_NOT_OK(rpc->ReceivePayload(payload));
    CHECK_FAIL_RETURN_STATUS(payload.empty() && rsp.has_native_read() && rsp.native_read().session() == session
                                 && rsp.native_read().grants_size() == (release ? 0 : batch.requests_size()),
                             K_NOT_SUPPORTED, "Remote Worker did not accept native read protocol");
    reply.Swap(rsp.mutable_native_read());
    return Status::OK();
}
```

B 的 `WorkerWorkerOCServiceImpl::BatchGetObjectRemote` 验签后调用 `PrepareBatchGetObjectRemoteReq → BatchGetObjectRemoteImpl`。普通远端 packed 和授权复用同一个服务入口，由 `has_native_read()` 分流。

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/worker_worker_oc_service_impl.cpp · L1114–1127](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/worker_worker_oc_service_impl.cpp#L1114-L1127)

```cpp
Status WorkerWorkerOCServiceImpl::BatchGetObjectRemoteImpl(BatchGetObjectRemoteReqPb &req,
                                                           BatchGetObjectRemoteRspPb &rsp,
                                                           std::vector<RpcMessage> &payload)
{
    if (req.has_native_read()) {
        CHECK_FAIL_RETURN_STATUS(ocClientWorkerSvc_->getProc_ != nullptr, K_NOT_READY, "Object service unavailable");
        return ocClientWorkerSvc_->getProc_->ApplyPeerReadLease(req, *rsp.mutable_native_read());
    }
    if (req.read_interval_counts_size()) {
        bool pending = false;
        auto rc = ReadPackedSources(req, rsp, payload, pending);
        if (rc.IsOk() || pending) {
            return rc;
        }
```

`ApplyPeerReadLease` 从请求提取 K 与目录版本，使用 A 的 URMA 实例身份标识调用方。直接 Client 的 BIND 则使用租户和注册客户端 ID。两条路径都进入 `Exports::Apply`。

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp · L237–256](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L237-L256)

```cpp
Status WorkerOcServiceGetImpl::ApplyPeerReadLease(const BatchGetObjectRemoteReqPb &req, NativeReadReplyPb &reply)
{
    CHECK_FAIL_RETURN_STATUS(req.requests_size() > 0 && req.requests_size() <= packed::MAX_RANGES
                                 && !req.urma_instance_id().empty() && !req.read_interval_counts_size(),
                             K_INVALID, "Invalid READ peer request");
    std::vector<std::string> keys;
    std::vector<uint64_t> versions;
    for (const auto &item : req.requests()) {
        if (req.native_read().operation() == NativeReadRequestPb::BIND) {
            CHECK_FAIL_RETURN_STATUS(item.version() && item.data_size()
                                         && item.data_size() == IndexedMemorySize(item.object_key())
                                         && item.read_offset() == item.data_size() && item.read_size() == 1,
                                     K_INVALID, "Invalid peer binding");
        }
        keys.push_back(item.object_key());
        versions.push_back(item.version());
    }
    return nativeExports_.Apply(*objectTable_, localAddress_, ShmEnable(), "worker/" + req.urma_instance_id(),
                                req.native_read(), keys, versions, reply);
}
```

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/object_kv.h · L42–52](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/object_kv.h#L42-L52)

```cpp
using SafeObjType = SafeObject<ObjectInterface>;
using ObjectTable = SafeTable<ImmutableString, ObjectInterface>;

struct ReadKey : public OffsetInfo {
    explicit ReadKey(const std::string &objectKey, uint64_t offset = 0, uint64_t size = 0)
        : OffsetInfo(offset, size), objectKey(objectKey)
    {
    }

    ReadKey(const std::string &objectKey, OffsetInfo offsetInfo) : OffsetInfo(offsetInfo), objectKey(objectKey)
    {
```

**ds-b089 · 2833f598de7e** · [src/datasystem/common/object_cache/safe_table.h · L47–51](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/common/object_cache/safe_table.h#L47-L51)

```cpp
template <typename KeyType, typename ObjType>
class SafeTable final {
public:
    using SafeObjType = SafeObject<ObjType>;
    using TbbTable = tbb::concurrent_hash_map<KeyType, std::shared_ptr<SafeObjType>>;
```

**ds-b089 · 2833f598de7e** · [src/datasystem/common/object_cache/safe_table.h · L258–263](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/common/object_cache/safe_table.h#L258-L263)

```cpp
    // A cache miss is expected when probing the local table before a remote read.
    std::shared_ptr<SafeObjType> FindIfPresent(const KeyType &key) const
    {
        typename TbbTable::const_accessor accessor;
        return tbbTable_.find(accessor, key) ? accessor->second : nullptr;
    }
```

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/packed_intervals.h · L124–129](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/packed_intervals.h#L124-L129)

```cpp
struct Source {
    std::shared_ptr<ShmGuard> guard;
    std::shared_ptr<ShmUnit> unit;
    uint64_t version = 0;
    uint64_t meta = 0;
};
```

Worker 的 `ObjectTable` 查 `K → shared_ptr<SafeObject<ObjectInterface>>`。`FindIfPresent` 取表项指针，随后对象本身仍需加锁检查。`Source.unit` 持有共享内存分配，`meta` 是该分配内的元数据字节数，`version` 是创建版本，`guard` 保持访问所需的资源。计算载荷起点时需跳过元数据，避免把 DS 头部当作 KV 首行。

B089 的 `packed::Pin` 经 `ObjectTable::FindIfPresent` 查本机对象，短持对象读锁并检查状态、大小及版本。代理模式要求版本匹配，直读使用本机对象当前版本。返回后由 `Source` 持有原分配和按配置取得的读闩。

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/packed_intervals.h · L131–160](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/packed_intervals.h#L131-L160)

```cpp
inline Status Pin(const std::shared_ptr<SafeObjType> &entry, const Group &group, uint64_t version, bool latch,
                  Source &source)
{
    CHECK_FAIL_RETURN_STATUS(entry, K_WORKER_PULL_OBJECT_NOT_FOUND, "Packed source not resident");
    RETURN_IF_NOT_OK(entry->TryRLock());
    Raii release([&entry] { entry->RUnlock(); });
    auto *object = entry->Get();
    CHECK_FAIL_RETURN_STATUS(object && !object->IsInvalid() && object->IsPublished() && object->IsBinary()
                                 && !object->stateInfo.IsCacheInvalid() && object->IsShmUnitExistsAndComplete()
                                 && object->modeInfo.GetWriteMode() == WriteMode::NONE_L2_CACHE
                                 && (!version || version == object->GetCreateTime())
                                 && object->GetDataSize() == group.objectSize,
                             K_WORKER_PULL_OBJECT_NOT_FOUND, "Invalid or stale packed source");
    source.version = object->GetCreateTime();
    source.meta = object->GetMetadataSize();
    source.unit = object->GetShmUnit();
    CHECK_FAIL_RETURN_STATUS(source.meta <= source.unit->size
                                 && object->GetDataSize() <= source.unit->size - source.meta,
                             K_INVALID, "Packed source outside allocation");
    source.guard = std::make_shared<ShmGuard>(source.unit, object->GetDataSize(), source.meta);
    if (latch) {
        RETURN_IF_NOT_OK(source.guard->TryRLatch());
    }
    return Status::OK();
}

inline Status Pin(ObjectTable &table, const std::string &key, const Group &group, uint64_t version, bool latch,
                  Source &source)
{
    return Pin(table.FindIfPresent(key), group, version, latch, source);
```

B 将源内存段、数据偏移、版本、大小和实例号装入 grant。会话表按整对象大小计费。通过预算与重复键检查后才合入会话。三段区间共用这份授权。

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/native_read_exports.h · L54–74](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/native_read_exports.h#L54-L74)

```cpp
        RETURN_IF_NOT_OK(GetLocalTransportInstanceId(instance));
        const uint64_t limit = uint64_t{ FLAGS_native_read_pool_mb } << 20;
        std::unordered_map<std::string, Pinned> additions;
        uint64_t extra = 0;
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto size = IndexedMemorySize(keys[i]);
            CHECK_FAIL_RETURN_STATUS(size && size <= limit - extra && !additions.count(keys[i]), K_INVALID,
                                     "Invalid or oversized immutable binding");
            auto &pin = additions[keys[i]];
            RETURN_IF_NOT_OK(packed::Pin(objects, keys[i], packed::Group{ 0, 1, size, size }, versions[i],
                                         latch, pin.source));
            auto &src = pin.source;
            auto &grant = pin.grant;
            grant.set_version(src.version);
            grant.set_size(size);
            grant.set_instance_id(instance);
            RETURN_IF_NOT_OK(FillRequestUrmaInfo(address, src.unit->GetPointer(), src.unit->GetOffset(),
                                                 src.meta, grant, src.unit->GetNumaId()));
            RETURN_IF_NOT_OK(CheckGrant(grant));
            extra += size;
        }
```

A 在返回路径按 BIND 请求次序逐一核对，写入 `state.bindings[K]`。下次读同对象的其他区间，整个目录查询和 BIND 分支均可跳过。

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp · L309–328](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L309-L328)

```cpp
    for (auto &[address, batch] : routes) {
        auto &id = state.peers[address];
        if (id.empty()) {
            id = GetBytesUuid();
        }
        NativeReadReplyPb reply;
        RETURN_IF_NOT_OK(NativePeerRequest(address, id, batch, reply));
        for (int i = 0; i < batch.requests_size(); ++i) {
            const auto &grant = reply.grants(i);
            RETURN_IF_NOT_OK(native_read::CheckGrant(grant));
            const auto &item = batch.requests(i);
            const auto &peer = grant.urma_info().request_address();
            CHECK_FAIL_RETURN_STATUS(grant.version() == item.version() && grant.size() == item.data_size()
                                         && HostPort(peer.host(), peer.port()).ToString() == address,
                                     K_INVALID, "Native read source changed");
            state.bindings.emplace(item.object_key(), grant);
        }
    }
    return Status::OK();
}
```

### 直读冷键和两种模式共用的 URMA 提交

`PullNativeRanges` 从推理进程的 `nativeReader_.bindings[k]` 取授权。冷键向已连接的 B 发一次 `Get(BIND)`，经前述 `GetPacked → HandleNativeRead → Exports::Apply` 返回。若指定 B 没有可读对象，直读不会自动重新选择其他副本。热键直接进入窗口分配。

**ds-b089 · 2833f598de7e** · [src/datasystem/client/object_cache/object_client_impl.cpp · L3185–3208](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/client/object_cache/object_client_impl.cpp#L3185-L3208)

```cpp
    std::vector<std::string> cold;
    std::vector<ReadParam> probes;
    for (const auto &key : keys) {
        if (!state.bindings.count(key)) {
            cold.emplace_back(key);
            probes.push_back({ key, 0, 1 });
        }
    }
    summary.set_hits(keys.size() - cold.size());
    summary.set_binds(cold.size());
    if (!cold.empty()) {
        auto start = native_read::Clock::now();
        GetRspPb rsp;
        uint32_t version = 0;
        RETURN_IF_NOT_OK(NativeReadRpc(NativeReadRequestPb::BIND, cold, probes, rsp, version));
        const auto &reply = rsp.native_read();
        CHECK_FAIL_RETURN_STATUS(static_cast<size_t>(reply.grants_size()) == cold.size(), K_INVALID,
                                 "Missing native READ grant");
        for (size_t i = 0; i < cold.size(); ++i) {
            RETURN_IF_NOT_OK(native_read::CheckGrant(reply.grants(i)));
            state.bindings.emplace(cold[i], reply.grants(i));
        }
        summary.set_bind_ns(native_read::Elapsed(start));
    }
```

Client 从注册池取得 `BufferHandle`。代理则由 A 的 `ReadNativeWindow` 分配 `ShmUnit`，按原顺序把相邻且来源实例一致的键分组。两者各自在本进程执行 `native_read::Execute → UrmaReadRanges`。只有尚未投递 WR、已确认排空且错误码为 `K_URMA_NEED_CONNECT` 时才允许刷新连接重试。

**ds-b089 · 2833f598de7e** · [src/datasystem/client/object_cache/object_client_impl.cpp · L3209–3235](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/client/object_cache/object_client_impl.cpp#L3209-L3235)

```cpp
    std::shared_ptr<UrmaManager::BufferHandle> slot;
    RETURN_IF_NOT_OK(manager.GetMemoryBufferHandle(slot, total));
    auto segment = manager.GetLocalSegmentInfo();
    window.data = static_cast<const uint8_t *>(slot->GetPointer());
    window.base = segment.first;
    window.length = segment.second;
    window.owner = slot;
    window.mapping = shared_from_this();
    auto submit = [&](const auto &spans, NativeReadStats &stats) {
        auto read = [&] {
            return UrmaReadRanges(spans, window.base, window.length, reinterpret_cast<uintptr_t>(window.data),
                                  total, stats, [] { return ApiDeadline::Instance().ApiRemainingUs() / 1000; });
        };
        auto rc = read();
        if (rc.GetCode() != K_URMA_NEED_CONNECT || stats.wrs || !stats.drained) {
            return rc;
        }
        const auto &addr = spans.front().remote.request_address();
        ++state.counters["refreshes"];
        RETURN_IF_NOT_OK(worker->RefreshNativeReadConnection(HostPort(addr.host(), addr.port()).ToString(),
                                                             spans.front().instanceId));
        stats = {};
        return read();
    };
    return native_read::Execute(state, ranges, [](const auto &r) -> const std::string & { return r.key; },
                                [](const auto &r) { return r.offset; }, [](const auto &r) { return r.size; },
                                total, window.owner, summary, submit);
```

`urma_read::Build` 把各区间换算成物理地址并按可用路径切分。`ReadWork::Prepare` 为每个片段设置一个源 SGE 和一个目的 SGE，通过 `next` 串联。`PostNativeReads` 对每条 WR 登记事件和 `user_ctx`，再投递整条链。三个区间不保证恰好三次提交。

**ds-b089 · 2833f598de7e** · [src/datasystem/common/rdma/urma_manager.cpp · L1571–1586](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/common/rdma/urma_manager.cpp#L1571-L1586)

```cpp
            sources[i].addr = piece.source;
            sources[i].len = piece.size;
            sources[i].tseg = remote;
            destinations[i].addr = piece.destination;
            destinations[i].len = piece.size;
            destinations[i].tseg = local;
            auto &wr = wrs[i];
            wr.opcode = URMA_OPC_READ;
            wr.flag.bs.complete_enable = 1;
            wr.rw.src = { .sge = &sources[i], .num_sge = 1 };
            wr.rw.dst = { .sge = &destinations[i], .num_sge = 1 };
            wr.next = i + 1 == count ? nullptr : &wrs[i + 1];
        }
        return Status::OK();
    }
};
```

**ds-b089 · 2833f598de7e** · [src/datasystem/common/rdma/urma_manager.cpp · L1642–1669](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/common/rdma/urma_manager.cpp#L1642-L1669)

```cpp
    for (; created < count; ++created) {
        auto &wr = work.wrs[created];
        wr.tjetty = target;
        wr.user_ctx = GenerateReqId();
        RETURN_IF_NOT_OK(CreateEvent(wr.user_ctx, connection, jetty, peer.address, pieces[created].size,
                                     UrmaEvent::OperationType::READ));
        out.keys[created] = wr.user_ctx;
    }
    urma_jfs_wr_t *bad = nullptr;
    ++posts;
    const auto code = ds_urma_post_jetty_send_wr(raw, work.wrs.data(), &bad);
    out.count = urma_read::Accepted(work.wrs.data(), count, bad, code == URMA_SUCCESS);
    CHECK_FAIL_RETURN_STATUS(code == URMA_SUCCESS && !bad, K_URMA_ERROR, "Native READ chain post failed");
    return Status::OK();
}

Status UrmaManager::WaitNativeReads(const urma_read::Submitted &submitted, const std::function<int64_t()> &remainingMs,
                                    uint64_t &completed)
{
    Status result;
    for (size_t i = 0; i < submitted.count; ++i) {
        auto rc = WaitToFinish(submitted.keys[i], remainingMs());
        if (rc.IsOk()) {
            ++completed;
        } else if (result.IsOk()) {
            result = rc;
        }
    }
```

完成线程 `PollJfcWait → CheckAndNotify` 用 `user_ctx` 查事件，提交线程 `WaitNativeReads → WaitToFinish` 逐项核对。代理读完成后 A 按组累加计数，登记一次输出 SHM 引用，写入 `GetRspPb.objects[0]`。Client 使用 `SetShmObjectBuffer → GetReadMapping` 获得本进程地址。直读直接持有本进程窗口。两种模式均在 GPU 消费后再释放输出。

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp · L387–412](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L387-L412)

```cpp
        NativeReadReplyPb part;
        RETURN_IF_NOT_OK(native_read::Execute(
            state, rows, [&](Range row) -> const std::string & { return keys[row.key]; },
            [&](Range row) { return req.read_offset_list(row.index); },
            [&](Range row) { return req.read_size_list(row.index); }, bytes, dest, part, submit));
        summary->set_bytes(summary->bytes() + part.bytes());
        summary->set_posts(summary->posts() + part.posts());
        summary->set_wrs(summary->wrs() + part.wrs());
        summary->set_rails(std::max(summary->rails(), part.rails()));
        summary->set_completed(summary->completed() + part.completed());
        summary->set_read_ns(summary->read_ns() + part.read_ns());
        pointer += bytes;
        begin = end;
    }
    dest->id = ShmKey::Intern(GetStringUuid());
    memoryRefTable_->AddShmUnit(ClientKey::Intern(req.client_id()), dest, req.request_timeout());
    auto *view = rsp.add_objects();
    view->set_store_fd(dest->GetFd());
    view->set_offset(dest->GetOffset());
    view->set_mmap_size(dest->GetMmapSize());
    view->set_shm_id(dest->GetId());
    view->set_data_size(total);
    view->set_metadata_size(meta);
    view->set_is_seal(true);
    return Status::OK();
}
```

### 普通本机 Get 和远端 packed 对照

| 入口 | A 上的实际分支 | 返回行为 |
|---|---|---|
| `GetReadOnlyBuffers`，整页 | `ObjectClientImpl::Get → GetBuffersFromWorker → Get → TryGetObjectFromLocal → RLockGetObjectFromMem` | 本机 SHM 可用时，`ReturnToClient` 返回对象映射信息。纯本机命中无需查目录，Client 仍需调用 Worker |
| `ReadIntervals`，普通偏移读 | `ObjectClientImpl::Read → GetBuffersFromWorker` 传入 `ReadParam` | 没有 `read_interval_counts`，不进入 `GetPacked` |
| `ReadPackedIntervals` | `GetPacked → LoadPacked` 先查 A 的对象表。命中后按区间复制到 `RpcMessage` | `SendPayload → SetNonShmObjectBuffer`。普通本地 packed 有 CPU 复制 |
| 普通 packed 在 A 缺失 | `ownerHints_->Find` 或查目录，`FetchPacked → BatchGetObjectRemote → ReadPackedSources` | URMA 可用时 B 向 A 的注册窗口写入，随后 A 向客户端返回 payload。未使用 URMA 时 B 返回 RPC 数据 |

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp · L529–551](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L529-L551)

```cpp
    for (int i = 0; i < req.object_keys_size(); ++i) {
        if (!allowHints && output[i].Size()) {
            continue;
        }
        const auto started = timestamp();
        if (auto entry = objectTable_->FindIfPresent(keys[i])) {
            packed::Source src;
            auto rc = packed::Pin(entry, groups[i], 0, ShmEnable(), src);
            if (rc.IsOk()) {
                RETURN_IF_NOT_OK(packed::Copy(src, groups[i], req.read_offset_list(), req.read_size_list(), output[i]));
                localNs += timestamp() - started;
                continue;
            }
            if (rc.GetCode() != K_WORKER_PULL_OBJECT_NOT_FOUND) {
                return rc;
            }
        }
        const auto probed = timestamp();
        localNs += probed - started;
        if (ownerHints_ && allowHints) {
            directory[i].info = ownerHints_->Find(keys[i], 0, groups[i].bytes);
            hintNs += timestamp() - probed;
        }
```

**ds-b089 · 2833f598de7e** · [src/datasystem/worker/object_cache/packed_intervals.h · L163–174](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/packed_intervals.h#L163-L174)

```cpp
template <typename Values>
Status Copy(const Source &source, const Group &group, const Values &offsets, const Values &sizes, RpcMessage &message)
{
    RETURN_IF_NOT_OK(message.AllocMem(group.bytes));
    auto *dst = static_cast<uint8_t *>(message.Data());
    auto *src = static_cast<const uint8_t *>(source.unit->GetPointer()) + source.meta;
    for (int p = group.first; p < group.first + group.count; ++p) {
        std::memcpy(dst, src + offsets[p], sizes[p]);
        dst += sizes[p];
    }
    return Status::OK();
}
```

### 主线中影响读路径的差异

主线冷键调用改成四参数，末项仅表示 `skipAddLocation`。路由由 `MetadataRouteResolver::GroupOwners` 分组，见主线 `worker/object_cache/service/worker_oc_service_get_impl.cpp:3253–3271`。调用方仍用 `missing` 检查各键，另排除追加对象。

**ds-mainline · 27b504399e37** · [src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp · L492–514](https://github.com/bitianyuan123/yuanrong-datasystem/blob/27b504399e37dd788a9b580ed12797e9794f0af2/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L492-L514)

```cpp
Status WorkerOcServiceGetImpl::BindNativeSources(const std::vector<std::string> &cold, native_read::Session &state)
{
    QueryMetadataFromMasterResult query;
    RETURN_IF_NOT_OK(QueryMetadataFromMaster(cold, 0, query, true));
    std::unordered_set<std::string> missing(cold.begin(), cold.end());
    std::map<std::string, BatchGetObjectRemoteReqPb> routes;
    for (const auto &info : query.queryMetas) {
        const auto &meta = info.meta();
        const auto &key = meta.object_key();
        const auto &address = info.address().empty() ? meta.primary_address() : info.address();
        CHECK_FAIL_RETURN_STATUS(missing.erase(key) && meta.version() && IndexedMemorySize(key) == meta.data_size()
                                     && meta.config().write_mode() == static_cast<uint32_t>(WriteMode::NONE_L2_CACHE)
                                     && !info.payload_indexs_size() && !address.empty()
                                     && address != localAddress_.ToString() && !meta.is_append(),
                                 K_NOT_FOUND, "Native READ requires a remote immutable memory object");
        auto *item = routes[address].add_requests();
        item->set_object_key(key);
        item->set_version(meta.version());
        item->set_data_size(meta.data_size());
        item->set_read_offset(meta.data_size());
        item->set_read_size(1);
    }
    CHECK_FAIL_RETURN_STATUS(missing.empty(), K_NOT_FOUND, "Missing native read metadata");
```

主线 `QueryMetaFromMetaTable` 使用独占 accessor，跳过登记时也取得该锁。逐项查表与 B089 大批并行实现的并发度不同，不能直接沿用其时延数据。B 的 `Pin` 改用 `table.Get`，同样拒绝追加对象，见主线 `worker/object_cache/packed_intervals.h:128–142`。

**ds-mainline · 27b504399e37** · [src/datasystem/master/object_cache/oc_metadata_manager.cpp · L1480–1508](https://github.com/bitianyuan123/yuanrong-datasystem/blob/27b504399e37dd788a9b580ed12797e9794f0af2/src/datasystem/master/object_cache/oc_metadata_manager.cpp#L1480-L1508)

```cpp
        QueryMetaInfoPb info;
        TbbMetaTable::accessor accessor;
        size_t shardIdx = GetShardIndex(objectKey);
        if (metaShards_[shardIdx].table.find(accessor, objectKey) && accessor->second.multiSetState != PENDING) {
            getMetaInfo(accessor, info);
            // A metadata-only reader needs the provider's address, not an inline copy of its bytes.
            if (!req.skip_add_location() && !info.meta().is_append()) {
                TryGetObjectData(objectKey, accessor, payloadSize, info, payloads);
                // Existing ACK locations are ready, and existing UNACK locations already track an in-flight fetch.
                const auto location = accessor->second.locations.find(address);
                if (location == accessor->second.locations.end()) {
                    accessor->second.locations[address] = AckState::UNACK;
                    RETURN_IF_NOT_OK(objectStore_->AddObjectLocation(objectKey, address));
                } else {
                    info.set_requester_location_acked(location->second == AckState::ACK);
                }
            }
        }
        if (!info.meta().object_key().empty()) {
            infos.emplace_back(std::move(info));
            return Status::OK();
        }
        notExistObjectKeys.emplace_back(objectKey);
        return Status::OK();
    };

    for (const auto &objectKey : objectKeys) {
        func(objectKey, infos, notExistObjectKeys);
    }
```

## 新行何时可见，第 128 步后如何回收

### 行镜像和整页移动是两个入口

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py · L830–859](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L830-L859)

```python
    def _enqueue_layer_mirror(self, layer_index: int) -> None:
        handle = self.cache_handles[layer_index]
        if not self._in_step or not handle.forward.host_mirror_required:
            return
        if layer_index in self._per_layer_mirrored:
            raise RuntimeError(f"HiSparse layer {layer_index} mirrored twice.")
        state = self._slot_mapping_staging
        if state is not None and state.num_tokens:
            # The staging stream waited on the compute stream before the
            # forward launched, so this only drains pre-forward work that is
            # already queued ahead of the layer kernels: no GPU bubble.
            state.event.synchronize()
            self._resolve_row_mirrors(state)
        self._per_layer_mirrored.add(layer_index)
        next_layer = layer_index + 1
        if (
            next_layer < len(self.cache_handles)
            and self.cache_handles[next_layer].runtime.device_group_index
            == handle.runtime.device_group_index
        ):
            return
        ready_event = self._layer_ready_events[layer_index]
        ready_event.record()
        pending_layers = tuple(
            sorted(self._per_layer_mirrored - self._submitted_mirror_layers)
        )
        self._enqueue_row_dma(
            pending_layers,
            ready_event=ready_event,
        )
```

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py · L1067–1084](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L1067-L1084)

```python
            if self._per_layer_mirrored and self._per_layer_mirrored != expected_layers:
                raise RuntimeError(
                    "HiSparse per-layer DMA did not mirror every active layer: "
                    f"expected {sorted(expected_layers)}, got "
                    f"{sorted(self._per_layer_mirrored)}."
                )
            pending_layers = tuple(
                sorted(expected_layers - self._submitted_mirror_layers)
            )
            if pending_layers:
                self._enqueue_row_dma(pending_layers, ready_event=ready_event)
                self._submitted_mirror_layers.update(pending_layers)
        assert forward.req_id_per_token is not None
        self._invalidate_written_slots(
            [handle.runtime for _, handle in active if handle.runtime.is_group_leader],
            dst_slots[:num_rows],
            forward.req_id_per_token[:num_rows],
        )
```

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py · L1086–1104](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L1086-L1104)

```python
    def _finish_mirror_phase(self, ready_event: torch.Event | None = None) -> None:
        state = self._slot_mapping_staging
        if state is not None and state.num_tokens:
            # Measured free: blocking here costs no throughput (26.7 vs 27.6
            # gen tok/s) and lets every step mirror exactly the written rows.
            state.event.synchronize()
            self._resolve_row_mirrors(state)
        self._enqueue_host_mirror(ready_event)
        self._clear_forward_mirror_state()
        self._in_step = False

    def finish_forward(self) -> None:
        compute_stream = torch.accelerator.current_stream()
        self._forward_ready_event.record()
        self._finish_mirror_phase(self._forward_ready_event)
        if self.prefix is not None:
            with self.prefix.guard:
                self.prefix.flush()
        self._in_step = False
```

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py · L762–786](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L762-L786)

```python
    def _enqueue_row_dma(
        self, layer_indices: Sequence[int], ready_event: torch.Event | None = None
    ) -> None:
        if (
            not layer_indices
            or not self._row_mirror_num_rows
            or not self.is_host_writer
        ):
            return
        mirrors = self._row_mirrors
        if self.external_sources:
            stream = torch.cuda.current_stream()
            if ready_event is not None:
                stream.wait_event(ready_event)
            for index in layer_indices:
                group = self.cache_handles[index].runtime.device_group_index
                self.external_sources[index].mirror(
                    self.device_caches[index],
                    (
                        (m.source_starts[group], m.destination_start, m.num_rows)
                        for m in mirrors
                    ),
                    stream,
                )
            return
```

`_enqueue_layer_mirror` 可提前送交已就绪的层。`finish_forward → _finish_mirror_phase → _enqueue_host_mirror` 处理余下工作。被选为写者的 Worker 根据 `m.source_starts[group]`、`m.destination_start`、`m.num_rows` 组装行段。设备源行取决于本层设备组。目的行是 **源池内** 的位置，与补行目标 `d` 无关。`finish_forward` 还会调 `prefix.flush`，无待发布命令时直接返回。

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py · L939–965](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L939-L965)

```python
    def _submit_transfers(self, transfers: list[HiSparsePageTransfer]) -> None:
        if self.cache_handles[0].runtime.eager_host_mirror:
            self._record_transfer_completion(transfers)
        else:
            self._enqueue_transfers(transfers)

    def _transfer_external_pages(
        self, transfers: list[HiSparsePageTransfer], *, restore: bool
    ) -> None:
        stream = torch.cuda.current_stream()
        size = self.kernel_block_size
        for index, source in enumerate(self.external_sources):
            group = self.cache_handles[index].runtime.device_group_index
            device_cache = self.device_caches[index]
            for transfer in transfers:
                src = transfer.host_block_id * size
                dst = transfer.device_block_ids[group] * size
                if restore:
                    source.gather(
                        device_cache,
                        ((src + i, dst + i) for i in range(size)),
                        stream,
                        require_valid=False,
                    )
                else:
                    source.mirror(device_cache, [(dst, src, size)], stream)
        self._record_transfer_completion(transfers, stream=stream)
```

另一路按整块搬移。`restore=True` 读源页至设备常规块，反向时整块 `mirror`。这解释了为何既能在代码里看到整块，也能看到逐行更新。推理实际执行哪种由 `eager_host_mirror`、调度传输和当前行映射决定。

### 追加一行，哪一行代码改了页表

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L105–125](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L105-L125)

```python
    def mirror(self, source, runs, stream=None):
        check_host_io(source)
        self.guard.poll_seals()
        changes = defaultdict(dict)
        for src, dst, count_rows in runs:
            if (
                count_rows < 0
                or src < 0
                or src + count_rows > source.shape[0] * source.shape[1]
            ):
                raise IndexError("HiSparse mirror source is out of range")
            for i in range(count_rows):
                block, row = divmod(dst + i, self.page_rows)
                self._check_page(block)
                if changes[block].setdefault(row, src + i) != src + i:
                    raise ValueError(
                        "Different resident rows target the same source slot"
                    )
        layout = self._tensor_layout(source)
        if changes:
            self._write(changes, self._raw(source), layout, stream)
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L127–152](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L127-L152)

```python
    def _write(self, changes, raw, layout, stream):
        from hisparse_onload import DrainError
        from hisparse_onload.private_tail import PrivateTail

        pending = {}

        def entries():
            for block, rows in changes.items():
                base = self.pages.get(block) if len(rows) < self.page_rows else None
                written = 0
                for row in rows:
                    written |= 1 << row
                valid = written | (base.valid if base else 0)
                append_only = (
                    base is not None
                    and base.users == 1
                    and isinstance(base.ref, PrivateTail)
                    and not base.valid & written
                )
                defer = (
                    append_only
                    and valid == self.full_mask
                    and self.guard.writes.seals.accepts(base.ref)
                )
                if append_only and valid != self.full_mask:
                    writer, owner = base.transfer, None
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L153–178](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L153-L178)

```python
                else:
                    owner = self.public.store.private_request()
                    try:
                        writer = self.public.for_store(owner.store)
                    except BaseException:
                        owner.close()
                        raise
                pairs = [(src, dst) for dst, src in rows.items()]
                op_id = f"{self.writer_id}-{next(self.sequence)}"
                pending[block] = writer, valid, owner, op_id if defer else None
                args = (op_id, raw, layout, self.layout, pairs, self.page_bytes)
                options = dict(
                    stream=stream,
                    base_ref=base.ref if base else None,
                    base_store=base.transfer.store if base else None,
                )
                if defer:
                    options.update(
                        tail_valid=valid, tail_exclusive=True, defer_seal=True
                    )
                elif valid != self.full_mask and getattr(writer, "tail_pool", None):
                    options.update(
                        tail_valid=valid,
                        tail_exclusive=base is not None and base.users == 1,
                    )
                yield block, writer, args, options
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L180–199](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L180-L199)

```python
        try:
            with self.guard:
                if len(changes) == 1:
                    block, writer, args, options = next(entries())
                    refs = {block: writer.write(*args, **options)}
                else:
                    refs = self.guard.writes.write_entries(
                        self.public, entries(), self.page_bytes
                    )
        except DrainError:
            self.guard.undrained = pending
            raise
        except BaseException:
            from contextlib import ExitStack

            with ExitStack() as cleanup:
                for _, _, owner, _ in pending.values():
                    if owner is not None:
                        cleanup.callback(owner.close)
            raise
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L201–221](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L201-L221)

```python
        # Publish the new pages together before retiring any shared CoW bases.
        previous, completed = [], []
        for block, (writer, valid, owner, seal_id) in pending.items():
            if owner is None:
                page = self.pages[block]
                page.ref, page.valid = refs[block], valid
                continue
            if block in self.pages:
                previous.append(self.pages[block])
            page = Page(refs[block], writer, valid, owner=owner, users=1)
            self.pages[block] = page
            if seal_id is not None:
                completed.append((page, seal_id))
        for page in previous:
            self._retire(page)
        for page, op_id in completed:
            self.guard.writes.seals.submit(
                page.ref, op_id, lambda ref, page=page: setattr(page, "ref", ref)
            )
        if previous:
            self.retry_releases()
```

以 D 的首步为例，`dst=9×64+22=598`。`changes[9][22]` 保存本次设备源行。将旧 `valid` 与 `1<<22` 取并集，得到 `0x7fffff`。这里还只是 `pending` 内的计划。普通路径在 `writer.write` 返回后才构造 `Page`、替换 `pages[9]` 并退役旧引用。

| 操作 | 改动位置 | 谁能观察到 |
|---|---|---|
| `begin_write / write_blocks` | 预留窗口，设备行写入本机可写视图 | 正在执行写入的调用者。完成前不得提交或复用 |
| `commit / query_commit` | DS 对象和确认状态 | 获得该作用域内有效 `ObjectRef` 的使用者。提交不等于发布公共清单 |
| `_write` 安装新版 | `pages[block]` 或独占尾页的 `ref,valid` | 本执行进程后续的行读取 |
| `seals.submit` | 对允许延迟封页的独占尾页，先保留本机页。确认后回调替换 `page.ref` | 封页前不得向其他请求宣称这个尾页已经持久或公开 |
| `candidate.publish` | 另行建立带依赖的完整 prompt 单位清单 | 使用兼容模型、相同前文和权限的其他请求 |

```mermaid
sequenceDiagram
    participant W as ConnectorWorker
    participant L as SourceLayer
    participant T as PageTransfer
    participant S as HiSparseStore
    W->>L: mirror(device, runs, stream)
    L->>L: _write → pending[9]
    L->>T: write(op_id, pairs, base_ref)
    T->>S: begin_write(op_id, size)
    S-->>T: WriteLease.view
    T->>T: write_blocks → done.wait()
    T->>S: commit(write)
    S-->>T: ObjectRef
    T-->>L: refs[9]
    L->>L: pages[9] = Page(..., valid, ...)
    L->>L: _retire(previous)
```

图示普通写确认。`begin_write` 在 SDK 内预留本机窗口。DS 的写入、确认、失败重查分别在相应调用点发生，不能给图中每个箭头都计一次 RPC。

### 请求结束与块的寿命

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L290–299](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L290-L299)

```python
    def clone(self, copies):
        snapshots = []
        for src, dst in copies:
            self._check_page(dst)
            snapshots.append((dst, self.pages[src]))
        for _, page in snapshots:
            page.users += 1
        for dst, page in snapshots:
            self._replace(dst, page)
            self._drop(page)
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L237–258](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L237-L258)

```python
    def _retire(self, page):
        page.users -= 1
        if page.users == 0:
            self.retired.append(page)

    def _drop(self, page):
        self._retire(page)
        if not page.users:
            self.retry_releases()

    def _replace(self, block: int, page: Page | None) -> None:
        previous = self.pages.get(block)
        if page is not None:
            page.users += 1
            self.pages[block] = page
        else:
            self.pages.pop(block, None)
        if previous is not None:
            self._drop(previous)

    def release(self, block):
        self._replace(block, None)
```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_source.py · L223–235](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py#L223-L235)

```python
    def retry_releases(self, *, drained=False):
        while self.retired:
            page = self.retired[-1]
            if page.owner is not None:
                if not drained and getattr(page.ref, "complete", False):
                    self.guard.poll_seals(drain=True)
                discard_cache = getattr(page.transfer, "discard_host_cache", None)
                if discard_cache is not None:
                    discard_cache()
                page.owner.close()
            else:
                page.binding.drop()
            self.retired.pop()
```

**vllm · 2aa0802ddf40** · [vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py · L553–558](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L553-L558)

```python
    def _release_source_blocks(self, block_ids: tuple[int, ...]) -> None:
        for source in self.external_sources:
            source.retry_releases()
            for block in block_ids:
                source.release(block)

```

**vllm · 2aa0802ddf40** · [vllm/v1/hisparse/external_prefix.py · L226–231](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L226-L231)

```python
    def finish(self, req_id):
        self.sent_pages.pop(req_id, None)
        self.keys.pop(req_id, None)
        self.failed.discard(req_id)
        self.matches.pop(req_id, None)
        self.loads.pop(req_id, None)
```

本机 CoW 先固定要复制的 `Page`，再让目标块指向该对象，避免互相覆盖。后续写入会检查独占条件。`released_sources` 表达的是块回收，不能在请求结束时无条件删除所有共享块。`users==0` 进入待释放集合，私有作用域关闭前先处理尾页和缓存，公共页由 `binding.drop` 归还逻辑引用。本次 `ReadLease`、B 固定的物理源、公共清单的可见期各有独立的终止条件。

## 实测对象、断言和 128 步记录

### 实际返回的 JSON

以下是本次开发机输出中的对象与计数，取自 B089、`worker` 模式。`manifest` 是从模拟端点内实际保存的 JSON 解码所得，其余是采集程序追加的观察字段。`PrefixPage` 由执行端输入转成字典。`manifest_key` 与 `shards[role].key` 取值不同。`op_id` 含本次随机尝试 ID，重跑会变化。

```json
{
  "scheduler_match_calls": {
    "size": 1,
    "size_keys": 3,
    "get": 1
  },
  "match": [
    192,
    true
  ],
  "worker_load_calls": {
    "size": 4,
    "size_keys": 12,
    "read": 1,
    "payload": 1536,
    "get": 1,
    "inc": 3
  },
  "PrefixPage": {
    "key": "fb1076092ebe13a39ba302e1a67aa6f65d44bdaa55f70604eddf52606a85cba1",
    "source_blocks": [
      17
    ],
    "index_blocks": [
      43
    ],
    "request_id": "D",
    "position": 2,
    "verify_only": false
  },
  "manifest_key": "hs1.30d92700e7bb512573fb6304072f55e29346e65503f4b199e621c2187bbf1b5a.m.manifest.e604ac9ade2bcbc5df1b8bdab1307dee66e14ac040d483f199dee3490762a8aa",
  "manifest": {
    "page": "fb1076092ebe13a39ba302e1a67aa6f65d44bdaa55f70604eddf52606a85cba1",
    "shards": {
      "index/I/0": {
        "digest": "14925991e068ac1cd3998ea3acf3df954db780220ba26202f5894905a20cf315",
        "durable": false,
        "key": "hs1.30d92700e7bb512573fb6304072f55e29346e65503f4b199e621c2187bbf1b5a.m.data3.0285e7548f8eaa14a9469f573e1a7ddccb8856cf8aba5170acaafa005f9f2da5.512.14925991e068ac1cd3998ea3acf3df954db780220ba26202f5894905a20cf315",
        "op_id": "prefix-shard/e604ac9ade2bcbc5df1b8bdab1307dee66e14ac040d483f199dee3490762a8aa/e0f61a06e2f94b3cb88299a5024e75e4/dfc531afa403220e4393b3fdbf87563123e4a03211817df8b1eae422d8234a8c",
        "size": 512
      },
      "source/L/0": {
        "digest": "d42025191cf9e88501b4362dc771b6119a69a934dda2bda630329397db1a91f9",
        "durable": false,
        "key": "hs1.30d92700e7bb512573fb6304072f55e29346e65503f4b199e621c2187bbf1b5a.m.data3.ed46a6fcc80b4c456ec9574c88a4f3d5ae950d0807d07a73165506294cbee1bc.37376.d42025191cf9e88501b4362dc771b6119a69a934dda2bda630329397db1a91f9",
        "op_id": "prefix-shard/e604ac9ade2bcbc5df1b8bdab1307dee66e14ac040d483f199dee3490762a8aa/e0f61a06e2f94b3cb88299a5024e75e4/91a0fc1d5e1a6b9cb4b8bed7b432f28c26fa3c441a79e9cb16a08f8d006ac2e2",
        "size": 37376
      }
    },
    "type": "manifest"
  },
  "ranges": [
    [
      25112,
      584
    ],
    [
      26864,
      584
    ],
    [
      31536,
      1168
    ]
  ],
  "offset": 584,
  "lease_bytes": 2336,
  "row_digest": "28ad4d63c69790372ea21030c72f8b67379bad8155f2d249e0c01911656bb719",
  "valid": "0xffffffffffffffff",
  "hot_slot": 65
}
```

调度匹配执行一次大小查询，覆盖三个清单键，再调用一次 Get。执行端导入另有四次大小查询，合计 12 个键次、一次 Get、三次增引用和一次 1,536 B 的索引批读取。计数来自模拟客户端，执行端和调度端的调用不能合并成“一次 resolve”。判定 RPC 必须继续跟到 C++ 和实际部署方式。

### 调度端和执行端的实测调用次序

按函数进入顺序筛选。`Trace` 对应模拟端点，`scheduler_match` 和 `worker_load` 是独立作用域。完整记录保存在 `source-instance.json` 中。没有列入过滤名单的辅助方法仍然可能被调用。

```json
{
  "scheduler_match": [
    "external_prefix.py:156 PrefixScheduler.match",
    "external_prefix.py:142 PrefixScheduler._keys",
    "external_prefix.py:100 PrefixLayout.keys",
    "external_prefix.py:176 PrefixScheduler.matched_pages",
    "hisparse.py:1982 HiSparseStore.resolve",
    "hisparse.py:1946 HiSparseStore._resolve_unique",
    "hisparse.py:1502 HiSparseStore._read_records",
    "hisparse.py:1497 HiSparseStore._present",
    "capture_import.py:48 Trace.query_object_sizes",
    "capture_import.py:44 Trace.get",
    "hisparse.py:1850 HiSparseStore._manifest_refs",
    "hisparse.py:1850 HiSparseStore._manifest_refs",
    "hisparse.py:1850 HiSparseStore._manifest_refs"
  ],
  "worker_load": [
    "external_prefix.py:437 PrefixWorker._load_request",
    "hisparse.py:1989 HiSparseStore.resolve_snapshot",
    "hisparse.py:1946 HiSparseStore._resolve_unique",
    "hisparse.py:1502 HiSparseStore._read_records",
    "hisparse.py:1497 HiSparseStore._present",
    "capture_import.py:48 Trace.query_object_sizes",
    "capture_import.py:44 Trace.get",
    "hisparse.py:1850 HiSparseStore._manifest_refs",
    "hisparse.py:1850 HiSparseStore._manifest_refs",
    "hisparse.py:1850 HiSparseStore._manifest_refs",
    "prefix_snapshot.py:27 PrefixLookup.retain",
    "hisparse.py:1056 _ResolvedPages.retain",
    "hisparse.py:2017 HiSparseStore._retain_shards",
    "hisparse.py:2030 HiSparseStore._hold_keys",
    "hisparse.py:1497 HiSparseStore._present",
    "capture_import.py:48 Trace.query_object_sizes",
    "prefix_snapshot.py:27 PrefixLookup.retain",
    "hisparse.py:1056 _ResolvedPages.retain",
    "hisparse.py:2017 HiSparseStore._retain_shards",
    "hisparse.py:2030 HiSparseStore._hold_keys",
    "hisparse.py:1497 HiSparseStore._present",
    "capture_import.py:48 Trace.query_object_sizes",
    "prefix_snapshot.py:27 PrefixLookup.retain",
    "hisparse.py:1056 _ResolvedPages.retain",
    "hisparse.py:2017 HiSparseStore._retain_shards",
    "hisparse.py:2030 HiSparseStore._hold_keys",
    "hisparse.py:1497 HiSparseStore._present",
    "capture_import.py:48 Trace.query_object_sizes",
    "bridge.py:788 PageTransfer.gather_batch",
    "bridge.py:895 PageTransfer._gather_selected",
    "sparse_reads.py:264 acquire_staged",
    "sparse_reads.py:241 _fetch",
    "hisparse.py:742 _ReadPool.acquire_batch",
    "hisparse.py:2070 HiSparseStore._native_batch",
    "capture_import.py:56 Trace.native_read_intervals",
    "bridge.py:931 PageTransfer._copy_leases",
    "bridge.py:957 PageTransfer._copy_group",
    "bridge.py:481 PageTransfer._copy_read",
    "ops.py:517 gather_rows",
    "ops.py:345 _submit",
    "bridge.py:481 PageTransfer._copy_read",
    "ops.py:517 gather_rows",
    "ops.py:345 _submit",
    "bridge.py:481 PageTransfer._copy_read",
    "ops.py:517 gather_rows",
    "ops.py:345 _submit",
    "external_prefix.py:353 PrefixWorker._bind_sources",
    "external_source.py:272 SourceLayer.bind_public",
    "external_prefix.py:353 PrefixWorker._bind_sources",
    "external_source.py:272 SourceLayer.bind_public",
    "external_prefix.py:353 PrefixWorker._bind_sources",
    "external_source.py:272 SourceLayer.bind_public"
  ]
}
```

### 如何验证页键、字节与目标行确实相同

**本次回放** · capture_chain.py · L25–38

```python
    def load(worker, req_id, pages):
        store = worker.transfer.store
        client = store._reader
        start = client.calls.copy()
        with profile_calls(result, "worker_load"):
            load_request(worker, req_id, pages)
        result["worker_load_calls"] = dict(client.calls - start)
        page = pages[2]
        assert req_id == "D" and page.source_blocks == (17,)
        key = store._key("manifest", page.key)
        result["PrefixPage"] = asdict(page)
        result["manifest_key"] = key
        result["manifest"] = json.loads(client.objects[key])
        assert result["manifest"]["page"] == page.key
```

**本次回放** · capture_chain.py · L40–54

```python
    def copy(tx, leases, items, *args, **kwargs):
        for lease, item in zip(leases, items, strict=True):
            ref, _, source, _, pairs = item
            if not any(tuple(p) == (46, 65) for p in pairs) or "offset" in result:
                continue
            assert ref.key == result["manifest"]["shards"]["source/L/0"]["key"]
            offset = source.mapping.offset(46 * c.WIDTH, c.WIDTH)
            assert offset == c.WIDTH
            result["ranges"] = lease.ranges
            result["offset"] = offset
            result["lease_bytes"] = lease.view.nbytes
            row = bytes(lease.view[offset : offset + c.WIDTH])
            assert row == bytes(tx.store._reader.objects[ref.key][26864:27448])
            result["row_digest"] = hashlib.sha256(row).hexdigest()
        return copy_leases(tx, leases, items, *args, **kwargs)
```

**本次回放** · capture_chain.py · L56–68

```python
    def read(layer, destination, pairs, *args, **kwargs):
        if "manifest" not in result or "first_gather" in result:
            return gather(layer, destination, pairs, *args, **kwargs)
        with profile_calls(result, "first_gather"):
            result_value = gather(layer, destination, pairs, *args, **kwargs)
        if "row_digest" in result and "hot_slot" not in result:
            page = layer.pages[17]
            assert page.ref.key == result["manifest"]["shards"]["source/L/0"]["key"]
            result["valid"] = hex(page.valid)
            result["hot_slot"] = 65
            row = bytes(destination.view(-1, c.WIDTH)[65].tolist())
            assert result["row_digest"] == hashlib.sha256(row).hexdigest()
        return result_value
```

读取期间，检查 `PrefixPage.key == manifest.page`，再比较 `Page.ref.key` 和清单里的 `source/L/0.key`。在租约释放前核对原始对象偏移 26,864 和紧凑偏移 584 上的行字节。复制完成后用同一行摘要检查槽 65。`capture_import.py` 还对每一步每个选中目标行逐字节比较。这里为验证计算的 `row_digest` 不是生产 SDK 每读一行都会执行的工作。

### P 的私有尾页无法由 D 直接发现

**本次回放** · capture_import.py · L89–111

```python
    prod, p, src_idx = make_worker()
    dest, d, dst_idx = make_worker()
    control = PrefixScheduler(store("off"), layout)
    try:
        # Construct a completed prefill at the producer with independent block IDs.
        ids = ((2, 4, 6, 8), (1, 2, 3, 4))
        for q, block in enumerate(ids[0]):
            p.mirror(data, [(q * U, block * U, min(U, LENGTH - q * U))])
            src_idx[ids[1][q]].fill_(q + 11)
        control.manager = SimpleNamespace(get_block_ids=lambda _: ids)
        request = Request("P", prompt, SamplingParams(max_tokens=1), None)
        _, prod.pending = control.commands({"P": request}, [("P", 0, LENGTH)])
        assert len(prod.pending) == 3
        prod.flush()
        assert prod.verified_pages == {"P": 3} and p.pages[8].valid == (1 << 22) - 1
        private_key = p.pages[8].ref.key
        control.finish("P")

        request = Request("D", prompt, SamplingParams(max_tokens=STEPS), None)
        assert control.match(request, 0) == (192, True)
        control.allocate(
            request, SimpleNamespace(get_block_ids=lambda: (SRC, IDX)), 192
        )
```

**本次回放** · capture_import.py · L112–139

```python
        loads, _ = control.commands({"D": request}, [])
        dest.load(loads)
        assert dest.drain() == ({"D"}, set()) and dest.verified_pages == {"D": 3}
        assert set(d.pages) == set(SRC[:3])
        for q in range(3):
            assert d.pages[SRC[q]].ref == p.pages[ids[0][q]].ref
            assert torch.equal(dst_idx[IDX[q]], src_idx[ids[1][q]])
        assert private_key in a.objects and all(
            x.ref.key != private_key for x in d.pages.values()
        )
        hot = torch.zeros((3, U, WIDTH), dtype=torch.uint8)
        try:
            d.gather(hot, [(9 * U, 64)])
        except KeyError as exc:
            assert exc.args == (9,)
        else:
            raise AssertionError("An unpublished tail was imported")
        # Only the source rows used by this example are replayed, no PD handoff.
        d.mirror(data, [(192, 9 * U, 22)])
        assert d.pages[9].ref.key != private_key
        try:
            d.gather(hot, [(9 * U + 22, 64)])
        except ValueError as exc:
            assert "unwritten" in str(exc)
        else:
            raise AssertionError("Unwritten row was readable")
        p.close()
        assert private_key not in a.objects
```

P 的私有对象在模拟存储中存在，D 当时只有三个绑定。直接读块 9 抛 `KeyError`，D 用预先生成的字节补齐后才能读 22 行，再越界读一行触发 `ValueError`。关闭 P 后旧私有对象消失，D 仍可完成自己的 128 步。这个测试验证了可发现性和本机有效位，没有部署跨机 P/D，也没有执行模型重算。

**私有交接能力的边界**　DS SDK 另有按 ticket 交接私有作用域的接口。`seal_handoff` 接收明确的角色集合与元数据，`claim_handoff` 需要票据和认领方标识。它们并未接入本文的 vLLM `PrefixScheduler.match → PrefixWorker.load` 调用链。不能把 SDK 有接口推断成该连接器能自动恢复私有尾页。

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2949–2967](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2949-L2967)

```python
    def seal_handoff(self, ticket, shards, metadata):
        """Freeze the source owner and publish an immutable private snapshot."""
        ticket_hash = _identifier(ticket)
        store = self.store
        parent = store._parent
        if not isinstance(metadata, dict) or not isinstance(shards, Mapping):
            raise TypeError("handoff requires JSON metadata and a shard mapping")
        refs = {}
        for role, ref in shards.items():
            _identifier(role)
            store._check_ref(ref)
            refs[role] = ref.to_dict()
        record = {"source": store._source_scope, "shards": refs, "metadata": metadata}
        payload = _encode(record)
        reservation = {"source": store._source_scope, "digest": _digest(payload)}
        with store._lock:
            if store._closed or store._sealed_ticket not in (None, ticket_hash):
                raise CommitConflict("source already retired or sealed for a different ticket")
            if store._active:
```

**ds-b089 · 2833f598de7e** · [python/yr/datasystem/hisparse.py · L2558–2577](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L2558-L2577)

```python
    def claim_handoff(self, ticket, claimant):
        """Claim one snapshot for this live client session. Retry with the same nonce."""
        _identifier(claimant)
        with self._window.lock:
            if self._claim_registry is None:
                self._claim_registry = _Claims()
            registry = self._claim_registry
        with registry.lock:
            claim = registry.claims.get(ticket)
            if claim is None:
                claim = ClaimedHandoff(self, ticket, claimant, registry)
                registry.claims[ticket] = claim
            if claim.claimant != claimant:
                raise CommitConflict("ticket belongs to another claimant")
        try:
            return claim._open()
        except (KeyError, ValueError, CommitConflict):
            if claim.store is None:
                registry.remove(claim)
            raise
```

### 回放输入与真实执行范围

**本次回放** · capture_import.py · L150–176

```python
def simulate(layer, hot, data, expected, endpoint, a, b):
    result, tags, previous = [], {}, []
    for step in range(1, STEPS + 1):
        length = LENGTH + step - 1
        selected = (
            [171, 174, 182, 183, 5, 192, 213]
            if step == 1
            else [174, 183, 5, 192, length - 1, (step + 4) % 64, 193]
        )
        if step == 3:
            selected = previous
        previous = selected
        tags = {x: slot for x, slot in tags.items() if x in selected}
        free = iter(sorted(set(range(64, 72)) - set(tags.values())))
        missing = []
        for x in selected:
            if x not in tags:
                tags[x] = next(free)
                missing.append(x)
        plan = MissRows.bind(torch.zeros((1, 2 * len(selected) + 1), dtype=torch.int32))
        plan.counts[0] = len(missing)
        for j, x in enumerate(missing):
            plan.source[0, j] = SRC[x // U] * U + x % U
            plan.destination[0, j] = tags[x]
        pairs = layer.prepare_misses(
            plan, req_id_per_token=torch.tensor([0]), state_indices=torch.tensor([0])
        )
```

**本次回放** · capture_import.py · L177–200

```python
        endpoint.intervals.clear()
        layer.gather(hot, pairs)
        for x in selected:
            assert torch.equal(hot.view(-1, WIDTH)[tags[x]], expected[x])
        page_for = {page.ref.key: block for block, page in layer.pages.items()}
        spans = [
            (page_for[key], start, size)
            for batch in endpoint.intervals
            for key, start, size in batch
        ]
        assert sum(n for _, _, n in spans) == len(missing) * WIDTH
        for x in missing:
            assert any(
                block == SRC[x // U]
                and start <= (x % U) * WIDTH
                and (x % U + 1) * WIDTH <= start + n
                for block, start, n in spans
            )
        calls = len(endpoint.intervals)
        endpoint.intervals.clear()
        block = SRC[length // U]
        layer.mirror(data, [(length, block * U + length % U, 1)])
        assert layer.pages[block].valid == (1 << (length % U + 1)) - 1
        assert not a.manifests and not b.manifests
```

**本次回放** · capture_import.py · L228–241

```python
    baseline = None
    for name in ("DS_B089", "DS_MAIN"):
        sdk = load(
            "import_" + name,
            Path(os.environ[name]) / "python/yr/datasystem/hisparse.py",
        )
        for mode in ("worker", "client"):
            out = exercise(sdk, mode)
            if baseline is None:
                baseline = out
            assert baseline == out
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(HEADER)
    writer.writerows(baseline)
```

真实执行了 `Request`、联合前缀调度与导入、`SourceLayer`、适配器、DS Python SDK 和 CPU 复制。调度器的块分配由测试替身提供。`tags`、`free` 和选中位置是测试输入。真实 GPU 的 top-k、驻留算法、attention、网络、C++ Worker 和物理 DMA 都没有在这个回放里运行。

| 步 | 开始时历史行数 | 实际补行 | 本次历史读 B | 追加位置 | 写后源块及有效行数 | 写入另读旧页 B |
|---|---:|---|---:|---:|---|---:|
| 1 | 214 | 171 174 182 183 5 192 213 | 4,088 | 214 | 9 / 23 | 37,376 |
| 2 | 215 | 214 6 193 | 1,752 | 215 | 9 / 24 | 37,376 |
| 3 | 216 | 无 | 0 | 216 | 9 / 25 | 37,376 |
| 42 | 255 | 254 46 | 1,168 | 255 | 9 / 64 | 37,376 |
| 43 | 256 | 255 47 | 1,168 | 256 | 22 / 1 | 0 |
| 106 | 319 | 318 46 | 1,168 | 319 | 22 / 64 | 37,376 |
| 107 | 320 | 319 47 | 1,168 | 320 | 5 / 1 | 0 |
| 128 | 341 | 340 4 | 1,168 | 341 | 5 / 22 | 37,376 |

两版 SDK 各跑 `worker` 与 `client`，四条路径输出相同的 128 行记录。共 259 个真实缺行，151,256 B，模拟端点 127 个历史读批次。进入循环后，清单大小探测、exist、get 合计 0 次。未启用本机私有尾页缓冲时，128 次单行镜像有 126 次读取旧基页，共 4,709,376 B。第 3 步的补行读是零，写回基页读仍是 37,376 B。上面两列均不含索引导入与写载荷。

### 如何复查

在配套 `onload_tests` 源码和 vLLM CPU 依赖可导入的环境，设置 `LAB` 为测试仓库、`DS_B089` 与 `DS_MAIN` 为两份 DS 根目录。清除影响策略的 `HISPARSE_*` 覆盖变量。使用普通 Python，保留断言。两份脚本均在本章源码卡片中提供完整文件。

```bash
python capture_import.py > /tmp/import-check.csv
cmp import-128.csv /tmp/import-check.csv
python capture_chain.py > /tmp/observed.json
```

`import-128.csv` 的 `calls/read_bytes` 统计单步缺行，`write_read_bytes` 只统计追加时旧基页读取，`manifest_lookups` 只统计清单探测与 Get。观察 JSON 的随机对象名无需一致，应核对键之间的等式、角色尺寸、有效位、覆盖范围和行内容。

### 源码版本和复核方法

- [vllm · 2aa0802ddf40ea3012a9863095dcdfa3c8cea907](https://github.com/bitianyuan123/vllm/tree/2aa0802ddf40ea3012a9863095dcdfa3c8cea907)
- [onload_tests · 93a38cbe3195f072225a81dc834e054d490c72aa](https://github.com/bitianyuan123/onload_tests/tree/93a38cbe3195f072225a81dc834e054d490c72aa)
- [ds-b089 · 2833f598de7e4de6fceca2dea36b7fc487af9259](https://github.com/bitianyuan123/yuanrong-datasystem/tree/2833f598de7e4de6fceca2dea36b7fc487af9259)
- [ds-mainline · 27b504399e37dd788a9b580ed12797e9794f0af2](https://github.com/bitianyuan123/yuanrong-datasystem/tree/27b504399e37dd788a9b580ed12797e9794f0af2)

基准为 vLLM 共同祖先 `9d96fcd5760a`。测试替身来自 hisparse-lab `73a1a4836210`。示例中缺行数从行对计算，字节数从实际提交给模拟端点的区间求和。代码与位置按各章标注的固定提交读取。回放脚本单独标注，属于本次验证材料。
