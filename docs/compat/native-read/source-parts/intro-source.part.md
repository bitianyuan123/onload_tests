# vLLM HiSparse 从请求到一行 KV 的源码

**模型层持有 `HiSparseCacheHandle`。执行进程的 `SourceLayer` 按源块号查 `Page`。实际持有 `KVClient` 的是 `HiSparseStore`。** 调度端的 `HiSparseCoordinator` 保存分配和驻留状态，调度端与执行端各自构建连接器与 Store。跨进程传递的是块号和命令。

## 模型、连接器和 SDK 分别持有什么

下面给出当前分支的定义。正文中标有仓库、路径、提交和行号的代码均逐行提取。标为“伪代码”的段落只解释调用顺序。选择“完整文件”可以离线查看片段前后的原文。

### 模型层持有的缓存句柄

{{src V vllm/v1/hisparse/runtime.py 1301-1327}}

| 字段 | 从哪里来，在什么范围内使用 |
|---|---|
| `runtime` | 本层跨步运行状态。`runtime.hot` 指向热槽，`runtime.external_source` 指向本层外部页源 |
| `draft_layer`、`index_group_caches` | 标记草稿层写入时序，列出同一索引组对应的层句柄。层间能共享行号计划，各层 KV 字节独立 |
| `_forwards` | 按微批键保存当次前向状态。`view` 为本层设备 KV 视图。`all_context_pages_on_device` 表示上下文是否全部可从设备访问，初值不能当作本次命中证明 |
| `residency`、`block_table` | 设备驻留状态及其查表视图，跨步应用增量。`host_block_table` 将请求内逻辑页号转成本机源块号，供缺行寻址 |
| `slot_mapping`、`mirror_slot_mapping`、`submit_layer_mirror` | 新行的设备写槽、镜像目标及按层发起镜像的回调。与历史缺行的目标热槽分开管理 |

{{src V vllm/v1/hisparse/runtime.py 57-70}}

`dummy_batch` 标识占位执行，`decode_batch`、`prefetch_decode_group` 控制本批路径，`host_mirror_required` 控制镜像。`num_actual_tokens` 与 `num_decode_tokens` 限定有效行数。`req_id_per_token` 是批内整数映射，`microbatch/token_offset/request_offset` 负责子批定位。业务字符串 `request_id` 不用作 GPU 数组下标。

### 哪个类持有客户端

{{src O hisparse_onload/bridge.py 88-90}}

{{src B python/yr/datasystem/kv_client.py 229-251}}

`host / port / service_discovery` 选服务端。`connect_timeout_ms / req_timeout_ms` 分别控制建连与请求超时。`tenant_id` 和认证材料决定权限域，`enable_cross_node_connection / enable_exclusive_connection` 约束连接使用方式，`fast_transport_mem_size` 配置快速传输内存。部署中通过配置注入，不在前缀命令中转发密钥。

{{src O hisparse_onload/bridge.py 193-198}}

{{src O hisparse_onload/bridge.py 203-204}}

{{src O hisparse_onload/bridge.py 214-222}}

{{src B python/yr/datasystem/hisparse.py 1264-1265}}

{{src B python/yr/datasystem/hisparse.py 1306-1326}}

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

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py 254-275}}

{{src V vllm/v1/hisparse/coordinator.py 89-114}}

{{src V vllm/v1/hisparse/coordinator.py 185-193}}

{{src V vllm/v1/hisparse/coordinator.py 49-73}}

| `request_states[rid]` 的字段 | 用途 |
|---|---|
| `host_synced_pages`、`num_host_synced_prefix_pages` | 哪些页已有主机后备，以及从头连续满足条件的页数。后备可由外部源提供 |
| `in_flight_transfers`、`pending_publication` | 页序号到传输 ID 的字典，按 ID 回查 `pending_transfers`。未完成时延迟框架的块发布。DS 的 manifest 另行发布 |
| `gpu_copies_recorded_up_to`、`pages_to_revive` | 记录 GPU 副本时的扫描进度和准入后待恢复的页数 |
| `pinned_host_synced_pages`、`released_pages` | 已同步但仍固定的设备分配和已放开分配引用的页。释放引用之后，物理块被重用之前仍可能可读 |
| `synced_pages`、`stale_pages` | 已通知执行端的驻留范围及该范围中需要更新的页。这里的同步对象是执行端的驻留表 |

连接器负责生命周期和跨进程命令。每层真正面向稀疏运行时的接口如下。`...` 是 Python Protocol 在源文件中的原文，具体实现见后面的 `SourceLayer`。

{{src V vllm/v1/hisparse/source.py 18-41}}

{{src V vllm/v1/hisparse/source.py 43-63}}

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
