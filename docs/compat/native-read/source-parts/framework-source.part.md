## vLLM 从引擎初始化到首个请求执行

以下按 `2aa0802ddf40` 的 GPU Runner、独立 `HiSparseConnector`、`pages` 页源和 `joint` 前缀模式展开。共同祖先 `9d96fcd576` 已有协调器、连接器、设备块表和热区。分支把主机块号保留下来，在各层绑定外部页源，又增加了联合前缀与释放通知。先看三类对象的作用域。

| 对象 | 谁持有 | 创建与释放 |
|---|---|---|
| `HiSparseCoordinator` | 调度端连接器和 HiSparse 各组管理器引用同一实例 | 每个 `KVCacheManager` 初始化一次。按请求增删 `request_states` |
| `HiSparseCacheHandle` | 执行端每层 attention、索引组和连接器 Worker 引用同一对象 | 模型构造时创建，KV 初始化时绑定张量，关闭时解绑 |
| `PageSourcePool` / `SourceLayer` | Worker 的引擎级主机池持有 provider，层运行时持有页源 | 同一引擎共享传输环境，每个源层独立维护 `pages`。块可跨请求存活 |

### 引擎创建两个角色的连接器

`EngineCore` 先创建 executor、确定 KV 配置并初始化 Worker，再用面向调度侧的配置构造 `Scheduler`。两侧的配置分别生成，哈希块大小和命中对齐量必须一致。参见 `vllm/v1/engine/core.py:172–212`。

{{src V vllm/v1/engine/core.py 389-399}}

下列两个调用点都经过 `KVConnectorFactory`，注册名见 `vllm/distributed/kv_transfer/kv_connector/factory.py:233–237`。

{{src V vllm/distributed/kv_transfer/kv_transfer_state.py 77-90}}

{{src V vllm/v1/core/sched/scheduler.py 194-203}}

`_KV_CONNECTOR_AGENT` 是执行侧模块变量。`Scheduler.connector` 是调度侧对象。`KVConnectorRole` 决定构造 `connector_worker` 或 `connector_scheduler`。这与传输配置中的 `kv_role`（生产、消费或兼任）无关。即便单进程执行，两者也分别构造。

`Scheduler` 创建 `KVCacheManager` 后调用 `bind_kv_cache_manager`。注意 `kv_cache_manager.coordinator` 管理全部 KV 分组，`connector_scheduler.coordinator` 专管 HiSparse。后者由前者的 `single_type_managers` 构造并回填，重复查找返回原对象。`get_hisparse_coordinator` 明确检查实例类型，还把 `try_preallocate_hot` 绑定给 `kv_cache_manager.reclaim_blocks`。更换页源仍沿用原生的块预算与淘汰规则。

{{src V vllm/v1/hisparse/coordinator.py 1174-1195}}

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py 343-362}}

`external.manager` 提供实际分配的块号。`prompt_prefix_only` 将可发布长度限制在 prompt 内。`pool.released_sources` 和调度侧连接器指向同一个 `set[int]`，本地收集块重用与回收事件。到构建命令时才复制成元组并清空集合。

### 模型层、连接器 Worker 和页源如何取得同一句柄

索引组为每层分配 `layer_index`，`create_hisparse_cache_handle` 把 `HiSparseRuntime` 包装成句柄。`cache.index_group_caches` 引用组内同一个列表，组长可以遍历组内已注册的层。

{{src V vllm/v1/attention/backends/mla/index_group.py 204-219}}

{{src V vllm/model_executor/layers/attention/mla_attention.py 691-696}}

模型将本层登记在 `static_forward_context[prefix]`。Worker 沿层名取回 `attention_layer.hisparse_cache`，并保存在 `self.cache_handles`。这里没有为连接器再分配一份设备缓存。参见 `vllm/model_executor/layers/attention/mla_attention.py:718–721`、`vllm/v1/hisparse/binding.py:273–279`。

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py 250-261}}

构造连接器和注册 KV 张量是两个时点。普通非伸缩路径先创建 Worker 连接器。`GPUModelRunner.initialize_kv_cache` 经 `init_kv_cache → init_hisparse_kv_cache` 分配和绑定张量。非 profiling 模式随后由 `ActiveKVConnector` 调用上面的 `register_kv_caches`。调用点见 `vllm/v1/worker/gpu_worker.py:1085`、`vllm/v1/worker/gpu/model_runner.py:917–948`、`vllm/v1/worker/gpu/kv_connector.py:145–149`。

| 句柄字段 | 赋值来源 | 消费者 |
|---|---|---|
| `view.cache / slot_mapping` | 设备组 KV 视图与该组写槽表 | 当前 KV 更新 |
| `block_table` | `residency[device_group_index]`，跨步保留 | 设备页驻留查询 |
| `host_block_table / mirror_slot_mapping` | 主机组的输入块表与行槽映射 | 源行编号与写回定位 |
| `runtime.hot / runtime.external_source` | 本层热区视图和 `pool.bind_layer(host_cache)` | 目标热槽和本层源页引用 |

{{src V vllm/v1/hisparse/binding.py 356-370}}

{{src V vllm/v1/hisparse/binding.py 429-448}}

`get_hisparse_host_pool` 按 `vllm_config.instance_id` 查进程内 `_host_pools`。有外部源时 `host_cache` 来自 meta 张量，保留形状和步长，主机注册列表为空。`host_pool_gib` 依然决定调度端逻辑容量，不能用它推算常驻 DRAM。

{{src V vllm/v1/hisparse/runtime.py 273-285}}

{{src V vllm/v1/hisparse/binding.py 210-225}}

### 调度侧查前缀的 Store 和执行侧读写的 Store

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py 316-325}}

{{src V vllm/v1/hisparse/external_source.py 465-479}}

调度侧 `PrefixScheduler.store` 用 `host_only=True` 打开。执行侧 `PageSourcePool.transfer.store` 由 Worker 单独打开。它们靠相同的命名空间、兼容域与页键找到同一份数据。两端不传 SDK 句柄。`PageSourcePool` 将自身的 `transfer` 和 `guard` 交给各层，页表的键是源块号。`Page.transfer` 还可指向该页所属的私有作用域。

{{src V vllm/v1/hisparse/external_source.py 63-70}}

{{src V vllm/v1/hisparse/external_source.py 493-501}}

存储实现可以经 `open_store` 选择，页源也支持 `vllm.hisparse_sources` 插件。但联合前缀限定内置 `pages`，外部源的 `MultiConnector` 仅允许与 `OffloadingConnector` 组合并切到 `offloader`。原生 P/D 使用物理主机池的注册方案不能直接用于 meta 张量。约束见 `vllm/v1/hisparse/source.py:66–103`、`source_config.py:32–74,92–144`。

### SchedulerOutput 携带什么，Worker 在本地补什么

`HiSparseConnectorScheduler.build_connector_meta` 从新请求和续跑请求中取 `num_computed_tokens`，和 `num_scheduled_tokens[rid]` 装成 `(rid,start,count)`。先调用 `advance_scheduled`，再取这一轮的页传输、镜像、驻留增量和前缀命令。`SchedulerOutput.kv_connector_metadata` 持有下列对象，`has_sync_kv_loads=True` 要求在 forward 前处理。见 `vllm/v1/core/sched/scheduler.py:2014–2018`。

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py 61-79}}

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py 204-225}}

| 调度端输出 | Worker 消费处 | 有效期与作用 |
|---|---|---|
| `command.page_transfers` | `_restore_pages / _post_forward_transfers` | `is_restore` 区分执行前恢复与后续写回。`transfer_id` 关联完成计数 |
| `host_cow_copies / released_sources` | `_release_source_blocks → _copy_host_blocks` | 先删除旧映射，再为 CoW 目的块建立引用 |
| `host_block_ids` | `_pending_invalid_block_ids → invalidate_blocks` | 新分配源块会使历史热槽标签失效。与释放页引用分开处理 |
| `row_mirrors[rid]` | `_flatten_row_mirrors → _set_row_mirrors` | 本步候选设备起点、主机目标起点与行数 |
| `all_context_pages_on_device / residency_updates[rid]` | `handle.all_context_pages_on_device / update_hisparse_residency` | 本批路径选择与设备表增量 |
| `prefix_loads / prefix_saves / finished_prefix_requests` | `prefix.load / prefix.pending / verified_pages.pop` | 导入、待发布、结束请求的核对状态清理 |

{{src V vllm/v1/hisparse/external_prefix.py 31-38}}

`PrefixPage` 指定页键、两组目标块、请求和位置。`verify_only` 标识仅校验的本地前缀。`ObjectRef`、`ReadLease` 和 GPU 指针均不在该消息中。

`EngineCore.step` 将 `SchedulerOutput` 交给 `model_executor.execute_model`。`UniProcExecutor` 直接调用本机 Worker，`MultiprocExecutor` 通过广播队列发送参数。参见 `vllm/v1/engine/core.py:705–708`、`vllm/v1/executor/uniproc_executor.py:89–95`、`multiproc_executor.py:517`。此处的进程间通信只负责分发执行命令，DS 访问由具体的前缀、读或写操作触发。

执行侧 `ActiveKVConnector.pre_forward` 绑定消息，再从当前 `InputBatch` 补入本地张量和批次顺序。

{{src V vllm/v1/worker/gpu/kv_connector.py 247-258}}

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py 424-442}}

`start_step` 等待上轮写事件，按以下顺序回收旧页、处理 CoW、装入前缀和应用驻留更新。

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py 524-551}}

`prepare_forward` 逐组调用组长句柄的 `prepare_group_for_batch`。所有层共享一个 `int32[max_num_seqs]` 的 `request_state_indices` 缓冲，随批次重排刷新。调度端按请求 ID 发更新，Worker 先换算批内行，再取跨步状态槽。

{{src V vllm/v1/hisparse/runtime.py 1278-1298}}

`host_values` 前两行分别是批内请求号、逻辑页号，其余每行对应一个设备组。传入 GPU 后只覆盖列出的页，`block_id=0` 表示该页需走主机后备。其余页沿用上步映射。

### 谁确认导入和页传输完成

{{src V vllm/v1/worker/gpu/kv_connector.py 291-297}}

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py 235-251}}

`finished_recving / failed_recving` 按请求报告导入结果。`kv_connector_worker_meta` 按传输 ID 和 CoW 目标块报告进度。`update_transfers` 用入队计数设置期望值，完成数累计达标后才归还设备块引用。更新 `host_synced_pages` 前还核对原请求状态对象，避免晚到的完成修改复用同一 ID 的新请求。见 `vllm/v1/hisparse/coordinator.py:997–1048`。

请求结束时，调度侧清理 `requests[rid]` 等记录。源页按缓存引用单独回收。引擎关闭才同步搬移流、关闭页源、解绑句柄并移除引擎池。

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py 1149-1168}}
