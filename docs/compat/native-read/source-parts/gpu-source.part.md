## vLLM 怎样把候选位置 174 变成热区行 65

请求 D 的第 1 步有 214 行历史，候选为 `[171,174,182,183,5,192,213]`。跟踪第 2 个候选。它在请求中的位置为 `p=174`，在源池中的行号为 `g=1134`，本步应写入本层热区的 `d=65`。attention 还要按自身视图的块步长换算索引。

**证据范围。** `capture_import.py:150–180` 在 CPU 指定块号和热槽，构造 `MissRows` 后实际调用 `prepare_misses` 和 `gather`。`import-128.csv` 记录该结果。以下 GPU 部分按通用 MLA、BF16 FlashMLA、外部页源的 decode 源码推导。CPU 样例的 584 B 行宽不满足 `HiSparseRuntime` 和 CUDA 要求的 16 B 对齐，不能把它直接传给这里的 GPU 算子。两者只共用行号示例。见 `vllm/v1/hisparse/runtime.py:760–764`、`csrc/hisparse_kernels.cu:1103–1115`。

### 从 indexer 的输出到本层句柄

通用 MLA 层仅在需要计算 top-k 时运行 indexer。`record_logical_topk_ready` 经 `SparseMLACommonImpl` 转给索引组。只有带 indexer 的组长在非分段图模式记录事件，见 `vllm/v1/attention/backends/mla/index_group.py:54–64`。

{{src V vllm/model_executor/layers/mla.py 235-238}}

`mla_attention.py:1330–1335` 调用 `impl.forward_mqa`。`FlashMLASparseImpl` 用 `topk_start` 取本批候选矩阵。`topk_start` 是张量起始行，`topk_indices[t,c]` 才是请求内的位置。下面选 `_forward_bf16_kv` 的纯 decode 分支。

{{src V vllm/v1/attention/backends/mla/flashmla_sparse.py 1727-1747}}

{{src V vllm/v1/attention/backends/mla/flashmla_sparse.py 1047-1065}}

`HiSparseMLAIndexGroup.convert_logical_to_physical_topk` 以 `index_group_index` 选本层句柄。`cache.host_block_table` 提供源块号。`req_id_per_token` 的前 `T` 项把查询行映射到本微批请求行。`query_start_loc[-1:]` 限制有效查询行数，区别于返回给 attention 的逐行有效候选数 `decode_lengths[T]`。

{{src V vllm/v1/attention/backends/mla/index_group.py 261-270}}

`HiSparseCacheHandle.resolve_residency` 用 `device_handle=self` 调用 `HiSparseRuntime.resolve_residency`，见 `runtime.py:1441–1463`。同组各层共享 `HiSparseIndexGroup` 的候选、热槽标签与 LRU，各自持有 KV 张量和页源。`_step_rows` 从 `token_offset` 和本次 forward 内的调用序号计算工作区切片。`begin_forward` 清除上一轮的导出计划，保留跨步驻留状态。

{{src V vllm/v1/hisparse/runtime.py 1191-1217}}

### 组长提交一次驻留解析，逐层提交取数

`_resolve_and_stage_group` 在复制流等候 top-k 事件，无可用事件时等待计算流已提交的工作。`prefetch_decode_group` 在普通 decode 批次为真，组长顺序调用自己和各 follower 的 `_swap_rows`。这里提前发起的是各层已知缺行的搬移，不涉及预测下一步候选。

{{src V vllm/v1/hisparse/runtime.py 1127-1154}}

外部源绑定时只分配一行 CPU 张量并扩展形状。CUDA 启动函数用 `host_cache.size(0)` 限定源行上界。该视图没有保存完整历史 KV。下面传入的 `host_block_table` 则是 GPU 上可索引的整数表。

{{src V vllm/v1/hisparse/runtime.py 866-874}}

`_launch_residency_kernel` 将组内本次切片划成三个连续区段，分别存放 `int32` 的 `source[T,K]`、`destination[T,K]` 和 `counts[T]`。`MissRows.bind` 只建视图，见 `plan_export.py:27–41`。缓存键为 `external_plans[微批键][(start,stop)]`。

{{src V vllm/v1/hisparse/runtime.py 1024-1033}}

{{src V vllm/v1/hisparse/runtime.py 1040-1066}}

`CUDAHiSparseBackend.create_cache_ops` 返回 `torch.ops._C_cache_ops`。`csrc/torch_bindings.cpp:1297–1298` 将调用绑定到 `hisparse_resolve_residency`。启动器在所有参与的块大小均为 64 时选模板 `<64>`，其余配置走运行时块大小，见 `csrc/hisparse_kernels.cu:1321–1328,1346–1360`。这一步只查 GPU 索引并写出计划，无 DataSystem RPC。

### CUDA 怎样区分设备整页、热槽和真实缺行

先分清三个下标。令 `first=device_handle.forward.request_offset`。Python 已对三张按批排列的表切去前 `first` 项，CUDA 内的 `request_row` 从 0 开始。设备表没有切片。

| 下标 | 取得方式 | 后续索引 |
|---|---|---|
| 查询行 `t` 和候选列 `c` | `global_indices[t,c]` 接收逻辑 top-k。本例 `t=0,c=1,p=174` | `request_ids[t]` 给出微批请求行 `r` |
| 状态槽 `s` | `request_state_indices[first+r]`。本例用 `first=r=s=0` 演示。该值与页号无关 | `device_handle.block_table[s,*]`、`device_global_indices[s,*]`、`lru_slots[s,*]` |
| 源页 `q` 与页内行 `i` | `divmod(p,64)=(2,46)` | `host_block_table[first+r,q]` 取得本机源块号 `blk=17` |

{{src V csrc/hisparse_kernels.cu 407-421}}

`translate_topk_entry` 先计算 `g=17×64+46=1134`，再查完整设备块。若设备块 `b>0`，直接采用 `b×Bd+p%Bd`，`Bd` 为设备页行数。一个位置可以同时有两份映射。设备块为 0 时仍需检查源行的热槽。

{{src V csrc/hisparse_kernels.cu 255-270}}

{{src V csrc/hisparse_kernels.cu 271-289}}

`resolve_position` 将无效项写为 `-1`，仅有源行的候选暂存为 `-2-g`。若本请求没有这种候选，内核清零缺行计数后返回，跳过哈希表与 LRU。

{{src V csrc/hisparse_kernels.cu 492-509}}

同一请求连续查询行的首个 CUDA block 处理这组行。它在共享内存中以 `g` 为键建开放寻址哈希表，用 `atomicMin` 保留首次出现位置。内核要求单行有效候选唯一，可合并同请求跨查询行的重复引用。当前外部源禁用投机解码，不能据此推断已验证多 token 投机批。

{{src V csrc/hisparse_kernels.cu 560-588}}

接着扫描 `row_dgi[j]=device_global_indices[s,j]`，用缓存的源行反查候选集合。命中时哈希值改成带标志的槽号，位图 `s_done` 保护这些槽。内核按 `lru_slots[s,*]` 筛出可淘汰槽，优先用最旧者，见 `csrc/hisparse_kernels.cu:639–697`。

{{src V csrc/hisparse_kernels.cu 618-634}}

仍保留首次位置的表项才需要调入。`m` 是该请求按首次出现顺序压缩后的缺行序号，通常不同于候选列 `c`。`swap_counts` 记录压缩后每行可读的数量，剩余列不能消费。

{{src V csrc/hisparse_kernels.cu 724-735}}

{{src V csrc/hisparse_kernels.cu 758-784}}

`get_physical_hot_row` 将请求内热槽 `j` 换算为本层物理行。`store_hot_index` 保留原候选列，分别写出 `device_topk_rows` 和 `physical_topk_indices`。

{{src V csrc/hisparse_kernels.cu 207-228}}

| 本例的输出 | 数值及条件 |
|---|---|
| 热区目标 `d` | 若热块大小 `Bt=64`，选中 `j=1` 且 `hot_block_table[first+r,0]=1`，则 `d=1×64+1=65`。这是能产生该目标的一种映射，CPU 脚本直接指定 65 |
| 缺行计划 | 第 1 步七行均缺，此时 `m=c=1`，得到 `source[0,1]=1134`、`destination[0,1]=65`、`counts[0]=7` |
| attention 索引 `attn_idx` | `physical_topk_indices[0,1]=(65//64)×attention_block_stride+65%64`。块步长按行计，为 64 时取 65，有填充时取实际步长加 1 |

### 何时从 GPU 导出，何时允许 attention 读取

`_swap_rows` 首次看到 `MissRows` 才调 `prepare_misses` 并原位替换字典值。各 follower 复用 Python 行对列表，分别调用本层 `SourceLayer.gather(hot.cache, plans[key])`。若没有提前提交，follower 在自己执行时经 `_stage_this_layer` 补做。内核在字节到达前已改写热槽标签。异常路径向上抛错，页源未进入错误状态时清空整组标签，不能继续使用本次结果。

{{src V vllm/v1/hisparse/runtime.py 1085-1104}}

`SourceLayer.prepare_misses` 只在请求亲和性开启时附加 `s`。普通输出为 `[g,d]`，该选项开启时为 `[g,d,s]`。`s` 仅在本 Worker 内有意义。

{{src V vllm/v1/hisparse/external_source.py 416-429}}

`HostPlanExporter.decode` 默认在输入不超过 128 KiB 时用 `packed`，同步复制到可复用的 pinned CPU 缓冲，再按 `counts` 和非负坐标筛选。较大计划默认先在设备压缩，再用 `tolist()` 取回。两者都要让 CPU 看到结果，见 `plan_export.py:47–53,79–92,126–152`。

{{src V vllm/v1/hisparse/plan_export.py 94-108}}

第 2 步 `174` 改在候选列 0，仍可复用行 65，只补 `214,6,193`。第 3 步候选不变，无缺行。**热槽全命中仍可能导出空计划。** 只有 `all_context_pages_on_device` 等条件满足且启用 `try_device_only` 时，运行时才用异步断言检查零缺行，直接将计划替换为 `[]`。见 `runtime.py:1068–1078`、`plan_export.py:62–68`。

每层在自己的 `gather` 返回后记录事件。计算流等候本层事件再消费结果，无需等其他层的事件。`wait_event` 建立 GPU 流依赖，前面的同步导出另计。

{{src V vllm/v1/hisparse/runtime.py 1166-1176}}

{{src V vllm/v1/hisparse/runtime.py 1219-1225}}

回到 `_forward_bf16_kv`，`physical_kv_cache(layer_index)` 返回该层 `hot.attention_cache`。`_bf16_flash_mla_kernel` 将索引整理成 `[T,1,K]`，以 `decode_lengths` 为有效长度调用 `flash_mla_sparse_fwd`。attention 读取的是原候选列对应的 `attn_idx`，不读取压缩后的缺行序号或源块号。

{{src V vllm/v1/attention/backends/mla/flashmla_sparse.py 1681-1689}}
