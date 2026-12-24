## 第 1 步之前，从请求查到本层页表

### P 留下的可复用信息

`PrefixLayout` 从两个缓存组生成完整的角色集合。`rows` 取两个块大小的最小公倍数。单位覆盖多个小块时，末尾的 `i` 是该单位内的块序号。一个单位可以有多个层、多个角色和多个对象。

{{src V vllm/v1/hisparse/external_prefix.py 41-59}}

{{src V vllm/v1/hisparse/external_prefix.py 61-84}}

{{src V vllm/v1/hisparse/external_prefix.py 94-108}}

`identity` 包括模型版本、量化、数据类型、布局、块长和角色集合。`keys` 从该身份开始，加入 `cache_salt`，逐个完整单位累加小端 uint32 token 字节。`K2` 因而包含第 0 至 191 号 token 的历史。相同的最后一块、不同的前文会得到不同的键。CPU 脚本用固定 `"import-example"` 代替实际模型身份。

调度器执行 `commands` 时，以 `min(start+count, num_prompt_tokens)//unit` 截断保存范围。P 的源块为 `(2,4,6,8)`。第 8 块只有 22 行，既不进入完整单位，也不能用 `share` 发布。`sent_pages` 是已发命令的进度，`verified_pages` 是执行端验证到的进度。

{{src V vllm/v1/hisparse/external_prefix.py 201-224}}

{{src V vllm/v1/hisparse/external_prefix.py 391-410}}

{{src V vllm/v1/hisparse/external_prefix.py 411-425}}

{{src V vllm/v1/hisparse/external_prefix.py 332-351}}

{{src V vllm/v1/hisparse/external_source.py 279-288}}

`source.share` 可以直接返回已有公共引用。本版本的私有完整页会经 `acquire_read → bytes → put` 另写公共对象。索引层由 `transfer.write` 写入。`candidate.publish` 以 `required_roles` 检查完整性。已存在的清单需要验证本地内容，不能盲目把已有对象当成自己的写入结果。此处存在整页读与复制，和后续 top-k 的行读成本应分开算。

### D 使用哪些键查询公共前缀

本路径能查询的根是**一组按顺序排列的公共清单键**。没有 `get(request_id) → 全请求页表` 这一步。当前请求的私有后缀由活动进程持有。若只给 D 一个 P 的请求 ID，现有流程既不具备令牌序列，也没有私有页列表和接管授权。

{{src V vllm/v1/core/sched/scheduler.py 1293-1314}}

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py 475-487}}

{{src V vllm/v1/request.py 360-370}}

{{src V vllm/v1/hisparse/external_prefix.py 131-154}}

{{src V vllm/v1/hisparse/external_prefix.py 156-182}}

| 输入、表或返回值 | 查找及修改过程 | D 的结果 |
|---|---|---|
| `Request`、`computed` | 先查本机 prefix cache，传块对齐的本地长度。跳过外部读取、失败请求、联合单位未对齐时提前返回 | 本地已算 0，`start=0` |
| `keys[rid]` | 首次按 prompt 与 salt 计算。可恢复请求、LoRA、编码器输入、直接 prompt 嵌入等分支不给出候选 | `(K0,K1,K2)` |
| `get_max_cache_hit_length` | 为 logits 留最后一个 token，再按单位取整。若 prompt 恰为 192，本例至多匹配 128 | 214 个 token 时 `stop=213//64=3` |
| `store.resolve(candidates)` | 依次消费 `dict[role,ObjectRef]` 或 `None`。第一个缺页或角色不匹配即停，后面的页不能跳过缺口拼接 | 三个单位命中。`matches["D"]=(0,3)`，返回 `(192,True)`。布尔量表示需要异步导入 |
| `failed / loads / sent_pages / manager` | 失败集合抑制后续尝试。待发导入命令按请求存放。发给执行端后清空 `loads`。`manager` 提供本机块 ID | 匹配阶段只记边界，未安装 `SourceLayer.pages` |

**发生哪些远程操作**　哈希、切片、角色比对是进程内操作。`resolve` 会走 SDK 的清单读取，冷清单可能触发大小探测和 Get。后面执行端还要独立读取、保留逻辑引用、导入索引。这个例子不能概括为“整个请求只有一次 RPC”。

### 把累计哈希绑定到新请求的块

{{src V vllm/v1/core/single_type_kv_cache_manager.py 3216-3241}}

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py 501-518}}

{{src V vllm/v1/hisparse/external_prefix.py 184-199}}

{{src V vllm/v1/hisparse/external_prefix.py 110-128}}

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

{{src V vllm/v1/hisparse/external_prefix.py 276-295}}

{{src V vllm/v1/hisparse/external_prefix.py 296-313}}

`sources` 是层名到 `SourceLayer` 的字典，`indexers` 是索引层名到真实张量的字典。两者必须覆盖布局要求的层名。`num_device_blocks` 用于从索引张量求出每块包含的内核页数。`pending` 等待前向结束发布，`verified_pages` 保存连续进度，`None` 阻止沿用已分叉的历史。`finished / failed` 交回调度器，`_undrained_holds` 保留完成未知的资源。

{{src V vllm/v1/hisparse/external_prefix.py 437-462}}

{{src V vllm/v1/hisparse/external_prefix.py 463-473}}

{{src V vllm/v1/hisparse/external_prefix.py 427-435}}

{{src V vllm/v1/hisparse/external_prefix.py 353-358}}

{{src V vllm/v1/hisparse/external_prefix.py 234-245}}

{{src V vllm/v1/hisparse/external_source.py 272-277}}

| 入口 | 输入如何组装 | 成功后保存在哪里 |
|---|---|---|
| `_load_request` | 逐个核对 `req_id、position`，用 `PrefixLookup` 去重页键。`retain` 取得逻辑引用，再查全部角色 | `PrefixBinding.shards` 为可按角色查找的 `LogicalRef`。初始 `readers=1`，各层绑定时再 `hold`，退出临时作用域时 `drop` |
| `_index_reads → gather_batch` | 取 `shards["index/I/0"]`，检查尺寸，按 `packed → physical` 行对复制 | 页 2 的索引字节在 D 的 `I[43]`。索引缺失时不能只靠主 KV 引用生成正确的 top-k |
| `_bind_sources → bind_public` | 取 `shards["source/L/0"]`，校验 `size=page_bytes`，以公共 `transfer` 和完整有效位构造 `Page` | `L.pages[17].ref` 指向 P 发布的主对象。此处不要求先把全部主 KV 复制到 HBM |
| `verified_pages / drain` | 记录连续验证数量，返回已结束和其中失败的请求 | 调度器处理完成状态。分配、计入已计算长度或提交 DMA 都不单独证明可读 |

{{src V vllm/v1/hisparse/external_prefix.py 475-494}}

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py 489-499}}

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
