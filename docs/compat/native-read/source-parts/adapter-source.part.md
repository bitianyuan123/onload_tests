## 适配层如何把公共前缀和私有尾页合成一批读取

`hisparse_onload` 在推理进程内执行。vLLM 已决定读哪些行、填哪些热槽。适配层保留每页的访问作用域，将行号换成字节区间，向 SDK 借用缓冲，等待算子用完再还。以下按请求 D 的第 1 步展开。`capture_import.py` 手工构造缺行，实际调用 `SourceLayer`、适配层和 SDK。内存字典代替 Worker，目标张量在 CPU。数据见 `import-128.csv` 第 2 至 4 行。

### 建立会话和取得公共页引用

| 入口或字段 | 控制来源与处理 | 输出与有效期 |
|---|---|---|
| `open_store(config)` | `native_read_mode=worker` 由 A Worker 代理，`client` 要求显式信任。两者均要求易失对象、`staged` 和打包区间。`host_only` 控制端只校验参数，不启用原生 READ | `HiSparseStore(reader, window_bytes, owner_client=writer, …)` 持有读写客户端。`owner_client` 是 SDK 写端句柄，不启动额外服务 |
| `PrefixLookup(store, keys)` | 按首次出现顺序去重。优先调用 `resolve_snapshot`，旧接口通过 `resolve` 查询 | `manifests()` 返回页键到清单的映射。`retain(key)` 单独取得逻辑引用。导入后按框架页表读，快照不负责固定物理内存 |
| `PageTransfer(store)` | 原生 READ 未显式指定策略时默认 `exact`。`for_store` 派生私有传输实例，替换 `store`，检查传输模式和读会话 | 同一读会话可以合批。每个页仍携带自己的 `ref` 和 `transfer`，私有访问权限不会随批次共享 |

{{src O hisparse_onload/bridge.py 65-78}}

{{src O hisparse_onload/bridge.py 107-113}}

{{src O hisparse_onload/bridge.py 193-203}}

{{src O hisparse_onload/bridge.py 214-224}}

{{src O hisparse_onload/prefix_snapshot.py 14-30}}

### 从请求位置到页内行对

D 导入 192 个公共 token，在自己的块 9 重建 22 行私有后缀。`p=174` 的逻辑页为 `174//64=2`，页内行 `i=46`。D 的源块表第 2 项为 17，导出的源行 `g=17×64+46=1134`。`SourceLayer.gather` 对 `g` 做 `divmod`，查 `pages[17]`，检查 `valid` 的第 46 位，把 `(46,65)` 加入该块及请求槽的行对列表。`65` 是热区目标行 `d`。

| `gather_scoped(reads)` 的字段 | 来源 | 下游用法 |
|---|---|---|
| `(transfer, request_id, item)` | `page.transfer`、可选请求槽字符串和本页读项。内存中的 `PrivateTail` 自己充当读者 | 决定同批资格。请求槽仅供分组，授权依赖 `transfer.store` |
| `item=(ref, dst, src, target, pairs)` | 不可变对象引用、热区字节视图、源和目标布局、`[(i,d),…]` | `ref.size` 约束源边界，`len(_bytes(dst,True))` 约束目标边界 |
| `RowLayout(page_rows,page_bytes,segments)` | 每页行数、相邻页起点距离、段描述。`Segment(offset,stride,length)` 的单位均为字节 | 任一行 `r` 的段起点为 `(r//page_rows)×page_bytes+(r%page_rows)×stride+offset`。源、目标分别计算，可有不同步长 |

{{src O hisparse_onload/layout.py 11-30}}

`compile_spans` 默认对至多四个合格行对使用下面的小批实现。它拒绝不同源覆盖同一目标。D 使用 584 B 线性行，`(i,d)=(46,65)` 得到 `(x,y,n)=(26864,37960,584)`。`x` 相对该对象，`y` 相对热区视图。源块号已经用于查页，不能再加一次块偏移。

{{src O hisparse_onload/layout.py 109-132}}

### 保序合批与 SDK 调用

`scoped_reads` 受批读开关、缓存组合、SDK 能力和 `HISPARSE_SCOPED_READS` 控制。`for_store` 浅复制保留同一个 `_lock`，`_domain` 只用其对象身份分组。`groupby` 仅合并相邻项，不持锁等待传输。

{{src O hisparse_onload/bridge.py 276-293}}

{{src O hisparse_onload/bridge.py 304-317}}

{{src O hisparse_onload/bridge.py 362-369}}

{{src O hisparse_onload/bridge.py 399-422}}

{{src O hisparse_onload/batch_groups.py 26-50}}

同一传输实例、同一请求走 `_gather_chunk`。D 同时访问公共和私有对象，`_gather_scoped_chunk` 逐项保留 `scopes`。`_gather_selected` 同步剔除空行对和对应作用域。只有明确的窗口预留失败才按项拆批重试。

{{src O hisparse_onload/bridge.py 814-831}}

{{src O hisparse_onload/bridge.py 895-919}}

`acquire_staged` 先保留完整搬移计划，再抽取 `(x,n)`。`exact` 按 `ObjectRef` 汇总同一对象的全部源区间，重复读项复用计划，仍保留每个目标。`choose_ranges` 先按 SDK 校验粒度对齐，后合并重叠和相邻区间。`exact` 禁止主动跨间隙，校验块仍可能扩大范围。若对象不支持局部校验，精确模式通常报错，抽样校验命中时允许整页读。`cold_union` 只用于统计。

{{src O hisparse_onload/sparse_reads.py 277-301}}

{{src O hisparse_onload/sparse_reads.py 69-82}}

{{src O hisparse_onload/sparse_reads.py 83-103}}

| D 的源块 | `pairs` | `ranges=(x,n)`，按对象偏移递增 | 返回字节 |
|---|---|---|---:|
| 公共 17 | `(43,64) (46,65) (54,66) (55,67)` | `(25112,584) (26864,584) (31536,1168)` | 2,336 |
| 公共 11 | `(5,68)` | `(2920,584)` | 584 |
| 私有 9 | `(0,69) (21,70)` | `(0,584) (12264,584)` | 1,168 |

`_fetch` 对这三项调用 `acquire_scoped_sparse_reads`。每项为 `(scope,ref,ranges)`，返回的租约与请求同序。第 1 步模拟端点收到一批、六段、4,088 B。第 2 步三行缺失共 1,752 B。第 3 步全命中，无读调用。三步均未重查 manifest。一次 SDK 合批可能在下层拆为多次 RPC 或多条 WR。

{{src O hisparse_onload/sparse_reads.py 241-251}}

### 紧凑视图如何寻址和释放

`lease.ranges` 使用对象内坐标。`lease.view` 将这些区间连续存放。`RangeMap` 记录每段的起点、右开终点和偏移修正量。块 17 的第二段为 `[26864,27448)`，之前只有 584 B，因此 `bias=584−26864=−26280`。`offset(26864,584)` 返回 584。实际复制 `lease.view[584:1168]` 到 `dst[37960:38544]`。

{{src O hisparse_onload/sparse_reads.py 199-227}}

{{src O hisparse_onload/sparse_reads.py 368-392}}

`CompactSource._bind` 只改源坐标。再调用 `compile_spans` 时，目标布局、行对对象和目标长度满足原条件才能复用校验后的计划。

{{src O hisparse_onload/layout.py 135-145}}

{{src O hisparse_onload/layout.py 152-167}}

`_copy_group` 可选已注册映射和批量打包。下列普通分支由 `_copy_read` 调用 `gather_rows`。`_submit` 在 CPU 同步复制，CUDA 分支返回携带事件和缓冲引用的 `Completion`。事件完成前保留源租约。完成状态未知时隔离资源并上报 `DrainError`，框架不能将该层交给 attention。

{{src O hisparse_onload/bridge.py 931-956}}

{{src O hisparse_onload/bridge.py 994-1019}}

{{src O hisparse_onload/bridge.py 481-504}}

{{src O hisparse_onload/ops.py 517-522}}

{{src O hisparse_onload/ops.py 345-366}}

{{src O hisparse_onload/ops.py 262-280}}

### 写回新行和切换可见版本

| 调用 | 输入与处理 | 此时能够读取的版本 |
|---|---|---|
| `PageTransfer.write` | `p=214` 写块 9 第 22 行，页内偏移 12,848 B。普通写时 `base_store` 提供旧版，`self.store` 接收新版。无写基页缓存时另读 37,376 B，保留原有行 | 旧页仍有效。这次整页读计入 `write_read_bytes`，不计入 4,088 B 缺行读 |
| `begin_write → write_blocks` | 按 `op_id,size` 预留本机窗口，复制基页，再按 `pairs` 覆盖新行。可由执行器接手等待和提交 | 窗口属于写租约，尚无新对象引用 |
| `_finish_write → commit_confirmed` | `done.wait()` 后提交。响应不明时以 `op_id` 复查并验证大小和摘要 | 确认后框架才安装新 `ObjectRef`，`valid` 由 `(1<<22)-1` 变为 `(1<<23)-1`。只有单独发布完整前缀清单才允许跨请求发现 |

{{src O hisparse_onload/bridge.py 1140-1168}}

{{src O hisparse_onload/bridge.py 1189-1212}}

{{src O hisparse_onload/ops.py 590-595}}

{{src O hisparse_onload/bridge.py 1219-1243}}

{{src O hisparse_onload/async_seal.py 12-26}}

若启用 `PrivateTail`，`append_tail` 可先返回本机私有页。异步封页仅接收符合条件的完整尾页。`DeferredSeals` 按队列深度和窗口预算限流，超出四分之一窗口的单页同步提交。异步分支保留 `(future,tail,install)`，由调用线程确认结果后安装，避免在提交完成前覆盖可读版本。D 的这组记录走普通写回。

{{src O hisparse_onload/async_seal.py 108-126}}

{{src O hisparse_onload/async_seal.py 127-142}}

{{src O hisparse_onload/async_seal.py 58-83}}
