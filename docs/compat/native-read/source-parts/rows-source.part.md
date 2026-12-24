## 每轮缺行从哪一张表取得字节

### 从 g 回到 ObjectRef

上游只传出缺行对。`g=1134`是源池行号。它既不包含层名，也不包含全局 DS 地址。使用哪一层的表，由当前 `runtime.external_source` 决定。

{{src V vllm/v1/hisparse/external_source.py 73-99}}

| `SourceLayer` 字段 | 含义 |
|---|---|
| `public / guard` | 公共传输对象，层间共享的安全检查、缺行导出及写流水状态 |
| `layout / page_rows / row_bytes / page_bytes / full_mask` | DS 源页的逻辑线性布局、页行数、每行字节、页长和满页有效位 |
| `num_pages / pages / retired` | 本机源块号上界、`dict[int,Page]`、最后一个别名消失后待回收的引用 |
| `writer_id / sequence` | 写操作的唯一标识前缀和本地递增序号，构造 `op_id` |

{{src V vllm/v1/hisparse/external_source.py 63-70}}

| `Page` 字段 | 来源和使用方式 |
|---|---|
| `ref` | 公共或已提交的私有 `ObjectRef`，或尚在本地的 `PrivateTail`。后者未必有 DS 对象键 |
| `transfer` | 公共页用本层 `public`。私有页可用 `for_store(owner.store)` 派生的写入和读取作用域 |
| `valid` | Python 整数位图。第 i 位表示本页第 i 行已写入，与本机块号、对象是否存在、设备热槽是否命中分属不同状态 |
| `owner` | 私有页的 `PrivateRequest` 生命周期。与 SDK 参数 `owner_client`、DS 对象所在 Worker 均不同 |
| `binding` | 公共页的 `PrefixBinding`，保持同一清单角色的逻辑引用 |
| `users` | 同一个 `Page` 对象被本层多少个源块条目引用。不能作为全局引用计数、请求总数或在途 DMA 数 |

{{src V vllm/v1/hisparse/external_source.py 326-351}}

{{src V vllm/v1/hisparse/external_source.py 352-380}}

{{src V vllm/v1/hisparse/external_source.py 381-393}}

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

{{first_gather}}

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
