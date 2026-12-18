# R5　按页发布 KV，按本步缺失的字节读取

[元数据管理和双 worker 实测](residency-r5-metadata.md) · [现场执行与迭代任务](residency-r5-field.md) · [R4 数据复核、前缀和池端批读](residency-r4-review-and-r5.md) · [环境重建](rh2d-environment.md)

## 需求与判断

长上下文和并发解码使本地 DRAM 无法驻留全部历史。每步先判断 HBM 驻留和本机热缓存，只有真正缺失的行才进入远端读计划。同一步补齐且消费流可见后，attention 才能使用新槽位。非持久的独占尾页可以在本机追加，封页时提交，跨请求共享始终以完整、不可变、依赖齐全的页为边界。

旧链路有三个直接约束。HiSparse 的 `acquire_read(s)` 持有完整对象，`get_read_only_buffers` 取回整段，旧 `ObjectRef.digest` 只能校验完整对象。B089 底层已有连续范围读，较新版本也保留 worker 范围协议。此前缺少两版通用的、能证明局部内容正确的读取接口。小消息还会牺牲聚合、增加同键原生调用和本机拼接成本。

**保留页和对象，允许读取对象的可验证子集。** 一个逻辑页可按层、角色和平面映射多个对象。公共 manifest 仍在全部分片成立后发布。读者已持有该不可变版本，局部读取不改变共享边界。每行建对象会扩大键、目录条目、独立生命周期和回收数量。批处理、在途合并和本机命中使目录 RPC 数并不必然等于行数。

| 决策时刻 | 可选方案 | 依据与代价 |
|---|---|---|
| 发布前 | 不建索引、按行宽或若干行建校验表 | 写入频率、预计冷读次数、元数据预算。新增摘要提升写入 CPU、引用和序列化体积 |
| 单次冷读 | 一个区间、多个区间、填平短间隙、整对象 | 对齐后的覆盖率、同键分轮、拼接峰值、额外固定成本 |
| 热页准入 | 本次读整页，之后复用 | 高频访问减少将来读次数。整页占空间，稀疏片段不得作为整页命中 |
| 源端交付 | staged 在 A 校验和重定位，required 在 B 校验和重定位 | staged 可能减少 B→A 字节。原 required 已只写选中行，主要可节省 B 的物化、校验和控制开销 |

`resolve_snapshot(keys)` 在一次准入内复用去重的角色映射。调度器探测、worker 准入、交接和重连各有自己的有效期。每个请求仍须独立 retain 和 release。后续 decode 从页表取引用。引用中有身份、长度、摘要、持久属性、操作标识和可选分块表，不常驻有效物理地址。命中现有租约或热缓存可以省下一次物化。新冷读仍调用本机 worker，远端位置和可用性由 DataSystem 处理。

## 实现思路与流程

~~~mermaid
flowchart TD
  T["本层 top-k，先判 HBM"] --> H{"还缺行吗"}
  H -- 否 --> A["attention"]
  H -- 是 --> P["页表、私有尾页与本机缓存"]
  P -- 命中 --> L["仅将缺行写入热槽"]
  P -- 冷读 --> D{"传输模式"}
  D -- staged --> S["A 按布局编译源区间和目的槽"]
  D -- required --> B["A 授权目标，B 验证引用、计划和源缓存"]
  S --> G["按对象选粒度，校验块对齐，相邻合并"]
  B --> G
  G --> Q{"整页准入、无索引或取整页更便宜"}
  Q -- 是 --> F["整对象读和完整摘要"]
  Q -- 否 --> I["区间读和逐块摘要，生成紧凑视图"]
  I --> M["覆盖检查并重定位源偏移"]
  F --> M
  M -- staged --> L
  M -- required --> R["B 提交源 SGE，按 rail 排空并确认 A 可见"]
  L --> A
  R --> A
  A --> W["写新增行，私有尾页追加或封存，下一层或下一步"]
~~~

~~~mermaid
sequenceDiagram
  participant F as 框架
  participant A as A 的 PageTransfer
  participant S as 读端 SDK
  participant W as 本机 worker 与目录
  participant B as B 的授权服务
  participant G as A 的 GPU
  F->>A: ref、布局和 miss 行到槽位
  alt staged
    A->>S: 一个批次内的对象与区间
    S->>W: 每轮每键一个范围，冷读时跨机取数
    W-->>S: 原生只读缓冲
    S-->>A: 校验后的 leases 和 ranges
    A->>G: 重定位源，gather，等待完成
  else required 的批量协议
    A->>B: 导出授权、不可变身份和原始跨度
    B->>S: 在 B 用授权的真实 ObjectRef 读取
    S->>W: B 本机整对象或区间读
    S-->>B: leases 和 ranges
    B->>G: 重定位源 SGE，目标范围不变
    B-->>A: CQ 排空回执、各路计数、策略签名
    A->>G: 验证消费流可见性，释放导出
  end
  A-->>F: 本步全部成功后才允许消费
~~~

图中 SDK 和本机 worker 随模式位于 A 或 B。读取失败阻止本步消费。已完成的前一批可能已写入目标，调用者须丢弃失败步，不能假定 GPU 写可以回滚。

## 实现设计

### 字段与地址

| 调用点 | 输入和处理 | 下游收到的字段 |
|---|---|---|
| vLLM `external_prefix.py`、SGLang `hisparse_datasystem.py` | 按可连续复用前缀解析一次快照，独立持有页，合批导入 indexer。按驻留结果产生缺行 | 页角色的 `ObjectRef`、有序 `pairs=(src_row,dst_slot)`、源与目标布局 |
| [布局编译](../../hisparse_onload/layout.py) | 每个 segment 按页步长、行步长和偏移形成字节跨度，检查目标容量 | `(src_offset,dst_offset,nbytes)`。保留顺序、重复源和不同目的位置 |
| [粒度选择](../../hisparse_onload/sparse_reads.py) | 按引用对源跨度求并集，向校验块外扩，截断尾块，选区间或整对象 | `[(ref, [(offset,length), ...]), ...]`。每项的 offset 都相对原对象 |
| 两版 `yr.datasystem.hisparse` | 检查作用域、索引版本、计费窗口和在途共享。调用 `acquire_sparse_reads`，返回前逐块验真 | `(leases, stats)`。顺序对应输入，`lease.view` 只读，`lease.ranges` 保存原坐标，整页为 `((0,size),)` |
| [staged](../../hisparse_onload/bridge.py) | `CompactSource` 和 `RangeMap` 把原偏移改成累计长度加段内偏移。普通 gather 与 packed 计划共用映射 | 源地址为 view 基址加紧凑偏移。目标槽和 attention 索引保持原值 |
| [required](../../hisparse_onload/owner_gather.py) | A 传有界区域和身份。B 从已授权作用域取得完整引用，重算计划、获取并校验所有源，重映射 WR 内的源 SGE | 目的地址、WR 划分、每路字节及 SGE 数保持原值。逐源绑定与排空，回执后 A 等待可见性 |

例取逻辑位置 3、17、42、70，每页 64 行，行宽与校验块均为 4,096 B。第一页需 3 个不连续区间，第二页需 1 个。假设本次不桥接间隙且采用稀疏策略。

| token 位置 p | 逻辑页与行号 divmod(p,64) | 对象内源偏移 | 对应页的紧凑 view 内偏移 |
|---:|---|---:|---:|
| 3 | 0，3 | 12,288 | 0 |
| 17 | 0，17 | 69,632 | 4,096 |
| 42 | 0，42 | 172,032 | 8,192 |
| 70 | 1，6 | 24,576 | 0 |

对每个分段先求 `s=segment.offset + row × segment.stride`。对象内还有多页时用布局编译器加物理页步长。所需跨度 `[s,s+n)` 必须完全在已验证区间 `[aᵢ,aᵢ+lᵢ)` 内。实际字节地址为 `view.base + Σ(j<i) lⱼ + s − aᵢ`。不同页的 view 独立。重复源行可写入多个目的槽，无需重复取数。目标按自身布局计算，不能将紧凑序号作为 token 或 attention 索引。

### 写侧元数据预算

设对象 P 字节、校验块 C 字节，块数 `N=ceil(P/C)`。新格式 `data2` 保留整对象 SHA-256，并将长度、整摘要、实际 C 和按序的块摘要表绑定到不可变键。表的原始长度为 `32N`，单份 Base64 长度为 `4×ceil(32N/3)`。读侧验证版本绑定，逐个校验已取块。未触及块的损坏要等读取该块或整对象时才能发现。元数据的可信性仍依赖授权和不可变发布。

- `HISPARSE_SPARSE_CHUNK_BYTES` 默认为 0，沿用旧格式。可指定正整数字节数，包括 576、1152、4096。实际 C 从此值按两倍增加，最多 4096 个块。只有一块时保留原格式。
- `HISPARSE_CHUNK_INDEX_MAX_BPS` 默认为 0，表示额外预算关闭。正值 1 到 10000 限定单份编码表占 P 的万分比。预算容不下两个块时不建表。100 代表 1%。同一操作重试必须保持相同格式参数。
- 单份表预算只约束表。成功写入的 `write_record_bytes` 统计 intent 和 receipt 的逻辑序列化字节，私有数据收据模式仅一份。另看 `write_indexed_objects/bytes`、`write_chunk_count/table_bytes/base64_bytes`。manifest、交接、目录协议、重试和缓存驻留另计。表随引用携带，读取不增加逐块对象和逐块引用。
- 比较一个对象的预期生命周期时，先估算建表用时、额外记录的写入和准入用时。只有未来所有冷读节省的服务时间总和足以覆盖这些开销才值得建表。共享前缀、多次冷读、大对象更有机会摊销。小对象、低复用新增尾页可关闭索引或限制表预算。读取已有引用以实际 C 为准。

### 读侧选择与成本

| 环境变量 | 默认 | 生效规则 |
|---|---:|---|
| `HISPARSE_READ_POLICY` | 0 | 0 整页，1 优先区间，2 按当前对象选择。库也接受 page、sparse、auto，矩阵用整数 |
| `HISPARSE_READ_MAX_RANGES` | 8 | 每个对象最多 1 到 4096 段。超出时保留最大的空洞，以最少的补读字节减少分轮 |
| `HISPARSE_READ_MERGE_GAP_BYTES` | 0 | 允许一并取回的小间隙。零也会合并相邻段和交叠段 |
| `HISPARSE_READ_RANGE_COST_BYTES` | 0 | 额外同键分轮的等价字节 R。auto 还合并间隙不超过 R 的段 |
| `HISPARSE_READ_FIXED_COST_BYTES` | 0 | 使用区间路径相对整页路径的额外固定成本 F，包括丢失整页聚合的可能代价 |
| `HISPARSE_READ_MAX_PERCENT` | 65 | auto 的成本阈值，1 到 100 |

设合并后为 k 个区间，共 S 字节。auto 仅在 `100 × [S + F + (k−1)R] ≤ P × MAX_PERCENT` 时考虑区间读。多段拼接还要求 `2S ≤ P`。单段直接持有原生缓冲，多段先校验再拼接，SDK 同时预留原生载荷和紧凑载荷。小窗口下拆批或在提交前选整页。满页准入、整页预取、旧对象和缺区间能力时继续整页校验。跨请求 scoped 合批与精准模式当前分开测试，精准模式在同一作用域内合批。

F、R 是可校准参数，默认零不代表控制成本为零。分别对 A、B 测量整页、等字节单段和多段的服务时间。用实测有效字节率乘附加秒数，扣除传输字节变化，换算为等价字节。在留出集复核。多个对象同轮可合批，额外调用受最碎对象影响，逐对象决策只是近似。此版本没有在线学习、自动修改摘要表或按热度重新分块。

## 详细设计与故障边界

- `KVClient.read_intervals` 以输入顺序返回只读 buffer。相同 key 的不同区间分轮，不同 key 每轮最多 10000 项。一次原生调用可能有多次内部请求。B089 复用原生 Read 并校验 mmap 结果，较新版本在本机 worker 路由恢复 Read，重试保留范围。B 端使用连接 B 本机的 reader，主线要启用本机缓存路由，不能用仅写远端的 client。
- 目录查询携带 `skip_add_location`，避免 master 与 owner 共址时顺带返回整对象或预登记 A。副本确认和供其他节点读取都要求完整 SHM。含短读或非零起点的批次绕过整对象 URMA 聚合，按逐对象范围取数。局部载荷与 worker 的 SHM 容量预留是两项指标。
- 相同不可变引用和相同对齐计划可共用在途读取，逻辑租约独立。短读、坏块、越权、缺口、映射不一致均失败。一个批次先校验再发往目的地。超时、CQ 或可见性未确认时隔离映射、目标和读保护，禁止重放、回退和提前释放。只在确认排空后释放。
- required 需要 `rh2d_multirail.device_gather_limit=1..64`，`HISPARSE_DIRECT_DEPTH=1` 和[三个站点回调](residency-r4-review-and-r5.md#现场插件还需实现的契约)。旧单对象路径保留整页源校验。B 独立加载策略，回执带有效签名，计时不接受 A/B 策略漂移。A 不向 B 下发授权外的读取，B 必须从可信映射取得含块表的引用。多段拼接可能增加 B 的 CPU 复制和注册成本，需确认站点支持注册该视图。
- 升级所有 reader、writer、清理进程、两端 worker 与 master、原生库、Python 绑定和站点服务，先用新命名空间。新 SDK 可读旧对象，旧 SDK 读不了新引用。能力探测无法确认旧 worker 版本。回退先设策略 0，仍使用新 SDK 消费存量，停止新增索引并排空、迁移或按授权清理新命名空间后才能降版。

## 两组放大率与验证证据

[布局程序](../../onload_tests/sparse_layouts.py) 对每个目的字节与哨兵独立比对。两组例子采用不同布局。C4 一页为 64 × 576 B value、64 × 8 B scale 和 64 B padding。16 行只算 value 时是 9,216 B，37,440 / 9,216 = 4.0625。实际搬运包括 scale，分母为 9,344 B，放大约 **4.01×**。另一组等价字节示例为 4 个 73,728 B 线性对象，每个读两行，每行 1,152 B，294,912 / 9,216 = **32×**。这是按已知字节数构造的行分布，未还原现场每个偏移。

| CPU fixture，一次冷读 | 整页物化 B | 优先区间 B | auto 物化 B | auto 的模拟原生调用 | 单份表合计 B |
|---|---:|---:|---:|---:|---:|
| C4 连续 16 行，576 B 块 | 37,440 | 9,792 | 9,792 | 2 | 2,776 |
| C4 间隔 4 行，576 B 块 | 37,440 | 25,344 | 37,440 | 1 | 2,776 |
| 四个线性对象，576 B 块 | 294,912 | 9,216 | 9,216 | 2 | 21,856 |
| C4 连续 16 行，1% 预算 | 37,440 | 9,792 | 9,792 | 2 | 216 |
| C4 间隔 4 行，1% 预算 | 37,440 | 37,440 | 37,440 | 1 | 216 |
| 四个线性对象，1% 预算 | 294,912 | 36,864 | 36,864 | 2 | 2,736 |

前三行 R=0，后三行 R=4096，均为测试参数。对连续 C4，预算将块扩大至 9,216 B，仍准确覆盖连续 value 和含 scale 的尾块，单份表由 2,776 降到 216 B。本例写入 intent 加 receipt 从 6,354 降到 1,236 B。对线性四对象，1% 预算让实际块宽变成 4,608 B，读放大从 1× 增至 4×，两份记录合计从 46,920 降至 8,688 B。若只冷读一次，未限预算方案比限预算方案少读 27,648 B，却多写 38,232 B 逻辑元数据。重复两次才可能在简单等成本字节模型中占优。真实阈值还要考虑两端带宽、元数据校验回读、固定时延和缓存命中，不能直接按字节推断 p99。

[增长式回放](../../onload_tests/test_sparse_reads.py) 采用 4 个请求、4 并发、2 层、512 行历史、20 步、16 行页、2 头 × 32 维、FP16、top-k 8、热点比例 0.9、种子 2026。三策略的 trace、batch 调度和有效选行一致，每组验证 160 次 attention 和 160 个新增行，结束窗口归零。校验块 256 B，split-kv 每片 128 B。表中为 SDK 新物化量，选中行还可来自本机私有尾页。

| 布局 | 整页 B | 优先区间 B | auto B |
|---|---:|---:|---:|
| linear | 1,744,896 | 202,752 | 202,752 |
| split-kv | 1,744,896 | 202,752 | 202,752 |
| plane-major | 1,744,896 | 387,072 | 394,752 |
| head-major | 1,744,896 | 709,632 | 770,048 |
| padded | 2,181,120 | 346,880 | 346,880 |

### 开发机验收记录

| 层次 | 实测范围 |
|---|---|
| B089，基线 abbfde3b6 | 改动的 5 个产品 C++ 单元增量编译链接，3 项绑定分批测试、单 worker 边界和两个真实回环 CPU worker 通过。master 与 owner 共址。非对齐请求共选 4,133 B，2 轮取回 16,384 B 校验块。576 B 和 4096 B 两种分块均通过探针。两轮区间、sparse、auto 后 A 副本均为 0，整页读后为 2，窗口归零 |
| 较新 DataSystem 开发线 | 6 个改动的产品 C++ 单元独立编译，原生 gather 布局 15 项和 Python 分批 4 项通过。旧缓存来自 5b4a04f83，和主线开发基线的 ThreadPool、GetRequest 等 ABI 不匹配，增量链接失败。没有将混合库作为可部署制品。待干净构建和双 worker 验收 |
| Python SDK | 隔离加载源码，B089 108 项、较新版本 107 项通过。覆盖不可变版本、预算、完整性、丢回执、在途共享、跨请求引用、私有及交接边界 |
| 共享算子与回放 | 两个 SDK 各发现 600 项，通过 588 项，12 项 CUDA 相关跳过。覆盖选行、故障、持有、稀疏与整页混批、缓存准入、异步封页、模拟多路 SGEs 和 CQ。模拟直通样例里 B 校验 512 B、两路 2 个 WR 共 4 个 SGE，A 收到 48 B，未在 A 物化整页 |
| 框架 | 每个 SDK 下 vLLM 24 项、SGLang 39 项 CPU 适配测试在默认和开启分块、auto、活动清单两种配置均通过。vLLM ruff-check、ruff-format 和 typos 通过，完整 pre-commit 在安装 markdownlint-cli2 环境时超时 |
| 历史证据 | R4 复核校验了 56 次运行、64 组来源、18,933 个样本。未把 R4 估算的逻辑区间当作本轮硬件结果 |

本机为 4 核 8 GiB，未运行 UB 硬件、GPU、两台物理主机、现场专用 provider 或真实模型。没有实测跨机带宽、GPU 直写、p99 收益或模型 TTFT/TPOT。原生试验只在隔离回环环境使用临时构建目录。旧 worker、已建全量副本、SHM 分配、慢路径回源都可能让物理字节与 SDK 计数不同。

### 复核命令

在共享目录激活已装 NumPy、CPU PyTorch、框架依赖的测试环境。每次把 `DS_TREE` 指向一个 DataSystem 源码树，`VLLM_TREE` 与 `SGLANG_TREE` 指向两个框架。隔离包只用于 Python 逻辑回归。真实 worker 测试用配套安装环境。

~~~bash
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1
pkg=$(mktemp -d)
mkdir -p "$pkg/yr/datasystem"
ln -s "$DS_TREE/python/yr/datasystem/hisparse.py" "$pkg/yr/datasystem/hisparse.py"
(
  export PYTHONPATH="$pkg:$PWD:$VLLM_TREE:${PYTHONPATH:-}"
  python3 -S -B -m unittest discover -s "$DS_TREE/tests/python" -p test_hisparse.py
  python3 -m unittest discover -v -s onload_tests -t . -p 'test_*.py'
  python3 "$VLLM_TREE/tests/v1/kv_connector/unit/test_hisparse_external_source.py"
  python3 "$SGLANG_TREE/test/manual/mem_cache/test_hisparse_datasystem_cpu.py"
  python3 -m onload_tests.sparse_layouts
  python3 -m onload_tests.sparse_layouts --bps 100 --cost 4096
)
(cd "$DS_TREE" && git diff --check && python3 -B scripts/ai_context/validate_module_metadata.py)
python3 -S -m onload_tests.residency_matched plan --five
~~~

本机缓存验证的实际命令如下。临时脚本依赖此开发机先前的构建缓存，不随仓库发布。它们按原 compile_commands.json 在临时目录单核重编，限制单进程地址空间，不覆盖现有库。现场使用[正式构建和探针](residency-r5-field.md)，不要拷贝这些临时制品。

~~~bash
lab=$(cat /tmp/hs-native-ranges-dir)
python3 "$lab/build.py" b089
python3 "$lab/compile_sender.py" modern
python3 "$lab/gtest.py"
nice -n 12 bash "$lab/runs.sh" b089
~~~
