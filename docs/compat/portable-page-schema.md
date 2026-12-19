# 跨设备和存储后端的 KV 页契约

[PageSchema](../../hisparse_onload/portable.py) 解决两个边界问题。生产者和消费者如何对同一份历史 KV 生成相同的页名，消费者如何在读数据前确认缓冲区里的字节可由本地 attention 正确解释。它复用 [ShardLayout、RowLayout 和 Segment](../../hisparse_onload/layout.py)，只产生地址无关的布局和页名。已有 DataSystem 键、manifest、读租约和算子 ABI 保持原样。选择这套契约的生产者和消费者需一起启用，旧前缀按原协议读或重新计算。

R7 的 [请求会话](../../hisparse_onload/session.py) 在页契约上增加了能力检查、累计前缀准入、缺行计划和按步消费边界。[统一回放](../../onload_tests/portable_onload_probe.py) 已在真实 DataSystem B089 双 worker 和 Mooncake 双客户端上用同一轨迹校验。现有框架钩子和新会话可以独立使用。参见 [字段流和状态机](residency-r7-design.md)、[Ascend 显式绑定与限制](r7-ascend-bridge.md) 和 [框架源码对照](hisparse-ascend-survey.md)。

## 共享页的身份

一份 v1 描述一层、一个 TP 分片、一个**已写满的逻辑页**。每个角色对应一个对象。角色列表排序后参与规范化，角色内的段顺序表示逻辑字节顺序，不能按物理偏移重排。

| 输入 | 生成方及检查 | 使用方 |
|---|---|---|
| `version` | 页和每个 `ShardLayout` 都固定为整数 1。拒绝未知版本、缺失和额外字段 | 适配器通过 `PageSchema.from_dict` 解析已约定的存储配置 |
| `model_digest` | 部署方约定模型兼容描述的 SHA-256，小写 64 位十六进制。至少覆盖权重和修订、LoRA、数值与量化方案、位置编码、注意力窗口、压缩映射及影响 KV 的模型配置 | 跨请求命中前比较。相同部署名称或相同行宽不能替代兼容描述 |
| `tp_rank, tp_size, layer` | 按模型全局层号，满足 `0 ≤ tp_rank < tp_size`，`layer ≥ 0`。分片轴、头分配等约定纳入模型摘要 | v1 不做跨并行度重分片，也不将不同流水段的局部第 0 层视为同一层 |
| `compression, page_rows` | 每个压缩行对应的原始 token 数与一页的逻辑行数，均为正整数。同页所有角色的 `page_rows` 一致 | `page_tokens = compression × page_rows`。一页 64 行、压缩率 4 覆盖 256 个 token。压缩位置、滑窗和尾行有效性仍由框架判断 |
| `role, encoding, row_shape` | 唯一角色、精确编码标识、正整数维度。角色名和编码区分大小写 | 即使字节数相同，K/V、不同维度和 INT8/E4M3FN 也须独立判断 |
| `page_bytes, segments` | 每个对象的完整字节数及有序的 `[offset, stride, length]`。各段在整页内互不重叠。padding 不列为有效段 | 存储端必须匹配 `ObjectRef.size`，目的端可用不同物理步长、间隙和段边界 |

模型摘要由框架或部署方生成，代码校验格式并做精确比对。v1 不会从模型名称推断兼容性。请求方传给 `page_key` 的是截至本页末尾的**累计前缀身份**，需包含位置起点、前序页历史、token 序列，以及会改变同一 token 序列语义的多模态输入等。推荐直接使用框架的稳定前缀摘要。租户隔离继续由存储 namespace 和访问控制保证。不要把页号、请求 ID 或末页 token 单独作为前缀身份。

### 指纹和键

1. 每个分片按 `ShardLayout.to_dict()` 编码，按角色名升序排列。对整个 `PageSchema.to_dict()` 以 `json.dumps(record, sort_keys=True, ensure_ascii=True, separators=(",", ":"))` 规范化，取 ASCII 字节的 SHA-256 十六进制串作为 `fingerprint`。这是存储布局指纹，覆盖物理段和页面跨度。设备地址、owner、注册句柄和传输协议都不参与。
2. 用同一序列化方法对数组 `[storage.fingerprint, prefix]` 编码。页名为 `hp1.` 加该数组的 SHA-256 十六进制串。不同后端可用相同逻辑名，各自将它映射到内部键。存储类型、后端可见性和跨集群复制仍独立管理。
3. 消费者必须根据**生产者存储配置**计算页名。目的端 HBM 可以有不同的物理布局，用目的指纹查找会造成假 miss。配置可由部署控制面分发，按模型和层预解析，无须随每行或每次读取传输。当前未新增远程 schema 注册表和自动协商 RPC。

以下向量可供不同语言的实现对照。示例使用固定测试摘要，实际部署应按上表生成。

```python
from hashlib import sha256
from hisparse_onload import RowLayout, ShardLayout
from hisparse_onload.portable import PageSchema

storage = PageSchema(
    model_digest=sha256(b"model-v1").hexdigest(), tp_rank=0, tp_size=2,
    layer=7, compression=1,
    shards=tuple(ShardLayout(role, "u8", (2, 4), RowLayout.linear(4, 8))
                 for role in ("V", "K")),
)
assert storage.fingerprint == "8dbbd00870a8962d2d7d9c21b3277a867061e7e451a6956d71e17c14f4cba2a8"
assert storage.page_key("prefix:4") == "hp1.3d6c590a954e755a117cea5c04cad396675ea8a795a3c2e77fe2a428adeb083e"
```

## 数据流和读取边界

```mermaid
flowchart TD
    P[模型与分片描述加累计前缀] --> K[用存储 schema 计算 page_key]
    K --> W[生产者提交全部角色的对象]
    W --> M[发布完整 manifest]
    K --> R[消费者准入 resolve_snapshot]
    M --> R
    R --> H[retain 持有逻辑引用]
    H --> B{角色齐全且兼容<br/>各对象大小匹配}
    B -->|否| X[拒绝复用并按框架策略重算]
    B -->|是| L[为每个角色生成成对 RowLayout]
    L --> A[按真实 miss 生成行对]
    A --> G[PageTransfer 按策略取数并搬移]
    G --> C{完成且数据通过校验}
    C -->|是| T[允许 attention 使用并继续下一步]
    C -->|否| F[屏蔽异常目标并处理未排空的传输]
    T --> A
```

- 写入时在同一角色集合完成后再 `publish_manifest(page_key, refs, op_id=..., required_roles=...)`。跨生产者竞选沿用后端既有的完整发布协议。私有 decode 尾页、未填满的末页、跨层原子可见性和请求释放由现有框架管理。
- 准入时用 `snapshot = store.resolve_snapshot([key])`，再在 `with snapshot.retain(key) as held` 生命周期内执行 `bound = storage.bind_manifest(hot, held)`。该函数首先核对角色集合、全部分片语义和对象大小，返回 `role → (src_layout, dst_layout)`。应在任何角色提交搬移前完成这一检查。单个对象可调用 `storage.read_layouts(hot, role, ref.size)`，调用方另负责检查 manifest 完整性。
- 每步复用已绑定的布局，只生成真实缺失的 `(source_row, destination_slot)`。例如 `tx.gather_batch([(held[r], out, *bound[r], pairs) for r in held])`。对象换代或布局变化时重新绑定。PageTransfer 继续执行区间选择、读租约、校验、搬移及完成处理。布局检查不替代对象摘要、设备可达性检查和写入可见性确认。
- 对同一角色按逻辑字节流依次对齐两侧段边界。源为 `[576, 8]`，目标为 `[448, 136]` 时，两边均细分为 `[448, 128, 8]`，继承原段步长且只调整偏移。只要段长完全相同就原样复用布局。该过程不会重排头、执行转置、量化、反量化或创建整页中转副本。物理段的声明顺序必须符合编码规定，适配器须为其正确性负责。
- v1 要求存储和目的 schema 的逻辑页行数相同。若设备的块宽也改变，先由适配器完成逻辑行到目标块的重新映射。单纯的页间 HMA 间隙直接用 `page_bytes` 表达。各角色共享同一目标缓冲时，适配器还需保证各自的写入范围互不覆盖。

## 已检查的编码与案例

| 编码 | 行语义和验证 | 测试 |
|---|---|---|
| `u8`、`uint8`、`int8`、`float16-le`、`bfloat16-le`、`float32-le` | 总段长等于形状元素数乘以元素宽度，编码名精确匹配 | 独立 K/V 对象读到同一交错缓冲，两次持有相同前缀 |
| `ascend-c8-int8-le-v1`、`ascend-c8-e4m3fn-le-v1` | `(576,)`，512 B NoPE、128 B BF16 RoPE、16 B FP32 scale。C8 代表编码，压缩率另填 | 每页 128 个有效行，每行 656 B，目的物理跨度为 132 行。跨两页校验起始偏移、间隙和哨兵，拒绝等宽错误编码 |
| `dsv4-e4m3-ue8m0-le-v1` | `(512,)`，448 B E4M3、128 B BF16 RoPE 和 8 B scale 区。此处的编码名称由本工程约定 | 64 行、37,440 B 存储页，含 64 B 页尾填充。真实 SDK 区间读取两行有效负载 1,168 B，并反向写回验证未选中区域 |

其他显式编码作为扩展名按字符串、形状和有效字节数精确比较。其数值格式、字节序与量化参数需由两侧预先约定，代码不会检查未知编码内部结构。模型配置和段描述应来自可信部署配置。此契约只能发现声明之间的冲突，无法识别生产方将同宽的 K 和 V 内容错误贴标。

### 本地验证

```bash
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 python3 -B -m unittest -v onload_tests.test_portable onload_tests.test_mooncake
```

CPU 用例使用固定输入并对完整输出做字节级比对。本机 6 个页契约用例和 17 个 Mooncake 适配器用例均通过。该命令不启动真实 Mooncake 集群或 DataSystem 服务，也不证明 NPU/GPU 算子精度、设备直写或现场 p99。后续新平台应先用相同向量验证格式，再对照设备原生行解析器与 attention 输出，最后分开测试本地、staged 和直写路径。
