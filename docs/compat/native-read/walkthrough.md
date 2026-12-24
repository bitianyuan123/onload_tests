# 按一条真实轨迹复核八步 decode

本章核对选中行、目标槽、读取字节和写回附加读。用[采集脚本](capture_cpu.py)执行两版 SDK 源码，保存[逐步观测值和摘要](decode-evidence.csv)。测试端点取代最后一跳 `KVClient`，因此没有实测的 RPC、URMA、HBM、模型执行时间。本章给出可审计的操作数量。线上时间放在[性能报告](performance.md)。

## 固定输入和实验边界

- 输入来自 `hisparse-lab/scripts/native_read.py:14–62` 校验的 HS-023 样本，文件 SHA-256 为 `ce16eda5db6c0ec963a9fcd8a6ccec44a5e39589133dcd660053fdcac68778bf`。回放交替使用两组真实 top-k。行内容来自固定随机种子 4090，缺行由 CPU 标签和 LRU 重建，后六步不能当作六条新采集的模型轨迹。
- 2 请求，每请求 4,096 历史行，1 层，64 行/页，线性 584 B/行。`adapter.mirror(history,0)` 先构造 128 个历史页。`append` 每四步新增一行。计数包括前两步预热，排除历史准备和退出清理。
- 分别调用 vLLM `SourceLayer` 与 SGLang `DataSystemPageSource`。`worker/client` 两种 SDK 选择、尾页预算 0/1 MiB、两版 DS，各自独立构造会话。每组均逐步对比所有选中位置与全量历史，退出检查 SDK 窗口和测试对象归零。
- `MockEndpoint` 的 A、B 共享一份 Python 字典。`native_read_intervals` 按实际输入切片返回，测试实现生成的 WR 计数没有物理含义。`strict` 是回放逐步比对，存储策略为 `integrity_mode=standard`。二者独立。

## 从第 1 步首个选中页看地址变化

第一个请求前四个逻辑行是 427、430、438、439，目的槽是 0、1、2、3。该页恰好选中这四行。`divmod(427,64)=(6,43)`。vLLM 使用 `source_base(0)=64`，所以 `SourceLayer.pages[7]` 指向源页。SGLang 的请求局部索引是 `pages[0,6]`。二者在回放中读取内容相同，私有对象键无需相同。

```mermaid
flowchart TB
  X["p = 427, 430, 438, 439"] -->|"divmod(p + 64,64)"| V["vLLM · block 7, i"]
  X -->|"divmod(p,64)"| S["SGLang · (0,6), i"]
  V -->|"pages[7].ref, pairs"| R["ref · i = 43, 46, 54, 55"]
  S -->|"pages[0,6][1], pairs"| R
  R -->|"compile_spans → choose_ranges"| U["(25112,584) · (26864,584) · (31536,1168)"]
  U -->|"acquire_scoped_sparse_reads → lease.view"| W["紧凑窗口 2336 B"]
  W -->|"RangeMap.offset → CPU 拷贝"| G["target · 0, 584, 1168, 1752 B"]
```

| 原始位置 | 页内偏移 | 包含该行的区间 `(offset,len)` | `view` 中的相对偏移 | 槽位 |
|---:|---:|---|---:|---:|
| 427 | 25,112 | (25112,584) | 0 | 0 |
| 430 | 26,864 | (26864,584) | 584 | 1 |
| 438 | 31,536 | (31536,1168) | 1,168 | 2 |
| 439 | 32,120 | (31536,1168) | 1,752 | 3 |

按整页取 37,376 B，本页精确请求 2,336 B，局部放大比为 16。相邻两行可以并入一个区间，页号与页内行的算法不变。区间紧凑排列后，绝不能在本地从 `view + 43×584` 取第一行。对其他请求还要加目的请求槽基址。

## 对照两轮的实际读取

[逐行核对脚本](capture_rows.py)在 `native_read_intervals` 记录每个键的区间，在 `_copy_leases` 检查返回范围并保存每个待写槽对应的源字节。对所有八步确认目标槽集合恰为缺行集合，再把每个缺行的框架页表项、`ref`、页内行和最终字节逐一对照。命中行不需要进读计划。原回放的 `verify` 另以完整历史为所有选中位置验值。

[逐行观测](row-evidence.csv)仅保留前两步的 5 个关注位置，按框架、请求、步号和原始列号 `rank` 编排。无尾页，`worker/client` 两次选路的坐标和摘要一致。两个框架各保留 14 条。空白表示本步没有为了该行查询源对象，不能填成零偏移。

| 第二个请求 | 第 1 步 | 第 2 步 |
|---|---|---|
| 430 | 第 1 列，取对象偏移 26,864，视图偏移 584，写槽 577 | 第 0 列，仍读槽 577，摘要前缀 `6b45b087de0cd4f1` 不变 |
| 390 | 未被选中 | 第 2 列，取对象偏移 3,504，落在区间 (2920,1168) 内，视图偏移 584，写槽 1087 |

页号、槽号与列号均从零起算。两次偏移 584 对应不同的读取视图。完整物理地址演算见[第二个请求的例子](topk.md)。

## 两个框架的合批边界

[合批探针](capture_scopes.py)在 `HiSparseStore._acquire_sparse_reads` 入口记录 `scoped`、本次不同 Store 实例数和不同 `ObjectRef` 数。仅统计补行的稀疏 API。基页整读、写后校验、私有尾页本地读各有自己的计数。两版 SDK 的[实测记录](scope-evidence.csv)相同。

- **第 1 步**　两框架都通过一次 `acquire_scoped_sparse_reads` 读取 60 个不同对象。vLLM 的 60 个源块属于 60 个私有作用域，SGLang 的 60 个对象只属于 2 个请求作用域。前者的 `SourceLayer._write` 可以独立回收或分离块，后者由 `new_request` 创建一个请求级私有 Store。
- **第 8 步，保留尾页**　每个框架都读了两批历史对象，每批 28 个。vLLM 每批 28 个作用域仍需 `acquire_scoped_sparse_reads`。SGLang 每批只剩一个作用域，走 `acquire_sparse_reads`。相同的批次数、字节数和输出摘要没有揭示这组 API 差异。

作用域只管理对象归属与生命周期。多个作用域可共享同一读会话和锁，不能把作用域数解释成连接数或 RPC 次数。交互表中的加号分隔实际调用，固定选择的步骤同时更新两种尾页配置。

## 八步账目

`keys` 是各次调用中不同键数之和，`fresh` 是回放以来首次出现在区间读取中的键数。它不包含已在历史准备中写过但未读的键。`calls` 包含镜像期间的基页读，`sizes` 用加号按实际调用顺序分隔每批大小。`sets` 是测试端点收到的 `set_immutable` 次数。`verify_bytes` 是提交验证取回的对象字节，另列，未重复计入 `payload`。

| 步 | 缺行 | 新增行 | 无尾页 calls | keys / fresh | 区间 | payload B | 其中基页 B | sets / verify_bytes | 开尾页 calls / payload B |
|---:|---:|---:|---:|---|---:|---:|---:|---|---|
| 1 | 1024 | 0 | 1 | 60 / 60 | 418 | 598016 | 0 | 0 / 0 | 1 / 598016 |
| 2 | 216 | 0 | 1 | 56 / 0 | 184 | 126144 | 0 | 0 / 0 | 1 / 126144 |
| 3 | 214 | 0 | 1 | 54 / 0 | 188 | 124976 | 0 | 0 / 0 | 1 / 124976 |
| 4 | 216 | 2 | 1 | 58 / 2 | 184 | 126144 | 0 | 6 / 74752 | 2 / 124976 |
| 5 | 214 | 0 | 1 | 54 / 0 | 188 | 124976 | 0 | 0 / 0 | 1 / 124976 |
| 6 | 214 | 0 | 1 | 56 / 0 | 182 | 124976 | 0 | 0 / 0 | 1 / 124976 |
| 7 | 214 | 0 | 1 | 54 / 0 | 188 | 124976 | 0 | 0 / 0 | 1 / 124976 |
| 8 | 216 | 2 | 3 | 60 / 2 | 186 | 200896 | 74752 | 6 / 74752 | 2 / 124976 |

### 第 8 步的三个读取调用

写入部分按操作类型汇总两请求的数量。同一请求必须先备齐基页再改写，不约束两个请求的操作交错顺序。

```mermaid
sequenceDiagram
  participant F as adapter
  participant T as 运行库
  participant S as SDK
  participant B as MockEndpoint
  alt tail_budget = 0
    F->>T: mirror / append → write(base_ref)
    T->>S: acquire_read(base_ref)
    S->>B: native_read_intervals · 两次各 37376 B
    T->>S: begin_write(op_id,size)
    S-->>T: WriteLease.view
    T->>T: 写入原内容 → write_blocks → wait
    T->>S: commit_confirmed → commit
    S->>B: set_immutable 合计 6 次，校验 74752 B
    F->>T: gather_scoped · 216 行
    T->>S: acquire_scoped_sparse_reads
    S->>B: native_read_intervals · 126144 B
  else tail_budget = 1 MiB
    F->>T: mirror / append → write
    T->>T: append_tail → write_blocks → wait
    F->>T: gather_scoped · 216 行
    loop 每个请求的连续读组
      alt vLLM · 28 个作用域
        T->>S: acquire_scoped_sparse_reads
      else SGLang · 1 个作用域
        T->>S: acquire_sparse_reads
      end
      S->>B: native_read_intervals · 62488 B
      T->>T: _gather_separate → PrivateTail.gather_batch
    end
  end
```

1. 第 4 步新建两个部分页，第 8 步各追加一行。无尾页时先读回两个旧页保留已有行，再各提交新对象。第 8 步区间字节 `2×37376 + 216×584 = 200896`。其中 `74752` 来自写基页。另有 `74752` 提交校验字节，不属于 attention 补行。
2. 启用尾页后，两条新行直接读本地尾页，历史缺行 `214×584 = 124976`。第 4、8 步都观察到两批。`batch_groups.py:_domain/gather_scoped` 依据相邻读项分组，`PrivateTail` 走自己的 `gather_batch`，打断了跨请求历史项的连续分组。
3. 八步合计两种策略都是 10 次区间调用。无尾页到有尾页从 1,551,104 B 降至 1,474,016 B。差额为两个基页加四条新行。短测没有填满尾页，不能据此断言不再需要提交或释放。追踪封页需保留 `260` 步组。
4. **源码预测**　若所有键在同一 B，授权不轮换、不丢失，且回放直到 C++ 不再切批，代理有 10 次 READ Get。无尾页时 BIND 需求出现在第 1、4、8 步，开尾页时仅在第 1 步。Client 热读可以跳过 READ Get。这里只讨论读操作，写、清理与控制消息仍需另计。实际次数需对照服务日志，`fresh` 不是网络计数器。

## 复现和审计

在[版本表](README.md)所示隔离 CPU 依赖环境中，预设 `ONLOAD LAB VLLM SGLANG DS_B089 DS_MAIN`。两版 SDK 从源码加载。此入口复用 Lab 测试替身，不能用于实机性能测试。

```bash
export OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$VLLM:$SGLANG/python:$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
export LAB
guide="$PWD"  # 在本版文档解压后的 docs/compat/native-read 目录执行
out=$(mktemp -d)
for sdk in "$DS_B089" "$DS_MAIN"; do
  HS_NATIVE_SDK="$sdk" python "$guide/capture_cpu.py" > "$out/$(basename "$sdk").csv"
  cmp "$out/$(basename "$sdk").csv" "$guide/decode-evidence.csv"
  HS_NATIVE_SDK="$sdk" python "$guide/capture_rows.py" > "$out/$(basename "$sdk").rows.csv"
  cmp "$out/$(basename "$sdk").rows.csv" "$guide/row-evidence.csv"
  HS_NATIVE_SDK="$sdk" python "$guide/capture_scopes.py" > "$out/$(basename "$sdk").scopes.csv"
  cmp "$out/$(basename "$sdk").scopes.csv" "$guide/scope-evidence.csv"
done
```

每版 SDK 导出 64 条逐步记录、28 条逐行样本和 72 条稀疏读调用。两版结果一致，各类记录只保留一份。回放输入受 Torch 随机数实现影响，跨软件栈先对照每步缺行和字节，再在同一栈比对摘要。统计采集脚本只记录计数与输出摘要，不保存键、地址、授权或模型张量。
