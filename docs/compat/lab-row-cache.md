# Lab 主存中转的本机 C4 行缓存

[原池 READ](lab-pool-read.md) · [历史性能证据](lab-archive02.md) · [实现](../../hisparse_onload/lab_row_cache.py) · [接入位置](../../hisparse_onload/lab_ranges.py) · [测试](../../onload_tests/test_lab_row_cache.py) · [回放记录](lab-row-cache-cpu.jsonl)

> 本文记录原始 Python 实现。当前分支的原生管理、按页合并直填、窗口复用及故障处理见[新版设计](lab-row-cache-v6.md)。现场请使用[任务 v6](lab-row-cache-field-v6.md)。

## 需求与现状

A 负责推理和 GPU 消费，B 持有不可变 KV。HBM 已经命中的行不会进入本层。希望在 HBM 再次逐出某行后，从 A 的有限 DRAM 复用，不重复读取 B，且不增加注册内存总量。Lab 只研究主存中转。R9 的 RH2D 与异步回填独立维护。

| 原有位置 | 粒度和内容 | 可复用性 |
|---|---|---|
| `Owner.prepare`、`PoolExports` | B 端按版本借用 DataSystem 整页只读租约，按 SHM 映射或分片注册 | 保持远端源地址与身份，B 端存储计入窗口 |
| `DirectSession.table`、`_BindingCache`、`PoolImports` | A 端按对象索引 ticket、注册段、偏移，复用一组绑定 | 跳过逐步查询与数据面 RPC，未保存 KV 载荷 |
| `DirectSession.transfer`、`LocalSession.transfer` | A 的固定紧凑区，sync 一槽，event/tiled 两槽 | 原路径在消费完成后复用空间，同一行再次 miss 仍需搬移 |
| `page-copy / lease / registered` | 整页副本、整页 SDK 窗口借用、双注册整页槽 | 单独的 SDK 对照臂 |
| `repeat / overlap` | 完全相同的规范化选区，或版本内已有字节区间的并集与差集 | [SelectionCache](../../hisparse_onload/staged_cache.py) 与 [RangeCache](../../hisparse_onload/lab_rpc.py) 作用于 SDK 冷读。原先没有接入单边 READ |

因此保留对象级目录、租约和分布式回收，在 A 新增独立的**页内行索引**。每个被选中 C4 行同时保存 576 B value 和 8 B scale。稀疏访问仅付出 584 B 常驻成本。若按整页容纳同一孤立行则需 37,440 B。密集场景仍应比较旧整页路径和无缓存直接读取。零收益时关闭行池。

## 数据与地址

```mermaid
flowchart LR
  H[HBM misses] --> P[plan_c4]
  P --> B{valid bit}
  B -->|1| S[A row slot]
  B -->|0| M[exact cold ranges]
  M --> T[session.transfer]
  T --> V[CQE + visible]
  V -->|compact| X[staging window]
  V -->|direct fill| S
  X -->|admission| S
  S -->|compact| X
  X --> C[C4Consumer]
  S -->|mapped| C
  C --> E[event / release]
```

```text
p → divmod(p,64) → page binding + row r → ObjectRef
B  page[r]     value [576*r,576*r+576)   scale [36864+8*r,36872+8*r)
A  slab        [scratch 0][scratch 1?][cache slots 0..K-1]
A  slot i      base + i*584             [+0..576) [+576..584)
GPU target j   block,off = divmod(j,64)
               37440*block + 576*off    37440*block + 36864 + 8*off
```

`K = floor(row_cache_bytes / 584)`。`base = slab_bytes - K*584`。前区均分给当前 pipeline，向下按 8 B 对齐。普通 compact 每槽需容纳该批去重后载荷，融合 H2D 时另加每个 scatter 描述符 24 B。mapped 模式仅要求未直填的冷数据能装入前区。不足明确失败，不允许覆盖其他正在使用的槽。元数据单独计算，包括每个活动页的 64 个槽索引、有效与二次访问位图，至多 K 个 LRU 节点和 8 个完整命中的源计划模板。该内存不计入 KV 字节额度。

页索引只来自当前 DirectGather 已授权且匹配作用域的对象。二次访问位图与页同寿命，单次扫描最多为每个活动授权创建一份索引。URMA 的 `max_pages` 默认 96，上限 4,096，local-direct 上界为 `window_bytes // 37440`。开发机 64 位 CPython 的浅对象量为每页 56 B 的 `_Page` 加 568 B 的索引列表及最多两份 36 B 的位图。按每页 696 B 估算，96 页约 65.3 KiB，4,096 页约 2.72 MiB，另计字典、引用、有效槽和有界模板。对象释放时立即删除该页的全部索引。该结构针对单层 Lab 工作集，不能不加预算地按所有模型层数扩张。

## 接口、执行与生命周期

| 调用 | 输入 | 处理与输出 |
|---|---|---|
| `DirectGather.prepare` | 现有私有页及作用域 | 校验当前会话、版本、大小和 users，持有逻辑 guard，B 保持租约并下发授权。禁止同名跨 scope 绑定 |
| `DirectGather.gather` | 真实 miss、目的张量和行对 | 原生或 Python 计划先检查行号、目的边界及冲突。保留多目标扇出，重复源只查一次。私有未封尾页走原读取路径 |
| `C4RowCache.stage` | 验证后的 exact C4Plan、当前流水槽 | 区分 hit、miss。只为缺行生成新 refs 与 ranges。完全命中时仅预留本地消费窗口，无传输或控制请求。部分命中时重写本轮 scatter 源地址，目的不变 |
| `C4Consumer.submit` | compact 或 mapped 源、scatter、GPU 目的和 stream | compact 将热行拼到冷数据末尾，随后按原方式提交 H2D。mapped 直接读取注册 slab 的行槽，避免命中重排。GPU 消费完成后才释放所有关联的槽 |
| `retire / close` | 版本引用计数归零或会话退出 | 先排空 GPU 事件，清行、模板与二次访问记录，再退役 ticket 和读租约。无法确认 DMA 或 GPU 完成时隔离，不发布未知数据 |

可选 `--mapped --row-cache-direct-fill` 在**该批所有冷行都可准入且分配到连续槽**时将 READ/WRITE 直接定向到缓存块，按 value、scale 交错排布，等待可见后置有效位。零额外 CPU 载荷复制可能增加 WR，需用实际计数判断。遇到碎片、部分不准入或槽被占用时，继续按冷行精准读取到原窗口，再只复制准入的行。分别报告 `row_cache_direct_rows`、`row_cache_fill_copy_bytes` 和 `row_cache_hit_copy_bytes`。映射路径 GPU 仍通过 PCIe 读主存。

默认分段 LRU。新行进入普通队列，命中后进入保护队列，上限为 K 的 3/4。超过上限将最早的保护行降级。驱逐只从可回收的普通行开始，跳过当前批和未完成 mapped 消费所用行，全部忙则暂不准入。`--admission-hits 2` 按独立请求批的缺行记录二次访问，同批多目标不会充当两次热度反馈。可用 `--row-cache-policy lru` 对照。发布前失败不保留半行，源版本退役时一并清理历史。模板仅适用于完整命中、无扇出且规范化源区间一致的数组计划，重新套用本轮目的偏移。淘汰时清模板，页退役时清对应模板。

## 验证与复现

在已配套的 Lab 工作区按[原部署手册](lab-direct-field.md)设置原始 Lab 和 vLLM 源码路径、Python 环境以及 CPU 原生库。记录使用 `_hisparse_c4_plan` 和 `hisparse_copy_host`，单核、单线程、CPU 参考 attention。脚本实际读入历史 HS-023 输入并检查每步 HBM 整个热区、索引、attention 输出和回收。CPU 采用 `local-direct` 加 SDK fixture，模拟从实际 Lab 轨迹到 A 本机的读量。另有 mTLS + C mock 验证池 READ、直接落槽、重复和局部命中、逐 WR 完成。尚未实测物理 URMA 或 CUDA。

```bash
set -euo pipefail
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 HISPARSE_LAB_PLAN=native
for item in 'off 0 1 segmented' 's64 64 1 segmented' 's128 128 1 segmented' \
            's256 256 1 segmented' 's512 512 1 segmented' 's256b 256 2 segmented' 'lru256 256 1 lru'; do
  read -r label kib hits policy <<< "$item"
  taskset -c "$CPU" "$PY" -B -m onload_tests.lab_staged \
    --lab-root "$LAB" --vllm-root "$VLLM" --device cpu --arm local-direct \
    --sequence decode --steps 128 --window-bytes 4194304 --verify-reclaim \
    --row-cache-bytes "$((kib * 1024))" --admission-hits "$hits" \
    --row-cache-policy "$policy" --out "$OUT/$label"
done
"$PY" -B -m onload_tests.lab_review "$OUT"/{off,s64,s128,s256,s512,s256b,lru256} --out "$OUT/report.json"
```

| A 端行池 | 缺行源字节 | 唯一行命中 | 整批命中 | CPU onload p50 / p99，µs |
|---|---:|---:|---:|---:|
| 关闭 | 8,254,256 | — | — | 428.7 / 629.3 |
| 64 KiB | 7,890,424 | 4.41% | 0/161 | 1440.8 / 1738.7 |
| 128 KiB | 421,064 | 94.90% | 125/161 | 511.7 / 1442.2 |
| 256 KiB | 401,208 | 95.14% | 125/161 | 434.3 / 1370.1 |
| 512 KiB | 380,768 | 95.39% | 126/161 | 435.0 / 1191.6 |
| 256 KiB 二次访问 | 505,744 | 93.87% | 124/161 | 444.3 / 1474.9 |
| 256 KiB 普通 LRU | 401,208 | 95.14% | 125/161 | 449.5 / 1472.9 |

此处 128 步共享同一输出摘要。每组只有一个独立进程，p99 仅为探索值。真实 Lab 样本反复使用两组选择模式，不能直接推断模型长时间运行也会出现同样命中率。256 KiB 中 448 个槽命中 13,447/14,134 个唯一行。compact 仍重排热数据，本机 CPU 对照没有出现可靠时延收益，低容量组还出现明显退化。应按复用距离和工作集拐点选容量，使用新的未调优轨迹验证，不能凭节省的源字节决定默认启用。

现场复测在原 `--arm urma-read --placement remote --direct-config ...` 命令上仅增加行池开关，`source=pool` 与 arena 分组。分别对照关闭、compact、mapped、mapped 直接落槽，再测 `--arm urma-write` 和 `--pipeline event/tiled`。比较相同总 slab 容量、相同 HBM 缺行、相同 B 租约预算。逐笔记录源读取、缓存复制、描述符与 CPU 成本、WR/CQE、GPU 事件和吞吐。固定第二步热测可能全命中，应另验首批真实 DMA，避免从没有任何传输的计时样本推断链路可用。原 campaign 配置仍保留历史语义，行缓存实验请直接使用 `lab_staged` 和 `lab_review`。
