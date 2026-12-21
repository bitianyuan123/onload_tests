# HiSparse 本机行缓存的成本与数据路径

[现场执行说明](lab-row-cache-field-v6.md) · [验证记录](lab-row-v6-validation.json) · [初版行缓存](lab-row-cache.md) · [原池单边读取](lab-pool-read.md)

## 适用范围和选择

实现固定在 `2e020ab0c887a5f166a04cc415f52606572ceae6`。分支 `codex/hisparse-lab-pool-read` 面向 Lab 的 C4、单机 GPU 消费、DataSystem 不可变页和主存中转。只缓存 HBM miss 中已经合法借读的行。**默认行池为 0**，保留原始路径。打开行池后优先使用原生扩展，无法加载可选模块时 auto 允许选择 Python。要求可重现对照时显式指定引擎。共享库与 Python 模块必须从同一版源码构建。

三种成本分开决策。优先与相同缓存策略的实现比较 CPU 成本，再与关闭行池的最优输入路径比较净收益。命中率高时，免掉的通信仍须抵消选行、重排、回填、描述符和 GPU 消费的变化。全量驻留 HBM 的性能上界、框架管理 pinned、本机 DS、本机有限缓存加远端 DS 均保留。没有实测支持按命中率自动切换的固定阈值。

## 从 Worker 到 GPU

```mermaid
flowchart LR
  H[HBM miss] --> P[C4 exact plan]
  P --> R[查版本和行槽]
  R -->|miss| Q[合并连续范围]
  Q --> L[本机 SHM]
  Q --> B[远端 READ 或 WRITE]
  L --> V[数据可见]
  B --> V
  V --> C[提交有效行]
  R -->|hit| A[已持有的行]
  A --> D[重映射 source]
  C --> D
  D --> F[compact / mapped / hybrid]
  F --> G[scatter]
  G --> E[完成事件]
  E --> U[解除占用]
```

| 入口 | 输入 | 处理 | 输出和有效期 |
|---|---|---|---|
| `DirectGather.prepare` / `retire` | 私有页和所属 store | 核对作用域、持有 guard、准备租约和段表。最后使用者退役前排空 | ObjectRef 到绑定，退役后撤销。物理租约仍按对象管理 |
| `DirectGather.gather` / `_compiled` | 经过 HBM 判定的 `ref, pairs`、目标字节数 | 校验目的、去重源、保留扇出，按页内位置排序 | `refs`、`ranges[page,src,dst,len]`、`scatter[src,dst,len]` 和唯一行字节数 |
| `NativeRowCache.stage` / `prepare` | 版本化页号、uint32 范围、int64 描述符、窗口 | 校验 exact 几何，标记 hit，选可回收槽，生成仅含冷行的新范围，再生成当前目标的 scatter | 紧凑冷页下标、传输范围、源地址重映射、窗口偏移和预留状态 |
| `session.transfer` / `reserve_buffer` | 冷页引用、范围、已注册 slab 中的 offset 和 capacity | 本机覆盖到目标区，或以已授权段表做单边 READ，或请求 B 聚合 WRITE。全热只预留 | 数据可见后才允许 commit，不额外申请按行 SDK 租约 |
| 原生 `commit` | 已确认的 slab | 仅发布已准入行，写入槽和页索引。更新窗口代次，有需要才搬移热行 | 可供 GPU 读取的源区和逐目标描述符 |
| `C4Consumer.submit/finish` | 当前窗口和 scatter、CUDA stream | 按消费方式提交，记录事件，排空后释放 | 更新 HBM 热区。上层必须确认所有 tile 完成后再消费 |
| `lab_row_pair` / `lab_review` | 运行参数、环境与每步证据 | 核对版本、实际开关、字节恒等式、轨迹指纹、回收和配对顺序 | `schedule.json`、每轮 `comparison.json` 与 `paired.json` |

### 减少 CPU 管理成本

[原生实现](../../hisparse_onload/native/lab_c4_rows.cpp)与 [Python 适配层](../../hisparse_onload/lab_row_cache.py)共用已验证的 C4 计划。一次 prepare 处理一个 tile。每个版本用本地整数编号，页内 64 个槽引用和 64 位访问标志，按已触达页分配。8 个模板仅保留 exact 范围和排列，不缓存授权、实际页引用或目标地址。即使命中模板，仍按当前版本和目标更新映射。Native 的 shape reuse 与 Python 全热计划复用分别计数。

每次先锁定命中行，再经空槽和试用队列取回收候选。双向链表使用数组下标，驱逐游标向前移动，两个消费者各占一位。分段 LRU 保护区上限为容量的 3/4，可对照普通 LRU 和二次准入。不创建后台轮询线程，不引入逐行锁、原子操作或通知。单发起线程串行修改元数据，跨 CUDA stream 的生命周期由事件控制。该假设不支持两个线程直接共享同一 cache。

注册内存保持固定。1 MiB 中给 256 KiB 预算可存 448 行，共 261,632 B，剩余 786,944 B 用作一个同步窗口或两个异步窗口。窗口容量还要容纳融合提交的描述符。表与队列属于额外普通主存，此配置实测 `native_metadata_bytes=150344`，包括对象、数组和预留容量，未包括 Python 字典、分配器及 CUDA 内存。行池仅对每个会话生效。原生上限为 65,536 个同时在表内的版本，单批上限为 513 个唯一行和 1,026 个 scatter 描述符。超限拒绝。

### 热行重排与窗口复用

第一次实现只识别完全相同的上一批。在交替工作集上，连续窗口没有交集，原位复用为零。当前实现每个已注册窗口按 8 B 对齐划分最多 16 个区间，按本批载荷加描述符选择能容纳它的连续范围，必要时使用整窗。根据仍可保留的行数优先选区，全热无匹配时倾向较久未使用的区域。保留的是刚完成的 scratch 内容，行缓存中的槽仍是有效性判断依据。

```text
本批 window   [ cold values/scales ][ hot A ][ hot B ][ hot C ][ descriptors ]
上批仍可用                            A         ×         C
本批处理       transfer                 keep      copy      keep     rebuild
```

每个热槽记录各窗口中最近的区间、位置和代次。仅在仍然命中相同有效行、代次一致、位置未落入冷前缀且位于新载荷中时复用。改变 tile 尺寸会使重叠区间失效。其他热行只填补空位。传输取消会使本窗口的历史记录失效。新槽清除旧位置，页编号回收不会继承旧行。融合 H2D 按子区间相对偏移追加描述符，仍只提交一次。复用节省 A 端的 CPU 重排，不会减少该 compact 批应有的 H2D 字节。

### 直接填充与 WR

C4 页的 value 区从 0 开始，行宽 576 B。scale 区从 36,864 B 开始，行宽 8 B。页末 padding 不读取。键仍是版本与页内行号。以同页冷行 2、3、4、7 为例。

```text
源    V2 V3 V4 .. V7   |   S2 S3 S4 .. S7
旧    V2 S2 V3 S3 V4 S4 V7 S7       8 个源区间
新    V2 V3 V4 V7 S2 S3 S4 S7       4 个源区间
大小  4 × 584 = 2336 B              两种布局相同
```

新模式把同页所有冷 value 后接所有冷 scale，分别合并连续段，两个平面物理相邻时允许再合并，不跨未选字节、不跨页拼源。每个缓存槽独立保存两个真实偏移。仅全部准入、槽连续且不会截断旧双平面分组时直填，其他情况走 scratch 并只回填已准入行。某个旧分组的部分槽退役时，余下槽的偏移仍然有效，不能按 `slot × 584` 推导该行的两个平面。READ 的源段数、WRITE 的 SGE、WR、post 和 CQE 单独统计。减少 WR 对应的物理时延由现场确定。

### GPU 消费

| 方式 | CPU 热行重排 | 显式 H2D | GPU 读取 |
|---|---|---|---|
| compact | 仅复制未保留的命中行 | 全部唯一行和描述符，可融合 | 设备缓冲 |
| mapped | 0 | 0 | 已注册主存和描述符 |
| mapped 加 packed | 0 | 0 | 与 mapped 相同，冷数据尽量原地填入行池 |
| hybrid | 0 | 有冷行的 tile 一次，只拷冷前缀 | 冷行从设备临时区，热行和描述符从 mapped 主存 |

[CUDA 入口](../../hisparse_onload/native/spans.cu) `hisparse_copy_hybrid` 在同一 stream 上先复制冷前缀，再由 warp 按范围选择来源。全热复用原 mapped 算子。每个消费者另分配 513 × 584 = 299,592 B 设备暂存。此模式只和普通 mK 配合，保持直填关闭。它仍使用 A 端主存，不提供 RH2D。当前需要 eager CUDA。若无法映射或缺少导出，按配置报错。尚未实测 GPU 的 PCIe、合并访问和 HBM 代价。

## 安全与故障

```text
空闲 → 选行和预留 → 数据可见 → 发布 → 消费 → 排空 → 回收
         └已知未完成且可撤销 → 取消并丢弃窗口历史
                          └发布异常 → 禁止复用并关闭
    任意时刻遇到未确认的设备完成 → 隔离，等待有证据的排空
```

[异常测试](../../onload_tests/test_lab_row_failure.py)覆盖发布前后的队列异常、页号回收后插入失败及首次计划被拒绝。Python 晋升中断后禁止复用，清理占用。原生编号在写入字典成功后才移出空闲表，释放失败时可重试。取消可造成缓存行被逐出，但不会把未确认数据登记为命中。[字节测试](../../onload_tests/test_lab_row_native.py)覆盖乱序请求、扇出、页边界、混合准入、代次、变长描述符与重叠、双窗口持有、故障取消和分片回收。

## 开关与对照

```bash
# A 端使用同一构建产物，先打印计划。具备现场配置后追加 --run
python -B -m onload_tests.lab_row_pair --case pool-read --variants d512 --ablate fill --rounds 8 --out run-fill
```

| 控制 | 生效范围 | 缺省 |
|---|---|---|
| `--row-cache-bytes` 或配对变体 | exact、local/read/pool-read/write | 0，即 off |
| `HISPARSE_LAB_ROW_ENGINE` | auto、python、native | auto，显式 native 要求两个扩展和原生 planner |
| `HISPARSE_LAB_ROW_TEMPLATES` | 几何或 Python 模板 | 1 |
| `HISPARSE_LAB_ROW_REUSE` | native compact | 1 |
| `HISPARSE_LAB_ROW_FILL` | mapped 直填 dK | native 使用 packed，Python 使用 interleaved |
| `HISPARSE_LAB_HYBRID` | CUDA mK | 0 |

`--compare-defaults` 保留原 Python 的全热模板，对照原生模板加窗口复用，两边拥有相同的行池容量和安全修复。使用 `--ablate engine` 强制单项对比时，配对工具同时关闭模板和窗口复用并固定 interleaved。单因素 `reuse` 比较同一原生引擎。`templates` 单独固定对应引擎。`fill` 比较同容量 dK。`hybrid` 比较同容量 mK。`engine` 的差值只描述这组控制条件下的原生化成本。应用价值由最佳可用组合与相同驻留方式下关闭行池的对照决定。

## 开发机验证与判断

### 数据量和请求数

两台逻辑 Worker 在同一台开发虚拟机上运行，使用 B089 的真实 Worker、SDK 和 SHM，按 Lab 清单装配 vLLM Worker 源码。UMDK 为模拟后端，GPU 消费由 CPU scatter 与参考 attention 代替，mapped 只模拟地址语义。13 个 128 步用例输出摘要全部相同，各组回收后剩余对象均为 0。下表覆盖完整序列。

| 路径 | 冷读 B | 传输批 | 模拟 WR | 热行重排 B | 实际直填行 |
|---|---:|---:|---:|---:|---:|
| pool READ 关闭行池 | 8,254,256 | 161 | 23,975 | 0 | 0 |
| s256 原生关闭复用 | 401,208 | 36 | 723 | 7,853,048 | 0 |
| s256 原生开启复用 | 401,208 | 36 | 723 | 167,024 | 0 |
| d256 交错 → packed | 401,208 | 36 | 755 → 723 | 0 | 141 / 687 |
| d512 交错 → packed | 380,768 | 35 | 1,304 → 665 | 0 | 652 / 652 |
| s128 tiled，每 4 页一组 | 442,088 | 55 | 851 | 251,120 | 0 |
| arena WRITE，d256 packed | 401,208 | 36 | 144 | 0 | 141 / 687 |

s256 的 14,134 个唯一行需求中命中 13,447 行，物化 687 个冷行。复用减少热行重排 97.87%，另有 364,416 B 的准入回填。旧版每次只看一个完整批次，交替工作集的复用量为 0。调整窗口后，s128 tiled 也保留了 7,561,048 B，分片仍会增加调用次数。512 KiB 直填合并使模拟 WR 减少约 49%，没有扩大读取范围。arena WRITE 的多 SGE 聚合减少 WR，同时仍有控制往返，不能按 WR 数推算时延。

### 配对时延

`lab_row_pair --fixture --case local` 使用本地内存测试替身，CPU 回放、单核、同一输入、独立进程 AB/BA 交替。下表取无其他本轮验证作业的复测组。每组 8 对、每臂 1,016 个活跃步，按整条序列重采样，表中区间是候选减基线的 95% 配对区间。记录包含首轮与复测，不能跨组相减，也不能把开发机毫秒值外推到现场。

| 对照 | 基线 → 候选 onload p99，µs | 差值区间，µs | 每步前台线程 CPU 均值变化，µs |
|---|---:|---:|---:|
| s256，保留两版默认优化 | 792.7 → 452.0 | [−368.9, −289.6] | −39.6 |
| Python → 原生，均关闭模板和复用 | 943.3 → 432.0 | [−655.5, −406.1] | −315.4 |
| 原生 s256，关闭 → 开启窗口复用 | 433.4 → 424.1 | [−38.0, +7.6] | −28.5 |
| 无行池 → 原生 s256 | 394.7 → 427.9 | [−10.3, +55.9] | +11.4 |

保留 Python 原有模板的对照中，计划和拼接的每序列累计均值分别从 7.149、5.763 ms 降至 3.097、0.415 ms。活跃步 onload p99 降约 43%。含写 p99 从 4,350.4 变为 4,307.3 µs，差值区间 [−852.9, +270.3] µs，未证实整步长尾改善。单看复用时，线程 CPU 差值区间为 [−42.5, −14.3] µs，p99 未显著改善。与无行池比较，含排空的每步摊销增加约 15.4 µs，区间 [+0.3, +25.7] µs。**建议本地租约路径保持关闭，远端 READ 以端到端实测决定。**

可复现命令如下，需先按[现场说明](lab-row-cache-field-v6.md)配齐 Lab 源码、vLLM 参考源码、Python SDK、主机复制库和两个 C4 扩展。CPU 验证不需要连接现场。

```bash
export HISPARSE_LAB_PLAN=native OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
export HISPARSE_LAB_ROOT="$LAB" HISPARSE_VLLM_ROOT="$VLLM"
run_cpu_pair() {
    local label=$1
    shift
    "$PY" -B -m onload_tests.lab_row_pair --case local --fixture --out "$PRIVATE/$label" --steps 128 --rounds 8 --run "$@"
}
run_cpu_pair defaults --variants s256 --compare-defaults
run_cpu_pair engine --variants s256 --ablate engine
run_cpu_pair reuse --variants s256 --ablate reuse
run_cpu_pair off --variants off s256 --engine native
```

回归覆盖 B089 和主线 SDK。原生扩展额外通过 ASan、UBSan 的选行、变长重叠、失败和回收测试，未启用泄漏检测。SM89 的混合算子分别在 CUDA 12.8 AArch64 交叉环境与 CUDA 13.0 x86_64 完成编译和符号核对。开发机 x86_64 的 CUDA 12.8 与本机 glibc 数学声明不匹配。尚未验证真实 URMA、CUDA kernel、FlashInfer 和物理拓扑。真实性能需在现场分别测量热区访问、远端传输、GPU 消费和包含写回的完整尾延迟。
