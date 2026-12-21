# R9 换入长尾、原生行规划与注册区布局

[现场任务](r9-pull-field.md) · [CPU 分段数据与复现](r9-row-cost.md) · [行目录与回收](r9-row-design.md) · [冷热并行的完成协议](r9-row-overlap.md) · [Lab 慢步证据](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/docs/compat/lab-row-tail-v8.md)

## 1　先按单批缺行数解释 p99

原始 Lab 256 KiB 回放的唯一行命中率是 95.14%，128 步产生 161 个分块。无池和行池各跑一次，含首步的 CPU p99 分别为 629.3 和 1,370.1 µs。原记录无法定位那两个分位样本的调用栈。后续在相同选择轨迹上的分段测量，能将原因缩小到以下几项。

| 证据 | 观测 | 工程含义 |
|---|---|---|
| Lab v6 的 8 对进程，去掉各自首步 | Python 组最慢 11 步中有 8 个第二步，平均规划 349.41、发布与拼装 221.27、取数与预留 54.02 µs。原生组自身最慢 11 步的前两项为 38.89 和 3.68 µs | 填充期 Python 逐行处理成本很高。两组尾样本的步号可以不同，不能直接把各段相减当成固定收益 |
| Lab v7 的本机持租 | 平均每步少等 41.56 µs，其他动作多 47.81 µs，净增 6.25 µs | 本机已能按地址读取。命中不会再节省一次原本不存在的 RPC |
| Lab v8 的快速路径 | 最慢 11 步中 10 步补最新行，均仅一行冷。原回放分两次换入，合并后总调用 161 → 128，包含最新行的活跃步平均 367.26 → 291.40 µs，冷读多 2 行 | 同一步可合并已知且可见的请求。合并组 p99 差的配对区间跨零。写回计时单列，不能把换入慢步全部算成写回 |
| R9 同样 95% 命中、同一源直方图与 467,200 B 冷读 | 旧 READ 行池，集中冷读 25/500 批，三轮最慢 18 个样本均为 32 行冷读。分散冷读 500/500 批，每次只缺 1 至 2 行 | 集中缺失更容易拉高 p99，分散缺失会反复承担固定成本。两者均需测试 |

统计 `P(T > t) = ∑ P(K=k) · P(T > t | K=k)`。K 是 HBM 和本机行池过滤后的唯一冷源行数。再按冷页数、物理段数、扇出、是否包含新增行、是否首次注册、回填争用和执行路径分组。首步、除首步外的活跃 decode、每层换入、整步和请求生命周期分别报告。热度只看进入主存池的真实需求。

## 2　实现与边界

```mermaid
flowchart LR
    A[HBM misses] --> B[plan]
    B --> C[guard + version]
    C --> D[partition]
    D --> H[hot slots]
    D --> K[cold rows]
    K --> R[reserve]
    R --> P[SDK + unpack]
    R --> U[READ to slots]
    P --> V[publish]
    U --> V
    H --> M[remap]
    V --> M
    K -->|RH2D| G[GPU]
    M -->|H2D / UVA| G
    G --> F[drain + validate]
```

| 调用 | 输入与处理 | 输出及约束 |
|---|---|---|
| [row_io.plan](../../hisparse_onload/row_io.py) → [原生 plan](../../hisparse_onload/native/row_engine.cpp) | 绑定不可变页、作用域、布局与当前版本。对各目的视图读取真实基址、长度、页行数和块步长。校验每个源行、分段长度、跨视图写重叠和 64 位边界 | `(Page,r) → [(group,j)]`，重复源合并，相同组同一映射只计一次。按批重建目标，不能跨步复用旧 HBM 地址 |
| [RowDirectory](../../hisparse_onload/row_directory.py) → `partition` | 不可变键缓存哈希和宽度。原生循环查页内槽、更新分段 LRU、拆出冷组、累计唯一与扇出字节。延迟准入按原始顺序的字节距离更新有界历史 | 命中槽、冷行、待准入及统计。一个 reader 只有一份真实目录。Python 继续管理 guard、锁、槽预留与状态转移。C++ 使用 CPython 容器并持有 GIL |
| [RowCache._stage](../../hisparse_onload/row_cache.py) → `transfers` | 只给去重后的冷行预留槽。全热直接消费。淘汰后按 LRU 顺序重新分配物理槽，相邻行能维持地址递增 | `(ref,src_offset,slot_offset,n)`。只有同一授权页中源和目的都连续才合并，绝不读取空洞 |
| `fill_packed` → 可选 `unpack` | SDK 返回紧凑 lease，按项核对请求区间。C++ 按偏移排序，验证物化长度、连续覆盖及目的边界，再复制到槽，退出时释放 lease | 仍有一次冷区间 CPU 复制。失败时不发布任何本次预留槽，已写但未发布的字节不能命中 |
| `PullTransport.read_rows` | 已准入的 B 页授权、注册段、物理区间、A 端固定 slab | 通过已有 URMA READ 目的 SGE 写到最终槽。无需临时载荷重排。`row_direct_slot_bytes` 是软件计划完成量，真实双注册和绕过 CPU 复制需现场举证 |
| `remap` → [ops._gather_planned](../../hisparse_onload/ops.py) | 已确认的槽、当前消费者、预检通过的源和目标几何。按目标产生 `ByteSpan` 并合并双向连续段 | CPU 走主存复制，CUDA 复用 pinned H2D 或可用的 UVA 算子。只省掉再一次通用布局编译。GPU 路径仍有描述符提交，不能保证零 PCIe 成本 |

`row_cache.engine` 可显式选 `python` 或 `native`。未配置时读取 `HISPARSE_ROW_ENGINE`，默认 Python。原生扩展缺失直接报错。构建时 `HISPARSE_WITH_ROW_ENGINE=ON`，需同一 CPython 的开发头。C++17 不依赖 PyTorch 头、NumPy C ABI、CUDA 或 URMA。没有创建另一套分布式行表，也没有扩大授权范围。本轮修改只在两个 onload_tests 分支，DataSystem B089 和新版 SDK 沿用原有公开契约。

## 3　分平面直填、并行和选择

对 K 个 C4 槽，`slot_bytes=584`，未指定 `slot_segments` 时采用交错布局。指定 `slot_segments=[576,8]` 时，上游对象和 GPU 的 C4 布局都不变。

```text
B page     [576 × 64][ 8 × 64][64 padding]
A default  [value0 scale0][value1 scale1] ... [valueK-1 scaleK-1]
A planes   [value0 ... valueK-1][scale0 ... scaleK-1]
A slot i   value = 576*i        scale = K*576 + 8*i
GPU slot j block, off = divmod(j, 64)
           value = block*37440 + off*576
           scale = block*37440 + 36864 + off*8
```

分平面要求整个 reader 的源分段宽度一致，容量内的临时槽也遵循该布局。20 步一次突发、轮换大批和零散冷行要分开选择。500 步连续轮换的模拟队列中，分平面将目的 SGE 从 32,000 降到 8,374，WR 与 CQE 仍各 8,187。每页只取一行时，无法依靠分平面消除远端间隙和固定提交成本。页内随机行、已碎片化的槽分配、GPU 同行双段读取都可能降低收益。

- staged 设置 `staged_overlap_granule_bytes`。先保护当批热槽并预留不重叠的冷槽。确认两者不共享设备要求的主存访问单元后，独立 CUDA 流先取热槽，同时发起 packed 或主存 READ。两边均排空后才发布新槽，随后发送冷行 H2D。若容量不足，先同步消费热槽再分批填充。
- RH2D 设置 `overlap_granule_bytes`。并发写在 GPU 目的端，须检查跨视图的 HBM 实际地址，包含 scale。热行 H2D 或 UVA 与直通冷行均完成才可消费。后台回填是另一笔传输。详见[事件与隔离协议](r9-row-overlap.md)。
- 两个参数都默认 0。非零值必须由现场验证支持的独立访问单元给出，不能由缓存行宽度推测。只要边界冲突就走串行。单边出错仍要排空另一边，未知完成保留资源并隔离。每 reader 串行前台仍保留，未实现多个请求无锁并发访问同一目录。

在本机已持有物理租约而且取数廉价时，优先保留无池基线。远端热点负载先测原生规划，再独立试分平面及并行。每项都与相同总容量和相同需求的无缓存路径配对。没有同时提升所有场景的固定组合。

## 4　验证与负收益

原生行计划、分平面、并行提交、现场 C4 对照的代码点为 `58de0a3`。[50 组时延与 9 组剖析](r9-row-cost.jsonl)使用同一份主存复制库。全热场景每批 `builtins.hash` 调用 1,694 → 168，含嵌套。主动 READ 模拟的全热 p99 627 → 221 µs。95% 命中的突发负载 p99 从关闭池的 672 µs 升至旧行池的 1,126 µs，原生交错为 778 µs，原生分平面为 554 µs。分散负载对应 986、955、461 和 524 µs。原生交错在这一组更好。详见[完整对照与方法](r9-row-cost.md)。

`d68d257` 增加可选的 packed 批量解包。`row_cache.native_unpack=true` 仅用于原生 packed。未配置时用 `HISPARSE_ROW_NATIVE_UNPACK=1` 对原生 packed 启用。默认关闭。[六对交叉运行](r9-row-unpack.jsonl)固定 C4、原生分平面、同一主存库和 1,000 步，每轮分别开关解包。表中为各进程指标的中位数，单位 µs。和前一轮不同时间采集，只做组内比较。

| 负载 | 复制和释放均值 | 线程 CPU 均值 | 墙钟 p50 | 墙钟 p99 |
|---|---:|---:|---:|---:|
| partial | 40.3 → 23.0 | 481.5 → 470.4 | 473.6 → 452.8 | 636.5 → 700.5 |
| rotate | 42.8 → 23.6 | 506.6 → 484.2 | 495.3 → 469.8 | 750.7 → 740.9 |
| burst | 2.5 → 1.4 | 201.8 → 203.7 | 179.4 → 179.4 | 558.8 → 541.3 |

partial 组 6 对中 p99 均上升。即使平均 CPU 成本下降，也没有证据支持默认开启。现场应分别考察 SDK Get、释放、内存局部性和并发。如果上游已能把数据直接 READ 到注册槽，就不再执行 packed 解包。

```bash
export HISPARSE_ROW_ENGINE=native PYTHONHASHSEED=0
for run in 1 2 3 4 5 6; do
  for a in $((run%2)) $((1-run%2)); do
    HISPARSE_ROW_NATIVE_UNPACK=$a taskset -c "${CPU:-3}" nice -n 12 python3 -B -m onload_tests.r9_row_cost \
      --mode packed --cache rows --pattern partial rotate burst --steps 1000 --warmup 20 --planes \
      --move-targets --tag "$run-$a"
  done
done
```

复现前先按[成本分析](r9-row-cost.md)设置 SDK、原生模块与主存复制库。`native_unpack_calls` 应对应有冷行的批次数，本例分别为 1,000、1,000 和 50。多窗口拆分时一个批次可执行多次解包。

开发机上使用 B089 和新版 Python SDK，各运行 R9 共享套件 1,108 项通过、20 项跳过，含原生规划、可选解包、[差分和故障](../../onload_tests/test_row_engine.py)及[模拟并行](../../onload_tests/test_row_overlap.py)。CMake Release 编译和主存复制 CTest 通过。`7c45b1b` 增补 C4 端到端软件对照，在 packed、主存 READ、模拟 GPU READ 上检查实际目标和保护区。原生规划加解包复验了 R4 重建的 16 组精确读取和 6 组异步回填，输出与历史记录逐项一致。Lab 两版 SDK 各 254 项通过、7 项跳过。以上不包含真实 GPU、UB 端口、Worker 双机联调或模型时延。
