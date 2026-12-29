# BW20 的 Client 授权索引、线性行和并行快照

## 性能边界

B089 的 64 请求 × 128 行与单请求 × 8192 行都有 8192 次逻辑取数。访问长历史时，单批选中的父对象数、页表离散程度和有效窗口大小会同时变化。仅提高 SQ 数无法消除提交前的查表和规划时间。

这次把三项优化分别放到原生页表、物理授权与行计划中。旧客户端、Worker 代理、直读授权与异常隔离的协议保持兼容。开关按进程读取，现场做消融时启动新 Client。所有数据路径仍需已认证会话和物理授权，页地址由授权和区间推导。

| 开关 | 进入条件与实际工作 | 核对 |
|---|---|---|
| `DS_NATIVE_READ_PHYSICAL_INDEX=1` | Client 直读、FAST_ROWS=1、COMPACT_PLAN=1、CONCURRENCY=1。借用父对象名，查会话物理索引 | `physical_index_batches`、`physical_index_keys`、`physical_index_hits`、`physical_index_fallbacks` |
| `DS_NATIVE_READ_LINEAR_PLAN=1` | 单层、DENSE_PLAN=1、FAST_ROWS=1、64 行紧密单段源，目标行同宽。分块步长可以含 padding | `linear_plan_batches`、返回的 span 个数与有效字节 |
| `DS_NATIVE_READ_ROW_MASK=1` | 线性快路和紧密双段 C4 均可按位图归并。线性快路要求至少 128 行，每个父对象至多 64 页，父对象数不超过 64 且 64 × 父数不超过行数的两倍 | `URMA_NATIVE_ROW_MASK`、`read_index_merge_ns` 和数据校验 |
| `DS_NATIVE_READ_PLAN_THREADS=1..8` | 默认 1，单层至少 2048 个被选中的不同逻辑页，分片数为配置值与整除 1024 的页数两者中较小者。复用 DS Client 的 ParallelFor，线程池不可用则串行查表 | `parallel_plan_batches`、`parallel_plan_shards`、`read_index_snapshot_ns`、`read_index_lock_wait_ns`，结合调度轨迹确认实际并行 |

表中其他大写配置名均以 `DS_NATIVE_READ_` 开头。关掉新开关并重启 Client 可回退。多调用者模式保留并发准入路径。规划线程与 READ 提交线程分别调节，逐项确认纯 CPU 成本、等待和尾时延。分片计数不反映实际同时运行的线程数。

## 从 top-k 到 READ

1. `HiSparseStore.new_row_index` 只在 Client 模式尝试 `NewClientRowDomain`。缺少该能力的旧绑定继续走 `NewRowDomain`。同一请求域的 `Table::Set` 将每 64 页组成一个 chunk，连续页使用基址和位图，离散页才展开。查表时连续编号可直接访问 chunk 指针。单表最多 4096 个指针，64 位进程最多约 32 KiB 索引有效项。高位或稀疏编号落回完整哈希表。删除最后一页先清除指针，再删除哈希节点。
2. `Select` 对 (slot, page) 去重并生成行掩码。`Indexed::Snapshot` 在 domain 锁内查所选页，验证行掩码、许可位、授权和作用域存活。并行任务只读不相交的页区间，调用者等待所有任务后才更新引用计数并释放锁。每份授权缓存上次批内序号，只有本批序号存在且指向同一授权时才复用。两个请求共享同名父对象时，两份许可都要固定，传输按同一物理键去重。
3. `FlatParents` 将不可变父对象名和预先计算的哈希交给 `Plan`。持有名字的引用不会替代读许可。`BuildSorted` 的线性分支每行产生一个目标 span，支持 584 B 或 656 B 等单段输入。目标偏移是 `(d / rows) * block_bytes + (d % rows) * row_bytes`，末块按真实可用长度限制。小范围密集选中时，位图与 popcount 计算去重后的紧凑接收地址。更稀疏的分布按父对象和偏移排序，只合并相邻行。每批最大 10000 个源项，单父对象最多 256 个合并后区间，超限在传输前退回上层拆分。
4. `ReadNativeImpl` 先用 `ValidReadPlan` 检查非空和不重复的键、长度、区间与总字节，键长度上限沿用 B089 的 255 字节及主线的 1024 字节。独占会话内 `BindingIndex::Resolve` 以哈希选槽并比较完整键。命中后借用 `Session.bindings` 的节点。首次访问或碰撞仍查询本地会话哈希表。索引上限 65536 个节点指针，64 位系统有效项最多 512 KiB/会话。完全命中时跳过字符串物化和容量淘汰扫描。任一父键未绑定立即丢弃整批借用结果，恢复原有容量控制和 BIND。
5. `PullNativeRanges` 校验注册身份、租户和远端实例，`GrantedSpans::Append` 检查每段是否在授权区间内。首个 WR 发出后不可因为连接刷新而重试。会话排空后才能删除物理授权，`Invalidate` 先清除缓存槽，`ClearBindings` 先清空索引。没有跨线程保存的远端地址。逻辑索引不持有远端地址。未排空的 DMA 仍由原有隔离机制处理。

`physical_index_hits / physical_index_keys` 是完整命中批内的直接索引命中比例。分子不含通过原会话哈希表找回的项。`physical_index_fallbacks` 记录需要普通准入的批，是否真的发生 BIND 请核对 `binds` 和 `bind_rpc_calls`。首次调用、P/D 准入和稳态需分别计算。新版将物理索引查询计入 Client CAPACITY 阶段，比较 DIRECT_LOOKUP 时需同时检查 CAPACITY。

## 本地 CPU 证据

[可复验脚本](../pd-snapshot/bw20_cpu.sh)调用[原生 CPU 回放](../pd-snapshot/bw19_cpu_bench.cpp)。[逐臂原始计时表](bw20-index-cpu.csv)记录 48 行，单位为 ns。命令使用一个允许计算的逻辑核。输出目录必须尚未创建。

```bash
BW20_CPU="$CORE" bash "$PD/bw20_cpu.sh" "$DS" "$RUN/cpu656" 656
BW20_CPU="$CORE" bash "$PD/bw20_cpu.sh" "$DS" "$RUN/cpu584" 584
```

开发机 x86-64、单核、656 B 单段行，16 个预热窗口，每臂 128 个测量窗口。四次独立进程依次运行 A、B、B、A。A 启用先前的 FAST_ROWS、DENSE_PLAN、RADIX_SORT、ROW_SORT、ROW_MASK、BOUND_PLAN 与 FUSED_PLAN，B 在 A 上开启 LINEAR_PLAN 与 PHYSICAL_INDEX。下表为同一配置两臂的 total_ns 中位数的算术平均，换算成 µs。计划中源位置、接收位置、长度及目标 span 的校验值一致。

| 请求 × 行 | 历史页 / 实际选择范围 | B089 A → B，µs | 主线 A → B，µs |
|---|---|---:|---:|
| 4 × 64 | 128 / 128 | 18.75 → 13.99 | 14.14 → 10.83 |
| 1 × 8192 | 2048 / 2048 | 530.89 → 421.06 | 518.30 → 421.46 |
| 64 × 128 | 256 / 256 | 554.48 → 396.78 | 556.83 → 398.89 |
| 80 × 64 | 128 / 128 | 312.04 → 197.07 | 313.00 → 196.13 |
| 80 × 64 | 4096 / 128 | 343.60 → 202.30 | 347.29 → 202.51 |
| 80 × 64 | 4096 / 4096 | 1229.23 → 631.05 | 1236.15 → 607.69 |

全范围 80 × 64 的每窗平均父键数为 627040 / 128 = 4898.75。B089 的 index_ns 两臂均值从 844.8 降至 388.3 µs，bind_ns 从 268.0 降至 155.4 µs。这里的 bind_ns 是本地模拟授权解析及 span 构造，不含 BIND RPC。plan_ns 是软件分轨计划。各段分位数之和与整个调用的分位数不必相等。4 × 64 的 A 两臂分别为 14.44 和 23.06 µs，虚拟机存在可见噪声。

此回放不创建 DS Worker，不分配 KV 内容，不访问 URMA、GPU 或真实分布式会话，也没有测出并行查表的收益。组合加速需在现场拆成独立开关，按冷页分布和父对象数验证 CPU、带宽和 p99。并行辅助任务会延长持锁窗口或触发跨 NUMA 访存，若收益不稳定应保留单线程。
