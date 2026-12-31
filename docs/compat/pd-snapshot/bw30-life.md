# BW30 请求交接、切片授权与回收

## 要解决的开销

BW25 电组网容量受限实验的远端 B256 单波为 204.2 s。历史数据创建、P/D 交接和安装页表合计 156.7 s，128 步回放 4.5 s，回收 42.1 s。对应 `electric-bw25.log` 第 202、217 行。第 217 行只记录 `remote_admit_ns` 和 `retire_ns` 总量。缺少每个 SDK 调用的墙钟、CPU、Worker 调度与网络数据，无法从这三个数字判定 RPC、哈希、存储或 URMA 已饱和。实际长请求首先要核对每次准入是否都重新生成历史数据，再比较相同总请求数的完成时间与纯 decode 时延。

`bw20_sources.remote_claim` 对每个请求执行以下路径。每个请求的固定工作可随 batch 线性增加，和每秒传输字节数没有必然关系。

| 调用方 | 调用 | 读取或更新 | 本轮变更 |
|---|---|---|---|
| P | `private_request → put_extent` | 写入历史 KV、持久化创建记录 | 复用现有数据确认逻辑 |
| P | `publish_request` | 校验物理对象与私有范围，写预约、封页标记、索引和根对象 | 只对不带依赖的控制记录复用 NX 新建结果 |
| D | `claim_request → _RequestOffer.load` | 查询 end、gate、root、reservation；比较 root 与 reservation；取索引分片并验证摘要；以 NX 获取唯一 gate | 合并状态与根的查找 |
| D | `adopt → prepare_native_reads` | 建立 live → root 保活边，复核 gate、保留根、校验物理对象、预绑定 READ 授权 | 保留物理授权、预算和引用检查 |
| D | `claim.shards[role] → PageSlice` | 角色名 → 逻辑序号 → 已校验的区间 → 父对象与字节偏移 | HSP4 复用区间校验，可选按父对象和页宽查授权位图 |
| D、P | `ack → finish_request` | 确认 prebind，写 end，检查状态和清单，写 retired | 可合并状态与清单查询。P 完成时 D 仍可继续读 |
| D | `reader.close → collect` | 检查活动读，释放物理授权和逻辑持有，写 released；两个条件都满足后竞争 collector | 保留依赖顺序。先删 live、root、各索引，再处理物理数据和创建记录 |
| 运维 | `purge_requests_offline` | 隔离请求后清理控制记录 | 仅在全部持有者退出后调用 |

真实框架也使用上述角色索引。vLLM 的 `v1/hisparse/request_handoff.py` 从 `claim.shards[role]` 取引用，SGLang 的 `srt/managers/hisparse_datasystem_handoff.py` 使用 `{page}/index{layer}` 与 `{page}/kv{layer}`。测试框架的 `source/0/{page}` 只是一种命名方式。多轴索引继续按轴查找，未在本轮模拟完整推理。

## 独立开关和安全边界

在 P、D 两端创建 store 之前设置，均默认关闭。旧客户端或不满足条件时使用原路径。

| 环境变量，置 1 生效 | 减少的工作 | 仍然必须做 |
|---|---|---|
| `DS_NATIVE_PD_CONFIRM` | 固定归属 Worker 支持 `set_immutable_batch_confirmed` 且标准校验、非持久、允许 `HISPARSE_CONFIRM_CREATED` 时，跳过已证实新建控制记录的 GET | 旧服务端结果不明确、部分新建、重复写、丢应答重试均只对未确认项逐字节核对。响应缺失报错重试。索引、根与 live 有嵌套引用，必须走原协议 |
| `DS_NATIVE_PD_BATCH` | D 领取及 P 首次完成各合并一次存在性查询和一次 GET，根只读一次 | 多键查找没有提供原子快照。保留终态拒绝、排他 gate、root 与 reservation 比对、版本摘要、live 复核、回收标志和异常恢复 |
| `DS_NATIVE_PD_BITMAP` | HSP4 授权从遍历同一父对象的区间改为按 `(ObjectRef, page_bytes)` 查整数位图，最多 1024 位 | 按 `offset / page_bytes` 精确授权，未交接的洞保持 0。相同偏移不同页宽不能越权。HSP3 仍检查每页摘要 |
| `DS_NATIVE_PD_INDEX` | HSP4 的区间在交接时一次校验父对象、页宽、对齐、首尾范围。取页时只计算已验证范围内的偏移。单轴角色免重复拆解轴名 | 只接受规范 ASCII 十进制序号，拒绝前导零、缺页和越界。保留不可变 PageSlice 与后续授权，HSP3 使用原实现 |
| `DS_NATIVE_PD_PROFILE` | 配合 `profile=True` 拆开 `_owner_records` 的存在性检查、筛选与 GET、JSON 解析 | 仅记录成功返回的调用，不包括直接 GET、写入和删除。计分时关掉读时钟 |

`profile_snapshot()` 中 `pd_lookup_{calls,keys,ns}` 为存在性检查，`pd_get_{calls,keys,ns}` 统计非空 GET 次数、键数和筛选加读取耗时，`pd_decode_ns` 为建立映射与 JSON 解析。另有 `pd_control_created`、`pd_control_reconciled` 和 `pd_inventory_batches`。P 与 D 分开记录，不能把两端所有嵌套计时直接相加。

## 开发机对照

工作目录为 onload_tests 的 `docs/compat/pd-snapshot`，`DS` 指向所选源码根目录。生命周期计数器使用真实 Python SDK 和内存 KV 替身。每个逻辑页 8 B，仅模拟元数据规模和权限。运行时不连接 Worker。

```bash
export PYTHONPATH="$(cd ../../.. && pwd):$PWD"
python3 -B bw30_life.py --ds "$DS" --extents 32 --passes 30 --arms base batch confirm bitmap index all
for layout in run fragmented; do
  python3 -B bw30_life.py --ds "$DS" --extents 32 --layout "$layout" --passes 30 --arms base bitmap bitmap base bitmap base base bitmap
done
python3 -B bw30_life.py --ds "$DS" --extents 128 --passes 3 --arms base index index base index base base index
python3 -B bw30_life.py --ds "$DS" --extents 4482 --passes 1
python3 -B bw30_life_shm.py --ds "$DS" --binding "$ROWS_BINDING" --steps 128
```

`ROWS_BINDING` 指向为当前 DS 版本生成的 `rows_memory.so` 目录，构建复用 `measure_rows_cpu.build(..., shm=True)`。SHM 用例调用 `bw21_shm.measure` 和 `bw20_sources.remote_claim`，使用 C++ 行索引、MAP_SHARED、CPU 搬移与授权替身，检查重叠窗口、容量上限、逐步行内容、索引大小、任务轨迹和回收。计数器的一个 GET 是一次 SDK 方法调用。一次方法调用在服务端可能分批或只访问本机，不能直接换算成网络往返或时延。

[56 个本地样本](bw30_life_local.csv) 给出每阶段的线程 CPU、墙钟、逻辑调用计数与样本次序。以下为同一任务两种配置的线程 CPU 中位数，单位 ms。前 3 行每项 4 个样本，最后一行各 2 个。小样本只用于核对执行路径和量级。

| 测量区间 | B089 基线 → 改造 | 主线基线 → 改造 |
|---|---:|---:|
| 2048 页连续区间，共 61,440 次授权查询，仅 bitmap | 23.54 → 22.73 | 23.30 → 22.59 |
| 相同页数，每个角色独立编码，共 61,440 次授权查询，仅 bitmap | 172.53 → 23.13 | 174.72 → 22.54 |
| 8192 页，从角色名取出全部 PageSlice，仅 index | 14.53 → 9.20 | 14.40 → 9.12 |
| 286,848 页，从角色名取出全部 PageSlice，四项全开 | 626.83 → 456.15 | 633.63 → 450.20 |

- 每请求 32 个 Extent，组合版 GET 由 25 次降至 15 次，存在性检查由 27 次降至 25 次，删除仍为 9 次。分开测试确认 8 次来自新建回执，另 2 次 GET 与 2 次存在性检查来自合并查询。假端点的存在性检查含预绑定模拟内部调用。减少的是每请求固定次数，不能当成每页或每轮收益。
- 10 GiB 按 37,440 B/页、64 页/Extent 向上补齐到 4482 个 Extent。测试实际只创建了 2,294,784 B 的数据，HSP4 索引 475,707 B。该次对照只改变索引与控制软件，无法衡量真实 10 GiB 的内存、传输与 CPU 扫描开销。B089 的 publish CPU 从 566.4 变为 590.8 ms，claim 从 41.2 变为 42.2 ms。主线连续授权检查 114.7 → 122.8 ms。没有证据表明所有阶段都有收益。
- 碎片压力测试把每页编码成独立角色。同一父对象上有 k 个区间时，原实现最坏查 k 次。位图以每个父对象每种页宽最多 1024 位的代价消除顺序扫描。位图构造也有代价，主线碎片样本 claim 为 5.79 → 6.66 ms。正式场景应先看每个父对象的区间数、实际重复检查次数。连续角色使用一段描述时，预期收益很小。
- B089 和主线分别运行 228、227 项 SDK 单测，开关全开与全关均通过。另有客户端直读和 Worker 代理的 SDK 单因素断言。两版 C++ SHM 以 B4、每请求 64 行、16K、128 步复验，逐页安装与批量安装均通过。每组的两臂使用相同轨迹 `4d9b610249e4b2aa`，索引 32,352 B。SHM 不含真实硬件授权与并发删除。


## 现场最小补测

1. 保持 BW26 正在执行的版本与基线不变。新版本先做一次 B4 的 P/D 功能与故障测试，再用 B64、128K、同一历史生成器做一组顺序反转的配对。打开 `BW23_SOURCE_STAGES=1`，采集 history_put_extent、publish_request、claim_request、claim_adopt、prepare_native_reads、claim_ack、finish_request、install_pages、reader.close 和 purge。单独标明历史数据构造和写入、journal/fsync、根交接、物理授权与最终删除。运行中把 P 与 D 的 profile 差值按相同阶段记录。
2. 先比较原版和组合，出现回退或有显著收益再单独打开 batch、confirm、index、bitmap 定位来源。主请求采用连续角色；碎片版只作权限压力测试。记录 GET/存在性查询数和键数、实际 RPC、传输字节、每阶段 wall 与线程 CPU、活跃授权数和待回收对象数。任何残留或读取模板不一致都终止计分。
3. 若墙钟远高于线程 CPU，按同一时间段核对客户端 RPC、Worker 处理和完成通知，跟踪调度唤醒到运行、futex、缺页、I/O。若 CPU 比例高，分别对 P/D 和 Worker 采集 perf stat、调用栈、热点指令、分支及缓存未命中，并在 Arm 服务器补采 SPE 和 cluster 内外对照。把跟踪运行与计分分开。只有按请求和阶段配对、资源计数与趋势一致时才扩大到容量受限 B256。
4. 发生未确认写、领取冲突、预绑定失败、读尚未释放时必须验证重试、回收顺序和读可见性。检查 collector 异常由隔离恢复流程处理。不要为了降低回收计时提前销毁授权或跨过 DMA 完成检查。
