# 现场归档 01 复核 · 两机 C4 回载与持续 decode

**最值得优先处理的是每四步一次的尾页更新，以及每个读批次的 CPU 装配。** 连续回放里，六个直连组的增量写回占已计时层工作总量的 52.3% 到 66.9%。单边 READ 已在已授权版本上实现批内零控制请求。定点精准 READ 每步传 63,072 B，CPU 计划和描述符准备合计均值 317.42 µs，超过从进入 transfer 到本地可读的 233.55 µs。服务化适配、真实模型收益和同工作量下的 GPU 搬运差距仍需独立验收。

## 1. 证据与复算

本次只发布脱敏派生统计。现场保留 archive-01 原件。复核对应 [onload_tests 6bec1b1](https://github.com/bitianyuan123/onload_tests/tree/6bec1b181e768d73accc0e682f2b09930271a01d) 的代码，现场以同一代码提交 `6fe6c8f` 为起点，按环境修改 TP，并在后续单独实验中切换描述符实现。依赖为 Lab `45fe4a1`、vLLM `31c9d6cc`、DataSystem B089 兼容版 `0d7f0353c`。A 是 GPU 消费端，B 持有对象，实验限单卡、单层、单提交线程、单传输缓冲区。

在新分支仓库根目录、现场隔离环境内运行以下命令。程序只读四份 comparison JSON 与一份矩阵 CSV，按本页顺序输出三组表格的数据行，不执行归档中的脚本。

```bash
python3 -m onload_tests.lab_archive01 "$ARCHIVE_01"
```

[校核程序](../../onload_tests/lab_archive01.py)检查 53 行矩阵的状态、四轮各 12 组的样本数与组内输出摘要一致性、阶段均值闭合、SDK 和 H2D 次数、WR 与 CQE、控制次数、直接载荷、更新及回收。其余五组 extended 仅有 CSV，缺少分段汇总。两轮 smoke 各组仅 2 次，供功能检查。没有独立的逐步原始记录时，无法重算现场分位数、配对置信区间或核实物理链路分流。原清单列出的 owner 重启脚本在这份归档中缺失，重建时以仓库的 owner 入口及现场配置为准。

### 实际执行范围

- [加载代码](https://github.com/bitianyuan123/onload_tests/blob/6bec1b181e768d73accc0e682f2b09930271a01d/onload_tests/lab_source.py#L42-L84)只加载 vLLM 的 SourceLayer 与计划导出，向 `gather_scoped` 注入私有批量处理。现场矩阵脚本向 [run](https://github.com/bitianyuan123/onload_tests/blob/6bec1b181e768d73accc0e682f2b09930271a01d/onload_tests/lab_staged.py#L594-L636)传入 CUDA resolver 和 attention 库。使用了 Lab Dsv4Resolve、真实 CUDA 搬运和 SM89 FlashInfer 启动桥。没有启动 vLLM 真实 Worker 的注册、镜像与换入回调。组合输出的逐项核验覆盖单层数据与注意力，无法证明在线调度、真实权重、TTFT、TPOT 或容量收益。
- 输入来自 HS-023 采到的两组选择，HS-083 将它们交替使用，最新行随着 C4 步数更新。仅首步有 511 条普通缺行和 1 条最新行。128 步共 14,134 行、8,254,256 B，159 个后续非空批加首步 2 批。归档分析将首步约 299 KB、31 页次误写成了每一步。
- 准入记录显示现场 CTP 成功，原 RTP 导入失败。只读借读视图注册失败后使用 B 端 `arena`，每个版本物化、验证并复制一次。现有证据不能将失败推广到所有只读 VMA 或所有 UMDK 版本。六个直连组均为 `max_sge=6, chain=16, depth=64, cq_batch=16`。READ 和 WRITE 都将 B 端数据送入 A 的锁页 DRAM，再送至 HBM。WRITE 表示 B 按命令聚合写入 A，与新增 KV 的增量写回方向相反。

## 2. 定点和连续回放的统一比较

表内单位为 µs。前四个数据列均为 p50 / p99。定点取 `fixed-01-comparison.json`，恢复第一步后的状态并重复第二步，32 次预热后统计 1,024 步。连续取 `decode-01-comparison.json` 的 `active`，排除第 1 步，取后续 127 步。最后两列为连续回放每步的算术均值。后续 p99 只对应 127 个样本中的第 126 个顺序统计量，用于定位，不能据此决定上线。

| 测试组 | 定点 onload | 定点 wall | 连续 onload | 连续 wall | 追加摊销均值 | wall 加追加均值 |
|---|---:|---:|---:|---:|---:|---:|
| hbm | 0.10 / 0.29 | 164.18 / 519.91 | 0.25 / 1.12 | 469.25 / 546.23 | 0.00 | 473.51 |
| native | 22.54 / 30.23 | 492.12 / 561.35 | 17.45 / 291.00 | 388.66 / 703.30 | 73.53 | 530.55 |
| pinned | 502.72 / 639.54 | 959.83 / 1168.29 | 527.08 / 826.05 | 1026.65 / 1432.19 | 81.66 | 1169.25 |
| local-page | 18182.97 / 20833.54 | 19072.23 / 21772.85 | 12127.30 / 15362.24 | 12656.41 / 16071.50 | 1379.84 | 14402.36 |
| remote-page | 17019.00 / 20538.15 | 17828.33 / 21511.74 | 9607.23 / 14715.84 | 10025.28 / 15102.81 | 2172.55 | 12592.81 |
| remote-exact | 30230.12 / 34402.27 | 30929.81 / 35212.94 | 20268.03 / 23914.03 | 20714.80 / 24489.34 | 2235.00 | 23737.12 |
| read-exact | 812.99 / 908.77 | 1212.18 / 1329.22 | 2081.37 / 2664.41 | 2995.64 / 3851.01 | 3345.66 | 6396.55 |
| read-adaptive | 1151.35 / 1272.81 | 1637.80 / 1795.91 | 881.59 / 1184.23 | 1253.58 / 1646.61 | 2664.12 | 3982.13 |
| read-scale-span | 1005.20 / 1106.43 | 1447.79 / 1581.83 | 1522.68 / 2014.86 | 2177.10 / 2801.84 | 3082.66 | 5182.78 |
| write-exact | 1672.97 / 2221.19 | 2169.29 / 2835.98 | 1354.24 / 1995.33 | 1932.52 / 2629.69 | 3004.23 | 4840.39 |
| write-adaptive | 1352.46 / 1540.58 | 1826.90 / 2052.47 | 1201.24 / 1802.40 | 1595.19 / 2239.30 | 2621.05 | 4304.93 |
| write-scale-span | 994.70 / 1240.62 | 1531.39 / 1842.94 | 1165.57 / 1878.95 | 1685.98 / 2623.70 | 3006.66 | 4833.22 |

[计时位置](https://github.com/bitianyuan123/onload_tests/blob/6bec1b181e768d73accc0e682f2b09930271a01d/onload_tests/lab_staged.py#L329-L423)与[活跃样本选择](https://github.com/bitianyuan123/onload_tests/blob/6bec1b181e768d73accc0e682f2b09930271a01d/onload_tests/lab_review.py#L87-L133)决定了可比范围。

```text
history → open / prepare → decode × 128 → release → reclaim audit

decode(step)
  [step % 4 == 0] mirror + sync       incremental_write_ns
  init + snapshot + sync              outside wall
  ┌ resolve_submit
  │ plan_export
  │ onload
  └ attention_and_drain + sync        wall_ns (four intervals)
  output check                        outside wall
```

- `wall_ns` 从当前步准备结束后到 attention 完成同步。HBM 跳过回载，0.10 µs 只是空 onload 区间。定点 HBM 实际 wall p50 为 164.18 µs。
- `native` 普通行走 Lab 的 `work.bound.copy()`，计划导出放到计时外。最新行另走公共复制。默认末尾同步时，早先提交尚未完成的 GPU 工作会计入 `attention_and_drain`。因此 22.54 µs 不能直接作为完整 H2D 耗时。原始 vLLM 算子与优化搬运之间是否有差距，应固定相同输入、行序、目标布局、最新行规则和完成边界，再以 CUDA Event 和单独的同步诊断对比。
- `pinned` 传给 `gather_rows` 的参数是 `mapped=False`。所有直连组的 `HISPARSE_LAB_MAPPED_GATHER=0`，且 `read_direct_h2d_calls = 2 × direct_transfers`。实际为数据与描述符分别 H2D，再执行设备 scatter。定点精准 READ 的 H2D 共 68,256 B，其中 5,184 B 为 216 条描述符。URMA 对 A 端锁页 DRAM 的直接写入和 GPU 从映射主存读取是两个独立能力。现有矩阵不能给出映射读取收益。
- 连续全序列和稳态样本必须分开。CSV 的 `decode-01` 是 128 步，JSON 的 `active` 为 127 步、7,955,248 B。例如精准 READ 的 onload p99 分别为 2,731.97 和 2,664.41 µs。定点 CSV 与 JSON 的 p50 也略有差异，本页统一取原比较器的最近秩结果。定点 `first` 取自预热序列，不可当作正式首步。
- 最后一列是同一组样本内两段已测时间的均值之和，未含历史发布、建连、初始化、步间同步、核验与回收。不能相加两个 p99 得出含写回的 p99。下轮应逐步保存含写回的单调时钟跨度与互不重叠的阶段，再计算分位数。异步路径还要把末尾排空纳入序列总时间。

## 3. SDK 路径的 17.6 ms 花在哪里

三组 SDK 定点配置均为每批 2 页，1,024 步共 28,672 个键、14,336 次 SDK 原生调用、14,336 次提交批次。每步 14 次调用。连续的后 127 步共 3,525 键和 1,810 次原生调用。原报告按 28 页单次调用解释了整步时延，容易把整个回载环节归因于 RPC。

以下取定点 `active.totals` 除以 1,024，单位 µs。最后一列单独用 `read_native_ns / read_native_calls`。原生调用计时包含在借读内，借读、提交、等待释放包含在 PageTransfer 内。原生调用不等价于网络 RPC。

| 测试组 | 原生调用合计 | 借读 | 提交 | 等待与释放 | PageTransfer | 每次原生调用均值 |
|---|---:|---:|---:|---:|---:|---:|
| local-page | 5290.72 | 7563.83 | 7796.57 | 2025.93 | 17595.98 | 377.91 |
| remote-page | 5122.33 | 7316.60 | 7394.38 | 2045.36 | 16955.21 | 365.88 |
| remote-exact | 15688.13 | 23620.60 | 4546.79 | 1511.01 | 29877.57 | 1120.58 |

[PageTransfer._record](https://github.com/bitianyuan123/onload_tests/blob/6bec1b181e768d73accc0e682f2b09930271a01d/hisparse_onload/bridge.py#L369-L376) 将借读开始至搬运结束的耗时计作 `read_ns`。SDK [整页调用](https://github.com/bitianyuan123/yuanrong-datasystem/blob/0d7f0353c8870fad21423f55273389f60b22f1d4/python/yr/datasystem/hisparse.py#L1947-L1954)及[区间调用](https://github.com/bitianyuan123/yuanrong-datasystem/blob/0d7f0353c8870fad21423f55273389f60b22f1d4/python/yr/datasystem/hisparse.py#L2189-L2232)另计 `read_native_ns`。本机 17.596 ms 是每步累计的 PageTransfer 均值。原生调用仅占约 30.1%，单次均值约 378 µs。缺少逐次调用与等待事件，不能判断是否存在 3 ms 长尾或把延迟定位到 futex。

- 本机整页读取的提交和等待释放合计约 9.82 ms。先对照相同位置、相同读取策略下的 2/8/14/28 页批宽，独立调整获取和 GPU 提交宽度。再测有界本地租约和原生压紧，确认是否同时消去逐批获取与重复构造。
- `remote-page` 对 28 个采样对象检查到 A 副本数从 0 变为 28。持续 decode 的抽检只覆盖预选页集。测试能证明最初放在 B，不能证明后续每次借读都跨机。`remote-exact` 和直连在已检时点的 A 副本数均为零。跨机字节仍需设备计数和 Worker 路径事件核实。
- `remote-exact` 每步物化从 1,048,320 B 降至 63,072 B，但区间规划均值 3,292.82 µs，原生调用合计也增加。固定开销、整页路径的副本命中和数据位置都在变化。需固定冷暖状态，才能比较传输介质本身。

## 4. 单边 READ 和聚合 WRITE 的成本

### 4.1 定点

在 [DirectGather.gather](https://github.com/bitianyuan123/onload_tests/blob/6bec1b181e768d73accc0e682f2b09930271a01d/hisparse_onload/lab_ranges.py#L202-L233) 和 [DirectSession.transfer](https://github.com/bitianyuan123/onload_tests/blob/6bec1b181e768d73accc0e682f2b09930271a01d/hisparse_onload/lab_direct.py#L340-L372) 中，外层 visible 包住整次 transfer，transfer 已含 lookup 及校验。WRITE 的 control 包住命令往返和 B 端服务，B 端 post、poll 落在此期间。跨机时钟不能直接相减。

以精准 READ 的定点均值为例，按互斥区间拆分 onload，单位 µs。

```text
onload 817.42
├─ 校验输入、生成区间及散布计划     194.75
├─ session.transfer 至本机可读      233.55
│  └─ transfer 227.36（含 lookup 43.22、post 9.89、poll 6.14）
├─ CPU 写入锁页描述符              122.67
├─ GPU 提交                         65.99
├─ 等待与释放                       45.99
└─ 其他未单列工作                  154.47
```

剩余 154.47 µs 含上层分组、对象查找、调用边界和计数等，需单独打点。不能将 visible、transfer、lookup、post 和 poll 直接相加，也不能把 transfer 当作纯链路时间。描述符耗时只覆盖 CPU 赋值，描述符 H2D 在后续提交阶段。

固定 108 行、28 页、每行 584 B。精确传输为 63,072 B，整页模型为 1,048,320 B，载荷放大为 16.62 倍。精确 READ 每步 184 WR，平均 12.003 次 post。WRITE 每步 31 WR、2 次 post，另有 1 次命令。后者将多个本地 SGE 合并，受现场 `max_sge=6` 限制。WR 和 CQE 数一致，已有软件批量回收。所有直连组的 CQE 长度字段均为零，字节统计需结合已完成的请求长度及最终内容校验，不宜作为端口计数。

### 4.2 连续 decode 与尾页更新

表内载荷、WR、post 取完整 128 步的 `direct_after_close`。所有 32 次更新都在第 2–128 步。更新总量按 `127 × active.timings.incremental_write_ns.mean` 计算。占比的分母是同期的 wall 与追加之和。控制时间取 `direct_active.incremental_totals.direct_control_ns`，属于更新内部子区间。

| 测试组 | 载荷 B | WR | post | 更新合计 ms | 单次更新均值 ms | 更新占比 | 更新内控制合计 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| read-exact | 8254256 | 23975 | 1586 | 424.90 | 13.278 | 52.3% | 36.08 |
| read-adaptive | 8645928 | 16810 | 1135 | 338.34 | 10.573 | 66.9% | 37.23 |
| read-scale-span | 8946848 | 15542 | 1065 | 391.50 | 12.234 | 59.5% | 39.70 |
| write-exact | 8254256 | 4103 | 293 | 381.54 | 11.923 | 62.1% | 35.92 |
| write-adaptive | 8645928 | 2930 | 290 | 332.87 | 10.402 | 60.9% | 34.93 |
| write-scale-span | 8946848 | 2676 | 290 | 381.85 | 11.933 | 62.2% | 37.36 |

- 首次 64 个历史页一次授权。全序列本地表命中 3,556 页次。每四步新增 1 行，先后安装 32 个新版本并退休 31 个旧版本。共有 96 个版本、288 个审计键，退出后残留 0。B 端影子区累计复制 3,594,240 B，其中新增版本复制 1,198,080 B。仅新增 18,688 B 有效 KV，这一层的增量复制放大为 64.11 倍。此值不能套用到链路或 SDK 写入总量。
- READ 的整次会话有 66 个控制请求，包含握手、历史授权、63 个更新请求和关闭。已授权数据回载期间的命令数为零。WRITE 额外有 161 个回载命令，合计 227。现场 `script-decode-a.sh` 的快慢配对明确运行 `urma-write exact`，其 control p50 约 374 µs 属于回载命令。不能用该数字解释增量写回或单边 READ。
- READ adaptive 的 338.34 ms 更新总量中，控制往返占 37.23 ms，其余约 301.11 ms 仍需分解。优化优先考虑私有可变尾行、合并封页、基页借读、D2H、提交与回收。延迟发布期间，本请求必须能读取最新行，跨请求只能读取完整且已发布的版本。不能把预计可隐藏的工作直接从 p99 扣除。
- 本轮观察到的最快直连组在定点为 READ exact，连续为 READ adaptive。连续中，精准 READ 与自适应 READ 单步描述符准备均值分别为 795.12 和 208.42 µs，差异已大于部分数据面阶段。需统一实现与绑核，使用独立序列交替配对确认策略收益。不能直接宣称某种策略始终最优。
- 生命周期应分开报告。例如连续精准 READ 的历史镜像为 333.75 ms，创建连接及资源 130.57 ms，初始授权 7.32 ms，回收 209.53 ms。它们都在稳态窗口外。固定点的 `direct_after_close` 还含预热 32 步，因此定点取 `active.totals` 做分母匹配。

## 5. 下一轮优化与反证顺序

1. **统一验证边界。** 固定轨迹及硬件，分别走实际 Worker 回调与直接 SourceLayer。将 HBM、框架 pinned 原生、本机 DataSystem 有界租约、远端 DataSystem READ/WRITE 放在同一轮。保留逐次 SDK 和 Python 搬运作为定位对照。检查未命中、最新槽、失败阻断、换页回收和 attention 输出。每个组先记录实际激活路径，再开始计时。
2. **先核对 CPU 计划与描述符。** 归档文字报告显示，优化描述符后 8 对序列均改善该段，约从 66 降至 4 µs，序列 p99 的配对差置信区间跨零。原始配对文件未随归档提供，这一结论只能作为复测假设。`script-paired_stats.py` 的状态断言含恒真条件，按步抽样也无法代表独立序列。现场需先校核状态和摘要，按进程或完整序列配对。对比列表、连续数组、原生规划时同时观察 plan 与 descriptors，避免把开销移动到上一段。
3. **同时处理写路径与算子边界。** 在同一时钟域记录每次增量写、等待可见、页替换、旧版本回收和请求结束排空。DRAM 到 HBM 分别测 GPU 映射、紧凑 H2D 与原始搬运。先对比全同步与同流事件，再将本批合法缺行按页分块双缓冲，检查是否与上一块 GPU 消费重叠。下一步选择依赖本步解码结果，禁止提前使用回放文件中的未来 TopK 来计算在线收益。
4. **分开采两端系统证据。** 历史报告中的 OpenMP 热点仅为采样线索。归档缺失分线程原始样本，B 端未采到 perf。两端分别记录 NUMA、绑核、运行队列、CPU 时间、指令和 cache miss，A 关注计划、锁页内存及 CUDA 提交，B 关注命令分派、读租约、复制与 CQ。用 perf、SPE、BPF 或 ftrace 分轮采集，按进程、TID、步骤和阶段关联，报告采样损失与诊断扰动。链长、队深和 CQ 批量调整仅在观察到供给不足、空轮询或 CQ 堵塞时复测，归档现有消融未给出稳定收益。
