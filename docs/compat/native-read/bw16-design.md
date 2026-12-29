# BW12 小包 READ 复核与 BW16 实现

## 结论与适用范围

584 B 单边 READ 已在光侧多进程、四上下文、短工作集达到约 190 M WR/s。**尚未测到硬件上限，也未证明一个推理 Worker 能持续获得 110 GB/s。** 对同样的 584 B，光侧两个上下文能持续约 56 GB/s，四个上下文的收益取决于每路分到多少工作、设备组是否稳定。电侧两个设备的小表最好报告为 43.41 GB/s。两站的驱动、页大小、优先级、物理组网、内存位置不同，不能把差值归给电缆或光模块。

当前优先解决两个可验证的问题。其一是同一组 SQ 在约 0.18 秒后还能否保持相同完成速率。其二是 SDK 有限批读的签发、唤醒、回收和计划生成各花多少墙钟。设每行一条 WR、有效载荷 584 B。50 / 110 / 200 GB/s 分别需要 85.62 / 188.36 / 342.47 M WR/s。由 Little 定律，假定提交至软件回收平均为 10 µs，对应平均 856 / 1884 / 3425 个未回收 WR。这个例子用于选取扫描范围，不能用峰值在途或 JFS 容量替代实测平均延迟。200 GB/s 也不能由四个 link up 直接推出。

### 复算方式

BW12 使用 onload_tests `70244e84125b74bf8b108bde3ae84e47aff16cc5`，DS `72fb0d03d2b52c0dcb0f9a096eee37de3088ae9e`，还有现场补丁。[逐项核对表](bw16-audit.csv)保留归档行号、试次、证据类型和可重算字段。`paired` 由双端配对摘要复算，`reported` 仅有现场表，`index` 和 SDK 摘要按原始口径列示。空字段表示未取得。没有原始二进制，也未在本机重放板卡结果。归档同名章节按内容与试次核对，主张与明细冲突时采用明细。

```bash
python3 -B "$PD/bw16_archive.py" "$RESULTS/electric-bw12.log" "$RESULTS/optical-bw12.log" > audit.csv
cmp audit.csv "$GUIDE/bw16-audit.csv"
```

复核输入按字节 SHA-256 识别。电侧 `electric-bw12.log` 为 `b9b0ae866077e661cbaac414751cbdf62e4fcdeff5836b81904408c3c6c8230e`，光侧 `optical-bw12.log` 为 `0d1e6fcc981a5013183dd663f9e437ff45a1d9fa0e38891fa1a643c98063399b`。表共 263 条，电侧 130、光侧 133，包含重复配置和诊断，不代表 263 个独立样本。

对每个签发上下文 i 计算 `Ni=rows_i×burst×steps`，逐流核对 `wrs=completed=Ni` 以及字节、post、CQE 和时间边界。带宽为 `Σ(Ni×行长)/(max(end_ns)−min(begin_ns))`，单位 GB/s。只用发起机单调时钟。独立流峰值不相加。BW12 旧门槛为至少 1 s 和 0.8 共同活跃比例等联合条件，后续另报 3 s 结果。持续流没有逐批 p99。64 窗的最近秩 p99 就是最大值。

| 站点、试次 | 负载与结果 | 证据边界 |
|---|---|---|
| 电 72041–44 | 小表 584 B 单/双设备 15.40 / 43.41，656 B 16.52 / 41.08 GB/s | 现场表的共同占比 1 / .920、1 / .959，未附完整起止时间，无法独立判定持续门槛。双路未必在同负载等额扩容 |
| 电 72008/09、long-8192 | 584 B 单/双约 11.59 / 28.21，长测 11.47 / 28.79 | 大工作集与小表的差距需同时控制步数、地址分布、线程和内存摆放 |
| 光 82225/28/29/32 | 584 B 四流短锚 111.0–111.3，单次约 176 ms | 四进程固定计划，未过时长门槛 |
| 光 82013、82226/27/30/31 | 相同小表几何加长至 313.53 GB，77.18 / 71.71 / 59.18 / 50.41 / 58.59 GB/s | 共同活跃 .778 / .654 / .559 / .985 / .529，82013 种子不同。只有 82230 此项过 .8 且通过原门槛 |
| 光 81121/22 | 584 B 两设备 63.95 / 70.82，约 1.23 / 1.11 s | 两次均过旧门槛，缺 3 s 复验 |
| 光 82158/59 | 584 B 普通逐项双/四流 55.98 / 56.25，约 5.60 / 5.57 s | 四流只增加约 0.48%。总 SQ 和预算固定，每流资源折半 |
| 光 82172/73 | 656 B 环形补发，保序检查点、每 WR 有 CQE，双/四流 75.38 / 78.32 | 约 114.91 / 119.39 M 行/s，持续约 4.67 / 4.50 s。行长和配置与 584 B 不同 |
| 光 81020 | 1 MiB，四流 113.14 GB/s，9.72 s | ring_progress 未通过，保留作大块参照，不能据此声称 584 B 达到链路的 98% |

### 需要修正的因果判断

1. **长测降速。** 光侧 82230 四流分别约 6124、6124、6219、6219 ms，开始偏差在微秒内。82225→82230，峰值均为每流 1024 WR，空轮询占比约 .881→.981，每次非空轮询 CQE 约 26.45→17.48，签发 CPU 约 41.74→91.77 ns/WR。相近的启动和高度重叠仍可同时变慢。另几次出现同设备双流一起变慢、快慢组互换。需要分时对照 CPU 调度、源侧翻译、设备组、流控和链路。空轮询率本身不足以确定硬件饱和。
2. **补发与深度。** 光侧 82201–16 的 656 B 提升约 170% 同时改变了 J4→8、每 SQ 512→256、独占检查和每 128 项保序边界，T4 和总预算 2048 不变。前八次为 AAAABBBB，后八次才是两组 ABBA。82217–24 的 584 B J4 每 SQ 256→384 从约 25 降至 14，但 J2×512 仍有 25.1，J8×256 可低至 13.5。不能统一设 256 或认定 384 是硬件阈值。J、总预算和每 SQ 预算只有两个独立变量，必须同时报告。82171 的组尾约 35.2，低于逐项约 40，不能默认少 CQE 更快。
3. **端口。** 光侧归档 L7–29 的 `0x8028000=134381568=8192×4×(4096+4+1)`。计时、预热、复验分母必须一致。89002/03 在可见 chip0 的单口各方向约 1 CTPH/READ，89004 两口各 67190784，89005 两口各 33595392，只覆盖预期总量的一半，另一芯片尚待直接归因。电侧 536911872 与 536870912 之差 40960 也符合额外 5 轮。端口读清、请求与响应、A 与 B 都不能相加当有效带宽。多 EID 显式分片和 bonding 分开报告。
4. **工作集。** 电侧 B 的 TBU 命中率小表约 45.8%、stride8 约 4.5%，相应吞吐约 15.58→11.96，A 约 94.6%。同表重复/轮换 ABBA 中位约 .991。stride 同时改变页、缓存行、DRAM 访问，不足以定量归因于 UMMU。B 无空闲大页。部分核与内存位置名义相同、复测结果互换，必须验证实际放置、迁核、背景负载和次序。双设备进程零迁移无法排除短时抢占。
5. **工具差异。** 电侧 urma_perftest 链 128 的 584/656 B 是 20.11/14.31 Mpps，折合 11.74/9.39 GB/s，64 KiB 约 49.5，bond 三项 3.75/.69/.68。未证明其源分散度和逐字节正确性与探针一致。光侧未实测 bonding。参见 [KVAF 路径和计时](bw15-kvaf.md) 与 [UMDK 参数](bw15-umdk.md)。KVAF 950DT 的 4096×656 B 核内约 45–54、主机约 21 GB/s，AIV 直接填 WQE、双组流水、保序组尾收割，与 CPU H2H、有限批及完整 SDK 的计时范围均不同。BW12 未测得 KVAF 同硬件上限。多源 WRITE 需要 B 端工作和控制通知，保留作单独对照。

## 单会话的真实差额

```text
D: indexed READ → ObjectClientImpl::ReadNativeImpl → 本地授权与行计划
  client → D 的 UrmaManager                     → post → UDMA READ
  worker → A Worker 本机 RPC → A 的 UrmaManager → post → UDMA READ
JFC 线程 → DispatchRun / DispatchBatch → CompletionGroup
等待线程 → WaitNativeReads → Success → EraseChain → 归还信用 → 返回
```

| 站点 | 8192×584 B 单批 | 可以得出的结论 |
|---|---|---|
| 电 | 热态单路 1863 µs / 2.544 GB/s，r2-round 1832 µs 但 rails=1，r2-indep 1920，pinned 2161，代理 3709 | r2-round 不能作为双路加速证据。另一个 pinned 诊断 64 窗四 SQ 都活跃、重叠下界约 .847，说明能并行。未证明比单路径快 |
| 光 | 单路直读 1541–1595 µs / 2.99–3.10 GB/s，跨设备双路 1595，四路 pinned 1858 / 2.57 | 单 Client 批量扩路未提速。代理单路约 2.09，四路约 .78 GB/s。按每路字节与 SQ 核对，摘要 policy/jetties 为空、外层 submitters=1 无法证明内部线程数 |
| 小批 | 4×64 光侧单路 162 µs，电侧两路约 196 µs。电侧单次 serial-max 0/64/256/512 为 193/193/176/163 µs | 适合复核小批串行阈值，保留按实际有效区间数判定。电侧 4096 行热点去重后约 463 µs，随机约 1021。单纯换 640/1024 步长没有显著收益 |

电侧预绑定直读报告持续期每批 0 RPC、无重绑、无额外字节，代理每批 1 本地 RPC。只有这个条件成立才比较。光侧 `tr-c-r1` 诊断每批平均约 1652 µs，read 1141.875 µs，post 338.125、group_wait 907.5、notify_to_return 488.125，相加 1733.75 µs。等待跨线程重叠，通知尾段嵌套在回收中。电侧 202/180/146 µs 事件构造/索引/回收和 2613 µs 累计等待也不能相加。用匹配队列的裸逐批→prepared→indexed→代理逐层配对，各自给墙钟和 CPU。固定计划的流式上限与变化输入下的 SDK 之差包含填充、排空、排序、内存与观测成本。

电侧汇总 L680 将多 D、10 GiB 与框架列为未做，L728–732 后补记录提供局部证据。容量表有 1/4 GiB 额度失败、16 GiB 下 p50 约 5.9–7.8 ms、最大约 39–46 ms；缺独立复验和长尾定位。多 D 的逐进程 p50 无共同时间轴，不能据此推出线性吞吐。4090D 的 vLLM 适配器 128 步×3 就绪时间 off / Worker / Direct 为 41.9/122.8、29.9/110、29.1/76.2 µs（p50/p99），缺等 miss、同传输量和完整模型证据，不能报告 TPOT、TTFT 或优于原生。SGLang、故障回收、真实服务和光侧 GPU 路径仍缺验证。

## 研发改动与回退

BW15 解析修复 [82501c0](https://github.com/bitianyuan123/onload_tests/commit/82501c0bb200a78ebc5d404ddb67d0d1ed511208) 已合入。现场光侧 161001 系列只到参数解析，未发 READ。`bw15_parse.h` 保持多上下文串行解析，`optind=0` 后直接进入真实解析器，让 B131 的第一轮 `+hV` 正确选择扫描顺序。B089 直接先取子命令，两版都保留原参数。主机链接两个版本的 `perftest_parameters.c`，4 线程各 32 轮复验。运行中的电侧 BW15 如已通过 checked 并确认配置正确，保持原版本到结束。

### 裸 READ 的可证伪实验

[矩阵生成器](../pd-snapshot/bw16_matrix.py) 和 [执行入口](../pd-snapshot/bw15_limit.py) 使用每上下文 J、T、W，分别表示发送 SQ 数、线程数和总 WR 信用。rows 为全局行数。`burst` 是每次计划内重复数。新增普通系统环和独占环对照。`stock → queues → order → retire / tail` 分别比较入口策略、总信用固定时改变 J、加入保序检查点、顺序回收或只报组尾。`depth` 另测固定 J 改变 W。无证据表明每个 SQ 在硬件中一直满载。

- `--linear-cq` 仅用于独占、单路径、每项有通知且明确保序的环形 READ。省去世代槽位表写入，按 SQ 的预期 WRID 与完成索引严格递增，每个 CQE 仍检查状态、方向、来源、已提交边界和代际。完成越序立即判本次失败。完成顺序与数据可见性须由匹配 provider 支持，实验不改变生产语义。拒绝共享 CQ、组尾、未保序或信用超过重复周期。
- `--progress` 在每 SQ 预留存储，起点加至多 128 个按累计回收数触发的样本。记录发起机单调时钟、线程 CPU、签发/回收、post、poll、空 poll。`bw16_progress.py` 在共同墙钟分箱，用相邻样本的累计值给回收量上下界，不匀速插值。最慢段给线程占用与空轮询比例。多个 SQ 复用同一线程时 CPU 比例不可相加。样本间停顿定位到区间，不能宣称某一 WR 的 DMA 时间。诊断不得计入持续成绩。
- `bw11_counters.py` 支持现场实际 `ubctl -d` 的 controller/die 两种语义，端口子集独立标记，按计时、预热、复验、轮换校验和全流程拆分 WR。`bw12_build.py` 按字节读 CMake 布尔值，避开现场非 UTF-8 非目标字段。没有采用丢参、宽松 JSON 字符串化或把失败转为成功的补丁。

### DataSystem 共同实现

| 目标与开关 | 数据流、作用与失败处理 | 成本与边界 |
|---|---|---|
| `DS_NATIVE_READ_CHAIN_ROUTES=1` | 在 `EVENTS=3`、`GROUP_WAIT=1` 时，`ReserveRouteIds` 按 128 对齐。`ReadRoutes::Insert` 共用本链 owner、group 和一把槽锁，四个 32 位子位图标记完成。`DispatchRun` 识别连续项，非连续和错误由逐项路径处理，整链成功后 `EraseChain` | 默认 32 项路由，最多 128 项的链原需四个槽。新模式每上下文 512 个链槽，当前 x86 布局约 736 KiB，比默认多约 480 KiB。冲突不能覆盖在用槽。按 WR 单独完成、保留来源和目标直到排空。该优化不减少硬件 CQE |
| `DS_NATIVE_READ_WAIT_SPIN_US` | `WaitNativeReads` 对尚未就绪且剩余超时为正的组短暂等候，再由 `Success` 使用剩余预算进入原等待。ARM64 每 16 次检查时钟，循环使用 yield；0 关闭，最多 1000 µs | 每组上限，非整批预算。不同于轮询器的 POLL_SPIN 和提交线程的 PIPELINE_SPIN_US。空闲核不足、跨 NUMA 或慢链可能增加 CPU 和尾延迟 |
| `DS_NATIVE_READ_ROW_SORT=1` | `native_rows::Build → SortPieces → SortJoinedRows`。同一 C4 行的 value 和 scale 连续且物理步长 584/640/1024 时，按对象序号与行号各 12 位做两趟稳定计数排序。不可用或不整除退回通用排序。目标分段、逻辑顺序、授权与精确字节不变 | 要求 RADIX_SORT、未有序、至少 1024 个片段，对象序号与对象内行号均小于 4096。4×64 无预期收益。首次真正使用时 `ReadNativeImpl` 输出 stride、pieces、keys、pid |
| `DS_NATIVE_READ_SCOPE=1` 与 TRACE | `[URMA_NATIVE_READ_SETTLE]` 将原 notify_return 拆为进入等待、交接至 Success 返回、路由删除和释放信用等后处理。`bw14_scope.py --require-settle` 将预热和计时批逐条匹配并核对总量 | `enter + handoff + erase + after = notify_return` 是累计链耗时。spin 嵌套于 wait。wait_calls 计 WaitFor 调用，无从推断一定发生 futex。用独立批墙钟判定收益 |

所有新性能开关默认关闭。发起端为直读 D 或代理 A，行排序在 D。主线保留普通发送 lane 与 ObservePort，普通 WRID 以 40 位模空间比较，未限定长度的单 lane 生命周期须小于半圈，有界原生 READ 保证链不跨界。B089 与主线不混用二进制。失败场景继续覆盖部分提交、重复/迟到 CQE、超时、撤销和重试，禁止未排空重用目标缓冲。共用锁可能在大量并发下争用，按 issuer 分别看锁、缓存和回收成本。

### 开发机验证与证据限制

两版源树均在原本地基线上改造，B089 [a6e073ab8](https://github.com/bitianyuan123/yuanrong-datasystem/commit/a6e073ab856fab3f7bbd11a75640480623a97b28)、主线兼容实现 [a8743e689](https://github.com/bitianyuan123/yuanrong-datasystem/commit/a8743e6899921c5fe071c663c6eb299d5b2c0cc0)。ARM64 使用生产参数检查管理器、封装、Client，另做无 UB 封装语法检查。两版 RDMA 测试 99、93 项；行计划各 28 项、四种开关组合。在 B089 与主线两套 SDK 环境分别运行 `python3 -B -m unittest discover -p 'test_*.py'`，各 298 项通过。两版探针交叉构建与 CPU mock 覆盖双方参数、错误和越序、时间采样、部分提交与代际回收。未链接或部署完整新 DS 集群，未经硬件验收。

| x86_64 单核，8192 WR，64 链，每链 128 WR | 原版本 µs | 新版开关关 µs | 新版开关开 µs |
|---|---:|---:|---:|
| 每轮 16 CQE，普通分派 | 32.02 | 32.73 | 24.23 |
| 每轮 64 CQE，普通分派 | 36.94 | 37.60 | 22.84 |
| 每轮 64 CQE，连续完成，等长 | 26.52 | 27.05 | 17.25 |
| 每轮 64 CQE，连续完成，混合长度 | 27.75 | 26.96 | 20.52 |

以上为单线程构造、登记、模拟完成和回收的每批均值再取 8 轮中位。不包含 DMA、真实通知或竞争。默认路径个别场景增加约 2%，整链开关需看真机回归。[行计划完整样本](bw16-host-rows.csv) 为 16 次预热、每臂 256 次、固定核 ABBA，各次与通用算法核对。B089 步长 584 的 1×8192 行排序 p50 约 68.2→48.2 µs，完整 Build p50 241.4→221.5，p99 302.7→340.1，有退化风险；64×128 的 Build p50 258.5→225.6。数值为两臂相应分位的平均，不能直接加到现场结果。

```bash
# 在每个 DS 树分别执行。PD 为绝对路径，RUN 为临时目录，CPU 为已获准的一个核。
for unit in common/rdma/native_read_plan worker/object_cache/native_row_plan; do
  exe="$RUN/${unit##*/}"
  g++ -Isrc -std=c++17 -O1 -g0 -pthread "tests/ut/${unit}_test.cpp" -o "$exe" -lgtest_main -lgtest
  "$exe" --gtest_brief=1
done
for set in 000 110 111 011; do
  DS_NATIVE_READ_DENSE_PLAN=${set:0:1} DS_NATIVE_READ_RADIX_SORT=${set:1:1} DS_NATIVE_READ_ROW_SORT=${set:2:1} "$RUN/native_row_plan"
done
g++ -std=c++17 -pthread -Isrc -O1 -fsanitize=address,undefined -fno-pie -no-pie "$PD/bw16_route_fuzz.cpp" -o "$RUN/fuzz"
"$RUN/fuzz"
g++ -std=c++17 -pthread -Isrc -O2 "$PD/bw16_route_bench.cpp" -o "$RUN/route"
g++ -std=c++17 -O3 -Isrc "$PD/bw16_row_bench.cpp" -o "$RUN/rows"
for m in 0 1 1 0; do
  taskset -c "$CPU" "$RUN/route" "$m" 64 1 1
  DS_NATIVE_READ_DENSE_PLAN=1 DS_NATIVE_READ_RADIX_SORT=1 DS_NATIVE_READ_ROW_SORT=$m taskset -c "$CPU" "$RUN/rows"
done
python3 -B scripts/ai_context/validate_module_metadata.py
```

路由基准参数依次为整链、每轮 CQE 数、连续分派、等长。旧树用 `-DOLD_ROUTE` 且首参为 0。边界程序对两种表形态、链长 2–128、每种非空接受前缀枚举 16,510 例，含乱序、重复和清退。更多现场验证见[电侧](bw16-electric.md)、[光侧](bw16-optical.md)和[共同规程](bw16-field.md)。
