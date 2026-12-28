# BW8　四口核验与独占发送队列的离散 READ

**worker1 本端确有四个 UB 口处于 up。BW5 没有建立物理口到双机负载的对应关系。** 旧工具还会漏识别实际使用的 `udmac0d1e2` 等设备。下一轮先用双端逐口字节复核拓扑，再测原生发包、完成通知和地址分布。当前没有 BW5 之后的硬件速率，文中的次数是由布局与代码推算的工作量。

**已实现真正的 WQE 预编码。** 仅在专用合成数据、裸 UDMA、CTP、RM、固定 READ 轨迹和独占 SQ/JFC 上试验。可以单独选择预编码、每次发布的链数、每组完成通知。保留原 provider 的编码器、授权、注册、队列、设备屏障、门铃和 CQ 解析。WQE 是发送队列项，SQ 是发送队列，JFC 对应完成队列。组尾通知只能用于估算逐项完成处理的代价。

[四口校准与命令](bw8-ports.md) · [私有 provider 的实现和限制](bw8-provider.md) · [现场执行 2I](field.md) · [BW5 原始测量复核](bw5-results.md) · [KVAF 原始记录与源码](bw7-kvaf.md)

## 1　先把物理端口和逻辑设备分开

| 事实 | 推论边界 |
|---|---|
| `ubctl_id=0` 位于 chip 1、die 1，`ubctl_id=1` 位于 chip 0、die 1。二者均为 4、5 up，6、7 down | 用 `(host,chip,die,port)` 唯一标识端点。按 `die,port` 去重会少计两个口 |
| 同一主机 `urma_admin show topo` 中 IODie 0、1 的 4、5 号口各连两个同号目标口 | 4 个源端口，8 条管理面关系。若反向记录相符，存在 4 种不重复使用任一端口的候选配对。可达关系数不能用作带宽乘数 |
| BW5 第 9469–9471、10575 行列出 6 个 UDMA 设备，两个 e2 组合成功，部分 e3/e4 或 bond 导入失败 | 内核 `udma_main.c:533–538,786–790` 中 e 后是 UE 编号。UE、逻辑 port、线缆、EID、TP、Jetty 之间没有一一对应的证据。不能据此宣布只有两口可达 |
| B131 `tools/urma_admin/admin_cmd_show.c:1113–1136,1173–1199` 展示 IODie 到多对端的矩阵和分开存储的 UE/port EID | 管理面表可筛选组合。未给出对端 node ID 的矩阵不能绑定到本次另一主机。逐口校准需要同一时段的 A RX 和 B TX |
| BW5 的两次 2 MiB READ 分别约 47.31 GB/s | 两个单独运行的数字不能相加。同一时段有四个口的 DL 增量才证明使用四口，速率、方向、共同可达性和拥塞需另验 |
| 假设四条独立路径均为 400 Gbit/s | 单向名义 200 GB/s。584 B 一行对应 342.47 M 行/s，单条 400G 对应 85.62 M 行/s。控制报文、帧开销、重试和其他流量会减少净载荷 |

旧 `urma_topology.py` 的目录枚举、UE 正则和 admin 包统计只认 `udma` 后跟数字。BW8 支持两类设备名并合并两个 sysfs 目录下的 EID。无法倒推出旧现场一定运行了哪条采集命令。新 `bw8_ports.py` 输出链路、逻辑映射、校准口对、共同活动和单向容量比各自的证据。只读查询不可用时保留未知项，继续逻辑路径测试。

## 2　哪些开销值得消除

BW5 1105 到 1106，CPU 线程和 SQ 同时从 2 增至 4，总深度从 1024 增至 2048。活跃吞吐从 13.49 降至 9.44 GB/s，整段从 1.066 到 1.056 GB/s。1106 每 WR 消耗约 159.88 CPU ns，空 poll 占 98.42%，各 SQ 服务时间交集只占活动期的 61.11%。只测 64 个窗且缺调度采样，无法从该对照排除调度、空转、跨 NUMA 或队列偏斜。BW5 双流 1108 共同活跃仅占整段的 9.15%。

| 方案 | 计时路径 | 每个成功请求仍做什么 |
|---|---|---|
| BW5 逐窗 | 准备、签发、收齐、验数。另报活动时间 | 每 WR 构造与编码、通知、核对。每窗等待慢线程 |
| BW7 stream + `--dispatch provider` | 固定 WR，连续滚动。直接调用 `urma_ctx->ops` | 仍逐 WR 写 user_ctx、遍历 next、校验、构造 WQE、处理 CR。只省公开入口转发 |
| BW8 stock + `--db-group D` | 初始化时按每条 SQ 的分区连接 D 条逻辑链，只调用一次公开 post | 每 WR 仍编码。保留 provider 的 bad_wr 语义。应用能统计调用次数，真实 MMIO 写次数需另证 |
| BW8 `--wqe-replay` | 预生成两种 owner 位的 64 B 队列项，按批复制，更新 WRID 与 PI 后发布 | 每 WR 仍有 64 B 描述符读和写、8 B WRID 写，仍有真实 READ 和设备地址翻译 |
| BW8 `--cqe-group K` | 每条 SQ 每 K 条逻辑链只请求一次成功通知，仍轮询各自的 JFC | 每个实际 CR 仍查状态、来源、代际、尾下标和边界。其余 WR 无单独成功记录 |

KVAF `main1@7209193` 的 `FillBatchGetReadWqes` 随 indices 并行形成 WQE，两个片上缓冲交替，构造、写 SQ 和发布分级流水。2 AIV×2 SQ、8192×656 B、总在途 2048 时，按源码每批 64 次发布、32 个成功通知。`e71eb4d` 双 FE 记录为算子 45.10、图 38.46 GB/s。主机试验用固定地址预编码，把生成成本移出计时，比 KVAF 少做动态寻址，目的为 A 端 DDR。计时、端点和可见性均不同。实验中的组尾额外使用 READ fence，不能将协议称为完全一致。

## 3　从 B131 源码定位真正的提交边界

源码为 [openEuler 24.03 LTS SP3 更新源](https://repo.openeuler.org/openEuler-24.03-LTS-SP3/update/source/Packages/?C=N&O=D) 的 `umdk-25.12.0-B131.oe2403sp3.src.rpm`，SHA-256 为 `f4d1bb4b86d8c63f0de21e3e2aa4156540e23265f8624a461b410f6afc3aaffd`。以下路径相对 `src/urma`。B089 对应行号与 bonding 机制详见[原顺序审阅](bw-order-audit.md)。DataSystem B089 与宿主 UMDK 版本分别核验。

| 层次 | B131 调用点 | 输入、输出与约束 |
|---|---|---|
| 转发 | `lib/urma/core/urma_dp_api.c:360`，`hw/udma/udma_u_jetty.c:478–490` | `urma_post_jetty_send_wr(jetty,wr,&bad_wr)` 选择 ops，再取该 Jetty 的私有 SQ |
| 编码 | `udma_u_jfs.c:621–667,875–1018` | 检查 opcode、SGE 和容量。`udma_set_sqe` 写 owner、TP、目标 EID 等。`udma_fill_read_sqe` 使用远端 `src.sge[0]`，遍历本地目的 SGE。单目的占一块，两个目的占两块。通过一个 WR 读取多个任意远端源仍不可行 |
| 批量提交 | `udma_u_jfs.c:1020–1056`，`udma_u_jfs.h:154–165` | 普通链原本就一次屏障并通常只更新一次 DB。单项空队列可能直接写 DWQE。`db_status` 或 `db_bypass` 可使门铃处于待处理状态。扩大一次发布量才能再减少 DB |
| 设备顺序 | `udma_u_common.h:296–297`，内核 `b348f069274e` 的 `udma_jfs.c:393,1447–1478`、`udma_jetty.c:189` | 用户态 provider 向设备发布前执行 `dmb st`，读 CQE 用 `dmb ld`。内核分别编码队列乱序许可、数据放置、栅栏、完成顺序、通知。内核发包函数不在每次用户态 post 的调用栈上 |
| 完成 | `urma_dp_api.c:250`，`udma_u_jfc.c:709–742,810` | CQE 的 entry_idx 可将 CI 推到有通知项，取 WRID 后再加一。能回收 SQ 空间，不会补造被省略的 CR。flush 和错误单独处理 |
| 可选控制接口 | `udma_u_ctl.c:1061–1119`，`udma_u_jetty.c:921–926` | 扩展 post 仍逐 WR 调用 `udma_u_post_one_wr`。设置 `db_bypass` 也不会预编码 WQE。依赖待发状态去拼接发布会改变出错后的回收约定，试验没有走该捷径 |

### 一条 SQ 上的准备、提交与回收

```mermaid
sequenceDiagram
    participant A as A 探针
    participant P as 私有 UDMA provider
    participant S as SQ
    participant B as B 注册区
    participant C as JFC
    A->>P: prepare(jetty, wr[], count)
    P->>P: udma_u_post_one_wr(shadow)
    P-->>A: plan[owner][offset]
    loop 单条 SQ 的一个发布批次
        A->>P: post(plan, offset, n, first_id)
        P->>S: memcpy(images) + wrid[] + PI
        P->>S: dmb st + udma_update_sq_db()
        S->>B: READ(src, len)
        B-->>S: payload → A 目的区
        S-->>C: CQE(entry_idx, status)
        A->>C: urma_poll_jfc()
        C-->>A: CR(status, local_id, user_ctx)
        A->>A: retire_group() / stream_completion()
    end
    A->>P: stats() + release() if PI == CI
```

`prepare()` 仅一次，在第一轮预热前调用。每个 SQ 的多个子批按固定次序排成计划，既不跨 SQ 投递也不跨子批合并。每个提交线程只处理自己的一组 SQ，逐队列进行补发和 poll。A、B 的注册区、导入段、Jetty、偏移和索引在整个计划内保持不变。任何变化必须先排空并重建。私有 provider 缓存的授权字段只在该进程的当前对象生命周期有效，不落盘、不跨会话保存。

## 4　同时改变三个因素时怎样复算

`L` 为每条逻辑链的 WR 数，`D` 为一次 post 的链数，`K` 为每个成功通知覆盖的链数。先把 `ceil(rows/L)` 条链按整链划分到 J 个 SQ。设某 SQ 的本子批包含 `q` 条链、`m` 个 WR。调用次数 `ceil(q/D)`，通知数为 `K=0 ? m : ceil(q/K)`。组末不足整组时仍须单独通知。总计先逐 SQ 求和，再乘 `burst × steps`。队列额度至少容得下该 SQ 最长的发布批次和完成组。只容得下一组时可能每次都排空。

| 单子批 8192×584 B，J=4，L=128 | D | K | 逻辑链 | 提交 | 预期成功 CR | 无独立状态的 WR |
|---|---:|---:|---:|---:|---:|---:|
| 全通知 | 1 | 0 | 64 | 64 | 8192 | 0 |
| 有序全通知 `--order-group 2` | 1 | 0 | 64 | 64 | 8192 | 0 |
| 对齐 KVAF 通知数 | 1 | 2 | 64 | 64 | 32 | 8160 |
| 组尾与合并提交 | 2 | 2 | 64 | 32 | 32 | 8160 |
| 深队列组 | 4 | 2 | 64 | 16 | 32 | 8160 |

每行始终一个 584 B READ，载荷 4,784,128 B，描述符 524,288 B。默认 `sq` 四个子批模板两种 owner 共 4 MiB，另有 WR、SGE、校验区和队列开销。若目标为 200 GB/s，模板复制本身约有 21.92 GB/s 读、21.92 GB/s 写和 2.74 GB/s WRID 写。这是指令访问量，缓存、写分配和设备取数决定实际 DRAM 流量。即使成功 CR 降到 1/256，也没有消除设备处理 8192 个离散地址的成本。

| 数据来源 | 正确解读 |
|---|---|
| `posts / lane_posts`，`submit_calls` | BW8 保留逻辑链计数。另记实际提交次数。只有模板路径经 provider 计数交叉核查后才报告 `timed_template_doorbells` |
| `wqe_stats` | 包含四次预热、正式测量、一次重新污染后复验。`prepared=rows×burst`，`wrs=prepared×(steps+5)`。要求 `posts=doorbells`，拒绝、推迟为零。`wraps` 按物理 SQ 环绕计。`encode_ns` 是建计划总时间，不进入稳态带宽 |
| `cqes / lane_cqes` | 应用从 provider 实收的成功 CR，协议错误即失败。未测量总线上的 CQE 原始写次数。`completed` 含组尾推断数，`inferred_wrs=wrs-cqes`，`per_wr_status=false` 时禁止宣称逐 WR 验收 |
| `series_GBps` 和 `cpu_ns_per_wr` | 全部正式载荷除以最早至最晚签发时间。CPU 为签发线程累计时间，不能当作每条的墙钟时延。连续模式没有单窗 p99 |
| `wrs_per_submit`、`wrs_per_cr`、`series_million_cr_per_second` | 分开核实提交合并与通知降频。`poll` 一次可返回多个 CR，不能把一次 poll 当成一个 CQE |

## 5　正确性、性能归因和工程应用

- **正确性。** 每个 SQ 独立检查 JFC、local_id、状态、队列身份、代际、组首尾和在途边界。`--order-group K` 和 `--cqe-group K` 的顺序位相同，普通项 RELAX，组尾 STRONG，多项组尾加 fence，组内各项 comp_order=1。普通模式允许不同顺序的成功 CR。错误前缀、未知前缀、意外 CR、超时或错代均使本次失败，禁止重用失败会话。首轮预热、计时末端、重新污染后再传的内容和保护字节都必须正确。重复地址的中间错误可能被后续覆盖，只有逐窗校验能提供逐窗数据证据。
- **如何比较。** 对同一私有库和轨迹，先比较普通提交和模板逐项通知，再单独改变 D。有序全通知对组尾衡量通知收益，普通全通知对有序全通知衡量排序代价。分别做 stock 与私有库未启用模板的对照，识别编译配置和保护逻辑的影响。`encode_ns / 每轮节省的墙钟 ns` 给出收回准备成本所需重复次数，仅在分母为正时有意义。
- **如何继续定位。** 如果模板降低指令数但吞吐不动，检查实际 CPU 服务时间、队列断流和逐口字节。保持队列不变，比较小热集、随机页与大跨度，A 目的和 B 源分别改页型。仅凭 CPU dTLB 或 HugeTLB 不能判定 UDMA TLB miss。用 UMMU/设备计数、重试、同窗大包和多口扩展性进一步区分。对齐页型、访问分布、每路在途与 CPU 后，若仍有平台期，只能给出该配置观察值，设备上限需独立证据。
- **能回到框架的部分。** 普通 WR 合链、每 SQ 独立服务、可复用地址段的计划缓存，以及按真实 miss 决定队列负载都可以用普通 API 评估。固定 WQE 镜像携带旧地址、目标和权限，不能直接用于动态缺行、CoW、撤销或重连。DS 的 BALANCE 还可能分流和重发。未取得未通知项失败传播及设备排空的保证前，生产维持逐项完成。

## 6　版本和本地验证

BW5 对照源码沿用原始六文件哈希，新增与 B131 SRPM 对应的 perftest 文件校验。B131 使用 TCP 管理通道，单独创建、清空和释放每条发送队列的 JFC。B131 `perftest_parameters.c:892–894,1028–1035` 将旧 `--single_path` 解释为 bond 层次 PORT，旧 `--aggr_mode` 也只是 bond 模式别名。裸口独占检查还必须验证设备、CTP、RM、multi_path=0、乱序关闭、各 JFC/Jetty 独立。bond 使用 `BONDP_USER_CTL_SET_BONDING_MODE` 和实际成员查询，不能用一个旧标志判断是否均衡。

- B089 和 B131 源码分别交叉编译，两种 B089 头文件配置、B089 前端配 B131 已安装头和运行库、原生 B131 前端都完成 ARM64 链接。QEMU 双端 18 组通过配置解析并停在无设备处。B131 私有 provider 在同版 liburma 下完成动态加载检查，加载前 `ENOENT`，初始化后返回 0。
- 真正的 provider 编码器在 QEMU 普通内存队列中与模板逐项比对。每版三种通知策略共 29,952 个 READ、117 次模拟门铃。C 双端 mock 覆盖常规与组尾、模板、非整组、失败和跨轮。70 组额外 CPU 合成输出经过 Python 复算，硬件结果入口先拒绝 mock。两个 SDK 测试环境各跑 133 项回归。
- 开发机不含可用 UB、UDMA、GPU。现场仅测 DataSystem B089。端口可达、四口并发、DB 写入硬件的实际代价、排序及错误传播、p99 和带宽均待双机验证。
