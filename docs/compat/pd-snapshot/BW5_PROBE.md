# BW5 / BW6 / BW7 / BW8　原生 URMA 离散行基准

## BW8 独占 SQ

按[现场步骤 2I](../native-read/field.md)执行。[端口核验](../native-read/bw8-ports.md)通过双端逐口字节确认分流。[发送与完成](../native-read/bw8-design.md)列出各统计口径。仅在匹配的[私有 provider](../native-read/bw8-provider.md)中启用预构造。

- `bw6_matrix.py --case sq` 限裸 UDMA CTP、RM、固定单源单目的 READ、独立 JFC，自动使用 `--exclusive --stream`。两端同版，先 B 再 A。
- `--db-group D` 让每条 SQ 的 D 条逻辑链共用一次提交。普通 API 预连 next，模板组一次写入 SQ。逻辑链数 posts 与实际调用 submit_calls 分列。不得用普通 API 调用次数冒充物理门铃数。
- `--order-group K` 和 `--cqe-group K` 互斥。前者有序逐项通知，后者只请求每 K 链的组尾成功通知。参数按每 SQ、每子批计算。后者没有逐项状态。
- `--private-provider` 测同版私有库的普通路径，`--wqe-replay` 隐含前者。仅 A 的本地配置增加 bw8_provider 目录。B 不装。未命中预编码入口会拒收。用于固定数据合成实验，禁止用于生产。
- `bw7_abba.py` 新增 wqe_replay、order_group、notification、db_group 等配对因素。notification 要求同样的 K，只切换有序逐项与组尾。BW8 保留对 BW5–7 旧格式的离线复算。

## BW7 连续发流

先读 [KVAF 小包证据](../native-read/bw7-kvaf.md)、[BW7 指标说明](../native-read/bw7-design.md) 和[执行步骤 2H](../native-read/field.md)。两端须使用同版程序。后文按 BW5/BW6 说明逐窗模式。

- 用 bw6_matrix.py 的 roll-control 作逐窗排空对照，roll 为不等窗尾的持续模式。--stream 自动启用 replay 和 reuse，要求 burst、steps 均不小于 2。--issuers 指独立轮转线程数，必须整除 --jettys，非默认值仅限持续模式。4 SQ 上取 1、2、4 做控制。进程内按完整链切分，多个 --paths 实例各自完成整个任务。高并发时先用 --plan-only 核对每机注册总量和每条队列的深度。
- SPARSE_STREAM 只有一个定时区间，逐项检查 WR 身份、代际、完成状态与槽位。最终目的检查和再次重传检查均须通过。没有逐窗 p99。bw6_evidence.py 同时核实每路、全体交集和跨轮进度。bw7_abba.py 检查单因素。动态 top-k 和每窗字节正确性用默认模式。
- --source-seed、--source-slots、--source-stride 用于合成地址。--source-reg-mib 仅在 B 上对固定计划加大注册长度。--memory 报首计划去重页数和实际宿主页型。--source-huge-mib、--dest-huge-mib 指定两端已有的页型。核对 MMU 和 UMMU 证据。不要把总表容量当作每轮真实访问量。
- HS_BUILD_PROVIDER=1 只用于已核实安装头与库的独立诊断。--dispatch provider 要求裸设备、回放、无 provider-perf。默认构建不读私有 ops。不要混用旧二进制。生产 DS 继续调用公开接口。

## 可归因的测量边界

数据始终从 B 到 A。每个实例使用 1、2、4 或 8 对 RM Jetty。默认每个签发线程独占一条本端发送队列和对应的完成队列，在额度允许时连续提交，随后批量 poll 并立即补充空出的在途额度。一次窗口有 HS_BURST 个逻辑批，链在批内截断，批间无需等 CQE 清空。目的区彼此独立，所有 WR 逐项完成并做可见性屏障后才复用。默认每窗校验目的区，BW6 回放单独核验最终状态。同设备多 SQ 使用一个进程和一批数据。显式跨裸口实验使用多个固定核的独立实例。此探针不涉及 DS、Python 调用、元数据、真实远端对象碎片、RPC 和 CUDA。

- READ 由 A 发起，B 持有预注册源。每 WR 远端源连续，A 可用两个目的 SGE 将 584 B 拆成 576 B 和 8 B。普通精确模式一行一个 WR。
- WRITE 由 B 发起，A 持有预注册目的窗口。每 WR 汇集若干个本地源 SGE 后写入一个连续远端范围，尾组可不满。B 预先知道缺行列表。该成绩只测已知计划下的数据传输，真实服务还须测 A→B 的请求和 B→A 的完成确认。
- 主机发出链表的 post 次数、物理门铃次数、用户收到的完成记录数须分别解释。探针对每个 WR 请求一条完成。HS_POLL 增大只改变一次索取的记录数。未测得真实物理 CQE 时，cqes 表示 API 返回的有效完成记录。链尾通知仅在独立的顺序语义探针做正确性验证。
- B089 的 lib/urma/core/urma_dp_api.c 中 urma_post_jetty_send_wr 和 urma_poll_jfc 分发到 provider。hw/udma/udma_u_jetty.c 的 udma_u_post_jetty_send_wr 调用 udma_u_post_sq_wr，hw/udma/udma_u_jfs.c 的 udma_fill_read_sqe 遍历目的 SGE，udma_fill_write_sqe 遍历源 SGE。hw/udma/udma_u_jfc.c 的 udma_u_poll_jfc 选择性加锁，解析完成项并更新 CQ 消费位置。
- B089 的 lib/urma/bond/bondp_datapath.c 集中处理选路、参数转换和完成映射。bondp_poll_jfc 从上次返回的下一个设备开始轮询，每个成员每轮最多返回 URMA_UBAGG_MAX_CR_CNT_PER_DEV 定义的 16 项。单设备下把 HS_POLL 从 16 提到 64 未必能多取。bondp_types.h 的 is_single_dev_mode 只在 STANDALONE 成立。此时 bondp_post_jetty_send_wr 使用 bondp_post_send_wr_no_store，整链调用一次 schedule_send，复制并转换每项后一次送给底层。BALANCE 和 ACTIVE_BACKUP 逐 WR 获取 send_lock 并执行 bondp_post_send_wr_and_store。应用 post 次数相同也可能出现完全不同的底层调用次数。单口、bond 和并发独立裸口要分组实测。

## 双端构建和调用

在两个专用实例先分别进入对应版本的 docs/compat/pd-snapshot。使用准备好的 B089 perftest 源码与现场已安装的配套库、头文件和 provider。输出目录须尚未创建。编译脚本检查 6 个原生 perftest 文件的哈希，在输出目录单独生成 sparse_resources.c，按单远端 SGE 设置资源维度，并允许仅对此探针在初始化时指定 BALANCE 层次。现场原始源码与系统设置保持不变。

```bash
set -euo pipefail
umask 077
# 现场已装 UMDK 头文件与 B089 源码不同，指定与已装 liburma 配套的目录。
export URMA_INSTALLED_INCLUDE="${LOCAL_URMA_HEADERS:?}"
bash build_urma_tail_probe.sh "${UMDK_B089_SRC:?}" "${RUN:?}/probes"
export PROBE="$RUN/probes/urma_sparse_probe"
ldd "$PROBE"
```

BW5 现场使用 B131 库。B089 的头文件与该环境有差异，曾出现 CTP priority 自动选择 1 后导入 Jetty 失败。现场同时切换了头文件并指定 priority=0，不能仅凭这次恢复判断哪个改动起效。构建脚本优先查找 URMA_INSTALLED_INCLUDE，目录不存在或缺少 urma_api.h、urma_types.h 时退出，并记录两个文件的哈希。使用与 B089 源码相符的库时可不设置该变量。双端保留编译器、动态库、二进制、头文件哈希和实际 SPARSE_CONFIG。原生 perftest_parameters.c 已支持 `--priority 0` 至 `--priority 15`，未指定时由设备与 TP 类型决定。复现前述现场 CTP 配置用 `--priority 0`，新拓扑先核对可用的优先级。两个版本的可执行文件不混用。BW6 握手携带回放及退避参数，不能与 BW5 二进制配对。

建议用同目录 bw5_native.py 编排并核对日志。手工单实例等价示例如下。先在服务端运行，随后在签发端执行同一段。两端按各自设备填写 DEV、EID_IDX、CPU，使用相同的受控空闲控制端口 PORT、唯一试验号 TRIAL 及形状。ROLE 取 server 或 issuer，服务端可选 BIND_HOST，签发端设置 SERVER_HOST。READ 服务端是 B，WRITE 服务端是 A。多实例每对使用互不冲突的端口和试验号。

```bash
set -euo pipefail
unset HS_LEVEL HS_MIN_ACTIVE HS_START_NS HS_CPUS HS_PROVIDER_PERF HS_PERF_CTL_FD HS_PERF_ACK_FD
export HS_REPLAY=0 HS_BACKOFF=0
export HS_JETTYS=1
export HS_TRIAL="${TRIAL:?}" HS_ROWS=8192 HS_REQUESTS=1 HS_PAGES=2048 HS_BYTES=584
export HS_PATTERN=2 HS_SCATTER=1 HS_GAP=0 HS_GROUP=1 HS_SPLIT=0
export HS_BURST=8 HS_REUSE=1 HS_STEPS=64 HS_DEPTH=512 HS_POLL=16 HS_TRACE=0 HS_WINDOWS=1
op=read_bw
route=(--ctp --single_path)
sge=$(( HS_GROUP > HS_SPLIT+1 ? HS_GROUP : HS_SPLIT+1 ))
cmd=("${PROBE:?}" "$op" -d "${DEV:?}" --eid_idx "${EID_IDX:?}" -s 109051904
     -n 4096 -p 0 -l 32 -Q 1 -J "$HS_JETTYS" -T 1024 -C 4096 --sge_num "$sge" -P "${PORT:?}" "${route[@]}")
if [[ -n ${PRIORITY:-} ]]; then cmd+=(--priority "$PRIORITY"); fi
if [[ "${ROLE:?}" == issuer ]]; then
    cmd+=(-S "${SERVER_HOST:?}")
    if [[ -n ${START_UNIX_SECONDS:-} ]]; then export HS_START_NS="${START_UNIX_SECONDS}000000000"; fi
else
    test "$ROLE" = server
    if [[ -n ${BIND_HOST:-} ]]; then cmd+=(--bind_ip "$BIND_HOST"); fi
fi
timeout 240 taskset -c "${CPU:?}" "${cmd[@]}"
```

每次改参数后重建 cmd 数组并新建进程。先单独测试 READ 的 4×64 和 1×8192，设 HS_BURST=1、HS_REUSE=0。再增加在途、批数和并发。下表仅列相对上述示例的修改。

| 实验 | 设置 | 应验证 |
|---|---|---|
| 4×64 | HS_ROWS=256、HS_REQUESTS=4、HS_PAGES=128、HS_BURST=1 | 每窗 149504 B，256 WR。按请求顺序、父键首次出现顺序、父内偏移生成 |
| RAW 与已排好序 | HS_PATTERN=1 或 2 | 一样的地址集合，1 按输入顺序，2 按 DS 排序。8192 行单批 4784128 B、8192 WR |
| 受限合并 | 只允许示例的 8192 行单请求、2048 页、已排序、单目的 READ，HS_GAP=584 | 同页跳一行，每批 4224 WR、7101440 B、4784128 有效 B。所有额外读取字节也校验 |
| 双目的 | HS_SPLIT=1，HS_GAP=0 | READ 的 --sge_num=2，完整核验两个平面 |
| 聚合写 | op=write_bw，HS_GROUP 取 1、2、4、8、13，HS_SPLIT=0、HS_GAP=0 | 每批 WR=ceil(行数/组长)，每批最后一组独立截断，另试 745 行 |
| 连续及离散对照 | HS_PATTERN=0、HS_REQUESTS=1，取消 HS_PAGES。HS_SCATTER=0 为连续行，1 为按 64 B 补齐行步长后做奇数乘法置换 | 对比 1×434496、24×18104、744×584。每行仍是一条 READ。基准不含源端打包时间 |
| 裸设备与 bond | RTP 仅 --single_path，CTP 使用 --ctp --single_path。bond 选实际 bonding_dev_*，改 route=(--ctp --aggr_mode balance)，两端加 HS_LEVEL=iodie 或 port，HS_MIN_ACTIVE 按目标设 1、2 或 4 | 对真实共享 JFR 执行 BONDP_USER_CTL_QUERY_PORT，成员数量不达标立即退出。另采双端每个物理口字节，active_count 不能替代物理计数 |
| 提交与完成 | -l 取 1、8、16、32、64、128、256。HS_POLL 取 1、8、16、32、64。HS_DEPTH 从 128、512 到设备实际允许值，配套调整 -T、-C 和 -n | 先固定 CPU 和总在途量，再放宽上限。独占单线程额外对照 -L，禁止共享队列无锁访问 |
| 固定工作集与轮换 | HS_REUSE=1 每窗复用已构建的同一组地址，0 按窗口和批序旋转。两者都刷新 WR 代际、污染目的区并全量复核 | 正式试验关闭 HS_TRACE。诊断组开启 HS_TRACE=1，另报采样扰动 |

## BW6 持续回放与逐窗验证

BW5 同一裸口多进程的全部活跃时间占比仅 0.02–0.34，双裸口一次达到 0.84。逐窗填充和核验会让不同进程交替停发。在这些结果上直接计算端口上限，会混入负载生成器的空档。BW6 保留原始逐窗验证，同时增加只用于压力测试的固定计划回放。两种模式须独立报告，采用相同布局、地址集合、CPU、队列、链长和有效总字节进行配对。

| 阶段 | 默认逐窗验证 | `--replay` 持续回放 |
|---|---|---|
| 准备 | 可按窗更换地址，也可 `--reuse` 固定 | 强制 `--reuse` 固定本次试验的地址和 SGE 计划 |
| 预热 | 4 窗，逐字节核验 | 相同 |
| 正式计时前 | 第一窗已备妥 | 覆盖整组目的区域，写入期望数据的逐字节反码及保护区，WRITE 双端同步一次 |
| 每窗提交 | 主线程刷新代际，完成后核验全部字节 | 每路在发链前刷新本链代际。每 WR 都检查状态、代际、所属队列、已发序号与重复完成。所有队列排空、屏障完成后复用目的区域 |
| WRITE 窗间交互 | 等待到达确认和对端重新就绪 | 连续写同一批专用目的区，计时段内无控制消息。对端不消费中间结果 |
| 计时停止 | 最后一窗本端工作完成 | 最后一窗排空。此后停止诊断计数，WRITE 通知 A 可见 |
| 计时后核验 | 最终双端确认 | A 核验整组最终内容和保护区，再次填反码并加一个全新的代际重传、核验、双端确认 |

回放在每个窗边界都排空。需要连续保持在途量时增大 `--burst`，一次窗内提交多批，不在批边界等待。合并区间时每批独立校验所有额外字节。后一次传输可能覆盖前一次的错误，回放仅证明完成记录和最终内容符合预期，不能当作逐次内容正确性结果。预热和额外复核均不计入正式 WR、字节、延迟分位数及 provider 调用量。

下列变量替换前面的手工示例，两端保持一致。Python 命令使用 `--steps 512 --burst 8 --reuse` 做逐窗对照，另起一组新增 `--replay`。正式组关闭 trace 与采样。高并发时先测内存占用和单次耗时，再按比例选取窗数，并为每组使用新的试验号及空输出目录。

```bash
export HS_REPLAY=1 HS_REUSE=1 HS_STEPS=512 HS_BURST=8 HS_BACKOFF=0
```

1. 先在每个已确认可达的裸口跑一组完整验证，分别检查 READ、双目的 READ 及每种聚合 WRITE，随后再测对应回放。单个 8192×584 B 精确 READ 批次为 4,784,128 B。512 窗、每窗 8 批合计 33,554,432 WR 和 19,595,788,288 B。WRITE 的分组只改变 WR 数。小形状增大 burst 时须重算工作区，不能直接沿用此例。
2. 单口固定总在途和总字节，对比 1/2/4/8 SQ、多进程同口、两个裸口各一进程，随后放宽总在途再次对照。按同机单调时钟检查每流起止、窗口并集、所有流共同活跃时长及其占整段比例。使用 `series_GBps` 和 `series_million_wrs_per_second` 比较从最早开始到最晚完成的持续速率。另报 `duty`、`all_active_fraction`、`all_active_series_fraction` 和每流速率。交集短或流量明显偏斜时先调分流和同步，不能相加各流独立活跃带宽。
3. 固定端口和核后，交替测试 `--backoff 0/4/16/64`。第二次连续空 poll 开始执行 1、2、4…条 CPU 提示指令，最多为设置值，收到完成立即复位。Arm 使用 YIELD，不主动调用调度器。比较空轮询占比、每 WR 的 CPU 时间、吞吐和尾延迟。退避可能让提交过晚，默认关闭。
4. 每次变更队列、端口、优先级和读写形状后重做完整验证。通过两个主机各物理端口的计数差分确认实际链路。回放复用固定工作集，会改变缓存和地址翻译命中。按不同工作集单独绘图，不能把回放速率解释为 DS 端到端吞吐。

### 单进程、同批次多发送队列

双端在前面手工示例的 `cmd=(...)` 之前增加以下配置。将签发端的 CPU 列表替换为同一 NUMA 节点内可用的物理核。保留服务端原有单核。READ 由 A 指定列表，WRITE 由 B 指定列表。

```bash
export HS_JETTYS=4 HS_DEPTH=512 HS_POLL=32 HS_BURST=1
if [[ $ROLE == issuer ]]; then
    export HS_CPUS="${DISTINCT_PHYSICAL_CPUS:?}"
    CPU=$HS_CPUS
fi
```

`-J` 与 HS_JETTYS 必须相同。签发端使用 N 个长期存活的线程，主线程负责队列 0，其余线程在 4 个预热窗前建立。每窗使用 pthread_barrier_wait 同步发起和汇合。线程独占 SQ、发送 JFC、完成位图与样本，使用各自的 import_tjetty。两端各注册一块共享存储区，全局计划按每批的完整链分片。N 路不会把数据量乘 N。read 和 write 目的区域均不重叠。只有所有线程逐条校验完成记录后才复用目标区。默认还逐窗核验目标内容。

- 固定每批 WR 数 W、链长 L、总在途 D。C=ceil(W/L)。第 i 路负责链区间 [floor(i×C/N), floor((i+1)×C/N))，最后一条链截断到 W。要求 C≥N，D 能整除 N 且 D/N≥L。一次窗口可以连续提交多个批次，同一 SQ 连续补充额度，无需逐批等待其他 SQ。每个完成按窗口代际、SQ 编号、已发出的本地序号、Jetty ID 与去重位图校验。一条 SQ 失败时整个实例退出，不复用不确定的内存。
- 固定 8192 行、链长 32、总在途 512 时，1/2/4/8 路分别每路承担 8192/4096/2048/1024 WR，拥有 512/256/128/64 在途额度。另做每路固定深度的对照，分别判断增加线程和放宽总在途的作用。聚合 WRITE 的 WR 数较少，先确认链数足够，例如 8192 行、13 源 SGE、链长 32 有 20 条链。另选 4×64 短批评估派发与汇合是否掩盖并行收益。
- B089 原 perftest 的 BW 模式复用 JFC[0]。生成的 sparse_resources.c 仅给本探针关闭该复用，按相同数量销毁独立 JFC，并固定共享工作区大小。禁止 --seg_pre_jetty。启动时核验每路 JFS→JFC 关联、队列身份及可用深度。JFR 可以按原配置共享，数据面不投递接收 WR。原始 perftest 和顺序语义探针不受影响。Jetty 数量不能证明使用了不同的物理端口或独立的 TP。
- 分别比较同一裸口、同一 bond 的 STANDALONE、BALANCE 与显式多裸口。多实例要统一总字节和总在途，并用同机时间轴核算重叠。对照派发延迟、CPU、上下文切换和物理端口计数，才能判断是提交线程、负载均衡、工作集还是链路限制。

### 同一 bond 的 STANDALONE 对照

在两端保持同一 bond、EID、CPU、链长、轮询批量及队列深度。将前面手工命令中的 route 数组替换成下面两行，使用新 TRIAL。不要附加 --single_path。B089 的 perftest_parameters.c 允许 --ctp 与 --aggr_mode standalone 搭配。确认双端 SPARSE_CONFIG、SPARSE_RESULT 与 SPARSE_RECEIVER 的 bond_mode 为 standalone、level 为 iodie，双方 JFR 查询均通过。再按相同形状跑 balance 的 iodie 和 port。

```bash
route=(--ctp --aggr_mode standalone)
export HS_LEVEL=iodie HS_MIN_ACTIVE=1
```

bondp_api.c 为 STANDALONE 找到第一对连通路径后停止，bondp_datapath_schedule.c 使用其第一个 active 索引。探针会检查双方模式一致并输出真实共享 JFR 的 enabled_ports 与 active_ports。该计数是可用成员信息，不能证明独占某个物理口。只有两端物理口计数证实同一条路径时，才可将裸口与 STANDALONE 作同路对照。用链长 1 和 32 的同负载测试、底层 post 调用量和锁热点验证拆链开销。若 BALANCE 实际使用更多物理口，另列其吞吐与 CPU 成本，不能直接将两种模式的时延差归给拆链。未成功建连、查询端口或配对子项的实验只保留原因。

容量与计数的限制如下。

- HS_ROWS 为每批全部请求行数，HS_BURST 为连续提交的批数。最多 65536 行/批、64 批/窗，总计不超过 262144 行。HS_PATTERN=1/2 要求每请求行数相同、584 B/行、每请求页数为 64 至 4096 的 2 次幂。各请求独占从 0 编号的合成页，HS_BURST 中的批共用同一个源池。每个进程使用一条控制连接和一块连续注册区，与多个 DS 对象的工作集和连接关系不同。
- -s 为单侧工作区容量，须整除 --sge_num。原生 perftest 的分配通常为对齐后两倍。容量须同时满足源侧请求数×页数×64×584，和接收侧每批实际字节加 128 B 保护区再乘批数。另留内存供 WR、SGE、源数据副本与期望内容。4096 页单请求可用 -s 218103808。多实例先核算内存、锁页和 NUMA。
- HS_DEPTH 以 WR 为单位，每路预算 HS_DEPTH/HS_JETTYS 须大于等于链长且不超过每路真实 JFS/JFC 深度。B089 perftest 在 cfg.jfs_depth>cfg.iters 时会向下调整，-n 应不小于 -T 并为 -l 的倍数。探针限制 -n 不超过 16384，-l 不超过 256，HS_DEPTH 不超过 15000。它们是软件限制。HS_STEPS 覆盖正式窗数 1–4096，不设置时取 -n，另预热 4 窗。
- HS_START_NS 是签发端未来至多 300 秒的 Unix 纳秒时间，在首个正式窗准备好之后等待，迟到即失败。控制端超时须覆盖等待、构建和全量验证。单窗 5 秒检查只对活跃提交和轮询生效。各实例以共同起点启动后仍可能失去重叠。用 HS_WINDOWS=1 保留全部窗口，按同机单调时钟的并集和交集报告并发。跨机器只能借助校准过的墙钟和误差范围对齐。HS_TRIAL 为双方匹配的无符号 32 位整数，默认 0，正式测量须显式设置。

## UMDK 分层计数

在独立诊断组用 bw5_native.py --provider-perf，或仅在签发端设置 HS_PROVIDER_PERF=1。四窗预热完毕后开始，在正式计时结束时停止。回放的额外复核不计入，线程池在读取报告后退出。程序用弱符号查找 B089 的 urma_start_perf、urma_stop_perf 与 urma_get_perf_info，库缺失时显式失败。脚本按层检查 UB 与 BOND 的提交和轮询统计。每路每窗结束时还有一次检查残留项的 poll，poll_coverage 分母包含该调用。post_coverage 与 poll_coverage 应接近 1，偏离时先说明漏采与额外调用。子提交比例不代表门铃次数。诊断时钟会改变性能，不纳入正式配对。

使用 `bw5_native.py --perf stat`、`--perf record`、`--perf cache` 或 `--perf spe` 时，签发进程通过 HS_PERF_CTL_FD、HS_PERF_ACK_FD 与 perf 的 `--control fd:` 接口配合。两者必须同时提供且互异，仅在签发端使用。预热和定时等待完成后发 enable，收到 ack 后开始正式计时。停止计时后立即发 disable，每条命令连同确认最多等待 5 秒。控制失败或缺少确认则整次结果作废。诊断组不与 provider-perf 或 trace 同开。检查 `perf_control=1`、perf 输出中的事件运行比例和样本量，不要把整个进程的初始化、填充与核验热点归给 URMA 热路径。

## 输出和校验

每端必须以零退出，分别出现一次 SPARSE_CLOSED，不能存在 SPARSE_FAILURE。保留 SPARSE_CONFIG 和程序哈希。服务端输出 SPARSE_RECEIVER，READ 对端为 source，WRITE 对端为 destination 且报告其校验耗时。签发端在最终对端确认后输出 SPARSE_RESULT。仅接收签发端 backend=urma、trial 和模式匹配且双端 final_verified=true 的硬件结果。逐窗验证须 verified=true，持续回放须 verified=false。cpu_mock 仅用于时序和内容自检。

| JSON 字段 | 边界和解释 |
|---|---|
| SPARSE_WINDOW.lanes | 仅 --trace。数组下标为 SQ 序号。entry、last_post、first_cr、last_cr、exit 为相对窗口 start_ns 的 ns 偏移。first_cr 和 last_cr 是 CPU 轮询返回的时间，不能当作设备收到请求的时刻。cpu_ns、peak、polls、empty、wrs 记录窗口内各线程 CPU、在途高水位、轮询、空轮询及完成量。离线校验各 SQ 的区间、交集、WR、轮询与 CPU 总数 |
| replay、verified、verified_steps、warmup_steps、final_verified、postflight_steps | 双端共同验证范围。默认正式逐窗验证数等于 steps，回放正式逐窗验证数为 0。回放额外复核 1 次。仅在正式窗逐一核验字节时 verified=true |
| final_verify_ns、postflight_verify_ns | 仅回放 A 侧记录计时后的最终状态核验与重新污染后核验时间。WRITE 在 SPARSE_RECEIVER，READ 在 SPARSE_RESULT |
| stamp_ns、backoff_ns、backoff_events、backoff、perf_control | trace 模式分别计量回放发链前刷新代际和空轮询退避时间。退避触发次数、退避上限及是否使用 perf 计时控制可独立读取 |
| SPARSE_WINDOW 的 index、start_ns、elapsed_ns、wrs、posts、bytes、useful_bytes | 从 0 编号的每窗，start_ns 为签发机 CLOCK_MONOTONIC 绝对值。elapsed_ns 包括连续投递、轮询、完成检查和内存屏障 |
| SPARSE_RESULT 的 bytes、useful_bytes、wrs、posts、completed、cqes | 正式窗总量。wrs=completed=cqes。posts=steps×burst×ceil(单批 WR/链长)，不等于硬件门铃次数 |
| active_ns、issuer_cpu_ns、p50_ns、p99_ns、GBps、useful_GBps、million_wrs_per_second | 累计活跃时间、对应线程 CPU、单窗时延分位数、实际与有效字节除以活跃 ns，以及 1000×wrs/active_ns。burst>1 时不能将单窗 p99 当作请求 p99 |
| begin_wall_ns、end_wall_ns、begin_monotonic_ns、end_monotonic_ns、series_ns、verified_series_ns | 首个正式窗已备妥、开始提交前至本地主循环结束，含后续准备和间隔。回放仅计正式传输窗及其间隔。verified_series_ns 还计最终确认、回放后验证与额外一次复核，以及启用诊断时的停止确认。series_GBps 和 useful_series_GBps 的分母是 series_ns |
| prepare_ns、verify_ns、sync_ns | 全部正式窗本端准备、核验和控制同步，含第一窗准备及其就绪同步，不能直接相加还原 series_ns。WRITE 对端核验见 SPARSE_RECEIVER。回放时逐窗三项均为零，第一次填充与最终检查在正式段之外 |
| post_ns、poll_ns、reap_ns、polls、empty_polls、max_polled、peak、out_of_order | 前三项仅在 HS_TRACE=1 记录。分别包括 URMA post 调用、poll 调用、返回检查及软件记账。其余为轮询次数、空轮询、最大一次取回数量、各路在途 WR 峰值之和的窗间最大值（并发峰值上界），以及返回序号与提交序号不同的记录数 |
| jettys、lane_depth、lane_wrs、lane_posts | 每进程的 SQ 数、每路在途额度、各路正式窗累计的 WR 和提交次数。jfs_depth、jfc_depth 都是单路值。SPARSE_RECEIVER 也报告 jettys |
| all_lanes_ns、overlap_windows、dispatch_ns | 每窗所有线程从开始投递至排空的时间区间交集、交集非空的窗数、整窗时长减去最早线程起至最晚线程结束的跨度。单路的交集等于活跃时长。多路的 active_ns 包含每窗两端同步。交集反映软件提交区间重叠，不证明设备同时发包 |
| 多路 CPU 与计时 | issuer_cpu_ns 是各线程传输循环 CPU 之和，不含屏障和计划生成。post_ns、poll_ns、reap_ns 也是逐线程之和，可以超过 active_ns。单独用 perf stat 对照整个签发进程的 CPU 开销 |
| bond_mode、level、enabled_ports、active_ports、lock_free、jfs_depth、jfc_depth | 受理的 bond 模式和层级、JFR 成员计数、JFS 锁配置和实际队列深度。不能据此推断物理口吞吐 |

每个接收区先填入期望值的逐字节反码，各批两端各留 64 B 保护区。未确认的部分提交、错误、重复、跨代或异队列完成、缺失内容、保护区改变都会终止实例，不能用该轮支持性能结论。构建时会运行内存传输和乱序 CQ 模拟，并用两个进程、共享内存和 socketpair 运行实际双方的就绪及完成握手，覆盖试验号错配、漏写、跨 SQ 误投、错误深度及不完整分组。开发机已通过 B089 AArch64 交叉链接与命令解析。CPU 模拟覆盖回放期间旧代完成、最终保护区破坏、额外复核丢写、控制管道错误及双端模式不匹配。B131 实际头文件、设备与持续速率仍需现场复测。
