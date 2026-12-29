# BW13 裸 READ 对照　同一签发线程的多条 SQ 可以共用一个完成队列吗

优先检验同进程内 4 条 SQ、2 个签发线程、2 个发送 JFC 是否优于同形状的 4 个独立发送 JFC。结果按设备、调度算法、通知策略分别解释。只有 `each` 逐项完成可作为接入 DataSystem 的候选。`tail` 只在专用合成流量中量化通知成本和风险。

## BW10 的证据缺口

- [原始结果复核](bw13-results.md)中的光侧 584 B 双组逐项和组尾分别为 24.253、20.345 GB/s，Pull 为 16.38、20.66 GB/s。两种调度的变化方向相反，不能把 CQE 数当因果解释。电侧只保留部分结果表，不能由试次号还原实际信号位。
- 电侧 `electric-bw10.log` 第 679 行、光侧 `optical-bw10.log` 第 351 行的 JFC 深度扫描只变更队列容量。旧版 `build_urma_tail_probe.sh` 删除了 `perftest_resources.c` 中多队列复用 `ctx->jfc_s[0]` 的分支。`urma_sparse_probe.c` 又检查每条 SQ 的指针互异。因此旧测没有“同一 JFC 消费多 SQ”的对照。未经修改的 `urma_perftest` BW 模式在 B089 第 355–363 行复用发送和接收 JFC。两套程序的数据布局、完成策略、计时方式也不同。
- 光侧归档的 `u0,u2` 双设备每进程 4 SQ、2 线程约 71 GB/s 来自 `scale-base-each-t2`。这组可用于检查环境变化。BW13 只在具有明确组边界的 AIV 和 Pull 中比较 JFC。将 base 切为 AIV 后须重建独立 JFC 基线。
- 旧版调度在计时后再次运行内容复验，会覆盖 `issuer_cpu_ns_list`，导致它与计时段 `issuer_cpu_ns` 不一致。BW13 只在计时流入口 `step==WARM` 保存每个线程的 CPU 时间。逐批模式仍逐窗计时。不要在新探针叠加现场 `adapt-issuer-cpu.patch`。

## 队列和完成语义

`build_urma_tail_probe.sh` 在校验过的 B089/B131 资源源码副本中替换一处 `jetty_cfg.jfs_cfg.jfc` 赋值。每条 Jetty 仍分配一对发送、接收 JFC，创建和销毁次数不变。共享模式保留未绑定的发送 JFC 作为对照，内存占用并未减少。接收端配置与原探针相同。

| 4 SQ、2 线程 | 线程 0 的 SQ / 发送 JFC | 线程 1 的 SQ / 发送 JFC | 每个活跃发送 JFC 的最大未回收 WR |
|---|---|---|---|
| `private` | 0→0，2→2 | 1→1，3→3 | `depth / 4` |
| `shared` | 0→0，2→0 | 1→1，3→1 | `depth / 2` |

两种模式使用同一系统 provider。`private` 指每 SQ 一个发送 JFC，不能与 BW8 的私有 provider 混用。`--shared-jfc` 要求每线程管理至少两条独占 SQ，原生非 bonding 的 CTP、RM、单源单目的 READ，有序逐项或组尾。拒绝多路径、乱序完成、模板、WRITE、通用环和跨线程抢同一 JFC。能力检查同时保留每 SQ 预算和每发送 JFC 预算，按所有已分配的收发 JFC 计数；即便只开组尾，仍按全部在途 WR 预留异常完成空间。两端必须使用本轮程序，运行时复核实际绑定关系、深度与握手。

1. `bw10_issue` 按 `rank % issuers` 分配 SQ。AIV 每链 128 WR，两组在途，Pull 每链 32 WR，发一波等一波。`bw10_post` 写入 `user_ctx = ((generation * 8 + rank) << 32) + offset`。`each` 与 `tail` 保持相同 fence 和组边界。
2. 独立模式每条 SQ 单独 poll。共享模式 `bw13_wait` 由唯一签发线程 poll，按 `user_ctx` 提取 SQ，验证线程归属、状态、发送方向、Jetty 标志、`local_id`、代次和本 SQ 下一个预期位置。不同 SQ 可以交错，同一 SQ 不能跳过、重复或回退。
3. 一次 poll 可能先收到快 SQ 第二组的尾项，再收到慢 SQ 第一组的尾项。按本 SQ 的已提交上界检查，最多归还该 SQ 已完成的额度。每组独立保存完成时刻，所有所属 SQ 达到同一组边界才给下一轮提交放行。读取完成后执行平台读屏障。部分提交、前缀错误、超时、残留 CQE 或内容不符均判失败。
4. `each` 逐 WR 验收，`tail` 只由该 SQ 同组最后一个完成推断前缀。尾项成功无法证明每个静默 WR 的成功状态。回放只在预热、末次和污染后检查内容，旋转计划还会逐个复验地址组。详见[保序与故障边界](bw13-ordering.md)。故障注入未通过时停止对应组合。生产路径不得省略逐项状态。

两种拓扑还改变可见的完成批次和轮询顺序。独立 AIV 按组按 SQ 等待，共享 JFC 必须消费队首已到达的其他 SQ 完成。这项对照测量两种可实现策略的总体成本。追加 `--poll 1` 和 `--poll 64` 对照，区分每次 poll 合批收益与队首阻塞。不要宣称只测到了硬件 JFC 成本。

## 现场执行

先按 [BW12 准备](bw12-raw.md)完成两端拓扑、受信路径和短 checked 基线。使用 `PD RAW RUN PROBE CFG_RAW SIDE PORT PRIORITY`，`u0`、`u2` 是现场映射后的别名。电侧裸探针试次限 91000–98999，光侧 101000–108999。99001、109001 留给计数器采样。复用现场已分配的子区间，每个命令对在两机使用相同的未占用编号。下列脚本只做预览。

```bash
bw13raw() { python3 -B "$PD/bw13_cases.py" "$@"; }
preview13raw() {
    local id=$1
    shift
    bw13raw plan "$1" "$2" "$id" "${@:3}" >"$RUN/$id.plan"
    python3 -B "$PD/bw10_caps.py" "$RUN/$id.plan" "$CFG_RAW" >"$RUN/$id.caps"
    cat "$RUN/$id.caps"
}
: "${BW13_RAW_FIRST:?choose free trial block in the local raw range}"
base=$BW13_RAW_FIRST
bw13raw list u0
preview13raw "$base" u0 stream-584-aiv-c2-each-private --steps 32
preview13raw "$((base+1))" u0 stream-584-aiv-c2-each-shared --steps 32
preview13raw "$((base+2))" u0 stream-584-pull-each-shared --steps 32
preview13raw "$((base+3))" u0,u2 scale-584-aiv-t2-each-shared --steps 32
```

两端核对相同 `shape_sha256`、实际设备、队列上限、注册与签发核，先在 B 执行 `bw13raw run u0 stream-584-aiv-c2-each-private "$base" --steps 32`，再在 A 执行同一命令。每轮等两端成功后才进入下一试次。正式运行去掉 `--steps 32`，换新编号。现场受限或探针拒绝形状时记录具体条件，不能回退成独立 JFC 后按共享统计。

| 目的 | 试次名。花括号逐项展开 | 固定条件 |
|---|---|---|
| 主对照 | `stream-584-aiv-c2-{each,tail}-{private,shared}` | `u0`，4096 行、4 SQ、2 线程、总预算 2048 |
| 单线程排空 | `stream-584-pull-{each,tail}-{private,shared}` | `u0`，4096 行、4 SQ、1 线程、总预算 2048 |
| 工作集 | `stream-584-aiv-c2-each-{repeat,rotate}-{private,shared}` | `u0`，131072 槽、16 组、相同注册大小 |
| 小批时延 | 将常规 `stream-` 换成 `batch-` | 同一请求形状，1024 次独立窗口 |
| 核数与组宽 | `stream-584-aiv-c{1,2,4}-each-{private,shared}` | 总预算相同，每线程两条 SQ。组宽随之变化，结论不得只归因于核数 |
| BW10 尺度 | `scale-584-aiv-t2-{each,tail}-{private,shared}`、`scale-batch-584-aiv-t2-each-{private,shared}` | 全局 8192 行，每进程 4 SQ、2 线程、2048 预算、种子 2027。先 `u0`，再 `u0,u2` |

先测逐项，确认每条 SQ 的实际完成数、字节与退出状态，再加 `tail`。每个别名启动独立进程。双设备和四流成绩单列，单进程结论只看单别名。电侧优先排查单线程小批、poll 粒度和队列断供；光侧优先复核 BW10 同设备两 EID、异设备两 EID 的差异，再对照 `scale`。有差异才扩展到 656、1968 B 和更大行宽。

## 归档与归因

- 独立、共享依次作为 A、B，先 A/A，再按 ABBA ABBA 确认。`bw7_abba.py --a-root "$A_ROOT" --b-root "$B_ROOT" --factor shared_jfc --min-ms 1000 --trials ...` 只接受相同端点配置和足够长的无插桩样本。通知方式使用 `--factor notification`。逐批 p99 用 `bw9_evidence.py` 单独复算，不从流量窗口反推。保留所有退化样本。
- 记录 `send_jfc_owner`、`active_send_jfc`、`lane_cqes`、`issuer_cpu_ns_list`、`lane_turns`、`polls_per_wr`、`cqes_per_poll` 和 `cqes_per_nonempty_poll`。共享模式物理 poll 只记到 JFC 所属线程的首条 SQ，其他 SQ 的 `lane_turns=0` 是预期值。逐 SQ 完成数量与 `group_tails` 必须闭合。两侧进程退出前确认无残留。
- 同一参数另跑 `--stats` 和 `--trace`，比较 `mean_unretired_wr_wall`、`starved_active_fraction`、`max_group_skew_ns`、`poll_ns` 和 `reap_ns`。在途量是已提交未回收数量，可能包含已到达未消费的 CQE。`perf stat/record`、SPE、调度跟踪等独立取样，重点查看 `udma_u_poll_jfc`、`udma_u_post_one_wr`、`bw13_wait`、自旋与跨核缓存热点。若 poll 次数减少、CPU ns/WR 上升且吞吐不动，保留独立模式并分析分发成本。
- 只有在真实应用的请求粒度、相同数据布局和故障覆盖下再现收益，才评估在 DS 中使用相同的发送完成分配。该探针没有 DS 元数据、租约、跨进程 RPC、GPU 或真实模型。
