# 一条 READ 链能否只等一次完成

## 1　结论与适用范围

现有 DataSystem 事件模式 3 可以继续优化完成记录的分发和回收。在 B089 的 BALANCE 和 ACTIVE_BACKUP 上，**保留每个 WR 的完成通知**。裸 UDMA 同一物理发送队列可以做有序链尾通知实验，但当前证据不够将尾部成功解释为所有未通知 WR 都成功。测试程序独立于 DS，目标缓冲全部来自测试进程的专用注册段。

| 提交位置 | 一条软件链会到哪里 | 仅尾通知的判断 |
|---|---|---|
| B089 裸 UDMA，同一 Jetty、同一远端目标 | 一次 post 在一个 SQ 内编码；已接收前缀可能先于调用返回生效 | 可在隔离进程比较顺序开销和 CQE 开销。产品启用仍需错误语义和回收证明 |
| 应用显式使用两个裸 UDMA 设备 | 每条物理 SQ 分别处理自己的链 | 一个设备的尾部不能确认另一个设备的完成。逐路确认后才允许向算子发布整个窗口 |
| B089 软件 bonding 的 BALANCE / ACTIVE_BACKUP | 同一 WR 链在 provider 中拆为逐 WR 选路和投递，必要时可重发 | 禁止只留虚拟链尾。BALANCE 可跨 SQ；两种模式都按 WR 持有资源和回收 |
| B089 bonding 的 STANDALONE | 选一条路径，复制到内部 WR 链再提交 | 另有内部记账和 bad_wr 指针转换问题。裸 UDMA 试验不覆盖该路径 |
| UMDK 主线 `cc31636d` 的多设备 bonding | 同一批先选路、再按链提交，仍为每个 WR 建表和回收 | 无法以单个 CQE 代替整链的 provider 回收。故障重发也可更换物理路径 |

B089 源码以 `src-openeuler/umdk@a3326ec4de8fba5abf6a1aff5e03161e5564c54a` 的 `umdk.spec`、Source0 及按顺序应用的 198 个补丁为准。开发机复核了全部输入文件的 Git blob。Source0 的 SHA-256 为 `0b1be66034dc7bd6e53303bd23b0cc44ded02b4f0b6f160935c122dcf6a5a770`。以下 UMDK 路径均相对 `src/urma/`。现场还须核对进程实际加载的 core、provider 和内核版本。

## 2　顺序、成功与通知分别由什么控制

`lib/urma/core/include/urma_types.h:493–518,1020–1033` 声明了不同层次的控制项。JFS 是发送端资源，SQ 是其发送队列，WR 是一次工作请求，WQE 是编码后的队列项，CQE 是硬件完成记录，CR 是应用轮询取得的记录。

| 字段 | 控制对象 | 不足以证明的事项 |
|---|---|---|
| JFS `outorder_comp`、`order_type` | 是否允许乱序完成、顺序类型。设备支持位与实际队列配置需要分别核验 | 相同虚拟 Jetty 的 WR 不一定共用物理 SQ |
| WR `place_order` | 数据放置顺序。0 无序，1 宽松，2 强顺序 | 较早 WR 未出错 |
| WR `comp_order` | 与前序 WR 的完成顺序 | 未请求完成记录的前项错误必然传递给后项 |
| WR `fence` | 当前 WR 相对之前 READ、原子操作的栅栏 | 跨 SQ 或重发路径的全局栅栏 |
| WR `complete_enable` | 任务完成时是否通知本地进程 | 数据顺序、成功传播或 provider 资源的批量回收 |

B089 的 `hw/udma/udma_u_jfs.h:20` 定义 7 位 flag，`udma_u_jfs.c:834–862` 将 WR 的低位写入设备 WQE。内核快照 `b348f069` 的 `drivers/ub/urma/hw/udma/udma_jfs.c:1447–1478` 在内核发包路径分别编码 cqe、place_odr、fence、comp_order；`udma_jetty.c:189` 和 `udma_jfs.c:393` 设置队列的 cmp_odr。用户态 post 直接写 SQ，硬件执行这些位。两条发包路径都没有在 CPU 端逐项验证前序无通知 READ 成功的逻辑。

`udma_u_jfs.c:897–945` 按实际 WQEBB 数写 wrid、推进 pi，持有队列锁时遍历链。遇到错误返回 bad_wr，已接受的前缀仍可更新门铃。一次 API 返回错误不代表没有 DMA。`udma_u_jfc.c:632–657,723–740` 根据带通知的 entry_idx 跳过中间块、取 wrid 并推进 ci。这个逻辑支持回收此前无通知 WQE 的空间，但没有逐项合成成功状态。`udma_u_common.h:272–273` 的设备屏障用于提交和读取 CQE，后续消费者仍需正确发布内存，并遵守 GPU 使用完成前不得覆盖目的区的租约。

一个普通 READ 的控制区长 48 B，每个本地 SGE 16 B，WQEBB 为 64 B。`udma_u_jfs.c:573–610` 遍历本地目的 SGE，只将远端 `src.sge[0]` 的地址、段和 token 写入 SQE。1 个目的 SGE 占 1 BB，2 个占 2 BB。保留 1 个尾 CQE 并没有减少 WR、WQEBB 或远端请求数。该版本 `udma_u_jfs.h:81–86` 还限定 READ 的本地目的数最多 6，实际须再取 Jetty 配置、设备和封装层上限的最小值。

## 3　bonding 的真实开销

B089 `lib/urma/bond/bondp_types.h:303–306` 仅将 STANDALONE 判为 single_dev。`bondp_datapath.c:358–384` 在其他模式下逐 WR 加 send_lock，调用 `bondp_post_send_wr_and_store`。第 301–340 行逐次选路、分配条目、深拷贝 SGE、增加引用、改写 user_ctx，再单独下发。`bondp_datapath_convert.c:75–86` 复制时明确将 next 清空。一次上层链式 post 可以对应多次物理 post。第 768–870 行按物理 CQE 对应的 wr_id 查条目，正常完成时 sqe_cnt 减一，归还引用和缓冲。未通知项缺少正常回收依据。

`bondp_datapath_schedule.c:23–65,71–146,177–201` 中，ACTIVE_BACKUP 优先可用路径，BALANCE 取两端 active_count 的较小值，按 IODIE 或 PORT、有效性和可选芯片提示筛选。选择未收割 SQE 数最少的路径，同负载时随机选择，再按所选位置映射对端。它没有按字节加权。小批、不同长度 WR 混合和持续压测可能产生不同流量分布。B089 的 STANDALONE 见 `bondp_datapath.c:80–94,249–286,953–970`，提交计数按物理调用增加，收割按 CR 减少，内部复制的 bad_wr 也需单独验证。不要按设备名称将 STANDALONE 视作裸口。

主线 `cc31636d` 的同文件第 920–958、1129–1160 行改为每批选路、批量分配条目和一次物理 post，第 2309、2549–2556 行仍按单个 CQE 回收引用和条目。应分别记录每层 post 数，至少区分 DS 调用、bondp 下发和实际物理队列，禁止将应用 post 数直接当门铃数。

## 4　现场补丁及应用对照

- `delivery-b089-bw.log:7–44,504–575,689–696` 中，保留的自旋补丁末尾混入调用 `ChainTailCqe()` 的第二段，声明却在被否定的补丁里。两段必须分开审查。尾通知试验只改变 complete_enable，没设置有序完成及 READ fence，收到一个成功位便推断低位全部完成。它没有解决中段出错、尾项未提交、队列超时和虚拟 SQ 拆分。有限的代理对照不能证明减少 CQE 没有收益。
- DataSystem B089 `4f1737a39` 的 `common/rdma/urma_manager.cpp:1723,1863–1920,1941–2004` 中，模式 3 尝试为一组 WR 建一条路由，失败时可改为逐项事件。每条 WR 仍请求完成。`native_read_routes.h:115–140,249–274` 聚合的是实际已完成位，不能由最高位推断其他位。部分提交、失败和超时仍按项结算，未知完成保留额度。主线另有发送 lane 许可，须保留每项退休和故障重建语义。
- `kvaf_boostkit@7209193` 的 `runtime/src/cpu_pull_urma.cc:449–527` 是更接近本场景的 CPU READ 参考。每个物理队列一组，内部 WR 为 RELAX，所有项 comp_order=1，最后一个 STRONG 并在多项时设置 fence，只有尾项通知。每条队列有独立的待确认编号，所有队列完成后才返回。部分 post 或异常不能覆盖尚在使用的描述符。其专用队列和故障隔离方式不能直接代入共享 DS。
- [hisparse-host 现场工作树快照](bw-host-evidence.md) 的 `hisim/probes/dualhost/urma_probe.c:388,640–690,723–748` 可参考滚动源地址和工作集划分。其 sg2 探针将多个离散远端源地址填入一个 READ，计时循环只累计取到的 CR 数量，没有逐行和错误状态验证。B089 裸 UDMA 只编码第一个远端地址。该探针的带宽不能证明硬件完成了离散源聚集。应以互异行标记和保护区校验为准。

## 5　裸口三组对照的可执行方法

使用 `docs/compat/pd-snapshot/build_urma_tail_probe.sh` 和同目录的 `urma_tail_probe.c`、`urma_tail_fake.h`。编译复用配套 B089 的 perftest 参数、连接、注册、导入及销毁源码，用独立入口执行 READ。校验六个上游文件哈希，链接现场已安装的库，不覆盖系统工具。缺少精确源码时按仓库 `docs/compat/urma-b089.md` 准备同一 spec 和补丁集，无法满足时记录阻塞，继续逐 WR 的正式组。不要使用其他版本替代。

```bash
# 两端在独立工作目录执行。UMDK_B089_SRC 下应有 src/urma/
bash "$PD/build_urma_tail_probe.sh" "$UMDK_B089_SRC" "$RUN/tail"
ldd "$RUN/tail/urma_tail_probe"
# 两端选择各自已验证且获准的 DEV、EID_IDX、PORT。按组从 plain 切换至 ordered、tail
export HS_TAIL_STYLE=ordered
cmd=("$RUN/tail/urma_tail_probe" read_bw -d "$DEV" --eid_idx "$EID_IDX"
     -s 65536 -n 4096 -l 16 -Q 1 -J 1 -T 128 --single_path --ctp -P "$PORT")
# B 服务端先启动
timeout 90 "${cmd[@]}"
# A 在另一终端用同样的参数，另加对端
timeout 90 "${cmd[@]}" -S "$B_HOST"
```

仅裸 UDMA、RM、CTP、单物理 Jetty、单链在途，拒绝软件 bonding、乱序完成配置和非 UDMA provider。命令中的 65,536 B 指每半区容量，真实流量为每 WR 584 B。`-l` 控制 1–32 个 WR，`-n` 指正式链数，需为链长的整数倍。`-Q 1` 在本工具中仅用于保持原参数检查一致，实际通知策略由两端同时设置的 HS_TAIL_STYLE 控制。每次新建进程，在 B 启动后再运行 A。按 1、4、8、16、32 个 WR 分别比较，选 16 和 32 做至少两轮交替顺序和独立留出复验。

| 模式 | 顺序配置 | 期望 CQE 数，N 条链、链长 L |
|---|---|---:|
| plain | 默认顺序，每项通知 | N × L |
| ordered | 全部 comp_order，内部 RELAX，尾部 STRONG，L>1 时尾部 fence，每项通知 | N × L |
| tail | 与 ordered 完全相同，仅最后一项通知 | N |

每轮生成分散且不重复的源索引，目的行预填对应期望字节的按位反值，另有 56 B 保护区。每次 post 后轮询本队列，检查状态、Jetty、收发方向、代际与序号、重复或额外 CQE，执行内存屏障，逐字节检查全部行及保护区。入口只测试本进程的合成内存。部分 post、未知前缀、错误完成、超时或校验失败即退出，禁止在本进程重试或重用窗口。异常退出仅适用于一次性测试进程，必须核对设备及系统资源归还，不可作为 DS 服务的异常处理。

通过标准为两端退出码均为零、均出现 TAIL_PROBE_CLOSED 且 A 只有一条 TAIL_PROBE_RESULT。报告 CQE 数、p50/p99/max、post_ns、elapsed_ns 和有效 `wrs × 584 / elapsed_ns` GB/s。计时从 post 前到最后一个预期 CQE 和屏障，准备、校验、同步及建链另计。plain→ordered 分离顺序约束成本，ordered→tail 分离通知数变化，plain→tail 判断净收益。链长 32 的理论成功通知减少 96.875%，不等于总时延降幅。该试验单链在途，不能代替稳态带宽实验。

另用原装 `urma_perftest read_bw` 做 `-l 1 -Q 1`、`-l 16 -Q 1`、`-l 16 -Q 16` 等对照。B089 的 `tools/urma_perftest/perftest_parameters.c:1151–1162` 要求多 WR 时链长为 Q 的整数倍，`perftest_run_test.c:722,1834–1835` 按 Q 设置通知和累计完成。非独立的两个参数不可同时变化后再归因给某一项。该工具的速率不能替代逐字节核对。

## 6　错误和回收的生产准入条件

| 情况 | 必须满足的条件 |
|---|---|
| 完整提交且尾 CQE 成功 | 同一物理 SQ、同一目标和同一代际。还需证明无通知项失败会阻止尾成功，或其错误一定更早到达且被同一个消费者可靠处理。单个成功 CQE 本身不能建立这一点 |
| bad_wr 指向中间项 | 只撤回确定未提交的项。已接收的无通知前缀可能正在写目的区。停止该 SQ 新任务，保持物理租约、源引用、目的区和额度，待可证明的排空或成功销毁 |
| 超时、丢失、CQ 溢出、换代 | 不允许在同一窗口重复 READ 或改由 WRITE 覆盖。当前请求失败，迟到事件按队列及代际隔离，等待设备确认 |
| FLUSH_DONE | `udma_u_jfc.c:650–657` 仅置 flush_flag，该记录不携带正常逐项完成上下文。`udma_u_jetty.c:610–632` 只有标志生效后才可遍历未退休 WQE，`udma_u_jfs.c:1102–1117` 按真实 WQEBB 推进。flush 返回 0 不能单独证明先前未通知 WR 成功 |
| 回退及共享资源 | 链式路由登记失败、存在单项事件回退、跨队列、provider 转发、无法确定错误顺序时均用逐 WR 完成。即使只申请一次成功通知，也为异常或 flush 的最坏 CQ 数和全量 WQEBB 预留容量 |

开发机已交叉编译并链接 AArch64 诊断程序，QEMU 双端通过参数与 TCP 校验后在缺少 URMA 设备的初始化处按预期终止，bonding 名称被拒绝。CPU 替身通过三种成功策略和五种反例，覆盖失败前缀、错误 CQE 同批晚于成功、缺行、越界、旧代事件。另用仓库 `docs/compat/lab-udma-sqe.c` 的 RAM 队列方法实际运行 B089 与 `cc31636d` 的原始 SQ 编码器，确认有序尾通知时内部 flag 为 0x05，尾部为 0x2e，第二项拒绝时已提交第一项。上述结论只覆盖编码、路径和软件检查。真实设备的错误传播、吞吐和数据可见性尚未验收。
