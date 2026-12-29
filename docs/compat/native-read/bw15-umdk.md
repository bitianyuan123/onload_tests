# BW15　小包 READ 的队列容量、在途量与完成语义

**提高 `JFS.max_sge` 可以扩大 SQ 环，单源单目的 READ 仍只写一个 64 B 基本块。** 增加 Jetty 可以提供更多独立 SQ。增加 JFC 可以分散轮询和完成处理。二者能否增加有效在途量，还取决于提交速度、软件额度、设备调度和回收速度。下面给出源码推导与测量边界，不预判现场带宽。

## 源码版本

UMDK 使用两份展开的包源码，行号按 **B089 / B131** 排列，单列表示两版相同。以 `src/urma/` 为根，`U` = `hw/udma`，`C` = `lib/urma/core`，`T` = `tools/urma_perftest`。[source_digest](../pd-snapshot/bw8_provider.py) 的摘要前缀为 `87995d1d7d537606` / `35783ef16dcb54c2`，覆盖 U、C 和 `common/include` 的 C 源码及头文件。perftest、运行库、内核及固件要单独核对。`K` 指 `kernel@b348f069274e` 的 `drivers/ub/urma/hw/udma`。内核数值只适用于匹配实现。

## 1. 一条 READ 从提交到回收

`urma_post_jetty_send_wr` 将一条 WR 链交给 Jetty 的发送队列。UDMA 逐项编码 WQE、登记 WRID、推进生产者索引 PI。完成后，`urma_poll_jfc` 从发送 JFC 取回完成记录，由 CQE 中的条目索引推进 SQ 消费者索引 CI。远端提供已授权的源段，普通单边 READ 不消耗远端接收 WR。

| 资源 | 配置与有效值 | 影响及可观测量 |
|---|---|---|
| Jetty | 同一 Jetty 的多个提交者使用同一 SQ。`K/udma_jetty.c:150–190` 分别配置发送 JFC、接收 JFC、JFR、EID、优先级和完成顺序 | 按上下文记录设备、EID、Jetty ID、发送 JFC ID、提交和轮询 TID。线程数、SQ 数、物理口数分别计数 |
| JFS / SQ | `K/udma_main.c:130–144,711–712,967–995` 从固件取 SGE 能力，从 ubase 的原始 JFS 深度除以 4 得到 `max_jfs_depth`。`K/udma_dev.h:40,59` 规定每项最多 4 个 WQEBB、CQE 为 64 B | 区分设备能力、申请 WR 深度、创建返回值和实际占用。64K 个 WQEBB 不能推断能发 64K 个 WR。原版 perftest 另有 15000 的 JFS 参数上限，见 `T/perftest_parameters.h:56 / 57` |
| JFR / RQ | 接收队列可共享。UDMA 至少按 64 项计算，再按 2 的幂及页对齐分配，见 `U/udma_u_jfr.h:17`、`U/udma_u_jfr.c:38–65` | 影响创建开销和内存占用。普通 READ 不靠补充 RQ 增加在途量。不要用接收深度估算 READ 并发 |
| JFC / CQ | 至少按 64 项分配，见 `U/udma_u_jfc.h:16`、`U/udma_u_jfc.c:71–84 / 85–98`。多个 SQ 可共用一个发送 JFC | 共享可减少空轮询，独立可减轻争用。记录每个 CQ 的完成数、空 poll 比例、每次非空 poll 返回数及最长收割间隔。改变每次 poll 条数不会减少设备产生的 CQE |

`C/urma_cmd.c:469–480` 用创建结果回填 `jfs_cfg.depth/max_sge/max_rsge/max_inline_data`。共享 JFR 应读共享对象。其余标志可能来自请求或库的转换，不能把配置结构的每一位均视为硬件回读。

## 2. SGE 数量和 SQ 内存

普通 READ 将 `rw.src.sge[0]` 的远端地址和段标识放进控制区，遍历本地 `rw.dst.sge[]`。目的 SGE 最多取 `min(6, JFS.max_sge, 设备上限)`。普通 WRITE 则遍历本地源，远端取 `rw.dst.sge[0]`。因此 READ 可以把一段连续远端数据分散到本机多处。读取多处离散远端行仍需多 WR，或合并间隙并承担额外字节。让对端聚合 WRITE 还需计入传递行计划、远端调度和完成确认的成本。

依据为 `U/udma_u_jfs.c:421–429,512–611 / 410–456,541–665`，`U/udma_u_jfs.h:81–88,123–147 / 93–102,154–178`，`U/udma_u_common.h:27,37 / 28,38`。普通非 inline WR 的实际占用与建队列时预留空间分开计算。

```text
n = 本条 WR 实际编码的非空本地 SGE 数
实际 WQEBB/WR = ceil((48 + 16*n) / 64)
m = JFS.max_sge                         # max_inline_data = 0
预留 WQEBB/项 = min(4, ceil((80 + 16*m) / 64))
SQ 字节 = align_up(next_pow2(depth * 预留 WQEBB/项) * 64, HW_PAGE_SIZE)
WRID 字节 = (SQ 字节 / 64) * 8
```

预留取 WRITE_NOTIFY 的控制区大小。公式适用于普通用户态 SQ，排除 CCU、自定义缓冲和专用锁缓冲。见 `U/udma_u_jfs.c:192–214 / 198–228`、`U/udma_u_buf.c:35–53`。以 `depth=4096`、实际源目各 1 个 SGE 为例，每条 SQ 的推导值如下。

| `max_sge` | 预留 WQEBB/项 | 环中 WQEBB | SQ + WRID | 实际 WQEBB/READ |
|---:|---:|---:|---:|---:|
| 1 | 2 | 8192 | 512 + 64 KiB | 1 |
| 6 | 3 | 16384 | 1024 + 128 KiB | 1 |
| 13 | 4 | 16384 | 1024 + 128 KiB | 1 |

因此 6 和 13 可对照相同环大小。固定可提交 WR 预算后，1 和 13 的差异可能来自环回绕周期、缓存及地址翻译。需要用实际分配、回绕次数、CPU cache miss 和 UMMU 计数检验。若将一行拆成 2 或 6 个本地目的 SGE，则实际占用变为 2 或 3 个 WQEBB，属于另一项实验。

原版 `--sge_num` 联动 JFS 的本地和远端容量及 JFR，而且要求 `size % sge_num == 0`，见 `T/perftest_resources.c:502–550 / 564–606`、`T/perftest_parameters.c:1362 / 1572`。在非 bonding、无 notify 的裸探针中，[构建脚本](../pd-snapshot/build_urma_tail_probe.sh) 和 [B131 适配](../pd-snapshot/bw8_b131.py) 将远端和接收容量固定为 1。[预编码实现](../pd-snapshot/bw8_provider.inc) 另检查实际源目各 1、生成结果恰占 1 个 WQEBB。容量试验需要逐 SQ 检查创建返回值，并保持实际 WR、内存池和地址序列相同。

## 3. CTP、保序、门铃与 CPU 开销

| 参数 | 两版实现与解释 |
|---|---|
| `trans_mode / tp_type / priority` | RM 是传输模式。CTP 还涉及设备优先级的 TP 能力、远端 Jetty 导入及内核 SL 映射。检查 `T/perftest_resources.c:188–215,1520–1540 / 203–234,2042–2054` 和 `K/udma_jetty.c:150–160`。B131 的检查还取决于 `import_jetty_ex`。不同设备上相同 priority 数字不足以证明路径一致 |
| `multi_path` | `C/include/urma_types.h:511 / 518` 注明用于 ubagg。B089 的 perftest 随 `single_path` 设置此位，B131 的 `fill_jfs_cfg` 清零后没有设置。实际多口使用需两端同窗按物理口核对流量，另记 bonding 成员及重试 |
| `order_type / outorder_comp` | 队列顺序类型与乱序完成能力独立。B089 `C/urma_cp_api.c:1495–1499` 检查请求，B131 同文件 `635–658,1549–1561` 将 RM 默认值 0 转成 `URMA_OI=2`。记录请求和转换后值，不能据 0 与 2 的差异判断发生乱序 |
| `place_order / comp_order / fence / complete_enable` | 依次控制放置顺序、相对前项的完成顺序、对先前 READ 与原子的栅栏、本地完成通知。见 `C/include/urma_types.h:1022–1033 / 1048–1059`。只给组尾请求通知能减少 CQE，强顺序及栅栏也可能压低并发。逐项通知、批量 poll、整组唤醒是三个独立变量 |
| WR 链与 doorbell | `U/udma_u_jfs.c:870–945 / 982–1057` 系统库每项仍有编码和 WRID 写入，通常每个非空已接受前缀在屏障后更新一次 SQ 门铃。空队列单项可走直接 WQE，也可能延迟敲门，B131 还检查 `db_bypass`。应以实际门铃计数核对 |
| `lock_free` | 关闭对应对象内部自旋锁。perftest 的 `-L` 会同时影响 JFS、JFR、JFC。仅在每 SQ 独占提交、每 CQ 独占收割且无并发 flush、销毁或清理时对照。不能把该结果直接迁到共享队列 |

`U/udma_u_jfc.c:632–667,723–768 / 711–746,802–847` 根据完成项推进 CI，并对一批消费更新 CQ。**空间可回收和每个无通知 WR 都成功是两种语义。** 部分 post、尾项未提交、早期错误及超时必须隔离。组尾实验限定独占裸队列，DS 继续逐项确认。详见[异常回收与 KVAF 两种顺序实现](bw13-ordering.md)和[全环预填的实际槽位检查](bw15-sq.md)。

## 4. 归因到单 Worker 的边界

`K/udma_jetty.h:17,225`、`K/udma_jetty.c:190`、`K/udma_jfs.c:394` 将 `avail_sgmt_ost` 初始化为 512。源码未给出它与 READ 行数或 WR 数的一一对应关系。固定总 WR 预算改变 SQ 数，再固定单 SQ 数量改变每 SQ 预算，才能观察 512 附近的拐点是否随队列移动。应同时比较软件已接受未回收 WR、`PI-CI` 占用的 WQEBB、无在途工作时长与端口吞吐。前两项包含尚未执行或已完成待收割的工作，不能直接代替链路上的并发数。

DataSystem 以下行号相对 `src/datasystem/common/rdma/urma_resource.cpp`。

- **B089 `b47eaebfc`** 的 `61–64,292–324,348–370,722–757,883–895` 设置 RM、`max_sge=13`、零 inline、`err_timeout=0`，发送 Jetty 共享接收 JFR，按 `lane % shards` 选择发送 JFC。扩深或多 Jetty 时，每 SQ 取有效 JFS 深度的 3/4，整个上下文还共用一个按原 JFC 深度 3/4 设置的额度池。增加 JFC 不会等倍放大该池。`max_rsge` 在请求中为零初始化，裸探针申请 1，配对时保留此差异。
- **主线适配 `7a3e74c19`** 的 `470–486,1106–1124,1175–1187` 使用 `NextSendShard()` 分配发送 JFC，另有 WR 令牌和 H2D 流水互斥规则。需要核对有效额度和等待时间。UMDK 包版本和 DS 代码版本分别记录。

[裸读与 SDK 配对](bw14-design.md)应保持地址顺序、方向、行长、队列映射、页型、CPU/NUMA、计时窗及验数一致。持续流报告有效 GB/s、M 行/s、CPU ns/WR，逐批另报首 post 到末完成和调用到可用的 p50/p99。对照 [KVAF](bw12-kvaf.md) 时同时给出每行字节、每行 WR 数、每 SQ 实际在途量和每组通知数。已校验的最高持续吞吐只证明该配置下能达到的水平。
