# 固定地址 READ 的 SQ 预填与循环复用

**可行范围是隔离的原生带宽实验。** 固定一条独占发送队列上的整个 READ 序列，可以预填实际 SQ 内存和 WRID 数组。后续每条 WR 只需发布控制字，每次提交推进 PI、执行设备写屏障和更新门铃。轮询仍经过原生 JFC。测试保留了三种方式，用于分离重复复制 WQE 和更新 WRID 的影响。

| `--engine`，均用 `--notify tail` | 建立计划 | 每轮 WQE 写入 | 每轮 WRID 写入 | 完成项核对 |
|---|---|---:|---:|---|
| `encoded` | 每项保留两种 owner 的 64 B 模板 | 64 B/WR | 8 B/WR | 逻辑代、SQ、计划位置 |
| `resident` | 预填全环，保留两种 owner × 普通项/尾项四个首字，释放模板 | 4 B/WR | 8 B/组 | 每个有通知的尾项沿用原动态标签 |
| `static` | 同上，各槽 WRID 固定 | 4 B/WR | 0 | SQ 标识、物理尾槽、软件预期进度 |

`static` 用来估算能省去的最后一部分 CPU 工作。第一版优先核对 `resident`。若二者配对差异处于 A/A 漂移范围，保留带动态尾标签的版本作为有代际检查的参考。

## 1. 真实 provider 如何提交和完成

行号按 UMDK B089 / B131 排列，相对 `src/urma/hw/udma/`。源码指纹和分配公式见[队列与参数](bw15-umdk.md)。

| 调用位置 | 源码行为 | 复用约束 |
|---|---|---|
| `udma_u_jfs.h` 的 `udma_jfs_sqe_ctl`，`udma_u_jfs.c:839–842 / 950–953` | 控制头 48 B，首字 bit 31 为 owner。`udma_set_sqe` 按 `!(pi & baseblk_cnt)` 生成相位 | 用同版编码器生成两个相位，比较每个首字及尾标记。已验证单目标 READ 恰占一个 64 B WQEBB |
| `udma_u_buf.c` 的 `udma_u_alloc_queue_buf`，`udma_u_jfs.c:894–902 / 1006–1014` | 用实际缓冲区字节数计算 `baseblk_cnt` 和 mask。每个 WQEBB 号都能索引 WRID，PI 和游标按实际占用推进 | 用实际物理环长 R。禁止把申请的 `JFS.depth` 当作 R。预填 R 个槽不增加在途额度 |
| `udma_u_jfs.c:930–940 / 1040–1055`，`udma_u_common.h` 的 `UDMA_TO_DEVICE_BARRIER` | 普通提交先 `dmb st` 后更新 SQ doorbell。单条直写分支还可能生成 `sqe_bb_idx` | 本实验保持普通 SQ 门铃路径。禁用直接 WQE、WR_EX、延迟门铃、混合 post 和多路径。普通 WQE 首字须与同类模板一致 |
| `udma_u_jfc.h` 的 `entry_idx:16`，`udma_u_jfc.c:650–657 / 729–736` | 处理错误和 flush，按 `(entry_idx-ci)&mask` 推进 CI，由当前槽的 `wrid[]` 填入 `cr.user_ctx`，再递增 CI | CQE 没有独立回传原始的 64 位软件代号。JFC 的 owner/消费指针、SQ 的 owner/生产指针各自维护 |

一次真实调用依次经过 [bw15_limit.py](../pd-snapshot/bw15_limit.py) 的 `options`、[bw14_multi.py](../pd-snapshot/bw14_multi.py) 的 `Launcher`、[urma_sparse_probe.c](../pd-snapshot/urma_sparse_probe.c) 的 `prepare_wqes`、[bw8_provider.inc](../pd-snapshot/bw8_provider.inc) 的 `bw8_prepare → bw8_encode → bw8_prefill`。运行期 `transfer` 或 [bw10_post](../pd-snapshot/bw10_schedule.h) 调 `bw8_post → bw8_copy → bw8_publish`。普通环通过 `retire_group` 回收，双组和 Pull 由 `bw10_poll` 检查预期尾项，最终 `finish_experiment` 校验计数、空 CQ 和释放结果。

## 2. 物理环、逻辑周期和发布顺序

对一条 SQ，`J` 为本上下文 SQ 数，`N` 为本上下文单批行数，`G` 为每个检查点的 WR 数。仅接受等分、完整的组。

```text
P = (N / J) × burst                 # 一轮逻辑计划，每批每个地址固定
R = sq.baseblk_cnt                  # 物理槽数，均为单 WQEBB READ
R % P == 0, (N / J) % G == 0, G >= 2
G <= 每 SQ 软件预算 <= min(P, JFS.depth)
0 < R <= 65536, R 是 2 的幂，baseblk_mask == R - 1
slot(pi) = pi & (R - 1)
owner(pi) = !(pi & R)
```

例如 JFS 8192、预留 SGE 1、零 inline、典型 R=16384。N=8192、J=4、burst=4，得到 P=8192，因此每个物理环包含两份相同地址序列。若改为单 SQ 并保持其余参数，则 P=32768，当前 R 不足，必须拒绝。若 P 不能整除 R，下一圈槽位对应的远端或本地地址会变化。不可为了通过检查悄悄缩减工作量。

```text
                              槽 0 … P−1          槽 P … 2P−1
bw8_prefill(PI=CI=0)           plan[0:P], owner=0  plan[0:P], owner=0
bw8_post(0, n)                 [0,n) owner=1       未发布
PI=P 时 bw8_post(0, n)         先前已提交           [P,P+n) owner=1
PI 回到物理槽 0                 已退役范围 owner=0   其余槽维持上一相位
```

上图第三次操作从绝对 PI=P 开始。`api.post` 的实际 offset 每个计划周期从 0 重新开始。预填前要求本次专用 SQ 为空、初始 PI/CI 为 0、游标在首槽。整个计划通过段权限、范围、目标 Jetty、opcode、顺序和通知检查后，先写相位 0 的全环镜像和槽标识，做设备写屏障。此时 PI 仍是 0，没有门铃。首圈期望相位 1，因此未发槽保持不可消费。

每次 post 在修改任何槽之前检查顺序游标、未回收数、软件额度、计划周期、实际环容量、flush 和门铃状态。预填把普通项与尾项各两种 owner 的首字保留下来，运行期使用对齐的 32 位 store，避免先读取控制头再做位域修改。CPU 每条 WR 仍要触碰一条 64 B 缓存行。每批最后保留 `UDMA_TO_DEVICE_BARRIER() → udma_update_sq_db()`。不允许全环预先置成有效、只写 PI、批次间跳过 owner 翻转或重用尚未回收的目的区。

## 3. WRID 与完成语义

`resident` 在有通知的槽写入 `tag(step, rank) + plan_index`。`static` 为每个槽初始化 `bw8_slot_id(rank, slot)`，运行时只读。从物理槽 0 开始累计所有实际提交，包括预热、连续发流和计时外复验。仅排空不推进 PI。

```text
expected_slot = (step × P + last) & (R - 1)
ring: last = done + group_size - 1
AIV / Pull: last = goal - 1
```

收到 CR 时先检查状态、发送方向、Jetty 标记和本地 ID，再比较静态槽或动态尾标签。普通环仍单独检查软件 generation、已发未回收范围和组内进度。重复、跨 SQ、错序、非尾、错误、flush、超时或残留完成均使试次失败。异常终止后由专用进程和驱动清理，禁止在同一 SQ 上继续计分。

**两种标签都不能独自证明历史上某一圈同槽 CQE 的来源。** UDMA 在收割时才查当前 WRID 数组。动态标签能检查已解码软件完成的代际，静态标签对同槽跨圈缺乏额外区分能力。正确性仍依赖独占 SQ、同一消费者、相对前项的完成顺序、尾项强序和 fence、原生 CQ owner 以及严格的回收额度。无通知前缀没有逐项成功状态。这两档不接入 DS 生产传输，不能直接复用于动态 TopK、共享 SQ、变更租约或真实多请求的错误恢复。

为减少固定目的区旧内容掩盖错误的机会，两档预填都在计时后执行 `2 × R / P` 次单独的污染、提交、排空和逐字节校验。这样每个物理槽的两个 owner 相位都在清空过的目的区上验过一次。该检查独立于持续发流，无法证明计时期间每个无通知操作都成功。`postflight_verify_ns` 只累加校验时间。首轮编码及预填耗时在 `encode_ns` 中。

## 4. 如何判读性能

以 8192 行、584 B/行、256 WR/尾通知、每次提交 128 WR 计算，每批有效数据 4,784,128 B，64 次提交，32 个成功 CQE。三档 SQ 和 WRID 的运行期逻辑存储量依次为 589,824 B、33,024 B、32,768 B。`static` 相对 `resident` 仅再省 256 B，可能小于测量波动。若行率基本不变，检查控制字 store 引起的缓存行读入与回写、跨核缓存失效、DMA 一致性、门铃、收割或设备限制。不能由逻辑写入减少 18 倍推出吞吐增加 18 倍。

| 字段 | 口径和核对方式 |
|---|---|
| `wqe_stats.reuse` | `1` 为动态尾标签，`2` 为全静态。旧 `encoded` 不输出这个字段 |
| `ring_slots / prefilled` | 同一上下文所有 SQ 的真实槽数之和，两者相等。每个 SQ 必须同尺寸 |
| `prepared / wrs` | 每 SQ 只编码 P 个模板。总 WR 含预热、正式测试和计时外全环复验 |
| `owner_stores / wrid_stores` | 运行期 owner 首字 store 数等于 `wrs`。WRID store 为 `wrs/G` 或 0。预填不计入 |
| `wraps` | 所有 SQ 的回绕次数之和，每 SQ 为 `floor(该 SQ 总 WR / R)`，初始 PI=0 |
| `series` | 吞吐只用计时区内有效字节、共同墙钟与实测 CPU。`posts/doorbells` 的全程值不能直接作为计时区分母 |

[现场规程](bw15-field.md) 提供三组 ABBA。先测低软件开销的持续行率，随后逐层恢复编码和软件。用相同 R、J、P、G、页型、种子和端口比较。同设备两种标签等速时，保留可检验性更高的动态尾标签。若改变 R 的结果显著，先核对实际缓存占用、NUMA 和 UMMU。

## 5. 本地验证边界

[内存队列对照](../pd-snapshot/bw8_provider_test.c) 用两个版本原生 `udma_u_post_sq_wr` 构造参照。两档分别把 512 项计划铺满 1024 个物理槽，连续 9 个周期，每次提交后逐字节核对整环、未发布项、WRID、队列游标和模拟门铃。每版共 9216 次新模式 READ、108 次门铃。拆分包含 7、25、95、1、32、352 条 WR。异常覆盖非空初始队列、周期不整除、越界、错误组、重复预填、信用耗尽和未排空释放。

[主机故障测试](../pd-snapshot/test_bw15_sq.py) 另测两端模式不符、错误和重复尾项、乱序、非尾错误、错误 SQ、迟到、计数不符、第二圈未写数据和释放失败。[调度测试](../pd-snapshot/test_bw15_limit.py) 检查双组、Pull、连续环及合并门铃。开发机使用 ARM64 交叉编译和 QEMU，两个版本的私有 provider 都通过加载检查。反汇编确认预填分支为 32 位 `str`，门铃前保留 `dmb st`。未在开发机上验证真实设备可见性、链路吞吐和硬件故障回收。
