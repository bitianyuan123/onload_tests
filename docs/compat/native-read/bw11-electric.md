# 电组网现场任务　把 584 B 步长收益带到真实 DataSystem

在本环境 BW10 结束并封存后执行，配合 [BW11 通用执行协议](bw11-common.md) 和 [计数器采集](bw11-counters.md)。建议同一 agent 继续。分配 51000–59999 的独立试次区间，编号与 TCP 监听端口无关。BW9 文件标题有误，先核对 UMDK B089、内核 6.6.0-145、priority 6、两控制器 Port 1，绝不预设仍然相同。优先保障 DS 实例的构建、资源和时间，裸探针和 DS 不要同时压测。

## 1. 复原 BW9 和 BW10

先找到 t22532–39 的具体形状，以及 t22540–45 的缺件原因。在旧目录只读核查两端配置、步骤、完整性、ABBA、固定地址覆盖与内容检查。结果缺失用新编号重跑，原试次保持未确认。BW9 t22521/24 的 18.54/21.63，t22528/29 的 276.3/236.7 µs，t22532–39 约 1.36 倍，都属于验证目标。用 BW10 的最快已通过 READ 和旧默认设置各重放一次。若无 BW10 资料，用下列工作点并显式记录缺失。

```bash
bw9 plan 51001 u0 check --queues 1 --threads 1 --depth 512
bw9 plan 51002 u0 small
bw9 plan 51003 u0 large
preview11 u0,u1 anchor-8192 51004
preview11 u0,u1 rotate-s640 51005 --steps 64
```

两端先 plan，检查后 B 先 A 后。上面前三项用 `bw9 run`，后两项用 `bw11 run u0,u1 anchor-8192 51004` 等。每个编号只能实际执行一次。核对两个独立设备、同设备两上下文、各自单路的真实承载。沿用 BW10 有效的 perftest 和 bulk 锚点，版本变化则重跑。bond 只有在有成员时再对照 STANDALONE、IODIE、PORT，用无插桩组和 provider 诊断组分开，不能直接拿 0.63 对 26.85 下结论。

## 2. 先排除地址重复，再看步长

1. 同一组选定参数，固定 262144 槽和注册量，依次跑 `fixed-s584/640/1024`、`repeat-s584/640/1024`、`rotate-s584/640/1024`。斜线表示枚举，例如 `rotate-s640`。每组先短测筛选，正式双路取 8192 步。`repeat-s640` 对 `rotate-s640` 用 `--factor repeat_bank`，同为 rotate 的两种步长用 `--factor source_stride`。两轮 ABBA 后，用 `--seed 4242` 留出复验。固定组补 `--burst 2/8` 验旧结论，轮换组禁止超槽。再做 `batch-s584/640/1024`。
2. 列出各布局新增容量、每次实际传输、触及页/线和地址覆盖。只改起始偏移，比较 `rotate-s640` 与 `rotate-s640-p8/p32/p60`，1024 同样做，使用 `--factor source_offset`。对照 `rotate-s768`、`rotate-s4096`。核对 B 的两个 PMCG、A 的两个 PMCG、两端单向计数与空闲窗口。保持 CPU 和内存位置一致。补齐后再通过只改 B 源内存、只改 A 目的内存的方式定位 NUMA。
3. 在已批准并有足够内存、memlock、注册额度的前提下，先单路 `span10-repeat/rotate`，再双路 `full-repeat-s640` 与 `full-rotate-s640`，以及 584、1024。full 总注册 16 GiB，另需本机窗口、计划、验证和系统余量。64 组完整初始化和复验耗时可能很长。起步先 64 steps，正式 2048。若内存不足只做较小的 rotate 组，严禁把稀疏跨度写成 10 GiB 全覆盖。已预留大页才做同注册量同输入页型对照。例如普通页和 1 GiB 页都加 `--source-reg-mib 2048` 到 rotate-s640，第二组再加 `--source-huge-mib 1024`，检查 smaps 与实际页型，单测 A 或 B。

## 3. B089 原生路径

两端用新的源码、独立 venv、匹配 UMDK 编译。只有匹配本轮提交的构建产物才可复用。以下为入口。

```bash
export DS_B089="$WORK/ds-b089" VLLM="$WORK/vllm" SGLANG="$WORK/sglang" LAB="$WORK/hisparse-lab"
bash "$PD/bw11-checkout.sh" "$WORK"
test "$(git -C "$DS_B089" rev-parse HEAD)" = 5a1e86e3a0db6528ef34b979f5cc5565f8d65b27
(cd "$DS_B089" && bash build.sh -M on -T on -X off -P on -j 2 -i on)
```

框架拉取受限时单独继续已核对的 B089。按 `$GUIDE/field.md` 第 1、2、2F.4、2G.3、2C.2 节启动专用 etcd 和两个 Worker，服务端口、数据目录、日志及临时目录独立。记录实际加载的 wheel、pybind、liburma、DS 库、Worker 哈希、CPU 与 NUMA。先做健康、授权拒绝、P/D 交接、可见性、续约、回收、异常会话和小批内容检查。仅在已获准隔离域为 B 开启 `--native_read_trusted_client=true`，并在 D 设置 `BW5_TRUSTED=1`。授权不足则继续 Worker 代理和其余试验。不要启用主线或独立 owner。

按手册设置 CFG5、PYTHONPATH，接收窗口至少 8 MiB，核实 Worker 的对象池和映射。以下配置在 A Worker 启动前以及匹配 D shell 分别设置。每次改参数启动新进程，Worker 路由重启本任务 A。每个 JSON 路径须从未用过，诊断重跑另分配。

```bash
export CFG5="${CFG5:?set local config}" BW6_PYTHON="$(command -v python3)"
source "$PD/bw10_ds.sh"
bw10_read 1 1 32 32 512 1024 0
bw11_limits 0 0
export BW11_LAYOUT=interleaved BW11_PATTERN=scatter
# A Worker 健康后在 D 执行
bw10_indexed plan worker large 64 "$RUN/w0.plan"
bw10_indexed run worker large 64 "$RUN/w0.json"
if [[ ${BW5_TRUSTED:-0} == 1 ]]; then
    bw10_indexed plan client large 64 "$RUN/d0.plan"
    bw10_indexed run client large 64 "$RUN/d0.json"
    python3 -B "$PD/bw5_ladder.py" --a "$RAW_A/t51003-A" --b "$RAW_B/t51003-B" \
      --ds "$RUN/d0.json" "$RUN/w0.json"
fi
```

同输入、同链长、同逻辑轨数、同窗口和同操作计数才报告分层增量。Client 的持续读取检查 `rpc_calls=binds=refreshes=rpc_write_batches=0`，Worker 每批一次预期本地调用，核对授权、注册、窗口、实际 WR 与零额外字节。按条件用已有框架 smoke 验证真实调度，明确回放与推理的差别。

## 4. 同一 batch 的 SQ 限额、串行阈值和存储对照

```bash
source "$PD/bw10_ds.sh"
bw10_read 4 2 128 16 2048 1024 1
bw11_limits 256 0
export BW11_LAYOUT=stride640 BW11_PATTERN=scatter
bw10_indexed plan client large 64 "$RUN/d1.plan"
BW10_PROVE_PARALLEL=1 bw10_indexed run client large 64 "$RUN/d1.json"
bw10_trace
bw10_indexed run client large 64 "$RUN/d1-diag.json" >"$WORK/d1.stdout" 2>"$WORK/d1.stderr"
python3 -B "$PD/bw11_limits.py" "${D_LOG:?dedicated diagnostic issuer log}" --limit 256 --serial-max 0 --trace
```

- `bw10_read J T L C W F P` 依次控制 Jetty 数、提交者、链长、每轨链深、每批 WR 总预算、JFS 容量、独立流水。它会重置新开关，每次随后执行 `bw11_limits 每SQ上限 小批阈值`。上例只在授权 Client 中执行，Worker 改 mode 并采集 A 日志。若实际为 68 个含预热的大批、8192 WR、64 post、四 SQ 独立流水，再执行 `python3 -B "$PD/bw10_queues.py" "$D_LOG" --batches 68 --wrs 8192 --posts 64 --queues 4 --pipeline 1`。
- 沿用 BW10 的资源配额复测其最优设置。固定 J4 T2，限额 0/128/256/384/512，分别看队列数、真实 peak、平均持有、吞吐、CPU、p99 和错误。J2 T2、J8 T4 补最优与退化各一组。单改小批阈值 0/256/512/1024。small 为 4×64，medium 为 16×64，large 为 1×8192。小批串行组不要强制证明并行。比对日志 serial=1 与 TBB 实际活动，若两组都未并行则没有测到该因子的收益。
- 固定胜出调度，用 `BW11_LAYOUT=interleaved/stride640/stride1024` 分别部署，三者必须始终读取 584 B 的有效行，不重用旧 manifest。`BW11_PATTERN=scatter` 为确定性轨迹，变化 seed 不会改变它。保留集使用 `BW11_PATTERN=random BW10_SEED=4242`，另做 contiguous 和 hot/mixed，报告唯一行与重复行。无效形状、超出单次调用限制必须留证，不放宽内容检查。
- 资源允许时用 `BW11_MIB` 声明核准的双端合计 MiB 预算，再按 `bw10_indexed plan client capacity 64 "$RUN/cap.plan"` 预检。64 请求 × 每请求 4096 页 × 每页 64 行，合计 2²⁴ 行，每批每请求缺 128 行。三种存储分别 9.125/10/16 GiB，4096 个 Extent，核实单对象、授权和组装上限。先小批后扩容，保留进程、DS 索引和已注册内存余量。该实验只抽取 64 套计划，和 full 地址全覆盖另列。
- 每个优胜点 1024 窗。两种布局先 `python3 -B "$PD/compare_bandwidth.py" --layout-pair --replay-input "$TIGHT" "$PADDED"`。同一 D 主机按 ABBA ×2 顺序装入 runs 数组，再执行 `python3 -B "$PD/bw6_abba.py" --factor LAYOUT "${runs[@]}"`。Client 可改为 SQ_WR_LIMIT 或 SERIAL_MAX_PIECES，单独附同进程策略日志证明激活。Worker 必查 A 的真实日志，使用同布局 `--strict-pair --replay-input`，切换路由才用 `--route-pair`。记录每块与单次结果，禁止混合有无跟踪或不同重复次数。
- 分开计算预制/重排、写入与 P/D、SDK 准入及索引、额度与调度、post、完成、唤醒、交付、GPU ready、释放。各阶段含嵌套时不相加。按共同协议独立优化至少三轮，首选实际影响持续 decode 和可用容量的因素。在窗口复用、尾页、授权或回收方面出现错误，立即停用该候选并留证。
