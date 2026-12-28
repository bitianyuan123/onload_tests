# 电组网 Agent　重算 BW8，验证 DS 短批与多轨

你负责电组网，使用 `N=12000` 开始共同编号。在[执行协议](bw9-common.md)基础上完成以下任务。光侧独立负责四口与 KVAF 数值对照。电侧优先把 DS 失败项变成可诊断结果，证明新优化在真实 SDK 和框架回放的适用范围。不要把两套环境指向同一个集群。

## 一　先验证上轮结论

1. 只读定位现场 BW8 的 `electric-raw` 和 `B-raw`，先核对归档第 292–616 行或现场原有摘要哈希。保留旧 onload_tests `785f5d73`、B089 `d3cc509f`、实际启动命令和打包身份。在两端原件可合读的批准路径执行下面的复算。用新输出路径，缺项逐条记录。若连旧 summary 都找不到，明确缺少的证据并用新编号重做。原件 hash 对不上或日志不完整不得算合验。
2. 针对 9016、9025、9067、9070、9440 查原有汇总脚本是否误用了各流速率和。输出每路时长、有效字节、最早开始、最晚结束、流间重叠、series_GBps、原摘要与差额。回查 9037、9038 的全时段和活跃区间。t9045–9059 的 WRITE 签发者是 B。
3. 查清 `dual-b-railpar` 与 `dual-c-railpar-rr` 是否不同试验。拒绝和通过逐条归属，分开 329/335 ns/WR 的来源。查预算 1024 的实际 A Worker 和 D 启动变量、过早启动、模板的无效 -b/-c 组、streams 失败 rank 和最先异常。不能从空文件得出回退结论。

```bash
python3 -B "$PD/bw9_evidence.py" --a-root "$OLD_A" --b-root "$OLD_B" \
  --trials 9016 9022 9024 9025 9037 9038 9045 9049 9055 9059 9067 9070 9440 \
  --out "$RUN/old-audit.jsonl"
```

## 二　复测 NUMA，取得未插桩的数据面参照

先完成双端发现和共同组。复查 u0/u1 是否仍是两组可独立工作的原生设备。按同端口、同核、同配置，仅换 B 端 path_nodes 内容做两组 local/cross/cross/local。用 `--placement bind`，检查真实 observed_node、query_errno、内存覆盖和系统干扰。A 固定，下一组固定 B 只变 A。再只换提交核与轮询核，切勿把设备、CPU 和内存同时换掉。无法核实绑定时降为 first-touch，结论按相关性表述。按共同协议另跑双路交替以及不对齐对照。

```bash
bw9 plan 12101 u1 rate --placement bind
bw9 plan 12102 u0 small
bw9 plan 12103 u0 large
bw9 plan 12104 u0 large --chain 128
bw9 plan 12105 u0,u1 stock --bytes 584 --no-align
bw9 plan 12106 u0,u1 stock --bytes 584 --placement bind
bw9 plan 12107 bond bond --provider-perf
```

核对 u0 裸设备和 BALANCE 的 post 计数。未确认成员或 priority 时不要套用之前配置。对模板和组尾的速率只作短复核，本环境将主要时间留给 DS。

## 三　干净构建 B089，先打通失败项

```bash
export DS_B089="$WORK/ds-b089" VLLM="$WORK/vllm" SGLANG="$WORK/sglang" LAB="$WORK/hisparse-lab"
bash "$PD/checkout.sh" "$WORK"
test "$(git -C "$DS_B089" rev-parse HEAD)" = d81f5533eca9230323e89e846fdac7069e7c7141
```

按 `field.md` 1、2、2F.4、2G.3、2C.2 设置新 venv、专用 etcd、Worker、CFG5 和代码路径。若某框架网络受阻，先从 `checkout.sh` 仅取 DS 继续。离线依赖确认后使用 `cd "$DS_B089" && bash build.sh -M on -T on -X off -P on -j 2 -i on` 或记录已验证的等价 B089 构建。确认 Python、wheel、pybind、C++、Worker 和双端包哈希。每个实例显式指定专用端口、日志、临时目录及 `--rocksdb_store_dir`。不使用旧目录和共享 venv。先完成健康检查、真实 P/D 交接、预绑定、内容、未授权 Client 拒绝和回收。只有明确获批的专用信任域才能启用 B 的 `--native_read_trusted_client=true` 和 D 的 `BW5_TRUSTED=1`。

每个配置均先在 A Worker 启动 shell 和 D launcher **分别** source `bw5_env.sh` 后施加处理变量。核实全段注册、DS_UB_DEV_NAME、EID、路径、实际 NUMA、授权和远端字节。切换轨道后为该组重建双方专用连接、授权、窗口和 D，禁止借旧句柄重放。变量在进程中有静态缓存，未重新启动的修改无效。模板配置和连接设置不可被其他启动脚本覆盖。

```bash
source "$PD/bw5_env.sh"
export DS_NATIVE_READ_CHAIN=32 DS_NATIVE_READ_WR_BUDGET=512
export DS_NATIVE_READ_SUBMITTERS=1 DS_NATIVE_READ_RAIL_PARALLEL=0
# 在应用上述环境的专用服务就绪后，从匹配的 D shell 继续
export BW6_PYTHON="$(command -v python3)"
export REQUIRE_ISSUER_CONFIG=1 EXACT_RAILS=1 INLINE=1 WIN=64 TEMPLATE_MIB=384
export CFG5="${CFG5:?local DS config from field 2F.4}"
bash "$PD/bw5_ds.sh" "$CFG5" "$RUN/c32-ready" worker ready
for shape in small large; do
    PLAN_ONLY=1 CYCLE_WINDOWS=64 bash "$PD/bw5_ds.sh" "$CFG5" "$RUN/c32-$shape-plan" worker "$shape"
    CYCLE_WINDOWS=64 bash "$PD/bw5_ds.sh" "$CFG5" "$RUN/c32-$shape" worker "$shape"
done
python3 -B "$PD/bw5_ladder.py" --a "$RAW_A/t12103-A" --b "$RAW_B/t12103-B" \
    --ds "$RUN/c32-large/worker.json"
```

已批准时另起 client ready、small、large，再交替 both 和 reverse。不得用固定一个窗口的 replay 冒充 64 个不同 TopK。检查 `CYCLE_WINDOWS=0/1/64` 的生成、内存、prepare、SDK、校验和整窗差异。真正的多步还需变化输入。先分别在 1、2、4 个 D 上跑 `P_COUNT=1 WIN=8 CYCLE_WINDOWS=1 INLINE=0 PY_THREADS=1 BURST=1 bash "$PD/bw5_ds.sh" "$CFG5" "$RUN/streams-p1" worker streams`，递增时更换输出目录。逐档计划并约束 MEMORY_BUDGET_MIB，按核分组，检查跨进程重叠、同一会话并发、授权、共享池、注册预算、资源回收。失败先看本机 BW9_FAILURE、最先失败 rank 与专用 Worker 日志，区分就绪、超时、重连、校验和业务异常。不能用死等或删除验收检查换通过。

## 四　优化次序与严格配对

- 在同机、同轨、相同测试代码和输入上对照旧 32 与新 32。旧版没有签发端快照，单独记录进程实参和哈希，不能与新严格结果混写。新版本比较 32/64/128，补 96 和非整链尾。JFS、预算、线程初始固定。对照 4×64、1×8192 的 post 数、实际深度、分片、等待与错误。期望无额外限制时大批从 256 降至 64 次提交，CQE 仍为 8192。发现断链时定位是预处理、额度、端口分片、provider 或硬件限制。
- 组内严格 ABBA 用 `python3 -B "$PD/bw6_abba.py" --factor CHAIN "$RUN"/chain-{1,2}-{a1,b1,b2,a2}/worker.json`。每个目录先按时间顺序实际生成。分别试 WR_BUDGET、可用 JFS、模板、BATCH_METRICS、EARLY_CREDIT、REAP_BURST、LAZY_WAKE、不同轮询核和单会话发送 Jetty 数。记录题设值和实际触发次数，最优组合另做去掉各项的消融。32 链长也要单独确认回退风险。
- 在不同物理候选上做单轨/双轨串行、同设备多 SQ、多设备同时提交。先保持相同 SUBMITTERS、RAIL_PARALLEL=0，用 `python3 -B "$PD/compare_bandwidth.py" --rail-pair --replay-input "$SINGLE/worker.json" "$DUAL/worker.json"`，分别设 EXACT_RAILS=1/2。再在双轨内固定提交线程 2，交替 RAIL_PARALLEL=0/1，检查 ACK、每轨字节、队列等待、切换和实际并发。不要把两进程裸 READ 当作一个双轨 DS。在只有代理回退或单轨请求时禁止宣传双轨收益。
- 另开插桩轮区分本地计划、host prepare、SDK、Worker 本地控制 RPC、额度、模板、事件登记、post、poll、分发、最后 CQ 到返回、资源释放、H2D、GPU ready。追查单核 129/154 ns/WR 和双轨约 335 的原因，核对真实锁、上下文切换和访存。重算分母，不能叠加不同线程的百分位数。
- 按 `field.md` 第 3、3B、4 节，在专用资源上检查同会话、断开、取消、部分失败、超时隔离、封页边界、跨请求复用、释放后不可读和内存回落。先短小再到 10 GiB，确认容量后再扩并发。独占 GPU 可用时分别跑真实适配器 128 步持续冷页和高命中轨迹，固定 4×64 和大批，加入 HBM、框架 pinned、本机 DS、远端 Worker/Client。区分 GPU ready 与调用返回，单独记录模型可运行范围。无独占条件只报边界微基准。不要停用他人服务。

按共同协议完成至少三轮迭代，优先从 NUMA/CPU、链长与完成、双轨并发中选择当前最大瓶颈。最后回答哪些性能问题来自测试、哪些来自 SDK、哪些来自驱动或物理路径，以及选定默认配置会牺牲哪些场景。给每个结论附试验编号、反证与可重放补丁。
