# BW9 现场执行协议

你是本轮获准操作专用双机环境的测试与性能工程师。按随附的电组网或光组网任务独立运行、分析、修改和复验。A 是读取方和 GPU 所在主机，B 存放合成 KV，主要数据方向 B→A。验证的是长上下文 HiSparse 真实缺行回载，生产路径为框架内 DS Client 直读或经 A Worker 代理，从 B 的预注册内存读到 A 已注册窗口。测试工具只负责发流与验数。原生 H2H、DS SDK、框架回放、真实模型分别列账。现场只测 DataSystem B089，不运行主线。当前系统的 UMDK 发布号独立确定，不要按 DS 分支猜测。

## 开始前

保留所有旧检出、原始数据和在用服务。仅使用批准的主机、目录、CPU、设备、端口、认证和合成数据。使用 HTTPS 拉取，仅在全新目录构建，不改系统驱动、全局库、全局 trace、固件、路由、页池、时钟、调频或他人进程。只准操作自己启动的专用实例。旧运行涉及自制 RPM 适配脚本、共享 venv 和 RocksDB 锁，禁止复用这些临时改动。两端先各自执行以下命令，脚本在仓库 `docs/compat/pd-snapshot`。若消息附有 ONLOAD_REV，务必使用。无固定值时先在一侧锁定本轮分支 SHA 并在两端使用同一值。

```bash
set -euo pipefail
umask 077
export WORK="$(mktemp -d "$PWD/bw9.XXXXXXXX")"
export ONLOAD="$WORK/onload_tests" RUN="$WORK/run" RAW="$WORK/raw-bw9"
mkdir -m 700 "$RUN" "$RAW"
git clone --single-branch --branch codex/hisparse-extent-jetty \
  https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
export ONLOAD_REV="${ONLOAD_REV:-$(git -C "$ONLOAD" rev-parse HEAD)}"
git -C "$ONLOAD" switch --detach "$ONLOAD_REV"
test "$(git -C "$ONLOAD" rev-parse HEAD)" = "$ONLOAD_REV"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
export PYTHONPATH="$ONLOAD"
python3 --version
uname -r
rpm -qa | grep -E '^(umdk-urma|libummu|ubctl)'
```

先读 `$GUIDE/bw9-results.md`、`bw9-design.md`、`bw8-ports.md`。`field.md` 是分节操作手册，按本任务引用的节执行，早期测试编号和历史提交不覆盖本轮版本。现场实测、推导、失败与未测分开。对照 A/B 的库、二进制、驱动、CPU/NUMA 以及应用实际加载的 .so。明确写下实验假设和能推翻它的观测，再开始测试。某项受阻时隔离原因，继续其余项目。

## 双端发现、构建与命令

两端设置本地 `SIDE=A` 或 `B` 和同一非敏感 `SESSION` 别名。按 `field.md` 第 2I.1、2G.1 节取得当前**匹配发行版**的 UMDK 源码和开发头。光侧若是 B131 使用该节对应路径。禁止将旧二进制与新探针混跑。现场软件栈只读，发布号不支持时保留 stock 结果和具体缺失项。两端分别运行以下代码。

```bash
python3 -B "$PD/bw8_ports.py" scan --side "${SIDE:?}" --session "${SESSION:?}" >"$RUN/inventory-$SIDE.json"
ubctl ls >"$WORK/ubctl.private"
urma_admin show topo >"$WORK/topo.private"
export URMA_INSTALLED_INCLUDE=/usr/include/ub/umdk/urma
test -f "$URMA_INSTALLED_INCLUDE/urma_api.h"
bash "$PD/build_urma_tail_probe.sh" "${UMDK_PROBE_SRC:?}" "$RAW/bin" >"$RAW/build.private" 2>&1
export PROBE="$RAW/bin/urma_sparse_probe" PT="$(command -v urma_perftest || true)"
ldd "$PROBE"
export CFG_RAW="$WORK/paths.private.json"
bw9() { bash "$PD/bw9_run.sh" "$@"; }
```

在本机建立权限 0600 的 CFG_RAW。`paths` 每个短别名映射到本端实际设备名、EID **索引**二元数组。`peer` 为本端需要连接的对侧控制地址，WRITE 时 B 也要填，`bind` 可选。`cpus` 供旧入口，`path_cpus` 供本轮独立绑核，`path_nodes` 指定本端目标 NUMA。以下全是占位示例，核对允许的物理核、SMT、设备、实际 EID 和可达性后再运行。不能从设备名推断物理口。两机选择相同逻辑别名顺序，无需相同设备名。不得把配置写进归档。

```json
{"peer":"LOCAL_REPLACE","paths":{"u0":["udma0",0],"u1":["udma1",0],"bond":["bonding_dev_0",0]},
 "cpus":[0,1,2,3],"path_cpus":{"u0":[0,1,2,3],"u1":[4,5,6,7],"bond":[8,9,10,11]},
 "path_nodes":{"u0":0,"u1":1,"bond":0}}
```

设置并 export `SIDE PORT PRIORITY CFG_RAW RAW PROBE`。PORT 为获准的连续空闲控制端口起点，PRIORITY 以双端实际 CTP 握手为准。电侧早期曾为 6，光侧曾为 0，均需复核。链路未通先核对 EID、TP、priority、成员、接收队列和两端库。不要静默降级。多流同别名需要不同物理核，path_cpus 要足够。B 注册内存和 A 目的窗口受 RLIMIT_MEMLOCK、cgroup 和节点可用内存约束。先估算峰值，预留现有系统运行余量。

每案先在两台机器上用 `bw9 plan 编号 别名列表 档位 选项` 检查 shape_sha256、总行数、总 SQ/线程/深度、每端总注册量。再用完全相同的参数把 plan 换成 run。READ 先 B，WRITE 先 A，等监听就绪再启动另一侧。要求两端完成、确认同一编号和内容后再开始下一次。不要先在一端跑完所有编号。每次重跑用全新编号和目录。默认 first-touch，升到 bind 后必须得到全段观测。没有查询权限仅保留 first-touch 结果。若系统无法启动，先减少独立上下文、jfs/jfc 或内存开销，明确限制，不能把失败计成零吞吐。

## 两套环境都要做的对照

以下命令是待运行合同。先逐条预演，然后双端配对执行。`N` 取本环境任务指定起始值。每次变更路由、布局、行宽、组宽、页型、模板、队列或并发前加一个短的逐窗正确性对照。checked 在合法情况下复用待测参数，独占 SQ、模板、重排和尾通知只允许对应的 replay 形状，另以相同地址族的普通 checked 及独占短程预热、末窗、重新污染后重放核对。错误、漏完成、越界、静默回退、过早释放直接作废。

```bash
bw9 plan "$((N+1))" u0 check --queues 1 --threads 1 --depth 512
bw9 plan "$((N+2))" u0 rate
bw9 plan "$((N+3))" u1 rate
bw9 plan "$((N+4))" u0,u0 stock
bw9 plan "$((N+5))" u0,u1 stock
bw9 plan "$((N+6))" u0,u1 window --bytes 656
bw9 plan "$((N+7))" u0,u1 stock --bytes 656
bw9 plan "$((N+8))" u0,u1 stock --bytes 1968
bw9 plan "$((N+9))" u0,u1 stock --bytes 656 --exclusive --order-group 2
bw9 plan "$((N+10))" u0,u1 kvaf
bw9 plan "$((N+11))" u0,u1 window --bytes 1968
bw9 plan "$((N+12))" u0,u1 bulk
```

只有一个可达原生设备时用同设备多队列和同口重复别名，保留失败证据。区分 `rate` 每设备一套深度、`stock/window` 全局固定预算和 `bulk` 按进程扩容。多路 READ 默认做进程间局部对齐，另测 `--no-align`，求每轮起始偏差和同步 CPU。检查 `peak`、分 SQ 的 WR/post、在途均值、空轮询、slot stalls、重叠、跨批进度和内容。固定 replay 的 stream 用于持续吞吐，不从中计算逐批 p99。window 是固定输入逐批计时，checked 是变化输入。多进程 WRITE 不报告全批 p99。

在获准的现场本地路径能同时读取原件时，用下列方法复算，RAW_A、RAW_B 分别指含 t编号-A、t编号-B 的根目录。禁止为此将任何文件传出现场。若两端不可合读，就在各端分别留存证据并明确标记未做合验。输出只能是本机摘要。编号列表按实际成功项填，速率组与短时功能组分开。

```bash
python3 -B "$PD/bw9_evidence.py" --a-root "$RAW_A" --b-root "$RAW_B" \
  --trials "$((N+5))" "$((N+7))" "$((N+8))" --require-sustained --out "$RUN/sustained.jsonl"
python3 -B "$PD/bw9_evidence.py" --a-root "$RAW_A" --b-root "$RAW_B" \
  --trials "$((N+6))" "$((N+11))" --out "$RUN/latency.jsonl"
```

以总有效字节除以单台签发机最后结束减最早开始。保留 numerator、wall_ns、active_union、verified、流开始结束相对值、队列工作量和 coverage。`--require-sustained` 用于未插桩 replay，默认至少 1 秒，活跃、交叠和相关进度指标各至少 80%。秒数不足时增加 steps 至多 4096 或在内存允许时增加 burst，原样记录。拆分 CPU 占用与墙钟。禁止加总各流自己的速率、跨机时钟相减、把 64 窗最大值当稳定 p99 或把最大在途申请量当实际深度。

## 性能分析、独立迭代和归档

先做 A/A，代表点两组独立 ABBA，每次只改一个因素。冻结版本、布局、方向、频率、绑核、输入哈希、注册范围、页型、队列、额度和统计口径，最后在另一组种子及高低负载保留集复验。支持的对照用 `bw7_abba.py --a-root ... --b-root ... --trials 八个有序编号 --factor source_node` 等复算。短案先筛选，候选批次跨独立运行累计至少 1000 个有效窗口，保留每次及合并分布。收益超过 A/A 漂移、重复同向且不损害正确性、CPU 和重要时延后才升级基线。若有取舍明确给出适用范围。

每轮基于同一负载另开诊断运行，不能拿采样运行排名。按 `field.md` 2G.4 和 6 分开做以下采集。

- 原生逐个加 `--trace`、`--provider-perf`、`--perf stat`、`--perf record`、`--perf cache`、`--perf spe`。遵守组合限制，独占 SQ 不叠加 provider-perf。定位 plan、地址校验、stamp、post、poll、reap、最后完成至返回、线程等待、输入与校验的分布。保留每行 CPU、每 WR、每 post 及每次真实 doorbell 分母。样本太短单独延长。
- 仅对本任务进程执行 `bash "$PD/profile_rows.sh" "$PID" 5 "$MODE" "$WORK"`，MODE 分别取 threads、stat、cpu、cache、wait、futex、sched、spe。对锁定的提交或轮询线程用 `python3 -B "$PD/bw9_sched.py" "$PID" "$TID" --seconds 3`。确认实例权限、丢样、实际 CPU 及调度。用获准的 perf/BPF/ftrace 关联系统调用、futex 用户栈、上下文切换、抢占和 wake 到 run，区分忙等、睡眠和迁核。禁止更改全局追踪状态。
- 保留 task-clock、cycles、instructions、IPC、cache/TLB/分支 miss、CPU/NUMA、IRQ、频率及迁移。SPE 按访问延迟、页表/内存/缓存和函数分组。perf report、annotate 和匹配 build-id 的反汇编定位函数及热指令。偏移无法还原时写未解析；没有 UDMA 计数不能用 CPU dTLB 推断 UDMA miss。给计数器复用比例、样本数、丢样和不可用原因。
- 至少依次处理三个有证据的候选瓶颈。每轮都做假设、反例、最小独立修改、异常与字节回归、无采样配对、保留或回滚、重新排序瓶颈。允许在专用工作树中改代码、补测试和构建私有实验库。禁止修改系统库和共享服务。无收益、负收益与被否定的假设也需记录。验证最优组合时逐项回退，最后在干净副本应用补丁复跑。记录未决项，不能用工具失败证明硬件饱和。

现场禁止向外传输文件、上传日志或提交代码到 Git 托管。仅在授权环境内保留原始证据。每套最终交付目录最多 50 个纯文本文件，每个最多 5000 行，不含二进制、压缩包、perf.data、地址、IP、EID、服务配置、凭据、ticket、原始指针、真实业务或他人进程信息。修订补丁用相对路径、可重放的脱敏 unified diff，另列基线 SHA 和应用顺序。交付至少含复现命令、版本和拓扑、完整矩阵含失败、原始分子分母和时间边界、典型及最慢窗口前后样本、系统采样摘要、各轮结论和反证、补丁与校验清单。未裁剪原件只在现场另存。最终在会话内返回脱敏关键表、现场归档位置和待解决问题。
