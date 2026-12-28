# 电组网任务　从裸 READ 到同一批 DataSystem Client READ

此任务和 [BW10 执行协议](bw10-common.md) 一起执行。建议续用本环境 BW9 会话，等 BW9 归档后再开始。主要交付是单进程、单会话、一次 SDK 调用条件下的 READ 收益、剩余差距与最优参数，编号从 31000 起。优先级为 Client 直读、Worker 代理、最后才是 WRITE 对照。允许自主开发优化和复测，现场禁止向外传文件和 git push。

## 1　复现与分离调度开销

原始证据保留在现场。对齐 BW9 真实使用的路径、内存布局、输入集合及环境变量。先复核一个原厂工具对照和一个原始探针，重放 BW9 代表点，包括达到最佳带宽的点及退化点。对同一裸设备在两个线程、四条独占 SQ、相同总在途预算下做下列试验。无独占条件时继续常规逐 WR 和 DS，不绕过检查。

```bash
bw9 plan 31001 u0 check --queues 1 --threads 1 --depth 512
bw9 plan 31002 u0 small
bw9 plan 31003 u0 large
preview10 u0 aiv-aiv-each-584 31010 --steps 16
# 双端核准后分别运行，READ 先 B 后 A
bw10 run u0 aiv-aiv-each-584 31010 --steps 16
```

第一个例子中的 31001～31003 同样要用 run 实际执行。后续每个名称都先 `preview10 别名 名称 新编号 [选项]`，再 `bw10 run 别名 名称 同编号 [同选项]`。统一记录禁用或开启的全部开关。

1. `aiv-{base,aiv}-{each,tail}-584` 四格，`pull-{base,pull}-{each,tail}-584` 四格。大括号逐项展开。先保持逐项通知比较调度，再固定调度比较通知。相同策略补测 656 B。参考组每 8192 行 AIV 64 post，尾通知 32 CQE，Pull 256 post，尾通知 8 CQE。逐 WR 均为 8192。先除掉 burst、steps 和设备数的影响。检查后序组未在旧组结束前覆盖原目标，异常组不发布。
2. 优胜与退化各取一点，用 `--stats`、`--trace` 和 `--perf stat` 的独立运行对照。看 `pending_wr_ns`、空档、组间偏斜、轮询核、锁、CPU/行。固定四个 SQ 改 T=1/2/4，固定 T=1 改 SQ=1/2/4/8，名称 `sq-q4-t2` 等。改变配置前先确认物理核可用。再择点测 `depth-d1024/2048/4096/8192/16384/32768`，保持 JFS/JFC 和链宽不变。`jfs-512/1024/2048/4096/8192`、`jfc-1024/2048/4096/8192/16384` 单改建队列深度。若额度变化没有改变观察均值，给证据。
3. 对 `aiv-aiv-{each,tail}-p99-{256,8192}`、`pull-pull-{each,tail}-p99-{256,8192}` 做单批计时。小批预算不代表能发满配置，单列填充、排空与有效 SQ。按 `field.md` 2I.3 在匹配私有 provider 可用时加 `--template` 复测参考点和退化点。核对实际私有库与计数，不动系统库。

## 2　构建 B089，验证真实发起路径

```bash
export DS_B089="$WORK/ds-b089" VLLM="$WORK/vllm" SGLANG="$WORK/sglang" LAB="$WORK/hisparse-lab"
bash "$PD/bw10-checkout.sh" "$WORK"
test "$(git -C "$DS_B089" rev-parse HEAD)" = 20124679940b5cd005cefd06351019dc51a0c252
(cd "$DS_B089" && bash build.sh -M on -T on -X off -P on -j 2 -i on)
```

先准备获准依赖和新 venv。必要时使用 BW9 已验证的等价编译命令并记录差异。框架拉取失败不影响已固定的 DS。按 `field.md` 第 1、2、2F.4、2G.3、2C.2 节启动专用 etcd 和双端 Worker，每个实例用独立端口、日志、临时目录和 `--rocksdb_store_dir`。验证 wheel、动态库、pybind、Worker 实际加载路径和哈希。先跑 Worker 健康检查、未授权 Client 拒绝、P/D 交接与释放。仅限获批隔离信任域，在 B Worker 明确开 `--native_read_trusted_client=true`，并在 D 设置 `export BW5_TRUSTED=1`。未获准则记录限制、继续 Worker 和裸 READ。

在专用 A Worker 启动前和匹配的 D shell 内各执行配置。每次换配置都在全新进程中应用，Worker 路径必须重启自有 A Worker。指定本地私有 CFG5，核对窗口至少容纳 4,784,128 B 加保护区，预留 trace bank、注册区及系统余量。SDK 需要的 PYTHONPATH 参照 2F.4，不能混入旧包。第一次用 BW9 的匹配参数，然后新旧实现对比。

```bash
export CFG5="${CFG5:?set local DS config}" BW6_PYTHON="$(command -v python3)"
source "$PD/bw10_ds.sh"
bw10_read 1 1 32 32 512 1024 0
# A Worker 按上述设置启动并健康后，在 D 进程运行
bw10_indexed plan worker large 64 "$RUN/w0.plan"
bw10_indexed run worker large 64 "$RUN/w0.json"
# 仅在已获准 Client 直读时运行
bw10_indexed plan client large 64 "$RUN/d0.plan"
bw10_indexed run client large 64 "$RUN/d0.json"
python3 -B "$PD/bw5_ladder.py" --a "$RAW_A/t31003-A" --b "$RAW_B/t31003-B" \
  --ds "$RUN/d0.json" "$RUN/w0.json"
```

若原件不可合读，分端验数并注明缺少合验。只有实际输入、布局、步数、有效字节与提交几何一致的 ladder 才比较分层增量。检查源注册、目的窗口注册、`extra_bytes=0`、内容、`binds=refreshes=rpc_write_batches=0`，Client 的 `rpc_calls=0`，Worker 每批一次本机调用。每批 warmup 之后区分 P/D、元数据、授权、组装计划、post、credit、poll、唤醒、返回、GPU ready。小批 4×64、 中批 16×64、大批 1×8192 分别 149504、598016、4784128 B。固定 64 个窗口循环与真实变化输入分表。

## 3　同一批多 SQ 补发

`bw10_read J T L C W F P` 分别为 Jetty 数、C++ 提交者数、链长、每 rail 链额度、全局 WR 额度、JFS、独立补发开关。D 仍是单个 inline 调用。示例调用适用于 Client，各点使用新输出。先 `P=0` 再 `P=1`，额外加 `BW10_PROVE_PARALLEL=1` 做强校验，失败先查实际调用、队列和并发，不得视作多 SQ 收益。

```bash
bw10_read 4 2 128 16 2048 1024 1
bw10_indexed plan client large 64 "$RUN/d1.plan"
BW10_PROVE_PARALLEL=1 bw10_indexed run client large 64 "$RUN/d1.json"
bw10_trace
bw10_indexed run client large 64 "$RUN/d1-diag.json" >"$WORK/d1.stdout" 2>"$WORK/d1.stderr"
```

查 `[URMA_NATIVE_READ_SQ_PIPELINE] active=1` 及每批诊断记录，按启动配置确定实际日志位置。若 4 个 warmup 和 64 个正式 batch 都恰为 8192 WR、64 次 post、4 SQ，从这次 D 的独立日志提取完整调用区间，用以下命令。若有额外自检、合并或低于四条 SQ，先按同一批次原始计数拆分核对，保留缺口证据，不得填数通过。

```bash
python3 -B "$PD/bw10_queues.py" "${D_LOG:?isolated log}" --batches 68 --wrs 8192 --posts 64 --queues 4 --pipeline 1
```

1. **先验证单变量**。J=4 T=2 L=128 C=16 W=2048 F=1024，P=0/1。用 `bw10_read` 重置诊断。检查 `parallel_post_groups`、`parallel_posts`、`parallel_overlap_groups`、`peak_posters`、实际 SQ 数和 TBB 核分布。P=0 仍可使用原并行调度。P=1 仅在一个活跃 rail 时有效。Worker 用同一输入补一组，依据 A 端日志确认，不能拿 D 的环境变量证明 A 的执行。
2. **看转折点**。J=1/2/4/8，T=1/2/4/8 且 T≤J。T=1 时 P=0。单改 SQ 或线程数，预算固定，核对共享 JFC 余量。链长 32/64/128，通过 C=64/32/16 固定 W=2048。固定 L=128 C=64，W=512/1024/2048/4096/8192，F=1024/2048/4096 分开扫。先用大批，随后中小批反证过度并行。根据实测分别在 `bw10_read` 后设置 `DS_NATIVE_READ_SQ_MIN_PIECES=0/512/2048` 并 export，确认小批回到旧调度，避免将门槛当作强制单线程。测试轮询和提交者同核竞争、近端独立核、远端 NUMA。TBB 不保证固定核，必须以调度观测为准。
3. **正式配对**。每个候选 1024 窗，每次重建 D，循环 64 个计划，按实际顺序把八个文件传给 `python3 -B "$PD/bw6_abba.py" --factor SQ_PIPELINE "${runs[@]}"`。只用于满足激活证明的 Client。分别比较 JETTIES、SUBMITTERS、WR_BUDGET。用 `BW10_SEED=2027` 另做保留集。跑 1/2/4 D 进程、同会话争用、取消、超时、回收、首个未满页和封页边界。以预算准入，按 `field.md` 第 3、3B 节扩至 10 GiB。GPU 可用时用真实适配器做 128 步全冷和高命中，固定缺行计划对比框架 pinned、本地 DS、远端两种 READ 和 HBM。分清 SDK 返回、GPU ready、仿真和模型计时。

## 4　WRITE 仅验证备选方案的代价

READ 基线完成后再做。先用 `read-batch`、`write-batch-g1/5/9/13` 和 `pack-r13/64/112` 一线程一队列相同布局、相同 CPU 资源、256 步筛选，候选 `--steps 1024`。报告打包 CPU、复制字节、`pack_ns`、`transport_ns`、总 elapsed 和共窗。B 侧每轮重拷，不能用预先打包的连续大包替代。只有裸探针支持 CPU 打包对照。

DS 对照用新的专用 A、B 和 D shell，均 source `$PD/bw10_ds.sh` 并执行 `bw10_write_control 13 64 832 4`。B 启动专用 Worker 时追加 `"${BW10_WRITE_FLAGS[@]}"`，A 以配置后的环境启动，D 仅调用 `bw10_indexed plan worker large 64 "$RUN/g4.plan"` 和 `bw10_indexed run worker large 64 "$RUN/g4.json"`。按 `13 20 256 1`、`13 64 832 1`、`13 64 832 2/4/8` 顺序一次改变一个独立因素，链长和 SGE 总预算的联合变化另列。检查 `rpc_write_batches`、实际 WR/post、`pipeline_cap`、`peak_depth`、B CPU、RPC 入队与响应、完成后可见性。若 peak_depth 没上升，分析共享额度和队列。失败及部分提交不可发布，等待回收后才换模式。结束恢复 READ 环境。不能用裸 WRITE 代替 DS 结果。

## 5　收尾

按共同协议做有反例的三轮以上优化。优先消除供给空档、跨核共享和短批退化。输出一张同负载分层表、一张 J/T/深度转折点表、一张分段和慢窗归因表。推荐可复现 READ 参数、范围、退化和回退条件。另表说明 WRITE 的真实成本与局限。所有交付只保留在现场。
