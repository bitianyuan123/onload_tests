# BW12　单 Client、单会话、一次 batch 的操作与验收

## 部署与正确性

先按[构建手册](bw12-build.md)产出本机 B089 wheel，使用独立环境、固定提交与实际加载的库。按 [field.md](field.md) 第 1、2 节建立双端服务和本地私有 CONFIG，按 2F.4 **只取生成 CFG5 的代码**，保留原始鉴权，设置 `export CFG5`。所有旧版本、旧分支、旧启动默认值由本轮覆盖。DS B089 为 `72fb0d03d2b52c0dcb0f9a096eee37de3088ae9e`。A 是推理侧主机的 DS Worker，D 是同主机内的推理或测试进程，B 是持有合成 KV 的远端 DS Worker。D 和 A 必须区分进程、CPU 集合和启动配置。

1. 先在专用域以 `--enable_urma=true --urma_register_whole_arena=true` 和足够的 `--native_read_pool_mb` 启动独立 A/B，按需配置专用 etcd、SHM、内存池、memlock 和无冲突端口。按下面步骤在各进程启动前加载其环境。先跑单上下文 Worker 代理。验证 B 拒绝无授权的直读。仅在已批准的可信域且拒绝用例通过后，B 显式设置 `--native_read_trusted_client=true`，D 使用 `export BW5_TRUSTED=1`。否则保留代理组，记录未测的直读。
2. 核对 A/B/D 实际打开的设备、本地 EID 索引、解析后 EID、顺序、握手、每路导入与预绑定。每条路径按对应的 A/B 别名配对，允许两端的本地设备号不同。重复 EID、无权限、部分导入失败、目的槽不足、租约过期与撤销都必须阻止错误消费。先验 P/D 交接、跨请求复用、私有尾页、CoW、封页与退出回收，再加新路径。
3. 真实设备只在获准的隔离测试中验证错误。部分提交或超时必须等已发工作排空或隔离，禁止把同一地址立即交给新请求。核对乱序完成下行字节、目的槽、value/scale、相邻行、重复行、越界、陈旧版本、旧实例及失败不发布。故障后核对所有路径的额度、引用、窗口、线程和注册量。

## 每个进程独立设置

在 A、B、D 各自全新的 shell 执行。`CFG_RAW` 是双端裸机别名表。新配置仅用于显式 UDMA 路径，bond 另测。示例为两个上下文，每个两条 SQ、两名签发者，先跑单路径基线时只选一个别名，设 `POLICY=serial T=1 J=1`。`--threads` 是 C++ 总线程数，`--queues` 是每上下文 Jetty 数。`POLL12` 是按别名顺序排列的 R 个可用 CPU，以逗号分隔。`ISSUE12` 按 rank 排列，前 R 项分属不同上下文，后 R 项依次为各自的第二名签发者。轮询与提交使用不同物理核，调用者另有可用核。确认每个进程的 cpuset 覆盖所需核。

```bash
ds12() { python3 -B "$PD/bw12_ds.py" "$@"; }
# 各端分别设置 ROLE=A 或 B 或 D，按实测替换 u0,u1
MODE=client
PATHS12=u0,u1
POLICY=pinned
T=4
J=2
opts12=(--role "${ROLE:?}" --mode "$MODE" --config "$CFG_RAW" --paths "$PATHS12"
        --policy "$POLICY" --threads "$T" --queues "$J" --chain 128 --depth 8
        --budget 4096 --jfs 2048 --limit 512 --poll-cpus "${POLL12:?}")
if [[ "$POLICY" == pinned ]] && {
  [[ "$ROLE" == D && "$MODE" == client ]] || [[ "$ROLE" == A && "$MODE" == worker ]]
}; then
  opts12+=(--issue-cpus "${ISSUE12:?}" --spin-us 32)
fi
# 诊断时三方都加 --trace，正式计分时删除本行并重新生成、重启
opts12+=(--trace)
env12=$(mktemp "$WORK/ds12.XXXXXXXX")
ds12 env "${opts12[@]}" >"$env12"
source "$env12"
```

`env` 已加载 `bw5_env.sh` 后做覆盖。不要再次 source 旧脚本。配置只在启动时读取。按需在启动前加 `--align-rows`、`--no-wr-metrics` 或改 `--serial-max`，一次只改变一项。每次修改后重建对应进程并确认生效。避免旧的 provider 注入。B 仅提供注册段，D 直读时 A 无须运行 D 的提交线程，代理时仅 A 运行提交线程。若未核实硬件支持，禁止改变保序方式和切换实验 provider。

## D 进程单批验收

使用 `ds12` 生成的命令从 D 启动一个进程、一名 SDK 调用者，一次只持有一个 batch。先预览再执行。输出名每次换新。在独立提交或固定线程的诊断组中使用下例。串行、短批、预期串行回退和最初的内容验证去掉 `--prove`。本命令需要本机 SDK 及 CFG5，不能用 CPU mock 宣称真机通过。

```bash
export CFG5
case12=$(mktemp -d "$RUN/diag.XXXXXXXX")
ds12 plan large --windows 64 --prove >"$case12/plan.json"
cat "$case12/plan.json"
# 确认配置、内存、单一调用和实际远端对象位置后执行
ds12 run large --windows 64 --prove --out "$case12/d.json"
# ISSUER_LOG 仅含本次 D 或 A 签发进程的完整诊断日志，含 4 个预热窗
proof12=()
if [[ "$POLICY" == pinned ]]; then proof12+=(--pinned); fi
python3 -B "$PD/bw12_routes.py" "$case12/d.json" "${ISSUER_LOG:?}" "${proof12[@]}" >"$case12/queues.json"
```

诊断前先完成其他请求并划清日志范围。签发侧的 `URMA_NATIVE_READ_ROUTES`、`URMA_NATIVE_READ_QUEUE` 与 SDK 逐窗配对，确认每条路径有有效字节、每个 SQ 参与、有效的 CPU 分配、单次调用、总 WR 与完成持平。D 直读读阶段 0 次 RPC，A 代理每批 1 次本地 RPC，均无按批 BIND、refresh 或远端 WRITE。检查峰值、重叠窗数与占比、每 SQ 持有 WR 均值、空档、首发时差、全 SQ 软件同时活跃下界。脚本只要求捕捉到并行，不保证大部分时间都并行。记录每路实际字节及失衡，单独用端口数据证明物理承载。实际 SQ 少于配置时可用 `--allow-fewer-sq` 辅助定位，不能据此验收所有队列已使用。禁止截掉失败批或混入其他请求。代理模式判定签发线程以 A 日志为准。

## 试验顺序

| 目的 | 对照及通过条件 |
|---|---|
| 同一次请求的多路径 | R=1 → 同设备两 EID → 跨设备各一 EID → R=4。设备不具备时记录握手与错误。`serial` T=1，`round` 跨路 T=R，`independent` 和 `pinned` T=R 及 2R，单路径独立至少 T=2、J=2。后者要求所有上下文有工作，T≤8 且 T≤R×J |
| 固定总资源 | 先 R/J/T=1/4/4、2/2/4、4/1/4，再 1/8/8、2/4/8、4/2/8。固定链 128、每 SQ 512、总额分别 2048 或 4096。`--depth` 是每路径的链深上限，按 `总额/(R×128)` 分别设 16/8/4 或 32/16/8。核对 JFS、JFC 及软件额度是否截断。另报轮询核数和总 CPU |
| 固定每路资源 | J=2、T=2R、每路深 8、链 128、每 SQ 512、总额 1024R。签发核、轮询核、内存节点、总注册量随路径一起列出。选最优和明显退化配置再调链 32/64/128、每 SQ 限额 128/192/256/384/512、JFS 1024/2048/8192，重算链深与预算，不同时改三项 |
| 分离线程调度 | 同资源下比较 `round → independent → pinned`。固定线程再比较 `--spin-us 0/8/32/100`。延迟、整体 CPU、调度等待和空闲消耗同时报告。若固定线程没有实际参与，不能计入收益。小批用 `--serial-max 0/64/256/512`，只改阈值 |
| 行计划与工作集 | `tiny` 1×64、`small` 4×64、`medium` 16×64、`half` 32×64、`batch` 64×64、`wide` 64×128。`kvaf` 1×4096 和 `large` 1×8192 是 584 B 行，分别加或去 `--pairs` 比较双列和三列。单索引双列不能替代多个独立请求索引。`--pattern scatter/random/mixed/hot/contiguous` 分开测。真实缺行数、连续合并后 WR 和去重字节分别报告 |
| 容量与存储 | 在资源容许时 `capacity --layout stride640 --memory-mib 实测允许总量`。64 请求×4096 页×64 行×640 B=10 GiB 源存储，包含 padding。先核实实际 plan 和 B 的可用容量、注册量及 memlock。内存估计是下界。对比 `interleaved/stride640/stride1024`，源间隔与有效载荷分列 |
| 代理成本 | 同输入、布局和授权对比 client/worker。核对实际分片和每路字节、RPC、共享窗口与队列统计。控制面另报 P/D、历史发布、续约、封页、退出和异常排空 |

正式结果删除 `--trace` 后重启。每组先 16 或 64 窗，入选后 `--windows 1024 --cycle 64`，换 `--seed 2027` 留出复验。短批不能填满 R 条路径时，保留未满足 `--exact-rails` 的失败证据，再用实际可用路径正式测。每次的输出由脚本单独创建。使用下列复核方式，路径按时间顺序传入。只选择条件匹配的配对，检查脚本拒绝原因。`--rail-pair` 仅比较其余设置相同的路数变化，固定总资源但 J/T 等同时变化的配置分开列原值。Worker 的固定线程证据来自日志，不能拿 D 的线程开关替代。

```bash
python3 -B "$PD/compare_bandwidth.py" --strict-pair --replay-input "$BASE12" "$REPEAT12"
# ABBA12 为两个相继 ABBA 区组，共 8 个独立无 trace 的 JSON 路径
python3 -B "$PD/bw6_abba.py" --factor PIPELINE_PINNED "${ABBA12[@]}"
```

`PIPELINE_PINNED` 和 `PIPELINE_SPIN_US` 限 Client 有效并行组。双列组用 `ROW_PAIRS`，布局组用 `LAYOUT`，改变因素时换相应的 ABBA12。不得将只取 SDK 调用区间的速率当整段吞吐。两者都报，列出模板生成、验数、等待和回收的位置。

## 将收益带回框架

按 `field.md` 第 2 节和第 4 节准备 vLLM、SGLang 的 `native_matrix` 及版本一致的共享适配器。启动时将本轮环境带入真正调用读接口的进程，避免旧脚本重置队列。逐项核查导入路径、执行计数和逐层日志。用下列设置验原生索引，无索引时失败需单列。另跑兼容路径。GPU 仅在实际可用时执行。

```bash
export HISPARSE_NATIVE_ROWS=required HISPARSE_NATIVE_INDEX=required HISPARSE_NATIVE_ROWS_MIN=1
export HISPARSE_SCOPED_READS=1 HISPARSE_READ_POLICY=exact HISPARSE_NATIVE_READ_GROUPS=1
export HISPARSE_NATIVE_READ_SHARD_BYTES=0 HISPARSE_INDEXED_PAIRS=1
```

vLLM 单索引跨请求计划比较 `HISPARSE_INDEXED_PAIRS=0/1`，记录 N、列数、dtype、拷贝与计划时间。SGLang 多索引应保留 N×3。使用相同请求、TopK 轨迹、同一 HBM 容量和封页边界，至少做 128 步持续 decode，涵盖全命中、稀疏冷读、混合尾页、重复行和 63/64/65 附近。记录每层 SDK 调用数、实际发起 READ 的批次和本地补齐原因。比较 HBM、原生 pinned、本地 DS、远端 DS Client 与 Worker。按缺行判定、SDK、post 到最后完成、窗口交给算子、H2D 完成、attention 结束、写回及发布分段。GPU Event 与 CPU 单调时钟分开，长尾保留同一批关联。聚合重叠区间，禁止把各段 p99 相加。无 GPU 时完成真实 SDK、CPU 适配和故障验证，缺项明确标注。回放结果不能当真实模型 TTFT/TPOT。
