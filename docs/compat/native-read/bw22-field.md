# BW22　现场任务的共同要求

## 立即交接

停止 BW18.1 新增试次，不必完成旧矩阵。先关掉调度器的自动续跑，让已发起的双端 trial 或 SDK 调用正常结束，完成 drain、授权释放、对象回收和必要的现场配置恢复。若在编译，保留可复用产物，避免与正式测量同 NUMA 并发。等待中的端点必须成对处理，不强杀仍持有 DMA 或 CUDA 引用的进程。异常会话按原 recovery 记录隔离，不能确认排空的资源不可复用。记录最后完成编号、在途/中断/缺测、测量配置、构建缓存、拓扑、性能数据及未提交补丁。旧结果只作历史参照。**不用依次跑 BW19、20、21 的任务书。**

本站 agent 独立执行、分析、修改、复验、回滚和归档。在有足够硬件证据前不得宣布瓶颈已消除。两站不互等或交换文件。只允许 HTTPS 读仓库，不能推送、向站外传文件、重启物理机。授权环境内可调整测试实例、专用资源、NUMA、THP 和 HugeTLB，记录原值并恢复。优先复用实装 UB 栈。只用合成数据和专用信任域，禁止将凭据、地址、恢复材料、授权票据写入交付物。

## 目标与分工

- **电站**负责本机 SDK 调优、单张 GPU 上真实 vLLM HiSparseRuntime 调优、最终四驻留和容量对比。必须依次完成 SDK 正确性与性能优化、SDK 留出验证、Runtime 优化、冻结版本、最终测量。仅 SDK 正确性通过时不能跳到最终测量。
- **光站**并行负责 B089 的多设备、多 SQ、JFC、长历史和 10 GiB 级总容量，先做同站有限窗校准。没有 GPU 也可运行 SDK。优先给出同一 Client、同一会话的有效带宽、CPU 代价和饱和点。不要将本站裸测峰值用作电站分母。
- 对照 `$GUIDE/bw21-software.md`、`bw20-design.md`、`bw20-index.md`。历史参考为电侧 584 B 裸读扫描高点 35.14 GB/s、光侧四逻辑流短时约 110 GB/s、电侧 SDK 64×128 约 2.91 GB/s。三者条件不同，均非验收阈值。开发机 B089 128×64 的 CPU 共享内存回放下降约 31%，不预设 ARM、URMA 或 GPU 有相同收益。
- 使用工具树中 BW20/BW21 脚本名。DS B089 固定 `codex/bw21-cpu-b089@3f68294873c4970b0b3d5972b51991633cf73208`。GPU 端 vLLM 为 `codex/bw20-batch-vllm@f936d37dd4d069dd480934ce00a31710eb15d0f2`。现场不编主线。无独立 owner/issuer 进程，不依赖 hisparse-lab。A 为本机 Worker，B 为远端 Worker，D 为在 A 主机运行的 DS Client 或 Runtime 进程。单边 READ 方向为 B 的源池到 A 主机接收窗口。

## 双端准备

在每台主机使用任务头给定的 WORK、ONLOAD。不同终端复用本机路径，SITE 由任务头设置。保留已有实例，所有新试次使用独立目录、端口和命名空间。

```bash
set -euo pipefail
umask 077
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export RUN="$WORK/run" RAW="$WORK/raw" DS_B089="$WORK/src/ds-b089"
mkdir -p "$WORK/src" "$RUN" "$RAW"
if [[ $SITE == electric ]]; then
    bash "$PD/bw21-checkout.sh" "$WORK/src" all
    export VLLM="$WORK/src/vllm"
    export PYTHONPATH="$VLLM${PYTHONPATH:+:$PYTHONPATH}"
else
    bash "$PD/bw21-checkout.sh" "$WORK/src" sdk
fi
export PYTHONPATH="$PD:$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
ubctl ls >"$RAW/ubctl.private"
urma_admin show topo >"$RAW/topo.private"
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE >"$RAW/cpus.private"
numactl --hardware >"$RAW/numa.private"
ulimit -l
```

1. 在旧工作目录恢复本站的私有路径配置、依赖和启动方式，复核内核、基页、EID、设备、双端路由、页型、NUMA、可用内存和 memlock。实查优先于历史信息。`CFG_RAW` 是 `bw14-common.md` 格式的本机设备别名文件。`CFG5` 在 D 指向标准 DS 基础配置，按 `field.md` 第 2F.4 节恢复。显式且不同的 `local/owner` 地址，`durable=false`、`integrity_mode=standard`、`native_read_trusted=false`、`window_bytes` 建议至少 16777216。不要设置 RH2D、服务发现、合成 transport 或 GPU 直写。
2. 按 `bw18-build.md` 第 1–4 节的实际命令执行 `bw18_build.py`。两端使用本站实装头文件与 provider。选两个非计分 NUMA，复用匹配的 RocksDB、grpc、protobuf、brpc 和 ccache。先 dry-run，再按内存和链接峰值提高 jobs。首建缺依赖时核实离线包后允许 `--allow-cold`。修改过 DS 后不能复用旧 wheel 作为本轮二进制。核对实际加载的 Worker、wheel、pybind、liburma、provider 路径、哈希和 ldd。计分前停编译。禁用 URMA mock。
3. 按 `field.md` 第 1 节的**部署参数**和 `bw18-application.md` 第 1 节启动隔离 etcd、A/B Worker，忽略旧版仓库拉取与矩阵。A/B 需显式 `--enable_urma=true --urma_register_whole_arena=true --shared_memory_size_mb=32768 --native_read_pool_mb=32768` 或按容量增加。后者是保活配额。先验 Worker 代理及未授权直读拒绝。确认专用信任域后只在 B 打开 `--native_read_trusted_client=true`。先验各物理路径的内容与保护区。切换端点、页型或队列时排空并重建受影响进程。
4. 每个角色启动前在独立 shell 生成环境。选择一个已验证设备的路径别名 ONE，ROLE 取 A、B、D。D 的 POLLS20 与 ISSUES20 各为四个互斥的逻辑 CPU 编号，A/B 的 POLLS20 各一个。预留调用、规划、服务核，不要把整个 D 绑到单核。D 的 `BW5_TRUSTED=1` 仅在专属 B 直读获准后设置。

```bash
export CFG_RAW ONE ROLE POLLS20
env22() {
    local options=(--poll-cpus "${POLLS20:?}") file
    if [[ $ROLE == D ]]; then
        options+=(--issue-cpus "${ISSUES20:?}" --fast-rows --row-sort --row-mask --bound-plan
                  --auto-fused --chain-routes --lazy-wake --wr-template --cqe-runs)
    fi
    file=$(mktemp "$WORK/role.XXXXXXXX")
    python3 -B "$PD/bw14_ladder.py" env "${ONE:?}" q4c64 client "${ROLE:?}" "${options[@]}" "$@" >"$file" || return 1
    source "$file" || return 1
    export DS_NATIVE_READ_WINDOW_KEYS=32768
    unset DS_NATIVE_READ_ORDER_BITS DS_NATIVE_READ_CHAIN_CQE
}
env22
```

## 阶段一　两站各自完成 DS SDK indexed READ

仅在 D 设置下列变量。预算根据实际可用量填写，不能通过虚报值绕过准入。`BW20_MEMORY_MIB` 是 SDK 预检预算。每组独立目录，同组 run 后 audit。失败时保留原始错误和恢复文件，调整代码、编译、设置、试验顺序后换新目录。运行中断不得把旧结果和新结果拼成一组。`plan` 不计入覆盖。

```bash
export CFG5 BW5_TRUSTED=1 BW20_MEMORY_MIB=65536 BW20_ARM=full BW20_EXPORT=packed
campaign() { bash "$PD/bw20-campaign.sh" "$@"; }
measure() {
    local stage=$1 dir=$2
    campaign plan "$stage" "$dir" && campaign run "$stage" "$dir" && campaign audit "$stage" "$dir"
}
measure probe "$RUN/probe"
```

- probe 为 48 例。看 `sdk-check/score.csv`、`sdk-scan/score.csv`。先跑 small、fixed4 ABBA 和 medium、fixed16、wide、deep64 单因素筛选。`base` 已含预注册、异步 SQ、WR 模板等。`index/pins/groups/fold/burst` 分别隔离物理索引、批固定、完成组、软件聚合、额外回收，`t1/t2/full/t8` 选择 1/2/4/8 规划线程。`full` 只作起点。核对实际生效次数和页数门槛。584 B 双段不会命中 656 B 单段快路。
- **先调优再接触留出数据**。按 `bw18-application.md` 第 2 节在同站、同路径、同序、同队列和同源池做 `bw14_ladder.py raw/run/compare`。优先 small、large、fixed16、fixed64，比较固定和 rotating。此工具的匹配裸读只支持部分 584 B 形状，不能自动套到 656 B、其他工作集或多轨。做 656 B 训练时用 `bw20_linear.py run --config "$CFG5" --memory-mib "$BW20_MEMORY_MIB" --windows 128 --seed 2027 --out 新目录`，先按脚本 `ARMS` 设 D 的物理索引等开关。584 B 可直接用 `bw12_ds.py run wide --windows 128 --cycle 64 --template-mib 512 --memory-mib "$BW20_MEMORY_MIB" --out 新文件`。每次变更前后保留原始输出；调优期间不要调用 sdk 阶段反复挑留出结果。
- 用分段和系统剖析定位后自主修改、验证、复测。固定总 8192 行对比请求数，固定每请求缺行对比 batch，记录 B256 在 584 B scale 下每请求 32 行，656 B 每请求 64 行，不能混为同一缺行数。深历史测试含 80×64、4096 页/请求，分开前 128 页及全范围。保留零放大、无重复绑定与失效检查。核对调度、实际并行规划、WR 组装、队列断供、CQ 回收及每轨有效字节。SDK 通过性能迭代停止条件后再固定候选。
- 冻结代码、构建、拓扑和候选后执行下方命令。SDK 新版 584 B 通过独立页行偏移产生留出轨迹，656 B 独立检查两组有序窗口不相交。不得用训练数据替代。若所有候选都退化，SDK 仍选择表现最好的非 base 作为对手完成与 base 的配对，Runtime 可选择 base。新代码若在留出后继续调参，须另选从未见过的种子并更新验证脚本，原留出降为探索数据。

```bash
export BW20_ARM="${CANDIDATE:?choose a measured non-base arm}"
measure sdk "$RUN/sdk"
```

验收 584 B 两阶段共 132 例，其中 probe 48、scale/fixed/deep 68、holdout 16。656 B 六个 batch、两种种子各四臂，共 48 例。取 `sdk-*/score.csv`、`linear-*/`、`linear-matched.audit.out`，检查每条轨迹、配置、有效字节、RPC、分段、资源释放。记录 SDK 最优版本、停用项、配置、局限与独立复测结论，随后进入本站专属任务。两站均保留退化点。
