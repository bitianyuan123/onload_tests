# 光站　单 Client 的 SDK 并发、内存和带宽

从 BW22 继续，读[共同步骤](bw23-field.md)、[设计与复算](bw23-design.md)和[观测操作](bw23-system.md)。不要等电站。保留 B131 实装栈，使用 B089 的 DS 改造。先在单轨做好匹配校准并跑 SDK 训练，再在训练阶段插入本文各项，最后回到共同任务冻结和留出。不要执行电站 CUDA 任务。

本轮优先回答三个问题。固定 584 B 行序和几何，裸读、SDK prepared 和 indexed 逐层增加多少 CPU 与等待。固定有效字节，工作集扩展后为何变慢。单进程、同会话内并行读相对多进程上限能达到多少，先限制总资源，随后增加资源并验证物理负载。旧档缺 656 B 两个反向臂和同版本裸读，这两项需补齐。

## 设备和内存准入

- 不照搬另一站的设备、页型、端口、优先级和 NUMA。BW17 曾记录 B131、64 KiB 基页、512 MiB HugeTLB 候选及 memlock 限制，用 `getconf PAGESIZE`、`/proc/meminfo`、`/sys/kernel/mm/hugepages`、`/proc/PID/limits`、设备能力及实载库重新确认。检查服务与 shell 的限额是否不同。双端控制器编号、IODie、端口和路径从本轮记录恢复。
- 只复用 `bw19-field.md` 和 `bw14-common.md` 的端点配置和双端启动约定。设置各自的 SIDE=A/B、SESSION、PORT、PRIORITY、CFG_RAW、UMDK_PROBE_SRC。每站试次号取独立新范围，双方使用相同编号与轨迹。裸测在空闲时执行，禁止与 SDK 计分混跑。

```bash
export SIDE SESSION PORT PRIORITY CFG_RAW
export PROBE="$RAW/bin/urma_sparse_probe"
export URMA_INSTALLED_INCLUDE="${URMA_INSTALLED_INCLUDE:-/usr/include/ub/umdk/urma}"
python3 -B "$PD/bw8_ports.py" scan --side "${SIDE:?}" --session "${SESSION:?}" >"$RUN/inventory-$SIDE.json"
bash "$PD/build_urma_tail_probe.sh" "${UMDK_PROBE_SRC:?}" "$RAW/bin" >"$RAW/build.private" 2>&1
grep -Fx 'BW15_PARSE_OK threads=4 cases=128' "$RAW/build.private"
sha256sum "$PROBE" "$RAW/bin/bw14_multi.so"
ldd "$RAW/bin/bw14_multi.so"
```

- 按 `bw18-field.md` 第 1 节逐路 checked 验证数据、保护区、回绕、异常排空。按 `bw18-application.md` 第 2 节做同序有限窗。只补必要的裸测，优先 584/656 B、相同源范围、随机与连续、单 PID 1/2/4 路、链长 32/64/128。区分填充、持续、排空，保留至少三次独立长窗及短批结果。每秒看有效 GB/s、M 行/s、在途与断供比例，报告稳定区间和掉速。历史 110 GB/s 的短峰值需要持续实验支持。
- 每个窗口由唯一采集者按双端读清语义采集 `ubctl` 数据，先查帮助及本站可用字段，保留空载、单轨、并发、方向和时间范围。逻辑流、UDMA/EID、Jetty、真实活跃端口分别计数。主机 `smaps/numa_maps` 与 UMMU 映射按 `bw18-mapping.md` 分开验证。先检查 PMU 事件存在，再用 `perf stat -a -e ummu_pmcg_0/tbu_tlb_cache_hit_rate/,ummu_pmcg_1/tbu_tlb_cache_hit_rate/` 包围独占窗口。记录事件单位和并发干扰。只看到大页分配不能证明 UDMA 使用等大的叶页。只改变一个条件，比较基页/THP/实装 HugeTLB、同/跨 NUMA、4 MiB 两侧与大工作集。缺少映射级证据就标为未知。

## 多设备 SDK

先按共同要求构建真实 B089，确认 `BUILD_WITH_URMA_MOCK=OFF`、Worker 和 D 正常加载。单路完成初始化和 probe 后，在新会话重建 A/B/D。多路配置须在三者启动前分别加载。TWO 为两条单独已验路径的别名，以逗号分隔，双端逻辑顺序一致。只接受显式设备/EID。POLL_MULTI 按轨排序，D 四个核，A/B 各两个核。D 还需四个独立 ISSUES20 和额外调用核。

```bash
unset BW14_MATCH BW18_ISSUER
multi=(--config "$CFG_RAW" --paths "${TWO:?}" --role "$ROLE" --mode client --policy pinned
       --queues 2 --threads 4 --chain 64 --budget 1024 --depth 16 --limit 256 --jfs 4096
       --jfc-shards 2 --poll-batch 64 --poll-spin 2 --poll-cpus "${POLL_MULTI:?}")
if [[ $ROLE == D ]]; then
    multi+=(--issue-cpus "$ISSUES20" --fast-rows --row-sort --row-mask --bound-plan --auto-fused
            --chain-routes --lazy-wake --wr-template --cqe-runs)
fi
python3 -B "$PD/bw12_ds.py" env "${multi[@]}" >"$WORK/multi-$ROLE.private"
source "$WORK/multi-$ROLE.private"
export DS_NATIVE_READ_WINDOW_KEYS=32768
unset DS_NATIVE_READ_ORDER_BITS DS_NATIVE_READ_CHAIN_CQE
```

- 固定总资源比较 1×4、2×2、4×1 SQ，四个提交核、总在途预算 1024、C64、每 SQ 限制 256。四轨需要各一 JFC，A/B/D 各四个轮询核。再做每轨等预算对照。JFC 按 1/每 SQ 一个对比，按几何重新分配轮询核。若仅有两条有效路径，说明为何其余路径不可用。单独对照原生 bonding 时用本站实装接口，不能把 bonding 当作显式设备传入此脚本。
- 直接运行下方示例前，在新 D shell 显式设置被测策略。示例为 full，另跑 base 和实际优胜组合。按 `bw20_sdk.ARMS` 逐个取值，检查实际配置与日志。`--prove` 可在独立诊断轮要求并行，记录同时在途、各 JFC 有效完成及物理端口变化。没有证据不得把线程数当并行数。

```bash
export BW5_TRUSTED=1
export DS_NATIVE_READ_PHYSICAL_INDEX=1 DS_NATIVE_READ_LINEAR_PLAN=1 DS_NATIVE_READ_PLAN_THREADS=4
export DS_NATIVE_READ_BATCH_PIN=1 DS_NATIVE_READ_BATCH_PIN_MIN=256
export DS_NATIVE_READ_GROUP_BLOCK=1 DS_NATIVE_READ_CQ_FOLD=1 DS_NATIVE_READ_REAP_BURST=4
trial=$(mktemp -d "$RUN/rails.XXXXXXXX")
for shape in small wide fixed128 shallow80 capacity80; do
    args=("$shape" --windows 128 --cycle 64 --template-mib 512 --memory-mib "$BW20_MEMORY_MIB")
    python3 -B "$PD/bw12_ds.py" plan "${args[@]}" >"$trial/$shape.plan"
    python3 -B "$PD/bw12_ds.py" run "${args[@]}" --out "$trial/$shape.json" \
        >"$trial/$shape.stdout" 2>"$trial/$shape.stderr"
done
for op in run audit; do
    python3 -B "$PD/bw20_linear.py" "$op" --config "$CFG5" --out "$trial/linear" \
        --memory-mib "$BW20_MEMORY_MIB" --context 131072 --batch 64 256 --windows 128 --chunk 8192
done
```

`capacity80` 是总计约 11.41 GiB 历史 KV，每步读 5120 行。656 B、B256、128K 单层历史约 20.5 GiB，预留发布和回收峰值。区分历史占用与实际访问量。比较固定总预算下多轨若变慢的成因，检查分轨路由、首末轨、争锁、轮询、本地内存带宽与远端源页。独立扫描后再组合改动。按共同规则固定单路参考和优胜配置，分别在同一几何下验收，不能将不同轨数的两臂并作单因素。完成 SDK 留出后不得再按其结果选参。

## ARM 软件成本

在独立 shell 和空闲 NUMA 执行，INC 指 pybind11 的 include 根目录。该实验仅覆盖 CPU 计划、真实索引代码与共享内存复制，不计算网络带宽或 CUDA 时间。

```bash
export HISPARSE_OPS_LIBRARY="$WORK/libbw23plan.so" HISPARSE_CPU_PLANS=1
"${CXX:-g++}" -O3 -std=c++17 -fPIC -shared "$ONLOAD/hisparse_onload/native/spans.cpp" -o "$HISPARSE_OPS_LIBRARY"
taskset -c "${CORE:?}" python3 -B "$PD/bw21_routes.py" --iterations 96 --out "$RUN/routes.csv"
mkdir "$RUN/binding"
python3 -B - "$DS_B089" "$RUN/binding" "${INC:?}" <<'PY'
from pathlib import Path
import sys
from measure_rows_cpu import build
build(Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3]), shm=True)
PY
for batch in 4 64 128; do
    leg=0
    for flag in 0 1 1 0; do
        leg=$((leg+1))
        HISPARSE_CPU_PLANS="$flag" taskset -c "$CORE" python3 -B "$PD/bw21_shm.py" "$DS_B089" \
            --binding "$RUN/binding" --batch "$batch" --miss 64 --steps 128 --output "$RUN/shm-$batch-$leg.json"
    done
done
taskset -c "$CORE" python3 -B "$PD/bw21_perf.py" --out "$RUN/perf.csv"
```

若 DS 在本站确实不兼容，先按编译、ABI、设备、映射和授权分段定位，查两端加载路径并独立修复。不能用 mock 替代。仍阻塞时保留具体错误、最小复现、已尝试方法，同时推进 ARM 软件和原生裸读校准。报告真实 SDK 缺测，不得将裸读或 CPU 回放计作 SDK 验收。若 GPU 不在本站，电站承担全部 Runtime，本站无需重跑或等待。

### 恒定容量下的实际触及范围

以下在 D 的真实 SDK 环境运行。不要在 ARM 软件回放 shell 中加载已替换的 CPU 库测硬件。每个 case 使用本轮匹配的 grant 配额。测试前生成 plan，核对总容量相同。多轮交替顺序，避免首尾受机温影响。

```bash
(
  bw23_profile "$PD" snapshot
  trial=$(mktemp -d "$RUN/range.XXXXXXXX")
  for p in first128 first512 first2048 scatter; do
    args=(capacity80 --pattern "$p" --windows 128 --cycle 64 --template-mib 512 --memory-mib "$BW20_MEMORY_MIB")
    python3 -B "$PD/bw12_ds.py" plan "${args[@]}" >"$trial/$p.plan"
    python3 -B "$PD/bw12_ds.py" run "${args[@]}" --out "$trial/$p.json" >"$trial/$p.out"
  done
)
```

### 补齐调用重叠和内存效应

在上面的 ARM 软件成本 shell 建完 binding 后执行。使用两颗同 NUMA 物理核指定 `PAIR_CPUS`，CORE 取其中一个，随后跨 NUMA，不能限制在单个核上推出多核性能。每个 run 独立进程。

```bash
python3 -B "$PD/bw23_parent_slots.py" "$DS_B089" --binding "$RUN/binding" --steps 128 \
    --cpu "$CORE" --output "$RUN/parents.csv"
for leg in 1 2 3 4; do
    f=0
    if [[ $leg == 2 || $leg == 3 ]]; then f=1; fi
    DS_NATIVE_READ_PAIR_SNAPSHOT=1 DS_NATIVE_READ_FUSED_ACQUIRE=$f \
      taskset -c "${PAIR_CPUS:?}" python3 -B "$PD/bw23_replay.py" "$DS_B089" "$RUN/binding" \
       --batch 32 --miss 128 --chunk 2048 --steps 128 --trace-test >"$RUN/shm-replay-$leg.json"
done
```

* 训练期分别跑应用 584 B 的 shallow80 / capacity80，与 656 B 的固定每请求缺行对照。保留触及的父数、行排序、命中开销和 source 地址覆盖，区分同一父对象上的不同行、跨父连续行和随机行。固定 5120 行，页范围取 128 / 512 / 2048 / 4096；使用本轮内置的 first128 / first512 / first2048 / scatter，保持 capacity80 的全量历史和请求形状。核对总提交量。对照 `read_index_plan_ns`、`client_physical_resolve_ns`、授权等待、直接执行与每个 WR 的成本。
* 在总核/队列/信用固定、按设备等预算两种口径分别复测 `pair23 sdk snapshot parallel`，单独关掉 fused，再增减提交组和 SQ。测 JFC 共享和分片、链宽 16/32/64、WR 在途预算 512/1024/2048、规划 1/2/4/8 线程、批固定与完成聚合。先筛单因素，再基于证据挑组合。记录 submit service time、CQ 滞后、SQ 饥饿率、poll 空转、各 rail 字节和 WR。只用通过了能力回读和异常回归的设置。
* 端口拓扑至少做双端空载、单轨交叉、同设备异 EID、多设备四项。逐端口 TX/RX 同窗差分，读清计数器只由一个采集者读取。分别记录打开、可达、实际有流量和均衡程度。若某项受限，交回精确的不可用原因。端口标称速率与不同物理路径的联合约束须有现场证据。
* 地址范围实验分开发送和目的池。以系统实际支持的基页、THP、各档 HugeTLB 做对照，记录实际分配、memlock、NUMA 命中和 UMMU 有效粒度。先固定源变目的，再固定目的变源。UMMU 事件在同窗采样，机器无可用事件须交回 sysfs/perf 的失败信息。检查 `bw17`/`bw18` 工具的映射证据，不能从 VMA 页大小直接推出 DMA 页表。对比单 die 紧凑绑核、同 die 分片首触、跨 die 分离。当链路看似空闲时，用较大连续负载和固定地址重复作为反证。物理饱和必须有改变负载后平台不再上升、并发在途充足和同窗端口证据。
* 归档单轨与最佳多轨的两组完整 ABBA、各自同配置分母和系统剖析。固定 656 B 各报告计划、调用、整段和 CPU/行。没有严格同序的裸读分母时就明确缺口。`capacity80` 的 11.41 GiB 是总工作集。实际 B256×128K 线性历史 20.5 GiB，单层单请求 82 MiB。
