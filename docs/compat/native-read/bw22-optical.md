# 光组网　单 Client 多设备、完成处理和大工作集

按 [共同要求](bw22-field.md) 执行。本站主任务是 B089 SDK 的有效带宽、并发和软件开销。先做单路准入和匹配校准，在 SDK 训练阶段插入下列多轨和长历史对照，选定方案后做共同要求的 SDK 留出验证和多轨独立复测。无需等待电站、编译 vLLM 或运行 GPU 矩阵。旧文档中不部署 DS 的安排已取消。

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

`capacity80` 是总计约 11.41 GiB 历史 KV，每步读 5120 行。656 B、B256、128K 单层历史约 20 GiB，预留发布和回收峰值。区分历史占用与实际访问量。比较固定总预算下多轨若变慢的成因，检查分轨路由、首末轨、争锁、轮询、本地内存带宽与远端源页。独立扫描后再组合改动。按共同规则固定单路参考和优胜配置，分别在同一几何下验收，不能将不同轨数的两臂并作单因素。完成 SDK 留出后不得再按其结果选参。

## ARM 软件成本

在独立 shell 和空闲 NUMA 执行，INC 指 pybind11 的 include 根目录。该实验仅覆盖 CPU 计划、真实索引代码与共享内存复制，不计算网络带宽或 CUDA 时间。

```bash
export HISPARSE_OPS_LIBRARY="$WORK/libbw22plan.so" HISPARSE_CPU_PLANS=1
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
