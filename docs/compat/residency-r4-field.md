# R4 现场 agent 执行任务

**本轮尚未开始，建议新开会话。** 可以复用已验证的服务、受控配置、插件源码与构建缓存。现场新建隔离工作区、运行编号和证据目录。保留旧会话供查询，不同时启动两套任务争用硬件。以下分隔线之后是完整任务。正文假定执行者没有任何历史对话。

若界面只适合粘贴一段，使用下面这段启动指令。先在受控目录取得本次发布的 onload_tests，链接均按本仓相对路径解析。

> 你负责 HiSparse R4 双机现场测试、环境恢复、插件改造、性能瓶颈定位及自主迭代。先在独立目录按授权 clone 或 pull bitianyuan123/onload_tests 的 codex/rh2d-multirail，确认包含 docs/compat/rh2d-environment.md。完整阅读 docs/compat/residency-r4-field.md 分隔线后的所有任务和该环境指南，再执行至验收、干净重放及归档。R4 尚未运行。不要改动旧工作树或把旧成绩当基线。可执行的用户态改造自行完成，GPU 直写缺件时继续独立路径。禁止改动全局系统、内核或驱动，禁止传出文件、日志、代码、补丁或原始内容，禁止 push 和 PR。所有材料只留在现场，两端合计最多 50 个 UTF-8 文本文件，单文件最多 5,000 行、每行最多 16 KiB。

---

请在授权的双机隔离测试环境独立完成 HiSparse R4 的功能验收、性能对比、系统归因、现场代码优化和独立复测。可读本仓的 [R4 设计、接口和 CPU 证据](residency-r4-design.md)、[R2 原始结果复核](residency-r2-evidence.md)、[增量 KV 语义](residency-r3-incremental.md)、[部署与物理路径验收](rh2d-residency-field.md)、[provider](rh2d-provider-field.md) 和 [现场留档](field-archive.md)。早期文档的旧版本号和实验目录只作历史参照。

目标是在长上下文导致本机 DRAM 容量不足时，让更多请求继续 decode，同时控制 ITL、CPU 与排队。分别评价生命周期和按步消费。R2 的 47.71 s 历史发布含写元数据 32.58 s，每请求发生一次。当时无新增 KV，活跃 decode 的 73.08% 用于 onload。四条已测路径每隔约 270 ms 出现一簇慢层，单层约 11 ms。请排查原因，不预设硬件故障。R4 的 CPU 测试只能证明机制与操作次数变化。任何开关都可能退化。

**现场 agent 负责持续优化到有依据的停止点。** 从第一轮起按第 3.1 节记录试验。预设策略用于发现热点。遇到已复现、有改进空间的软件瓶颈，在授权工作树直接改代码、补测试并复测。无须逐轮等人确认。跑完矩阵或得到第一个正收益后，继续检查剩余瓶颈。最终要能从指定基线和现场补丁重现保留结果。

**所有采集和改动只留现场。** 仅按授权 clone、pull。禁止外发文件、日志、代码、原始文本和补丁，禁止 push、建 PR、上传、借助外部会话搬运。只操作隔离实例和批准的进程，不改全局内核、驱动、安全策略或生产服务。最终 A+B 合计最多 50 个 UTF-8 文本文件，建议 A 38、B 12，每文件不超过 5,000 行，每行最多 16 KiB。清单、校验回执、方法、结果、失败和补丁均计入。禁止二进制、图片、压缩、perf.data、原始跟踪文件、base64 或拼接规避限制。所有敏感身份、网络地址、绝对路径、密钥、配置、真实请求和载荷必须脱敏。临时原始采集遵守现场更严格的规则。

## 0　新会话的第一项工作

先通读[RH2D 环境重建与 UB 软件栈](rh2d-environment.md)。按以下顺序执行，遇到前置缺件时推进其余相互独立的任务。新会话不得依赖旧 shell 变量、旧令牌、临时文件路径或会话记忆。

| 顺序 | 工作 | 交付证据 |
|---|---|---|
| 1 | 两端只读盘点，找到原插件和穿刺交付物。确认旧部署无在途写，保护回滚点 | 记录版本、构建、服务、端口、授权范围和缺项。复用现存健康服务前先证明版本匹配 |
| 2 | 按环境指南第 1–5 节核对设备、主存互通、部署和站点接口，随后执行本任务第 1 节的开发者测试 | 恢复 host URMA、SDK、双端共享包、认证会话。旧 dualreg 插件只支持主机槽时，实际补齐普通 CPU 和 GPU 子视图的导出、B 端导入以及消费流可见性 |
| 3 | 按环境指南第 6 节做分层探针，再执行两种 mode 的功能准入 | 每条路径分别列通过、失败或受阻以及复验方法。单口和双口独立判定。先尝试修复可控缺件，再冻结可测路径 |
| 4 | 第 2–3 节测未调优的 R4、快筛和归因。第 3.1 节从第一轮就记录每次取舍 | 先看无采样基线，再用小范围诊断解释因果。每轮对照修改前后，回滚负结果并重新排序 |
| 5 | 第 4–5 节用干净重放和未参与选优的负载复测、比较容量并在两端分别归档 | 原始版、当前最优、逐轮负结果、最后补丁与复测能相互追溯。缺硬件能力单列，绝不填零 |

原始对照是本轮四仓固定提交、必要适配修复和默认实现。适配修复单独留档。R2 的历史结果只用于提出假设。默认实现、同版开关选优、现场修改后的净收益、各版本独立选优后的收益分别报告。若要评价从 R2 到 R4 的改进，在相同机器条件下额外重跑可复现的旧版静态负载，不能将旧数据直接减去本轮结果。

~~~mermaid
flowchart TD
    A[检查配套版本与现场能力] --> B[冻结本轮原始基线并运行对照]
    B --> C[分段计时与系统剖析]
    C --> D{有可验证的改进方向吗}
    D -->|有| E[提出假设和反例，单项修改并补测试]
    E --> F{正确性、故障测试及配对收益均通过吗}
    F -->|通过| G[保留改动，更新当前对照]
    F -->|未通过| H[记录失败与退化，安全回滚]
    G --> I[记录每轮结果、证据与补丁]
    H --> I
    I --> C
    D -->|已处理或达到边界| J[从干净基线重放补丁并重建]
    J --> K[独立保留集复验和现场归档]
~~~

## 1　核实版本、拓扑和失败边界

A 挂 GPU，B 提供远端主存。保留现场配套 openEuler、驱动和 UB B089。仓库位于 GitHub 的 bitianyuan123 名下。两端先核对实际 HEAD 和差异，再锁定本次部署。不要从旧手册取提交号，也不要把历史补丁整批套用。

| 仓库 | 分支 | 本轮起点 |
|---|---|---|
| onload_tests | `codex/rh2d-multirail` | 包含本任务和环境指南的同一发布提交，代码基线 `9fda7d2b5c4fde51d49196b48e6737d208449531`。按本轮指定的发布 SHA 检出，记录实际 HEAD |
| yuanrong-datasystem | `codex/rh2d-multirail-b089` | `1ce04e7cfbab9a995ff6355b636a7f58e5938d87` |
| vllm | `codex/rh2d-multirail` | `81ac44df38592e415d0d41775ecff287ed0cd88f` |
| sglang | `codex/rh2d-multirail` | `f561e12059039465e07715afbbca6387445e8fc8` |

主线 `codex/rh2d-multirail-mainline` 的 `81013ec73` 不与当前 B089 互换。若另有兼容的独立环境才做主线复测。记录 A/B 实际 Python、客户端 DSO、算子、worker、插件和构建摘要。优先恢复原有现场服务和兼容改动，逐一判断是否仍需要。

在两端按[环境指南](rh2d-environment.md)及[部署准备](rh2d-residency-field.md#目标版本和准备)准备 PRIVATE、A_CONFIG、A_ID、B_ID、ENV_ID、DEPLOYMENT_MANIFEST、EVIDENCE_KEY_FILE、CLIENT、PROOF、MATRIX。使用独立测试命名空间、非持久化私有回放配置，owner ID 取目录实测值。重建与当前 SDK 匹配的 pybind 和本仓 CUDA 拷贝库，验证 `SetImmutableBatch` 与 `hisparse_copy_device`。只有 Python 覆盖时明确关闭受阻的原生候选。若已有持久化部署，另开实例验证原协议，禁止在真实请求上切换私有格式。

完成下方预检后，依次验证单口/双口写主存，再验证单口/双口写 GPU，最后验证稀疏行直写。总深度固定后才增加总深度。检查真实设备导出、注册、授权、B 端写入、哨兵、CQ、消费流可见性、每路完成 WR 与字节、回退为零和 A 的副本变化。确认单路异常、乱序完成、CQ 超时与关停排空。未证明 GPU 直写时将 required 标为 BLOCKED，继续其余四路。物理端口无法区分时注明，不能把两个逻辑连接写成两倍物理带宽。数据错、未知完成、内存泄漏、静默回退应停相关路径，保留未确认资源，查明并修复后重新从 check 开始。

以下 Bash 在 A 端仓库根、已激活的现场环境、同一会话执行。先做独立 CPU 与 CUDA 预检。遇到硬件或构建缺口先排查，不能用 mock 代替现场结果。

~~~bash
set -euo pipefail
umask 077
: "${PRIVATE:?}" "${A_CONFIG:?}" "${A_ID:?}" "${B_ID:?}" "${DEPLOYMENT_MANIFEST:?}" "${EVIDENCE_KEY_FILE:?}"
CLIENT=(--config "$A_CONFIG" --owner-id "$B_ID" --consumer-id "$A_ID")
PROOF=(--deployment-manifest "$DEPLOYMENT_MANIFEST" --evidence-key-file "$EVIDENCE_KEY_FILE")
MATRIX=(python -m onload_tests.residency_matrix)
export OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
export HISPARSE_REPLAY_FENCE_LAYERS=1 HISPARSE_REPLAY_OBSERVE_EVERY=0
export HISPARSE_REPLAY_BATCH_INDEX=0 HISPARSE_REPLAY_HBM_UPLOAD_BYTES=0
unset DATASYSTEM_CLIENT_URMA_EVENT_MODE
python -m unittest -v onload_tests.test_async_seal onload_tests.test_cache_overlap \
  onload_tests.test_growing_replay onload_tests.test_packed_reads onload_tests.test_replay_observe \
  onload_tests.test_system_observe onload_tests.test_residency_extensions
python -m onload_tests.residency_smoke "${CLIENT[@]}" >"$PRIVATE/cpu-workers.json"
for workers in 1 2; do
    python -m onload_tests.pack_probe --layout-only --io-workers "$workers" >"$PRIVATE/layout-$workers.json"
done
for bytes in 0 1048576; do
    rc=0
    python -m onload_tests.pack_probe --require-scatter --iterations 256 --reuse-bytes "$bytes" \
        >"$PRIVATE/pack-$bytes.json" || rc=$?
    if ((rc == 77)); then
        printf '%s\n' '检查 CUDA 和实际 scatter 导出，单列受阻项'
        cat "$PRIVATE/pack-$bytes.json"
    elif ((rc != 0)); then
        exit "$rc"
    fi
done
~~~

`residency_smoke` 会新建私有命名空间。预期两种 owner、优化开关前后各验证 64 个输出和新增行，32 次 decode 提交，窗口归零。优化组应有 32 次封页、借用 2,048 B，SET 键 192 → 128。检查 GET 次数和打包实走路径。若没有新原生绑定，先修复该项，或记录受阻并跳过 native、both、retire、history、combo、combo-borrow，继续独立候选。缺 scatter 时单独测分段 H2D，不能声称使用了 scatter。运行[框架验收](rh2d-residency-field.md)中的 vLLM、SGLang 适配测试，含单进程 CUDA、共享前缀、克隆、尾页、最后引用释放、PD 排除、取消和回执丢失。单列因依赖跳过的测试。

在第 2 节前执行[环境指南第 6 节](rh2d-environment.md)的实物探针和 [field_campaign gate](rh2d-residency-field.md#首先证明数据路径)。只在已验证的拓扑和相同部署下设置 ROUTES。双口受阻但单口通过时先用单口做五路径。生产端和消费端有任一组件改变，复验受影响功能并重新冻结对照。若某个独立测试返回 77 或其他非零状态，保留 stderr、退出码、失败阶段和原因，在新目录重试，处理完再继续可执行组。脚本中的 `set -e` 用于避免把失败当成功，不能把首个命令失败当成整轮任务结束。

## 2　先做小规模验证，再按成本分组

每个目录独立、每个运行新进程，固定客户配置、窗口、亲和性、配额和拓扑。开启开关后对照真实计数。每轮先 check，失败不得混入主测。以下脚本生成策略、跑通小闭环并分别测历史固定与持续追加。把日志保留在现场临时目录。

~~~bash
ARMS=hbm,pinned,ds-local,staged
DS=ds-local,staged
mkdir -m 700 "$PRIVATE/r4pol"
for name in $(python -S -m onload_tests.residency_experiments list); do
    python -S -m onload_tests.residency_experiments "$name" >"$PRIVATE/r4pol/$name.json"
done
function run_residency_trial() {
    local label=$1
    shift
    "${MATRIX[@]}" plan "$@" >"$PRIVATE/$label.preview" || return 1
    "${MATRIX[@]}" run "$@" "${CLIENT[@]}" "${PROOF[@]}" --out "$PRIVATE/$label" >"$PRIVATE/$label.summary" || return 1
    "${MATRIX[@]}" compare --out "$PRIVATE/$label" >"$PRIVATE/$label.recheck" || return 1
    cmp "$PRIVATE/$label.summary" "$PRIVATE/$label.recheck"
}
printf '%s\n' '{"requests":4,"max_active":4,"batch_size":4,"steps":8,"layers":2,"page_rows":4,"context_rows":16,"topk":4,"hot_rows":4,"pattern":"window","locality_rows":4,"cache_warmup_steps":1,"decode_writeback":true}' >"$PRIVATE/r4small.json"
printf '%s\n' '{"requests":8,"steps":48,"seed":14731,"decode_writeback":true}' >"$PRIVATE/r4screen.json"
printf '%s\n' '{"requests":64,"seed":42601,"decode_writeback":true}' >"$PRIVATE/r4train.json"
printf '%s\n' '{"requests":64,"seed":93143,"decode_writeback":true}' >"$PRIVATE/r4hold.json"
printf '%s\n' '{"seed":86243}' >"$PRIVATE/r4fixed.json"
run_residency_trial r4static --case origin --arms "$ARMS" --workload "$PRIVATE/r4fixed.json" --rounds 1
for name in base tail seal8w2 borrow combo-borrow; do
    run_residency_trial "r4small-$name" --case smoke --arms "$ARMS" --rounds 1 \
       --workload "$PRIVATE/r4small.json" --policies "$PRIVATE/r4pol/$name.json"
done
if [[ ${ROUTES:-staged} == both ]]; then
    printf '%s\n' '{"required":{"env":{"HISPARSE_PRIVATE_TAIL_BYTES":8388608}}}' >"$PRIVATE/r4direct.json"
    run_residency_trial r4direct-static --case smoke --arms "$ARMS,required" --rounds 1
    run_residency_trial r4direct-growth --case smoke --arms "$ARMS,required" --rounds 1 \
        --workload "$PRIVATE/r4small.json" --policies "$PRIVATE/r4direct.json"
fi
~~~

检查轮 `verified_attention_outputs`、`verified_decode_rows` 等于请求数 × 层数 × 步数。检查末行、孔洞、非对齐 prompt、无效行、私有页替换、结束时未封存字节、owner 初始独占、实际副本和关闭。另测 prompt=17、steps=10、小窗口和尾页预算不足。required 增量要求页对齐和足量尾页，并区分私有尾页本地读取、纯直写及带本机缓存的混合路径。

按下表从左到右快筛。初次先对每条可用路线重复基线 A/A，再各跑一轮。用测量决定进入训练的候选，保留退化记录。先保持不同机制独立，再测组合。

| 目的 | 策略名与对照 | 决策证据 |
|---|---|---|
| 历史与元数据 | base、publish2、publish4。固定 publish2 分别对 native、receipt、both。再从 both 对 retire、history | 单列 intent/receipt SET、读回核验、数据写、队列、任务时间和回收。native 只聚合跨语言调用。history 的 128 KiB 需在实际窗口内，检查前台预算、绕过和实际重叠 |
| 增量写 | base、tail、pipeline。以 tail 对 seal1、seal4、seal8、seal16，seal8 对 seal8w2，seal8w2 对 borrow | 普通层与满页层分别看 p50/p95/p99/max，队列峰值、等待、回执数、借用与复制、退出等待、基页回读、未封存字节。后台拥塞时量化最慢批次 |
| 热缓存 | cache 对 events、completed、cold。pack4 对 overlap，overlap 对 mixed2。scoped 对 scoped2 | 分析 HBM 真实 miss、进程热槽命中、A worker 副本和 B 端物理字节。看冷热同批数、区间校验、延期等待、saved_drains 与工作线程开销。没有触发机制的样本标为未覆盖 |
| 冷读与打包 | cache、pack、pack2、pack4、pack8，pack4 对 reuse。mixed1、mixed2、mixed4 分别测 batch=4 和 8 | 分离 GET 与复制。核对 runs 分桶、回退原因总数、scatter、分段 H2D、fence、选择字节和传输字节。每个并行跨请求任务尽量至少两请求，检查实际 read_workers |
| 组合与容量 | combo、combo-borrow，以及根据实测选出的精简组合 | 逐项去掉开关复验贡献。不要把所有开关同时打开当成最优。保持同一内存预算，计入 DS 副本、注册缓冲、缓存槽、尾页、打包池和后台积压 |

~~~bash
SCREEN=(--case origin --arms "$DS" --rounds 1 --workload "$PRIVATE/r4screen.json")
run_residency_trial r4aa "${SCREEN[@]}" --policies "$PRIVATE/r4pol/base.json"
for name in $(python -S -m onload_tests.residency_experiments list); do
    run_residency_trial "r4s-$name" "${SCREEN[@]}" --policies "$PRIVATE/r4pol/$name.json"
done
~~~

另用固定历史的 86243 组，对 cache、pack、pack2、pack4、reuse 和 overlap 做同轨迹对照，避免新增写影响 R2 归因。滚动准入再设 max_active=8、batch=4，独立比较同步和后台提交。按[双注册任务](staged-dualreg-field.md)对比 staged copy 与 dualreg，Dualreg 单独用 staged 策略、相同缓存容量，禁用 scoped。按[多口任务](rh2d-multirail-field.md)调总深度 2/8/16/32/64、每 WR 的 SGE 和分片阈值，检查 CQ 批取、通知与轮询、空轮询、错误、超时、信用、每口流量。只有确认 CQ 隔离或完成分发后才开多组并发。B089 客户端事件模式确认加载对应原生库和 JFCE，另测空闲后突发与关停。一次只改一个变量。

## 3　解释共同慢层，再做受控优化

先看无外部采样的四臂回放，再依次打开逐层跟踪、事件和系统采样。本节所有结果只作诊断。每次统一四臂的索引策略、采样率和等待边界。若现场有多余 CPU，将监控线程放到相同 NUMA 域的独立核，记录实际 CPU 集和亲和设置对照，避免改动全局 IRQ 和调度策略。

~~~bash
for layout in hot hbm; do
    for op in gather full; do
        for gap in 0 8000; do
            probe=(--source all --operation "$op" --layout "$layout" --gap-us "$gap" --seconds 12)
            python -m onload_tests.attention_probe "${probe[@]}"
            python -m onload_tests.attention_probe "${probe[@]}" --events
        done
    done
    for fence in 1 2 4; do
        python -m onload_tests.attention_probe --source device --layout "$layout" --seconds 12 --fence-layers "$fence"
        python -m onload_tests.attention_probe --source device --layout "$layout" --seconds 12 --fence-layers "$fence" --graph
    done
done >"$PRIVATE/r4attention.jsonl"
DIAG=(--case origin --arms "$ARMS" --workload "$PRIVATE/r4screen.json" --rounds 1 --diagnostic --policies "$PRIVATE/r4pol/tail.json")
run_residency_trial r4trace "${DIAG[@]}"
export HISPARSE_REPLAY_OBSERVE_EVERY=1
run_residency_trial r4events "${DIAG[@]}"
run_residency_trial r4system "${DIAG[@]}" --system-interval-ms 20
export HISPARSE_REPLAY_OBSERVE_EVERY=0
for label in r4trace r4events r4system; do
    python -S -m onload_tests.residency_breakdown --out "$PRIVATE/$label" >"$PRIVATE/$label.breakdown"
done
for arm in ${ARMS//,/ }; do
    python -S -m onload_tests.replay_diagnose --result "$PRIVATE/r4system/r1-$arm.json" \
        --trace "$PRIVATE/r4system/r1-$arm.jsonl" --metric itl --limit 10 >"$PRIVATE/r4tails-$arm.txt"
done
~~~

- 所有路径先按严格大于 10 ms、相邻慢层一簇、簇首结束时间差复算。看 `attention_tails` 的计数、间隔和 270±15 ms 覆盖。再按最慢 1% 与其余批层对照。覆盖不够时增加 steps、重复轮与 probe 时间。每个源单独跑，核对同进程轮换是否引入周期。区分慢层持续时间、周期、慢批和跨批排队。
- `scheduler` 比较存在慢层结束的窗口和其余活跃窗口。检查 trace 匹配、覆盖、合并因子、采样器 CPU 和缺测列。系统采样周期随计划归档，任何成功轮次缺少采样或周期不符时，保留失败记录，在新目录重跑整组。进程 CPU 高且主线程低时检查 GET/封页线程。主线程 runqueue、抢占和限流同时上升时在批准范围做核隔离对照。GC 相关时用提前分配和减少临时对象证伪。CUDA 索引或计算事件、主机 index、compute submit、wait 分开看。事件包含投递间隙，需用 GPU 时间线交叉核对。对齐不证明因果。
- 按[系统剖析步骤](rh2d-residency-field.md)对相同配置另起独立轮。perf stat 分小组看 cycles、instructions、IPC、fault、migration、分支、L1D/L2/LLC/TLB 和 running%。perf record/report/annotate 只留函数及符号内偏移。SPE 确认设备支持和丢样，区分加载、延迟、refill、访问层级、远端内存和 TLB。BPF 或隔离 ftrace 过滤测试线程，分解 futex、poll、ioctl、网络、调度、唤醒到运行和 off-CPU，区分主动睡眠、待调度和实际执行。分别采客户端、worker、插件、CQ 与 GPU 时钟、功率、频率、温度。禁止跨主机直接相减单调时间戳，无法获取的指标如实列缺失。
- 逐项试 `HISPARSE_REPLAY_BATCH_INDEX=0/1`、`HISPARSE_REPLAY_HBM_UPLOAD_BYTES=0/8388608` 和 `HISPARSE_REPLAY_FENCE_LAYERS=1/2/4`。静态与增量分开。每组四臂一起替换配置，检查逐层与逐批两套计时边界，合并等待时只比较完整批和 ITL。D2H 可能提前完成前一层。图捕获仅用于固定探针输入。每项试验后恢复变量。定位性能问题后，在现场专用工作树改代码，补正确性或故障测试，保留可回滚差异摘要。不得关闭摘要、租约、位置、可见性或失败屏蔽验证来提速。

### 3.1　逐轮定位、修改和复测

建立三份可区分的状态。保留原始版本作为最终对照，上一轮通过验证的版本作为当前对照，另开工作树试下一项。首次对照若带现场修复，先单独保存修复及其测试。每轮用新编号和独立输出目录，例如 `r4i03-before`、`r4i03-after`。两个主机沿用同一试验编号。重复运行不得覆盖旧结果。恢复会话时先核对最后一条记录、实际加载的构建和未完成轮次。

1. **复现并排序。** 先查正确性和异常，再按可节省的墙钟、ITL 长尾和容量收益排序。分开计算历史一次性成本、持续 decode、退出排空。分别找出本机和远端的主要等待，重叠阶段按关键路径算。写下一个可证伪假设、应变化的计数器、主指标、退化界线和反例负载。用同配置 A/A 估计噪声。
2. **做最小实验。** 一次只改一个机制。已有开关能验证时先做消融，再根据证据改实现。补回归或故障测试，局部重建受影响组件，检查两端实际导入的源码和加载的动态库。改动测量方法时先用新口径重测对照。涉及完成语义、缓存生命周期和传输路径的修改，重新验证超时、取消、异步回收、数据可见性和无静默回退。
3. **配对复测。** 每轮先 check，随后关闭诊断，按“对照→候选”“候选→对照”交替顺序，在独立进程中复测同一触发点。快筛有信号后做至少三对，有争议做五对。另测一个相邻参数点和一个反向负载。保持种子、选择轨迹、批调度、有效字节、内存上限、预热和拓扑一致。分别记录各对原值、差值、离散程度、完整排空耗时及 A+B 资源。确认瓶颈计数随改动变化，诊断轮另跑。
4. **作出决定。** 只有机制确实触发、主指标改善超过预先记录的 A/A 波动、多数配对方向一致且第 4 节保护指标通过，才把候选升级为当前对照。数据错误或退化立即停用该候选。噪声内、未触发、阻塞分别记账。保留失败证据，回到上个通过版本后继续。计算相对上一版和原始版两组变化，防止小幅退化逐轮累积。若补丁叠加后收益消失，逐项移除复测。
5. **重新分析。** 每次保留后重新取样并排序。连续两轮没有超出噪声的收益时，换一种假设或转到下一个热点。仅在可执行热点均已处理或有证据表明受阻、已达现场资源或时间上限、或安全条件不允许继续时结束。给最后的补丁重放、独立复测和归档预留时间。没有可信收益可以保留原版，列出被证伪的假设和缺失证据。

| 现场证据 | 下一项实验 | 排除误判 |
|---|---|---|
| 历史发布慢，元数据核验或排队占主导 | 分别改变发布并发、分组和回执协议，定位 SDK 组装、worker 排队或重复控制往返 | 同对象数、同最终状态，单列接收确认、重试和关闭，查前台等待是否转移到退出 |
| 持续 decode 慢，取数或 H2D 在关键路径 | 先看真实 miss、同批冷热比例、GET 键数、打包回退，再选批读、缓存准入、冷热并行或拷贝调度中的一项修改 | 对照全冷、热点、零 miss，核对选择字节、实际流量、CPU 与峰值内存 |
| required 慢，队列或通知占主导 | 固定总深度，分别看分片、SGE、CQ 批取、完成分发、空轮询和唤醒，确定是否受单路或提交速率限制 | 比较写主存与写 GPU，检查每路完成、目的区间、乱序及故障。不能以省略必需完成换取低时延 |
| HBM 也复现周期慢层 | 分离主机提交、GPU 事件、排队、GC 和限流，做无 DataSystem 的单因素反证 | 对照无采样、单源、固定输入与完整批耗时。仅慢层位置变化或等待移到下一层不能算改善 |

**每轮结束立即更新现场试验表。** 逐次写入下列字段，负结果也保留。试验表使用 `reviewed` 的 `analysis` 或 `coverage`，命令模板使用 `commands`。编号可联到多行，禁止在单行塞入原始日志。

| 内容 | 必填信息 |
|---|---|
| 身份与复现 | 试验编号、父版本、仓库基线、候选源码树与构建摘要、两端实际加载版本、命令模板和唯一变量 |
| 输入与证据 | 假设、主指标、A/A 范围、负载和策略摘要、运行顺序、plan_id、归档 run 序号、探针来源与行号 |
| 结果与取舍 | check 与故障测试、每对样本量和原值、差值、CPU/内存/吞吐/ITL、反例、保留或回滚理由、下一项 |
| 补丁与复验 | 对应仓库、补丁摘要和顺序、依赖、干净重放结果、独立复测编号、逆向检查。纯调参记录配置差异 |

## 4　训练、独立复测和容量结论

`residency_tune` 用于同一软件构建内选策略。跨代码版本分别运行 `residency_matrix compare`，再按第 3.1 节配对，保留各自真实身份。禁止改指纹或混用两种构建选优。测补丁净收益时固定策略，另列每版各自选优后的结果。每个版本用独立目录、输出文件和部署清单。

先用探索与训练负载完成选优。然后在干净基线上按[补丁重放步骤](field-archive.md#现场补丁的生成与重放)重建保留组合，跑通 check。冻结代码、配置、主指标和保护线后，再打开未用于调参的保留集。原始版和最终版都要用相同保留负载测量。若依据保留结果再次改动，该组转为探索数据，另选并预先登记新种子做最终复验。

先把下列 TRAIN_NAMES 按快筛结果改成有实际触发证据的候选。缺失能力单列 BLOCKED，基线始终放在第一位。先过功能与采样开销关，至少三轮，对有争议的点五轮。不同进程避免缓存污染。每个策略目录内按正序、逆序和轮换顺序执行。跨策略也反转先后独立复测以排查温度漂移。

~~~bash
export HISPARSE_REPLAY_BATCH_INDEX=0 HISPARSE_REPLAY_HBM_UPLOAD_BYTES=0
export HISPARSE_REPLAY_FENCE_LAYERS=1 HISPARSE_REPLAY_OBSERVE_EVERY=0
TRAIN_NAMES=(tail seal8w2 borrow mixed2 combo-borrow)
TRAIN_ARGS=()
for name in "${TRAIN_NAMES[@]}"; do
    policy="$PRIVATE/r4pol/$name.json"
    if [[ $name == mixed2 ]]; then
        policy="$PRIVATE/r4pol/mixed2-tail.json"
        python - "$PRIVATE/r4pol/mixed2.json" "$policy" <<'PY'
import json,sys
from pathlib import Path
p=json.loads(Path(sys.argv[1]).read_bytes())
for value in p.values():
    value["env"]["HISPARSE_PRIVATE_TAIL_BYTES"]=8388608
Path(sys.argv[2]).write_text(json.dumps(p))
PY
    fi
    run_residency_trial "r4train-$name" --arms "$DS" --case origin --rounds 3 \
        --workload "$PRIVATE/r4train.json" --policies "$policy"
    TRAIN_ARGS+=(--matrix "$PRIVATE/r4train-$name")
done
SELECTED=()
for goal in onload decode lifecycle; do
    if python -S -m onload_tests.residency_tune --goal "$goal" --arms "$DS" "${TRAIN_ARGS[@]}" \
        --save "$PRIVATE/r4-$goal.json" >"$PRIVATE/r4-$goal.selection"; then
        SELECTED+=("$goal")
    else
        printf '选优未通过，检查稳定性、样本量和运行证据 %s\n' "$goal"
    fi
done
~~~

训练策略在保留集之前冻结。三个目标的选优全部完成后再开启保留集。若 required 准入成功，先用相同训练负载跑独立的 required 策略组。纯直写无进程缓存，增量组保留足够私有尾页。带热缓存、单口、双口各独立成组。优选后合并对应 DS 策略，再以相同种子、相同已验证拓扑重跑五路径。下例先用已验收的基础直写，已有 required 选优时用其结果另存新策略文件，替换下例的 r4direct.json 输入。若训练不稳定，保留基准并披露未决项。下例的 default 是无私有尾页的默认策略，base 是选优使用的 tail 对照。另给出未开尾页、开尾页及最终组合之间的差异。训练和保留集之间若切换终端，按本次成功的选优记录重建 SELECTED 数组，不得凭文件存在认定选优通过。

~~~bash
HOLD=(--arms "$ARMS" --case origin --rounds 3 --workload "$PRIVATE/r4hold.json")
run_residency_trial r4hold-default "${HOLD[@]}" --policies "$PRIVATE/r4pol/base.json"
run_residency_trial r4hold-base "${HOLD[@]}" --policies "$PRIVATE/r4pol/tail.json"
for goal in "${SELECTED[@]}"; do
    run_residency_trial "r4hold-$goal" "${HOLD[@]}" --policies "$PRIVATE/r4-$goal.json"
done
if [[ ${ROUTES:-staged} == both ]]; then
    winner="$PRIVATE/r4pol/tail.json"
    for goal in "${SELECTED[@]}"; do
        if [[ $goal == decode ]]; then winner="$PRIVATE/r4-decode.json"; fi
    done
    python - "$winner" "$PRIVATE/r4direct.json" >"$PRIVATE/r4five.json" <<'PY'
import json,sys
from pathlib import Path
print(json.dumps({k:v for p in sys.argv[1:] for k,v in json.loads(Path(p).read_bytes()).items()}))
PY
    run_residency_trial r4five --arms "$ARMS,required" --rounds 3 --case origin \
        --workload "$PRIVATE/r4hold.json" --policies "$PRIVATE/r4five.json"
    run_residency_trial r4five-diag --arms "$ARMS,required" --rounds 1 --case origin --diagnostic \
        --workload "$PRIVATE/r4hold.json" --policies "$PRIVATE/r4five.json"
    python -S -m onload_tests.residency_breakdown --out "$PRIVATE/r4five-diag" >"$PRIVATE/r4five.breakdown"
fi
~~~

1. 最终列出全量 HBM、本机 vLLM 原生 pinned、A 本地 DataSystem、B 远端 staged、B 远端 required。优选组合要再做独立诊断并与最慢候选对照。每个路径给出从准入到退出的流程、时间线和各项增量。报告全程吞吐、含关闭吞吐、active decode、稳态有效批吞吐、逐请求 ITL、TTFT 代理、TPOT、A+B CPU、峰值内存、换入与封页 p50/p95/p99/max、误差和退化案例。HBM 的 onload 为零，只给绝对差。不要用同批多个请求冒充独立样本。
2. 守住默认 CPU +5%、吞吐 −3%、ITL p99 +5% 和指定指标跨轮 CV 5% 的界线，检查 A/A 噪声。每轮至少 1,000 个稳态批层，decode 选优另需 1,000 个不同稳态批间隔。首选策略未通过就排查、重测和保留基准，不事后改线。每次工程变更要用同版对照重跑，不在保留集调参。
3. 依[工作负载和容量步骤](rh2d-residency-field.md)及[容量实验](hisparse-capacity-field.md)覆盖 linear、padded、split-kv、plane-major、head-major，头数、头维、dtype、块行数、上下文、单请求规模、payload、miss_count=0/1/半数/全冷、热点、重复、窗口、均匀、batch=1/4/8 和 active 为 batch 的一倍、两倍。原生 pinned 仅在支持的对齐线性布局报告，其余标代理。先估足热槽、整页、尾页、缓冲和余量，按批准的内存预算做 10 GiB 级单请求和容量临界点对照。相同到达过程比较小批本地排队和池化高并发。按 KV 总量、单请求字节、miss、payload、并发分别输出文本曲线表，报告容量失败点。模型时延只在真实模型运行后使用对应称谓。

## 5　复核与现场留存

每个结论附实验编号、条件、重复次数、分母、损失、证据行号或摘要、反例和复测结果。列明已通过、退化、无显著变化、受阻和下一次可证伪实验。给出操作步骤、覆盖表、关键原始样本、性能拆解、现场补丁及回滚方案。按[本机留档规则](field-archive.md)先选代表性完整轮次，系统文件随同名诊断自动关联。其他试验补入聚合、筛除原因和失败行。每个实验组保留完整汇总及其源摘要。按实际文件预算调整 KEEP，B 端单独登记本机留存份额。

~~~bash
KEEP=()
for path in "$PRIVATE"/r4*/plan.json; do
    if [[ -f $path ]]; then
        dir=${path%/plan.json}
        KEEP+=(--matrix "${dir##*/}")
    fi
done
python -S -m onload_tests.field_archive plan --plan "$PRIVATE/r4retain.json" --max-files 38 "${KEEP[@]}"
~~~

在现场复核 r4retain.json，补入 revisions、脱敏后的性能探针、逐轮试验表、命令和通过重放的补丁。按[归档规则](field-archive.md)关联每轮代码与结果。每个仓库优先保留从原始基线到最终版本的完整文本补丁及测试。未采纳方案记录差异、失败数据和回滚原因。对失败或缺失项如实标记。按源保留 sha256、行号、符号内偏移、采样总数与丢样。临时原始素材只按现场规定处理。然后执行以下两步。

~~~bash
python -S -m onload_tests.field_archive build --plan "$PRIVATE/r4retain.json" --out "$PRIVATE/review"
python -S -m onload_tests.field_archive verify --plan "$PRIVATE/r4retain.json" --out "$PRIVATE/review"
~~~

仅全取的请求和逐层样本可用 `python -S -m onload_tests.residency_audit "$PRIVATE" --detail` 精确复算。抽样时保留全量源统计、覆盖率与极值，不能从混合样本重算总体 p99。最终只向现场操作者给出结论、留存入口和 A+B 文件数核对结果，严禁传出。
