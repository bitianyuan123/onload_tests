# 持续 decode 的两种 staged 填充对照

在同一测试实例比较两种进入 A 侧 pinned 缓存的方式。copy 使用 DataSystem 返回的已校验只读页，随后 CPU 将整页复制到进程内缓存。dualreg 将 CUDA-pinned slab 注册给 URMA，B owner 按授权写入 A 的槽，在 A 就地校验整页摘要，已就绪页按需 H2D。两臂使用相同的 HBM 计划、缓存容量、准入策略、源页和 GPU。尚未达到准入阈值或没有可用槽的 staged 冷读，仍可能触发常规 SDK GET。

## 短测试和配对命令

使用 bty 的 onload_tests、vLLM、SGLang 对应 RH 分支和现场 B089 DataSystem RH 分支。记录各仓实际 SHA、站点 provider/UMDK/驱动构建、单口或双口的物理映射和 NUMA。较新 DataSystem SDK 在其对应的 RH 主线分支。基本配置保持无 host_cache，指定已安装的 multirail provider 和固定 rails，并提供支持 CUDA-pinned host slab 注册、分配槽授权、待远端 WRITE 对 CPU 可见和注销的站点端点。现有支持 GPU 目的地的 exporter 需要同时实现主存注册扩展。缺失具体接口时记录 capability 并继续已有 copy 测试。[B/A 原生 exporter 接线及生命周期](staged-dualreg-design.md) · [provider 配置与部署](rh2d-provider-field.md)

1. 复用此前准备好的 A/B 隔离实例和 cgroup scope runner。按拓扑先验各口 B→A 主存；双口另验两个成员口在同一目的分配内写不相交区间。GPU 热槽在本实验通过本地 H2D 填充，可在缺少 GPU peer/export 时执行全部 staged 对照。按下列命令取得当前制品的 staged 真实功能准入报告 GATE。配对只依赖 staged 读路径。已有报告的配置或代码指纹变化时重新准入。[准入命令与环境变量](rh2d-campaign.md)
2. 用下列命令运行一个点。现场变量沿用主指南。每个新输出目录先执行 registered-slot-probe，用 B 独占的 4 个对象，实际注册一个逻辑容量 12 KiB、按 A 系统页对齐的 CUDA-pinned slab，复用其内部 4 KiB 槽。检查两侧仍被占用的主存页、非默认消费流的 GPU 行和边界哨兵、源对象放置、A 槽摘要、零 SDK GET 物化、registered 字节、逐口 WR/CQE 和最终注销。通过后再开展 8 次独立采集（每臂 1 次内容校验、3 次交错计时）。发生能力缺失、错写、终态不明或未注销时保留该探针的 JSON，暂停该硬件路径并先处置受影响实例。

```bash
set -euo pipefail
: "${A_CONFIG:?}" "${A_ID:?}" "${B_ID:?}" "${ENV_ID:?}" "${OUT:?}"
: "${DEPLOYMENT_MANIFEST:?}" "${EVIDENCE_KEY_FILE:?}" "${SCOPE_RUNNER:?}"
mkdir -p "$OUT"
python -m onload_tests.field_campaign gate --routes staged --out "$OUT/staged-prereq" \
    --config "$A_CONFIG" --owner-id "$B_ID" --consumer-id "$A_ID" --environment-id "$ENV_ID" \
    --deployment-manifest "$DEPLOYMENT_MANIFEST" --evidence-key-file "$EVIDENCE_KEY_FILE" >"$OUT/staged-gate.json"
GATE=$(python -c 'import json,sys; r=json.load(open(sys.argv[1])); assert r["status"]=="STAGED_FUNCTIONAL_READY"; print(r["report"])' "$OUT/staged-gate.json")
# 先按主指南释放 prereq 的专用 A worker，由 scope runner 为每轮启动新 A worker。
BASE=(--routes staged --gate "$GATE" --config "$A_CONFIG" --owner-id "$B_ID" --consumer-id "$A_ID"
      --environment-id "$ENV_ID" --deployment-manifest "$DEPLOYMENT_MANIFEST"
      --evidence-key-file "$EVIDENCE_KEY_FILE" --scope-runner "$SCOPE_RUNNER")
python -S -m onload_tests.host_cache_matrix plan --routes staged --compare-fill demand
python -m onload_tests.host_cache_matrix run "${BASE[@]}" --compare-fill demand --pattern hotspot \
    --cache-bytes 262144 --out "$OUT/fill-hotspot-demand"
python -m onload_tests.host_cache_matrix compare --out "$OUT/fill-hotspot-demand" >"$OUT/fill-reviewed.json"
```

3. 每次保留相同的 trace、初始 B-only 放置、A worker 启动方式、A 硬内存限额、CPU/IRQ 亲和、NUMA、GPU、总队深、预热步数和 profile 开关。相同参数在新目录独立再跑一次取得 A/A 波动区间。需要 worker 本地命中诊断时另加 `--placement-diagnostic`，按[worker 原生计数采集](hisparse-host-cache.md)设置 HS_A_KV_RESOURCE_LOG。诊断放置查询与额外采样不参与正式 p99。

| 顺序 | 需要覆盖的情况 | 能回答的问题 |
|---|---|---|
| 硬件功能和极端情况 | 单口开始，额外覆盖已实测的双口；A 缓存仅几个源页、槽循环复用、错摘要/中途单路失败时先做独立隔离探针 | 物理端口快照对齐相同时间窗的 B TX、A RX、WR/CQE；完整 4 KiB 槽写和热槽 H2D 正确，迟到完成不会覆盖后续页 |
| 纯按需配对 | 固定 `--compare-fill demand --admission-hits 1 --io-workers 1`，热点 50/80/95%、均匀、移动窗口、recorded；低重复与高重复分别测 | 关闭预测，比较两臂实际填充次数/字节、首次就绪命中和 steady onload CPU。两臂工作量接近时最易归因 |
| 实际缓存策略 | 恢复二次准入，再分别跑 `--compare-fill group`、`--compare-fill next-layer`；改 cache_bytes、page_rows、heads/head_dim、不同布局 | 看未准入 GET、预取未用、SHA256 读取带宽、碎片和队列争用是否吃掉 memcpy 收益 |
| 持续 decode 和压力 | 扫 miss count、活跃数、batch、流量并行和 cache 容量。先小点排错，再从 [10 GiB/请求实验](hisparse-capacity-field.md) 取真实压力点，保持总预算一致 | 观察稳态包含 miss 的 batch-layer p99、warmup 后 ITL p99、每 token CPU 毫秒、吞吐和内存峰值。256 个请求以上才报告请求级 p99 |

**专测 A worker 已有本地副本。** 让两个臂都从全新 B-only 页、全新 A worker 起步。先对同一条记录轨迹固定单 IO、无预测、一次准入，观察首次冷页提升。再换新 scope，仅把阈值改为两次。第一次普通 GET 可令 A worker 缓存整页，第二次达到阈值时 copy 可能读取 A 自己的副本，dualreg 则显式要求 B 再传完整页。用一个含 A 已有副本和 HBM miss 的重复选择，保留预测关闭；各阈值都另采 `--placement-diagnostic`、A/B worker 原生计数及物理端口 TX/RX。分别报告 A client、A worker、B owner CPU 和完整页/选中字节。单看 A 上 memcpy 减少，会漏掉这一种 CPU 下降、跨机流量和 p99 反升的负载。

## 怎样读 CPU、p99 和链路证据

- `comparison.json` 逐轮给出同配置下的 dualreg − copy。每臂稳态至少 256 个相应样本才填 p99，样本不足的点增大 steps 或 requests。默认 32 请求 × 32 步 × 4 层。层换入用 `steady_onload_p99_ms`，请求按预热步截断后的 token 间隔用 `steady_itl_p99_ms`。回放的 ITL/TPOT 包含模拟调度和 attention，真实客户端 SLO 需另跑引擎。
- `cpu_copy_bytes` 是 CPU 搬入新 L2 槽的整页字节；dualreg 成功时为零。`registered_fill_bytes` 单列确认写入并通过 A 端 SHA256 的完整页，端口数据量另查物理硬件计数器。高命中点可能只有少数填充；看绝对 CPU、每 token 和每次填充，不将偶发样本外推。以 `matched_fill_work_per_round` 判断两臂实际提升字节和 ready 命中次数是否一致。存在差异时仍可报告策略端到端差异，单次 memcpy 收益另用固定轨迹、单线程和一次准入复验。
- `scope_cpu` 使用 cgroup v2 cpu.stat 和专用 A worker 进程 user/system tick 差分，包含整个 capture 的进程启动、发布历史和 teardown。回放进程 CPU 单列，`steady_onload_cpu_us_per_layer` 用进程 CPU 时钟测同一层换入区间的所有回放线程，`steady_main_onload_cpu_us_per_layer` 仅调用线程；这两个子集与 cgroup 有重叠。worker tick 分辨率随报告保存。B owner 在测试租户上用本地 cpu.stat 或 perf stat 采集同一轮，检查是否将成本转移到 B。设备 IRQ、守护进程在其他 cgroup 的 CPU 用系统级采样补足。
- 两臂都测 SDK GET 物化、ready 页/字节命中、后台准入和丢弃。双注册臂单列 `registered_provider_elapsed_ms`、`registered_checksum_ms`、槽 export 次数和逐口完成字节。`verified_checksum_ms` 合计 SDK 与 registered 的校验段 wall time；归因 CPU 用独立诊断轮的 perf stat/perf record，标出 SHA256、memcpy、SDK/控制 RPC、CQ 轮询、H2D 提交是否出现在慢 token 时间线。采集 cycles、instructions、cache-misses、context-switches、task-clock、每端口字节、CUDA event 和 CPU→GPU 拷贝跨度。量化注册一次及注销的启动成本，与跨步摊销成本分开。
- 每次只调一个已定位的因素，例如 A/B/IRQ 的 NUMA 绑定、合并注册区间、页大小、一次准入/二次准入、预取深度、队深/CQ 收割；固定负载重跑原点和相邻反例，重新做短探针和 A/A。硬件 p99 改善需要通过内容、完整性、租约归零与端口计量，同时列出 CPU 降低但尾延迟不变或变差的点。

在 run 命令追加 `--site-counters "$SITE_COUNTER_READER"` 可自动将两端物理成员口和 B CPU 绑定到每一个 scope。该现场可执行文件接受零参数，通过已有只读采集接口取得两个端点的累积计数，向 stdout 输出一次 JSON，例如：

```json
{"counter_set_id":"owner-boot-worker-and-port-map-digest","b_owner_cpu_ns":123000000,"ports":{"port0":{"b_tx_bytes":837630,"a_rx_bytes":836912}}}
```

站点将原生计数的单位换成字节，counter_set_id 绑定 B owner 启动代次与两端物理成员口映射，使用脱敏标签。短探针从 B 发布源页之后、第一次填槽之前开始读物理计数，四次目标写和 H2D 之后结束。选定成员口的 B TX 和 A RX 差分均须覆盖四页的载荷。矩阵每轮前后也读取这些计数，校验单调及同一采集器哈希，写入对应的 .cpu.json 和 comparison.json。结果包括控制流量等整窗流量，空闲 A/A 反映背景波动。没有两端计量能力时仍可执行功能和 A CPU 比较，把 B CPU、物理流量及带宽归因留为空。逻辑槽为 4 KiB；探针按 A 真实系统页对齐注册区间，64 KiB 页的机器可复用相同脚本。

## 给现场 agent 的 prompt

> 继续当前 URMA/RH2D 验收会话。A 是挂 4090D 的消费端，B 经 URMA 持有完整 KV 页。请在同一组持续 decode 请求上，实测普通 staged 的 SDK 读后复制与双注册直接填槽的稳态 onload p99、token 间隔 p99 和 CPU 成本，完成瓶颈定位、优化及复测。共享仓使用 bty/onload_tests 的 codex/rh2d-multirail，DataSystem 使用 codex/rh2d-multirail-b089（109b09233）。记录实际 SHA、硬件、站点插件和部署配置指纹。
>
> 1. 从本篇「短测试和配对命令」开始，先验单口 B→A 主存，执行 staged gate。若认证插件仅支持 GPU，按 rh2d-provider-field.md 将 NativeHostCacheExporter 接到 A 的 context，将 NativeHostSlotRegistrar 接到 B 的专属队列和认证槽授权，构建、接线、复测。先跑三槽哨兵探针，核对 B 独占源页、非零偏移槽、相邻 A 主存与 GPU 哨兵、SHA、WR/CQE、可见性和注销。
> 2. 固定 trace、内存/CPU 预算、亲和性、预热和 IO 并行度，用 --site-counters 采集两端实际物理口字节和 B owner CPU。每臂先验证，再交错计时，独立重复同臂测量取得噪声范围。先跑纯需求热点，分测一次和二次准入。在独立诊断轮确认首次 GET 使 A worker 获得本地副本后，比较第二次向 B 取整页的额外流量及其对 p99 的影响。
> 3. 扩展到移动热点、均匀和记录轨迹，覆盖页和 KV 布局、payload、miss 数、batch、请求并发、缓存容量、预取与 IO 并行。先闭环单口，再验证实际可用的双口。逐轮报告稳态含 miss 的换入 p99、ITL p99、有效样本、token/s、A 推理进程和 worker CPU、B owner CPU、GET/准入复制/注册填充及各物理口字节；同时标注退化点。回放和真实推理请求分表。
> 4. 选择一个有代表性的慢点做独立 perf 与设备轨迹采样，区分摘要、控制 RPC、源注册和 import、CQ、H2D、内存带宽及调度开销。根据测量实施至少一项有证据的调优，在原点和相邻反例复测，复核完整性及资源回收。若候选优化无益，记录退化和回退。交付可复跑命令、每轮原始计量、脱敏报告和现场改动提交。能力或计量缺失时具体说明失败步骤、已完成的诊断和未测指标。
