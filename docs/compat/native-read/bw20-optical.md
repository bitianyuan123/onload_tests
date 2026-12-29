# 光组网 BW20　单进程并行与有限批小包 READ 校准

你独立负责光侧。优先延续 BW18.1 光站会话。先完成并封存原测试、失败项、缺测清单、配置和构建缓存。禁止改变其运行树。电站同步做 B089 SDK 和真实 vLLM 单层路径，你不等待电站、不编译 DataSystem、不重测旧应用。目标是给出可以复核的单 PID 有效带宽区间、需要的资源、持续条件和仍不能排除的瓶颈。

不推送、不上传、不向站外传文件、不重启物理机。私有配置仅限站内，调整亲和性、页型或资源前记录原值，结束恢复。沿用本站实装 UMDK、B131 或实际查到的版本。不要套电站设备名、EID、路由或页型。先读本目录 `bw20-design.md`、`bw19-optical-audit.md`、`bw15-kvaf.md` 和 `bw18-mapping.md`。使用任务头锁定的 onload_tests，两端新目录、工具同 SHA。

## 1. 准入和历史连续性

按 `bw19-field.md` 的双端准备流程及 `bw14-common.md` 恢复站内变量。新会话先从本地旧目录和脚本恢复 private 配置，权限 0600。使用下面的变量阻止旧版 checkout。不要执行 BW19 的旧任务矩阵。

```bash
set -euo pipefail
umask 077
export SITE=optical WORK19="$WORK" TOOLS19="$ONLOAD"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export RUN="$WORK/run" RAW="$WORK/raw" CFG_RAW="$WORK/paths.private.json"
export PROBE="$RAW/bin/urma_sparse_probe"
export PYTHONPATH="$PD:$ONLOAD${PYTHONPATH:+:$PYTHONPATH}" PYTHONDONTWRITEBYTECODE=1
export PYTHONNOUSERSITE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
mkdir -p "$RUN/checks" "$RAW"
: "${SIDE:?A or B}" "${SESSION:?}" "${PORT:?}" "${PRIORITY:?}" "${UMDK_PROBE_SRC:?}"
export SIDE SESSION PORT PRIORITY
ubctl ls >"$WORK/ports.private"
urma_admin show topo >"$WORK/topo.private"
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE >"$WORK/cpus.private"
numactl --hardware >"$WORK/numa.private"
python3 -B "$PD/bw8_ports.py" scan --side "$SIDE" --session "$SESSION" >"$RUN/inventory-$SIDE.json"
export URMA_INSTALLED_INCLUDE="${URMA_INSTALLED_INCLUDE:-/usr/include/ub/umdk/urma}"
bash "$PD/build_urma_tail_probe.sh" "$UMDK_PROBE_SRC" "$RAW/bin" >"$RAW/build.private" 2>&1
grep -Fx 'BW15_PARSE_OK threads=4 cases=128' "$RAW/build.private"
sha256sum "$PROBE" "$RAW/bin/bw14_multi.so"
ldd "$RAW/bin/bw14_multi.so"
```

为每条实际路径分配四个独立物理核，控制 NUMA、页型、优先级和同进程多上下文。按 `bw18-field.md` 第一节逐路 checked，验数据、保护区、回绕、异常后排空。两端对每组核对计划和哈希。由同一采集者读取双端读清计数，单路、多路和空载各自留证。映射到 chip、IODie、物理口。逻辑路径、EID、Jetty 和活跃物理口分别计数。没有双端归因只报告逻辑流。

## 2. 单进程持续、同序有限批、工作集

按 `bw19-field.md` 的“双端跑一组”定义 plan19、run19、audit19。两端同试次，B 先监听，A 后发。每个组完整执行、核验后才换下一组。ONE 为经验证单路径别名，FOUR 为四条独立逻辑路径的逗号串。禁止仅运行预览。

```bash
# 每行单独设置后跑完该组，随后切换
group=("$ONE" 261000 --size 584 --phase scan)
group=("$ONE" 261100 --size 584 --phase observe)
group=("$ONE" 261200 --size 656 --phase scan)
group=("$ONE" 261300 --size 656 --phase observe)
# 查看留出前按扫描冻结，如 J4-W1024-T2
group=("$ONE" 261400 --size 584 --phase holdout --block "${B584:?}")
group=("$ONE" 261500 --size 656 --phase holdout --block "${B656:?}")
group=("$FOUR" 261600 --size 584 --phase holdout --block "$B584")
# 以下在合验端
python3 -B "$PD/bw19_close.py" optical "$RUN"/checks/*.json >"$RUN/coverage.json"
```

七组 156 次，584/656 B 分开。每路固定 16384 槽、8192 行，J4/8、T2/4、W1024/1536/2048、C128，plain 与 ordered-each 均逐 WR 完成。单独报告覆盖是否齐全及持续性是否足够。若物理路径不可用，保留设备、失败和替代结果，不能用一条链路冒充四条。核对 W/J 余数是否导致部分 SQ 发不出第二条完整链。双端共同活跃时间取交集，按工具判据复核，至少三次独立有效长测。对历史 110 GB/s 只做同配置对照。

**补充以下四组证据**，另目录归档，不污染七组检查。

1. 按 `bw18_field.py optical drift "$FOUR" 262000 --size 584 --seed 2203` 和 `bw18-field.md` 的执行方法，复现四流单进程、分进程和核落点对照，做固定总量及每流等量两类。至少 3 组独立长测，若现有时长不足，自行在新工作树提高重复次数，保留补丁。另补 656 B。同窗记录各流开始/结束、空档和共同窗口，不相加各自短峰值。
2. 电站桥接试次使用同一套有限批生成器，单设备 `python3 -B "$PD/bw14_ladder.py" raw "$ONE" q4c64 fixed16 263001 --jfc "${JFC20:?}" --windows 64 --run`。JFC20 用本站能力与实际深度。先去掉 --run 检查计划，两端按 `bw18-application.md` 第 2 节的 raw 部分执行。固定 C64、J4/T4、W1024。增加 small、large、fixed4/32/64（不同试次号），再对比 `--rotating`。记录 order tag、每窗、整段及有效字节，按同站有限批与连续裸读对照。跨站结果只作参照。
3. 按 `bw18-mapping.md` 与 `bw18-field.md` 重做两端实际支持的基页、THP、2 MiB、512 MiB 和 1 GiB 页型，扫 1/4/16/64/256 MiB 以上的有效工作集，保持相同字节和地址分布。分别改变 A 目标、B 源的页型和 NUMA。记录 VMA、实际注册区间、设备映射叶粒度、每轨字节、CPU 和 UMMU TLB。没有内核叶项证据写未知。`perf stat -a -e ummu_pmcg_0/tbu_tlb_cache_hit_rate/,ummu_pmcg_1/tbu_tlb_cache_hit_rate/` 同时采空载和稳定期，记录事件支持、时间和复用比例。对 1K 表项 × 4 KiB 的 4 MiB 转折做反证，不能从申请页型推定 UMMU 叶粒度。
4. 找一组高点、一组退化点，对照逐 WR、交错完成、已验证可用时的组尾、固定地址预填和 provider 正常构造。按 `bw15-field.md` 的 checked 与回绕保护做边界实验，独占 SQ 且满足正确性前提才能复用。后备 WRITE 含 RPC、源装配、应答和可见性，单列。不要更改真实应用的完成条件。

## 3. 独立分析与停止

- 对高点、异常点和独立留出分别给出有效行/s、GB/s、WR/s、CQE/s、post/s、CPU ns/行和实际在途分布。观察首个/最后一个 post、每 SQ 占用与空档、JFC 消费、空 poll、唤醒、CPU 和跨 NUMA。按 `bw18-cpu.md` 的方法用单独试次测 perf stat、record/report/annotate、SPE 访存延迟、BPF 或 ftrace 的调度、futex、系统调用和中断。补充 cache miss、dTLB、PMCG 和双端端口增量。核对诊断扰动，缺失能力须有失败原文与替代测量。
- 自主做 3–6 轮可证伪试验。优先解决供给不足，再检查并行争用，再找页表、内存和设备边界。可按瓶颈调整队列、核心、按 SQ 补充、同 JFC 聚合、注册池落点和缓存行布局。每轮先验数、再 ABBA、再独立种子留出。至少三组配对。建议有效吞吐改善 ≥5%、p99 无 >5% 退化，CPU/行不恶化 >10% 才保留。已有三轮且连续两轮无可信收益或满六轮时停止，若正确性失败先隔离和回退。确认目标队列有足够供给、持续区间不随增加核/深度显著变化、端口和页型证据一致，才能报告该站该形状的平台区间。
- 干净检出重放补丁并独立复验。提交现场总结需含七组清单、缺测及失败、四项补测、真实多端点计数、重复波动与持续时长、源码和工具版本、可复现命令、精简原始数据、负结果、补丁和仍未证实项。仅站内整理最多 50 个脱敏文本文件，每个不超过 5000 行。禁止二进制、地址、凭据或站外传输。
