# 光组网现场任务　单进程多设备 READ 的持续行率和上限证据

你在光组网负责 BW14 的裸 URMA 实验。等本站 BW12 收尾、冻结原始记录和补丁后执行。不要动在跑实例。本轮包含 BW13 的完成策略，不需要先跑完整 BW13。优先沿用本站会话，新会话从本机归档和实际软件版本建立对应关系。按 [通用步骤](bw14-common.md) 执行准备、计分、独立优化和归档。先读 [设计与历史复核](bw14-design.md)、[保序限制](bw13-ordering.md)、[JFC 调度](bw13-raw.md)、[NUMA 与 UMMU](bw14-memory.md)。本侧只需原生环境和 onload_tests，不部署 DataSystem，不改系统软件。建议 `export FIRST14=121001`，碰撞时整段平移。

主问题是一个进程在同一批总工作量下能否复现历史多进程双设备约 71 GB/s，以及固定计划、去掉逐 WR 编码、合并门铃和减少完成通知后，供给瓶颈移到了哪里。历史 110 GB/s 短测不可作验收线。按当前双端版本核实是否仍是光侧 B131。不要沿用电侧 B089 的 priority、设备号或匹配发送队列选项。

## 先复现，再改变进程模型

A、B 定义 `floor14` 并通过逐窗 check。辨认每侧的控制器、UDMA 设备、EID、NUMA、实际物理口。u0,u2 仅表示经验证的两个不同设备。先测各单路，再同设备两 EID，再不同设备各一 EID，最后视可达性扩至四个上下文。同设备多别名时核对实际进程内设备分组与每个线程的 CPU。单独跑 BW12 大块和逐批最优对照，测每口收发计数，不将多 EID 自动算作多物理口。

```bash
floor14() { python3 -B "$PD/bw14_floor.py" "$@"; }
id=${TRIAL14:?}
paths=u0,u2
arm=stock
model=split
if [[ "$SIDE" == A ]]; then model=${A_MODEL:?}; fi
opts14=("$paths" "$arm" "$id" --workers "$model" --depth 2048 --threads 2 --queues 4
        --slots 65536 --rows 8192 --size 584 --steps 8192)
floor14 "${opts14[@]}" >"$RUN/$id.$SIDE.plan"
python3 -B "$PD/bw10_caps.py" "$RUN/$id.$SIDE.plan" "$CFG_RAW"
# 两端计划通过。先 B、后 A
floor14 "${opts14[@]}" --run >"$RUN/$id.$SIDE.out"
```

`--rows` 是全部上下文合计，`--queues/--threads/--depth/--slots` 是每上下文。双设备示例对应总 8192 行、8 条 SQ、4 个提交核和 4096 WR 预算。固定 B 为 split，A 依次 split、single、single、split，做两整组，按通用步骤运行 `bw9_evidence.py` 和 `bw7_abba.py --factor issuer_processes`。额外固定 A，切换 B 进程分组，检查源端资源影响。单路只用 single。报告进程、线程和设备分组、逐流起止、共同活动比例、进程 CPU 去重、每路行率和总吞吐。任一上下文退出、交集不足、驱动拒绝多次建上下文时保留错误码、失败阶段、资源和版本，改测受支持的路径，不能静默退回多进程。

复现历史命令时核对 BW10/12 原始输入分布、slots、seed、burst、对齐、队列大小和实测 CPU，先原封复测。上述新配置用于内部配对。两条路径都做固定总资源及固定每路资源两类扩展，分别覆盖 584、656 B。四路径时先确认每个流至少有一组完整提交。

## 逐层消除固定计划的主机开销

1. 先在系统 provider 下测 stock、ordered，逐 WR 通知。额外跑 `aiv`、`aiv-shared`、`pull`、`pull-shared`，相同参数分别不带和带 `--tail-only`。逐项对照保留相同保序与组边界。用 `--factor notification` 和 `--factor shared_jfc` 配对。AIV 每链 128、两组交叠，Pull 每链 32。确认真实发送 CQ 的归属、每个 CQ 的唯一消费者和 credit。不要只看开关。
2. 仅在匹配源码、RPM、头文件、动态库、归档和加载自检通过后，按 [私有 provider](bw8-provider.md) 在 A 独立目录构建，在 CFG_RAW 指定 bw8_provider。禁止系统安装或全局改路径。先单上下文再双上下文。private 为同版重编译常规编码，encoded 为预编码、逐项通知，tail 仅减少通知。对比 `ordered → private → encoded → tail → db2/4/8`。每组固定新深度 4096，别用前例 2048 的基线比较 db8。四设备、每设备四 SQ、db8 需总行数 16384。逐组核对 WQE、WRID、环绕、拒绝、延迟、CQE、门铃和预编码时间。若加载失败，保留失败证据，继续系统 provider 测试。
3. 只在非 bond、独占 SQ、单源单目的、保序条件成立时做组尾实验。先验证逐 WR 对照、错序、部分成功、前缀失败、陈旧完成、超时排空和缓冲区污染。失败即停止该候选。汇报每组静默完成的推断范围。任何尾通知都不能替代 DataSystem 的逐项成功状态。
4. 所有档先短测后长测，命令默认预演。覆盖每设备 1/2/4/8 SQ，每设备 1/2/4 签发核，线程数整除 SQ 数。深度 512/1024/2048/4096/8192、JFS 4096/8192、poll 1/16/64 按额度限制筛选。先选固定每 SQ 预算再固定全局预算。另用 `--stats` 诊断未回收 WR 时间积分、SQ 空档、组间等待、首批供给占比和慢队列。报告每个组合的真实队列深度。禁止对提前拒绝的计划虚构分数。

```bash
# 每行是独立双端预览示例，使用空闲编号。复测换号，运行时加 --run
floor14 u0,u2 aiv 122001 --workers single --depth 4096
floor14 u0,u2 aiv 122002 --workers single --depth 4096 --tail-only
floor14 u0,u2 aiv-shared 122003 --workers single --depth 4096 --tail-only
floor14 u0,u2 encoded 122004 --workers single --depth 4096
floor14 u0,u2 tail 122005 --workers single --depth 4096
floor14 u0,u2 db8 122006 --workers single --depth 4096
floor14 u0,u2 stock 122007 --workers single --depth 4096 --stats
```

## 判定供给或设备限制

- 对最佳候选测有效载荷、共同时间、CPU ns/WR、poll 有效率、每次非空 poll 返回数、门铃/千 WR、实际 CQE 与推断 WR、观察到的在途和空档。固定所有物理资源再换进程模型。若 A 单进程退化，按线程比较提交和 poll、provider 共享锁、CPU 迁移、远 NUMA 访问与慢流等待。若只在新增设备后退化，先查重复 EID、路径重合和远端源布置。
- 按[双端采集说明](bw14-memory.md)分离源和目的 NUMA、工作集、轮换地址、stride、注册跨度与实际页型。复用 BW12 wide-repeat / wide-rotate，能用时分别测试预留 2 MiB 和 1 GiB 页。每侧分别保留 PMCG 的 tbu_tlb_cache_hit_rate、时间窗、端口原始值、CPU 计数、SPE 访存来源和置信限制。检查当前系统 B131 的能力，不能将另一站数据补入本侧。
- 至少三轮独立优化。若模板 CPU 降、吞吐不变，查回收和拥塞。若组尾改善，分别复核 poll 频率、空等和每批退役量。若拥塞只在一个节点，验证绑核、源放置与 UMMU。对仍能提升的主瓶颈，在新工作树修改、补测、无打点配对复测、记录反例。最后用另一行宽、不同工作集、排空小批和干净补丁重放验收。按通用步骤用 perf、SPE、BPF、ftrace 定到线程、函数和指令。
- 交付同进程最高稳定值、与 split 的差值、控制条件下逐项净收益、不可复现的峰值、各口负载和仍未排除的限制。注明固定流与逐批差异。汇总只留在现场，禁止上传、传出文件或推送，最多 50 个文本文件，每个最多 5000 行。
