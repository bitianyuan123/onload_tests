# 给 URMA 主存池现场 agent 的接续任务

本轮优先关闭主存池的功能缺口，建立可交接的性能基线；记录高并发受限内存的收益或负收益。现场 agent 遇到可复现瓶颈时可直接从基线建分支、改代码、回归并提交最小补丁。逐轮验收、慢 token 诊断和补丁保留条件见[现场性能优化步骤](hisparse-performance-optimization.md)。

长上下文、多个 decode 步及 A 主存受限时，使用[业务负载回放](hisparse-workload-replay.md)和[同轨迹三组容量对照](hisparse-capacity-field.md)。

**建议继续原现场会话。** 该会话已掌握两台机器、B089 构建缓存、测试实例、原始日志与失败复现条件。复用现有基础设施，在干净的检出目录和新测试命名空间开始。目标是缩短实际 decode 稀疏读 p99，同时校验每个输出字节、前缀隔离和读窗口归还。[实测基线和口径](field-results-20261213.md) · [原有双机验收命令](field-agent-prompt.md)

本轮配套源码为 [yuanrong-datasystem `153e3f226b`](https://github.com/bitianyuan123/yuanrong-datasystem/commit/153e3f226b2602a402864ca40fbe04332464406a)、[vllm `35beec236f`](https://github.com/bitianyuan123/vllm/commit/35beec236f7289b5615d09d196b71e2244e396a1)、[sglang `cc34151240`](https://github.com/bitianyuan123/sglang/commit/cc34151240ed0655f2cbf0482d5cb3e12c333eda)。

1. 取 bty 的 onload_tests 和 yuanrong-datasystem `compat/hisparse-abbfde3-b089`、vLLM 和 SGLang `feat/hisparse-datasystem-phase1-20261211`。记录实际四个 SHA、wheel 哈希、Python 实际导入文件和 worker 二进制标识。使用本次分支头重建/部署测试 worker，核实两端配置。从测试实例的启动参数删除旧实验专用的 `--urma_gather_nocomp`，本次 worker 按 WR 确认完成。直接构建分支头即可。将客户端和 worker PROF 的开/关状态随样本记录。
2. 先按原命令跑 prefill、前缀复用、decode、独立/组合 SGLang remote_rows 与 PD 快照。记录第一个 CUDA 错误和退出时清理错误分别出现的位置。vLLM 有匹配的原生扩展时跑完整 resolver，缺失时标记该子项仅编译覆盖。成功样本记录实读对象位置、稀疏结果、未选行和窗口归零。
3. 从 A 运行以下等工作量冷读矩阵。`A_CONFIG` 是 A 读 B 的测试配置，`A_WORKER_ID`、`B_WORKER_ID` 取自本轮 worker 目录，`OUT` 是新的本地结果目录。先用 `N=32` 冒烟，正式比较用 256 或更多测量样本并至少三轮。确认 B 池能容纳全部首次读分片和元数据。逐形状交替运行模式以减少温度和背景流量漂移。

```bash
set -euo pipefail
: "${A_CONFIG:?}" "${A_WORKER_ID:?}" "${B_WORKER_ID:?}" "${OUT:?}"
mkdir -p "$OUT"
run=$(python -c 'import uuid; print(uuid.uuid4().hex)')
for shape in 1,1 4,1 4,2 8,1 8,4; do
  IFS=, read -r pages concurrency <<< "$shape"
  for rep in 1 2 3; do
    modes=(scalar plane step)
    if [[ $rep == 2 ]]; then modes=(step scalar plane); fi
    if [[ $rep == 3 ]]; then modes=(plane step scalar); fi
    for mode in "${modes[@]}"; do
      enabled=1; plan=$mode
      if [[ $mode == scalar ]]; then enabled=0; plan=plane; fi
      tag="$run-p$pages-c$concurrency-$mode-$rep"
      HISPARSE_BATCH_ACQUIRE="$enabled" HISPARSE_BATCH_PLAN="$plan" \
        python -m onload_tests.two_host --backend datasystem --phase bench --device cuda \
          --source pool --pattern first-read --bench-workload attention --config "$A_CONFIG" \
          --owner-id "$B_WORKER_ID" --consumer-id "$A_WORKER_ID" --run-id "$tag" \
          --rows 64 --width 144 --topk 8 --pages-per-step "$pages" --concurrency "$concurrency" \
          --iterations "${N:-256}" --warmup 8 >"$OUT/$tag.json" 2>"$OUT/$tag.stderr"
    done
  done
done
```

4. 每组报告各轮 p50/p95/p99、共同墙钟有效 MiB/s、ops/s、有效字节及整页字节。用显式 `profile=true` 的配置单独复跑取证，按测量窗读取 `bench.sdk_profile_measured.read_native_calls/read_native_keys`。4 页 K/V 若每步 8 个唯一对象合计不超过共享层单次分组预算（默认整个窗口的一半）且当前可预留，则逐对象/逐平面/整步应分别为 8/2/1 次客户端原生读取。另跑一个窗口偏小且并发较高的样本，核对缩批与失败后的资源回收。用单机 DS 和 pinned 各跑同形状对照。区分 SDK 调用次数、worker 间 RPC 数、物理 WR/CQE。
5. 在独立测试实例固定 step 方案，分别改变 worker 的 `--enable_worker_worker_batch_get` 与 `--urma_event_mode`，用相同二进制和 2×2 对照，保持数据放置、CPU/NUMA 绑定和并发相同。默认关闭 `--enable_urma_perf` 的计时轮与另开 PROF 的诊断轮分开。采集实际 flags、A/B 同窗的 worker 批请求/单请求、WR/SGE/CQE、CPU 时间、上下文切换和唤醒延迟。事件模式增加空闲→突发→再次空闲，以及持续并发下 CQ 收割至通知应用线程的最大间隔测试；若有原生测试制品，运行 `--gtest_also_run_disabled_tests --gtest_filter=UrmaObjectClientTestEventMode.DISABLED_ColdBatchesAfterIdle`。遇到超时、丢通知、数据错误时保留第一次失败的配置与日志。
6. 在独立测试实例做一次故障演练，按准备失败、WR 链部分受理、已提交后迟到 CQE、请求已送出但应答丢失分别记录。构建启用 `WITH_TESTS` 的制品后先跑 `ds_ut --gtest_filter=UrmaGatherCompletionTest.*` 和 `ds_ut_object --gtest_filter=WorkerGatherResponseTest.*`，再跑 `ds_st --gtest_also_run_disabled_tests --gtest_filter=UrmaObjectClientTest.DISABLED_LostHostGatherResponseRetainsDestinations`。确认 B 持有未完成写的源，A 未发布疑似已写的主存，在无法确认完成时不向原目标重放。若 A 隔离了目标，记录隔离字节或分配数量、错误与进程存活时间，停止该轮发流，先排空或关闭测试传输，再重建测试 worker。隔离可能持续至传输析构，性能采样须开启新一轮。
7. 新的调优点每次只改一个因素。p99 在重复运行中改善且所有功能断言和资源归还通过后再保留，写出吞吐和内存的代价。交付脱敏表、版本、开关、失败/跳过项和可重放的最小补丁。未经现场验证的推测单列。原始地址、认证配置和日志保存在测试区。
