# R9 现场 agent 任务　vLLM HiSparse 兼容性和性能验收

> 本轮只验收 URMA 主存中转时，请使用[更新后的现场任务](r9-staged-field.md)和[合批与缓存设计](r9-staged-design.md)。

> 本文记录前一阶段基线。R9 的精准读取、可信易失对象和 owner v2 以[读路径设计](r9-exact-reads.md)和[现场任务](r9-exact-field.md)为准。原有 strict 配置继续有效。

可在新会话直接交付本页。以下指令以独立工作树、独立环境和独立测试数据为前提。

## 任务和权限

你负责独立完成环境核对、正确性、故障注入、配对性能测试、瓶颈归因、现场可逆优化、独立复验和归档。目标是在本机 DRAM 无法容纳全部活跃长上下文 KV 时维持高并发，降低持续 decode p99，同时守住共享前缀、同一步读取和失败处理语义。先读 [R9 设计及 API](residency-r9-design.md)、[R8 图册](../hisparse-r8-layout-atlas.html)、[UB/RH2D 环境恢复](rh2d-environment.md)、[R8 实验](residency-r8-field.md)和 [R7 实机手册](residency-r7-field.md)。版本和准入规则以本页为准。

1. 当前 R8 验收优先。禁止 checkout、替换 wheel、覆盖日志或停止正在验收的进程。先检查 GPU、UMDK、worker、端口和内存预算，只有独占授权的时段才跑硬件和压力测试。占用期间先做代码检查、CPU 回归和离线编译。没有独立设备时记录等待条件。
2. 只在已授权环境 clone、fetch、pull 和本地试验。禁止向外传输任何文件、原始输出、代码、补丁、截图或日志，禁止 push、上传、外部粘贴和新开外部服务。禁止重置生产设备、变更全局内核参数、扫描其他租户数据或清除非本任务对象。测试用合成数据和独立命名空间。所有原始数据及补丁留在现场。
3. 归档遵循[现场留存规则](field-archive.md)。所有主机合计最多 50 个 UTF-8 文本文件，单文件不超过 5000 行，单行不超过 16 KiB。无 perf.data、cubin、so、二进制补丁、密钥、真实地址、租户信息、模型内容及可还原的 KV。原始二进制只在现场获准的临时区处理。故障时先隔离，禁止以静默降级获得通过。

## 一　独立环境和基线

在两个已授权的本地 clone 上执行。设置 `VLLM_REPO`、`ONLOAD_REPO` 为现有仓库绝对路径，`RUN_ROOT` 为新的私有工作目录。以下只创建新工作树。若仓库尚未 clone，来源为 `https://github.com/bitianyuan123/vllm.git` 和 `https://github.com/bitianyuan123/onload_tests.git`。直接从对应的 HTTPS 地址拉取，保留现有远端配置。

```bash
set -euo pipefail
umask 077
: "${VLLM_REPO:?}" "${ONLOAD_REPO:?}" "${RUN_ROOT:?}"
mkdir -p "$RUN_ROOT"
ref=refs/heads/codex/hisparse-r9-compat
v9=2f33941603bd79ea542be621f704d76238fe2533
h9=c90fd9f5da25113716aeda373c4095be27e10295
for repo in "$VLLM_REPO" "$ONLOAD_REPO"; do
  project=onload_tests
  if [[ "$repo" == "$VLLM_REPO" ]]; then project=vllm; fi
  GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git -C "$repo" fetch --no-tags --no-recurse-submodules "https://github.com/bitianyuan123/$project.git" "$ref"
done
git -C "$VLLM_REPO" worktree add --detach "$RUN_ROOT/v9" "$v9"
git -C "$ONLOAD_REPO" worktree add --detach "$RUN_ROOT/h9" "$h9"
git -C "$VLLM_REPO" worktree add --detach "$RUN_ROOT/v8" 61f82a792bb21af7b25db19c86c6a5368440c650
git -C "$ONLOAD_REPO" worktree add --detach "$RUN_ROOT/h8" 6f9b2a3b11ab608e7ab21204f5b0fe341fa9c34d
export V="$RUN_ROOT/v9" H="$RUN_ROOT/h9"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
```

`h9` 固定共享代码，手册在后续文档提交。按现场稳定栈分别准备独立 Python 环境和缓存目录。不要在原环境执行 editable 安装。DataSystem 首选 B089 `237c4e4f1326d73244fd0c43fdfb779ce9b5e6da`，另开部署才用主线 `17619dc46dab5cbacba4949ad549d70225311b49`。核验两端 SDK、so、服务、provider、内核、GPU 驱动、UMDK 版本与设备权限。若原 R8 有本地补丁，额外保留“现场 R8”这一组，列明相对干净 R8 的差异。R9 无新增 vLLM 原生算子签名；只有经 ABI 和算子调用验证的配套二进制才可复用。

在当前 R9 专用环境执行。对照组在独立 shell 中切换为 v8/h8，避免路径串用。确认 `vllm.__file__`、`hisparse_onload.__file__`、`yr.datasystem.hisparse.__file__` 和运行时实际加载库。下面仅向私有终端输出路径，留档改用逻辑别名和哈希。

```bash
export PYTHONPATH="$V:$H:${PYTHONPATH:-}"
export TORCHINDUCTOR_CACHE_DIR="$RUN_ROOT/inductor9"
export TRITON_CACHE_DIR="$RUN_ROOT/triton9"
unset HISPARSE_DS_CONFIG
export HISPARSE_TEST_DEVICE=cpu
cd "$V"
python -B -c 'import vllm,hisparse_onload,yr.datasystem.hisparse as ds; print(vllm.__file__,hisparse_onload.__file__,ds.__file__)'
python -B -m pytest -q -rxs tests/v1/kv_connector/unit/test_hisparse_*.py tests/v1/core/test_prefix_caching.py
cd "$H"
python -B -m pytest -q -rs onload_tests/test_{device_plan,framework_vllm,private_tail,write_pipeline,host_cache,host_cache_transport}.py
python -B -m onload_tests.compile_device_plan --sm 89
```

上面共享库测试中的真 CUDA 项只在获得 GPU 时运行。若设备被 R8 占用，先在 CPU 隔离进程隐藏 GPU，仅跑纯 CPU 用例，之后重新执行真机项。`HISPARSE_URMA_INCLUDE_DIR` 指向 B089 兼容的 URMA 头文件目录。离线编译脚本验证 Triton 3.9 接口与 sm_89，实际卡和 Triton 版本不同须分别记录。开发机 `--noconftest` 的统计不可直接用作实机通过标准。检查两个草稿层上游 XFAIL 是否仍为同一原因。任何新增异常或意外跳过都要定位。

## 二　先证明功能成立

1. 复跑 `test_existing_prefix_waits_for_chunked_tail_seal`，在隔离 R8 树仅添加该测试观察原异常，再对照 `4bb916a280834c956eb15b390d3fcfcd29dda4f6` 和 R9。完整页→相同 3+1 行→不同 3+1 行，验证引用归零、不同内容保留私有。补同键并发、封页失败、释放前排空、CoW、取消以及重复释放。设置 `HISPARSE_ASYNC_SEAL_DEPTH` 为 0、1、2、4 分别验证，`HISPARSE_PRIVATE_TAIL_BYTES` 至少能容纳实验中的完整页并记录峰值。
2. 单连接器 `joint`，两进程共享命名空间，生产者完整发布后由新消费者导入，检查主 KV 和 Indexer 内容、缺中间页、缺角色和重算。禁用 APC 后不得访问联合目录，仍正确回收私有页。按 [vLLM 配置例](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/docs/design/hisparse.md#external-source-and-indexer-ownership) 再构建 `MultiConnector`，使用 `offloader`、两个 `kv_both`、APC 和 eager mirror，交换子连接器顺序。核对目标组、块号、作业数和逐字节结果。已算 16、主 KV 前缀 48 时最多补 32。第三页缺失时补 16，首个主页缺失时补 0。重启后本机主页映射丢失必须重算。拒绝重复连接器、错误角色、嵌套、非默认 load policy、自动预算和冲突配置。
3. GPU 资源获准后按 [R7 物理准入](residency-r7-field.md) 在已隔离区验证单口、双连接、两个独立 UDMA 口或 bond 的主存写、GPU 子区间写、乱序 CQE、单链失败、超时持有和迟到完成。区分不同连接与物理口，记录各口计数器差值、A 端本机复制、目的保护字节及 GPU 侧可见性。若硬件不支持、计数无法归因或驱动出现异常，只停止受影响组。required 失败不得改跑 staged 后仍标 direct。
4. 准备 `DS_STAGED`、`DS_REQUIRED` 两个私有 JSON 文件，绑定同一数据布局和预算。首次传输对照两组均移除 `host_cache`，配置中 `rh2d_mode` 分别与命令一致，`window_bytes` 至少能容纳一页。后者要求在 A 端注册实际目标区域，已验证 provider 且禁止回退。先使用 staged 执行以下测试。只有 provider 支持该小张量的注册和对齐时才复跑 required，否则记录约束并用下一节真实可注册的张量验证。此测试验证两个 worker 对象和真实 SDK 的组合；跨进程导入需另跑。

```bash
cd "$V"
HISPARSE_TEST_DEVICE=cuda HISPARSE_DS_CONFIG="$DS_STAGED" python -B -m pytest -q -rs \
  tests/v1/kv_connector/unit/test_hisparse_external_source.py::TestExternalSource::test_cross_worker_prefix_indexer_and_sparse_decode
```

## 三　分别量计划回传、设备回放和真实传输

先做小矩阵。热身后每组至少 2000 次，尾分位不稳定时增加到 10000 次或更多。以相同的形状、miss 轨迹、请求重排和随机种子做交替顺序，禁止只比较不同配置的最佳单次。

```bash
cd "$H"
for shape in '1 128 0' '8 128 4' '8 128 128' '16 2048 16'; do
  read -r b k m <<<"$shape"
  for a in no yes; do
    args=()
    if [[ "$a" == yes ]]; then args+=(--affinity); fi
    for mode in compact packed auto; do
      python -B -m onload_tests.vllm_plan_probe --device cuda --mode "$mode" \
        --batch "$b" --capacity "$k" --misses "$m" --warmup 50 --steps 2000 "${args[@]}"
    done
  done
done
for layout in mapped dense; do
  opts=()
  if [[ "$layout" == dense ]]; then opts+=(--dense); fi
  for width in 584 1152; do
    for mode in eager graph; do
      python -B -m onload_tests.device_plan_probe --device cuda --mode "$mode" \
        --batch 8 --capacity 32 --misses 8 --width "$width" --steps 2000 --warmup 50 "${opts[@]}"
    done
  done
done
```

- `vllm_plan_probe` 用相同的连续 resolver 输出对照行对列表和设备搬移结果，仅计主机导出边界。附加 `--profile` 独立采 10 次调用，核对 D2H、`nonzero`、同步、拼接和拷贝。字段 `packed_input_bytes`、`compact_result_bytes` 是计划计算量，不能直接填作总线实测字节。
- `device_plan_probe` 不发起网络读取。要求真实 CUDA graph capture/replay、同桶更改内容、零/部分/全 miss、映射、保护区、非法计数、越界、冲突、失败保持和恢复。报告 GPU event 分位、墙钟、额外内核数、工作区。禁止把它的数字称为 RH2D 或整模时延。
- 使用下面的传输探针与 [R8 第二节](residency-r8-field.md) 的重排和合并实验。先核对实际 owner、分片内容、校验、模式、字节数和 fallback，再测时。B 上的服务进程必须使用相同策略。若 required 的物理准入未通过，单独执行 staged 并记录原因。

```bash
cd "$H"
for path in staged required; do
  cfg="$DS_STAGED"
  if [[ "$path" == required ]]; then cfg="$DS_REQUIRED"; fi
  for pattern in hot mixed cold; do
    python -B -m onload_tests.portable_onload_probe --config "$cfg" \
      --mode "$path" --device cuda --pattern "$pattern" --seed 1 --objects 4 \
      --fanout 2 --ranges 3 --page-rows 64 --row-bytes 576 --warmup 50 --steps 2000
  done
done
```

## 四　真实框架与图执行

用同一模型、数据、上下文和合法 backend，从 R8 干净基线、单独封页修复、R9 eager 对照开始。R9 中在 `hisparse_source_store` 同级设置四个开关。先用 `hisparse_plan_export=compact`、`hisparse_device_fast_path=false`、`hisparse_indexer_mode=joint` 和 `hisparse_graph_mode=eager`。然后分别只切换 fast path、packed/auto、offloader、piecewise。两个连接器模式的前缀可见范围不同，先构造相同已算长度与相同缺行轨迹再作性能比较。

按以下两套配置分别验证。使用本地已有、经授权且匹配模型架构的权重或小型随机权重模型。提前检查 GPU 架构、显存和 attention backend。4090D 可能无法运行目标稀疏 backend 或完整模型。记录实际失败点，继续完成设备、传输及可运行的框架子集。不得通过更改模型类名伪造另一条路径的覆盖。

| 模型 | 进程变量 | `--compilation-config` 的 JSON 值 |
|---|---|---|
| 通用 DeepSeek V2/V3，有 index_topk | `VLLM_USE_BREAKABLE_CUDAGRAPH=0` | `{"mode":3,"cudagraph_mode":"PIECEWISE","use_inductor_graph_partition":false,"pass_config":{"fuse_rope_kvcache_cat_mla":false,"fuse_attn_quant":false}}` |
| 专用 DeepSeek V3.2，有 index_topk | `VLLM_USE_BREAKABLE_CUDAGRAPH=1` | `{"mode":0,"cudagraph_mode":"PIECEWISE","use_inductor_graph_partition":false}` |

两种均单 CUDA rank，无 DBO、speculative 或模型类替换。eager 使用 `--enforce-eager`。piecewise 设置 `hisparse_graph_mode=piecewise`，去掉该 eager 开关，检查最终实际生效的切分和回放次数。分别用有效行 2→1→0、同桶换槽、重排、连续 prefill 跨页、纯 decode、混合驻留和请求结束重用槽验证。每层检查实际 KV 和 Indexer 写入一次，padding 保持原值，历史对象版本与封页顺序正确，热槽就绪早于 attention。完整模型比较同条件 greedy 输出或匹配精度的 logits。图回放次数为零只能判 eager。负测应拒绝 FULL、缺失切分点、错误模型覆盖、真实 I/O 进入捕获区。设备断言反例独占子进程，失败后销毁该进程。

## 五　性能归因与自主迭代

1. 运行 [R7 长上下文和容量回放](residency-r7-field.md)与 [R8 现场矩阵](residency-r8-field.md)。横向对比全量 HBM、框架原生本地 pinned、DataSystem 本地、远端 staged、远端 required。再固定 A 可用主存，比较受限小批串行和池化高并发。覆盖单请求 KV 10 GiB 以上，无法装入时记录容量上限，禁止把缩模外推写作实测。固定 token 数和到达轨迹，分开报吞吐、排队、请求时延、TTFT、TPOT。合成循环只报代理指标。
2. 逐层统计驻留解析、导出、调度、租约与目录、区间合并、校验、缓存命中、WR/SGE、doorbell、CQE、可见性、H2D、attention、写镜像、封页、发布和回收。区分物理传输、物化、有效字节。记录 `HISPARSE_PROFILE=1` 的 `resolver.device_only_plans/packed_plans/direct_slabs/compact_plans/packed_input_bytes` 和原 transfer 计数。预热和正式计时时关闭分析。GPU event 与主机时钟通过采样锚点关联，重叠阶段按关键路径计，禁止直接相加各阶段 p99。
3. 扫布局、块步长、KV 行宽、K、实际 miss、同页聚集、batch、并发、组共享层数、冷热切换、写入深度和单双口。围绕 128 KiB 阈值两侧采点。保留至少一组未参与调优的形状与种子。复核约 270 ms 周期慢层是否仍跨路径出现。分轮使用 torch profiler、CUDA 时间线、perf、SPE、BPF、ftrace，按权限选择。比对 CPU 提交、off-CPU、系统调用、唤醒、访存、cache miss、频率和调度干扰。记录工具开销、丢样和不可用项。
4. 每轮只改一个证据充分的瓶颈。给出预期及反证、修改、测试和回退步骤。先跑正确性与故障，再做至少 5 轮配对 AB/BA 或 ABBA，按独立轮次报告差值及区间，保留 p50/p95/p99、CPU、内存、吞吐和超时。收益稳定且无正确性及显著资源回退才纳入下一轮。无效就记录后回滚本轮。继续识别剩余瓶颈，直至无有力候选、资源窗口结束或同一方向连续两轮无有效改善。最终从干净基线按序重放保留补丁，用独立保留集复验。现场不推送。
5. 交付摘要、版本与可复现命令、覆盖矩阵、失败用例、原始分位或可合并直方图、关键慢层的脱敏事件序列、性能分析、试验记录、回滚记录、按仓库划分的文本补丁和校验清单。每条记录关联 run_id、版本、配置摘要、种子、样本数、单位、计时边界和数据路径证明。按前述 50 文件、5000 行和单行限制检查最终目录。明确列出通过、失败、受硬件限制和未执行项，结论区分观测事实、推断和下一步。
