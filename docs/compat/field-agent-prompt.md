# 交给双机实测环境 agent 的任务

最新主存中转实验请使用 [R9 staged 现场完整任务](r9-staged-field.md)。精准读取双模式对照见 [R9 双模式任务](r9-exact-field.md)。本页与 [R4 现场任务](residency-r4-field.md) 保留用于历史复现。

请在已配套的 openEuler / UMDK B089 双机上执行以下任务，交付可复现的功能结果、性能样本和仍待解决的问题。A 有 RTX 4090 D，B 提供池化 DRAM，两端的 host 通过 URMA 互联。使用现场批准的测试 worker 和独立命名空间，沿用现有内核、UB 软件栈、驱动及端口。

若任务是远端 DRAM 直接写 GPU，请从 [RH2D 的分支、配置和现场验收](../hisparse-rh2d.md)开始，按该表检出代码。下面的阶段一命令可用于 staged 对照。两种模式各用全新的 run；保存端口计数、设备后端传输事件、读取端物化字节与计算结果，分别给出结论。

## 目标与代码

1. 在 B 上将 prefill KV 以完整页分片写回，A 上的新请求只复用连续、依赖完整且内容相容的前缀。indexer 与 KV 要属于同一历史。decode 新行归当前请求的私有版本。
2. 管理历史页的是 DataSystem。框架决定本层实际缺哪些行和目标热槽。阶段一的数据路径为 **B 的对象分片 → A 的本地 DRAM → 经 PCIe 到 GPU 的选中行**。分别给出远端对象、主机窗口、设备目标和 attention 输出的证据。
3. 验证一个请求遇到可恢复的前缀引用失败时，同批其他请求继续。再测全热、部分冷和首次冷读。单卡用合成 KV、小张量和真实搬运或 attention 核即可。

先读[架构与场景](../hisparse-onload-on-datasystem-设计总览.md)、[开发接口和失败处理](../hisparse-onload-on-datasystem-详细设计.md)、[B089 版本与 SDK API](datasystem-b089.md)、[双机测试与参数](../hisparse-阶段一开发与双机测试.md)。已有的 [CPU 与原生 worker 验证](dual-sdk-tests.md)和 [SM89 编译记录](cuda-570.md)用于定位差异。测试的预期和源码入口见下表。

| 要定位的环节 | 首先看哪里 |
|---|---|
| 页归属、清单可见、写入确认、加引用和释放 | DataSystem 的 `python/yr/datasystem/hisparse.py`、`python/yr/datasystem/kv_client.py`、`tests/python/test_hisparse.py` |
| vLLM 命中长度、物理块分配、indexer 导入、首次缺行 | vLLM 的 `vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py`、`vllm/v1/hisparse/{external_prefix,external_source,runtime}.py` |
| SGLang 的本层 top-k、冷热槽及就绪时刻 | SGLang 的 `python/sglang/srt/layers/attention/dsa_backend.py` 和 `python/sglang/srt/managers/hisparse_datasystem.py` |
| 对象已读到但 GPU 内容错、padding 被改或等待超时 | 共享工程的 `hisparse_onload/{bridge,ops,layout}.py` 和 `hisparse_onload/native/` |

## 固定版本与准备

在 A 和 B 将用于此次验收的版本、已装 wheel、worker 二进制、实际 Python 模块路径记录在本次运行目录。以本文件所在的 onload_tests 提交为测试驱动基线。完整清单见[本轮发布记录](dual-sdk-tests.md#field-release)。如已有现场部署指南，可用它取得实际 worker、etcd、URMA 设备和已配置的端口。凭据通过受保护的文件传入，提交日志前脱敏。

从 bty 仓库获取源码。下例用于新建空测试目录。已有检出时，先核对工作区和提交，在独立检出中测试。下面的框架分支名相同，DataSystem 现场使用 B089 兼容分支。

```bash
git clone -b compat/hisparse-abbfde3-b089 https://github.com/bitianyuan123/onload_tests.git
cd onload_tests
git clone -b compat/hisparse-abbfde3-b089 https://github.com/bitianyuan123/yuanrong-datasystem.git
git clone -b feat/hisparse-datasystem-phase1-20261211 https://github.com/bitianyuan123/vllm.git
git clone -b feat/hisparse-datasystem-phase1-20261211 https://github.com/bitianyuan123/sglang.git
```

以下命令从共享工程根目录开始，先执行 `export ROOT="$PWD"`。在两端核对并切到发布记录里的固定 SHA。A 的两个框架可用各自 Python 环境和匹配的 CUDA 扩展，B 的写入驱动需要 CPU torch、NumPy、共享包与稳定版 SDK。在每个环境安装共享包，A 按[算子构建命令](../hisparse-阶段一开发与双机测试.md#安装与调用边界)编译 CUDA 版本并导出 `HISPARSE_OPS_LIBRARY`。现场用 DataSystem 0.8.2 的 worker、原生绑定及更新后的同版 Python SDK。已部署 `43297f2c4` 移植制品时，本轮 DataSystem 只需更新同版 Python SDK，可复用该提交的原生制品。若只有未打补丁的 0.8.2，按[稳定版移植说明](datasystem-b089.md)在测试实例构建部署。

```bash
python -c 'from yr.datasystem import hisparse as h; from hisparse_onload import PageTransfer; print(h.__file__, h.PrefixUnavailableError.__name__, PageTransfer.__module__)'
# 在 A 的每个 GPU 测试环境中另执行
python -c 'import ctypes, os, torch; assert torch.cuda.is_available(); print(torch.cuda.get_device_name(), torch.cuda.get_device_capability(), torch.version.cuda); print(ctypes.CDLL(os.environ["HISPARSE_OPS_LIBRARY"]).hisparse_copy_device)'
```

在 A 准备受保护的 `A_CONFIG`，其 `local=A, owner=B`。在 B 准备 `B_CONFIG`，其 `local=owner=B`。端点在文件中写成 `{"host":"…","port":31501}`，端口改为实际值。同一次联测两端使用相同租户、独立 namespace、确认等级，`window_bytes` 可先设为 4 MiB，先测 `durable=false`。使用 `client_options_file` 保存认证参数。每个框架用单独的命名空间，确认其解释器可以同时导入 DataSystem 的原生绑定和框架扩展。按[worker 身份探针](../hisparse-阶段一开发与双机测试.md#双机功能测试)在每台本机写读一个临时对象，取得两个不同的目录 ID。把结果作为 `A_WORKER_ID`、`B_WORKER_ID`。在一端生成 `RUN_ID=$(python -c 'import uuid; print(uuid.uuid4().hex)')`，将同一个值传给两端。

## 执行并判断结果

**1. 两个进程完成写回和首次远端读。** 在 B 写完并退出，再在 A 检查。先在新 run 做冷读，再做全页字节验证，否则后者会预热 A。保存每条命令的退出码和 JSON。

```bash
# B
python -m onload_tests.two_host --backend datasystem --device cpu --phase prepare \
  --config "$B_CONFIG" --run-id "$RUN_ID" --owner-id "$B_WORKER_ID"
# A
python -m onload_tests.two_host --backend datasystem --device cuda --phase check \
  --config "$A_CONFIG" --run-id "$RUN_ID" --owner-id "$B_WORKER_ID" \
  --consumer-id "$A_WORKER_ID" --verify-all-shards
```

默认应命中 512 个 token，4 个目标行中有 3 个不同源行，检查 16 个 K/V 分片、未选槽、私有新行、合成 attention 及结束时的窗口归还。在 A 用另一新 run 执行同样的 `prepare --device cuda`，`--config` 改为 `A_CONFIG`，核实 GPU D2H 与远端 owner 写入。独立测试命名空间排空后，用同一 run、形状和配置运行 `two_host --phase purge` 回收该 run 写入的公共对象。

**2. 验证框架实际消费的数据。** 从 A 的共享工程根目录分别运行。vLLM 的多页用例经过调度匹配、分配、worker 导入及首次稀疏读取。SGLang 的 `remote_rows` 经过 DSA `forward_decode`、真实缺行核和 Triton attention。两项均在合成输入上运行，不需要模型服务启动。GPU 用例报告 `skipped`、未收集或只运行了 fixture 时，将该项记为未验证并给出原因。

```bash
# A，共享算子
python -m unittest -v onload_tests.test_cuda
# A，vLLM 专用环境；VLLM_CONFIG 为本次 vLLM 的 A 端 JSON
export HISPARSE_DS_CONFIG="$VLLM_CONFIG" HISPARSE_TEST_DEVICE=cuda
export HISPARSE_EXPECTED_OWNER_ID="$B_WORKER_ID" HISPARSE_EXPECTED_CONSUMER_ID="$A_WORKER_ID"
export RESULT_DIR="${RESULT_DIR:-$ROOT/results/$RUN_ID}"
mkdir -p "$RESULT_DIR"
(cd vllm && PYTHONPATH="$ROOT:$PWD${PYTHONPATH:+:$PYTHONPATH}" python -m pytest -q -rs \
  -o junit_family=xunit1 --junitxml="$RESULT_DIR/vllm-multipage.xml" \
  tests/v1/kv_connector/unit/test_hisparse_connector.py::test_datasystem_multipage_scheduler_to_first_sparse_read)
python vllm/tests/v1/kv_connector/unit/test_hisparse_external_source.py -v \
  TestExternalSource.test_cross_worker_prefix_indexer_and_sparse_decode
# A，SGLang 专用环境；SGLANG_CONFIG 使用独立命名空间
export SGLANG_TEST_HISPARSE_DATASYSTEM="$(cat "$SGLANG_CONFIG")"
export SGLANG_TEST_HISPARSE_OWNER_ID="$B_WORKER_ID"
(cd sglang && PYTHONPATH="$ROOT:$PWD/python${PYTHONPATH:+:$PYTHONPATH}" python -m pytest -q -rs \
  test/registered/unit/managers/test_hisparse_unit.py -k datasystem_remote_rows)
```

vLLM 应在第四个目录项缺 indexer 时停在前三页，第五项完整也不能跨过缺口。用已导入的 indexer 做 top-k，在设备容量受限时从两个逻辑源页各取一行，报告里应有 3 次 indexer 读和 2 次源页读。SGLang 核对全热时零新增对象读取、替换一行时本层仅一条 miss、搬运行与写入源精确相同、attention 与独立 FP32 参考相符。测试同时包含私有 PD 快照用例，分别报告。若需要证明原生 mapped 路径，在 A 另设 `HISPARSE_MAP_HOST=1` 和 `HISPARSE_TEST_REQUIRE_MAPPED=1`、重跑共享算子及 vLLM 多页用例，记录实际完成路径。

**3. 注入请求级故障。** 用各框架环境从根目录运行 CPU fixture。这组测试故意让一个分片加引用失败，能定位请求隔离和引用归还。将结果与现场网络故障分开记录。

```bash
env -u HISPARSE_DS_CONFIG HISPARSE_TEST_DEVICE=cpu PYTHONPATH="$ROOT:$ROOT/vllm${PYTHONPATH:+:$PYTHONPATH}" \
  python vllm/tests/v1/kv_connector/unit/test_hisparse_external_source.py -v \
  TestExternalSource.test_partial_retain_preserves_writer_and_isolates_failed_receive
env -u HISPARSE_DS_CONFIG PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}" \
  python sglang/test/manual/mem_cache/test_hisparse_datasystem_cpu.py -v \
  TestHostOnload.test_partial_retain_truncates_only_one_request \
  TestHostOnload.test_writer_keeps_private_rows_after_partial_retain
```

**4. 测量并归因。** 先测固定形状，默认 staging。以下示例假定端口有可读的单调整数计数文件，字节换算单位已按设备确认。使用另一组新 run 单独测试 repeat 和不同并发。给每组记录至少三次原始结果。

```bash
HISPARSE_PROFILE=1 python -m onload_tests.two_host --backend datasystem --device cuda \
  --phase bench --config "$A_CONFIG" --run-id "$RUN_ID-bench" --pattern first-read \
  --rows 64 --width 144 --topk 8 --pages-per-step 4 --iterations 32 --warmup 4 \
  --concurrency 2 --source pool --bench-workload attention \
  --owner-id "$B_WORKER_ID" --consumer-id "$A_WORKER_ID" \
  --traffic-counter "$URMA_RX_COUNTER" --counter-unit-bytes "$COUNTER_UNIT_BYTES" --min-traffic-bytes 1
```

若使用厂商工具采集计数，去掉末行三个计数参数，采集测量前后快照。记录两端 worker 的实际传输路径、fallback 设置、端口和计数单位、同时段干扰流量，再判定是否经过 URMA。记录 PCIe 拷贝与 CUDA event、页物化字节、有效行字节、p50/p95/p99、RSS、窗口及 pinned 峰值。用相同形状分别做本机 pinned、A 本机 DataSystem、B 远端 DataSystem 对照，关闭 PROF 重测开销。将实测与正确性结果一起提交报告。可恢复 SFS 的重启测试仅使用独立可停止的测试实例，按[持久确认与恢复步骤](../hisparse-阶段一开发与双机测试.md#双机功能测试)保留原元数据和节点身份。

## 定位与交付

输出一张验收表，每项列出 PASS、FAIL 或未执行，附运行命令、固定 SHA、实际 wheel/原生库、关键计数、字节或 attention 断言、日志位置。区分 CPU fixture、真实 worker、CUDA 算子、框架 attention 和 URMA 物理链路各自的证据。网络端口有流量而缺少 worker 路径证据时，将“真实链路”标为待确认。

遇到失败先用最小可重跑的 run 定位。无前缀先查 namespace、兼容标识、清单角色及 indexer；首次读已有 A 副本则换新 run 核对放置；引用未完全归还时保留错误和 handle；CUDA 未排空时保持隔离。数据正确但 p99 上升时，比较逐层计划同步、分片物化次数和实际有效行。若需改代码，在相应仓库的新分支增加能复现问题的测试，完成最小修复，重跑该项及受影响的邻近用例，报告提交和前后对照。版本兼容改动在 B089 和较新 SDK 上用相同用例核对。现场地址、密钥、完整私有日志保留在测试环境。
