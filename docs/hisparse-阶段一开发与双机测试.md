# 阶段一实现与双机验收

两台服务器即可验收从远端 DRAM 取稀疏 KV 到 GPU 的数据链。计算机 A 挂一张 4090D，与池节点 B 各运行一个 DataSystem worker。测试生成可重建的 K/V 小矩阵和 indexer 页，不下载模型权重。功能判据是每个选中槽的有效字节、未选区域、前缀命中长度以及一个小 attention 的输出。性能判据使用同一形状、相同并发和相同传输证据比较结果。模型的 TTFT、生成吞吐及长上下文质量需要独立的模型推理实验。

长上下文、多个 decode 步及 A 主存受限时，使用[业务负载回放](compat/hisparse-workload-replay.md)和[同轨迹三组容量对照](compat/hisparse-capacity-field.md)。

最初的接入基线为 vLLM `3e8d2867b4`、SGLang `aa754655a9`、DataSystem `5b4a04f83e`。当前现场和较新版本的配套提交见[发布清单](compat/dual-sdk-tests.md#field-release)。实测环境可直接使用[双机测试 agent 任务](compat/field-agent-prompt.md)。持久对象的大小查询使用所属租户的目录元数据，即使当前没有 DRAM 副本也能找到分片；新版 worker 查询时跳过副本登记，避免污染冷放置检查。

## 安装与调用边界

从本工作区根目录安装共享算子包。在 A 上用与运行时兼容的 CUDA toolkit 构建 GPU 版本。纯 CPU 开发机可省略 CUDA 构建参数。两端使用本工作区构建的 DataSystem 客户端及 worker，vLLM、SGLang 分别在各自依赖环境中安装本工作区的检出。DataSystem 的 URMA 发行包须与主机驱动匹配。[DataSystem 构建与部署](../yuanrong-datasystem/docs/source_zh_cn/best_practices/best_pracitces_for_ub.md)

```bash
python -m pip install .
cmake -S hisparse_onload/native -B build/hisparse -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_CUDA=ON -DCMAKE_CUDA_ARCHITECTURES=89
cmake --build build/hisparse --parallel 1
ctest --test-dir build/hisparse --output-on-failure
export HISPARSE_OPS_LIBRARY="$PWD/build/hisparse/libhisparse_copy.so"
```

| 模块 | 调用入口与状态归属 |
|---|---|
| vLLM | 在已有的 HiSparseConnector 配置内设置 `kv_connector_extra_config.hisparse_source_store` 为下文 JSON 对象，设置 `--enforce-eager`、单 rank、单步解码。`kv_connector_extra_config.host_pool_gib` 设置逻辑历史容量，`window_bytes` 单独设置本机读写租约容量。worker 维护逻辑源块与不可变对象的映射，读取原生 residency 输出的真实 miss。prefill 掩码走同一行搬运。启用 prefix caching 时按源块和 indexer 块大小的最小公倍数发布完整文本前缀。[源块实现](../vllm/vllm/v1/hisparse/external_source.py) · [前缀准入与导入](../vllm/vllm/v1/hisparse/external_prefix.py) |
| SGLang | 已启用 HiSparse 的 CUDA DSA 服务在 `--hisparse-config` 的 `datasystem` 字段传下文 JSON，沿用 DSA 的 `--enable-hisparse --disable-radix-cache`，另设 `--disable-cuda-graph`。在该字段另设 `compatibility_id`（固定权重版本、布局及注意力语义）以启用 TP=PP=1 的文本前缀共享。`ingress_tokens` 为物理 PD 入站容量，按页对齐，并按需容纳在途 prompt。coordinator 使用原生 RecordMissPlan 的有效行，完整前缀连同 indexer 写回。常规 PD 沿原生 `decode_prefix_len` 握手接收未命中后缀，后缀必须能装入入站容量。启用下述私有快照交接后，两端用池传递完整公共页、请求私有 KV 与 indexer，原生 PD 仅需一个入站页。普通 HiCache 也可选用整页存储类。[协调器](../sglang/python/sglang/srt/managers/hisparse_datasystem.py) · [HiCache 后端](../sglang/python/sglang/srt/mem_cache/storage/datasystem.py) |
| 算子 | `RowLayout` 单独描述源和目的的页行数、物理页字节及各段。`gather_rows`、`write_blocks` 接收宿主行对，返回可等待的完成对象。`PageTransfer` 取得实际 SDK 租约，在生产流上提交，等设备完成和 D2H 收尾后提交或归还。指定另一条流时，调用者应先在该流等待实际生产者。[布局与压缩](../hisparse_onload/layout.py) · [提交与完成](../hisparse_onload/ops.py) · [SDK 绑定](../hisparse_onload/bridge.py) |
| DataSystem | `open_store` 建立面向读端 worker 和目标写入 worker 的两个连接。SDK 以不可变载荷、意图、收据、完整页目录组织 KV。`private_request` 限制 decode 页的作用域并回收请求对象。租约持有原生只读 buffer。`durable=true` 选择 WriteThroughL2，需要部署相应 L2。[池的接口和生命周期](../yuanrong-datasystem/python/yr/datasystem/hisparse.py) |

框架配置的命名空间应包含固定权重版本、量化和布局版本，并在切换未被自动编码的执行语义时更换。两套框架分别生成自己的前缀目录。通用算子也支持分段布局，开发者测试覆盖了 C4 的 value、scale 与尾部 padding。当前框架适配的布局和 batch 能力由准入检查决定。阶段一通过 **B 的 worker → A 的 worker/宿主页 → PCIe → A 的 GPU** 读回远端页，owner 写入和小元数据 RPC 的实际路径需独立观测。

### SGLang 的 prefill/decode 交接

对于单 rank CUDA DSA 的 Mooncake/NIXL 部署，两侧使用同一个 DataSystem namespace、`compatibility_id` 和一次请求特有的 bootstrap room。在两端受保护的进程环境中设置同一 HMAC 密钥（32 个随机字节的 64 位十六进制表示），在 `datasystem` 中写 `"pd_handoff_secret_env": "HISPARSE_PD_SECRET"` 指定存放密钥的环境变量名。配置私有交接后，prefill 将私有尾页封为只读快照，按位置记录 KV、index key/scale 和有效长度。decode 仍使用原生 PD 的最后一页与采样元数据握手，随后核对每个分片、恢复索引，仅在取得自己可写的私有版本后确认接手。第一个已接受的 decode token 只会更新这个新版本。新请求不能从公共前缀目录发现私有尾页。[框架交接实现](../sglang/python/sglang/srt/managers/hisparse_datasystem_handoff.py) · [DataSystem 接管协议](../yuanrong-datasystem/docs/source_zh_cn/best_practices/hisparse_host_pool.md)

源端沿用 scheduler tick 查接手状态。默认 120 秒超时只取消尚未领取的快照。接手方已经领取时需要明确的 ACK 或 abort，源端继续保留最后一份数据。控制面在原有调度线程首次收到原生终态时立即检查，此后按请求从 10 ms 到 500 ms 指数退避并分散查询时刻，暂时性 SDK 错误的间隔最高 1 s。接手进程故障且仍持有快照时需隔离故障会话后处理，避免迟到的 DMA 破坏复用缓冲。

## 本机开发者回归

四核 8 GB 开发机按改动范围选一项来跑。平时保留同一构建目录、依赖缓存和已验证的 worker。下面的耗时是本机样本。

| 本次改动 | 日常检查 |
|---|---|
| 设计、说明 | 核对链接和 `git diff --check`。|
| prefill、前缀或 decode 状态机 | `python3 -m unittest discover -s phase1_mock -t .`。只依赖标准库。本机含解释器启动约 0.08 秒，峰值 RSS 约 20 MiB，共 16 项。|
| Python SDK、某一框架或测试驱动 | 从下方选择改动模块的测试文件，开发时可按 `unittest` 的类名和方法名单跑。复用测试环境的 CPU torch 和内存 KV。|
| CPU 搬运行或边界检查 | 在已有算子构建目录增量编译，运行 `ctest --test-dir "$OPS_BUILD" -R host_copy --output-on-failure`。|
| 改动原生绑定、RPC、目录或持久化 | 增量编译受影响目标，先跑对应目录或 SFS 的定向用例。跨进程行为再用配套的两个原生 worker 验证。|
| 发布候选或设备路径变更 | 在固定提交上记录已执行的完整集成结果。URMA 与 PCIe 计数、CUDA kernel 执行和性能数据留给目标双机。相同代码的文档归档和版本标签整理直接引用现有记录。|

以下命令在根目录执行，Python 环境须有 NumPy、CPU 或 CUDA 版 PyTorch。第一条验证原设计的状态机。后续命令运行本次提交的算子、DataSystem SDK 和框架适配器。fixture 仅替代原生 KV 服务与硬件依赖。

```bash
python -m unittest discover -s phase1_mock -t . -v
python -m unittest discover -s onload_tests -t . -v
(cd yuanrong-datasystem && python -m unittest discover -s tests/python -p test_hisparse.py -v)
python -m onload_tests.two_host --backend fixture --device cpu --phase all --run-id cpu --verify-all-shards
python -m onload_tests.handoff --backend fixture --device cpu
PYTHONPATH=. python sglang/test/manual/mem_cache/test_hisparse_datasystem_cpu.py
PYTHONPATH=.:vllm python vllm/tests/v1/kv_connector/unit/test_hisparse_external_source.py
```

有 CUDA SDK 的编译机也可在没有 GPU 的情况下复核框架 CUDA 翻译单元。在 vLLM 环境运行 `onload_tests/compile_cuda.sh vllm /tmp/hisparse-obj`，在安装 apache-tvm-ffi 的 SGLang 环境运行 `onload_tests/compile_cuda.sh sglang /tmp/hisparse-obj`，目标均为 SM89。

以独立进程分别在不设置 `HISPARSE_OPS_LIBRARY` 和指定 CPU/CUDA 共享库时运行算子回归，可核验 Python 参考路径与 C++ 宿主实现。跨编译时，用 AArch64 C++17 工具链及目标 sysroot 对 `native/spans.cpp`、`native/test_host_copy.cpp` 设置 `-O2 -march=armv9-a`，在 ARM 主机或 `qemu-aarch64` 运行。模拟器只用于 ABI 和字节正确性。

### 在 CPU 开发机启动两个原生 worker

安装与本检出匹配的 DataSystem Python SDK，准备 `datasystem_worker` 和 `etcd` 可执行文件。原生构建树可将生成 SDK 的上级目录加入 `PYTHONPATH`，未打发行包时可用 `HISPARSE_WORKER_LIBRARY_PATH` 指定 worker 依赖的动态库目录列表。下列命令自行分配 loopback 端口、独立 UDS 和工作目录，并在结束后关闭所启动的进程。`--log-dir` 在指定位置内新建本次运行的目录，保留两端日志和存储文件供核查。[本机集群驱动](../onload_tests/local_cluster.py)

以下示例适用于带 URMA mock 的较新 DataSystem 和 CPython 3.11。稳定版 0.8.2 在开发机上使用普通 CPU 传输，启动命令须增加 `--readiness peer-readback`。四核 8 GB 的机器只启一个编译进程，待编译退出后再启动 worker。[稳定版构建配额与选项](compat/datasystem-b089.md#4-核8-gb-开发机的构建预算)

```bash
cmake -S yuanrong-datasystem -B build/ds-cpu -DCMAKE_BUILD_TYPE=Release \
  -DBUILD_PYTHON_API=ON -DPYTHON_EXECUTABLE="$(command -v python3)" \
  -DBUILD_WITH_URMA_MOCK=ON -DBUILD_WITH_URMA=OFF -DBUILD_HETERO_GPU=OFF \
  -DBUILD_STREAM_CACHE=OFF -DWITH_TESTS=OFF -DBUILD_THREAD_NUM=1 -DTRANSFER_ENGINE_BUILD_THREAD_NUM=1
cmake --build build/ds-cpu --target ds_client_py datasystem_worker_bin --parallel 1
export PYTHONPATH="$PWD/build/ds-cpu/generated:${PYTHONPATH:-}"
export DS_WORKER="$PWD/build/ds-cpu/src/datasystem/worker/datasystem_worker"
```

```bash
python -m onload_tests.local_cluster --worker "$DS_WORKER" --etcd "$ETCD" --log-dir "$RESULT_DIR"
python -m onload_tests.local_cluster --worker "$DS_WORKER" --etcd "$ETCD" --log-dir "$RESULT_DIR" --durable --framework-checks
```

第二条命令将写回模式设为 WriteThroughL2，等待 prefill 收据后对本测试的两个 worker 模拟同时故障并原位重启，保留 etcd、RocksDB 和共享文件目录。每轮启动均等待新进程就绪及两成员拓扑收敛，再通过 SDK 读写探针放行业务测试。`--framework-checks` 会为 SGLang 和 vLLM 各建立一个独立命名空间，从 consumer worker 执行框架的 prefill、跨请求前缀导入和 decode 读回。该选项需要 CPU 版 PyTorch 和运行对应框架测试所需的 Python 依赖。

## 配置两个 worker

可复用已配置的测试集群。新建独立实例时，`WORKER_ENDPOINT` 和 `ETCD_ENDPOINT` 均填写现场实际的 `host:port`，两端使用同一协调服务。按可用内存设置容量，例如 B 的 `POOL_MB=2048`，A 为 512。记录通告地址、用下文探针实测的目录 worker ID、软件版本、NUMA 节点、GPU/网卡 PCI 地址、URMA 端口号和计数单位。[多机 dscli 配置](../yuanrong-datasystem/docs/source_zh_cn/deployment/dscli.md)

```bash
dscli start -w --worker_address "$WORKER_ENDPOINT" --etcd_address "$ETCD_ENDPOINT" \
  --enable_urma true --enable_transport_fallback false --shared_memory_size_mb "$POOL_MB"
```

A 上的 `a.json` 如下，两个地址替换为本机与远端 worker 的实际地址。B 上的 `b.json` 把 `local` 改成 B 的本机地址，两个文件保持同一租户、命名空间与持久等级。独立运行的驱动可用 `client_options` 设置 SDK 认证参数。在框架的启动配置中，可指定 `"client_options_file": "/run/secrets/hisparse-client.json"`，由运行进程读取仅服务账号可访问的 JSON 对象，启动参数内只出现文件路径。位置查询需要对应元数据访问权限。

```json
{
  "local": {"host": "192.0.2.10", "port": 31501},
  "owner": {"host": "192.0.2.20", "port": 31501},
  "namespace": "hisparse-lab-f32-v1",
  "window_bytes": 4194304,
  "durable": false
}
```

## 双机功能测试

在 B 和 A 使用同一 `RUN_ID`。B 写入按页发布的公共前缀后进程退出，A 从新 SDK 会话导入。检测冷读时使用新的 run ID，传入 DataSystem 返回的实际 worker ID。0.8.2 的位置字段是注册 ID，较新版使用通告地址。可以在两台主机上各运行下面的 Python 片段，`CONFIG` 指向本节点的测试配置；分别将结果用作 `A_WORKER_ID`、`B_WORKER_ID`，两者应当不同。若权限或元数据不匹配，测试直接失败。需要验证真实 GPU D2H 写回到远端 owner 时，在 A 用另一个 run ID 执行同样的 `prepare --device cuda --config a.json`。

```python
import json, os, uuid
from pathlib import Path
from hisparse_onload import open_store

cfg = json.loads(Path(os.environ["CONFIG"]).read_text())
cfg.update(owner=cfg["local"], durable=False, namespace="worker-identity-probe")
store = open_store(cfg)
op = uuid.uuid4().hex
ref = store.put(op, b"id")
try:
    (size, locations), = store.locations([ref])
    assert size == 2 and len(locations) == 1 and locations[0]
    print(locations[0])
finally:
    store.purge_offline([op])
```

```bash
# B
python -m onload_tests.two_host --backend datasystem --device cpu --phase prepare \
  --config b.json --run-id "$RUN_ID"
# A
python -m onload_tests.two_host --backend datasystem --device cuda --phase check \
  --config a.json --run-id "$RUN_ID" --owner-id "$B_WORKER_ID" --consumer-id "$A_WORKER_ID"
```

| 场景 | 可检查的结果 |
|---|---|
| 请求 A 写回，两端分进程 | B 的 K 和 V 分片都有收据后才发布。默认 8 页 × 64 行，A 在第一次缺页处停止，恰好命中 512 个 token |
| decode 选末页末行、首张页里的同一行两次和一个新位置 | 在 4 个槽内逐字节比对 K/V，另一个哨兵槽保持原值。私有 decode 行无法从公共目录解析，公共 session 拒绝私有 ref。请求结束后窗口占用归零 |
| 小 attention | 在选中的 K/V 上执行点积、softmax、加权 V，和从原始确定性矩阵选行的 CPU 参考结果比较，`rtol=atol=1e-5` |
| 迟到写、损坏或不完整对象 | 单元测试注入无法排空的完成事件、缺 indexer、无效的有效索引及目的冲突。检查配额隔离、按整页截断或显式失败、阻止发布。硬件模式可停止独立测试集群中的 B，确认冷页缺失不会被当成零行成功 |
| 耐久性 | 两 worker 使用同一可恢复 L2，例如 `--l2_cache_type=sfs --sfs_path=/mnt/shared/datasystem`。使用独立持久目录并设置 `--rocksdb_write_mode=sync`，两个客户端配置设 `durable=true`。在 `prepare` 与 `check` 间模拟原 worker 的故障重启，保留协调服务、元数据目录、节点身份及 L2。此检出的 SIGTERM 会触发退役，再加入可能按新节点清除本地对象元数据。恢复后的 `check` 省略冷放置参数并加 `--verify-all-shards`，逐页校验收据、摘要、K/V 和 attention。内存确认与 L2 确认分开记录 |

按前述 A 的 512 MiB、B 的 2 GiB 配置测试容量时，在两个命令中同时加 `--pages 300 --rows 512 --width 512`，使用新 run ID。300 页的 K、V 有效载荷共 600 MiB，每个物化分片 1 MiB，小于 4 MiB 租约窗口。先从 B 写完所有对象，再从 A 做冷位置检查和稀疏取行，预期命中 153,600 个 token，读回的 4 个槽与 attention 均通过。记录 A 的 SDK 窗口与 worker 共享内存高水位。单独运行逐页恢复测试，以免扫全库改变冷读实验。

在 A 先执行 `python -m unittest -v onload_tests.test_cuda`，比较 C4 分段、跨页写回、尾部哨兵及生产流依赖。希望强制验证映射时设 `HISPARSE_TEST_REQUIRE_MAPPED=1` 检查实际完成路径。随后单独运行两个框架的测试。vLLM 入口使用合成块和实际 SourceLayer/PrefixWorker，SGLang 入口分配 DSA 缓冲并执行真实 CUDA miss kernel。运行前安装各自检出的框架、测试依赖和相应 CUDA 扩展。为两组测试使用单独的测试命名空间，日志注明运行、跳过和失败的用例。

```bash
HISPARSE_DS_CONFIG="$PWD/a.json" HISPARSE_TEST_DEVICE=cuda PYTHONPATH=.:vllm \
  python vllm/tests/v1/kv_connector/unit/test_hisparse_external_source.py
export SGLANG_TEST_HISPARSE_OWNER_ID="$B_WORKER_ID"
export SGLANG_TEST_HISPARSE_DATASYSTEM="$(cat a.json)"
(cd sglang && python -m pytest -q test/registered/unit/managers/test_hisparse_unit.py -k datasystem_remote_rows)
```

在 A 上还可以用两个独立 SDK 会话验证私有交接。将不含明文凭据的两端配置放在 A，双方配置指向同一租户、确认等级和 pool owner。测试先在 prefill 会话密封 6 行 KV 与 indexer，再由 decode 会话读行 5、0、3 并生成第 7 行。它逐字节校验新旧版本，检查 ACK、源端退休、窗口归零和离线清理。可将设备改为 CPU，在 GPU 装机前独立运行。[可执行交接测试](../onload_tests/handoff.py)

```bash
python -m onload_tests.handoff --backend datasystem --device cuda \
  --config a.json --producer-config b.json --owner-id "$B_WORKER_ID"
```

每次 `prepare` 的公共 op_id 可按驱动的 run ID、形状、页索引与 `key/value` 角色重建。使用独立测试命名空间。结束并排空该空间中的请求后，运行 `python -m onload_tests.two_host --backend datasystem --config a.json --device cpu --phase purge --run-id "$RUN_ID"`，传入与 prepare 相同的 `--pages`、`--rows`、`--width`，通过 SDK 的 `purge_offline` 回收该测试的公开页。正常退出的 benchmark 私有页随请求回收。[持久确认、清理顺序与中断恢复](../yuanrong-datasystem/docs/source_zh_cn/best_practices/hisparse_host_pool.md)

## 性能实验

在 A 上运行。`prepare` 另行报告 prefill 分片写入至获得收据、完整页清单发布的 p50/p95/p99。用不同 run ID 比较 owner 内存确认与已配置的 L2 同步确认。`bench --bench-workload gather` 测量一个平面从已知对象至设备行可消费的延迟。`--bench-workload attention` 对相同选择各取一份 K、V，计时到一层合成 attention 的计算完成。每个样本在计时后比较全部 K/V 字节和所选工作负载的计算结果。JSON 返回 p50/p95/p99、每秒操作数、有效 MiB/s、请求行字节数、租约页字节、SDK 窗口及 pinned 预算高水位、计算进程峰值 RSS、CUDA allocator 已用/预留峰值和可选 PROF。吞吐以并发批次的墙钟时间减去校验时间计算，包含线程提交与设备分配。每操作延迟从已分配的目标开始计时。开启 PROF 后，`bench.sdk_profile_measured` 只统计正式采样窗口，可用于比较实际 SDK 物化字节和申请的页字节。[可执行驱动](../onload_tests/two_host.py)

```bash
python -m onload_tests.two_host --backend datasystem --device cuda --phase bench \
  --config a.json --run-id "$RUN_ID" --pattern first-read --iterations 256 --warmup 16 \
  --rows 64 --width 144 --topk 8 --pages-per-step 4 --concurrency 4 --source pool --bench-workload attention \
  --owner-id "$B_WORKER_ID" --consumer-id "$A_WORKER_ID" \
  --traffic-counter "$URMA_RX_COUNTER" --counter-unit-bytes "$COUNTER_UNIT_BYTES" --min-traffic-bytes 1
```

`URMA_RX_COUNTER` 指测试端口实际的单调整数计数文件。按设备定义将计数换算为字节。采样窗口位于预热后至测量结束。共享端口要排除其他负载，并结合两台 worker 的传输日志验证对象走了 URMA。若设备只能从厂商工具获得计数，外部采集前后快照，省略 CLI 的三个计数参数，报告中附原始快照。没有计数证据的结果只记为端到端读回。每个 first-read 操作都有独立新对象，repeat 以 `--pages` 指定的工作集轮转。默认历史可大于 SDK 窗口。要检验 worker 内存压力，另设总 payload 显著超过 A 的 worker 容量、可在 B 容纳的配置，采集 worker 内存峰值与驱逐量。

| 对照 | 切换方式 | 应记录的差异 |
|---|---|---|
| 本机 pinned CPU → GPU | 用 `--backend fixture --source pinned --device cuda --phase bench`，省略真实配置与放置检查 | CPU 择行、一次连续 PCIe 拷贝及完成等待的基线 |
| 本机 DataSystem | A 的配置将 owner 设为 A，使用 `--source pool` | SDK 元数据、物化、校验和行搬运的代价 |
| 远端 TCP / URMA | 两种 worker 配置分别运行，用不同 run ID，以相同页形状及分布比较 | 同时记录网络端口计数、传输协议、PCIe 流量、CPU 占用；冷读页字节与行有效字节分开 |
| 热度、稀疏度、并发 | 切换 `--pattern repeat/first-read`，扫描 `--topk` 和 `--concurrency`。固定 top-k 为 8 时，令 `--pages-per-step` 依次取 1、4、8，每步读取相同数量的行。窗口应能容纳同时在途的不同对象 | 页越分散，本步申请的页字节越多。逐组记录有效行字节、页字节、端口增量、尾延迟与饱和点。资源不足应显式返回错误 |
| staging / mapped | 默认 staging，`HISPARSE_MAP_HOST=1` 尝试注册映射，`HISPARSE_PROFILE=1` 输出实际路径的页数 | 注册失败可回退 staging，检查 `read_mapped_pages`、`read_staging_pages` 及混合波次计数。映射只覆盖 A 本机 host → GPU |

性能验收先做无丢行、无错误、固定工作集下内存可回收三个检查，再比较实验组的 p99 与有效带宽。重复运行至少三次并保留每次 JSON 和原始设备计数。本仓库没有来自该双机配置的绝对带宽、尾延迟或 TTFT 门槛。

## ARMv9 热路径与观测

- 搬运计划按批校验，CUDA 每个 warp 拷贝一个连续段，按源、目的及长度的共同对齐选择 16、4 或 1 字节访问。数据面无逐行共享计数和原子加。CPU 后端依赖平台 `memcpy`。控制面窗口、同对象并发订阅和释放使用锁，优先控制每页一次的竞争。
- GPU 提交使用当前生产流或显式 stream，完成用 blocking CUDA event 等待。默认 staging 按 `HISPARSE_STAGING_BYTES`（每个方向的单批 scratch 上限，默认 4 MiB）分波，上一波完成再复用预算。每个并发操作可占用一块 pinned 和一块同等大小的设备 scratch，另有计划数组。连续设备段直接与 pinned 缓冲拷贝，散行才申请设备打包缓冲。CUDA 进程还按 `HISPARSE_MAX_PINNED_BYTES`（默认 64 MiB，进程启动前设置）限制同时在途的 staging 数据、描述符及映射注册预算。超额时返回 `BufferError`，设备未确认排空时保留额度。该计数不含 PyTorch 分配器已经缓存的空闲块。可选映射在 CUDA 可安全注册本地缓冲时使用。
- `window_bytes` 限制每个 SDK 实例持有的页租约。worker 的共享内存、元数据、RPC 缓冲、设备热槽、暂存与写时复制另计。以一页窗口更新部分旧页时，顺序读出旧版本，释放读租约，再构造新页，峰值有额外一页的 CPU 快照。实际验收记录两侧 worker RSS/SHM、计算进程 pinned 内存及 GPU 峰值。
- 算子不创建轮询线程。ARM 主机先按 GPU、URMA 端口的 NUMA 拓扑绑定 worker/计算进程、在相应 NUMA 节点分配页。比较 worker 的 `urma_event_mode=true/false` 时固定 CPU 亲和性、arena 配置及并发。用 perf 统计上下文切换、迁核、cache miss 和实际 CPU 时间。测得共享 cacheline 竞争后再调整线程绑定或分片，不假定缓存行大小。
- 常态关闭 `HISPARSE_PROFILE`。启用后每个 `PageTransfer.stats()` 可读获取对象、提交、排空、提交收据耗时及完成路径；独立构造的实例分别计数，`for_store` 派生的私有搬运与父实例合计。SDK 的 `profile_snapshot()` 另报 native 读、SHA-256、意图/收据与载荷写入，用于区分池内确认与 PCIe 等待。CPU 时钟包含等待时间。用 Nsight Systems 检查 CUDA 核、H2D/D2H 和流依赖，用 DataSystem/URMA 计数核实网络。摘要校验、不可变元数据写入、逐页同步等成本均计入端到端延迟。

在计算节点可用下列命令记录固定 CPU、内存节点的样本。先用 `lscpu -e` 与 PCI 设备的 `numa_node` 选定 `CPU_LIST` 和 `NUMA_NODE`，并给 worker 的传输线程留出 CPU。将同一基准分别在 PROF 开、关时运行，比较采样开销。对照 worker event/poll 两种配置时同时记录 worker 进程 CPU 时间，检测空载轮询与繁忙时的唤醒开销。

```bash
perf stat -e task-clock,context-switches,cpu-migrations,cache-misses -- \
  numactl --physcpubind="$CPU_LIST" --membind="$NUMA_NODE" \
  python -m onload_tests.two_host --backend datasystem --device cuda --phase bench \
    --config a.json --run-id "$RUN_ID" --pattern first-read --bench-workload attention \
    --topk 8 --pages-per-step 4 --concurrency 4
```

## 本次开发验证记录

| 环境 | 已执行的检查和结果 |
|---|---|
| CPU 协议与公共算子 | 原设计的 16 项回归通过。工作区算子与驱动套件 15 项通过，2 项 CUDA 设备测试因无设备跳过。默认合成负载写入 16 个 K/V 分片，第二个请求命中 512 个 token，在 24,576 B 的单页窗口内恢复稀疏行并逐字节核对全部分片。 |
| 框架 CPU 入口 | SGLang 在 Python 和原生宿主搬运加 PROF 两种路径上各通过 19 项，涵盖部分索引页、写权竞争与 ACK 重试。vLLM 相关回归 33 项通过，另有 3 个子例通过、2 项原有预期失败。CPU 版 PyTorch 缺少 pinned allocator，依赖它的 1 项既有测试另列。通过 `--framework-checks` 在同步 SFS 配置下运行两个框架的集成用例，真实 SDK、双 worker、CPU 搬运组合分别通过了前缀导入、索引器和稀疏读回检查。 |
| DataSystem SDK 与本机双 worker | 从检出源码以 URMA mock 编译并链接 SDK、Python 绑定和 worker。SDK 故障注入 14 项通过，真实 worker 的不可变写与 nested refs 回归通过。两个独立 worker 进程、etcd 和独立客户端运行 4 页 × 8 行、每分片 1,024 B。B 本机写和 A 指定 B 为 owner 的写均成功，冷读前核对全部 8 个分片的位置，恢复 32 个 token，并通过 K/V 和 attention 校验。合成单层 attention 的 6 次正式采样请求 12,288 B 有效行、36,864 B 页。私有快照按行 5、0、3 读取并从 6 行续写到 7 行，ACK、退休、清理通过。 |
| 故障恢复 | 在两个真实 worker 上启用 WriteThroughL2、同步 RocksDB 和共享文件目录。写入后同时终止两进程，在原地址与目录重新启动，使用新客户端找回全部 8 个冷分片及收据。逐字节比较、稀疏 attention、重启后的继续写入与清理均通过。此轮使用本机文件系统模拟共享 SFS 挂载。 |
| ARMv9 / CUDA 编译 | 宿主搬运编为 Neoverse N2 目标 AArch64 ELF，并在 QEMU 执行；使用该检出的 protobuf/BRPC 生成代码、CPython 3.11 头文件及 URMA mock，DataSystem 原生客户端、worker 读取服务与 Python 绑定三个修改过的完整翻译单元均编为 AArch64 对象。CUDA 搬运库和 vLLM、SGLang 两个实际使用的 CUDA 翻译单元均已按 SM89 编译。CPU 与带 CUDA 的 CMake 构建均通过宿主 CTest。 |
| 真机验收 | 4090D 的 kernel 执行、真实 URMA 传输、ARM 物理核上的尾延迟、带宽及 NUMA 影响均须在目标双机采样。可使用本文的冷放置检查、URMA 端口计数、pinned 对照与逐行验证保留完整记录。 |

<a id="framework-publish-review"></a>

### 上游合入前的正确性与恢复回归

| 场景 | 必须观测到的结果 | 覆盖入口 |
|---|---|---|
| vLLM 分块 prefill 只剩一个 token | 共享前缀与延迟镜像组合在启动时报告不兼容。关闭共享前缀或沿用原生路径时仍可配置延迟镜像。调度器在 16 行页的 15+1 两步中只为完整页发出保存命令 | [配置与调度回归](../vllm/tests/v1/kv_connector/unit/test_hisparse_connector.py) |
| vLLM 同批同键、两 worker 同时首次发布 | 相同字节绑定同一公共页。KV 或 indexer 任一角色不同，败选请求保留自己的字节，后续步也无法将分歧历史发布为共享前缀 | [worker 竞争回归](../vllm/tests/v1/kv_connector/unit/test_hisparse_external_source.py) |
| SGLang 分块 prefill、同层混合冷热行 | 只有本机已有页的 KV 和 indexer 都匹配才导入后续命中。热槽全命中时读取次数为零；加入一行冷数据，只补齐计划中的冷行。HiCache 插件的独立页读写另测 | [协调器回归](../sglang/test/manual/mem_cache/test_hisparse_datasystem_cpu.py) · [CUDA 注册用例](../sglang/test/registered/unit/managers/test_hisparse_unit.py) |
| 两个独立 SDK 客户端进程争同一页 | 两端候选各自备齐后在屏障会合。无论 indexer 相同或相异，两个客户端都只能看到一个完整胜者。核对每个角色的操作 ID、字节及目录收据，确认落选分片收据已删除。耐久模式在验证前杀掉并重启两个 DataSystem worker | [跨进程竞争与读回](../onload_tests/prefix_race.py) · [双 worker 驱动](../onload_tests/local_cluster.py) |
| 发布者进程中途退出 | 子进程提交第一个角色后直接退出，此时公共目录仍缺页。新写者能正常发布，使用原写者的持久候选日志离线回收残片后，胜者的 KV 和 indexer 仍逐字节正确 | [中断与对账用例](../onload_tests/prefix_race.py) · [SDK 故障注入](../yuanrong-datasystem/tests/python/test_hisparse.py) |

**本地实测。** vLLM connector、源页和统计三组联合运行，39 项通过、6 个子例通过、2 项既有预期失败。公开的 `LLM(...)` 启动入口使用临时本地模型配置验证了镜像参数的拒绝条件。CPU-only PyTorch 的测试引导指定 CPU 设备及其真实的 pinned allocator 能力，并以 `--noconftest` 绕开全局 GPU/模型依赖。SGLang 协调器与存储适配在 Python 搬运和原生宿主库加 PROF 两种路径上各通过 23 项。DataSystem SDK 的 21 项通过，公共算子与集成驱动 16 项通过、2 项因无 GPU 跳过。原协议样例 16 项通过。SGLang 的 CPU 用例在设备边界注入 miss 计划，两套框架的核均按 SM89 离线编译通过。

**框架独立开发。** 从 `pyproject.toml` 离线构建搬运包 wheel，装入临时目录，使用构建出的 DataSystem SDK，将工作区根目录从 Python 模块搜索路径移除后，vLLM 源页套件 9 项、SGLang 协调器套件 23 项均通过。两个框架都能从已安装的包取得内存客户端替身。生产路径只有在启用公共前缀时才要求 SDK 提供候选接口。[测试支持模块](../hisparse_onload/testing.py)

**原生服务联调。** 按本文的 `local_cluster --durable --framework-checks` 命令，在 loopback 上运行 etcd、两个真实 worker、独立 SDK 客户端和同步文件 L2。上表的跨进程竞争、重启读回、写者中断清理，以及每个框架两项发布/复用/稀疏读取用例均通过。已搭建两节点环境时，还可以在 GPU 主机上使用两份连接到同一 namespace 和 owner 的客户端配置，单独运行竞争测试：

```bash
python -m onload_tests.prefix_race --config-a a.json --config-b b.json
```

**性能观测。** 在 `HISPARSE_PROFILE=1` 下对比 `write_selected_bytes`（本次更新的行）、`write_object_bytes`（提交的整页）和 `write_base_read_bytes`（部分更新先读取的旧页）。`write_base_read_ns` 单列获取和复制旧页的耗时。这些计数描述逻辑对象和搬运行，两机链路上的真实字节须用 URMA 端口计数和 GPU profiler 核对。CPU 回归用两次 2 B 更新构造 4 B 页，预期三项累计分别为 4 B、8 B、4 B。[写时复制计数断言](../onload_tests/test_operators.py)

验收本地 DRAM 容量时，`window_bytes` 只约束活跃 SDK 租约。部分更新保留的旧页字节、校验设备摘要的临时页、P/D 入站区和 DataSystem worker 的本地副本另占内存。并发升高时分别采样推理进程和 worker 的 RSS、SHM 与 pinned 高水位，才能判断实际机器是否容得下目标并发。
