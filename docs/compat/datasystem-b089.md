# 在 openEuler SP3、UMDK B089 和 RTX 4090 D 上运行阶段一

本次移植保留了三个组件的边界。推理框架维护前缀身份、当层缺行和目的热槽。DataSystem 维护不可变页、共享清单、私有尾页和读租约。共享算子只使用本地已绑定的内存与设备流。适配工作集中在历史 DataSystem 的定点写入、元数据查询和客户端构造。开发分支与稳定分支可以分别构建，使用同一组框架调用和对象格式。

本轮前缀保活修复和框架集成用例的配套提交见[发布清单](dual-sdk-tests.md#field-release)。下面的原生制品和硬件 ABI 结果保留其实际验证时的提交号。

## 版本和部署范围

| 项目 | 稳定环境或本次锁定点 | 对开发和部署的影响 |
|---|---|---|
| 系统与 GPU | 鲲鹏 AArch64，内核 `6.6.0-145.3.13.143.oe2403sp3.aarch64`，源码 `1c4ae507d1ee`。计算节点有 RTX 4090 D、驱动 570.144（内核模块 `8ec351aeb96a`）和 CUDA 12.8；池节点仅配 CPU。 | 保留现有内核、驱动与 SMMU 配置。GPU 只访问本机 DRAM。设备侧产物为 SM89，宿主侧目标为 AArch64。[CUDA 构建与实机验收](cuda-570.md) |
| UB 栈 | 现场记录为 UMDK 25.12.0-B089、obmm 1.0-3、ubctl 1.0.3-3、ubs-comm 1.0.0-25、ubs-engine 1.0.0-61、ubs-mem-shmem 1.0.0-8、ubutils 1.0.2-6。 | 阶段一使用系统的 host URMA 和普通主机页，不需要安装 UB.MEM provider 或更新以上包。B089 的 spec、Source0 与补丁以制品提交 `a3326ec4de8f` 为一组；同名 Source0 还需配套 spec 补丁。SP3 分支较新的 B149 不能代替现场版本。[B089 制品 spec](https://gitcode.com/src-openeuler/umdk/blob/a3326ec4de8fba5abf6a1aff5e03161e5564c54a/umdk.spec) |
| DataSystem | 稳定源码 `abbfde3b6fbdf3f94a7cc3417ec326c4b129bac1`，仓库 `VERSION=0.8.2`，移植提交 `43297f2c4`。本次比较的上游 master 为 `e04d549568e5`，`VERSION=0.10.1`，配套 HiSparse 开发提交为 `372256457aba`。 | 两台机器的 worker、内置 master、Python SDK/原生绑定均选择同一套移植制品。记录提交号与 wheel 校验和，单凭 0.8.2 包名无法区分原版和移植版。[稳定基线](https://github.com/openeuler-mirror/yuanrong-datasystem/tree/abbfde3b6fbdf3f94a7cc3417ec326c4b129bac1) · [稳定移植](https://github.com/bitianyuan123/yuanrong-datasystem/commit/43297f2c437ba0762d7db58a4492c26f9f5f0337) · [开发版](https://github.com/bitianyuan123/yuanrong-datasystem/commit/372256457abab456fea479a31872206ae02d896b) |
| 推理框架 | 使用已有 vLLM `4a96fd5304` 和 SGLang `39b824e6de` 验证适配契约。 | 框架只依赖共享包与 HiSparse SDK 的能力。4090 D 的算子正确性可以用合成 KV 和索引单独验收。完整模型还需要支持 SM89 的 attention backend 和与 R570 兼容的 PyTorch/扩展。[vLLM 分支](https://github.com/bitianyuan123/vllm/commit/4a96fd530455dfd5cfd743eead7aa0fe08790b76) · [SGLang 分支](https://github.com/bitianyuan123/sglang/commit/39b824e6de1ed4dd03719a5ad09ef32580584318) |

重复制品时按安装 RPM 的 **Version 和 Release** 找 spec，再取它列出的 Source0 与补丁。已核对 obmm 1.0-3、ubctl 1.0.3-3、ubs-comm 1.0.0-25、ubs-engine 1.0.0-61、ubs-mem 1.0.0-8、ubutils 1.0.2-6 的对应 spec。环境记录所列的较新 ubs-engine spec 已是 1.0.1-3，ubctl 与 ubutils 的 master 快照也分别达到 1.10.16-1 和 1.0.2-10。开发部署可直接复用现场包。[obmm](https://gitcode.com/src-openeuler/obmm/blob/8098bb6/obmm.spec) · [ubctl](https://gitcode.com/src-openeuler/ubctl/blob/746d13f96322733560e697b6d5c91c3d15a9cb6c/ubctl.spec) · [ubs-comm](https://gitcode.com/src-openeuler/ubs-comm/blob/6d2320a98126a263f3fac0a71fd5421c0bf38670/ubs-comm.spec) · [ubs-engine](https://gitcode.com/src-openeuler/ubs-engine/blob/e158121cc1d7cbff23d7f57ce4b162c393658061/ubs-engine.spec) · [ubs-mem](https://gitcode.com/src-openeuler/ubs-mem/blob/c67033c4918011dcb6d70fbc867a1e31fd4a9af9/ubs-mem.spec) · [ubutils](https://gitcode.com/src-openeuler/ubutils/blob/accbfdc56cb21aa0bee5c39fd25a6b20f8c6e2c2/ubutils.spec)

### 两段数据路径及其边界

对于只在 CPU 池节点的历史页，GPU 节点上的普通 `KVClient` 向其本地 worker 取页，两个 worker 之间走 host URMA。GPU 节点的进程获得本地主机页和读租约，随后将所选行通过 PCIe 搬到 GPU 热槽。在 attention 读取热槽之前等待完成，之后归还租约。跨机成本按页对象计，设备有效载荷按行计。本地窗口上限约束 SDK 持有的页字节；worker 副本、入口缓冲和正在写入的私有版本需另外测量。

现场记录中，目标双机的普通 2 MiB KV 跨机读取通过，worker 日志显示 `path: UB`。GPU 节点同机 pipeline 的 GPU 往返也曾通过。后者使用 MLCacheDirect **v0.0.8**，该版本号属于可选依赖。稳定 DataSystem 源码默认关闭 `BUILD_PIPLN_H2D`；现场为 `-T on` 打过三处独立补丁。阶段一普通 KV 与本地 GPU 搬运可按原源码使用 `-T off`。复用既有 pipeline 部署时，应保留现场补丁并单独标记制品，CPU 池节点上的 worker 不开启 `enable_pipeline_h2d`。旧 pipeline 的 UDS/SHM 下发局限与 TCP fallback 的限制牵涉另一条路径。平台 SMMU 关闭，47 位 DMA 可达范围覆盖不到现场记录的高位 UB.MEM import 窗口；本次构建不把该地址用于 CUDA 注册或直接访问。[可选依赖固定点](https://github.com/openeuler-mirror/yuanrong-datasystem/blob/abbfde3b6fbdf3f94a7cc3417ec326c4b129bac1/bazel/ds_deps.bzl#L370-L375)

选网卡应以目标双机的跨机实测为准。现场有两块直连设备和一个聚合设备通过跨机验证，其余部分设备只有本机回环记录。现场指南测得的 67.9 GB/s 是两条流在 bonding 上读取 1 MiB DRAM 段的合计值。它与按页获取、校验、PCIe 搬运和 attention 合在一起的单步性能应分别测量。此前在另一组节点得到的 UB.MEM 小段读写结果也单独保留口径。

## DataSystem 源码差异与适配

| 位置 | 稳定版上的处理 | 与上游对齐的契约 |
|---|---|---|
| URMA 握手 | `abbfde3b6` 已使用 jetty，真实硬件路径从系统库按需解析符号，初始化还会装入 `liburma_ubagg`。其后一笔合入 `5a383b7cc` 增加远端 jetty 和 segment context 的 get/put 四个调用。现行硬件构建直接链接 URMA，mock 路径才动态装入。 | 旧分支保留原握手和传输实现。同机编译通过、全套依赖链接成功和跨机数据面可用是三个独立的验证结果。[握手变更](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/5a383b7ccaeb31c0fac7045b007645ed4ac328e8) |
| 连接与放置 | 0.8.2 缺少新 SDK 的 `DataPlacementPolicy`。共享包对旧 SDK 要求显式 reader/owner 的 host、port，并禁止切换备用 worker。原生条件写在持有实际 worker API 时核对目标地址，失败时上报。 | 新版仍用 reader 的本地缓存和 owner 的 `REQUIRED_SAME_NODE` 策略。两版向调用者提供同一份固定 owner、条件发布及超时查证语义。[连接工厂](../../hisparse_onload/bridge.py) |
| 对象键 | 0.8.2 原客户端会拒绝 `hs1.…` 中的点号。移植在对象客户端接受与主线一致的点分字符集，保留历史版 255 字节上限，并检查 NX 写的每个依赖键。 | 两版使用相同的页键与清单，不需要转换已有数据。点号或双点单独成键、路径分隔符、租户分隔符不能用于移植版的对象名。[上游对象键变更](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/1adbd18765e2ad96ce8cc350fa71277ba665d39b) |
| 副本位置 | B089 的目录返回注册的 worker ID，较新版返回通告地址。两者均由目录生成。 | 上层只比较同一集群返回的不透明标识。验收时在各固定 owner 写入不同的小对象，首次取数据前从目录读取各自的标识，再用全新对象验证跨端冷读。[双机验收](../hisparse-阶段一开发与双机测试.md#双机功能测试) |
| 元数据查询 | 历史版 `QueryMetadataFromMaster` 原有布尔参数控制 etcd/L2 查询。另传 `skipAddLocation` 到 master，重定向也携带它。仅查大小或存在性时不应登记新副本，部分路由失败不能被当成缺页。 | 使用与上游相同的 `QueryMetaReqPb.skip_add_location = 7`。严格大小查询另用 `QuerySizeReqPb.require_complete = 6`，保留现行版本字段 5 的路由语义和旧调用的缺省行为。完整集群升级后才验收“查询不产生副本”；旧 master 忽略新字段。此保证不覆盖跨 DataSystem 版本混部。 |
| 对象与持久化 | 固定 owner 上以 NX 提交依赖明确的不可变对象。两版使用相同的对象格式，完整前缀清单最后发布，decode 尾页以请求私有版本写时复制。 | 对象键、角色、版本、有效长度、摘要及收据格式相同。需要重启恢复时选 write-through 及有效 L2 后端。两端同时创建共享 SFS 子目录时，确认对端已创建的同名路径确实是目录后继续启动。同名普通文件仍使初始化失败。内存模式按池内可用验收。 |

## 开发者 API

两版均从 `hisparse_onload.open_store(config, require_prefix_candidate=True)` 建立框架会话。配置需要 `local`、`window_bytes`、`namespace`，跨机放置应另填 `owner`。两个端点使用同一已鉴权租户，`namespace` 包含模型、布局、权重及分片的兼容标识。连接选项可以来自私有配置文件，地址中的端口单列为整数。查询和搬运不向算子传递对象服务凭据。

| 调用 | 输入和产出 | 完成或错误语义 |
|---|---|---|
| `store.put(op_id, data)`，或 `begin_write → commit/abort` | 不可变字节和幂等标识 → `ObjectRef`，含键、长度和摘要 | 使用 `query_commit(op_id)` 对账；相同标识对应不同内容时报冲突。 |
| `prefix_candidate(page_key, roles=...)`，`candidate.publish(..., required_roles=...)` | 必需的 KV、Indexer 等分片 → 获胜清单 | 分片全部确认后才能发布。并发写者核对全部角色的摘要；请求可保留自己的私有历史。中断写者可用候选日志在排空后对账。 |
| `resolve(keys)`，`retain(page_key)`，`locations(refs)` | 有序清单或缺页、带逻辑引用的清单、目录位置 | 框架取首个缺口前的连续完整页，恢复必需的常驻状态。查位置本身不取数据，owner 校验需使用真实 worker ID。 |
| `acquire_read(ref)` 或 `prefetch(ref, executor=...)` | 引用 → 读租约或异步票据 | 校验页长度和摘要，窗口不足时报告资源约束；搬运读的是租约绑定的数据。共享算子在搬运完成后释放，无法确认排空时隔离租约。 |
| `acquire_reads(refs)` | 同一读作用域内的引用序列 → 等长、同序的读租约列表 | 按唯一引用预留窗口并合并在途读取。重复引用分别持有可独立归还的租约。任一引用失败时释放本次调用的全部占额。私有请求和已接管快照仍校验访问范围。 |
| `PageTransfer.gather_batch(items, stream=...)` | 各项为页引用、目的张量、源布局、目的布局、行对 → 完成所选行复制 | 主存池模式批读并校验整页，逐项复制后释放。若预算不足且尚未提交，允许拆成较小批次。关闭批读或使用旧 SDK 时回到逐项读取。 |
| `private_request()`，`seal_handoff`，`claim_handoff`，`ack/abort` | 请求私有尾页 → 带角色、版本和有效行数的交接快照 | 接收者先复制到自己的私有版本，再确认接管。私有尾页不进入跨请求共享前缀。 |

SDK 原生绑定使用 `set_immutable`、`query_object_sizes`、`get_object_locations`、`increase_refs/decrease_refs` 和 `get_read_only_buffers`。接口完整示例及异常后回收见配套版本的开发说明。[稳定版 SDK API](https://github.com/bitianyuan123/yuanrong-datasystem/blob/43297f2c437ba0762d7db58a4492c26f9f5f0337/docs/source_zh_cn/best_practices/hisparse_host_pool.md)

`HISPARSE_BATCH_ACQUIRE=0|1` 控制共享层批读；基准参数 `HISPARSE_BATCH_PLAN=plane|step` 控制 K/V 在哪一层组合。SDK 设置 `profile=true` 可读取 `read_native_calls/read_native_keys`。双机测量和计数口径见[本轮现场任务](field-results-20261213.md)。

## 编译与验收入口

1. 在已安装 B089 的两节点，以稳定移植分支构建对应 worker 和 CPython 3.11 SDK。阶段一 host 构建可使用 `DS_LOCAL_LIBS_DIR=<现场第三方目录> bash build.sh -j 1 -M on -T off -X off -i on`；需要原有 GPU 构建能力的计算节点使用 `-X gpu` 及本机 CUDA 12.8。构建产物写入独立前缀，记录 wheel 的 SHA256。部署使用配套 worker 与 SDK。
2. 在每个节点核对 `uname -r`、`rpm -q umdk-urma-lib umdk-urma-devel`、实际加载的库路径和 ubagg 插件。在计算节点核查 GPU 驱动版本及计算能力。对实际 DSO 运行下面的只读符号核对；符号相同仍须通过头文件、真实设备初始化及跨机传输测试。
3. 使用现有独立 etcd 及两个启用 URMA 的 worker。用新的测试 namespace 在池节点写完整页，在计算节点首次读前检查只存在 owner 位置，随后验证每个角色、跨请求命中、同层稀疏行、私有尾页及释放。保留两个 worker 的 UB 路径日志、目标端口流量计数、PCIe 有效行字节和单步 P99。测试步骤提供了独立的缓存命中与冷读场景。[双机测试手册](../hisparse-阶段一开发与双机测试.md#双机功能测试)

```bash
python3 -m onload_tests.urma_abi --source "$DS_SRC" --library /usr/lib64/liburma.so.0
python3 -m onload_tests.sdk_interop "$DS_STABLE_SRC" "$DS_CURRENT_SRC"
python3 -m onload_tests.local_cluster --datasystem-source "$DS_SRC" \
  --readiness peer-readback --worker "$WORKER" --etcd "$ETCD" --durable --framework-checks \
  --sdk-test test_kv_cache_client.TestKVClientMethods.test_immutable_dotted_key_and_dependency_validation
```

最后一条命令在开发机启动一次性本地集群，自选空闲端口且关闭 URMA，验证实际 worker 与 SDK 的协议、恢复和框架接入。现场跨机验收使用上一项双机步骤。

### 4 核、8 GB 开发机的构建预算

从同一构建目录增量编译，保留已经构建的第三方库。首次配置使用 `-DBUILD_THREAD_NUM=1 -DTRANSFER_ENGINE_BUILD_THREAD_NUM=1`。旧版会给嵌套的 Make 单独传 `-j`，仅设置外层环境变量不能限制第三方构建。使用仓库脚本时显式传 `build.sh -j 1`。在无设备的 x86 开发机关闭 `BUILD_WITH_URMA`、`BUILD_PIPLN_H2D` 和 `BUILD_HETERO_GPU`。B089 对应的版本没有 `BUILD_WITH_URMA_MOCK` 选项。

下面示例适用于有 systemd 和 cgroup v2 的四核构建机。`DS_BUILD` 为已配置的绝对目录，CPU 3 为该机允许使用的核之一。所有编译、链接及子进程共享内存预算，超限终止该次任务，可用同一目录定位失败目标并续编。双 worker、交叉编译和框架回归依次执行。

```bash
systemd-run --wait --pipe --collect --unit=hisparse-local-build \
  -p AllowedCPUs=3 -p CPUQuota=90% -p Nice=19 -p IOSchedulingClass=idle \
  -p MemoryHigh=2800M -p MemoryMax=3500M -p MemorySwapMax=0 \
  -E CMAKE_BUILD_PARALLEL_LEVEL=1 -E MAKEFLAGS=-j1 \
  cmake --build "$DS_BUILD" --target ds_client_py datasystem_worker_bin --parallel 1
```

运行双 worker 时两端各使用 128 MiB 对象共享内存，还需为元数据、线程、etcd 和 Python/PyTorch 预留空间。本机驱动把 stream 服务、扫描、远端发送、L2 删除和 RocksDB 后台线程设置为小池。历史版还会为多种 RPC 服务建线程；若 cgroup 的 `pids.events` 中 `max` 增长，检查任务数预算与线程池配置。可设置 `OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1`，在编译退出后再启动测试。构建时可用 `systemctl show hisparse-local-build -p MemoryCurrent -p MemoryPeak -p EffectiveCPUs` 核对实际占用。本机的配额面向功能回归；性能数据应采自目标双机。

## 已验证的范围

| 验证对象 | 结果与口径 |
|---|---|
| B089 用户态 ABI | 核对 Source0 及全部 198 个 spec 补丁的 Git blob 后交叉构建 AArch64 库。对历史 shim 匹配 38/38，对上游硬件 shim 匹配 38/42，缺 `urma_get_rjetty`、`urma_put_rjetty`、`urma_get_seg_ctx`、`urma_put_seg_ctx`。QEMU 下加载 `liburma` 与 ubagg provider，并验证符号。历史 DataSystem 的 5 个真实 URMA 翻译单元使用配套头文件通过 AArch64 编译。改动涉及的对象客户端、KV pybind、worker 查询、master 元数据管理 4 个翻译单元亦使用 B089 头文件和 Neoverse N2 目标编译通过。现场原记录的 36/36 与本次遍历全部 shim 入口的统计口径分开。[制品核对与复现](urma-b089.md) |
| SDK、框架及数据格式 | 稳定与现行两套源码分别验证公共接口、vLLM 与 SGLang 的 prefill、前缀竞争和 decode。稳定版 65 项、开发版 64 项均通过。另用独立加载的两套 SDK 对同一内存 KV 做双向写读，覆盖前缀、私有交接、ACK 和续写后的字节。此项验证的是对象格式。[双版本回归](dual-sdk-tests.md) · [互读测试](../../onload_tests/sdk_interop.py) |
| 原生双 worker | 历史版非持久冷读、WriteThroughL2 故障重启及两框架真实 SDK 用例通过。较新原生制品也通过本机持久恢复对照。[版本与制品标识](dual-sdk-tests.md) |
| GPU 搬运 | 共享库、vLLM 实际 CUDA 翻译单元和 SGLang 缺行模板均用 CUDA 12.8 Update 1 生成 AArch64 ELF 与 SM89 机器码。QEMU 运行共享库的宿主搬运入口通过。GPU 执行、映射成功率和跨机 token 延迟须在目标双机采样。[GPU 验证记录](cuda-570.md) |

## 后续向上游合入

保持公共 Python API 和对象格式一致。稳定 SDK 的 `_present` 在内存和持久模式下都查询严格目录，普通 `KVClient.exist` 仍按旧版的部分成功语义工作。未决查询中止清理并保留候选日志。这个差异给历史版的内存模式增加了 master 目录查询，应在真机核对延时。SDK/框架改动在两版运行同一组契约用例，增加角色或调整序列化时再验证两个版本互读。稳定分支只维护原生放置适配、严格元数据查询和配套构建；上游分支沿用自己的放置、Append 和当前握手实现。涉及 worker/master 的新字段保持缺省语义并验证重定向，硬件能力按真实符号、布局与端点探测。发布时分别标记两套 worker/SDK，跨版本互读数据的测试不替代混部或整集群原地升级试验。

较新版 SFS 初始化也使用先检查目录再创建的逻辑；向上游提交并发建目录修复时，可复用稳定版的并发初始化与同名普通文件用例。

较新版 `372256457` 的 worker 在 `QuerySize` 中尚未逐键检查分组路由失败。故障时可能将未决查询返回为大小 0。移植版对 HiSparse 的目录查询保留逐键确认；向主线合入时需覆盖分组路由失败、etcd 恢复以及真实缺失三种情况。两版健康集群的 SDK 契约和对象互读回归不覆盖这种故障。
