# 两套阶段一实现的源码对照

**保留当前工程作为上游候选。** 独立实现自报的两个缺口属实。当前工程已经把 vLLM 外部前缀导入接进调度器，把 SGLang 同一步的缺行换入接进 CUDA DSA。下表列出交叉审阅时的版本。后续提交已修复审阅中复现的前缀保活错误，并补充框架级实测入口。代码和回归结果见[本轮发布清单](compat/dual-sdk-tests.md#field-release)，现场执行见[双机测试 agent 任务](compat/field-agent-prompt.md)。

| 核对对象 | 当前工程 | 独立实现 |
|---|---|---|
| DataSystem 现场基线 `abbfde3b6` | `43297f2c4` | `d58094be1` |
| DataSystem 较新基线 | `372256457`，起点 `e04d54956` | `dce1c85de`，起点 `14e5e0e39` |
| vLLM / SGLang | `4a96fd5304` / `39b824e6de` | `9bd04d4171` / `8b7b1becac` |
| onload_tests 文档 | `d52c184` | `8313d9b` |

各项按固定提交的生产入口核对。独立文档从共同祖先 `ba138ce` 到 `8313d9b` 的改动全部在 `docs/`。该分支继承的 CPU mock 和综合测试不能用来证明独立框架分支已经调用了一个功能。独立报告也把这两项明确列为未开始。[独立实现的交付记录](https://github.com/bitianyuan123/onload_tests/blob/8313d9b72074c6c53c5b7b8dfd80be98b82f354d/docs/hisparse-onload-on-datasystem-上游推进方案.md#L120-L130)

## vLLM 能跳过多少 prefill

**独立实现。** `match_prefix` 能连续查清单、遇缺即停并持有引用。正常 connector 的 `get_num_new_matched_tokens` 固定返回 `(0, False)`，`update_state_after_alloc` 只登记请求。因此第二个请求无法让调度器为外部命中跳过 prefill。它确实改了写侧，worker 给原来的地址拷贝附上逻辑页、层、行偏移及当时可得的页哈希，后端通过 pinned 缓冲接收行并累积成页。[独立前缀函数](https://github.com/bitianyuan123/vllm/blob/9bd04d4171ca279ea58578e7943bdad9b3a2004c/vllm/v1/hisparse/onload/prefix.py#L25-L43) · [调度入口](https://github.com/bitianyuan123/vllm/blob/9bd04d4171ca279ea58578e7943bdad9b3a2004c/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L392-L404) · [写入描述](https://github.com/bitianyuan123/vllm/blob/9bd04d4171ca279ea58578e7943bdad9b3a2004c/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L703-L724)

**当前工程。** 调度器从本地已算长度向后查完整页，页内需有布局要求的全部 KV 和 indexer 角色，遇到第一个缺口截断，并保留请求需要实际计算的末尾 token。成功匹配后，调度器将页映射到本次分配的块。worker 核对本地重叠历史，将 indexer 恢复到设备块，将源 KV 的不可变对象绑定到逻辑块。decode 按原生驻留计划的实际 miss 读取这些 KV。decode 写入的私有行可以覆盖共享基页，其他请求仍读原版本。适用范围是独立 HiSparseConnector、开启前缀缓存与即时主机镜像、单 rank、eager、单步 MLA。普通文本之外的输入还有准入限制。[调度与分配](../vllm/vllm/v1/hisparse/external_prefix.py#L136-L193) · [worker 导入](../vllm/vllm/v1/hisparse/external_prefix.py#L387-L426) · [私有镜像和读行](../vllm/vllm/v1/hisparse/external_source.py#L115-L166) · [配置范围](hisparse-阶段一开发与双机测试.md)

## SGLang 能否在同一步补齐实际 miss

**独立实现。** 常规 HiCache 可从动态插件向 DataSystem 读写整页，插件有主机页到对象版本的映射。`split_miss_plan` 能把一份输入计划分成已就绪和待取两组，固定提交中只有单元测试调用它。运行时 HiSparse 要求关闭 radix cache，常规 HiCache 要求开启 radix cache。因而配置该存储插件不会把行搬运接到 HiSparse attention 前。[HiCache 插件](https://github.com/bitianyuan123/sglang/blob/8b7b1becacafe5e8b2b174aad737b111b9010a77/python/sglang/srt/mem_cache/hisparse_onload/datasystem_storage.py#L177-L214) · [计划拆分](https://github.com/bitianyuan123/sglang/blob/8b7b1becacafe5e8b2b174aad737b111b9010a77/python/sglang/srt/mem_cache/hisparse_onload/swap_plan.py#L17) · [启动约束](https://github.com/bitianyuan123/onload_tests/blob/8313d9b72074c6c53c5b7b8dfd80be98b82f354d/docs/hisparse-onload-on-datasystem-上游推进方案.md#L92-L97)

**当前工程。** 在 HiSparse 配置中选用 DataSystem 后，model runner 安装专用协调器。DSA 将本层 top-k 交给它，原生核给出有效缺行数、源行和热槽，协调器按请求和页分组。共享 index 的层组全部填完后才能消费，已排空的失败使相关驻留记录失效，无法确认排空时隔离 worker。常规 HiCache 整页插件仍有独立入口。当前覆盖关闭 CUDA graph 的单步 CUDA DSA，跨请求公共文本前缀还要求兼容标识和 TP=PP=1。阶段一远端冷读物化整个对象分片，**精确到行的是本机 host → GPU，以及这些行在本步 attention 前就绪**。[协调器选择](../sglang/python/sglang/srt/model_executor/model_runner.py#L1209) · [DSA 消费入口](../sglang/python/sglang/srt/layers/attention/dsa_backend.py#L3486) · [缺行、共享层与回滚](../sglang/python/sglang/srt/managers/hisparse_datasystem.py#L650-L727)

## DataSystem、算子与原始目标

| 原始目标 | 独立实现 | 当前工程与取舍 |
|---|---|---|
| 有界本机 DRAM，历史 KV 归池节点管理 | 提供原生参考 Store、版本、租约、预算内分批取页和常规 KVClient 适配器。vLLM 仍按逻辑池尺寸创建 CPU 张量，落地用的 pinned arena 按最大单步增长。 | 逻辑历史块与本机租约窗口分别配置，私有页和公共页均由 SDK 管理。窗口只限制其负责的读写租约。两套实现都需在目标机分别量 worker 共享内存、进程 RSS 和 pinned 峰值。 |
| prefill 公共页可复用，decode 尾页有所有者，断电或重启后的语义可核查 | `DataSystemSource` 可向真实 worker 写、读对象。完整页的发布清单、提交跟踪在进程内参考 Store；独立重启用例不能证明 worker 持久恢复。 | 候选写入、全部依赖确认、公共清单择一、私有尾页交接及可查询收据走 SDK 与原生 worker。普通内存确认与 WriteThroughL2 持久确认分别验收。保留这一条权威发布路径。 |
| 框架负责编排，搬运只处理布局、缓冲、行计划和完成事件 | 独立 C ABI、CPU 参考实现、CUDA gather/write/compact、后端一致性用例，便于其他硬件实现对照。 | 保留框架自身的驻留判定和共享搬运边界。用相同输入向两种实现核对重复行、空计划、padding、错误目的槽和失败后的字节。后续 UB.MEM、RH2D、NPU 后端沿同一行为约定验收。阶段一没有这些链路的实测数据。 |

[独立预算分批](https://github.com/bitianyuan123/vllm/blob/9bd04d4171ca279ea58578e7943bdad9b3a2004c/vllm/v1/hisparse/onload/pooled_store.py#L63-L106) · [独立原生目录](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d58094be18de4cdf148b8290cb1d3a7a12dd51b3/client/hisparse_onload/include/hisparse_onload/store.h#L266) · [后端一致性测试](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d58094be18de4cdf148b8290cb1d3a7a12dd51b3/client/hisparse_onload/pytests/conformance.py#L43) · [当前 SDK 契约](compat/datasystem-b089.md) · [当前算子契约](hisparse-onload-on-datasystem-算子设计.md#op-catalog)

直接移植独立写路径有三处会影响跨进程正确性。

1. vLLM 通过 `fetch=` 给 store 传入真实 `DataSystemSource`。store 的 `source` 参数仍取默认值，写入端却用 `store.source` 创建 ingestor。于是配置了 worker 也可能只走进程内的 `set_remote_copy` 分支。每层又按 cache ID 创建独立 ingestor，多分片发布所用的 `complete` 集合也各自独立。验收必须让独立的读者进程发现同一张完整清单并恢复全部层。[后端构造](https://github.com/bitianyuan123/vllm/blob/9bd04d4171ca279ea58578e7943bdad9b3a2004c/vllm/v1/hisparse/onload/pooled_backend.py#L132-L142) · [store 参数](https://github.com/bitianyuan123/vllm/blob/9bd04d4171ca279ea58578e7943bdad9b3a2004c/vllm/v1/hisparse/onload/pooled_store.py#L48-L56) · [按层建写入器](https://github.com/bitianyuan123/vllm/blob/9bd04d4171ca279ea58578e7943bdad9b3a2004c/vllm/v1/hisparse/onload/pooled_backend.py#L201-L209) · [分片发布](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d58094be18de4cdf148b8290cb1d3a7a12dd51b3/python/yr/datasystem/hisparse_onload/page_ingest.py#L196-L210)
2. 独立两版新增的 HiSparse 客户端代码相同，底层键校验不同。`shard_key` 生成 `<digest>.L0`，小页走单键 `mset`，大页走 `mcreate`。两条路径都会校验该键。用实际生成函数和各提交的对象键规则核对，独立现场版拒绝该点号，独立较新版及我们的两版均接受。此次结论来自源码规则回放。我们的现场版另有原生 worker 点分键读写记录。[键生成](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d58094be18de4cdf148b8290cb1d3a7a12dd51b3/python/yr/datasystem/hisparse_onload/page_directory.py#L30-L33) · [写入分支](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d58094be18de4cdf148b8290cb1d3a7a12dd51b3/python/yr/datasystem/hisparse_onload/datasystem_source.py#L95-L107) · [现场校验](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d58094be18de4cdf148b8290cb1d3a7a12dd51b3/src/datasystem/common/util/validator.h#L66) · [当前现场版修复](https://github.com/bitianyuan123/yuanrong-datasystem/commit/b8b0edbb3ca524a5deab07c9549af00243696e5d)
3. 独立 vLLM 对目录中没有登记的源页可直接把目标行填零，并从后续计划中移除。对于应当存在的历史 KV，这会让错误字节进入 attention。预算分批可以借鉴，缺失、容量不足与未初始化行需各自有显式结果。[独立 gather](https://github.com/bitianyuan123/vllm/blob/9bd04d4171ca279ea58578e7943bdad9b3a2004c/vllm/v1/hisparse/onload/pooled_store.py#L63-L85)

## 审阅基线发现的问题及验收条件

| 优先顺序 | 改动与验收 |
|---|---|
| 先修复单请求保活失败的传播 | `retain` 遇到部分分片引用获取失败会释放已取得的引用，然后抛普通 `RuntimeError`。vLLM 只把 `KeyError/ValueError` 记为请求接收失败，SGLang 查前缀时只在 `KeyError` 时截断。给“已成功清理、可放弃外部前缀”定义两版 SDK 一致的异常。vLLM 对该请求走接收失败及配置的回退策略，SGLang 在该页截断；同批其他请求继续。若清理失败、状态未知或 DMA 无法排空，保留原故障处理。验收要注入部分保活失败，核对两个请求的调度结果、物理块和引用计数。 |
| 串起两框架的真实入口 | vLLM 用两个请求，构造本地重叠页、连续远端页，再放一个缺 indexer 的页。一次跑通调度器命中数、块分配、worker 导入、首个 decode 输出和失败重算。SGLang 经真实 DSA 入口给出冷热混合 top-k、重复行及共享 index 层，核对每个目标槽与 attention 输出，全热下一步无新增对象读取。用合成 KV 和小张量即可。 |
| 再按观测优化传输 | SGLang 目前每个负责选行的层用 `.tolist()` 把计划同步到 CPU，按请求、页分组。共享 bridge 每个分片 acquire、提交并等待，多请求引用同一页时可重复付出这些成本。用独立实现的预算分批思路试验按对象版本合并预取，保留每个请求的目的槽、失败归属和事件后释放。先记录全热/全冷/混合的 p50/p99、远端分片字节、PCIe 有效行、窗口及 pinned 峰值，再决定批量大小、绑核和唤醒策略。 |

此次在单核、CPU torch、稳定版 SDK fixture 下重跑 **5 项定向用例，全部通过**。vLLM 两项覆盖双 worker 对象的前缀导入与 decode、缺 indexer 的失败接收。SGLang 三项覆盖本步仅物化实际 miss、失败清除驻留身份和共享层就绪。另用同一 SDK 对两框架分别注入“一个依赖加引用失败，其他成功”，均复现普通异常逸出和临时引用计数恢复。vLLM 未产生该请求的完成或失败通知，SGLang 前缀恢复退出整批。[vLLM 调度用例](../vllm/tests/v1/kv_connector/unit/test_hisparse_connector.py#L675) · [vLLM 导入用例](../vllm/tests/v1/kv_connector/unit/test_hisparse_external_source.py#L55) · [SGLang 换入用例](../sglang/test/manual/mem_cache/test_hisparse_datasystem_cpu.py#L401) · [SDK 保活](../yuanrong-datasystem/python/yr/datasystem/hisparse.py#L750-L767) · [SGLang 保活](../sglang/python/sglang/srt/managers/hisparse_datasystem.py#L288-L300)

已有归档另覆盖稳定版同机两个原生 DataSystem worker、WriteThroughL2 + SFS 停机恢复、32 token 前缀、4 个选中行（3 个唯一行）以及 8 个分片的字节核对。AArch64/SM89 编译已有记录。本次没有重新编译，双机物理 URMA、4090D 上的框架执行和尾延迟仍待现场验收。该环境使用合成 attention 即可判定阶段一的功能和传输成本。[原生验证记录](compat/dual-sdk-tests.md#历史版的原生-worker持久恢复及测试口径) · [CUDA 验证范围](compat/cuda-570.md) · [现场功能与性能方案](hisparse-阶段一开发与双机测试.md)
