# 两版独立设计的复核与取舍

第二版最值得采用的是它组织全景的方式。读者可以从一行 KV 的逻辑位置跟到设备地址和 attention 下标，再看谁持有中间状态、哪个调用交付给下一个组件。修订后的全景沿用这一读法，将坐标链中的固定 host 槽改为“逻辑页 → 不可变分片版本 → 本波物理绑定”。系统部署、请求流程、用例、时序、UML、窗口状态和 API 的输入输出可以在一个页面核对。[第二版全景原文](../docs_agent_t_2/hisparse-onload-on-datasystem-全景视图.md) · [修订后全景](hisparse-onload-on-datasystem-架构与场景图册.html)

## 第二版已经修正了什么

| 与第一版的区别 | 纳入现行设计的位置 |
|---|---|
| 先判定真实 HBM miss，再在驱逐配对前按源页可达性分流。框架方案已给出在同一层物化、搬入、回填下标的调用顺序。 | vLLM 保留常驻组和热身份表的命中，SGLang 完成热槽扫描后才分流。两侧都保留重复选择的原位置。[第二版框架方案 §3–4](../docs_agent_t_2/hisparse-onload-on-datasystem-泳道A-上游框架改造方案.md) · [驻留计划](hisparse-onload-on-datasystem-推理框架改造.md#framework-resolver) |
| 把请求级保活与逐波物理租约分开，加入有界窗口、分片收据和条件发布。slab 可用于受预算约束的单机对照。 | 框架可以持有远大于本地窗口的逻辑前缀，设备只绑定本波要读的分配。用相同请求比较按页、子页和聚合对象的读取放大与元数据成本。[第二版取舍 §2.2–2.5](../docs_agent_t_2/hisparse-onload-on-datasystem-交叉审视-agent_g.md) · [DataSystem 接口](hisparse-onload-on-datasystem-DataSystem改造.md#ds-api) |
| 对未验证映射增加有界 staging，搬运返回操作状态及设备流依赖，精确读中非法源行整批失败。 | 两端按各自布局寻址，源、目的、有效计数均须通过校验。设备事件用来同步，成功终态决定是否发布。[第二版算子实现 §3–4](../docs_agent_t_2/hisparse-onload-on-datasystem-泳道C-算子开发方案.md) · [算子设计](hisparse-onload-on-datasystem-算子设计.md#op-catalog) |
| 将 GPU 级联、UB.MEM/RH2D、NPU 多 UB 拓扑与当前 GPU 中转路径分期，提出记录 eager 与原生路径的性能差。 | 阶段一验证单机 GPU、双机 host URMA 和约定故障域恢复。A5 与 GPU 直通各按其端点单独验证。[第二版复核 §2.9、§5](../docs_agent_t_2/hisparse-onload-on-datasystem-交叉审视-agent_g.md) · [四阶段范围](hisparse-onload-on-datasystem-设计总览.md#phases) |

## 同一套设计中仍有冲突的地方

| 原文位置与分歧 | 采用的规则与可复核的依据 |
|---|---|
| 第二版全景 §6.2 在本层回填，§7.3 的远端时序仍把当前有效行写成 `-1` 并等下一步。 | 阶段一要求精确输出。两行 logit 相等、value 为 0 和 2 时，完整结果为 1，跳过第二行会得到 0。待取标志只在内部计划使用；attention 看到的 `-1` 只对应原有屏蔽位置。全景、时序和验收采用同一判据。[原文两幅图](../docs_agent_t_2/hisparse-onload-on-datasystem-全景视图.md) · [修订后时序](hisparse-onload-on-datasystem-详细设计.md#sparse-onload) |
| 详细设计仍按固定 slab 收养整段前缀，框架侧按多层最大版本刷新表。 | 全量复制可能用尽本机 DRAM；两层分配代次从 `[9,4]` 到 `[9,5]` 也无法用最大值识别。用逻辑引用保活，按需物化，每一分片核对内容版本和分配代次。[计算节点窗口](hisparse-onload-on-datasystem-DataSystem改造.md#ds-window) |
| 第二版 DataSystem 接口新增 `AcquireRead`，配置与旧租约表仍允许四个步长后释放，并用窄版本号或整数 SHM 标识。 | 心跳可停止新提交，物理区间须等在途访问排空再复用。对象版本必须无损承载原有 64 位值，SHM ID 保持不透明字符串。远读即使返回成功也要检查副本仍可读。[第二版 DataSystem §3–4](../docs_agent_t_2/hisparse-onload-on-datasystem-泳道B-DataSystem改造方案.md) · [版本字段](../yuanrong-datasystem/src/datasystem/protos/master_object.proto#L206) · [SHM 描述](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_query_and_get_impl.cpp#L493) |
| 第二版复核提出在 vLLM 单实例先验 KV，跨实例是否需要恢复 indexer 留待源码核实，并另建议推迟提交查证。 | 单分片足以测试搬运。真实跨请求命中须证明模型的必要状态可恢复。vLLM 的 host source 导入完成与 indexer 块可用是两个条件。首次支持可能超时的写入就要能按 opId 查证；持久后端可后续集成。[vLLM 导入与命中判定](../vllm/vllm/v1/hisparse/coordinator.py#L687) · [提交契约](hisparse-onload-on-datasystem-详细设计.md#contracts) |
| 第二版框架方案仍列非共享 host 池使用单一 leader 写，以及 HiCache host 页通过设备 Blob API 搬运。 | 按每个必需分片的实际生产 rank 选写者。HiCache 的 host 页按 pool、key 和 host 下标对接 host 存取，稀疏设备换入另接 coordinator。[vLLM 写者选择](../vllm/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L237) · [SGLang host 端点](../sglang/python/sglang/srt/mem_cache/hicache_storage.py#L538) |
| 第二版算子仍将 C4 的目的段连续写在同一行，异常表还允许跳过非法目的行。 | 原生 C4 第 0 行的 8 B scale 位于偏移 36,864 B，写到 576 B 会破坏第 1 行 value。以双端段描述寻址，对非法有效目的索引返回失败，部分写入先隔离再排空。[第二版寻址公式 §2](../docs_agent_t_2/hisparse-onload-on-datasystem-算子设计.md) · [原生双端 C4 布局](../sglang/python/sglang/kernels/jit/include/sgl_kernel/deepseek_v4/kvcacheio.cuh#L17) |
| 复核结论要求私有页显式发布，详细设计 §10.3 仍把命中私有键和延长 TTL 当作共享入口。 | 同域续租可延长已有授权读者的访问时间。跨请求共享须由所有者授权，封存完整页并条件发布清单。TTL 为 0 代表手动删除；恢复还要核对期望版本、长度与摘要。[第二版详细设计](../docs_agent_t_2/hisparse-onload-on-datasystem-详细设计.md) · [TTL 定义](../yuanrong-datasystem/include/datasystem/kv_client.h#L469) · [私有尾页交接](hisparse-onload-on-datasystem-详细设计.md#private-handoff) |

## 证据来自哪里

第一版与第二版均作为独立输入保留。第二版复核引用了另一组源码提交，本文按当前工作区的函数名和实参核对。第二版所述的另一套 25 项测试及合并操作未随目录或归档交付。此处可复现的是单进程 CPU 样例。GPU 跨流可见性、双机真实链路以及重启后的耐久等级分别有独立验收条件。[第一版原稿](../docs_agent_t/README.md) · [第二版原稿](../docs_agent_t_2/README.md) · [当前源码基线](hisparse-onload-on-datasystem-现状盘点与决策记录.md#baselines) · [CPU 复现与硬件验收](hisparse-onload-on-datasystem-阶段一并行任务清单.md#cpu-example)
