# HiSparse onload on DataSystem · 阅读指南

长上下文、高并发的时候，HBM 和本机的 DRAM 会同时吃紧。这份设计把稀疏注意力要用的全量 KV 放到 DataSystem 管理的 host 池里，推理节点只保留有预算的工作集：框架决定每一层取哪些行，DataSystem 负责把这些行从本机或远端供给到 GPU。阶段一的数据路径是远端 host DRAM → host URMA → 本机的有界窗口 → PCIe → GPU。

当前的状态：设计文档经过了一轮独立审视和一次人工复核。首个开发切片已经完成：协议参考实现、主机侧算子、完成队列、Python 绑定，以及两个框架适配器的读路径。参考库和两个适配器也能把写好的页交给真实的 DataSystem worker、被淘汰后再从 worker 读回，这部分按测试环境部署的版本编写，只在本机上对着替身运行过。CUDA 算子和真实环境测试脚本已写好但尚未在设备上执行。当前的环境是 Linux，没有 GPU，也没有 UB 的硬件和软件栈，设备上的验证按[阶段一测试方案](hisparse-onload-on-datasystem-阶段一测试方案.md)另行安排。

## 先读哪一份

| 读者 | 建议的顺序 |
|---|---|
| 第一次接触这份设计 | [全景视图](hisparse-onload-on-datasystem-全景视图.md)：先看一页总览，再看架构图和接口与算子总表。然后读[设计总览](hisparse-onload-on-datasystem-设计总览.md)，了解需求、六个用例和四个阶段 |
| 评审设计 | 全景视图 → [现状盘点与决策记录](hisparse-onload-on-datasystem-现状盘点与决策记录.md)（源码基线与架构决策）→ [设计交叉审视记录](hisparse-onload-on-datasystem-设计交叉审视记录.md)（几份设计的取舍）→ [详细设计](hisparse-onload-on-datasystem-详细设计.md) |
| 准备开发 | [阶段一并行任务清单](hisparse-onload-on-datasystem-阶段一并行任务清单.md)（三方如何配合、各模块的交付项、集成验收）→ [推理全流程与接口明细](hisparse-onload-on-datasystem-推理全流程与接口明细.md)（每一步的调用与字段级的输入输出）→ 本模块的文档 → 详细设计中的公共契约 |
| 准备测试 | [阶段一测试方案](hisparse-onload-on-datasystem-阶段一测试方案.md)：三个环境各能证明什么、命令、通过标准、指标与未覆盖项 |
| 推进上游 | [上游推进方案](hisparse-onload-on-datasystem-上游推进方案.md)：DataSystem、vLLM、SGLang 各自必须补齐的能力，现有 vLLM-Ascend 接入的差异，共用的约定与验收顺序 |
| 确定版本 | [版本基线与兼容性](hisparse-onload-on-datasystem-版本基线与兼容性.md)：测试环境稳定运行的软件栈，DataSystem 新旧两个版本的接口差异，迁移做法与向上游演进的规则。接到真实的 worker 之前，再读[稳定版本接口说明](hisparse-onload-on-datasystem-稳定版本接口说明.md)：部署版本上 onload 会用到的接口及其签名 |

## 跟着两个请求读懂阶段一

1. **数据放在哪里。** 在全景架构图里找到推理进程、本机的有界窗口和远端的 owner，分清 KV 的字节、对象的收据和设备的完成事件各自经过哪里。
2. **第一个请求怎样给第二个请求留下可以复用的前缀。** 从 prefill 的分片写回读到共享清单的发布，再看新的请求遇到缺页时，最长的连续前缀停在哪一页。见《详细设计》的"Prefill 写回与跨请求前缀复用"。
3. **第二个请求怎样完成一层 decode。** 先看 HBM 命中的行，再看不在本机的页怎样取回、绑定、搬进热区，以及什么时候才放行 attention。见《详细设计》的"阶段一精确 onload"和共同测试向量。

请求末尾新产生的 KV、prefill 与 decode 分离部署、节点重启，这三种情况分别见《详细设计》的"私有尾页写回与 PD 交接"和"持久化与故障语义"。每一步由谁发起、调用哪个接口或算子、输入输出的字段是什么，以及字段如何在接口之间传递、组件内部如何组装，见[推理全流程与接口明细](hisparse-onload-on-datasystem-推理全流程与接口明细.md)。

## 按模块开发

三个团队共用《详细设计》里的对象、接口签名、错误与完成的语义，以及同一份测试向量。每个接口与算子在流程中的位置、字段级的输入输出，见[推理全流程与接口明细](hisparse-onload-on-datasystem-推理全流程与接口明细.md)。

| 负责的模块 | 实现设计与源码入口 | 交付与验收 |
|---|---|---|
| 上游推理框架 | [推理框架改造](hisparse-onload-on-datasystem-推理框架改造.md)：vLLM 与 SGLang 的修改点、驻留解析的三个入口、框架的独立验收 | 任务清单的"上游推理框架"一节 |
| DataSystem | [DataSystem 改造](hisparse-onload-on-datasystem-DataSystem改造.md)：组件与数据路径、按交付项找到源码、各接口的输入处理输出、封存与恢复 | 任务清单的"DataSystem"一节 |
| 搬运算子 | [算子设计](hisparse-onload-on-datasystem-算子设计.md)：两端的字节布局、七项操作、源码修改点 | 任务清单的"搬运算子"一节 |

三个模块汇合时，按单机 GPU、双机 host URMA 加 PCIe、故障与耐久这三项验收依次核对，见任务清单的"三方集成验收"。

## 评审与研究资料

- **取舍的来龙去脉。** [现状盘点与决策记录](hisparse-onload-on-datasystem-现状盘点与决策记录.md)说明 DataSystem 和两个框架现在能做什么、架构上为什么这样选择；[设计交叉审视记录](hisparse-onload-on-datasystem-设计交叉审视记录.md)说明几份设计之间采纳了什么、修正了什么。
- **框架与算子的原理。** [六层模型](llm-kvcache-architecture.html#s14)解释框架、缓存、传输和存储之间的边界；[vLLM 代码分析](vllm-hisparse-深度代码分析报告.md)和[SGLang 代码分析](sglang-hisparse-深度代码分析报告.md)说明两边原生的索引与驻留流程；[算子差异分析](hisparse-算子差异分析.md)和[算子归一与解耦设计](hisparse-算子归一与解耦设计.md)说明两边可以共用的部分。
- **后续的拓扑。** 四个阶段的边界见《设计总览》；GPU 直接访问 UB 内存池的前提见[穿刺设计](gpu_ub_puncture_design.md)；相关实现可以参考 [BoostKit](../kvaf_boostkit/README.md)和 [SAC 论文](../paper_research/papers/arxiv/2026/sac-cxl-sparse-attention-kv/paper.pdf)。
- **离线图册。** [架构与场景图册](hisparse-onload-on-datasystem-架构与场景图册.html)可以在浏览器中直接打开，每一幅图都链接到维护其定义的章节。

## 其他材料

| 材料 | 说明 |
|---|---|
| `phase1_cpu_mock/` | 纯 Python 的协议样例，包含 25 个用例和一条演示的闭环。它仍然按早期的约定实现，与当前设计的差距列在任务清单里 |
| `docs_agent_g/`、`docs_agent_g_2/` | 另外两轮独立设计的归档，都是自包含的。其中的基础文档是另一个修订版本，阅读以 `docs/` 为准 |
