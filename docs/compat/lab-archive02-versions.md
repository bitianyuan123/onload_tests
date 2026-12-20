# Lab 测试入口、版本与补丁归属

## 1　怎样复现本轮

[GitCode 个人分支](https://gitcode.com/m0_55516326/hisparse-lab/tree/codex/hisparse-ds-4090d-archive02) 保存入口、结果、设计和可读报告。[GitHub 实现](https://github.com/bitianyuan123/onload_tests/tree/codex/hisparse-lab-archive02) 保存跨仓适配、规划器、传输、计时和回归。运行时固定旧 Lab 的采样和脚本，新入口使用另一个工作树。这样既保留个人仓库的 HS-091 变更，也能重放 HS-090 的输入。Lab 的 `src/qsa-hisparse` 与 `src/sglang-qsa` 为子模块引用。该入口不要求把优化后的 vLLM 或 DataSystem 整仓复制进 Lab。

| 职责 | 仓库与分支 | 本轮使用的版本 | 复核时的分支头或来源 |
|---|---|---|---|
| 实验与交付入口 | GitCode `m0_55516326/hisparse-lab` · `codex/hisparse-ds-4090d-archive02` | 以 `3dd0138fdefc83d2e644ce765bf7bd4c0e378dd1` 新建 | 基线已含 HS-091 四组比较和端口修复，不能将旧启动失败记为实验成功 |
| 真实轨迹及回放 | `weixin_43325008/hisparse-lab` · `feat/hisparse-ds-4090d` | `45fe4a1ccdae192987f0ef3e867b910e5b80cce5` | 可从个人仓库的同一祖先检出。后面四次提交涉及归档和计时脚本 |
| Lab 的 Worker 代码 | HS-074 的源码清单与 overlay | `35beec236f7289b5615d09d196b71e2244e396a1` | 从 Lab 清单提取，使用 HS-083 单层回放，不启动 vLLM 服务 |
| vLLM 读源和计划 | [vllm](https://github.com/bitianyuan123/vllm/tree/codex/hisparse-r9-compat) · `codex/hisparse-r9-compat` | `31c9d6cc8950172e767c019109c39cbb39944166` | `dc04679cddbfe6b9966956670a22ed2f51adc46f`。适配器只装入 `external_source.py` 与 `plan_export.py` |
| DataSystem B089 | [yuanrong-datasystem](https://github.com/bitianyuan123/yuanrong-datasystem/tree/codex/hisparse-r9-compat-b089) · `codex/hisparse-r9-compat-b089` | 现场任务固定 `0d7f0353c8870fad21423f55273389f60b22f1d4` | `e902c0662bca5673f7ef0d0f592a4282e6860c89` 用于本机双 Worker 验证 |
| DataSystem 主线兼容 | `codex/hisparse-r9-compat-mainline` | 复测固定 `adc5e55691079823cca0fc8b9b4f92bd64ba5ce4` | `6c2919ca7789085041595a4a1efa749c028e7146`。主线做 SDK 回归，未运行本轮双 Worker 硬件测试 |
| 旧现场版和当前在跑的 v2 | `onload_tests` · `codex/hisparse-lab-staged` | 初版 `6bec1b181e768d73accc0e682f2b09930271a01d`，v2 代码 `02c778414a76c130a20679aa03c8f699e4e7405b` | `f6e23d6b1356e6c7b4dab6d27a615e6e35ecf38a`，包含 v2 任务文档 |
| 本轮代码 | `onload_tests` · `codex/hisparse-lab-archive02` | `66a6b874cbc89f159358dae812300a71f9958643` | 从上述 v2 文档提交分出，后续文档提交不改变执行文件。协议仍为 v2 |
| 旁路研究 | `onload_tests` · `codex/hisparse-r9-compat` | 未参与 Lab 的直接传输 | `a529585828d3bffabb5565ed18ec1f63f1c769e8` |
| SGLang | `codex/rh2d-multirail` 和 `codex/hisparse-r8-sglang-5a035f7` | 本轮未调用 | `381a7c1405e0832916fd4ac6c0cdde321259204a` 与 `c50af1a2085ee5ed27703c6443196105215b6588` |
| Lab 原子模块 | `qsa-hisparse` 与 `sglang-qsa` | 不作本轮运行证明 | `983603dc7c93e0042b2c3fd00ee946d7e7e822d9` 与 `baa9befa381511cd4d56f83980951e5a45fffc6d` |

归档 02 的 payload 和计时字段可以核对。没有可核实的现场 DataSystem、完整 onload_tests 工作树和逐轮开关清单。原始脚本属于早期接口形态，表中的 v2 与新代码提交不能倒填成归档 02 实测版本。

## 2　各补丁应放在哪里

- **Lab** 负责调度、数据和结果。`scripts/direct02.py` 校验实现提交、跟踪文件差异和参考版本，转交 campaign、owner、probe、copy、audit、profile、samples 和 review。保存摘要及证据来源，不内嵌机房脚本或替换原实验入口。
- **onload_tests** 负责 Worker 适配、C4 行区间、CUDA scatter、注册内存、租约和观测。现场归档给的是同名旧文件，直接覆盖会丢失 Worker、双槽和异步尾页逻辑。采用逐项移植，先用旧 C++ 动态库做差分，再把差异压在原生实现和显式开关内。
- **DataSystem** 持有真实对象和只读租约。常规 page/exact 可走 SDK。direct 通过实验 owner 导出段并在进程间授权，热读绕过常规 Get。不能将这项实验归为 DataSystem 已原生提供任意区间 URMA READ 服务。未改服务端，也未改变推理框架仓库或子模块。
- **后续上游化** 优先只把稳定的外部源回调、缺行计划与完成语义放入框架。可撤销的范围读授权、额度、超时隔离、审核与跨进程失效属于存储和传输实现。双机稳定前保留显式启用和原生 pinned 回退。无法确认 DMA 是否完成时禁止立即回退到同一目的槽。

## 3　对照与判定

原 Lab 的 HS-090 对照 SDK 获取与 staging 的宽度，HS-091 增加同负载四组比较。这里保留 `local/remote-page-2/28` 与 `local/remote-exact-2/28` 等宽度对照，新增独立的本地持租、同机 owner 和远端 owner。只有相同计时范围、真实位置、相同轨迹、相同预热与核验条件才可比较。`native` 与 `pinned` 分列，前者是框架原始搬运，后者是受控 pinned 路径。在现场任务中核对不同路径是否真的使用相同物理布局。
