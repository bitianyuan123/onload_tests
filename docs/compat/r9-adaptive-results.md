# R9 原生计划与动态行策略的开发机对照

[设计](r9-adaptive.md) · [180 条逐进程结果](r9-adaptive-cpu.jsonl) · [独立函数测试](r9-adaptive-primitives.jsonl) · [历史真机观测](r9-a529585-evidence.md)

## 结论与限制

`75872e3` 的原生行池与本轮 `1df60c1` 采用相同 C4 输入、分平面几何、64 KiB 池、同一 Release 主存库。在纯 CPU 回放里，重复的行计划与查找、READ 的地址排序和 WR 组装均有下降。均匀部分命中时，动态准入的管理成本可能超过收益。建议先验原生引擎和新计划，再用独立留出轨迹决定是否启用动态策略。

开发机为 x86-64 虚拟机，CPython 3.13，计时进程固定单核，B089 SDK，软件队列和 CPU 目的区。每进程首步单列，预热 20 步后计 1,000 步。8 页各选 4 行，目标逐步轮换，每步检查 18,688 B 有效数据对应的 value、scale 和未写保护区。测试入口直接调用 PageTransfer，不含上游 MissingRows 构造、真实 RPC、DMA、GPU 和 attention。六个进程轮次按正反序交替，每个进程依次运行五条轨迹。不把 6,000 步拼成一次 p99。无行池组另行执行，仅作量级参考。不同轨迹不共用命中状态。

| 每格为 wall p50 / p99，µs | 无池 off | 上版原生行池 ref | 本版行池、Python READ pre | 本版行池、C++ READ new | 等暂存预算、固定准入 static | 等暂存预算、动态准入 auto |
|---|---:|---:|---:|---:|---:|---:|
| 全热 | 507 / 826 | 174 / 313 | 103 / 172 | 107 / 177 | 118 / 159 | 109 / 177 |
| 每页 3 热 1 冷 | 599 / 996 | 451 / 687 | 374 / 549 | 323 / 484 | 339 / 494 | 341 / 518 |
| 95% 命中、分散缺失 | 532 / 665 | 321 / 476 | 253 / 386 | 230 / 376 | 244 / 419 | 245 / 409 |
| 集中缺失 | 508 / 725 | 185 / 523 | 109 / 444 | 108 / 391 | 110 / 403 | 111 / 392 |
| 连续轮换 | 518 / 657 | 479 / 718 | 418 / 693 | 377 / 554 | 360 / 510 | 347 / 441 |

- 各组逐轨迹的输出摘要、源访问直方图摘要、主存复制库摘要分别一致。off 关闭行池，仍启用本版原生 READ。ref 已有 C++ 行计划，使用其原扩展和 Python READ。pre 与 new 只切换 READ 计划。new 不留暂存区。static 和 auto 均保留 32 个暂存槽，剩余 80 个驻留槽。static 将 sample_every 设为 1，仍支付决策成本。auto 用 16。此处无 GPU 重叠、无热行重读。
- ref → new 的提交线程 CPU p99 依表中顺序为 312→176、686→470、475→374、521→390、707→550 µs。对应 wall p99 改善的配对数为 5/6、6/6、6/6、6/6、5/6。全热不执行 READ，pre 与 new 的差异体现噪声。
- 全热时，计划和含 guard 的排队查找阶段平均每步从 53.4、87.7 降至 31.3、43.4 µs。部分命中时，pre → new 的软件 READ session 区间从 133.6 降至 90.7 µs。该区间含软件执行与模拟 CQ，不等于硬件操作耗时。
- 连续轮换时，static → auto 的每轮冷字节 18,688,000→16,118,400，淘汰 32,000→1,744，动态跳过 835 个批次的新准入。集中缺失为 934,400→887,680 B。随准入行为变化，实际命中率也会改变。两个方案的 HBM miss 输入相同。auto 的 wall p99 较 static 更低的配对数依表中顺序为 2/6、2/6、2/6、6/6、4/6。分散轨迹的中位数下降，配对方向却不稳定，不能据此承诺收益。
- 部分命中时，auto 每批决策约 12.1 µs，同等暂存预算的 p99 反而增加 24 µs。单行分平面区间构造 Python 0.79 µs、原生 1.67 µs。32 行时反过来，13.19→5.14 µs。单个函数的收益需在全链验证，保留小批及关闭策略的对照。

## 复验

每个版本在独立 worktree 构建行扩展，使用同一复制库和同一 SDK。ref 采用 `75872e3` 的脚本、模块及 Python READ，不传新版参数。本版在源码根目录按以下方式复现各组，轮次偶数时将 ref、pre、new、static、auto 的运行顺序反转。选用实际可用的单核，控制编译和测试互不争抢。

```bash
export PYTHONHASHSEED=0 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export HISPARSE_ROW_ENGINE=native HISPARSE_ROW_NATIVE_UNPACK=0
export HISPARSE_READ_PLANNER=native
common=(--mode pull --steps 1000 --warmup 20 --move-targets)
trial() {
  local label=$1; shift
  taskset -c "${CORE:-3}" python3 -B -m onload_tests.r9_row_cost --tag "$label" "${common[@]}" "$@"
}
trial off --cache off
HISPARSE_READ_PLANNER=python trial pre --planes --cache rows
trial new --planes --cache rows
trial static --planes --cache rows --adaptive '{"scratch_slots":32,"sample_every":1}'
trial auto --planes --cache rows --adaptive '{"scratch_slots":32}'
python3 -B -m onload_tests.r9_row_primitives --loops 500 --trials 6
```

`r9_row_cost` 检查每步输出、整批命中、有效冷字节、控制调用、WR 完成与最终释放。动态组不能硬编码每步缺行数，改按实际命中与物化量守恒。正式验收须补 A/A 噪声组、真实硬件和不同请求负载。

## 开发环境验证

- CMake Release 串行编译和 CTest 通过。B089 及较新 DataSystem SDK 配对应 UMDK 头，原生行引擎、原生解包、原生 READ 同时开启，最终代码 `55c9030` 分别通过 1,132 项，另有 846 个子测试通过、20 项跳过。CPU 框架测试使用本地 vLLM、SGLang 和 Ascend 适配源码。vLLM 本地源码缺生成的版本模块，产生一条版本警告。
- READ 计划对照覆盖 1/2/4 路、单段与多段、fanout、路由亲和、越界、重复目标、SGE 与 WR 限额、NumPy 回退。控制面覆盖并发封页、跨请求退出、丢回执、错误隔离、批内共享、淘汰、动态重读预算、缓冲粒度冲突及热点迁移。
- 跳过项依赖真实 CUDA、CUDA Graph 或在线 Mooncake TCP 服务。尚无 B089 物理链路的本轮复测，不能据此判断 A GPU READ、双口叠加收益和完整模型 TPOT。

脚本复验覆盖 10 个 Bash 段及内嵌 Python 语法、用模拟配置生成的 50 份现场私有配置样例、screen / origin 各 5 个封页策略计划。29 份历史计时轮的批间隔与原计数一致。无原生计划的 Python 对照也做了定向回归。六条热行软件回放输出与已留存基准逐字节一致。现场命令中的硬件、服务和权限相关步骤未在本机执行。
