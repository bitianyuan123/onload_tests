# HiSparse 直接从池侧 DRAM 读入 GPU 热槽

RH2D 可以省掉计算节点对冷分片的本机 DRAM 物化，以及从这份本机分片再取行的搬运。主要受益的是 **decode 已选中、当前层缺失且仍可从池节点读到的行**。复用同一 CUDA gather 入口的 indexer 导入也按配置选择路径。框架继续决定行号、目标热槽和 attention 的消费时刻。DataSystem 继续负责页身份、所有权、内容完整性、持久化和回收。一次消费可直接获得 GPU 热槽中的数据，业务上仍是一次读取。

## 现场证据能支持哪些决定

以下数值取自现场 `onload/deliverables` 归档。A 为有 GPU 的计算节点，B 为 DRAM 池节点。

| 现场观测 | 对集成的意义 | 归档依据 |
|---|---|---|
| B 的已注册 DRAM 数据由 UDMA 直接写进 A 的指定 GPU 分配，CUDA 读回与另一条独立读回均为 0/512 错误。反方向也通过。 | 物理链路可行。要接入框架，仍须证明 provider 能接收框架实际持有的目的分配，并能证明对应 CUDA 消费流可见。 | `01_docs/p2r7_urma_puncture_design.md` 第 433、441 行，`01_docs/p2r5c_result.md` 第 5–9 行 |
| Gen4 ×8、队列深度 8 的连续写入在 4 KiB 时为 0.41 GB/s，64 KiB 时为 10.17 GB/s，256 KiB 至 16 MiB 约为 11.0–11.6 GB/s。4 KiB 的平均每个工作请求耗时约 10 µs。 | 用 WRITE 数字评估 B→A 的 onload。约 14.48 GB/s 是 GPU→B 的 READ。稀疏度、请求分布和传输提交次数都会改变结果。 | `01_docs/p2r5c_result.md` 第 18–45 行 |
| 多段测试使用约 1 MiB 消息，接收端固定为一个段。67.9 GB/s 来自双流 DRAM↔DRAM 聚合，GPU 直通的聚合设备导入未成功。 | 任意离散 GPU 热槽是否能并为一次硬件操作，要按所用 provider 实测。双流 DRAM 结果只用于网络基线。 | `01_docs/p2r5c_result.md` 第 47–58 行，`01_docs/p2r11_result.md` 第 11–32 行 |

现场探针持有专用测试分配。当前归档没有给出可供两版 DataSystem 和普通框架分配直接调用的、按分配授权的生产 provider。仓库把已有数据归结为链路验证。SDK 与框架集成另设验收，避免把探针的固定缓冲、发送端完成或其带宽当作框架已经可以消费的数据。

普通已注册 DRAM 与 UB.MEM/OBMM 池映射的覆盖范围不同。现场 `01_docs/p2r6_result.md` 记录后者在用户态源注册时失败。B089 的 `PreRegisterDeviceMemory` 在该 GPU 配置下返回不支持，已有 `MGetH2D` 管线也没有提供这种按对象、按 GPU 热槽写入并建立可见性的能力。设备服务负责对该分配确认目标写入先后关系。CUDA 对并行中的核与第三方写入有独立的可见性要求。[NVIDIA GPUDirect RDMA 的内存顺序](https://docs.nvidia.com/cuda/gpudirect-rdma/index.html#synchronization-and-memory-ordering)

共享读层只在源、目的两端字节都连续时合并相邻区间。重复源发往两个热槽仍需交付两份数据，padding 或任一端不连续都会分段。`read_rh2d_spans` 统计交给 provider 的字节区间个数，硬件 WR 数量取决于后端及传输限制。若源已在本机、每个 miss 只有很短的行、或源端每次都重新校验整页，应实测 `staged` 的窗口复用与 `required` 的注册、提交和完成等待开销。

面向 Gen4 ×16 或 Gen5 ×16，先用同方向 WRITE 验证两个物理端口的增益。DataSystem 的分片、B089 bonding 的选路粒度、框架小页的并发限制与实测方法见[多连接 RH2D 设计与现场对照](hisparse-rh2d-multiport.md)。

## 组件与一次缺行读取

| 组件 | 输入 | 责任和交付 |
|---|---|---|
| vLLM / SGLang | 原生驻留计划、对象引用、目的张量及消费流 | 对公共前缀检验完整性，保留请求的私有尾页。只提交当前层需要填入的槽。失败交由现有回退或隔离逻辑处理。 |
| 共享搬运层 `PageTransfer.gather` | `ObjectRef`、源/目的 `RowLayout`、行对、目的张量 | 按配置选择路径，检查布局、边界与目的冲突，维持源租约和目的分配的生命周期，向调用者交付可消费的行。 |
| DataSystem SDK | 当前会话、不可变引用、目标后端能力 | 校验对象所属空间、版本和读取范围。申请已验证的设备读租约，将可用性和缺页、损坏、权限错误分别处理。快照读者只可访问其已领取的分片。 |
| 设备传输 provider | 已验证的源租约、受限的目标分配、行计划 | 在受支持的软件栈下保护源和设备分配，按设备实际能力拆分连续区间，完成后保证对指定 CUDA 消费流可见。排空失败时不得复用缓冲。 |

```mermaid
sequenceDiagram
    participant F as 框架 / attention
    participant T as PageTransfer
    participant D as DataSystem SDK
    participant P as 设备传输 provider
    F->>T: 缺行、热槽、对象引用、消费流
    T->>D: store.acquire_device_read(ref)
    D->>P: acquire_verified_device_read(key, size, digest)
    alt 可以取得设备读租约
        D-->>T: 持有确定内容版本的源租约
        opt 后端需要检查具体 CUDA 分配
            T->>P: lease.prepare_destination(destination, stream)
            P-->>T: 注册可用，没有传输入队
        end
        T->>P: lease.submit_gather(destination, spans, stream)
        P-->>T: 完成对象
        T->>P: completion.wait_visible()
        P-->>T: 该分配对消费流可见且访问已排空
        T->>D: 释放读租约
        T-->>F: 热槽可消费
    else 提交前确认能力不可用且允许回退
        T->>D: acquire_read
        D-->>T: 本机物化分片的读租约
        T->>T: 现有 gather 和完成等待
        T-->>F: 热槽可消费
    end
```

**接口的完成条件。** SDK 的 `store.acquire_device_read(ref)` 校验引用后调用 provider 的 `acquire_verified_device_read`，后者须将源字节与 `ObjectRef` 的长度、摘要绑定。一个长度相同的对象或一次位置查询，均不足以证明内容相同。源租约须覆盖传输可能读取该对象的整个期间。bridge 编译出的每个区间都须在受信 provider 绑定的源、目的分配内独立核验，验证请求授权域、对象版本、设备和读写范围。跨进程鉴权由受信端点负责。目的分配、写入前的流依赖及写后可见性由设备后端确认。发送端 CQE 成功后，如果消费流仍可能看到旧数据，`wait_visible()` 必须继续等待或报告无法确认。成功返回的是已写完且可见的有效字节数，调用者按有效行和每行各段长度核对。如果已确认排空但实际字节数不足，报短写，本步不能消费这些槽。如果无法确认排空，则保留在途资源并隔离。CPU fixture 用于演练这些所有权和完成状态。

| provider 接口 | 稳定的输入和输出 |
|---|---|
| `acquire_verified_device_read(key, size, digest)` | 接收不可变对象键、正的字节数、SHA-256 小写十六进制摘要。返回源租约。必须在 owner 的授权域内固定实际接受校验的缓冲。 |
| `prepare_destination(destination, *, stream)`（可选） | 连续的一维 CUDA `torch.uint8` 视图与同设备消费流。仅检查或注册该分配，返回值忽略。字节偏移 0 对应该视图起点。 |
| `submit_gather(destination, spans, *, stream)` | `spans` 是只读、连续的 NumPy `int64[N,3]`，每行为源偏移、目的偏移、字节数。返回代表这批区间的完成对象。 |
| `completion.wait_visible()`、`lease.release()` | 前者返回确认排空且流可见的字节数；后者解注册并释放对此次源和目的分配的持有。 |

**路由和失败。** 在原有 DataSystem 配置内设置 `rh2d_mode`。默认 `staged` 使用阶段一的本机搬运。`auto` 在提交前确认能力不可用时选择原路径。`required` 用于实测，所需能力不可用即报告失败。已确认源分片缺失、摘要错误、跨作用域引用和无效目的都要显式报告。进入设备提交后，任何异常均须先判明写入结果、排空状态和热槽有效性，禁止 staged 重放。已安全释放的前缀保活失败仍按原策略逐请求截断或重算。[前缀回退和设备隔离](compat/dual-sdk-tests.md#field-release)

**安装 provider。** `rh2d_provider` 填本机安装包在 Python entry point 组 `hisparse_onload.device_reads` 注册的唯一名称。加载器以关键字 `reader`、`owner` 传入该会话已认证的两个客户端，工厂返回提供 `acquire_verified_device_read` 的实例。收、发两端的分配注册、可信内容版本和异步完成须由受支持的安装包提供。B089 0.8.2 当前仓库未交付这种通用 GPU 后端。[provider 加载器](../hisparse_onload/providers.py)

部分分配可能无法注册，例如张量来自另一种 allocator。后端可用 `lease.prepare_destination(destination, *, stream)` 预检该张量视图，只保留按需的注册，此时不得提交 DMA。返回 `NotImplementedError` 表示这份分配不受支持。共享层先释放租约和注册，再根据模式选择回退或报错。权限错误直接上报；注销失败则保留分配和租约。真正入队的唯一入口为 `submit_gather`。在 arm64 上，当前共享层每组 span 等一次完成，没有新增轮询线程；仅开启 profile 才加锁累计时长和计数。现场应单独记录设备后端的唤醒、跨 NUMA 访问和完成等待开销，特别是小行场景。

**接口影响。** prefill 写回、decode 新行写回、indexer 的前缀匹配、提交收据及 SFS 恢复都沿用原有数据库协议。本轮优化聚焦读取。只有已恢复为可注册、已验证 DRAM 源的 L2 对象才适合直送。某页上仅有少量短行时，逐行工作请求的开销可能盖过省掉的字节。相邻有效行且布局相容时可以合并。框架的稀疏选择、目的槽位和 padding 都必须保持原样。[基础对象及持久语义](compat/datasystem-b089.md) · [布局和搬运算子](hisparse-onload-on-datasystem-算子设计.md)

## 分支与开发职责

| 仓库 | 分支 | 功能 |
|---|---|---|
| onload_tests | `codex/rh2d-onload` | 共享搬运入口、路由、完成与故障处理，CPU 验证和本设计。 |
| yuanrong-datasystem 现场版 | `codex/rh2d-b089`，`182d96d74` | 基于 `4526e749d` 扩展可选设备读租约，保留稳定版的数据格式和原传输栈。[B089 SDK 及 owner 使用示例](https://github.com/bitianyuan123/yuanrong-datasystem/blob/182d96d7449653f167d1ae42ad50c93f6728d85f/docs/source_zh_cn/best_practices/hisparse_host_pool.md) |
| yuanrong-datasystem 较新版 | `codex/rh2d-mainline`，`49ea8597d` | 基于 `2b739c65b` 提供同一设备读契约，便于上游验证。[较新版 SDK 及 owner 使用示例](https://github.com/bitianyuan123/yuanrong-datasystem/blob/49ea8597d04a1ced014aac27eb2e8afd2b5ef8c0/docs/source_zh_cn/best_practices/hisparse_host_pool.md) |
| vLLM | 原分支 `feat/hisparse-datasystem-phase1-20261211`，`8354ee9f7e` | indexer 导入、稀疏 residency 已共用 `PageTransfer.gather`，现场多页用例会输出读路径计数。 |
| SGLang | `codex/rh2d-field-check`，`39e0226874` | 基于 `d233a576b2`，生产代码复用同一读接口。现场测试按实际路径核对全热和单行换入，保留 DSA attention 结果比对。[GPU 现场用例](https://github.com/bitianyuan123/sglang/blob/39e0226874aef97a9bfa939959d1481abe3c040e/test/registered/unit/managers/test_hisparse_unit.py#L836) |

## 本次开发机验证记录

2026-12-11，x86 云虚拟机，限制为单核计算、单线程数学库。复用 B089 的既有原生制品 `43297f2c4`，本次未重新编译 worker 或 CUDA。A、B 在下表原生用例中是不同 worker 进程。

| 执行层 | 本机结果 | 解释 |
|---|---|---|
| SDK 与共享回归 | 稳定版 SDK 25/25、较新版 24/24。共享算子、验收、配置与框架的 44 项测试在每版均全部通过。 | 覆盖前缀写回和复用、私有页、短写及排空失败、预检后回退、字节布局和准入。CUDA FakeTensor 覆盖子视图边界。 |
| 框架调用链 | vLLM 的 indexer 导入与首次稀疏读取在两个模式均为 5 次、80 B。SGLang 混合命中为 1 次、3 B，随后全热为零次新增读取。 | 使用真实框架适配器及 CPU provider 替身，逐槽核对结果。真机 DSA 核、CUDA 流可见性与 URMA 时延待现场确认。 |
| B089 原生双 worker、无设备后端 | B 写入 512 B 对象，A 的设备源获取在物化前报告不支持；CPU 目标使用 auto 后 A 物化 512 B，将两个不同的源行写入三个槽，共 96 B，哨兵正确，窗口回到零。 | 验证不可用分支、原有回退和计量。 |
| B089 原生 owner 读租约 | 独立 B 进程在自身 worker 保活 1 MiB 不可变对象，核对完整摘要、只读连续视图和释放后的视图失效。A 在 B 读取前、持有中及释放后只查目录，三次均只有 B，A 的物化和窗口峰值均为零。 | 可用 B 上的原生只读缓冲作为后端的源，具体分配能否注册给 URMA 设备仍需现场验证。 |

## 开发和现场验收

在两端的新检出中选用上表的 RH2D 分支，分别安装共享包和同版 Python SDK。B089 可复用现有原生 worker 与绑定。把固定的 vLLM、SGLang 检出放在共享工程的 `vllm/`、`sglang/` 下。开发机从共享工程根目录执行以下命令；框架用例需要检查结果中有两个实跑的测试。CPU provider 用确定性数据和延迟可见性验证协议。

```bash
OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 python -m unittest -v \
  onload_tests.test_rh2d onload_tests.test_rh2d_config onload_tests.test_rh2d_frameworks \
  onload_tests.test_operators onload_tests.test_acceptance
```

现场使用同一形状，在独立的新 run 上分别跑 staged 与 required。A、B 的配置、worker ID 取得方式和私有命名空间要求见[双机测试任务](compat/field-agent-prompt.md)。B 用内存模式和 CPU 写入确定性对象；A 的 `A_CONFIG` 设置 `"rh2d_mode": "required"` 和 `"rh2d_provider": "<实际安装的 entry point 名称>"`。两端使用同一 `RUN_ID`。现场当前仅具备原有探针时，可以执行 staged 对照及 required 不可用的用例。

```bash
# B，先写入并退出
python -m onload_tests.two_host --backend datasystem --device cpu --phase prepare \
  --config "$B_CONFIG" --run-id "$RUN_ID" --owner-id "$B_WORKER_ID"
# A，首读前检查 B 是 owner 且 A 尚无副本
python -m onload_tests.two_host --backend datasystem --device cuda --phase check \
  --config "$A_CONFIG" --run-id "$RUN_ID" --owner-id "$B_WORKER_ID" \
  --consumer-id "$A_WORKER_ID" --require-rh2d
```

上述 check 要求看到直读路径的有效字节，并核对 SDK 读端的物化计数。bench 也可使用 `--require-rh2d`。选用新的 run 与 `--pattern first-read`，同时保存两端传输事件和端口计数。SDK 计数只能排查由本 SDK 创建的本机载荷副本。判断 provider 内部是否有暂存，还需结合其实际设备传输记录和本机内存流量。

```bash
# A，每种模式用独立的配置与 run；staged 对照省略 --require-rh2d
python -m onload_tests.two_host --backend datasystem --device cuda --phase bench \
  --config "$A_CONFIG" --run-id "$RUN_ID-bench" --owner-id "$B_WORKER_ID" \
  --consumer-id "$A_WORKER_ID" --source pool --require-rh2d --pattern first-read \
  --rows 64 --width 144 --topk 8 --pages-per-step 4 --bench-workload attention \
  --warmup 4 --iterations 32 --concurrency 2
```

| 场景 | 本机开发者验证 | 现场通过条件 |
|---|---|---|
| 默认模式和旧客户端 | staged 维持原读法。能力缺失时验证 auto 和 required 分支 | 无 provider 的现场安装可运行原有阶段一。required 明确报告不可用。 |
| 直接读与边界 | 用可控 provider 检查行顺序、重复源、不连续热槽、哨兵、范围和作用域。让本机物化入口在直通用例中被调用即失败。 | 在 required 模式使用真实设备、真实 owner 和新 run。逐槽比对源字节及未选区域；证明直接路径已执行且计算节点没有物化该载荷。 |
| 完成和错误 | 注入提交拒绝、提交后等待失败和未排空结果，核对租约、目的分配、重试与隔离。 | 用不同生产流和消费流制造依赖；只有实测正确的 stream 可见性才能放行 attention。端口有流量或仅发送端完成均不足以判定通过。 |
| 框架与数据管理 | 复用前缀导入、私有 decode 行和 SGLang 本层换入回归。 | vLLM 在缺 indexer 处截断；SGLang 全热下一步零新增对象读取、混合命中只填本步 miss，attention 与独立参考一致。分别报告框架、provider 和传输方向。[既有双机用例](compat/field-agent-prompt.md) |
| 性能与上限 | 仅验证计数口径和错误分类，CPU fixture 不产生设备性能数据。 | 在相同请求和页布局下，分别运行 staged 与 required，检查选择的路径、哈希/内容验证成本、CPU 与 pinned 峰值、端口和 PCIe 字节、有效载荷、p50/p95/p99。 |

现场先用一个新 run 由 B 写回完整确定性分片，A 冷读前核对目录中的 owner 与 consumer。分别设置单页连续行、多页离散行、重复源到不同热槽、全热零读取和多请求竞争。保持页尺寸、有效字节、并发、队列深度、PCIe 链路状态、已预热范围及 GPU 工作态一致，再对比冷页和混合负载。受支持的正式 provider 缺席时，留存 required 的不可用结果，并继续阶段一对照。若现场怀疑有隐式中转，核对 provider 的数据来源、分配范围、A 的物化计数和 worker/设备传输记录。对某一模型负载是否更快，应以该负载有效行可消费时的延迟和吞吐为准。
