# hisparse-lab 主存中转专项审阅和验证

新增实现见[读放大、单边 READ 和聚合 WRITE](lab-metadata-registered-reads.md)及[现场任务](lab-direct-field.md)。下文保留改造前对照。

[现场任务](lab-staged-field.md) · [Lab 环境复用](lab-environment.md) · [SDK 与 URMA](lab-rpc.md) · [GPU 搬运](lab-h2d.md) · [系统采样](lab-profile.md) · [29 组回放结果](lab-staged-cpu.csv) · [慢调用配对样本](lab-staged-events.json)

**最新结果**　[本机 Get 与有界读租约](lab-lease.md) 记录了后续实现和 48 组新对照。[93 个慢批](lab-get-wait.md)与[独立回放的用户栈](lab-wait-tool.md)定位到共享连接的回包等待。原实验和 837 项回归保留为历史基线。分支差异见 [RH2D 读缓存](lab-rh2d-cache.md)。

## 结论与适用范围

**历史实验没有验收 URMA。** Lab 的两端启动模板明确传入 `--enable_urma=false`。远端 owner、远程 Get、加载了 liburma 都不能单独证明 URMA 数据传输。历史 D 组约 3 ms 的数据来自一步内 14 批的累计差额。开发机本轮在仅本机命中的组中也观察到单次 SDK 调用超过 3 ms，部分慢样本中客户端大部分时间在等唤醒。两组证据的机器和计时边界不同。

**先减少反复借读和提交，再选取数粒度。** 每批 2 页适合 4 页小窗口和原始操作次序。固定第二步有 28 页，在可用窗口内一次取得 28 页能将 14 次 SDK 调用减到 1 次。即便单次变慢，整步仍可能更快。有明显时间局部性时，有界复用能直接跳过部分 Worker 访问。字节减少与端到端时延改善应分开判断。

**原生 vLLM 线性算子可以直接做对照。** C4 有两段物理布局，Lab 的历史 DRAM 基线也走 Python staging。要检验 GPU 搬运是否出现退化，须分别比较相同线性行格式、相同 C4 格式以及含 DataSystem 的整个步骤。现有结果无法定量证明原生 vLLM 与新核函数之间的差距。

### 版本归属

| 组件 | 本次使用方式 |
|---|---|
| [hisparse-lab 45fe4a1](https://gitcode.com/weixin_43325008/hisparse-lab/tree/45fe4a1ccdae192987f0ef3e867b910e5b80cce5) | 只读。直接加载 HS-083 的 Sequence、HS-084 的私有合批、HS-086 的租约缓存、C4 布局和参考 attention。原始上游基线、优化提交和逐轮证据见[源码与历史对照](r9-lab-review.md) |
| `onload_tests/codex/hisparse-lab-staged` | 从 `51c8583` 分出。初版代码 `ac69cab`，租约版 `320e65f`，整批命中观测 `df3da25`。外置适配器复用源码与样本，不复制原仓历史现场资料。优化、驱动和补丁只发布到这个分支 |
| [vLLM 31c9d6c](https://github.com/bitianyuan123/vllm/tree/31c9d6cc8950172e767c019109c39cbb39944166) | 在内存加载 `external_source.py`。调整 `plan_export` 导入与 `gather_scoped` 的测试注入点，保留 SourceLayer 有效位、所有权和释放。实际调用使用 Lab 的 C4 子类。无调度器、完整服务或模型推理 |
| 原 Lab DS `153e3f2` | `--lab-client` 可用旧 KVClient 的对象 API 和本分支的页适配器跑整页组。按历史接口核对，开发机以 B089 客户端验证适配层。未加载现场旧 wheel，不能冒称原样复测 |
| [DS B089](https://github.com/bitianyuan123/yuanrong-datasystem/tree/0d7f0353c8870fad21423f55273389f60b22f1d4) / [主线](https://github.com/bitianyuan123/yuanrong-datasystem/tree/adc5e55691079823cca0fc8b9b4f92bd64ba5ce4) | 使用 R9 已有的按对象合并区间、作用域批读与 owner 提示。两份 Worker 补丁位于 [patches](../../patches)，按需应用，不改变线协议。原始 Lab 版本不具备这些接口 |

## 需求、场景与计时边界

一份逻辑历史，固定 token 选择、热槽容量、写回时机和 attention。分别改变数据位置、借读批量、提交批量、缓存、校验与搬运方式。场景中 B 是远端对象所属的 Worker，A 同时运行推理进程和本地 Worker。

```mermaid
flowchart LR
    H[HBM] --> AT[Attention]
    P[Pinned DRAM] --> GPU[GPU gather]
    B[B owner] -->|URMA / RPC| A[A worker]
    M[Directory] -.->|owner| A
    A -->|SHM / payload| L[ReadLease]
    L -->|selected spans| C[CPU pack]
    C --> P
    B -->|optional URMA| D[Dual registered slab]
    D --> GPU
    P -->|DMA| S[GPU scatter]
    S --> H
    GPU --> H
```

- HBM 直接 attention。原始 pinned DRAM 免去 SDK、查目录和对象借读。Lab 的 `pinned` 仍可能向暂存区再复制一次。
- DS 本机创建的对象和 B 创建后 A 已有副本的对象分别测试。两者都可能走 A 本机的对象访问、读锁和事件等待。普通整读可以映射 SHM，packed 本机读仍要拼紧凑结果。
- DS 远端要求首读前 B 独占。整页 Get 可能在 A 留副本。要逐段分开 B 首读、A 副本复用、无副本精准读。普通 packed URMA 终点是 A Worker 的紧凑区，向 A 客户端仍有一次协议交付。单片响应可移动持有，不能假设总有一次完整复制。
- 已注册缓存槽由独立的注册和填充接口提供，必须另验双注册生命周期与实际 DMA。终点仍为 A DRAM，不使用远端写 GPU 路径。

```mermaid
sequenceDiagram
    participant G as GPU
    participant F as SourceLayer
    participant C as PageTransfer
    participant A as A Worker
    participant B as B Worker
    F->>B: mirror history
    loop step
        opt C4 append
            F->>B: mirror row / commit
        end
        G->>F: miss src, dst, count
        F->>C: ObjectRef, spans
        C->>C: check guard, subtract coverage
        opt cold ranges
            C->>A: batch Get
            opt remote
                A->>B: owner, intervals
                B-->>A: data, completion
            end
            A-->>C: leases
        end
        C->>G: pack + copy or mapped gather
        G-->>C: completion
        C->>C: release
        G->>G: attention
    end
```

### 一步内的数据与调用

| 输入 | 处理和边界 | 输出及下一调用 |
|---|---|---|
| HS-023 样本的第 1、22 次调用 | 构造 128 步，另 126 步交替复用选区，追加最新位置。16,384 个 prompt 位置对应 4,096 个初始 C4 行。每 4 步补 1 行 | `Sequence.selected`、`refs`、相同 query、SWA、65 个物理页，512 个热槽和最新槽 512 |
| `top, tags, order, lengths` | `resolve` 更新热槽和 GPU 计划。`legacy` 读计数和两列。`packed` 把 int64 源、int32 目标、int32 计数绑定在一个 6,148 B 区间，一次同步取回。`native` 的普通缺行直接消费 GPU 计划 | `(p,j)` 及 attention slot。只在 CPU 验证时用参考计划。GPU 对照要求显式传两个原生库 |
| `p,j` | `block = BLOCKS[p//64]`，`row=p%64`。检查 `Page.valid`。页内 value 为 `576*row` 起的 576 B，scale 为 `36864+8*row` 起的 8 B，页尾保留 64 B。热槽按 j 同样计算 | `ObjectRef, src_layout, dst_layout, pairs`。逻辑行身份和页粒度不随传输变化 |
| `scope,ref,spans` | 严格整页或标准模式精确取数，跨作用域共享读会话但每个对象单独鉴权。`overlap` 只取未覆盖字节，复制成新的紧凑并集，同代复用 `RangeMap`。保留旧读者直到完成 | `lease.ranges` 为原对象范围，`lease.view` 为紧凑字节。`CompactSource` 将原偏移换算为紧凑偏移，仍逐段检查目标和覆盖 |
| `lease.view, spans, hot` | Lab 合并对照先拼整页，改造组只装选中段。可复用 pinned 缓冲，用 GPU 从映射页读取或显式 H2D 后 scatter。映射失败计数，未知完成隔离 | 热区、计划、LRU、尺度、填充和 attention 输出必须与全历史参考相符。禁止失败后继续使用不完整热区 |

每次回放先镜像历史。`history_ns`、`incremental_write_ns`、`release_ns` 独立统计。`wall_ns = resolve_submit_ns + plan_export_ns + onload_ns + attention_and_drain_ns`。默认在 attention 后同步，`--fence` 另在其前同步。CPU 和 CUDA Event 区间会交叠，stream 时间包括流空闲。`--diagnose` 记录 SDK 调用与绑定、TID 和事件。`acquire_ns` 包含 SDK 等待，`gather_submit_ns` 可能包含 `host_pack_ns`。不得重复求和。`lab_review` 用逐步输出摘要、次序、计时闭合、版本、计时开关和输入摘要拒绝混组。只有同机器、构建、放置和必要控制变量一致时才做因果比较。输出中的 `active` 指连续回放去掉首步，SDK 聚合包括所有非预热步。表中另按步筛选。

## 开发机验证与诊断

开发机为 x86_64 虚拟机，无 GPU、无 URMA 设备。使用本机独立 etcd、两个独立 B089 Worker、真实原生客户端和回环网络。单核 BLAS，进程组限制在两个逻辑 CPU，低优先级，无 Worker 优化补丁。下表是分段诊断轮，不作双机吞吐、GPU 时延或 p99 验收。逻辑位置由目录查询确认，首尾采样只覆盖第二步的 28 页。

### 固定第二步

两次预热、16 次测量。同一批 108 行需要 63,072 B，整页组为 1,048,320 B。`lab-width` 每次清空缓存中的句柄，DS 副本仍可存在。下表均为 A 本机对象。

| 方法 | SDK 调用/步 | Lab 合并提交/步 | onload p50 ms | 超过 3 ms 的 SDK 调用 |
|---|---:|---:|---:|---:|
| 逐页 `lab-rows` | 28 | 逐页 | 51.882 | 18/448 |
| `lab-width` 2/2 | 14 | 14 | 30.611 | 16/224 |
| `lab-width` 28/2 | 1 | 14 | 9.492 | 16/16 |
| `lab-width` 28/28 | 1 | 1 | 8.207 | 16/16 |
| `lab-pins` 热句柄 | 0 | 14 | 2.455 | 0/0，无调用 |

宽批的单次 SDK 时间较高，但每步调用减少，整步中位时延明显下降。最后一行还要提交搬运，验证了缓存读句柄后仍有可优化空间。页窗口和缓存占用见 CSV，不将 36 页预算与 4 页预算说成等成本。

### 连续 128 步

| 取数路径 | 全程读调用 | 全程 SDK 物化 B | 后 127 步物化 B | 后 127 步 onload p50 ms |
|---|---:|---:|---:|---:|
| A 本机 Lab 2/2 | 1,826 | 133,136,640 | 131,976,000 | 33.522 |
| A 本机 Lab 保留 32 页句柄 | 48 | 2,321,280 | 1,198,080 | 2.714 |
| B 初始独占，整页 28/28 | 162 | 133,136,640 | 131,976,000 | 12.224 |
| B 初始独占，精准 28/28 | 162 | 8,254,256 | 7,955,248 | 10.869 |
| 同上，重复选区缓存 | 38 | 445,592 | 146,584 | 2.907 |
| 同上，重叠区间缓存 | 36 | 380,768 | 81,760 | 3.144 |

B 创建的整页组结束时 A 有 28 份副本，精准三组 A 有 0 份。以上物化字节不等于端口字节，读调用不含增量写的基页读取。精准组使用 volatile `standard`，整页默认 `strict`。技术取舍需额外做 `page --standard` 对照。一次序列并不足以断言速度排序。

本轮轨迹对缓存有利。并集缓存完整覆盖了后 127 步中的 3,465 个页次，没有部分命中，不能凭这组数字证明部分差集性能。它比选区缓存少物化 64,824 B，峰值缓存载荷却由 427,488 B 增至 638,312 B，onload 中位数上升约 8%。因此保留两种开关，默认不启用并集缓存。现场应改变热点漂移和预算，比较缓存命中、合并复制、锁等待和重建索引的代价。缓存预算限制有效载荷，Python 元数据及工作窗口另计。

### 本机超过 3 ms 的实例

独立 `local/lab-pairs` 诊断轮，BPF 的 3.524 s 窗口内有 1,260 次完整读调用，93 次超过 3 ms。限定相同主线程和完全包含的单调时钟区间。[样本](lab-staged-events.json)中序号 34 的一次 SDK 调用 4.631 ms，内部 syscall 202 在该 x86_64 机器为 futex，持续 4.101 ms。切出 4.079 ms，其中阻塞 4.077 ms，唤醒到运行约 1.59 µs。三个时间彼此嵌套。这个样本的关键等待发生在唤醒前，不能据此区分服务端排队、锁、IPC 回应或其它事件，不能将这里的 syscall 编号移植到 Arm。

另一轮同配置 `perf stat` 的三个采样秒内记录约 44.59 亿 cycles 和 38.65 亿 instructions，IPC 0.87。通用 cache 事件约 3.25 亿次引用和 1.20 亿次 miss，比例 36.79%，虚拟 PMU 不能据此给出具体缓存层级。`perf record` 590 个样本、报告丢失 0，Python 解释器自身开销约 6.8%，SHA 例程约 2.45%，还观察到 ZMQ、异步释放和参考 attention。进程级采样包含验证开销，样本数不足以决定改写哪个函数。首次 BPF 轮遇到无唤醒配对时删除空映射的告警，已修复并重测。Arm SPE 不可用。现场应把 Worker、客户端、数据面分别采集，并保留无探针的配对计时轮。

### 验证边界

- [CSV](lab-staged-cpu.csv) 含 18 个定点组、6 个连续组、5 个未开诊断的短控制组。每行提供原始摘要、步骤和客户端日志的 SHA-256。`sdk_over_3ms` 为应用 SDK 调用，空值表示未观察。`lab_submits` 仅对应 Lab 特有计数。控制组中的 `bundled` 为当前客户端配本分支页适配器，非现场旧 SDK 实测。采样后将全历史参考的计算挪至整轮计时之前，最终版本另做回归。原始计时也不含参考计算，但两版缓存热度可能不同。
- 通用、B089 Python SDK 和主线 Python SDK 分别跑完整套测试，各通过 837 项、630 个子测试，21 项跳过，另有一项 vLLM 未读取到构建提交号的警告。最终版本以 B089 双 Worker 对本机合批、远端精准和远端并集缓存各做了 8 步复验，通过了跨组输出与计时核对。两版 Worker 补丁均可叠加应用，Arm64 URMA 语法验证通过，SM89 拷贝 CUDA 文件交叉编译通过。主线缺少配套可执行 Worker，本次真实回环仅 B089。
- GPU 直读已锁页 DRAM、双注册槽、双机 URMA、物理端口带宽、SPE、真实请求 TTFT/TPOT 均未在开发机验收。各新增优化默认关闭。建议按[现场任务](lab-staged-field.md)以相同轨迹逐项启用。
