# HiSparse 行缓存的收益边界与动态选择

适用范围为 `codex/hisparse-lab-pool-read` 的 [Worker 回放](../../onload_tests/lab_staged.py)，代码 `6e87ec43562adf3a8a50b80c949970c5c41942c3`。[现场执行与迭代](lab-row-cache-field-v7.md) · [开发机验证明细](lab-row-v7-validation.json) · [固定策略和原生行池](lab-row-cache-v6.md) · [物理读租约与原池 READ](lab-pool-read.md)。

## 1　高命中率和低收益可以同时出现

建议先按驻留位置分开。本机 DataSystem 已持有可直接访问的物理租约，默认沿用直读。跨机路径先把无缓存和固定 compact 测清楚，再按同轨迹实测决定是否采用自动策略。新策略显式开启，固定策略的含义不变。本文的本机数据来自开发机 CPU 回放，现场 CUDA 性能还需要实测。

### 先对齐分母

一次 128 步 C4 轨迹中，HBM 判定先排除已驻留的行，每个 tile 再对源行去重。每行被选中一次需要 576 B 的 value 和 8 B 的 scale。指向多处 HBM 槽的同一行可只读一次。计量单位是本次需要补入的唯一源行，跨 tile 或跨步再次出现会再次计数。

|统计范围|命中|从源端读|比例|对时延的含义|
|---|---:|---:|---:|---|
|全程 128 步，256 KiB 行池|13,447|687|95.14%|从源端取 401,208 B，无行池为 8,254,256 B|
|去掉首步 512 个冷行|13,447|175|98.72%|持续 decode 仍需规划和消费所有选中行|
|完整命中 tile|125|36 个仍需读|77.64%|36 个 tile 仍需本地取数或发起网络工作|

全程行命中是 `hits/(hits+misses)`。有旁路时同时报告 `hits/(hits+misses+bypass_rows)`，后者才是全部需求中行池实际供应的比例。若从未查行池，前者无定义。固定第二步的高命中只能证明复用可行，不能代表完整轨迹。

### 本机省去了什么，额外做了什么

`LocalSession` 在准入阶段借读并绑定本机页。版本不变的重复读取通过已有地址取数，开启行池不会再消掉一轮逐步 SDK RPC。无行池也可按精确范围批量读取。行池增加逐行版本查找、LRU 更新、槽保护、冷行计划、回填和热行位置处理。compact 即使全热，仍要消费描述符和全部有效行，GPU 端仍需 H2D 和 scatter。mapped 可以省显式 payload 拷贝，但 PCIe 读、GPU 等待和访存合并效果仍影响 attention。单看减少的源字节会高估收益。

以下为 x86 开发机单 vCPU 绑定的独立进程 AB/BA 配对，`--case local --fixture`，复用 Worker 和相同 C4 轨迹。这里使用内存中的 SDK 替身与 CPU 消费。8 对，每次取后 127 步。差值均为固定 s256 减去 off，单位 µs/步。

|互斥区间|上一轮复算|本轮复测|解释|
|---|---:|---:|---|
|`read_direct_visible_ns`|−41.48|−41.56|取数至可见或本地预留，含查找和本机拷贝等子阶段|
|`row_cache_plan_ns`|+23.41|+23.15|身份、热冷、逐出、槽位和范围计划|
|`row_cache_assemble_ns`|+2.60|+2.56|发布、回填和重排|
|`gather_submit_ns`|+8.05|+7.38|此处为 CPU 参考消费，不能推断 GPU kernel 慢了相同时间|
|`read_other_ns`|+14.62|+15.15|读阶段未独立打点的差额，不能直接归因给某个函数|
|其余区间净变化|−0.17|−0.43|包括框架、direct plan 等，按未舍入值计算|
|**onload 净变化**|**+7.03**|**+6.25**|本轮 299.22 → 305.47|

本轮可见区间外多花 **47.81 µs**，超过省下的 **41.56 µs**。按这条轨迹的其他开销不变计算，还需再省约 6.25 µs/步才能打平。CPU 时间也多了约 10.93 µs/步。此处的可见区间指内部计时器，外层 `direct_visible` 会包住更多动作。不能再加一次 lookup、copy、transfer、设备 event 或等待时间。对异步 GPU 要比较消费端可用的关键路径。

|独立实验|对数|onload 平均差|合并样本 p99，基线 → 候选|p99 差的配对 95% 区间，µs|
|---|---:|---:|---:|---:|
|沿用 v6 固定 s256|8|+7.03|394.72 → 427.94|[−10.27, +55.87]|
|本轮固定 s256|8|+6.25|421.72 → 453.07|[−78.50, +133.29]|
|显式允许本机探测 compact|8|+5.70|416.88 → 465.06|[−11.16, +59.03]|
|本机自动准入旁路|12|−4.22|414.82 → 399.30|[−68.69, +38.78]|

各实验独立配对，禁止跨行相减。区间按整条序列重采样，均覆盖零。数据支持解释平均开销，无法证明本机 p99 得到改善或显著退化。强制本机探测时行池内部命中约 94.68%，只供应约 41.24% 的总需求，决策在 attention 和 drain 区间内另占约 4.32 µs/步。开发中间版 `automatic` 的旁路仍在热路径记账，8 对的 p99 差达到 +113.22 µs。最终 `bypass` 移除了这项工作。两组环境噪声不同，不能把差值全部归功于移除计数。

## 2　按成本选路径

对相近行数、同放置和同种流水，先估算 `收益 = 少等的取数时间 − 新增管理时间 − 消费端增加的可见时间`。冷行不连续会增加 WR、post、CQE 和队列等待。全热也可能受 CPU 规划或 PCIe 随机读限制。实际实现用已完成步骤的时间直接计分，避免事先假定一条 WR、一字节或一次命中的统一价格。

|候选|源到 A 端|A 端到 GPU|适用前提及反例|
|---|---|---|---|
|`off`|按已绑定页精确取全部缺行|连续 H2D 和 scatter|本机源便宜、复用少、序列短时优先|
|`compact`|仅读冷行，热行尽量复用窗口|连续 H2D 和 scatter|省掉远程固定成本。热行重排和描述符仍可能昂贵|
|`mapped`|仅读冷行，回填行池|GPU 读映射主存|减少 CPU 重排，需实测 PCIe 稀疏读和消费等待|
|`direct`|尝试按页将两平面的连续冷数据直接放入可用行槽|复用 mapped 消费|减少回填，但碎片可能增加 WR。实际直填为零不得胜出|
|`hybrid`|冷行进中转区，热行留在槽内|冷行显式 H2D，热行 mapped|全热退回映射消费，需验证混合批的额外提交和 GPU 暂存|

均属于 staged。远端数据先到 A 的主存。direct 描述主存落点，mapped 描述 GPU 如何读取主存。两者都不代表 URMA 直写 HBM。

```mermaid
flowchart TD
    A[placement + routes + budget] --> B{off only}
    B -->|yes| C[LocalSession / exact]
    B -->|no| D[off baseline]
    D --> E[probe one route]
    E --> F[sync + drain]
    F --> G{all measured}
    G -->|no| E
    G -->|yes| H{eligible}
    H -->|yes| I[hold cheapest 8 epochs]
    H -->|no| J[hold off 4 epochs]
    I -->|drift or expiry| D
    J -->|drift or expiry| D
```

### 准入、探测与重选

1. **准入**。会话级 `placement` 由实验配置指定，需用实际副本和租约核实。本机或 fixture 默认为仅 off，不建行表、不切分窗口、步内不调用决策器，回放后从传输计数补齐旁路统计。远端默认试 off 和 compact。具备 CUDA 能力且已完成固定模式资格验证后，显式指定 `--row-routes compact,mapped,direct,hybrid`。off 自动保留。本机也可显式允许试验。候选去重，能力缺失直接拒绝。
2. **采样**。仅有源行需求的已完成步参与。E 取 4 至 256，默认 16。先跑 `min(E,6)` 步 off，再按声明顺序每个候选 E 步。训练去掉每窗第一步，将两端各截去 `floor(n/10)` 个极值后求均值。整场测量保留探测、首步、切换、回填和决策开销，另报去首步结果。不会影子读取或查看未来 TopK。
3. **计分**。CPU 使用 onload。CUDA 使用 onload 加本步从 gather 返回至 attention 完成和排空的时间，避免把等待移到下游。策略自身耗时 `row_auto_decision_ns` 在 `attention_and_drain_ns` 和墙钟内，训练分数截止于决策前。传输时间不是额外加分项。
4. **择优**。候选平均需求行数须为基线的 75% 至 125%，有真实命中，可见耗时下降，得分改善超过 `max(2 µs, 5% × 基线 onload)`，窗口 onload p90 不超过基线的 110%。direct 须有实际落槽，hybrid 须有冷行。通过者取最低分。p90 只作在线保护，不能作为 p99 验收证据。
5. **持有与漂移**。胜者保留 8 窗，无收益保留 off 4 窗。每窗与选定时比较。需求低于 67% 或高于 150%、得分上升超过 35%、缓存命中跌至零或下降超过 20 个百分点均触发重新采样。保留最近 64 个窗口的决定和丢弃数量。阈值是可验证的初始值，未在实机校准。

全候选默认需至少 70 个有效步才能作出第一轮选择。短请求、强相变、不同候选先后享用不同热度均会偏置结果。策略可以在一个会话内重选，没有跨进程持久化、按页自动迁移、副本位置探测或全局最优保证。固定模式和自动模式始终保留独立入口。

## 3　接口与安全切换

|实现|输入|处理|输出或约束|
|---|---|---|---|
|[lab_staged](../../onload_tests/lab_staged.py)|`--row-auto --row-cache-bytes 262144`，可选 `--row-epoch 16 --row-routes compact,mapped,direct,hybrid`|只允许原生 C4、exact、segmented 和首次准入。按能力预建消费者|`direct_options`、`row_auto`、逐步 metrics。不会改变 SDK 协议|
|[DirectGather](../../hisparse_onload/lab_ranges.py)|已绑定的 ObjectRef、唯一行与 HBM 目标，`auto.current`|off 走原精确读取，其他方式查行表，按缺行装配两平面区间并发布|槽票据、`direct_bytes`、本步路径 tile 数和命中、冷行、直填计数|
|[AutoRows](../../hisparse_onload/lab_row_auto.py)|`note(counters,unique)` 汇总各调用，`complete(onload_ns,through_ns)` 收到排空后的时间|一整步一个选择。完成窗口才重新计分|`next` 从下一步生效。`snapshot()` 包含候选、预算、步数、切换数、窗口和原因|
|[NativeRowCache](../../hisparse_onload/lab_row_cache.py) 和 [原生扩展](../../hisparse_onload/native/lab_c4_rows.cpp)|已排空的行池、下一消费者|`configure` 校验 pending 和两个窗口的 held，清空旧 scratch 的复用记录|保留有效的页版本及行槽真实偏移。拒绝在途切换|
|[审核](../../onload_tests/lab_review.py) 和 [配对](../../onload_tests/lab_row_pair.py)|逐步时间和独立数据面计数、已批准路径、工作负载摘要|`audit_steps` 从第一步含预热重放决策，检查消费、字节、票据与结果。配对核对预算和配置|路径未生效、摘要不符、错误归还均不得作为有效数据|
|[成本复算](../../onload_tests/lab_row_cost.py)|配对目录中 `paired.json` 和各轮 `summary.json`|核对轨迹、选中字节、配置、摘要和 p99，拆分互斥阶段，分别计算 measured 和 active|每组均值、每对差值、累计流量、完整与去首步结果及区间|

```mermaid
sequenceDiagram
    participant W as Worker
    participant G as DirectGather
    participant R as NativeRowCache
    participant S as LocalSession / URMA
    participant C as Consumer
    participant P as AutoRows
    W->>G: gather(misses, dst)
    opt route != off
        G->>R: select(version, row)
        R-->>G: hits, cold, holds
    end
    opt cold or bypass
        G->>S: exact(ranges, slab)
        S-->>G: visible
    end
    G->>C: submit(descriptors, slots)
    G->>P: note(counters, unique)
    W->>W: attention + sync
    W->>G: drain()
    G->>C: wait()
    G->>R: release holds if any
    G->>P: complete(onload, through)
    opt next != current
        G->>R: configure(next)
    end
```

单步内所有 tile 共用一种路径。已有同步和排空之后才允许切换，未增加按行同步或后台轮询。任何完成性不明、错误版本、失败的发布或活跃引用都按原错误协议处理，禁止把失败当成性能退化并静默换路。有效行按授权的不可变对象版本和页内行寻址，退役后不能继续命中。切回 compact 时重新建立窗口复用记录，避免用到旁路或描述符覆盖的字节。

**内存成本**　只有 off 的会话保留整个原始 slab。允许切换的会话从同一个注册 slab 预留固定预算，暂时旁路也保留行池，不更新热度。256 KiB 最多容纳 448 行，元数据另计。mapped 与 direct 共用消费者，hybrid 单独预建，每个消费窗口另需 299,592 B 设备暂存及描述符。异步模式要按两个窗口核算。自动期间的 off 与独立 off 的可用工作区可能不同，须用外部固定组比较端到端收益。

## 4　复现、计量与已知限制

```bash
# 在项目根目录、已构建原生扩展并配置 Lab 与 vLLM 源码的开发环境执行
export HISPARSE_LAB_PLAN=native
python3 -B -m onload_tests.lab_row_pair --out "$RUN" --case local --fixture --variants off a256 --rounds 12 --run
python3 -B -m onload_tests.lab_row_cost "$RUN"
python3 -B -m onload_tests.lab_row_cost "$RUN" --json > "$RUN/cost.json"
```

配对模块的 `aK` 表示预算 K KiB，固定 `sK/mK/dK` 与 `off` 仍可复用。诊断本机是否值得试缓存时另开目录加 `--row-routes compact`。实际双机参数、权限、构建、CUDA 准入、深度剖析和留出集要求见[现场任务](lab-row-cache-field-v7.md)。单纯比较自动策略内部不同窗口不能建立因果关系。

自动策略按步校验如下。私有尾行由框架单独消费，不计入冷对象字节。

```text
direct_bytes = 584 * (row_cache_misses + row_auto_bypass_rows)
direct_transfers = row_cache_tiles - row_cache_full_tiles + row_auto_off_tiles
fill_copy_bytes = 584 * (admissions - direct_rows)
compact: hit_copy_bytes + reused_bytes = 584 * hits
mapped / direct / hybrid: hit_copy_bytes = reused_bytes = 0
async GPU: direct_slot_completions = row_cache_tiles + row_auto_off_tiles
```

### 开发机复验

B089 和主线 SDK 各 314 项通过、7 项 CUDA 跳过，另各通过 199 个子测试。原生地址扩展 ASan/UBSan 测试 34 项、44 个子测试通过，关闭了泄漏检测。host_copy CTest 1/1。覆盖相同 95% 命中率在不同成本下的相反选择、五种路径切换、在途拒绝、窗口污染、计量篡改、异常和回收。CUDA 分支使用替身验证控制逻辑与布局，尚无设备执行证据。

另在 B089 同机双 Worker 上做两轮各 8 组，每组 128 步，真实 SDK 与 SHM、模拟 UMDK、CPU 消费。两轮输出摘要一致，结束时未回收对象数为零。以下列出 `loopback.v7release`，仅用于说明流量与分支覆盖。

|模式|源载荷 B|WR|控制调用|注意事项|
|---|---:|---:|---:|---|
|pool READ off|8,254,256|23,975|0|直接源数据基准|
|pool READ s256|401,208|723|0|同轨迹固定 compact|
|pool READ a256|5,129,856|14,725|0|旁路 8,557，命中 5,350，冷读 227|
|a256 event 和私有尾页|6,360,928|18,361|0|32 个私有尾行扣除，不能与同步组直接相减|
|a256 tiled 4 页，E=8|1,130,624|2,885|0|切片和窗口都变了|
|a256 本机 owner|8,254,256|23,975|0|本机放置的 pool 回环，区别于 LocalSession|
|a256 arena READ|755,696|1,775|0|模拟读取|
|a256 arena WRITE|755,696|323|41|仍需控制通知|

虚拟机上的短窗口会误判，探测及长时间 off 能抵消行池节省的大部分流量。示例中自动比固定 compact 多读 4,728,648 B。当前策略优化的是观测到的关键路径，未对多租户网络流量施加硬性上限。应检查交换带宽、同机 CPU 和并发请求 p99。若稳定远端长期由单个固定策略占优，直接使用固定配置。只有保留集覆盖完整探测成本后仍有收益，才考虑扩大自动启用范围。

本次只改动 Lab staged 回放、共享原生行缓存和测试工具。无生产 vLLM 调度器改动，无新 DataSystem 服务端 API。尚未在真实双机 URMA、4090 D、FlashInfer 或完整模型上验证，不据此推断 TTFT、TPOT 或业务吞吐。
