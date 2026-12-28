# BW9 设计　从离散 READ 到一批缺行全部就绪

本轮将两种问题分开测量。光侧验证同一批请求分布在多个可用设备时，足够的提交与回收能力能支持多少有效行。电侧判断 B089 能否在相同输入上减小从缺行计划到数据可用的时间。前一轮原始结论和重算边界见[电组网 BW8 复核](bw9-results.md)。本文的新增实现已做开发机验证，硬件收益待测。

## 1　真实路径与测量边界

```mermaid
sequenceDiagram
    participant D as 推理进程 D
    participant W as A Worker
    participant Q as 发送 SQ 与 JFC
    participant B as B 预注册 DDR
    participant G as GPU
    Note over D,B: P/D 导入 PageSlice 和授权，绑定段与窗口
    loop 每层每批
        D->>D: TopK → 真实 miss → indexed 计划
        alt Client READ
            D->>Q: PostNativeReads(Piece[])
        else Worker READ
            D->>W: 本地请求与共享窗口描述
            W->>Q: PostNativeReads(Piece[])
        end
        Q->>B: 远端连续区间 READ
        B-->>Q: DMA 到 A 已注册窗口
        Q-->>Q: DispatchBatch → CompletionGroup
        alt Client READ
            Q-->>D: 全部 WR 成功
        else Worker READ
            Q-->>W: 全部 WR 成功
            W-->>D: 本地请求完成
        end
        D->>G: gather 或 H2D，按布局恢复热槽
        G-->>D: ready event 后可消费并回收窗口
    end
```

P 是预填充进程。D 可运行 vLLM 或 SGLang。B Worker 持有不可变 Extent、注册段和物理租约。绑定后的稳定读取按授权取段内切片，无需远端 Worker 为每行主动回调。换代、撤销、封页、掉线和失效仍有控制交互。Client 直读须获准使用专用信任域。代理在 A Worker 内签发，D 经本机 RPC 获取结果。hisparse-lab 负责回放和核对，原生探针进程只用于测量。测试未添加外置 owner 或常驻代理。

| 观测 | 输入和时钟 | 输出与适用范围 |
|---|---|---|
| `bw9_run.sh` 的 checked | 每轮变化的地址，阶段内调用 dispatch | 活跃传输、逐窗内容、前后保护、错误状态。准备和校验另计 |
| batch | 固定计划，按批排空，默认 burst=1 | 一个批次的签发至最后完成。多进程 READ 本地按相同轮次对齐 |
| stream | 固定计划，burst 个目的槽滚动复用，跨批排队 | 持续供给能力、各 SQ 覆盖、跨批进度、slot stalls。无批次 p99 |
| `bw5_ds.sh` | P/D 已交接，输入生成、SDK、逐字节核对、回收分开计 | 真实 SDK 调用、并集、每进程窗口、首尾跨度。CPU 输入生成可预建 |
| 框架 | 同一真实轨迹、模型布局、层、batch、命中分布 | 设备源有效和 GPU ready、封页边界、稳态与请求生命周期分别报。适配器回放不直接等于模型 TTFT/TPOT |

## 2　DataSystem 的实现改动

B089 `d81f5533eca9` 和主线 `c3320b6a52b0` 同步实现。原有接口和默认链长 32 不变。只扩大原生 READ 的显式链长至 128。WRITE 和实验性少 CQE 协议均未改成默认。主线仍使用该版本的发送 Jetty 资源和计数约定。上游原生 set/get 及其他传输协议保持原路径。

```mermaid
flowchart TD
  A["Piece[] / DS_NATIVE_READ_CHAIN"] -->|额度与分片| B["ReadWork.Prepare"]
  B -->|检查段界与 C4 布局| C["Submitted.firstId + i"]
  C -->|"ReadRoutes.Insert"| D["连续 ID，最多四个 32 项槽"]
  D -->|注册成功| E["一次 post，最多 128 WR"]
  D -->|槽位冲突| F["已有事件路径"]
  F -->|逐项登记| E
  E -->|已提交前缀| H["DispatchBatch / CQE"]
  E -->|未投递后缀| I["撤销登记与归还额度"]
  H -->|成功或异常| J["CompletionGroup"]
  J -->|所有已投递项终态| K["释放授权与窗口或返回失败"]
```

| 源码与 API | 输入 | 处理与输出 |
|---|---|---|
| `fast_transport_manager_wrapper.cpp` | CHAIN、PIPELINE、JFS 深度、预算和真实 Piece 列表 | 检查 1–128，按资源和实际工作量切链，无法获得额度时保持背压 |
| `urma_manager.cpp::PostNativeReads` | 当前实例、导入段、目的窗口、布局、授权范围 | 固定布局绑定地址，保留 WR 模板复用。可变布局只给未排序链构造临时排序区。检查远端源、本地目的和 scale 偏移，提交前登记完成路由 |
| `native_read_plan.h::Submitted` | 首 ID、实际 WR 数、持有对象、额度 | `Key(i)=firstId+i`，不再为每条链复制 ID 数组。主线整段分配并避免在 40 位序号内跨代 |
| `native_read_routes.h::ReadRoutes` | 首 ID、组和 WR 数 | 同一 API 链最多四个 32 项路由槽，每槽有独立存活位和组内偏移。冲突不能覆盖旧代。头尾不满、跨槽乱序及迟到事件均校验 |
| `CompletionGroup` 与 `native_read_events.h` | 按 WR 返回的完成或错误 | 分段记录成功位，汇合后唤醒等待者。物理 CQE 数仍等于已成功投递的 WR 数。不能从最后一项先到推导前序成功 |
| `native_read_trace.h`、`object_posix.proto` | 实际签发进程使用的配置 | 回传 issuer_wr_budget、issuer_submitters、issuer_rail_parallel。测试要求与 D 端声明一致，旧版无字段按历史证据单列 |

**可估算的收益。** 8192 个 584 B 区间，在无额外分片、无合并、每链满载的情况下，32、64、128 分别需要 256、128、64 次 API post。256 行分别为 8、4、2 次。只有每次提交的固定工作随之减少。每项 WQE、DMA 事务、状态与失败处理仍存在。BALANCE 内部若按 WR 拆链，上层减少提交未必减少底层 doorbell。主线对发送计数改用按链增加，完成仍逐项结算。B089 要核对实际 JFS 和可发额度，例如 256 项深度只给 192 项额度时，不能同时容纳两个 128 项满链。先在同一在途预算下测链长，再单独调整深度。

**失败语义。** 入口完成租约、地址与布局核对。部分 post 失败只回滚没有投出的后缀。已投递前缀和目的区间一直持有到安全回收。超时未收敛时不能让后续请求复用目的槽。按 WR/组校验异常、重复、乱序和迟到完成。新旧实例、同一会话并发和跨请求取消均需验证。实验性尾通知仅限隔离的原生 CTP 连续 READ，详见[少通知的约束](bw8-provider.md)。

## 3　裸设备测试如何比较多口与 KVAF

`bw9_matrix.py` 中 rows、queues、threads、depth 为所有进程合计，必须能被上下文数整除。`bw9_run.sh` 给出经过两端预演的组合，允许末尾覆盖非保留参数。每个别名开启独立进程。每个进程使用自己的注册池和远端段。相同别名可用不同核重复，形成同设备争用对照。随机地址按每池 seed 生成。脚本预设将 131072 个槽平分，不能把它解释为各进程访问同一份共享数据。逻辑 indexed 对照仅允许一个原生上下文，以保持请求 ID、页号与选行序列不变。多进程并发、同进程多队列和真实 DS 单批多轨必须分别报告。

| 档位 | 关键配置 | 目的 |
|---|---|---|
| check / rate | 逐窗核验 / 每个设备一条 SQ 和一个提交核、深度 512 | 正确性、每增加一个设备同时增加一组资源的扩展性 |
| window / stock | 8192 行、总 4 SQ、2 个提交核、总深度 2048、链长 128 | 前者逐批排空，后者持续发流。四路时至少需要四个独立提交核，另加一组固定四核对照 |
| kvaf | stock 加 656 B、独占 CTP、两条链一条 CQE | 64 次 post、32 次通知每逻辑批。先测有序全通知；独立测模板和 DB 合并。与 NPU 仅匹配选定参数 |
| small / large | 单设备 checked、链 32、4×64 或 1×8192 | `bw5_ladder.py` 核验的 DS 比较输入 |
| host / bulk | 744×584 B / 每进程 16×1 MiB | 历史小行与大块参照。可按光侧任务调整为 24×584 或 16×256 KiB |
| bond / write | 聚合设备，或 B 主动写，组宽 1–13 | 计 API、子 post、每行 CPU、分方向正确性。WRITE 无请求 RPC，不参加 Client READ 排名 |
| deep / span | 合计 8 SQ、4 线程、32768 项上限 / 10 GiB 源注册跨度 | 分别查并发与地址翻译。实际 peak、每 SQ pending、地址覆盖决定试验是否成立 |

### 进程内与跨进程流水

`drive` 将同一个提交核分给多条 SQ，并在本轮允许 checked 和 batch 使用少于 SQ 数的线程。每个 SQ 只有一个签发者，核间不抢同一个生产索引。固定输入允许预排地址。`source-order=sorted` 将远端与输出一起按源排序，消费者必须接受该顺序。`mapped` 只更改提交顺序，写回原目标位置，用未排序的期望数据校验。排序发生在计时前，真实 decode 必须另计每步建表、排序和还原下标。对真实且连续的 2/4/8 行可直接使用连续源和多目的 SGE。随机的独立远端源仍需要独立 READ。不能为降低 WR 计数而默认读入空隙。

多进程 READ 在 A 用 `bw9_barrier.h` 的共享映射对齐。同一私有目录、每进程独占 128 B 槽、原子 release/acquire 发布轮次。等待超时、重复 rank、旧文件和交叉 epoch 拒绝。首轮前等待双方准备，不依赖主机间授时。batch 每轮对齐，stream 仅在开头对齐一次。`--no-align` 用于测量同步本身的开销。WRITE 由 B 发起，现阶段仅测多流墙钟，不合成逐批延迟。新协议 SP9 两端必须同时重建。`bw8_provider.py` 对多 RPM 文件归属仅放行相同 source RPM，补丁身份也随脚本改变，私有库必须新建。

### 局部性、地址翻译与干扰

先区分提交线程 CPU、A 目的内存、B 源内存和设备归属。`first-touch` 在注册前由指定核写入物理页，记录实际观测。`bind` 对专用映射指定 NUMA 节点并逐页检查，查询失败不接受为已绑定。重复路径消耗不同核。不能把 CPU 亲和性等同于物理内存放置。HugeTLB、THP、基础页、设备侧页表必须分别核对。1 GiB 大页若影响 CPU 缺页和初始化，未必改变 UDMA 使用的翻译粒度。相同源集合做常规页、已有 2 MiB、已有 1 GiB 对照，先只改变 B，再只改变 A。保留 stride、slot、注册字节数、实际触及页数和大页证据。无同版设备事件时，结论最多为对布局或页型敏感。

### 证据链

1. `bw5_native.validate` 核实输入、队列、序号、完成、内存放置、保护区和实际优先级。`bw5_ladder.load_pair` 重算双方摘要与配置哈希。`bw9_evidence.py` 复读签发端单调时间，导出有效字节、墙钟、活跃并集、计费 WR/CQE、重叠、散列和典型/慢窗口。未对齐的多进程组不生成批分位数，少于 100 窗时 p99 留空。
2. `issuer_cpu_ns` 只覆盖发流线程的传输循环。新增 `SPARSE_PROCESS` 每个进程仅在正式区间前后读取两次进程 CPU 时钟。它包括后续批间等待和本进程其他线程，排除初次准备、初始对齐及正式区间外核验。与 perf task-clock 交叉检查，不能跨时钟直接相减。
3. `bw5_ds.sh ready` 完成一次预热和一次真实调用，校验并释放。切轨后用全新连接。`REQUIRE_ISSUER_CONFIG=1` 对照实际签发的线程、轨道并行和预算。`BW9_FAILURE` 指示失败进程与阶段，完整错误仅留本机。修正本地线程在跨进程准备完成前就启动超时的竞态，原来 streams 的具体失败原因仍待复验。
4. `indexed_bandwidth.py` 向量化生成 TopK、摘要和期望数据。`CYCLE_WINDOWS=WIN` 可在测量前预建一轮不同的输入；`1` 复用一个固定输入；`0` 逐次准备。合批、并发时报告 SDK 调用并集、每进程耗时累计、整窗和总体跨度，禁止将并行累计时间相加解释整批等待。
5. `bw9_sched.py PID TID --seconds 3` 使用专用 tracefs instance，只采指定线程的唤醒、切换和迁移。给出睡眠、就绪等待、运行片段、边界、丢样和计数。首尾不完整的区间不计。普通文本时间戳通常只有微秒分辨率。空记录、线程退出、丢样不用于排除调度干扰。无权限时保留原因并用 perf sched 或获准的 BPF 栈补充。

## 4　开发机验证及开关选择

两版 SDK 的 pd-snapshot 目录各通过 172 项测试。B089 与主线真实头文件的原生测试分别为 76、72 项，均做 ASan/UBSan，另各通过 38 项会话测试。48 个现场示例在双端合计 96 次计划预演，配置摘要逐对一致。两版 ARM64 USE_URMA 主要编译单元做语法验证。B089/B131 两套探针完成 ARM64 交叉构建、CPU 模拟和异常用例。开发机双进程、总 4 SQ/2 核模拟覆盖 checked、batch 和 stream，含 NUMA 观测、WQE 模板、组尾通知。模拟输出不能通过硬件证据校验。以上没有使用真实 UB、GPU 或 NPU。

| 开发机实验 | 旧版 | BW9 | 能说明什么 |
|---|---:|---:|---|
| 生成一批 4×64 输入与校验数据，中位 µs | 1065 | 267 | 测试程序的 CPU 负担下降 |
| 生成一批 1×8192，中位 µs | 46020 | 5884 | 预建后查询和检查约 0.6 µs，生成成本转移到准备阶段 |
| B089 每份 Submitted，x86 字节 | 408 | 160 | 新版保存首 ID，不随链长展开 |
| 8192 项含 Submitted 的单线程完成模拟，µs | 31.94 | 32/64/128 项分别 28.27/22.74/20.19 | 不含 DMA、真实 CQ、锁竞争和 SDK |
| 同一组去掉 Submitted，仅路由，µs | 25.17 | 27.45/22.10/19.76 | 短链可能回退，需同机重放。虚拟机其他时段有明显调度波动 |

```bash
# 仅使用本机 CPU 对照。旧临时检出添加 -DBASELINE，纯路由另加 -DROUTES_ONLY。
g++ -O3 -std=c++17 -pthread -I"$DS_B089/src" "$PD/bw9_route_cpu.cpp" -o "$WORK/route-cpu"
"$WORK/route-cpu"
```

默认仍用 32、公开接口、逐 WR 完成、精确字节。先确认干净环境和匹配工作集，再选择获益的放置、链长、轨数、预算和流水深度。若吞吐只在模板回放或单一大批成立，保留为该条件的实验开关。按每次运行记录所有开关，不通过隐藏默认值改变历史基线。
