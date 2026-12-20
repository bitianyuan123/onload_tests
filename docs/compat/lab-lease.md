# 本地 DataSystem 命中后，哪些 Get 可以省掉

[现场 Agent 任务](lab-staged-field.md) · [本机慢调用配对分析](lab-get-wait.md) · [futex 与 socket 栈](lab-wait-tool.md) · [RH2D 代码对照](lab-rh2d-cache.md) · [回放明细](lab-lease-results.csv)

本轮修改仅位于 `onload_tests/codex/hisparse-lab-staged`，租约实现 `320e65f` 和整批命中观测 `df3da25f3af34ade35c5b4c296b61703e1017cd0`，承接 `2954c8d`。复用原 Lab 的 HS-023 输入、SourceLayer 和基准程序，在独立的 PageTransfer 适配层做实验。未修改原 GitCode、DataSystem 的数据格式、线上 Worker、R9 或 RH2D 分支。新缓存默认关闭。

## 先确定 3 ms 的分母和等待位置

原 Lab 的 HS-089 诊断数据中，3.011 ms 是一步 14 批累计的 dispatch 与 Worker 差值。开发机 B089 的另一次回放确实有**单次 Get 超过 3 ms**。以下为同机两个真实 Worker、CPU 参考计划和 attention 的三次独立诊断。每一行的样本分母独立。

| 观测 | 结果 | 适用范围 |
|---|---|---|
| 原生 trace ID + BPF | 3,948 批均命中 A 的共享内存。BPF 窗口内 1,260 批有 93 批超过 3 ms，A access 均值 0.527 ms、最大 0.962 ms | 93 批按最大分段计，68 批为两端收发间未细分时间，24 批为服务端响应排队，1 批为执行。详见[逐批数据](lab-get-wait.csv) |
| perf + DWARF 共享连接 | 535 批均捕获 Get 回包等待，29 批 SDK 超过 3 ms。慢批合计等待 89.938 / 107.862 ms，占 83.38% | 11 批单次 futex 自身超过 3 ms。等待覆盖请求发出后直到接收线程投递回复、调用线程重新运行的部分时间 |
| perf + DWARF 独占 UDS | 709 次完整 Get 中，每次观测到 6 次 recvfrom。首个 4 B 帧头接收占接收总时长 94.42% | 观测到等待位置转入套接字。不能把首帧等待解释成复制 4 B 的成本 |

`RecvConnReply<GetReqPb> → ClientReceiveMsg → Queue::Poll → cvEmpty_.wait_for(IsNotEmpty) → pthread_cond_clockwait`。所等条件是客户端对应队列有消息可取。这里没有直接证据指向共享页上的互斥锁。调用线程等待的根因还可包括 IPC 转发、Worker 排队、对象处理、回复分发和调度。BPF 单批 4.631 ms 的老样本缺少用户栈，仅可用来分析阻塞和唤醒到运行的差值。主线 BRPC 必须重新取栈。

## 共享地址、对象身份和有效租约

| 已有状态 | 能省掉什么 | 仍需满足的条件 |
|---|---|---|
| 准入拿到 manifest、Page 和 ObjectRef | 后续无需反复 resolve 同一前缀 | 私有页换版时更新 ref，共享前缀仍需 LogicalRef |
| Worker 有本机对象，客户端映射了该共享段 | 命中时避免再从 B 搬入整页，共享字节可直接读取 | 重新借读仍要 Worker 解析对象、保护本地引用、返回位置和长度。裸 fd、偏移、地址都不能跨租约使用 |
| SDK `_ReadPool` 中该版本仍有人借用 | 并发 GET 合并，重复借用同一 buffer | 最后一个读者释放后，组和窗口配额一起释放。下一次访问可能重新发起 Get |
| Lab 原 `lab-pins` | 实验脚本已经能固定 32 个活跃读句柄 | 专用合批适配器，历史每批 2 页，更新前由脚本主动失效尾页句柄。`lab-width` 每轮刻意清空 |
| 本轮 `lease` | 在 PageTransfer 内跨步保留经 SDK 验证的整页 ReadLease，同一对象换行也能命中。仅缺页走批量读取 | 相同 reader 和窗口、相同作用域及版本。占用 SDK 窗口及底层 buffer，必须随生命周期归还 |
| `page-copy / repeat / overlap` | 自有不可变副本可提前归还 SDK 租约。分别缓存整页、相同选区、区间并集 | 消耗额外的应用内存。后两种适合选区小且频繁复用，使用精准读取的完整性约束 |

### 组件协作

```mermaid
sequenceDiagram
    participant S as SourceLayer
    participant P as PageTransfer
    participant C as LeaseCache
    participant D as SDK
    participant W as A Worker
    S->>P: gather_misses(ref, rows, dst)
    P->>C: acquire(scopes, refs)
    C->>D: guard + version
    alt valid pin
        C->>C: users++ / view slice
    else missing
        C->>D: acquire_scoped_reads(misses)
        D->>W: Get(fresh keys)
        W-->>D: buffer descriptors
        D-->>C: verified ReadLease[]
        C->>C: admit or bypass
    end
    C-->>P: ordered read views
    P->>P: gather_rows / completion
    P->>C: release borrow
    S->>P: discard_ref(old)
    P->>C: detach old version
    C->>D: release after last user
    P->>D: discard private object
```

| 输入 / 入口 | 处理 | 输出或失败行为 |
|---|---|---|
| `gather_scoped` 的 `(transfer, stream, (ref, dst, src_layout, dst_layout, pairs))` | 同一会话合批，读批宽与 GPU 提交宽独立。整页请求范围为 `((0, ref.size),)` | `_cached_fetch` 传给缓存的请求和 scope 一一对应 |
| `LeaseCache.acquire(requests, scopes, load, release)` | 先用 `acquire_cached_read_guard(ref)` 和 `cached_read_version(ref)` 检查本地访问资格。索引含 scope 身份、弱引用和完整 ObjectRef，条目保存版本 | 命中借出只读子视图。按原序收集缺项，整批向 SDK 借读。窗口不足沿原逻辑拆批，相同 ref 由 SDK 共享请求 |
| `ReadLease.view` 和行对 | 首次借读沿用 SDK 完整性策略。只读页经 `memoryview` 切片，选中行按布局打包或提交 | 无额外整页缓存复制。SDK 可能走普通 payload，需查 SHM 证据。保留租约不等于 CUDA 注册，也不消除 CPU pack、H2D 和同步 |
| `PageTransfer.write(..., base_ref=old)` | 同会话 COW 先借读旧版本，再写新版本。旧租约仍活跃时 SDK 可加入同一读组。提交成功后换页 | 新 ObjectRef 自有身份。`discard_ref` 在删除旧对象前移除旧租约。提交、intent、receipt 等写 RPC 仍存在 |
| `trim_read_leases(target_bytes)` / `discard_host_cache()` / `clear_staged_cache()` | 分别缩减空闲租约、清理当前 scope、清理整个会话缓存。清理时递增 generation，拒收迟到的旧结果 | trim 返回尚占用的租约字节。清理时仍在使用的条目退出索引并等最后一个借用归还，完成状态不明时隔离，禁止提前复用 |

### 预算和回收

1. 默认 `HISPARSE_LAB_LEASE_BYTES=0`。显式打开时需 staged、page、batch acquire 和同一读会话。与 host cache、选区副本、区间并集、Worker 提升互斥。实现见 [LeaseCache](../../hisparse_onload/lease_cache.py)、[PageTransfer](../../hisparse_onload/bridge.py) 和 [回放入口](../../onload_tests/lab_staged.py)。
2. `W` 是 SDK 窗口，`B` 是租约字节上限，`R` 是 `HISPARSE_LAB_LEASE_RESERVE_BYTES` 与已见最大页的较大值。新准入按 `min(B, max(0, W-R))` 和 `HISPARSE_STAGED_CACHE_ENTRIES` 双限执行。旧的在途条目不能强制释放。`HISPARSE_STAGED_CACHE_ADMISSION_HITS=1/2` 选择首读或再次访问准入，后者只保留有界历史。重复键在同批不累计两次。
3. 冷读、COW 旧页和 begin_write 前按窗口余量淘汰空闲 LRU。锁只保护缓存状态，锁外执行 SDK 获取和归还。无定时线程、忙轮询或每页续租 RPC。多个并行调用仍以 SDK 最终预留为准。没有可回收的空闲项时允许拆批或报告背压，不覆盖活跃字节。外部内存压力可调用 trim，当前未接入全机内存水位控制。
4. 结束私有请求前先停新任务，排空已提交的搬移和写回，再经 SourceLayer 退休页、释放缓存、关闭请求。共享页在最后一次逻辑解绑、离线 purge、会话切换或 Worker 重启前必须先排空和清理。不能用跨进程裸指针，也不能依赖失效后自动重连恢复旧视图。未验证跨故障保留。
5. `cache_peak_bytes` 为缓存持有的逻辑载荷，会计入 SDK 窗口的租约不能再与窗口峰值相加。副本缓存另占应用字节。两者都不约束 Worker 自己的副本、slab、页对齐、关联映射、Python 索引和进程 RSS。现场要单独测共享段使用、对象数、PSS 和可回收性。目录删除成功也不保证分配器立即归还物理页。

## 本机实验与选择依据

[48 组 CSV](lab-lease-results.csv) 给出执行顺序、样本、调用次数、时间、窗口和回收情况，以及输入组合、输出和原始摘要的 SHA-256。每组先用 `lab_review.compare` 重算 `steps.jsonl` 的计时和输出，并检查同组指纹。`diagnose=0` 仍保留步骤和 SDK 原生计数，无逐次 Python 探针。空字段表示未测，`read_native_calls` 是 onload 路径的 SDK 原生调用计数，不能直接当作 Worker 收到的 RPC 包数。下面单位为 ms。

### 一次请求内连续 128 步

`long1…3` 为三次重建 B089 集群的本机回放，各轮中三组交换执行顺序、使用独立对象，IPC 共享。整页 strict，`--window-bytes 1347840 --acquire 28 --submit 28`。有缓存时 `--cache-bytes 1198080 --cache-entries 512 --admission-hits 1`，租约另带 `--lease-reserve-bytes 149760`。HS-023 只有两步真实输入，另构造 126 步。全序列 3,556 个访问页次、8,254,256 B 有效选中数据、32 次增量镜像。按完整 128 步计调用和物化，按第 2～128 步计时。表内为三轮各分位数的中位数。

| 整页策略 | 原生读调用 | 物化 B | onload p50 / p95 | 单步 wall p50 | SDK 窗口峰值 B | 窗口外缓存载荷峰值 B |
|---|---:|---:|---:|---:|---:|---:|
| page | 162 | 133,136,640 | 12.455 / 14.451 | 15.913 | 1,048,320 | 0 |
| page-copy | 35 | 2,321,280 | 1.909 / 4.368 | 5.013 | 1,010,880 | 1,160,640 |
| lease | 35 | 2,321,280 | 1.964 / 4.274 | 5.082 | 1,198,080 | 0 |

`lease` 的读调用比 `page` 少 78.4%，onload p50 约降 84.2%。两个缓存策略命中数都是 3,494，剩余 62 页次有的可以合批。`page-copy` 的 p50 略低，本轮没有证据表明持租约一定比自有副本更快。`lease` 的优势在于共享读窗口、避免额外的整页副本，且能复用 SDK 中的 COW 基页。SDK 计费峰值与实际 DRAM 消耗须分开解读。

`checked` 独立诊断轮中，`page / page-copy / lease` 的写阶段 SDK 基页读次数分别为 31 / 31 / 0。首个新页不需要旧基页，之后 31 次可利用仍活跃的 SDK 读组。写回仍要构造新页和提交记录。`wall_ns` 从当步 resolve 前到 attention 完成，**不含**此前的增量写、历史构建和最后的关闭。三轮 `long` 中 32 次增量写累计耗时的中位数约 777 / 763 / 727 ms。判定生命周期收益应逐步相加或直接测请求起止，不能相加不同阶段 p99。

### 页命中率与完全省掉一次 Get 的概率

以下均为单条本机诊断序列，`cap8h1/cap16h1/cap28h1/checked/cap32h2`。`H` 为准入所需访问次数。每轮 128 步，受诊断扰动，只用于验证机制。

| 缓存页上限 / H | 租约命中页次 | 淘汰次数 | onload 调用 | 写阶段基页读 | onload p50 |
|---|---:|---:|---:|---:|---:|
| 8 / 1 | 982 | 69 | 162 | 31 | 10.646 |
| 16 / 1 | 1,872 | 195 | 162 | 31 | 8.568 |
| 28 / 1 | 3,209 | 319 | 162 | 31 | 4.960 |
| 32 / 1 | 3,494 | 0 | 35 | 0 | 1.982 |
| 32 / 2 | 3,464 | 0 | 37 | 31 | 2.036 |

最后用带整批命中计数的代码再次独立运行 `full28/full32`。`lease` 和 `page-copy` 均得到如下结果。计数在缓存查找成功后记录，空批以及失败后要拆分重试的父批不计入分母。实际调用数由 SDK 单独观测，其他负载可能受并发合并、分批上限和重试影响。

| 页预算 | 页命中 | 整批无需从 SDK 取新数据 | onload SDK 调用 | 物化 B |
|---|---:|---:|---:|---:|
| 28 | 3,209 / 3,556 | 0 / 162 | 162 | 12,991,680 |
| 32 | 3,494 / 3,556 | 127 / 162 | 35 | 2,321,280 |

即使页命中达到 90.2%，每个原来的借读批次仍可能残留冷页。28 页这组减少了传输量，调用次数却完全没降。32 页能容纳本轨迹主要工作集，第二次才准入会错过短寿命尾页。`smallbudget` 的 8 页二次准入只命中 881 页次，也没有减少请求数。应分别画页命中率、全热批比例、每批缺页、实际原生请求数和峰值内存曲线。模型层、请求数、热点变化会移动拐点，不能用每请求 32 页作普遍结论。

### 合批、独占连接与精准读取

- `ab1…6` 固定第二步，2 次预热、64 次计时，108 行、28 页。共享与独占按 AB、BA、AB 交错，每种 3 个独立进程。`lab-pairs` 每步 14 次双页 Get，onload p50 的中位数 32.717 → 23.464。`page` 每步 1 次 28 页 Get，12.167 → 11.302。只有同一行内是 IPC 的单变量比较。两行还改变了提交方式和窗口。B089 的 `enable_exclusive_connection` 是实验参数，每 Worker 上限 128 个独占客户端。只给 A reader 配置，核对实际启用，主线不强制使用。
- `retained` 诊断轮的原 Lab `lab-pins` 已将本机原生读压到 48 次，onload p50 为 2.690。`lease` 同轮 35 次、1.979。批宽、提交和实现都发生变化，比较整体方案时须保留这一对照。`exact` 物化 8,254,256 B、162 次，`overlap` 物化 380,768 B、36 次。两者走 standard 的易失对象，完整性和缓存预算不同。工作集超过 A 端可固定内存时优先比较选区缓存和批量精准读取。
- `checked` 中从 B 首读或预置 A 副本时，`lease` 仍为 35 次 onload 调用，分别有 35 次和 34 次超过 3 ms。本机组只有 3 次。多数步骤无 Get 可掩盖冷批成本，不能用热态 p50 声称远端链路已消除长尾。两端都在一台 VM 上，此项没有双机 URMA 或 GPU 性能含义。

### 回收与验证

`--verify-reclaim` 跟踪该次回放自己创建的每个版本，不扫描其它租户。`checked`、`cap*` 及 `full*` 在计时外从读、写两个客户端各抽查首尾两个活对象及其 intent、receipt（6 键），核对非零和页长。关闭后检查页表和待回收列表为空，窗口与缓存占用归零，用 `query_object_sizes` 逐批复核全部 96 个版本的 288 个键，残留为 0。本机组两个客户端指向同一 Worker。`long*` 与 `smallbudget` 仅做关闭后全量检查，CSV 的 `live_sample` 为空。其它未开审计组不作目录回收结论。

通用、B089、主线 Python SDK 三套串行各通过 860 项，另有 630 个子测试，21 项跳过，vLLM 构建版本缺失警告一条。覆盖同页换行、冷热混批、跨私有 scope、重复键、校验失败、并发清理、在途撤销、窗口拆批、未知完成隔离、回收和 4 请求交错写回。真实 Worker 只验 B089，主线缺可执行 Worker。Arm、4090 D、双机 URMA、端口、CUDA 完成及长时间内存压力仍由[现场任务](lab-staged-field.md)验证。

### 对 RH2D 的影响

staged 的 A 端在没有数据缓存或有效租约时仍可能遇到同类等待。required 的冷读绕开 A 的常规 Get，但 B 端 provider 同样可能从本机 Worker 借源页。授权缓存、owner hint 和 ObjectRef 均不能单独保留有效字节。需要先在 B 端对齐 `owner_native_calls`、授权、源缓存、完成和释放，再决定能否采用类似策略。详见[分支与代码对照](lab-rh2d-cache.md)。本轮没有在设备直写路径上延长租约。
