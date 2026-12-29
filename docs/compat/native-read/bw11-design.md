# BW11 设计　精确 READ 的队列供给与源地址布局

[BW9 数据复核](bw11-results.md) · [双端操作](bw11-common.md) · [电侧 DS](bw11-electric.md) · [光侧并发](bw11-optical.md) · [设备计数](bw11-counters.md)

## 目标和交付边界

在 P/D 已交接、读授权有效的条件下，一次 batch 的真实 miss 从 B 的已注册 KV 读到 A 的已注册窗口。第一目标为单次 Client 调用、持续 READ 不做本地或远端控制 RPC，第二目标为 A Worker 代理 READ 一次本机调用。只传有效字节。继续支持 [BW10](bw10-design.md) 的独占有序组尾、AIV 双组、Pull、WRITE 对照。生产 READ 保留每 WR 状态。WRITE 需要远端响应，独立计时，禁止隐式回退。

| 仓库 | 新分支 | 变化 |
|---|---|---|
| onload_tests | `codex/bw11-read`，从 `1fb25e0` 继续 | C4 存储适配、地址轮换、队列控制、证据核对、设备计数和配对复放 |
| yuanrong-datasystem B089 | `codex/bw11-read-b089`，`5a1e86e3a0db6528ef34b979f5cc5565f8d65b27` | 原生行计划、每 SQ 共享额度、小批阈值和地址统计。现场只用此版 |
| yuanrong-datasystem 主线兼容 | `codex/bw11-read-mainline`，`ede7e2bc249ceb618876abfd7ac53640beffb680` | 同一行布局与配置语义，适配主线的 Jetty 借用机制。限开发机验证 |

框架及测试依赖见[固定版本](../pd-snapshot/bw11-checkout.sh)。未变更 vLLM/SGLang 仓库。SGLang 的 `hisparse_datasystem.py::DataSystemCoordinator._c4_storage` 调用共享工厂，受 DeepSeek V4 私有请求、无 P/D、无共享前缀和无映射历史的原有检查约束。vLLM 的当前适配没有对外暴露这些新布局选项。P/D 验证指真实 SDK 配合行回放器和内存桩。不能据此宣称已完成两框架多机推理或改变原生算子。

## 一、从 P/D 数据到单边 READ

```text
P    C4Storage.create(device, mode) → storage.segments, page_bytes, identity
     private_request() → owner.put_extent(role, pages) → entries[role] = (store, ref)
     publish_request(ticket, entries, metadata) → visible manifest
D    claim_request → claim.adopt → reader.prepare_native_reads → claim.ack
     local PageSlice[] + read grants → native row index
     TopK − resident → (request slot, logical row, target)
     acquire_indexed_rows → BuildSorted → Compact → READ spans
     Client → PostNativeReads → B segment
     Worker → local RPC → A Worker.PostNativeReads → B segment
     completion → ReadLease.view + spans → gather_rows → attention → release
```

上述路径区分了准备阶段和使用阶段。`owner` 是调用者本地的请求引用对象。合成回放直接构造页内容，未执行 CUDA 写回或 attention。按既有边界分开初次绑定、续期、失效、写回和回收。READY 之前禁止交付。未确认的在途写入不得覆盖目标窗口。授权失效、错代、部分提交和超时沿原来的失败、排空与隔离路径处理。原生路径不引入独立 owner、额外代理或远端热路径查表。单边 READ 的权限与可见性约束见[原生读设计](pd-index.md)。

| 处理位置 | 输入 | 处理 | 输出与边界 |
|---|---|---|---|
| [C4Storage](../../../hisparse_onload/layout.py) | 原生 64 行，value 平面 576 B/行，scale 平面 8 B/行，原页 37440 B | `native` 保留原页，`interleaved`、`stride640`、`stride1024` 选择 584、640、1024 B 间距。对外标识包含模式与页长 | 物理存储段 `(0,S,576),(576,S,8)`。模式确定后不能按新间距解释旧对象 |
| [写回与 P/D 回放](../pd-snapshot/shared_decode.py) | `rank, page, row` 的确定性 value/scale 标记 | 每 64 页组装 Extent。回放中填充区归零。发布布局 ID 与页字节数，接收侧检查长度、状态、引用释放 | 对象长度分别 2,392,064、2,621,440、4,194,304 B |
| 两版 `common/object_cache/native_row_plan.h` | 逻辑行 `p`、目标序号、布局、授权范围 | `page=p/64, r=p%64`。查 `slices[layer,page]→(key,base)`，`key` 指向授权父对象。使用 `base+r*S`，校验页界，去重，排序，合并相邻区间 | 每个唯一行只要 584 B。仅紧排允许额外 gap 策略和双目的 C4 planes。补齐布局禁读间隙，多个目标仍可引用同一份源 |
| SDK 到算子 | `ReadLease.view`、源相对偏移 `u`、目标行号 `d` | 生成 `(u,dst_value(d),576)` 与 `(u+576,dst_scale(d),8)`，目标仍按原设备布局寻址 | 不改变注意力布局。测试回放的线性目标偏移为 `584*d` 与 `584*d+576`，不等同于设备上的平面偏移 |

| S | 页字节 | 64 页 Extent 字节 | 2²⁴ 行存储 | 相对紧排容量 | 每 8192 唯一行有效 READ |
|---:|---:|---:|---:|---:|---:|
| 584 | 37376 | 2392064 | 9.125 GiB | 基线 | 4784128 B |
| 640 | 40960 | 2621440 | 10 GiB | +9.59% | 4784128 B |
| 1024 | 65536 | 4194304 | 16 GiB | +75.34% | 4784128 B |

只为获得 64 B 对齐就扩大到 1024，可能降低可驻留请求数、增加写入和注册量。优先比较 640，1024 用于估算上界。存储池起址、对象头和切片偏移仍可破坏对齐。启用 TRACE 后按源地址统计实际对齐数量，地址本身不写日志。每个候选都需报告端到端准入、重排、写入、P/D 交接、持续 decode 和回收时间。只有当 `节省的每批时间 × 受益批数` 覆盖新增准备成本且同内存上限下仍改善请求吞吐与尾延迟时才考虑部署。

## 二、控制 SQ 上实际保留的 WR 数

两版配置都由发起进程首次使用时读取，默认 0。更新后重启本任务的发起进程。Client 在 D 进程取配置，代理在 A Worker 取配置。SDK 的 `chain_limit` 回显配置上限，实际链宽看签发日志。协议字段和普通 KV 接口不变。

1. `fast_transport_manager_wrapper.cpp::UrmaReadRanges` 先检验 `DS_NATIVE_READ_CHAIN` 和 `DS_NATIVE_READ_SQ_WR_LIMIT`。令 `W=min(chain,limit)`，limit=0 时取 chain。按授权区间形成 Piece，将同一轨上可聚合的片段装链。`DS_NATIVE_READ_WR_BUDGET` 仍限制单次调用，`PIPELINE` 限链数，JFS/JFC 容量另计。
2. `QueuePolicy::Apply` 在实际 Piece 数不大于 `DS_NATIVE_READ_SERIAL_MAX_PIECES` 且原来有多提交者时，将提交者和 post burst 设为 1 并关闭跨轨并发任务。保留多 SQ 选择、异步 post 和 ready-first 补发。该阈值计 Piece，不计请求、逻辑 miss 或字节。BW10 的 `SQ_MIN_PIECES` 只选择是否进入独立流水，两者作用不同。
3. B089 在已有共享 CQ 额度锁内校验 `used_sq+n ≤ min(SQ硬额度,limit)` 和 `used_cq+n ≤ CQ硬额度`。单 SQ 和选择最轻 SQ 均在一次临界区内记账。限额下按各提交者实际负责的 SQ 数分配深度，重试用同一限额、额度变化序号和剩余期限。旧调用持有的 WR 也计入。失败后只释放可确认的额度，继续回收已接受前缀。没有新增常驻线程、计时器或逐 WR 全局原子。
4. 主线按链借用发送 Jetty，完成后归还。单 SQ 同时只有一条借出的链，限额达到链宽时不再减深。B089 的每队列 256 不可直接套到主线。两版均未让 B 的 WRITE 共享 READ 新策略。
5. 启用任一新选项时每个签发线程首批及随后每 128 个成功批次输出 `URMA_NATIVE_READ_SQ_LIMIT`。TRACE 打开后每批输出并遍历片段，计 `row_wrs/aligned64/aligned1024/cross64k`。仅统计恰为 584 B 的 Piece。较长合并区间、SGE 聚合后硬件 WR 和物理包要单独核算。`peak` 为 B089 软件持有数或主线单链项数。用 [bw11_limits.py](../pd-snapshot/bw11_limits.py) 验证签发端，配合 [bw10_queues.py](../pd-snapshot/bw10_queues.py) 查看队列时序。保持无 TRACE 对照。

## 三、同一负载上测真实地址覆盖和持续供给

[启动矩阵](../pd-snapshot/bw11_cases.py) 按全局行数切成 1/2/4 个独立进程。`q,t,d` 均为每进程 SQ 数、线程数和每 SQ 的软件 WR 额度。`long-2048` 保持 BW9 四流每流 512 行、burst=4、2 SQ、2 线程、每 SQ 深度 512，将 4096 步延至 65536 步。每流 134217728 WR，合计 313532612608 B。连续流只占一个时间样本，逐窗回放仍限 4096 步。限制单进程行数乘 burst 乘步数不超过 2³⁰。协议有新参数握手，两端须同时更新。

- [地址生成](../pd-snapshot/bw11_source.h)使用可逆的 2 的幂槽位置换。为每个已路由 WR 保存目标逻辑行对应的源地址，各 bank 共用 WR 和目的槽。`fixed` 预制一套，`repeat` 在相同数量的地址表中反复读相同源，`rotate` 用等量表读不同源。比较 repeat 和 rotate 可控制地址表访问成本。`HS_SOURCE_OFFSET` 在 0–63 B 改变对齐相位。WQE 模板与轮换不可混用。
- [签发时更新](../pd-snapshot/bw11_banks.h)仅在可以安全复用链和目的槽时替换源地址和代号。计时包含该工作。通常每进程 262144 个地址，即 2 MiB。`span10` 令 262144 槽相隔 40960 B，每进程跨度 10 GiB，有效行仍只有 146 MiB。`full-rotate-s640` 在所有进程合计 2²⁴ 槽，65536 行 × 4 × 64 组遍历 10 GiB 排列的全部有效部分，最多 128 MiB 地址表，固定总注册 16 GiB，按进程分配。`full-repeat` 用等量表重复首组。后者和仅测跨度的实验必须单列。
- B 端报告 `footprint` 的唯一行数、字节数、首尾跨度、OS 页、实际映射页、64 B 线覆盖、起点对齐和跨 64 KiB 行数。`plan_pages` 仍表示首组。计时后逐组重新污染目标、核验内容和保护区，按 `bank_validation_steps` 校验完整性。总验证时间包含这些复验，带宽窗口不含。额外验数无法发现每一次相同数据的瞬态错误，需另跑变化输入 checked。
- `HS_REFILL_POSTS` 限制共享线程每次访问一条 SQ 连续发多少链。仅在普通调度、线程少于 SQ、一次一个门铃组时启用，要求不截断有序通知组。`refill_limit_hits` 和 `peak_turn_posts` 用于确认生效。配置 0 保留旧调度。逐 WR / 组尾、AIV / Pull、固定总线程或固定每进程配置分开对照。
- `--stats` 的 `retire_ns_wr` 在各 SQ 自首次签发流程开始后，按总完成量约十六等分留存实际观察时刻和累计已回收 WR。复用轮询时间，同一次轮询跨越多个分位时合并。相邻点的 ΔWR/Δns 能区分起步快、后半段退化和少数 SQ 掉速。组尾按已确认前缀折算，不能反推单 WR 硬件完成时间。各 SQ 时钟起点不同，只有同机外包时钟可用于总速率。

## 四、开发机核验

验证采用低优先级、单编译任务和有限 CPU。使用两版源码的实际行计划及 SDK，URMA 资源、远端存储和设备完成用桩替代。本机没有 UB 卡、GPU 或 NPU。未执行 DS 集群、10 GiB 实传、硬件异常、PMCG、perf SPE 或模型推理。

- B089 / 主线 C++ 行计划各 27 项，稠密与基数排序共同开、关各一次。读取计划 85 / 78 项。真实 TBB 与模拟传输的会话各 40 项。单核与双核各重复 100 次共享额度、截止和补发，两版共 400 轮。B089 另两项额度用例各 100 次。AArch64 UB 相关翻译单元语法检查 5 项、无 UB 检查 2 项。
- 两种 UMDK 前端交叉编译 AArch64 探针。双进程共享内存与 socketpair 测 base、AIV、Pull、两端参数冲突。ASan/UBSan 运行 20 项。两版 SDK 各 214 项回归。工厂各 2 项测试，内存 pybind 桩按两版 × 两模式 × 四布局 × 两种 planes 设置执行 32 组，验证原序还原、重复行、尾页与回收。大配置只在开发机验参和生成计划。

```bash
# DS 为对应源码树，OUT 为新建的临时目录。先准备 gtest 和匹配的本地 SDK。
c++ -std=c++17 -O1 -pthread -I"$DS/src" "$DS/tests/ut/worker/object_cache/native_row_plan_test.cpp" -lgtest_main -lgtest -o "$OUT/rows"
c++ -std=c++17 -O0 -pthread -I"$DS/src" "$DS/tests/ut/common/rdma/native_read_plan_test.cpp" -lgtest_main -lgtest -o "$OUT/plan"
for mode in 0 1; do DS_NATIVE_READ_DENSE_PLAN=$mode DS_NATIVE_READ_RADIX_SORT=$mode "$OUT/rows"; done
"$OUT/plan"
cd "$ONLOAD"
python3 -B -m unittest onload_tests.test_c4_storage
cd "$ONLOAD/docs/compat/pd-snapshot"
bash build_urma_tail_probe.sh "$UMDK_PROBE_SRC" "$OUT/probe"
export HS_BW11_TEST_BIN="$OUT/probe/sparse_test" HS_BW10_TEST_BIN="$OUT/probe/sparse_test"
HS_BW10_SWEEP=1 python3 -B -m unittest discover -p 'test_*.py'
for p in 0 1; do DS_NATIVE_READ_C4_PLANES=$p python3 -B verify_c4_layout.py "$DS" --binding-dir "$BINDING_DIR"; done
```

`PYTHONPATH` 需包含匹配的 DS SDK、hisparse-lab/scripts、onload_tests。`BINDING_DIR` 为同一 DS 的 `measure_rows_cpu.build` 产物，无现成桩可移除 `--binding-dir` 现场构建。两环境执行顺序和退出判据见本页首部链接。
