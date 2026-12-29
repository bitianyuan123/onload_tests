# BW17 · 原生 READ 的 SDK 行计划

## 验证范围

本轮先压缩单个 D 客户端在发出第一条 URMA READ 之前的 CPU 时间。现有页授权、远端地址、传输区间、合并顺序、CQE 语义和 GPU 搬移不变。每次请求仍在域锁内核对授权、有效行掩码和切片是否存活。通过后固定独立的读授权，离开域锁再生成读取计划。相同对象的多份授权可共享传输区间，各自仍要保活和释放。

本地基准仅执行下图中从 Select 至 ValidReadPlan 的 C++ 代码，包含主机上的数据结构分配。Python 转换、预加载、物理绑定、对象键合法性检查、窗口分配、DMA、GPU 和最终析构均未计入。结果可用于判断 CPU 路径是否值得现场复验，不能换算成网络带宽或 TPOT。

```text
[slot, source, target] × n
    │ Select
    ▼
Selection.pages + Selection.items
    │ Indexed::Snapshot  校验 live/mask，增加 grant 与 scope 活动计数
    ▼
Grant[] + Slice[]   ── FlatParents ──► 唯一对象键、长度、改写后的 Slice[]
    │ Build / BuildSorted
    ├── 已按物理父项和偏移排序，单层线性目的 ── DirectJoined
    ├── 其他精确交错源 ── 排序或跳过排序 ── CompactJoined
    └── 其他布局、宽索引或允许补间隙 ── 通用合并
    ▼
Plan.keys / spans / ranges / sizes
    │ ValidReadPlan  检查完整键、各对象区间与累计字节
    ▼
进入原有 Client 直读或 A Worker 代理路径
```

## 选择和回滚

仅在 D 进程启动前设置 `DS_NATIVE_READ_FAST_ROWS=1`。默认关闭，设为 0 或清除后重启客户端即可回滚。SDK 首次命中后仅一次打印 `[URMA_NATIVE_FAST_ROWS] indexed=1 joined=1 keys=… ranges=… pid=… ordered=…`。indexed 表示扁平父项去重，joined 表示专用 584 B 合并，ordered 表示单层有序直出。实际值与首个调用的布局、顺序和策略有关。一次打印不能证明所有后续批次的分支。现场应保留实际进程标识匹配、区间数、字节、WR 和故障检查。

- `src/datasystem/common/object_cache/native_row_index.h` 中的只读 Grant 在创建时缓存对象键的进程内哈希。FlatParents 用与请求一起释放的 16 位序号表查重，碰撞后仍比较完整键。每个 Grant 最多增加一个 size_t，快照中的指针身份校验未改。仅在不同 Grant 指向相同对象时才创建重映射向量，长度不一致立即报错。去重和校验仍为平均 O(n)，保持原有 10,000 项上限，不共享可变缓存，无新增线程或锁。
- `native_row_plan.h` 的 PageGrid 在目的位置严格递增时省略重复目的查找，即使源页跨度大于稠密表的配置上限。ValidReadPlan 也使用有界序号表，仍拒绝重复键、重叠、越界和总量不合。没有持久格式或协议修改。
- 原有 C4 页内顺序可减少重复地址翻译，BW17 保持原有物理父项顺序和读取区间。对 584/640/1024 B 交错源，数据均为 576 B value 加 8 B scale，重复源共用字节并保留各个目的映射。单对象至多 256 段。整批目的 span 超过 16,384、非支持布局及补间隙策略按原有宽索引或通用合并处理。
- 已按页排序的单层线性输出在开启 `DS_NATIVE_READ_DENSE_PLAN=1` 后可跳过临时 PackedPiece 向量和第二次散写。源码先检查切片按父项、物理偏移严格递增，页序和行序非递减。别名、乱序、切片反转均可退回普通排序。8,192 行最多省去 64 KiB 的临时向量。分离平面目的仍走原有 ScatterC4。未引入以某一台测试机器的批大小为界的固定阈值。
- `DS_NATIVE_READ_ROW_SORT` 与 FAST_ROWS 可独立配置。要测排序收益时需要真实乱序数据。已排序工作负载不会触发行排序标记。无须为此打开跨间隙读取或减少 CQE。

## 本地配对数据

4 vCPU x86_64 云机，GCC 14.2.0，单线程固定 CPU 1。以同一个二进制跑两组独立 ABBA，A 为关闭、B 为开启。每个进程每个形状预热 16 次、计时 256 次。每轮按最近秩取 p50、p99，再对同一臂的四个轮次取中位数。未池化各轮百分位。每个形状校验八轮对象键、读取区间和目的映射的全轨迹校验值一致。各臂还核对实际执行分支和传输字节。

每个请求的源表有 2,048 个逻辑页，64 页一个 Extent，源为紧凑交错 C4。各请求每层有独立的域内 Scope。行号按固定跨距生成。sorted=1 在计时外预先按请求和逻辑源地址排序，且保持原来的 GPU 目的行号。该组用于研究本来就有序的输入，不能据此建议在在线路径中无条件新增排序。4×64 指 4 个请求、每个 64 行。不含真实 GPU 和网络。

| 输入 | B089 p50 µs | B089 p99 µs | 主线 p50 µs | 主线 p99 µs |
|---|---:|---:|---:|---:|
| 散读 1×200 | 16.18 → 10.58 | 18.53 → 13.77 | 16.10 → 10.43 | 21.42 → 13.29 |
| 散读 4×64 | 38.66 → 21.99 | 43.50 → 23.89 | 38.69 → 22.04 | 47.34 → 25.46 |
| 散读 16×200 | 214.64 → 153.87 | 262.10 → 182.57 | 214.42 → 154.92 | 294.54 → 221.97 |
| 散读 64×128 | 920.89 → 600.09 | 1264.72 → 761.72 | 920.96 → 605.40 | 1054.40 → 681.52 |
| 散读 1×8192 | 309.00 → 186.11 | 388.95 → 207.36 | 307.84 → 185.03 | 366.11 → 238.26 |
| 有序 1×8192 | 160.83 → 140.88 | 223.52 → 217.42 | 160.81 → 140.80 | 181.53 → 160.07 |

B089 散读 4×64 中，去重阶段中位数从 11.44 降至 4.62 µs，准入检查从 10.95 降至 3.82 µs。快照约为 4.15 和 4.17 µs。主收益来自减少重复元数据处理。散读总时延的 p50、p99 在两版五档中都在两组内下降。不是所有有序档都可重复获益。B089 有序 1×8192 和 64×128 的 p50、p99 各只赢一组，主线有序 1×8192 的 p99 也只赢一组，需保留对应反例。云机存在调度和频率影响，暂不开启默认值。各阶段的中位数不可直接相加，build 已包含排序和合并。有序直出的 merge 包括首次写入 spans，普通 merge 只回写已建 spans 的偏移。

[原始 B089 轮次](bw17-rows/b089.csv) · [原始主线轮次](bw17-rows/mainline.csv) · [B089 汇总](bw17-rows/b089-summary.csv) · [主线汇总](bw17-rows/mainline-summary.csv)

## 复现方式

使用同轮版本清单中的 onload_tests 和对应 DataSystem 源码。两版测量时的 `native_row_index.h`、`native_row_plan.h` 字节一致。以下命令在空目录中执行，设置 DS 为本地源码根目录，PD 为 onload_tests 下 `docs/compat/pd-snapshot` 绝对路径。现场仅需 B089。每个序号都用新进程读取开关。

```bash
set -euo pipefail
sha256sum "$DS"/src/datasystem/common/object_cache/native_row_{index,plan}.h "$PD"/bw17_row_bench.cpp
g++ -std=c++17 -O3 -g0 -Wall -Wextra -Werror -pthread -I"$DS/src" "$PD/bw17_row_bench.cpp" -o bench
export DS_NATIVE_READ_DENSE_PLAN=1 DS_NATIVE_READ_RADIX_SORT=1 DS_NATIVE_READ_ROW_SORT=1
export DS_NATIVE_READ_C4_PLANES=0
i=0
for flag in 0 1 1 0 0 1 1 0
do
    i=$((i+1))
    DS_NATIVE_READ_FAST_ROWS="$flag" taskset -c "${CPU:?select one idle physical CPU}" ./bench >"run-$i.csv"
done
python3 -B "$PD/bw17_row_compare.py" run-{1..8}.csv --combine rounds.csv >summary.csv
python3 -B "$PD/bw17_row_compare.py" rounds.csv | cmp - summary.csv
```

对归档复算时，将 rounds.csv 换为上述任一原始轮次文件。脚本检查 ABBA 次序、形状、每轮样本数和计划校验值一致性。已单独验证缺失、重复、错臂、无效轮次及校验值被篡改时拒绝。

| 源文件 | 本地测量时的 SHA-256 |
|---|---|
| native_row_index.h | `6bcc08a7e5ae01655d4effaf31da1220dd11262a01e7ad44f517349bb461bef7` |
| native_row_plan.h | `80b81a473651ae7ddf971c1bb523fd21fed3607ed387cf18250b1dac50321b3a` |
| bw17_row_bench.cpp | `18f5f9493b0459f4b7b7444c908008f10464d975e950d41710d0f29345208921` |

测试使用 `g++ -Isrc -std=c++17 -O1 -g0 -pthread tests/ut/worker/object_cache/native_row_plan_test.cpp -lgtest_main -lgtest -o row-ut`。B089 和主线各运行 31 项 × 8 个进程配置。FAST_ROWS 各为 0/1 时分别取 dense/radix/row_sort 全关、全开、全开并启用 C4_PLANES。另在 FAST_ROWS=1 下各跑 110、011 且关闭 C4_PLANES。全部通过。新增用例覆盖别名、重复行、相反物理映射、单对象区间上限、冲突对象长度和异常后的授权释放。原有间隙测试曾在 C4_PLANES=1 且未实际补读时按单平面计算期望地址，关闭 FAST_ROWS 可复现，现已分别按双平面和线性布局校验。两版 object_client_impl.cpp 通过带 USE_URMA 的 AArch64 交叉语法检查，未在此机运行物理传输。
