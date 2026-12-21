# R9 现场归档复核 · 哪些开销决定层时延和批间隔

现场报告对应 [onload_tests a529585](https://github.com/bitianyuan123/onload_tests/tree/a529585828d3bffabb5565ed18ec1f63f1c769e8)，另有现场 provider 和计数修复。下文以归档中的结果为准。只保留合成工作负载、聚合计数与可复算过程。[最新现场任务](r9-pull-field.md) 单独规定下一轮代码版本与步骤。

**调优应先分开两个目标。** 要缩短稳态换入，需要减少小请求的同步取数次数和热行提交成本。要缩短解码批 p99，需要优先处理同步封页。归档的五路回放中，三个 DataSystem 模式各三轮累计最慢的 720 个批间隔，全都落在整页写满的步骤。两类瓶颈可以同时存在。

## 1. 用 token 时间戳定位批 p99

在 `five-path/five-path-runs.ndjson`、`holdout/hold{0,2}-runs.ndjson` 中，单轮有 64 个请求、每请求 80 步、每步 4 层，最大活跃和批大小均为 4。初始 512 行，页含 16 行，预热 8 步。4 个同步请求共用一次发出时间。每轮 4,544 个稳态逐请求间隔只对应 1,136 个不同批间隔。按同批次的起点、终点和步骤去重，核对 `same_batch.samples/tokens/elapsed_ns`。第 16、32、48、64、80 步写满尾页。共有 80 个封页间隔和 1,056 个普通间隔。

下表对每轮分别计算分位数，再取三轮中位数。单位 ms。最后两列按每轮分别选出最慢 12 个（向上取整的 1%）和最慢 80 个区间后累计。两种本地对照按同样的步骤分组，它们没有 DataSystem 封页。

| 组别 | 普通步 p50 | 普通步 p99 | 页边界 p50 | 最慢 36 个中页边界数 | 最慢 240 个中页边界数 |
|---|---:|---:|---:|---:|---:|
| 五路 HBM | 2.269 | 2.316 | 2.278 | 6 | 23 |
| 五路 pinned | 2.108 | 2.157 | 2.112 | 4 | 28 |
| 五路 ds-local | 31.908 | 35.084 | 98.152 | 36 | 240 |
| 五路 staged | 143.446 | 170.661 | 436.816 | 36 | 240 |
| 五路 required | 83.215 | 91.396 | 379.641 | 36 | 240 |
| 保留集 P0 staged | 34.028 | 53.514 | 332.293 | 36 | 240 |
| 保留集 P0 required | 82.141 | 90.428 | 381.322 | 36 | 240 |
| 保留集 P2 staged | 145.735 | 174.628 | 440.989 | 33 | 237 |
| 保留集 P2 required | 83.288 | 93.182 | 373.232 | 36 | 240 |

五路回放的每请求每层平均 HBM 缺行数，普通步 5.010，封页步 4.949。保留集分别为 5.010 和 5.080。`miss_histogram_by_step` 仅支持按步聚合，无法把某个异常区间精确对应到一次完整 top-k。保留集 P2 staged 仍有 3 个普通间隔进入最慢 240 个，最长 508.07 ms。需要新一轮的逐层事件、线程调度与 GPU 时间线解释。

[追加流程](https://github.com/bitianyuan123/onload_tests/blob/a529585/onload_tests/growing_replay.py)在每层 attention 后调用 `_pool_append`。每次写满时会提交同一批中的 4 个对象，4 层共 16 页。每轮 20,480 次新增行写入，19,200 次尾页更新，1,280 页提交，无未封存字节。远端 staged 的层级普通写回 p50 为 0.63 ms，封页写回为 74.54 ms。required 分别为 0.67 和 74.64 ms。四层累积的额外写回与上表约 295 ms 的间隔增量相符。两个远端模式的 decode 提交累计分别为 23.48 和 23.55 s，其中写元数据分别为 18.35 和 18.43 s。以上为相互包含的时间。报告的 `seal_poll_ns=0`，策略未启用异步封页。

**验证优先级。** 对同一条轨迹先固定读策略做同步与异步封页对照，再固定写策略比较读取。原来的 64 KiB 尾页池只能放下活跃请求的 16 页。对 4 KiB 页、深度 16 的 required，按 [矩阵准入检查](../../onload_tests/residency_matrix.py) 至少准备 `4096 × (4 × 4 + 16) = 131072 B` 尾页空间。对照组也配置相同预算。观察 `seal_submitted/confirmed/inline/peak`、`seal_wait_ns`、`seal_poll_ns`、`seal_release_ns`、提交失败与未封页计数。验证队列满、立即复读、回执丢失、退役和退出排空。若延迟转移到最后一次请求释放，须在整轮吞吐、完成时间和排空成本中报告。每臂配置不同的试验使用 `--group strategy`。

## 2. 五路对照与生命周期

从 `r1–r3` 非校验轮复算。整轮为 `generated_tokens / replay.wall_s`，包含历史建立和请求释放，进程结束时的额外清理有单独计时。稳态活跃为排除每请求前 8 步后，按批活跃执行时间计算的吞吐。换入 p99 取每轮 4,608 个稳态批层，批间隔 p99 取 1,136 个不同批间隔。CPU 是 A 端回放进程累计成本，未计 B 端及独立 Worker。

| 模式 | 整轮 token/s | 稳态活跃 token/s | 整轮 CPU ms/token | 换入 p99 ms | 批间隔 p99 ms |
|---|---:|---:|---:|---:|---:|
| HBM | 1497.26 | 1777.27 | 0.667 | 0 | 2.317 |
| pinned | 1640.19 | 1914.28 | 0.609 | 0.110 | 2.159 |
| ds-local | 66.29 | 109.63 | 8.472 | 8.275 | 104.584 |
| staged P2 | 16.84 | 24.36 | 11.187 | 49.336 | 454.910 |
| required P2 | 22.59 | 38.52 | 8.547 | 23.352 | 390.593 |

- 该组使用线性 FP16 KV、2 头、每头 32 维、每行 256 B、top-k 8、HBM 热槽 16，初始每请求仅 512 KiB。三个 DataSystem 路径 `host_cache_bytes=0`，不包含新行缓存。三轮所用轨迹和批调度在同一组内一致。检查轮验证内容，计时轮关闭逐项校验。
- [全 HBM](https://github.com/bitianyuan123/onload_tests/blob/a529585/onload_tests/resident_kv.py)在模拟 attention 中索引完整历史。pinned 用 vLLM 原生 gather 填热槽，再索引热槽。两者层级 attention p50 为 0.308 和 0.202 ms。这里的 pinned 整轮速度高于 HBM，不能推导出主存快于显存，也不能推算真实模型 TTFT 或 TPOT。
- 每轮 staged 历史发布累计 88.93 s，其中元数据 60.63 s。required 为 90.83 和 61.74 s。两端活跃 decode 分别为 209.53 和 130.25 s，换入累计 179.89 和 100.16 s。历史发布发生在准入阶段，不能将其分摊时间记为每步读取元数据开销。
- ds-local 换入累计 35.11 s，`acquire_ns` 为 22.53 s，包含 49,467 次 native 调用共 15.65 s。另有提交 9.97 s。本地已有副本仍有取数和组装成本，可先对比跨请求批读、受限的本地租约复用和映射复用。每次 SDK 调用的时间无法直接解释成一次网络 RPC。

## 3. 保留集揭示整页与精准读取的取舍

两组均用 seed 93143，轨迹和批次相同。P0 为整页，P2 为自动稀疏。P2 的固定成本和区间成本均设为 0，最大 8 段、65% 页字节。表中为三轮中位数。累计时间包含预热，层 p99 排除预热。

| 路线 | 物化 B | 读取调用计数 | 换入累计 s | 层换入 p99 ms | 稳态活跃 token/s | A 侧读后采样副本 |
|---|---:|---:|---:|---:|---:|---:|
| staged P0 | 237,084,672 | 20,478 | 40.920 | 15.256 | 71.985 | 1024 / 1024 |
| staged P2 | 26,450,688 | 49,502 | 183.894 | 49.912 | 23.907 | 0 / 1024 |
| required P0 | 237,084,672 | 57,882 | 98.682 | 22.919 | 38.910 | 0 / 1024 |
| required P2 | 26,450,688 | 57,882 | 100.536 | 23.563 | 38.594 | 0 / 1024 |

staged 取 `data.sdk.read_native_calls`，required 取 `data.rail_profile.rail_0.owner_native_calls`。两者属于不同接口。required 物化指 B 侧 provider 报出的请求视图字节，无法覆盖其整对象校验读流量。采样副本指 `consumer_replica_pages_after_read / post_read_checked_pages`，三轮相同。[回放代码](https://github.com/bitianyuan123/onload_tests/blob/a529585/onload_tests/replay_kv.py)每个请求跟踪最先收集的至多 16 个对象。该采样不能代表整个 A 端工作集的命中率。

### staged

P2 物化压缩约 8.96 倍，但客户端调用次数增至 2.42 倍。累计 `read_native_ns` 从 25.33 s 增至 163.75 s，约每调用 1.24 和 3.31 ms。P2 的 `read_checksum_ns` 仅 0.876 s，`sparse_copy_ns` 仅 0.024 s，其余提交和排空应分开分析。这一轮最大的代价出现在 SDK 取数区间内。P0 有本机副本，P2 采样未发现，不能用二者之差估计单独一个稀疏 API 的固定成本，也不能将 237 MB 物化量当作同等的过线字节。

旧现场手册指定的 B089 [KVClient.read_intervals](https://github.com/bitianyuan123/yuanrong-datasystem/blob/e902c0662bca5673f7ef0d0f592a4282e6860c89/python/yr/datasystem/kv_client.py#L682)默认把重复 key 的第 n 段分到第 n 轮。P2 未启用原生 packed，同一轮报告 94,327 个区间、49,502 次 native 调用和 20,478 次 staged 批获取。[SDK 计时](https://github.com/bitianyuan123/yuanrong-datasystem/blob/e902c0662bca5673f7ef0d0f592a4282e6860c89/python/yr/datasystem/hisparse.py#L2194)包围 `read_intervals`，包含 Python 调度与绑定，未细分 Worker 请求、网络、传输、队列和内部重试。先逐项验证跨请求聚合、原生 packed 多区间、单区间策略，再测预绑定单边 READ。对不同策略固定本机 DRAM 预算，分别测允许/禁止副本和超出工作集容量的轨迹。

### required

两组都是 20,478 个 owner 批。每轮 `read_owner_batch_ns` 为 93.97 / 96.00 s，`owner_resolve_ns` 仅 0.259 / 0.268 s。这里的 resolve 是 [owner 端按身份查找与准入复核](https://github.com/bitianyuan123/onload_tests/blob/a529585/hisparse_onload/registered_transport.py)，调用次数不能证明存在相同数量的远程目录访问。P0/P2 的 `owner_checksum_ns` 为 0.637 / 16.991 s，`owner_native_ns` 均为 0。归档仅提供现场 provider 片段，整对象 acquire 后切片，缺乏完整计时边界。只能认定该 provider 汇总桶有明显变化，无法把全部差异归给 SHA-256。下一轮拆分 B 端本地取数、校验、切片、注册、排队、post 和完成，分别标出生产者与消费者的 CPU。以同样完整性模式比较 B 端租约复用与 A 主动 READ。

## 4. 纯换入和 C4 筛选

### 小批量纯换入

`formal/formal-results.ndjson` 是 [portable_onload_probe](https://github.com/bitianyuan123/onload_tests/blob/a529585/onload_tests/portable_onload_probe.py) 的六组结果。各 50 步预热和 2,000 步计时，4 个唯一对象、每对象 2 个消费者、每消费者 3 行、行宽 576 B。有重叠的源行去重后 9,216 B，消费者合计 13,824 B。三组输出摘要分别匹配。hot、mixed、cold 表示索引模式，`all_hit_unchanged` 仅检查额外一次 `gather([])` 无副作用。三组的热模式仍每步访问数据源。

| 计时组 | wall p50 ms | wall p99 ms | 调用线程 CPU p50 ms | wall 最大值 ms |
|---|---:|---:|---:|---:|
| staged hot / mixed / cold | 6.284 / 6.305 / 6.294 | 6.448 / 6.504 / 6.437 | 2.620 / 2.559 / 2.579 | 47.16 / 46.55 / 46.97 |
| required hot / mixed / cold | 8.204 / 8.322 / 8.150 | 8.701 / 8.851 / 8.801 | 1.540 / 1.552 / 1.543 | 11.74 / 10.57 / 10.15 |

- staged hot 每步平均 acquire 4.347 ms，其中一次 native 批获取四个键 3.802 ms。提交 1.596 ms，排空与释放 0.137 ms。三组线程 CPU 最大值 42.8–43.4 ms，现有归档没有保留同一步的 wall 与 CPU 对应关系。需要保存每组极端慢步的序号、调度和关联调用，避免只根据 p99/p50 判断。
- required hot 每步一个 owner 批平均 7.570 ms。B 端计数为 8 次身份查找、4 次 native、0 租约命中，记录 12,288 B 物化、13,824 B 完成、24 条 WR、24 个 SGE、4 次 post、4 个 CQ 批。每条 WR 平均 576 B。实际物化 / 唯一源为 1.33，目标完成 / 唯一源为 1.50。后者有 fanout 复制。现场将对齐后的计划也计入 raw，不能据此把 1.33 写成 1.0。正式组早于 provider 校验字节归类修复，其 exact/verified 分类也不能与后续修复组混用。
- 两臂在 A 侧每轮准入各一次 resolve，计时区间内 SDK 的 `resolve_calls` 为 0。required 用 B WRITE，仍有远端批请求。物理口流量、A 主动读取 GPU 和链路带宽上限都无法从该组推出。

### C4 的取数与提交

`perf-screen/c4-sweep.log` 的 46 条均为单轮探索，4 步预热、32 步计时。每步 28 页、108 行、63,072 B，行宽 584 B，完整页 37,440 B。以下按原始 `order` 配对。只有固定布局且其余配置一致的行适合做单项对照。

| order | 模式 | 跨请求批读 | 获取 / 提交页上限 | 缓存预算 B | 每步 native 调用 | wall p50 ms |
|---:|---|---|---|---:|---:|---:|
| 25 | fixed exact | 关 | 28 / 2 | 0 | 28 | 97.494 |
| 17 | fixed exact | 开 | 28 / 2 | 0 | 1 | 18.119 |
| 7 | fixed exact | 开 | 28 / 28 | 0 | 1 | 17.169 |
| 15 | fixed exact | 开 | 28 / 2 | 63,072 | 0 | 9.646 |
| 26 | shift exact | 开 | 28 / 2 | 63,072 | 1 | 18.442 |
| 35 | switch exact | 开 | 28 / 2 | 63,072 | 0.5 | 9.651 |
| 27 | switch exact | 开 | 28 / 2 | 126,144 | 0 | 9.643 |

order 15 命中此前保存的完整范围计划，32 批全部命中。每步 `gather_submit_ns` 平均 7.041 ms，acquire 2.021 ms（含缓存查找 0.255 ms），线程 CPU 中位 9.627 ms。`packed_gpu_confirmed=false`。此时应优先测量验证、地址装配和提交次数。该计时桶包含主机操作，缺少 CUDA 事件时不能认定是 H2D 时间。order 35 只有 16 批全命中，与 order 27 的 p50 却接近。order 26 即便增至 1,048,320 B（order 34）仍为 0 批全中。用相同轨迹验证行级重用、对齐成本与分平面布局，区分历史的整段缓存和新行池。

## 5. 能力边界与验收顺序

- `capacity/cap-r9h-*` 的校验轮和计时轮共四个 job 成功。单请求、1 个活跃会话、65,536 行、40 层、每行 4,096 B，初始 10 GiB。发布 10,240 页，计时轮历史发布 staged / required 为 162.37 / 163.82 s，换入 11.35 / 9.35 s。每臂仅一轮、12 步、400 个稳态批层、9 个批间隔。`EXPLORATORY_ONLY` 表明容量闭环成立，高并发、吞吐与 p99 尚未验收。
- `udma5-retest` 的官方双向小消息试验和修正设备选择后的集成短测，撤销早先的端口故障判定。客户端要显式固定 `DS_UB_DEV_NAME`，Worker 重启后重查 placement，重建服务后以目标 rail 集合作为首个会话并核对读策略和完整性。双口 required 的 16 步中只有 `rail_1` 有上报（384 WR、221,184 B），`rail_0` 为空。staged 的 rails 为空。探针写入的 `physical_transport_verified=false` 表明它没有物理证明能力。按独立端口计数、双方 WR/CQE、链路字节差分和回退证据才能判断实际双口分流与收益。
- 历史代码之后，R9 才引入主存与设备主动 READ 接线、行级缓存、C++ 计划与冷热重叠。当前归档没有这些能力的真机结果。Lab 的跨机 arena READ 先复制到注册源池，不能替代 R9 直接借用 DataSystem 原池的证明。参考 [Lab 与 R9 对照](https://github.com/bitianyuan123/onload_tests/blob/a2d881a/docs/compat/lab-r9-read-parity.md)。
- 首测保留旧策略原配置与新代码关闭优化的对照。再分别验证跨请求批读、packed、多层突发封页、A 主存直填、GPU 读写方向、全热与混合提交、同命中率下集中和分散缺失。每项必须核查实际启用、DRAM 峰值、退役、异常隔离与排空，最终复测不参与调参的轨迹。相同固定成本下比较每批唯一源行、连续区间、整批全中率、WR、SGE、提交和等待，不能按行命中率单独决策。
- 本档无配对的 perf、SPE、BPF、ftrace 或 CUDA 逐步事件，也没有真实模型请求。不能指定某条 futex、某个 Python 函数、某一物理口或 GPU 内核是旧测试中未分解的剩余成本。

## 6. 本地复算

在仓库根目录将 `R9_ARCHIVE` 设为包含 `formal/`、`five-path/`、`holdout/`、`capacity/` 的归档目录绝对路径。无需 GPU 或 DataSystem。工具仅输出聚合字段，输入按命令行顺序编号。支持未聚合的计时轮 JSON 及归档 NDJSON。

```bash
python3 -BS tools/r9_batch_tail.py "$R9_ARCHIVE"/five-path/*.ndjson \
  "$R9_ARCHIVE"/holdout/*.ndjson "$R9_ARCHIVE"/capacity/*.ndjson
python3 -BS tools/r9_batch_tail.py "$NEW_MATRIX"/r[0-9]*-*.json
```

[批间隔工具](../../tools/r9_batch_tail.py)对 29 个计时轮逐轮通过批计数、累计时长与原报告分位数复核。它只接受有同步完整批和增长历史的回放。轮转和不同步准入需要额外的逐批事件。样本少于 1,000 时不输出 p99。若截止值有并列，输出边界步数量上下界。边界是写满页的计划步骤。异步封页可能把排队与等待移到后续步骤，仍要另看排队和确认时间。

以下在内存中将聚合记录还原为旧评审器所需的读接口。临时目录仅存放旧代码。已复算五路和两套保留集的 `summary`、`recheck`，以及容量 `summary`，与归档逐字段一致。该过程复核逻辑身份与统计值，不能补回现场二进制和物理链路证据。

```bash
python3 -BS - <<'PY'
import subprocess, tempfile, sys
from pathlib import Path
temp = tempfile.TemporaryDirectory()
source = str(Path(temp.name) / "audit.zip")
subprocess.run(["git", "archive", "--format=zip", "-o", source, "a529585", "onload_tests"], check=True)
sys.path.insert(0, source)
import json, os
from types import SimpleNamespace
from onload_tests.residency_matched import review

class Group(dict):
    def __truediv__(self, name):
        return SimpleNamespace(read_bytes=lambda: json.dumps(self[name], allow_nan=False).encode())

root = Path(os.environ["R9_ARCHIVE"])
for name in ("five-path/", "holdout/hold0", "holdout/hold2", "capacity/"):
    data = Group()
    for line in next(root.glob(name + "*.ndjson")).read_bytes().splitlines():
        record = json.loads(line)
        key = Path(record["file"]).name
        assert key not in data
        data[key] = record["result"]
    summary = review(data)
    if name == "capacity/":
        assert summary == json.loads((root / "capacity/cap-r9h-summary.json").read_bytes())
    else:
        for suffix in (".summary", ".recheck"):
            assert summary == next(v for k, v in data.items() if k.endswith(suffix))
    print(name, summary["status"], summary["exclusions"])
PY
```
