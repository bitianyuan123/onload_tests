# R6　不可变 KV 分片的定位、区间读取和跨后端复用

[现场任务](residency-r6-field.md) · [开发机逐轮结果](r6-local-results.jsonl) · [双 worker 验收](r6-worker-probe.md) · [Mooncake 实现](mooncake-store.md) · [跨栈源码对照](hisparse-ascend-survey.md) · [页契约](portable-page-schema.md)

## 1　需求、证据和决策

长上下文持续 decode 时，整页提升会让 A 的常驻主存随访问过的冷页增加。希望在同一分片上连续取少量行，复用位置，控制 A 的主存，保持共享前缀、写时复制和释放顺序。B 承担池化存储，A 带加速器。一次完整页能在后续几十步反复命中时，提升仍可作为有预算的独立对照。

**先分开定价三个成本。** 业务清单决定对象身份，worker 目录决定去哪里找，传输轮数决定为多少批小数据付出排队和完成开销。R4 的 56 次运行中，运行 4 的 staged 有 4,295 次原生读取、9,114 键，冷物化放大 13.85 倍。运行 22 的 required 换入占活跃 decode 的 93.87%。这些计时没有分离目录、B 上权限检查和排队。R5 证明重叠请求的活动清单可将清单 GET 键数从 16 降到 4，后续 decode 仍会发生物理读。详见 [R5 实测和口径](residency-r5-metadata.md)。

| 本轮决策 | 已取得的证据 | 使用条件 |
|---|---|---|
| 在 A 的 worker 试用有界 owner 位置提示，默认关闭 | B089 同键 8 次区间读，QueryMeta 日志事件从 8 减至 1，B 仍拉取 8 次。局部读后 A 无完整副本。位置提示单独的 p99 收益不稳定 | 固定写 owner，可信、不可变、版本可验的内存对象。先校准再决定开启 |
| 优先测减少同键分轮 | 对相同的 12 个选中块，合并短间隙使 3 轮变 1 轮。开发机开启和关闭提示的各三对试验中，六对 p99 全部下降 | 每批多请求 4,608 B。按现场负载、带宽和 CPU 校准，避免全局固定 576 B |
| 用原生多段目标和快照接入 Mooncake | 两版 SDK 各三组独立 CPU/TCP 回放，36 行、共享准入和私有 CoW 输出一致 | 独立内存池、staged、受控回收。未验证设备直通或跨机故障恢复 |
| 统一逻辑页身份和缺行语义 | PageSchema 绑定已接入 Mooncake 探针，CPU 测过 C8、C4、K/V 和不同物理跨度 | 生产者与消费者同时采用。现有 vLLM、SGLang 的键没有强制迁移 |

## 2　实现思路和全景

~~~mermaid
flowchart TB
  F["调度器与框架适配器<br/>前缀、请求与热槽"] -->|准入或重新交接| M["manifest → role → ObjectRef"]
  F -->|每步每层| H{"设备热槽命中"}
  H -->|命中| ATT["本步 attention"]
  H -->|缺行| P["逻辑页、行、目标槽<br/>校验块对齐、合并、选择粒度"]
  M --> P
  P --> L{"已持有有效的本机数据"}
  L -->|有| G["按目的布局写设备，等待可见"]
  L -->|没有| D{"后端和传输能力"}
  D -->|DS staged| A["A worker：完整副本或位置提示"]
  A -->|未命中、失效| Q["权威目录 QueryMeta"]
  Q --> B["B worker：锁、版本、区间、传输"]
  A -->|仅命中位置| B
  B --> W["A 临时读窗口和分块校验"]
  D -->|Mooncake staged| C["原生快照和多段目标"]
  C --> W
  W --> G
  D -->|站点 required| R["B 授权与物理租约<br/>受限目标、直写、排空"]
  R --> G
  G --> ATT
  ATT --> X["有效新行写私有尾页，封页成功再换引用"]
~~~

三个身份可以独立变化。逻辑行由框架在本机映射到页和行偏移，页表持有 `ObjectRef(key, size, digest, durable, op_id, chunk_bytes, chunk_digests)`。A 的 Get 服务可以短时记住该键的返回地址和版本。每次实际读取仍要在当前进程获取受保护的内存视图。设备地址、内存注册键、读租约和可写目标均不进入公共清单。

| 调用与粒度 | 输入到输出 | 每次是否远程访问 |
|---|---|---|
| 准入 `resolve_snapshot → retain` | 累计前缀键 → 完整角色映射和逻辑持有 | 准入可能查清单、检查存续。活动快照可复用。跨进程请求各自保护依赖 |
| 每步每层驻留和 `PageTransfer.gather_batch` | 有效源行、热槽和目标布局 → 真实 miss，按对象合并区间 | 热槽命中跳过。框架或 SDK 已持有数据时可避免回源 |
| `acquire_sparse_reads → KVClient.read_intervals` | 键、原对象 offset、length → 原生批次和已校验的紧凑视图 | 数据冷时仍进入 A worker。同键多个不连续段当前按出现次数分轮，不同键可放同一轮 |
| `ProcessObjectsNotExistInLocal` | 已锁定的 ReadKey → 部分缓存结果加剩余目录结果 | 位置全命中时跳过 QueryMetadataFromMaster。混合批只查剩余键。一次查询阶段内部可再按目录分片 |
| `GetObjectRemoteImpl` | 完整键、请求版本、偏移、长度 → 保护下的数据或失败 | 每次只命中位置仍要联系源 worker。内容校验、完成和目标隔离规则不变 |
| 站点 required | B 的会话授权、ObjectRef、受限目的区间 → B 读取及写设备 | 直接给 B 提交的请求不经过 A 的普通 Get。B 读本机对象通常也无需远程目录。分别测授权、取源、投递和可见性 |

## 3　DataSystem 实现设计

[B089 代码](https://github.com/bitianyuan123/yuanrong-datasystem/commit/7def518cf450359b388f305c6145bb62ce05914c) 与[主线代码](https://github.com/bitianyuan123/yuanrong-datasystem/commit/34696cf15c175905cbe26234cb6abac4525faaa9) 使用同一位置表与 SDK 契约。主线合入上游 [e3a477dc6](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/e3a477dc6932fd01ba2de5a5b8c5894fe642f7d7)，保留 Coordinator 路由、Append 与按 reader 获取等差异。B089 保持现场版本的依赖和部署。两条线独立构建，客户端和服务端同版，不混装 DSO。

### 位置准入与内存预算

- 入口在 `src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp`。发生本机缺失、拿到对象锁之后再尝试。只处理普通本机 worker 路由，排除专用通信 UUID、内置 RemoteH2D、H2D 流水请求和主线按 reader 获取。整对象、无索引和持久化读沿用原路径。
- `interval_owner_hints.h` 按完整租户键比较，要求严格匹配内存分片 `hs1.<域摘要>.m.data2.<操作摘要>.<十进制大小>.<摘要>`。返回地址须为非本机的主位置，版本非零、二进制、无对象 TTL、无恢复标记、无附带 payload 索引，大小与键相符。主线排除 Append。键格式是筛选条件，授权仍依赖原有租户机制和隔离写入规则。
- `--hisparse_owner_hint_entries=0` 默认关闭。每个 Get 服务最多 2²⁰ 个槽，按键哈希直接定位，碰撞只造成替换或 miss。64 组分离的互斥锁只保护槽读写。锁内取得不可变共享指针，网络等待、protobuf 拷贝和校验不在锁内。无后台唤醒、定时扫描或全局 LRU 更新。64 B 对齐需在目标 Arm 平台复核实际 cache line 和锁竞争。
- 每键上限 512 B，每条目录结果序列化上限 1,024 B。4096 槽对应至多 4 MiB 的**序列化记录**，同数量 37,440 B 整页约 146.25 MiB。实际堆上还有容器、protobuf、并发快照和在途批次。必须测 RSS、SHM、pinned 和窗口峰值。零完整副本意味着没有登记常驻副本，临时 SHM 仍可能按页预留。
- `--hisparse_owner_hint_ttl_ms=10000`，上限 60,000，0 关闭。只在权威返回且拉取成功时建立，命中不延长。运行时不写磁盘，重启自然丢弃。诊断 `--hisparse_owner_hint_trace=true` 输出每个批次的 hits、misses，正式计时关闭。混合批中不可缓存的待查询键也计入 misses。

### 正常读和失效

~~~mermaid
sequenceDiagram
    participant C as A 客户端
    participant A as A Get 服务
    participant M as 权威目录
    participant B as B 源 worker
    C->>A: ReadKey(key, offset, size)
    A->>A: 本机查找、加锁、检查范围和提示
    opt 有未定位键
        A->>M: QueryMeta(剩余键, skipAddLocation)
        M-->>A: 地址、对象版本、大小和配置
    end
    A->>B: 正常拉取(key, version, offset, size)
    B->>B: 锁定对象并在传输前核对版本
    alt 版本已变且尚未提交数据
        B-->>A: K_WORKER_PULL_OBJECT_NOT_FOUND
        A->>A: 失效，保留原始 ReadKey 和请求期限
        A->>M: 重新定位
        M-->>A: 新位置或缺失
        A->>B: 仅在取得有效位置后重取
    else 提交状态不明确
        B-->>A: 错误，按传输协议排空或隔离
    end
    A-->>C: 成功才交付区间，失败禁止本步消费
~~~

`worker_worker_oc_service_impl.cpp` 在源端锁内对带非零版本的索引对象区间执行严格版本检查，主线拒绝同名对象已变为 Append。即使 A 缓存关闭，配套 B 仍执行版本保护。A 在预连接失败或明确旧版拒绝时沿既有可重试路径回查。失败、待重试项清除提示。批次级失败允许保守丢弃更多提示。超时、传输已发出或完成不明时，位置层不会自行重放 DMA。实际迁移、owner 宕机、同址重启、权限回收和乱序完成仍需故障注入。

**部署限制。** 位置提示没有目录 watch、worker incarnation、即时撤销或跨节点一致性协议。若旧副本仍可读，版本与内容仍相同，单凭 TTL 不能表达强撤销。只在已授权、固定写入者、不可变、读者保活、回收排空的隔离空间启用。动态多租户强撤销需扩展版本化路由票据和源端验证，先关闭提示。避免把另一套协调服务放到每次区间读的同步路径。

## 4　开发机实验与取舍

[42 条脱敏记录](r6-local-results.jsonl) 包含 18 条位置开关计时、12 条小间隙对照、4 条日志诊断、2 条恢复和 6 条 Mooncake 回放。每行可单独解析。开发机为 4 vCPU、8 GiB 级虚拟机。两个真实 B089 worker 和 etcd 同机运行，B 为写入端，URMA 关闭，无设备参与。原生组件使用增量开发构建，受影响单元以低优化等级编译。这里不能估计生产网络延迟。

### 冷读证据

普通和批量入口，开关两侧共四组均为 VERIFIED 且 OBSERVED。校准对象不计入业务。以 9,216 B 对象、576 B 校验块为例。

| 业务阶段 | A Get | A QueryMeta 关 → 开 | B pull 关 → 开 |
|---|---:|---:|---:|
| 5 次独立选行 | 5 | 5 → 1 | 5 → 5 |
| 同键 3 个离散段 | 3 | 3 → 0 | 3 → 3 |
| 首次显式整页 | 1 | 1 → 1 | 1 → 1 |
| 后续整页和区间 | 7 | 0 → 0 | 0 → 0 |

冷区间显式请求共 4,608 B，A 登记的完整副本为 0。显式整读后为 1。87.5% 是八次冷读的目录日志事件降幅，不能等同于物理 RPC 或延迟降幅。两种入口的恢复测试均观测到冷、混合、全热、重建、新提示、过期的查询序列 `1/1/0/1/0/1`。同键同内容重建时先命中旧提示，B 拒绝旧版本，A 重查后成功。

### 性能证据

在两个 vCPU 上约束测试进程和服务，低优先级运行。启用 worker 批量入口，关闭提示跟踪与 VLOG。32 次预热后每轮 256 次调用，seed 917，每 128 次及关键边界检查放置。计时只包括 `KVClient.read_intervals` 到返回，逐字节对照和放置查询在计时外。CPU 为调用线程。每个表格数值是三轮分位数的中位数，单位 ms。三对顺序为 AB、BA、AB。独立单核摸底出现严重争用，已中止，未混入表内。第一组部分轮次虚拟机另一个核有编译活动，真实环境应在独占资源下重复。

| 仅切换位置提示，0 → 4096 槽 | p50 | p99 | 调用线程 CPU p50 | 配对 p99 改善 |
|---|---:|---:|---:|---:|
| 同一对象一块 | 2.763 → 3.406 | 7.144 → 6.722 | 0.414 → 0.542 | 1/3 |
| 8 个对象轮转，每次 4 键，每键 3 连续块 | 4.236 → 4.228 | 7.581 → 8.671 | 0.573 → 0.718 | 1/3 |
| 同上，每键 3 离散块 | 13.452 → 13.411 | 22.009 → 27.267 | 1.724 → 2.166 | 1/3 |

提示有确定的查询事件收益。回环环境中事件减少未转化为稳定的时延收益。同机调度、protobuf 复制、客户端返回缓冲和 B 实际传输仍在关键路径。第一组计时后修正了混合批中所有未命中键均无目录记录时的 TTL 更新判定。该组对象始终存在。最终二进制重新跑过上述四组诊断、两组恢复及以下同选行对照。无日志计时报告 `hint_activation=unverified`，源于刻意不把配置当作命中证据。

| 固定相同选中行，精确分段 → 跨短间隙 | p50 | p99 | 调用线程 CPU p50 | 配对 p99 改善 |
|---|---:|---:|---:|---:|
| 位置提示关闭 | 13.072 → 4.239 | 18.512 → 7.697 | 1.669 → 0.581 | 3/3 |
| 位置提示 4096 槽 | 9.141 → 3.036 | 14.038 → 6.565 | 1.506 → 0.531 | 3/3 |

第二组在每种提示配置内交错切换合并，两个配置分时运行。只做行内比较。选中 4 键 × 3 块 × 576 B = 6,912 B。每键跨过两个空块，向 SDK 请求 11,520 B，增加 66.7%，仍低于 36,864 B 的四个整对象。轮数 3 → 1。两行的 p99 分别降低 58.4% 和 53.2%。这组只测读取，端到端还应纳入新增块校验和设备搬移。合并后只散布选中的行。相同负载签名用于防止误把随机连续行当作同选行对照。

### 下一步优先级

1. **按后端标定分轮成本。** 对每个额外间隙，若多读字节除以有效带宽，加上额外校验、缓存污染与排队，小于省下的提交、查找和等待，就合并。按批内同键最大分段数估算原生轮数。仅合并一个键可能不能减少整批轮数。沿用 `ReadPolicy` 的 gap、F、R、最大覆盖率和段数限制。未来可按改变批次轮数的边界做整批选择，避免用每段统一代价高估合并收益。
2. **同一键一次授权、多段请求。** Mooncake 已用一个原生 get_into_ranges 处理同批多键多段，B089/current DS 同键仍分轮。DS 下一步可增加版本化向量区间接口，按对象持一次读锁，对齐校验块后按不同目标 scatter，失败返回逐段状态。其收益上界是省分轮且不多拉间隙。需要修改 worker 请求格式、客户端结果映射、SGE 上限、CQ 完成与错误回收，当前未上线。
3. **保留真正的按需窗口。** SDK 新增 `packed_intervals` 与 `compact_view` 协商，原生连续目标少一次临时预算和拼接。自动决策只对需要二次拼接的后端收取额外空间。常驻提升按访问复用、可用主存和节省的重复传输单独实验。容量基线禁用提升。
4. **按实际拓扑选择。** required 优先测 B 授权表、源段合并、批宽、CQ 轮询、投递和可见性。NPU 先以本机/远端 staged 为基准，验证 Host 注册、C8 格式和设备执行后再做直通。位置提示对绕开 A Get 的流量无直接作用。

## 5　验证和复现

两版各执行 `git diff --check` 和 `python3 scripts/ai_context/validate_module_metadata.py`，分别校验 B089 19 个、主线 16 个模块。各仓库根目录的轻量 C++ 验证如下。

~~~bash
set -eu
out=$(mktemp -d)
taskset -c 2 nice -n 16 g++ -std=c++17 -Wall -Wextra -Werror -I src \
  tests/ut/worker/object_cache/interval_owner_hints_test.cpp -lgtest_main -lgtest -pthread -o "$out/owner.ut"
taskset -c 2 nice -n 16 "$out/owner.ut" --gtest_shuffle --gtest_repeat=10
python3 -S -B -m unittest discover -s tests/python -p test_hisparse.py
~~~

每版 C++ 9 项随机重复 10 轮。Python 页协议测试 B089 109 项、主线 108 项通过。开发机用临时 PYTHONPATH 指向对应树的纯 Python SDK。复用现有 CMake 编译数据库，单核低优先级编译，限制编译器虚拟地址空间约 1.84 GiB。B089 对 worker、Get、批量、源服务增量编译和链接，运行真实双 worker。主线使用配套生成头编译上述四个单元，未全量链接或部署 Coordinator 集群，Bazel 目标未在本机运行。

共享工程在两种 SDK 环境下分别运行，保留相同的 CPU 依赖和框架模块路径。框架路径可换为相应检出位置。

~~~bash
export OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
python3 -m unittest discover -v -s onload_tests -t . -p 'test_*.py'
python3 vllm/tests/v1/kv_connector/unit/test_hisparse_external_source.py
python3 sglang/test/manual/mem_cache/test_hisparse_datasystem_cpu.py
HISPARSE_SMALL_PLAN=0 python3 -B -m unittest -q onload_tests.test_mooncake onload_tests.test_portable \
  onload_tests.test_worker_metadata_probe onload_tests.test_owner_hint_recovery onload_tests.test_owner_hint_bench
~~~

共享用例每版 644 项，632 项通过、12 项因 CUDA 硬件跳过。vLLM 24、SGLang 39、关闭小计划优化的专项 51 项各通过。框架套件是既有 CPU 回归。Mooncake 走 [原生 CPU/TCP 探针](mooncake-store.md)，设备拓扑与完整模型仍须现场验收。

### 按轮复算

从 onload_tests 根目录执行。位置实验中 B 表示启用提示，间隙实验中 B 表示合并。实验组分别比较，不在不同时间段之间直接相减。以下输出单位为 ms。

~~~python
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

groups = defaultdict(list)
for line in Path("docs/compat/r6-local-results.jsonl").read_text().splitlines():
    item = json.loads(line)
    if "wall_ns" in item:
        groups[item["experiment"]].append(item)

for group, samples in sorted(groups.items()):
    runs = sorted(samples, key=lambda row: row["run"])
    assert len(runs) == 6 and len({row["workload_sha256"] for row in runs}) == 1
    switch = "merge_gaps" if group.startswith("gap-") else "configured_entries"
    assert [bool(row[switch]) for row in runs] == [False, True, True, False, False, True]
    for field, q in (("wall_ns", "p50"), ("wall_ns", "p99"), ("thread_cpu_ns", "p50")):
        a, b = ([runs[i][field][q] / 1e6 for i in ix] for ix in ((0, 3, 4), (1, 2, 5)))
        print(group, field, q, round(median(a), 3), round(median(b), 3),
              sum(y < x for x, y in zip(a, b)), round((1 - median(b) / median(a)) * 100, 1))
~~~
