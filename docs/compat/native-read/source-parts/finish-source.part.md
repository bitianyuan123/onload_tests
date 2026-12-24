## 新行何时可见，第 128 步后如何回收

### 行镜像和整页移动是两个入口

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py 830-859}}

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py 1067-1084}}

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py 1086-1104}}

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py 762-786}}

`_enqueue_layer_mirror` 可提前送交已就绪的层。`finish_forward → _finish_mirror_phase → _enqueue_host_mirror` 处理余下工作。被选为写者的 Worker 根据 `m.source_starts[group]`、`m.destination_start`、`m.num_rows` 组装行段。设备源行取决于本层设备组。目的行是 **源池内** 的位置，与补行目标 `d` 无关。`finish_forward` 还会调 `prefix.flush`，无待发布命令时直接返回。

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py 939-965}}

另一路按整块搬移。`restore=True` 读源页至设备常规块，反向时整块 `mirror`。这解释了为何既能在代码里看到整块，也能看到逐行更新。推理实际执行哪种由 `eager_host_mirror`、调度传输和当前行映射决定。

### 追加一行，哪一行代码改了页表

{{src V vllm/v1/hisparse/external_source.py 105-125}}

{{src V vllm/v1/hisparse/external_source.py 127-152}}

{{src V vllm/v1/hisparse/external_source.py 153-178}}

{{src V vllm/v1/hisparse/external_source.py 180-199}}

{{src V vllm/v1/hisparse/external_source.py 201-221}}

以 D 的首步为例，`dst=9×64+22=598`。`changes[9][22]` 保存本次设备源行。将旧 `valid` 与 `1<<22` 取并集，得到 `0x7fffff`。这里还只是 `pending` 内的计划。普通路径在 `writer.write` 返回后才构造 `Page`、替换 `pages[9]` 并退役旧引用。

| 操作 | 改动位置 | 谁能观察到 |
|---|---|---|
| `begin_write / write_blocks` | 预留窗口，设备行写入本机可写视图 | 正在执行写入的调用者。完成前不得提交或复用 |
| `commit / query_commit` | DS 对象和确认状态 | 获得该作用域内有效 `ObjectRef` 的使用者。提交不等于发布公共清单 |
| `_write` 安装新版 | `pages[block]` 或独占尾页的 `ref,valid` | 本执行进程后续的行读取 |
| `seals.submit` | 对允许延迟封页的独占尾页，先保留本机页。确认后回调替换 `page.ref` | 封页前不得向其他请求宣称这个尾页已经持久或公开 |
| `candidate.publish` | 另行建立带依赖的完整 prompt 单位清单 | 使用兼容模型、相同前文和权限的其他请求 |

```mermaid
sequenceDiagram
    participant W as ConnectorWorker
    participant L as SourceLayer
    participant T as PageTransfer
    participant S as HiSparseStore
    W->>L: mirror(device, runs, stream)
    L->>L: _write → pending[9]
    L->>T: write(op_id, pairs, base_ref)
    T->>S: begin_write(op_id, size)
    S-->>T: WriteLease.view
    T->>T: write_blocks → done.wait()
    T->>S: commit(write)
    S-->>T: ObjectRef
    T-->>L: refs[9]
    L->>L: pages[9] = Page(..., valid, ...)
    L->>L: _retire(previous)
```

图示普通写确认。`begin_write` 在 SDK 内预留本机窗口。DS 的写入、确认、失败重查分别在相应调用点发生，不能给图中每个箭头都计一次 RPC。

### 请求结束与块的寿命

{{src V vllm/v1/hisparse/external_source.py 290-299}}

{{src V vllm/v1/hisparse/external_source.py 237-258}}

{{src V vllm/v1/hisparse/external_source.py 223-235}}

{{src V vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py 553-558}}

{{src V vllm/v1/hisparse/external_prefix.py 226-231}}

本机 CoW 先固定要复制的 `Page`，再让目标块指向该对象，避免互相覆盖。后续写入会检查独占条件。`released_sources` 表达的是块回收，不能在请求结束时无条件删除所有共享块。`users==0` 进入待释放集合，私有作用域关闭前先处理尾页和缓存，公共页由 `binding.drop` 归还逻辑引用。本次 `ReadLease`、B 固定的物理源、公共清单的可见期各有独立的终止条件。

## 实测对象、断言和 128 步记录

### 实际返回的 JSON

以下是本次开发机输出中的对象与计数，取自 B089、`worker` 模式。`manifest` 是从模拟端点内实际保存的 JSON 解码所得，其余是采集程序追加的观察字段。`PrefixPage` 由执行端输入转成字典。`manifest_key` 与 `shards[role].key` 取值不同。`op_id` 含本次随机尝试 ID，重跑会变化。

{{observation}}

调度匹配执行一次大小查询，覆盖三个清单键，再调用一次 Get。执行端导入另有四次大小查询，合计 12 个键次、一次 Get、三次增引用和一次 1,536 B 的索引批读取。计数来自模拟客户端，执行端和调度端的调用不能合并成“一次 resolve”。判定 RPC 必须继续跟到 C++ 和实际部署方式。

### 调度端和执行端的实测调用次序

按函数进入顺序筛选。`Trace` 对应模拟端点，`scheduler_match` 和 `worker_load` 是独立作用域。完整记录保存在 `source-instance.json` 中。没有列入过滤名单的辅助方法仍然可能被调用。

{{admission_trace}}

### 如何验证页键、字节与目标行确实相同

{{src T capture_chain.py 25-38}}

{{src T capture_chain.py 40-54}}

{{src T capture_chain.py 56-68}}

读取期间，检查 `PrefixPage.key == manifest.page`，再比较 `Page.ref.key` 和清单里的 `source/L/0.key`。在租约释放前核对原始对象偏移 26,864 和紧凑偏移 584 上的行字节。复制完成后用同一行摘要检查槽 65。`capture_import.py` 还对每一步每个选中目标行逐字节比较。这里为验证计算的 `row_digest` 不是生产 SDK 每读一行都会执行的工作。

### P 的私有尾页无法由 D 直接发现

{{src T capture_import.py 89-111}}

{{src T capture_import.py 112-139}}

P 的私有对象在模拟存储中存在，D 当时只有三个绑定。直接读块 9 抛 `KeyError`，D 用预先生成的字节补齐后才能读 22 行，再越界读一行触发 `ValueError`。关闭 P 后旧私有对象消失，D 仍可完成自己的 128 步。这个测试验证了可发现性和本机有效位，没有部署跨机 P/D，也没有执行模型重算。

**私有交接能力的边界**　DS SDK 另有按 ticket 交接私有作用域的接口。`seal_handoff` 接收明确的角色集合与元数据，`claim_handoff` 需要票据和认领方标识。它们并未接入本文的 vLLM `PrefixScheduler.match → PrefixWorker.load` 调用链。不能把 SDK 有接口推断成该连接器能自动恢复私有尾页。

{{src B python/yr/datasystem/hisparse.py 2949-2967}}

{{src B python/yr/datasystem/hisparse.py 2558-2577}}

### 回放输入与真实执行范围

{{src T capture_import.py 150-176}}

{{src T capture_import.py 177-200}}

{{src T capture_import.py 228-241}}

真实执行了 `Request`、联合前缀调度与导入、`SourceLayer`、适配器、DS Python SDK 和 CPU 复制。调度器的块分配由测试替身提供。`tags`、`free` 和选中位置是测试输入。真实 GPU 的 top-k、驻留算法、attention、网络、C++ Worker 和物理 DMA 都没有在这个回放里运行。

| 步 | 开始时历史行数 | 实际补行 | 本次历史读 B | 追加位置 | 写后源块及有效行数 | 写入另读旧页 B |
|---|---:|---|---:|---:|---|---:|
| 1 | 214 | 171 174 182 183 5 192 213 | 4,088 | 214 | 9 / 23 | 37,376 |
| 2 | 215 | 214 6 193 | 1,752 | 215 | 9 / 24 | 37,376 |
| 3 | 216 | 无 | 0 | 216 | 9 / 25 | 37,376 |
| 42 | 255 | 254 46 | 1,168 | 255 | 9 / 64 | 37,376 |
| 43 | 256 | 255 47 | 1,168 | 256 | 22 / 1 | 0 |
| 106 | 319 | 318 46 | 1,168 | 319 | 22 / 64 | 37,376 |
| 107 | 320 | 319 47 | 1,168 | 320 | 5 / 1 | 0 |
| 128 | 341 | 340 4 | 1,168 | 341 | 5 / 22 | 37,376 |

两版 SDK 各跑 `worker` 与 `client`，四条路径输出相同的 128 行记录。共 259 个真实缺行，151,256 B，模拟端点 127 个历史读批次。进入循环后，清单大小探测、exist、get 合计 0 次。未启用本机私有尾页缓冲时，128 次单行镜像有 126 次读取旧基页，共 4,709,376 B。第 3 步的补行读是零，写回基页读仍是 37,376 B。上面两列均不含索引导入与写载荷。

### 如何复查

在配套 `onload_tests` 源码和 vLLM CPU 依赖可导入的环境，设置 `LAB` 为测试仓库、`DS_B089` 与 `DS_MAIN` 为两份 DS 根目录。清除影响策略的 `HISPARSE_*` 覆盖变量。使用普通 Python，保留断言。两份脚本均在本章源码卡片中提供完整文件。

```bash
python capture_import.py > /tmp/import-check.csv
cmp import-128.csv /tmp/import-check.csv
python capture_chain.py > /tmp/observed.json
```

`import-128.csv` 的 `calls/read_bytes` 统计单步缺行，`write_read_bytes` 只统计追加时旧基页读取，`manifest_lookups` 只统计清单探测与 Get。观察 JSON 的随机对象名无需一致，应核对键之间的等式、角色尺寸、有效位、覆盖范围和行内容。
