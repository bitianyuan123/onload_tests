# R9 在 B 上验证 DataSystem 共享内存和长期 READ 准入

[现场任务](r9-pull-field.md) · [原生 SDK 探针](../../onload_tests/r9_shm_owner_check.py) · [结果原文](r9-pull-shm.jsonl) · [注册与导入实现](../../hisparse_onload/read_segments.py) · [回归用例](../../onload_tests/test_r9_shm_owner_check.py)

## 验证范围

在 B 启动一个本地进程，通过原生 Python SDK 从 **B 的真实 DataSystem Worker** 取得四个 37,440 B 的 C4 私有页。先使用真实 SHM 映射和读租约验证准入，再让同进程的模拟 A 从已导入表中按偏移读出 128 步的 value 和 scale。用于在安装 UDMA、GPU 传输适配器前分别排除 SDK、布局、授权和退役错误。

这一项把 CPU 复制作为模拟 DMA，注册、导入和段描述符也由进程内测试对象实现。`physical_transport_verified=false` 必须保留。它不能证明物理 URMA READ、GPU 本地 READ 目的、跨机零控制请求、实际锁页量或性能。对照测试中 `source_copy_bytes=0` 只表示 B 准入时没有另建 payload 副本。每步仍然有为了检查模拟搬运而发生的 CPU 读写。

```mermaid
sequenceDiagram
    participant S as DS Worker B
    participant O as OwnerReadPool
    participant I as ReadPoolImports
    participant C as CPU
    O->>S: locations + acquire_scoped_reads
    S-->>O: ReadLease + SHM mapping
    O->>I: prepare / install
    loop 128 x 4 pages
        I->>I: ref + row → segment + offset
        I->>C: read 576 B + 8 B
        C-->>I: check bytes + guards
    end
    I->>O: retire(tickets)
    O->>S: release / close
    O->>S: verify reclamation
```

| 资源 | 作用 | 释放条件 |
|---|---|---|
| `ObjectRef`、`OwnerMetadata` 短 ID | 绑定私有请求代次、不可变内容和权限 | 退役后旧 ID 不得开始新访问 |
| `ReadLease.shm_region()` | 提供当前进程的 `base, size, offset, guard`。字节视图起点必须等于 `base + offset` | 已借用的对象保留到所有用户和 DMA 结束。早退或未 drain 时不能复用 |
| `guard` | 保持共享映射，与对象内容保护分开 | 注册释放成功后才能丢弃。与 Worker 自身注册的 MR 分开 |
| `segments, bindings` | 每次准入输出新增段及每个对象的代次、段号、偏移和身份，A 仅在本地展开缺行 | A 先排空活跃窗口，撤下对象，再通知 B 释放。关闭时分别注销剩余段 |

SDK 对单次导出检查只读性、一维连续、完整长度、SHM 类型、对象头偏移和映射范围。B089 为旧映射类补上长度访问，主线复用既有接口。主线的 `SkipHostMemoryPin()` 同样能置位 `pinCompleted_`，仅观察注册流程结束无法判断 CUDA 可访问。B 只读源导出与 A 目标双注册必须分别取证。整段或分片注册可能覆盖邻接对象，仅在专用、允许访问整个被导出区间的单信任域启用。物理传输另需最小只读权限、认证、连接隔离、撤权、崩溃恢复和完成排空。

## 复现

使用与部署完全一致的 SDK、pybind、客户端库和 Worker。B089 使用 `codex/hisparse-r9-compat-b089` 的 `5c50cdd14` 或含该提交的后续版本。主线使用 `codex/hisparse-r9-compat-mainline` 的 `b308c674a` 或含该提交的后续版本。两版均可先在各自 DataSystem 测试环境运行 `tests/python/test_kv_cache_client.py::TestKVClientMethods::test_hisparse_shm_region`。独立 SDK 回归可选 `tests/python/test_hisparse.py` 和 `tests/python/test_kv_cache_client.py::TestReadIntervalBatches`。

在 B 的 onload_tests R9 根目录执行。`DS_B_LOCAL` 是本机私有 DS JSON 配置路径，`local` 和 `owner` 均指向 B，应用已有认证选项。若设置 `owner`，探针会以它作为读写两端。`B_ID` 是实际 Worker ID。`OUT` 使用新建私有目录。不要在归档中保存配置、原始启动环境和真实身份。

```bash
umask 077
python3 -B -m onload_tests.r9_shm_owner_check \
  --config "$DS_B_LOCAL" --owner-id "$B_ID" --steps 128 \
  --chunk-bytes 65536 --max-registered-bytes 8388608 \
  --output "$OUT/owner-chunk.json"
```

探针以随机命名空间和四个独立私有请求发布测试页，使用 standard，SDK 窗口 2 MiB，准入时保留 1 MiB。强制校验 B 独占放置。主机页大小需整除 `chunk_bytes`，默认按 64 KiB 规划，跨界会扩大到相邻分片。若与既有段发生部分重叠导致不能安全复用，准入直接失败。`--chunk-bytes 0` 可在同一环境模拟按整映射注册，预算取实际受控上限，不能据此增大真实设备注册限额。

```bash
python3 -B -m onload_tests.r9_shm_owner_check \
  --config "$DS_B_LOCAL" --owner-id "$B_ID" --steps 128 \
  --chunk-bytes 0 --max-registered-bytes 1073741824 \
  --output "$OUT/owner-mapping.json"
python3 - "$OUT/owner-chunk.json" "$OUT/owner-mapping.json" <<'PY'
import json, sys
from pathlib import Path
a, b = (json.loads(Path(p).read_text()) for p in sys.argv[1:])
assert a["output_sha256"] == b["output_sha256"]
for result in (a, b):
    assert result["status"] == "VERIFIED" and not result["physical_transport_verified"]
    assert result["admission"]["read_native_keys"] == 4 and not any(result["steady"].values())
    assert result["owner"]["location_batches"] == 1 and result["owner"]["source_copy_bytes"] == 0
    assert result["selected_bytes"] == 299008 and result["spans"] == 1024
    assert result["reclaimed_keys"] == 12 and result["drained"] and result["window_used"] == 0
    print(result["chunk_bytes"], result["owner"]["registered_bytes"])
PY
```

返回 0 表示该 CPU 检查全部通过，77 表示缺少接口或绑定，其他错误需排查部署、B 实际归属、窗口或完整性。输出文件独占创建。超预算对照可指定 `--max-registered-bytes 65536` 并检查拒绝与清理。每个成功案例在关闭后通过两个客户端的尺寸查询核实 4 个载荷、4 个写入意图和 4 个回执均已回收。查询和删除不计入 128 步。无公共 manifest，因此这里的 `resolve_calls=0` 不能用于证明前缀准入只解析一次。

## 开发机结果

使用本机 B089 双 Worker、独立 etcd、真实本地 SHM、R9 新编译的 pybind 和已有相容的 B089 客户端与 Worker。两个方案均取相同合成输入及种子。本次在一个进程里分别执行上述两个命令的 `main(argv)`，两次各创建独立私有请求。开发机无 GPU、UB 设备。下表为[机器记录](r9-pull-shm.jsonl)中的一次复核，不能作为吞吐或 p99 结果。

| 指标 | 64 KiB 分片 | 整映射 |
|---|---:|---:|
| 准入位置查询批次 / SDK 读调用 / 键 | 1 / 1 / 4 | 1 / 1 / 4 |
| 完整借用 B | 149,760 | 149,760 |
| 模拟注册段数 | 4 | 4 |
| 按系统页计费 B | 262,144 | 688,308,224 |
| 128 步 SDK 读调用、物化 B 与 resolve 增量 | 0 | 0 |
| C4 源区间数 / 有效 B | 1,024 / 299,008 | 1,024 / 299,008 |
| 已回收私有键 / 关闭后窗口 B | 12 / 0 | 12 / 0 |

本次四个对象恰好分散在四个大映射内。大映射整段注册可能远超实际热页容量，映射密集时则有利于复用。建议优先以分片进行小规模准入，统计段数、去重后注册字节、B 完整借用字节和交接停顿，逐步增大分片。真实注册开销需另取设备计数，不能将上表的逻辑预算当作真实锁页或带宽收益。数据进程只在预借时实际调用 SDK，稳态用位置查询拦截、SDK 计数差和 owner 状态不变交叉核对。此处没有跨进程控制通道，不能替代真机 RPC 证据。

开发机两版各通过 139 个 SDK 和区间读取单元用例，B089 实例另验证重复借用、反向切片与二维视图拒绝、提前释放一名读者后其余读者仍可访问，以及窗口最后归零。主线 pybind 的定向编译与链接完成，开发机已有的主线原生库缺少当前读取符号，主线单元用例使用兼容旧绑定，尚需在配套重建后的集群运行本探针。
