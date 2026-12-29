# BW18　DataSystem 整池注册、NUMA 与地址翻译验收

现场只运行 B089。两个版本的源码都支持本节的单节点策略。BW17 仍在执行时保留原进程、原配置和旧编号。补测结束并释放页面后，先按原策略复测，再在新的 BW18 实例上做本节对照。审计只在启动阶段运行，测试持续 READ 时不扫描页表。

## 读路径与分配策略

| READ 缓冲区 | 持有者 | 验收参数 | 对应配置 |
|---|---|---|---|
| B 端导出 KV | B Worker 共享 arena | `--role worker --domain remote` | `DS_URMA_WORKER_NUMA_NODE` |
| A 端代理 READ 目的 | A Worker 共享 arena | `--role worker --domain local` | `DS_URMA_WORKER_NUMA_NODE` |
| A 端直接 READ 目的 | D 推理进程的 Client 传输池 | `--role client --domain local` | `DS_URMA_CLIENT_NUMA_NODE` |

逐行 READ 的偏移不改变段的页型。用实际地址所属 arena、访问授权和进程核对池归属。A 端启动了 Worker 并不能证明 Client 直读使用了 Worker 的池。不要把转发控制消息、Jetty 缓冲或同地址空间中的其他池计入数据段。各设备可以重复注册同一块内存。多个成功域也不能累加为物理容量。

两版路径均以 `src/datasystem/common` 为根。

1. `shared_memory/mmap/mem_mmap.cpp::MemMmap::Initialize` 读取 Worker 节点。显式节点要求整池 URMA 和 `shared_memory_distribution_policy=none`。原有 `MAP_POPULATE` 会在 mmap 返回前触页，显式节点模式下先去掉这个标志。内存映射后执行页型建议、节点绑定、可写预触页、落点校验，再进入 `RegisterFastTransportMemory`。
2. `rdma/urma_manager.cpp` 中 B089 的 `InitMemoryBufferPool` 和主线的 `BuildTransportRegFunc` 都先映射 Client 匿名池。主线内部的多个 arena 共享一次整池 mmap 和注册。显式单节点设置优先于主线原有的 `BindClientTransportMemory` 分片策略。未设置该变量时沿用原策略。Worker 的分布默认值在 B089 为 `none`，主线为 `interleave_all_numa`。
3. `shared_memory/mmap/transport_numa.h::TransportNuma::BindAndPopulate` 用 `mbind(MPOL_BIND | MPOL_F_STATIC_NODES)` 指定物理节点，随后 `MADV_POPULATE_WRITE`，再以只查询模式的 `move_pages` 检查。节点采用十进制 0 至 254，255 是 DS 的未知值。配置失败、内核不支持、cpuset 限制、缺页、查询不可用、采样跨节点都使这次显式初始化失败。按现场授权和资源预算另开基线，不允许静默回退后仍标记成绑定成功。
4. `UrmaManager::RegisterSegment` 在多设备场景按固定顺序创建各轨注册项。所有轨完成前保留新条目的写访问器。后续轨失败会撤销本次新建项，先前有效的注册保持不变。此过程发生在注册阶段。持续读使用已有段，逐行不重复触页或注册。
5. 启用 `DS_URMA_PAGE_AUDIT=1` 后先核对启动阶段，再核对目标 VMA 和注册后 NUMA 落点。每个池采样 `min(256, 池长 / 步长)` 个等间隔位置，包含首尾。显式 HugeTLB 的步长是指定页型，其余用系统基页。10 GiB 池使用 1 GiB 页时每个大页均有样本。普通页和 THP 的有限采样不能证明每一页的落点。

## 电侧 B089 的复现配置

每端分别确定设备、EID、物理节点、签发线程和完成线程。先查 `numactl --hardware`、`/proc/self/status` 的 `Mems_allowed_list`、目标节点各页型的 `free_hugepages`、hugetlb cgroup 和锁页上限。使用 [BW17 节点页池的预览、预留和恢复步骤](bw17-observe.md)。所有组固定总容量，容量至少覆盖 KV 对象、元信息、并发及分配器余量。以下为 B 端 16 GiB 池、1 GiB 大页示例，替换节点并保留私有部署参数。

```bash
export DS_URMA_PAGE_AUDIT=1
export DS_URMA_WORKER_NUMA_NODE="${NODE:?set the worker memory node}"
unset DS_URMA_WORKER_THP
export DS_URMA_WORKER_HUGEPAGE_MB=1024
# 将以下选项合入已验证的 Worker 启动命令
# --enable_urma=true --urma_register_whole_arena=true --shared_memory_distribution_policy=none
# --shared_memory_size_mb=16384 --enable_huge_tlb=true
```

A 代理单独对其 Worker 执行上述设置。A 直读则在创建首个 Client 之前设置以下变量。

```bash
export DS_URMA_PAGE_AUDIT=1
export DS_URMA_CLIENT_NUMA_NODE="${NODE:?set the client memory node}"
unset DS_URMA_CLIENT_THP
export DS_URMA_CLIENT_HUGEPAGE_MB=1024
```

配置 `hisparse_onload/bridge.py` 的 `client_options.fast_transport_mem_size` 为 `1073741824`，或在已使用的 `client_options_file` 中合入同一整数。两端的 Client 参数必须一致。默认的 256 MiB 池不能用 1 GiB 显式大页。Python SDK 上限 2 GiB，注意进程数。`native_read_pool_mb` 是对象保活预算，与此次整段注册长度分开。

| 对照组 | Worker | Client | 检查器 |
|---|---|---|---|
| 普通页 | 清除 `DS_URMA_WORKER_HUGEPAGE_MB`，设置 `DS_URMA_WORKER_THP=off`、`--enable_huge_tlb=false` | 清除 `DS_URMA_CLIENT_HUGEPAGE_MB`，设置 `DS_URMA_CLIENT_THP=off` | `--expect base` |
| THP | 同上，改 `DS_URMA_WORKER_THP=on`，开启 `--enable_thp=true` 并检查 shmem 策略 | 同上，改 `DS_URMA_CLIENT_THP=on` 并检查进程 THP 策略 | `--expect thp` |
| 显式大页 | 清除对应 `*_THP`，设 `--enable_huge_tlb=true`，按实际支持填 `*_HUGEPAGE_MB` | 清除对应 `*_THP`，按实际支持填 `*_HUGEPAGE_MB` | `--expect huge:2` 或 `huge:1024` 等 |

`*_THP=off` 与显式大页仍然冲突，必须 unset。`*_NUMA_NODE` 在上表所有正式对照组中都设置，跨节点对照仅改一端的绑定节点。保持相同 `--enable_thp` 进程设置比较普通页与 THP。初始无绑定基线单列，用 BW17 审计工具查看，不能作为 BW18 严格绑定成功的样本。

## 联合验收

在新启动、同一 PID、同一池长且只有一个目标池的窗口，先按 [注册探针指引](bw18-mapping.md) 选择物理设备和符号，在建池前启动采集。进程启动后保存专属本地日志，待目标段注册完毕停止探针并生成 `reg.json`。`PD` 指向 `docs/compat/pd-snapshot`，`DS_LOG` 指向该次单进程的日志，`RUN` 是该试次的本地私有目录。

```bash
BASE_KIB=$(( $(getconf PAGESIZE) / 1024 ))
BYTES=$((16 << 30))
pool=(python3 -B "$PD/bw18_pool.py" --log "$DS_LOG" --role worker
      --bytes "$BYTES" --expect huge:1024 --base-kib "$BASE_KIB" --node "$NODE")
# 先验收 DS 日志。此步没有设备映射结论
"${pool[@]}" >"$RUN/pool.json"
# 单设备、单次注册的 B 源段。若物理上下文更多，按实测预期同步修改 report.py 和此处的注册次数
"${pool[@]}" --mapping-file "$RUN/reg.json" --registrations 1 --domain remote >"$RUN/paired.json"
```

A 代理改 `--domain local`，A 直读同时改 `--role client` 和实际池长。每次更换容量或页型要重新组装参数。独立页表且需要确认叶子时增加 `--require-leaf`。共享模式没有独立的段页表，应走共享 SVA 的进程页表证据。按以下标准解释返回。

- `valid=true` 表示一组同角色、同长度的完整启动日志通过。输入映射报告时另核对长度、注册数、两档基址对齐、角色、每域成功字节、有效位图和叶子几何的一致性。退出码 1 表示证据缺失、重复或冲突，保留原因。THP 部分覆盖只能用 `bw17_ds_pages.py` 另列实际比例。
- `init.bind_ns / prefault_ns / verify_ns` 分别是节点绑定、预触页和注册前落点核对，`register_ns` 是预校验完成后到注册返回附近的墙钟，包含 DS 及多轨注册管理。四项单独报告，不计入每步 decode。`numa.registered_bytes` 是 DS 成功请求的段长。只有底层的 `*mapped` 能说明独立域本次实际映射了多少字节。
- `ummu.evidence=absent` 表示未输入映射报告。`ummu.leaf_verified=true` 仅在报告的每条注册都具有独立页表、BTF、令牌、域归属、映射和叶子完整证据时成立。真实尺寸查 `reg.json` 中对应角色的 `observed_leaves`，其中 CONT 组的条目数和单叶大小分别记录。共享表、无探针、少量符号缺失及无法归属时保留未确认状态。
- 探针报告已脱敏，无法凭文件校验进程身份。脚本只把段长、对齐、角色和预期注册数作为交叉检查条件，将输入 JSON 的 SHA-256 记入结果。现场必须额外保存同一试次、进程、实际窗口和目标段的关联。不能拿另一试次同长的池补证。原始日志、VA、令牌和 PID 关联只留现场。

完成后在无探针窗口用相同轨迹做普通页、仅 B 大页、仅 A 大页和双端大页的配对复测。分别记录持续 READ、有限批、注册开销、UMMU 命中与遍历、跨节点访问。确认无误后停止专用实例并按记录恢复现场节点页池。若出现分配失败，保留节点空闲、预留、伙伴系统和 cgroup 信息，先排查已有 pin、页型和物理碎片。未经验证的页型不得以其他容量替代。
