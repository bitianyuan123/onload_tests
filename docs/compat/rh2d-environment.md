# 新会话重建 RH2D 测试环境与理解 UB 软件栈

适用于现场 A（GPU 消费端）和 B（DRAM 池端），以 [R4 现场任务](residency-r4-field.md) 的版本、安全约束和验收条件为准。先盘点，再复用可用组件。此处的重建包含恢复用户态服务、构建、插件改造和分层复验。平台层若缺少已批准的设备导出能力，需要由现场平台维护方恢复。仅克隆四个仓库无法复原历史 GPU 穿刺环境。

## 先判断接手的是哪一种环境

| 手里有什么 | 先做什么 | 还不能下的结论 |
|---|---|---|
| 仅有 R4 仓库和已配套的 B089 主机 | 做第 1–3 节的主机检查与 staged 验收。同步清点第 4 节的站点源码及制品 | 编译出 URMA 动态库不代表存在可写的 GPU 目标 |
| 已有双注册主存插件 | 先验证四页主存槽，保留原插件，沿第 5 节扩展目的导出和 B 端导入 | 主存槽、普通 CPU tensor、CUDA tensor 是三个独立能力 |
| 有历史穿刺样例或重启后的节点 | 按第 4 节复核平台状态和交付件完整性。先恢复批准的设备接口，再用独立样例验证 | 历史吞吐不能证明新进程、当前驱动、PyTorch 分配或新拓扑可用 |
| 已有 GPU provider 和 B 端服务 | 核对实际加载版本、会话和授权范围，从第 6 节的单口探针重新验收 | entry point 存在、CQE 成功或某次独立写正确都不足以启动 required 性能排名 |

**已知现场起点。** 早期穿刺记录有独立的 GPU 写入，后续记录有独立双口 GPU 子视图实验。R2 在同一项目的集成测试中仅找到支持主存槽的 `dualreg-site`。普通目的导出进入 `_fallback_export` 并抛出 `NotImplementedError`，`dram-first`、`gpu-first` 受阻。同时 staged 已通过，双注册槽验证了 4 页共 16,384 B。先把 GPU provider 缺口列为现场开发任务，确认现状后再决定是否受阻。依据为现场 `analysis/site-attempts.md`、`analysis/mode-comparison.md` 和 R2 `versions.md` 的短探针节。可公开复核的边界见[现场分析](rh2d-field-analysis-20261215.md)和 [R2 复核](residency-r2-evidence.md)。

## 1　UB 栈里每一层做什么

~~~mermaid
flowchart LR
    B["B 的 DataSystem 对象和读租约"] --> S["B 端注册源区间"]
    B --> W["B worker 的 host URMA"]
    W --> A["A worker 或 SDK 主机窗口"]
    S --> J["每路 context、jetty 和完成队列"]
    J --> H["A 的 URMA 与 CUDA 双注册主存槽"]
    A --> C["按选中行 H2D"]
    H --> C
    C --> G["A 的 GPU 热槽"]
    J --> D["A 已授权的 GPU 子视图"]
    D --> G
    G --> F["消费流可见后才执行 attention"]
    M["UB.MEM 和 OBMM 导入映射"] -. "可选研究路径，单独验收" .-> S
~~~

| 组件 | 作用与常见误判 |
|---|---|
| UB、UDMA、ubcore、UMMU | UB 承载互联，UDMA 设备执行数据搬运。内核设备、资源管理与地址转换配置决定哪些段可注册。设备枚举、EID 有效、对端可达、目标可写需逐项证明 |
| UMDK 的 liburma 和设备 provider | 用户态用 URMA API 打开设备及 context。物理设备与聚合设备可以走不同 provider。DataSystem 还会动态查找 ubagg 库。不要把硬件 provider 与下文的 Python 站点插件混为一谈 |
| EID、jetty、segment | EID 标识端点，EID 索引是本设备的选择参数。jetty 是操作端点，已注册段标识可访问内存。连接建好后仍要按会话授权、导入目的段、校验可写范围 |
| WR、SGE、JFC、JFCE | WR 描述一次工作，SGE 是其中的分散区间。多 SGE 可以减少提交次数，多 WR 可以增加在途量。JFC 收完成，JFCE 提供事件通知。增加 SGE 或队深不会创建第二条物理链路。事件模式需正确 rearm、重查队列、等待及确认事件，避免漏唤醒 |
| DataSystem 与共享算子 | DataSystem 管对象、位置与租约。普通 staged 经 worker 获取主机页。dualreg 由 B 写进 A 的主机槽后按行 H2D。纯 required 由 B 写入 A 真实 GPU 目标，只有控制面在 A 的 CPU 上处理 |
| UB.MEM、ubs-mem、OBMM | 跨机共享内存导出和映射是另一条路径。当前普通 staged 与 GPU 直写均可用 B 本地 DRAM 作源。不要因缺少 UB.MEM 服务而阻断这两条路线 |

现场若另测 UB.MEM，先核对 provider、映射属性和生命周期。历史双机 SDK 先 `ubsmem_init_attributes` 再 `ubsmem_initialize`，该配置段长按 4 MiB 对齐。导入端的 NC 窗口曾有严格访问限制，常规宽访存、普通 memcpy、缓存维护指令及紧轮询可能导致硬件异常。不要把它交给通用 CPU 拷贝核、CUDA 注册或直接当成普通 URMA 段。使用已有合规访问原语并验证发布、可见性和释放顺序。其他节点的页大小、LS64 实验和带宽不能直接外推。禁止全机清段。

## 2　两端盘点版本，再测实际跨机连接

基线为 AArch64、openEuler 24.03 SP3 兼容系统、内核 `6.6.0-145.3.13.143.oe2403sp3.aarch64`、UMDK 25.12.0 B089，A 为 4090 D、驱动 570.144、CUDA 12.8、SM89。按 [RPM 和源码配套表](datasystem-b089.md#版本和部署范围)、[B089 ABI](urma-b089.md) 和 [CUDA 构建记录](cuda-570.md) 对照。B089 打包源码为 `a3326ec4de8f` 的 Source0 和 198 个顺序补丁。不要拿滚动源码的 liburma 或 B149 替换系统库。

在两端各自的 onload_tests 根目录执行。仅在现场查看输出，路径、设备映射及标识不得原样归档。`DS_SRC` 指本次 DataSystem 源码，`URMA_LIBRARY` 指系统实际使用的 core 动态库。预检失败时先查版本和动态库搜索路径。

```bash
set -euo pipefail
umask 077
: "${DS_SRC:?}" "${URMA_LIBRARY:?}"
uname -m -r
getconf PAGESIZE
rpm -qa --qf '%{NAME} %{VERSION}-%{RELEASE}\n' | grep -E '^(umdk|obmm|ubctl|ubs-|ubutils)' | sort
ls -1 /sys/class/ubcore
ldconfig -p | grep -E 'liburma[._]'
git -C "$DS_SRC" rev-parse HEAD
python3 -S -m onload_tests.urma_abi --source "$DS_SRC" --library "$URMA_LIBRARY"
```

B089 的 R4 分支对配套 core 的符号检查应为 38/38。较新 DataSystem 分支直接对本次 B089 样本只有 38/42，缺 `urma_get_rjetty`、`urma_put_rjetty`、`urma_get_seg_ctx`、`urma_put_seg_ctx`。主线另配兼容栈复验，不覆盖现场版。核查实际进程映射、worker 的 UrmaDlopen 日志及 `liburma_ubagg`，不要只查构建时的链接。符号匹配也不能替代设备和传输验收。

只在 A 运行下列只读检查。观察空闲和测试负载下 PCIe 代际与宽度，记录 BAR1 总量及可用量。模块名用于比对历史实现，其他获准实现可以有不同的导出链。

```bash
nvidia-smi --query-gpu=name,driver_version,pstate,pcie.link.gen.current,pcie.link.width.current --format=csv
nvidia-smi -q -d MEMORY
for mod in nvidia dmabuf_import ubgpu_seg_r2; do
    if [[ -d /sys/module/$mod ]]; then printf '%s loaded\n' "$mod"
    else printf '%s absent\n' "$mod"; fi
done
python -c 'import torch; print(torch.__version__, torch.version.cuda, torch.cuda.is_available()); print(torch.cuda.get_device_capability())'
```

**先做配套工具的主存连通性测试。** 选用已批准的隔离端口。历史可达候选为 `udma2`、`udma5` 和 `bonding_dev_0`，现场重新枚举并核对两侧对应关系。两端分别设置 `ROLE=A` 或 `ROLE=B`、本地 `DEV`、共同的 `CTRL_PORT`，仅 A 需 `B_IP`。B 先执行，确认服务在等待后 A 再执行。每个设备单独跑，超时后检查该组进程。不要用 nc 或 /dev/tcp 抢占单次 accept。

```bash
: "${ROLE:?}" "${DEV:?}" "${CTRL_PORT:?}"
link_args=(send_lat -n 10 -s 2 -I 128 -d "$DEV" --ctp -p 0 -P "$CTRL_PORT")
if [[ $DEV != bonding* ]]; then link_args+=(--tp_aware); fi
case "$ROLE" in
    A) link_args+=(-S "${B_IP:?}") ;;
    B) ;;
    *) exit 2 ;;
esac
timeout 90s /usr/bin/urma_perftest "${link_args[@]}"
```

此处 `-p 0` 是 RM 模式，`-P` 是控制端口，`-S` 指定客户端要连的服务端，`-I` 是 inline_size。单物理口和 bonding 的参数不同。掉线先检查设备、EID、CTP 及两端角色。回环、控制连接和 send_lat 成功都不能证明远端 WRITE 或 GPU 导出。若新环境的配套工具帮助与这些选项不同，先复核版本。

## 3　恢复 DataSystem 和共享算子

1. 优先复用已批准的隔离 etcd 和两端专用 worker。新起服务时使用独立的数据目录、监听端口、认证和租户，不访问生产协调服务。历史版本只用于读记录。按 [R4 版本及安全要求](residency-r4-field.md) 取本次提交。B089 的 worker、Python SDK 和原生绑定须为同一批制品。
2. 缺少匹配制品时，在两端激活独立 CPython 3.11 环境，按[稳定版构建](datasystem-b089.md#编译与验收入口)用现场依赖缓存构建。普通主机 URMA 用 `-M on -T off -X off`，A 若还需要异构对象支持再选 `-X gpu`。旧 `-T on` 依赖 MLCacheDirect，历史同机测试是主存注册加 H2D。该选项不提供 R4 的 GPU 目的导出。B 不开 `enable_pipeline_h2d`。
3. 先确定实际设备及 EID 索引，再启动测试 worker 和使用 URMA 的客户端。B089 的 `common/constants.h` 与 `common/rdma/urma_manager.cpp` 读 `DS_UB_DEV_NAME` 和 `DS_UB_DEV_EID`，默认 `bonding_dev_0` 和 0。错误文本中的 `DS_URMA_DEV_NAME` 不是实际变量。找不到指定设备时可能选择 bonding，必须核对日志 `urmaDeviceName =`。旧 `urma_connection_size` 已忽略。worker 选路与插件的 rails 分开确认。
4. 仅需新起隔离 worker 时，在各自独立实例目录执行下例。地址变量填经批准的 host:port，`POOL_MB` 按预算，`EID_INDEX` 是本端可用索引。使用站点现有的认证参数。已有实例先核对实际启动参数，不重复启动。

```bash
: "${DEV:?}" "${EID_INDEX:?}" "${WORKER_ENDPOINT:?}" "${ETCD_ENDPOINT:?}" "${POOL_MB:?}"
export DS_UB_DEV_NAME="$DEV" DS_UB_DEV_EID="$EID_INDEX"
dscli start -w --worker_address "$WORKER_ENDPOINT" --etcd_address "$ETCD_ENDPOINT" \
    --enable_urma true --enable_transport_fallback false --shared_memory_size_mb "$POOL_MB"
```

5. 两端从 onload_tests 根在隔离环境运行 `python -m pip install --no-index --no-build-isolation --no-deps -e .`，本地预装构建依赖。按[配置及目录身份探针](../hisparse-阶段一开发与双机测试.md#配置两个-worker)准备不含插件的基础配置，取实际 worker ID。A 配置 local=A、owner=B，B 取 local=owner=B。host 与 port 分字段，同一测试租户，独立 namespace，初始 `durable=false`，窗口先按 4 MiB 冒烟，再按试验预算调整。核对加载的 DSO，使用全新测试键检查 B 初始独占、A 首读内容、worker 的 UB 路径和设备计数。
6. 回到[部署准备](rh2d-residency-field.md#目标版本和准备)设置 PRIVATE 和部署证明文件。PRIVATE 只建一次。按该节在两端各自的新目录编译，A 开 CUDA 和 URMA，B 仅开 URMA。CMake 的 `URMA_INCLUDE_DIR` 应直接含 `urma_api.h`，历史 P2 程序若写 `<urma/urma_api.h>` 则搜索根上移一级。A 把 `HISPARSE_OPS_LIBRARY` 指向本轮 libhisparse_copy。站点服务把本轮 libhisparse_urma_writes 的真实路径交给 `load_write_library`，避免仍加载旧库。

```bash
python - <<'PY'
from importlib.metadata import entry_points
from yr.datasystem.lib import libds_client_py
from yr.datasystem.kv_client import KVClient
print("native NX", hasattr(libds_client_py.KVClient, "SetImmutableBatch"))
print("SDK NX", hasattr(KVClient, "set_immutable_batch"))
for group in ("rail_transports", "owner_endpoints", "destination_exporters"):
    print(group, sorted(ep.name for ep in entry_points(group="hisparse_onload." + group)))
PY
```

以上输出只在本机核对。选择的工厂在 A 当前解释器内必须各有且仅有一项。B 要运行与之匹配的服务端实现。若缺站点件，先用无插件基础配置验收普通 staged，不能因插件载入失败跳过所有主机测试。

## 4　恢复历史穿刺能力，明确现场依赖

**先在获准的现场目录查找，不从外部搬文件。** 私有交付根记作 `SITE_ONLOAD`，其下应能找到 `deliverables/`。同目录历史材料缺失时先按本页检查已部署能力，避免把缺文档和缺功能混为一谈。以下材料不随 onload_tests 发布。

| 现场材料 | 用于恢复什么 |
|---|---|
| `ENV_VERSIONS.md`、`getting_started_ubmem_urma.md` 第 7 节、`datasystem_on_urma_guide.md` | 本机实际版本、跨机设备、服务参数和旧补丁。其余章节有另一组节点的结果。历史 `-T` 构建仅用于复核旧服务 |
| `deliverables/01_docs/p2r7_urma_puncture_design.md`、`p2r8_code_walkthrough.md` | 先读架构及软件修改点，确认导出的是哪类分配、谁持有注册、谁提交 WRITE |
| `03_env/environment_baseline.md`、`01_docs/REBOOT-CONTINUE.md`、`01_docs/CHANGES.md` | 相对 deliverables 根，核对重启前后差异、平台故障和回滚边界。旧脚本只供审查 |
| `02_source_patches/MANIFEST.md`、`04_tests/test_methods.md`、`01_docs/p2r5c_result.md`、`p2r6_result.md`、`p2r11_result.md` | 核对实际交付内容、授权分配的单口读回、源类型和多口能力。历史手册中存在仅适用于旧主机的路径和假设 |
| 现场 `dualreg-site` 源码及配套构建、A 工厂和 B 服务启动记录 | 恢复 A/B 会话、反向 claim、源注册和队列管理。可在本地已知项目目录查找 `dualreg_site/endpoint_a.py`、`exporter_a.py`、`server_b.py`、`native/hs_site.c`。只找到已安装包时记录版本、来源和实际能力 |

历史 P2 在 A 额外依赖特定用户态 CUDA 兼容副本提供 DMA-BUF 导出、`dmabuf_import` 维持 GPU 映射、`ubgpu_seg_r2` 提供 UB 段，以及可容纳导出范围的 BAR1 窗口。记录中曾从 32 GiB 回落到 256 MiB。实际可映射范围要重新验证，32 GiB 不能当作所有实现的硬性要求。A 的 `p2r3_server` 和 B 的 `ubgpu_urma_writer` 是独立进程。原系统内核、UB 栈和 NVIDIA 核心模块当时未整体替换。普通 CUDA kernel 成功不证明可以导出 DMA-BUF。

**对现有快照的复核发现三处构建问题。** `kernel/dmabuf_import.h` 为空，相应 Kbuild 混入头文件内容，`userspace/Makefile` 是旧内核目标。兼容库副本也未随文档提供。下面只检查文件结构，不执行现场脚本。若命中，按交付包 README 回到现场权威 probes、构建记录或已审核制品，核实完整源、版本、模块签名和加载状态。不要直接 make 或把说明书当可部署制品。

```bash
: "${SITE_ONLOAD:?}"
pkg="$SITE_ONLOAD/deliverables/02_source_patches"
for f in kernel/dmabuf_import.h kernel/Kbuild.dmabuf_import kernel/ubgpu_seg_r2.c \
         userspace/Makefile userspace/p2r3_server.c userspace/ubgpu_urma_writer.c; do
    if [[ ! -s "$pkg/$f" ]]; then printf 'missing-or-empty %s\n' "$f"; fi
done
if grep -Eq '^#(ifndef|include|define)' "$pkg/kernel/Kbuild.dmabuf_import"; then
    echo 'review Kbuild and header separation'
fi
if grep -Eq 'obj-m|KDIR|/lib/modules/' "$pkg/userspace/Makefile"; then
    echo 'review userspace build targets'
fi
```

**恢复顺序。** 先让平台维护方确认该主机获准的 GPU 导出实现、内核匹配和 BAR1 覆盖。再用批准的测试分配做导出、注册、同一分配单口写入、消费流读回和释放，逐口复验。然后验证 PyTorch 实际 allocator 和子视图，再接第 5 节。重启、驱动重载、进程迁移或拓扑改变后重新创建 context、会话、段及授权。不得复用旧地址、文件描述符、令牌、段句柄或旧日志中的设备映射。

R4 授权只覆盖隔离测试及用户态工程改造。历史现场曾发生节点故障。缺受支持的导出能力、PCI 资源、签名模块或依赖时，记录需要平台侧处理的具体条件。不要照搬旧二进制修改、PCI 资源变更、模块装卸、重启或全局清理操作。只有用户态接线缺失时，继续自主补齐插件、测试与回滚，不要直接把问题交还操作者。

## 5　把独立样例和双注册插件改成集成的 GPU provider

[共享包入口](../../pyproject.toml) 只声明 `hisparse_onload.rail_transports` 下的 `registered`。A 的另外两个工厂及 B 的认证服务由现场提供。沿用已批准的认证、加密、授权与连接管理。配置示例见 [provider 接口](rh2d-provider-field.md#两端开发接口)，工厂名必须换成实际声明。先保留原主机插件作对照，增加独立版本，确保入口唯一。按下表从左到右检查。

| 位置 | 已有入口 | 现场改造与验收 |
|---|---|---|
| A 连接 | [open_registered_transport](../../hisparse_onload/providers.py) 先构造 `owner_endpoint`，再交给 `destination_exporter` | 包装已认证 B 会话并报告逐路限制。先初始化 SDK，再按站点契约复用进程内 URMA 初始化。旧 B 服务每进程只建一个 session，切换 rail 集合时先排空专用会话，再重建或实现按会话隔离。核实实际 rail 集合和反向通道 |
| A 主存槽 | [RegisteredRailTransport._export_bound](../../hisparse_onload/registered_transport.py) 对 HostSlot 直接调用 `dst.export` | 保留已验收的 `register_host_slab` 和一次性 `claim_host_slot`，同一槽被 URMA、CUDA 注册。槽验收不调用普通 tensor 的导出 |
| A 普通 DRAM | [NativeHostCacheExporter.__call__](../../hisparse_onload/urma_host_cache.py) 委托给原站点回调 | 补齐 `stream=None` 的普通 CPU tensor 子视图注册、可见性和撤销。旧插件的占位回调会使 `dram-first` 失败。检查实际可写区间和相邻 64 B 哨兵，不得扩大授权到其他请求 |
| A GPU 热槽 | 同一回调接收 `dst, stream, rails` | 用获准接口取得调用方真实分配及子视图，处理生产流依赖，绑定设备、代际、会话、偏移、长度和写权限。返回含 `descriptor`、`wait_visible`、`release` 的对象。保持分配存活，指定消费流必须看到写入。禁止用另一块可导出的显存、D2D 或本地主存中转冒充 required |
| B 对象和导入 | [NativeHostSlotRegistrar.__call__](../../hisparse_onload/urma_host_cache.py) 只识别主机槽 grant，其余委托给 `register_slices` | 实现普通 DRAM 和 GPU 两种目的授权的 import。由服务端在本会话解析源对象身份、摘要和租约。逐路验证同一目标、可见长度和源区间，返回 [OwnerRegistration](../../hisparse_onload/urma_owner.py)。原生句柄只在本进程有效，禁止经 RPC 发送裸地址作为授权 |
| B 提交与回收 | [open_registered_pool_endpoint](../../hisparse_onload/urma_owner.py) 和 [原生绑定](../../hisparse_onload/native/urma_binding.h) | 初次用单路、单组、每 WR 完成。B 先确认所有已受理 WR 终态与设备排空，再由 A 确认消费流可见，最后释放。共享 JFC 必须从首次 post 到 drain 全程独占或有可靠分发，不能只锁 poll。超时或撤销不明时隔离源、目标和注册，禁止盲重试 |

普通 DRAM 源优先使用授权覆盖且与真实 view 同进程、同 context、同地址的注册或受限 slice。源是 LOCAL_ONLY，双注册主存目标按本仓实现为 READ 加 WRITE，B 端导入 WRITE。不要沿用历史原子实验的权限集合。非对齐、跨段、OBMM 映射和多设备分别验收。

部分 B089 WRITE 成功时 `completion_len` 曾为零。保留原始状态和计数，先在当前设备和当前 opcode 上逐字节验证。只有已证实该约定时才可在 B 的 `open_registered_pool_endpoint` 显式设置 `posted_length_on_zero=True`，按已受理且匹配的 WR 记账。不得在多层重复补记。非零短写、未知或重复 WR、错误状态均不能补为成功。记账字节与物理流量分别报告。

## 6　逐级验收并转入 R4

各探针输出限现场临时目录。用以下配置分开排错。所有配置共享相同测试租户、窗口和真实 worker 身份。变更插件、拓扑或编译产物后重新生成[部署证明](hisparse-route-comparison.md#准备现场清单与私钥)，重跑整组。

- `A_CONFIG` 是最终配对配置，local=A、owner=B，默认 staged，无预置 host_cache。两臂通过参数覆盖 mode。未能提供 GPU 插件时先用基础配置跑 staged。
- `SLOT_CONFIG` 是带已恢复的主存 provider 的配置，不预填 host_cache。探针自行创建 3 个槽。需声明 multirail 和 registered 以及站点工厂。只在具备该插件时执行槽探针。
- `DIRECT_CONFIG` 使用 required、multirail、registered 以及实际能导出普通 DRAM 和 GPU 的站点工厂，`RAIL_0` 取其中一条。双路另备 `DUAL_CONFIG`。不同代插件不要冒用相同构建摘要。

```bash
: "${PRIVATE:?}" "${A_CONFIG:?}" "${A_ID:?}" "${B_ID:?}"
for mode in staged required; do
    rc=0
    python -m onload_tests.provider_preflight --config "$A_CONFIG" --mode "$mode" \
        >"$PRIVATE/preflight-$mode.json" || rc=$?
    printf '%s preflight rc=%d\n' "$mode" "$rc"
done
```

预检 0 只确认本地依赖，输出中 `live_transfer_verified=false`。77 表明缺能力，1 表明执行或配置错误。先读具体检查结果并尝试修复。先在 A 运行 R4 第 1 节的 CPU 和 CUDA 测试，再按下列顺序分别执行实物探针。失败时仅停止相关路径。每次重测使用新输出目录。

```bash
rc=0
python -m onload_tests.staged_fill_probe --config "${SLOT_CONFIG:?}" \
    --owner-id "$B_ID" --consumer-id "$A_ID" --output "$PRIVATE/host-slots.json" || rc=$?
case "$rc" in
    0) echo '确认主存槽报告' ;;
    77) echo '主存槽插件缺能力，单列受阻' ;;
    *) echo '主存槽验收失败，查看报告并检查是否安全排空' >&2; exit "$rc" ;;
esac
```

```bash
: "${DIRECT_CONFIG:?}" "${RAIL_0:?}"
for target in dram gpu; do
    flags=()
    if [[ $target == gpu ]]; then flags+=(--single-gpu-view); fi
    rc=0
    python -m onload_tests.rail_field --target "$target" --config "$DIRECT_CONFIG" \
        --owner-id "$B_ID" --consumer-id "$A_ID" --run-id "$(python -c 'import uuid; print(uuid.uuid4().hex)')" \
        --rail "$RAIL_0" --message-bytes 8388608 --total-depth 2 --iterations 1 --warmup 0 \
        --concurrency 1 --endpoint-only "${flags[@]}" >"$PRIVATE/single-$target.json" || rc=$?
    case "$rc" in
        0) printf '检查 %s 探针结果和计数\n' "$target" ;;
        77) printf '%s 缺能力，检查原因与释放状态\n' "$target" ;;
        *) printf '%s 失败，先排障并确认排空\n' "$target" >&2; exit "$rc" ;;
    esac
done
```

上例仅做单口功能验证，要求该路支持至少 2 个在途 WR。源对象至少 8 MiB，须预留足够容量并将窗口调到能容纳该对象和在途操作，不能沿用 4 MiB 冒烟窗口。若只有普通 DRAM 导出受阻，先记录失败并定位，再独立测具备条件的 GPU 路径。两条物理口可用时，按[双口探针](rh2d-residency-field.md#首先证明数据路径)依次测试 first、second、both。各端缺少可归因计数时，从 PROBE 数组去掉两项 `--traffic-counter` 和 `--counter-unit-bytes`，改用 `--endpoint-only`。两个逻辑连接均提交、两个物理端口确实搬运、同一次写入在硬件上交叠，必须分别证明。

| 验收操作 | 可以进入下一步的证据 |
|---|---|
| 普通 staged | B 初始独占，A 读回内容正确，worker 数据面确走 UB，确认无 TCP 数据回退。无需等 GPU 导出插件 |
| 双注册槽 | `VERIFIED`，4 页、16,384 B，未污染相邻槽和 GPU 哨兵，无整页 CPU 填充复制，隔离和泄漏为零。缺插件只影响该组 |
| 普通目的与真实 GPU 子视图 | 核对内容、哨兵、流可见性、各路 WR 和字节。单口优先。双口必须同一次分配、同一目标子视图、互不重叠的片段和完整并集。没有物理计数不宣称带宽来自两个口 |
| 集成稀疏读 | 按[功能准入命令](rh2d-residency-field.md#首先证明数据路径)单独运行 `field_campaign gate`，不要重复执行旧示例后半段的槽探针。其 view 从 1,024 B 页选择 256 B，校验 320 B 保护区。required 必须无 A 主机物化、无回退、无抽样 A 副本。还要有 3 页、24 token 前缀、attention、purge 和窗口归零 |
| 转入性能矩阵 | 最终 A_CONFIG 应使用通过物理探针的实际插件及 rail 集合，切换时先排空旧会话并重新绑定。用该配置重新执行 gate。仅在实际 GPU 路径和 `PAIRED_FUNCTIONAL_READY` 均通过后设 `ROUTES=both`。只通过 `STAGED_FUNCTIONAL_READY` 时设 `ROUTES=staged`，先测其余四路。单口通过、双口受阻时保留单口 required 并单列双口缺项 |

把版本差异、已恢复和待改造的组件、设备实选、能力分项、阻塞接口或错误类型、下一项实验写入同一份[现场试验表](residency-r4-field.md)。复用原有归档预算，禁止外发配置、日志、补丁、地址、令牌或设备描述符。
