# GPU 直接访问 UB 内存池 —— 穿刺阶段详细设计

| 项目 | 内容 |
|---|---|
| 文档版本 | v0.2 |
| 日期 | 2026-12-08 |
| 阶段 | 穿刺（PoC）阶段，允许修改 kernel / nvidia 驱动 / UB 软件栈 |
| 代码基线 | OLK-6.6（`drivers/ub/*`、`drivers/iommu/hisilicon/ummu-core`）、obmm 1.2.0、umdk/ubs-comm/ubs-mem 当前归档、open-gpu-kernel-modules 620.85.02 |
| 硬件基线 | 2 台 UB 互联设备：A 为 obmm 导出方，B 挂一张 RTX 4090D |
| 已有验证 | 实验 1：用户态 `cuMemHostRegister` 后 `cudaMemcpy`/kernel 访问 obmm 导入内存；实验 2：内核态 UVM SYS aperture 直接 CE 搬运（`test/nvidia_dma_test_obmm.c`） |
| 读者 | 内核/驱动开发、CUDA 开发、UB 软件栈开发 |

标注约定：**[代码]** 有源码行号支撑；**[公开]** 公开规范/文档；**[待确认]** 穿刺阶段必须用实验回答；**[推断]** 由代码结构推出但未逐行验证。

---

# 第一部分 分析

## 1. 需求分析

### 1.1 背景与目标

host 侧通过灵衢（UB）互联，GPU 作为卡侧设备接入。目标是让 GPU 成为 UB 内存池的“一等访问者”，实现 host 侧内存池在卡侧的资源共享。穿刺阶段聚焦两条数据路径：

- **路径 A（ubmem 直通）**：本地 GPU 的 CE/SM 经 PCIe 直接读写 obmm 导入的远端内存窗口（内存语义）。远端 DRAM ↔ 本地 HBM 不经过本地 DRAM。
- **路径 B（URMA + PCIe）**：本地 UB 引擎（udma）执行 URMA WRITE/READ 时，把本地 GPU HBM 当作本地 segment，经 PCIe 直接读写 GPU BAR1（RDMA 语义）。同样不经过本地 DRAM。

### 1.2 功能需求

| 编号 | 需求 | 路径 | 阶段 |
|---|---|---|---|
| FR-1 | GPU 进程能把 obmm 某个 `mem_id` 的导入内存块注册进 GPU 地址空间，之后 `cudaMemcpy` 与自定义 kernel 可读写 | A | P1 |
| FR-2 | 支持 ubs-mem 多块池（VA 连续、块间 PA 不保证连续）的逐块注册与统一寻址表 | A | P1 |
| FR-3 | GPU 访问前取得所有权，访问后归还；归还前完成 GPU 侧同步，保证数据到达远端 DRAM | A | P1 |
| FR-4 | 内核能把一段 PA（GPU BAR1 偏移）注册为 URMA 本地 segment，并导出可被 `urma_import_seg` 导入的 token | B | P2 |
| FR-5 | 远端（或本地 loopback）对该 segment 做 RDMA WRITE 后，GPU kernel 能读到；GPU 写 HBM 并同步后，远端 RDMA READ 能读到 | B | P2 |
| FR-6 | 注册/导出/卸载各阶段有明确错误码与资源回收路径 | A/B | P1/P2 |
| FR-7 | 所有改动可通过编译开关关闭，默认行为与现有栈一致 | A/B | 全部 |
| FR-8 | 提供 dma-buf 形式的 UB 内存导出与 GPU 导入通路，替代 IO memory 注册 | A | P3 |
| FR-9 | 提供显式 PA 注册的 URMA segment 路径，不依赖内核 VA 映射 | B | P4 |

### 1.3 非功能需求

| 编号 | 需求 |
|---|---|
| NFR-1 | 给出两条路径的带宽/延迟曲线（4KB～256MB），作为架构决策依据 |
| NFR-2 | 一致性测试矩阵全部通过（§10.1） |
| NFR-3 | 穿刺代码规模可控（A 用户态 < 1k 行，B 内核态 < 1k 行），可独立编译/卸载 |
| NFR-4 | 不依赖 CUDA 未公开行为：路径 A 使用已验证的 IO memory 注册；路径 B 使用导出符号 `nvidia_p2p_get_pages` |
| NFR-5 | 不破坏现有栈：obmm/urma/nvidia 默认路径的回归测试通过 |

### 1.4 约束与假设

| 编号 | 内容 | 级别 |
|---|---|---|
| AS-1 | B 节点 GPU 的 SMMU 流当前为 identity/bypass（实验 2 直接用 PA 成功） | [待确认] 核对 `iommu.passthrough`、`smmu.bypassdev`、IORT |
| AS-2 | obmm FD 形态的 shmdev mmap 为 `VM_PFNMAP\|VM_IO`，缺页时插 PFN，无 struct page | [代码] `drivers/ub/obmm/obmm_shm_dev.c:845-860`、`obmm_import.c:325-356` |
| AS-3 | 每个 `mem_id` 块内 PA 连续、块间不保证连续 | [代码] `obmm_import.c:388-403`（`imp->pa + offset`） |
| AS-4 | 路径 B 依赖 GPU BAR1 以 ReBAR 方式 1:1 暴露 HBM | [待确认] `lspci -vvv` |
| AS-5 | URMA 内核态 segment 走 kernel SVA：UBA = 内核 VA，UMMU 走 CPU 页表翻译 | [代码] `hw/udma/udma_tid.c:45-89`、`udma_segment.c:592-607,119-145` |
| AS-6 | 穿刺阶段仅 root 可用，不处理多租户权限隔离 | 约定 |

### 1.5 术语表

| 术语 | 含义 |
|---|---|
| decoder 窗口 | B 节点上一段物理地址区间（`UB_BUS_CTLn`），访问它等价于访问 A 节点 DRAM |
| mem_id | obmm 导入块句柄，对应 `/dev/obmm_shmdev{mem_id}` |
| IO memory 注册 | nvidia RM 的 `NVOS32_DESCRIPTOR_TYPE_OS_IO_MEMORY` 路径：`follow_pfn` → `dma_map_resource` → SYS aperture PTE |
| ksva | UMMU 的 kernel SVA：设备按内核 VA 访问，由 UMMU 走 CPU 页表翻译 |
| token_id / token | URMA 远端访问本地 segment 所需的标识与安全令牌 |
| 所有权 | obmm 的写入/读取独占权，切换时执行 HHA 刷 cache 与 UB 写队列排空 |

---

## 2. 场景分析

### 2.1 场景清单

| 编号 | 场景 | 发起方 | 数据方向 | 路径 | 穿刺覆盖 |
|---|---|---|---|---|---|
| SC-1 | GPU 读取远端内存池（权重/KV 加载） | 本地 GPU 进程 | A DRAM → B HBM | A | 是（P1） |
| SC-2 | GPU 计算结果写回远端池 | 本地 GPU 进程 | B HBM → A DRAM | A | 是（P1） |
| SC-3 | 远端推送数据到本地 HBM | 远端进程 | A DRAM → B HBM | B | 是（P2，loopback 代替远端） |
| SC-4 | 远端读取本地 HBM | 远端进程 | B HBM → A DRAM | B | 是（P2） |
| SC-5 | 所有权/令牌的控制面协商 | 两端 CPU | 控制消息 | A/B | 否（穿刺用文件/参数手工交换） |
| SC-6 | 多块池、跨块访问 | 本地 GPU 进程 | 双向 | A | 是（P1） |
| SC-7 | 异常：远端 unimport/崩溃、本地进程崩溃 | — | — | A/B | 部分（错误码验证） |

### 2.2 SC-1：GPU 读取远端内存池

**参与者**：A 节点 obmm 导出方；B 节点 GPU 进程（含 `libubgpu`）；nvidia.ko；obmm 内核。

**前置条件**：A 已 `obmm_export`；B 已 `obmm_import` 得到 `mem_id`；B 进程为 root；`hisi_soc_hha` 已加载。

**主流程**：

```
B 进程                      libubgpu                nvidia.ko                 obmm 内核            A 节点
  │  attach(mem_ids)          │                        │                         │                   │
  │──────────────────────────►│ open shmdev(O_SYNC)    │                         │                   │
  │                           │ mmap(MAP_SHARED)       │                         │                   │
  │                           │ cuMemHostRegister(IO) ─►│ follow_pfn → dma_map_resource → SYS PTE │
  │  acquire(READ)            │                        │                         │                   │
  │──────────────────────────►│ obmm_set_ownership ─────────────────────────────►│ HHA INVAL         │
  │  cudaMemcpy(HBM ← dev_va) │                        │ CE 发 PCIe MemRd ──► decoder ──► UB ──► DRAM │
  │  kernel 读 dev_va         │                        │                         │                   │
  │  release()                │                        │                         │                   │
  │──────────────────────────►│ cudaDeviceSynchronize; obmm_set_ownership(NONE) ─►│                   │
```

**异常流程**：注册失败（非 root / 跨 VMA / PFN 不连续）→ 返回 `UBGPU_E_REG`；`set_ownership` 返回 `-EOPNOTSUPP` → HHA 未加载；传输中 A 侧 `obmm_unimport` → PCIe 读返回总线错误或旧数据（穿刺不处理，文档记录）。

**数据路径**：HBM ◄─ PCIe ◄─ RC ◄─ UBC(decoder) ◄─ UB ◄─ A DRAM。

### 2.3 SC-2：GPU 写回远端池

与 SC-1 对称：`acquire(WRITE)` → GPU 写 → `cudaDeviceSynchronize` → `set_ownership(NONE)`（内核执行 WB_INVAL + `ub_write_queue_flush`）→ A 侧取得读所有权后读本地内存。关键约束：GPU 的 PCIe 写是 posted 的，**归还所有权前的 GPU 同步是数据到达远端的唯一保证**。

### 2.4 SC-3：远端推送数据到本地 HBM（路径 B）

**参与者**：远端进程（URMA WRITE）；B 节点 udma/ubcore；`ubgpu_seg.ko`；nvidia.ko（`nvidia_p2p_get_pages`）；B 节点 GPU kernel。

**前置条件**：P0 判定通过；B 进程已 `cudaMalloc` 并调用 `UBGPU_SEG_IOC_REG`；远端已 `urma_import_seg`。

**主流程**：

```
B 进程(CUDA)      ubgpu_seg.ko        ubcore/udma        UMMU         GPU
  │ cudaMalloc      │                   │                │            │
  │─REG(dptr,len)──►│ nvidia_p2p_get_pages → hbm_pa       │            │
  │                 │ ioremap_wc(BAR1+hbm_pa) = kv        │            │
  │                 │ ubcore_register_seg(va=kv,udata=NULL)► ksva grant │
  │◄─{ubva,token_id,token}               │                │            │
  │ 启动 kernel 轮询 HBM 标志位            │                │            │
  │                 │                   │                │            │
  远端: RDMA WRITE(eid, ubva, token) ──► udma ──UBA 查表──► BAR1 PA ──► PCIe ──► HBM
  远端: RDMA WRITE(标志位)  ─────────────► 同上（posted 写保序）──────────────► HBM
  │ kernel 看到标志，读取数据               │                │            │
```

**异常流程**：`ubcore_register_seg` 失败 → 归因到 ksva/校验（§10.4）；WRITE 完成但 HBM 无数据 → 互联不转发或 UMMU 翻译未到 BAR1；总线错误 → RC 拒绝下行。

### 2.5 SC-4：远端读取本地 HBM（路径 B）

kernel 写 HBM → `__threadfence_system()` + 流同步 → 控制面放行 → 远端 RDMA READ → udma 发 PCIe MemRd 到 BAR1 → GPU 返回 CplD → UB 响应包 → 远端。

### 2.6 SC-6：多块池

ubs-mem `ubsmem_shmem_lookup` 返回 `mem_id_list[]`，每块单独 attach；`ubgpu_pool_dev_addr` 把“池偏移”翻译为“块号 + 块内偏移”，跨块请求返回 `UBGPU_E_CROSS_BLOCK`，由调用方拆分。

### 2.7 场景与需求映射

| 场景 | FR |
|---|---|
| SC-1/SC-2 | FR-1、FR-3、FR-6 |
| SC-6 | FR-2 |
| SC-3/SC-4 | FR-4、FR-5、FR-6 |
| SC-7 | FR-6 |
| 全部 | FR-7 |

---

## 3. 可行性分析

### 3.1 证据分级

| 结论 | 级别 | 依据 |
|---|---|---|
| decoder 窗口是 SoC 地址空间中的普通区间，GPU 可作为 PCIe master 访问 | 实验 + [代码] | 实验 2；`drivers/ub/ubfi/ubc.c:171-196,381-397` |
| nvidia 对 PFNMAP 内存走 IO memory 描述符并 `dma_map_resource` | [代码] | `escape.c:161-178`、`os-mlock.c:165-208`、`osmemdesc.c:474-507`、`nv-dma.c:922-955` |
| GPU 的 SYS aperture 地址是 DMA 地址，UVM 不校验 PFN 合法性 | [代码] | `uvm_hal_types.h:181-200`、`uvm_mem.c:948-957` |
| nvidia dma-buf 导入按 sg 的 dma 地址写 PTE，不要求 struct page | [代码] | `uvm_va_range_dmabuf.c:229-253`、`nv-dmabuf.c:905-1000` |
| `nvidia_p2p_get_pages` 仅支持 GPU 常驻内存，64KB 对齐 | [代码] | `nv-p2p.h:157-174` |
| UMMU 现有映射通过 `iommu_map_sgtable`，要求 sg 带 page | [代码] | `core_matt.c:65-97` |
| 内核态 URMA segment 走 ksva，UBA = 内核 VA | [代码] | `udma_tid.c:45-89`、`udma_segment.c:592-607` |
| PCIe posted/non-posted 事务与完成规则 | [公开] | PCIe Base Spec |
| UB 同时支持内存语义与消息语义 | [公开] | UB 协议发布材料、obmm/umdk 文档 |
| UB 引擎的访问能被 RC 下行转发到 GPU BAR1 | **[待确认]** | S1/S2 实验 |
| UMMU 接受 BAR1 PA 作为 stage-1 输出 | **[待确认]** | S2 |
| UMMU ksva 走查接受 ioremap 的内核映射属性 | **[待确认]** | S2 |
| GPU 写入与 UB 引擎 ACK 之间的顺序边界 | **[待确认]** | C-B3 |

### 3.2 路径 A 可行性

| 维度 | 结论 |
|---|---|
| 硬件通路 | 已由实验 1/2 证明：GPU → RC → UBC(decoder) → UB → 远端 DRAM |
| 软件通路 | IO memory 注册已验证；约束为 root、单 VMA、PA 连续、`IOMEMORY` flag（已 deprecated） |
| 一致性 | 依赖 obmm 所有权协议（CPU 侧 ioctl）+ GPU 同步；GPU 不受所有权机制强制约束，仅靠协议 |
| 剩余风险 | SMMU 模式变化、`IOMEMORY` flag 后续移除、`obmm_switch` 导致映射悬空 |
| 结论 | **可行**，P1 直接实现；产品化走 A-2 |

### 3.3 路径 B 可行性

| 前提 | 内容 | 当前状态 | 判定方法 |
|---|---|---|---|
| P1 | BAR1 以 ReBAR 1:1 暴露 HBM | 未验证 | `lspci -vvv` |
| P2 | UB 引擎访问可被 RC 下行转发到 GPU | 未验证，最可能失败 | S1（CPU 代理）+ S2（UB 引擎） |
| P3 | UMMU 允许映射 BAR1 PA（或 ksva 接受 ioremap VA） | 未验证 | S2 |

软件改动量：B-min 零 ubcore 改动；B-pa 约 4 个文件、每个文件 < 60 行。结论：**软件可行，硬件可达性待判定**；判定不成立时由“URMA + 本地 pinned 池”级联兜底。

### 3.4 备选方案对比

| 方案 | 本地 DRAM 落地 | 远端可推送 | 新硬件依赖 | 改动量 | 结论 |
|---|---|---|---|---|---|
| A：ubmem 直通 | 无 | 否 | 无 | 零 / 小 | 主路径（本地拉/推） |
| B：URMA + PCIe 直达 HBM | 无 | 是 | P2P 未验证 | 中 | 穿刺验证 |
| C：URMA + pinned 池 + CE | 有 | 是 | 无 | 零 | B 不成立时的兜底 |
| D：obmm NUMA 形态 + 普通 pinned 注册 | 无 | 否 | 无 | 零 | 备选，所有权模型待确认 |
| E：HMM 迁移 | 无 | 否 | 无 | 零 | 非一致平台风险高，不采用 |

---

## 4. 穿刺说明

### 4.1 穿刺目标

用最小改动回答四个问题：

1. GPU 能否以产品化接口（非 deprecated flag）稳定访问 ubmem 池？（A-1 → A-2）
2. UB 引擎能否把 GPU HBM 当作本地 segment 直接写入？（P2）
3. 两条路径的带宽/延迟基线是多少？（NFR-1）
4. 所有权协议与 GPU 同步能否形成可靠的一致性闭环？（C-A1~A4）

### 4.2 穿刺范围

| 允许修改 | 本阶段实际修改 |
|---|---|
| 内核（OLK-6.6） | 新增 `ubgpu_seg.ko`（独立模块）；P4 才改 ubcore/udma/ummu-core |
| nvidia 驱动 | P1/P2 不改；P3 增加一个薄 ioctl |
| UB 软件栈 | P1/P2 不改；P3 新增 obmm dma-buf exporter（编译开关） |
| 用户态 | 新增 `libubgpu` 与测试程序 |

**不做**：多 GPU、容器、安全加固、性能调优、ubs-comm/NCCL 集成、正式 ABI。

### 4.3 阶段与出口判据

| 阶段 | 内容 | 出口判据 |
|---|---|---|
| P0 | 前提判定（SMMU、ReBAR、拓扑、CPU 经 BAR1 访问 HBM） | §10.4 判定表填完 |
| P1 | A-1 实现 + 一致性矩阵 + 性能基线 | FR-1~3、FR-6；C-A1~A4、C-E1 通过 |
| P2 | B-min 实现 + loopback | FR-4~5；或得出 P2/P3 不成立的硬结论 |
| P3 | A-2：obmm exporter + nvidia 薄 ioctl | dma-buf 导入后 C-A1~A4 通过 |
| P4 | B-pa：显式 PA 注册 | C-B1~B3 通过且不依赖 ioremap |

### 4.4 失败判据与归因

| 现象 | 结论 | 后续 |
|---|---|---|
| P1 注册失败且排除权限/对齐/VMA | nvidia 路径不适用 | 转 A-2 |
| P2 S1 CPU 读不到 BAR1 | RC 不下行 | 路径 B 终止，采用方案 C |
| P2 S2 ksva 注册失败 | UMMU/校验拒绝内核 VA | 转 B-pa |
| P2 S2 注册成功但 HBM 无数据 | 互联/翻译未达 BAR1 | 路径 B 终止 |
| P2 S2 数据偶发旧 | 顺序问题 | 增加标志协议，C-B3 压测 |

### 4.5 回退

所有改动挂在编译开关下（`CONFIG_OBMM_DMABUF`、`CONFIG_UBDMA_PA_SEG`、`NV_CONFIG_UBGPU_DMABUF_IOCTL`）；穿刺模块不进入主线发行版；A-1 为纯用户态，删除即回退。

---

# 第二部分 设计

## 5. 架构分层设计

### 5.1 分层图

```
┌────────────────────────────────────────────────────────────────────────┐
│ L5 应用层：tinygrad 算子 / 自定义 CUDA 程序 / 通信插件                  │
├────────────────────────────────────────────────────────────────────────┤
│ L4 运行时库层（用户态）                                                 │
│   libubgpu：池注册、地址表、所有权协议、错误封装                         │
├───────────────────────────────┬────────────────────────────────────────┤
│ L3 穿刺模块层（内核）          │ L3' 对端控制面（A 节点）               │
│   ubgpu_seg.ko（路径 B）       │   obmm 导出 / urma peer 进程           │
│   obmm_dmabuf（路径 A-2，P3）  │                                        │
├───────────────────────────────┼────────────────────────────────────────┤
│ L2 UB 内核栈                   │ L2' NVIDIA 内核驱动                    │
│   obmm.ko / ubcore / udma /   │   nvidia.ko（RM、p2p、dma-buf）         │
│   ummu-core                    │   nvidia-uvm.ko（SYS aperture）        │
├───────────────────────────────┴────────────────────────────────────────┤
│ L1 硬件：GPU(CE/SM, BAR1) ─ PCIe ─ RC ─ 互联 ─ UBC/udma ─ UB 链路 ─ A  │
└────────────────────────────────────────────────────────────────────────┘
```

### 5.2 各层职责

| 层 | 路径 A 职责 | 路径 B 职责 |
|---|---|---|
| L5 | 发起拷贝/访问 | 启动 kernel、轮询标志 |
| L4 | `cuMemHostRegister(IOMEMORY)`、地址表、所有权 | 通过 ioctl 触发注册，把 token 交给对端 |
| L3 | （P3）导出 dma-buf | 把 HBM PA 变成 URMA segment |
| L2 | obmm 提供窗口与所有权；ubcore 提供注册接口 | udma/ummu 完成 UBA→PA 翻译 |
| L2' | RM 建 SYS PTE；CE 发 PCIe 事务 | `nvidia_p2p_get_pages` 提供 HBM PA 并防迁移；GPU 作为 BAR1 目标 |
| L1 | GPU→RC→UBC→UB | udma→UMMU→互联→RC→BAR1→HBM |

### 5.3 模块清单与仓库布局

```
direct_urma/
├── ubgpu/                              # 路径 A 用户态（P1）
│   ├── include/ubgpu.h
│   ├── src/ubgpu_pool.c                # attach/detach/dev_addr
│   ├── src/ubgpu_ownership.c           # acquire/release
│   ├── test/ubgpu_test.c               # C-A1~A4、C-E1、带宽
│   └── Makefile
├── ubgpu_seg/                          # 路径 B 内核模块（P2）
│   ├── ubgpu_seg_main.c                # 字符设备、ioctl 分发、句柄表
│   ├── ubgpu_seg_hbm.c                 # nvidia_p2p_get_pages、BAR1、ioremap
│   ├── ubgpu_seg_urma.c                # ubcore_register_seg/unregister
│   ├── uapi/ubgpu_seg.h
│   ├── Makefile / Kconfig
│   └── test/ubgpu_seg_loopback_test.c  # 基于 umdk loopback 用例
├── OLK-6.6/drivers/ub/obmm/obmm_dmabuf.c        # 路径 A-2（P3）
├── OLK-6.6/drivers/ub/urma/...                   # 路径 B-pa（P4）
└── design/gpu_ub_puncture_design.md              # 本文档
```

---

## 6. 实现思路

### 6.1 路径 A

1. **先用已验证的 IO memory 注册打通完整协议**（A-1），因为它是零驱动改动、能立刻回答一致性与性能问题。
2. **逐块注册**：每个 `mem_id` 独立 open/mmap/register，天然满足“单 VMA、PA 连续”，多块池通过地址表拼成逻辑池。
3. **所有权协议嵌入库内**：`acquire/release` 必须成对，`release` 内部强制 `cudaDeviceSynchronize`，避免调用方遗漏同步导致远端读到旧数据。
4. **CPU 侧不映射 cacheable**：`O_SYNC` 得到 NC 映射，规避 B 节点 CPU cache 与 GPU 写入的别名问题。
5. **产品化用 dma-buf 替代**（A-2）：obmm 导出、nvidia 导入，解决权限/连续性/`obmm_switch` 三个问题。

### 6.2 路径 B

1. **先判定硬件可达性**：CPU 经 BAR1 读 HBM（S1）排除 RC 不下行的可能。
2. **零 ubcore 改动的穿刺**（B-min）：把 BAR1 区间 `ioremap` 成内核 VA，直接用现有 `ubcore_register_seg(udata=NULL)` 的 ksva 路径注册；若成立，说明“UB 引擎 → BAR1 → HBM”硬件通路存在。
3. **用现成 loopback 用例验证**：注册后在本机对自己的 segment 做 WRITE/READ，不依赖远端配合。
4. **产品化走显式 PA 注册**（B-pa）：`flag.pa` 分支 + `ummu_sva_matt_map_pa`，不依赖 ioremap 的映射属性。
5. **GPU 侧只做两件事**：`nvidia_p2p_get_pages` 取 PA 并防迁移；按 ReBAR 计算 `BAR1 + hbm_pa`。

### 6.3 关键取舍

| 决策点 | 选择 | 放弃项 | 理由 |
|---|---|---|---|
| A 的 GPU 侧导入 | RM OS 描述符（IO memory / dma-buf fd） | UVM `IMPORT_DMA_BUF` ioctl | 后者绑定在调用者自己的 UVM VA 空间，libcuda 的 VA 空间拿不到 |
| A 的块粒度 | 每个 mem_id 一次注册 | 合并多块 | 合并会跨 VMA 且 PA 不连续 |
| B 的穿刺方式 | ioremap + ksva | 直接改 ubcore | 零改动即可验证硬件通路 |
| B 的 UBA | B-min 取内核 VA；B-pa 取 PA | 人工分配 UBA | 避免与进程 VA 冲突 |
| B 的验证 | loopback | 两节点 | 变量少、可重复 |
| C 兜底 | pinned 池 + CE | — | 零改动 |

---

## 7. IPO 设计（输入 → 处理 → 输出）

### 7.1 路径 A（libubgpu）

| 函数 | 输入 | 处理 | 输出 |
|---|---|---|---|
| `ubgpu_pool_attach` | `mem_ids[]`、`nr`、`block_len`（可选） | 逐块：open(`O_SYNC`) → mmap → `cuMemHostRegister(IOMEMORY)` → `cuMemHostGetDevicePointer` | `ubgpu_pool_t` 填充；`0/-UBGPU_E_*` |
| `ubgpu_pool_dev_addr` | 池、`offset`、`len` | 定位块号、检查不跨块 | `CUdeviceptr`；跨块返回 `-UBGPU_E_CROSS_BLOCK` |
| `ubgpu_pool_acquire` | 池、`prot` | 逐块 `obmm_set_ownership(prot)` | `0/-UBGPU_E_OWN` |
| `ubgpu_pool_release` | 池 | `cudaDeviceSynchronize` → 逐块 `obmm_set_ownership(PROT_NONE)` | `0/-UBGPU_E_SYNC/-UBGPU_E_OWN` |
| `ubgpu_pool_detach` | 池 | 逐块 unregister → munmap → close | `0/-UBGPU_E_*` |
| `ubgpu_test` | 用例号、块列表 | 执行 C-A1~A4/C-E1/带宽用例 | PASS/FAIL + 带宽表 |

### 7.2 路径 B（ubgpu_seg.ko）

| 函数 | 输入 | 处理 | 输出 |
|---|---|---|---|
| `ubgpu_seg_reg_handler` | `dptr`、`len`、`access`、`bdf` | 校验 → 取 HBM PA → 合并连续段 → ioremap → ubcore 注册 → 建句柄 | `handle`、`runs[]{ubva,len}`、`token_id`、`token` |
| `ubgpu_seg_hbm_map` | `dptr`、`len`、`pdev` | `nvidia_p2p_get_pages` → 按 `page_table` 合并连续 PA → `bar1 + pa` → `ioremap_wc` | `page_table`、`kv`、`runs[]` |
| `ubgpu_seg_urma_register` | `ub_dev`、`kv`、`len`、`access` | 填 `ubcore_seg_cfg` → `ubcore_register_seg(NULL)` | `tseg`、`token_id`、`token` |
| `ubgpu_seg_unreg_handler` | `handle` | `ubcore_unregister_seg` → `iounmap` → `nvidia_p2p_put_pages` → `ubcore_put_device` | `0/errno` |
| `ubgpu_seg_loopback_test` | `handle` 导出的 token | import → WRITE → kernel 校验 → 写 → READ 校验 | PASS/FAIL |

### 7.3 扩展（P3/P4）

| 模块 | 输入 | 处理 | 输出 |
|---|---|---|---|
| `OBMM_SHMDEV_GET_DMABUF_FD` | `mem_id` 的 shmdev fd | 构造 exporter（块 PA 区间） | dma-buf fd |
| `obmm_dmabuf_map` | importer `device` | 逐 PA 区间 `dma_map_resource` → sg | `sg_table` |
| `NV_ESC_UBGPU_IMPORT_DMABUF_FD` | dma-buf fd | RM OS 描述符（fd 类型） | `hMemory` |
| `udma_register_seg(pa)` | UBA、PA、len、access | 跳过 pin → `ummu_sva_matt_map_pa` 本地/远端 tid | `tseg` |

---

## 8. 实现设计

### 8.1 libubgpu

**数据结构**

```c
struct ubgpu_block {
    uint64_t   mem_id;
    int        fd;
    void      *host_va;
    size_t     len;
    CUdeviceptr dev_va;
    int        registered;
};
struct ubgpu_pool {
    struct ubgpu_block *blocks;
    uint32_t   nr_blocks;
    int        owned;
    int        owned_prot;
    char       err[256];
};
```

**attach 算法**

```
for i in 0..nr-1:
    path = "/dev/obmm_shmdev%" PRIu64
    fd = open(path, O_RDWR | O_SYNC)                       # NC 映射
    len  = block_len ? block_len : ioctl_query_len(fd)      # 见 §9.1 待确认
    host_va = mmap(NULL, len, PROT_READ|PROT_WRITE, MAP_SHARED, fd, 0)
    cuMemHostRegister(host_va, len, CU_MEMHOSTREGISTER_IOMEMORY)
    cuMemHostGetDevicePointer(&dev_va, host_va, 0)
```

失败时逆序回收已注册的块。

**地址翻译**

```
dev_addr(offset, len):
    遍历块累积偏移，定位 block[i] 使 offset ∈ [base_i, base_i+len_i)
    若 offset + len > base_i + len_i → -UBGPU_E_CROSS_BLOCK
    return block[i].dev_va + (offset - base_i)
```

**所有权**

`acquire(prot)` 要求 `owned == 0`；`release` 要求 `owned == 1`，顺序固定为 `cudaDeviceSynchronize()` → 逐块 `obmm_set_ownership(PROT_NONE)`。若同步失败，仍执行归还但返回 `-UBGPU_E_SYNC` 并记录。

### 8.2 ubgpu_seg.ko

**句柄表**：`struct ubgpu_seg_handle { struct list_head; uint64_t id; struct pci_dev *pdev; struct nvidia_p2p_page_table *pt; void **kv; struct ubcore_target_seg **tsegs; uint32_t nr_runs; struct ubcore_device *ub_dev; }`，用 `xa_alloc_cyclic` 分配 id，读写锁保护。

**HBM PA 获取与合并**

```
nvidia_p2p_get_pages(0, 0, dptr, len, &pt, cb, ctx)        # 必须在 CUDA 进程上下文
bar1 = pci_resource_start(pdev, bar_idx)
runs = 合并 pt->pages[i].physical_address 连续的项
for each run: pa = bar1 + run.pa; kv = ioremap_wc(pa, run.len)
```

**URMA 注册**

```
cfg.eid_index = 0
cfg.va        = kv_run          # B-min：UBA = 内核 VA
cfg.len       = run.len
cfg.flag.bs.access        = access 映射（LOCAL_ONLY / WRITE / READ）
cfg.flag.bs.token_policy  = UBCORE_TOKEN_NONE
cfg.flag.bs.token_id_valid = UBCORE_TOKEN_ID_INVALID   # 自动分配 token_id
cfg.flag.bs.pa            = 0
tseg = ubcore_register_seg(ub_dev, &cfg, NULL)
```

每个 run 一个 segment；用户态维护 `runs[]` 的 `(ubva, len)` 列表用于 import 与偏移计算。

### 8.3 A-2：obmm exporter 与 nvidia 导入

**exporter**：`dma_buf_export()`，`priv = {obmm 导入块引用, pa, size}`；`.map()` 为每个 importer 设备 `dma_map_resource`，sg 不带 page；`.unmap()` 对称释放；`.release()` 释放块引用。

**nvidia 薄 ioctl**：在 nvidia.ko ioctl 表新增 `NV_ESC_UBGPU_IMPORT_DMABUF_FD`，内部构造 `NVOS02_PARAMETERS`（`descriptorType = NVOS32_DESCRIPTOR_TYPE_OS_DMA_BUF_FD`，`descriptor = fd`），走既有 `RmVidHeapControl → RmAllocOsDescriptor → osCreateOsDescriptorFromDmaBufFd` 路径 **[代码]** `escape.c:531`、`osmemdesc.c:1022-1067`。

### 8.4 B-pa：显式 PA 注册

**udma**：`udma_register_seg` 新增 `cfg->flag.bs.pa` 分支：跳过 `udma_pin_segment`/`udma_sva_grant`，调用 `udma_pa_map()` 对本地 tid 与远端 tid 各建一次映射。

**ummu-core**：新增 `ummu_sva_matt_map_pa()`，复用 `get_sva_separated_dev(tid)` 取域，直接 `iommu_map()`，不叠加 `IOMMU_CACHE`。

---

## 9. 接口设计

### 9.1 用户态 API（`ubgpu.h`）

```c
#define UBGPU_VERSION 1

enum {
    UBGPU_OK            = 0,
    UBGPU_E_OPEN        = 1,   /* open /dev/obmm_shmdev 失败 */
    UBGPU_E_MAP         = 2,   /* mmap 失败 */
    UBGPU_E_REG         = 3,   /* cuMemHostRegister 失败 */
    UBGPU_E_CROSS_BLOCK = 4,   /* 访问跨块 */
    UBGPU_E_OWN         = 5,   /* obmm_set_ownership 失败 */
    UBGPU_E_SYNC        = 6,   /* GPU 同步失败 */
    UBGPU_E_STATE       = 7,   /* 所有权状态非法 */
    UBGPU_E_INVAL       = 8,
};

typedef struct ubgpu_block {
    uint64_t    mem_id;
    void       *host_va;      /* 仅供注册与所有权使用，不建议 CPU 读写 */
    size_t      len;
    CUdeviceptr dev_va;
    int         fd;
} ubgpu_block_t;

typedef struct ubgpu_pool {
    ubgpu_block_t *blocks;
    uint32_t       nr_blocks;
    int            owned;
    int            owned_prot;
    char           err[256];
} ubgpu_pool_t;

int  ubgpu_pool_attach(ubgpu_pool_t *pool, const uint64_t *mem_ids, uint32_t nr, size_t block_len /*0=自动*/);
int  ubgpu_pool_dev_addr(const ubgpu_pool_t *pool, uint64_t offset, size_t len, CUdeviceptr *dev_va);
int  ubgpu_pool_acquire(ubgpu_pool_t *pool, int prot /*PROT_READ|PROT_WRITE*/);
int  ubgpu_pool_release(ubgpu_pool_t *pool);
int  ubgpu_pool_detach(ubgpu_pool_t *pool);
const char *ubgpu_last_error(const ubgpu_pool_t *pool);
```

### 9.2 内核 UAPI（`uapi/ubgpu_seg.h`）

```c
#define UBGPU_SEG_IOC_MAGIC 'g'
#define UBGPU_SEG_MAX_RUNS  16

enum {
    UBGPU_SEG_ACCESS_LOCAL   = 1 << 0,
    UBGPU_SEG_ACCESS_REMOTE_W = 1 << 1,
    UBGPU_SEG_ACCESS_REMOTE_R = 1 << 2,
};

struct ubgpu_seg_reg {
    __u64 dptr;            /* IN  CUDA 设备指针，64KB 对齐 */
    __u64 len;             /* IN  64KB 对齐 */
    __u32 access;          /* IN  UBGPU_SEG_ACCESS_* */
    __u32 token_policy;    /* IN  0 = UBCORE_TOKEN_NONE */
    __u16 bus, dev, fn;    /* IN  GPU PCI BDF */
    __u32 bar_idx;         /* IN  承载 HBM 的 BAR 索引（S0 判定） */
    __u64 handle;          /* OUT */
    __u32 nr_runs;         /* OUT */
    __u32 token;           /* OUT */
    __u64 token_id;        /* OUT */
    __u64 ubva[UBGPU_SEG_MAX_RUNS];   /* OUT 每个 run 的 UBA */
    __u64 run_len[UBGPU_SEG_MAX_RUNS];/* OUT */
    __s32 ret;             /* OUT */
};
struct ubgpu_seg_unreg { __u64 handle; __s32 ret; };

#define UBGPU_SEG_IOC_REG   _IOWR(UBGPU_SEG_IOC_MAGIC, 1, struct ubgpu_seg_reg)
#define UBGPU_SEG_IOC_UNREG _IOWR(UBGPU_SEG_IOC_MAGIC, 2, struct ubgpu_seg_unreg)
```

### 9.3 内核内部接口（模块内）

```c
/* ubgpu_seg_hbm.c */
int  ubgpu_hbm_pin(struct pci_dev *pdev, uint64_t dptr, uint64_t len,
                   struct nvidia_p2p_page_table **pt);
void ubgpu_hbm_unpin(uint64_t dptr, struct nvidia_p2p_page_table *pt);
int  ubgpu_hbm_map_runs(struct pci_dev *pdev, uint32_t bar_idx,
                        struct nvidia_p2p_page_table *pt,
                        void **kv, uint64_t *ubva, uint64_t *run_len, uint32_t *nr);
void ubgpu_hbm_unmap_runs(void **kv, uint32_t nr);
/* ubgpu_seg_urma.c */
int  ubgpu_urma_register(void *kv, uint64_t len, uint32_t access, uint32_t token_policy,
                         struct ubcore_device **ub_dev, struct ubcore_target_seg **tseg,
                         uint64_t *token_id, uint32_t *token);
void ubgpu_urma_unregister(struct ubcore_device *ub_dev, struct ubcore_target_seg *tseg);
```

### 9.4 扩展接口

**obmm（P3）**

```c
#define OBMM_SHMDEV_IOC_MAGIC  <沿用 obmm_shmdev 现有 magic>
#define OBMM_SHMDEV_GET_DMABUF_FD _IOWR(OBMM_SHMDEV_IOC_MAGIC, 0x20, struct obmm_dmabuf_fd)
struct obmm_dmabuf_fd { __u32 flags; __s32 fd; __u64 size; __s32 ret; };
```

**nvidia（P3）**

```c
#define NV_ESC_UBGPU_IMPORT_DMABUF_FD  <在 nv-ioctl-numbers.h 申请的编号>
typedef struct nv_ioctl_ubgpu_import_dmabuf {
    NvHandle hClient; NvS32 fd; NvU64 size; NvHandle hMemory; NV_STATUS status;
} nv_ioctl_ubgpu_import_dmabuf_t;
```

**ubcore/udma/ummu（P4）**

```c
/* ubcore_types.h：ubcore_seg_cfg.va 在 flag.bs.pa=1 时解释为 UBA；新增 cfg.pa */
int ummu_sva_matt_map_pa(struct ummu_matt_domain *dom, unsigned long uba,
                         phys_addr_t pa, size_t size, int prot);
```

### 9.5 错误码与日志

| 来源 | 错误码 | 日志前缀 |
|---|---|---|
| libubgpu | `UBGPU_E_*` | `ubgpu: ` |
| ubgpu_seg.ko | `-EINVAL/-ENOMEM/-ENODEV/-EIO/-EBUSY` | `ubgpu-seg: `（`pr_err`/`pr_info`） |
| ubcore | 沿用其返回码 | `ubcore_log_err` |
| nvidia | `NV_STATUS` | NVRM 前缀 |

### 9.6 配置与编译开关

| 开关 | 作用 | 默认 |
|---|---|---|
| `CONFIG_UBGPU_SEG` | 编译 `ubgpu_seg.ko` | n |
| `CONFIG_OBMM_DMABUF` | 编译 obmm exporter | n |
| `CONFIG_UBDMA_PA_SEG` | udma 显式 PA 分支 | n |
| `NV_CONFIG_UBGPU_DMABUF_IOCTL` | nvidia 薄 ioctl | n |

---

## 10. 详细设计（面向开发者）

### 10.1 路径 A-1：代码修改点、流程与影响

**修改点**：仅新增 `ubgpu/` 目录，不改内核与驱动。

| 文件 | 内容 |
|---|---|
| `ubgpu/include/ubgpu.h` | §9.1 |
| `ubgpu/src/ubgpu_pool.c` | attach/detach/dev_addr |
| `ubgpu/src/ubgpu_ownership.c` | acquire/release，调用 `obmm_set_ownership()` |
| `ubgpu/test/ubgpu_test.c` | 用例 C-A1~A4、C-E1、带宽 |

**块长度来源** [待确认]：穿刺阶段优先由调用方传入（UBSE 配置 `obmm.memory.block.size`）；若无，`mmap` 前用 `obmm_query_pa_by_memid` 或 shmdev 的 size 接口获取（libobmm 头文件中有 `obmm_query_memid_by_pa/obmm_query_pa_by_memid`，长度字段需在实现时核对）。

**attach 流程（函数级）**

```
ubgpu_pool_attach(pool, ids, nr, block_len)
  pool->blocks = calloc(nr)
  for i:
     b->fd = open(path, O_RDWR|O_SYNC)                     → 失败: UBGPU_E_OPEN
     b->len = block_len ?: query_len(b->fd)
     b->host_va = mmap(NULL, b->len, RW, MAP_SHARED, b->fd, 0) → UBGPU_E_MAP
     cuMemHostRegister(b->host_va, b->len, 0x04 /*IOMEMORY*/) → UBGPU_E_REG
     cuMemHostGetDevicePointer(&b->dev_va, b->host_va, 0)
  失败回滚：对已注册块 cuMemHostUnregister → munmap → close
```

**release 流程**

```
ubgpu_pool_release(pool)
  if (!pool->owned) return UBGPU_E_STATE
  r = cuCtxSynchronize(); if (r) { rc = UBGPU_E_SYNC; log }
  for each block: obmm_set_ownership(fd, va, va+len, PROT_NONE) → 失败记录，继续
  pool->owned = 0
  return rc
```

**影响分析**

| 项 | 影响 | 控制 |
|---|---|---|
| 进程 `pinned_vm` | IO memory 路径不 pin 页，无 RLIMIT_MEMLOCK 影响 | — |
| nvidia 资源 | 每块一个 OS 描述符 | detach 必须成对 |
| obmm 计数 | shmdev VMA 计数在 mmap 建立，`VM_DONTCOPY` 保护 fork | 不 fork、不重复 mmap |
| 对远端 | 所有权切换触发 HHA 刷 cache（1GB 分段） | 测试记录切换耗时 |
| 回归 | 无内核改动 | nvidia/obmm 无需回归 |

### 10.2 路径 A-2：修改点、流程与影响（P3）

| 文件 | 修改 | 影响 |
|---|---|---|
| `drivers/ub/obmm/obmm_dmabuf.c`（新增） | exporter：`attach/map/unmap/release` | 仅被新 ioctl 使用 |
| `drivers/ub/obmm/obmm_shm_dev.c` | 新增 `OBMM_SHMDEV_GET_DMABUF_FD` 分支，取导入块 PA 与长度 | 现有 ioctl 不变 |
| `drivers/ub/obmm/obmm_core.c`（switch 流程） | 导出期间 `obmm_switch_begin_import` 返回 `-EBUSY` | 仅影响已导出块 |
| `include/uapi/ub/obmm.h` | 新增 ioctl 号与结构 | ABI 追加 |
| `kernel-open/nvidia/nv.c` | ioctl 表新增一项（`nv.c:2608` 附近） | 现有项不变 |
| `src/nvidia/arch/nvalloc/unix/src/escape.c` | 为 `RmVidHeapControl` 增加非 static 包装 | 无行为变化 |

**map 流程**

```
obmm_dmabuf_map(attach):
  sgt = sg_alloc_table(n_pa_ranges)
  for each pa range in block:
      dma = dma_map_resource(attach->dev, pa, len, DMA_BIDIRECTIONAL, 0)
      sg_set_page(sg, NULL, len, 0); sg_dma_address(sg) = dma; sg_dma_len(sg) = len
  return sgt
```

**GPU 导入流程**：用户态 `ioctl(/dev/nvidiactl, NV_ESC_UBGPU_IMPORT_DMABUF_FD, {fd})` → RM 建 OS 描述符（dma-buf fd）→ `hMemory` → 用户态映射得到 GPU VA。导入后 C-A1~A4 复测。

### 10.3 路径 B-min：修改点、流程与影响（P2）

**修改点**：仅新增模块，不改 ubcore/nvidia。

| 文件 | 内容 |
|---|---|
| `ubgpu_seg/uapi/ubgpu_seg.h` | §9.2 |
| `ubgpu_seg/ubgpu_seg_main.c` | `/dev/ubgpu_seg`，`unlocked_ioctl` 分发 REG/UNREG，句柄表 |
| `ubgpu_seg/ubgpu_seg_hbm.c` | `nvidia_p2p_get_pages`、BAR1、ioremap、run 合并 |
| `ubgpu_seg/ubgpu_seg_urma.c` | `ubcore_get_device_by_eid`、`ubcore_register_seg` |
| `ubgpu_seg/test/ubgpu_seg_loopback_test.c` | import/WRITE/READ 校验 |

**REG 处理流程**

```
ubgpu_seg_reg_handler(arg)
  copy_from_user; 校验对齐(len % 64K == 0, dptr % 64K == 0)
  pdev = pci_get_domain_bus_place(0, bus, dev, fn)                 → -ENODEV
  ubgpu_hbm_pin(pdev, dptr, len, &pt)                                → -EIO
  ubgpu_hbm_map_runs(pdev, bar_idx, pt, kv, ubva, run_len, &nr)     → -ENOMEM
  ub_dev = ubcore_get_device_by_eid(local_eid)                      → -ENODEV
  for each run: ubgpu_urma_register(kv[i], run_len[i], access, policy, ub_dev, &tseg[i], &tid, &token)
                                                                     → 回滚已注册 run
  handle = xa_alloc; 填充; copy_to_user
```

**卸载流程**：逐 run `ubcore_unregister_seg` → `ubgpu_hbm_unmap_runs` → `ubgpu_hbm_unpin`（`nvidia_p2p_put_pages(0,0,dptr,pt)` + `nvidia_p2p_free_page_table`）→ `ubcore_put_device` → 释放句柄。

**与 nvidia 的交互约束**

- `nvidia_p2p_get_pages(0, 0, ...)` 依赖当前进程的 GPU VA 空间，必须在 CUDA 进程的 ioctl 上下文中调用 **[代码]** `nvidia-peermem.c:216-235` 的用法。
- 模块加载顺序：nvidia.ko、ubcore 之后。

**影响分析**

| 项 | 影响 | 控制 |
|---|---|---|
| 现有 URMA 用户 | 不改 ubcore，无影响 | — |
| GPU 内存 | 被 pin 期间不可迁移 | 注销后释放 |
| 安全 | 允许 root 把任意 HBM 注册为远端可写 | 穿刺阶段 root-only |

### 10.4 路径 B-min 判定与归因

| 现象 | 归因 | 动作 |
|---|---|---|
| `nvidia_p2p_get_pages` 失败 | 非 64KB 对齐 / 非 cudaMalloc / 上下文不对 | 修正参数 |
| `ubcore_register_seg` 返回 `-ENOMEM` | `iommu_ksva_bind_device` 失败 | 看 dmesg，转 B-pa |
| 返回 `-EINVAL` | `udma_check_seg_cfg` 拒绝内核 VA 或 access 非法 | 调整 access/token_policy |
| 注册成功，WRITE 完成但 HBM 无数据 | UMMU 翻译或互联未到 BAR1 | 抓 TLP；转 B-pa 排除 ksva |
| 总线错误 / UR | RC 拒绝下行 | 路径 B 终止 |
| 偶发旧数据 | posted 写顺序 | 标志协议 + C-B3 |

### 10.5 路径 B-pa：修改点、流程与影响（P4）

| 文件/函数 | 修改 | 影响 |
|---|---|---|
| `ubcore_segment.c:20-60` `ubcore_alloc_token_id` | 已透传 `flag.pa`；无需改 | 无 |
| `ubcore_segment.c:145-148` | 保持“用户态禁止 pa” | 无 |
| `udma_tid.c:91-121` `udma_alloc_tid` | `flag.bs.pa` 时不走 `udma_alloc_k_tid`（需 UMMU 裸 tid 接口 [待确认]） | 仅新分支 |
| `udma_segment.c:547-614` `udma_register_seg` | 新增 `pa` 分支：跳过 pin 与 `udma_sva_grant`，调用 `udma_pa_map` | 仅新分支 |
| `udma_segment.c` 新增 `udma_pa_map` | 对本地 tid、远端 tid 分别 `ummu_sva_matt_map_pa` | 新函数 |
| `core_matt.c` 新增 `ummu_sva_matt_map_pa` | `iommu_map(domain, uba, pa, size, prot)`，不加 `IOMMU_CACHE` | 新函数 |

**流程**：`ubcore_register_seg(pa=1)` → 自动分配 pa 模式 tid → `udma_register_seg` pa 分支 → 映射 → 返回 tseg；远端 import 与 WRITE 流程同 B-min。

**影响**：现有用户不会设置 `pa`，行为不变；`ubcore_check_register_seg_access` 对内核调用者的校验需在实现时核对 **[待确认]**。

### 10.6 跨切面：观测与调试

| 项 | 手段 |
|---|---|
| 路径 A 注册是否生效 | `nvidia-smi --query-compute-apps`；`/proc/driver/nvidia/` 信息 |
| 所有权切换耗时 | 用户态计时 + `dmesg` 中 obmm 日志 |
| 路径 B 注册 | `dmesg \| grep ubgpu-seg`；ubcore 日志 `ubcore_log_info` |
| PCIe 事务 | PCIe 分析仪或 RC 侧计数器（如有） |
| 带宽 | 测试程序内 `cudaEvent` 计时 |

---

## 11. 测试设计

### 11.1 一致性矩阵

| 编号 | 步骤 | 期望 |
|---|---|---|
| C-A1 | A 写 → A 释放 → B `acquire(READ)` → GPU 读 | 一致 |
| C-A2 | B `acquire(WRITE)` → GPU 写 → 同步 → `release` → A 读 | 一致 |
| C-A3 | `cudaMemcpy` 窗口↔HBM 交替，随机长度 | 校验通过 |
| C-A4 | B 侧 CPU 以 NC 映射读写后再 GPU 读写 | 无别名错误 |
| C-B1 | loopback WRITE → kernel 读 | 一致 |
| C-B2 | kernel 写 → 远端 READ | 一致 |
| C-B3 | 并发 WRITE 不同偏移 + 标志 | 标志到达后全部可见 |
| C-E1 | 已注册块 unimport / 已注册 segment unreg 时访问 | 受控错误，无 Oops |
| C-R1 | 回归：普通 URMA loopback、obmm 导入导出、CUDA 基础用例 | 通过 |

### 11.2 性能基线

| 用例 | 度量 |
|---|---|
| A：CE HtoD / DtoH（窗口↔HBM） | 4K/64K/1M/16M/256M 带宽 |
| A：SM 随机/顺序读 | 延迟、带宽 |
| A：所有权切换 | 单次耗时 |
| B：loopback WRITE / READ | 带宽、延迟 |
| 对照：pinned 池 + CE 级联 | 同尺寸带宽 |

### 11.3 验收标准

| 阶段 | 通过标准 |
|---|---|
| P0 | §4.3 判定表填完 |
| P1 | C-A1~A4、C-E1、C-R1 通过；100 次重复无泄漏 |
| P2 | C-B1~B3 通过；或 §10.4 给出硬结论 |
| P3 | dma-buf 导入后 C-A1~A4、C-R1 通过 |
| P4 | C-B1~B3、C-R1 通过且不依赖 ioremap |

---

## 12. 风险与开放问题

| 编号 | 内容 | 对策 |
|---|---|---|
| R-1 | `CU_MEMHOSTREGISTER_IOMEMORY` 已 deprecated | A-2 替代 |
| R-2 | GPU SMMU 非 identity | 一律经 `dma_map_resource` |
| R-3 | ReBAR 未开启 | BIOS 开启或扩展 RM |
| R-4 | 互联不转发 UB 引擎到 BAR1 | 路径 B 终止，方案 C 兜底 |
| R-5 | UMMU 拒绝 BAR1 PA / ioremap VA | B-min → B-pa |
| R-6 | posted 写顺序 | 标志协议 + C-B3 |
| R-7 | 所有权对 GPU 无强制力 | 库内强制成对；A-2 可在 exporter 侧拒绝无所有权时的 map |
| Q-1 | CUDA 是否暴露 dma-buf 导入 API | P3 前验证 |
| Q-2 | OLK-6.6 是否有 `dma_buf_invalidate_mappings` | 查 `include/linux/dma-buf.h` |
| Q-3 | UMMU 是否提供裸 tid 分配 | 阅读 ummu-core |
| Q-4 | shmdev 块长度查询接口 | 阅读 libobmm 头文件 |

---

## 13. 实施计划

| 顺序 | 工作项 | 依赖 | 规模 |
|---|---|---|---|
| 1 | P0 判定脚本 | — | 0.5 天 |
| 2 | P1 `libubgpu` | — | 2～3 天 |
| 3 | P1 矩阵 + 性能 | 2 | 1 天 |
| 4 | P2 `ubgpu_seg.ko` + loopback | 1 | 2 天 |
| 5 | P2 判定与归因 | 4 | 0.5 天 |
| 6 | P3 exporter + nvidia 薄 ioctl | 3 | 3～5 天 |
| 7 | P4 ubcore/udma/ummu PA 路径 | 5 | 3～5 天 |

---

## 附录 A：代码索引

| 主题 | 位置 |
|---|---|
| obmm shmdev VMA/NC/所有权 | `OLK-6.6/drivers/ub/obmm/obmm_shm_dev.c:661-687,845-860,1106-1376` |
| obmm 缺页插 PFN / PA 查询 | `OLK-6.6/drivers/ub/obmm/obmm_import.c:325-356,388-403` |
| nvidia IO memory 注册 | `src/nvidia/arch/nvalloc/unix/src/escape.c:161-178`，`kernel-open/nvidia/os-mlock.c:165-208`，`src/nvidia/arch/nvalloc/unix/src/osmemdesc.c:474-507` |
| nvidia RM 入口 | `src/nvidia/arch/nvalloc/unix/src/escape.c:401,531` |
| `dma_map_resource` 路径 | `kernel-open/nvidia/nv-dma.c:796-834,922-955` |
| nvidia dma-buf 导出模板 / fd 导入 | `kernel-open/nvidia/nv-dmabuf.c:905-1000,1965-1994`；`osmemdesc.c:1022-1067` |
| nvidia ioctl 表 | `kernel-open/nvidia/nv.c:2608` |
| UVM dma-buf 导入（仅参考） | `kernel-open/nvidia-uvm/uvm_va_range_dmabuf.c:229-253`，`uvm_ioctl.h:971-978` |
| nvidia_p2p API | `kernel-open/nvidia-peermem/nv-p2p.h:157-174`，`kernel-open/nvidia/nv-p2p.c:670-946` |
| ubcore segment 注册/导入/token | `OLK-6.6/drivers/ub/urma/ubcore/ubcore_segment.c:20-60,145-164,174-249,305-343` |
| udma ksva / sva_grant / 注册 | `OLK-6.6/drivers/ub/urma/hw/udma/udma_tid.c:45-89`，`udma_segment.c:119-145,478-518,547-614` |
| UMMU 映射 | `OLK-6.6/drivers/iommu/hisilicon/ummu-core/core_matt.c:65-97,120-` |
| 设备查找 | `OLK-6.6/drivers/ub/urma/ubcore/ubcore_device.c:2913` |
| iommu_map 先例 | `OLK-6.6/drivers/ub/ubmempfd/ubmempfd_main.c:108-137` |
| 已有 PoC | `test/nvidia_dma_test_obmm.c` |
| loopback 用例 | `umdk/test/intergration_test/test_suites/URMA_UT/test_urma_basic_loopback/test.py` |
| ubs-mem mem_id 列表 | `ubs-mem/src/app_lib/include/ubs_mem_def.h:238-249` |
