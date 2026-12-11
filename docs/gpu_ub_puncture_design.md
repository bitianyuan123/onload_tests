# GPU 与 UB 内存池直通：驱动改动及真机验证

阶段一先经 host URMA 将对象取到本地 DRAM，再经 PCIe 进入 GPU。本设计评估后续两种可以省去本地 DRAM 载荷中转的路径。测试环境拟用两台 UB 互联主机，一台导出池内存，另一台安装 RTX 4090D。是否支持取决于实际 GPU、UB 发起端、互联拓扑、驱动版本和读写方向。[四阶段范围](hisparse-onload-on-datasystem-设计总览.md#phases) · [算子与设备后端](hisparse-onload-on-datasystem-算子设计.md)

| 想验证的问题 | 谁发起传输 | 字节经过哪里 | 开发入口 |
|---|---|---|---|
| 远端 worker 能否通过 URMA 读写本地 HBM？ | URMA 端点。本机 UB 引擎作为 GPU 的 DMA peer | 池侧 DRAM ↔ UB 网络 ↔ 本地 UB 引擎 ↔ PCIe ↔ GPU HBM | 阶段二，[给 UB 引擎注册 GPU 分配](#gpu-peer) |
| GPU 能否通过本地映射直接加载池侧数据？ | 本地 GPU 复制引擎（CE）或执行单元（SM） | GPU ↔ PCIe ↔ 本地 UB decoder 窗口 ↔ 远端 DRAM | 阶段三，[给 GPU 映射池内存](#ub-window) |
| 直通能力未验证时如何工作？ | 本地及远端 worker 搬对象，本机 GPU 搬有效行 | 远端 DRAM ↔ host URMA ↔ 有界本地 DRAM ↔ PCIe ↔ GPU | [阶段一 DataSystem 路径](hisparse-onload-on-datasystem-DataSystem改造.md#ds-components) |

这两种直通方式交给上游的仍是当前进程可使用的受限绑定和完成状态。DataSystem 保护范围、版本和在途使用者，设备后端探测特定方向的映射或传输能力，框架在所需数据对消费流可见后放行 attention。现场另已验证注册 DRAM 直接写入指定 GPU 分配。框架热槽、受支持的设备后端和消费流的验收见 [RH2D 的现场结论及实现](hisparse-rh2d.md)。

## 先确认硬件和源码边界

当前源码基线为 OLK-6.6、obmm 1.2.0、工作区的 umdk/ubs-mem，以及 open-gpu-kernel-modules 620.85.02。旧报告描述过用户态注册窗口和内核态 CE 搬运，原测试 `test/nvidia_dma_test_obmm.c`、环境清单和运行记录未随本检出归档。配置表中分别记录驱动版本、GPU/UB 端点、可达地址域、SMMU/IOMMU、BAR 窗口、映射模式和读写方向，再为这个设备组合启用经过验证的能力。

| 开发者可在源码确认什么 | 真机要回答什么 |
|---|---|
| obmm 的 shmdev 通过 PFN 映射导入块，单块可按偏移定位，多块之间各有边界。[VMA 与所有权](../kernel/drivers/ub/obmm/obmm_shm_dev.c) · [缺页与块地址](../kernel/drivers/ub/obmm/obmm_import.c) | GPU 能否访问这个 decoder 窗口？所选映射模式、驱动注册与 owner 交接是否兼容？ |
| NVIDIA 驱动有 I/O memory 描述符和设备资源 DMA 映射实现。[OS 描述符](../open-gpu-kernel-modules/src/nvidia/arch/nvalloc/unix/src/osmemdesc.c) · [资源映射](../open-gpu-kernel-modules/kernel-open/nvidia/nv-dma.c) | 目标 GPU 对指定窗口是否能取得有效的设备别名？写回对哪一端可见，需要哪些同步？ |
| NVIDIA P2P 接口区分分配、页表与实际 peer 的 DMA 映射。udma 的现有内核 segment 路径使用 kernel SVA，UMMU 有自己的翻译约束。[P2P 接口](../open-gpu-kernel-modules/kernel-open/nvidia-peermem/nv-p2p.h) · [udma 注册](../kernel/drivers/ub/urma/hw/udma/udma_segment.c) · [UMMU 映射](../kernel/drivers/iommu/hisilicon/ummu-core/core_matt.c) | UB 引擎能否取得并消费属于自己的 DMA 地址？事务可否转发到 GPU？驱动能否在失效与注销时排空全部访问？ |

<a id="gpu-peer"></a>

## URMA 直接读写 GPU HBM

在 GPU 主机的 CUDA 进程中分配目标 HBM，并请求本机驱动为指定 UB 端点注册一段可远程读或写的内存。拟增加的 `ubgpu_seg.ko` 持有 GPU 分配和端点引用，发布每个连续区间（run）的描述符。远端按权限导入 segment。下表给出可以观察到的两个完成边界。

| 方向 | 依赖及调用顺序 | 怎样判定成功 |
|---|---|---|
| 远端页写入本机 HBM | 远端按描述符提交 WRITE，完成后按平台约定通知接收端 CPU。接收端执行平台要求的可见性操作，再经 CPU 提交消费 CUDA kernel | GPU 按原始字节与哨兵核对每段。单个 CQ 通知或已运行 kernel 轮询的标志不足以代替消费流的可见性验证 |
| 远端从 HBM 读取 | 按驱动要求建立对应 peer 映射和一致性属性，例如 `SYNC_MEMOPS`。本地生产流写完 HBM，CPU 确认生产完成后放行远端 READ | 远端收到同一代和有效区间的字节。分配、映射及读权限保持到 READ 结束 |

读写方向分别测量，跨 CUDA 流、多个 URMA 队列和重复写入也要复验。[NVIDIA GPUDirect RDMA 内存顺序](https://docs.nvidia.com/cuda/gpudirect-rdma/index.html#synchronization-and-memory-ordering)

### 注册、撤销和错误处理

1. `ubgpu_seg_main.c` 在 CUDA 调用进程上下文接收受限 GPU 分配、长度、访问方向、GPU 标识和实际 DMA 端点。检查范围、溢出、对齐和调用方对分配的权利。预期 P2P 路径要求 GPU 常驻分配，实验按 64 KiB 对齐并核对驱动返回的页大小。句柄与会话绑定。
2. `ubgpu_seg_hbm.c` 固定分配。若真实 peer 可由 `struct pci_dev *` 表示，通过 `nvidia_p2p_dma_map_pages(peer, pt, &mapping)` 取得该 **peer 地址域**的映射，按返回的 `dma_addresses`、长度和边界合并相邻项。其他端点必须有平台提供的等效受支持接口。[nv_dma_map 示例](../open-gpu-kernel-modules/kernel-open/nvidia-peermem/nvidia-peermem.c)
3. `ubgpu_seg_urma.c` 验证每段地址域能被 UB 注册接口消费，再调用 `ubcore_register_seg`。现有 kernel SVA 变体若需要内核 VA，须先独立确认对应 CPU 资源允许映射且 UMMU 接受该属性。peer DMA 地址、CPU 资源地址、GPU VA 具有不同的使用者，不能互作 `ioremap` 或 IOMMU 映射参数。[ubcore 注册与权限](../kernel/drivers/ub/urma/ubcore/ubcore_segment.c) · [udma 的 TID 与 ksva](../kernel/drivers/ub/urma/hw/udma/udma_tid.c)
4. 全部注册成功后再向调用方返回句柄，以及各 run 的 UBA、长度、token 策略和凭据。每个句柄及其进程内绑定记录分配代次。若 run 数超过下列原型容量，返回所需数量并撤销本次已建立的引用。部分注册成功和复制结果给用户失败也要逆序清理。
5. 收到注销、进程退出或驱动失效通知后，停止新提交，撤销远端访问并等待已受理操作排空。逐 run 注销 segment，撤销 peer 映射、解除 GPU pin，归还设备引用。失效回调与正常注销共用一次性清理状态。未能证明排空的分配继续隔离。

| 拟议函数 | 输入 | 处理与输出 |
|---|---|---|
| `ubgpu_seg_reg_handler` | CUDA 分配范围、访问方向、GPU 和 UB 端点 | 核验、固定、映射并注册。返回当前会话的句柄与逐段描述符 |
| `ubgpu_seg_hbm_map` / `ubgpu_hbm_map_runs` | 已核验的端点、目标页表 | 返回带地址域与长度的 peer 映射，保存撤销所需的驱动引用 |
| `ubgpu_urma_register` | 设备可接受的映射、长度、权限、token 策略 | 返回受限 target segment 和凭据，记录操作归属 |
| `ubgpu_seg_unreg_handler` | 本会话的有效句柄 | 覆盖正常归还与并发失效。确认结束后释放，返回 errno |

### 驱动接口草案

以下是用户态与内核间的候选 ioctl 布局。返回的 token 取决于使用的 token 策略。上线接口须按目标平台的授权机制限制暴露范围。内部句柄表须在所有条目就绪后才允许导出，进程关闭后不可将旧句柄用于新代分配。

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
    __u32 gpu_domain, gpu_bus_devfn; /* IN  校验 GPU BDF 与所属分配 */
    __u64 ub_endpoint_id;   /* IN  发起 DMA 的 UB 端点 */
    __u64 handle;          /* OUT */
    __u32 nr_runs;         /* OUT */
    __u32 token[UBGPU_SEG_MAX_RUNS];    /* OUT 每个 segment */
    __u64 token_id[UBGPU_SEG_MAX_RUNS]; /* OUT 每个 segment */
    __u64 ubva[UBGPU_SEG_MAX_RUNS];   /* OUT 每个 run 的 UBA */
    __u64 run_len[UBGPU_SEG_MAX_RUNS];/* OUT */
    __s32 ret;             /* OUT */
};
struct ubgpu_seg_unreg { __u64 handle; __s32 ret; };

#define UBGPU_SEG_IOC_REG   _IOWR(UBGPU_SEG_IOC_MAGIC, 1, struct ubgpu_seg_reg)
#define UBGPU_SEG_IOC_UNREG _IOWR(UBGPU_SEG_IOC_MAGIC, 2, struct ubgpu_seg_unreg)
```

`ubgpu_seg.ko` 拟作为可选构建目标，依赖 nvidia 和 ubcore 驱动。若注册失败，先取申请范围、设备、页大小、映射信息及 CQ/错误状态。CPU 能经窗口读取只说明 CPU 路由可达，仍需由实际 UB 引擎验证。偶发旧数据先比对接收端完成与后续 CUDA 提交次序。无法确认地址域、撤销机制或字节正确性时，按读写方向退回本地窗口。

<a id="ub-window"></a>

## GPU 映射 obmm 的 UB 内存窗口

池侧从 obmm 导出内存，GPU 主机导入块并取得 `mem_id`。拟增加的 `libubgpu` 逐块取得 shmdev 映射和设备别名，按范围获取访问权。设备可使用的别名只在注册进程、设备上下文和该绑定代次内有效。

| 函数与调用时机 | 输入 | 可观察的结果及错误处理 |
|---|---|---|
| `ubgpu_pool_attach`，创建池视图 | 导入块列表和可核实长度 | 对每个块打开 shmdev、mmap、尝试 `cuMemHostRegister` 并取得 device pointer。全部成功才返回池句柄。逐块记录注册进度，失败逆序回收 |
| `ubgpu_pool_acquire`，提交读写前 | 活池与所需权限 | 协调外部租约和版本。读者固定当前范围，写者等待先前读者并独占目标 |
| `ubgpu_pool_dev_addr`，准备设备计划 | 活池、逻辑偏移、长度 | 定位块号和块内偏移，核验合法范围、代次和方向，返回设备别名。跨块报 `UBGPU_E_CROSS_BLOCK`，调用方可拆分 |
| `ubgpu_pool_release`，末次访问后 | 仍在使用的池和租约 | 等待 GPU 使用结束，写入还须完成远端可见性交接。逐块归还。未决区间保留供查证 |
| `ubgpu_pool_detach`，退出或撤销 | 已停止新提交的池 | 排空并归还租约后，按块 unregister、munmap、close，确认 backing 可重用 |

### 注册多块池与交接所有权

- **取得块长和别名。** 从导入描述或受支持的大小查询取得每块真实长度。`obmm_query_pa_by_memid` 返回地址，长度要单独核实。以 `O_SYNC` 打开 NC 窗口后试验 `CU_MEMHOSTREGISTER_IOMEMORY | CU_MEMHOSTREGISTER_DEVICEMAP` 和 `cuMemHostGetDevicePointer`，记录目标设备实际结果。每块保存 fd、host 映射、长度、设备别名和注册状态，允许单独撤销。[libobmm 头文件](../obmm/src/libobmm/libobmm.h) · [CUDA 内存注册](https://docs.nvidia.com/cuda/cuda-driver-api/group__CUDA__MEM.html)
- **多块取行。** ubs-mem 提供的 `mem_id_list[]` 对应多个独立块，按每块长度累计偏移。如访问落在最后一个字节又跨到下一块，应拆成两个已验证范围，保持上层原位置映射。[池块描述](../ubs-mem/src/app_lib/include/ubs_mem_def.h)
- **从池读。** 池侧先发布完成的字节和版本。GPU 主机固定对应读范围，提交 CE 或 SM 读取，设备完成后校验字节并归还。当前 obmm 实现对 `obmm_set_ownership` 有 cacheable 映射条件。NC 实验使用独占测试区域，由外部控制面协调所有权。若选择 cacheable 变体，应另验缓存维护和映射生命周期。[obmm mmap 说明](../obmm/doc/obmm_shmdev.md) · [内核校验](../kernel/drivers/ub/obmm/obmm_shm_dev.c)
- **向池写。** 取得写租约后等待原有读者退出，再提交 CUDA 写。流完成后按该平台的协议排空并确认远端可见，池侧读回正确字节才可发布新版本。发起端流同步与对端可见分别取证。排空未决时保持隔离。

### 用户态接口草案

`ubgpu/src/ubgpu_pool.c` 负责 attach、查址与 detach，`ubgpu/src/ubgpu_ownership.c` 负责范围授权及交接。下列接口是单进程 PoC 草案，真实 DataSystem 绑定器还需按范围持有必要状态，包括内容版本、每块分配代次、设备上下文、权限、活动访问和末次完成依赖。多块写回可能部分成功，只读整个池的 `owned` 标记无法回收单个未决区间。

```c
#define UBGPU_VERSION 1

enum {
    UBGPU_OK            = 0,
    UBGPU_E_OPEN        = 1,   /* open /dev/obmm_shmdev 失败 */
    UBGPU_E_MAP         = 2,   /* mmap 失败 */
    UBGPU_E_REG         = 3,   /* cuMemHostRegister 失败 */
    UBGPU_E_CROSS_BLOCK = 4,   /* 访问跨块 */
    UBGPU_E_OWN         = 5,   /* 租约/所有权交接失败 */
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

## 可选驱动扩展与修改点

当目标设备的公开注册接口满足读写及撤销语义时，优先使用该接口。下面两种扩展各解决一个具体缺口，均需驱动维护者确认平台支持。

| 适用条件 | 影响的源码或接口 | 生命周期与验收 |
|---|---|---|
| 希望由 GPU 驱动导入有引用计数的 obmm dma-buf | 拟在 obmm shmdev 提供 `OBMM_SHMDEV_GET_DMABUF_FD`，exporter 固定导入块，为每个 importer 的真实设备映射资源并对称 unmap。目标驱动已有 RM fd 描述符处理路径。若公开导入方式不适用，原案留有拟议的 `NV_ESC_UBGPU_IMPORT_DMABUF_FD` 包装。[RM fd 导入](../open-gpu-kernel-modules/src/nvidia/arch/nvalloc/unix/src/osmemdesc.c) · [dma-buf 内核契约](../kernel/include/linux/dma-buf.h) | switch/unimport 与活动附件互斥，失效须排空可访问旧 backing 的操作。获得 fd 后仍须验证真实 CUDA context 中的设备 VA、读写及撤销。 |
| UB 注册接口需要新的资源段类型 | 仅当平台能交付受授权且由该端点可访问的资源地址时，才评估在 udma 注册分支和 UMMU 新增映射类型。拟议 `ummu_sva_matt_map_pa` 必须说明地址来源、权限、TID 分配、错误回滚和撤销，保持现有用户态对 PA 的限制。[udma 注册](../kernel/drivers/ub/urma/hw/udma/udma_segment.c) · [UMMU 映射](../kernel/drivers/iommu/hisilicon/ummu-core/core_matt.c) | 逐方向证明资源可用于目标设备。在已有映射地址域和可支持权限尚不明确时使用阶段一中转。已有 DMA 地址不能作为 CPU 物理地址再次映射。 |

原型可按 `CONFIG_UBGPU_SEG`、`CONFIG_OBMM_DMABUF`、`CONFIG_UBDMA_PA_SEG` 与 `NV_CONFIG_UBGPU_DMABUF_IOCTL` 分别选择构建。需与源码中已有接口一起实测的资源包括驱动注册上限、实际 pin 的字节、BAR 窗口、每个 `mem_id` 的描述符、句柄表与失效回调占用。

## 双机验收与性能报告

| 试验输入 | 通过条件 |
|---|---|
| 池侧发布确定性字节。GPU 经窗口读回，再让 GPU 持写权写入不同字节，由池侧在交接后读取 | 两方向均逐字节匹配，未选中范围的哨兵保持原值。记录所用缓存模式、交接及可见性操作 |
| 同时导入多个块，改变大小、边界、偏移和访问方向。加入 CPU 经 NC 映射的读写与 GPU 后续访问 | 跨块被正确拒绝或拆分，合法范围可验证，无陈旧别名 |
| 远端 WRITE、GPU 读取，以及 GPU 写、远端 READ。先本机 loopback，再两机实传。多队列并发写不同偏移 | 各段逐字节一致，后续 CUDA 消费等待接收端确认及所需可见性操作。核对实际端点、逐段字节、PCIe/互联计数和本机 staging 占用，区分直通与隐式中转。[现有 loopback 测试入口](../umdk/test/intergration_test/test_suites/URMA_UT/test_urma_basic_loopback/test.py) |
| 在传输中触发注销、设备映射失效、进程退出和部分注册失败 | 停止新提交，排空或隔离旧区间，未将旧范围交给新请求。重复 attach/detach 100 次检查描述符、引用、映射与 pin 的回收。同步运行普通 CUDA、URMA、obmm 回归 |
| 4 KiB、64 KiB、1 MiB、16 MiB、256 MiB 顺序及随机负载 | 以同负载的 pinned host 中转为基线，分别记录 CE/SM、双向 URMA 的带宽延迟、所有权交接耗时、注册成本和窗口峰值。CUDA 事件测本设备流，双机与交接耗时用端到端测量 |

时间顺序取决于能力。两端可先独立验证 GPU 分配的 peer 注册与 obmm 窗口的设备别名。双机传输在对应本机方向验证成功后进行。直接路径的某个方向失败时，记录失败的设备、地址域、请求范围、错误码和观察到的字节，再以同一输入对照阶段一。实测通过的方向才登记为 DataSystem 可选搬运后端。

## 出现异常时定位哪一层

| 观察到的现象 | 首先核对的实现 |
|---|---|
| 导入成功，GPU 无法注册窗口 | 分别确认 UBC decoder 的资源范围、obmm VMA 的属性、驱动如何取得 I/O memory 的 PFN，以及给实际 importer 建立的 DMA 地址。[decoder](../kernel/drivers/ub/ubfi/ubc.c) · [PFN 获取](../open-gpu-kernel-modules/kernel-open/nvidia/os-mlock.c) · [RM 注册入口](../open-gpu-kernel-modules/src/nvidia/arch/nvalloc/unix/src/escape.c) |
| 有 dma-buf fd，但不能在指定 CUDA context 中取得别名 | 区分 RM 导入分配与 UVM VA 范围。逐项核对 attachment、sg 的 DMA 地址、GPU 页表及导入对象使用的 context。[驱动 dma-buf](../open-gpu-kernel-modules/kernel-open/nvidia/nv-dmabuf.c) · [UVM VA 导入](../open-gpu-kernel-modules/kernel-open/nvidia-uvm/uvm_va_range_dmabuf.c) · [RM 调用入口](../open-gpu-kernel-modules/kernel-open/nvidia/nv.c) |
| 能固定 GPU 页，但 UB 引擎无法注册或访问 | 检查 GPU 分配的所有者、真实 UB 设备及其地址域，分别观察 pin、peer map、segment 注册和 UMMU 翻译的返回值。[P2P 映射](../open-gpu-kernel-modules/kernel-open/nvidia/nv-p2p.c) · [UB 设备查找](../kernel/drivers/ub/urma/ubcore/ubcore_device.c) · [已有 UB 资源映射示例](../kernel/drivers/ub/ubmempfd/ubmempfd_main.c) |
