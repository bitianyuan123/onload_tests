# BW18　UDMA 注册后，KV 池实际使用多大的页

**先分辨页表来源，再比较翻译性能。** 在 4 KiB 基页的 arm64 上，1 GiB HugeTLB 可以映射为一个 L1 块。UDMA 按基础页固定内存，最终写入的页表项可以大得多。共享 SVA 路径甚至可以完全没有 `ummu_map_pages` 事件。SVA 表示共享虚拟地址，MR 表示注册的内存区。以下结论针对用户态 URMA READ 的一阶段地址翻译。

| 现场 | 可核对的版本 | 优先试验 |
|---|---|---|
| 电 | BW12 归档的运行版本 `6.6.0-145.3.13.143` 对应 openEuler 参考源码 `1c4ae507d1ee`。配置有 4 KiB 基页，分离参数默认关 | 核实当前配置后做普通页、2 MiB、1 GiB 对照。先测 B 源，随后 A 目的，最后双端 |
| 光 | 既有记录为定制 `6.6.0-200.jd_ub004.64kb`、UMDK B131，BW17 部分样本 `kernel_kib=64` | 先核实定制内核、基页和 HugeTLB 清单。64 KiB 下若支持 2 MiB 和 512 MiB，两档均测。1 GiB 容量可由两个 512 MiB 块覆盖 |
| 源码对照 | `b348f069274e` 的 `ummu_main.c:37` 分离参数默认开，含 `8625a79a25c8` 引入的连续提示 | 不推定两站采用同一内核或模式。DataSystem 现场只测 B089 |

BW15 和光侧 BW17 首次归档未把指定 MR 与实际设备页表层级关联起来。`THP=on`、预留页数、使用大页的发送队列、命中率提升和 MR 长度都不能单独回答本题。

## 1　从地址到叶子项

以电侧参考内核为例，`U` 表示 `drivers/ub/urma/hw/udma`，`H` 表示 `drivers/iommu/hisilicon`。下列路径可以在对应提交用 `git show 1c4ae507d1ee:路径 | nl -ba` 复核。

```text
UrmaLocalSegment::Register(base, length)                     DS B089 common/rdma/urma_resource.cpp:435
  udma_u_register_seg → ummu_grant(va,len,perm)             UMDK hw/udma/udma_u_segment.c:84,132
                    → urma_cmd_register_seg(va,len,flag)    UMDK lib/urma/core/urma_cmd.c:240
  udma_register_seg(ub_dev, cfg, udata)                      U/udma_segment.c:212
    共享 → 固定用户页 → 返回段，TTBR = phys(mm->pgd)       H/sva.c:240–271
    分离 → pin_user_pages_fast → sg_alloc_append_table_from_pages
         → udma_ioummu_map → ummu_sva_matt_map(l_tid,r_tid)
         → sva_matt_inner_map → iommu_map_sgtable           H/ummu-core/core_matt.c:65–94,120–151
         → __iommu_map_sg → __iommu_map → iommu_pgsize      drivers/iommu/iommu.c:2448,2540,2674
         → [logic_ummu_map_pages] → ummu_map_pages          H/iommu.c:401
         → __arm_lpae_map → arm_lpae_init_pte               drivers/iommu/io-pgtable-arm.c:411–434
```

- **注册和授权**。UMDK B089/B131 都传递 VA 和长度。`ummu_grant` 管理访问权限。共享且 `non_pin=1` 可以跳过注册 ioctl。BW17 DS 常规配置将 flag 清零后设置读写权限，`non_pin=0`。`hugepage_enable` 影响 provider 队列缓冲区，需单独确认 KV 池。
- **设备和令牌**。`U/udma_main.c:880–889` 读取 `ummu_get_sva_mode(dev)`。关闭 `sva_separated_mode`，或设备支持 IOPF 且具备 STALLS，均可能启用共享。还取决于 `CONFIG_UB_UMMU_SVA_SEPARATED_PAGES`。在 `U/udma_ctx.c:42,63–89` 回填的 `sva_sep_mode_en` 是设备 context 证据。B 端导出令牌另经 `H/ummu-core/core_ioctl.c:574–705` 查询 `get_hw_cap(NULL)`，分别进入 `user_mode_device_init` 或 `sva_separated_mode_dev_init`。仅在目标进程和令牌用途唯一时，才能将进程级令牌证据与该次注册关联。
- **共享页表**。`H/sva.c:270` 的 TTBR 指向进程页表。`arch/arm64/mm/hugetlbpage.c:22–30,283–299` 和 `asm/pgtable.h::pud_sect_supported` 表明 4 KiB 基页下的 1 GiB HugeTLB 由 PUD 块覆盖。须核对目标 VMA 的 `ht`、页长、驻留字节和运行内核。仅有物理连续 PFN 不足以推断页表层级。定制内核若需直接证据，可在匹配调试构建中持 mm 和相应锁，按目标范围统计 present 的 HugeTLB、PUD、PMD、PTE 覆盖。禁止输出地址。
- **独立页表**。`U/udma_common.c:42–49,86–115` 每次最多固定 `PAGE_SIZE/sizeof(struct page *)` 页。4 KiB 下每批最多 2 MiB。`lib/scatterlist.c:416–522` 可跨批续接，`__iommu_map_sg` 再合并物理相邻 SG。`iommu_pgsize` 取有效域位图、剩余连续长度、IOVA 和 PA 共同对齐所允许的最大单位。新注册、完整对齐、连续的 1 GiB 区间在 4 KiB 域中可以是 1 个 1 GiB 块，偏移 2 MiB 后仅注册剩余部分则无法形成这个块。注册后以偏移读 584 B 无需重建页表。
- **新版差异**。`U/udma_segment.c:369–515` 先映射远端，随后复用本地已覆盖区间或补缺。`H/logic_ummu/logic_ummu.c:453–493` 普通域可遍历多个物理实例。TID 表示翻译标识，本地 TID、远端 TID、多个实例均可能重复映射同一池，禁止跨域求和。`io-pgtable-arm.c:97–104,421–483,1348–1404` 支持 CONT 连续组。16 KiB 粒度域的 1 GiB 单位可由 32 个 32 MiB 叶子组成。每个域分别核对实际条目。

## 2　先做注册诊断

两端各自执行。B 端针对导出的 KV 源，A 端分别针对代理 Worker 和 Client 直读窗口。先单进程、单设备、单个全新 MR，再逐设备检查。其他相同长度的注册要分开。`RUN` 使用每次新建的私有目录，`PD` 指本仓 `docs/compat/pd-snapshot`。本工具不写系统配置。

```bash
umask 077
: "${PD:?}" "${RUN:?}"
mkdir -p "$RUN"
uname -r
getconf PAGESIZE
for f in /sys/module/*/parameters/sva_separated_mode /sys/class/iommu/*/ummu-iommu/pgsize_bitmap; do
    if test -r "$f"; then printf '%s ' "$f"; cat "$f"; fi
done
python3 -B "$PD/bw17_vm.py" inventory > "$RUN/vm.private"
ls -d /sys/kernel/mm/hugepages/hugepages-*
ulimit -l
```

`pgsize_bitmap` 在 sysfs 给出设备能力。最终域位图经过 `H/page_table.c` 和 `io-pgtable-arm.c` 选择、过滤。探针要求 arm64，开测前按运行内核源码或 BTF 核对下表。`prepare.py` 只枚举 tracefs 中名字唯一的函数，无法验证厂商 ABI。

| 函数 | 读取字段或寄存器 | 证据边界 |
|---|---|---|
| `udma_register_seg` | `arg0=ub_dev`，`arg1=cfg`，`arg2=udata`。`container_of(ub_dev,udma_dev,ub_dev)` 得芯片、die 和 `caps.sva_sep_mode_en` | 只接受匹配长度、用户态、非空且非错误指针返回 |
| `ummu_sva_matt_map`、`sva_matt_inner_map` | 外层 `arg0->l_tid,r_tid` 与内层 `arg0` 核对 | 同线程内按本地或远端域归类，不能按发生顺序猜测 |
| `ummu_map_pages` | `arg0=domain, arg1=iova, arg2=pa, arg3=pgsize, arg4=pgcount, arg7=mapped` | 返回成功后读取 `*mapped`，要求每域按地址顺序无缺口完整覆盖新 MR |
| `arm_lpae_init_pte` | `arg3=prot, arg4=lvl, arg5=num_entries`，`prot[52]` 为 CONT | 只记录成功写入。`__arm_lpae_init_pte` 的原型不同，不能直接替换 |
| `user_mode_device_init`、`sva_separated_mode_dev_init` | 只统计同 PID 成功返回 | 两个名字都必须唯一，且核对来自 `ummu-core/core_ioctl.c` |

使用支持 `-k` 的 bpftrace。先创建一次新进程注册，有条件时预先知道 TGID。`TGID=0` 只用于独占、目标长度唯一的短窗口。`BYTES` 取实际 `cfg->len`，裸 URMA 可核对 `memory.buffer_bytes`，DS 看整池注册日志。不得用有效载荷、KV 活跃范围或所有设备之和。示例测试单个 1 GiB MR。

```bash
tool="$PD/bw18_ummu"
TGID=0
BYTES=$((1<<30))
python3 -B "$tool/prepare.py" --out "$RUN/reg.bt" --plan "$RUN/reg.plan.json"
bpftrace -k -B line "$RUN/reg.bt" "$TGID" "$BYTES" >"$RUN/reg.private" 2>&1
```

另一终端查看 `reg.private`。等 `SEG_READY` 后启动目标池，完成一次正确性验证，核对进程成功建池。在池仍存活时对探针按 Ctrl-C 或发送 SIGINT，等待正常输出 `SEG_END`。记录探针退出状态，核查 tracefs `kprobe_profile` 对应条目的漏采变化。仅在无丢失时解析。计分重放完全关闭探针。

```bash
python3 -B "$tool/report.py" "$RUN/reg.private" "$BYTES" \
  --plan "$RUN/reg.plan.json" --expected 1 >"$RUN/reg.json"
```

`--expected` 指同一 PID 预期注册次数。可加 `--require-token`，或在独立页表确认时加 `--require-role remote`（B）、`--require-role local`（A）、`--require-leaf`。缺失所要求的证据、错误、告警、返回不配对、注册长度或覆盖不符都应标为未通过。只归档 `reg.plan.json` 和 `reg.json`，不归档原始探针输出。程序不能发现一整条未被观测的路径，仍需核对预期设备和域清单。

| `evidence` | 可以报告 | 仍需补齐 |
|---|---|---|
| `shared_context_token`、`shared_context` | 捕获到共享 context，前者还观察到同进程令牌初始化 | B 核对导出令牌，A/B 核对实际 CPU VMA 和 TTBR，不能从空域列表推断 4 KiB |
| `separate_leaves` | `observed_leaves` 给出成功写入的层级、CONT 和条目数 | 核对每端目标域，排除后续拆分和重新注册 |
| `separate_units` | `mapped_bytes_by_unit` 是各尺寸的成功覆盖字节 | 仅在匹配的无 CONT 源码上有条件地推导叶子，注明“源码推断” |
| `context_only`、`unknown_context`、`mixed` | 模式或映射证据不足 | 保留已观测字段和阻塞原因，不能据此验收页表层级 |

复测异常必须新建目录。符号内联、BTF 类型不可见时，先记录具体失败。`--without leaf`、`--without roles`、`--without token` 或 `--without maps` 可逐项去除无法加载的探针，不得为消除反例而关闭。若独立表只缺叶子符号，可在匹配调试构建的 `__arm_lpae_map` 成功路径汇总 `size,block_size,num_entries,lvl,cont`。缺模块 BTF 时，仅在核实 `ubcore_seg_cfg` 前两项为 `u64 va,len` 及 `ummu_matt_domain` 前两项为 `u32 l_tid,r_tid` 后，才能在 `prepare.py` 加 `--verified-prefix`。该模式缺失的域位图、设备标识、SVA 模式均标未知。若注册函数本身不可挂，直接从匹配的 UMDK 私有诊断构建在 `hw/udma/udma_u_ops.c` 的赋值处记录每个物理 context 的 `resp->sva_sep_mode_en`，B089 第 151 行、B131 第 164 行，补充导出 TID 分支和池验收。无法确认的项列为阻塞。

## 3　对照 DataSystem 与实际负载

| 池 | B089 调用点，以 `src/datasystem` 为根 | 实际用量 |
|---|---|---|
| B 源 | `worker/object_cache/native_read_exports.h:117–154` → `common/rdma/fast_transport_manager_wrapper.cpp:134–153` | `ptr-GetOffset()` 与 `GetMmapSize()` 定位整池。`native_read_pool_mb` 是保活预算 |
| A 代理 | `worker/object_cache/service/worker_oc_service_get_impl.cpp:394–403,460,495–501` | 核对 A Worker 共享单元及其自身映射，随后 Client 才映射给算子 |
| A 直读 | `client/object_cache/object_client_impl.cpp:3593–3612` → `common/rdma/urma_manager.cpp:461–519` | `window.base/length` 是独立 UB 池，`window.data` 是这次窗口。两版 Python 默认 256 MiB，1 GiB 测试在首次建池前设 `fast_transport_mem_size=1<<30`，普通页对照同容量。主线按总池做一次 mmap 和注册后再分给多个 arena |

Worker 使用 `--enable_urma=true --urma_register_whole_arena=true --enable_huge_tlb=true` 和 `DS_URMA_WORKER_HUGEPAGE_MB`，Client 用 `DS_URMA_CLIENT_HUGEPAGE_MB`。清除对应 `*_THP`，设为 off 也会冲突。每次 mmap 的长度须为显式页型的整倍数。启用 `DS_URMA_PAGE_AUDIT=1`，按角色核对 `kernel_kib`、`mmu_kib`、`ht=regions` 和 `Private_Hugetlb + Shared_Hugetlb`，使用 `bw17_ds_pages.py --require-full` 验收显式页。THP 看 `AnonHugePages` 或 `ShmemPmdMapped`，另列实际占比。池预触页前设 NUMA，核实 `numa_maps`、节点池变化及采样落点。单个大页无法跨节点交错。比较单节点和跨 die 方案时固定总容量、有效行分布及并发度。

按每个新 MR 和物理域检查 `Σ(条目数 × 叶子字节) = Σ(*mapped) = 注册字节数`。4 KiB 域 `level=1, contiguous=false, entries=1` 对应 1 GiB 单块。64 KiB 域 `level=2, entries=2` 对应两个 512 MiB 块。启动证据的有效期截至任何销毁、重绑或拆块。若池可变，另核 `udma_unregister_seg`、`ummu_unmap_pages`、`arm_lpae_split_blk_unmap` 及生命周期日志。整个过程不放宽对象范围、版本或回收约束。

**持续 READ 另测 PMU。** 按 [BW17 采样规程](bw17-observe.md) 在两端独立校准各 PMCG。至少采集 `tbu_tlb_cache_hit_rate`、`tbu_ptw_latency`，再查 `tbu_plb_cache_hit_rate` 与 `tbu_pptw_latency` 区分权限表压力。`drivers/perf/hisilicon/ummu_pmu.c:623–645` 计算比值，0 可能来自空闲或截断。报告原值、有效时间窗、运行比例，禁止跨实例相加百分比或直接把 latency 当 ns。页表块大小、TBU 缓存跨度和有效带宽各自需要证据。以 1024 项作为压力试验假设，不把它当作实测容量。

开发机通过 `python3 -B -m unittest discover -s "$PD/bw18_ummu"` 运行解析器测试，`python3 -B "$PD/bw18_ummu/check_compile.py"` 在模拟结构及参数下离线编译 20 个组合。开发机没有 ARM64 UDMA 硬件，现场仍需验证探针加载、实际映射和端到端性能。
