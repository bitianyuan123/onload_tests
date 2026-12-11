# UB.MEM / urma 上手指南（无上下文版）

> 目的：让**没有任何历史上下文**的开发者/agent 在本环境（鲲鹏 950 双机）
> 快速完成三件事：①验证 UB.MEM、urma 链路与性能；②用 UB.MEM 编写跨机
> 共享内存应用；③用 urma 编写跨机通知应用。
> 所有数字实测于本环境（见 §6），引用须带口径。
> 配套文档：summary.md（四通知模式 + §九访存层级）、memlat/benchmark_analysis.md
>（benchmark 全分析）、memlat/src/（探针源码，可直接复用）。
> 补充（2026-12-09）：§2.5/§4.2 注/§4.4 来自 hisparse-host 项目
> #50~#67 批量实测（探针 `hisparse-host/hisim/probes/dualhost/`，含
> ubmem_probe.c 六读变体 / urma_probe.c 多 SGE 单边读写 / 数据 CSV），
> 覆盖"逐笔依赖链"之外的**批量读/写最优形态**——上手性能验证看 §2.4，
> 编写数据搬运应用先读 §2.5 形态选型表。
> 补充（2026-12-10）：**当前双机环境**（worker1=141.61.91.188 ↔
> master=141.61.91.189）的可用性矩阵、实测性能与注意事项见 **§7**——
> 本环境开发/验证先读 §7，与 §1 环境表（.168↔.167 机组）不同机房。
> 补充（2026-12-11）：urma 深入开发知识扩容——**CQE 消费模式两通道与
> 实测要点（§3.5）**、**单边 opcode 支持矩阵（§3.6）**、**流/连接/设备/
> SGE 关系与 bonding 聚合选型（§3.7）**；本环境实测口径（CQE 时延、
> opcode 四态、bonding 聚合带宽）见 **§7.6**。

## 0. 一页总览（选型决策）

| 你要做什么 | 用什么 | 关键数字（本环境实测） |
|---|---|---|
| 跨机大块数据传输（>L3 工作集） | UB.MEM 导入方 NC 写（推送） | 发射 4.6ns/store 恒定，footprint 不敏感 |
| 跨机小散段推送（≤64B 块，逐行发射） | ST64B **批量窗口内核**（§2.5） | 46ns/584B 散段 = 12.7GB/s（per-64B 逐块的 6.6×）；连续 13.9GB/s |
| 跨机拉取数据（小散段、逐行搬回落地） | 导入方 NC **LD64B 单指令 64B 读** + stp 落地（§2.5） | 55ns/行（584B）= 10.53GB/s T=16；T=1 即与不落地读持平 |
| 跨机拉取数据（依赖链/逐笔） | 导入方 NC 读（批量+MLP） | 依赖链逐笔 438ns（贵！）；顺序流水 28ns/行读 |
| 跨机大块传输（散段需求窗、owner 不参与） | urma 单边 READ 多 SGE 单流（§4.4） | ~26GB/s 单流；~2.4MB 饱和 30.3GB/s；多请求并发**不增**聚合带宽 |
| 跨机消息/状态同步（写后告知对端） | **不能靠 NC 写自身时延**（传输批量聚合） | 单写可见时延不透明，须配通知通道 |
| 低时延通知（接收方自旋可接受） | poll（忙等） | 1B RTT ~0.7µs；恒占 1 核/端 |
| 低时延 + 空闲不占核（**默认推荐**） | mix（自旋+urma 唤醒混合） | 压满=poll 的 99%，空闲 0.019 核 |
| 稀疏低载、机器满载风险低 | urma 纯阻塞 | 跨节点单向 15µs；饱和争核时崩到 ms 级 |
| 无 urma 硬件兜底 | tcp 通知 | 全面劣于 urma ~7µs |

## 1. 环境与前置条件

| 项 | 值 |
|---|---|
| 机器 | .168（76.53.151.168）↔ .167（76.53.151.167），root ssh 免密 |
| CPU | 鲲鹏 950 7592C @2.3GHz aarch64；48 核/socket×2；L3 23MB/cluster |
| 绑核 | server(.167) taskset -c 8；client(.168) taskset -c 16（实测最优基线） |
| UB.MEM SDK 库 | `/usr/local/ubs_mem/lib/libubsm_sdk.so`；头文件 `U-XPC/third_party/ubm/ubs_mem_def.h` |
| urma 运行时 | `/usr/lib64/liburma.so`；头文件 `/usr/include/ub/umdk/urma/`（urma_api.h / urma_types.h，jetty API 体系，**无 QP/PD/MR 概念**） |
| urma 编译 | `gcc x.c -I/usr/include/ub/umdk/urma -lurma -lpthread -lm` |
| UB.MEM 编译 | `gcc x.c -I<U-XPC>/third_party/ubm -ldl`（SDK 运行时 dlopen，见 §2.1 骨架） |
| urma 性能工具 | `umdk/src/urma/tools/urma_perftest` |
| UB 段清理 | `U-XPC/output/ub_shm_clean -f`（**两端都要跑**；.167 上在 /root/ub_shm_clean） |
| THP 注意 | 本机 THP=always：4K 基线必须 `MADV_NOHUGEPAGE`，否则被 2MB 页背书污染 |

## 2. UB.MEM 开发方式（跨机共享内存）

### 2.1 SDK 最小骨架（server 导出方 / client 导入方）

```c
#include "ubs_mem_def.h"
typedef int (*fn_init)(const ubsmem_options_t*);
typedef int (*fn_alloc)(const ubs_mem_provider_t*, const char*, size_t, mode_t, uint64_t);
typedef int (*fn_map)(void*, size_t, int, int, const char*, off_t, void**);
typedef int (*fn_unmap)(void*, size_t);
typedef int (*fn_dealloc)(const char*);

/* dlopen("/usr/local/ubs_mem/lib/libubsm_sdk.so") 后 dlsym：
   ubsmem_initialize / ubsmem_shmem_allocate_with_provider /
   ubsmem_shmem_map / ubsmem_shmem_unmap / ubsmem_shmem_deallocate */

/* ---- 导出方（数据所在机器，本例 .167）---- */
ubs_mem_provider_t src = {0};
gethostname(src.host_name, ...);        /* 本机主机名 */
src.numa_id = 0; src.port_id = UINT32_MAX; src.socket_id = UINT32_MAX;
p_allocate(&src, name, LEN, 0666,
           UBSM_FLAG_ONLY_IMPORT_NONCACHE | UBSM_FLAG_MEM_ANONYMOUS);
p_map(NULL, LEN, PROT_READ|PROT_WRITE, MAP_SHARED, name, 0, &addr);
/* addr 即本机可缓存（CC）读写映射；用完 unmap + deallocate */

/* ---- 导入方（远端机器，本例 .168）---- */
p_map(NULL, LEN, PROT_READ|PROT_WRITE, MAP_SHARED, name, 0, &addr);
/* addr 为 NC（非缓存）跨机映射：读写均合法但受 §2.2 合约约束 */
```

关键 flag：`ONLY_IMPORT_NONCACHE`（导入方映射为 NC/O_SYNC）、
`MEM_ANONYMOUS`（匿名页）、`MMAP_HUGETLB_PMD`（2M 大页 A/B，段长须 2M 对齐）。

### 2.2 NC 映射合法访问合约（**S 级红线，违反=硬件级故障**）

NC 映射不是"慢一点的普通内存"，违反合约的后果是 RAS 整机挂死 ~10s /
SIGSEGV / SIGBUS，不是可恢复错误：

1. **导入方 NC 映射上禁止任何 CMO**（dc civac 等）→ 跨机 RAS 整机挂死。
   CMO 只在**本端 cacheable 映射**合法（导出方对自己的 CC 映射
   "reader clean line"：civac+dsb 再读）。
2. **load 宽度 ≤8B**：普通 `ldr`/acquire load（LDAPR）合法；整数 `ldp`
   （16B）→ SIGSEGV（实测：第 1 条 ldp 可通过、`[x, #16]` 立即 fault）；
   memcpy 宽拷贝原语禁止。
3. **LD64B 例外（FEAT_LS64 读侧，2026-12 实测背书）**：单指令 64B 读入
   x4-x11 连续 8 寄存器，在 NC 导入映射上**合法执行**（NC 映射收单笔
   64B 事务）；但在普通 cacheable 本地映射上执行同一指令 → **SIGBUS**
   （普通 DDR 映射不收单笔 64B 事务）。硬性前提：**源地址 64B 对齐**
   （584B 两段布局 576B 主区=9×64 天然满足；整行连续 584B 错位布局
   不满足）。这是 NC 读"落地拷贝"形态的最优原语（§2.5）。
4. **写**：普通 8B store 任何时候合法；**ST64B（LS64，生产主写路径）**
   仅当 ①64B 对齐（违者 SIGBUS）②跨机使用（本机自导入映射上 SIGBUS）；
   非整行数据降级普通 8B store。批量窗口形态见 §2.5（per-64B 逐块发射
   不是硬件地板，K=3 窗口批量可再快 6.6×）。
5. **段名 ≤48 字节**（SDK 上限）：超长 → `alloc failed ret=6010`
   （mxmem_shmem.cpp "Name length(48) is 0 or over limit"）。段名加
   时间戳时注意前缀长度。
6. **段生命周期**：段名加时间戳保证会话唯一；ALREADY_EXIST 报错退出，
   **绝不盲删重建**（盲删 → 对端 cfg_table 失效 → RAS）；DONE→ACK 有序拆除；
   对端持引用期间**禁止**释放段或 pkill 对端进程（历史四次 RAS 的直接
   诱因），热复位不清残留须全下电。
7. 轮询对端 flag 一律**有节奏**（≥20µs nanosleep 间隔），无紧自旋。

### 2.3 编程模型要点（写什么、怎么可见）

- **写路径（推送）**：导入方 NC 写是 posted store——CPU 侧只付发射间隔
  （4.6ns/store），写**异步**经传输批量聚合到达远端。因此：
  - 数据写完 ≠ 对端可见；**同步语义必须外部化**（通知通道，§3/§4 或
    urma），不能靠写自身时延做同步；
  - 顺序流式写整行（8×8B/行）比逐行单写有效带宽高。
- **读路径（拉取）**：NC 读是同步 load（CPU 等数据跨机返回）——
  依赖链逐笔 438ns 极贵；**必须按整行/批量 + 访存间无依赖（MLP 流水）组织**
  （顺序行读有效 28ns/行读、整行逐 word 9.4ns/word）。
- **互斥设计**：双方没有天然互斥原语——用**区域物理隔离**（只读区/写区
  分开）+ 相位字时序，而不是依赖"对方读到最新值"。
- 传输可能乱序/延迟落地：跨端数据消费前先校验（in-bounds + checksum，
  带重试）。

### 2.4 快速验证链路与性能（无上下文可复现）

```bash
# ① 最小 op 探针（推荐先跑，验证服务面+数据面）：
#    ubmem_probe.c：pingpong/st64bw/ccread/xfer/mtread/rab/rrow（见探针注释）
# ② 访存性能矩阵（memlat，本仓库已归档）：
cd /home/bty/results_urma/memlat/src
gcc -O2 -I/home/bty/U-XPC/third_party/ubm -o memlat_ub memlat_ub.c -ldl
# 两端部署后（先 server 后 client；实验间 ub_shm_clean -f 两端）：
.167: taskset -c 8 ./memlat_ub server <段名含时间戳>
.168: taskset -c 16 ./memlat_ub client <同名>
# 输出 NC 写发射 4.6ns / 同目标 43ns / NC 读 chase 438ns 等全矩阵
# ③ 本地层级基线（PMU 双印证）：
gcc -O2 -o memlat_local memlat_local.c && taskset -c 0 ./memlat_local 16K ... 512M
# ④ 批量读/写形态矩阵（hisparse-host 探针，六读变体 + 批量 ST64B 推送）：
cd hisparse-host/hisim/probes/dualhost && make
.167: ./ubmem_probe mode=server name=<段名≤48B含时间戳> cpu=2 seglen_mb=16 clients=1
.168: taskset -c 64,66,...,94 flock /tmp/hisim_bench.lock ./ubmem_probe \
        mode=client server=<.167 IP> name=<同名> op=rrowmt \
        row_bytes=584 rows=744 split=1 threads=16 pattern=rand \
        reps=100 warmup=30 vmax=6 seglen_mb=16
#   → 六变体逐行输出（acq/plain/memcpy/pstore/r64s/r64ld），vmax 参数控制
#     变体上界：默认 5（含 r64s，不含 r64ld）；vmax=6 显式加测 LD64B 变体
#     （须 split=1：576B 主区 64B 对齐是 LD64B 硬性前提）。
#   写方向推送：op=push ls64=1 pm=1（pm=0 逐 64B 块对照 / pm=1 obmm
#     批量窗口内核 nc_copy_st64b 原样内置）。
```

探针运行纪律（防互相污染与 RAS）：①并发测量用 `flock` 串行化；②`clients=1`
server 在 client DONE 后自动拆除，**每轮 client 起新 server + 新段名**；
③READY 轮询须用**每轮独立日志文件**（复用旧日志会把上一 server 的 READY
误判为本轮就绪）；④`cpu=` 参数钉单核亲和，与 `threads>1` 冲突（"not
enough allowed cpus"）——多线程一律用 `taskset -c <核集>` 预设核集、不传
`cpu=`；⑤测量结束检查对端无残留探针进程再收工（`ps -ef | grep probe名`）。

### 2.5 批量读/写搬运形态选型（小散段 ≤KB 级行，hisparse #50~#67 实测）

场景：每行 584B（576B 主段 + 8B 尾段，两段布局 split）× 744 行随机散段，
跨机拉回（NC 读）或推出（NC 写），T=16 线程行级并行（各绑物理核，barrier
轮同步）。**读侧"落地拷贝"变体全谱**（同一探针骨架逐变体 A/B，ns/行）：

| 变体 | 实现要点 | T=16 ns/行 | GB/s | 定位 |
|---|---|---|---|---|
| acq | 逐 8B LDAPR acquire | 2139~32263 | 0.27~0.02 | **探针伪影口径**：逐行 acquire 强制串行远端读出，只在同步语义必需处用 |
| plain | 8B LDR 流水只入寄存器（不落地） | 58 | 10.0 | 上界参照，消费方仅校验和场景可用 |
| **r64ld** | **1×LD64B（单笔 64B NC 读）+ 4×stp 落地** | **55** | **10.53** | **真拷贝最优**（源 64B 对齐前提）；T=1 即与 plain 持平 |
| pstore | 72×8B LDR 流水 + 8B store 落地 | 72~73 | 7.98 | LD64B 不可用/非对齐时的回退（memcpy 的 5.3×） |
| r64s | 64B 块 8×LDR 装寄存器 + 16B stp 落地 | 96 | 6.05 | 逊于单笔 LD64B：寄存器形态相同、发射次数才是差别 |
| memcpy | glibc 整行拷 | 389 | 1.50 | 584B 非 64 对齐进 glibc 慢路径（8× 惩罚）；**对齐时可用** |

读侧结论：**NC 读"≤8B 合约"的软上限是不落地 10.0GB/s，落地最优 LD64B
10.53GB/s**——LD64B 把 64B 读压成单事务后落地成本几乎被流水隐藏（T=1
即 717≈plain 727ns/行）；规模扫描（744→5952 行）全程平坦 55ns/行，
per-row 固定成本主导、规模零敏感；行级并行 T=16 近线性 15×。

**写侧推送形态**（584B×744 散段，per-段口 vs 批量内核口）：

| 形态 | 实现要点 | ns/行 | GB/s |
|---|---|---|---|
| per-64B 逐块 ST64B | 每行 9×{8×CC ldr 装 blk + 1×ST64B} | 299~316 | ~1.9 |
| **obmm 批量窗口 nc_copy_st64b** | K=3 窗口：24×8B ldr 装寄存器在飞 + 3×ST64B 背靠背（192B/批）+ head/tail 字节梯 | **46** | **12.7** |
| 巨拷贝 460KB（任一口径） | 连续大块 | — | 13.9（写通路饱和） |

写侧结论：**299ns/行是 per-64B 逐块发射的实现开销、不是硬件地板**——
批量窗口（寄存器在飞 + ST64B 背靠背）快 6.6×；连续写两口径等价（通路
饱和）。工程上：**写路径永远用批量内核/整行流水，别逐块发射**；源码
参考 obmm `src/libobmm-accel/memcpy_nc.S`（本探针已原样内置，Mulan PSL
v2, Author: Yuhao Zhang），其 `memcpy_nc_mt` 分发规则：dst 是 CC → glibc
（即 NC→CC 读方向）、dst 是 NC → st64b 内核（写方向）、NC→NC → 64KB CC
staging 分相。

## 3. urma 开发方式（跨机通知/低时延事件）

### 3.1 API 体系

urma 是华为 UBUS 上的用户态 RDMA 类接口，jetty API 体系：**jfc**（完成队列，
类似 CQ）、**jfr**（接收段+预挂）、**jfs**（发送段），无 QP/PD/MR 概念。
头文件 `/usr/include/ub/umdk/urma/`。

### 3.2 关键开发要点（跨机通知实现，均经探针实测验证）

1. **跨节点必须指定具体 udma 设备**（如 `URMA_DEV=udma2`）；
   `bonding_dev_0` 仅本机聚合语义，跨节点 send 不达。
2. **收发必须分离 jfc**：jfr 与 jfs 各绑一个 jfc/jfce，否则自己 send 的
   completion CQE 混进接收事件循环 → 回声风暴/假 RTT。
3. **消费端在任何 send 到达前先 `urma_rearm_jfc(jfc,false)`**：
   漏 rearm = 永远收不到事件。
4. **send 端 `complete_enable=1` + 持续 drain 自己的 jfc**：否则 WR 槽位
   不回收，~68 outstanding 后 post 永久 EINVAL(22)（EINVAL 是暂态队列满，
   重试+drain 可恢复）。
5. **bonding 上 jfce->fd 不可直接用作事件源**（是 liburma 内部
   eventpoll，poll 永远 0）：用 `urma_user_ctl(...BONDP_USER_CTL_GET_JFCE_FD_LIST)`
   拿真实 fd 列表（udma 设备上 jfce->fd 可用，fd list 为空须回退）。
6. 唤醒消息选 **SEND(inline)**：与 WRITE_IMM 单向延迟无差异但少 import 段；
   注意 **RM 下 WRITE_IMM 也不免预挂 recv**（不 post recv 全部 RNR）。
7. 消费顺序（去重二次事件）：wait_jfc → ack_jfc → poll → repost → rearm。
8. 验证性能：`urma_perftest`（umdk 树内）+ 自建 ping-pong（无 NTP 时只测
   RTT，单向时间戳不可用）。

### 3.3 XPC 通知模式开关（现成框架 U-XPC/libipc）

```bash
XPC_UB_NOTIFY=poll|urma|tcp|mix    # 通知模式（默认 poll）
XPC_UB_NOTIFY_URMA_DEV=udma2       # urma 设备
XPC_UB_NOTIFY_SPIN=<N>             # mix 自旋预算
```
验证 mix 真正生效看 server 日志 `ubn final: sent/consumed/timeout` 统计
（**回退是静默的**——假配置会给出"干净的 poll 数据"）。

### 3.4 单边数据传输（jetty READ/WRITE 多 SGE，hisparse #52/#59/#64 实测）

urma 除 jetty send/recv（§3.2 通知）外还有**单边数据面**：jetty 上 post
`URMA_OPC_READ`（对端内存拉回本地）/ `URMA_OPC_WRITE`（推到对端），
无报文交换、对端零参与。开发要点（urma_probe.c 实测验证）：

1. **内存注册 + token 交换**：传输前 `urma_register_seg` 本地段、
   `urma_import_seg` 导入对端段（token 经带外/通知通道交换）、
   `urma_import_jetty` 导入对端 jetty；结束时严格逆序 unimport。
2. **WR 多 SGE 编码**：一个 WR 内联 `nr_sge` 个 `urma_sge_t`（本地
   lkey+addr+len，远端 rkey+addr）——**散段需求窗应编码为多 SGE 单 WR/
   少数 WR**，比逐段一个 WR 快一个量级（纯多 WR ~3GB/s vs 多 SGE ~26GB/s）。
   非连续段（两段布局）一 WR 双 SGE 代价 ≤5%。
3. **深度参数化**：`mem_mb/rwin_mb`（数据窗）与采样上限注意——探针
   采样数组上限若耦合循环轮数，reps 超限实际不执行（历史并发假数据根因）。
4. **单边语义完成**：send 侧 jfc 同样要 drain/complete_enable（§3.2
   第 4 条同适用）；READ/WRITE 双向同量级、WRITE 略优（14.09 vs
   15.87µs/744 行 584C4），读为主场景选单边 READ。

### 3.5 CQE 消费模式（两通道，均实测验证）

urma 的完成通知（CQE/CR）由 UDMA 硬件写入 jfc 完成队列，用户态两种消费
通道，可按场景混用：

| 模式 | API 调用序列 | 特性 |
|---|---|---|
| 忙轮询 | `urma_poll_jfc(jfc, cr_cnt, cr)` 循环 | 非阻塞批量收割；队列空返回 0。带宽/吞吐主路径（配流水线 depth） |
| 事件阻塞 | **`urma_rearm_jfc(jfc, solicited_only)` → `urma_wait_jfc(jfce, cnt, timeout, jfc_arr)` → `urma_ack_jfc(jfc_arr, cnt_arr, n)`** | 队列空时线程睡眠、CQE 到达经 jfce 事件唤醒；时延/省 CPU 场景，实测**比忙轮询更快**（§7.6） |

要点（踩过坑的硬规则）：

1. **事件模式必须先 rearm**：`urma_wait_jfc` 前不 `urma_rearm_jfc` 则
   jfce **永不触发**、每次超时（现象=程序无输出挂死）。每次 wait 消费后
   要重新 rearm 才能等下一批事件。
2. **消费顺序**（去重二次事件）：rearm → wait → ack → poll → 处理。
3. **出错也走 CQE**：`cr.status` 0=SUCCESS；8=REM_ACCESS_ABORT_ERR
   （段权限被 UMMU 拒，如目标段注册缺相应 access 位）。不要只按
   "poll 返回 0"判成功——先 `poll>0` 再查 `cr.status`。
4. **nocomp / fire-and-forget**：WR 的 `flag.bs.complete_enable=0` 则该
   WR 不产生 CQE（实测 n-1 条 nocomp + 1 条 comp 总 CQE=1）。适合
   "最后一条锚定完成"的批量写法，省完成开销；但中间批次无完成语义，
   不可提前复用 buffer。
5. **batch**：单次 `urma_poll_jfc` 给足 cr 数组容量即可一次收回全部就绪
   CQE（实测 32/64 条一次收回），不必逐条 poll。

### 3.6 单边 opcode 支持矩阵（jetty 单边操作，实测）

urma jetty 除 §3.2 的 send/recv（双边通知）与 §3.4 的 READ/WRITE 外，
完整单边 opcode 清单如下（**DRAM 段为目标实测**；四态定性）：

| opcode | 状态 | 说明 |
|---|---|---|
| READ (0x10) | ✅ 可用 | 数据面主力；dst=本地段，src=远端 import 段 |
| WRITE (0x00) | ✅ 可用 | 数据面主力；**跨机 WRITE 必须先 import 对端 jetty**——WR 的 dst 由 tjetty 对端所在机器的 UDMA 解析执行 |
| WRITE_IMM (0x01) | ✅ 可用 | WRITE + 携带 8B 立即数：发起方收正常 CQE，对端收 `RECV_CE` 事件且 `imm_data` 完整（"数据+通知"一体的双端闭环）；**RM 模式下对端仍需预挂 recv**，否则 RNR |
| NOP (0x51) | ✅ 可用 | 控制面占位 |
| CAS (0x20) / FADD (0x22) | ✅ 可用（有前提） | 远程原子 RMW：**目标段注册 flag.bs.access 必须含 ATOMIC 位**，否则硬件权限校验拒绝 → CQE status=8。可做远端锁/计数器/元数据 |
| SWAP / FSUB / FAND / FOR / FXOR / WRITE_ATOMIC | ❌ post 即拒 | `urma_post` 返回 EINVAL(22)，驱动未开放，勿重试 |
| WRITE_NOTIFY (0x02) | ⛔ 禁用 | post 后驱动不返回（进程挂死），头文件即注 "not support" |

**段注册 access 位是权限总开关**（urma/ubcore 一致，实测校验）：
READ|WRITE 必备（只给 LOCAL_ONLY 会拒外部访问 → 对端 CQE status=8）；
需要原子再加 ATOMIC。注册参数错不在 post 时报，而在对端执行时以 CQE
status=8 出现，排障先核段注册 flag。

### 3.7 流/连接/设备/SGE 关系与 bonding 聚合选型（概念模型）

```
设备（urma device）           ← urma_open_device / jetty 创建时选定
 └─ jetty（连接端点）          ← import 对端 jetty_id 建立一条"连接"
     └─ jfs（流，WR 提交通道）  ← 一个 jetty 可建多个 jfs；每个 jfs 一条流
         ├─ WR（提交单元）      ← 逐条 post 入队（complete_enable 决定有无 CQE）
         │   └─ SGE 列表       ← 只描述一条 WR 内的内存布局，不产生并行
         └─ jfc（CQE 队列）     ← 流各自绑定 jfc/ceqn，完成语义按流闭环
```

**核心规则：流（jfs/jetty/进程）是链路分发的粒度，WR/SGE/深度都不是。**
单条流固定哈希到一条物理链路——加 depth、加 SGE、加消息尺寸都只把这一条
流喂饱（单流上限 ≈ 单链路上限），吃不到第二条链路。bonding_dev_0 的价值
是把多个 UDMA 引擎聚合成一个设备，让**≥2 条并发流**有机会各占一条链路。

选型速查：

| 场景 | 用什么 |
|---|---|
| 单连接、时延敏感小消息（通知/RPC） | udma2 单设备，poll/mix（§3.2）；bonding 无益（小包封装开销反而更慢） |
| 单流大块传输 | udma2 单流即最优（§7.6 单流带宽≈单链路上限）；多请求并发**不增**聚合带宽 |
| 总带宽需 > 单链路上限 | **应用侧 ≥2 并发流**（多进程/多 jetty/多 jfs）+ bonding_dev_0（两端同用，须 `--ctp`）；或应用自己分流到 udma2+udma5 两个设备（等价手工 bonding，省封装开销，代价是感知拓扑） |
| 流数上限 | 流数 ≥ 物理链路条数即可；再多的流只分食既有链路，总带宽封顶

### 4.1 访存层级（读写依赖链，pointer-chase 零 MLP）

| 层级 | ns |
|---|---|
| L1d / L2 / L3 | 2 / 5-9 / 8-38 |
| DDR 同 node（2M页） | 92-96（4K 页 115-124，TLB +28ns） |
| DDR 同 socket 远 node / 跨 socket | 131-140 / 235-259 |
| **UB 导入方 NC 读**（跨机同步往返） | **437-439**（全谱系最贵档） |

### 4.2 UB.MEM 访存路径（口径=关键！）

| 操作 | ns | 口径 |
|---|---|---|
| NC 随机行写 | 4.6/store | posted 发射间隔（**非写完成**），footprint 2MB~62MB 恒定 |
| NC 同目标串行写 | 43-45 | 接口同目标保序周转（非写完成；两目标交替恶化至 220） |
| NC 全行流式写 | 3.85~13.53 GB/s | 均为发射侧口径，真实带宽需对端计时（分歧未裁决） |
| NC 读依赖链 | 437-439 | 真跨机同步往返（与本地谱系同口径可并列） |
| NC 读顺序流水 | 28/行读 | 无依赖读流水（≈438/16 在飞），批量拉读的正确姿势 |
| NC 写可见性 | 一次批量可见 | 单写可见时延不透明 → 同步必须外部化 |
| 导出方读已落地数据 | 8-11（L3 驻留） | 数据落地后=本地层级，跨机部分不体现 |

> 上表为"单笔访存"口径；**批量搬运行态**（小散段行级读/写、多 SGE、
> 多线程并行下的落地拷贝变体全谱）见 §2.5（UB.MEM 读/写形态）与 §4.4
>（urma 单边传输），两表口径不同不可直接混比。

### 4.3 通知/唤醒（跨机 .168↔.167）

| 通道 | 时延 | 吞吐/占核 |
|---|---|---|
| poll（忙等） | 1B RTT 706ns；RPC 64B p50 1.56µs | 605k QPS；**恒占 1.003 核/端（任何负载含空闲）** |
| mix（推荐默认） | 1B 645ns ≈poll；RPC 与 poll 差 <2% | 压满=poll 99%；100QPS 时 0.05 核、空闲 0.019 核 |
| urma（阻塞） | 1B 15µs（jfce 聚合 poll 口径）；跨节点单向半程 15µs | 非竞争 RPC 57k QPS/18µs p50；**饱和争核时唤醒排队 ~1000×（4.2ms）** |
| tcp（兜底） | 1B 23µs；RTT 为 urma 的 1/2.4 | 25-26k QPS |
| 跨节点 URMA vs TCP（RTT 拆解） | urma 24-29µs vs tcp 57-72µs | 差值 80% 在协议栈 residual；urma doorbell MMIO 发起 0.6µs vs send syscall 4-5µs |

### 4.4 urma 单边传输性能（.168↔.167，744 行 × 584B C4 两段，hisparse #52/#59/#64）

| 口径 | 时延/带宽 | 备注 |
|---|---|---|
| sg2read 多 SGE 单流（1,488 SG/需求窗） | 16.65~17.54µs；24.8~26.1GB/s | 散段回载主选形态；两段 vs 连续 ≤5% |
| sg2write 同形态对照 | 14.09µs；30.8GB/s | write 略优，语义无瓶颈 |
| 规模扫描单流 | 25.8→30.3GB/s，~2.4MB 饱和 | 引擎串行上限（#64） |
| **多请求并发 K=1~7（墙钟真聚合）** | K=1 26.2 / K=2 33.2 / K=4 30.8 / K=7 24.0~28.8GB/s | **并发不增聚合带宽**——共享瓶颈=引擎/链路仲裁；R=7 请求单流即最优（#59，勿用 Σ per-client rate 口径，见 §5 表） |

判定：单流即最优带宽利用率形态；批化（更大 SGE 需求窗）对小段收益
显著、超出 ~2.4MB 后饱和；跨机数据面选型上 urma 单边 READ ≈ UB.MEM
NC LD64B 读的 2.5×（26 vs 10.5GB/s）——**大块/散段回载优先 urma 单边，
UB.MEM NC 仅作 urma 不可用时回退或写推送（批量 ST64B 12.7GB/s）**。

## 5. 踩坑速查（症状 → 根因 → 处置）

| 症状 | 根因 | 处置 |
|---|---|---|
| NC 映射 civac 后整机挂死 ~10s | 跨机 RAS（CMO 违约） | BMC 恢复；删代码，CMO 只留导出方 CC 侧 |
| NC 读/写宽访存崩溃（SIGSEGV/SIGBUS） | >8B load / ST64B 未对齐或本机自导入 | 改 8B 普通访存；ST64B 仅跨机+64B 对齐 |
| `listen(sl,1) failed errno=0` / create ret=800/601/603/606/1007 | UB shm 段泄漏耗尽（ubse 配额 ~70）或守护层残留 | **两端** `ub_shm_clean -f`；换新段名；此前误诊"端口 TIME_WAIT" |
| 段建好但对端 import 后数据全错/挂 | 段名复用导致对端 cfg 失效 | 段名加时间戳会话唯一；ALREADY_EXIST 报错不重建 |
| poll/epoll urma fd 永远返回 0 | 用了 bonding jfce->fd（内部 eventpoll） | BONDP_GET_JFCE_FD_LIST 拿真实 fd；udma 上直接可用但 fd list 空须回退 |
| urma post 永久 EINVAL(22) | WR 槽不回收（未 drain / complete_enable） | send 侧持续 drain 自己的 jfc |
| 收到"回声"或 RTT 假小值（如 3µs） | jfr/jfs 共用 jfc | 收发分离 jfc/jfce |
| 唤醒零送达但数据面正常 | hook 未覆盖全部发送路径（多 return 出口） | 检查每个 return 路径都挂通知 |
| 配置了 mix/urma 但结果=poll 数据 | 静默回退（jfr depth 与预挂数不匹配等） | 看 server `ubn final:` 统计验证 |
| `alloc failed ret=6010` / server 侧 "Name length(48) over limit" | **段名 >48B**（SDK 上限） | 缩短段名前缀；时间戳用 `%s` 秒级即可，勿用长前缀+纳秒 |
| 多线程探针/应用报 "not enough allowed cpus for threads" | 进程亲和性被钉成单核（探针 `cpu=` 参数即 pin 单核） | 多线程场景去掉 `cpu=`，改 `taskset -c <核集>` 预设 |
| client 起太早 import 失败 ret=6020，或第二轮起段建好但连不上 | server 未就绪 / READY 判定用了**上一轮残留日志** | 每轮 server 用独立日志文件再轮询 READY；每轮 client 起新 server+新段名（`clients=1` server 在 client DONE 后自拆） |
| "并发近线性带宽" 后被证伪（Σ per-client rate 加总假象） | 探针采样数组上限耦合轮数 + K 个连接建立串行偏差，客户端 run 窗口从未真重叠 | 并发聚合一律用**墙钟口径**（server 侧 RUNWALL 全重叠计时），并校验不超物理上限 |
| 对端持段引用时整机挂死（RAS） | 释放段/pkill 对端进程 | 段生命周期纪律：DONE→ACK 有序拆除、远端持引用禁释放/pkill、invalidate ret=-2 为前兆即停 |
| 跨机 4K 页基线异常偏快 | THP=always 污染 | `MADV_NOHUGEPAGE` |
| 命令行 "LD_PRELOAD=...: No such file" | bash 空变量 `$EXTRA` 展开使后续 VAR=val 失效 | 可选注入用 `env $EXTRA` 前置 |
| pkill 自杀 | `pkill -f` 匹配自身命令行 | 一律 `pkill -x <精确名>` |

## 6. 常见任务的最短路径

- **"验证 UB.MEM 通不通"** → 编译 memlat_ub（§2.4），两端跑一轮，校验
  ring checksum OK + chase 数字落在 §4.2 区间 → 链路与性能同时验证。
- **"验证 urma 通不通"** → urma_perftest（指定 udma2 设备，跨机），
  RTT 应落在 §4.3 urma 区间。
- **"开发跨机共享内存应用"** → 复制 memlat_ub.c 的 SDK dlopen 骨架
  （§2.1），遵守 §2.2 合约与 §2.3 模型，同步通知接 XPC_UB_NOTIFY=mix 或
  自建 urma 唤醒（§3）。
- **"对比两台机器/新机器的性能基线"** → memlat_local（本地层级+PMU）
  + memlat_ub（UB 路径）各跑一轮，与本表区间对照，偏差 >20% 再深查。
- **"验证 NC 读/写批量最优形态是否复现"** → ubmem_probe `op=rrowmt
  vmax=6 split=1`（§2.4 ④）：六读变体应落在 §2.5 表区间（r64ld 55 /
  pstore 73 / plain 58 ns/行 @T=16）；写方向 `op=push ls64=1 pm=1`
  应 ~46ns/行（pm=0 对照 ~302ns/行）。偏差 >30% 先查对齐（split/段基址
  64B 对齐）与核集（taskset 是否真绑物理核）。
- **"验证 urma 单边数据面"** → urma_probe `op=sg2read/sg2write`
  （多 SGE，row_bytes/split 参数化）：单流应落 §4.4 区间（~26GB/s）；
  多请求并发用墙钟口径复核，勿信 Σ per-client rate。

## 7. 当前双机环境实测（worker1 ↔ master，2026-12-10）

> 本章为**当前机组**（141.61.91.188=worker1 本机 ↔ 141.61.91.189=master，
> root SSH 免密，鲲鹏 aarch64）全量复测结论。§1 的 .168↔.167 机组不在
> 当前机房，数字不可直接套用；本环境一切验证以本章口径为准。

### 7.1 环境与角色

| 项 | 值 |
|---|---|
| 双机 | worker1=141.61.91.188（本机，集群 slot=1）↔ master=141.61.91.189（slot=2），root ssh 免密互通 |
| 主机名陷阱 | 本机 /etc/hosts 把 "master" 解析为 **127.0.0.1**——跨机**一律用 IP 直连** |
| UB.MEM 服务 | ubsmd/ubse 运行中；SDK `/usr/local/ubs_mem/lib/libubsm_sdk.so`（26 个导出符号，dlopen 使用） |
| urma 运行时 | 系统 `/usr/lib64/liburma.so.0.0.3`（老 jetty API，与 §3.1 相同体系）；设备 7 个：`/dev/uburma/{bonding_dev_0, udma2..udma7}` |
| 官方性能工具 | **`/usr/bin/urma_perftest`（系统自带，链系统库，勿从 umdk 树内自行编译）** |
| 绑核 | server(master) `taskset -c 16`；client(worker1) `taskset -c 16`（实测基线） |
| 探针存档 | `/tmp/ubcheck/`：ubmem_selftest.c / ubmem_cross.c / urma_selfping.c / urma_cross.c（RM+CTP ping-pong）/ urma_cross_write.c（单边 WRITE）/ urma_list2.c（设备-eid 枚举） |

### 7.2 可用性矩阵（实测结论）

**UB.MEM**：本机自检 ✅、跨机（worker1→master 远端 provider 建段+NC 导入）✅。

**urma 本地回环（同机双进程）**：**全部 7 设备可用** ✅
（urma_perftest send_lat -s 2 --ctp：udma2 2.0 / udma5 1.9 / udma6 1.9 /
udma4 3.2 / bonding_dev_0 3.2µs）。

**urma 跨机（.189=server ↔ .188=client）**：

| 设备对 | 结果 | 备注 |
|---|---|---|
| **udma2** | ✅ 可用 | send_lat 5000 轮稳定，median 1.48µs@2B；eid 子网 /40 |
| **udma5** | ✅ 可用 | 5000 轮稳定，median 2.14µs@2B |
| **bonding_dev_0** | ✅ 可用 | 须 `--ctp` 且**不能** `--tp_aware`；median 2.23µs@2B（聚合可用路径） |
| udma3 / udma4 / udma6 / udma7 | ❌ 跨机不通 | **回环正常但跨机 client 挂死于握手/数据不达**（对端内存始终 0x0，单边 WRITE 同样不达）；官方工具与自研探针结论一致 |

→ **跨机应用固定用 udma2（首选）或 udma5；bonding_dev_0 作聚合兜底。**

### 7.3 实测性能（口径必须一并引用）

| 路径 | 数字 | 口径 |
|---|---|---|
| UB.MEM NC 写 | 4.5ns/store | worker1→master 跨机 NC 映射写入（与 §4 基线 4.6ns 同量级） |
| UB.MEM NC 读 | 487ns/load | 依赖链读（文档基线 438ns 同量级） |
| urma 回环 send_lat | 1.9~3.2µs | /usr/bin/urma_perftest，2B，`--ctp`，各设备 |
| urma 跨机 send_lat | udma2 1.48µs / udma5 2.14µs / bonding 2.23µs（median） | 2B，`--tp_aware --ctp`（bonding 去 tp_aware），-n 5000/10 |
| urma 跨机单边 WRITE | 1.86µs/笔 | 自研 urma_cross_write.c，udma2，RM+CTP，8B 逐笔同步，2050 笔零丢失 |
| urma 跨机 ping-pong RTT | avg 4.5µs / p99 4.9µs | 自研 urma_cross.c，udma2，64B，5050 轮×2 零丢失 |
| urma 本机自环 | 2.26µs/轮 | urma_selfping.c，udma2/udma4，1000 轮 |

### 7.4 使用要点（urma_perftest 与 API）

1. **perftest 角色靠 `-S` 区分**：无 `-S` = server（bind 0.0.0.0:21115 等待）；
   **带 `-S <peer_ip>` = client**。两端都不带 `-S` 会互为 server 死等。
   典型命令（用户口径）：
   `urma_perftest send_lat -n 10 -s 2 -I 128 -d udma2 --tp_aware --ctp -p 0`
   （server 端原样；client 端追加 `-S 141.61.91.189`。注意 **`-p` 是
   trans_mode（0=RM），端口是 `-P` 默认 21115**，勿混淆。）
2. **bonding_dev_0 必须 `--ctp`**（否则配置校验拒绝），且不支持
   `--tp_aware`（报 "Failed to create tp info"）。
3. 自研 API 要点（系统老 jetty API，均经探针验证）：
   - 跨机 import_jfr 用 `trans_mode=URMA_TM_RM` + `tp_type=URMA_CTP`
     （**UTP 时数据不达**）；随后 `urma_advise_jfr(jfs,tj)`=0 建通道。
   - `urma_register_seg`：buffer 4K 对齐 + flag.bs.access 必须置
     READ|WRITE|ATOMIC（全 0 注册失败）。
   - send/write 必须 `complete_enable=1`，否则无完成事件且不投递；
     send 端持续 poll 自己的 jfc 回收 WR 槽。
   - inline send 本机驱动不支持（EINVAL 22），必须传已注册 src_tseg。
   - **send/recv 偶发丢失（~1/1500 轮）根因是 RNR 窗口**：接收方要在
     recv 完成后**先预挂下一笔 recv 再处理/回发**，窗口关闭后 5050
     轮×2 连续零丢失。
4. UB.MEM SDK：`ubsmem_init_attributes(&opts)` 必须先于
   `ubsmem_initialize(&opts)`（传 NULL 直接 6010）；段 size **必须 4MB
   对齐**（2MB → 6010）；跨机 = `allocate_with_provider(host="master")`
   + 本机 `shmem_map` 得 NC 导入映射。

### 7.5 本环境注意事项（踩坑速查，接 §5）

| 症状 | 根因 | 处置 |
|---|---|---|
| 树内 umdk 新版 liburma 编译的程序枚举不出 udma 设备（只剩 bonding_dev_0） | 树内新库与系统已部署用户态/内核驱动 **ABI 不同代** | 只用系统 `/usr/lib64/liburma.so.0.0.3` + `/usr/bin/urma_perftest`；勿链树内 liburma |
| ssh 到 master 或用主机名连到本机 | /etc/hosts master→127.0.0.1 | 全部用 IP（141.61.91.189） |
| udma3/4/6/7 跨机 client 挂死 / 单边写对端内存恒 0x0 | 这 4 条设备对跨机链路本身不通（回环正常，非 API 用法问题） | 换 udma2/udma5/bonding_dev_0；勿再按 API 排查 |
| 跨机 send 完成正常但对端收不到（UTP/UM 模式下） | token/传输模式组合错误 | RM + `tp_type=URMA_CTP`（§7.4-3） |
| ping-pong 每 ~1500 轮随机丢一轮 | recv 回挂窗口 RNR | 先预挂下一笔 recv 再回发（§7.4-3） |
| 后台拉起远端 server 随会话退出死掉 | `ssh host "cmd &"` 绑定会话 | 远端 `nohup ... >log 2>&1 &` 常驻 |
| 起服务前用 /dev/tcp/nc 探端口 | 探测消耗单 accept 型 server 的唯一 accept | 禁止探测；存活看日志与 `pgrep -x` |
| nohup 重定向日志 cat 为空/滞后 | stdout 全缓冲未退出不 flush | 判失败前确认进程已退出（或 spin 上限已到） |
| 事件模式 `urma_wait_jfc` 恒超时/无输出挂死 | wait 前未 `urma_rearm_jfc`（jfce 永不触发） | 先 rearm 再 wait，消费后 re-arm（§3.5-1） |
| 单边 WR 对端执行失败但 post 正常 | 目标段注册 access 位不对（缺 WRITE/ATOMIC） | 对端以 CQE status=8 报；核段注册 flag.bs.access（§3.6） |
| `urma_post` CAS/FADD 后对端 CQE status=8 | 目标段注册缺 ATOMIC 位 | 注册 flag 加 ATOMIC 后重测（§3.6） |
| client 参数错位连错端口（如 sin_port=htons(141)） | client 模式 port 参数取到 IP | 参数按 server/client 模式分别解析；异常先 `strace -e trace=network` 核对 sockaddr |
| `pkill -f` 误杀自身命令行 | 模式匹配过宽 | 一律 `pkill -x <精确名>`（§5 同款坑） |
| worker1 dmesg "invalidate cfg_table failed, ret=-3" | ubase 驱动痕迹（未影响 udma2/5/bonding 可用路径） | 记录在案；仅影响 udma3/4/6/7 排查时参考 |

### 7.6 urma 深入实测（CQE / opcode / bonding，2026-12-11）

> 口径：worker1↔master（188↔189），DRAM 段↔DRAM 段（无其他设备参与），
> 系统 liburma（§7.5 ABI 纪律同适用），depth=8 流水线，消息尺寸见各行。

**CQE 消费两种模式实测**（单 WR 完成才时延，msg 4KB~1MB 同趋势）：

| 口径 | 数字 |
|---|---|
| wait(rearm) 事件模式 单 WR 4K | **16.05 µs** |
| poll 忙轮询 单 WR 4K | 53.37 µs |
| 结论 | **事件模式全面优于忙轮询**（更快且不烧 CPU）；64K/256K/1M 同趋势（20.3/53.5、33.9/53.7、91.1/106.8 µs） |
| batch 32/64 条 WR | 单次 `urma_poll_jfc` 一次返回**全部**就绪 CQE（total=posted 全 PASS）——无需逐条 poll |
| nocomp（n-1 条 complete_enable=0 + 1 条 1） | 总 CQE=1，fire-and-forget 成立 |

**单边 opcode 四态**（DRAM 目标实测，详见 §3.6 矩阵）：WRITE/READ/
WRITE_IMM/NOP 可用（WRITE_IMM 双端闭环：发起方 CQE + 对端 RECV_CE
imm_data 完整）；WRITE_NOTIFY post 挂死禁用；CAS/FADD 可用（目标段须
ATOMIC 位）；SWAP/FSUB/FAND/FOR/FXOR/WRITE_ATOMIC post 即拒 EINVAL(22)。

**流模型与 bonding 聚合实测**（概念见 §3.7；单流=1 jfs，多流=并发 jfs）：

| 场景（DRAM↔DRAM） | 总带宽 | 结论 |
|---|---|---|
| 单流 READ 1M @ udma2 | 48.7 GB/s | 单流=单链路上限 |
| 双流 READ 1M @ udma2（同设备） | 2×24.5=49.0 GB/s | **同设备加流不涨**——两流分食同一链路 |
| 单流 READ 1M @ bonding_dev_0 | 49.7 GB/s | 单流 bonding 无增益（哈希到单路径） |
| **双流 READ 1M @ bonding_dev_0** | 2×33.9=**67.9 GB/s（+38%）** | **两流各占一条物理链路，聚合生效** |
| 单流 WRITE 1M @ udma2 | 11.4 GB/s | WRITE 平台 ~11GB/s（设备无关恒定平台，疑写引擎/协议开销特征） |
| 16KB 小包 WRITE @ bonding | 6.1 vs udma2 7.3 GB/s | **bonding 小包 -17%**（封装开销），小包场景勿用 bonding |

选型结论：总带宽 ≤ 单链路（~49GB/s）用 udma2 单设备即可；需要超过时
**唯一办法是应用侧 ≥2 并发流** + bonding_dev_0（两端同用、`--ctp`）；或
应用手工分流到 udma2+udma5（等价且省封装开销，代价是感知拓扑）。jfs/
jetty/进程都是有效分流单元；WR 内 SGE 条数、depth 不产生跨链路并行。
