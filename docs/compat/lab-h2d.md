# 从主机内存补齐 HBM 缺行

研究范围限定在本地中转。远端对象先到 GPU 所在主机的 DRAM，随后 GPU 经 PCIe 读本地页，或复制引擎从中转区搬运。GPU 读取映射的本地页仍有 PCIe 流量。以下只讨论取数后的 H2D，是否走 URMA 要查前半程的传输证据。

## 历史差距来自哪里

基于 [hisparse-lab 45fe4a1](https://gitcode.com/weixin_43325008/hisparse-lab/tree/45fe4a1ccdae192987f0ef3e867b910e5b80cce5) 的脚本和回执。以下时间是该项目单层合成回放的后续步均值，单位为 ms。不同轮使用不同基线，只在同轮配对。

| 回放 | 驻留 | 借读 | 提交 | 等待和释放 | 整步，不含追加 |
|---|---|---:|---:|---:|---:|
| HS-083 | 全量 DRAM | — | 1.180 | 0.049 | 2.168 |
| HS-083 | 本地 DS | 22.963 | 20.011 | 2.611 | 47.632 |
| HS-083 | 远端 DS | 21.090 | 20.173 | 2.659 | 45.949 |
| HS-086 | 全量 DRAM | — | 0.812 | — | 1.539 |
| HS-086 | 本地 DS，保留租约 | 0.680 | 8.939 | — | 11.768 |
| HS-086 | 远端 DS，保留租约 | 0.763 | 8.778 | — | 11.650 |

- [HS-083 计时](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-18-c4-sequence-latency.md) 的提交加等待分别为 1.229、22.622、22.832 ms。DS 组约为 DRAM 组的 18.4、18.6 倍。这段时间还包括建计划、准备缓冲、CPU 复制、CUDA 提交及等待、租约释放。无法由这个比例推算 PCIe 或 GPU 核函数慢了多少。
- [HS-084 合并实现](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs084_batch.py#L65) 把多份租约用 `bytes.join` 拼为连续页，再平移行号。每批仍会提交和等待。[HS-086](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-18-c4-handle-pilot.md) 通过 32 页预算使 3,556 页次中 3,494 页次命中，128 步的 SDK 调用从 1,826 降到 48。每序列仍有 1,826 次提交和等待，主机拼页累计 129,542,400 B，实际选中 8,254,256 B。提交占后续步均值的 75.96% 和 75.35%。缓存解决了重复借读，剩余瓶颈在搬运调用链。表中的破折号代表该项未发生或摘要未单列。
- [HS-090](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-19-c4-batch-width.md) 给出全缺样本的分组实验。第二步 28 页共 1,048,320 B，108 行只需 63,072 B。将借读宽度从 2 改为 28，再将提交宽度从 2 改为 28，可分离 SDK 调用次数和搬运提交次数的影响。末次提交只含本地检查，本报告没有该实验的双机时延。

### 三种基准的调用边界

| 实现 | 输入和调度 | 数据面 | 需要计入的额外工作 |
|---|---|---|---|
| Lab 收录的 vLLM `hisparse_gather_compact` | CPU pinned 二维行、CUDA 三维热区，CUDA 上的两组 int32 索引及计数 | 查询已注册指针，warp 按索引从主机向热槽复制，行宽为 16 B 的倍数 | 调用者保证源读寿命和消费流顺序，算子内无需取回索引或逐页等待 |
| Lab 的 C4 原生 `Dsv4Resolve.bind(...).resolve()/copy()` | 绑定完整 pinned 历史、热区和 GPU 计划，支持相应的 C4 ABI | GPU 直接消费缺行计划，值和 scale 分段寻址 | 作为全量主机历史的上限参照。最新槽单独准备，需要核对候选库、目标架构和选行约束 |
| HS-083/084/086 的 `gather_rows` | `counts.item()`、两个 `.tolist()` 和同步，按最新行和其余缺行分组。DS 还按页或借读批拆分 | `mapped=False`。先把选中片段写进额外的 pinned 缓冲，目的地离散时还要 H2D 再 scatter | 行计划、CPU 复制、临时分配、可能的描述符传输、多批事件和释放。即使全量 DRAM 组的 `self.host` 已 pin，转为 `memoryview` 走这条路径仍会再复制 |

复核点包括 Lab 的 [vLLM 入口及 kernel](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/third_party/hisparse-phase1/vllm/csrc/hisparse_kernels.cu#L1431)（另见 52、898 行）、[C4 绑定](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/standalone/hisparse-core/src/hisparse_core/dsv4.py#L74)、[HS-083 分组](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/scripts/hs083_sequence.py#L239) 和 [HS-077 映射实验](https://gitcode.com/weixin_43325008/hisparse-lab/blob/45fe4a1ccdae192987f0ef3e867b910e5b80cce5/docs/experiments/2026-12-17-c4-transfer-paths.md)。HS-077 已验证逐页注册与回退检查，未测时延，仍有客户端管道的整页复制。

C4 每页 64 行、步长 37,440 B。令 `base = (p // 64) * 37440`，`i = p % 64`，则 value 位于 `base + i * 576`，scale 位于 `base + 36864 + i * 8`，页尾 64 B 保留。目的槽按其自身布局计算。584 B 既非 16 B 的倍数，也非连续行，不能把 C4 直接传给上表的 vLLM 线性入口。

## 本分支的两种映射方式

使用 `HISPARSE_LAB_MAPPED_GATHER=1`，默认关闭。现有的 `HISPARSE_MAP_HOST=0` 保持关闭，避免把对普通租约的短期注册混入实验。新入口只用 `cudaPointerGetAttributes` 查询源缓冲和计划的设备别名，不为每次调用执行注册、解注册。

```text
ReadLease.view[] ── compile_spans ── CPU gather ── pinned [selected | aligned ByteSpan[]]
                                                               │
HostPageCache.tensor[] ──────── slab + pinned ByteSpan[] ──────┤
                                                               ▼
                                                  hisparse_copy_pinned
                                                               │
                                                     warp per span
                                                               ▼
                                        HBM[original slot] → event → release
```

1. **离散租约**。开启 `HISPARSE_PACK_READS=1`。沿用 [packed_reads.py](../../hisparse_onload/packed_reads.py) 的整页或精准输入，把选中片段按目标偏移打包，合并紧邻的目标段。保留原槽位，只排序传输计划。普通 packed 先用一次 DMA，再按需要从 HBM 临时区 scatter。新路径让 GPU 直接读取有界 pinned 中转区及其描述符，省去 HBM 临时区和额外的散射来源拷贝。**仍有一次 CPU 选行复制**。未消除 SDK 和网络侧的复制。
2. **已锁页的同一主机池**。通过 [gather_cached_batch](../../hisparse_onload/ops.py) 接收 `(source, destination, src_layout, dst_layout, pairs)`。验证范围、流、目的地和跨组写冲突后，将各页视图起点相对同一个 storage 的偏移加到源地址。只构建描述符，免去 CPU 选行复制和逐段 `copy_`。同一池可由普通 HostPageCache 填充，也可由合格的双注册提供者填充。是否有远端直写该池的证据单独记录。
3. **通用核**。[spans.cu](../../hisparse_onload/native/spans.cu) 的 `hisparse_copy_pinned` 接受 `source, destination, plan, count, stream`，一个 `ByteSpan` 是三个 64 位字段，分别是源偏移、目标偏移和长度。每个 warp 复制一个片段，按对齐用 16、4 或 1 B 访问。一次提交一个事件。复用 [Completion.wait](../../hisparse_onload/ops.py) 和进程预算，设置 `HISPARSE_PACK_REUSE_BYTES` 后只复用完成等待后的临时区及事件。CPU 计划与 GPU 读取主机描述符的成本仍在。小片段、分散访问和 SM 竞争可能使映射方案变慢。
4. **退回和失败**。映射入口缺失、不同源池、写范围重叠、预算不足或派发前返回 `-1` 时，允许使用原有有序复制。已提交后发生错误禁止重放。无法确认完成时保留所有者、配额和适用的租约，停止该批，禁止把故障批当作有效样本。仅支持 eager 执行。

### 如何确认路径

| 计数 | 含义 |
|---|---|
| `read_lab_mapped_{pack_batches,cache_batches,launches,fallback_batches}` | 区分 CPU 选行后映射、原池直接映射、发射与回退。要求回退为 0，且映射载荷等于选中总量 |
| `read_lab_mapped_{payload_bytes,descriptor_bytes}` | 有效数据及描述符的逻辑字节。描述符为每段 24 B，不代表 PCIe 事务字节 |
| `read_pack_{prepare,reserve,allocate,cpu,enqueue,wait}_ns` | 规划、预算、分配、CPU 填充、设备提交、完成等待。复用命中可无分配项 |
| `read_lab_mapped_{prepare,launch}_ns` | 映射计划和指针检查加 kernel 提交。与上行计数有嵌套，不能再相加 |
| `read_pack_h2d_calls/bytes` | 显式拷贝次数及字节。GPU 从主机直接读时均为零，不意味着没有 PCIe 访问 |

## 现场对照

在本分支根目录使用当前 GPU 对应的 CUDA 编译环境。以下都在本地记录，输出文件需使用新名字。vLLM 线性组另需能注册 `torch.ops._C_cache_ops.hisparse_gather_compact` 的匹配构建。记录安装版本、扩展摘要和是否存在该入口。

```bash
build=$(mktemp -d)
cmake -S hisparse_onload/native -B "$build" -DHISPARSE_WITH_CUDA=ON -DBUILD_TESTING=OFF
cmake --build "$build" --parallel 1
export HISPARSE_OPS_LIBRARY="$build/libhisparse_copy.so"
export HISPARSE_PACK_REUSE_BYTES=16777216 HISPARSE_MAP_HOST=0 HISPARSE_PACK_MAX_COPIES=0
python3 -B -m pytest -q onload_tests/test_lab_h2d.py
python3 -B -m onload_tests.lab_h2d --device cpu --warmup 1 --iterations 2
python3 -B -m onload_tests.lab_h2d --device cuda --iterations 512 --output "$build/forward.json"
python3 -B -m onload_tests.lab_h2d --device cuda --iterations 512 --reverse --output "$build/reverse.json"
python3 -B -m onload_tests.lab_h2d --device cuda --iterations 64 --diagnostic --output "$build/events.json"
```

[线性微基准](../../onload_tests/lab_h2d.py) 默认 1,792 行、512 个槽、108 个 miss、每行 576 B、单批 62,208 B。另扫 `--misses 1/16/64/256/512` 与 `--row-bytes 576/1024`，每次一个组合。每组使用相同的源、索引与目标哨兵。原生 vLLM 直接消费预先建立的 CUDA 索引，其余路径接收预先建立的 CPU 行对，索引导出、SDK、URMA 和 attention 均在计时外。每次计时止于设备完成，随后逐字节检查选区、未写区及前后哨兵。

| 组名 | 单独验证的成本 |
|---|---|
| `vllm` | 原生线性算子和一次完成等待 |
| `staging` | Lab 风格的通用复制调用，含 CPU pack 和可能的 GPU scatter |
| `packed` / `mapped` | 同一组离散行先经 CPU pack，比较显式 DMA 和 SM 读中转区 |
| `pinned_copy` / `pinned` | 按段 copy 与一次 SM 直接读原池，均不另做数据打包 |

检查 `input_sha256`、`plan_sha256`、`output_sha256` 一致，`shared_device_kernel=true`，以及各组的 `status`。缺少 CUDA 或某一组时返回 77 和 `BLOCKED/PARTIAL`，已验证的结果可独立保留。其他错误返回 1，全部验证返回 0。CPU 仅检查参考值。少于 256 次不报 p99。用至少两组正反序配对复测，比较 `wall_ns` 和 `thread_cpu_ns`，另在未参与筛选的新种子下复验。诊断的 `stream_envelope_ns` 包含主机提交间隙和同步，不能当作纯核函数时间。需要时用允许的 CUDA 时间线工具区分 API、Memcpy 和 kernel，另按[系统剖析](lab-profile.md)复查 CPU 与调度。

真实 C4 用 [lab_staged](../../onload_tests/lab_staged.py) 同计划对照 `pinned`、`mapped`、`native`，再对相同位置、相同读取粒度、相同借读与提交宽度的 DS 组分别关、开 `--mapped`。用 `--export legacy` 和 `--export packed` 隔离计划导出差异。只有 `mapped_confirmed` 和逐项正确性同时成立才归为映射结果。端到端结论还需要持续 decode 的实测，线性结果不能代替 C4 或真实推理。

开发机只验证了 CPU 参考、模拟指针的成功和故障路径，以及 AArch64 / SM89 交叉编译。无 GPU 的跳过项保留给现场。没有在开发机测得带宽或加速比。
