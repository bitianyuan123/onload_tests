# R9 从本机 DRAM 到 HBM 的换入路径

[完整现场任务](r9-lease-field.md) · [独立设备](r9-native-rails.md) · [算子对照源码](../../onload_tests/hbm_pair_probe.py) · [CUDA 内核](../../hisparse_onload/native/spans.cu)

## 对照的边界

固定同一组已就绪、已锁页的 CPU 源行和 GPU 目标槽，先比较换入算子。再在相同输入上计入页表解析、元数据、远端取数、锁页、提交及等待。后一组才能回答接入 DataSystem 对推理路径的影响。两者分别计时。

vLLM 以 [dc04679cdd 的 runtime.py](https://github.com/bitianyuan123/vllm/blob/dc04679cddbfe6b9966956670a22ed2f51adc46f/vllm/v1/hisparse/runtime.py) 的 `_swap_rows` 和 [hisparse_kernels.cu](https://github.com/bitianyuan123/vllm/blob/dc04679cddbfe6b9966956670a22ed2f51adc46f/csrc/hisparse_kernels.cu) 为准。其内置 host pool 保存全部物理行，GPU 端已生成 `miss_global_indices`、`miss_hot_indices` 和 `miss_counts`。对每个批次行只处理有效计数内的缺行，已命中 HBM 的行不参与。由 `_C_cache_ops.hisparse_gather_compact` 在当前流发起 CUDA kernel。输入是二维连续 CPU 锁页张量、三维 GPU 热区和 CUDA int32 计划。内核查验热区行宽为 16 B 的倍数，按一行一个 warp 搬运，向量宽度按源、目标和长度对齐选择 16、4 或 1 B。GPU 通过映射地址直接读主存，省去 CPU 打包。仍有真实 PCIe 读取和 HBM 写入。

外部来源经 `prepare_misses`、`SourceLayer.gather`、`gather_scoped` 和 `PageTransfer`。设备端可处理的命中可跳过 host 计划。真实外部 miss 仍可能发生 CPU 计划导出与分组、查页、取租约和等待，必须分别记账。一次 CUDA launch 相同不代表整条路径相同。

```mermaid
flowchart LR
    R[resolve residency] --> M[miss]
    M --> D[GPU int32]
    D --> N[vLLM gather]
    M --> E[export + group]
    E --> H[pinned hits]
    E --> L[read leases]
    H --> U[UVA gather]
    H --> C[copy_ per run]
    L -->|pinned tensor| U
    L -->|pageable| P[CPU pack]
    P --> T[H2D]
    T --> S[optional scatter]
    N --> G[HBM]
    U --> G
    C --> G
    S --> G
```

### 寻址及传输

| 路径 | 源 | 目的 | 一次缺行批的提交 |
|---|---|---|---|
| vLLM 原生 | `base + g * row_bytes` | `hot + (d // B) * block_stride + (d % B) * row_bytes` | GPU 取 int32 计划，一次 kernel。原生 decode 计划已在 GPU 上 |
| R9 普通缓存命中 | `slot_base + src_span.offset` | `dst_base + dst_span.offset` | 两端都连续的相邻段先合并，剩余每段一次非阻塞 `copy_`，每批一个完成事件 |
| R9 普通分页冷读 | `ReadLease.view` 的逻辑偏移或精确区间压紧后的实际偏移 | 同上 | `gather_packed` 先按目标顺序把 payload CPU 拷入 pinned 缓冲。连续目标一次 H2D，少数分段可逐段 H2D，其余情况将数据和描述符一起 H2D 后在 GPU scatter |
| R9 新增 UVA | 已锁页源张量的 CUDA 映射 + 片段偏移 | 目标字节视图地址 + 片段偏移 | 1–128 个合并后的独立片段用一次 kernel，当前流一次完成事件。没有 CPU payload 打包或显式描述符 H2D |
| R9 RH2D | B 端授权源 | A 端授权 GPU 目标 | B WRITE 和设备可见性确认。纯直写绕过上述 A 端 H2D。若同时接入本地缓存命中，只对命中部分分析本机取数 |

这里的 `g` 为全局物理行，`d` 为 GPU 热槽物理行，`B` 为热区块行数。R9 以 `RowLayout` 表达分段布局，对每个区间计算 `(row // page_rows) * page_bytes + offset + (row % page_rows) * stride`。精确读取经 `CompactSource.mapping.offset` 把完整页偏移映射到压紧的区间。若 C4 每页 64 行，value 576 B、scale 8 B，页长 37,440 B，则页内第 i 行从 `576*i` 和 `36864+8*i` 取两段，尾部 64 B padding 不传。选择 16 行时逻辑 payload 为 9,344 B，最多 32 段。普通线性 576 B 行选择 16 行即 9,216 B。两种布局不可当作同一输入。vLLM 原生线性探针不接受 584 B 非对齐行。

## 新增映射读取的约束

配置 `HISPARSE_UVA_MIN_SPANS=4` 表示合并后至少 4 段才尝试，默认 0 关闭。源已由本地缓存或读租约持有。普通缓存命中由 `gather_cached_batch` 检查连续性、CPU 锁页与 CUDA 目的。冷读限定 `HISPARSE_PACK_READS=1` 且 `HISPARSE_MAP_HOST=0` 的 `gather_packed` 分支，并须能从只读视图追溯到持有同一字节区间的 pinned CPU tensor。普通 DS SDK 共享内存不保证该条件，不能把 Worker 的 URMA 注册当作 Python 进程的 CUDA 注册。支持预先双注册的缓存槽，未引入对裸共享内存的重复注册或跨请求指针缓存。

1. Python 校验行边界并按目标绝对字节范围检查跨视图重叠，生成 `{host_base, offset, dst, size}`。跨条目覆盖仍走原有顺序提交。
2. `hisparse_gather_uva` 在当前设备查询已锁页源的 CUDA 别名，同一连续源只查一次。全部映射可用才发射 `gather_inline`。片段按 `{device_alias+offset,dst,size}` 内联进 kernel 参数。按 8、32、128 段分档，有效描述符为每段 24 B，实际容量分别为 192、768、3,072 B，另有计数及运行时开销。参数仍需传给 GPU。
3. 每段一个 warp，16/4/1 B 访问。保留所有源、目标、读租约至 event 确认。句柄不支持、地址不适用、段数超界时在发送前回退。提交或完成异常不得重放。若无法确认流排空，隔离相关资源。
4. `read_uva_batches/pages/spans/selected_bytes/plan_bytes/fallbacks` 按完整名称加前缀 `read_uva_`。其中 pages 计源条目，plan_bytes 计有效描述符字节，fallbacks 计已开启而未使用该路径的尝试。只有实际使用批数与字节闭合才可确认启用。该模式当前限 eager CUDA，CUDA 12 及以上构建导出入口。未改变 CUDA Graph 兼容性。

对于连续大区间，单次异步 H2D 可能更快。对分散小行，UVA 有望省去多次驱动提交。以实测结果决定是否开启和段数阈值。不能由复制次数推断 PCIe 总流量，需同时记录 PCIe、GPU 时间和 CPU 时间。

## 现场同输入对照

在匹配版本的 vLLM CUDA 扩展可加载、CUDA 可用的 A 上执行。使用原生 `_C_cache_ops.hisparse_gather_compact`，不允许换成代理。构建脚本目标为 sm_89，其他硬件应按实际架构重新编译。

```bash
bash onload_tests/compile_cuda.sh shared "$RUN_ROOT/hbm-native"
export HISPARSE_OPS_LIBRARY="$RUN_ROOT/hbm-native/libhisparse_copy.so"
nm -D --defined-only "$HISPARSE_OPS_LIBRARY" | grep hisparse_gather_uva
python3 -B -m onload_tests.hbm_pair_probe --rows 64 --miss 16 --batch 1 \
    --row-bytes 576 --warmup 10 --steps 100 --seed 917 --output "$OUT/hbm-1x16.json"
```

每步复用同一预建计划，逐步交替臂顺序。对相同锁页分配、输出和有洞热槽检查全部字节及哨兵，排除校验读回、填充和首次分配。该对照复用合成源并测试换入算子，不调用 Worker。工具退出 77 表示缺 CUDA、映射库或真实 vLLM 算子，其他错误先排查。缺证据时不得判定通过。

| 输出 | 计时范围 |
|---|---|
| `vllm_device` | 原生 kernel，计划提前驻留 GPU |
| `vllm_upload` | 在 vllm_device 前每次增加一次已准备好的 pinned int32 计划上传，模拟回放计划位于 CPU 的情形 |
| `uva_preplanned` | 提前编好字节段，计入映射检查、参数提交和 kernel |
| `torch_copy` | R9 原缓存命中路径，包含布局转换、逐段 copy 和 fence |
| `uva` | R9 新缓存命中路径，包含布局转换、映射检查、一次 kernel 和 fence |

分别报告 `wall_ns`、`submit_ns`、`thread_cpu_ns` 和 `stream_ns`。stream 是两次 CUDA event 的时间间隔，可能含主机发送间隙，不能直接解释为 kernel execution duration。需要纯核时间时单独采集 CUDA 时间线。成本归因依次看 vllm_upload 和 vllm_device、uva_preplanned 和 vllm_device、uva 和 uva_preplanned、uva 和 torch_copy。重复多个 seed 与独立进程，固定 CPU/NUMA、GPU 时钟和流。短测仅报告 p50 和最大值，每组达到 1,000 条才输出尾分位。建议从 1×16 开始，按需测 1×1、1×4、4×16、4×32，前项为 batch，后项为每请求 miss，乘积上限 128。正式比较配对 3 轮以上，按测得的 A/A 波动和事先定义的容忍区间报告是否可接受。

最后在开启本机 pinned cache 的真实 decode 组，比较 `HISPARSE_UVA_MIN_SPANS=0/1/4/16`。分开统计首次填充、热命中、半热、冷读和 RH2D。确认没有把模型全量历史塞入本机。缺行原本在 HBM 时不应发起换入。若冷读无任何已锁页源，则该优化只能影响缓存命中部分。切换配置时使用新进程并保存实际路径计数。

开发机仅完成 CPU 语义、故障注入、CUDA sm_89 编译及导出检查。CUDA 13 本地编译三个新特化均使用 18 个寄存器且无 spill，未获得 GPU 性能数据。
