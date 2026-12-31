# BW30 · vLLM 新增 KV 行的 CPU 路径

## 一次写入何时可见

`HiSparseConnectorWorker._set_row_mirrors` 接收调度器的 `HiSparseRowMirror(source_starts, destination_start, num_rows)`。设备组决定 `source_starts[group]`。筛选实际写入的 slot 后，`_set_row_mirrors` 会重新建立计划。启用 `HISPARSE_MIRROR_PLAN=1` 时，外部存储路径省去仅原生块拷贝使用的三组 NumPy 描述符，`_enqueue_row_dma` 按设备组首次使用时构造 `MirrorRuns`。默认值为 0，原生 pinned 路径保持原样。

`MirrorRuns` 冻结本步地址序列。每个目标 block 至多写一行时，`single_rows` 生成只读的 `block → (dst_offset, src_row)`，同一步同组同形状的层可复用。缓存键包含源行总数、目标块数、每页行数。地址重复、越界、跨行等情况交给 `_mirror_changes`，沿用逐行去重和冲突处理。切换到下一步或重新筛选 slot 时丢弃旧计划。计划仅持有整数，没有张量、指针、物理读租约和页对象。

| 时刻 | 当前层的检查与操作 | 可以读取的版本 |
|---|---|---|
| 批内路由 | ResidentSource 逐页检查只读历史、缓存槽、local/primary。符合重放要求且目标一致时转交原计划，混合目标拆组 | 旧版 |
| 普通追加 | SourceLayer 每层重新检查 Page.users、valid、owner、是否允许异步封页；write_tail_batch 重新核对私有页身份、访问权、掩码和目的缓冲。已有独占私有页可直接消费 (dst_offset, src_row) | 传输完成前只读旧版 |
| 本地可见 | write_blocks 的 Completion.wait 成功后才替换 Page.ref、Page.valid 并更新可选 RowIndex。共享或覆盖路径仍走写时复制或通用写入 | 本地读可见新增行 |
| 第 64、128 步 | 满页提交 DeferredSeals，后台以原有 op_id 写入，调用线程取回提交结果后以 _finish_seal 安装 ObjectRef | 正在提交的完整尾页仍可本地读。共享前等待涉及的存储作用域确认 |
| 请求结束 | poll_seals(drain=True) 等待所有未确认组并安装结果。失败禁止发布。关闭时回收私有对象和索引 | 仅已确认的版本可以交接或共享 |

批量写失败、异步提交失败、共享别名、切换设备组、slot 变化和不同层具有不同 CoW 状态，都不能靠缓存旧掩码或跳过完成检查来提升性能。完成确认仍可能出现在下一轮 `mirror` 的首段 poll、共享、释放和最后一次等待，不能只比较最后一个计时点。

## 本地可复验范围

[配对脚本](bw30_write.py) 直接调用真实 SourceLayer 和 DataSystem SDK 的派生索引。使用匿名共享内存模拟不可变对象及确认，CPU 张量形状为 `[2 × batch, 64, 656]`。每请求每步一行，共 128 步。固定 `HISPARSE_INDEX_BATCH_APPEND=1`，2 个后台线程、每组至多 32 页、总上限 256 页。普通步只取第 3–63、67–127 步，共 122 步。新页首行、次行和最后一行单独记录。回放保留边界读检查、每页逐字节对照、提交回执恢复、窗口及对象释放检查。真实 Worker 的组内复用由三层两组的 CPU 单测验证，单层回放没有测它的额外收益。

```bash
# 在 docs/compat/pd-snapshot 运行。BINDING 为对应版本 rows_memory.so 所在目录。
# PYTHONPATH 需包含同版 DS Python SDK、vLLM、onload_tests，使用 CPU 版 PyTorch。
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 VLLM_TARGET_DEVICE=cpu
python3 bw30_write.py "$BINDING" --batch 64 --rounds 3 > write64.json
python3 bw30_write.py "$BINDING" --batch 256 --rounds 2 > write256.json
python3 bw30_write.py "$BINDING" --batch 64 --rounds 3 --slab > write64-slab.json
python3 bw30_write.py "$BINDING" --batch 256 --rounds 2 --slab > write256-slab.json
python3 bw30_write_calls.py "$BINDING" --batch 256 --slab > write-calls.json
```

A 关闭计划，B 开启。两种模式各预热一次后按 ABBA 与 BAAB 交替执行，成对比较相邻两次。每种配置两臂各做一次独立分段诊断。函数调用分析另起进程，sys.setprofile 仅统计调用线程上的函数调用次数，采集范围限于 `SourceLayer.mirror`。调用次数用于检查执行路径，重打点时间不混入正式样本。

[原始计时](bw30_write_local.csv) 每行对应一次 128 步重放。参数 slab=0 为每个私有页单独分配，slab=1 为同批同一块连续主存，两种都未启用 CUDA 锁页或 URMA 注册。调用线程 CPU 为普通步单位新增行耗时。写入合计为全部 `mirror` 墙钟加末次确认等待，包含调用线程在写入时前台处理已完成组的时间。验证调用和后台与其他阶段重叠的时间未加进合计。该数字不代表完整请求时延或 TPOT。

## x86 SHM 结果

开发机四核，使用允许集合内的两颗逻辑 CPU，单线程 BLAS，测试串行运行。数字为各臂中位数，下降比例取相邻两次的 B/A 中位数。B64 每组 6 对，B256 每组 4 对。时间较长的样本全部保留。

| SDK | batch | 连续分配 | 普通步 CPU µs/行 A → B | 写入合计 ms A → B | 合计下降 | 合计更快 |
|---|---:|---|---:|---:|---:|---:|
| B089 | 64 | 否 | 6.735 → 5.931 | 62.951 → 56.836 | 10.7% | 6/6 |
| B089 | 64 | 是 | 6.341 → 5.598 | 60.232 → 55.392 | 7.6% | 5/6 |
| B089 | 256 | 否 | 5.535 → 4.743 | 212.705 → 183.815 | 13.8% | 3/4 |
| B089 | 256 | 是 | 5.384 → 4.566 | 206.930 → 185.689 | 8.9% | 4/4 |
| 主线 | 64 | 否 | 6.685 → 5.963 | 62.440 → 58.670 | 7.8% | 6/6 |
| 主线 | 64 | 是 | 6.507 → 5.771 | 62.053 → 54.624 | 10.4% | 6/6 |
| 主线 | 256 | 否 | 5.519 → 4.765 | 208.648 → 185.798 | 10.6% | 4/4 |
| 主线 | 256 | 是 | 5.366 → 4.581 | 201.499 → 174.797 | 14.0% | 4/4 |

普通步 CPU 和写入合计分别有 38/40 对下降。两者均属于同一进程重复回放。样本数不足以估计满页确认的 p99。**B089 B256 连续分配时，末次确认等待的中位数从 6.468 ms 升至 11.848 ms。** 计算完成越早，后台仍有未完成组的可能性越大。仅凭这个差值不能区分后台服务变慢、提交线程更早到达、调度干扰或 GIL 竞争。不能据此删除等待或认定长尾已解决。

[分段记录](bw30_write_phases.csv) 给出独立诊断样本。以 B089 B256 连续分配为例，122 次普通追加累计的地址计划时间 25.82 → 8.35 ms，应用计划 138.01 → 136.11 ms。优化作用于地址计算。B 组全 128 步中，适配层准备私有页及目标行花费 55.31 ms，CPU 版写算子提交 58.14 ms，二次散拷贝为 0。单独分配私有页时观察到约 15 ms 的二次散拷贝。GPU 版写入会异步提交，CPU 版的提交耗时不能代替 GPU 拷贝时间。

同一 B 组的 512 页分 16 组提交。后台各组服务时长之和 83.30 ms，按起止时间求区间并集只有 44.02 ms，后台线程 CPU 合计 38.57 ms。累计队列等待 124.22 ms 将同一时刻排队的多组分别计时，禁止把它直接加到 128 步耗时。调用线程等下一个已完成组耗费 5.78 ms，其中本线程 CPU 约 0.24 ms。安装已确认结果耗费 6.75 ms。主线程等待期间，是否受后台提交、调度器或锁约束还要结合现场的线程唤醒及 CPU 栈。脚本返回去标识化的提交、准备、排队、服务、确认和安装记录。表中 `writer_wall_union_ns` 合并每组的 `[submit_offset_ns + queue_ns, submit_offset_ns + queue_ns + service_ns)`。

[B089 B256 调用次数](bw30_write_calls.csv) 说明减少了什么工作。旧逻辑进入 128 次 `_mirror_changes`、32,768 次 `_check_page`。新逻辑调用 128 次 `single_rows`，在遍历目标块时直接验证边界。两臂都做 32,768 次私有页权限检查、构造 32,768 个 PrivateTail、调用 128 次 write_blocks、124 次批量追加索引和两次封页提交。每个私有请求有独立关闭和移交状态，无法依据重复调用次数删掉权限检查。若后续实测费用高，考虑把批内校验和追加封装进一个原生函数，按每个请求实际持有的所有权与有效掩码进行验证。统计仅覆盖 mirror 内部，部分 install_page 发生在最后一次显式等待，因此这里的安装调用次数会随后台进度变化。包含最终等待的独立诊断确认每次恰有 512 个正式索引替换。

## 验证边界与现场复核

- B089 和主线下分别关闭、开启计划，`test_hisparse_external_source` 每次 38 项通过；覆盖重复目的、越界、组间地址不同、共享后写时复制、失败不提前发布掩码、异步失败和回收。B089 增跑 Connector 与外部源组合，64 项通过、2 项预期失败、3 项在 x86 缺少 triton-cpu 时未通过配置初始化。需在真实设备复测这三项。
- 现场仅 B089。保持数据驻留、trace、索引选项、尾页分配、封页工作线程和确认策略一致，先 B64 和 B256 单因素对比 `HISPARSE_MIRROR_PLAN=0/1`。分别收集 `mirror_single_rows`、计划 CPU 与墙钟、完成处理、追加、写入算子、等待、安装、未完成页峰值、进程 CPU 和完整请求结束时间，记录异常及回退次数。只有发生单行路径命中才算测试过开关。
- `bw20_runtime_backend._mirror` 在开关开启时向 source 传入 MirrorRuns，关闭时传生成器。它能测单层计划和混合驻留校验。若要验证跨层复用，应进入真实 Worker 的 `_enqueue_row_dma`，至少两个同设备组的层，并包含 CoW、slot 重新筛选、混合本地与远端目标的正确性对照。
- 将出现慢步的时间戳对齐到提交组排队、后台提交开始与结束、主线程确认、安装、GPU 事件和最后一次等待。若等待明显上升，比较相同提交组的服务时间、主线程到达时间与已完成组数量，用 perf 调用栈、调度跟踪和 futex 等待地址区分执行慢、未获调度与等待条件。只有稳定复现才调整线程与 CPU cluster。若判断为访存问题，再对照 ARM PMU / SPE 及分配方式，区分末级缓存、TLB 与远端内存。不能由这次回放给出 ARM 线程数、亲和性方案或 URMA 带宽收益。
