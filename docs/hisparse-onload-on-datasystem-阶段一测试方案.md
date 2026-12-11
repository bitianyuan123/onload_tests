# 阶段一测试方案：开发机、单机 4090D、双机 URMA

[返回总览](hisparse-onload-on-datasystem-设计总览.md) · [并行任务与集成验收](hisparse-onload-on-datasystem-阶段一并行任务清单.md)

本方案回答三个问题：现在这套代码在各环境里分别能证明什么，怎么跑，什么算通过。

## 1. 三个环境各能证明什么

真实环境是一台挂 4090D 的主机和另一台通过 host URMA 互联的主机。4090D 只有 24 GB 显存，装不下任何真实的稀疏注意力大模型（DeepSeek V4 的权重远超此数），所以**端到端模型推理在这套环境里不可行**，方案不安排模型推理，也不报告首 token 延迟和逐 token 延迟。能证明的是数据通路本身：字节是否正确、缺页时能否在同一步补齐、一次换入花多久、本地窗口装不下时能否分波前进、远端页的延迟和故障表现。

| 环境 | 证明的内容 | 入口 |
|---|---|---|
| 开发机（ARM64，无 UB 栈、无 GPU） | 协议参考实现、主机侧算子、完成队列、Python 绑定、两个框架适配器的纯逻辑 | 第 3 节，全部已通过 |
| 单机 4090D | CUDA 算子与主机参考逐字节一致；vLLM 池化换入与原生换入逐字节一致；gather 吞吐相对整块拷贝的比例 | 第 4 节 |
| 双机 URMA | 远端页取回延迟、本地容量上限、淘汰后重新物化、故障时的状态 | 第 5 节 |

测试脚本在 [client/hisparse_onload/tests/real_env](../yuanrong-datasystem/client/hisparse_onload/tests/real_env)，每个脚本都带 `--self-check`，在开发机上用参考库跑同一套逻辑，保证脚本本身正确。

## 2. 被测对象

| 对象 | 位置 | 说明 |
|---|---|---|
| 协议参考实现与完成队列 | [client/hisparse_onload](../yuanrong-datasystem/client/hisparse_onload) | C++ 库，独立 Makefile 构建 |
| Python 绑定与算子参考 | [python/yr/datasystem/hisparse_onload](../yuanrong-datasystem/python/yr/datasystem/hisparse_onload) | ctypes 后端、numpy 参考算子 |
| vLLM 适配器 | [vllm/v1/hisparse/onload](../vllm/vllm/v1/hisparse/onload) | 驻留解析、前缀匹配、写回、池化换入代理 |
| SGLang 适配器 | [mem_cache/hisparse_onload](../sglang/python/sglang/srt/mem_cache/hisparse_onload) | DataSystem 存储插件、换入计划拆分 |
| CUDA 算子 | [kernels](../yuanrong-datasystem/client/hisparse_onload/kernels) | 行 gather、块写回、按页就绪压缩计划；本机未编译 |

## 3. 开发机：已执行并通过

| 命令 | 覆盖 | 本次结果 |
|---|---|---|
| `make -C yuanrong-datasystem/client/hisparse_onload test` | 布局寻址、两种压缩、行搬运与块写回、页存储协议（租约、淘汰、溢写、重启、并发）、外部存储支撑下的窗口与传输完成、完成队列、设备寻址与主机参考的一致性 | 37 项全部通过 |
| `python3 -m unittest discover -s yuanrong-datasystem/client/hisparse_onload/pytests` | ctypes 绑定：算子与 numpy 参考一致、协议从 Python 可用；与实现无关的一致性用例；未凑整页的追加、提交、重新指向和容量腾挪；worker 作为页的存储：登记、一次读取、淘汰后重读、窗口不超预算、写入的两条路径 | 30 项全部通过 |
| `python3 vllm/tests/v1/kv_connector/unit/test_hisparse_onload_adapter.py` | 逐层驻留解析、同一步补齐、失败时只作废可能写了半行的槽、前缀匹配止于首个未发布页、私有尾页、池化交付（本地页、远端页、未绑定页清零、分波）、写入后由同一层读回、只在 worker 里的页被登记后交付 | 15 项全部通过 |
| `python3 sglang/test/registered/unit/mem_cache/test_hisparse_onload_store.py` | 页存储：前缀止于首个未发布页、远端页先取后读、缺页与未完成传输不碰目的缓冲、换入计划按页就绪拆分且保持顺序；worker 里的页被当作已发布并读回，写好的页先到 worker、淘汰后再读回 | 7 项全部通过 |
| `tests/real_env/test_kernels_gpu.py --self-check` | 算子差分用的对照数据与 C++ 参考一致（线性 656 B 行、64 行压缩页、带尾部填充的目的块、未对齐源页、越过页水位的计划） | 5 组一致 |
| `tests/real_env/remote_pages.py --self-check` | 双机脚本在本机回环，TCP 页服务器和 DataSystem 两种传输各跑一遍：分波取页、容量不超预算、缺键、传输失败、淘汰后重新物化、未发布版本被拒绝 | 均通过 |
| `tests/real_env/test_vllm_pooled_path.py --self-check` | vLLM 池化交付：8 个请求各选 2048 行，共 96 页其中 72 页在远端，结果与对照一致 | 16384 行一致 |
| `make -C yuanrong-datasystem/client/hisparse_onload bench` | 完成队列与缓存行 | 见下 |
| `tests/real_env/datasystem_baseline.py --self-check` | 比较测试环境部署的 DataSystem 版本与较新版本的接口差异 | 正确报出五项差异 |

版本依据见[版本基线与兼容性](hisparse-onload-on-datasystem-版本基线与兼容性.md)。测试环境里的 DataSystem 固定在提交 `abbfde3b6`，代码在分支 `hisparse-onload-datasystem-abbfde3b6` 上。参考库、Python 包和两个框架的适配器都在该分支上运行，全部通过：原生库 37 项，Python 侧 30 项，vLLM 适配器 15 项，SGLang 适配器 7 项。

连接真实 worker 的验证在测试环境里执行，入口是同一个脚本的 `--worker` 选项，它做三次整块往返并核对字节。

完成队列与缓存行的结果：

| 项目 | 结果 |
|---|---|
| 单事件发布并取回 | 每秒 1230 万次 |
| 每批 32 个事件 | 每秒 4.44 亿个事件 |
| 消费者已挂起时的唤醒延迟 | 中位数 6 微秒，99 分位 7 微秒，最大 11 微秒 |
| 两个线程各累加 2000 万次，共享同一缓存行与各占一行 | 1815 毫秒对比 193 毫秒 |

## 4. 单机 4090D

前置条件：vLLM 已从源码编译（含 `hisparse_kernels.cu`）、`yr.datasystem` 可导入、nvcc 可用。三个脚本都在 `tests/real_env` 下执行。

### 4.1 算子编译与差分

```
python3 test_kernels_gpu.py --mode diff
```

脚本用 nvcc 把 `kernels/*.cu` 编成一个动态库，然后逐组把同一份计划和数据交给 CUDA 算子与 C++ 主机参考，比较目的缓冲的每一个字节，以及算子报告的行数和字节数。

| 用例 | 数据 | 通过标准 |
|---|---|---|
| 线性行 | 每页 64 行、每行 656 字节 | 字节一致，行数等于计划条数 |
| 压缩页 | 64 行，值平面 576 字节、缩放平面单独存放 | 两个平面都一致 |
| 带尾部填充的目的块 | 每块 128 行，块间留 64 行填充 | 数据行一致，填充字节保持原值 |
| 未对齐的源页 | 页起点比 16 字节边界偏 1 字节 | 字节一致（走字节通路） |
| 越过页水位的计划 | 页只写了 16 行却请求第 17 行 | 两侧都拒绝，目的缓冲不变 |

差分通过后，还要把 `addressing.cuh` 的设备侧寻址与主机参考对齐。这一项已在开发机上用 [kernel_addressing_test.cc](../yuanrong-datasystem/client/hisparse_onload/tests/kernel_addressing_test.cc) 验证，GPU 上只需确认编译结果一致。

### 4.2 算子微基准

```
python3 test_kernels_gpu.py --mode bench
```

对 2048、8192、32768 行各 gather 30 次取平均，同时用一段等量的锁页内存到设备的整块拷贝作为上限。

| 指标 | 含义 | 通过标准 |
|---|---|---|
| gather 吞吐 | 每秒经 PCIe 进入显存的字节数 | 不低于整块拷贝的 70% |
| 行速率 | 每秒完成的行数 | 与吞吐同步记录，用于估算一层换入时间 |
| 整块拷贝吞吐 | 同一主机、同一字节量的上限 | 作为比值分母记录 |

### 4.3 vLLM 池化换入与原生换入对照

```
python3 test_vllm_pooled_path.py --mode diff
python3 test_vllm_pooled_path.py --mode timing
```

合成 KV 页写入 DataSystem 参考库并登记到适配器的页目录；按驻留解析器交付给 compact gather 的格式构造计划（逻辑主机行、热区绝对行、每个请求的计数）。同一条计划走两条路径：一条经适配器代理和 DataSystem 算子（源页在锁页内存，经 PCIe 读取），一条经原生的 `hisparse_gather_compact`（整块锁页主机池）。

| 指标 | 通过标准 |
|---|---|
| 两个热区张量逐字节相等 | 必须相等 |
| 块尾填充保持原值 | 必须保持 |
| 池化路径耗时与原生路径耗时 | 记录两者及差值；差值应主要是计划回读的一次主机等待 |

写回与恢复的代码已经接入：页的身份随传输下发，设备到主机的块拷贝落到暂存带后追加到对应的页，恢复时先从 DataSystem 取页。这条路径同样依赖 torch，需要在设备上补一个对照用例：同一请求先写后读，淘汰后恢复，每一步都和原生路径比较热区字节。

## 5. 双机 URMA

拓扑：主机甲挂 4090D，运行推理侧；主机乙保存全部权威页。两台通过 host URMA 互联。

取页脚本是 [remote_pages.py](../yuanrong-datasystem/client/hisparse_onload/tests/real_env/remote_pages.py)。它有两种承载方式，取页的约定相同：登记不在本机的页，完成挂起的传输，发布页清单。

- **由 DataSystem 传输**，这是阶段一采用的方式。两台机器各运行一个 worker，主机乙的 worker 保存全部权威页。推理进程只保留有界的窗口，页被淘汰后再次使用时向 worker 重新读取；不在本机 worker 里的页，由 DataSystem 经 URMA 取回。
- **由脚本自带的 TCP 页服务器传输**。服务端直接交出页的字节，用于没有 worker 时核对脚本本身和测量方法。

```
# 由 DataSystem 传输：先在主机乙把权威页写入它的 worker，再在主机甲取页
python3 remote_pages.py --role seed --worker 乙的地址:31501 --pages 4096 --page-bytes 37440
python3 remote_pages.py --role client --transport datasystem --worker 甲的地址:31501 --rounds 20 --budget-mib 256

# 由 TCP 页服务器传输
python3 remote_pages.py --role server --port 9376 --pages 4096 --page-bytes 37440
python3 remote_pages.py --role client --server 乙的地址:9376 --rounds 20 --budget-mib 256
```

两种方式在本机都用同一套逻辑跑通过：TCP 方式用回环连接，DataSystem 方式用内存里的替身代替 worker。

| 场景 | 做法 | 记录与通过标准 |
|---|---|---|
| 全冷取页 | 每轮把 4096 页各取一次，按本地窗口容量分波，一波读完并释放后再取下一波 | 每页取回延迟的中位数和 99 分位；全部返回成功 |
| 本地容量上限 | 窗口 256 MiB，小于页总量 | 本地占用始终不超过窗口；后续的波仍能前进 |
| 淘汰后重新物化 | 读一页并取得绑定，淘汰，再取回，重新绑定 | 新绑定的代次大于旧代次，字节相同 |
| 未发布的版本 | 请求一个没有人发布过的版本 | 被拒绝，本地已有版本不受影响 |
| 缺键 | 请求不存在的页 | 返回未找到，目的缓冲不变 |
| 传输失败 | TCP 方式：服务端在传输前关闭连接。DataSystem 方式：取页期间 worker 不可用 | 该页的传输以失败结束，不留下半页 |
| 分片发布 | 一页的两个分片分别提交，只发布其中一个 | 未整页发布前不可读；两者都提交后才可见 |

最后一项由 [pytests](../yuanrong-datasystem/client/hisparse_onload/pytests) 中的存储协议测试覆盖，双机环境里只需确认远端取回后发布的页同样满足。

## 6. 性能指标

模型级指标（首 token 延迟、逐 token 延迟、吞吐）在这套硬件上无法测得，留待具备足够显存的设备。阶段一能测并且应当记录的是数据通路指标：

| 指标 | 来源 | 用途 |
|---|---|---|
| 每页取回延迟的中位数与 99 分位 | 双机脚本 | 判断预取提前量是否够用 |
| 每波取页的字节数与耗时 | 双机脚本 | 换算 URMA 有效带宽 |
| gather 吞吐与其占整块拷贝的比例 | 算子微基准 | 判断算子是否已成为瓶颈 |
| 一层池化换入与原生换入的耗时 | vLLM 对照脚本 | 量化 eager 路径的计划回读代价 |
| 本地窗口占用峰值 | 双机脚本 | 核对是否在预算内 |
| 主机内存占用 | `/usr/bin/time -v` 或进程状态 | 确认逻辑主机池只是虚拟地址空间，不占物理内存 |

## 7. 未覆盖项

| 未覆盖 | 原因 | 后续 |
|---|---|---|
| 真实模型的端到端推理 | 24 GB 显存放不下模型 | 换设备后沿 [端到端用例](../vllm/tests/v1/e2e/general/test_hisparse.py) 扩展 |
| vLLM 写回与恢复 | 代码已接入，但依赖 torch 的部分没有在设备上运行 | 在单机上补“先写后读、淘汰后恢复”的对照用例 |
| vLLM 连续前缀的异步导入 | 连接器尚未接入页目录 | 按页目录实现匹配与导入 |
| SGLang 精确换入 | 有界主机池的缺页发生在 HiCache 缓冲模式，需要主机槽位配合 | 在该模式的换入口接入计划拆分 |
| 真实 URMA 传输 | 开发机没有 UB 软件栈，也没有 worker；取页代码已接入，只用内存里的替身跑通 | 按第 5 节在两台机器上执行 |
| 适配器连接真实的 worker | 对接代码已按部署版本的接口写好，依赖 torch 的部分也没有在设备上运行 | 给出 worker 的地址后，在 GPU 节点上跑第 4.3 节的对照 |
| 顶层 CMake 与 Bazel | 本机无 cmake、无 bazel，新增的构建文件未执行过 | 在具备工具链的环境里构建一次 |
