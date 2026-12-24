# 架构改动、配置和适用边界

本章按[固定提交](README.md)核对各组件的改动范围。读路径和状态演进见[多轮 decode](decode.md)。

## 组件改动与限制

| 层 | 原生保证或历史问题 | 本轮代码处置 | 仍需验证或改造 |
|---|---|---|---|
| vLLM | 原生 host pool 有真实地址，外部逻辑块可能只有占位张量。旧的广播视图不能作为连续物理后备注册 | `vllm/v1/hisparse/source.py` 定义 `HiSparseSourceProvider`，`open_source_pool` 只在引擎初始化时选择内置 pages 或已安装的 `vllm.hisparse_sources`。绑定层保留逻辑编号，外部后备不进入 host 注册列表 | 调度器仍需知道逻辑容量。无跨 Worker 的容量预留协议。第三方 provider 不能宣称联合前缀兼容。保留图策略限制 |
| SGLang | ModelRunner 知道具体存储类型会增加耦合。逻辑主机编号与物理槽不能混用 | `coordinator_factory` 选择协调器，`DataSystemPageSource` 封装页读写，协调器维护 `req_to_token / req_to_host_pool / req_to_device_buffer`。销毁时先排空写、请求和缓存 | 支持范围受连续 MLA、DSA 和 eager 约束。新适配不等于自动支持全部 HiCache 组合 |
| 共享运行库 | 旧通用构建混入测试 issuer、端点和 GPU 实验。默认运行库反向加载实验缓存 | 默认 CMake 不编入 Lab 服务，`RangeCache` 移入独立模块，C4 写基页由旧测试显式注入。原生模式拒绝旧 Lab 环境覆盖。生产导入不使用源码替换 | 仓库仍保留历史实验文件与部分旧计数名。发布 wheel 仍需单独审核内容 |
| DS Client | 普通 Get 无法表达跨批复用的物理授权 | SDK/pybind 增加可选接口，C++ `ObjectClientImpl` 负责会话和提交。普通调用默认 off，无集中注册服务 | 持久化、任意路由、跨信任域不在本版本承诺范围内。协议、ABI 与 SDK 必须配套 |
| DS Worker | 普通 Buffer 释放只反映本地用户。SDK 无权独自固定远端内存 | 在已认证的 Get 和 Worker 间 BatchGetObjectRemote 中增加可选控制字段。两类申请共用 B 的 `Exports`，A 返回 DS 原生带锁头的共享内存 | 这是必要的服务端改造。整段导入扩大权限，异常失联后自动撤销和安全回收仍未闭环 |
| Lab | 历史 owner 及专用运行库改变生产路径 | 新脚本只产生输入、调用已安装接口、验证、采样。移除 owner 启动命令，拒绝加载旧数据面模块。旧基线可以在原提交独立复现 | 测的是实际框架页适配器。完整模型、调度、attention、TP、真实请求长尾另验 |

工厂查找、依赖注入、模块校验均在初始化执行。运行时继续承担注册身份检查、地址校验、完成和释放。Worker 代理的每个 packed 远端读批仍有一次本机 Get，Client 免去这次调用但扩大了授权边界。用相同配置的 off 组回归，避免把“理论上无额外开销”当成结论。

## 代码状态与现场边界

| 已接入 | 部分实现 | 未覆盖 |
|---|---|---|
| 原生 Get 扩展、按页授权与区间读取、A Worker 代理、可信 Client 直读、SHM 或传输池窗口、页源和回放 | 当前只支持 staged 及内存对象。热度信息来自本地访问和缓存统计，未把 GPU 全部命中事件反馈给 DS。框架支持受模型、后端和执行模式限制 | 跨信任域逐对象硬件授权、丢失会话的自动撤权与安全回收、原生 READ 直写 HBM、任意拓扑透明切换、真实模型 TTFT/TPOT 验收 |

## 配置与预算

| 位置 | 设置 | 生效范围和成本 |
|---|---|---|
| A、B Worker | `native_read_pool_mb`，默认 0 | B 按原对象字节计费，每次独立授权重复计费，最多 2²⁰ 个绑定。A 的代理表最多 4096 会话。与 DS 共享池容量分别核算 |
| B Worker | `native_read_trusted_client`，默认 false | 允许直接 Client 申请原池授权。普通服务保持关闭。软件范围检查无法把整段访问变成硬件逐页授权 |
| SDK | `native_read_mode=off/worker/client` | 默认 off。client 另需 `native_read_trusted=true`，两端显式地址不同。直读要求固定显式目标 |
| SDK | `DS_NATIVE_READ_WINDOW_KEYS`，默认 32768 | 仅在新增键超过预算时关闭全部旧绑定再开新会话。设置过小会重复绑定，过大可能先耗尽 B 的字节预算 |
| 进程 | `fast_transport_mem_size` | 两个 KVClient 参数相等，默认 256 MiB。独立于 `window_bytes`，进程内共享底层管理器 |
| 运行库 | `HISPARSE_DS_MAP_BYTES / HISPARSE_MAX_PINNED_BYTES` | CUDA 映射缓存与整个运行库锁页上限，按页对齐的子区计费。`HISPARSE_DS_MAP_REQUIRED=1` 禁止期望映射时回退 |
| 运行库 | `HISPARSE_RANGE_CACHE_BYTES` | 限定已需求字节复用容量，默认 0。仅适合 standard、data3、exact。与映射、整页缓存分开评价 |
| 运行库 | `HISPARSE_PRIVATE_TAIL_BYTES / HISPARSE_ASYNC_SEAL_DEPTH` | 新行在私有尾页可见，封页成功后切换引用。相同写回语义下比较排空在内的总时延 |

例如 4096 个 37,440 B 页约占 146.25 MiB 授权额度。四个独立会话即约 585 MiB。服务端配额应覆盖当前工作集和并发，不为全体请求无限预留。即便 A 未保存整页，B 的长租约也会影响淘汰。若 `rotations` 和 `bind_ns` 一起升高，先分离授权预算、访问局部性和页回收，再考虑按键分批撤销。不能通过放大本机 DRAM 掩盖读路径成本。

## 上游拆分和性能边界

1. 先提交框架 provider、逻辑容量与物理注册分离、生命周期钩子和默认路径回归。扩展点对齐调度、索引器和模型已有语义。拒绝不兼容配置比扩大未经验证的模型支持更重要。
2. DS 先审查通用只读区间、不可变代次、会话作用域与完成栅栏，再独立审查 URMA。当前实现复用原有的 data2/data3 键格式和 Get 入口，尚有业务耦合。上游长期接口宜显式传对象不可变属性、版本和权限，逐步消除服务端对键格式的识别。
3. 默认优先考虑 Worker 代理。只有测得本机代理成本显著且能隔离端点时再评估直读。生产推广需要来源权限收窄、故障后可证明的回收、跟随上游拓扑准入及混版能力协商。若本机 Get 成为主要开销，可用原生 SHM 请求队列、批量完成和事件唤醒继续实验，需保留认证、背压和断连清理。
4. 保留多请求合批、精确区间、CUDA 映射、可选本地复用、尾页、异步封存及索引导出。历史专用 owner、跨进程私有控制协议、与其绑定的 GPU mailbox/常驻 issuer、独立 WRITE 目标环未接入新路径。没有声称移植旧版所有收益、彻底消除 D2H 同步、实现原生全图捕获或批量单 CQE。未来若需队列消费，应在框架与 DS SDK 之间约定缓冲所有权、完成票据和取消接口。
