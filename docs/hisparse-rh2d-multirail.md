# 多连接 RH2D 的调度、设备写入和交付条件

**2026-12-15 双机复核与工程更新**　[工程设计与性能边界](hisparse-rh2d-design.html) · [16 幅页块与地址图](hisparse-rh2d-layout-atlas.html) · [现场数据复算与瓶颈](compat/rh2d-field-analysis-20261215.md) · [补采与复测任务](compat/rh2d-next-field-20261215.md)

容量不足时先以 staged 批量读为对照。现场双注册写的是 A 端主存，required 的 GPU 直写仍需按集成路径验收。新版本加入分组写入与回收、有界并发填槽、可选池端合并调用和缓存准入对照。

本分支把池节点 B 的同一份已验证 KV 分片，经一条或多条已注册的 URMA 连接写入计算节点 A 的同一目标视图。它针对两种负载。大页读需要让多个设备同时写不重叠的字节，小行读需要减少 WR 数，并在并发请求间分摊连接。CUDA 消费流只有在整次 gather 成功后才能使用目标槽。现场归档给出了单路径 GPU WRITE 和多连接主存实验，双物理设备向同一框架 GPU 分配并发 WRITE 仍需实测。[已有设备证据与 DataSystem 原生分块逻辑](hisparse-rh2d-multiport.md) · [现场测试任务](compat/rh2d-multirail-field.md)

## 本轮配套版本

| 仓库与分支 | 代码提交 | 此次作用 |
|---|---|---|
| `onload_tests · codex/rh2d-multirail` | `f3e6c2e` | 共享行布局、按需填槽并发、OwnerFillService、写入与回收对照、现场复算 |
| `yuanrong-datasystem · codex/rh2d-multirail-b089` | `a3b8ce95c` | 在现场 SDK 上启用 put_batch、分组回收、注册统计与 owner 端清理核验 |
| `yuanrong-datasystem · codex/rh2d-multirail-mainline` | `dfa6f3d62` | 在较新 SDK 上保持相同 API、回执与回收语义 |
| `vllm · codex/rh2d-multirail` | `16449ff05d` | 沿用前缀导入、稀疏外部源和稳定请求路由 |
| `sglang · codex/rh2d-multirail` | `58525140f4` | 沿用精确补齐、共享前缀与交接适配 |

以下说明覆盖通用的多连接数据通路。双注册主存的合并控制调用需要现场认证入口，接口和开关见[写入与完成设计](hisparse-rh2d-design.html#wire)。

## 从一次换入看各组件

```mermaid
sequenceDiagram
    participant F as vLLM / SGLang
    participant A as A 上的 PageTransfer 与 SDK
    participant P as 多连接 provider
    participant E as A 上的分配导出与消费流
    participant B as B 上的 DataSystem 与传输服务
    participant U as B 上各 UDMA 写队列
    F->>A: 请求身份、页引用、源行到热槽映射、消费流
    A->>P: acquire_verified_device_read(key,size,digest)
    P->>B: 取得授权范围内的不可变源页租约
    A->>P: prepare_plan(目标视图, 字节区间, stream)
    P->>E: 在实际选中的连接上导出写入范围，满足先前流依赖
    P->>B: 导入本次分配，并绑定源页和各连接
    A->>P: submit_gather
    loop 有可用队列额度
        P->>B: 提交各连接的独立 WR
        B->>U: WRITE(多个源 SGE，一个连续目标)
    end
    U-->>B: 各队列可反序、分批返回 CQE
    B-->>P: WR ID、连接、终态、传输字节
    P->>B: 确认传输排空
    P->>E: 确认先前指定的消费流可见
    P-->>A: 整次可见的有效字节数
    A->>P: 依次释放池端导入、本地导出和源页
    A-->>F: 该步可使用热槽
```

| 开发模块 | 输入与职责 | 对外输出及约束 |
|---|---|---|
| vLLM、SGLang | 框架决定哪些行换入及写到哪些热槽。vLLM 从 decode 紧凑计划取得请求状态槽，SGLang 从请求状态取得 rid。前缀恢复保留消费者身份。 | 请求身份只影响短读选路。无身份的聚合读取可轮转。框架不保存端口号、WR ID 或硬件句柄。 |
| DataSystem SDK | 校验公共、私有或已接管快照的对象引用。设备读租约覆盖请求关闭和清理。B 上同租户的本地读取校验实际内容和大小。 | 可选的 `prepare_plan` 让私有源在提交前按实际计划预检。旧 provider 继续使用 `prepare_destination`。查看 `store.device_read_stats()` 可获取已启用的后端统计。 |
| 搬运与调度 | 将带布局的行映射编译为源偏移、目的偏移、长度。按有效字节和设备协商上限拆成 WR，管理每连接共享的在途额度。 | 一次上层完成。所有已受理 WR 都要有可归属的完成记录，且消费者分配可见。 |
| 已注册设备路径 | A 导出当前目标视图，B 将本地只读源和逐连接导入的目标绑定至已授权的 jetty、目标 jetty、JFC。 | B 发起标准 URMA WRITE。两端控制面必须保留与会话、分配、连接绑定的授权及生命周期。 |

两版 SDK 都保留原来的 prefill 发布、连续前缀匹配和 decode 私有页写回协议。读路径可用单连接配置独立部署。在同一设备上开两个连接可以测试队列并发，设备与物理口的映射需要现场单独记录。

## 何时拆分，何时合并

1. 阈值应用于**一个源对象、一次 gather 所选的有效字节总量**。单连接直接使用该连接。小于阈值时按请求标识进行稳定哈希，同一请求的 K、V 和多个短页可以落在同一条连接。未携带身份时按提交顺序轮转。源对象键和目的张量地址不参与哈希。
2. 大于或等于阈值时按总有效字节接近均分，需要时可以切开一个长区间。各路首批 WR 交错投递，设备可同时运行。多路细粒度写要求设备端声明 `independent_byte_writes` 并保证具体分配支持该行为，包括跨连接写同一缓存行内的不重叠范围。仅支持对齐或整行写回的绑定应在预检报告能力缺失。
3. 先按目的偏移排序，校验源界限、目标界限和目的无重叠。源、目的都连续的段直接延长，仅目的连续时，把离散源加入同一 WR 的 SGE 列表。目的有洞、跨连接、达到设备 SGE 或字节上限就结束该 WR。相同源行可以写往多个目的槽。每条 WR 不跨源租约，目标 padding 保持原值。
4. 例如源字节 `[7,10)`、`[24,26)` 要写入连续的目的 `[1,6)`，可发一条包含两个 SGE 的 WRITE。另一个目标范围 `[10,15)` 独立形成 WR。第一路返回得晚时，不能让先完成的第二路提前发布整组热槽。[规划器](../hisparse_onload/rail_plan.py) · [随机布局及哨兵回归](../onload_tests/test_rail_plan.py)

## 接口和部署边界

`open_store` 可选择内建调度器 `rh2d_provider="multirail"`。提供一个至多个不重复的逻辑连接名，`rh2d_multirail.transport` 选择安装包在 `hisparse_onload.rail_transports` 声明的唯一工厂。工厂接收已认证的 `reader`、`owner` 和连接名元组。默认分片阈值 64 KiB、最大 WR 256 KiB、每 WR 最多 8 个源 SGE、每路在途深度 8、提交后完成期限 30 秒。硬件协商值进一步收紧这些上限。每组以所选各路中都能支持的 WR/SGE 上限规划。[加载代码](../hisparse_onload/providers.py) · [可复制的配置](compat/rh2d-multirail-field.md#准备两端)

| 调用方及接口 | 输入 | 输出与生效时机 |
|---|---|---|
| A，`transport.limits(rail)` | 已建立的连接 | `RailLimits(max_wr_bytes, max_src_sge, queue_depth, independent_byte_writes)`，从实际设备或绑定取得。 |
| A，`transport.acquire_verified_source(key, size, digest)` | 通过 SDK 校验的身份及内容版本 | 一份固定 B 端源的租约。由 B 的授权会话解析可读对象，核对引用并持有 SDK 的不可变缓冲。 |
| A，`source.prepare_group(destination, stream=…, rails=…)` | 目标**子视图**，消费流，选中的连接 | 原子地绑定本次资源。零偏移对应视图起点。预检失败须能清理部分导入，此阶段无 WR 入队。 |
| B，`group.post(rail, wr_id, src_sges, dst_offset)` | WR 标识、多个相对源字节范围、一个相对目的偏移 | 非阻塞受理返回 None。只有能确定本次未入队才可抛 `PostRejected`。 |
| B，`group.wait_completions(timeout_s=…)` | 剩余等待期限 | 一批 `Completion(wr_id, rail, completed_bytes, status)`，每个元素代表一个终态。共享硬件 JFC 时须由唯一分发者按会话和 WR 路由，实现中的 `OwnerWriteGroup` 使用独占的 JFC。 |
| B 和 A，`wait_visible`、`release` | B 端已排空，A 已绑定的消费流 | 跨越传输和设备可见性两个边界。依次释放导入、导出和池端源，数据移交给原有的模型代码。 |

**已提供可复用的两端实现。** A 上在设备工厂里返回 `RegisteredRailTransport(owner_proxy, export_destination)`。B 上按已认证会话建立 `DataSystemPoolEndpoint(limits, resolve_object=…, bind_registered_group=…)`。`resolve_object(key)` 根据服务端已有的租户和授权记录返回 B 本地的 `(store, ref)`，SDK 的 `acquire_read(ref)` 在受限窗口内读取、校验并持有源。短行仍会承担首次整页校验的代价，评估 p99 应区分源命中和冷读。连接中断时，B 保留尚未释放的注册组和源页。服务清理需先取得能够证明 WR 已终止的设备结果。[两端实现](../hisparse_onload/registered_transport.py) · [租约回归](../onload_tests/test_registered_transport.py)

采用内置 `registered` 工厂时，A 装配已安装的 owner 代理和 GPU exporter；B 的 `open_registered_pool_endpoint` 将租约、已验证的每路 capsule、WRITE 和 CQ 收割接到同一会话。[现场交付物、完整 API 与配对验收](compat/rh2d-provider-field.md)

**现场设备绑定的三个接点。** 一是认证传输服务把源租约和组操作路由至 B，并为每个会话分配独立的对象句柄，维持连接上异步 WR 的顺序及状态。二是 A 的 `export_destination(dst, stream=…, rails=…)` 返回限定分配范围的 `descriptor`、`wait_visible` 和 `release`，为实际 allocator 提供写前依赖和写后可见性。三是 B 的 `bind_registered_group(read_view, descriptor, rails=…)` 经认证后导入导出描述，并在各设备的上下文分别注册本地源，返回的组可直接组合 `RegisteredWriteQueue` 与 `OwnerWriteGroup`。原生接口接收受信扩展签发的具名 PyCapsule，C 端复核连接、源/目的上下文、端点身份、写权限、子范围与硬件上限。这里不传递跨进程裸指针。B089 发行版及本次开发机均未提供可直接安装的、满足这些条件的双设备 GPU 绑定。[Python/C 接口](../hisparse_onload/urma_owner.py) · [胶囊布局](../hisparse_onload/native/urma_binding.h) · [URMA WRITE 实现](../hisparse_onload/native/urma_writes.c)

## 现场批读结果对 RH2D 的影响（2026-12-13）

主存池实验在 4 页、并发 2 的 first-read 上将客户端读取按平面合并，p50 从 27.41 ms 降到 13.26 ms。此前每个源分片需要整页经过 A 的主存。RH2D 直接读取保持每个授权源的独立租约，只有 staged 模式在 A 上使用批量 host acquire。对于控制调用昂贵的端点，新增可选的 `rh2d_multirail.batch_control`，默认开启。

| 池端注册组 RPC | 提供的保证 |
|---|---|
| `post_batch(writes)` | 一次送达当前在途预算内的有序 WR 列表，各 WR 仍各自签发、各有 CQE。返回 `(受理前缀长度, 拒绝原因或 None)`。丢失应答保留整波受影响额度与注册。 |
| `finish_completions(timeout_s=…)` | 最后一波收割返回 `(本批终态 CQE, 池端是否已排空)`。所有 WR 均有记录且 B 的 fence 成功后才确认排空。A 再确认本地消费流可见。 |

两个方法由已绑定代理显式提供。旧代理维持逐 WR 提交及独立 fence 的行为。一次 SDK/CPU 模拟比较中，1 个 WR 的 post、CQ、池端 fence 三类控制调用合计从 3 次降到 2 次，4 个 WR 从 6 次降到 2 次。这个计数只覆盖这三类方法。本机 B089 两个原生 worker 配 CPU 模拟双路也取得了一个有效批提交应答和一个末批完成应答。现场需单独测量绑定、释放、授权及 CUDA fence 的成本。单路掉线或只得到部分完成时，仍保留逐 WR 的错误归属。[测试命令、计数解释与部署边界](compat/rh2d-field-20261213.md)

## 完成、失败与开销

- 每个 WR 要求完成记录，一个 provider 会话内的 WR ID 单调分配。原生端每次轮询至多读 16 个 CQE，通过 `local_jetty_id`、发送标志和 WR ID 定位。调度器支持一批 CQE 跨连接、跨批次乱序到达，逐个核对状态和实际字节。B089 的 UDMA 实现从硬件 CQE 的 `byte_cnt` 构造 `completion_len`。需现场确认具体 TX WRITE 路径能返回有效长度，软件不能将 0 自行补成计划长度。
- 单路终态报错、短写或确定未入队，停止补充新 WR，排空其他已受理 WR，执行可见性确认，返回 `DrainedWriteError`。该步不得消费部分更新的目标或自动重放。没有受理任何写时可直接释放。丢失提交应答、错误队列/标识、超时或设备 fence 未确认，返回 `DrainError`，保留受影响的分配、源租约和未确认额度。在提交前明确报告不支持时，已有 `auto` 策略可选择暂存，实测一律用 `required`。[调度及错误处理](../hisparse_onload/multirail.py) · [故障注入](../onload_tests/test_multirail.py)
- Armv9 部署中，每连接共享信用按批次预留和归还，所有并发请求共用该连接深度。组之间可代收占用额度的已提交完成。队列为空时让受信端点阻塞等待事件，使用电平触发或“布置唤醒后复查 JFC”避免丢失唤醒。无需为每个 WR 创建线程。设备端负责将 JFC 消费者和源注册内存布置在适合该设备的 NUMA 节点。计量关闭时跳过逐 WR 的 profile 计数。
- `profile=true` 时按连接输出 `posted_wrs/posted_sges/posted_bytes/completed_wrs/completed_bytes/cq_errors/cq_batches`。每个包含该路 CQE 的收割批次记 1，跨路批次会分别计入各路。WR/SGE 比值、各口的字节和最晚 CQE 可解释尾延迟，真实并行须同时具有两个物理口的活动和重叠的设备在途时间。现场记录设备协商深度，只有在单、双路实际总深度一致时将其作为等深度对照。

## 构建、分支与验证

原生 WRITE 库只在池端需要。以匹配部署的 SDK 头和 liburma 开启独立目标，在 4C8G 开发机只编译此目标即可。若交叉构建，另传 CMake toolchain 指定 arm64 编译器和目标库。

```bash
cmake -S hisparse_onload/native -B /tmp/hisparse-urma-build \
  -DHISPARSE_WITH_URMA=ON -DBUILD_TESTING=OFF \
  -DURMA_INCLUDE_DIR="$URMA_INCLUDE_DIR" -DURMA_LIBRARY="$URMA_LIBRARY"
cmake --build /tmp/hisparse-urma-build --target hisparse_urma_writes -j1
```

| 仓库 | 本次分支 | 交付 |
|---|---|---|
| onload_tests | `codex/rh2d-multirail` | 分片、提交与完成、池与设备适配、C 数据面、双机测试与本设计 |
| yuanrong-datasystem 现场版 | [`codex/rh2d-multirail-b089`](https://github.com/bitianyuan123/yuanrong-datasystem/commit/109b09233aadd4e96ece98233bae9e485c90aaf7) | B089 兼容 SDK、主存池批读、双注册主存槽与不确定写隔离。RH2D 保留私有源预检与每连接统计 |
| yuanrong-datasystem 较新版 | [`codex/rh2d-multirail-mainline`](https://github.com/bitianyuan123/yuanrong-datasystem/commit/81bee2c2a1d433999a5ea138567b9c73e1248cc1) | 同一双注册 SDK 接口及事件重布修复。原生传输沿用该版本的多连接实现 |
| vLLM | [`codex/rh2d-multirail`](https://github.com/bitianyuan123/vllm/commit/16449ff05de02b2452b85b2f4c56c811eaf18fff) | 按请求身份对前缀与 decode 的连续读取批量提交 |
| SGLang | [`codex/rh2d-multirail`](https://github.com/bitianyuan123/sglang/commit/58525140f439207b0f75e56d235cb83dfd4e1596) | 前缀恢复和精确换入按同一请求与 transfer 批量提交，保留 PD 交接隔离 |

在可导入对应版本 SDK、NumPy、CPU PyTorch 的 Python 环境，从共享仓库运行以下命令。原生 ABI 用例使用标准 URMA 头文件和普通 C 编译器，模拟设备 post/poll，实际经过 Python ctypes、C 的 SGE 构造和 CQE 解码。可分别指定 B089 和较新版头文件目录。没有可用头或编译器时该组会标记跳过。

```bash
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
HISPARSE_URMA_INCLUDE_DIR="$URMA_INCLUDE_DIR" python -m unittest -v \
  onload_tests.test_rail_plan onload_tests.test_multirail onload_tests.test_multirail_integration \
  onload_tests.test_registered_transport onload_tests.test_urma_owner onload_tests.test_rail_field
```

本机逐字节核对随机和离散布局、子视图哨兵、逆序收割、拒绝后部分提交、终态失败、迟到或重复的完成，以及跨请求共享在途上限。原生 WRITE 和收割代码使用两版头编译，并使用 B089 的真实 liburma 完成 Armv9 交叉链接。真实双设备 GPU 可达性、完成长度、消费流可见性和三种负载的 p99 交由双机矩阵记录。[完整现场命令与结果格式](compat/rh2d-multirail-field.md)

**开发机验证记录（2026-12-12）。** B089 和较新版各执行共享套件 86 项，每版通过 84 项，两项 CUDA 用例因无 GPU 跳过。SDK 自测分别通过 27 项、26 项。vLLM 12 项、SGLang 26 项 CPU 回归通过。编译和回归均限制单核，未重编 worker。

另起两个使用既有 B089 原生制品的 loopback worker，独立池端进程持有 1 MiB 的真实只读 KV 页，通过两个 CPU 模拟连接按 `[1,2]` 提交、按 `[2,1]` 完成。每路一个 WR、两个 SGE、5 个有效字节。目标 10 字节正确，其余 22 字节哨兵完好。释放后 B 窗口归零，A 在读前、读中、释放后三次目录查询均只有 B 副本，A 的载荷物化及峰值窗口均为零。该用例在两次独立启动中通过。使用本机两个已启动的 worker、各自 SDK 配置及目录报告的 worker ID，可按下列命令复现。[独立进程集成用例](../onload_tests/native_owner_multirail.py)

```bash
python -m onload_tests.native_owner_multirail --owner-config "$B_CONFIG" --consumer-config "$A_CONFIG" \
  --owner-id "$B_WORKER_ID" --consumer-id "$A_WORKER_ID"
```
