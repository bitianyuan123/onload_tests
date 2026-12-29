# BW8 固定 READ 计划与 UDMA 发送队列

这个实验回答两个问题。固定 584 B 离散地址和 SQ 深度时，逐 WR 的 UMDK 编码占多少提交时间？保留相同 WQE 和 CQE 后，合并门铃能否继续提高 WR/s？实验只在 A 侧的独立进程运行，B 按正常 perftest 建链与授权。DataSystem、vLLM、SGLang 和系统安装目录均不加载实验库。每步不断改变地址的真实 decode 不能直接沿用这里的重放收益。

## 源码和适用边界

| 入口 | 输入和检查 | 输出 |
|---|---|---|
| `bw8_provider.py` 的 build | 已安装 RPM、匹配的 UMDK 源码、全新私有目录 | 同版核心库副本、实验 provider、manifest.json |
| `bw8_load_test.c` 与 `bw8_provider.h` | 核对 `urma_init` 前后 `RTLD_NOLOAD` 与 ABI 大小 | `bw8_provider_v1` 的五个函数指针，拒绝临时加载另一份驱动 |
| `urma_sparse_probe.c` 的 stamp / prepare_wqes | 每条 SQ 取 `span × burst` 个连续 WR 描述符，已有导入句柄和注册区 | 一份固定计划，生命周期跨预热、计时和末次复核 |
| `bw8_provider.inc` 的 prepare | 单路径 RM Jetty、空 SQ、合法源和目的区间、单源单目的、非 inline、每 WR 恰好一个 64 B 块 | 每 WR 两份 owner 位不同的发送描述符，预编码约 128 B/WR。全环预填完成后释放模板 |
| prefill(plan, mode, group, rank, slots) | 仅 BW15 全环实验。必须是新建 SQ、组尾通知、物理环是固定周期的整数倍 | 将无效相位的 READ 和初始 WRID 填入全环，返回物理槽数 |
| post(plan, offset, n, first_id) | 顺序游标、队列容量、未完成数、flush、延迟门铃标志 | 一次完整提交或完全未提交，成功时按模式更新控制字与 WRID、推进 PI、更新一次普通门铃 |
| stats / release | 调用方先停止提交，按原生 JFC 和探针完成规则确认全部已退役 | 计数和回收。队列仍忙或 flush 时拒绝释放 |

`bw8_provider.py` 复制源码中的 UDMA 子目录，在副本 `udma_u_jfs.c` 末尾包含实验代码。构建期间只在临时目录写入文件。预编码调用原始 `udma_u_post_one_wr`，它使用该版本的 opcode、SGE 检查和 `udma_set_sqe`，写到内存中的模拟 SQ。它从已导入的源段和目标 Jetty 取得授权和路由字段。没有导入、远端不允许 READ、地址越界、源目的长度不一致、跨上下文、混用句柄、非 RM、共享多路径或乱序完成时拒绝准备。

真正提交时，独占 SQ 的发送者一次预检整批容量。可提交数同时受 `jetty_cfg.jfs_cfg.depth - (pi - ci)` 和实际可用 WQEBB 限制。一个 post 可超过 256 个 WR，无权越过该 SQ 的安全余量。默认预编码模式在环尾最多分两次复制。每段选 `owner = !(pi & baseblk_cnt)`，按相同索引写入 `first_id + i`，推进 `qbuf_curr` 和 `pi`。最后调用原 provider 的 `UDMA_TO_DEVICE_BARRIER()` 与 `udma_update_sq_db`。计数记录实际调用该门铃函数的次数，不测量总线上的 MMIO 事务数。单条 WR 不使用直写 DWQE，对比以多 WR 为主。

### 生命周期和失败处理

- 仅限裸 UDMA、单路径 CTP、单个提交者独占每个 SQ，调用方串行创建和销毁计划。每个计划依赖同一 Jetty、目标 Jetty、注册目的段和已导入源段。远端内存、权限、端点及地址从准备至排空必须保持稳定。拓扑变化、撤销、重连、地址变化均需停止并重建。
- 实验 provider 在普通 SQ 提交、修改或删除 Jetty、撤销段和目标 Jetty 的常规入口检查引用。没有活动计划的控制组只读取一次原子计数，不会获取登记表全局锁。重放热路径不查登记表。调用方不得并发回收资源、混用另一种提交接口或跨进程转移计划。
- `EAGAIN` 表示本批完全未发出。意外退出、部分分组已在途、CQE 错、超时、flush、接收内容错误时本轮作废。冻结复用，按探针和原生驱动排空或隔离并结束专用进程。不得把未确认的请求重新发送到在用目的区。计划释放前清零模板，禁止导出 WQE、地址和授权材料。
- 默认逐 WR 完成。分组对照为每条 WR 开启 `comp_order`，组尾用 `URMA_STRONG_ORDER`，多 WR 组尾设置 fence，控制组逐条通知，实验组仅组尾通知。门铃批次与通知组是两个变量。原 `udma_u_jfc.c` 通过 `entry_idx` 推进 CI 和读取 WRID。组尾成功不能单独证明所有前序 WR 均成功，字节核验也不替代逐条错误状态。组尾模式只用于单独实验，在故障与完成契约验证前不得进入生产路径。

## A 侧私有构建和版本核对

BW15 增加了 [SQ 预填接口与计数](bw15-sq.md)，私有结构大小发生变化。探针与私库必须使用同一提交重新构建，禁止复用旧目录中的二进制。系统 provider 不需要改动。

在可信的本机实验目录运行，需要同版 UMDK 源码、系统 URMA 运行库、匹配的 libummu 及开发头、cc、nm 和 rpm。B131 取 `umdk-25.12.0-B131.oe2403sp3.src.rpm` 内的 `umdk-25.12.0.tar.gz`，展开至含 `src/urma` 的根目录。B089 使用打完该发行版补丁的工作树。DataSystem 的兼容基线名不能用于判断现场 UMDK 的发行版本。

```bash
cd docs/compat/pd-snapshot
rpm -qf --qf '%{SOURCERPM}\n' "$(readlink -f /usr/lib64/liburma.so.0)" /usr/lib64/urma/liburma-udma.so
export TMPDIR="$HOME/bw8-tmp"
mkdir -p -m 700 "$TMPDIR"
OUT="$HOME/bw8-provider-$(date +%s)"
python3 -B bw8_provider.py build --source "$UMDK_SRC" --out "$OUT" --archive "$B131_TAR"
python3 -B bw8_provider.py check --out "$OUT"
```

仅有经过核对的展开树时可以去掉 `--archive "$B131_TAR"`。脚本仍校验 `hw/udma`、`lib/urma/core`、`common/include` 下 C 源码和头文件集合的 SHA-256，要求与系统核心库、common 和 provider 的同一来源 RPM 匹配。可选的 B131 源包摘要是 `5b8b19bf68c81e82da8e327f0009c201e5c9273a159342d1a99a0ddbee00bb7e`。同时记录内核版本、可读的 BIOS 与模块版本、UMMU 来源及库摘要。某些系统没有对应 sysfs 文件，缺失字段保持 null。只在归档中留脱敏身份摘要。

`build` 先进行内存队列对照，再链接全部 provider 源码并做动态加载检查。核心库用 `dladdr` 确定同级 `urma/` 目录。私有树中只放这一个 provider。正常结果包含 `BW8_LOADER init=0 before=2 after=0`。A 的本机 JSON 增加 `"bw8_provider": "/本机绝对路径/本次OUT"`。清理测试进程继承的其他私有 UMDK/UMMU 环境，保持系统库路径正常。由 `bw5_native.py` 为单次 A 子进程设置加载路径，禁用系统目录安装及全局修改 LD_LIBRARY_PATH。B 不安装此库。

`check --out "$OUT" --files-only` 可在无 RPM 的机器离线检查文件完整性，不能放行现场试验。现场每次启动前都应跑默认 check。源码、固件、驱动、二进制、补丁身份发生变化，重新构建并从系统基线重测。

## 试验与判据

两端使用同一组 `bw5_native.py` 参数，按现场路径别名分别选择一条已核对的原始 CTP 通路。先启动 B，再启动 A，每次使用新输出目录。先跑短样本，再对有收益的点交错复验。下面给出单 SQ 公共参数，`SIDE`、`CFG`、`BIN`、`PATH_ALIAS`、`PORT`、`TRIAL`、`RUN` 对应本次现场配置，`EXTRA` 为 Bash 数组。

```bash
EXTRA=(--private-provider --wqe-replay --db-group 4)
python3 -B bw5_native.py --side "$SIDE" --config "$CFG" --binary "$BIN" \
  --paths "$PATH_ALIAS" --port "$PORT" --trial "$TRIAL" --out "$RUN/t$TRIAL-$SIDE" --route ctp --op read \
  --exclusive --stream --replay --pattern strided --rows 8192 --bytes 584 \
  --burst 4 --steps 64 --jettys 1 --depth 1024 --jfs 2048 --jfc 4096 --chain 128 "${EXTRA[@]}"
```

| 对照 | EXTRA 参数 | 隔离的成本 |
|---|---|---|
| 系统原版 | 空数组 | 原版基线 |
| 私有库原始编码 | `--private-provider` | 同源码重编译和控制检查 |
| 私有库模板 | `--private-provider --wqe-replay` | 预编码与内存复制、WRID 写入的净收益 |
| 多链门铃 | 各组分别加 `--db-group`，每次选 2、4 或 8 | 原版通过 next 连长链，模板每次批量提交 256、512 或 1024 WR |
| 分组完成 | 保持提交批次不变，分别加 `--order-group 2`、`--cqe-group 2` | 隔离顺序约束与减少通知的成本 |

对比恒定的地址、深度、队列、源页、收发线程绑定、链长度和计时方式。用 `submit_calls` 对照计时窗口的实际调用次数。确认私有组身份一致、`wqe_stats.prepared` 等于计划 WR 数、模板计数含预热与末次复核、`posts == doorbells`、`rejected == deferred == 0`，并核对实际 CQE 与字节。记录模板准备耗时、常驻内存、post/poll/reap、WR/s、有效 GB/s、CPU 周期、cache miss 与物理端口增量。固定计划不含真实推理逐步重排和重新授权。若模板显著减少 CPU 周期但吞吐没有改善，需进一步对照在途深度、收割能力、源页/目标页映射与链路计数，不能单凭平台值判为硬件上限。

## 开发机验证范围

B089 与 B131 均完成 ARM64 的 13 个 UDMA 编译单元和共享库链接。B131 使用同版分发的核心库和 libummu 1.0.4，B089 使用配套源码编出的核心库。两版 QEMU 均实测动态加载从 ENOENT 到成功。`bw8_provider_test.c` 在每版逐字节对比 29,952 个 READ 与 117 次门铃，覆盖环尾、32 位 PI 回绕、512 WR 单次提交、组尾、逐条通知、越界、缺权限、队列满、flush、未排空释放、重复准备和普通提交冲突。可单独运行 `python3 -B bw8_provider.py selftest --source "$UMDK_SRC"`。开发机未测真实设备提交、DMA 可见性、异常 CQE 次序或任何带宽增益。
