# 光组网 Agent　四口校准与裸 URMA 的小包能力

你负责恢复后的光组网，使用 `N=22000` 开始共同编号。按[执行协议](bw9-common.md)完成本轮任务。电侧负责 B089 SDK、NUMA 和因果复核。此处优先完成独立于 DS 的上限定位，随后对最有价值的结论做短 B089 对照。没有 NPU 时验证 CPU H2H 能否达到参考数值，不把主机试验报告为 NPU 复现。

## 一　建立当日拓扑证据

1. 双端运行共同发现步骤，核对两机当前软件栈。过往有两个控制器、每个 die 1、port 4 和 5 up。用 chip/die/port 复合键，保留 ubctl_id、IODie、设备、EID 索引、CPU 和 NUMA 对照。端口 up、拓扑可达、握手、实际单独流量、同向同时承载是五个不同的结论。两条端口到多个对端的可达关系不可重复计数。
2. 按 `bw8-ports.md` 2–4 节校准。双端清单用 `python3 -B "$PD/bw8_ports.py" candidates "$INV_A" "$INV_B"`。先逐个原生设备和可用 EID 做 checked 和大包，再同设备不同 EID、跨设备、不同 IODie、同设备双上下文、四条候选并行。对每个候选验证是否独占物理链路、是否多个别名共享同一端口、单个 UDMA 是否已经跨口。对 STANDALONE、BALANCE/IODIE、BALANCE/PORT 另做同组。不能因物理口计数缺失而跳过逻辑多设备并发。
3. 仅用允许的只读统计或管理员已提供的端口字节计数。两端分别采空闲前、测量、空闲后，A RX 对 B TX，关联每个发流窗口、净增量、误差、重传及背景。逐条使用 sample、solo 再 joint，候选 4 路执行 `--require 4`，校准轨道和实际速率后再传 `--rates`。端口严格归因采用图册中直接指定共同起始时刻的 `bw5_native.py --start` 流程；普通 BW9 同机同步不提供双机授时。若时间误差不足以支持跨机相减，改用本端夹住完整流量、对端分别复核的观测，不能编造 skew。fwctl 不支持时记录 ABI 和返回码，禁止绕过。没有物理证据时给出逻辑并行、总量、同设备竞争和可证伪假设，物理使用率标未知。
4. 四路可达后按真实协商速率逐口计算净有效载荷/可用单向容量。只有四个独立 400 Gbit/s 口可同时承担同方向流量时，名义合计才是 200 GB/s。大包与小包分别报。不要用四条逻辑流直接除以 200。

## 二　stock、离散小包、连续对照

先完成共同组。额外在每个可达原生设备跑原厂工具，逐条先两端计划，实际移除 `--plan-only`。示例为 584 B、L=32。分配唯一编号。保留工具原始 MsgRate、实际 iterations、chain、Jetty、优先级、CQ moderation、队列深度和 MB/s 口径。不可用就继续探针。

```bash
python3 -B "$PD/bw6_matrix.py" --root "$RAW" --config "$CFG_RAW" --side "$SIDE" \
  --trial 22101 --paths u0 --case pt-584-32 --pt "$PT" --port "$PORT" \
  --priority "$PRIORITY" --placement cpu --plan-only
bw9 plan 22102 u0 host --rows 24 --chain 16
bw9 plan 22103 u0 host
bw9 plan 22104 u0 bulk --mode batch --steps 256 --burst 1 --bytes 262144
bw9 plan 22105 u0 rate --layout linear
bw9 plan 22106 u0 rate --bytes 656
bw9 plan 22107 u0 rate --bytes 1968
bw9 plan 22108 u0 stock --threads 4
bw9 plan 22109 u0,u1 stock --threads 4
bw9 plan 22110 u0,u1,u2,u3 stock --threads 4
bw9 plan 22111 u0,u1,u2,u3 rate
bw9 plan 22112 u0,u1,u2,u3 bulk
bw9 plan 22113 u0 deep
```

- 原厂工具用 `pt-584-1/8/32` 对照，末尾覆盖 `--bytes` 选择 64、584、656、1168、1968、2336、4096、16384、65536，2 MiB 用 `pt-2097152-1`。分开读、写和方向；若要修改 cq-mod，确认 CLI 接受且核对硬件实际值。原厂工具不证明离散内容。
- 稀疏 probe 在 u0 扫 64、256、512、576、584、640、656、1024、1168、1968，观察跨 WQE/缓存行/包长阈值。再测 `rate --bytes 2336 --source-slots 65536`、`rate --bytes 4096 --source-slots 32768`。按注册预算调 slots 和 burst，记录变化。对连续源组 2/4/8 个 584 B，分别用成对的 `--bytes 1168 --rows 4096 --source-slots 65536`、`--bytes 2336 --rows 2048 --source-slots 32768`、`--bytes 4672 --rows 1024 --source-slots 16384`，保持同批有用字节。报告折回 584 B 逻辑行的速率。只代表真实相邻时的机会，不能替代离散读取。
- 先 1→2→4 设备固定总 4 SQ、4 核、总在途 2048、8192 行，再分别扩资源。每次补同设备重复别名负对照。同设备多 SQ 与跨设备多上下文分别测。每个活跃设备做 1/2/4/8 SQ、1/2/4/8 线程整除组合的关键点；固定一个因素，找转折处再细扫。单 SQ 深度 128/256/512/1024/2048/4096/8192，链 16/32/64/128/256，poll 16/32/64。校验每 SQ 至少一条链，核实真实峰值和队列空洞。deep 为压力上限申请，不保证达到。假如设备受限不得把拒绝值当性能。
- 用相同 131072 总槽和 seed，在对应 stock 上追加 `--source-order input/sorted/mapped`；按页与行地址空间比较。stride=584/640/1024/2048 时核对 slots，4096 时缩减至每流 65536 槽或显式申请更大源区。先普通页，再在足够的已批准内存上做 `bw9 plan 22201 u0 span`，随后只改 `--source-huge-mib 2` 或 `1024`。10 GiB 为注册跨度，仅部分行会被反复命中，需报告不同页数、跨度与实际触碰字节。增加不同 seed 和逐窗变化轨迹对照，按真实页型与设备证据判读。

## 三　复核 KVAF 的工作量与瓶颈

总 8192 行，656 和 1968 B；总 4 SQ、2 个提交核、在途总额 2048、链长 128、两 FE 参照。分别用单设备和两设备的 window、stock 及 kvaf。再做 4 SQ/4 核、四条候选对照。按批均值、p50/p95/p99、持续整段 GB/s 和 M 行/s 分开。656 B 的参考线为图 139.717 µs、算子 119.164 µs；1968 B 为 279.923、259.319 µs。CPU 端只匹配任务形状，保留 NPU 图、FE、约 100 GiB 源容量与 CPU H2H 的差异。

```bash
bw9 plan 22301 u0,u1 stock --bytes 656 --exclusive
bw9 plan 22302 u0,u1 stock --bytes 656 --exclusive --order-group 2
bw9 plan 22303 u0,u1 kvaf
bw9 plan 22304 u0,u1 kvaf --bytes 1968
bw9 plan 22305 u0,u1 kvaf --private-provider
bw9 plan 22306 u0,u1 kvaf --wqe-replay
bw9 plan 22307 u0,u1 kvaf --wqe-replay --db-group 2
bw9 plan 22308 u0,u1 kvaf --wqe-replay --db-group 2 --backoff 8
bw9 plan 22309 u0,u1 stock --bytes 656 --dispatch provider
bw9 plan 22310 u0,u1 stock --bytes 656 --lock-free
```

先通过普通系统库。独占模式只用于本试验独占的非 bonding CTP SQ。先用相同通知策略做系统对照，再按 `field.md` 2I.3 和 `bw8-provider.md` 在 A 的全新私有目录按当前同版源码构建、check 并配置 bw8_provider。移除旧 PATH shim，不能沿用 BW8 的库和清单。B 端不加载实验库。确认 provider 空对照后才依次测 WQE 模板、DB 2、通知与回退。记录实际 post、门铃、CQE、推断 WR、回绕、拒绝、错误、轮询空转和 CPU。模板统计若含预热及污染重放，用正式段字段单列。不得把隔离的尾通知或私有库引入共享队列、bond 或 DS。每轮只改一个因素。若无匹配库，系统实验继续。

## 四　验证聚合与归因

```bash
bw9 plan 22401 bond bond --route standalone
bw9 plan 22402 bond bond --provider-perf
bw9 plan 22403 bond bond --route port
bw9 plan 22404 u0 write --group 1
bw9 plan 22405 u0 write --group 13
bw9 plan 22406 bond write --group 13 --route iodie --steps 128
bw9 plan 22407 u0,u1 write --group 8
```

确认双端优先级、实际成员、子 post 数。多源 WRITE 加 G=2/4/8，先核对末尾不足一组，按内容、WR、有效行、每行 CPU 和通知成本比较。只在获准路径测，不生成远端多离散源 READ 的错误语义。若聚合开销大，以公开 API 多条独立原生链为对照，先解释成员映射与 CQ 归属，再判断是否值得做受控的按成员保序分批。禁止仅减少通知而跳过异常回收。

主试验后，若现场原有 DS B089 环境可用，执行 `bw9-electric.md` 中的干净 B089 搭建及短的 ready、small、large，比较单轨 32/128 与最优可用多轨。只有获准才加 Client；绝不使用 DS 主线。若受阻，记录 SDK 与 UMDK 的实际不匹配，继续原生测试。

按共同协议自行完成至少三轮有对照的迭代。建议先改实际 NUMA 与核分配，其次队列供给、轮询和批量，再按证据修改热点代码。最后给出每档 payload 的可复核持续下界与已测最佳配置。只有继续增加资源、降低 CPU 成本、改变地址局部性都无法改善，且在途充分、拥塞/硬件计数或端口净线速能相互印证，才可称这一指定条件下达到上限。否则写清尚未区分的是哪两种机制，以及哪一项新观测能推翻现有判断。
