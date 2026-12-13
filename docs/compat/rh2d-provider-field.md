# RH2D 现场 provider 接入与 staged / required 配对验收

A 是挂 GPU 的消费端，B 持有 DataSystem 的不可变 KV 分片。两个模式都在 B 写回 prefill 和私有 decode 页，使用相同的页身份、前缀、选行计划及 GPU 热槽。staged 在 A 的受限主机窗口物化分片，再送入 GPU。required 把所选范围交给 B，B 直接向 A 本次分配的 GPU 子视图发起 WRITE，消费流可见后才能读热槽。框架、SDK 和数据格式均可沿用 RH 版本。[配套提交与开关](rh2d-field-20261213.md)

## 现场交付物能接到哪一层

| 交付物及可复核位置 | 已验证的部分 | 接入仍需的接口 |
|---|---|---|
| `04_tests/ubgpu_cuda_test.cu` 的 `cudaMalloc`、`cudaDeviceSynchronize` 和读回，`01_docs/p2r5c_result.md` | 特定分配、单路 WRITE 的 GPU 字节验证和密集载荷测量 | A 从调用方取得实际 allocator、tensor 子视图、消费 stream，处理写前依赖、授权导出和写后可见性。密集 WRITE 的稳定吞吐不能换算成稀疏 p99。 |
| `02_source_patches/userspace/ubgpu_urma_writer.c` 的 `urma_post_jetty_send_wr` / `urma_poll_jfc`，`p2r3_server.c` 的连接与 CQ | B089 WRITE、完成记录以及单连接收发行为，可复用 URMA 原语 | 两个程序均是独立的 main。B 需按会话查出授权源页，在本机为真实源和目的子范围建立注册组，向 A 回传可管理的源和组句柄。 |
| `01_docs/p2r6_result.md` 与 `p2r11_result.md` | 普通 DRAM 与 OBMM 映射的注册条件有差异；双流主存聚合有实测，测试版本的 bond GPU 段导入受限 | 记录实际 B 页所属内存类型、逐口可注册性。先验单口、同一真实 GPU 子视图；换物理设备或 bond 后另验。双口主存结果不能证明双口可以写同一 GPU 分配。 |

文件名相对于现场包的 `onload/deliverables/`。无需把现场补丁、地址、配置或分配描述符复制到共享仓。生产接线使用现场支持的、与本次分配和认证主体关联的导出/导入接口。若现有接口只支持工具自行分配的缓冲区，将分配类型记作阻塞项。算子或测试另行分配可导出的中间缓冲区，会改变被测路径。

## 两端开发接口

| 位置 | 应提供的调用与返回 | 生命周期 |
|---|---|---|
| A，已安装的 `hisparse_onload.owner_endpoints` 工厂 | `(*, reader, owner, rails) -> endpoint`。两个 SDK 客户端已通过初始化。endpoint 代理 B 的 `limits(rail) -> RailLimits`、`acquire_verified_source(key, size, digest) -> source`，以及 source 的 `bind(descriptor, *, rails)`、`release()`、组的操作。 | RPC 与租户认证和私有请求授权绑定；句柄限当前会话。上报每路真实的 WR、SGE、队深上限及是否可独立写不相交字节。 |
| A，已安装的 `hisparse_onload.destination_exporters` 工厂 | `(*, reader, owner, rails, owner_endpoint) -> export_destination`。调用 `export_destination(dst, *, stream, rails)` 返回含 `descriptor`、`wait_visible(*, timeout_s)`、`release()` 的对象。 | 导出前建立目的视图的写前顺序；限定本次子视图、会话、允许的设备和写权限。持有底层实际分配、导出和 stream 至确认排空。指定 stream 的后续 kernel 必须看到完整数据。 |
| B，每个认证会话 | 调用 `open_registered_pool_endpoint(limits, resolve_object=…, register_slices=…, write_library=…)`。其中 `resolve_object(key) -> (store, ref)` 从服务端已授权的版本记录取值，保留前缀共享或请求私有域语义。公共实现检查 key/size/digest，用 `store.acquire_read(ref)` 校验内容并锁定 B 本地源。 | `register_slices(view, descriptor, *, rails) -> OwnerRegistration`。注册器验证 A 的授权及真实可写长度，逐路注册收到的只读连续源视图，导入同一目的子视图；绑定阶段不得提交 WRITE。失败时回滚部分注册；回滚无法确认须抛 `DrainError`，保留注册资源。 |
| B，原生注册器返回值 | `OwnerRegistration(bindings, destination_bytes, wait_activity, confirm_drained, release)`。bindings 按连接名返回本进程内有效的具名 `hisparse_onload.urma_binding.v1` capsule。destination_bytes 来自已验证的目的授权。 | 公共实现复核连接全集、每路独占 JFC、jetty 身份和子范围长度，再构造提交/收割队列。跨设备同一逻辑源和目的的身份由注册器保证。wait_activity 须支持有界等待和唤醒后重检；confirm_drained 表示 B 侧终态，之后 A 还要 fence。 |
| A/B，组代理 | 必选 `post(rail, wr_id, src_sges, dst_offset)`、`wait_completions(*, timeout_s)`、`wait_visible(*, timeout_s)` 和 `release()`；可显式提供 `post_batch(writes)` 和 `finish_completions(*, timeout_s)` 减少往返。 | B 逐 WR 记录受理，支持乱序 CQE；明确拒绝可排空已受理前缀。bind 回复丢失、未确认撤销或 WR 完成不明时保留可能仍被设备引用的资源，交由端点对账。断连/超时不能作为重用热槽或重放写的凭据。 |

B 的服务已有会话与权限模型时可直接包装上述端点。共享库提供数据面和租约状态机；现场仍需提供认证 RPC、对象授权查找以及与现场驱动配套的分配注册。测试用进程管理器、CPU fake 和独立 WRITE 命令仅用于各自的验证。旧的完整 rail transport 工厂仍可按原配置接入。[A 工厂签名](../../hisparse_onload/providers.py) · [A/B 租约](../../hisparse_onload/registered_transport.py) · [B 注册器与回调](../../hisparse_onload/urma_owner.py) · [原生 ABI](../../hisparse_onload/native/urma_binding.h)

在 A、B 测试环境安装本提交的共享包。若 B 采用上表原生适配，使用现场 B089 的头与 liburma 重建小目标 `hisparse_urma_writes`，再把 `load_write_library(path)` 返回的对象传给 `open_registered_pool_endpoint`。该路径使用新增符号 `hso_urma_validate_bindings`；既有 WRITE/poll 签名和 capsule v1 布局兼容。完整 rail transport 可继续使用自己的数据面。[单核构建命令](../hisparse-rh2d-multirail.md#构建分支与验证)

在 A 已验证的配置中保留 local、owner、namespace、window_bytes、认证及现有性能参数。选用共享适配时增加以下字段。两个工厂名和 rail 名为示例，现场应填写受信软件包实际声明的名称；JSON 中没有驱动指针或 Python 导入路径。

```json
{
  "rh2d_mode": "required",
  "rh2d_provider": "multirail",
  "profile": true,
  "rh2d_multirail": {
    "transport": "registered",
    "rails": ["port0"],
    "queue_depth": 8,
    "transport_options": {
      "owner_endpoint": "site-owner",
      "destination_exporter": "site-gpu"
    }
  }
}
```

RPC 代理仅在确实收到本次 bind 的“已拒绝且无注册”应答时抛 `BindRejected`，已确认的能力缺失可用 `BindUnsupported`。解码异常、断连和无法确认的部分成功必须保留为不确定状态。成功撤销的各级 release 返回 `None`；现场驱动返回码应在代理边界转换成成功或异常。

## 开发机已验证

| 组合 | 实际执行与结果 |
|---|---|
| B089 SDK `9c214434f`、较新 SDK `e7f465d0b` | 分别启动各自的预编译双 worker 和 etcd，串行固定单核。各用一份指向已安装 registered 工厂、缺现场 owner 插件的配置；staged 生成 9 个 token、核对 18 个 attention 输出、跨请求命中 24 token，选中 2,304 B、物化 14,848 B、窗口归零。required 在工厂加载处明确失败，未回退。预编译 worker 分别为 `43297f2c4`、`5b4a04f83`，此次验证针对两种 SDK 接线。 |
| 原生数据面与共享包 | B089 头文件编译 ctypes/C 夹具，覆盖真实 capsule ABI、分散 SGE、两连接乱序 CQE、错误子范围、共享 CQ 拒绝、撤销失败保活及哨兵。armv9-a 编译的 C fixture 在 QEMU 通过；离线构建 wheel 并在独立 Python 环境从包元数据加载 registered 工厂成功。两套 SDK 各运行 193 个共享仓回归用例，190 项通过、3 项依赖 CUDA 的用例跳过。实际 GPU、端口和两臂硬件 p99 留给下列现场实验。 |

完整任务的自动化命令和接续提示见[RH2D 现场验收与性能分析](rh2d-campaign.md)。以下步骤可用于逐项定位 provider 接入问题。

## 给现场 agent 的 prompt

请在独立 RH2D 会话完成下列任务。目标是用同一套 RH 制品、同一份 A 配置和相同的 B 源分布，验证 staged 与 required 的稀疏换入正确性，并量出相同 miss 负载下的 p99。主存池验收若正在用同一设备，先做版本、插件和命令预检，另约空闲窗口采集性能。记录共享仓提交、B089 worker/SDK 制品、GPU/UB 版本、allocator 类型及物理端口。独立测试命名空间和输出目录留在现场。

1. A checkout `onload_tests` 的 `codex/rh2d-multirail` 指定发布提交，现场 DataSystem 使用 `codex/rh2d-multirail-b089` 的 `9c214434f`。从 checkout 根目录运行测试；确保使用的 Python 同时看见匹配的共享包入口元数据、SDK、torch 和站点插件。单口起步。准备一份私有 `A_CONFIG`，其中 local/owner 分别指向 A/B，两个 mode 只用 CLI 切换。将 `A_ID`、`B_ID` 设为目录报告的两个 worker 身份，`OUT` 用一个新的绝对目录。在 A 执行：

```bash
set -eu
umask 077
: "${OUT:?}" "${A_CONFIG:?}" "${A_ID:?}" "${B_ID:?}"
mkdir -p "$OUT"
python -m pip install --no-build-isolation --no-deps -e .
git rev-parse HEAD
for mode in staged required; do
  rc=0
  python -m onload_tests.provider_preflight --config "$A_CONFIG" --mode "$mode" \
    >"$OUT/$mode-preflight.json" || rc=$?
  echo "$mode preflight rc=$rc"
done
python -S -m onload_tests.route_matrix plan --cell split >"$OUT/plan.json"
```

预检 0 允许进入实物验证，77 表示缺能力，1 表示配置/运行时检查失败。查看具体 check；安装项存在只证明元数据可见。required 缺件时仍运行已就绪的 staged，记录缺少的入口、SDK 方法或注册能力。若只有交付包的独立程序，required 记录 BLOCKED，保留 staged 实测值及阻塞证据。

2. 对通过预检的 mode 逐一执行下列命令，先 staged 后 required。每组使用新 run-id，使上一组的副本不影响本组首读。在专用租户中离线清理本次发布的公共前缀；不同 mode 的 smoke 用相同形状和选行。先处理任何数据、保护区、认证、流可见性或路由错误，再开始正式计时。

```bash
: "${MODE:?staged 或 required}"
run=$(python -c 'import uuid; print(uuid.uuid4().hex)')
python -m onload_tests.provider_view_probe --config "$A_CONFIG" --mode "$MODE" \
  --owner-id "$B_ID" --consumer-id "$A_ID" --run-id "$run" >"$OUT/$MODE-$run-view.json"
common=(--backend datasystem --source pool --config "$A_CONFIG" --mode "$MODE"
        --owner-id "$B_ID" --consumer-id "$A_ID" --run-id "$run")
python -m onload_tests.two_host "${common[@]}" --device cuda --phase all \
  --bench-workload attention --iterations 4 >"$OUT/$MODE-$run-smoke.json"
python -m onload_tests.two_host "${common[@]}" --device cpu --phase purge \
  >"$OUT/$MODE-$run-prefix-cleanup.json"
```

子视图 probe 会从 B 的 1,024 B 私有页选 4 行（含一个重复源行），向偏移 192 B 的热槽视图写入 256 B；非默认消费流立即计算并读回整个分配，核对 320 B 两侧哨兵和未选槽。另核对 prefill、跨请求连续前缀、私有 decode 页和 attention 结果。两臂均需在首读前证明页由 B 独占且释放后窗口归零。staged 应有 A 主机物化；required 的直读次数和有效字节闭合，A 主机物化、fallback 和抽样 A 副本为零。单列认证失败、端点缺能力、数据错误和未知完成。未知完成按服务的设备终态对账后再复用资源。

3. 按[现场清单与密钥](hisparse-route-comparison.md#准备现场清单与私钥)生成 `$OUT/deployment.private.json`、`$OUT/evidence.key`。每个 capture 启动新的专用 cgroup v2、A 测试 worker 和客户端，保存相同的 A 内存限额、NUMA/绑核、端口、观察方式和 B 位置；更新真实 worker ID 与 PID。让 shell 位于该 scope 内。在每个新 scope 运行下面的单次 capture。按 plan 完成 `check: staged,required`、`r1: staged,required`、`r2: required,staged`、`r3: staged,required`。一对 check 独立核对内容，三对计时复用同一 trace、seed、布局和调度参数；该用例每臂每轮 256 请求 × 8 步 × 2 层。另做相同 staged 的重复以估计现场噪声。每次只改变 mode。[建 scope 并核对 worker 内存记账](hisparse-capacity-field.md)

```bash
: "${PHASE:?}" "${MODE:?}" "${A_WORKER_PID:?}" "${ENV_ID:?}"
CELL=${CELL:-split}
TOPOLOGY=${TOPOLOGY:-port0}
CGROUP="/sys/fs/cgroup$(awk -F: '$1=="0"{print $3}' /proc/self/cgroup)"
python -m onload_tests.route_matrix run --out "$OUT/$TOPOLOGY" --cell "$CELL" \
  --phase "$PHASE" --mode "$MODE" --config "$A_CONFIG" --owner-id "$B_ID" --consumer-id "$A_ID" \
  --environment-id "$ENV_ID" --cgroup "$CGROUP" --a-worker-pid "$A_WORKER_PID" \
  --deployment-manifest "$OUT/deployment.private.json" --evidence-key-file "$OUT/evidence.key"
```

4. 八份 capture 齐全后执行汇总。交付两臂每轮的 miss 批次层 onload p50/p95/p99、实际样本数、差值、请求 ITL/TPOT proxy p99、tokens/s、A 内存峰值和每路 WR/CQE/SGE/字节。核对 `trace_id`、`batch_schedule_id`、miss 数、有效字节和软件/位置身份。每臂至少 256 个相同计数的有 miss 批次层才解释 `required_minus_staged_miss_batch_p99_ms`。只有 `MATCHED_ROUTE_REPLAY` 的配对用于判断收益；`FUNCTIONAL_ONLY` 列出缺证，`INVALID` 排查冲突。没有 required 实测则其 p99 填“未测”，不填零。小块慢时先分解每源授权/pin、bind、post、CQ、消费流 fence 和释放；大块再看每路在途与有效带宽。更改端点、软件、拓扑、阈值或观察方式后重新跑完整组。若扩到双物理口，另按[主存、GPU、稀疏换入的单口/双口对照](rh2d-multirail-field.md)验证每个成员口能向同一个授权 GPU 分配写入并采集两端计数。

```bash
python -m onload_tests.route_matrix summarize --out "$OUT/$TOPOLOGY" --cell "$CELL" \
  >"$OUT/$TOPOLOGY/$CELL-comparison.json"
```

保留原始 capture 用于现场复查。可共享脱敏 JSON、每轮表格、配套提交、已验证的具体设备组合和阻塞项；配置、授权描述符、密钥和原始端点映射留在现场。
