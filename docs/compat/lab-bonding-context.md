# V9 与上游 bonding READ 的兼容实现

本页适用于使用 UMDK bonding 设备的双机 Lab。单设备基线继续用原二进制、原配置和原报文。新分支默认关闭 bonding。启用后仍由 A 端从 B 端只读源段发起单边 READ，目标是 A 端注册过的主存，GPU 后续读取这些字节。该路径不包含 NIC 直写 HBM。

## 证据和边界

上游 hisparse-lab 的 `docs/experiments/2026-12-21-c4-pool-mapped.md` 记录了 `6a9b6a78` 的独立读取。RM/CTP、优先级 0、双向 TLS 下，双方各发 183 B 的 Jetty 描述，B 发 107 B 的源段描述。8 次读取各 64 KiB，CPU 与 GPU 逐字节差异均为零，每轮一条成功 CQE，报告的完成长度为零。这个实验使用私有页。它只证明了该现场配置下的独立读和可见性，不能据此推断 DataSystem 原池跑通、双口都承载流量或推理吞吐提高。

上游探针通过脚本改写队列优先级和拼接 C 源文件。本分支在 Lab 传输库中提供可选接口，由两端明确选择。无需在该库上再执行上游的源码覆盖脚本。V9 默认模式仍使用 128 B 的身份报文和 48 B 的授权。单独选择 `tp_type=ctp` 也保留默认模式。

## 会话与字段

```mermaid
sequenceDiagram
    participant A as A / DirectSession
    participant B as B / Owner
    participant DS as B / DataSystem
    A->>A: register(slab, LOCAL)
    A->>B: settings + hello A + BND1 + rjetty A
    B->>B: validate + import_jetty(CTP)
    B-->>A: hello B + BND1 + rjetty B
    A->>A: validate + import_jetty(CTP)
    A->>B: prepare(scope, ObjectRef[])
    B->>DS: acquire_scoped_reads
    DS-->>B: ReadLease[] + shm_region()
    B->>B: register_pool_slice + get_seg_ctx
    B-->>A: bindings + tails + new grants + seg_ctx
    A->>A: check + import_seg(READ)
    loop decode
        A->>B: READ WR
        B-->>A: DMA to registered slab
        A->>A: CQE + acquire + GPU read + event
    end
    A->>A: unimport_seg
    A->>B: close
    B->>B: revoke segments + release leases
    B-->>A: closed + remaining=0
```

图中 `READ WR` 表示设备访问。稳定期的已绑定对象无需向 B 的应用进程发送逐行 RPC。只在连接和新增映射时交换描述。同一映射可承载多个对象，逻辑对象的租约仍分别持有，退役单个对象不会提前注销仍在使用的物理段。

| 调用处 | 输入与处理 | 输出与下游约束 |
|---|---|---|
| `Endpoint.__init__` | 设备、EID 索引、队列参数、优先级。创建 RM Jetty，调用 `urma_get_rjetty`，核对本端身份 | `peer` 字段为 `hex(hello[128] + BND1[11] + rjetty)`。复制后归还 provider 描述 |
| `Endpoint.connect` | BND1 依次携带四字节版本、优先级、指针宽度、大端标志和两个网络序 16 位结构大小。校验扩展长度、Jetty 类型、RM、EID、UASID、Jetty ID、非回环 | 用完整描述导入 CTP Jetty，再核对上下文与身份。有效单请求字节上限取两端较小值 |
| `PoolExports.install` | 对象地址、只读租约、映射范围及登记预算。首次注册新段后调用 `urma_get_seg_ctx` | `segments[] = [id, size, hex(grant[48] + seg_ctx)]`，`bindings[] = [ticket, offset, id]`。跨段时 `pool_tails[]` 指向相邻段 |
| `PoolImports.install` | 验证段编号、预算、范围、重叠、连续性和票据。交叉核对授权与完整段描述的地址、长度、token ID、权限及端点身份 | `urma_import_seg(READ, NOMAP)` 后复查返回句柄。只允许扩展标记变化。CQE、读槽和 GPU 事件的所有权沿用 V9 |
| `DirectSession.stats` | 仅累计成功导入的描述 | `direct_bonding_context=1`、`direct_bonding_priority`、`direct_bonding_jetty_bytes`、`direct_bonding_peer_jetty_bytes`、`direct_bonding_segments`、`direct_bonding_segment_bytes`、`direct_bonding_segment_max_bytes`。未启用时不增加字段 |

BND1 检查常见 ABI 差异。完整描述含 UMDK 私有字节，两机还要核对同版 UMDK 及 provider，不能仅凭结构大小判定兼容。Jetty 描述上限 64 KiB，单段描述上限 384 B。后者给 4 MiB 的控制帧预留最多 4096 个十六进制授权和绑定的空间，覆盖上述 107 B 样本。超长时拒绝注册并回收，不截断。将来若硬件扩展超过上限，应先增加分页准备协议并验证回滚。控制帧的 `peer`、`segments`、密钥、地址和 token 不写入报告。

缺失 API、版本或优先级不匹配、描述截断、权限扩大、对端身份不同，都拒绝继续，不回退到简化描述或 WRITE。导入后身份检查失败仍通过原释放接口撤销句柄。撤销失败或对端状态未知时保留资源、隔离会话并停止复用。只允许在单一信任域的隔离池使用整段授权。

## 现场短测

沿用[原池使用说明](lab-pool-field-v4.md)的环境、证书和预算配置，将新库和两个配置文件放在独立目录中。各端执行以下增量构建，A 设 `WITH_CUDA=ON`，B 设 `WITH_CUDA=OFF`。旧的基线目录保持原样。

```bash
set -euo pipefail
build="${PRIVATE:?}/build-bonding"
cmake -S hisparse_onload/native -B "$build" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_URMA=ON -DHISPARSE_WITH_LAB_BONDING=ON \
  -DHISPARSE_WITH_CUDA="${WITH_CUDA:?}" -DHISPARSE_WITH_LAB_PLAN="$WITH_CUDA" \
  -DPython3_EXECUTABLE="${PY:?}" -DCMAKE_CUDA_ARCHITECTURES=89 \
  -DURMA_INCLUDE_DIR="${URMA_INCLUDE:?}" -DURMA_LIBRARY="${URMA_LIBRARY:?}"
cmake --build "$build" --parallel 1
export PYTHONPATH="$build:$PWD${PYTHONPATH:+:$PYTHONPATH}"
export HISPARSE_OPS_LIBRARY="$build/libhisparse_copy.so"
export URMA_SO="$build/libhisparse_urma_writes.so"
ldd -r "$URMA_SO"
nm -D "$URMA_SO" | grep ' T hso_lab_open_bonding'
```

两端分别复制已核实的 `DIRECT_POOL_A/B`。保持各自的密钥、对端指纹、设备名与 EID 索引，`library` 指向本端新 `URMA_SO`。在两端 JSON 中加入以下字段。同一组合使用相同的预算与切段设置，先核实本地锁页、物理段大小与 DMA 一致性。

```json
{"source":"pool","tp_type":"ctp","bonding_context":true,"priority":0}
```

先在 B 启动一个会话，出现 `LISTENING` 后在 A 运行只读探针。

```bash
# B
"$PY" -B -m onload_tests.lab_direct_owner --config "$DS_BASE" --direct-config "$DIRECT_BOND_B" --sessions 1
# A
"$PY" -B -m onload_tests.lab_direct_probe --config "$DS_BASE" --direct-config "$DIRECT_BOND_A" \
  --owner-id "$B_ID" --mode read --iterations 8
```

只在 A 返回 `VERIFIED`、B 返回 `DRAINED 1`、描述长度与段数为正、`direct_source_copy_bytes=0`、字节正确且释放完成后继续 Worker 组合测试。探针核对主存内容，Worker 还需核对 CUDA 输出和 attention。记录零长度 CQE 的个数及实际字节核对结果。有独立物理端口流量差分时才判断分流，缺证据保留 `physical_urma_verified=null`。对照组要固定拓扑、优先级、源池、布局和负载。若旧模式无法连接，记录功能差异，不计算时延加速比。

## 开发机回归

```bash
export HISPARSE_UMDK_INCLUDE_DIR="$URMA_INCLUDE"
bash onload_tests/lab_urma_check.sh
"$PY" -B -m unittest onload_tests.test_lab_bonding onload_tests.test_lab_pool_endpoint
```

开发机用 UMDK 头文件和进程内模拟 provider 验证开关两种构建、旧库互通限制、报文容量、异常释放、双向 TLS 原池读取、跨段和稳定期绑定复用。测试替身使用与现场样本相同的描述长度，无法证明真实设备的支持范围和传输性能。
