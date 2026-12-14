# staged 冷页直接填充 CUDA-pinned 缓存

A 是消费端，B 是完整 KV 页的 owner。两个 DataSystem RH2D 分支提供相同的 SDK 契约。共享算子增加一种可选的 staged 填充方式：B 把完整的不可变分片写入 A 已向 CUDA 和 URMA 注册的主存槽，A 就地校验，再从该槽选行 H2D。热槽命中、前缀发布、持久化和尾页写回沿用原接口。vLLM、SGLang 使用现有 DataSystem 客户端配置即可启用。

## 哪一次复制来自哪里

| 路径 | A 上的缓冲区和数据移动 |
|---|---|
| 引入跨步 pinned 缓存前 | SDK 通过 get_read_only_buffers 拿到 Buffer，immutable_data 导出只读 memoryview，在视图上校验。原 sparse gather 的 staging 可将**选中跨度**打包到 pinned 主存；mapped 路径可映射已有主存。具体 worker 部署仍可能包含其他拷贝。[早期读路径](https://github.com/bitianyuan123/onload_tests/blob/87d4119/hisparse_onload/bridge.py) |
| 新增跨步缓存的默认实现 copy | 命中已就绪页直接 H2D；第一个未准入冷读通常走普通 SDK GET。准入和成功预取时 HostPageCache._copy 把**完整源分片**从 SDK 视图复制到自有 slab。这个额外整页 memcpy 随共享仓 ee57941 引入。[引入缓存的提交](https://github.com/bitianyuan123/onload_tests/commit/ee579418e48f30b82803694d7712eb61f9259b3a) |
| 新的 dualreg 填充 | 同一准入策略决定是否填。需要填时先留槽，B 从已授权的 owner 读租约经 URMA WRITE 写槽；确认对 CPU 可见后，SDK 在槽内做 SHA-256，当前需求可立即持槽 H2D。随后命中沿用同一个 pinned 槽。未准入或无法容纳的需求仍可走普通 GET；需求填槽失败时向调用方报告。预取遇到已排空的失败时丢弃该页并计数，完成不明时隔离注册区。 |

B089 的 UrmaManager 管理注册段，OS transport 的 TriggerRemotePipelineRH2D 能定位接收段，PipelineRH2DQueueConsumer 按 worker fd 映射并调用 cudaHostRegister。较新版本还可由 ShmMmapTableEntry 在映射生命周期内按片锁页。该机制服务 worker SHM 和 chunk 流水，普通 KVClient 读租约返回的是 SDK 所选的视图。跨请求或跨步持有一个指定槽还需要明确槽的所有者、位置、整页版本、远端完成、首次 H2D 和淘汰时机。本实现采用客户端所有的 slab，并复用已有认证 transport 和 B 端已注册的源范围；现场可以继续使用原 worker 可执行文件。[B089 客户端注册代码](https://github.com/bitianyuan123/yuanrong-datasystem/blob/109b09233/src/datasystem/common/os_transport_pipeline/pipeline_notify_queue.cpp) · [较新版 CUDA 锁页代码](https://github.com/bitianyuan123/yuanrong-datasystem/blob/81bee2c2a/src/datasystem/client/mmap_manager/shm_mmap_table_entry.cpp)

## 生命周期与代码边界

```mermaid
sequenceDiagram
    participant F as 框架与缓存 A
    participant S as DataSystem SDK A
    participant B as 认证 owner 服务 B
    participant G as GPU 消费流 A
    F->>S: 注册独占 CUDA-pinned slab
    S-->>F: 每个不同 URMA context 持有长期 MR
    F->>F: 根据 HBM miss 及准入保留空槽
    F->>S: read_into_host_cache(ref, registration, offset)
    S->>B: 申请不可变源及本次槽授权
    B->>F: 经认证会话领取该范围的一次性凭据
    B->>F: 一条或多条连接 WRITE 到同一分片内
    B-->>S: CQE 收割且远端写已排空
    S->>S: 本地可见性操作、槽内 SHA-256
    S-->>F: 完整可见字节数
    F->>G: 从该 pinned 槽按布局 H2D
    G-->>F: 消费流 event 完成后可归还读租约
    F->>S: 全部填充和消费者退出后撤销 MR
```

| 模块 | 接口与保证 |
|---|---|
| 框架与共享缓存 | open_store 接受 host_cache.fill_path。省略或 copy 为既有路径；dualreg 适用于 staged。会话独占一个按系统页对齐的长期注册区，逻辑容量限制可分配槽的字节。stats 分别报告 capacity_bytes、registered_capacity_bytes、backing_allocation_bytes；allocator、worker 副本与 SDK 窗口由同一 A 主机预算承担。页大小与系统页大小可以不同。 |
| DataSystem SDK | register_host_cache(slab) 返回有 capacity_bytes、stats()、close() 的 registration。read_into_host_cache(ref, registration, offset) 要求相同 SDK 会话、合法请求域或已声明 snapshot、完整且不重叠的分片区间，并计入 read window。只在 provider 终态可见且槽内摘要匹配时返回完整字节数。两版使用同一接口。[现场版](https://github.com/bitianyuan123/yuanrong-datasystem/commit/109b09233aadd4e96ece98233bae9e485c90aaf7) · [较新版](https://github.com/bitianyuan123/yuanrong-datasystem/commit/81bee2c2a1d433999a5ea138567b9c73e1248cc1) |
| A 端注册与 B 端写 | MultiRailProvider.register_host_cache 复用连接、WR 队深和 CQE 聚合。NativeHostCacheExporter 为所选连接注册同一块已锁页的主存，同一 URMA context 的多条连接共用一个 MR；NativeHostSlotRegistrar 在 B 侧核对源/槽身份和边界后把精确 slice 绑定到现有 WRITE 队列。B 端可借用真实已注册源或注册本次已授权的源视图。原生注册、导入与撤销位于 hisparse_urma_writes；站点提供认证 RPC、连接上下文、独占队列、平台可见性和设备拓扑。 |
| 不确定完成与回收 | 并发 fill 不得区间重叠。已知排空的短写、错摘要均不发布。远端提交/完成/撤权无法确认时隔离注册区，保留槽、源租约和 SDK 窗口；异步预取的未知终态在后续 demand、wait 或 close 上可见。已有 H2D 持槽期间不能注销；等待消费流终态并释放租约后再关闭。 |

现场 B089 的 liburma 注册参数要求有 WRITE 权限的段同时具有 READ 权限。只有同一认证会话的可信 B owner 服务可取得导入所需的整段凭证。租户只交付逻辑 ref 和单次授权，不接触原生段描述符；B 服务及 C 绑定按次限制 offset/size。平台必须证明源写完成后 A CPU 和随后的 GPU DMA 能看见新数据。已确认 DMA-coherent 主机可使用所附 acquire fence；非一致硬件需要站点提供正确的缓存维护。单纯收到了 CQE 并不足以发布缓存页。[A/B 原生适配、构建和现场接线](rh2d-provider-field.md)

## 使用和取证

在启用既有认证 registered transport 的 DataSystem 配置上设 rh2d_mode 为 staged，给 host_cache 配置 fill_path。以下仅为增量字段；local、owner、namespace、window_bytes、rh2d_provider 和 rh2d_multirail 仍取部署配置。

```json
{
  "rh2d_mode": "staged",
  "host_cache": {
    "capacity_bytes": 67108864,
    "admission_hits": 2,
    "group_lookahead": true,
    "fill_path": "dualreg"
  }
}
```

一次准入时，首次 demand 即可从新填的槽 H2D。二次准入时，第一次 GET 可能已在 A worker 留下副本，第二次普通 copy 可能只需在 A 取页，而 dualreg 会再向 B 请求整页。后者即使减少 A 的 memcpy，仍可能增加链路压力或尾延迟。拆开看 B→A 字节、A/B CPU、A worker 命中和后续热页复用。现实现仍对 A 的完整页计算摘要；SHA-256 读带宽、B 的源注册/导入、控制 RPC、CQ 唤醒和 H2D 小跨度提交都可能成为剩余成本。

本机分别用两个版本的真实 worker 组成 loopback 集群，B 端使用真实 SDK 源租约，以受控 CPU 写模拟 URMA。每臂 3 请求 × 12 步 × 2 层，校验 72 个结果、18,432 个选中字节；两版、两条路径的输出摘要一致，均命中 48 次。A 的 SDK 整页读取从 24 次降至 12 次，SDK 物化从 12,288 B 降至 6,144 B；进程内**准入整页复制从 6,144 B 降至 0**，对应 6,144 B 改由 B 模拟 WRITE 填入。所有槽和已知窗口正常释放。该测试度量调用与字节归属，真实 CPU 用量、DMA 一致性和 p99 由现场验证。[复现入口及脱敏记录](results/cpu-replay/staged-dualreg.json) · [测试矩阵、命令、现场性能优化 prompt](staged-dualreg-field.md)

两套 SDK 各运行共享回归 292 项，各通过 288 项、跳过 4 项 CUDA 设备测试。SDK 自测 B089 38 项、较新版 37 项均通过。两版也分别通过 SGLang 的 29 项 CPU 回归和 vLLM 的 14 项回归，vLLM 另有 1 项设备测试跳过。原生库使用 B089 头文件和真实 AArch64 liburma 完成 Armv9-A 交叉链接。另以模拟 liburma 在 QEMU 上执行相同目标架构的注册、WR/CQE、可见性屏障和回收自测。[原生 ABI 复现命令](rh2d-provider-field.md)
