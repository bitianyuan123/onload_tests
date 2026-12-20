# 本机共享内存命中时，Get 在等什么

[有界读租约实现与本机对照](lab-lease.md) · [现场任务](lab-staged-field.md)

[原始 Lab 口径](lab-rpc.md) · [逐次取样](lab-get-wait.csv) · [当轮 BPF 摘要](lab-staged-events.json) · [独立轮次的 futex 用户栈与复测工具](lab-wait-tool.md) · [RH2D 的缓存边界](lab-rh2d-cache.md)

共享内存复用的是映射。每次向 A 的独立 Worker **重新申请**一组只读缓冲区，仍要获得当前对象位置和可用引用。普通 ZMQ 模式的同步 Get 会等接收线程把响应交给对应的请求队列。独立复测抓到了这个用户栈。对已经持有且身份匹配的不可变页，继续借用同一份有效租约可以绕开这次等待。

## 从两组不同的 3 ms 说起

- 原 Lab HS-089 的本机组诊断值 `dispatch − Worker = 3.011 ms` 是每步 14 次的累计均值，每批约 215 µs。仅凭这个差值无法推断任一单批耗时。
- 开发机另一次 B089 诊断回放确实有**单次** SDK 超过 3 ms。x86_64 云虚机，两端 Worker 同机，C4 合成输入固定第二步 108 个 miss，每步 28 页，每页 37,440 B。`lab_staged --arm lab-pairs --placement local --sequence second --warmup 2 --iterations 280 --diagnose`，整页每批 2 键。以下只解释这轮记录，现场 Arm、URMA 和 GPU 要分别复测。

同一进程串行读共 3,948 批，包含预热。按调用顺序对齐回放读事件与原生 `DS_KV_CLIENT_GET`，再用唯一 trace ID 关联 A 的 `DS_POSIX_GET` 和 INFO。逐项核对 2 键、74,880 B、单次 `GetReadOnlyBuffers`、成功返回，客户端与 A 的次序一致。3,948 个 trace 都记录了 `remoteObjects: 0` 和两次 `AddShmUnit`。这一组无需从 B 取数据。SDK 超过 3 ms 共 248 次，A 的 access 计时最大 1,999 µs。

BPF 覆盖的约 3.52 s 内，完整落在窗口内的 1,260 批中有 93 批超过 3 ms。93 批的 A access 均值 527 µs，最大 962 µs。SDK 减 A access 的均值约 3,178 µs。该差值还包含原生绑定、请求和响应两侧处理，不能当作单向 IPC 时间。

### 同一批次的计时边界

`index0=480` 是从 0 开始的第 34 步、第 4 批，包含预热。SDK 墙钟 4,630,860 ns，调用线程 CPU 526,582 ns。绑定耗时 4,597,850 ns，原生客户端 access 4,502 µs，ZMQ 端到端 4,147 µs，A 的 access 611 µs，Worker 的本机处理日志 411 µs。各口径存在嵌套。

该 SDK 区间内，同一调用线程有一次 4,100,621 ns 的 futex 系统调用，离核运行间隔 4,078,701 ns，其中阻塞 4,077,111 ns、被唤醒后等待调度 1,590 ns。时间高度重叠，不能累加。这轮 BPF 未采用户栈，无法追认原始样本所等的具体条件变量。后续[带栈复测](lab-wait-tool.md)在独立请求上确认了 Get 等待回包的路径。

### 原生 ZMQ 分段

B089 [RecordRpcLatencyMetrics](https://github.com/bitianyuan123/yuanrong-datasystem/blob/0d7f0353c8870fad21423f55273389f60b22f1d4/src/datasystem/common/rpc/zmq/zmq_constants.h#L240) 的 `[ZMQ_RPC_FRAMEWORK_SLOW] trace_id=…` 总结行可按 trace 连接。下表单位为 µs。93 个慢样本各有一条总结。其余 1,167 批仅 201 批有该行，日志按框架耗时筛选，不能用已打印的行直接计算整体 p99。

| CSV 字段 | 时间边界 | 样本 480 | 93 批均值 | ≥1 ms 批数 |
|---|---|---:|---:|---:|
| client_req_framework_us | CLIENT_START → CLIENT_SEND | 107 | 136.63 | 0 |
| server_req_queue_us | SERVER_RECV → SERVER_EXEC_START | 100 | 74.29 | 0 |
| server_exec_us | SERVER_EXEC_START → SERVER_EXEC_END | 610 | 500.34 | 0 |
| server_rsp_queue_us | SERVER_EXEC_END → SERVER_SEND | 244 | 694.10 | 28 |
| network_residual_us | 客户端收发间隔减服务端收发间隔，下限 0 | 3,022 | 1,772.65 | 69 |
| client_rsp_framework_us | CLIENT_RECV → CLIENT_END | 62 | 77.34 | 0 |
| e2e_us | CLIENT_START → CLIENT_END | 4,147 | 3,257.96 | 见 CSV |

六段加和与 e2e 有微秒取整差。`remote_processing_us` 已含服务端及两端收发间的余量，`framework_us` 为 e2e 减 server_exec。`server_exec_us` 是 RPC 框架标记的执行区间，与 Worker access、业务线程池区间并非严格相同。

按每批最大段统计，68 批为收发余量，24 批为服务端响应排队，1 批为服务端执行。6 批的前两项均达到 1 ms。**本机的 network_residual_us 包含两个方向的 IPC、接收分发和打点之间的调度空隙**，不能据此推出线速、物理网络时延或 URMA 使用情况。调用线程醒得快也不能排除接收线程长时间未获调度。

### 用相邻同输入批次交叉核对方向

在同一窗口选批次位置相同、键摘要一致、SDK ≤3 ms、序号差最小的样本配对，相同距离取较早者。93 个对照各不重复，配对开始时间相距不到 45 ms。记 `Cs/Ce` 为 SDK 单调时钟起止，`Ws` 为 A 的 `worker_oc_service_get_impl.cpp:427` 日志时间，`We` 为 A 的 access 行时间。`Δ` 为慢批减对照，先在各自时钟内相减，假定短期内无时钟跳变。

| 相对增量 | 公式 | 93 对均值 µs | 480 与 494 的差 µs |
|---|---|---:|---:|
| 到 A 入口前 | ΔWs − ΔCs | 1,353.14 | 2,776.125 |
| A 入口至 access 日志 | ΔWe − ΔWs | 8.62 | 133.000 |
| access 日志至 SDK 返回 | ΔCe − ΔWe | 592.68 | 127.350 |
| SDK 总差 | ΔCe − ΔCs | 1,954.45 | 3,036.475 |

65 对入口前增量大于返回段，另 28 对相反。日志边界会受异步处理影响，允许负增量。表中只用于选择下一次打点位置，不能与 ZMQ 六段叠加。CSV 的 `worker_dispatch_proxy_us` 为 Worker 同文件 427 到 494 行的间隔，含请求初始化。`worker_local_us` 来自 `Local processing done`，可能已包含同步返回动作。原始日志仅在本机保留，脱敏 CSV 只含序号和时长。回放事件文件 SHA-256 为 `eae3da30b2dc290c1bd2dad380d5f06bcb2983a29b715b276a29ddae795f4f77`。

## 共享内存引用与等待路径

以下定位基于 DataSystem B089 `0d7f0353c`。C++ 文件相对 `src/datasystem/`，Python 文件相对 `python/yr/datasystem/`。仅覆盖普通整页 Get，packed 区间读取另见[协议分支](lab-rpc.md)。

```text
_ReadPool.reserve → _fetch_batch → _load_read_batch
  KVClient.get_read_only_buffers → GetReadOnlyBuffers
    ObjectClientImpl::Get → GetBuffersFromWorker → ClientWorkerRemoteApi::Get
      WorkerOCService_ZmqStub::Get → Write → Read → ReceivePayload
         ├─ A.Worker Get → ProcessGetObjectRequest → TryGetObjectFromLocal
         │   → UpdateAfterLocalGet → ReturnToClient → ConstructResponse
         │   → SetShmObjectInfoPb + AddShmUnit
         └─ 客户端接收线程 → MsgQueMgr::SendMsg → cvEmpty_.notify_all
    ProcessGetResponse → GetObjectBuffers → SetShmObjectBuffer → MmapShmUnit
  StateValueBuffer → _verified_buffer → ReadLease → 数据使用完成 → release
```

1. `hisparse.py:622–715,1949–2000` 按 ObjectRef 合并仍在借读的对象，新增引用先预留窗口，再按 `_NATIVE_GET_LIMIT=10000` 分批。等待已有读的 `group.ready.result()` 在 Python 层。`kv_client.py:735` 的 `timeout_ms=0` 控制缺键订阅等待，RPC 仍有独立截止时间。
2. `pybind_api/pybind_register_kv.cpp:502` 在 `client.Get` 周围释放 GIL，返回后重获 GIL 并构造 Python 结果。`client/object_cache/object_client_impl.cpp:3006,3256,3355` 经 `client_worker_api/client_worker_remote_api.cpp:508,557` 派发。独立进程的本机 A 也使用此 RemoteApi，通常复用连接。普通 Get 的传输标签不能独立证明 A 是否返回了共享映射或 B 是否用了 URMA。
3. 普通 ZMQ 请求线程在 `common/rpc/zmq/zmq_unary_client_impl.h` 的 `ReadImpl → ReadAll → RecvConnReply`，经 `zmq_msg_queue.h` 的 `MsgQueRef::ClientReceiveMsg → MsgQue::ReceiveMsg`，进入 `common/util/queue/queue.h` 的 `Queue::Recv → Poll → cvEmpty_.wait_for`。等待条件为本请求队列非空。`zmq_stub_conn.cpp:235–263,1504–1531` 的 `ZmqFrontend::ZmqSocketToBackend` 或 `SockConnEntry::FrontendToBackend` 按队列 ID 投递，`Send/Put` 通知等待者。超时、响应体和错误路径须分开看。
4. `worker/object_cache/service/worker_oc_service_get_impl.cpp:410,475,650,724` 与 `worker/object_cache/worker_request_manager.cpp:149,319,428,466,534,614` 负责查本机对象、登记共享引用并返回 `store_fd/mmap_size/offset/shm_id/data_size`。`object_client_impl.cpp:3175` 和 `client/mmap_manager.cpp:50` 可复用该 fd 的映射。映射缺失时要取 fd 并同步，客户端也要记引用。`_verified_buffer` 的 `immutable_data(with_latch=False)` 与 SHA 校验发生在上述 SDK 计时之后。
5. 最后一个借用者退出时，`_ReadPool._drop` 删除条目，释放视图和窗口并放开原生 buffer。`common/object_cache/buffer.cpp:168` 的 `Buffer::Release` 经 `ObjectClientImpl::DecreaseReferenceCnt / DecreaseReferenceCntImpl`（2353、2383）转异步释放。最后一个本地引用且连接版本有效时才需通知 A。`ClientWorkerRemoteApi::DecreaseShmRef`（783）可走共享队列或 `DecreaseWorkerRef` RPC。共享队列的显式 futex 重试间隔是 **3 秒**。必须依据释放线程的栈判断，不能把它解释成 Get 的固定 3 ms 延迟。

`LogicalRef`、`Page.users` 或已映射的 fd 都不能独立保证物理字节仍可读。跨步保留需要持有有效 ReadLease 和对应预算。先扣除本次未命中读取的峰值，再保留可复用的只读页。租约在途时禁止强制释放，完成未知时隔离，尾页换代、失效或关闭后停止新借用，等待最后一个使用者退出。全命中可跳过 Get，部分命中只合批读取缺项。

## 现场如何排除其他等待

| 用户栈或观测 | 判断与下一步 |
|---|---|
| `RecvConnReply → Poll → cvEmpty_` | 等待对应回包。按 trace 拆两端，结合发送、接收线程的 wakeup 和 switch 区分排队与调度 |
| `Offer/Put → cvFull_` | 入队背压，核对队列深度、消费线程和批宽 |
| `MmapShmUnit`、`fdTransferMutex_` | 对比首次新 fd、同 fd 新对象与重复对象，分离 fd 传递和映射 |
| `take_gil`、Python `Future.result` | 区分绑定返回后的 GIL 竞争和 SDK 外合并在途读 |
| Worker 本地查找、对象锁、线程池 | 用 A 的 TID 和 trace 区分，客户端等待时长本身不能归因到对象锁 |
| `DecreaseShmRef` 或 `DecreaseWorkerRef` | 查释放线程、待处理引用与窗口占用，检查是否间接挤占 Get 资源 |

B089 的客户端可通过 `DATASYSTEM_CLIENT_CONFIG_PATH` 指定独立配置，`DATASYSTEM_CLIENT_LOG_DIR` 指向受控日志目录。诊断轮可将 `--client_slow_log_process_slower_than=1000`、`--client_slow_log_rpc_slower_than=1000` 写入客户端配置，Worker 对应 `--slow_log_process_slower_than`、`--slow_log_rpc_slower_than`。原生默认分别为 2,000 和 5,000 µs。ZMQ 的框架日志用独立的 1 ms 阈值，低于该阈值的完整记录需核对 VLOG(1) 或 `enable_perf_trace_log` 生效情况。先验证实际产出的日志和分母，普通无探针轮决定是否采纳优化。

有条件时读取 `CLIENT_GET_BUFFERS_FROM_WORKER_RPC`、`CLIENT_GET_BUFFERS_FROM_WORKER_PROCESS_RESPONSE`、`CLIENT_LOOK_UP_MMAP_FD`、`CLIENT_DECREASE_MEM_REF`，以及 `WORKER_GET_THREADPOOL_QUEUE_LATENCY`、`WORKER_GET_THREADPOOL_EXEC_LATENCY` 与 ZMQ 收发直方图。服务端和客户端指标覆盖范围不同。

B089 还可单独对照 `KVClient(enable_exclusive_connection=True)`。仅在版本支持、同机共享内存与 UDS 可用、非 BRPC 且 Worker 余量允许时小规模测试。核对实际协商和 `ReceiveMsgFramesV2` 直收路径，旧 Worker 可能禁用该选项。它能减少客户端转发层数，仍需 Worker 返回。不要和租约缓存同时改变。

主线 `adc5e5569` 的 `pybind_register_kv.cpp:548` 和 `object_client_impl.cpp:3811,6290,6377,5691` 仍有 Get、共享引用和释放路径，`client_worker_remote_api.cpp:61,576` 则通过 `brpcSession_->stub`。该版本使用 `common/rpc/brpc_perf_trace.h` 的 `BRPC_RPC_FRAMEWORK_SLOW`。应重新抓取实际用户栈和分段，不能套用 B089 的 ZMQ 条件变量、独占连接参数或时延分布。
