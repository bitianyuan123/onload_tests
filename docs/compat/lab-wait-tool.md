# 本机 Get 的等待点与独占连接对照

[有界读租约实现与本机对照](lab-lease.md) · [现场任务](lab-staged-field.md)

## B089 回环结果

本次在开发机 x86_64 虚拟机的两个真实 B089 Worker 上，用本地已有对象的 `local/lab-pairs` 回放。独立 perf 诊断轮仅采主线程，DWARF 用户栈 16,384 B，首末 tracepoint 相隔 1.497 s。5,759 个事件中 2,879 对完整，末尾 1 个未完成的 enter 单列。未见 perf 丢失记录。下表只取首末事件之间完整覆盖、非预热、同一线程的 SDK 读。时间单位为 ms。

| 样本 | 调用数 | SDK 总时间 | 其中 Get 回包等待 | 等待占比 | SDK 中位数 | 线程 CPU 中位数 | Get 等待中位数 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 全部完整读 | 535 | 982.242 | 708.086 | 72.09% | 1.617 | 0.445 | 1.119 |
| 单次 SDK 超过 3 ms | 29 | 107.862 | 89.938 | 83.38% | 3.365 | 0.503 | 2.851 |

535 次均出现 `GetReqPb` 和 `RecvConnReply` 位于同一帧的成功等待，其中单个 futex 超过 3 ms 的有 11 次。例子来自回放序号 89，某批 SDK 6.941 ms，线程 CPU 0.574 ms，等待 6.308 ms。对应的用户态调用栈可简化为下图。

```text
ObjectClientImpl::GetBuffersFromWorker
  ClientWorkerRemoteApi::Get
    WorkerOCService_ZmqStub::Get
      ClientUnaryWriterReaderImpl<GetReqPb,GetRspPb>::RecvConnReply
        MsgQueRef::ClientReceiveMsg
          MsgQue::ReceiveMsg
            Queue::Recv / Poll
              std::condition_variable::wait_for
                pthread_cond_clockwait
                  FUTEX_WAIT_BITSET_PRIVATE  op=137  ret=0
```

**该调用在等待客户端接收队列中的 Get 回包。** 共享内存可免去整页通过控制通道复制，但本次 SDK 仍逐批发起 Get，需等 Worker 和客户端接收线程交付对象访问结果。这个栈支持先复用合法存活的读租约、限制驻留预算，并把未命中页合批。它无法区分 Worker 队列、读锁、IPC、客户端分发及调度分别用了多久。syscall 时长涵盖进入内核至返回的整个区间，包括可能的抢占和唤醒后排队。它包含在 SDK 墙钟时间内。不把本轮新采到的栈套到旧的 4.631 ms 样本，不将 VM 的绝对值或等待比例外推到现场。

本轮脱敏核验标识为 perf 文件 SHA-256 `e8421d4bc0ec023e9db46ad913ba333f2a89facf07ec6b298c3f570806b3823e`，客户端日志 SHA-256 `ea782913f1fb6c378523ec26f3f6b9164dc0fd14a0f1c5a74012467def354be5`。原始材料只在本机保留。

## 在现场复核

用 [现场任务](lab-staged-field.md) 中的 `--diagnose` 回放。仅附着自己启动且获授权的测试进程。检查本机 perf 是否提供 `syscalls:sys_enter_futex` 与 `syscalls:sys_exit_futex`、DWARF 用户栈和匹配的调试符号。使用 tracepoint 名字和单调时钟，无需为 Arm64 复用 x86_64 的 syscall 编号。仅在回放已进入稳态后启动，脚本退出前确保进程仍活着。以下在同一 Bash 会话执行，`PID` 为后台启动的回放进程，`CLIENT_DIR` 指向该次 `lab_staged --out`。另选新目录复测。

```bash
umask 077
export DEBUGINFOD_URLS=""
: "${PY:?}" "${PID:?}" "${PRIVATE:?}" "${CLIENT_DIR:?}"
"$PY" -B -m onload_tests.lab_wait capture --pid "$PID" --duration 1.5 \
  --stack-bytes 16384 --out "$PRIVATE/futex"
wait "$PID"
"$PY" -B -m onload_tests.lab_wait analyze --capture "$PRIVATE/futex" \
  --client "$CLIENT_DIR/client.jsonl" --out "$PRIVATE/wait-review"
```

- `capture` 默认只采主线程，`--all-threads` 另采已有后台线程，禁止继承至子进程。仅在 enter 采栈。一次上限 256 MiB，按负载缩短窗口或减至 8 KiB 栈。原始数据含用户栈内存、符号路径及地址，**不得外传或放入文本归档**。分析期间保持同版库和符号在原位置。perf 的 DWARF 展开可能明显扰动时延，验收性能另用无采样配对。
- `analyze` 核对录制摘要、样本数、PID、回放摘要与日志完整性。按 TID 配对 enter 和 exit。只在整个 syscall 落入同线程 SDK 读窗口时关联。后台线程、预热、增量写基页读、窗口外和跨边界分别计数。首尾残缺调用单列。若 PID 命名空间不同、无可用栈、丢样、无完整读或返回码非零，检查原因后另开新轮。缓存全命中若没有 SDK 读，直接核对回放读计数，此工具不能给出栈证据。
- `summary.json` 中的 `complete_reads`、`over_3ms_reads` 采用同一批完整调用。`get_reply_ns` 只统计同一符号含 `GetReqPb` 与 `RecvConnReply` 的 WAIT/WAIT_BITSET，且返回 0。该规则只直接覆盖已知整页 Get 路径。其他实现或区间 RPC 应检查 `top_read_stacks` 和 `futex.txt`。零归因可能来自符号缺失、栈短或不同接口。不能据此排除等待。`by_window` 和 `examples` 还包括采样边缘已完整配对的 syscall。WAKE、EAGAIN、超时都单独核对；EAGAIN 不能按阻塞时间解读。
- 重跑空句柄、借读合批、热租约复用和同预算选区缓存。若 Get 回包时间仍高，按 [Worker 分段](lab-rpc.md) 和 [BPF 调度](lab-profile.md) 对应队列及回执，按 IPC 与线程阶段分别验证。保留匿名栈、分母、丢样及置信边界。不要叠加不同采样轮次的耗时。

## 独占连接把主要等待转到 socket 读取

同一开发机另做独占 UDS（Unix 域套接字）回放。第一次在 725 次完整 SDK 读中只看到 3 次 futex WAKE，没有看到 futex WAIT。该次 futex 分析返回 `INCOMPLETE`，因为缺少等待栈。**仅靠这一次采样无法得出客户端不再阻塞的结论。**

B089 的 `src/datasystem/common/rpc/zmq/zmq_unary_client_impl.h` 内，`RecvConnReply` 在独占连接上改由当前线程读取响应。按 `zmq_msg_decoder.cpp` 和 `unix_sock_fd.cpp` 追到 `recv()` 后，第二次回放选择 `syscalls:sys_enter_recvfrom` 和 `syscalls:sys_exit_recvfrom`。本机栈如下。

```text
ClientUnaryWriterReaderImpl<GetReqPb,GetRspPb>::RecvConnReply
  ZmqMsgDecoder::ReceiveMsgFramesV2
    GetMessage / Decode / DecodeHdrLen
      UnixSockFd::RecvProtobuf<MultiMsgHdrPb>
        Recv32 / Recv / RecvWithTimeout
          recv
            recvfrom    ret=4
```

这次共捕获 8,531 个事件，首个 exit 缺少 enter，剩余 4,265 对完整。在首末事件之间完整覆盖 709 次 SDK 读。下面只统计这些完整窗口。

| 观测 | 数值 |
|---|---:|
| SDK 时间合计、中位数、墙钟超过 3 ms 次数 | 835.003 ms、1.155 ms、0/709 |
| 主线程 CPU 中位数 | 0.484 ms |
| 同 Get 回包栈成功返回的 recvfrom | 4,254 次，709 批每批 6 次，共 343,458 B |
| 每批各次读取返回的字节数 | 4、9、15、309、138 至 140、8 |
| recvfrom 合计、每批合计的中位数 | 428.677 ms、0.634 ms，占 SDK 时间 51.34% |
| 首次 4 B 头长接收合计、中位数 | 404.751 ms、0.600 ms，占 recvfrom 时间 94.42% |

4 B 是响应帧的头长度。主要耗时发生在等待响应到达初期，不能据此认为 4 B 的内存搬移耗时 0.6 ms。控制响应和共享内存中的整页对象负载分别统计。其余 5 次接收合计约 23.927 ms，占 SDK 时间约 2.87%。在这组数据里，优先研究减少 Get 往返、首帧准备时间和在途等待，再决定是否合并其余接收。多次接收是该版实现和本次负载的观测结果，不是协议常数。两个诊断轮的采样开销和时窗不同，不用于计算独占模式净收益。

独占连接 recvfrom 轮的 perf SHA-256 为 `4327f72e7f5cd29b021906acaca7344095211ff31892ee1804dfac3b1c3e595c`，客户端日志为 `d5518c01e05e7d1848f6eb198bc3c43f5b3670c993882f6b13b2949fcd5f9464`。同轮的 `get_recv_call_histogram` 汇总每个完整 SDK 读包含多少次符合 Get 回包特征的成功接收。`first_recv32_ns` 只累计每批首次成功接收恰好 4 B、且同时命中 `Recv32` 和 `DecodeHdrLen` 的栈。

在现场重新启动独立诊断轮，确认新 PID 和日志目录并采用下列命令。

```bash
"$PY" -B -m onload_tests.lab_wait capture --pid "$PID" --duration 1.5 --stack-bytes 16384 \
  --syscall recvfrom --out "$PRIVATE/recvfrom"
wait "$PID"
"$PY" -B -m onload_tests.lab_wait analyze --capture "$PRIVATE/recvfrom" \
  --client "$CLIENT_DIR/client.jsonl" --out "$PRIVATE/recv-review"
```

`--syscall` 每次只选择一个名字，默认 futex。其他 ABI 或构建先看 `perf list`，再按实际实现单独测试 poll、ppoll、recvfrom、recvmsg、read、readv 等。`analyze` 从捕获摘要选取名称。非 futex 模式的 `wait_ns` 表示该 syscall 的进入至返回时间，包含操作本身、等待和被抢占时间。返回正值且含同一 Get 回包栈才归入 `get_reply_ns`。poll 返回的就绪数不计入字节，超时、EOF 和负错误码也不计为成功接收。不要将不同采样轮相加。
