# BW28 读线程、提交线程和 JFC 的通知成本

## 哪个线程在等待

光站 BW25 的 2501 系统样本来自顺序读基线 A。四个完成队列轮询线程在约 2 秒内各发生约 4.8 万次自愿切换。全进程 BPF 汇总的普通私有 WAIT 中，221,183 次返回超时，397,968 次返回 EAGAIN。统计窗口不同，不能用它们相除。EAGAIN 只表示内核比较时值已经变化。仅凭进程合计，无法识别锁竞争、条件变量、完成队列、提交组屏障中哪一个是原因，更无法解释未采样的异步候选 B。B 的留出集耗时比为 0.722，CPU 比为 1.534，仍须保留 A。

从同一组输入开始，把工作拆成三处测量。下列设置只在初始化新进程或读线程组时读取。默认全为 0，保持原路径。每次只改变一个变量。

| 线程和调用点 | 开关 | 变化和限制 |
|---|---|---|
| 调用线程将任务交给 ds-row-reader，ReadLane::Submit → Work | DS_NATIVE_READ_LANE_NOTIFY=1 | 仍用原互斥锁和 8 项有界 FIFO。入队时若读线程处于休眠状态，通过 PollDoorbell 发布通知。仅消费者已声明 PARKED 才发 wake。提前通知保留一个许可，多次发布合并。消费者定时重新检查队列和关闭条件。背压仍用 space_ 条件变量。 |
| ds-row-reader 返回读取或释放结果，PostTicket → DirectJob::Run → LaneFuture::get | DS_NATIVE_READ_LANE_TICKET=1 | 用一次性结果对象替代 std::packaged_task 和 std::future。结果或异常先写入，随后发布 DONE。调用者只在需要阻塞时将 PENDING 改为 WAITING，发布者只在 WAITING 时唤醒。用返回值区分 wake 命中和返回 0。原 Post 接口仍保留。 |
| SQ 提交线程 DSReadPipeline → PipelineWorkers::TryRun | DS_NATIVE_READ_TEAM_JOIN=1 | 同一独占提交组内，所有 rank 用 acq_rel 递减计数，只有最后一个发布完成。调用线程只等待一次组完成条件，再读取所有结果并转发异常。启动、停机和派工的单线程握手不变。仅对 dedicated 生效，busy 回退及 ineligible 未使用此优化。需独立对照已有 TEAM_HANDSHAKE，跨 cluster 的原子竞争可能抵消收益。 |
| JFC 轮询线程 UrmaManager::PollJfcWait → PollControl::Rest | DS_URMA_POLL_IDLE_US=64 或 256 | 仅 DS_URMA_POLL_SPIN=2、非事件模式且本 UrmaManager 的 InflightEvents()==0 时，替换原定时等待的 1 µs。上限 1000 µs。存在登记的事件或链路由时，仍按原 1 µs 等待。普通 READ、WRITE、GatherWrite 以及稀疏 READ 在 post 后通知对应 JFC，停止时通知所有轮询线程。 |

每个 RowTicket 最多持有两个结果，分别对应读完成和提交释放后的完成。Wait、Retire、Ready、RetireReady 与 Drain 由同一 mutex_ 序列化，析构时等待尚未完成的结果。这保证同一结果同一时刻最多一个等待者。LaneFuture 不提供 shared_future 的多等待者语义。任务和调用者各自持有结果的引用，抛异常、调用者先销毁结果或发布后立即消费均不依赖对方栈帧。队列停止继续执行已接收任务。等待采用带期望值的 FUTEX_WAIT_PRIVATE，超时、EINTR、EAGAIN、提前或合并通知均须重新检查完成条件。读任务和结果的 100 ms、提交线程的 1 s 都只是单次等待上限。超时不会伪造 READ 成功、取消仍在进行的 DMA 或提前释放租约。

InflightEvents 是 Manager 内的事件表、预留槽和链路由的计数之和，不能替代逐 SQ 实际在途量。某个 JFC 为空而其它 JFC 仍有工作时可能完全看不到更长的等待。反之，查表时与新的 post 交错，靠发布通知唤醒。开关没有减少 CQE，也不改变事件失败、部分提交或数据可见性规则。

## 在两端怎样布置 CPU

先读取实际 CPU 允许集、NUMA、cluster 及物理核兄弟关系。发起 READ 的进程内，给调用线程、读线程、签发组、完成轮询分别预留不同的物理核。CPU 编号不可照搬上轮；在进程初始化时保留所有拟用核的允许集，逐线程绑定后核对实际 TID。若先用 taskset 将整个进程限制到一个核，会导致其余线程无法按配置绑定。

```sh
# 在 onload_tests/docs/compat/pd-snapshot 目录执行。变量由现场根据拓扑设定
python3 bw27_affinity.py --anchor "$CALLER_CPU" --node "$LOCAL_NODE" \
    --exclude "$POLL_AND_ISSUE_CORES" --widths 1,2,4
```

将 DS_NATIVE_READ_ASYNC_CPUS 设为 reader 列表，长度等于 DS_NATIVE_READ_ASYNC_THREADS。DS_NATIVE_READ_PIPELINE_CPUS 按 team 连续分组，长度等于 DS_NATIVE_READ_PIPELINE_TEAMS × DS_NATIVE_READ_SUBMITTERS。DS_URMA_POLL_CPUS 按 shard × rail_count + rail 顺序，长度等于 DS_NATIVE_READ_JFC_SHARDS × rail_count。先保持签发和轮询核、内存 NUMA、提交策略和读线程数不变，仅交换 reader 与调用者同 cluster 或同 NUMA 跨 cluster。再单独改变同一提交组的分布。核数不足记缺项，不缩减组数冒充等量对照。Client READ 改发起的 D 进程，Worker 代理 READ 的轮询与提交组设置在 A Worker 上。现场只运行 B089。

## 诊断和判据

1. 保留 BW26 同形状同步 A 和原异步 B。用相同 128 步轨迹复放，先确认 B 的原生读和原线程释放确实执行。单次只有一窗或走 Python 执行器的用例不用于判断读线程优化。单因素按基线、TICKET、NOTIFY，各自有收益再组合。固定 LANE_SPIN_US、LANE_BALANCE、OWNER_RETIRE、RETIRE_DEPTH 和活跃核数。
2. 在 A 与 B 各自复采短诊断窗。固定原 JFC 数和 spin_us，先对照 IDLE_US=0/256；若间歇冷启动 p99 变差，加测 64。只有 dedicated 占比足够时做 JOIN 对照。核对每个读批次的字节、WR、完成、租约、RPC、BIND、读后目标字节及空闲后第一笔耗时。加入连续读、1–5 ms 空隙后读、并发普通读写、部分 post 失败、关闭重启。停机必须可完成。读失败不进入 attention。
3. 诊断时打开 DS_NATIVE_READ_LANE_STATS=1、DS_URMA_POLL_STATS=1。核对提交组时另开 DS_NATIVE_READ_SCOPE=1 或已有 trace。保留 [URMA_POLL_CONFIG]、[URMA_POLL_PARK]、[URMA_POLL_TOTAL] 和 [URMA_NATIVE_READ_TEAM_POOL]。每个日志只含一个发起进程。采满至少两次快照，并覆盖活跃和空闲。下列命令验证开关和计数，不作性能验收。
4. 以同一计时窗按 TID 和调用栈交叉核对 BPF 的 WAIT、WAIT_BITSET、WAKE、WAKE_BITSET，按返回值统计超时、EAGAIN、唤醒 0/正数和已睡眠等待。用调度事件分开唤醒前等待与可运行排队。perf stat 同报 CPU ns/行、cycles/行、instructions/行、cache miss、切换、迁移；用 perf 调用栈、SPE 地址热点和 ftrace 验证等待对象或缓存行。若原子热点转移到 shared counter，分组评估同 cluster 与跨 cluster。只对齐 READ 与释放阶段，不把校验、入池、回收或空闲时间混入。多线程累计时间不能当墙钟。
5. 完成诊断后关掉采样和详细计数，用 ABBA/BAAB 交叉顺序加独立留出轨迹复测。先比读加释放、p99、进程 CPU ns/行和总 CPU 秒，核对每个线程的实际在核运行时间。若仅减少空闲超时而业务 CPU、p99 没有改善，保留为可选策略。应用原任务书阈值，记录负结果，不放宽 CPU 门槛。

```sh
# 从 SDK 的单腿结果读取 sdk.read_index_lane_* 或从本地回放读取 lane.*
python3 bw28_notify.py --lane-json "$LEG_JSON" --notify 0 --ticket 1
# 对照配置示例。只在确实启用了独占组并采到 TEAM_POOL 时传 --join
python3 bw28_notify.py --issuer-log "$ISSUER_LOG" --rails 1 --shards 4 --idle-us 256 --join 1
python3 -B -m unittest test_bw28_notify
```

| 计数 | 定义 |
|---|---|
| read_index_lane_jobs、retire_jobs | 入队总数和其中的原线程释放数。检查脚本要求每个读任务对应一个释放任务。 |
| 同前缀 notify_jobs、ticket_jobs、ticket_wakes | 前两项是使用该策略的任务数。第三项是发布结果时看到 WAITING 后尝试通知的计数，更新发生在发布和唤醒之后。每个 reader 的最后一笔可能计到下个窗口，短窗口差分按近似值使用。不能当作内核实际唤醒数。 |
| 同前缀 wakes、queue_ns、retire_queue_ns | 生产者观察到 sleeping_ 的次数、普通任务及释放任务从入队至出队的累计等待。wakes 不等于系统调用数。 |
| URMA_POLL_PARK | 每个发起进程的各 rail/shard 分开记录，stamp_ns 为单调时钟，thread_cpu_ns 为轮询线程累计 CPU。rests 包含无需系统调用的通知，idle_rests 和 idle_ns 仅含查表为零的休眠尝试及其墙钟。futex_waits、futex_timeouts、futex_again 是实际 WAIT 次数、超时次数和 EAGAIN 次数，idle_timeouts 是空闲超时子集。 |
| URMA_NATIVE_READ_TEAM_POOL | team_join 表示组策略，dedicated、busy、ineligible 记录执行方式。各调用线程可并发采样，取最大 calls 的快照，只用于确认生效及估计占比。 |

原始 PID、TID、栈和地址留在现场。检查脚本的输出含 TID，归档前按线程角色匿名化。快照覆盖的起止时间可能短于一次用例，严禁直接除以完整用例行数。

## 本地验证边界

```sh
# DS 是待测 DataSystem 源码根目录，先清除其它 DS_URMA_* 变量
g++ -std=c++17 -O2 -pthread -Wall -Wextra -Werror -I"$DS/src" bw28_notify.cpp -o /tmp/bw28-poll
/tmp/bw28-poll
g++ -std=c++17 -O1 -pthread -I"$DS/src" "$DS/tests/ut/common/rdma/native_read_executor_test.cpp" \
    -lgtest_main -lgtest -o /tmp/bw28-executor
for h in 0 1; do
    for j in 0 1; do
        DS_NATIVE_READ_TEAM_HANDSHAKE=$h DS_NATIVE_READ_TEAM_JOIN=$j \
            timeout 30 /tmp/bw28-executor --gtest_repeat=3
    done
done
```

本地 B089 和主线的 11 个 C++ 用例分别通过四种组合、每种三次。覆盖多生产者、队列容量、异常、完成后再次读取、提前丢弃、析构后获取已提交结果、提交组竞争退回及跨组执行。两版 bw26_replay 的 128 步组合运行各验证 12,628,619,264 B，分别发布 8192 个读及释放结果，其中 982、970 次在发布时观察到等待者。其余直接发布。共享内存替换了 URMA，GPU 操作按事件模拟。

纯 CPU 对照执行 PollControl::Rest，每腿约 120 ms，无设备流量。B089 空闲时两腿基线 WAIT 2146/2161 次，256 µs 时 384/367 次；指定有在途时四腿均为 1993–2075 次。主线空闲基线 2052/2099 次，改后 375/372 次，有在途四腿为 2087–2156 次。该实验只验证等待策略及计数，实际空闲比例、新 post 的唤醒成本及业务性能须在现场测量。
