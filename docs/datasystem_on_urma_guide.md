# datasystem on urma 双机使用指南（188 / 189）

> 本文档面向无上下文的后续 agent，按顺序读完即可恢复全部工作状态。
> 最后更新：2026-12-10。配套记忆：`project_datasystem_deployment.md`、`project_machines.md`。

## 1. 环境拓扑

| 机器 | IP | 角色 | GPU | 说明 |
|---|---|---|---|---|
| 189（本机） | 141.61.91.189 | master | 无（无 NVIDIA 驱动） | k8s master；源码、构建、etcd 均在此 |
| 188 | 141.61.91.188 | worker1 | RTX 4090D 24GB（驱动 570.144，CUDA 12.8 于 /usr/local/cuda） | GPU 节点 |

- 两台机器 root SSH 免密互通，`/home/bty/onload` 两边保持一致。
- 严禁停止本机的 `/root/dns_proxy.py`、`/root/sni_proxy.py` 服务。
- 外网代理：`141.3.130.103:3128`；git 大仓下载走本机 sni 直连（`git -c http.proxy=`）。
- 189 上另有一个 k8s etcd（127.0.0.1:2379），**datasystem 不用它**。

## 2. 源码 / commit / 补丁

- 仓库：`/home/bty/onload/source-code/yuanrong-datasystem`
- **commit：`abbfde3b6`（v0.0.8，= `5a383b7cc~1`），严禁随意升级。**
  - 原因：HEAD 需要本机 liburma 25.12.0-B089 没有的 4 个 urma 符号（`urma_get_rjetty/put_rjetty/get_seg_ctx/put_seg_ctx`），链接会失败；abbfde3b6 的 dlopen 模式 36/36 符号与本机 UB 栈完全兼容。
  - jetty API 分水岭在 20eabd376（jfs→jetty）。
- **还原 `-T`（BUILD_PIPLN_H2D，RH2D 流水线）需三处补丁**（两边仓库均已打，未提交）：
  1. `cmake/options.cmake`：删除强制将 `BUILD_PIPLN_H2D` 置 OFF 的代码块；
  2. `build.sh`：删除 `normalize_build_options` 的调用；
  3. `scripts/build_common.sh`：删除 `normalize_build_options` 函数。
- 升级 commit 前，先用 `nm -D /usr/lib64/liburma.so.0.0.3` 对照 datasystem 新符号需求（见第 9 节限制）。

## 3. 外部依赖

### 3.1 三方包（DS_LOCAL_LIBS_DIR）
- 编译必须 `DS_LOCAL_LIBS_DIR=/tmp/ds_local_libs`，预置（`opensource_third_party/` 下，sha 与 cmake/external_libs/*.cmake 一致）：
  - gflags v2.2.2、leveldb 1.23、brpc 1.15.0、gtest release-1.12.1（gitee 版）
- 三方编译缓存：`/tmp/b95b5113...`（内容寻址，约 633M，两边均已就位），删了会触发全量重编。

### 3.2 os-transport（-T/RH2D 依赖）
- **必须用 MLCacheDirect v0.0.8**（`bazel/ds_deps.bzl` pinned，github openeuler-mirror），编译安装到 /usr/local：
  - 头文件 `/usr/local/include/os-transport/`，库 `/usr/local/lib64/libos_transport.so`（链系统 `liburma.so.0`）。
- 机器上的其他 os-transport 版本（188 docker overlay 版、crh dt-fix 版）编不过或 ABI 不匹配，勿混用。
- 运行时 datasystem dlopen `libos_transport.so`。

## 4. 构建命令

```bash
# 189（无 GPU）：
cd /home/bty/onload/source-code/yuanrong-datasystem
DS_LOCAL_LIBS_DIR=/tmp/ds_local_libs PATH=/usr/local/cuda/bin:$PATH \
  bash build.sh -M on -T on -X off -j 16 -i on
# 188（GPU）：
DS_LOCAL_LIBS_DIR=/tmp/ds_local_libs PATH=/usr/local/cuda/bin:$PATH \
  bash build.sh -M on -T on -X gpu -j 16 -i on
```

- `-M on` = BUILD_WITH_URMA；`-T on` = BUILD_PIPLN_H2D（RH2D 流水线）；`-X gpu|off` = 异构。
- `RH2D` 与 `URMA` 必须同开（dependency.cmake:28-30）。
- 产物：`output/openyuanrong_datasystem-0.8.2-cp311-cp311-linux_aarch64.whl`
- **装完后确认 lib 时间戳已更新**（`pip3 install --force-reinstall --no-deps <wheel>` 后查 `libds_client_py.so`），漏装老 whl 会出现症状诡异的旧行为。

## 5. 服务启动

### 5.1 etcd（独立实例，避开 k8s etcd）
```bash
# 只在 189 跑，常驻
etcd --name ds-etcd --data-dir /data/ds_etcd \
  --listen-client-urls http://0.0.0.0:12379
```
**勿动 127.0.0.1:2379 的 k8s etcd。**

### 5.2 worker
```bash
# 189（无 GPU —— 绝对不要加 --enable_pipeline_h2d！见 7.2）
dscli start -w --worker_address 141.61.91.189:31501 \
  --etcd_address 141.61.91.189:12379 --enable_urma true

# 188（GPU 节点）
dscli start -w --worker_address 141.61.91.188:31501 \
  --etcd_address 141.61.91.189:12379 --enable_urma true \
  --enable_pipeline_h2d true
```

- worker flag 由 `dscli start -w ... --任意worker_flag` 透传。
- 停止用 SIGTERM 并等待（~十几秒优雅退出），**不要立即 kill -9**。
- **为什么 189 不加 pipeline flag**：`-X off` worker 带 `--enable_pipeline_h2d` 会下发给客户端一个 `pipeline_queue_info.shm_fd=0`（protobuf/GetQueueShmInfo 异常值），任何本地客户端 init 就会撞 `ArenaManager::CheckWorkerFdTenant`（`src/datasystem/common/shared_memory/arena.cpp:726`）报 `workerFd 0 is not belong to tenant[]`。
- 日志位置：189 = `/home/bty/onload/datasystem/logs/`（worker 启动 cwd 下 `datasystem/logs/`），188 = `/root/datasystem/logs/`。

## 6. 客户端用法（最容易踩坑）

- **host 必须是纯 IP**：`KVClient("141.61.91.188", 31501)` 正确；写成 `"141.61.91.188:31501"` 会静默连不上（表现为奇怪的 RPC_RECV_TIMEOUT）。
- 异构客户端（GPU 节点上）：`HeteroClient(host=ip, port=31501, enable_remote_h2d=True).init()`。
- 客户端日志目录需自行设置：`export DATASYSTEM_CLIENT_LOG_DIR=<dir>`。

## 7. 验证方法

### 7.1 UB 数据面 + shm 直通
- 跨机 KVClient set/get 2MB，稳态 ~1-2ms。
- worker 日志证据：
  - 跨机数据面走 UB：`[SLOW LOG] Remote get success, ... path: UB`
  - 本地 shm 直通：`shmEnabled: 1` + `Spawn uds connection`

### 7.2 RH2D / cudaHostRegister（-T 流水线，仅同机/188）
同机全往返脚本（188 上跑，源码在 188 `/tmp/ds_rh2d_test.py`）：cudaMalloc src/dst → cudaMemcpy 填 pattern → `HeteroClient("141.61.91.188", 31501, enable_remote_h2d=True).init()` → `mset_d2h` → `mget_h2d` → cudaMemcpy 回读校验。

**生效证据**（客户端日志，`client_worker_common_api.cpp:678`）：
```
Pipeline RH2D RegisterClient received 1 data shm fd(s) to cudaHostRegister
```
（worker 未带 pipeline flag 时 N=0，带 flag 后 N=1）且无 `cudaHostRegister pipeline data shm failed`。实现链路：InitPipelineRH2DQueue → CudaRH2DDriver::RegisterHostMemory → `cudaHostRegister(ptr, size, cudaHostRegisterPortable)`（`cuda_rh2d_driver.cpp:165-177`，容忍 AlreadyRegistered）。

跨机版脚本模板（本 commit 不可跑通，保留备用）：189 与 188 的 `/tmp/ds_rh2d_xnode_test.py`。

## 8. 恢复工作速查

1. 两机 `ps -ef | grep -E 'etcd|dscli|datasystem'`，确认：189 上 ds-etcd(:12379) 与 worker（--enable_urma true，无 pipeline flag）在跑；188 上 worker（--enable_urma + pipeline_h2d）在跑。
2. 如进程没了：按第 5 节拉起。
3. 快速自检：任意一机 python 起 `KVClient("141.61.91.188", 31501)` set/get 2MB，看 189/188 worker 日志确认 `path: UB`。
4. 涉及 RH2D：只信 188 同机往返，见 7.2。
5. 重建环境：第 3 节依赖就位 → 第 4 节构建 → 第 5 节启动。

## 9. 已知限制 / 升级注意

1. **跨机大对象 RH2D 不可用（本 commit 代码级限制）**：
   - pipeline queue/data shm 只在 shm/UDS 通道下发（`client_worker_common_api.cpp:648-680` ConstructPipelineShmUnit/ConstructPipelineDataShmUnits 开头 `if (!IsShmEnable()) return;`，跨机客户端直接跳过）。
   - RH2D 跨机 Get/Set 64MB 会撞 TCP fallback limiter：`kMaxSinglePayloadBytes = 1MB`（`src/datasystem/common/object_cache/urma_fallback_tcp_limiter.cpp:86-92`）→ 报 `Cannot get objects from worker` / `payload rejected by limiter`。且 `object_client_impl.cpp:3185` 的 UB 预取条件 `!(isRH2DSupported && IsRemoteH2DEnabled())` 让 RH2D 请求跳过 UB 预取。
   - 结论：跨机大对象需走"普通路径 + isRH2DSupported=false 的 UB"，或等后续 commit 修跨机 pipeline shm 与 UB 通道衔接。
2. **commit 升级红线**：本机系统 liburma 25.12.0-B089 缺 `urma_get_rjetty/put_rjetty/get_seg_ctx/put_seg_ctx`；任何需要这些符号的更新 commit 都会在 dlopen 运行时失败，升级前先 `nm -D` 对符号。
3. **`-X off` worker + `--enable_pipeline_h2d` = 本地客户端 init 全挂**（见 5.2），无 GPU 节点勿开 pipeline flag。
4. P2P-Transfer 模块是 Ascend HCCL 库的能力，与 CUDA/GPU 无关，不要混淆。

## 10. 位置索引（快速定位）

- 源码：`/home/bty/onload/source-code/yuanrong-datasystem`
- 三方包：`/tmp/ds_local_libs`（两机）、三方编译缓存 `/tmp/b95b5113...`
- os-transport：`/usr/local/include/os-transport` + `/usr/local/lib64/libos_transport.so`
- worker 日志：189=`/home/bty/onload/datasystem/logs/`，188=`/root/datasystem/logs/`
- 测试脚本：188 同机 `/tmp/ds_rh2d_test.py`；跨机模板 `/tmp/ds_rh2d_xnode_test.py`（189/188 各一份）
- 本机 UB 栈：umdk-urma 25.12.0-B089（`/usr/lib64/liburma.so.0.0.3`，344 符号，含完整 jetty API）
- 历史会话记录：`/root/.cac/projects/-home-bty-onload/dc7f5713-98e6-4ca6-b7bf-ad43bb5839b6.jsonl`
