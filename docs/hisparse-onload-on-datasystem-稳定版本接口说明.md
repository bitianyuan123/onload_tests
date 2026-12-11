# 稳定版本接口说明：DataSystem `abbfde3b6` 上供 onload 使用的接口

[返回总览](hisparse-onload-on-datasystem-设计总览.md) · [版本基线与兼容性](hisparse-onload-on-datasystem-版本基线与兼容性.md) · [阶段一测试方案](hisparse-onload-on-datasystem-阶段一测试方案.md)

这份说明记录测试环境里实际部署的 DataSystem（提交 `abbfde3b6`）对外提供的接口中，HiSparse onload 会用到的部分。签名取自该版本的源码，不是较新版本的文档。在测试环境里把传输钩子接到真实的 worker 时，以这里为准。

## 1. 版本与出处

| 项 | 内容 |
|---|---|
| 部署版本 | 提交 `abbfde3b6`，2026-07-08 |
| 源码位置 | 测试机的 `/home/bty/onload/source-code/yuanrong-datasystem`，两台机器内容一致 |
| Python 包 | 源码树里的 `python/yr/datasystem`；连接 worker 的本地库是 `yr.datasystem.lib`，由安装包提供 |
| 自带的接口文档 | 同一源码树的 `docs/source_zh_cn/api_reference/api/`，分 C++、Java、Python 三部分 |
| C++ 头文件 | `include/datasystem/kv_client.h`、`include/datasystem/hetero_client.h` |
| 核对方法 | [datasystem_baseline.py](../yuanrong-datasystem/client/hisparse_onload/tests/real_env/datasystem_baseline.py) 读取两个客户端模块里的类定义，比较方法名和参数名 |

## 2. 两个客户端各管什么

| 客户端 | 所在模块 | 负责的事 | 在本项目里的位置 |
|---|---|---|---|
| `KVClient` | `kv_client.py` | 主机上的对象：写入、经共享内存零拷贝读取、存在性、过期、删除 | 页在本机的写入与读取；远端页取回后的落点 |
| `HeteroClient` | `hetero_client.py` | 设备内存与主机之间的整块搬运，以及设备内存的预先注册 | 显存与主机暂存带之间的块拷贝，只在一台机器内使用 |

两个客户端连接同一个 worker，地址的写法相同：主机必须是纯 IP，端口单独传。写成带端口的主机字符串会连不上，而且报错不明显。见[环境说明](datasystem_on_urma_guide.md)第 6 节。

## 3. `KVClient`：主机侧的对象

### 3.1 构造与连接

```python
KVClient(host="", port=0, connect_timeout_ms=9000, token="", client_public_key="", client_private_key="",
         server_public_key="", access_key="", secret_key="", tenant_id="", enable_cross_node_connection=False,
         req_timeout_ms=0, enable_exclusive_connection=False, fast_transport_mem_size=256 MiB, service_discovery=None)
```

构造后调用 `init()` 建立连接，失败时抛出 `RuntimeError`。

| 参数 | 说明 |
|---|---|
| `host`、`port` | worker 的地址 |
| `connect_timeout_ms` | 建立连接的超时 |
| `req_timeout_ms` | 单次请求的超时；不大于 0 时与 `connect_timeout_ms` 相同 |
| `enable_exclusive_connection` | 实验选项。每个 worker 最多接受 128 个独占连接 |
| `fast_transport_mem_size` | 客户端快速通道的内存池，默认 256 MiB，范围 1 字节到 2 GiB |
| `service_discovery` | 给定时由它选择 worker，`host` 与 `port` 被忽略 |

### 3.2 写入

| 接口 | 签名 | 说明 |
|---|---|---|
| 单个写入 | `set(key, val, write_mode=WriteMode.NONE_L2_CACHE, ttl_second=0)` | `val` 是 bytes 一类的连续内存 |
| 批量写入 | `mset(keys, vals, write_mode=..., ttl_second=0, existence_opt=ExistenceOpt.NONE)` | 返回失败的键。每次最多 2000 个键，单个值小于 500 KiB。`ExistenceOpt.NX` 不支持 |
| 共享内存缓冲写入 | `mcreate(keys, sizes, write_mode=..., ttl_second=0)`，填充后调用 `mset_buffer(buffers)` | worker 先为对象分配共享内存缓冲，调用方直接写入，省去一次拷贝。每次最多 2000 个键 |

`mcreate` 返回的缓冲提供 `MutableData()`，它是共享内存上的可写视图，长度等于创建时指定的大小。多层合在一起的大对象应当走这条路径。

`ttl_second` 为 0 表示对象不会自动过期。`WriteMode` 决定是否写入二级存储。阶段一的页是可以重新生成的缓存，只写内存。

### 3.3 零拷贝读取

```python
buffers = client.get_read_only_buffers(keys, timeout_ms=0)
view = buffers[0].immutable_data(with_latch=False, timeout_sec=60)
```

| 接口或参数 | 说明 |
|---|---|
| `get_read_only_buffers` | 返回与 `keys` 同序的只读缓冲列表。对象在本机 worker 的内存里时，缓冲直接指向它的共享内存，不拷贝字节 |
| `timeout_ms` | 对象未就绪时等待的时间，0 表示不等待。阶段一的等待发生在预取里，这里保持 0 |
| `immutable_data()` | 返回共享内存上的只读视图。设备直接读取这段内存的前提是它在本次读取期间不被淘汰或改写，设计里的读租约负责这一点 |
| `with_latch`、`rlatch(timeout_sec=60)`、`unrlatch()` | 读取期间持有读锁，阻止并发写入。页发布之后不再修改，阶段一读取时不加锁 |
| `get_buffers(keys, timeout_ms=0)` | 取可写的缓冲，用于修改后再次写回。本项目不使用 |
| `read(read_params)` | 按 `ReadParam(key, offset, size)` 读取对象内的一段。较新版本已经去掉这个接口，本项目不依赖它 |

这段内存是 worker 的共享内存在客户端进程里的映射。客户端在映射时会按分片做设备注册；注册可以关闭，个别分片也可能注册失败。所以一段内存能否被设备直接读取，要按区间确认。这正是设计里"绑定"要先验证、不成立时改走暂存搬运的原因。

### 3.4 存在性、过期与删除

| 接口 | 签名 | 说明 |
|---|---|---|
| 存在性 | `exist(keys) -> list[bool]` | 每次最多 10,000 个键 |
| 过期 | `expire(keys, ttl_second) -> failed_keys` | `ttl_second` 为 0 表示需要手动删除 |
| 删除 | `delete(keys) -> failed_keys` | |
| 生成键 | `generate_key(prefix="")` | 前缀为空时返回随机键，非空时原样返回前缀 |
| 健康检查 | `health_check()` | |

## 4. `HeteroClient`：设备与主机之间的整块搬运

### 4.1 构造与连接

```python
HeteroClient(host, port, connect_timeout_ms=9000, token="", client_public_key="", client_private_key="",
             server_public_key="", access_key="", secret_key="", tenant_id="", enable_cross_node_connection=False,
             req_timeout_ms=0, enable_exclusive_connection=False, enable_remote_h2d=False)
```

构造后调用 `init()`。`enable_remote_h2d` 打开主机与设备之间的搬运，默认关闭。

测试环境里这个选项只在 GPU 节点上有效，并且要求该节点的 worker 带 `--enable_pipeline_h2d true` 启动。没有 GPU 的节点不能带这个启动选项，否则该节点上所有客户端都无法完成初始化。见[环境说明](datasystem_on_urma_guide.md)第 5.2 节。

### 4.2 搬运接口

| 接口 | 签名 | 说明 |
|---|---|---|
| 设备到主机 | `mset_d2h(keys, data_blob_list, set_param=SetParam())` | 每个键对应一组设备地址，地址可以不连续 |
| 主机到设备 | `mget_h2d(keys, data_blob_list, sub_timeout_ms) -> failed_keys` | 返回读取失败的键 |
| 异步变体 | `async_mset_d2h(...)`、`async_mget_h2d(...)`，返回 `Future` | `Future.get(timeout_ms=60000)` 返回失败的键 |
| 设备内存预注册 | `pre_register_device_memory(dev_ptrs, sizes)` | 后续 `mget_h2d` 的目的地址将从这些区间里分配时，先调用它 |
| 删除 | `delete(keys) -> failed_keys` | 与上面两个搬运接口配合使用 |
| 存在性与元信息 | `exist(keys)`、`get_meta_info(keys, is_dev_key)` | 后者返回失败的键和各键的元信息 |
| 生成键 | `generate_key(prefix="")` | 前缀为空时返回随机键，非空时原样返回前缀 |

两个搬运接口成对使用：`mset_d2h` 可以把多段设备地址合并写成一个对象，`mget_h2d` 再按原来的分段写回设备。每次调用的键不超过 10,000 个。

`data_blob_list` 的每个元素是一个 `DeviceBlobList(dev_idx, blob_list, src_offset=0)`，其中 `dev_idx` 是设备编号，`blob_list` 由若干 `Blob(dev_ptr, size)` 组成，每个 `Blob` 描述一段设备内存。

`dev_publish`、`dev_subscribe`、`dev_mset`、`dev_mget` 等接口用于设备侧对象之间的发布与订阅，本项目不使用。

## 5. 本项目的代码与这些接口的对应

| 本项目的部分 | 现在对接到哪里 | 使用的接口 |
|---|---|---|
| 参考库的原生部分，即 `hisparse_onload` | 进程内的有界窗口，不调用 DataSystem | 无 |
| `DataSystemSource`，在 `datasystem_source.py` 里 | 参考库的取页入口：不在窗口里的页从 worker 读回，写好的页先交给 worker。目前只对着内存里的替身运行过 | 第 3.2 节的 `mset`、`mcreate` 与 `mset_buffer`，第 3.3 节的零拷贝读取，第 3.4 节的 `exist` |
| vLLM、SGLang 适配器 | 设置 `VLLM_HISPARSE_ONLOAD_WORKER` 或 `datasystem_worker` 时使用 `DataSystemSource`，否则使用参考实现 | 同上一行 |
| 探测脚本 | 真实的 worker | 第 3.2 节的 `set` 与 `mcreate`，第 3.3 节的零拷贝读取，第 4.2 节的两个搬运接口 |

## 6. 与较新版本的对应

| 用途 | 稳定版本 `abbfde3b6` | 较新版本 `14e5e0e39` | 两个版本都能运行的写法 |
|---|---|---|---|
| 构造 | 有 `enable_remote_h2d` | 没有这个参数，另外两个连接选项也已去掉，新增仅限关键字传入的本地缓存、放置策略、服务发现选项 | 只按位置传 `host`、`port`，其余按关键字传入，传入前查看构造参数 |
| 零拷贝读取 | `get_read_only_buffers(keys, timeout_ms=0)` | `get_read_only_buffers(keys)` | 不传超时 |
| `get` 与 `get_buffers` | `get(keys, convert_to_str=False, sub_timeout_ms=0)`、`get_buffers(keys, timeout_ms=0)` | 两者都没有超时参数 | 不传超时 |
| 按偏移读取 | `read(read_params)` | 没有 | 不使用 |
| 多段设备缓冲的批量搬运 | 每个键调用一次 | 另有 `mget_h2d_from_multi_buffers`、`mset_d2h_from_multi_buffers` | 有则使用，没有则逐个键调用 |
| 批量存在性 | `exist(keys)` | `exist(keys)`，另有 `batch_is_exist(keys)` | 使用 `exist` |
| C++ 客户端 | `Get` 的各个重载带超时参数；有进程内嵌入模式 | 超时参数与嵌入模式都已去掉；新增按键批量取只读缓冲的 `Get` 重载 | 参考库不链接这些头文件；接入时按稳定版本的签名编码 |
