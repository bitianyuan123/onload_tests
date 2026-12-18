# R5　B 端按会话管理已授权对象

[分块读取设计](residency-r5-sparse-design.md) · [现场批量协议](residency-r4-review-and-r5.md#现场插件还需实现的契约) · [实现](../../hisparse_onload/owner_metadata.py) · [CPU 用例](../../onload_tests/test_owner_metadata.py)

## 适用范围

`OwnerGatherService` 在 B 端处理一批缺行。默认 `resolve_object(key)` 对每个输入对象执行一次，至于它查本地字典还是远程服务由站点实现决定。多个行区间可以共用同一份对象身份。该过程与推理请求准入时按前缀解析 manifest 是两次不同的查找。

如果站点在 B 有可信的请求生命周期管理器，可以选择 `OwnerMetadata`。准入时把 B 已获权的 `ObjectRef` 批量装入表，提交新对象时只追加增量。每次批读在 B 用身份和本地版本进行校验。表中保存 SDK 作用域、对象引用、版本及本地授权检查，不保存物理地址。冷读仍要拿 SDK 租约，验证整页或分块摘要，注册源视图并等传输排空。命中 B 的完整页缓存同样要检查授权。

本功能仅接入带可信 `claim` 的批量直通协议。配置 `rh2d_multirail.device_gather_limit=1..64` 和 `HISPARSE_DIRECT_DEPTH=1`。原单对象入口没有逐批作用域授权，用新表时会拒绝。保留默认 resolver 的端点可以继续用原协议。A 不可通过请求字段打开本地权限或传入作用域句柄。

## 站点接入

每个经过认证的连接创建一张新表。下面是 B 的集成片段，省略站点已有的连接认证、目的地令牌校验和 URMA 注册实现。`session.claim_destination` 和 `session.authorized_scopes` 代表站点需要提供的本地能力，仓库没有通用的用户授权服务。若站点只能逐次询问远端权限，请继续使用原 resolver。

```python
from types import SimpleNamespace
from hisparse_onload.owner_metadata import OwnerMetadata
from hisparse_onload.urma_owner import open_registered_pool_endpoint

metadata = OwnerMetadata()
endpoint = open_registered_pool_endpoint(
    limits, resolve_object=metadata, register_slices=register_slices,
    write_library=write_library,
)

def claim(descriptor, **params):
    destination = session.claim_destination(descriptor, **params)
    try:
        handles = tuple(session.authorized_scopes(destination))
        return SimpleNamespace(descriptor=destination.descriptor,
                               release=destination.release, owner_scopes=handles)
    except BaseException:
        destination.release()
        raise
```

把 `endpoint` 和 `claim` 传给原来的 `OwnerGatherService`。每次 `claim` 只返回本次目标所属请求可访问的 B 本地句柄。句柄按 Python 对象身份匹配，禁止序列化，禁止从 A 传来的名称、代次或 key 重建句柄。跨请求共享前缀时，每个请求持有自己的逻辑引用和授权。一个请求撤销不会使另一个请求已获权的对象失效。

在 B 确实持有逻辑引用的场景，准入和退出可以接成以下顺序。示例只演示一个共享页。站点应把句柄绑定到请求并确保异常路径仍持有引用，直至确认排空。

```python
logical = store.retain(page_key)
allowed = frozenset(logical.values())
scope = metadata.install(request_id, generation, store, allowed,
                         is_live=lambda ref: session.is_active(request_id, generation)
                                             and ref in allowed and bool(logical))
# Bind scope to the authenticated destination in the site request manager.
# Stop issuing new grants, then drain before releasing the retained page.
metadata.revoke(scope, timeout_s=30)
logical.release()
```

`is_live(ref)` 应从 B 本地权限状态返回严格布尔值。它必须同时检查请求代次和对象白名单，不能只要 key 存在就授权。共享逻辑引用须由 B 持有或有等效的站点生命周期保证。如果 B 只知道 A 发来的 key、长度和摘要，尚未具备接入条件。私有对象应使用 B 的受控私有作用域或已认领的快照。只读快照不能凭追加调用扩大其原有白名单。

## 增量、代次与排空

| 调用 | 生效时机与失败处理 |
|---|---|
| `metadata.install(scope_id, generation, store, refs, is_live=...)` | 原子安装一批授权引用，返回进程内句柄。代次为非负整数，同名作用域需先撤销排空，再用更大代次安装。SDK 必须支持本地读保护和版本检查 |
| `metadata.append(scope, refs)` | B 已确认新提交和授权后追加该批引用。重复、越权或已删除的 key 使整批失败。按对象追加，不为每个 token 构造新对象 |
| `metadata.discard(scope, refs, timeout_s=...)` | 立即停止这些引用的新读，等在途读退出后移除。排空成功后才可让 SDK 回收对象。保留同代删除记录，拒绝迟到的追加 |
| `metadata.revoke(scope, timeout_s=...)` | 停止该作用域的新读，等所有读和在途增量更新结束后移除。旧句柄即使同名也不能访问新作用域 |
| `metadata.close(timeout_s=...)` | 停止整个会话，排空后清表。重新认证时新建表和端点，关闭旧服务及缓存 |

默认等待时间为 0。超时抛出 `TimeoutError`，撤销已生效，原逻辑引用、申请中的读、硬件映射仍需保留。待读确实排空后重试原撤销或关闭操作。CQ、映射或目的地可见性不明时按已有协议隔离并交平台确认，不能以超时为由释放或重放。撤销与新绑定以 B 最后一次本地准入检查为界，已获准的在途绑定允许排空。业务必须先在表中停止新读并排空，再释放实际权限，不能仅修改一个外部布尔变量后立即回收。

表只在本地索引、计数和状态切换时持锁。外部授权检查、SDK 调用和注册、传输都在锁外执行。等待排空使用条件变量，无周期轮询。每次解析先核对整批身份及作用域，再获取本地读保护。数据准备后重查整批权限，逐个绑定前再校验版本和撤销状态。任何失效都拒绝交付，禁止改走未授权的 resolver。长连接应按有限个槽位复用作用域名并递增代次，适时轮换会话，限制历史代次和同代删除记录的空间。

## 验证与度量

```bash
OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 python -m unittest -q \
  onload_tests.test_owner_metadata onload_tests.test_owner_gather \
  onload_tests.test_registered_transport onload_tests.test_registered_provider
```

现场固定同一批计划、布局、读策略、缓存和 rail 配置，分别用现有 resolver 与 B 本地表运行。不要将两者的计数当成实际 RPC 数。比较以下指标以及活跃 decode 的 p50、p99、CPU 时间和吞吐。

- `owner_resolve_keys` 是批内输入对象数，包含重复和缓存命中。`owner_resolve_calls` 只计原 resolver 的逐项调用。`owner_local_metadata_hits` 只计表内通过校验的对象。全部成功批次满足 `calls + hits == keys == device_gather_objects`。
- `owner_resolve_ns` 包含本地解析、授权检查及数据准备后的整批复核，是 `owner_acquire_ns` 的子项。逐个绑定前的末次校验归入 `owner_bind_ns`。不要重复求和。对照 `owner_native_calls`、`owner_materialized_bytes`、`owner_cached_pages` 和分块计数，排除数据面差异。
- 负例应使用隔离会话，覆盖名称和代次相同但句柄不同的跨会话请求、同名旧代、缓存命中后撤销、同 key 重建、追加与撤销并发及 CQ 异常。旧版本、缺失授权、串用句柄都须在绑定前失败。故障注入会使批量服务或 A 的导出进入隔离状态，不能复用该会话继续计时。

CPU 测试验证库内的状态机和模拟回执。远端授权下发、跨进程失效广播、实际 GPU 写入与站点性能仍需在现场单独验证。
