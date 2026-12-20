# A 主动 READ 的双端控制适配

[控制协议实现](../../hisparse_onload/pull_control.py) · [端到端测试](../../onload_tests/test_pull_control.py) · [源池授权](../../hisparse_onload/read_segments.py) · [现场任务](r9-pull-field.md)

## 接入边界

每个已认证的对端连接独占一对控制器及一个隔离的 `OwnerReadPool`。现场可信通道负责认证、消息完整性、对端和租户绑定、拒绝超长报文、连接超时及异常隔离。会话名由控制面分配，双方在连接建立时绑定同一个新会话及正整数代次。轮换时不能重用旧组合。JSON 中的会话名只用于一致性检查，不构成身份凭据。不要把池描述符、地址或授权消息写入归档。

```python
from hisparse_onload.pull_control import OwnerReadControl, ReadControl
from hisparse_onload.pull_transport import PullTransport

def authorize(identities):
    return [peer_grants[identity] for identity in identities]

owner_endpoint = OwnerReadControl(owner_pool, authorize, session=session_id, generation=epoch)
control = ReadControl(exchange, session=session_id, generation=epoch)
transport = PullTransport(control, imports, bind, staging=staging)
```

在 B 的已认证连接上将收到的请求交给 `owner_endpoint(request)`，将返回的字典作为回复。A 的 `exchange(request) -> dict` 对应一次同步请求与回复，关闭通道自动重试。A 和 B 分别构造各自的对象。样例中的 `peer_grants` 来自 B 本地准入流程，键为 `(key, size, digest)`，值为 `(scope_token, ObjectRef, handle)`，应在可信授权锁下获取一致快照。所有键都必须在当前对端可访问的已发布集合中，缺失或过期即拒绝。不可按 A 的请求自动安装授权。源池还会核对本地 scope、handle、版本、读权限、完整视图和固定配额。

## 消息和生效时机

每个 JSON 对象只接受字段 `version=1, session, generation, seq, op, direction, data`。序号从 1 递增，单连接串行，方向为 `request` 或 `reply`。两端均需无损保留 63 位整数，尤其是对象 ticket。传输层须使用支持完整整数范围的编解码器。每批及每个会话的未退役对象默认最多 65,536 项，可按源池上限用 `max_items` 调整，确保最终可一次退役。

| 操作 | A 的 data | B 的处理与回复 | 完成边界 |
|---|---|---|---|
| prepare | `[[key,size,digest],...]` | 同序本地授权，`pool.prepare`，返回 `version,segments,bindings`。二进制描述符由池转成十六进制文本 | A 核对顺序、身份、长度、区间和持续递增的 ticket，交给 `ReadPoolImports.install` |
| retire | 已排空的对象 ticket 列表 | 核对所有 ticket 属于本会话且仍活跃，`pool.retire` 后原样确认 | A 先解除相关本地借用，再发请求。B 解除对应源租约及 permit，复用的注册段仍保留 |
| close | 空列表 | 无活跃 ticket 才能调用 `pool.close`，回复空列表 | A 已排空本地 WR、关闭导入。B 注销源段后关闭。由站点收尾鉴权表和连接 |

```mermaid
sequenceDiagram
  participant A as PullTransport
  participant C as ReadControl
  participant B as OwnerReadControl
  participant P as OwnerReadPool
  A->>C: prepare(refs)
  C->>B: session + epoch + seq + identities
  B->>B: authorize
  B->>P: prepare(local grants)
  P-->>A: manifest via B and C
  loop resident grant
    A->>A: lookup / post READ / poll / visible
  end
  A->>C: retire(tickets)
  C->>B: next seq + tickets
  B->>P: retire
  B-->>C: exact acknowledgement
  C->>B: close after drain
  B->>P: close
```

稳态使用已安装的源布局和权限，无需控制器介入每次 READ。新页、首次准备、撤销、换代及结束仍需要控制交互。跨代次、重复请求、身份不一致、丢回复、部分释放或状态不明时，停止使用受影响会话。A 不重发，也不猜测 B 是否已经释放。B 对越序或失败的请求冻结会话并保留仍存活的源资源。先隔离对端并排空所有可访问旧段的队列，核对 A 实际导入、B 实际活动授权和完成情况，再按现场恢复流程处理。没有证据时保留隔离，不能依靠超时直接注销或复用地址。

## 开发机和现场验收

```bash
python3 -B -m pytest -q onload_tests/test_pull_control.py
```

CPU 用例使用真实 SDK 逻辑、模拟 SHM 注册与 JSON 往返，验证两批准备复用同一注册段，128 次窗口查找不增加 exchange 次数。还覆盖授权错序、串会话、错误代次、重复请求、过期 ticket、丢失准备回复及错误退役回执。该测试未发出物理 UDMA。现场需分别核对会话内序号、准入准备次数、稳态 exchange 增量、READ WR/SGE/CQE、可见性、尾部新对象与最终退役。故障注入只使用独立测试池。
