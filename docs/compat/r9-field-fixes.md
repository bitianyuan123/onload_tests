# R9 现场补丁与历史结果的复核边界

依据为 `a529585` 现场归档的 `records/r9-focus17-record.md`、`records/r9-final-addendum.md` 及两份补丁。#18 的双口复验修正了 #17 的单向故障判断。原归档是历史基线，未覆盖后续 A READ、原生行规划和动态调度。

## B 向 A 的 GPU 子区间写入

现场 `r4-urmadev-stash.patch` 归一换行后能在旧主线应用。已将相同的函数签名合入 [C 头文件](../../hisparse_onload/native/urma_host_cache.h) 和 [实现](../../hisparse_onload/native/urma_host_cache.c)。构建共享库后检查导出符号 `hso_urma_bind_gpu_slot`，无需再对本分支应用旧 C 补丁。

| 参数或步骤 | 约束 |
|---|---|
| `lane`、`wire` | 现场 provider 必须先验证会话和一次性授权，逐口选用对应的 GPU segment。绑定时复查 context、EID、UASID 和范围 |
| `source_va`、`source_size`、`borrowed_source` | B 上已获得读租约的连续视图。可借用同一 context、同一视图的注册，否则创建 local-only 注册 |
| `offset`、`dest_size` | A 导出段内的偏移及目标长度，与 B 的源长度独立。每个 WRITE 的实际目标还要在该子区间内 |
| 导入 | 只接受本次验证的 BAR1 属性 `0x9c0`，即 `TOKEN_NONE`、non-pin、READ/WRITE/ATOMIC。使用零 token、非缓存、NOMAP、READ/WRITE 导入，保留发布的 token ID。主存入口仍校验独立的非零 token 和主存权限 |
| 完成 | 返回非空 binding 即需负责释放，含部分初始化失败。确认队列排空后调用 `hso_urma_release_host_slot`，借用的源注册由原持有者释放。超时未排空则继续持有注册和底层对象 |

该符号供现有现场 provider 调用。内核导出、反向 claim、可见性同步、每口队列和授权仍由现场提供。B WRITE 成功不能用于认定 A GPU READ 可用。若硬件发布的属性有变化，保留对应脱敏描述和能力证据，单独适配，禁止把普通主机段按 GPU 导入。

## 现场私有 owner 的校验记账

[外置补丁](../../compat/dualreg-site/server_b-verified.patch) 与归档修复同一代码段。目标为 `dualreg_site/server_b.py` 中已经按对象去重的 `_OwnerStore.acquire_sparse_reads`。现场 #18 两份目录已改过，先反向检查。仅当 `acquire_read` 已完成整对象内容校验，且切片来自该不可变租约时，才将切片长度记作 `verified_bytes`。如果 provider 改为未验证的精准读，必须保留 `exact_bytes`，不得通过改账使 strict 通过。

在 A 和 B **分别**确认本次使用的 provider 源目录和完整校验逻辑。以下命令假定当前目录为 onload_tests，`SITE` 为包含 `dualreg_site` 的目录。旧目录中缺少 `counted_this` 的版本须先核对 fanout 去重，不能强打。已有等价改动但上下文不同也要先核对语义。

```bash
set -eu
fix=$PWD/compat/dualreg-site/server_b-verified.patch
file=${SITE:?set the external provider root}/dualreg_site/server_b.py
test -f "$file"
if patch -p1 -d "$SITE" -R -f --fuzz=0 --dry-run < "$fix" >/dev/null; then
    echo "verified-slice accounting already present"
else
    patch -p1 -d "$SITE" -f --fuzz=0 --dry-run < "$fix"
    patch -p1 -d "$SITE" -f --fuzz=0 < "$fix"
    patch -p1 -d "$SITE" -R -f --fuzz=0 --dry-run < "$fix"
fi
python3 -m py_compile "$file"
```

[owner 端](../../hisparse_onload/registered_transport.py) 已在绑定前拒绝 strict 的非零 exact 计数并释放已获得的租约。[接收端](../../hisparse_onload/owner_gather.py) 继续验证计数、协议和完整性。重复目标引用相同不可变对象、相同区间并集时，源物化计一次，目标传输按实际扇出计。整页校验后切片的 provider 还应另记整页读取与哈希字节，传输收据中的物化量只对应 owner 返回的视图，不能代表后端实际读量。

保留三个独立口径：

- `owner_raw_cold_bytes` 是去重后的真实冷行字节并集。
- `owner_planned_bytes` 是满足物理和校验约束的请求并集。
- `owner_materialized_bytes` 是本轮新物化的字节。完整计量下等于 `owner_verified_bytes + owner_exact_bytes`。

历史 #17 将 raw 调成 planned，导致 9,216 B 的需求对齐到 12,288 B 后仍显示 1×。实际计划放大为 1.333×。保留原始计数。strict 可按校验块对齐。主线 exact + standard 要求计划与真实冷行并集相等。若私有 owner 仍报告 256 B 粒度，先验证是否能在完整校验后按真实字节切片并正确声明 1 B 能力。不能实现时单列历史对照并标明放大，不能修改 raw 或取消验收检查。

## 现场复验顺序

1. 确保客户端 `DS_UB_DEV_NAME` 与 worker 独立传输设备匹配，核对日志和计数，禁止将 TCP 回落计为 URMA。改变 rails 时重建测试专用 server_b 会话，首个会话携带完整口集合。两端版本、读策略、完整性配置必须一致。worker 重启后重新读取 placement。
2. 用少量已知字节覆盖借用和临时注册、独立与双口、非零偏移、重复扇出、越界拒绝、CQE 与 GPU 可见性。双口需分别给出完成字节和错误计数。历史双口通过未显示吞吐增益。
3. 先复测 strict 下跨块切片和同源扇出，再测 standard 下精确范围。检查输入输出、原始字节、计划字节、校验字节、租约归还及异常路径。最后复跑容量和五路径配对测试。

本地使用 B089、较新 UMDK 头和对应 DataSystem SDK，分别运行 `python -m pytest -q onload_tests/test_owner_gather.py onload_tests/test_host_cache_transport.py onload_tests/test_read_segments.py`。每套 116 项及 30 个子测试通过。C 测试使用软件队列和真实 SGE 复制。外置补丁仅在归档给出的原始上下文上验证正向应用、反向检查及结果一致性。本机不包含现场私有 provider 全树、实际 BAR1 或物理 URMA 设备。
