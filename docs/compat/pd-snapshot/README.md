# P/D 交接的验证工具

[请求页表、API 和并发设计](../native-read/pd-runtime.md) · [NR 实测与本轮边界](../native-read/pd-results.md) · [B089 现场任务](../native-read/field.md)

| 文件 | 用途 |
|---|---|
| `checkout.sh` | 在已存在的工作目录检出固定的 B089、vLLM、SGLang 与 Lab。已有目录须为相同提交且干净，脚本不会覆盖已有修改 |
| `probe_pd.py` | 两个独立 Python 进程接入真实 DS。P 发布 4 个私有域，D 领取并 ACK，P 退役后 D 逐字节检查冷批和 128 次热读。IPC 只交换控制信号和统计 |
| `test_probe_pd.py` | 用共享替身复核生命周期和探针断言。仅用于 CPU 回归，不能测量 URMA |
| `summarize.py` | 读取 `run_matrix.py` 的回放结果并按运行输出 JSONL，复用固定 Lab 的签名和分位数算法。拒绝不完整计时、摘要不匹配、计数器重置和 READ 未完成 |
| `test_summarize.py` | 复核预热排除和错误输入拒绝 |

在已配置与本分支匹配的 SDK 环境内运行。`LAB` 和 `ONLOAD` 分别指向两个仓库的绝对路径。

```bash
cd "$ONLOAD/docs/compat/pd-snapshot"
PYTHONPATH="$ONLOAD${PYTHONPATH:+:$PYTHONPATH}" python -B test_probe_pd.py
PYTHONPATH="$LAB/scripts${PYTHONPATH:+:$PYTHONPATH}" python -B test_summarize.py
python -B ../native-read/test_matrix.py
```

`probe_pd.py` 的输出与 Lab `adapter-replay` 是不同数据集。前者测分离进程与物理授权，后者测框架适配层耗时。请用现场任务中的真实框架步骤另验模型和设备。
