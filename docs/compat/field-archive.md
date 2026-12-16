# 现场五路径实验的本机文本留档

仅在获准的现场私有工作区操作。禁止上传、拷出文件、推送日志或补丁、把原始内容粘贴进远端会话。工具不联网，不查环境变量，不遍历原始目录，不执行采集命令。现场可暂存的原始测量按原有安全规定处理，最终留存目录只有一份，包含说明和补丁在内最多 50 个 UTF-8 文本文件，每个最多 5000 行，每行至多 16 KiB，LF 结尾。禁止把二进制、压缩包、编码后的二进制、串接后规避行数上限的记录作为输入。

## 使用顺序

在 onload_tests 仓库根执行，`$PRIVATE` 由现场人员指定为本机受控目录，权限限本人。以下示例以该目录下的两个 `residency_matrix` 输出子目录为例。私有清单和临时原始输入留在最终目录之外，不能作为额外交付物。

```bash
umask 077
python3 -S -m onload_tests.field_archive plan --plan "$PRIVATE/retain.json" \
    --matrix baseline --matrix candidate --max-files 38
# 按下文补入故障状态、版本、探针及已审阅文本，在现场复核清单。
python3 -S -m onload_tests.field_archive build --plan "$PRIVATE/retain.json" --out "$PRIVATE/review"
python3 -S -m onload_tests.field_archive verify --plan "$PRIVATE/retain.json" --out "$PRIVATE/review"
```

`plan` 按各矩阵 `plan.json` 的 jobs 原序列生成清单，支持路径子集、1/3/5 轮与交错执行。校验计划指纹、capture_id、诊断标志与完整覆盖。只有旧数据没有控制文件时才默认生成 check、r1、r2、r3 各五条记录，按 hbm、pinned、ds-local、staged、required 排列。读取同名 `{轮次}-{路径}.json`，诊断轮需配对 `.jsonl` 的逐层起止事件。缺失保留 MISSING。失败或禁测时去掉该项的 replay、layers、system 并写入 `"status":"FAILED"`、BLOCKED 或 SKIPPED，在审阅说明中记录原因。不要删除失败行或把降级当作直通。

独立诊断和 A/A 记录可追加至 runs，round 分别为 diagnostic 和 aa，矩阵及 run 序号都从 1 开始。所有输入文件名相对清单所在目录，禁止绝对路径、上跳和链接。只使用测试产生的合成数值请求编号。

在清单相应字段中补充以下内容，示例中的 SHA 字段须替换为实际小写十六进制。run 指 runs 顺序，含缺失项。第 9 项为第一矩阵的 r1 staged，若探针来自旁路诊断，必须指向实际诊断轮次。

```json
{
  "revisions": {"onload_tests":"<commit>", "datasystem":"<commit>", "plugin":"<commit>"},
  "profiles": [
    {"run":9, "tool":"spe", "role":"a-worker", "clock":"aggregate",
     "path":"safe/spe.jsonl", "population":2, "score":"count", "lost":null,
     "raw_sha256":"<可选的原采集物 SHA256>"}
  ],
  "reviewed": [
    {"kind":"method", "path":"safe/method.md", "sha256":"<人工复核后计算的 SHA256>"},
    {"kind":"patch", "path":"safe/change.patch", "sha256":"<人工复核后计算的 SHA256>"}
  ]
}
```

- `revisions` 可含 onload_tests、datasystem、plugin、vllm、sglang。记录实际版本。用 method、commands、coverage、analysis、patch 五类审阅文本写清参数及工作负载、控制变量、采样频率和滤镜、复测命令模板、失败范围、瓶颈和反证、补丁基线与回滚。补丁只留必要的相对仓库路径和文本差异。逐文件人工复核再用 `sha256sum` 确认。审阅文件上限是该端文件预算减 4。A 端 38 份时最多 34 个，B 端 12 份时最多 8 个。每多一个就少 5000 个样本名额。runs 和 sources 各最多 5000 条。
- 探针仅接收人工整理的逐行 JSON 数值投影。工具可选 perf、stat、spe、sched、bpf、ftrace、syscall、rail、cuda、stage，角色可选 a-client、a-worker、a-plugin、b-owner、b-plugin、system。每个来源只用一个事件族、单位和排序指标，避免高频事件吃掉低频事件预算。保留每个来源原始分母、损失、预处理丢弃条数和规则，以及 PMU 生效比例。population 必须等于该投影的总行数，lost 为采集丢失数，未知填 null。raw_sha256 可由现场手填，工具只对投影重算 SHA256，不读取原二进制。
- clock 为 relative_ns、monotonic_ns、aggregate 或 unmatched。以相对进程起点的时间和本地线程序号关联。未校准的跨主机时钟只能看各自耗时与计数。注明时钟偏差、探针扰动、工具缺失及权限限制。不要把采样数当总次数，也不要把阶段 p99 相加。
- 每条探针记录含 event 和指定 score 数值。可保留原投影行号、采样权重、函数、相对符号偏移、指令名、硬件事件、调度与访存延时等，字段白名单见 `field_archive.PROFILE_NUMBERS/PROFILE_NAMES`。示例如下。

```jsonl
{"line":17,"event":"l1d-refill","symbol":"UrmaPollJfc","offset":232,"count":134}
{"line":23,"event":"l1d-refill","symbol":"UrmaPollJfc","offset":256,"count":6}
```

所有文字、符号、对象名和投影均须在现场人工审查，去除主机和人员身份、目录、地址、令牌、凭据、真实请求内容及其他敏感信息。程序仅做字段约束和常见敏感模式检查，无法证明人工文本无泄密风险。拒绝时修正受审输入再重建，不要关闭限制。

## 现场补丁的生成与重放

按仓库保存最终采用的累计补丁，包含实现、构建改动和回归测试。第一版已有现场修复时，逐轮表单列这些修复及其对照。各仓记录共同试验编号、依赖顺序、完整基线提交、目标源码树、补丁 SHA256 和实际加载的构建摘要。每个仓库在 `revisions` 中只能填一个基线提交，逐轮变化写入 `reviewed` 的试验表。用 `plan_id` 和归档 run 序号关联测量。不要靠工作目录名追溯，归档会将审阅件按清单顺序改名为 `review-NN-patch.patch` 等。

在现场新建独立的候选工作树，只放本次试验的改动，临时目录放在仓库外。先审查改动和新增文件，确保无配置、密钥、生成物、二进制或用户修改。每个仓库单独运行。工作目录为 onload_tests 根，`PRIVATE` 和 `PATCH_REPO` 是现场私有目录及候选仓库根的绝对路径，`PATCH_BASE` 为此次起点的完整提交，`PATCH_ID` 为唯一短名。事先用 Bash 数组 `PATCH_FILES` 逐一列出相对仓库根的源文件和测试，包括新增、删除及重命名前后的路径。保留正常的 Git 索引，使用独立临时索引核对文件是否列全。源码树若含子模块变更，需在对应仓库另行验证。

```bash
(
    set -euo pipefail
    umask 077
    : "${PRIVATE:?}" "${PATCH_REPO:?}" "${PATCH_BASE:?}" "${PATCH_ID:?}" "${PATCH_FILES[0]:?}"
    [[ $PRIVATE == /* && $PATCH_REPO == /* && $PATCH_ID =~ ^[a-zA-Z0-9_-]+$ ]]
    export LC_ALL=C
    unset GIT_INDEX_FILE GIT_DIR GIT_WORK_TREE
    base=$(git -C "$PATCH_REPO" rev-parse --verify "$PATCH_BASE^{commit}")
    [[ $base == "$PATCH_BASE" ]]
    dest="$PRIVATE/$PATCH_ID"
    mkdir -m 700 "$dest"
    patch="$dest/change.patch"
    (
        cd "$PATCH_REPO"
        export GIT_INDEX_FILE="$dest/candidate-index"
        git read-tree "$base"
        git --literal-pathspecs add -A -- "${PATCH_FILES[@]}"
        git diff --quiet --no-ext-diff --ignore-submodules=none --
        git ls-files --others --exclude-standard -z >"$dest/unlisted"
        [[ ! -s $dest/unlisted ]]
        git diff --cached --check "$base" --
        git diff --cached --full-index --no-color --no-renames --no-ext-diff --no-textconv \
            --src-prefix=a/ --dst-prefix=b/ "$base" -- >"$patch"
        git write-tree >"$dest/expected-tree"
    )
    python3 -S -c 'from pathlib import Path
import sys
from onload_tests.field_archive import inventory
print(inventory(Path(sys.argv[1])))' "$patch"
    clean="$dest/replay"
    git -C "$PATCH_REPO" worktree add --detach "$clean" "$base"
    git -C "$clean" apply --check --index "$patch"
    git -C "$clean" apply --index "$patch"
    [[ $(git -C "$clean" write-tree) == "$(cat "$dest/expected-tree")" ]]
    git -C "$clean" apply --check --reverse --index "$patch"
    printf '%s %s %s\n' "$PATCH_ID" "$base" "$(cat "$dest/expected-tree")"
    sha256sum <"$patch"
)
```

临时索引、重放工作树和未列文件清单都属于临时验证材料。归档只对 .patch 文件接受 Git 新增和删除文件所用的两种完整标记行 `--- /dev/null`、`+++ /dev/null`。其他绝对路径及二进制检查仍然生效。若有漏项、不可审阅内容或超过预算，该轮拒收，查明原因后使用新编号重做。不能将补丁改写成无法应用的脱敏文本后仍标为可复现。若现场禁止保留相应源码，只留允许的分析和受阻原因。未改源码的调参轮归档脱敏配置差异及复测命令。

使用各仓新建的 replay 工作树，按依赖顺序重建并切换隔离实例，核对 Python 导入、实际加载的库和 worker，再跑针对性回归、正确性检查和独立性能复测。记录构建摘要及差异原因。树相同只能证明补丁重建了选定源码。逆向检查只证明可逆，回滚还要切回原构建和配置并通过 smoke。所有检查通过、人工复核后，将 `<PATCH_ID>/change.patch` 以 `kind=patch` 和实测 SHA256 加到该端清单。正式归档后复核实际留存补丁的摘要和基线。禁止外发。

## 如何审阅

`runs.jsonl` 每轮保留验证计数、轨迹和配置指纹、形状、批次、并发和缓存策略、时延、吞吐、CPU、冷暖阶段命中、历史写入与回收重叠等已有字段。请求统计从全量时间戳重算，层统计来自运行原始汇总，少于 256 个样本不列 p99。检查轮、诊断轮与性能轮分别分析。`arm_attested` 只表示 replay 自带路径标识。物理放置、无回退和双口并发仍须结合现场证据判断。工具成功仅表明归档完整，不能替代 `residency_matrix compare` 和实验验收。

`sources.jsonl` 通过 run 关联运行、通过 source 关联 `samples-*.jsonl`，记录总量、保留行数、原始文件 SHA256 和排序规则。请求按每 64 个 token 一段保留原始相对毫秒时间戳和前一个时间点，排序取段内最大间隔，首段含从到达至首个 token 的间隔。层记录通过起止事件配对检查，保留相对纳秒时刻、请求三元组 [请求序号, step, miss 行数]、计时和计数增量。超额时对总层时长、attention、onload、写回、流等待、设备事件、排队及 GC 的峰值轮换选取并去重，实际参与的列见 tail_axes。探针按 score 排序。保留原始序号 ordinal，可按来源恢复顺序。

R4 在同名诊断旁查找 `{轮次}-{路径}.system.jsonl`。自动核对单调时钟、run_id、起点、层数、进程返回码、连续采样窗口和末条汇总。系统记录只保留数值白名单，time_ns 从采样起点算起。减去来源的 replay_start_offset_ns 后与层记录的相对计时对齐。peak_ordinal 是从零开始的层序号，归档 ordinal 从一开始。记录合并因子、缺测和监控开销。计划显式启用系统采样时，采样周期参与运行指纹。成功轮次缺失采样或周期不符，对比和归档均拒收。旧计划没有系统证据时不填零。归档保留全局及可区分的增量写、批读、封页、混合缓存和打包回退计数。

每个来源均分余量，小来源先全留并让出余额。超额来源约四分之三按等宽区间中点确定性抽样，其余取未入选的最大值，分数相同时优先原序号小的记录。selection 分别标为 all、systematic、tail。采样后的混合分布带偏，禁止重新估算总体 p99、命中率、热点百分比或吞吐。

`manifest.json` 包含计划及各文件摘要、字节数、行数和版本。build 仅在全量检查成功后发布至新的私有目录。verify 加上 --plan 会从所选输入重建并核对，去掉后只能检查留存目录内部一致性。摘要用于复核完整性，不提供身份认证。最终按现场规定处理临时数据，不要传出任何文件。

## 两端分别保存证据

用 `plan --max-files 38` 将 A 的最终目录限制为 38 个文件，给 B 保留 12 个。数值包含清单和已审阅的文稿或补丁。每端只生成一次正式输出。在单机上独立建档时默认上限 50，不能在双机同时用 50。工具只读本机，无法替两端核对累计数量。各端总预算在运行前固定。

B 没有 A 的原始回放文件时，直接在 B 的私有目录创建以下形状的 retain.json，补入真实的事件投影、分母、版本、命令说明和人工复核材料。`matrix` 用共同试验序号，`round` 与 `arm` 取对应的轮次和场景。`PROFILE_ONLY` 只能表示该端有探针证据，不能充当回放通过。需要多轮时为每一轮增加一条 runs 及至少一个关联 profiles。示例中两条投影仅用于解释格式，不能计入实测。

```json
{
  "schema": 1, "max_files": 12,
  "runs": [{"matrix": 8, "round": "r1", "arm": "required", "status": "PROFILE_ONLY"}],
  "profiles": [
    {"run": 1, "tool": "rail", "role": "b-owner", "clock": "aggregate",
     "path": "safe/rails.jsonl", "population": 2, "score": "bytes", "lost": null}
  ],
  "reviewed": [], "revisions": {}
}
```

验证命令使用同一份 `--plan`。在删除临时样本之前复算一次。原始数据过期后可在本地用不带计划的 `verify --out` 核对最终目录本身的哈希、权限、文件数和行数，不能据此证明原始采集没有缺失。
