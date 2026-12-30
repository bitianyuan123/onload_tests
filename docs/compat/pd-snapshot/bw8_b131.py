"""Adapt the hash-checked B131 perftest resource setup in the build directory."""
from pathlib import Path
import re
import sys


def adapt(text):
    guard = r"        if \(i > 0 && \(cfg->pair_flag == false \|\| cfg->type == PERFTEST_BW\)\) \{\n.*?^        \}\n"
    text, count = re.subn(guard, "", text, flags=re.S | re.M)
    if count != 3:
        raise ValueError("expected JFC destruction, creation and drain guards")
    for before, after in (
        ("ctx->buf_len = ctx->buf_size * PERFTEST_BUF_NUM *\n"
         "                   ((cfg->seg_pre_jetty == true) ? 1 : cfg->jettys);",
         "extern uint64_t sparse_registered_bytes(uint64_t);\n"
         "    ctx->buf_len = sparse_registered_bytes(ctx->buf_size * PERFTEST_BUF_NUM);"),
        ("uint32_t max_rsge = cfg->sge_num + (cfg->enable_notify ? 1 : 0);",
         "uint32_t max_rsge = 1u + (cfg->enable_notify ? 1 : 0);"),
        ("jfs_cfg->max_rsge = cfg->sge_num;", "jfs_cfg->max_rsge = 1;"),
        ("jfs_cfg->flag.bs.order_type = cfg->order_type;",
         'jfs_cfg->flag.bs.multi_path = getenv("HS_DS_JFS") && !strcmp(getenv("HS_DS_JFS"), "1");\n'
         "    jfs_cfg->flag.bs.order_type = cfg->order_type;"),
        ("jfr_cfg->max_sge = cfg->sge_num;", "jfr_cfg->max_sge = 1;"),
        ("cfg->sge_num > ctx->dev_attr.dev_cap.max_jfr_sge", "1u > ctx->dev_attr.dev_cap.max_jfr_sge"),
        (".bonding_level = cfg->bond_level,", '.bonding_level = getenv("HS_LEVEL") && '
         '!strcmp(getenv("HS_LEVEL"), "port") ? BONDP_BONDING_LEVEL_PORT : cfg->bond_level,'),
    ):
        if text.count(before) != 1:
            raise ValueError("unrecognized perftest resource setup")
        text = text.replace(before, after)
    return text


if __name__ == "__main__":
    with Path(sys.argv[2]).open("x") as output:
        output.write(adapt(Path(sys.argv[1]).read_text()))
