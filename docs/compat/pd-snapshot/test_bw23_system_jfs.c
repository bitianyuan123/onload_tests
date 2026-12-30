// SPDX-License-Identifier: Apache-2.0
// Built only with the generated perftest resources in the isolated probe directory.
#include "sparse_resources.c"
#include "bw15_parse.h"
#include "bw8_perftest.h"

int main(void)
{
    for (int ds = 0; ds <= 1; ++ds) {
        if (ds ? setenv("HS_DS_JFS", "1", 1) : unsetenv("HS_DS_JFS")) abort();
        char *args[] = {"probe", "read_bw", "-d", "udma0", "--eid_idx", "1", "-s", "584",
                        "-n", "4096", "-p", "0", "-l", "64", "-Q", "1", "-J", "4", "-T", "4096",
                        "-C", "4096", "--sge_num", "1", "-P", "19000", "--ctp", "--priority", "6",
                        "--single_path", NULL};
        int argc = sizeof(args) / sizeof(args[0]) - 1 - ds;
        args[argc] = NULL;
        perftest_config_t cfg = {0};
        if (perftest_parse_args(argc, args, &cfg) || cfg.use_bonding || !cfg.use_ctp ||
            !!HS_RAW(cfg) != !ds || cfg.lock_free || cfg.sge_num != 1) abort();
        if (ds) hs_set_ds_send_cfg(&cfg);
        urma_jfs_cfg_t jfs = {0};
        fill_jfs_cfg(NULL, &cfg, cfg.inline_size, &jfs);
        if (jfs.flag.bs.multi_path != ds || jfs.max_sge != (ds ? 13 : 1) || jfs.max_rsge != 1 ||
            jfs.depth != 4096 || jfs.priority != 6 || jfs.trans_mode != URMA_TM_RM ||
            jfs.rnr_retry != URMA_TYPICAL_RNR_RETRY || (ds && (jfs.err_timeout || jfs.max_inline_data ||
            jfs.flag.bs.order_type || jfs.flag.bs.outorder_comp))) abort();
    }
    printf("BW23_JFS_ARGS_OK pt_version=%u modes=stock,ds\n", HS_PT_VERSION);
    return 0;
}
