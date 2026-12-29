// SPDX-License-Identifier: Apache-2.0
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include "perftest_parameters.h"
#include "bw15_parse.h"

static void *parse(void *data)
{
    unsigned id = *(unsigned *)data;
    for (unsigned i = 0; i < 32; ++i) {
        int issuer = (id + i) & 1;
        int priority = (id ^ (i >> 1)) & 1 ? 6 : 0;
        char *args[] = {"probe", "read_bw", "-d", "test", "--eid_idx", "1", "-s", "584",
                        "-n", "1024", "-p", "0", "-l", "128", "-Q", "1", "-J", "4", "-T", "1024",
                        "-C", "2048", "--sge_num", "1", "-P", "19000", "--single_path", "--ctp",
                        "-R", "128", "--priority", priority ? "6" : "0", "-S", "127.0.0.1", NULL};
        int argc = sizeof(args) / sizeof(args[0]) - 1 - (issuer ? 0 : 2);
        args[argc] = NULL;
        perftest_config_t cfg;
        if (perftest_parse_args(argc, args, &cfg) || cfg.priority != priority || cfg.jfr_depth != 128 ||
            cfg.jettys != 4 || !cfg.use_ctp || cfg.size != 584 || cfg.eid_idx != 1) abort();
#ifdef HS_PERFTEST_B131
        char *server = cfg.server_ip;
#else
        char *server = cfg.comm.server_ip;
#endif
        if (issuer != !!server || (server && strcmp(server, "127.0.0.1"))) abort();
        free(server);
    }
    return NULL;
}

int main(void)
{
    pthread_t threads[4];
    unsigned id[] = {0, 1, 2, 3};
    for (unsigned i = 0; i < 4; ++i)
        if (pthread_create(&threads[i], NULL, parse, &id[i])) abort();
    for (unsigned i = 0; i < 4; ++i)
        if (pthread_join(threads[i], NULL)) abort();
    puts("BW15_PARSE_OK threads=4 cases=128");
    return 0;
}
