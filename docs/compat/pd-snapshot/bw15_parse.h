// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <stdio.h>
#include <unistd.h>

extern int __real_perftest_parse_args(int, char **, perftest_config_t *);

int __wrap_perftest_parse_args(int argc, char **argv, perftest_config_t *cfg)
{
    // B131's first getopt_long("+hV") must initialize glibc ordering itself.
    flockfile(stderr);
    optind = 0;
    int ret = __real_perftest_parse_args(argc, argv, cfg);
    funlockfile(stderr);
    return ret;
}
