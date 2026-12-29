// SPDX-License-Identifier: Apache-2.0
#define _GNU_SOURCE
#include <stdio.h>
#include "urma_api.h"
#include "bw8_provider.h"

int main(void)
{
    bw8_api api = {0};
    int before = bw8_load(&api);
    if (before != ENOENT) return 1;
    urma_status_t init = urma_init(NULL);
    int rc = bw8_load(&api);
    printf("BW8_LOADER init=%d before=%d after=%d\n", (int)init, before, rc);
    if (init == URMA_SUCCESS && urma_uninit() != URMA_SUCCESS) return 2;
    return init != URMA_SUCCESS || rc || !api.prepare || !api.post || !api.stats || !api.release || !api.prefill;
}
