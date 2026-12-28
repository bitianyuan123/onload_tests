// SPDX-License-Identifier: MIT
#ifndef HS_BW8_PROVIDER_H
#define HS_BW8_PROVIDER_H

#include <stdint.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>

typedef struct {
    uint64_t prepared, posts, wrs, doorbells, wraps, rejected, deferred;
} bw8_stats;

typedef struct {
    int (*prepare)(urma_jetty_t *, const urma_jfs_wr_t *, uint32_t, void **);
    int (*post)(void *, uint32_t, uint32_t, uint64_t);
    int (*stats)(void *, bw8_stats *);
    int (*release)(void *);
} bw8_api;

typedef int (*bw8_lookup_fn)(size_t, size_t, size_t, size_t, bw8_api *);

#ifdef BW8_BUILD_PROVIDER
__attribute__((visibility("default")))
int bw8_provider_v1(size_t, size_t, size_t, size_t, bw8_api *);
#else
#include <dlfcn.h>
static inline int bw8_load(bw8_api *api)
{
    const char *path = getenv("HS_BW8_PROVIDER_SO");
    const char *exclusive = getenv("HS_BW8_EXCLUSIVE");
    if (!api || !path || path[0] != '/' || !exclusive || strcmp(exclusive, "1")) return EINVAL;
    memset(api, 0, sizeof(*api));
    void *handle = dlopen(path, RTLD_NOW | RTLD_NOLOAD);
    if (!handle) return ENOENT;
    bw8_lookup_fn lookup = (bw8_lookup_fn)dlsym(handle, "bw8_provider_v1");
    int rc = lookup ? lookup(sizeof(*api), sizeof(bw8_stats), sizeof(urma_jfs_wr_t), sizeof(urma_jetty_t), api)
                    : ENOSYS;
    dlclose(handle);
    return rc;
}
#endif
#endif
