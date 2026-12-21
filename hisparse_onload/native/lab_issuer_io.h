#pragma once
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Fixed C4 history. Ranges are packed rows [page0, src, dst, bytes].
 * Positive errors retain the entire binding until a separate drain is proven. */
int hisparse_lab_io_read(void *io, const uint32_t *ranges, uint32_t count, uint32_t bytes);

#ifdef __cplusplus
}
#endif
