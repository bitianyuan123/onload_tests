#!/usr/bin/env bash
# Build only the unmodified UDMA SQ encoder and a RAM-only harness.
set -euo pipefail
: "${UMDK_ROOT:?Set UMDK_ROOT to a trusted openeuler-mirror/umdk checkout with the commits below}"
here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
cc=${ARM_CC:-aarch64-linux-gnu-gcc}
runner=${ARM_EMULATOR:-qemu-aarch64}
if [[ $(uname -m) == aarch64 && -z ${ARM_EMULATOR:-} ]]; then runner=; fi
flags=()
if [[ -n ${ARM_SYSROOT:-} ]]; then
    flags+=("--sysroot=$ARM_SYSROOT" "-B$ARM_SYSROOT/usr/bin")
fi
stub="$tmp/simulator"
mkdir "$stub"
git -C "$UMDK_ROOT" show cc31636d34bd4c5e443e6f2400d9104eeef44062:test/urma/dt/simulator/ummu_api.h > "$stub/ummu_api.h"
if (( $# == 0 )); then
    set -- 4e6be274df879de80ba8ce334fa943a8de60481e a4768b149b6040c11a1c42971addb768a4222b74 \
           5246216bad30764331d6c76187731f3568c7d284 cc31636d34bd4c5e443e6f2400d9104eeef44062
fi
for revision in "$@"; do
    rev=$(git -C "$UMDK_ROOT" rev-parse --verify --end-of-options "$revision^{commit}")
    tree=$(mktemp -d "$tmp/tree.XXXXXX")
    git -C "$UMDK_ROOT" archive "$rev" src/urma/hw/udma src/urma/common/include src/urma/lib/urma/core | tar x -C "$tree"
    d="$tree/src/urma/hw/udma"
    l="$tree/src/urma/lib/urma/core"
    extra=()
    if grep -q 'union urma_tp_type_en bind_tp_type' "$d/udma_u_common.h"; then
        extra+=(-DPROBE_TP_TYPE)
    fi
    echo "$rev"
    "$cc" "${flags[@]}" "${extra[@]}" -Dummu_log_backend_t=void -march=armv9-a -static -O2 -std=gnu11 \
        -ffunction-sections -fdata-sections -Wl,--gc-sections -I"$d" -I"$d/kernel_headers" -I"$d/include" \
        -I"$l" -I"$l/include" -I"$tree/src/urma/common/include" -I"$stub" \
        "$here/lab-udma-sqe.c" "$d/udma_u_jfs.c" -o "$tree/encode"
    if [[ -n "$runner" ]]; then "$runner" "$tree/encode"; else "$tree/encode"; fi
done
