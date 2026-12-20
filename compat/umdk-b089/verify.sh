#!/usr/bin/env bash
set -euo pipefail
src=$(realpath "$1")/src/urma
here=$(cd "$(dirname "$0")" && pwd)
d=$(mktemp -d)
trap 'rm -rf "$d"' EXIT
b=$src/lib/urma/bond
core=$src/lib/urma/core
test -r "$b/bondp_rw_list.h"
flags=(-O1 -g -std=gnu11 -ffunction-sections -fdata-sections -fno-strict-aliasing -pthread)
if [[ ${SANITIZE:-0} == 1 ]]; then
    flags+=(-fsanitize=address,undefined -fno-omit-frame-pointer -no-pie)
fi
read -ra extra <<< "${CFLAGS:-}"
"${CC:-cc}" "${flags[@]}" "${extra[@]}" -I"$b" -I"$b/include" -I"$b/utils" \
    -I"$core" -I"$core/include" -I"$src/common/include" -I/usr/include/libnl3 \
    "$here/test_bond.c" "$b/bondp_datapath_schedule.c" "$b/bondp_wr_buf.c" \
    -Wl,--gc-sections -o "$d/verify"
unset URMA_BOND_RW_BATCH URMA_BOND_RW_SGE
if [[ -n ${EMULATOR:-} ]]; then
    "$EMULATOR" "$d/verify"
else
    "$d/verify"
fi
