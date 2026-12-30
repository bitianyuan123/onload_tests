#!/usr/bin/env bash
# Usage: BW24_CPU=2 BW24_SEED=3037 bash bw24_table.sh /path/to/datasystem > table.csv
# Replay only the two 8192-page snapshots and their releases. No DS SDK or URMA bandwidth is measured.
set -euo pipefail
umask 077
ds=${1:?pass the BW24 DataSystem checkout}
here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/bw24-table.XXXXXXXX")
trap 'rm -rf -- "$tmp"' EXIT
flags=()
extra=
if [[ ${BW24_COUNT_HOT_PATH:-0} == 1 ]]; then
    flags+=(-DBW24_COUNT_HOT_PATH)
    extra=,cycles_u,instructions_u,cache_misses_u,dtlb_load_misses_u
fi
"${CXX:-g++}" "${flags[@]}" -std=c++17 -O2 -pthread -Wall -Wextra -Werror -I"$ds/src" "$here/bw24_table.cpp" -o "$tmp/table"
runner=()
if [[ -n ${BW24_CPU:-} ]]; then runner=(taskset -c "$BW24_CPU"); fi
seed=${BW24_SEED:-3037}
echo 'leg,arm,context,aligned,seed,compact,wide,batch_scope,shared_snapshot,chunks,two_run,dense,direct,direct_slots,storage_bytes,hash_first,hash_second,checked_grants,snapshot_first_us,snapshot_second_us,release_first_us,release_second_us,both_p50_us,both_p99_us'"$extra"
# Each candidate and base run in separate processes, in mirrored order.
arms=(base:00000 wide:00100 compact:01000 both:01100 batch:01110 shared:01111 align:10000 align_wide:10100)
for context in 16384 131072; do
    for leg in 1 2 3 4; do
        for ((i=0; i<${#arms[@]}; ++i)); do
            j=$i
            if ((leg == 2 || leg == 4)); then j=$(("${#arms[@]}" - 1 - i)); fi
            arm=${arms[j]%:*}
            flags=${arms[j]#*:}
            export DS_NATIVE_READ_COMPACT_CHUNKS=${flags:1:1} DS_NATIVE_READ_WIDE_DIRECTORY=${flags:2:1}
            export DS_NATIVE_READ_BATCH_SCOPE=${flags:3:1} DS_NATIVE_READ_SHARED_SNAPSHOT=${flags:4:1}
            row=$("${runner[@]}" "$tmp/table" "$context" "${flags:0:1}" "$seed")
            printf '%s,%s,%s\n' "$leg" "$arm" "$row"
        done
    done
done
