#!/usr/bin/env bash
# Compile an isolated B089 diagnostic against the existing URMA installation.
set -euo pipefail
root=${1:?usage: bash build_urma_tail_probe.sh PREPARED_B089_SOURCE NEW_OUTPUT_DIRECTORY}
out=${2:?please specify a new output directory}
here=$(cd "$(dirname "$0")" && pwd)
u=$(cd "$root/src/urma" && pwd)
pt=$u/tools/urma_perftest
(
    cd "$pt"
    sha256sum --check <<'SHA'
984c575ba198831d56aa5da8c099a3ffa3462886774882a05c9ca6967f552894  perftest_communication.c
bd2e7bd7a7426b1993d4aebdd11e2c777bbb9ad47a3135c16674d593626298bb  perftest_parameters.c
a4a39ba550b41e5782a888eb93a8da73c42ad406a0d4d1b667f80625285c41b9  perftest_resources.c
30d17cbfb3106dc5c13e955ac164993f0024a1507342a053ebc71a5ff2a2e026  perftest_communication.h
bcf2839822d5707a256e89e8a6927b5e01551f2b025152be6f330865072f091b  perftest_parameters.h
ec1f95bc78b565c5b2e961d84d0a6649de71167a001ba9b73b0a032d12425de1  perftest_resources.h
SHA
)
mkdir -m 700 "$out"
inc=(-I"$pt" -I"$u/lib/urma/core/include" -I"$u/lib/urma/bond/include" -I"$u/common/include")
opts=(-std=gnu99 -O2 -fno-strict-aliasing -Wall -Werror)
"${HOSTCC:-cc}" "${opts[@]}" "${inc[@]}" -DCPU_TAIL_TEST "$here/urma_tail_probe.c" -o "$out/feedback_test"
for mode in 0 1 2; do
    "$out/feedback_test" good "$mode" > "$out/feedback-$mode.txt"
    expected=2048
    if [[ $mode == 2 ]]; then expected=64; fi
    grep -q "\"cqes\":$expected," "$out/feedback-$mode.txt"
done
for item in partial:bad_wr_index error:status missing:data_or_guard guard:data_or_guard stale:wrong_cqe; do
    fault=${item%:*}
    if "$out/feedback_test" "$fault" 2 > "$out/$fault.txt" 2>&1; then
        echo "missed negative case: $fault" >&2
        exit 1
    fi
    grep -q "stage=${item#*:} " "$out/$fault.txt"
done
echo 'Synthetic completion checks passed (3 policies, 5 negative cases)'
read -r -a extra <<< "${TAIL_CFLAGS:-}"
read -r -a link <<< "${TAIL_LDFLAGS:--L/usr/lib64/urma}"
"${CC:-cc}" "${opts[@]}" "${extra[@]}" -DUB_ARCH_ARM64 -march=armv8-a+crc "${inc[@]}" \
    "$here/urma_tail_probe.c" "$pt"/perftest_{parameters,resources,communication}.c \
    "${link[@]}" -l:liburma.so.0 -l:liburma_common.so.0 -pthread -ldl -lm -lrt -o "$out/urma_tail_probe"
sha256sum "$out/urma_tail_probe"
