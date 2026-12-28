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
core="$u/lib/urma/core/include"
inc=(-I"$pt")
if [[ -v URMA_INSTALLED_INCLUDE ]]; then
    [[ -n "$URMA_INSTALLED_INCLUDE" && -d "$URMA_INSTALLED_INCLUDE" ]] || {
        echo "URMA_INSTALLED_INCLUDE must be a header directory" >&2
        exit 1
    }
    headers=$(cd "$URMA_INSTALLED_INCLUDE" && pwd)
    inc=(-I"$headers" "${inc[@]}")
    echo 'URMA API headers: installed'
else
    headers=$core
    echo 'URMA API headers: prepared source'
fi
(cd "$headers" && sha256sum urma_api.h urma_types.h)
inc+=(-I"$u/lib/urma/bond/include" -I"$u/common/include" -I"$core")
mkdir -m 700 "$out"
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
(
    unset HS_PERF_CTL_FD HS_PERF_ACK_FD HS_REPLAY HS_BACKOFF HS_JETTYS HS_CPUS HS_ROWS HS_BYTES HS_GROUP HS_SCATTER HS_SPLIT HS_CHAIN HS_DEPTH HS_REQUESTS HS_PAGES
    unset HS_BURST HS_POLL HS_STEPS HS_REUSE HS_GAP HS_WINDOWS HS_TRACE HS_PATTERN HS_START_NS HS_TRIAL HS_PROVIDER_PERF
    "${HOSTCC:-cc}" "${opts[@]}" "${inc[@]}" -pthread -DSPARSE_FAKE "$here/urma_sparse_probe.c" -o "$out/sparse_test"
    "$out/sparse_test" read ok
    if HS_PROVIDER_PERF=1 "$out/sparse_test" read ok >"$out/no-provider.txt" 2>&1; then exit 1; fi
    grep -q 'stage=provider_perf_start ' "$out/no-provider.txt"
    HS_ROWS=1 HS_BYTES=434496 "$out/sparse_test" read ok
    HS_ROWS=24 HS_BYTES=18104 "$out/sparse_test" read ok
    HS_SPLIT=1 HS_DEPTH=65 HS_ROWS=745 "$out/sparse_test" read ok
    HS_ROWS=8192 HS_BYTES=656 HS_CHAIN=32 HS_DEPTH=2048 "$out/sparse_test" read ok
    HS_ROWS=256 HS_BYTES=1968 HS_SCATTER=0 "$out/sparse_test" read ok
    HS_GROUP=13 HS_ROWS=745 "$out/sparse_test" write ok
    HS_PATTERN=1 HS_REQUESTS=4 HS_ROWS=256 HS_PAGES=128 HS_POLL=1 HS_BURST=4 \
        "$out/sparse_test" read ok
    HS_PATTERN=2 HS_REQUESTS=4 HS_ROWS=256 HS_PAGES=128 HS_POLL=64 HS_BURST=4 HS_DEPTH=512 \
        HS_CHAIN=128 HS_TRACE=1 HS_REUSE=1 HS_SPLIT=1 "$out/sparse_test" read ok
    HS_PATTERN=2 HS_ROWS=8192 HS_STEPS=2 HS_DEPTH=512 HS_BURST=2 HS_POLL=32 HS_TRACE=1 \
        HS_WINDOWS=1 HS_CHAIN=32 HS_GAP=584 "$out/sparse_test" read ok > "$out/sparse-gap.txt"
    grep -q '"bytes":28405760,"useful_bytes":19136512,"wrs":16896,"completed":16896,"cqes":16896,"posts":528,' "$out/sparse-gap.txt"
    test "$(grep -c '^SPARSE_WINDOW ' "$out/sparse-gap.txt")" = 2
    HS_PATTERN=2 HS_ROWS=8192 HS_GROUP=13 HS_BURST=2 HS_DEPTH=511 HS_CHAIN=256 HS_STEPS=1 \
        "$out/sparse_test" write ok
    for sq in 2 4 8; do
        for op in read write; do
            group=1 split=1
            if [[ $op == write ]]; then group=13 split=0; fi
            HS_JETTYS=$sq HS_ROWS=745 HS_BURST=3 HS_DEPTH=128 HS_CHAIN=4 HS_GROUP=$group HS_SPLIT=$split \
                HS_STEPS=3 HS_POLL=5 HS_TRACE=1 HS_WINDOWS=1 "$out/sparse_test" "$op" ok >"$out/pool-$op-$sq.txt"
            grep -Fq "\"jettys\":$sq,\"lane_depth\":$((128/sq))," "$out/pool-$op-$sq.txt"
            test "$(grep -c '^SPARSE_WINDOW ' "$out/pool-$op-$sq.txt")" = 3
        done
    done
    HS_JETTYS=4 HS_ROWS=8192 HS_BURST=2 HS_DEPTH=256 HS_CHAIN=32 HS_PATTERN=2 HS_GAP=584 HS_STEPS=2 \
        HS_REUSE=1 HS_POLL=64 "$out/sparse_test" read ok > "$out/pool-gap.txt"
    grep -Fq '"lane_wrs":[4224,4224,4224,4224],"lane_posts":[132,132,132,132]' "$out/pool-gap.txt"
    for item in HS_JETTYS=3:HS_JETTYS HS_DEPTH=63:shards HS_ROWS=16:shards HS_CPUS=0,0:HS_CPUS; do
        if env HS_JETTYS=2 "${item%:*}" "$out/sparse_test" read ok > "$out/pool-invalid.txt" 2>&1; then exit 1; fi
        grep -q "stage=${item#*:} " "$out/pool-invalid.txt"
    done
    for item in cross:completion old:completion duplicate:completion partial:partial foreign:completion missing:content; do
        if HS_JETTYS=4 HS_BURST=2 "$out/sparse_test" read "${item%:*}" > "$out/pool-${item%:*}.txt" 2>&1; then exit 1; fi
        grep -q "stage=${item#*:} " "$out/pool-${item%:*}.txt"
    done
    for op in read write; do
        HS_REPLAY=1 HS_REUSE=1 HS_JETTYS=4 HS_TRACE=1 HS_WINDOWS=1 HS_STEPS=16 HS_CHAIN=8 HS_BACKOFF=8 \
            "$out/sparse_test" "$op" slow > "$out/replay-$op.txt"
        grep -Fq '"warmup_steps":4,"verified_steps":0,"postflight_steps":1' "$out/replay-$op.txt"
        grep -Fq '"final_verified":true,"verified":false' "$out/replay-$op.txt"
        grep -Eq '"backoff_events":[1-9]' "$out/replay-$op.txt"
        test "$(grep -c '^SPARSE_WINDOW ' "$out/replay-$op.txt")" = 16
    done
    if HS_PERF_CTL_FD=3 "$out/sparse_test" read ok > "$out/perf-pair.txt" 2>&1; then exit 1; fi
    grep -q 'stage=perf_pair ' "$out/perf-pair.txt"
    mkfifo "$out/control" "$out/ack"
    exec {control}<>"$out/control" {ack}<>"$out/ack"
    rm "$out/control" "$out/ack"
    HS_REPLAY=1 HS_REUSE=1 HS_PERF_CTL_FD=$control HS_PERF_ACK_FD=$ack \
        "$out/sparse_test" read ok > "$out/replay-control.txt" 2>&1 &
    pid=$!
    IFS= read -r -t 6 -u "$control" command && [[ $command == enable ]] || exit 1
    printf 'ack\n\0' >&"$ack"
    IFS= read -r -t 6 -u "$control" command && [[ $command == disable ]] || exit 1
    printf 'ack\n' >&"$ack"
    wait "$pid"
    grep -Fq '"perf_control":1' "$out/replay-control.txt"
    HS_PERF_CTL_FD=$control HS_PERF_ACK_FD=$ack "$out/sparse_test" read ok > "$out/perf-bad.txt" 2>&1 &
    pid=$!
    IFS= read -r -t 6 -u "$control" command && [[ $command == enable ]] || exit 1
    printf 'bad\n' >&"$ack"
    if wait "$pid"; then exit 1; fi
    grep -q 'stage=perf_ack ' "$out/perf-bad.txt"
    exec {control}>&- {ack}>&-
    for item in old_replay:completion no_replay:content final_guard:guard no_postflight:content; do
        if HS_REPLAY=1 HS_REUSE=1 HS_STEPS=4 HS_JETTYS=2 "$out/sparse_test" read "${item%:*}" \
            > "$out/replay-${item%:*}.txt" 2>&1; then exit 1; fi
        grep -q "stage=${item#*:} " "$out/replay-${item%:*}.txt"
        if grep -q SPARSE_RESULT "$out/replay-${item%:*}.txt"; then exit 1; fi
    done
    for item in HS_REUSE=0:replay HS_STEPS=1:replay HS_BACKOFF=257:HS_BACKOFF; do
        if env HS_REPLAY=1 HS_REUSE=1 "${item%:*}" "$out/sparse_test" read ok >"$out/replay-bad.txt" 2>&1; then exit 1; fi
        grep -q "stage=${item#*:} " "$out/replay-bad.txt"
    done
    for item in partial:partial error:status missing:content guard:guard old:completion duplicate:completion \
                receive:completion foreign:completion poll:poll; do
        fault=${item%:*}
        if "$out/sparse_test" read "$fault" > "$out/sparse-$fault.txt" 2>&1; then
            echo "missed sparse case: $fault" >&2
            exit 1
        fi
        grep -q "stage=${item#*:} " "$out/sparse-$fault.txt"
    done
    if HS_GROUP=2 "$out/sparse_test" read ok > "$out/illegal-read.txt" 2>&1; then exit 1; fi
    grep -q 'stage=shape ' "$out/illegal-read.txt"
    if HS_PATTERN=2 HS_GAP=584 HS_ROWS=8192 "$out/sparse_test" write ok > "$out/illegal-gap.txt" 2>&1; then exit 1; fi
    grep -q 'stage=shape ' "$out/illegal-gap.txt"
    if HS_ROWS=65536 HS_BURST=8 "$out/sparse_test" read ok > "$out/overflow.txt" 2>&1; then exit 1; fi
    grep -q 'stage=shape ' "$out/overflow.txt"
    if HS_START_NS=1 "$out/sparse_test" read ok > "$out/expired.txt" 2>&1; then exit 1; fi
    grep -q 'stage=start_time ' "$out/expired.txt"
    "${HOSTCC:-cc}" "${opts[@]}" "${inc[@]}" -pthread "$here/urma_sparse_peer_test.c" -o "$out/sparse_peer_test"
    for op in read write; do
        HS_TRIAL=4294967295 "$out/sparse_peer_test" "$op" ok > "$out/peer-$op.txt"
        test "$(grep -c '"trial":4294967295' "$out/peer-$op.txt")" = 2
        HS_JETTYS=4 HS_CHAIN=4 "$out/sparse_peer_test" "$op" ok > "$out/pool-peer-$op.txt"
        test "$(grep -c '"jettys":4' "$out/pool-peer-$op.txt")" = 2
    done
    for op in read write; do
        HS_REPLAY=1 HS_REUSE=1 HS_BACKOFF=16 HS_JETTYS=4 HS_CHAIN=4 "$out/sparse_peer_test" "$op" slow \
            > "$out/replay-peer-$op.txt"
        test "$(grep -c '"final_verified":true,"verified":false' "$out/replay-peer-$op.txt")" = 2
        test "$(grep -Ec '"final_verify_ns":[1-9].*"postflight_verify_ns":[1-9]' "$out/replay-peer-$op.txt")" = 1
    done
    for item in mode_mismatch:sync no_postflight:content final_guard:guard; do
        if HS_REPLAY=1 HS_REUSE=1 "$out/sparse_peer_test" write "${item%:*}" \
            > "$out/peer-${item%:*}.txt" 2>&1; then exit 1; fi
        grep -q "stage=${item#*:} " "$out/peer-${item%:*}.txt"
        if grep -q SPARSE_RESULT "$out/peer-${item%:*}.txt"; then exit 1; fi
    done
    for item in mismatch:sync missing:content; do
        if "$out/sparse_peer_test" write "${item%:*}" > "$out/peer-${item%:*}.txt" 2>&1; then exit 1; fi
        grep -q "stage=${item#*:} " "$out/peer-${item%:*}.txt"
        if grep -q SPARSE_RESULT "$out/peer-${item%:*}.txt"; then exit 1; fi
    done
    echo 'Sparse feedback passed (full and replay, single and 2/4/8 SQ, bad shapes, completion faults, paired READ and WRITE)'
)
read -r -a extra <<< "${TAIL_CFLAGS:-}"
read -r -a link <<< "${TAIL_LDFLAGS:--L/usr/lib64/urma}"
# The hash-pinned perftest sizes local, remote and receive vectors identically.
# The sparse probe always addresses one remote range and posts no receives.
resources="$out/sparse_resources.c"
# Private send JFC per Jetty. The shared segment carries one batch split across all SQs.
sed -e '316,318d' -e '355,363d' -e '773,774c\
    ctx->buf_len = ctx->buf_size * PERFTEST_BUF_NUM;' \
    -e 's/cfg->sge_num > ctx->dev_attr.dev_cap.max_jfs_sge/cfg->sge_num + !!cfg->use_bonding > ctx->dev_attr.dev_cap.max_jfs_sge/' \
    -e 's/cfg->sge_num > ctx->dev_attr.dev_cap.max_jfr_sge/1u + !!cfg->use_bonding > ctx->dev_attr.dev_cap.max_jfr_sge/' \
    -e 's/cfg->sge_num > ctx->dev_attr.dev_cap.max_jfs_rsge/1u > ctx->dev_attr.dev_cap.max_jfs_rsge/' \
    -e 's/jfs_cfg->max_rsge = cfg->sge_num;/jfs_cfg->max_rsge = 1;/' \
    -e 's/jfr_cfg->max_sge = cfg->sge_num;/jfr_cfg->max_sge = 1;/' \
    -e 's/\.bonding_level = cfg->single_path ?/.bonding_level = (cfg->single_path || (getenv("HS_LEVEL") \&\& !strcmp(getenv("HS_LEVEL"), "port"))) ?/' \
    "$pt/perftest_resources.c" > "$resources"
grep -q 'bonding_level = .*getenv("HS_LEVEL")' "$resources"
if grep -Fq 'ctx->jfc_s[i] = ctx->jfc_s[0]' "$resources"; then exit 1; fi
grep -Fq 'ctx->buf_len = ctx->buf_size * PERFTEST_BUF_NUM;' "$resources"
sha256sum "$resources"
for probe in urma_tail_probe urma_sparse_probe; do
    source_file="$pt/perftest_resources.c"
    if [[ "$probe" == urma_sparse_probe ]]; then source_file="$resources"; fi
    "${CC:-cc}" "${opts[@]}" "${extra[@]}" -DUB_ARCH_ARM64 -march=armv8-a+crc "${inc[@]}" \
        "$here/$probe.c" "$pt"/perftest_{parameters,communication}.c "$source_file" \
        "${link[@]}" -l:liburma.so.0 -l:liburma_common.so.0 -pthread -ldl -lm -lrt -o "$out/$probe"
    sha256sum "$out/$probe"
done
