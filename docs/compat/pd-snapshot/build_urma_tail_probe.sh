#!/usr/bin/env bash
# Compile an isolated B089/B131 diagnostic against the existing URMA installation.
set -euo pipefail
root=${1:?usage: bash build_urma_tail_probe.sh PREPARED_UMDK_SOURCE NEW_OUTPUT_DIRECTORY}
out=${2:?please specify a new output directory}
here=$(cd "$(dirname "$0")" && pwd)
u=$(cd "$root/src/urma" && pwd)
pt=$u/tools/urma_perftest
if [[ -f $pt/perftest_mgmt_tcp.c ]]; then
    (cd "$pt" && sha256sum --check "$here/bw8_b131.sha256")
    frontend=(-DHS_PERFTEST_B131 -ffunction-sections -Wl,--gc-sections)
    mgmt=("$pt"/perftest_{mgmt,mgmt_tcp,mgmt_ub,log}.c "$here/bw8_b131_mgmt.c")
else
    frontend=()
    mgmt=("$pt/perftest_communication.c")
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
fi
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
provider_opts=()
case "${HS_BUILD_PROVIDER:-0}" in
    0) ;;
    1)
        if [[ -z ${URMA_INSTALLED_INCLUDE:-} || ! -f "$headers/urma_provider.h" ]]; then
            echo 'HS_BUILD_PROVIDER=1 requires URMA_INSTALLED_INCLUDE with urma_provider.h' >&2
            exit 1
        fi
        (cd "$headers" && sha256sum urma_provider.h)
        provider_opts=(-DHS_ENABLE_PROVIDER)
        ;;
    *) echo 'HS_BUILD_PROVIDER must be 0 or 1' >&2; exit 1 ;;
esac
inc+=(-I"$u/lib/urma/bond/include" -I"$u/common/include" -I"$core")
mkdir -m 700 "$out"
opts=("${frontend[@]}" -std=gnu99 -O2 -fno-strict-aliasing -Wall -Werror)
log_src=()
if [[ -f $pt/perftest_mgmt_tcp.c ]]; then log_src=("$pt/perftest_log.c"); fi
"${HOSTCC:-cc}" "${opts[@]}" "${inc[@]}" -pthread -ffunction-sections -fdata-sections \
    "$here/bw15_parse_test.c" "$pt/perftest_parameters.c" "$u/common/ub_util.c" "${log_src[@]}" \
    -Wl,--gc-sections,--wrap=perftest_parse_args -lm -o "$out/bw15_parse_test"
"$out/bw15_parse_test"
"${HOSTCC:-cc}" "${opts[@]}" "${inc[@]}" -DCPU_TAIL_TEST "$here/urma_tail_probe.c" -o "$out/feedback_test"
if [[ ${HS_BUILD_PROVIDER:-0} == 1 ]]; then
    "${HOSTCC:-cc}" "${opts[@]}" "${inc[@]}" "$here/urma_sparse_dispatch_test.c" -o "$out/dispatch_test"
    "$out/dispatch_test"
    for mode in bond queue ops; do
        if "$out/dispatch_test" "$mode"; then exit 1; else test "$?" = 2; fi
    done
fi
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
    unset HS_THP_POLICY HS_DEST_REG_MIB
    unset HS_PAGE_KIB HS_PAGE_COUNT HS_PAGE_ORDER HS_UNIQUE_ROWS
    unset HS_SQ_REUSE HS_FAKE_JFS HS_PROGRESS HS_LINEAR_CQ
    unset HS_SHARED_JFC HS_PLAN_BANKS HS_REPEAT_BANK HS_SOURCE_OFFSET HS_REFILL_POSTS
    unset HS_SCHEDULE HS_QUEUE_STATS HS_PACK_ROWS HS_SCHEDULE_AUDIT
    unset HS_BW8_EXCLUSIVE HS_BW8_PROVIDER_SO HS_CQE_GROUP HS_ORDER_GROUP HS_DB_GROUP HS_WQE_REPLAY
    unset HS_PLACE_CPU HS_NUMA_NODE HS_SOURCE_ORDER HS_BW9_FILE HS_BW9_COUNT HS_BW9_RANK
    unset HS_SOURCE_SEED HS_REG_MIB HS_ISSUERS HS_STREAM HS_HUGE_MIB HS_MEMORY HS_DISPATCH HS_WORKSET HS_OFFSET HS_STRIDE HS_SLOTS
    unset HS_PERF_CTL_FD HS_PERF_ACK_FD HS_REPLAY HS_BACKOFF HS_JETTYS HS_CPUS HS_ROWS HS_BYTES HS_GROUP HS_SCATTER HS_SPLIT HS_CHAIN HS_DEPTH HS_REQUESTS HS_PAGES
    unset HS_BURST HS_POLL HS_STEPS HS_REUSE HS_GAP HS_WINDOWS HS_TRACE HS_PATTERN HS_START_NS HS_TRIAL HS_PROVIDER_PERF
    "${HOSTCC:-cc}" "${opts[@]}" "${inc[@]}" -pthread -DSPARSE_FAKE "$here/urma_sparse_probe.c" -ldl -o "$out/sparse_test"
    HS_BW10_TEST_BIN="$out/sparse_test" python3 -B "$here/test_bw10_probe.py"
    HS_BW11_TEST_BIN="$out/sparse_test" python3 -B "$here/test_bw11_probe.py"
    "$out/sparse_test" read ok
    if HS_PROVIDER_PERF=1 "$out/sparse_test" read ok >"$out/no-provider.txt" 2>&1; then exit 1; fi
    grep -q 'stage=provider_perf_start ' "$out/no-provider.txt"
    HS_ROWS=256 HS_STEPS=3 HS_MEMORY=1 HS_STRIDE=65536 HS_SLOTS=512 HS_SOURCE_SEED=1337 HS_REUSE=1 \
        HS_BURST=2 HS_STREAM=1 HS_REPLAY=1 "$out/sparse_test" write rolling >"$out/sparse-memory.txt"
    grep -q '^SPARSE_MEMORY .*"stride":65536,"seed":1337,"region_bytes":33554432' "$out/sparse-memory.txt"
    for item in HS_SLOTS=511 HS_STRIDE=128 HS_HUGE_MIB=3 HS_DISPATCH=1; do
        if env "$item" HS_MEMORY=1 HS_REPLAY=1 HS_REUSE=1 "$out/sparse_test" read ok > "$out/refuse.txt" 2>&1; then exit 1; fi
        grep -q '^SPARSE_FAILURE ' "$out/refuse.txt"
    done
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
    "${HOSTCC:-cc}" "${opts[@]}" "${inc[@]}" -pthread "$here/urma_sparse_peer_test.c" -ldl -o "$out/sparse_peer_test"
    HS_BW13_TEST_BIN="$out/sparse_test" HS_BW13_PEER_BIN="$out/sparse_peer_test" python3 -B "$here/test_bw13_jfc.py" Mock
    HS_BW10_TEST_BIN="$out/sparse_test" HS_BW13_PEER_BIN="$out/sparse_peer_test" python3 -B "$here/test_bw15_sq.py"
    HS_BW10_TEST_BIN="$out/sparse_test" HS_BW13_PEER_BIN="$out/sparse_peer_test" python3 -B "$here/test_bw16_raw.py"
    HS_BW13_TEST_BIN="$out/sparse_test" HS_BW13_PEER_BIN="$out/sparse_peer_test" python3 -B "$here/test_bw17_pages.py"
    (
        export HS_PLAN_BANKS=3 HS_REPLAY=1 HS_REUSE=1 HS_STREAM=1 HS_JETTYS=2 HS_ISSUERS=1
        export HS_STEPS=8 HS_QUEUE_STATS=1 HS_SOURCE_OFFSET=60 HS_CHAIN=32
        HS_REFILL_POSTS=1 "$out/sparse_peer_test" read ok > "$out/rotate-base.txt"
        export HS_BW8_EXCLUSIVE=1
        HS_SCHEDULE=1 HS_CHAIN=128 HS_ORDER_GROUP=2 "$out/sparse_peer_test" read ok > "$out/rotate-aiv.txt"
        HS_SCHEDULE=2 HS_CQE_GROUP=16 "$out/sparse_peer_test" read ok > "$out/rotate-pull.txt"
        for kind in base aiv pull; do
            test "$(grep -c '"bank_validation_steps":3' "$out/rotate-$kind.txt")" = 2
            grep -q '"retire_ns_wr":' "$out/rotate-$kind.txt"
            grep -q '"unique_rows":1536' "$out/rotate-$kind.txt"
        done
        if "$out/sparse_peer_test" read bank_mismatch > "$out/rotate-reject.txt" 2>&1; then exit 1; fi
        grep -q 'stage=sync ' "$out/rotate-reject.txt"
    )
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
    (
        export HS_STREAM=1 HS_REPLAY=1 HS_REUSE=1 HS_BURST=3 HS_STEPS=16 HS_CHAIN=4
        export HS_JETTYS=4 HS_POLL=7 HS_DEPTH=64 HS_ROWS=745 HS_TRACE=1 HS_WINDOWS=1
        for op in read write; do
            group=1 split=1
            if [[ $op == write ]]; then group=13 split=0; fi
            log="$out/stream-$op.txt"
            HS_GROUP=$group HS_SPLIT=$split "$out/sparse_test" "$op" rolling > "$log"
            test "$(grep -c '^SPARSE_STREAM ' "$log")" = 1
            if grep -q '^SPARSE_WINDOW ' "$log"; then exit 1; fi
            grep -Fq '"p50_ns":null,"p99_ns":null' "$log"
            grep -Fq '"steps":16,"ring_slots":3,"crossings":60,"slot_stalls":0' "$log"
            grep -Fq '"final_verified":true,"verified":false' "$log"
            "$out/sparse_peer_test" "$op" rolling > "$out/stream-peer-$op.txt"
            test "$(grep -c '"stream":1' "$out/stream-peer-$op.txt")" = 2
        done
        grep -Fq '"wrs":35760,"posts":8976,"bytes":20883840' "$out/stream-read.txt"
        grep -Fq '"wrs":2784,"posts":720,"bytes":20883840' "$out/stream-write.txt"
        HS_JETTYS=1 HS_ISSUERS=1 "$out/sparse_test" read rolling > "$out/stream-one.txt"
        grep -Eq '"all_issuers_ns":[1-9][0-9]*,"issuer_cpu_ns_list":\[[1-9][0-9]*\]' "$out/stream-one.txt"
        grep -Eq '"crossed":15,"pending_sum":[1-9][0-9]*,"drains":0,"full_polls":[1-9]' "$out/stream-one.txt"
        for issuers in 1 2; do
            for op in read write; do
                group=1
                if [[ $op == write ]]; then group=13; fi
                log="$out/rotate-$issuers-$op.txt"
                HS_ISSUERS=$issuers HS_GROUP=$group "$out/sparse_test" "$op" rotate > "$log"
                grep -Fq '"stream":1,"issuers":'"$issuers" "$log"
                grep -Fq '"cpu_ns":null' "$log"
                grep -Fq '"crossings":60' "$log"
                grep -Fq '"lane_turns":[' "$log"
                grep -Eq '"pending_sum":[1-9][0-9]*,"drains":[0-9]+,"full_polls":[1-9]' "$log"
                if [[ $issuers == 1 ]]; then
                    grep -Eq '"all_issuers_ns":[1-9][0-9]*,"issuer_cpu_ns_list":\[[1-9][0-9]*\]' "$log"
                fi
                HS_ISSUERS=$issuers "$out/sparse_peer_test" "$op" rotate > "$out/rotate-peer-$issuers-$op.txt"
                test "$(grep -c '"final_verified":true,"verified":false' "$out/rotate-peer-$issuers-$op.txt")" = 2
            done
        done
        HS_ROWS=8192 HS_STEPS=3 HS_JETTYS=8 HS_ISSUERS=2 HS_CHAIN=32 HS_DEPTH=120000 HS_BURST=4 \
            "$out/sparse_test" read rotate > "$out/stream-depth.txt"
        grep -Fq '"jettys":8,"lane_depth":15000' "$out/stream-depth.txt"
        HS_ISSUERS=2 HS_BACKOFF=16 "$out/sparse_test" read slow > "$out/stream-idle.txt"
        grep -Eq '"backoff_events":[1-9]' "$out/stream-idle.txt"
        for item in HS_ISSUERS=3 HS_ISSUERS=8 HS_ISSUERS=0; do
            if env "$item" "$out/sparse_test" read ok > "$out/stream-width.txt" 2>&1; then exit 1; fi
            grep -q 'stage=HS_ISSUERS ' "$out/stream-width.txt"
        done
        HS_ISSUERS=2 HS_REPLAY=0 HS_STREAM=0 "$out/sparse_test" read rotate > "$out/shared-checked.txt"
        grep -q '^SPARSE_RESULT .*"issuers":2.*"verified":true' "$out/shared-checked.txt"
        if HS_ISSUERS=2 "$out/sparse_peer_test" write issuer_mismatch > "$out/stream-issuers.txt" 2>&1; then exit 1; fi
        grep -q 'stage=sync ' "$out/stream-issuers.txt"
        HS_ROWS=128 HS_STEPS=128 "$out/sparse_test" read held > "$out/stream-held.txt"
        grep -Eq '"slot_stalls":[1-9]' "$out/stream-held.txt"
        HS_ROWS=8192 HS_GAP=584 HS_PATTERN=2 HS_BURST=2 HS_STEPS=3 HS_DEPTH=256 HS_CHAIN=32 \
            "$out/sparse_test" read rolling > "$out/stream-gap.txt"
        grep -Fq '"wrs":25344,"posts":792,"bytes":42608640,"useful_bytes":28704768' "$out/stream-gap.txt"
        for item in old_replay:completion stream_future:completion stream_duplicate:completion \
                    no_replay:content final_guard:guard no_postflight:content; do
            log="$out/stream-${item%:*}.txt"
            if "$out/sparse_test" read "${item%:*}" > "$log" 2>&1; then exit 1; fi
            grep -q "stage=${item#*:} " "$log"
            if grep -q '^SPARSE_RESULT ' "$log"; then exit 1; fi
        done
        for item in HS_REPLAY=0 HS_BURST=1; do
            if env "$item" "$out/sparse_test" read ok > "$out/stream-shape.txt" 2>&1; then exit 1; fi
            grep -q 'stage=stream ' "$out/stream-shape.txt"
        done
        if "$out/sparse_peer_test" write stream_mismatch > "$out/stream-mismatch.txt" 2>&1; then exit 1; fi
        grep -q 'stage=sync ' "$out/stream-mismatch.txt"
    )
    (
        export HS_STREAM=1 HS_REPLAY=1 HS_REUSE=1 HS_BURST=3 HS_STEPS=16 HS_CHAIN=4
        export HS_JETTYS=4 HS_ISSUERS=2 HS_POLL=7 HS_DEPTH=128 HS_ROWS=745 HS_TRACE=1
        export HS_BW8_EXCLUSIVE=1
        log="$out/group-control.txt"
        HS_ORDER_GROUP=4 "$out/sparse_test" read rotate > "$log"
        grep -Fq '"wrs":35760,"completed":35760,"cqes":35760,"posts":8976' "$log"
        grep -Fq '"order_group":4,"per_wr_status":true' "$log"
        grep -Fq '"private_provider":false,"wqe_stats":null' "$log"
        HS_CQE_GROUP=4 "$out/sparse_test" read rotate > "$out/group-stock.txt"
        grep -Fq '"wrs":35760,"completed":35760,"cqes":2304,"posts":8976' "$out/group-stock.txt"
        grep -Fq '"lane_cqes":[576,576,576,576],"inferred_wrs":33456' "$out/group-stock.txt"
        for item in 0:35760 1:8976 2:4560 4:2304 8:1152; do
            for db in 1:11781 2:5985 4:3024 8:1512; do
                log="$out/group-${item%:*}-db-${db%:*}.txt"
                HS_WQE_REPLAY=1 HS_CQE_GROUP=${item%:*} HS_DB_GROUP=${db%:*} "$out/sparse_test" read rotate > "$log"
                grep -Fq "\"completed\":35760,\"cqes\":${item#*:},\"posts\":8976" "$log"
                grep -Fq "\"wqe_stats\":{\"prepared\":2235,\"posts\":${db#*:},\"wrs\":46935,\"doorbells\":${db#*:}," "$log"
                grep -Fq '"final_verified":true,"verified":false' "$log"
            done
        done
        HS_STEPS=3 HS_WQE_REPLAY=1 HS_CQE_GROUP=2 HS_DB_GROUP=4 HS_JETTYS=1 HS_ISSUERS=1 HS_ROWS=8192 HS_CHAIN=256 HS_DEPTH=2048 \
            "$out/sparse_test" read rolling > "$out/group-large.txt"
        grep -Fq '"completed":73728,"cqes":144,"posts":288' "$out/group-large.txt"
        HS_ROWS=17 HS_CQE_GROUP=64 HS_DEPTH=32 HS_CHAIN=4 HS_STEPS=3 HS_POLL=1 "$out/sparse_test" read rolling > "$out/group-ragged.txt"
        grep -Fq '"completed":153,"cqes":36,"posts":45' "$out/group-ragged.txt"
        for item in non_tail:group_completion prefix_error:status tail_duplicate:group_completion late_error:late_completion \
                    out_of_order:group_completion old_replay:group_completion stream_future:group_completion \
                    cross:group_completion error:status foreign:completion partial:partial poll:poll \
                    final_guard:guard no_replay:content no_postflight:content; do
            log="$out/group-fault-${item%:*}.txt"
            if HS_CQE_GROUP=2 "$out/sparse_test" read "${item%:*}" >"$log" 2>&1; then exit 1; fi
            grep -q "stage=${item#*:} " "$log"
            if grep -q SPARSE_RESULT "$log"; then exit 1; fi
        done
        if HS_ORDER_GROUP=2 "$out/sparse_test" read out_of_order > "$out/group-order-error.txt" 2>&1; then exit 1; fi
        grep -q 'stage=order_completion ' "$out/group-order-error.txt"
        for item in load_fail:wqe_load prepare_fail:wqe_prepare post_fail:wqe_post release_fail:wqe_release \
                    bad_db:wqe_stats deferred:wqe_stats; do
            log="$out/wqe-fault-${item%:*}.txt"
            if HS_CQE_GROUP=2 HS_WQE_REPLAY=1 HS_DB_GROUP=4 "$out/sparse_test" read "${item%:*}" >"$log" 2>&1; then exit 1; fi
            grep -q "stage=${item#*:} " "$log"
            if grep -q SPARSE_RESULT "$log"; then exit 1; fi
        done
        for item in HS_CQE_GROUP=3 HS_CQE_GROUP=16 HS_DB_GROUP=3 HS_ORDER_GROUP=1 HS_SPLIT=1 HS_STREAM=0 \
                    HS_BW8_EXCLUSIVE=0 HS_BURST=1 HS_PROVIDER_PERF=1 HS_DISPATCH=1; do
            if HS_CQE_GROUP=2 env "$item" "$out/sparse_test" read ok >"$out/group-refuse.txt" 2>&1; then exit 1; fi
            grep -q '^SPARSE_FAILURE ' "$out/group-refuse.txt"
        done
        if HS_CQE_GROUP=1 "$out/sparse_test" write ok >"$out/group-write.txt" 2>&1; then exit 1; fi
        grep -q 'stage=exclusive_read ' "$out/group-write.txt"
        HS_CQE_GROUP=2 HS_DB_GROUP=4 "$out/sparse_peer_test" read rotate > "$out/group-stock-merged.txt"
        grep -Fq '"submit_calls":768' "$out/group-stock-merged.txt"
        HS_CQE_GROUP=4 HS_WQE_REPLAY=1 HS_DB_GROUP=2 "$out/sparse_peer_test" read rotate > "$out/group-peer.txt"
        test "$(grep -c '"wqe_replay":true,"db_group":2,"cqe_group":4,"order_group":0,"per_wr_status":false' "$out/group-peer.txt")" = 2
        for fault in group_mismatch db_mismatch wqe_mismatch; do
            if HS_CQE_GROUP=2 "$out/sparse_peer_test" read "$fault" >"$out/group-$fault.txt" 2>&1; then exit 1; fi
            grep -q 'stage=sync ' "$out/group-$fault.txt"
        done
    )
    (
        export HS_MEMORY=1 HS_SOURCE_SEED=1337 HS_REPLAY=1 HS_REUSE=1 HS_JETTYS=4 HS_ROWS=745
        export HS_DEPTH=128 HS_CHAIN=16 HS_BURST=3 HS_STEPS=3 HS_WINDOWS=1 HS_TRACE=1 HS_POLL=5
        HS_PLACE_CPU=$(python3 -B -c "import os; print(min(os.sched_getaffinity(0)))")
        export HS_PLACE_CPU
        for order in 1 2; do
            log="$out/ordered-$order.txt"
            HS_SOURCE_ORDER=$order HS_ISSUERS=$order "$out/sparse_test" read rotate > "$log"
            grep -q '"mode":"first-touch"' "$log"
            test "$(grep -c '^SPARSE_WINDOW .*"issuer_cpu_ns":[1-9].*"cpu_ns":null.*"issuer":0' "$log")" = 3
            grep -q '^SPARSE_RESULT .*"final_verified":true' "$log"
        done
        grep -q '"source_order":"sorted"' "$out/ordered-1.txt"
        grep -q '"source_order":"mapped"' "$out/ordered-2.txt"
        HS_SOURCE_ORDER=2 HS_ISSUERS=1 HS_STREAM=1 "$out/sparse_test" read rotate > "$out/stream-mapped.txt"
        if HS_ISSUERS=1 HS_POLL=1 "$out/sparse_test" read stream_duplicate > "$out/replay-dup.txt" 2>&1; then exit 1; fi
        grep -q 'stage=completion ' "$out/replay-dup.txt"
        if HS_SOURCE_ORDER=2 HS_SOURCE_SEED=0 "$out/sparse_test" read ok > "$out/order-bad.txt" 2>&1; then exit 1; fi
        grep -q 'stage=source_order ' "$out/order-bad.txt"
    )
    echo 'First-touch, ordered READ, per-window shared issuer rotation and duplicate rejection passed'
    echo 'Isolated group-tail checks passed (ordered control, mock replay, CQ/DB combinations, uneven tails and fault cases)'
    echo 'Sparse feedback passed (full, replay and stream, single, 2/4/8 SQ and 1/2 issuers, bad shapes, completion faults, paired READ and WRITE)'
)
read -r -a extra <<< "${TAIL_CFLAGS:-}"
read -r -a link <<< "${TAIL_LDFLAGS:--L/usr/lib64/urma}"
# The hash-pinned perftest sizes local, remote and receive vectors identically.
# The sparse probe always addresses one remote range and posts no receives.
resources="$out/sparse_resources.c"
# Private send JFC per Jetty. The shared segment carries one batch split across all SQs.
if [[ -f $pt/perftest_mgmt_tcp.c ]]; then
    python3 -B "$here/bw8_b131.py" "$pt/perftest_resources.c" "$resources"
    grep -Fq 'uint32_t max_rsge = 1u + (cfg->enable_notify ? 1 : 0);' "$resources"
else
sed -e '316,318d' -e '355,363d' -e '773,774c\
    extern uint64_t sparse_registered_bytes(uint64_t);\
    ctx->buf_len = sparse_registered_bytes(ctx->buf_size * PERFTEST_BUF_NUM);' \
    -e 's/cfg->sge_num > ctx->dev_attr.dev_cap.max_jfs_sge/cfg->sge_num + !!cfg->use_bonding > ctx->dev_attr.dev_cap.max_jfs_sge/' \
    -e 's/cfg->sge_num > ctx->dev_attr.dev_cap.max_jfr_sge/1u + !!cfg->use_bonding > ctx->dev_attr.dev_cap.max_jfr_sge/' \
    -e 's/cfg->sge_num > ctx->dev_attr.dev_cap.max_jfs_rsge/1u > ctx->dev_attr.dev_cap.max_jfs_rsge/' \
    -e 's/jfs_cfg->max_rsge = cfg->sge_num;/jfs_cfg->max_rsge = 1;/' \
    -e 's/jfr_cfg->max_sge = cfg->sge_num;/jfr_cfg->max_sge = 1;/' \
    -e 's/\.bonding_level = cfg->single_path ?/.bonding_level = (cfg->single_path || (getenv("HS_LEVEL") \&\& !strcmp(getenv("HS_LEVEL"), "port"))) ?/' \
    "$pt/perftest_resources.c" > "$resources"
grep -q 'bonding_level = .*getenv("HS_LEVEL")' "$resources"
fi
if grep -Fq 'ctx->jfc_s[i] = ctx->jfc_s[0]' "$resources"; then exit 1; fi
grep -Fq 'ctx->buf_len = sparse_registered_bytes(ctx->buf_size * PERFTEST_BUF_NUM);' "$resources"
python3 -B - "$resources" <<'PYHOOK'
from pathlib import Path
import sys
path = Path(sys.argv[1])
source = path.read_text()
alloc = "ctx->local_buf[i] = memalign(ctx->page_size, ctx->buf_len);"
if source.count(alloc) != 1:
    raise SystemExit("unrecognized data allocation")
source = source.replace(alloc, "extern size_t sparse_buffer_alignment(size_t);\n"
                        "                ctx->local_buf[i] = memalign(sparse_buffer_alignment(ctx->page_size), ctx->buf_len);")
for expr, hook in (
    ("ctx->local_buf[i] = ub_hugemalloc(ctx->buf_len, cfg->huge_page, NULL);",
     "extern void *sparse_huge_alloc(uint64_t); ctx->local_buf[i] = sparse_huge_alloc(ctx->buf_len);"),
    ("ret = ub_hugefree(ctx->local_buf[j], ctx->buf_len);",
     "extern int sparse_huge_free(void *, uint64_t); ret = sparse_huge_free(ctx->local_buf[j], ctx->buf_len);"),
):
    if source.count(expr) != 1:
        raise SystemExit("unrecognized HugeTLB registration")
    source = source.replace(expr, hook)
bind = "jetty_cfg.jfs_cfg.jfc = ctx->jfc_s[i];"
if source.count(bind) != 1:
    raise SystemExit("unrecognized Jetty send JFC assignment")
source = source.replace(bind, "extern unsigned sparse_send_jfc(unsigned);\n"
                        "        jetty_cfg.jfs_cfg.jfc = ctx->jfc_s[sparse_send_jfc(i)];")
marker = "    if (ctx->urma_ctx->dev->type == URMA_TRANSPORT_UB) {\n        ctx->token_id = calloc("
if source.count(marker) != 1:
    raise SystemExit("unrecognized pre-registration allocation")
path.write_text(source.replace(marker, "    extern void sparse_place_buffer(void *, uint64_t);\n"
                               "    sparse_place_buffer(ctx->local_buf[0], ctx->buf_len);\n" + marker))
PYHOOK
sha256sum "$resources"
"${HOSTCC:-cc}" "${opts[@]}" "${inc[@]}" -I"$out" -pthread -ffunction-sections -fdata-sections \
    "$here/test_bw23_system_jfs.c" "$pt/perftest_parameters.c" "$u/common/ub_util.c" "${log_src[@]}" \
    -Wl,--gc-sections,--wrap=perftest_parse_args -lm -o "$out/bw23_jfs_test"
"$out/bw23_jfs_test"
for probe in urma_tail_probe urma_sparse_probe; do
    source_file="$pt/perftest_resources.c"
    if [[ "$probe" == urma_sparse_probe ]]; then
        source_file="$resources"
        extra+=("${provider_opts[@]}")
    fi
    "${CC:-cc}" "${opts[@]}" "${extra[@]}" -DUB_ARCH_ARM64 -march=armv8-a+crc "${inc[@]}" \
        "$here/$probe.c" "$pt/perftest_parameters.c" "${mgmt[@]}" "$source_file" \
        "${link[@]}" -l:liburma.so.0 -l:liburma_common.so.0 -pthread -ldl -lm -lrt -o "$out/$probe"
    sha256sum "$out/$probe"
done
# Native C per-context modules. Only the private diagnostic frontend is duplicated.
so=(-fPIC -shared -fvisibility=hidden -ffunction-sections -Wl,--gc-sections,-Bsymbolic,-z,defs)
"${HOSTCC:-cc}" "${opts[@]}" "${inc[@]}" "${so[@]}" -DSPARSE_FAKE -pthread "$here/bw14_multi.c" -ldl -o "$out/bw14_mock.so"
HS_BW14_MOCK="$out/bw14_mock.so" python3 -B "$here/test_bw14_multi.py"
"${CC:-cc}" "${opts[@]}" "${extra[@]}" -DUB_ARCH_ARM64 -march=armv8-a+crc "${inc[@]}" "${so[@]}" \
    -Wl,--wrap=urma_init,--wrap=urma_uninit,--wrap=perftest_parse_args \
    "$here/bw14_multi.c" "$pt/perftest_parameters.c" "${mgmt[@]}" "$resources" \
    "${link[@]}" -l:liburma.so.0 -l:liburma_common.so.0 -pthread -ldl -lm -lrt -o "$out/bw14_multi.so"
sha256sum "$out/bw14_multi.so"
