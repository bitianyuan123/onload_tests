#!/usr/bin/env bash
# Source in fresh dedicated issuer and D shells before starting either process.
bw10_read() {
    if [[ $# != 7 || ! "$*" =~ ^[0-9]+(\ [0-9]+){6}$ ]]; then
        echo 'bw10_read JETTIES SUBMITTERS CHAIN PIPELINE WR_BUDGET JFS_DEPTH SQ_PIPELINE' >&2
        return 2
    fi
    if (( $1 < 1 || $1 > 8 || $2 < 1 || $2 > $1 || $3 < 1 || $3 > 128 ||
          $4 < 1 || $4 > 64 || $5 < $3 || $5 > 32768 || $6 < 256 || $6 > 65536 ||
          ($6 & ($6-1)) || $7 > 1 || ($7 && ($2 < 2 || $4 < $2 || $5 < $2*$3)) )); then
        echo 'invalid SQ geometry' >&2
        return 2
    fi
    source "${PD:?}/bw5_env.sh" || return
    export DS_NATIVE_READ_JETTIES="$1" DS_NATIVE_READ_SUBMITTERS="$2" DS_NATIVE_READ_CHAIN="$3"
    export DS_NATIVE_READ_PIPELINE="$4" DS_NATIVE_READ_WR_BUDGET="$5" DS_NATIVE_READ_JFS_DEPTH="$6"
    export DS_NATIVE_READ_SQ_PIPELINE="$7" DS_NATIVE_READ_QUEUE_STATS=0 DS_NATIVE_READ_SQ_MIN_PIECES=0
    export DS_NATIVE_READ_SQ_WR_LIMIT=0 DS_NATIVE_READ_SERIAL_MAX_PIECES=0
    BW10_WRITE_FLAGS=()
    BW10_TRANSPORT=read
}

bw11_limits() {
    if [[ $# != 2 || ! "$*" =~ ^(0|[1-9][0-9]{0,4})\ (0|[1-9][0-9]{0,4})$ ||
          $1 -gt 65536 || $2 -gt 65536 || ${BW10_TRANSPORT:-} != read ]]; then
        echo 'configure READ first, then bw11_limits PER_SQ_WR_LIMIT SERIAL_MAX_PIECES' >&2
        return 2
    fi
    export DS_NATIVE_READ_SQ_WR_LIMIT=$1 DS_NATIVE_READ_SERIAL_MAX_PIECES=$2
}

bw10_trace() {
    [[ ${BW10_TRANSPORT:-} == read ]] || return 2
    export DS_NATIVE_READ_TRACE=1 DS_NATIVE_READ_QUEUE_STATS=1
}

bw10_write_control() {
    if [[ $# != 4 || ! "$*" =~ ^[0-9]+(\ [0-9]+){3}$ ]]; then
        echo 'bw10_write_control SGE_PER_WR WR_PER_POST SGE_PER_POST DEPTH' >&2
        return 2
    fi
    if (( $1 < 1 || $1 > 13 || $2 < 1 || $2 > 64 || $3 < 1 || $3 > 832 || $4 < 1 || $4 > 8 )); then
        return 2
    fi
    bw10_read 1 1 32 32 512 1024 0 || return
    export DS_NATIVE_READ_RPC_WRITE_MIN_RUNS=1
    BW10_TRANSPORT=write
    BW10_WRITE_CHAIN=$2
    BW10_WRITE_DEPTH=$4
    BW10_WRITE_FLAGS=("--hisparse_packed_sge=$1" "--hisparse_packed_chain=$2"
                      "--hisparse_packed_post_sge=$3" "--hisparse_packed_pipeline=$4")
}

bw10_indexed() {
    if [[ $# != 5 || ! "$1" =~ ^(plan|run)$ || ! "$2" =~ ^(client|worker)$ ||
          ! "$4" =~ ^[1-9][0-9]*$ || $4 -gt 1024 || -e "$5" ]]; then
        echo 'bw10_indexed plan|run client|worker small|medium|large|capacity WINDOWS NEW_FILE' >&2
        return 2
    fi
    local -a opt=(--config "${CFG5:?}" --mode "$2" --transport "${BW10_TRANSPORT:?configure issuer first}"
                  --layout "${BW11_LAYOUT:-interleaved}" --pattern "${BW11_PATTERN:-scatter}" --schedule batches --plan-rows 8192
                  --seed "${BW10_SEED:-2026}" --warmup 4 --windows "$4" --cycle-windows "$(( $4 < 64 ? $4 : 64 ))"
                  --template-mib 384 --submitters 1 --burst 1 --inline --require-single-call
                  --verify-compact --exact-rails 1)
    case "$3" in
        small) opt+=(--requests 4 --rows 64 --pages 128) ;;
        medium) opt+=(--requests 16 --rows 64 --pages 128) ;;
        large) opt+=(--requests 1 --rows 8192 --pages 2048) ;;
        capacity) opt+=(--requests 64 --rows 128 --pages 4096 --memory-budget-mib "${BW11_MIB:?capacity test needs a local budget}") ;;
        *) return 2 ;;
    esac
    if [[ $2 == client ]]; then
        [[ ${BW5_TRUSTED:-0} == 1 && $BW10_TRANSPORT == read ]] || return 2
        opt+=(--trusted-client)
    fi
    if [[ $BW10_TRANSPORT == read ]]; then
        opt+=(--require-issuer-config)
        if [[ ${BW10_PROVE_PARALLEL:-0} == 1 ]]; then
            opt+=(--require-parallel --require-jetties "$DS_NATIVE_READ_JETTIES")
        fi
    else
        opt+=(--write-chain "$BW10_WRITE_CHAIN" --write-depth "$BW10_WRITE_DEPTH")
    fi
    if [[ $1 == plan ]]; then
        python3 -B "$PD/indexed_bandwidth.py" "${opt[@]}" --plan-only > "$5"
    else
        python3 -B "$PD/indexed_bandwidth.py" "${opt[@]}" --output "$5"
    fi
}
