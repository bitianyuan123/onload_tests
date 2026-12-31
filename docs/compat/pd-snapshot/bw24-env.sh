# Source after installing the D endpoint, in a fresh subshell for each leg.
bw24_profile() {
    unset BW23_DISABLE
    local pd=$1 arm=$2 old=base token
    local -a features
    IFS=+ read -r -a features <<<"$arm"
    for token in "${features[@]}"; do
        case "$token" in
            inline1|inline2|inline4|base|compact|wide|scope|shared|ring|credits|legacy|caller|refill|balance|defer|pull|tail|spin|handshake|join|idle|notify|ticket|mask|stats|ordinal|overflow|scratch|slices) ;;
            fused) [[ $old == parallel ]] || old=fused ;;
            parallel|native) old=parallel ;;
            *) echo "Unknown BW24 feature $token" >&2; return 2 ;;
        esac
    done
    : "${BW20_ARM:=index}"
    bw23_profile "$pd" "$old" || return
    export DS_NATIVE_READ_CALLER_SQS=0 DS_NATIVE_READ_FLIGHT_EDGES=0
    export DS_NATIVE_READ_WIDE_ORDINALS=0 DS_NATIVE_READ_BIND_OVERFLOW=0
    export DS_NATIVE_READ_INSTALL_SLICES=0 DS_NATIVE_READ_SCRATCH_KIB=0
    export DS_NATIVE_READ_COMPACT_CHUNKS=0 DS_NATIVE_READ_WIDE_DIRECTORY=0
    export DS_NATIVE_READ_BATCH_SCOPE=0 DS_NATIVE_READ_SHARED_SNAPSHOT=0
    export DS_NATIVE_READ_ASYNC_THREADS=0 DS_NATIVE_READ_ASYNC_CPUS="" DS_NATIVE_READ_OWNER_RETIRE=1
    export DS_NATIVE_READ_RING_PULL=0 BW25_REFILL=0 DS_NATIVE_READ_LANE_BALANCE=0 DS_NATIVE_READ_RETIRE_DEPTH=0
    export DS_NATIVE_READ_SPARSE_TAIL=0 DS_NATIVE_READ_LANE_SPIN_US=0 DS_NATIVE_READ_TEAM_HANDSHAKE=0
    export DS_NATIVE_READ_SPARSE_MASK=0 DS_NATIVE_READ_DIRECT_STATS=0
    export DS_NATIVE_READ_LANE_NOTIFY=0 DS_NATIVE_READ_LANE_TICKET=0 DS_NATIVE_READ_TEAM_JOIN=0 DS_URMA_POLL_IDLE_US=0
    export DS_NATIVE_READ_SQ_RING=0 DS_NATIVE_READ_CREDIT_SHARDS=0 BW24_SINGLE_DIRECT=1
    for token in "${features[@]}"; do
        case "$token" in
            inline[124])
                (( DS_NATIVE_READ_CALLER_SQS == 0 )) || { echo "conflicting inline widths" >&2; return 2; }
                export DS_NATIVE_READ_CALLER_SQS=${token#inline} ;;
            ordinal) export DS_NATIVE_READ_WIDE_ORDINALS=1 ;;
            overflow) export DS_NATIVE_READ_BIND_OVERFLOW=1 ;;
            scratch) export DS_NATIVE_READ_SCRATCH_KIB=512 ;;
            slices) export DS_NATIVE_READ_INSTALL_SLICES=1 ;;
            compact) export DS_NATIVE_READ_COMPACT_CHUNKS=1 ;;
            tail) export DS_NATIVE_READ_SPARSE_TAIL=1 ;;
            spin) export DS_NATIVE_READ_LANE_SPIN_US=${BW26_SPIN_US:-4} ;;
            mask) export DS_NATIVE_READ_SPARSE_MASK=1 ;;
            stats) export DS_NATIVE_READ_DIRECT_STATS=1 ;;
            notify) export DS_NATIVE_READ_LANE_NOTIFY=1 ;;
            ticket) export DS_NATIVE_READ_LANE_TICKET=1 ;;
            join) export DS_NATIVE_READ_TEAM_JOIN=1 ;;
            idle) export DS_URMA_POLL_IDLE_US=${BW28_IDLE_US:-64} ;;
            handshake) export DS_NATIVE_READ_TEAM_HANDSHAKE=1 ;;
            wide) export DS_NATIVE_READ_WIDE_DIRECTORY=1 ;;
            scope) export DS_NATIVE_READ_BATCH_SCOPE=1 ;;
            shared) export DS_NATIVE_READ_SHARED_SNAPSHOT=1 ;;
            legacy) export BW24_SINGLE_DIRECT=0 ;;
            caller) export DS_NATIVE_READ_OWNER_RETIRE=0 ;;
            native)
                if (( BW23_WAVE < 2 )); then echo "native requires BW23_WIDTH>=2" >&2; return 2; fi
                export DS_NATIVE_READ_ASYNC_THREADS=$BW23_WAVE DS_NATIVE_READ_ASYNC_CPUS=${BW24_CPUS:-}
                ;;
            pull) export DS_NATIVE_READ_RING_PULL=${BW25_PULL:-4} ;;
            refill) export BW25_REFILL=1 ;;
            balance) export DS_NATIVE_READ_LANE_BALANCE=1 ;;
            defer) export DS_NATIVE_READ_RETIRE_DEPTH=${BW25_RETIRE:-8} ;;
            ring)
                [[ ${DS_NATIVE_READ_SQ_PIPELINE:-0} == 1 ]] || { echo "Set independent SQ pipelines" >&2; return 2; }
                export DS_NATIVE_READ_SQ_RING=1 ;;
            credits)
                (( ${DS_NATIVE_READ_JFC_SHARDS:-1} > 1 )) || { echo "Need separate JFCs" >&2; return 2; }
                export DS_NATIVE_READ_CREDIT_SHARDS=1 ;;
        esac
    done
    if (( DS_NATIVE_READ_CALLER_SQS )); then
        if (( DS_NATIVE_READ_SQ_RING || DS_NATIVE_READ_RING_PULL || ${DS_NATIVE_READ_SQ_PIPELINE:-0} != 1 ||
              ${DS_NATIVE_READ_SERIAL_MAX_PIECES:-0} || ${BW12_ROUTES:-1} != 1 ||
              ${DS_NATIVE_READ_JETTIES:-0} < DS_NATIVE_READ_CALLER_SQS ||
              ${DS_NATIVE_READ_JETTIES:-0} % DS_NATIVE_READ_CALLER_SQS )); then
            echo "inline needs a single rail, independent SQs divisible by the width, no ring/pull/serial" >&2
            return 2
        fi
    fi
    if (( DS_NATIVE_READ_LANE_NOTIFY || DS_NATIVE_READ_LANE_TICKET )); then
        (( DS_NATIVE_READ_ASYNC_THREADS )) || { echo "notify and ticket require native" >&2; return 2; }
    fi
    if (( DS_URMA_POLL_IDLE_US )); then
        [[ ${DS_URMA_POLL_SPIN:-0} == 2 ]] || { echo "idle requires DS_URMA_POLL_SPIN=2" >&2; return 2; }
    fi
}
