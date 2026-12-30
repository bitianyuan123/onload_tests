# Source after the per-role DS environment. Use in a fresh D subprocess for every leg.
bw23_profile() {
    local pd=$1 profile=$2 assignments
    assignments=$(python3 -B - "$pd" "${BW20_ARM:-full}" <<'PY'
import sys
sys.path.insert(0,sys.argv[1])
from bw20_sdk import ARMS
for k,v in ARMS[sys.argv[2]].items():
    print(f"export DS_NATIVE_READ_{k}={v}")
PY
) || return
    eval "$assignments"
    export DS_NATIVE_READ_ISSUER_LIMIT=0 DS_NATIVE_READ_CONCURRENCY=1
    export DS_NATIVE_READ_PARENT_SLOTS=0 DS_NATIVE_READ_PAIR_SNAPSHOT=0 DS_NATIVE_READ_FUSED_ACQUIRE=0
    export DS_NATIVE_READ_OVERLAP_PUBLISH=0 HISPARSE_INDEX_READERS=0 BW23_WAVE=1
    export BW20_SEAL=32 BW23_SEAL_WORKERS=2 BW20_TAIL_BATCH=1
    export HISPARSE_TAIL_BOUNDARIES=0 HISPARSE_TAIL_SLAB_PAGES=0 HISPARSE_TAIL_PINNED=0
    export HISPARSE_REUSE_PRIVATE_CONFIG=0 HISPARSE_SEAL_BATCH=1 HISPARSE_PACK_SLOTS=1
    export HISPARSE_PACK_MISSES=0 HISPARSE_ROUTE_REUSE=0 HISPARSE_RESIDENT_DEFER=0
    export HISPARSE_DECODE_IDENTITY=0 HISPARSE_PRIVATE_DATA_RECEIPT=0 HISPARSE_CONFIRM_CREATED=1
    export HISPARSE_NATIVE_INDEX=1 HISPARSE_NATIVE_ROWS=1 HISPARSE_NATIVE_ROWS_MIN=1
    export HISPARSE_INDEXED_PAIRS=1 HISPARSE_SCOPED_READS=1 HISPARSE_MERGE_TAILS=1
    export BW20_CHUNK=${BW23_CHUNK:-4096} BW20_STAGES=2
    local flag
    if [[ -n ${BW23_DISABLE:-} ]]; then
        local -a flags
        IFS=, read -ra flags <<<"$BW23_DISABLE"
        for flag in "${flags[@]}"; do
            case "$flag" in slots|snapshot|fused|parallel|tail|seal|local|pinned) ;; *) echo "Unknown switch $flag" >&2; return 2;; esac
        done
    fi
    case "$profile" in
        base) set -- ;;
        slots) set -- slots ;;
        snapshot) set -- slots snapshot ;;
        fused) set -- slots snapshot fused ;;
        parallel) set -- slots snapshot fused parallel ;;
        tail) set -- tail ;;
        seal) set -- tail seal ;;
        write) set -- tail seal pinned ;;
        local) set -- local ;;
        candidate) set -- slots snapshot fused parallel tail seal pinned local ;;
        *) echo "Unknown BW23 profile $profile" >&2; return 2 ;;
    esac
    for flag in "$@"; do
        [[ ",${BW23_DISABLE:-}," != *",$flag,"* ]] || continue
        case "$flag" in
            slots) export DS_NATIVE_READ_PARENT_SLOTS=1 ;;
            snapshot) export DS_NATIVE_READ_PAIR_SNAPSHOT=1 ;;
            fused) export DS_NATIVE_READ_FUSED_ACQUIRE=1 ;;
            parallel)
                export BW23_WAVE=${BW23_WIDTH:-2} DS_NATIVE_READ_CONCURRENCY=${BW23_WIDTH:-2}
                export HISPARSE_INDEX_READERS=${BW23_READERS:-${BW23_WIDTH:-2}}
                export BW20_STAGES=${BW23_STAGES:-${BW23_WIDTH:-2}} HISPARSE_INDEX_MIN_WINDOWS=${BW23_MIN_WINDOWS:-2}
                export DS_NATIVE_READ_OVERLAP_PUBLISH=${BW23_PUBLISH:-1} ;;
            tail) export HISPARSE_TAIL_BOUNDARIES=1 HISPARSE_TAIL_SLAB_PAGES=${BW23_SLAB:-256}
                  export HISPARSE_REUSE_PRIVATE_CONFIG=1 ;;
            seal) export BW20_SEAL=${BW23_DEPTH:-256} BW23_SEAL_WORKERS=${BW23_WRITERS:-2}
                  export HISPARSE_SEAL_BATCH=${BW23_GROUP:-32} HISPARSE_DECODE_IDENTITY=${BW23_IDENTITY:-0}
                  export HISPARSE_PRIVATE_DATA_RECEIPT=${BW23_RECEIPT:-0}
                  if [[ $HISPARSE_DECODE_IDENTITY == 1 && $HISPARSE_PRIVATE_DATA_RECEIPT == 1 ]]; then
                      echo "select either identity or private receipt" >&2; return 2
                  fi ;;
            pinned) export HISPARSE_TAIL_PINNED=1 ;;
            local) export HISPARSE_PACK_SLOTS=${BW23_SLOTS:-3} HISPARSE_PACK_MISSES=1 HISPARSE_ROUTE_REUSE=1
                   export HISPARSE_RESIDENT_DEFER=${BW23_DEFER:-1} ;;
        esac
    done
    export HISPARSE_INDEX_CHUNK=$BW20_CHUNK HISPARSE_INDEX_STAGES=$BW20_STAGES
    export HISPARSE_INDEX_STRIPE=${BW20_STRIPE:-32} HISPARSE_TAIL_BATCH=$BW20_TAIL_BATCH
    export HISPARSE_PRIVATE_TAIL_BYTES=134217728 HISPARSE_MAX_PINNED_BYTES=536870912
    export HISPARSE_ASYNC_SEAL_DEPTH=$BW20_SEAL HISPARSE_ASYNC_SEAL_WORKERS=$BW23_SEAL_WORKERS
    export HISPARSE_DS_MAP_BYTES=268435456 HISPARSE_DS_MAP_REQUIRED=0
    export HISPARSE_PACK_REUSE_BYTES=33554432 HISPARSE_REUSE_EVENTS=1 HISPARSE_CPU_PLANS=1
    export HISPARSE_DS_MAP_STRIDE_BYTES=${HISPARSE_DS_MAP_STRIDE_BYTES:-65536} HISPARSE_VERIFY_MAPPED=1
}
