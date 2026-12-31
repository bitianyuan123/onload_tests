# Source once for each D process after selecting the endpoint and CPU masks.
bw25_profile() {
    local pd=$1 name=$2 read=base
    source "$pd/bw23-env.sh"
    source "$pd/bw24-env.sh"
    export BW20_ARM=${BW20_ARM:-t1} BW23_WIDTH=${BW23_WIDTH:-4} BW23_STAGES=${BW23_STAGES:-4}
    export BW23_CHUNK=${BW23_CHUNK:-4096} BW23_DEPTH=${BW23_DEPTH:-256}
    export BW23_MIN_WINDOWS=${BW23_MIN_WINDOWS:-2}
    case "$name" in
        pairs|runs|bw23|write|local|purge|receipt|map|drain|mirror|alias|slices|ordinal|overflow|scratch) ;;
        read|combined) read=${BW25_READ:-compact+wide+scope+shared+native+balance+defer} ;;
        inline[124]) read=${BW26_READ:-compact+wide+scope+shared+native+balance+defer+tail}+$name ;;
        stream|fusion) read=${BW26_READ:-compact+wide+scope+shared+native+balance+defer+tail} ;;
        *) echo "Unknown Runtime profile" >&2; return 2 ;;
    esac
    bw24_profile "$pd" "$read" || return
    bw23_profile "$pd" candidate || return
    export HISPARSE_INDEX_READY_FIRST=0 HISPARSE_INDEX_ADAPTIVE=0 HISPARSE_INDEX_MIN_BYTES=0
    export DS_NATIVE_SEAL_PAIRS=0
    export DS_NATIVE_SEAL_WRITERS=0 DS_NATIVE_SEAL_CHUNK=1 DS_NATIVE_SEAL_MIN_KEYS=4
    export HISPARSE_SEAL_BALANCE=0 HISPARSE_RESIDENT_DIRECT=0 DS_NATIVE_READ_PURGE_BATCH=1
    export HISPARSE_INDEX_LOOKAHEAD=0 HISPARSE_INDEX_NATIVE_MIN_WINDOWS=1
    export HISPARSE_DS_MAP_RUNS=0
    export HISPARSE_DS_MAP_DIRECT=0 HISPARSE_DS_MAP_STRIDE_BYTES=${BW26_BASE_STRIDE:-65536}
    export HISPARSE_SEAL_READY_DRAIN=0 HISPARSE_DECODE_DATA_RECEIPT=0 DS_NATIVE_SEAL_PHASE=all
    unset DS_NATIVE_SEAL_CPUS HISPARSE_SEAL_CPUS
    export HISPARSE_MIRROR_PLAN=0 HISPARSE_PACK_ALIAS_REUSE=0
    case "$name" in
        runs) export HISPARSE_DS_MAP_RUNS=1 ;;
        mirror) export HISPARSE_MIRROR_PLAN=1 ;;
        alias) export HISPARSE_PACK_ALIAS_REUSE=1 ;;
        slices) export DS_NATIVE_READ_INSTALL_SLICES=1 ;;
        ordinal) export DS_NATIVE_READ_WIDE_ORDINALS=1 ;;
        overflow) export DS_NATIVE_READ_BIND_OVERFLOW=1 ;;
        scratch) export DS_NATIVE_READ_SCRATCH_KIB=512 ;;
    esac
    if [[ $name == read || $name == combined ]]; then
        export HISPARSE_INDEX_STAGES=${BW25_PIPE_DEPTH:-8}
        export HISPARSE_INDEX_READY_FIRST=${BW25_READY:-1} HISPARSE_INDEX_ADAPTIVE=${BW25_ADAPTIVE:-1}
        export HISPARSE_INDEX_MIN_BYTES=${BW25_MIN_BYTES:-0} DS_NATIVE_READ_PURGE_BATCH=${BW25_PURGE:-32}
    fi
    if [[ $name == pairs ]]; then export DS_NATIVE_SEAL_PAIRS=1; fi
    if [[ $name == write || $name == pairs || $name == combined ]]; then
        export DS_NATIVE_SEAL_PHASE=${BW26_PHASE:-all}
        export DS_NATIVE_SEAL_WRITERS=${BW25_WRITERS:-4} DS_NATIVE_SEAL_CHUNK=${BW25_WRITE_CHUNK:-1}
        export HISPARSE_SEAL_BALANCE=${BW25_BALANCE:-1} DS_NATIVE_SEAL_CPUS=${BW25_WRITER_CPUS:-}
    fi
    if [[ $name == local || $name == combined ]]; then
        export HISPARSE_RESIDENT_DIRECT=${BW25_DIRECT:-1}
    fi
    case "$name" in
        stream|fusion|inline[124])
            export HISPARSE_INDEX_STAGES=${BW25_PIPE_DEPTH:-4}
            export HISPARSE_INDEX_READY_FIRST=${BW25_READY:-1} HISPARSE_INDEX_ADAPTIVE=${BW25_ADAPTIVE:-1}
            export HISPARSE_INDEX_LOOKAHEAD=${BW26_LEAD:-2} HISPARSE_INDEX_NATIVE_MIN_WINDOWS=${BW26_THRESHOLD:-4}
            export DS_NATIVE_READ_PURGE_BATCH=${BW25_PURGE:-1}
            ;;
        purge) export DS_NATIVE_READ_PURGE_BATCH=${BW25_PURGE:-32} ;;
    esac
    if [[ $name == map || $name == fusion ]]; then
        export HISPARSE_DS_MAP_STRIDE_BYTES=${BW26_STRIDE:-8388608} HISPARSE_DS_MAP_DIRECT=${BW26_DIRECT:-1}
    fi
    if [[ $name == receipt || $name == fusion ]]; then
        export HISPARSE_DECODE_DATA_RECEIPT=${BW26_RECEIPT:-1}
    fi
    if [[ $name == drain || $name == fusion ]]; then
        export HISPARSE_SEAL_READY_DRAIN=${BW26_DRAIN:-1}
    fi
}
