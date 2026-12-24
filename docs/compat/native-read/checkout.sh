#!/usr/bin/env bash
# Only clone missing repositories. Never change an existing checkout.
set -euo pipefail
base=$(cd "${1:?provide an existing workspace root}" && pwd)
branch=codex/hisparse-native-read
github=https://github.com/bitianyuan123
native_checkout() {
    local name=$1 url=$2 ref=$3 revision=$4
    local path="$base/$name"
    if [[ ! -e "$path" ]]; then
        git clone --single-branch --depth 1 --branch "$ref" "$url" "$path"
        if [[ $(git -C "$path" rev-parse HEAD) != "$revision" ]]; then
            git -C "$path" fetch --depth 1 origin "$revision"
            git -C "$path" switch --detach "$revision"
        fi
    fi
    if [[ $(git -C "$path" rev-parse HEAD) != "$revision" || -n $(git -C "$path" status --porcelain) ]]; then
        printf 'Preserved %s. Need clean %s at %s in a separate directory.\n' "$path" "$ref" "$revision" >&2
        return 1
    fi
    printf '%s %s %s\n' "$name" "$ref" "$revision"
}
native_checkout ds-b089 "$github/yuanrong-datasystem.git" "$branch-b089" 2833f598de7e4de6fceca2dea36b7fc487af9259
native_checkout ds-mainline "$github/yuanrong-datasystem.git" "$branch-mainline" 27b504399e37dd788a9b580ed12797e9794f0af2
native_checkout vllm "$github/vllm.git" "$branch" 2aa0802ddf40ea3012a9863095dcdfa3c8cea907
native_checkout sglang "$github/sglang.git" "$branch" d520d156edc6d172aed9dba8a5d356c459d8d811
native_checkout hisparse-lab https://gitcode.com/m0_55516326/hisparse-lab.git "$branch" 73a1a4836210e265cac4cacbdb3c1d0c14d2c05a
