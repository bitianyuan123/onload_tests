#!/usr/bin/env bash
# Only clone missing repositories. Never change an existing checkout.
set -euo pipefail
base=$(cd "${1:?provide an existing workspace root}" && pwd)
branch=codex/hisparse-extent-lease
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
native_checkout ds-b089 "$github/yuanrong-datasystem.git" "$branch-b089" d13f645082f257d4c2467372a55782cf32f54b15
native_checkout vllm "$github/vllm.git" "$branch" bd5b020ec4763d8e6ee299d4000a66f0d974cf3b
native_checkout sglang "$github/sglang.git" "$branch" e04e3d70f92330e53c614b4f0da3801b29819687
native_checkout hisparse-lab https://gitcode.com/m0_55516326/hisparse-lab.git codex/hisparse-native-read 73a1a4836210e265cac4cacbdb3c1d0c14d2c05a
