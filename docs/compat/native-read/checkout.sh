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
native_checkout ds-b089 "$github/yuanrong-datasystem.git" "$branch-b089" 8d94ed285e265eab00a44a6962790663c26daf7f
native_checkout vllm "$github/vllm.git" "$branch" 6c9176f8579d8141e7aac407fa79f37a34cf84c7
native_checkout sglang "$github/sglang.git" "$branch" ac15145e677a0038a9a54e09d70fb3062f3be954
native_checkout hisparse-lab https://gitcode.com/m0_55516326/hisparse-lab.git codex/hisparse-native-read 73a1a4836210e265cac4cacbdb3c1d0c14d2c05a
