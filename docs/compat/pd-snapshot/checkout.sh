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
native_checkout ds-b089 "$github/yuanrong-datasystem.git" codex/hisparse-extent-jetty-b089 4f1737a395770e6aea966298711f3a1460180bd8
native_checkout vllm "$github/vllm.git" "$branch" 0cff5c44bcd8bae16f980dd56fb548a81230d3fe
native_checkout sglang "$github/sglang.git" "$branch" 1d941164d002270a29b9e809e27a4b22a639419d
native_checkout hisparse-lab https://gitcode.com/m0_55516326/hisparse-lab.git codex/hisparse-native-read c305714a1ea64223695271429fdfaaaa0b806858
