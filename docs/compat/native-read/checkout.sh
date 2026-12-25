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
native_checkout ds-b089 "$github/yuanrong-datasystem.git" "$branch-b089" 1622570d3146c269c10fe26c5e05be330699aa83
native_checkout vllm "$github/vllm.git" "$branch" 3bfc9aad47baba5929690738ff7debd2f94b6929
native_checkout sglang "$github/sglang.git" "$branch" ac038f5a689e78ebb1b5bb3c4e4debd278846eeb
native_checkout hisparse-lab https://gitcode.com/m0_55516326/hisparse-lab.git codex/hisparse-native-read fdee3d4f7c721ff0fef8decfa0163072a6049974
