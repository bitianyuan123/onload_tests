#!/usr/bin/env bash
# Only clone missing repositories. Never change an existing checkout.
set -euo pipefail
base=$(cd "${1:?provide an existing workspace root}" && pwd)
case "${2:-all}" in all|sdk) ;; *) echo "use all or sdk" >&2; exit 2;; esac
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
native_checkout ds-b089 "$github/yuanrong-datasystem.git" codex/bw25-b089 35daff4ba5cb07cb4a1624a48c3ad658ba3e864f
if [[ ${2:-all} == all ]]; then
    native_checkout vllm "$github/vllm.git" codex/bw25-vllm 2dc754aa082d944c5b8f6a96e59ccc8ba7693656
fi
