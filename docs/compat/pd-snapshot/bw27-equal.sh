#!/usr/bin/env bash
set -euo pipefail
pd=$(cd "$(dirname "$0")" && pwd)
root=${1:?new output directory}
mode=${2:-remote}
profile=${3:-bw23}
case $mode in pinned) offset=0;; local) offset=1;; remote) offset=2;; *) exit 2;; esac
umask 077
mkdir "$root"
for n in 0 1 2; do
    bash "$pd/bw27-runtime.sh" one "$root/$n" equalrows "$((offset+3*n))" "$profile" 0 none
done
python3 -B "$pd/bw27_evidence.py" --equal-rows --out "$root/summary.json" "$root"/[012]/run-0/*.json
