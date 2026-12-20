#!/usr/bin/env bash
# Uses only header declarations and in-process fixtures.
set -eu
: "${HISPARSE_UMDK_INCLUDE_DIR:?set to the directory containing urma_api.h}"
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -f -- "$tmp/lab_batch" "$tmp/lab_endpoint"; rmdir -- "$tmp"' EXIT
for target in lab_batch lab_endpoint; do
    "${CC:-cc}" -std=gnu11 -O2 -pthread -Wall -Wextra -Werror \
        -I"$HISPARSE_UMDK_INCLUDE_DIR" -Ihisparse_onload/native \
        "hisparse_onload/native/$target.c" "onload_tests/test_$target.c" -o "$tmp/$target"
    "$tmp/$target"
done
