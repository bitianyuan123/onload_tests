#!/usr/bin/env bash
# Keep the absolute DataSystem plugin path and the liburma scan in the same private mount namespace.
set -euo pipefail
export LC_ALL=C
if (( $# < 2 )); then
    echo "Usage: bash run-provider.sh PROVIDER COMMAND [ARGS ...]" >&2
    exit 2
fi
provider=$(realpath -e "$1")
shift
stock=$(realpath -e "${URMA_STOCK_PLUGIN:-/usr/lib64/urma/liburma_ubagg.so.0}")
[[ -f "$stock" && -f "$provider" && -x "$provider" ]]
for alias in /usr/lib64/urma/liburma_ubagg* "$(dirname "$stock")"/liburma_ubagg*; do
    if [[ -e "$alias" && "$(realpath -e "$alias")" != "$stock" ]]; then
        echo "Multiple distinct ubagg plugins. Use a clean isolated container." >&2
        exit 2
    fi
done
soname() { readelf -d "$1" | awk '/SONAME/ {print $NF}'; }
machine() { readelf -h "$1" | awk '/Machine:/ {print $NF}'; }
[[ $(soname "$stock") == '[liburma_ubagg.so.0]' && $(soname "$provider") == "$(soname "$stock")" &&
   $(machine "$provider") == "$(machine "$stock")" ]]
sha256sum "$stock" "$provider" >&2
if [[ "$provider" -ef "$stock" ]]; then
    exec "$@"
fi
exec unshare --mount --propagation private -- bash -euc '
    mount --bind "$1" "$2"
    [[ "$1" -ef "$2" ]]
    sha256sum "$2" >&2
    shift 2
    exec "$@"
' run-provider "$provider" "$stock" "$@"
