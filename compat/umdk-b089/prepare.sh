#!/usr/bin/env bash
set -euo pipefail
if (( $# != 2 )); then
    echo "Usage: bash prepare.sh PREPARED_B089_SOURCE NEW_COPY" >&2
    exit 2
fi
src=$(realpath -e "$1")
dst=$(realpath -m "$2")
here=$(cd "$(dirname "$0")" && pwd)
[[ ! -e "$dst" && ! -L "$dst" && "$dst/" != "$src/"* ]] || {
    echo "Use a new directory outside the source tree" >&2
    exit 2
}
(cd "$src" && sha256sum --check "$here/base.sha256")
mkdir -m 700 "$dst"
cp -a "$src/src" "$dst/src"
(cd "$dst" && export GIT_CEILING_DIRECTORIES="$(dirname "$dst")" && git apply --no-index --check "$here/0001-bond-rw-list.patch" &&
    git apply --no-index "$here/0001-bond-rw-list.patch")
sha256sum "$here/0001-bond-rw-list.patch"
bash "$here/verify.sh" "$dst"
