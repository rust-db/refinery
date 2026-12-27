#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

for crate in refinery refinery-core refinery-macros; do
    directory="${crate//-/_}"
    files=$(cargo package --list --allow-dirty -p "$crate")
    if ! grep -Fxq 'LICENSE' <<< "$files"; then
        echo "$crate does not package LICENSE" >&2
        exit 1
    fi
    cmp LICENSE "$directory/LICENSE"
done
