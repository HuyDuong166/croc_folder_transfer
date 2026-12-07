#!/usr/bin/env bash
set -euo pipefail
KIT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
GO_BIN="${GO_BIN:-go}"
mkdir -p "$KIT/bin"
for spec in 'croc5:croc5' 'croc-original-v11.6.5:croc-original'; do
  src="${spec%%:*}"; output="${spec##*:}"
  (cd "$KIT/source/$src" && "$GO_BIN" build -buildvcs=false -o "$KIT/bin/$output" .)
done
"$KIT/bin/croc5" --version
"$KIT/bin/croc-original" --version
