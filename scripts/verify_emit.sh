#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
EMITTER="$ROOT/lean/.lake/build/bin/emit-net"

if [ ! -x "$EMITTER" ]; then
    (cd "$ROOT/lean" && lake build emit-net)
fi

"$EMITTER" --check --root "$ROOT"
