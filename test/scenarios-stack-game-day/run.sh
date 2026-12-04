#!/usr/bin/env bash
set -eu
here="$(cd "$(dirname "$0")" && pwd)"
if [ "$#" -eq 0 ]; then
  set -- "$here"/*.test.mjs
fi
exec bash "$here/../scenarios-bulletproof/run.sh" "$@"
