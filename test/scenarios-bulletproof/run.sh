#!/usr/bin/env bash
# Runs cases 321-350 (or the files given as arguments) against the private
# builds that build-private.sh made. Not part of npm test or CI.
set -eu
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
cache="$repo/node_modules/.cache"
name="${BULLETPROOF_CACHE:-bulletproof}"
export TMPDIR="${TMPDIR_OVERRIDE:-$HOME/.cache/iceberg-scenario-tmp}"
mkdir -p "$TMPDIR"
export ICEBERG_CATALOG_DIST="$cache/$name-dist"
export LAKEHOUSE_KAFKA_TS_DIST="$cache/$name-deps/lakehouse-kafka-ts/dist"
export DELTA_LAKE_TS_DIST="$cache/$name-deps/delta-lake-ts/dist"
export PARQUET_TS_DIST="$cache/$name-deps/parquet-typescript/dist"
export NODE_OPTIONS="--import=$cache/$name-deps/register.mjs"
cd "$repo"
if [ "$#" -eq 0 ]; then
  set -- test/scenarios-bulletproof/*.test.mjs
fi
exec node --test --test-concurrency="${CONCURRENCY:-2}" "$@"
