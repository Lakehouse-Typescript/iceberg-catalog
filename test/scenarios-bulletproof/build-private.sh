#!/usr/bin/env bash
# Compiles the catalog and its sibling packages from their current working
# trees (dirty files included) into node_modules/.cache, so that other
# checkouts rebuilding their dist/ folders cannot break a run of cases
# 321-350. Run from anywhere; prints one line per package. Set
# BULLETPROOF_CACHE to build under another name, so that two people or
# sessions sharing this checkout do not rebuild each other's copy mid-run.
set -u
name="${BULLETPROOF_CACHE:-bulletproof}"
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
siblings="$(cd "$repo/.." && pwd)"
deps="$repo/node_modules/.cache/$name-deps"
mkdir -p "$deps/node_modules"

compile() { # name source-dir target-dir
  local name="$1" source="$2" target="$3"
  rm -rf "$target/dist"
  mkdir -p "$target"
  cp "$source/package.json" "$target/package.json"
  ln -sfn "$source/node_modules" "$target/node_modules"
  (cd "$source" && npx tsc -p tsconfig.json --outDir "$target/dist" \
    --noEmitOnError false --declaration false >"$target.log" 2>&1)
  echo "$name: $(find "$target/dist" -name '*.js' | wc -l) files," \
    "$(grep -c 'error TS' "$target.log") type errors"
}

compile iceberg-typescript "$siblings/iceberg-typescript" \
  "$deps/node_modules/iceberg-typescript" &
compile iceberg-sql "$siblings/iceberg-sql" "$deps/node_modules/iceberg-sql" &
compile lakehouse-kafka "$siblings/lakehouse-kafka-ts" \
  "$deps/lakehouse-kafka-ts" &
compile delta-lake-ts "$siblings/delta-lake-ts" "$deps/delta-lake-ts" &
compile parquet-typescript "$siblings/parquet-typescript" \
  "$deps/parquet-typescript" &
(cd "$repo" && rm -rf "node_modules/.cache/$name-dist" && \
  npx tsc -p tsconfig.json --outDir "node_modules/.cache/$name-dist" \
  --noEmitOnError false --declaration false \
  >"node_modules/.cache/$name-dist.log" 2>&1;
  echo "iceberg-catalog: $(find "node_modules/.cache/$name-dist" \
  -name '*.js' | wc -l) files," \
  "$(grep -c 'error TS' "node_modules/.cache/$name-dist.log") type errors") &
wait

echo "export {};" > "$deps/anchor.mjs"
cat > "$deps/hooks.mjs" <<HOOK
// Resolves the sibling packages from the private compile, and redirects the
// catalog's dist/ imports to the private catalog build.
const anchor = new URL('./anchor.mjs', import.meta.url).href;
const packages =
  /^(?:iceberg-typescript|iceberg-sql|parquet-typescript)(?:\/|$)/u;
const dist = new URL('../../../dist/', import.meta.url).href;
const privateDist = new URL('../$name-dist/', import.meta.url).href;
export async function resolve(specifier, context, nextResolve) {
  const resolved = packages.test(specifier)
    ? await nextResolve(specifier, { ...context, parentURL: anchor })
    : await nextResolve(specifier, context);
  if (resolved.url.startsWith(dist)) {
    return { ...resolved, url: privateDist + resolved.url.slice(dist.length) };
  }
  return resolved;
}
HOOK
printf '%s\n' "import { register } from 'node:module';" \
  "register('./hooks.mjs', import.meta.url);" \
  > "$deps/register.mjs"
# parquet-typescript must also resolve from the anchor folder.
ln -sfn "$deps/parquet-typescript" "$deps/node_modules/parquet-typescript"
