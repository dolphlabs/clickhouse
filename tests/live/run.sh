#!/bin/sh
# The client against clickhouse/clickhouse-server in Docker; the output must
# match expected.txt. Needs docker and curl.
set -eu

repo=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
slangc=${SLANGC:-slangc}
image=${CLICKHOUSE_IMAGE:-clickhouse/clickhouse-server:24.8-alpine}
run_dir=$(mktemp -d "${TMPDIR:-/tmp}/clickhouse-live.XXXXXX")
name=slang-clickhouse-live
cleanup() { docker rm -f "$name" >/dev/null 2>&1 || true; rm -rf "$run_dir"; }
trap cleanup EXIT HUP INT TERM

(cd "$run_dir" && "$slangc" "$repo/tests/live/main.sl" -o "$run_dir/live" > "$run_dir/build.log" 2>&1) ||
    { cat "$run_dir/build.log"; exit 1; }
docker run -d --name "$name" -p 18123:8123 \
    -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
    -e CLICKHOUSE_PASSWORD="" \
    "$image" >/dev/null
for _ in $(seq 1 60); do
    curl -s -o /dev/null http://localhost:18123/ping && break
    sleep 0.5
done
CLICKHOUSE_URL="http://default:@localhost:18123/default" \
    "$run_dir/live" > "$run_dir/out.txt" 2>&1 || { cat "$run_dir/out.txt"; exit 1; }
if diff -u "$repo/tests/live/expected.txt" "$run_dir/out.txt"; then
    echo "PASS clickhouse live (clickhouse-server)"
else
    exit 1
fi
