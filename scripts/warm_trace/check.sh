#!/usr/bin/env bash
# Check the generated trees without any timing output.
set -euo pipefail
unset PRKDB_WARM_TRACE_NS
root=$(cd "$1" && pwd)
case ${2:-} in
  --roll-witness) expected="validated fast 100 12000" ;;
  "") expected="validated fast 100 16
validated fast 1024 16
validated durable 100 16
validated durable 1024 16" ;;
  *) exit 2 ;;
esac
for rev in base head; do
  (
    cd "$root/$rev"
    export CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$PWD/target"
    cargo build --locked -p prkdb --bench storage_bench --message-format=json > "$root/$rev.jsonl"
    bin=$(python3 - "$root/$rev.jsonl" <<'PY'
import json
import sys

with open(sys.argv[1]) as log:
    bins = [obj["executable"] for obj in map(json.loads, log)
            if obj.get("executable") and obj["target"]["name"] == "storage_bench"]
if len(bins) != 1:
    sys.exit(f"expected one fixture binary, got {bins}")
print(bins[0])
PY
)
    "$bin" > "$root/$rev.results"
    printf '%s\n' "$expected" | diff -u - "$root/$rev.results"
    cat "$root/$rev.results"
  )
done
