#!/usr/bin/env bash
# Diagnostic instruction counts in a local Linux container. NOT the perf gate: another
# architecture and toolchain image, no paired gungraun run. Compare columns only.
#   run.sh CONTAINER NAME SOURCE_TAR [CASE...]   (median and range of 9 fresh processes)
set -euo pipefail
c=$1 name=$2 tar=$3; shift 3
here=$(cd "$(dirname "$0")" && pwd)
docker exec "$c" sh -c "rm -rf /src/$name && mkdir -p /src/$name /out/$name"
docker cp -q "$tar" "$c:/src/$name.tar"
docker exec "$c" tar -xf "/src/$name.tar" -C "/src/$name"
# Cargo judges freshness by modification time, and versions share one target directory:
# without this it can reuse another version's build.
docker exec "$c" find "/src/$name" -type f -exec touch {} +
docker cp -q "$here/insert_cost.rs" "$c:/src/$name/crates/prkdb/examples/insert_cost.rs"
docker exec -w "/src/$name" -e CARGO_INCREMENTAL=0 -e CARGO_BUILD_JOBS=4 -e CARGO_TARGET_DIR=/target \
  -e CARGO_PROFILE_RELEASE_DEBUG=line-tables-only "$c" bash -c "
  . ~/.cargo/env
  cargo build --locked --release -p prkdb --example insert_cost 2>&1 | tail -1
  cp /target/release/examples/insert_cost /out/$name/insert_cost"
for case in "${@:-cold}"; do
  docker exec -w "/out/$name" "$c" bash -c "
    rm -f $case.*.out; ./insert_cost $case || exit 1
    seq 9 | xargs -P4 -I{} sh -c 'valgrind --tool=callgrind --callgrind-out-file=$case.{}.out --toggle-collect=\"*measured_insert*\" ./insert_cost $case measure 2>/dev/null'
    grep -h '^summary:' $case.*.out | awk '{print \$2}' | sort -n | awk -v n='$name $case' '{a[NR]=\$1} END {print n, \"median\", a[int((NR+1)/2)], \"range\", a[1] \"-\" a[NR]}'"
done
