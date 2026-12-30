#!/usr/bin/env bash
# Standalone Linux diagnostic. Never modifies either revision or runs Criterion.
set -euo pipefail
export LC_ALL=C CARGO_INCREMENTAL=0 GUNGRAUN_COLOR=never PYTHONDONTWRITEBYTECODE=1
export CARGO_TARGET_DIR="$PWD/target"
evidence=${1:?provide a fresh absolute evidence path}
[[ "$(uname -s)" == Linux && "$evidence" == /* ]]
mkdir "$evidence"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
exec > >(tee "$evidence/run.log") 2>&1
git rev-parse HEAD
rustc -Vv
valgrind --version
cargo install --list | grep -Fx "gungraun-runner v0.19.4:"
lscpu
python3 scripts/test_paired_iai.py
python3 scripts/warm_trace/test_return_iai.py
python3 scripts/warm_trace/return_iai.py prepare "$work/trees"
for side in base head; do
    src="$work/trees/$side"
    for file in crates/prkdb/benches/iai_hot_paths.rs scripts/{paired_iai.py,perf_gate_deltas.py,perf_gate_floors.toml}; do
        cmp "$file" "$src/$file"
    done
    (
        cd "$src"
        export CARGO_TARGET_DIR="$PWD/target"
        test ! -e "$CARGO_TARGET_DIR"
        cargo bench --locked -p prkdb --bench iai_hot_paths -- --save-summary=json \
            --callgrind-args='--separate-threads=yes'
    ) 2>&1 | tee "$evidence/$side.log"
    mv "$src/target/gungraun" "$evidence/$side"
    python3 scripts/perf_gate_deltas.py list-names "$evidence/$side"
    python3 scripts/perf_gate_deltas.py floors "$evidence/$side" scripts/perf_gate_floors.toml \
        | tee "$evidence/$side-floors.md"
done
python3 scripts/paired_iai.py "$evidence" | tee "$evidence/comparison.md"
for side in base head; do
    python3 scripts/warm_trace/return_iai.py warm "$work/trees/$side" "$evidence/warm-$side"
done
cmp "$work/trees/"{base,head}/crates/prkdb/benches/storage_bench.rs
cp "$work/trees/base/crates/prkdb/benches/storage_bench.rs" "$evidence/driver.rs"
python3 scripts/warm_trace/return_iai.py report "$evidence" | tee "$evidence/warm.md"
