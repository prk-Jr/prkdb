# PrkDB cache pilot

The local tools and the hosted cache experiment are independent. Neither changes how the database is built by the required CI jobs.

## Local tools

Inspect mise.toml first. On a trusted checkout, use mise 2026.12.4 or compatible with lockfile v5. The checked-in lock covers macOS arm64 and Linux x64. It pins actionlint and cargo-nextest. Rust stays in rust-toolchain.toml. Keep the installed rustup toolchain, protoc, Python and other normal development prerequisites.

```sh
mise install --locked
mise run verify-tools
mise run pre-push
```

The last task runs the existing gate with this checkout's target directory. No global wrapper or mbx installation is required. Check the reported active toolchain if a personal mise configuration also selects Rust.

## Manual Linux smoke test

Use only after separate publication and dispatch approval. The existing remediation workflow on wip-107-cache-pilot accepts the cache-pilot probe for phase 2 with the exact full SHA of that branch. The run must be a first attempt. No normal gate selects the pilot. A probe is never a substitute for a qualification gate.

Two fresh Ubuntu 24.04 jobs each seed a run-specific GitHub cache. Six read-only jobs then require an exact hit, two jobs at a time. Each arm runs a locked workspace check unchanged, with a temporary edit to prkdb, and with a temporary edit to prkdb-types. The edit adds a public constant. A changed build must report checking that crate. Each warm job also introduces a deliberate compile error and requires its marker and exit code 101. The source is restored even on failure. The comparison rejects missing or duplicate cells, different runner images, mismatched revisions, tools or source hashes, and changes to Linux dirty-page ratios or byte limits.

The runner uses pinned actions. Rust comes from rustup. The control uses Swatinem/rust-cache. The experiment uses mr-boxington-action 1.10.2 with mbx 2.7.1, workspace target transport and explicit controls for writeback, compiler warming, scheduling and incremental compilation. The GitHub cache backend can consume repository storage and evict other entries even though the keys are isolated. No external cache service or credentials are needed.

The summary covers cache setup through successful compilation and separately reports compilation time. It excludes the broken build, artifact upload and post-job save. Use the job timings to evaluate those costs. Logs and measurements are retained for seven days. GitHub manages cache retention separately. If verification fails, preserve the logs. Do not replace failed samples.

A single pair per case checks feasibility only. Before adoption, compare at least ten balanced pairs per workload, include total job time, cache sizes and cold cost, and require a meaningful improvement on changed source. Keep mutation, coverage, crash, latency and performance jobs separate. This pilot does not test private mutation targets or authorize a switch.

## Local workflow checks

```sh
python3 -B -m unittest discover -s scripts/cache_pilot
mise exec -- actionlint .github/workflows/mbx-pilot.yml .github/workflows/remediation-gate.yml
```
