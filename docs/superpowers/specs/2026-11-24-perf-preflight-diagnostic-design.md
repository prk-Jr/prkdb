# Bounded perf preflight startup diagnosis

Date: 2026-11-24 IST. Status: proposed local implementation. This is a diagnostic design, not a root-cause fix or execution approval.

## Evidence and question

The one approved run45434009300 at02e607b79f42f595839484cacada4c83a35a4464 stopped before native recording. `perf --version` returned no output and hit the existing five-second wait limit. Its command/exit receipt spans5.087472598s including launch, wait, cleanup and receipt bookkeeping. The separate control job succeeded with perf7.0.14, but its version receipt also spans4.964657492s. The success is not evidence that startup is normally instantaneous.

Both logs declare Ubuntu24.04.5/image20261116.133.1/runner2.338.2, on different workers and regions. Only the control host retained kernel7.0.0-1014-aws. The exact official image-manifest ref returned404 during read-only lookup, so the current public image cannot fill in the failed runner's identity. The failed prefix binds argv, exit/error and empty output; it does not bind the selected executable, launch PID, exec transitions, process state or I/O/CPU counters. `host.json` is written after this check and is absent on failure. Root cause cannot be recovered from these artifacts alone.

The next question is where one new, explicitly instrumented perf-version invocation spends its bounded interval. It must not turn a timeout into qualification, warm the binary, repeat the failed command to seek green, or infer a historical cause from a different host.

## Chosen scope and alternatives

Recommend a standalone ordinary-user startup diagnostic using existing Python and Linux procfs. It runs `perf --version` once, with the original inherited environment, stdout/stderr files, start_new_session and five-second subprocess wait policy. A bounded observer records the owned process tree and execution states. Target success/failure stays separate from evidence completeness. Source and host identities are written before the target so a failed check retains them.

A plain repeat would provide another exit without the missing process evidence. Increasing the limit would weaken an approved check and is excluded. Strace is a useful alternative, but its installation/availability is not established and ptrace changes execution; it would require another tool/environment decision. This design installs nothing and uses no privilege or perf recording.

The observer can perturb the new invocation. Its CPU/wall overhead and cadence must be retained; no observed duration is an uninstrumented benchmark or retrospective proof. If the command completes before observation, preserve the incomplete observation and stop rather than retrying.

## Source isolation and files

Use branch wip-perf-preflight-diagnostic from the exact published failed head02e607b, without modifying that branch, main or private Phase2. Current design work edits only this document. After approval, an implementation plan may add:

- scripts/perf_preflight_diagnostic.py: explicit source packaging, one-command collector and bounded procfs observer.
- scripts/test_perf_preflight_diagnostic.py: source/consumer/deadline/ownership tests.
- docs/superpowers/plans/2026-11-24-perf-preflight-diagnostic.md: implementation plan.
- .github/workflows/remediation-gate.yml: a separate manual diagnostic probe/job with exact-head guards.
- scripts/test_perf_trace_linux_qualification.py: narrowly update exact guard expectations and extend probe-matrix coverage for the new workflow choice, preserving every existing default/phase/recorder behavior assertion.

No qualification/analyzer/decoder module, historical26-row manifest, four-file launch overlay, Rust/Cargo/pin/benchmark, ledger, generated page or global remediation spec is changed. The sole existing-test exception is the workflow contract file above; all nine immutable donor test modules remain byte-identical. Do not hide new behavior behind dead matching text or weaken counts/assertions to retain an outdated guard. Extending the shared workflow is an explicit proposed successor-file exception; the previous worker has stopped and its branch remains untouched. Approval of this design includes that scoped shared-path change only on this isolated branch.

## Exact source package

Leave the existing qualification driver's37-file allowlist and behavior unchanged. The new collector enumerates those37 source paths plus its own module, test, this design and new plan: exactly41files. Retain the unchanged source/launch manifests. Validate existing historical bindings through the trusted current sources() contract, then independently bind all41 current Git blobs, SHA256s, sizes and workflow bytes to clean HEAD. Package only regular bounded relative files, refusing links/escapes/duplicates and drift; never admit caches or recursively copy unrelated source.

Use explicit -B on actual Python interpreter launches and preserve the existing environment suppression. Hash collector source before execution and all packaged files afterward. Source receipts retain original runner paths and GitHub event/run/job/ref/workflow/head/attempt identity. A future audit compares archive bytes with exact Git blobs without rewriting runner identities.

## One target command and observer

The collector has no arbitrary command option. It resolves the existing bare perf lookup for metadata, records the PATH-selected pathname/link metadata and availability, then launches exactly argv['perf','--version'] once. Record inherited-affinity/resource limits, ordinary UID/GID, kernel/platform/Python, monotonic clocks and presence-only loader-environment indicators before launch. Never dump environment values, credentials, user memory or arbitrary file contents.

Do not read/hash executable content, invoke ldd, ask perf for another version or perform a warmup before the target. Full executable hashing is deferred until after the target, using retained descriptor/inode identities where possible. Refuse identity drift and report inaccessible identities honestly. Bound hash reads and record their time separately from the command.

Use Popen with the same inherited environment, direct regular-file outputs and start_new_session flags as the original subprocess.run consumer. Immediately when Popen returns, record launch_return_ns and set target_deadline_ns=launch_return_ns+5_000_000_000. Initial identity capture, observer setup and sampling consume that same budget: wait only for max(0,(target_deadline_ns-now_ns)/1e9), never a fresh five seconds afterward. Record process-creation time separately rather than claiming that process creation is interruptible. Launch/wait parity and delayed-observer cases must be tested against the actual old run_command producer. This diagnostic is not a byte-identical replay of the old collector.

After obtaining the actual launched PID, record its starttime, PPID, UID, PGID and SID. A bounded observer takes an immediate sample and samples at100ms cadence while the command is live, stopping at its recorded deadline. The sampler's event-wait cadence collects observations; it does not wait for a passing condition or repeat the command. It may record owned descendants/exec transitions only when linked through recorded parent/starttime/group identities. Read bounded proc stat/status/io/wchan/syscall and executable-link metadata; maps are optional and bounded. No proc environment, arbitrary memory, debugger or system-wide tracing.

Caps: at most16owned PIDs,64snapshots,8task directories per PID per traversal,32child IDs per children-file read,64KiB per proc read, and a fixed1024proc-read attempts total. Enumerate only the already witnessed process tree, stopping on count/time bounds rather than scanning all of /proc. Use bounded nonblocking opens/reads where supported and check the target/observer deadline before and after each attempt. A blocked kernel operation remains subject to the outer finite cap and is not claimed interruptible. Retain at most32executable identity descriptors and read at most128MiB of executable content in aggregate after target termination. No copied executable or core dump.

Artifact limits are retained-data limits:1MiB per output/receipt,8MiB observer output and16MiB aggregate evidence excluding the bounded source package. Preserve regular-file target output parity by writing into fresh owned scratch outside the upload tree. A child may transiently write more than the retained limit between observations; this design does not claim a hard disk-allocation bound or add RLIMIT_FSIZE. On observed overflow, stop the target as a failure under validated ownership. Archive a bounded output prefix plus explicit original stat byte count, retained byte count, prefix hash, overflow/truncation and incomplete-data receipts. Never label a prefix hash as a full-output hash; do not stream/hash an unbounded discarded tail. Do not upload over-cap scratch. Disposal is limited to owned scratch after retaining those failure receipts, with unknown process ownership handled as uncontained failure. Any overflow, truncation or refused mandatory read makes evidence incomplete and the job fail; no capped prefix can manufacture acceptance. A later need for a hard allocation limit would require a separately approved change to execution parity.

On target timeout, preserve timeout/nonzero result and terminate the direct Popen-owned child promptly under the same five-second wait policy. Reserve at most two seconds for ordinary owned-group cleanup and ten seconds for bounded metadata/hashing/finalization; these are post-target evidence/containment reserves, not extra target runtime.

Inspect residual group membership after every outcome, including exit zero. Initial ownership requires the actual Popen PID, matching parent, starttime, UID, PGID and SID. If its leader has exited, group cleanup may rely only on a still-live previously witnessed descendant whose PID/starttime/UID and recorded ancestry/session/group agree with the current bounded procfs observation. Record the witness used for each signal. A successful direct-child exit does not imply that descendants are gone. If a group still exists but no matching live witness remains, mark contained=false and do not signal an inferred group. Only an explicit ESRCH absence probe establishes absence; permission/inaccessible/ambiguous probes do not. Retain signal/probe/absence receipts and fail for surviving or unknown groups. No sudo, root helper, sysctl, taskset, priority/resource-limit alteration or installation.

The job/step also has an outer finite cap. An uninterruptible process-creation or file-read stall is reported incomplete under that cap; the collector must not claim its Python timeout can guarantee interruption of those kernel operations.

## Result semantics

Always retain command argv, launch/start/exit/deadline clocks, source/executable identities, output/exit/error and observer coverage. Separate target_succeeded, evidence_complete, contained and attribution_supported. Mark diagnostic_only=true,timing_eligible=false,benchmark_invocations=0,historical_cause_proven=false. A successful version response alone is not root-cause attribution or recorder qualification. Missing observations retain explicit limitations. A target timeout/nonzero exit or incomplete/uncontained evidence yields a failing job even when artifact upload succeeds.

An attribution claim must name the exact new-host executable/process state and supporting samples. It may identify a consistent blocking stage; it may also remain inconclusive. It cannot establish the old host's underlying cause unless evidence actually bridges that identity gap.

## Manual workflow boundary

Add a distinct perf-preflight-diagnostic choice. Existing none/phase and stream-framed-qualification behavior remains unchanged. Extend exact40hexref==HEAD==github.workflow_sha and selected workflow_ref binding to the new probe. All database/ledger/harness/status and recorder/control jobs skip the new probe; preserve existing default-phase rules and source/compiler/performance checks.

One new job: ubuntu24.04, contentsread, exact-head checkout/persist-credentialsfalse, five-minute job cap. Source/setup step is capped at one minute. The diagnostic step is capped at30seconds and invokes the single fixed target with the limits above; no second perf probe or call to the old package CLI's perf preflight. Always retain/upload complete source and failed prefix, with two-minute upload cap, missing-files error and30-day retention. Artifact name perf-preflight-<runid>-<attempt>. No secrets, database builds/restores/invocations, privileged operations, native perf recording, package install, automatic trigger or retry.

The old qualification source closures remain explicit and unchanged. This probe's current41-file package records its new workflow bytes. The existing37-file qualification behavior requirements remain; only the explicitly scoped workflow-contract assertions are updated for the new probe.

## Local acceptance and review

After design approval, write the implementation plan and test first. Require discriminating tests for one invocation/no warmup, actual argv/environment/session/wait parity, source/hash/closure refusal, pre-launch host receipt persistence, late/fast/missing process observations, exec/PID reuse, capped file/observer/hash output, inaccessible procfs, timeout preserving failed result, owned-only cleanup and uncontained refusal. Exercise real ordinary child/group and output boundaries on supported local POSIX systems using clearly labelled fixed perf stubs; Linux procfs/host assertions remain unqualified on this Mac. No sleep/retry/wider deadline may manufacture a passing result; controlled blocking fixtures use pipe/event synchronization.

Preserve all288 inherited Python test cases and their behavior requirements. Narrowly enhance the existing workflow contract for both-probe exclusion: the old exact harness-result guard necessarily changes, so update that expectation and explicitly verify existing none/default/phase/recorder paths plus the new diagnostic-only path. Keep original recorder/control job and upload limits asserted per job; add separate full-graph counts/guards instead of weakening counts. New contracts must prove that only the diagnostic probe runs this job and no database/recorder job follows it. Actionlint adds no diagnostics. Perform full pinned1.100 local pre-push verification and applicable policy/security checks before any publication proposal. No production hot path changes, Criterion rerun or new performance waiver applies.

Require independent spec then code-quality review and actual clean-head41-file package/import/source audit. Linux-only observer behavior and the actual host cause remain unproven until a separately approved finite run and independent artifact audit.

## Approval and STOP boundaries

The latest Go ahead authorizes this retained-evidence investigation and design preparation. Approval of this written design authorizes local implementation/verification only. Publication and a new single diagnostic dispatch remain a later exact-head approval after a signed concrete candidate, source review, local checks and finite inputs/artifact limits are presented. The previous one-push/one-dispatch allowance is consumed.

Stop on unexpected identity/source/containment/tool failure, insufficient evidence or a required change outside scope. Do not retry qualification, replace tools, increase the five-second limit or use this diagnostic to clear the unchanged17.7098% database control regression, missing live recorder proofs or private production holds.
