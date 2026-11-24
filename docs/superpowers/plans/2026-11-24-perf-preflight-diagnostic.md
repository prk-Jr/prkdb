# Perf preflight diagnostic implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans. Execute sequential tasks; spec review precedes quality review.

**Goal:** Prepare a locally verified single-command startup diagnostic preserving the five-second target budget, without publishing or dispatching it.

**Architecture:** A standalone collector packages the existing37 source paths plus four new diagnostic files. A fixed perf-version launch is observed through bounded ordinary procfs reads and owned-group witnesses. Separate manual workflow isolation preserves all existing phase/recorder behavior.

**Tech Stack:** Python3.12 standard library, existing source/provenance helpers, Linux procfs for future runtime observation, pinnedRust1.100 for full local repository checks. No new dependency/tool install.

**Approved design:** docs/superpowers/specs/2026-11-24-perf-preflight-diagnostic-design.md, signedbcab86587442944e7eb5957ecc9a33cfa4e9348f; maintainer Go ahead approved local implementation2026-11-24. Base02e607b; publication and another run unapproved.

## Task 1: Explicit package, root boundary and source receipts

**Files:** Create scripts/perf_preflight_diagnostic.py and scripts/test_perf_preflight_diagnostic.py; this plan only for tracking. Do not modify old qualification modules or their manifests/tests in this task.

- [x] Confirm clean approved worktree/base/claims, update handoff in-progress, record baselinePython288pass and actionlint54diagnostics. All subsequent Python launches use -B/PYTHONDONTWRITEBYTECODE1 and required process-list access.
- [x] Test-first package API: SOURCE_PATHS=tuple(q.ALLOWLIST)+thismodule+test+design+plan must be unique/exact41. Test incomplete/extra inventories, escaping paths, symlinks/FIFO/oversize, source/HEAD drift, cached archive mutation, fresh external output and source-wrapper type/refusal. Observe RED before code.
- [x] Implement package_tooling/verify_tooling with exact bounded relative regular files and Gitblob/SHA256/size bindings. Use q.sources to retain immutable26row/fouroverlay binding, q.git_identity for cleanHEAD and safe source-read primitives. Do not call q.verify_tooling on41fileclosure or mutate its37allowlist. Package archive enumerated41only; parent receipt/source roots/provenance remain actual, not rewritten for local verification.
- [x] Add fixed ROOT path preflight-<32hexnonce> directly under RUNNER_TEMP, ordinaryUID/GID/owner proof, no links/pathalias/recursive arbitrary paths. Package never executes perf or calls oldpackageCLI/preflight. Tests use mock Git identity only at unit boundary; real final package requires clean signedcheckout.
- [x] Versioned manifest/flags diagnostic_only=true,timing_eligible=false,benchmark_invocations=0,historical_cause_proven=false. Bound JSON and regularfile reads; source schema rejects duplicates/nonfinite/typeconfusion.
- [x] Run new package tests GREEN plus all288inherited tests unchanged; sign `feat: bind perf startup diagnostic source package`, verify signature and update handoff. No native build or perf invocation.
- [x] Independent spec then quality review of package boundary; resolve/review consequential findings before Task2.

## Task 2: Fixed target, procfs observer and owned cleanup

**Files:** Extend only the new collector/test. Existing runtime and donor tests immutable.

Carried over from Task1 reviews: some mutated-receipt tests stop at persisted-receipt drift before reaching inner schema checks. Add `test_matching_persisted_malformed_receipts_reach_schema_checks`, updating both supplied and persisted receipt to the same malformed value and asserting the intended guard failure. Destination Task2; fixing commit open. Source guards are correct by inspection, not yet discriminating-test-proven.

- [ ] Add meaningful RED tests before each behavior: prelaunch host identity, exactlyoneargv['perf','--version']/inheritedenv/directregularoutput/start_new_session parity against actual oldrun_command; no contenthash/warmup/ldd before target; no arbitrary CLI command. Use real fixed perf stubs via testPATH for actual POSIXlaunch boundaries; no production command override option.
- [ ] Record host/kernel/Python/UID/GID/affinity/limits and PATH-selected lstat/linkmetadata before launch, no secrets/envvalues. Preserve helper source receipt. Separate launch begin/return, targetdeadline, exit and finalization clocks.
- [ ] Anchor target_deadline_ns immediately at Popenreturn+5e9. Observer setup/identityreads consume that budget; wait(max(0,deadline-now)), never fresh5 afterward. Test delayedobserver consumesremainingbudget; preserve timeout flag/nonzero/failure verdict. No sleep/retry/wider deadline to manufacturepass. Child fixtures block on pipes/FIFO/events.
- [ ] Bounded procfs backend parses stat with parenthesizedcomm robustly and records actualPID/starttime/PPID/UID/PGID/SID. Read only ownedtree/witnesseddescendants; validate starttime reuse/exec transitions. Max16PIDs/64snapshots/8taskdirsperPID/32childIDsperread/64KiB perread/1024attempts. Immediate sample and100ms event-wait cadence until fixeddeadline, recording observerCPU/wallcoverage. Missing/inaccessible reads are explicit, not silently fabricated success. Mac tests label fakeprocfs; actualLinux remains pending.
- [ ] Hold at most32executable inode descriptors without reading their contents before target ends; defer hashes with128MiB aggregate readcap and finalizationdeadline. Refuse changing file identities and preserve capped/unavailable identities. Never copy binaries or collect environment/memory.
- [ ] Write directregular outputs into fresh ownscratch outsideupload; retained1MiB/file,8MiBobserver/16MiBaggregate evidence caps excludingexplicitpackage. Periodicstat can only enforce retained bounds, not hard transientallocation. On overflow stop ownedtarget, retain boundedprefix/originalstatbytes/retainedbytes/prefixhash/truncationincompleteness; no unboundedtailhash/upload. Failure cannot turngreen. Disposeonlyownscratch afterfailure receipts, with uncontained state explicit.
- [ ] Cleanup on ALL outcomes, including zeroexitwithdescendants. DirectPopenchild is owned. For group signals require recordedrootwitness or still-live previouslywitnesseddescendant matchingPID/starttime/UID/ancestry/session/PGID now. Missing/changedwitness meanscontained=false/no inferred groupKILL. ESRCHonlyabsence; EPERM/unknownnotabsence. Boundcleanup2seconds, finalmetadata/hashing10seconds; targetbudgetunchanged. Tests include actualPOSIXknown-group termination plus simulatedLinuxidentity/reuse/leader-exit/unknown-group refusal. Report these scopes honestly.
- [ ] Collector result separates target_succeeded/evidence_complete/contained/attribution_supported, all diagnosticflags and historicalfalse. Targettimeout/nonzero/incomplete/uncontained causejobfailure evenifupload succeeds. Fastunobservedcompletion islimited/incomplete, neverretry. Alwayswriteboundedfailure receipts/source bindings afterverifiedroot boundary; no writesoutside validatedown paths.
- [ ] Run targetednewtests and wholePython suite. Retain every discriminating RED/GREEN/negativecontrol log. Sign `feat: collect bounded perf startup process evidence`; verify/updatehandoff.
- [ ] Independent spec then quality review of actuallaunch/deadline/ownership/filecaps. Resolveandre-review consequential findings before workflow wiring. No nativeperf/DBcapture/build/toolinstall.

## Task 3: Manual probe and preserved workflow contracts

**Files:** .github/workflows/remediation-gate.yml; scripts/test_perf_trace_linux_qualification.py for narrowguard-expectation extension; newtestmodule/newcollectorCLI packaging/finalization glue only if needed.

- [ ] First add RED workflowcontracts for newperf-preflight-diagnostic choice, exactref/workflowbinding, ordinaryphase+existingrecorderbehavior preservation, bothprobe exclusions fromDB/harness/status, and a singleordinary diagnosticjob. Preserve all288testcases/9donortests and originalrecorder/control limits. No dead matching text/count weakening.
- [ ] Extend resolver exact40hexHEAD/workflowSHA/ref gate to eitherdiagnosticchoice. Exclude both from ledger/harness/harness-result, preserve phase0/5 rules and unchanged harness-result shell outcomes. Existing recorder/controljobs keep exact originalprobecondition.
- [ ] Add separate ubuntu24.04job onlynewprobe, contentsread/persistfalse/exactcheckout, no secrets/privilege/install/build/restore/recording. Five-minutejob; source/setup monotonic cutoff1minute includingcheckout; diagnostic uses fixed `timeout --signal=KILL 30s python3 -B ... collect` under a native1minute step (GitHub step timeouts are integralminutes). Keep single5s target+2s cleanup+10smetadata. Alwaysfinalize boundedsource/result/inventory with its own fixed30s wrapper/native1minute step, then upload2minutes, missingfileserror, retention30days, nameperf-preflight-${runid}-${attempt}. Python-B andbytecodesuppression actualargv. No secondperf invocation inpackage/preflight/finalizer.
- [ ] Fixed package/collect/finalizeCLI with onlyrepo/root/nonce options. Nativeexception/failure remainsfailed afteralwaysfinalizer/upload. Completeartifactinventory computedafterwritersfinish; use exclusivewrites and deterministicschema. Partial setupfailures remainexplicit/readable underownedoutput boundary; no result fabricated.
- [ ] Exercise actualresolver/harnessshellscripts for allaccepted/rejectedrefs/results and newprobe paths. Compare actionlint normalizedfilepath/kind/message multiset tobaseline54, requirezeroadditions. FullPython discovery passes, includingnewCLIrealimport/controlfixtures. Sign `ci: isolate perf startup diagnostic probe`; verify/updatehandoff.
- [ ] Independent wholeimplementation spec then codequalityreview; resolveandreview before finalacceptance.

## Task 4: Final local verification and exact-head proposal

**Files:** Acceptance additions tothisplan only; ignoredhandoff/evidence outsidetrackedsource. No scopeexpansionwithoutreport.

- [ ] Set CARGO_INCREMENTAL=0; CARGO_TARGET_DIR=$(git rev-parse --show-toplevel)/target; jobs2/debug0 for everybuild/clean. Use actualpinned1.100. Run bash scripts/pre-push-check.sh fully: fmt, workspacealltargetsClippy-Dwarnings, nextestworkspace, docs, Durable200seeds, ledger/render, repostatus, README/docclaims. Do not retry unchangedfailure; investigate/STOPasappropriate. Fast/privatePhase2checks absentonpublicbase are notclaimed.
- [ ] Run cargoaudit/cargodeny underunchangedpolicy, check_bench_harness.sh andallPython/workflowcontracts. No Rusthotpathchange meansno newCriterionrequired; keep +17.7098%holdandallprivateholds. No installedtoolmissing substitution.
- [ ] Audit exact6changedfiles since02e607b (design,plan,newcollector,newtest,oldworkflowtest,workflow). AllRust/Cargo/pin inputs, qualificationdriver/37allowlist,9donortests andhistoricalmanifests byteidentical. Verifyallnewsignatures andpubliconlyancestry. No ledger/specglobalfinding/status/perfwaiver.
- [ ] Sign acceptance docs; require real cleanHEAD41filepackage andactualenv-i/Python-B --help import preserveszeroPYC/fullclosure. Rehashsource/archive andeveryexecutedmodule. Finaldoconlychangesmustnotberelabellednativetestruns; bindactualunchangedruntimehashes.
- [ ] Retain exactsource/logs/reviews/counts/hashreceipts in root .agents/verification/perf-preflight-diagnostic-2026-11-24, updatehandoffeverycommit. Cleanonlyowncacheafterretention, keepexactsourceworktree.
- [ ] Present signedhead,publicbase/sourcehashaudit/localcounts/limitations, proposedonepush+onefuturemanualdiagnosticdispatch with inputsref=fullHEAD/phase2/probeperf-preflight-diagnostic,5minjob/30sstep/5starget/2scleanup/10smetadata/2minupload andartifactname. STOPbeforepush/dispatch/PR/merge. No oldrunretry ordatabaseperformanceexecution.

## Task1 acceptance checkpoint
Signed58cfa828dc948b0a4d78f89374274ad099950461:16newtestsPASS plusall288inherited(304total25.163s). Independent spec andcodequalityreviewsApproved; qualityreview independentlyexecuted16tests. ParentrealcleanHEAD41filepackage/verify passedzeroPYC/no perf. Exactbasequalificationmodule/37allowlist/history/manifests/donortests/Rustunchanged. Remaininginner-schema coveragefollowup explicitlyassignedTask2; no CLI/observerclaimyet.
