"""One bounded diagnostic on the approved Linux host. Never grants adoption."""
import collections
import bisect
import re
import hashlib
import json
import math
import os
import platform
from pathlib import Path
import signal
import shutil
import subprocess
import sys
import time

STREAM = "stream_append/durable/1w/1k/b1"
WAL = "wal_durable/1w/1k"
CELLS = (STREAM, WAL)
CONFIG = "- warm-up 1000 ms, measure 3000 ms, reps 1, tokio worker threads = 4"
WRITE_HEADER = "| cell | writers | value | ops/s | MB/s | p50 µs | p99 µs | p99.9 µs | load1 |"
STREAM_HEADER = WRITE_HEADER.replace("load1", "records/s | load1")
DONOR = "298cdf12f5e86035f70dd0ba20aef1655c804330"
METRICS = ("ops_s", "mb_s", "p50_us", "p99_us", "p999_us")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def schedule():
    orders = ("AS BS AW BW", "BW AW BS AS", "BS AS BW AW", "AW BW AS BS")
    return [dict(block=block, side=side, cell=STREAM if workload == "S" else WAL)
            for block in "U1 T1 T2 U2 T3 U3 U4 T4".split()
            for side, workload in orders[int(block[1])-1].split()]


def parse_output(text, cell):
    lines = text.splitlines()
    require(cell in CELLS and "UNJUDGEABLE" not in text, "unexpected workload")
    for header in ("# wal_write_path", WRITE_HEADER, STREAM_HEADER):
        require(lines.count(header) == 1, "table inventory")
    require([s for s in lines if s.startswith("- warm-up")] == [CONFIG], "configuration")
    rows = [s for s in lines if s.startswith("| ") and s not in (WRITE_HEADER, STREAM_HEADER)]
    counts = [s.split() for s in lines if s.startswith("DIAGNOSTIC")]
    require(len(rows) == len(counts) == 1 and len(counts[0]) == 3 and
            counts[0][:2] == ["DIAGNOSTIC", cell], "expected one measured cell")
    count = int(counts[0][2])
    fields = [v.strip() for v in rows[0].strip("|").split("|")]
    require(fields[:3] == [cell, "1", "1 KiB"] and len(fields) == 9 + (cell == STREAM),
            "cell identity")
    ops, mb, p50, p99, p999 = map(float, fields[3:8])
    load = list(map(float, fields[-1].split()))
    require(len(load) == 3 and all(math.isfinite(n) and n >= 0 for n in load), "load")
    require(count > 0 and ops > 0 and mb > 0 and ops == round(count/3) and mb == round(count*1024/3e6, 1)
            and 0 < p50 <= p99 <= p999 < math.inf, "invalid metrics")
    require(cell != STREAM or float(fields[8]) == ops, "records/operation")
    return dict(count=count, ops_s=ops, mb_s=mb, p50_us=p50, p99_us=p99, p999_us=p999)


def compare(runs):
    require([{k: row[k] for k in ("block", "side", "cell")} for row in runs] == schedule(),
            "incomplete or reordered schedule")
    by_key = {(r["block"], r["side"], r["cell"]): r for r in runs}

    def delta(a, b):
        return {k: 100 * (b[k] / a[k] - 1) for k in METRICS}

    paired, marked = [], []
    for i in "1234":
        for cell in CELLS:
            for mode in "UT":
                a, b = (by_key[mode+i, side, cell] for side in "AB")
                paired.append(dict(block=mode+i, cell=cell, percent=delta(a, b)))
            for side in "AB":
                u, t = (by_key[mode+i, side, cell] for mode in "UT")
                marked.append(dict(block=i, side=side, cell=cell, percent=delta(u, t)))
    return dict(candidate_vs_base=paired, instrumentation=marked, timing_eligible=False,
                adopt=False, verdict="inconclusive pending independent review")


_SOURCES = {
    "A": "f2a798413b0575abd6416d23a16f417a45aab70b",
    "B": "947ef54eac3ccf2b93d3f2e083edf9c9f6f95e9b",
}
_BENCH = "crates/prkdb/benches/wal_write_path.rs"
_PATCH_FILES = {
    "selector.patch": {_BENCH},
    "markers.patch": {_BENCH, "crates/prkdb-core/src/wal/log.rs", "crates/prkdb/src/stream_log/log.rs"},
}
_BUILD_CMD = ["cargo", "bench", "--locked", "--offline", "-p", "prkdb", "--bench",
              "wal_write_path", "--no-run", "--message-format=json"]


def _build_digest(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_binary(path):
    manifest = json.loads((path.parent / "manifest.json").read_text())
    require(path.is_file() and not path.is_symlink() and os.access(path, os.X_OK)
            and _build_digest(path) == manifest["binary_sha256"], f"binary changed: {path}")


def _build_timeout(deadline):
    seconds = deadline - time.monotonic()
    require(seconds > 0, "build deadline expired")
    return seconds


def _build_output(cwd, deadline, env, *cmd, data=None):
    return subprocess.check_output(cmd, cwd=cwd, env=env, input=data,
                                   timeout=_build_timeout(deadline))


def _toolchain(src, env, deadline):
    versions = {}
    for tool in ("rustc", "cargo"):
        version = _build_output(src, deadline, env, tool, "-vV").decode().strip()
        require(version.startswith(tool + " 1.98.1 ") and "-linux-" in version,
                f"unexpected {tool} version or host")
        versions[tool] = version
    return versions


def _compile_bench(src, target, env, deadline):
    with (src.parent / "build.jsonl").open("xb") as output, \
            (src.parent / "build.stderr").open("xb") as errors:
        _build_timeout(deadline)
        process = subprocess.Popen(_BUILD_CMD, cwd=src, env=env, stdout=output, stderr=errors,
                                   start_new_session=True)
        try:
            code = process.wait(timeout=_build_timeout(deadline))
        except BaseException:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait(timeout=5)
            raise
        if code:
            raise subprocess.CalledProcessError(code, _BUILD_CMD)


def _elf_identity(notes, table, marked):
    ids = re.findall(r"(?m)^\s*Build ID: ([a-f0-9]+)[ \t]*$", notes)
    require(len(ids) == 1 and len(ids[0]) in (16, 32, 40, 64, 128) and int(ids[0], 16) != 0, "missing or ambiguous ELF build ID")
    symbols = re.findall(r"(?m)^[0-9a-fA-F]+ [Tt] (.+)$", table)
    mains = [s for s in symbols if re.fullmatch(r"wal_write_path(?:\[[0-9a-f]+\])?::main(?:::h[0-9a-f]+)?", s)]
    marker = "stream_durable_flush"
    require(len(mains) == 1 and symbols.count(marker) == int(marked), "unexpected ELF symbols")
    return dict(build_id=ids[0], symbols=mains + ([marker] if marked else []))


def _inspect_binary(binary, marked, deadline):
    env = {"PATH": os.environ["PATH"], "LC_ALL": "C"}
    notes = _build_output(binary.parent, deadline, env, "readelf", "-n", str(binary))
    table = _build_output(binary.parent, deadline, env, "nm", "-C", "--defined-only", str(binary))
    return _elf_identity(notes.decode(), table.decode(), marked)


def _built_artifact(target):
    artifacts = []
    with (target.parent / "build.jsonl").open() as output:
        for line in output:
            event = json.loads(line)
            if (event.get("reason") == "compiler-artifact"
                    and event["target"]["name"] == "wal_write_path"
                    and event["target"]["kind"] == ["bench"]):
                require(event["fresh"] is False and event["executable"], "stale benchmark")
                artifacts.append(Path(event["executable"]))
    require(len(artifacts) == 1, "expected one benchmark")
    binary = artifacts[0]
    require(binary.resolve() == binary and binary.parent == target / "release/deps"
            and binary.is_file() and os.access(binary, os.X_OK), "unexpected benchmark path")
    return binary


def build_variants(repo: Path, out: Path, deadline: float):
    repo, out = repo.resolve(), out.resolve()
    require(not any(out.iterdir()), "build directory is not empty")
    env = {key: os.environ[key] for key in ("PATH", "HOME", "CARGO_HOME", "RUSTUP_HOME")
           if key in os.environ}
    env.update(LC_ALL="C", GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
               GIT_NO_REPLACE_OBJECTS="1", RUSTUP_TOOLCHAIN="1.98.1", RUSTFLAGS="",
               CARGO_INCREMENTAL="0", CARGO_NET_OFFLINE="true")

    def git(cwd, *args, data=None):
        return _build_output(cwd, deadline, env, "git", *args, data=data)

    patches = {}
    for filename in _PATCH_FILES:
        path = Path("scripts/testdata/stream_durable") / filename
        patches[filename] = git(repo, "show", f"HEAD:{path}")
        require((repo / path).read_bytes() == patches[filename], f"dirty overlay: {filename}")

    variants, digests, ids = {}, set(), set()
    baseline = None
    for marked in (False, True):
        for name, source in _SOURCES.items():
            part = out / (name + ("T" if marked else "U"))
            part.mkdir()
            src, target = part / "src", part / "target"
            target.mkdir()
            env["CARGO_TARGET_DIR"] = str(target)
            git(part, "clone", "--quiet", "--shared", "--no-checkout", str(repo), str(src))
            git(src, "checkout", "--quiet", "--detach", source)
            require(git(src, "rev-parse", "HEAD").decode().strip() == source, "wrong source")
            overlays = {}
            for filename, data in patches.items():
                if not marked and filename == "markers.patch":
                    continue
                before = git(src, "write-tree").decode().strip()
                git(src, "apply", "--index", "-", data=data)
                changed = git(src, "diff", "--cached", "--name-only", before).decode().splitlines()
                require(set(changed) == _PATCH_FILES[filename], f"unexpected files in {filename}")
                overlays[filename] = hashlib.sha256(data).hexdigest()
            tree = git(src, "write-tree")
            toolchain = _toolchain(src, env, deadline)
            lock = _build_digest(src / "Cargo.lock")
            if baseline is None:
                baseline = (toolchain, lock)
            require((toolchain, lock) == baseline, "toolchain or lockfile changed")
            _compile_bench(src, target, env, deadline)
            git(src, "add", "--force", "--all")
            require(git(src, "write-tree") == tree, "source changed during build")
            artifact = _built_artifact(target)
            binary = part / "wal_write_path"
            digest = _build_digest(artifact)
            shutil.copy2(artifact, binary)
            identity = _inspect_binary(binary, marked, deadline)
            require(digest not in digests and identity["build_id"] not in ids,
                    "duplicate binary or build ID")
            digests.add(digest)
            ids.add(identity["build_id"])
            manifest = dict(source_sha=source, source_tree=git(src, "rev-parse", "HEAD^{tree}").decode().strip(),
                            patched_tree=tree.decode().strip(), lock_sha256=lock, overlays=overlays,
                            rustflags=env["RUSTFLAGS"], incremental=env["CARGO_INCREMENTAL"],
                            command=_BUILD_CMD, binary_sha256=digest, **toolchain, **identity)
            (part / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
            verify_binary(binary)
            variants[name, marked] = binary
            shutil.rmtree(target)
            _build_timeout(deadline)
    return variants


class SchedulerTimeline:
    """Index the qualified recorder's switch-out and wake-to-run pairs by TID."""

    def __init__(self, scheduler, pid):
        require(scheduler["category"] == "scheduler" and scheduler["native_pid"] == pid,
                "wrong scheduler process")
        self.life = {int(t): bounds for t, bounds in scheduler["thread_lifetimes_ns"].items()}
        require(self.life.get(pid) == scheduler["window_ns"], "wrong exec lifetime")
        wake = {}
        for row in scheduler["wakeup_to_run"]:
            key = row["tid"], row["end_ns"]
            require(key not in wake, "duplicate scheduler wake")
            wake[key] = row["begin_ns"]
        self.spans = collections.defaultdict(list)
        self.ends = collections.defaultdict(list)
        for row in sorted(scheduler["offcpu"], key=lambda r: r["begin_ns"]):
            tid, start, end = row["tid"], row["begin_ns"], row["end_ns"]
            self.check(tid, start, end)
            ends = self.ends[tid]
            require(not ends or ends[-1] <= start, "overlapping scheduler switches")
            ready = wake.pop((tid, end), None)
            if row.get("exit_bounded"):
                ready = None
            elif row["state"] in ("R", "R+"):
                require(ready is None or ready == start, "ambiguous preemption")
                ready = start
            elif ready is not None:
                require(start <= ready <= end, "wake outside sleep")
            self.spans[tid].append((start, ready, end))
            ends.append(end)
        # The child's first dispatch can have a wake without a preceding switch-out.
        for (tid, end), start in wake.items():
            self.check(tid, start, end)
            require(tid != pid and (not self.spans[tid] or end <= self.spans[tid][0][0]),
                    "unmatched scheduler wake")
            self.life[tid] = [end, self.life[tid][1]]

    def check(self, tid, start, end):
        require(tid in self.life and self.life[tid][0] <= start <= end <= self.life[tid][1],
                "outside qualified thread lifetime")

    def witness(self, tid, stamp):
        self.check(tid, stamp, stamp)
        index = bisect.bisect_right(self.ends[tid], stamp)
        spans = self.spans[tid]
        require(index == len(spans) or stamp <= spans[index][0], "marker while off CPU")

    def split(self, tid, start, end):
        self.check(tid, start, end)
        blocked = runnable = 0
        spans = self.spans[tid]
        for i in range(bisect.bisect_right(self.ends[tid], start), len(spans)):
            out, wake, back = spans[i]
            if out >= end:
                break
            require(wake is not None, "missing scheduler wake or dispatch")
            blocked += max(0, min(wake, end) - max(start, out))
            runnable += max(0, min(back, end) - max(start, wake))
        return dict(blocked=blocked, runnable=runnable, running=end-start-blocked-runnable)


def join_marked(markers, scheduler, pid, cell, count):
    """Partition each operation at ordered stage boundaries; never add a nested wait."""
    stream = cell == "stream_append/durable/1w/1k/b1"
    require(stream or cell == "wal_durable/1w/1k", "unknown marker workload")
    timeline = SchedulerTimeline(scheduler, pid)
    stages = ["begin", "encode_start", "encode_end", "enqueue", "dequeue",
              "write_start", "write_end", "sync_start", "sync_end"]
    names = ["prepare", "encode", "submit", "queue", "writer_prepare", "write",
             "before_sync", "sync"]
    if stream:
        stages.extend(["hook_start", "hook_end"])
        names.extend(["before_hook", "hook"])
    stages.extend(["ack", "resume", "end"])
    names.extend(["before_ack", "resume", "finish"])
    header = "pid\ttid\tmonotonic_ns\top\tbatch\tstage\tmeasured\tbytes\tdev\tino\toffset\tlatency_ns\n"
    writer = previous_file = None
    previous_ns = warmup = 0
    ends = {}
    measured = []
    with Path(markers).open(encoding="ascii") as source:
        require(source.readline() == header, "wrong marker schema or clock")
        for index, line in enumerate(source):
            group, i = divmod(index, len(stages))
            fields = line.rstrip("\n").split("\t")
            require(line.endswith("\n") and len(fields) == 12 and fields.pop(5) == stages[i]
                    and all(s.isdecimal() and len(s) <= 20 for s in fields),
                    "malformed or out-of-order marker")
            process, tid, stamp, op, batch, phase, size, dev, ino, offset, latency = map(int, fields)
            require(process == pid and op == batch == group+1 and phase in (0, 1)
                    and size > 1024 and ino > 0 and previous_ns <= stamp,
                    "invalid process, operation, frame or timestamp")
            timeline.witness(tid, stamp)
            previous_ns = stamp
            if i == 0:
                identity = phase, size, dev, ino, offset, latency
                caller = tid
                stamps = []
            require(identity == (phase, size, dev, ino, offset, latency), "inconsistent frame identity")
            if i < 4:
                require(tid == caller, "caller changed before enqueue")
            elif i < len(stages)-2:
                if writer is None:
                    writer = tid
                require(tid == writer and writer != caller, "wrong WAL writer")
            else:
                if stages[i] == "resume":
                    resumed = tid
                require(tid == resumed and tid != writer, "wrong returning caller")
            stamps.append(stamp)
            if stages[i] != "end":
                continue
            require(0 < stamp-stamps[0] <= latency, "invalid operation duration")
            file_id = f"{dev}:{ino}"
            require(file_id == previous_file or file_id not in ends, "reused segment")
            require(offset == ends.get(file_id, 24), "missing or overlapping WAL bytes")
            ends[file_id] = offset + size
            previous_file = file_id
            if not phase:
                require(not measured, "warmup after measurement")
                warmup += 1
                continue
            phases = {}
            for j, name in enumerate(names):
                # Queue time is observed on the receiving writer. After ack observe
                # the actual resuming worker, which can differ from the submitter.
                owner = caller if j < 3 else resumed if name in ("resume", "finish") else writer
                phases[name] = dict(tid=owner, **timeline.split(owner, stamps[j], stamps[j+1]))
            totals = {k: sum(p[k] for p in phases.values()) for k in ("blocked", "runnable", "running")}
            require(sum(totals.values()) == stamp-stamps[0], "incomplete operation accounting")
            measured.append(dict(operation_id=op, batch=batch, dev=dev, ino=ino, offset=offset,
                                 frame_bytes=size, begin_ns=stamps[0], end_ns=stamp,
                                 latency_ns=latency, boundary_ns=latency-(stamp-stamps[0]),
                                 elapsed_ns=stamp-stamps[0], phases=phases, totals_ns=totals))
    require(warmup and len(measured) == count > 0 and len(stamps) == len(stages),
            "incomplete warmup, operation or committed count")
    ranked = sorted(measured, key=lambda op: op["latency_ns"])
    tails = {label: ranked[int((count-1)*fraction + 0.5)]
             for label, fraction in (("p50", .50), ("p99", .99), ("p99.9", .999))}
    return dict(count=count, warmup_count=warmup, payload_bytes=count*1024,
                frame_bytes=sum(op["frame_bytes"] for op in measured), segment_ends=ends,
                tails=tails, all_operations=measured,
                limits="Ranks use the benchmark latency. Unattributed boundary_ns is outside the markers. Phase values are thread state in ns. "
                       "Queue observes the writer and resume observes the returning worker. "
                       "Running includes unrelated work on that thread, especially across await.")


def verify_controls(donor, control):
    require(control["complete"] is True and control["benchmark_invocations"] == 0
            and control["end_ns"] <= control["deadline_ns"]
            and len(control["controls"]) == 3, "controls incomplete")
    for mode, proof in zip(("protected", "deadline", "rescue"), control["controls"]):
        donor.validate_control(mode, proof)


def verify_tools(tools):
    def git(*args):
        return subprocess.check_output(["git", "-C", tools, *args], text=True, timeout=10)

    require(git("rev-parse", "HEAD").strip() == DONOR, "wrong qualification tools")
    require(not git("status", "--porcelain", "--untracked-files=all"), "dirty qualification tools")


def qualification(tools):
    """Require both fresh packages and their actual native proof on this host."""
    verify_tools(tools)
    sys.path.insert(0, str(tools / "scripts"))
    import perf_trace_linux_qualification as donor
    import stream_durable_diagnostic as native

    for module in (donor, native):
        require(Path(module.__file__).resolve().parent == tools / "scripts", "tool origin")
    for kind in ("CTRL", "QUAL"):
        root = Path(os.environ[kind])
        donor.validate_root(root, os.environ[kind + "_NONCE"], os.getuid(), os.getgid())
        donor.verify_inventory(root, donor.strict_json(root / "inventory.json"))
        receipt = donor.strict_json(root / "tooling-receipt.json")
        donor.verify_tooling(tools, receipt)
        for key in ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT", "GITHUB_JOB", "GITHUB_SHA"):
            require(receipt["provenance"][key] == os.environ[key], "foreign qualification")
        host = donor.strict_json(root / "host.json")
        require(host["affinity"] == sorted(os.sched_getaffinity(0))
                and host["kernel"]["node"] == os.uname().nodename
                and root.stat().st_dev == tools.stat().st_dev, "qualification host changed")
        if kind == "CTRL":
            verify_controls(donor, donor.strict_json(root / "controls-result.json"))
        else:
            accepted = donor.strict_json(root / "recorder-acceptance.json")
            require(accepted == donor.check_recorders(tools, receipt, root / "recorders")
                    and accepted["accepted"] is True, "recorder receipt mismatch")
    return native


def verify_host(reference, snapshot):
    for key in ("affinity", "temporary_device"):
        require(snapshot[key] == reference[key], "host changed: " + key)
    for process in snapshot["competing_processes"]:
        name = process["comm"]
        require(name not in {"rustc", "cargo", "perf", "clang", "gcc", "cc1", "cc1plus"}
                and not name.startswith(("wal_write_path", "wal-diag-")), "competing process: " + name)


def collect(native, output, deadline, ordinary, planned, binary, index, reference):
    side = planned["side"]
    marked = planned["block"].startswith("T")
    directory = output / f"{index:02d}-{planned['block']}-{side}"
    directory.mkdir()
    tmp = output / "runtime" / directory.name
    tmp.mkdir()
    marker = directory / "events.bin"
    proof = output / "ordinary-resources.json"
    env = dict(native.fixed_environment(tmp), SPIKE_REPS="1", SPIKE_FILTER=planned["cell"])
    if marked:
        env["PRKDB_STREAM_DURABLE_DIAGNOSTIC_DIR"] = str(marker)
    verify_binary(binary)
    digest = native.digest(binary)
    alias = output / ("wal-diag-" + side)
    shutil.copyfile(binary, alias)
    alias.chmod(0o755)
    require(native.digest(alias) == digest, "binary copy mismatch")
    if marked:
        cmd = native.profile_command("scheduler", alias, directory, proof, digest)
        cmd = native.root_command(cmd, env, directory, proof, output, deadline)
    else:
        cmd = native.legacy.scoped_command(alias, directory, proof, digest)
    native.legacy.quiet()
    before = native.host_snapshot(tmp)
    native.dump(directory / "host-before.json", before)
    verify_host(reference, before)
    try:
        native.execute(cmd, env, directory, output, deadline, marked)
    finally:
        after = native.host_snapshot(tmp)
        native.dump(directory / "host-after.json", after)
    verify_host(reference, after)
    native.legacy.quiet()
    launch = native.legacy.validate_native_evidence(directory, ordinary)
    require(launch["binary_sha256"] == digest == native.digest(alias)
            and launch["binary"] == str(alias), "wrong native launch")
    row = parse_output((directory / "stdout.txt").read_text(), planned["cell"])
    if marked:
        summary = native.render_category("scheduler", directory, output, proof, deadline, ordinary)
        require(marker.is_file() and not marker.is_symlink()
                and marker.stat().st_size <= native.OBSERVER_LIMIT, "invalid marker file")
        joined = join_marked(marker, summary, launch["pid"], planned["cell"], row["count"])
        for label, metric in (("p50", "p50_us"), ("p99", "p99_us"), ("p99.9", "p999_us")):
            us = joined["tails"][label]["latency_ns"] / 1000.0
            require(float(f"{us:.1f}") == row[metric], "marker and benchmark tail differ")
        with (directory / "operations.json").open("x") as stream:
            json.dump(joined.pop("all_operations"), stream, separators=(",", ":"), allow_nan=False)
        row["attribution"] = joined
    require(not native.budget_breach(directory, output), "evidence budget")
    deadline.remaining()
    return dict(planned, **row, pid=launch["pid"], directory=directory.name,
                source=_SOURCES[side], binary_sha256=digest)


def experiment(repo, evidence, tools, end):
    native = qualification(tools)
    builds = evidence / "builds"
    builds.mkdir()
    require(repo.stat().st_dev == builds.stat().st_dev == tools.stat().st_dev, "filesystem drift")
    affinity = os.sched_getaffinity(0)
    native.legacy.quiet()
    reference = native.host_snapshot(evidence)
    reference["free_bytes"] = shutil.disk_usage(evidence).free
    native.dump(evidence / "host.json", reference)
    verify_host(reference, reference)
    variants = build_variants(repo, builds, end - 60)
    # Seal all four files together before collecting the first row.
    seals = {key: (native.digest(path), native.digest(path.parent / "manifest.json"))
             for key, path in variants.items()}
    require(len(seals) == 4, "missing build")
    _build_timeout(end - 60)
    with native.diagnostic_session(evidence / "pairs", "paired-durable", False) as session:
        output, deadline, result, runs = session
        deadline.end_ns = min(deadline.end_ns, int((end - 60) * 1e9))
        deadline.cleanup_end_ns = min(deadline.cleanup_end_ns, int(end * 1e9))
        runtime = output / "runtime"
        runtime.mkdir()
        native.dump(output / "preflight.json", native.legacy.preflight(runtime))
        ordinary = native.legacy.resource_proof()
        native.dump(output / "ordinary-resources.json", ordinary)
        proc = output / "ordinary-live-proc"
        proc.mkdir()
        identity = native.legacy.proc_identity("self", proc)
        native.legacy.validate_identity(identity, ordinary)
        native.dump(proc / "identity.json", identity)
        native.dump(output / "schedule.json", schedule())
        result["build_provenance_checked"] = True
        for index, planned in enumerate(schedule()):
            deadline.remaining()
            require(index < 32 and affinity == os.sched_getaffinity(0), "cap or affinity drift")
            key = planned["side"], planned["block"][0] == "T"
            binary = variants[key]
            require(seals[key] == (native.digest(binary), native.digest(binary.parent / "manifest.json")),
                    "variant drift")
            result["benchmark_invocations"] += 1
            runs.append(collect(native, output, deadline, ordinary, planned, binary, index, reference))
            native.dump(output / "runs.json", runs)
        native.dump(output / "comparison.json", compare(runs))
        result.update(complete=True, verdict="evidence collected, attribution pending review")


FILES = (".github/workflows/stream-durable.yml", ".github/workflows/remediation-gate.yml", "scripts/stream_durable_pair.py",
         "scripts/test_stream_durable_pair.py", "scripts/testdata/stream_durable/selector.patch",
         "scripts/testdata/stream_durable/markers.patch",
         "docs/remediation/decisions/2026-12-23-stream-durable-diagnostic-design.md")


def manifest(repo):
    return json.dumps({name: _build_digest(repo / name) for name in FILES},
                      sort_keys=True, indent=2) + "\n"


def verify_dispatch(env, system, machine, cpus):
    repo = "prk-Jr/prkdb"
    ref = "refs/heads/wip-2.15b.6-hosted"
    caller = f"{repo}/.github/workflows/remediation-gate.yml@{ref}"
    require(env.get("GITHUB_EVENT_NAME") == "workflow_dispatch"
            and env.get("GITHUB_RUN_ATTEMPT") == "1", "manual first attempt only")
    require(env.get("GITHUB_REPOSITORY") == repo and env.get("GITHUB_REF") == ref
            and env.get("GITHUB_WORKFLOW_REF") == caller, "unexpected diagnostic caller")
    revision = env.get("REVIEWED_REVISION", "")
    require(re.fullmatch("[a-f0-9]{40}", revision) and revision == env.get("GITHUB_SHA")
            and revision == env.get("GITHUB_WORKFLOW_SHA"), "workflow revision mismatch")
    require(re.fullmatch("[a-f0-9]{64}", env.get("EXPECTED_MANIFEST", "")), "invalid manifest")
    require(env.get("HOST_KIND") == "github-hosted"
            and (system, machine, cpus) == ("Linux", "x86_64", 4), "unqualified host")


if __name__ == "__main__":
    source = Path(__file__).resolve().parents[1]
    inventory = manifest(source)
    if sys.argv[1:] == ["manifest"]:
        print(inventory, end="")
    else:
        require(sys.argv[1:] in (["check"], ["run"]), "expected check, manifest or run")
        verify_dispatch(os.environ, platform.system(), platform.machine(), len(os.sched_getaffinity(0)))
        require(hashlib.sha256(inventory.encode()).hexdigest() == os.environ["EXPECTED_MANIFEST"],
                "unapproved diagnostic sources")
        if sys.argv[1:] == ["check"]:
            verify_tools(source.parent / "tools")
            sys.exit(0)
        evidence = Path(os.environ["EVIDENCE"])
        (evidence / "manifest.json").write_text(inventory)
        experiment(source, evidence, source.parent / "tools", int(os.environ["START_NS"])/1e9 + 3180)
