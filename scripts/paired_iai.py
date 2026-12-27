"""Compare two pinned iai_hot_paths builds in one Linux job."""
import hashlib
import json
import subprocess
from pathlib import Path
import re
import sys

import perf_gate_deltas as gate


NAMES = frozenset("""
bench_wal_put_100 bench_wal_get_one bench_wal_batch_of_100 bench_indexed_insert_one
bench_batch_encode bench_batch_decode bench_records_encode bench_records_decode
bench_records_encode_100 bench_records_decode_100 bench_stream_append_100 bench_stream_read_100
bench_encode_record_key_u64 bench_encode_record_key_string bench_encode_record_key_uuid
""".split())


def check_refs(base, head):
    if base == head or not all(re.fullmatch("[0-9a-f]{40}", ref) for ref in (base, head)):
        raise ValueError("two distinct full commit SHAs required")


def check_historical(base, head):
    """Only the reviewed historical-to-Phase-2 pair uses this diagnostic."""
    import perf_measurement_run as protocol

    check_refs(base, head)
    for sha, path, digest in (
        (base, protocol.BENCH, protocol.MEASURED_HASH),
        (head, protocol.BENCH, protocol.PHASE_TWO_HASH),
        (head, protocol.MEASURED, protocol.MEASURED_HASH),
    ):
        source = subprocess.check_output(["git", "show", f"{sha}:{path}"])
        if hashlib.sha256(source).hexdigest() != digest:
            raise ValueError(f"unrecognized historical comparison input {sha}:{path}")


def profile_count(path):
    # The declared event order determines the position of the Ir counter.
    text = path.read_text(errors="replace")
    events = re.findall(r"^events: (.+)$", text, re.M)
    totals = re.findall(r"^totals: (.+)$", text, re.M)
    if len(events) != 1 or len(totals) != 1 or events[0].split().count("Ir") != 1:
        raise ValueError(f"missing or ambiguous counters in {path}")
    return int(totals[0].split()[events[0].split().index("Ir")])


def counts(root):
    results = {}
    for path in gate.find_summaries(root):
        row = json.loads(path.read_text())
        name = gate.benchmark_name(row).removeprefix("iai_hot_paths::hot_paths::")
        if name not in NAMES or name in results or path.parent.name != name:
            raise ValueError(f"unexpected or duplicate benchmark {name}")
        ir = gate.find_ir_total(row)
        if not ir or ir[1]:
            raise ValueError(f"invalid Callgrind summary for {name}")
        metrics = ir[0]["metrics"]
        if set(metrics) != {"Left"} or set(metrics["Left"]) != {"Int"}:
            raise ValueError(f"expected a fresh integer measurement for {name}")
        value = metrics["Left"]["Int"]
        if type(value) is not int or value <= 0:
            raise ValueError(f"invalid instruction count for {name}")
        raw = sum(profile_count(p) for p in path.parent.glob(f"callgrind.{name}*.out"))
        if raw != value:
            raise ValueError(f"{name} reports {value} instructions but profiles total {raw}")
        results[name] = value
    if results.keys() != NAMES:
        raise ValueError(f"missing benchmarks {sorted(NAMES - results.keys())}")
    return results


def regresses(base, head):
    return head * 100 > base * 105


def compare(root):
    base, head = (counts(root / side) for side in ("base", "head"))
    failed = []
    print("| Benchmark | Base | Head | Change | Result |")
    print("|---|---:|---:|---:|---|")
    for name in sorted(NAMES):
        a, b = base[name], head[name]
        bad = regresses(a, b)
        if bad:
            failed.append(name)
        print(f"| {name} | {a} | {b} | {(b-a)/a:+.4%} | {'FAIL' if bad else 'ok'} |")
    return int(bool(failed))


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "check-refs":
        check_refs(*sys.argv[2:])
    elif len(sys.argv) == 4 and sys.argv[1] == "check-historical":
        check_historical(*sys.argv[2:])
    elif len(sys.argv) == 2:
        sys.exit(compare(Path(sys.argv[1])))
    else:
        sys.exit("expected check-refs BASE HEAD or a profile directory")
