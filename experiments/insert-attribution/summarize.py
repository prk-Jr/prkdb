"""Summarize sample.py output. The matched-seed verdict is the original check.py rule.

    summarize.py CHECK_DIR OUTDIR free|seeded     CHECK_DIR holds the pinned check.py
"""
from collections import Counter, defaultdict
import json
from pathlib import Path
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, sys.argv[1])
from check import CASES, check  # noqa: E402  (unchanged from 8f7d860)


def load(path):
    runs = defaultdict(list)
    for line in path.read_text().splitlines():
        i, row = json.loads(line)
        runs[i].append(row)
    return {i: check(rows) for i, rows in runs.items()}


def main(out, mode, revs):
    failed = False
    for rev in revs:
        a, b = (load(out / f"{rev}-{v}-{mode}.jsonl") for v in ("original", "proposed"))
        assert a.keys() == b.keys() and a
        if mode == "free":
            for case in CASES:
                for name, runs in (("original", a), ("proposed", b)):
                    seen = Counter((r[case]["insert_calls"], r[case]["insert_bytes"],
                                    r[case]["lifetime_bytes"]) for r in runs.values())
                    print(rev, case, name, "calls/insert bytes/lifetime bytes x runs:",
                          " ".join(f"{k[0]}/{k[1]}/{k[2]}x{n}" for k, n in sorted(seen.items())))
        else:
            for case in CASES:
                deltas = Counter()
                for seed in a:
                    d = {k: b[seed][case][k] - v for k, v in a[seed][case].items()}
                    deltas[tuple(sorted(d.items()))] += 1
                    failed |= any(v > 0 for v in d.values())
                print(rev, case, "candidate minus control:",
                      "; ".join(f"{dict(k)} x{n}" for k, n in deltas.items()))
    if failed:
        raise SystemExit("hold for allocation increase")


main(Path(sys.argv[2]), sys.argv[3], sys.argv[4:] or ["current", "key"])
