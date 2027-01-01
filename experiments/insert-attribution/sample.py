"""Run unmodified fixture binaries in fresh processes; keep every row, including outliers.

    sample.py BINDIR OUTDIR free N [REV]     N processes per binary and case, OS entropy
    sample.py BINDIR OUTDIR seeded N   N seeds, same seed for both variants (SEED_DYLIB)
"""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys

CASES = ["cold", "warm", "empty", "small", "large", "random", "plain", "multi", "collision"]


def row(binary, case, env):
    out = subprocess.run([binary, case], env=env, check=True, capture_output=True, text=True).stdout
    return json.loads(out)


def main(bindir, outdir, mode, n, revs):
    outdir.mkdir(parents=True, exist_ok=True)
    for rev in revs:
        for variant in ("original", "proposed"):
            path = outdir / f"{rev}-{variant}-{mode}.jsonl"
            jobs = []
            for i in range(n):
                env = {k: v for k, v in os.environ.items() if k != "PROBE_SEED"}
                if mode == "seeded":
                    env |= {"PROBE_SEED": str(i), "DYLD_INSERT_LIBRARIES": os.environ["SEED_DYLIB"]}
                jobs += [(i, case, env) for case in CASES]
            binary = bindir / f"{rev}-{variant}"
            with path.open("x") as f, ThreadPoolExecutor(4) as pool:  # "x": never overwrite
                for (i, _, _), r in zip(jobs, pool.map(lambda j: row(binary, j[1], j[2]), jobs)):
                    f.write(json.dumps([i, r]) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3], int(sys.argv[4]),
         sys.argv[5:] or ["current", "key"])
