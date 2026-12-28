"""Summarize independent Callgrind windows. These are diagnostic counts only."""
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path


def parse(text):
    def one(pattern):
        matches = re.findall(pattern, text, re.MULTILINE)
        if len(matches) != 1:
            raise ValueError(f"Expected one {pattern}")
        return matches[0]

    phase = one(r"^desc: Trigger: .*?prkdb-([\w-]+)\s*$")
    thread = int(one(r"^thread: (\d+)$"))
    one(r"^events: Ir$")
    total = int(one(r"^totals: (\d+)$"))
    cost = allocator = registrations = 0
    edge = False
    fn = callee = None
    stacks = {}
    for line in text.splitlines():
        if line.startswith("fn="):
            fn = line[3:]
        elif line.startswith("cfn="):
            callee = line[4:]
        elif line.startswith("calls="):
            if edge or not callee:
                raise ValueError("Missing call edge context")
            edge = True
            if callee.startswith("__cxa_thread_atexit"):
                registrations += int(line.split()[0][6:])
            callee = None
        elif re.match(r"^\d+ ", line):
            if not edge:
                if not fn:
                    raise ValueError("Missing function")
                value = int(line.split()[1])
                cost += value
                if re.match(r"^_?mi_", fn):
                    allocator += value
                    stacks[fn] = stacks.get(fn, 0) + value
            edge = False
    if edge or total <= 0 or cost != total:
        raise ValueError(f"Invalid {phase} direct instructions {cost} vs {total}")
    return dict(phase=phase, thread=thread, instructions=cost, allocator=allocator,
                allocator_contexts=stacks, tls_registration_edges=registrations)


def read_windows(root):
    rows = {}
    for path in sorted(root.glob("callgrind.*")):
        text = path.read_text(errors="replace")
        if not re.search(r"^desc: Trigger: .*prkdb-", text, re.MULTILINE):
            continue
        row = parse(text)
        name = row["phase"]
        if name in rows:
            raise ValueError(f"Unexpected or duplicate phase {name}")
        rows[name] = dict(row, file=path.name)
    return rows


def collect(root, expected):
    rows = read_windows(root)
    if set(rows) != set(expected) or len({r["thread"] for r in rows.values()}) != 1:
        raise ValueError(f"Missing phases or mixed workers for {expected}")
    return [rows[k] for k in expected]


def run(root, binary, args):
    root.mkdir()
    cmd = ["valgrind", "--tool=callgrind", "--separate-threads=yes",
           "--compress-pos=no", "--compress-strings=no", "--separate-callers=6",
           f"--callgrind-out-file={root}/callgrind.%p", str(binary), *args]
    (root / "command.json").write_text(json.dumps({
        "argv": cmd, "sha256": hashlib.sha256(binary.read_bytes()).hexdigest()
    }))
    with (root / "stdout").open("xb") as stdout, (root / "stderr").open("xb") as stderr:
        subprocess.run(cmd, stdout=stdout, stderr=stderr, check=True, timeout=180)
    return (root / "stdout").read_text()


def main(out, binaries):
    root = out / "readers"
    stdout = run(root, binaries / "thread_probe", [])
    if "16 verified hits" not in stdout:
        raise ValueError("Missing WAL checks")
    profiles = read_windows(root)
    pairs = [[f"{prefix}{phase}-{i}" for phase in ("first", "repeat")]
             for i in range(8) for prefix in ("", "pin_")]
    if set(profiles) != {k for pair in pairs for k in pair}:
        raise ValueError("Incomplete worker coverage")
    for first, repeat in pairs:
        if profiles[first]["thread"] != profiles[repeat]["thread"]:
            raise ValueError(f"Mixed workers for {first}")
        print(first, profiles[first]["instructions"], profiles[repeat]["instructions"])
    (root / "profiles.json").write_text(json.dumps(profiles, indent=2))
    for names, count in [(0, 1), (1, 1), (2, 1), (64, 1), (0, 64)]:
        root = out / f"catalog-{names}-{count}"
        stdout = run(root, binaries / "catalog_probe", [str(names), str(count)])
        phases = ["storage", "catalog"]
        if count == 1:
            if names:
                phases.extend(["first", "typed_hit"])
            if names > 1:
                phases.append("second")
            phases.extend(["grown", "drop_catalog", "reopened", "reopened_lookup", "verified"])
        else:
            phases.append("drop_catalog")
        phases.append("drop_storage")
        allocations = [json.loads(line) for line in stdout.splitlines()]
        if [r["phase"] for r in allocations] != ["start", *phases] or any(
                r["names"] != names or r["catalogs"] != count for r in allocations):
            raise ValueError("Catalog cell mismatch")
        rows = collect(root, phases)
        for row, allocation in zip(rows, allocations[1:]):
            row["requests"] = allocation
            print(root.name, row["phase"], row["instructions"], row["allocator"])
        (root / "profiles.json").write_text(json.dumps(rows, indent=2))


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
