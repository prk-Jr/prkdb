"""Linux Cargo runner for the isolated compaction diagnostic."""

import ctypes
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
import time


def observer(library):
    read = ctypes.CDLL(str(library)).pages
    read.argtypes = [ctypes.c_int, ctypes.POINTER(ctypes.c_uint64)]
    read.restype = ctypes.c_int

    def pages(fd):
        result = (ctypes.c_uint64 * 3)()
        error = read(fd, result)
        if error:
            raise OSError(error, os.strerror(error))
        return list(result)

    return pages


def validate(base, root, case, argv):
    expected = {"ordinary": ["--nocapture"], "chaos": ["--test-threads=4", "--nocapture"]}
    if root != base / "compaction-build" or root.resolve() != root:
        raise ValueError("unexpected Cargo target")
    if not argv or argv[1:] != expected.get(case):
        raise ValueError("unexpected compaction selection")
    exe = Path(argv[0])
    match = re.fullmatch(r"compaction_test-([0-9a-f]{16})", exe.name)
    if (not match or exe.parent != root / "debug/build/prkdb" / match[1] / "out"
            or not exe.is_file() or exe.resolve() != exe):
        raise ValueError("unexpected test executable")


def control(root, pages, sync, report):
    # Some filesystems return zero even for a newly dirtied file.
    with tempfile.NamedTemporaryFile(dir=root) as sample:
        sample.write(b"x" * (1 << 20))
        sample.flush()
        fd = sample.fileno()
        before = report["control_before"] = pages(fd)
        if not before[0] or not before[1]:
            raise RuntimeError("could not observe dirty control pages")
        sync(fd)
        after = report["control_after"] = pages(fd)
        if any(after[1:]):
            raise RuntimeError("control still pending after fdatasync")


def inventory(root):
    files = {}
    device = root.stat().st_dev

    def fail(error):
        raise error

    for directory, _, names in os.walk(root, onerror=fail):
        for name in names:
            path = Path(directory) / name
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or not info.st_size:
                continue
            if info.st_dev != device:
                raise RuntimeError(f"foreign filesystem at {path}")
            files.setdefault(info.st_ino, []).append(path)
    return files


def drain(root, pages, sync, report):
    files = inventory(root)
    report["files"] = len(files)
    device = root.stat().st_dev

    def visit(inode, action):
        paths = files[inode]
        fd = os.open(paths[0], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            info = os.fstat(fd)
            if (info.st_dev, info.st_ino, info.st_nlink) != (device, inode, len(paths)):
                raise RuntimeError(f"changed or externally linked output {paths[0]}")
            return action(fd)
        finally:
            os.close(fd)

    def scan(stage):
        totals = [0, 0, 0]
        pending = {}
        for inode in files:
            counts = visit(inode, pages)
            for i, count in enumerate(counts):
                totals[i] += count
            if any(counts[1:]):
                pending[inode] = counts
        memory = Path("/proc/meminfo")
        report[stage] = dict(
            pages=totals,
            pending={str(files[k][0].relative_to(root)): v for k, v in pending.items()},
            system_kib=dict(re.findall(r"^(Dirty|Writeback):\s+(\d+)", memory.read_text(), re.M))
            if memory.exists() else {},
            end_ns=time.monotonic_ns(),
        )
        return pending

    pending = scan("before")
    for inode in pending:
        visit(inode, sync)
    report["sync_end_ns"] = time.monotonic_ns()
    if scan("after"):
        raise RuntimeError("build writes still pending")


def main(argv):
    base = Path(os.environ["RUNNER_TEMP"]).resolve()
    root = Path(os.environ["CARGO_TARGET_DIR"])
    case = os.environ["BUILD_CASE"]
    validate(base, root, case, argv)
    dest = Path(os.environ["EVIDENCE"]) / f"{case}-build.json"
    report = dict(argv=argv, start_ns=time.monotonic_ns(), page_bytes=os.sysconf("SC_PAGE_SIZE"))
    try:
        pages = observer(base / "pages.so")
        control(root, pages, os.fdatasync, report)
        drain(root, pages, os.fdatasync, report)
    except Exception as error:
        report["error"] = str(error)
        raise
    finally:
        with dest.open("x") as output:
            json.dump(report, output, indent=2)
    os.execv(argv[0], argv)


if __name__ == "__main__":
    main(sys.argv[1:])
