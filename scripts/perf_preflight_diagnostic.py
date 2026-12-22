#!/usr/bin/env python3
"""Bounded source package and fixed perf-startup evidence collector.

Packaging never launches perf. The ordinary-Linux collect API runs one fixed
version target; evidence cannot establish the historical host's cause.
"""
import argparse
import errno
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import shutil
import signal
import sys
import tempfile
import threading
import time
import stat
import subprocess

import perf_trace_linux_qualification as q

SOURCE_PATHS = tuple(q.ALLOWLIST) + (
    'scripts/perf_preflight_diagnostic.py',
    'scripts/test_perf_preflight_diagnostic.py',
    'docs/superpowers/specs/2026-11-24-perf-preflight-diagnostic-design.md',
    'docs/superpowers/plans/2026-11-24-perf-preflight-diagnostic.md',
)
FLAGS = dict(diagnostic_only=True, timing_eligible=False,
             benchmark_invocations=0, historical_cause_proven=False)
PROVENANCE_KEYS = ('GITHUB_EVENT_NAME', 'GITHUB_RUN_ID', 'GITHUB_RUN_ATTEMPT',
                   'GITHUB_JOB', 'GITHUB_SHA', 'GITHUB_REF',
                   'GITHUB_WORKFLOW_REF', 'GITHUB_WORKFLOW_SHA')
FILE_LIMIT = 1 << 20
require = q.require


def canonical(path):
    require(isinstance(path, (str, os.PathLike)), 'path type')
    raw = os.fspath(path)
    require(type(raw) is str and raw and os.path.isabs(raw)
            and os.path.normpath(raw) == raw, 'absolute canonical path required')
    return q.no_links(Path(raw))


def read_regular(path):
    path = canonical(path)
    try:
        before = path.lstat()
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1,
                'single-link regular file required')
        data = q.read_regular(path, FILE_LIMIT)
        after = path.lstat()
    except OSError as error:
        raise ValueError('regular file unavailable: ' + str(error)) from error
    require((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) ==
            (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
            and after.st_nlink == 1, 'file identity changed')
    return data


def read_json(path):
    def pairs(items):
        result = {}
        for key, value in items:
            require(key not in result, 'duplicate JSON key')
            result[key] = value
        return result

    def constant(value):
        raise ValueError('nonfinite JSON constant')

    try:
        return json.loads(read_regular(path), object_pairs_hook=pairs, parse_constant=constant)
    except (UnicodeError, RecursionError, json.JSONDecodeError) as error:
        raise ValueError('malformed JSON receipt') from error


def write_json(path, value):
    data = (json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + '\n').encode()
    require(0 < len(data) <= FILE_LIMIT, 'receipt cap')
    with canonical(path).open('xb') as stream:
        stream.write(data)


def identity(data):
    return dict(q.identity(data), blob=hashlib.sha1(
        b'blob ' + str(len(data)).encode() + b'\0' + data).hexdigest())


def source_files(repo):
    require(len(SOURCE_PATHS) == 41 and len(set(SOURCE_PATHS)) == 41,
            'exact 41-source closure required')
    files = {}
    for name in SOURCE_PATHS:
        q.relative(name)
        files[name] = identity(read_regular(repo / name))
    inherited = q.sources(repo)
    require(type(inherited) is dict and set(inherited) == set(q.ALLOWLIST) and len(inherited) == 37,
            'historical source inventory')
    require(all(inherited[name] == {key: files[name][key] for key in ('bytes', 'sha256')}
                for name in q.ALLOWLIST), 'historical/current source drift')
    return files


def git_blobs(repo, head):
    result = subprocess.run(['git', '-C', str(repo), 'ls-tree', '-rz', head, '--', *SOURCE_PATHS],
                            capture_output=True, timeout=10, check=False)
    require(result.returncode == 0 and len(result.stdout) <= FILE_LIMIT, 'Git source tree failed')
    files = {}
    try:
        for entry in result.stdout.split(b'\0'):
            if not entry:
                continue
            metadata, name = entry.split(b'\t', 1)
            mode, kind, blob = metadata.decode('ascii').split(' ')
            name = name.decode('utf-8')
            require(mode in ('100644', '100755') and kind == 'blob'
                    and re.fullmatch('[0-9a-f]{40}', blob) and name not in files,
                    'Git regular source blob required')
            files[name] = blob
    except (ValueError, UnicodeError) as error:
        raise ValueError('invalid Git source tree') from error
    require(set(files) == set(SOURCE_PATHS), 'exact HEAD source inventory required')
    return files


def bound_sources(repo):
    git = q.git_identity(repo)
    files = source_files(repo)
    blobs = git_blobs(repo, git['head'])
    require(all(files[name]['blob'] == blobs[name] for name in SOURCE_PATHS),
            'source bytes differ from exact HEAD blobs')
    require(q.git_identity(repo) == git, 'HEAD changed during source binding')
    return git, files


def root_location(root, nonce):
    require(type(nonce) is str and re.fullmatch('[0-9a-f]{32}', nonce), 'fixed nonce required')
    temp = canonical(os.environ.get('RUNNER_TEMP', ''))
    root = canonical(root)
    require(temp.is_dir() and root.parent == temp and root.name == 'preflight-' + nonce,
            'fixed root directly under RUNNER_TEMP required')
    require(os.getuid() > 0 and os.getgid() >= 0, 'ordinary UID/GID required')
    return root, temp


def root_record(root, nonce, temp):
    return dict(version=1, nonce=nonce, uid=os.getuid(), gid=os.getgid(),
                root=str(root), runner_temp=str(temp))


def validate_root(root, nonce):
    root, temp = root_location(root, nonce)
    try:
        info = root.lstat()
        marker = (root / 'diagnostic-root.json').lstat()
    except OSError as error:
        raise ValueError('owned root unavailable') from error
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid()
            and info.st_gid == os.getgid() and stat.S_IMODE(info.st_mode) == 0o700,
            'owned root mode/UID/GID required')
    require(marker.st_uid == os.getuid() and marker.st_gid == os.getgid(), 'root proof owner')
    record = read_json(root / 'diagnostic-root.json')
    expected = root_record(root, nonce, temp)
    require(type(record) is dict and set(record) == set(expected)
            and all(type(record[key]) is type(value) and record[key] == value
                    for key, value in expected.items()), 'root owner proof identity')
    pending = [root]
    seen = 0
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in entries:
                seen += 1
                require(seen <= 512, 'owned root entry cap')
                path = canonical(Path(entry.path))
                child = path.lstat()
                require(child.st_uid == os.getuid() and child.st_gid == os.getgid(),
                        'owned evidence entry required')
                if stat.S_ISDIR(child.st_mode):
                    pending.append(path)
                else:
                    require(stat.S_ISREG(child.st_mode) and child.st_nlink == 1,
                            'single-link regular evidence entry required')
    return root


def archive_inventory(root):
    expected_dirs = {'.'}
    for name in SOURCE_PATHS:
        expected_dirs.update(str(parent) for parent in Path(name).parents)
    pending = [root]
    actual = set()
    seen = 0
    while pending:
        directory = pending.pop()
        require(directory.is_dir(), 'archive directory required')
        with os.scandir(directory) as entries:
            for entry in entries:
                seen += 1
                require(seen <= len(SOURCE_PATHS) + len(expected_dirs), 'archive entry cap')
                path = canonical(Path(entry.path))
                name = path.relative_to(root).as_posix()
                info = path.lstat()
                if stat.S_ISDIR(info.st_mode):
                    require(name in expected_dirs, 'unexpected archive directory/cache')
                    pending.append(path)
                else:
                    require(stat.S_ISREG(info.st_mode) and name in SOURCE_PATHS,
                            'unexpected/nonregular archive member')
                    actual.add(name)
    require(actual == set(SOURCE_PATHS), 'exact archive inventory required')


def package_tooling(repo, output):
    repo, output = canonical(repo), canonical(output)
    nonce = output.name.removeprefix('preflight-')
    output, temp = root_location(output, nonce)
    require(not output.exists() and output != repo and repo not in output.parents
            and output not in repo.parents, 'fresh external output required')
    output.mkdir(mode=0o700)
    write_json(output / 'diagnostic-root.json', root_record(output, nonce, temp))
    git, files = bound_sources(repo)
    for name in SOURCE_PATHS:
        data = read_regular(repo / name)
        require(identity(data) == files[name], 'source drift during packaging')
        target = output / 'tooling' / name
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open('xb') as stream:
            stream.write(data)
    receipt = dict(version=1, files=files, source=str(repo), output=str(output), git=git,
                   provenance={key: os.environ.get(key) for key in PROVENANCE_KEYS}, **FLAGS)
    write_json(output / 'tooling-receipt.json', receipt)
    verify_tooling(repo, receipt)
    return receipt


def verify_tooling(repo, receipt):
    require(type(receipt) is dict and set(receipt) ==
            {'version', 'files', 'source', 'output', 'git', 'provenance', *FLAGS}, 'receipt schema')
    require(type(receipt['version']) is int and receipt['version'] == 1, 'receipt version')
    require(all(type(receipt[key]) is type(value) and receipt[key] == value
                for key, value in FLAGS.items()), 'diagnostic receipt flags')
    repo = canonical(repo)
    require(type(receipt['source']) is str and receipt['source'] == str(repo), 'actual source root')
    require(type(receipt['output']) is str, 'output root type')
    output = canonical(receipt['output'])
    require(output != repo and repo not in output.parents and output not in repo.parents,
            'external archive required')
    validate_root(output, output.name.removeprefix('preflight-'))
    cached = read_json(output / 'tooling-receipt.json')
    try:
        serialized = json.dumps(receipt, sort_keys=True, allow_nan=False).encode()
        require(len(serialized) <= FILE_LIMIT, 'receipt cap')
        require(json.dumps(cached, sort_keys=True, allow_nan=False).encode() == serialized,
                'persisted receipt drift')
    except (TypeError, RecursionError) as error:
        raise ValueError('receipt JSON schema') from error
    provenance = receipt['provenance']
    require(type(provenance) is dict and set(provenance) == set(PROVENANCE_KEYS)
            and all(value is None or type(value) is str for value in provenance.values()),
            'provenance schema')
    git = receipt['git']
    require(type(git) is dict and set(git) == {'head', 'clean'} and git['clean'] is True
            and type(git['head']) is str and re.fullmatch('[0-9a-f]{40}', git['head']), 'clean HEAD schema')
    actual_git, files = bound_sources(repo)
    require(git == actual_git, 'source HEAD drift')
    rows = receipt['files']
    require(type(rows) is dict and set(rows) == set(SOURCE_PATHS), 'exact receipt source inventory')
    for name, row in rows.items():
        require(type(row) is dict and set(row) == {'bytes', 'sha256', 'blob'}
                and type(row['bytes']) is int and 0 < row['bytes'] <= FILE_LIMIT
                and type(row['sha256']) is str and type(row['blob']) is str
                and row == files[name], 'source row identity')
    archive = canonical(output / 'tooling')
    archive_inventory(archive)
    for name in SOURCE_PATHS:
        require(identity(read_regular(archive / name)) == files[name], 'archived source drift: ' + name)
    return files

# These are fixed production bounds, not runtime command/timeout options.
TARGET_NS = 5_000_000_000
CLEANUP_NS = 2_000_000_000
FINALIZE_NS = 10_000_000_000
PROC_READ_LIMIT = 65536
PROC_ATTEMPTS = 1024
OBSERVER_LIMIT = 8 << 20
EVIDENCE_LIMIT = 16 << 20
EXE_HASH_LIMIT = 128 << 20
IDENTITY_KEYS = ('pid', 'starttime', 'ppid', 'uid', 'pgid', 'sid')


def parse_proc_stat(data):
    """comm may contain spaces and parentheses; fields after its last ')' are fixed."""
    text = data.decode('utf-8', errors='replace')
    left, right = text.find('('), text.rfind(')')
    require(0 < left < right, 'proc stat comm missing')
    fields = text[right + 1:].split()
    require(len(fields) >= 20 and len(fields[0]) == 1, 'proc stat fields missing')
    row = dict(pid=int(text[:left].strip()), comm=text[left + 1:right], state=fields[0],
               ppid=int(fields[1]), pgid=int(fields[2]), sid=int(fields[3]),
               starttime=int(fields[19]))
    require(row['pid'] > 0 and row['starttime'] >= 0, 'proc identity invalid')
    return row


def same_identity(left, right):
    return bool(left and right and all(left.get(key) == right.get(key) for key in IDENTITY_KEYS))


class Procfs:
    """Bounded owned-tree reader; root injection is for explicitly fake Linux tests.

    Nonblocking flags do not guarantee interruption of every kernel operation.
    The workflow's outer cap is still required. No /proc-wide enumeration occurs.
    """
    def __init__(self, root=Path('/proc')):
        self.root = Path(root)
        self.attempts = 0
        self.errors = []
        self.mandatory_failed = False

    def attempt(self, deadline):
        if self.attempts >= PROC_ATTEMPTS or time.monotonic_ns() >= deadline:
            raise ValueError('proc read attempt/deadline cap')
        self.attempts += 1

    def unavailable(self, operation, error, mandatory=False):
        if len(self.errors) < 128:
            self.errors.append(dict(operation=operation, error=type(error).__name__,
                                    detail=str(error)[:256], mandatory=mandatory))
        self.mandatory_failed |= mandatory

    def read(self, pid, name, deadline, mandatory=False):
        try:
            self.attempt(deadline)
            path = self.root / str(pid) / name
            fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC | os.O_NOFOLLOW)
            try:
                data = os.read(fd, PROC_READ_LIMIT + 1)
            finally:
                os.close(fd)
            require(len(data) <= PROC_READ_LIMIT, 'proc read byte cap')
            require(time.monotonic_ns() < deadline, 'proc read exceeded deadline')
            return data
        except (OSError, ValueError) as error:
            self.unavailable(str(pid) + '/' + name, error, mandatory)
            return None

    def identity(self, pid, deadline):
        require(type(pid) is int and pid > 0, 'positive proc PID required')
        raw = self.read(pid, 'stat', deadline, mandatory=True)
        status = self.read(pid, 'status', deadline, mandatory=True)
        after = self.read(pid, 'stat', deadline, mandatory=True)
        try:
            require(raw is not None and status is not None and after is not None, 'identity unavailable')
            row = parse_proc_stat(raw)
            tail = parse_proc_stat(after)
            require(all(row[key] == tail[key] for key in ('pid', 'starttime', 'ppid', 'pgid', 'sid'))
                    and row['pid'] == pid, 'PID identity drift')
            uid_lines = [line for line in status.splitlines() if line.startswith(b'Uid:')]
            require(len(uid_lines) == 1, 'proc UID missing')
            ids = [int(value) for value in uid_lines[0].split()[1:]]
            require(len(ids) == 4 and all(value == os.getuid() for value in ids), 'ordinary matching proc UID required')
            row['uid'] = ids[0]
            return row
        except (ValueError, IndexError) as error:
            self.unavailable(str(pid) + '/identity', error, True)
            return None

    def children(self, pid, deadline):
        result = []
        try:
            self.attempt(deadline)
            with os.scandir(self.root / str(pid) / 'task') as entries:
                tasks = []
                for entry in entries:
                    require(len(tasks) < 8, 'proc task-directory cap')
                    require(entry.name.isdecimal(), 'numeric task required')
                    tasks.append(entry.name)
            require(time.monotonic_ns() < deadline, 'task traversal deadline')
            for task in tasks:
                raw = self.read(pid, 'task/' + task + '/children', deadline, mandatory=True)
                require(raw is not None, 'children unavailable')
                words = raw.split()
                require(len(words) <= 32, 'proc child-ID cap')
                for word in words:
                    require(word.isdigit() and int(word) > 0, 'positive child PID required')
                    child = int(word)
                    if child not in result:
                        require(len(result) < 32, 'proc combined child-ID cap')
                        result.append(child)
        except (OSError, ValueError) as error:
            self.unavailable(str(pid) + '/children', error, True)
        return result

    def executable(self, pid, expected, deadline):
        """Pin the inode, never the process. Revalidate PID around /proc/PID/exe open."""
        fd = None
        try:
            require(same_identity(expected, self.identity(pid, deadline)), 'exe initial PID identity drift')
            self.attempt(deadline)
            path = self.root / str(pid) / 'exe'
            fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC)
            before = os.fstat(fd)
            require(stat.S_ISREG(before.st_mode), 'executable regular inode required')
            # An exec preserves PID/starttime: reading /proc/PID/exe before this
            # open could pair an old pathname with a new inode. The held FD's
            # own link describes precisely the inode we retain, even after exec.
            self.attempt(deadline)
            link = os.readlink(self.root / 'self' / 'fd' / str(fd))
            require(len(os.fsencode(link)) <= PROC_READ_LIMIT, 'exe link cap')
            require(same_identity(expected, self.identity(pid, deadline)), 'exe PID identity drift')
            require(time.monotonic_ns() < deadline, 'executable open deadline')
            return dict(fd=fd, pid=pid, starttime=expected['starttime'], link=link,
                        link_binding='retained-descriptor',
                        device=before.st_dev, inode=before.st_ino, bytes=before.st_size,
                        mtime_ns=before.st_mtime_ns, ctime_ns=before.st_ctime_ns)
        except (OSError, ValueError) as error:
            if fd is not None:
                os.close(fd)
            self.unavailable(str(pid) + '/exe', error, True)
            return None


class Observer:
    def __init__(self, pid, deadline, backend=None):
        self.pid, self.deadline = pid, deadline
        self.backend = backend or Procfs()
        self.witnesses = {}
        self.snapshots = []
        self.executables = []
        self.hashes = []
        self.errors = []
        self.complete = True
        self.cpu_begin_ns = time.process_time_ns()
        self.wall_begin_ns = time.monotonic_ns()
        self.cpu_ns = self.wall_ns = 0

    def fail(self, reason):
        self.complete = False
        if len(self.errors) < 128:
            self.errors.append(reason)

    def sample(self):
        begin, cpu = time.monotonic_ns(), time.process_time_ns()
        pending = [(self.pid, None)]
        visited = set()
        try:
            while pending and time.monotonic_ns() < self.deadline:
                pid, parent = pending.pop(0)
                if pid in visited:
                    continue
                visited.add(pid)
                if len(visited) > 16 or len(self.snapshots) >= 64:
                    self.fail('PID/snapshot cap')
                    break
                row = self.backend.identity(pid, self.deadline)
                if row is None:
                    self.fail('mandatory process identity unavailable')
                    continue
                previous = self.witnesses.get(pid)
                if previous and not same_identity(previous, row):
                    self.fail('PID reuse or ancestry/session identity drift')
                    continue
                if parent is None:
                    owned = (row['pid'] == self.pid and row['ppid'] == os.getpid()
                             and row['uid'] == os.getuid() and row['pgid'] == self.pid
                             and row['sid'] == self.pid)
                    ancestry = []
                else:
                    owned = (row['ppid'] == parent['pid'] and row['pgid'] == self.pid
                             and row['sid'] == self.pid and row['uid'] == os.getuid()
                             and row['starttime'] >= parent['starttime'])
                    ancestry = parent['ancestry'] + [dict((key, parent[key]) for key in IDENTITY_KEYS)]
                if not owned:
                    self.fail('unowned process identity refused')
                    continue
                row['ancestry'] = ancestry
                if pid not in self.witnesses and len(self.witnesses) >= 16:
                    self.fail('owned PID cap')
                    break
                self.witnesses[pid] = row
                snapshot = dict(identity=dict(row), observed_ns=time.monotonic_ns(), optional={})
                for name in ('io', 'wchan', 'syscall'):
                    raw = self.backend.read(pid, name, self.deadline)
                    snapshot['optional'][name] = (dict(available=True, text=raw.decode('utf-8', errors='replace'))
                                                  if raw is not None else dict(available=False))
                self.snapshots.append(snapshot)
                if len(self.executables) < 32:
                    exe = self.backend.executable(pid, row, self.deadline)
                    if exe:
                        key = tuple(exe[name] for name in ('pid', 'starttime', 'device', 'inode', 'mtime_ns', 'ctime_ns'))
                        if any(existing['key'] == key for existing in self.executables):
                            os.close(exe['fd'])
                        else:
                            exe['key'] = key
                            self.executables.append(exe)
                            snapshot['executable'] = {k: v for k, v in exe.items() if k not in ('fd', 'key')}
                    else:
                        self.fail('executable inode unavailable')
                else:
                    self.fail('executable descriptor cap')
                children = self.backend.children(pid, self.deadline)
                pending.extend((child, row) for child in children)
                if len(pending) + len(visited) > 16:
                    self.fail('owned tree PID cap')
                    pending = pending[:max(0, 16 - len(visited))]
            if self.backend.mandatory_failed:
                self.fail('mandatory proc read refused')
            if not self.snapshots:
                self.fail('fast completion or unavailable observation; no retry')
        finally:
            self.cpu_ns += time.process_time_ns() - cpu
            self.wall_ns += time.monotonic_ns() - begin

    def finish(self, deadline):
        """After target termination only. Retained inode FDs do not prevent PID reuse."""
        used = 0
        for exe in self.executables:
            row = {k: v for k, v in exe.items() if k not in ('fd', 'key')}
            row.update(available=False, hash_begin_ns=time.monotonic_ns())
            try:
                require(time.monotonic_ns() < deadline, 'executable hash deadline')
                before = os.fstat(exe['fd'])
                require((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) ==
                        tuple(exe[key] for key in ('device', 'inode', 'bytes', 'mtime_ns', 'ctime_ns')), 'executable inode drift')
                require(0 <= before.st_size <= EXE_HASH_LIMIT - used, 'aggregate executable hash byte cap')
                digest = hashlib.sha256()
                count = 0
                while count < before.st_size:
                    require(time.monotonic_ns() < deadline, 'executable hash deadline')
                    chunk = os.read(exe['fd'], min(65536, before.st_size - count))
                    require(bool(chunk), 'executable shortened')
                    used += len(chunk)
                    count += len(chunk)
                    digest.update(chunk)
                after = os.fstat(exe['fd'])
                require((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) ==
                        (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns), 'executable changed while hashing')
                require(time.monotonic_ns() < deadline, 'executable hash exceeded deadline')
                row.update(available=True, sha256=digest.hexdigest(), hashed_bytes=count)
            except (OSError, ValueError) as error:
                self.fail(str(error))
                row['error'] = str(error)[:256]
            finally:
                os.close(exe['fd'])
                row['hash_end_ns'] = time.monotonic_ns()
                self.hashes.append(row)
        self.executables.clear()
        return self.hashes


def host_metadata():
    selected = shutil.which('perf')
    metadata = dict(path=selected, available=selected is not None)
    if selected:
        try:
            info = os.lstat(selected)
            metadata.update(device=info.st_dev, inode=info.st_ino, mode=info.st_mode,
                            uid=info.st_uid, gid=info.st_gid, bytes=info.st_size,
                            symlink=stat.S_ISLNK(info.st_mode))
            if metadata['symlink']:
                metadata['link'] = os.readlink(selected)[:4096]
        except OSError as error:
            metadata.update(available=False, error=type(error).__name__)
    limits = {}
    for name in ('RLIMIT_CPU', 'RLIMIT_AS', 'RLIMIT_NOFILE', 'RLIMIT_NPROC', 'RLIMIT_FSIZE', 'RLIMIT_CORE'):
        if hasattr(resource, name):
            limits[name] = list(resource.getrlimit(getattr(resource, name)))
    try:
        affinity = dict(available=True, cpus=sorted(os.sched_getaffinity(0)))
    except (AttributeError, OSError) as error:
        affinity = dict(available=False, error=type(error).__name__)
    return dict(uid=os.getuid(), gid=os.getgid(), kernel=dict(zip(('system', 'node', 'release', 'version', 'machine'), os.uname())),
                python=sys.version, monotonic=time.get_clock_info('monotonic').__dict__,
                recorded_ns=time.monotonic_ns(), affinity=affinity, resource_limits=limits,
                selected_executable=metadata,
                loader_environment_present={key: key in os.environ for key in
                                            ('LD_PRELOAD', 'LD_LIBRARY_PATH', 'LD_AUDIT',
                                             'DYLD_INSERT_LIBRARIES', 'DYLD_LIBRARY_PATH')})


def retain_output(source, destination):
    before = os.lstat(source)
    require(stat.S_ISREG(before.st_mode) and before.st_uid == os.getuid()
            and before.st_nlink == 1, 'owned scratch regular output required')
    fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        require((os.fstat(fd).st_dev, os.fstat(fd).st_ino) == (before.st_dev, before.st_ino), 'output inode drift')
        data = os.read(fd, FILE_LIMIT)
        after = os.fstat(fd)
    finally:
        os.close(fd)
    with canonical(destination).open('xb') as out:
        out.write(data)
    return dict(original_stat_bytes=before.st_size, retained_bytes=len(data),
                final_stat_bytes=after.st_size, prefix_sha256=hashlib.sha256(data).hexdigest(),
                truncated=before.st_size > len(data) or after.st_size != before.st_size,
                full_output_hash=False)


def group_probe(pgid):
    try:
        os.killpg(pgid, 0)
        return dict(operation='probe', pgid=pgid, outcome='present')
    except OSError as error:
        return dict(operation='probe', pgid=pgid,
                    outcome='absent' if error.errno == errno.ESRCH else 'unknown', errno=error.errno)


def cleanup_witness(proc, witnesses, backend, deadline):
    for pid, previous in list(witnesses.items())[:16]:
        now = backend.identity(pid, deadline)
        # A witnessed child may be reparented after its leader exits. Its immutable
        # PID/starttime/UID/group/session plus historical chain remain mandatory.
        stable_keys = ('pid', 'starttime', 'uid', 'pgid', 'sid')
        if not now or any(previous.get(key) != now.get(key) for key in stable_keys):
            continue
        if now['state'] in ('Z', 'X') or now['uid'] != os.getuid() or now['pgid'] != proc.pid or now['sid'] != proc.pid:
            continue
        if pid == proc.pid:
            if same_identity(previous, now) and now['ppid'] == os.getpid():
                return dict(identity=now, ancestry=[], recorded_ppid=previous['ppid'], reparented=False)
        else:
            ancestry = previous.get('ancestry', [])
            if (ancestry and ancestry[0]['pid'] == proc.pid
                    and ancestry[-1]['pid'] == previous['ppid']
                    and all(item['uid'] == os.getuid() and item['sid'] == proc.pid
                            and item['pgid'] == proc.pid for item in ancestry)):
                return dict(identity=now, ancestry=ancestry, recorded_ppid=previous['ppid'],
                            reparented=now['ppid'] != previous['ppid'])
    return None


def cleanup_owned(proc, witnesses, backend, deadline):
    receipts = []
    probe = group_probe(proc.pid)
    receipts.append(probe)
    if probe['outcome'] == 'absent':
        return dict(contained=True, receipts=receipts)
    if probe['outcome'] == 'unknown':
        return dict(contained=False, receipts=receipts)
    witness = cleanup_witness(proc, witnesses, backend, deadline)
    if witness is None:
        receipts.append(dict(operation='signal', outcome='refused', reason='no matching live group witness'))
        return dict(contained=False, receipts=receipts)
    try:
        os.killpg(proc.pid, signal.SIGKILL)
        receipts.append(dict(operation='signal', signal='SIGKILL', outcome='sent', witness=witness))
    except OSError as error:
        receipts.append(dict(operation='signal', outcome='absent' if error.errno == errno.ESRCH else 'unknown',
                             errno=error.errno, witness=witness))
    if proc.poll() is None:
        try:
            proc.wait(timeout=max(0, (deadline - time.monotonic_ns()) / 1e9))
        except subprocess.TimeoutExpired:
            pass
    event = threading.Event()
    for _ in range(21):
        probe = group_probe(proc.pid)
        receipts.append(probe)
        if probe['outcome'] == 'absent':
            return dict(contained=True, receipts=receipts)
        if probe['outcome'] == 'unknown' or time.monotonic_ns() >= deadline:
            break
        event.wait(min(.1, max(0, (deadline - time.monotonic_ns()) / 1e9)))
    return dict(contained=False, receipts=receipts)


def evidence_bytes(root):
    total = seen = 0
    pending = [root]
    while pending:
        directory = pending.pop()
        with os.scandir(directory) as entries:
            for entry in entries:
                seen += 1
                require(seen <= 512, 'evidence entry cap')
                info = entry.stat(follow_symlinks=False)
                require(info.st_uid == os.getuid() and info.st_gid == os.getgid(), 'evidence owner drift')
                if stat.S_ISDIR(info.st_mode):
                    if directory != root or entry.name != 'tooling':
                        pending.append(Path(entry.path))
                else:
                    require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, 'regular evidence required')
                    require(info.st_size <= FILE_LIMIT, 'evidence file byte cap')
                    total += info.st_size
    return total


def run_target(root, nonce):
    """Run the sole fixed target once. Caller binds sources via collect().

    Five seconds begins immediately at Popen return. Setup is charged to that
    budget. This cannot guarantee interruption of process creation/kernel I/O.
    """
    root = validate_root(root, nonce)
    require(evidence_bytes(root) <= EVIDENCE_LIMIT - (OBSERVER_LIMIT + 4 * FILE_LIMIT),
            'insufficient bounded evidence reserve')
    write_json(root / 'host.json', host_metadata())
    write_json(root / 'command.json', dict(argv=['perf', '--version'], timeout_s=5, **FLAGS))
    result = dict(target_succeeded=False, evidence_complete=False, contained=False,
                  attribution_supported=False, timed_out=False, exit_code=None, error=None,
                  accepted=False, argv=['perf', '--version'], **FLAGS)
    scratch = Path(tempfile.mkdtemp(prefix='perf-preflight-scratch-', dir=root.parent))
    proc = observer = None
    overflow = False
    outputs_retained = False
    monitor_failed = False
    target_end = None
    try:
        with (scratch / 'stdout.txt').open('xb') as out, (scratch / 'stderr.txt').open('xb') as err:
            result['launch_begin_ns'] = time.monotonic_ns()
            write_json(root / 'launch-begin.json', dict(argv=['perf', '--version'],
                       launch_begin_ns=result['launch_begin_ns'], **FLAGS))
            try:
                creation_begin = time.monotonic_ns()
                proc = subprocess.Popen(['perf', '--version'], stdout=out, stderr=err, start_new_session=True)
                returned = time.monotonic_ns()
                deadline = returned + TARGET_NS
                result.update(launch_return_ns=returned, target_deadline_ns=deadline, pid=proc.pid,
                              creation_begin_ns=creation_begin, creation_elapsed_ns=returned - creation_begin)
                write_json(root / 'launch-return.json', dict(pid=proc.pid, launch_return_ns=returned,
                           target_deadline_ns=deadline, creation_begin_ns=creation_begin,
                           creation_elapsed_ns=returned - creation_begin, **FLAGS))
                observer = Observer(proc.pid, deadline)
                observer.sample()
                event = threading.Event()
                while True:
                    if proc.poll() is not None:
                        result['completion_observed_ns'] = time.monotonic_ns()
                        break
                    if time.monotonic_ns() >= deadline:
                        try:
                            proc.wait(timeout=max(0, (deadline - time.monotonic_ns()) / 1e9))
                            result['completion_observed_ns'] = time.monotonic_ns()
                        except subprocess.TimeoutExpired:
                            result['timed_out'] = True
                        break
                    if any(path.stat().st_size > FILE_LIMIT for path in (scratch / 'stdout.txt', scratch / 'stderr.txt')):
                        overflow = True
                        break
                    remaining = max(0, (deadline - time.monotonic_ns()) / 1e9)
                    event.wait(min(.1, remaining))
                    if proc.poll() is not None:
                        result['completion_observed_ns'] = time.monotonic_ns()
                        break
                    if time.monotonic_ns() < deadline:
                        observer.sample()
                if overflow:
                    result['error'] = 'retained output cap exceeded; transient allocation was not hard capped'
                elif result['timed_out'] or result['completion_observed_ns'] > deadline:
                    result['timed_out'] = True
                    result['error'] = 'completion not observed within fixed five-second target deadline'
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                monitor_failed = True
                result['error'] = type(error).__name__ + ': ' + str(error)[:512]
            finally:
                if proc is not None:
                    # Direct Popen child is owned independently of procfs availability.
                    if proc.poll() is None:
                        try:
                            proc.kill()
                        except OSError as error:
                            result['direct_kill_error'] = type(error).__name__
                    target_end = time.monotonic_ns()
                    cleanup_end = target_end + CLEANUP_NS
                    if proc.poll() is None:
                        try:
                            proc.wait(timeout=max(0, (cleanup_end - time.monotonic_ns()) / 1e9))
                        except subprocess.TimeoutExpired:
                            result['error'] = result['error'] or 'direct child not reaped'
                    result['exit_code'] = proc.poll()
                    result['exit_observed_ns'] = time.monotonic_ns()
                    result['target_end_ns'] = target_end
                    backend = observer.backend if observer and hasattr(observer, 'backend') else Procfs()
                    cleanup = cleanup_owned(proc, observer.witnesses if observer else {}, backend, cleanup_end)
                    result['contained'] = cleanup['contained'] and proc.poll() is not None
                    write_json(root / 'cleanup.json', cleanup)
                else:
                    target_end = time.monotonic_ns()
                    result['contained'] = True
        finalize_deadline = time.monotonic_ns() + FINALIZE_NS
        result['finalize_deadline_ns'] = finalize_deadline
        outputs = {name: retain_output(scratch / name, root / name) for name in ('stdout.txt', 'stderr.txt')}
        write_json(root / 'outputs.json', outputs)
        outputs_retained = True
        retained_observer = 0
        if observer is not None:
            # Hash only when the direct target is confirmed terminated.
            if proc.poll() is not None and result['contained']:
                hashes = observer.finish(finalize_deadline)
            else:
                hashes = []
                observer.complete = False
                observer.errors.append('uncontained tree; executable content hashing refused')
                for exe in getattr(observer, 'executables', []):
                    os.close(exe['fd'])
                getattr(observer, 'executables', []).clear()
            for index, snapshot in enumerate(observer.snapshots):
                size = len(json.dumps(snapshot, allow_nan=False).encode()) + 1
                if size > FILE_LIMIT or retained_observer + size > OBSERVER_LIMIT - FILE_LIMIT:
                    observer.complete = False
                    break
                # Compact encoding keeps each bounded snapshot under FILE_LIMIT.
                if evidence_bytes(root) + size + FILE_LIMIT > EVIDENCE_LIMIT:
                    observer.complete = False
                    break
                path = root / ('observation-%02d.json' % index)
                data = json.dumps(snapshot, sort_keys=True, allow_nan=False).encode() + b'\n'
                with path.open('xb') as stream:
                    stream.write(data)
                retained_observer += len(data)
            summary = dict(snapshots=len(observer.snapshots), retained_bytes=retained_observer,
                           errors=observer.errors, proc_errors=getattr(getattr(observer, 'backend', None), 'errors', []),
                           proc_attempts=getattr(getattr(observer, 'backend', None), 'attempts', 0),
                           sample_cpu_ns=getattr(observer, 'cpu_ns', None),
                           sample_wall_ns=getattr(observer, 'wall_ns', None),
                           observation_begin_ns=getattr(observer, 'wall_begin_ns', None),
                           observation_end_ns=target_end, cadence_ns=100_000_000,
                           executable_hashes=hashes,
                           limitations=['observer perturbs target; no retrospective cause proof',
                                        'inode descriptors do not pin process lifetime or prevent PID reuse',
                                        'kernel operations require the outer workflow cap'])
            write_json(root / 'observer.json', summary)
            result['evidence_complete'] = (observer.complete and bool(observer.snapshots)
                                           and not any(row['truncated'] for row in outputs.values())
                                           and not overflow and time.monotonic_ns() < finalize_deadline)
    except (OSError, ValueError) as error:
        result['evidence_complete'] = False
        result['error'] = result['error'] or type(error).__name__ + ': ' + str(error)[:512]
    finally:
        # Dispose only our mkdtemp directory, after bounded prefixes AND their receipt.
        # On retention failure preserve the only surviving prefix outside the upload.
        result['scratch'] = dict(path=str(scratch), disposed=False, outputs_retained=outputs_retained)
        if outputs_retained:
            try:
                shutil.rmtree(scratch)
                result['scratch']['disposed'] = True
            except OSError as error:
                result['evidence_complete'] = False
                result['error'] = result['error'] or 'owned scratch disposal failed: ' + type(error).__name__
    result['target_succeeded'] = result['exit_code'] == 0 and not result['timed_out'] and not overflow
    result['finalized_ns'] = time.monotonic_ns()
    if monitor_failed or result['finalized_ns'] >= result.get('finalize_deadline_ns', 0):
        result['evidence_complete'] = False
        result['error'] = result['error'] or 'finalization deadline exceeded'
    result['accepted'] = result['target_succeeded'] and result['evidence_complete'] and result['contained']
    if evidence_bytes(root) + len(json.dumps(result).encode()) + 4096 > EVIDENCE_LIMIT:
        result['accepted'] = False
        result['evidence_complete'] = False
        result['error'] = 'aggregate evidence cap'
    write_json(root / 'result.json', result)
    return result


def collect(repo, root, nonce):
    """Trusted fixed-command API; no arbitrary executable or environment override."""
    root = validate_root(root, nonce)
    result = None
    stage = 'pre-target-source-verification'
    try:
        receipt = read_json(root / 'tooling-receipt.json')
        require(sys.platform == 'linux' and os.geteuid() > 0 and os.getegid() >= 0,
                'ordinary Linux effective UID/GID required')
        verify_tooling(repo, receipt)
        stage = 'target-collection'
        result = run_target(root, nonce)
        stage = 'post-target-source-verification'
        verify_tooling(repo, receipt)
        return result
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        if result is not None:
            # Keep established child/containment outcomes and raw result.json.
            # Source drift invalidates acceptance, not the observed exit status.
            failure = dict(result)
        else:
            not_launched = stage == 'pre-target-source-verification'
            failure = dict(target_succeeded=False, contained=not_launched,
                           target_launched=False if not_launched else None,
                           attribution_supported=False, error=str(error)[:512], **FLAGS)
        failure.update(accepted=False, evidence_complete=False,
                       collection_error=str(error)[:512], collection_stage=stage,
                       source_verification_passed=False)
        path = root / 'collection-failure.json'
        if not path.exists():
            write_json(path, failure)
        return failure


FAILURES = (OSError, ValueError, subprocess.SubprocessError)
REQUIRED = {'command.json', 'host.json', 'launch-begin.json', 'launch-return.json',
            'cleanup.json', 'observer.json', 'outputs.json', 'stdout.txt', 'stderr.txt',
            'observation-00.json', 'result.json'}
OPTIONAL = {'diagnostic-root.json', 'tooling-receipt.json', 'package-failure.json',
            'collection-failure.json', 'collection-complete.json'}


def inventory_files(root):
    # validate_root bounds traversal and refuses links before any inventory reads.
    allowed = REQUIRED | OPTIONAL | {'tooling/' + name for name in SOURCE_PATHS}
    files = {}
    observer_bytes = 0
    for path in sorted(root.rglob('*')):
        if path.is_dir():
            continue
        name = path.relative_to(root).as_posix()
        sample = re.fullmatch(r'observation-(?:[0-5][0-9]|6[0-3])[.]json', name)
        require(name in allowed or sample, 'unexpected evidence member: ' + name)
        size = path.stat().st_size
        if sample or name == 'observer.json':
            observer_bytes += size
        # Failed commands and interrupted writers may leave an empty regular file.
        files[name] = q.identity(read_regular(path) if size else b'')
    require(observer_bytes <= OBSERVER_LIMIT, 'observer inventory cap')
    return files


def finalize(repo, root, nonce):
    root = validate_root(root, nonce)
    files = inventory_files(root)
    summary = dict(version=1, files=files, source_verified=False, accepted=False, **FLAGS)
    try:
        receipt = read_json(root / 'tooling-receipt.json')
        require(isinstance(receipt, dict) and receipt.get('output') == str(root),
                'receipt does not identify this root')
        verify_tooling(repo, receipt)
        summary['source_verified'] = True
        require('collection-failure.json' not in files and 'package-failure.json' not in files,
                'failed stage recorded')
        require(REQUIRED <= files.keys(), 'incomplete evidence')
        complete = read_json(root / 'collection-complete.json')
        expected = {k: v for k, v in files.items() if k != 'collection-complete.json'}
        require(complete == expected, 'collected evidence changed before finalization')
        result = read_json(root / 'result.json')
        require(isinstance(result, dict) and all(result.get(key) is True for key in
                ('target_succeeded', 'contained', 'evidence_complete', 'accepted')),
                'diagnostic did not pass')
        summary['accepted'] = True
    except FAILURES as error:
        summary['error'] = str(error)[:512]
    size = len(json.dumps(summary, sort_keys=True, indent=2, allow_nan=False).encode()) + 1
    require(evidence_bytes(root) + size <= EVIDENCE_LIMIT, 'aggregate inventory cap')
    write_json(root / 'inventory.json', summary)
    # Only expose a bounded, validated path, even for a failed diagnostic.
    if os.environ.get('GITHUB_OUTPUT'):
        require(not any(c in str(root) for c in '\r\n*?[]!'), 'unsafe artifact path')
        with open(os.environ['GITHUB_OUTPUT'], 'a', encoding='utf-8') as stream:
            print(f'upload_root={root}', file=stream)
    return summary['accepted']


def main(argv=None):
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument('command', choices=('package', 'collect', 'finalize'))
    for option in ('repo', 'root', 'nonce'):
        parser.add_argument('--' + option, required=True)
    args = parser.parse_args(argv)
    try:
        root, _ = root_location(args.root, args.nonce)
        repo = canonical(args.repo)
        if args.command == 'package':
            require(not root.exists() and repo not in root.parents and repo != root,
                    'fresh external output required')
            try:
                package_tooling(repo, root)
            except FAILURES as error:
                validate_root(root, args.nonce)
                write_json(root / 'package-failure.json', dict(error=str(error)[:512], **FLAGS))
                raise
            return 0
        if args.command == 'collect':
            result = collect(repo, root, args.nonce)
            if result['accepted'] is not True:
                return 1
            validate_root(root, args.nonce)
            write_json(root / 'collection-complete.json', inventory_files(root))
            return 0
        return 0 if finalize(repo, root, args.nonce) else 1
    except FAILURES as error:
        print(str(error)[:512], file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
