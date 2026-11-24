#!/usr/bin/env python3
"""Bounded source package for a separately authorized startup diagnostic.

Packaging never launches perf. Collection and finalization are separate follow-up
work; this module does not report either operation as successful.
"""
import hashlib
import json
import os
from pathlib import Path
import re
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
    git, files = bound_sources(repo)
    output.mkdir(mode=0o700)
    write_json(output / 'diagnostic-root.json', root_record(output, nonce, temp))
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
