#!/usr/bin/env bash
# Phase 2, spec §8. Clippy enforces the lints. Check the scope of exceptions here.
set -euo pipefail
cd "$(dirname "$0")/.."
python3 - <<'PY'
import pathlib
import re
import sys

roots = {"crates/prkdb/src/lib.rs", "crates/prkdb-core/src/lib.rs"}
audited = {"outbox.rs", "consumer.rs", "transaction.rs", "batch_accumulator.rs", "collection_handle.rs"}
lints = {"clippy::let_underscore_must_use", "clippy::let_underscore_future"}
listed = {}
seen = {}
errors = []
for line in pathlib.Path("scripts/let_underscore_allowlist.txt").read_text().splitlines():
    path, reason = line.split(" ", 1)
    if path in listed or not reason.strip():
        errors.append(f"{path}: duplicate or empty exception")
    listed[path] = reason

# rustfmt wraps long attributes. Include inner attributes and conditional
# exceptions, and allow parentheses and closing brackets inside reason strings.
# Keep comments and examples from creating fake attributes. Match
# attributes first when they start before a contained string literal.
lex = re.compile(r'//[^\n]*|/\*.*?\*/|r(?P<hash>\#*)".*?"(?P=hash)|"(?:\\.|[^"\\])*"',re.S)
attr = re.compile(r'#\s*(!?)\s*\[((?:[^\]"]|"(?:\\.|[^"\\])*")*)\]', re.M)
for path in pathlib.Path("crates").rglob("*.rs"):
    name = str(path)
    text = path.read_text(encoding="utf-8")
    if "let_underscore_" not in text and name not in roots:
        continue
    text = lex.sub(lambda m: " " if m[0].startswith("/") else m[0], text)
    literals = iter(lex.finditer(text))
    literal = next(literals, None)
    denied = set()
    for match in attr.finditer(text):
        while literal and literal.end() <= match.start():
            literal = next(literals, None)
        if literal and literal.start() <= match.start():
            continue
        inner, body = match.groups()
        body = re.sub(r'\s*::\s*', '::', body)
        tokens = set(re.findall(r'clippy::let_underscore_(?:must_use|future)\b', re.sub(r'"[^"]*"', '', body)))
        if not tokens:
            continue
        if inner and re.match(r'\s*deny\s*\(', body):
            denied.update(tokens)
        if not re.search(r'\b(?:allow|expect)\s*\(', body):
            continue
        reason = re.search(r'\breason\s*=\s*"([^"]+)"', body)
        if not reason or not reason[1].strip():
            errors.append(f"{path}: missing exception reason")
        elif not inner:
            rest = text[match.end():].lstrip()
            while (following := attr.match(rest)):
                rest = rest[following.end():].lstrip()
            module = re.match(r'(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)',rest)
            if module and module[1] != "tests":
                errors.append(f"{name}: outer module-wide exception on {module[1]}")
        elif inner:
            if name.startswith(("crates/prkdb-core/src/", "crates/prkdb/src/storage/", "crates/prkdb/src/stream_log/")) or path.name in audited or name in roots:
                errors.append(f"{path}: audited module cannot opt out")
            if name in seen:
                errors.append(f"{path}: multiple file-level exceptions")
            seen[name] = reason[1]
    if name in roots and denied != lints:
        errors.append(f"{path}: both discarded-result lints must be denied")
for name in sorted(set(seen) | set(listed)):
    if seen.get(name) != listed.get(name):
        errors.append(f"{name}: exception and allowlist must match exactly")
if errors:
    sys.exit("\n".join(errors))
PY
