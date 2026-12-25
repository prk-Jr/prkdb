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

# Mask literals before looking for attributes. Keep their contents separately
# so a reason can contain brackets, quotes or text resembling an attribute.
token = re.compile(
    r'//[^\n]*|/\*|(?:br|cr|r)(?P<hash>#{0,255})".*?"(?P=hash)'
    r'|"(?:\\.|[^"\\])*"|'
    r"'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.)|[^'\\\n])'",
    re.S,
)
comment_boundary = re.compile(r'/\*|\*/')
attr = re.compile(r'#\s*(!?)\s*\[([^\]]*)\]')


def mask_source(path, text):
    parts, strings = [], []
    pos = 0
    while match := token.search(text, pos):
        parts.append(text[pos:match.start()])
        pos = match.end()
        literal = match[0]
        if literal == '/*':
            depth = 1
            for boundary in comment_boundary.finditer(text, pos):
                depth += 1 if boundary[0] == '/*' else -1
                if not depth:
                    pos = boundary.end()
                    break
            if depth:
                sys.exit(f"{path}: unclosed block comment")
            parts.append(' ')
        elif literal.startswith(("//", "'")):
            parts.append(' ')
        else:
            parts.append(f'"{len(strings)}"')
            strings.append(literal[literal.find('"') + 1:literal.rfind('"')])
    return ''.join(parts) + text[pos:], strings


for root in roots:
    if not pathlib.Path(root).is_file():
        errors.append(f"{root}: missing crate root")
for path in pathlib.Path("crates").rglob("*.rs"):
    name = str(path)
    text = path.read_text(encoding="utf-8")
    if "let_underscore_" not in text and name not in roots:
        continue
    text, strings = mask_source(path, text)
    denied = set()
    # Only leading inner attributes set crate-wide lint levels.
    preamble = 0
    for match in attr.finditer(text):
        inner, body = match.groups()
        if inner and not text[preamble:match.start()].strip():
            preamble = match.end()
        body = re.sub(r'\s*::\s*', '::', body)
        tokens = set(re.findall(r'clippy::let_underscore_(?:must_use|future)\b', body))
        if not tokens:
            continue
        if match.end() == preamble and re.match(r'\s*deny\s*\(', body):
            denied.update(tokens)
        if not re.search(r'\b(?:allow|expect)\s*\(', body):
            continue
        reason = re.search(r'\breason\s*=\s*"([0-9]+)"', body)
        explanation = strings[int(reason[1])] if reason else ""
        if not explanation.strip():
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
            seen[name] = explanation
    if name in roots and denied != lints:
        errors.append(f"{path}: both discarded-result lints must be denied")
for name in sorted(set(seen) | set(listed)):
    if seen.get(name) != listed.get(name):
        errors.append(f"{name}: exception and allowlist must match exactly")
if errors:
    sys.exit("\n".join(errors))
PY
