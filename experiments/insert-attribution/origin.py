"""Add call stacks for 204-byte requests to a prepared disposable archive's count.rs.

    origin.py ARCHIVE     after prepare.py; prints stacks on stderr, counts are then invalid
"""
from pathlib import Path
import sys

root = Path(sys.argv[1]).resolve()
if (root / ".git").exists():
    raise SystemExit("disposable archives only")
p = root / "crates/prkdb/src/count.rs"
s = p.read_text()
hook = "        let p = unsafe { MiMalloc.alloc(l) };\n"
assert s.count(hook) == 1
s = s.replace(hook, hook + "        trace(l.size());\n")
s += '''
thread_local!(static BUSY: Cell<bool> = const { Cell::new(false) });
fn trace(size: usize) {
    if size != 204 || BUSY.try_with(|b| b.replace(true)).unwrap_or(true) {
        return;
    }
    eprintln!("REQUEST 204\\n{}", std::backtrace::Backtrace::force_capture());
    let _ = BUSY.try_with(|b| b.set(false));
}
'''
p.write_text(s)
