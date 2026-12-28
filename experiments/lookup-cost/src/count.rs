//! Count requested bytes on the calling thread. No allocation inside the hooks.
use mimalloc::MiMalloc;
use std::{
    alloc::{GlobalAlloc, Layout},
    cell::Cell,
};

#[derive(Clone, Copy, Default, Debug, serde::Serialize)]
pub struct Stats {
    pub allocations: u64,
    pub allocated: u64,
    pub releases: u64,
    pub freed: u64,
    pub live: i128,
    pub peak: i128,
}
thread_local! {
    static STATS: Cell<Stats> = const { Cell::new(Stats {
        allocations: 0, allocated: 0, releases: 0, freed: 0, live: 0, peak: 0,
    }) };
}

pub fn snapshot() -> Stats {
    STATS.get()
}

fn account(freed: usize, allocated: usize) {
    // A teardown after TLS destruction must never unwind through GlobalAlloc.
    let _ = STATS.try_with(|slot| {
        let mut s = slot.get();
        s.releases = s.releases.saturating_add(u64::from(freed != 0));
        s.freed = s.freed.saturating_add(freed as u64);
        s.allocations = s.allocations.saturating_add(u64::from(allocated != 0));
        s.allocated = s.allocated.saturating_add(allocated as u64);
        s.live = i128::from(s.allocated) - i128::from(s.freed);
        s.peak = s.peak.max(s.live);
        slot.set(s);
    });
}

struct Recorder;
#[global_allocator]
static GLOBAL: Recorder = Recorder;

// SAFETY: All four operations forward the original arguments to the same
// allocator. Accounting neither dereferences nor changes any pointer.
unsafe impl GlobalAlloc for Recorder {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { MiMalloc.alloc(l) };
        if !p.is_null() {
            account(0, l.size());
        }
        p
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        let p = unsafe { MiMalloc.alloc_zeroed(l) };
        if !p.is_null() {
            account(0, l.size());
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { MiMalloc.dealloc(p, l) };
        account(l.size(), 0);
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        let new = unsafe { MiMalloc.realloc(p, l, n) };
        if !new.is_null() {
            account(l.size(), n);
        }
        new
    }
}

pub fn reset_peak() {
    let mut stats = snapshot();
    stats.peak = stats.live;
    STATS.set(stats);
}
