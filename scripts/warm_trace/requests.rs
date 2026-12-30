//! In disposable builds only. Count layout requests in synchronous scopes.
//! The allocator must never allocate for accounting or unwind during thread teardown.
use mimalloc::MiMalloc;
use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;

pub struct Counter;
type Totals = [usize; 5];
thread_local! {
    static ACTIVE: Cell<usize> = const { Cell::new(0) };
    static TOTALS: Cell<Totals> = const { Cell::new([0;5]) };
}

fn count(bytes: usize) {
    let _ = ACTIVE.try_with(|scope| {
        let slot = scope.get();
        if slot == 1 || slot == 4 {
            let _ = TOTALS.try_with(|cell| {
                let mut v = cell.get();
                v[slot - 1] = v[slot - 1].saturating_add(1);
                v[slot] = v[slot].saturating_add(bytes);
                cell.set(v);
            });
        }
    });
}

// SAFETY: every operation forwards the unchanged pointer, layout and size to
// the same MiMalloc allocator. Accounting never reads the user's memory.
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size());
        unsafe { MiMalloc.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(layout.size());
        unsafe { MiMalloc.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { MiMalloc.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        count(size);
        unsafe { MiMalloc.realloc(ptr, layout, size) }
    }
}

fn scoped<T>(slot: usize, f: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            ACTIVE.set(0);
        }
    }
    assert_eq!(ACTIVE.replace(slot), 0);
    let _reset = Reset;
    f()
}

pub(crate) fn boxed<T>(f: impl FnOnce() -> T) -> T {
    scoped(1, f)
}
pub(crate) fn spawned<T>(f: impl FnOnce() -> T) -> T {
    let mut totals = TOTALS.get();
    totals[2] += 1;
    TOTALS.set(totals);
    scoped(4, f)
}

pub fn take() -> Totals {
    TOTALS.take()
}

pub fn self_check() {
    take();
    let a = boxed(|| std::hint::black_box(Vec::<u8>::with_capacity(37)));
    let b = spawned(|| std::hint::black_box(Vec::<u8>::with_capacity(113)));
    assert_eq!(take(), [1, 37, 1, 1, 113]);
    drop((a, b));
    assert_eq!(take(), [0; 5]);
}
