//! One serial client, exactly one foreground WAL frame per observed insert.
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

#[repr(usize)]
#[derive(Clone, Copy)]
pub enum Event {
    Start,
    Send,
    Receive,
    Callback,
    Applied,
    Reply,
    Resume,
    Finalized,
    Joined,
    Returned,
}
const N: usize = Event::Returned as usize + 1;
static SLOTS: [AtomicU64; N] = [const { AtomicU64::new(0) }; N];
static SEQUENCE: AtomicU64 = AtomicU64::new(0);
static DUPLICATE: AtomicU64 = AtomicU64::new(0);

static NANOS: [AtomicU64; N] = [const { AtomicU64::new(0) }; N];
// Only explicitly instrumented Linux builds sample a clock.
pub const TIMED: bool = cfg!(target_os = "linux") && option_env!("PRKDB_WARM_TRACE_NS").is_some();
pub fn mark(event: Event) {
    static START: std::sync::LazyLock<std::time::Instant> =
        std::sync::LazyLock::new(std::time::Instant::now);
    let ns = if TIMED {
        u64::try_from(START.elapsed().as_nanos()).unwrap()
    } else {
        0
    };
    record(event, ns);
}
fn record(event: Event, ns: u64) {
    NANOS[event as usize].store(ns, SeqCst);
    let stamp = SEQUENCE.fetch_add(1, SeqCst) + 1;
    if SLOTS[event as usize].swap(stamp, SeqCst) != 0 {
        DUPLICATE.store(1, SeqCst);
    }
}

pub fn reset() {
    for s in SLOTS.iter().chain(NANOS.iter()) {
        s.store(0, SeqCst);
    }
    DUPLICATE.store(0, SeqCst);
    SEQUENCE.store(0, SeqCst);
}

pub fn validate(candidate: bool) -> Result<(), &'static str> {
    if DUPLICATE.load(SeqCst) != 0 {
        return Err("duplicate event");
    }
    let mut next = 1;
    let mut prev = 0;
    for (i, slot) in SLOTS.iter().enumerate() {
        let value = slot.load(SeqCst);
        if !candidate && (i == Event::Finalized as usize || i == Event::Joined as usize) {
            if value != 0 {
                return Err("unexpected candidate event");
            }
            continue;
        }
        if value == 0 {
            return Err("missing event");
        }
        if value != next {
            return Err("event order");
        }
        let ns = NANOS[i].load(SeqCst);
        if ns < prev {
            return Err("clock reversed");
        }
        prev = ns;
        next += 1;
    }
    Ok(())
}

pub fn snapshot() -> [u64; N] {
    std::array::from_fn(|i| NANOS[i].load(SeqCst))
}
#[cfg(test)]
pub fn inject(event: Event, value: u64) {
    record(event, value);
}
