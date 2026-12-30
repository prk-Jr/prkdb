#[path = "trace.rs"]
mod probe;
use probe::{mark, reset, validate, Event::*};

#[test]
fn reject_missing_reordered_duplicate_and_wrong_revision() {
    let events = [
        Start, Send, Receive, Callback, Applied, Reply, Resume, Finalized, Joined, Returned,
    ];
    for i in 0..events.len() {
        reset();
        for (j, &e) in events.iter().enumerate() {
            if j != i {
                mark(e);
            }
        }
        assert_eq!(validate(true), Err("missing event"));
        reset();
        for &e in &events {
            mark(e);
        }
        assert_eq!(validate(true), Ok(()));
        assert!(validate(false).is_err());
        mark(events[i]);
        assert_eq!(validate(true), Err("duplicate event"));
        let mut swapped = events;
        swapped.swap(i, (i + 1) % events.len());
        reset();
        for e in swapped {
            mark(e);
        }
        assert_eq!(validate(true), Err("event order"));
    }
    reset();
    for e in [
        Start, Send, Receive, Callback, Applied, Reply, Resume, Returned,
    ] {
        mark(e);
    }
    assert_eq!(validate(false), Ok(()));
    assert!(validate(true).is_err());

    reset();
    for (i, e) in events.into_iter().enumerate() {
        probe::inject(e, 20 + i as u64);
    }
    assert_eq!(validate(true), Ok(()));
    assert_eq!(probe::snapshot(), [20, 21, 22, 23, 24, 25, 26, 27, 28, 29]);
    reset();
    for (i, e) in events.into_iter().enumerate() {
        probe::inject(e, if i == 4 { 0 } else { 10 });
    }
    assert_eq!(validate(true), Err("clock reversed"));
}
