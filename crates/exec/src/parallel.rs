//! Runs work on several threads of this process, with results in a fixed order.

use std::thread;

use crate::error::Result;

/// Runs `f` on every item, each on its own thread when there are several, and returns the
/// results in the order of the items.
pub(crate) fn on_threads<T: Send, R: Send>(
    items: Vec<T>,
    f: impl Fn(T) -> Result<R> + Sync,
) -> Result<Vec<R>> {
    if items.len() <= 1 {
        return items.into_iter().map(f).collect();
    }
    thread::scope(|scope| {
        let f = &f;
        let handles: Vec<_> = items
            .into_iter()
            .map(|item| scope.spawn(move || f(item)))
            .collect();
        handles.into_iter().map(joined).collect()
    })
}

/// Runs `a` here and `b` on another thread at the same time.
pub(crate) fn both<A: Send, B: Send>(
    a: impl FnOnce() -> A + Send,
    b: impl FnOnce() -> B + Send,
) -> (A, B) {
    thread::scope(|scope| {
        let b = scope.spawn(b);
        (a(), joined(b))
    })
}

/// The result of a finished thread. A panic there continues here.
fn joined<T>(handle: thread::ScopedJoinHandle<'_, T>) -> T {
    handle
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}
