//! Lets a test stop this thread at any of its next manifest commits, or its disks
//! from taking them, to see what that leaves behind.

use std::cell::{Cell, RefCell};
use std::path::Path;

use crate::error::{ChunkletError, ChunkletResult};

thread_local! {
    static COMMITS_LEFT: Cell<usize> = const { Cell::new(usize::MAX) };
    static CRASH: Cell<bool> = const { Cell::new(true) };
    static BEFORE_EACH: RefCell<Option<Box<dyn Fn()>>> = const { RefCell::new(None) };
}

pub(super) fn pass(disk: &Path) -> ChunkletResult<()> {
    BEFORE_EACH.with_borrow(|before| before.iter().for_each(|before| before()));
    let left = COMMITS_LEFT.get();
    if left == 0 {
        assert!(!CRASH.get(), "crash");
        return Err(ChunkletError::Device {
            path: disk.to_path_buf(),
            reason: "injected commit fault".into(),
        });
    }
    COMMITS_LEFT.set(left - 1);
    Ok(())
}

/// Call `f` before each commit of this thread.
pub(crate) fn before_each(f: impl Fn() + 'static) {
    BEFORE_EACH.set(Some(Box::new(f)));
}

/// Run `f` with a crash after `commits` commits. Whether it got that far.
pub(crate) fn after(commits: usize, f: impl FnOnce()) -> bool {
    CRASH.set(true);
    COMMITS_LEFT.set(commits);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
    COMMITS_LEFT.set(usize::MAX);
    result.is_err()
}

/// Run `f` while the disks take `commits` commits and fail the later ones.
pub(crate) fn failing_after<T>(commits: usize, f: impl FnOnce() -> T) -> T {
    CRASH.set(false);
    COMMITS_LEFT.set(commits);
    let result = f();
    COMMITS_LEFT.set(usize::MAX);
    result
}
