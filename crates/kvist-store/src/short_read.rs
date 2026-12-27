//! Reads that run on a thread that others need, too. They only use pages that are in memory. As soon
//! as one takes more than a little work it gives up, and its caller runs it again elsewhere.

use std::cell::Cell;
use std::time::Duration;

use crate::error::{Result, StoreError};

/// Of values outside of the leaves. A few that are large take as long as many rows.
const MAX_BYTES: usize = 64 * 1024;
/// Commits hold the lock of the branches for much less than this.
pub(crate) const MAX_WAIT: Duration = Duration::from_millis(1);

#[derive(Clone, Copy, PartialEq)]
enum State {
    Off,
    /// How many bytes it may still read.
    On(usize),
    GaveUp,
}

thread_local!(static STATE: Cell<State> = const { Cell::new(State::Off) });

/// Run `f` as such a read. `None` if it gave up, whatever `f` made of that. Then `f` must not have
/// changed anything.
pub fn short_read<T>(f: impl FnOnce() -> T) -> Option<T> {
    struct Restore(State);
    impl Drop for Restore {
        fn drop(&mut self) {
            STATE.set(self.0);
        }
    }
    let _restore = Restore(STATE.replace(State::On(MAX_BYTES)));
    let res = f();
    (STATE.get() != State::GaveUp).then_some(res)
}

/// Is this thread inside of [`short_read`]?
#[inline]
pub fn is_short_read() -> bool {
    STATE.get() != State::Off
}

/// To be called before something that takes longer: fails inside of [`short_read`]. A cold path, as
/// everything fast goes on without asking.
#[cold]
pub fn give_up_short_read() -> Result<()> {
    if !is_short_read() {
        return Ok(());
    }
    STATE.set(State::GaveUp);
    Err(StoreError::NotShort)
}

/// Count `bytes` of a value outside of its leaf.
#[inline]
pub(crate) fn spend(bytes: usize) -> Result<()> {
    match STATE.get() {
        State::Off => Ok(()),
        State::On(left) if left >= bytes => {
            STATE.set(State::On(left - bytes));
            Ok(())
        }
        _ => give_up_short_read(),
    }
}
