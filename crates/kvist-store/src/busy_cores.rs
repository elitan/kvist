//! How many cores are at work for scans, in the whole process. If there are more threads than cores,
//! each scan only gets slower, so a scan takes no more threads than there are free cores.

use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use crate::memory;

static BUSY: AtomicUsize = AtomicUsize::new(0);

/// Tests should use threads even if others run at the same time.
const THREADS_PER_CORE: usize = if cfg!(debug_assertions) { 16 } else { 1 };

thread_local! {
    /// How often this thread is in the count.
    static COUNTED: Cell<usize> = const { Cell::new(0) };
    static IN_PARTS: Cell<bool> = const { Cell::new(false) };
    static FORCE_ONE_THREAD: Cell<bool> = const { Cell::new(false) };
}

/// A thread that reads for a query. It counts until this is dropped, also after an error or a panic.
pub(crate) struct BusyCore {
    /// Gives the core back while it waits, see [`BusyCore::for_this_thread`].
    is_this_thread: bool,
}

impl BusyCore {
    /// For the thread of the statement, which is there anyway.
    pub(crate) fn own() -> Self {
        BUSY.fetch_add(1, Relaxed);
        Self {
            is_this_thread: false,
        }
        .for_this_thread()
    }

    /// For one more thread, if a core is free. Does not wait for one.
    pub(crate) fn if_free() -> Option<Self> {
        let busy = BUSY.fetch_add(1, Relaxed);
        // Given back at once if none was free.
        let core = Self {
            is_this_thread: false,
        };
        (busy < most_threads()).then_some(core)
    }

    /// From now on, this core is free while this thread waits for the disk. The thread keeps `self`
    /// until it is done.
    pub(crate) fn for_this_thread(mut self) -> Self {
        COUNTED.set(COUNTED.get() + 1);
        self.is_this_thread = true;
        self
    }

    /// Undoes [`BusyCore::for_this_thread`], to pass this core on.
    pub(crate) fn for_another_thread(mut self) -> Self {
        COUNTED.set(COUNTED.get() - 1);
        self.is_this_thread = false;
        self
    }
}

impl Drop for BusyCore {
    fn drop(&mut self) {
        if self.is_this_thread {
            COUNTED.set(COUNTED.get() - 1);
        }
        BUSY.fetch_sub(1, Relaxed);
    }
}

/// So many threads can be busy, or scan the same table.
pub(crate) fn most_threads() -> usize {
    memory::cores().unwrap_or(4) * THREADS_PER_CORE
}

/// Run `read`, which waits for the disk. Afterwards this thread goes on at once, even if others took
/// its core.
pub(crate) fn while_waiting<T>(read: impl FnOnce() -> T) -> T {
    struct Back(usize);
    impl Drop for Back {
        fn drop(&mut self) {
            BUSY.fetch_add(self.0, Relaxed);
        }
    }
    let counted = COUNTED.get();
    BUSY.fetch_sub(counted, Relaxed);
    let _back = Back(counted);
    read()
}

/// For tests: threads that read for a query now.
#[doc(hidden)]
pub fn busy_cores() -> usize {
    BUSY.load(Relaxed)
}

/// Run `f`, in which this thread does the same as the ones that help it with a scan.
pub(crate) fn in_parts<T>(f: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            IN_PARTS.set(self.0);
        }
    }
    let _restore = Restore(IN_PARTS.replace(true));
    f()
}

/// Does the thread of a statement now go through parts of a long scan? How many of them it gets
/// depends on the threads that help it, so nothing should depend on what it does there.
pub fn scans_parts() -> bool {
    IN_PARTS.get()
}

pub(crate) fn force_one_thread() -> bool {
    FORCE_ONE_THREAD.get()
}

/// For tests: run scans on this thread without spawning helper threads, exercising the lone-worker
/// path even when cores are free.
#[doc(hidden)]
pub fn with_single_scan_thread<T>(f: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            FORCE_ONE_THREAD.set(self.0);
        }
    }
    let _restore = Restore(FORCE_ONE_THREAD.replace(true));
    f()
}
