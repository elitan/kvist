//! The memory allocator of the programs `kvistdb` and `kvist`.
//!
//! This library does not set it, so a program that embeds the database keeps its own.

#[cfg(all(feature = "jemalloc", target_os = "linux", not(target_env = "musl")))]
pub use tikv_jemallocator::Jemalloc as Allocator;

#[cfg(not(all(feature = "jemalloc", target_os = "linux", not(target_env = "musl"))))]
pub use std::alloc::System as Allocator;

/// Starts a thread that returns free memory. Without it, an idle server keeps what it used last, as
/// jemalloc looks for free memory only when the program allocates or frees some.
///
/// Call this after what needs a process with one thread, but before others start.
pub fn return_memory_when_idle() {
    #[cfg(all(feature = "jemalloc", target_os = "linux", not(target_env = "musl")))]
    {
        let (mut on, unused) = (true, std::ptr::null_mut());
        // SAFETY: this option is a `bool`, and nothing is read.
        let error = unsafe {
            tikv_jemalloc_sys::mallctl(
                c"background_thread".as_ptr(),
                unused,
                unused.cast(),
                (&raw mut on).cast(),
                size_of::<bool>(),
            )
        };
        if error != 0 {
            eprintln!("Warning: no thread returns memory while the server is idle: error {error}");
        }
    }
}
