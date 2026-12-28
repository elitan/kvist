#[cfg(all(feature = "jemalloc", target_os = "linux", not(target_env = "musl")))]
mod allocator {
    use core::ffi::c_char;

    #[global_allocator]
    static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

    #[repr(transparent)]
    struct MallocConf(*const c_char);

    // SAFETY: points to a `'static` immutable NUL-terminated C string literal.
    unsafe impl Sync for MallocConf {}

    // Prefixed symbol (`_rjem_malloc_conf`) used by `tikv-jemalloc-sys` when
    // `unprefixed_malloc_on_supported_platforms` is disabled. `cache_oblivious`
    // is disabled at compile time via the `disable_cache_oblivious` feature
    // because jemalloc 5.3 rejects it as a runtime `malloc_conf` option.
    #[allow(non_upper_case_globals)]
    #[unsafe(export_name = "_rjem_malloc_conf")]
    #[used]
    static malloc_conf: MallocConf = MallocConf(c"dirty_decay_ms:5000,muzzy_decay_ms:0".as_ptr());
}

use std::time::Duration;

use kvist_db::handoff::Inherited;
use northstack::Realtime;

use server::KvistRuntimeConfig;
use server::run::Mode;

/// How long work that nobody waits for can hold up the exit.
const EXIT_GRACE: Duration = Duration::from_secs(1);

fn main() -> anyhow::Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if matches!(
        args.as_slice(),
        [arg] if arg == "-V" || arg == "--version"
    ) {
        println!("kvist {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    let mode = Mode::from_args(
        args.into_iter()
            .map(|arg| arg.to_string_lossy().into_owned()),
    );
    let inherited = match mode {
        // SAFETY: nothing has started a thread yet.
        Some(_) => unsafe { Inherited::take() }?,
        None => Inherited::default(),
    };
    let cfg = KvistRuntimeConfig::from_env();
    // All projects are in this process. A `kvistdb` may be one of many on its machine.
    kvist_db::share_part_of_memory();
    let runtime = kvist_db::server_runtime(cfg.proxy_max_connections)?;
    let result = runtime.block_on(async move {
        match mode {
            Some(mode) => server::run::run(cfg, mode, inherited).await,
            // `migrate`, `backup` and other commands that end by themselves.
            None => {
                server::build_with_options(Realtime::new(), cfg.allow_signup)
                    .run(|_, _| async { anyhow::bail!("this command does not serve") })
                    .await
            }
        }
    });
    runtime.shutdown_timeout(EXIT_GRACE);
    result
}
