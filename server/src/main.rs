use std::time::Duration;

use kvist_db::handoff::Inherited;
use northstack::Realtime;

use server::KvistRuntimeConfig;
use server::run::Mode;

/// How long work that nobody waits for can hold up the exit.
const EXIT_GRACE: Duration = Duration::from_secs(1);

#[global_allocator]
static ALLOCATOR: kvist_db::allocator::Allocator = kvist_db::allocator::Allocator;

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
    kvist_db::allocator::return_memory_when_idle();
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
