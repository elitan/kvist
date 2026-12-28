//! How much memory and how many cores this process may use.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

/// The number of cores, or fewer if this process may not use all of them. `None` if the system does
/// not tell. Asks only once, as that reads several files on Linux: too slow for each scan.
#[allow(clippy::disallowed_methods)]
pub(crate) fn cores() -> Option<usize> {
    static CORES: OnceLock<Option<usize>> = OnceLock::new();
    *CORES.get_or_init(|| std::thread::available_parallelism().ok().map(|n| n.get()))
}

/// Bytes of memory of the machine, or of the container or service if that has a lower limit.
/// `None` if the system does not tell.
pub(crate) fn total() -> Option<u64> {
    // SAFETY: both calls only read a constant of the system.
    let (pages, page_size) = unsafe {
        (
            libc::sysconf(libc::_SC_PHYS_PAGES),
            libc::sysconf(libc::_SC_PAGESIZE),
        )
    };
    let machine = (u64::try_from(pages).ok())
        .zip(u64::try_from(page_size).ok())
        .map(|(pages, size)| pages.saturating_mul(size))
        .filter(|bytes| *bytes > 0);
    let own_groups = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let group = cgroup_limit(&own_groups, Path::new("/sys/fs/cgroup"));
    machine.into_iter().chain(group).min()
}

/// The lowest limit of the Linux control groups in `own_groups` (`/proc/self/cgroup`) and of those
/// above them. A container often sees its own group as the root, and may be given a path that only
/// exists outside of it.
fn cgroup_limit(own_groups: &str, root: &Path) -> Option<u64> {
    let mut lowest = None;
    for line in own_groups.lines() {
        // hierarchy:controllers:path
        let mut fields = line.splitn(3, ':').skip(1);
        let (Some(controllers), Some(path)) = (fields.next(), fields.next()) else {
            continue;
        };
        let (root, files): (PathBuf, &[&str]) = if controllers.is_empty() {
            (root.into(), &["memory.max", "memory.high"])
        } else if controllers.split(',').any(|c| c == "memory") {
            (root.join("memory"), &["memory.limit_in_bytes"])
        } else {
            continue;
        };
        for dir in Path::new(path.trim_start_matches('/')).ancestors() {
            for file in files {
                // "max" means that there is no limit.
                let limit = std::fs::read_to_string(root.join(dir).join(file))
                    .ok()
                    .and_then(|text| text.trim().parse::<u64>().ok());
                lowest = lowest.into_iter().chain(limit).min();
            }
        }
    }
    lowest
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_lowest_limit_of_the_control_groups() {
        let root = std::env::temp_dir().join(format!("kvist-cgroup-{}", std::process::id()));
        let write = |file: &str, text: &str| {
            let file = root.join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, text).unwrap();
        };
        assert_eq!(cgroup_limit("", &root), None);
        assert_eq!(cgroup_limit("0::/\n", &root), None);

        // Version 2.
        write("memory.max", "max\n");
        assert_eq!(cgroup_limit("0::/\n", &root), None);
        write("a/memory.max", "1000\n");
        write("a/b/memory.max", "2000\n");
        write("a/b/memory.high", "max\n");
        assert_eq!(cgroup_limit("0::/a/b\n", &root), Some(1000));
        write("a/b/memory.high", "500\n");
        assert_eq!(cgroup_limit("0::/a/b\n", &root), Some(500));
        assert_eq!(cgroup_limit("0::/a\n", &root), Some(1000));

        // Version 1, with a path that is not visible in the container.
        write("memory/memory.limit_in_bytes", "700\n");
        let own = "5:cpu,cpuacct:/a/b\n4:memory:/docker/123\n1:name=systemd:/a/b\n";
        assert_eq!(cgroup_limit(own, &root), Some(700));
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn knows_the_memory_of_this_machine() {
        assert!(total().unwrap() > 64 << 20);
    }
}
