//! Tells the system which pages are needed next, so that the disk reads many of them at a time. A
//! thread that reads page after page waits for each one.

use std::cell::Cell;
use std::ops::Range;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, OnceLock};

use crate::cache::{CacheBudget, PageCache};
use crate::io::StorageIo;
use crate::memory;
use crate::page::{PAGE_SIZE, PageId};

/// In the whole process, so many pages may be on their way that nobody has read yet: 16 MB. More would
/// wait in the queue of the disk.
const MOST_PAGES: u64 = 4096;
/// They may take this part of the memory. If they take too much, some are dropped before they are read,
/// and have to be read again.
const PART_OF_MEMORY: u64 = 64;
/// With less memory than this, no pages are asked for. With 160 MB, many clients lost more than they won.
const LEAST_MEMORY: u64 = 512 << 20;
/// So many statements read ahead at the same time, all others read page after page.
const MOST_STATEMENTS: usize = 4;
/// The system may ignore the rest of a longer request.
const PAGES_PER_REQUEST: u64 = 32;
/// 64 KB. While more than one statement reads ahead, all of a block is read if two of its pages are
/// needed. Many clients together need most of these pages, and so the disk has less to do.
const PAGES_PER_BLOCK: u64 = 16;

thread_local!(static PAGES_READ: Cell<u64> = const { Cell::new(0) });

/// How many pages this thread did not find in a cache so far.
pub fn pages_read() -> u64 {
    PAGES_READ.get()
}

pub(crate) fn count_page_read() {
    PAGES_READ.set(PAGES_READ.get() + 1);
}

/// Pages that are on their way for a statement. Drop this once they are read, or not needed: only a
/// few statements can have one.
#[derive(Default)]
#[must_use]
pub struct PagesAhead {
    pages: usize,
    budget: Option<Arc<CacheBudget>>,
}

/// [`MOST_PAGES`], or fewer if there is less `memory`, or none.
fn most_pages(memory: Option<u64>) -> usize {
    match memory {
        Some(bytes) if bytes < LEAST_MEMORY => 0,
        Some(bytes) => (bytes / PART_OF_MEMORY / PAGE_SIZE as u64).min(MOST_PAGES) as usize,
        None => MOST_PAGES as usize,
    }
}

impl PagesAhead {
    /// `None` if enough others have one.
    fn start(budget: &Arc<CacheBudget>) -> Option<Self> {
        let one_more = |now| (now < MOST_STATEMENTS).then_some(now + 1);
        (budget.ahead_for.try_update(Relaxed, Relaxed, one_more).ok()).map(|_| Self {
            pages: 0,
            budget: Some(Arc::clone(budget)),
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.pages == 0
    }

    /// Up to `pages` instead of those before, but no more than are free with this limit.
    fn take(&mut self, pages: usize, most: usize) {
        let Some(budget) = &self.budget else { return };
        budget.ahead.fetch_sub(self.pages, Relaxed);
        self.pages = 0;
        let _ = budget.ahead.try_update(Relaxed, Relaxed, |now| {
            self.pages = pages.min(most.saturating_sub(now));
            (self.pages > 0).then_some(now + self.pages)
        });
    }
}

impl Drop for PagesAhead {
    fn drop(&mut self) {
        if let Some(budget) = &self.budget {
            budget.ahead.fetch_sub(self.pages, Relaxed);
            budget.ahead_for.fetch_sub(1, Relaxed);
        }
    }
}

/// If at least three of four pages are needed, one after the other, the system reads ahead by
/// itself, and without a stop before each of these lists.
fn is_dense(pages: &[PageId]) -> bool {
    let (Some(first), Some(last)) = (pages.first(), pages.last()) else {
        return false;
    };
    pages.len() > 1 && pages.len() as u64 * 4 >= (last - first + 1) * 3
}

/// What to ask the system for, to have all of these sorted pages. Neighbours are one request, as the
/// system does not put them together again.
fn requests(pages: &[PageId], whole_blocks: bool) -> Vec<Range<PageId>> {
    let (Some(first), Some(last)) = (pages.first(), pages.last()) else {
        return Vec::new();
    };
    let mut requests: Vec<Range<PageId>> = Vec::new();
    for near in pages.chunk_by(|a, b| whole_blocks && a / PAGES_PER_BLOCK == b / PAGES_PER_BLOCK) {
        let block = near[0] / PAGES_PER_BLOCK * PAGES_PER_BLOCK;
        // Not what is before or after all pages: whoever reads on there measures how long it takes.
        let part = match near {
            [page] => *page..page + 1,
            _ => block.max(*first)..(block + PAGES_PER_BLOCK).min(last + 1),
        };
        match requests.last_mut() {
            Some(r) if r.end == part.start && part.end - r.start <= PAGES_PER_REQUEST => {
                r.end = part.end;
            }
            _ => requests.push(part),
        }
    }
    requests
}

impl PageCache {
    /// `None` if enough statements read ahead already, or if there is too little memory. This never
    /// waits for the others.
    pub(crate) fn start_ahead(&self) -> Option<PagesAhead> {
        (Self::most_ahead() > 0).then(|| PagesAhead::start(&self.budget))?
    }

    /// Asks only once, as that reads several files on Linux.
    fn most_ahead() -> usize {
        static MOST: OnceLock<usize> = OnceLock::new();
        *MOST.get_or_init(|| most_pages(memory::total()))
    }

    /// Have the system read those of `pages` that are not in this cache. `in_order`: they are needed
    /// from the first to the last. This holds no lock while it does so, as it can take a while if
    /// the disk is busy.
    pub(crate) fn read_ahead(
        &self,
        io: &dyn StorageIo,
        mut pages: Vec<PageId>,
        in_order: bool,
        ahead: &mut PagesAhead,
    ) {
        pages.retain(|&page| !self.contains(page));
        pages.sort_unstable();
        pages.dedup();
        if in_order && is_dense(&pages) {
            pages.clear();
        }
        let is_alone = self.budget.ahead_for.load(Relaxed) == 1;
        let requests = requests(&pages, !is_alone);
        let all: u64 = requests.iter().map(|r| r.end - r.start).sum();
        ahead.take(all as usize, Self::most_ahead());
        let mut left = ahead.pages as u64;
        for request in requests {
            let pages = left.min(request.end - request.start);
            if pages == 0 {
                break;
            }
            left -= pages;
            io.will_read(request.start * PAGE_SIZE as u64, pages * PAGE_SIZE as u64);
        }
    }

    /// Pages that are on their way for all statements that share the memory of this cache, and how
    /// many statements that are.
    pub(crate) fn pages_ahead(&self) -> (usize, usize) {
        let CacheBudget {
            ahead, ahead_for, ..
        } = &*self.budget;
        (ahead.load(Relaxed), ahead_for.load(Relaxed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_block_is_read_as_a_whole_if_two_of_its_pages_are_needed() {
        assert!(requests(&[], true).is_empty());
        let pages = [3, 5, 17, 40, 41, 100, 113, 120, 200];
        let expected = [3..16, 17..18, 32..48, 100..101, 112..128, 200..201];
        assert_eq!(requests(&pages, true), expected);
        // The last one ends with the last page.
        assert_eq!(requests(&[16, 30, 33, 34, 50, 55], true), [16..48, 48..56]);
    }

    #[test]
    fn the_system_reads_dense_pages_ahead_by_itself() {
        for dense in [&[5, 6][..], &[5, 6, 8], &[5, 6, 7, 9, 10, 12]] {
            assert!(is_dense(dense), "{dense:?}");
        }
        for sparse in [&[][..], &[5], &[5, 7], &[5, 6, 9], &[5, 6, 7, 10, 11, 13]] {
            assert!(!is_dense(sparse), "{sparse:?}");
        }
    }

    #[test]
    fn neighbours_are_one_request() {
        assert_eq!(requests(&[15, 16, 90], true), [15..17, 90..91]);
        let long: Vec<_> = (100..170).collect();
        assert_eq!(requests(&long, true), [100..128, 128..160, 160..170]);
        assert_eq!(requests(&long, false), [100..132, 132..164, 164..170]);
        assert_eq!(requests(&[3, 5, 6, 9], false), [3..4, 5..7, 9..10]);
    }

    #[test]
    fn little_memory_means_fewer_pages_or_none() {
        assert_eq!(most_pages(Some(LEAST_MEMORY - 1)), 0);
        assert_eq!(most_pages(Some(512 << 20)), 2048);
        assert_eq!(most_pages(Some(1 << 30)), 4096);
        assert_eq!(most_pages(Some(64 << 30)), 4096);
        assert_eq!(most_pages(None), 4096);
    }

    #[test]
    fn only_a_few_statements_read_ahead_and_only_so_many_pages() {
        let budget = CacheBudget::new(64);
        let now = || (budget.ahead.load(Relaxed), budget.ahead_for.load(Relaxed));
        let start = || PagesAhead::start(&budget);
        let mut all: Vec<_> = (0..MOST_STATEMENTS).map(|_| start().unwrap()).collect();
        assert!(start().is_none());
        all[0].take(1000, 1024);
        all[1].take(1000, 1024);
        assert_eq!((all[1].pages, now()), (24, (1024, 4)));
        all[0].take(10, 1024);
        assert_eq!(now(), (34, 4));
        drop(all.remove(0));
        assert_eq!(now(), (24, 3));
        assert!(start().is_some());
        drop(all);
        assert_eq!(now(), (0, 0));
    }
}
