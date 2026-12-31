//! Cost estimation and streaming sorted posting-list cursors for CoW GIN indexes.
//!
//! Each exact JSONB token or FTS lexeme stores entries under `gin_token_prefix || row_key`,
//! so postings within one prefix are already ordered by `row_key`. Walking them in small
//! pages with leapfrog seeks avoids materializing full `HashSet`/`BTreeSet` posting sets
//! and lets `LIMIT` queries without `ORDER BY` stop as soon as enough rows match.

use std::collections::HashSet;

use kvist_store::next_prefix;
use kvist_store::page::MAX_KEY_LEN;

use crate::catalog::KvView;
use crate::error::SqlResult;
use crate::interrupt::Interrupt;
use crate::json_number;
use crate::key_lookup::FEW_PENDING_WRITES;
use crate::memory::MemoryReservation;
use crate::tsearch::{self, TsQuery};

use super::{
    extract_gin_tokens, gin_index_prefix, gin_token_prefix, indexed_part, stored_gin_tokens,
};

/// Minimum table row count before GIN cost-based planning (`kv_rough_size` per token, ordered
/// fallback, SeqScan comparison) is worth its per-query planning probes. Below this threshold,
/// GIN stays directly on the index and streams postings without planning-time `kv_rough_size`.
pub const GIN_COST_MIN_TABLE_ROWS: u64 = 2000;
/// Minimum sequential page size once a cursor advances past its initial page.
const MIN_SEQ_PAGE: usize = 32;
/// Maximum posting entries fetched per `kv_range_limit` call.
const MAX_POSTING_PAGE: usize = 512;
/// Maximum total postings across all tokens for a single-pass in-memory scan to beat repeated
/// `kv_range_limit` B-tree seeks during multi-token intersection.
const SMALL_INTERSECT_LIMIT: u64 = 256;
/// Pre-computed FTS term selectivity estimate `(word, is_prefix, rough_postings)`.
pub type TsQueryTermEstimate = (String, bool, u64);
/// Ratio above which a secondary cursor in an intersection switches to single-key probe seeks.
const PROBE_RATIO: u64 = 8;
const PROBE_MIN_SIZE: u64 = 256;

/// Estimated posting/match statistics for a GIN index scan, computed via `kv_rough_size`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GinCost {
    /// Estimated total rows in the table.
    pub table_rows: u64,
    /// Estimated matching rows (independence estimate across ANDed tokens, clamped to rarest).
    pub est_rows: u64,
    /// Lookup-equivalent cost of running the GIN scan without `LIMIT`.
    pub cost: u64,
    /// True when posting hits match the predicate directly (no `Phrase`, `Not`, or weight filter
    /// that can reject most posting hits during row re-check).
    pub exact_postings: bool,
}

/// Outcome of estimating a GIN index predicate at plan time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GinEstimate {
    /// Known empty result (e.g. NULL needle or empty `tsquery`).
    Empty,
    /// Table is live-probed below [`GIN_COST_MIN_TABLE_ROWS`]; skip per-token `kv_rough_size`
    /// probes and execute on the direct non-streaming GIN path.
    SmallTable,
    /// GIN can narrow the scan with this estimated cost.
    Indexed(GinCost),
    /// GIN cannot narrow the scan (e.g. `{}`, `[]`, top-level scalar, `!term`).
    FullScan,
}

/// Roughly how many entries `[start, end)` holds, plus uncommitted pending writes up to `far`.
fn view_rough_size<V: KvView + ?Sized>(
    view: &V,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    far: usize,
) -> SqlResult<u64> {
    Ok(view.kv_rough_size(start, end)? + view.kv_pending_writes(start, end, far) as u64)
}

/// Estimate total posting count for one logical JSONB token across all stored forms.
fn json_token_rough_size<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    token: &str,
    far: usize,
) -> SqlResult<u64> {
    let mut total = 0u64;
    for tok in stored_gin_tokens(token) {
        let pref = gin_token_prefix(table_id, index_id, &tok);
        if pref.len() > MAX_KEY_LEN {
            continue;
        }
        let end = next_prefix(&pref);
        total = total.saturating_add(view_rough_size(view, Some(&pref), end.as_deref(), far)?);
    }
    Ok(total)
}

/// Returns `Some(postings)` if the entire posting list for `pref` fits within `cap` entries
/// (one `kv_range_limit` call), or `None` if more than `cap` postings exist.
fn fetch_small_prefix<V: KvView + ?Sized>(
    view: &V,
    pref: &[u8],
    cap: usize,
) -> SqlResult<Option<Vec<Vec<u8>>>> {
    let end = next_prefix(pref);
    let entries = view.kv_range_limit(Some(pref), end.as_deref(), Some(cap + 1))?;
    if entries.len() > cap {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(entries.len());
    for (k, _) in entries {
        let rk = &k[pref.len()..];
        if !rk.is_empty() {
            out.push(rk.to_vec());
        }
    }
    Ok(Some(out))
}

/// Try to fetch all postings for a single JSONB token in one bounded B-tree scan per stored form
/// (`<= cap` entries total). Used during planning so rare tokens pay one B-tree lookup instead of
/// `kv_rough_size` + a second B-tree lookup at execution!
fn fetch_small_json_token<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    token: &str,
    cap: usize,
) -> SqlResult<Option<Vec<Vec<u8>>>> {
    let forms = stored_gin_tokens(token);
    if forms.len() == 1 {
        let pref = gin_token_prefix(table_id, index_id, &forms[0]);
        if pref.len() > MAX_KEY_LEN {
            return Ok(Some(Vec::new()));
        }
        return fetch_small_prefix(view, &pref, cap);
    }
    let mut out = Vec::new();
    for tok in forms {
        let pref = gin_token_prefix(table_id, index_id, &tok);
        if pref.len() > MAX_KEY_LEN {
            continue;
        }
        let rem = cap.saturating_sub(out.len());
        let Some(part) = fetch_small_prefix(view, &pref, rem)? else {
            return Ok(None);
        };
        out.extend(part);
    }
    if out.len() > 1 {
        out.sort_unstable();
        out.dedup();
    }
    Ok(Some(out))
}

/// Result of planning a GIN JSONB `@>` predicate: either pre-fetched rare row keys (zero second
/// B-tree descent at execution) or a cost estimate + rarest-first ranked tokens.
pub struct GinContainsPlan {
    pub estimate: GinEstimate,
    pub ranked_tokens: Vec<(u64, String)>,
    /// Pre-fetched sorted deduplicated `row_key`s when a single-token needle is rare
    /// (`<= FEW_LOOKUPS`), avoiding a redundant B-tree lookup at execution.
    pub prefetched_keys: Option<Vec<Vec<u8>>>,
}

/// Result of planning a GIN FTS `@@` predicate.
pub struct GinTextPlan {
    pub estimate: GinEstimate,
    pub term_estimates: Vec<TsQueryTermEstimate>,
    /// Pre-fetched sorted deduplicated `row_key`s when a single exact term is rare
    /// (`<= FEW_LOOKUPS`), avoiding a redundant B-tree lookup at execution.
    pub prefetched_keys: Option<Vec<Vec<u8>>>,
}

fn combine_and_estimates(token_counts: &[u64], table_rows: u64, exact_postings: bool) -> GinCost {
    let rarest = token_counts.iter().copied().min().unwrap_or(0);
    if rarest == 0 {
        return GinCost {
            table_rows,
            est_rows: 0,
            cost: 0,
            exact_postings,
        };
    }
    let denom = table_rows.max(rarest).max(1) as f64;
    let mut est = rarest as f64;
    let mut skipped_rarest = false;
    for &c in token_counts {
        if !skipped_rarest && c == rarest {
            skipped_rarest = true;
            continue;
        }
        let frac = (c as f64 / denom).clamp(0.0, 1.0);
        est *= frac;
    }
    let est_rows = (est.round() as u64).clamp(1, rarest);
    let posting_work = if token_counts.len() > 1 {
        rarest / 4
    } else {
        0
    };
    let cost = est_rows.saturating_add(posting_work);
    GinCost {
        table_rows,
        est_rows,
        cost,
        exact_postings,
    }
}

/// Estimate the selectivity and lookup-equivalent cost of `col @> needle` using `kv_rough_size`,
/// returning tokens ranked rarest-first so execution can reuse the estimates without re-querying.
/// For a single rare token (`<= FEW_LOOKUPS`), pre-fetches the posting list directly so execution
/// does zero extra B-tree descents. When `allow_small_shortcut` is true and live `table_rows` is
/// below [`GIN_COST_MIN_TABLE_ROWS`], returns [`GinEstimate::SmallTable`] with the extracted tokens
/// and skips per-token `kv_rough_size` probes.
#[allow(clippy::too_many_arguments)]
pub fn gin_estimate_contains_ranked<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    needle: &serde_json::Value,
    table_rows: &mut dyn FnMut() -> SqlResult<u64>,
    allow_small_shortcut: bool,
    far: usize,
) -> SqlResult<GinContainsPlan> {
    let mut tokens = Vec::new();
    extract_gin_tokens(needle, "", &mut tokens);
    tokens.sort();
    tokens.dedup();
    if tokens.is_empty() || json_number::is_scalar(needle) {
        if allow_small_shortcut && table_rows()? < GIN_COST_MIN_TABLE_ROWS {
            return Ok(GinContainsPlan {
                estimate: GinEstimate::SmallTable,
                ranked_tokens: Vec::new(),
                prefetched_keys: None,
            });
        }
        return Ok(GinContainsPlan {
            estimate: GinEstimate::FullScan,
            ranked_tokens: Vec::new(),
            prefetched_keys: None,
        });
    }
    if tokens.len() == 1 {
        let tok = tokens.pop().unwrap();
        // When the view does not track read sets, probe up to FEW_LOOKUPS+1 entries directly:
        // rare tokens (0..=16 hits) finish in ONE B-tree descent total instead of kv_rough_size
        // + a second execution scan!
        if !view.tracks_reads()
            && let Some(keys) = fetch_small_json_token(
                view,
                table_id,
                index_id,
                &tok,
                crate::key_lookup::FEW_LOOKUPS as usize,
            )?
        {
            let count = keys.len() as u64;
            let cost = GinCost {
                table_rows: count,
                est_rows: count,
                cost: count,
                exact_postings: true,
            };
            return Ok(GinContainsPlan {
                estimate: GinEstimate::Indexed(cost),
                ranked_tokens: vec![(count, tok)],
                prefetched_keys: Some(keys),
            });
        }
        if allow_small_shortcut {
            let rows = table_rows()?;
            if rows < GIN_COST_MIN_TABLE_ROWS {
                return Ok(GinContainsPlan {
                    estimate: GinEstimate::SmallTable,
                    ranked_tokens: vec![(0, tok)],
                    prefetched_keys: None,
                });
            }
        }
        let count = json_token_rough_size(view, table_id, index_id, &tok, far)?;
        let rows = if count <= crate::key_lookup::FEW_LOOKUPS {
            count
        } else {
            table_rows()?
        };
        let cost = GinCost {
            table_rows: rows,
            est_rows: count.min(rows),
            cost: count,
            exact_postings: true,
        };
        return Ok(GinContainsPlan {
            estimate: GinEstimate::Indexed(cost),
            ranked_tokens: vec![(count, tok)],
            prefetched_keys: None,
        });
    }
    let rows = table_rows()?;
    if allow_small_shortcut && rows < GIN_COST_MIN_TABLE_ROWS {
        return Ok(GinContainsPlan {
            estimate: GinEstimate::SmallTable,
            ranked_tokens: tokens.into_iter().map(|tok| (0, tok)).collect(),
            prefetched_keys: None,
        });
    }
    let mut ranked = Vec::with_capacity(tokens.len());
    let mut counts = Vec::with_capacity(tokens.len());
    for tok in tokens {
        let c = json_token_rough_size(view, table_id, index_id, &tok, far)?;
        counts.push(c);
        ranked.push((c, tok));
    }
    ranked.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    Ok(GinContainsPlan {
        estimate: GinEstimate::Indexed(combine_and_estimates(&counts, rows, true)),
        ranked_tokens: ranked,
        prefetched_keys: None,
    })
}

/// Estimate the selectivity and lookup-equivalent cost of `col @> needle` using `kv_rough_size`.
pub fn gin_estimate_contains<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    needle: &serde_json::Value,
    table_rows: u64,
    far: usize,
) -> SqlResult<GinEstimate> {
    let mut rows = || Ok(table_rows);
    Ok(
        gin_estimate_contains_ranked(view, table_id, index_id, needle, &mut rows, false, far)?
            .estimate,
    )
}

fn tsquery_term_prefix(index_prefix: &[u8], term: &tsearch::Term) -> Vec<u8> {
    let mut prefix = [index_prefix, indexed_part(&term.word).as_bytes()].concat();
    if !term.prefix {
        prefix.push(0x00);
    }
    prefix
}

fn collect_tsquery_and_children<'a>(node: &'a tsearch::Node, out: &mut Vec<&'a tsearch::Node>) {
    match node {
        tsearch::Node::And(nodes) => {
            for n in nodes {
                collect_tsquery_and_children(n, out);
            }
        }
        tsearch::Node::Phrase(first, rest) => {
            collect_tsquery_and_children(first, out);
            for (_, n) in rest {
                collect_tsquery_and_children(n, out);
            }
        }
        other => out.push(other),
    }
}

fn tsquery_has_exact_postings(node: &tsearch::Node) -> bool {
    match node {
        tsearch::Node::Term(term) => term.weights == 0,
        tsearch::Node::And(nodes) | tsearch::Node::Or(nodes) => {
            nodes.iter().all(tsquery_has_exact_postings)
        }
        tsearch::Node::Not(_) | tsearch::Node::Phrase(_, _) => false,
    }
}

fn estimate_tsquery_node<V: KvView + ?Sized>(
    view: &V,
    index_prefix: &[u8],
    node: &tsearch::Node,
    table_rows: u64,
    far: usize,
    term_estimates: &mut Vec<TsQueryTermEstimate>,
) -> SqlResult<Option<GinCost>> {
    match node {
        tsearch::Node::Term(term) => {
            let prefix = tsquery_term_prefix(index_prefix, term);
            let end = next_prefix(&prefix);
            let size = view_rough_size(view, Some(&prefix), end.as_deref(), far)?;
            term_estimates.push((term.word.clone(), term.prefix, size));
            Ok(Some(GinCost {
                table_rows,
                est_rows: size.min(table_rows),
                cost: size,
                exact_postings: term.weights == 0,
            }))
        }
        tsearch::Node::Not(_) => Ok(None),
        tsearch::Node::And(_) | tsearch::Node::Phrase(_, _) => {
            let mut children = Vec::new();
            collect_tsquery_and_children(node, &mut children);
            let mut child_rows = Vec::new();
            let mut child_costs = Vec::new();
            for child in children {
                if let Some(c) = estimate_tsquery_node(
                    view,
                    index_prefix,
                    child,
                    table_rows,
                    far,
                    term_estimates,
                )? {
                    child_rows.push(c.est_rows);
                    child_costs.push(c.cost);
                }
            }
            if child_costs.is_empty() {
                return Ok(None);
            }
            let exact = tsquery_has_exact_postings(node);
            let combined = combine_and_estimates(&child_rows, table_rows, exact);
            let rarest_cost = child_costs.iter().copied().min().unwrap_or(0);
            if rarest_cost == 0 {
                return Ok(Some(GinCost {
                    table_rows,
                    est_rows: 0,
                    cost: 0,
                    exact_postings: exact,
                }));
            }
            let posting_work = if child_costs.len() > 1 {
                rarest_cost / 4
            } else {
                0
            };
            Ok(Some(GinCost {
                table_rows,
                est_rows: combined.est_rows,
                cost: combined.est_rows.saturating_add(posting_work),
                exact_postings: exact,
            }))
        }
        tsearch::Node::Or(nodes) => {
            let mut est_rows = 0u64;
            let mut cost = 0u64;
            let mut exact = true;
            for child in nodes {
                let Some(c) = estimate_tsquery_node(
                    view,
                    index_prefix,
                    child,
                    table_rows,
                    far,
                    term_estimates,
                )?
                else {
                    return Ok(None);
                };
                est_rows = est_rows.saturating_add(c.est_rows);
                cost = cost.saturating_add(c.cost);
                exact &= c.exact_postings;
            }
            Ok(Some(GinCost {
                table_rows,
                est_rows: est_rows.min(table_rows),
                cost,
                exact_postings: exact,
            }))
        }
    }
}

/// Estimate the selectivity and lookup-equivalent cost of `tsv @@ query` using `kv_rough_size`,
/// returning per-term estimates so execution does not re-probe `kv_rough_size`.
/// For a single rare exact term (`<= FEW_LOOKUPS`), pre-fetches the posting list directly so
/// execution does zero extra B-tree descents. When `allow_small_shortcut` is true and live
/// `table_rows` is below [`GIN_COST_MIN_TABLE_ROWS`], returns [`GinEstimate::SmallTable`].
#[allow(clippy::too_many_arguments)]
pub fn gin_estimate_tsquery_ranked<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    query: &TsQuery,
    table_rows: &mut dyn FnMut() -> SqlResult<u64>,
    allow_small_shortcut: bool,
    far: usize,
) -> SqlResult<GinTextPlan> {
    let Some(root) = query.root() else {
        return Ok(GinTextPlan {
            estimate: GinEstimate::Empty,
            term_estimates: Vec::new(),
            prefetched_keys: Some(Vec::new()),
        });
    };
    let index_prefix = gin_index_prefix(table_id, index_id);
    if let tsearch::Node::Term(term) = root {
        let prefix = tsquery_term_prefix(&index_prefix, term);
        if !term.prefix
            && !view.tracks_reads()
            && let Some(keys) =
                fetch_small_prefix(view, &prefix, crate::key_lookup::FEW_LOOKUPS as usize)?
        {
            let size = keys.len() as u64;
            let cost = GinCost {
                table_rows: size,
                est_rows: size,
                cost: size,
                exact_postings: term.weights == 0,
            };
            return Ok(GinTextPlan {
                estimate: GinEstimate::Indexed(cost),
                term_estimates: vec![(term.word.clone(), term.prefix, size)],
                prefetched_keys: Some(keys),
            });
        }
        if allow_small_shortcut && table_rows()? < GIN_COST_MIN_TABLE_ROWS {
            return Ok(GinTextPlan {
                estimate: GinEstimate::SmallTable,
                term_estimates: Vec::new(),
                prefetched_keys: None,
            });
        }
        let end = next_prefix(&prefix);
        let size = view_rough_size(view, Some(&prefix), end.as_deref(), far)?;
        let rows = if size <= crate::key_lookup::FEW_LOOKUPS {
            size
        } else {
            table_rows()?
        };
        let cost = GinCost {
            table_rows: rows,
            est_rows: size.min(rows),
            cost: size,
            exact_postings: term.weights == 0,
        };
        return Ok(GinTextPlan {
            estimate: GinEstimate::Indexed(cost),
            term_estimates: vec![(term.word.clone(), term.prefix, size)],
            prefetched_keys: None,
        });
    }
    let rows = table_rows()?;
    if allow_small_shortcut && rows < GIN_COST_MIN_TABLE_ROWS {
        return Ok(GinTextPlan {
            estimate: GinEstimate::SmallTable,
            term_estimates: Vec::new(),
            prefetched_keys: None,
        });
    }
    let mut term_estimates = Vec::new();
    let est =
        match estimate_tsquery_node(view, &index_prefix, root, rows, far, &mut term_estimates)? {
            Some(cost) => GinEstimate::Indexed(cost),
            None => GinEstimate::FullScan,
        };
    Ok(GinTextPlan {
        estimate: est,
        term_estimates,
        prefetched_keys: None,
    })
}

/// Estimate the selectivity and lookup-equivalent cost of `tsv @@ query` using `kv_rough_size`.
pub fn gin_estimate_tsquery<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    query: &TsQuery,
    table_rows: u64,
    far: usize,
) -> SqlResult<GinEstimate> {
    let mut rows = || Ok(table_rows);
    Ok(
        gin_estimate_tsquery_ranked(view, table_id, index_id, query, &mut rows, false, far)?
            .estimate,
    )
}

// ============================================================================
// Streaming sorted posting cursors
// ============================================================================

/// Walks one exact token prefix (`pref || row_key`) in ascending `row_key` order.
struct PrefixCursor {
    pref: Vec<u8>,
    end: Option<Vec<u8>>,
    buf: Vec<Vec<u8>>,
    pos: usize,
    last_raw_key: Vec<u8>,
    seek_page: usize,
    page_size: usize,
    started: bool,
    done: bool,
}

impl PrefixCursor {
    fn new(pref: Vec<u8>, seek_page: usize) -> Self {
        let end = next_prefix(&pref);
        let seek_page = seek_page.clamp(1, MAX_POSTING_PAGE);
        Self {
            pref,
            end,
            buf: Vec::new(),
            pos: 0,
            last_raw_key: Vec::new(),
            seek_page,
            page_size: seek_page,
            started: false,
            done: false,
        }
    }

    fn set_probe_mode(&mut self) {
        self.seek_page = 1;
        self.page_size = 1;
    }

    fn current(&self) -> Option<&[u8]> {
        self.buf.get(self.pos).map(Vec::as_slice)
    }

    fn refill<V: KvView + ?Sized>(
        &mut self,
        view: &V,
        mut start: Vec<u8>,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<&[u8]>> {
        loop {
            interrupt.check()?;
            let requested = self.page_size.clamp(1, MAX_POSTING_PAGE);
            let entries =
                view.kv_range_limit(Some(&start), self.end.as_deref(), Some(requested))?;
            self.started = true;
            self.done = entries.len() < requested;
            self.last_raw_key = entries.last().map(|(k, _)| k.clone()).unwrap_or_default();
            self.buf.clear();
            self.buf.reserve(entries.len());
            for (k, _) in entries {
                let rk = &k[self.pref.len()..];
                if !rk.is_empty() {
                    self.buf.push(rk.to_vec());
                }
            }
            self.pos = 0;
            if !self.buf.is_empty() || self.done {
                return Ok(self.current());
            }
            start = self.last_raw_key.clone();
            start.push(0x00);
        }
    }

    fn seek<V: KvView + ?Sized>(
        &mut self,
        target: &[u8],
        view: &V,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<&[u8]>> {
        if self.started {
            if self
                .buf
                .get(self.pos)
                .is_some_and(|cur| target <= cur.as_slice())
            {
                return Ok(self.current());
            }
            if self.pos < self.buf.len()
                && self
                    .buf
                    .last()
                    .is_some_and(|last| target <= last.as_slice())
            {
                match self.buf[self.pos..].binary_search_by(|k| k.as_slice().cmp(target)) {
                    Ok(off) | Err(off) => self.pos += off,
                }
                return Ok(self.current());
            }
            if self.done {
                self.pos = self.buf.len();
                return Ok(None);
            }
        }
        // Jumping past our buffered page: reset page size to `seek_page` so sparse probes don't
        // over-fetch unrelated keys.
        self.page_size = self.seek_page;
        let mut start = Vec::with_capacity(self.pref.len() + target.len());
        start.extend_from_slice(&self.pref);
        start.extend_from_slice(target);
        self.refill(view, start, interrupt)
    }

    fn advance<V: KvView + ?Sized>(
        &mut self,
        view: &V,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<&[u8]>> {
        if !self.started {
            return self.seek(&[], view, interrupt);
        }
        if self.pos + 1 < self.buf.len() {
            self.pos += 1;
            return Ok(self.current());
        }
        if self.done {
            self.pos = self.buf.len();
            return Ok(None);
        }
        self.page_size = self
            .page_size
            .saturating_mul(2)
            .clamp(MIN_SEQ_PAGE, MAX_POSTING_PAGE);
        let mut start = self.last_raw_key.clone();
        start.push(0x00);
        self.refill(view, start, interrupt)
    }
}

/// Prefix FTS term (`word:*`): keys are sorted by `(word, row_key)`, not `row_key`.
/// Can stream deduplicated pages directly when standalone, or lazily materialize into a sorted
/// deduplicated vector when combined inside `Union` / `Intersect`.
struct PrefixTermCursor {
    index_prefix_len: usize,
    prefix: Vec<u8>,
    end: Option<Vec<u8>>,
    next_start: Vec<u8>,
    done: bool,
    seen: HashSet<Vec<u8>>,
    pending: Vec<Vec<u8>>,
    pending_pos: usize,
    mem: MemoryReservation,
    /// Populated only when `seek`/`advance` in sorted `row_key` order is required.
    sorted: Option<(Vec<Vec<u8>>, usize)>,
}

impl PrefixTermCursor {
    fn new(index_prefix_len: usize, prefix: Vec<u8>) -> Self {
        let end = next_prefix(&prefix);
        let next_start = prefix.clone();
        Self {
            index_prefix_len,
            prefix,
            end,
            next_start,
            done: false,
            seen: HashSet::new(),
            pending: Vec::new(),
            pending_pos: 0,
            mem: MemoryReservation::new(),
            sorted: None,
        }
    }

    fn extract_row_key<'a>(&self, entry_key: &'a [u8]) -> Option<&'a [u8]> {
        let word = entry_key.get(self.index_prefix_len..)?;
        let end = word.iter().position(|b| *b == 0x00)?;
        let rk = &word[end + 1..];
        (!rk.is_empty()).then_some(rk)
    }

    /// Stream at most `max_keys` deduplicated `row_key`s in `(word, row_key)` order without
    /// scanning the whole prefix.
    fn next_batch_unsorted<V: KvView + ?Sized>(
        &mut self,
        view: &V,
        max_keys: usize,
        interrupt: &Interrupt,
        out: &mut Vec<Vec<u8>>,
    ) -> SqlResult<bool> {
        let start_len = out.len();
        while self.pending_pos < self.pending.len() && out.len() - start_len < max_keys {
            out.push(std::mem::take(&mut self.pending[self.pending_pos]));
            self.pending_pos += 1;
        }
        if self.pending_pos == self.pending.len() {
            self.pending.clear();
            self.pending_pos = 0;
        }
        while !self.done && out.len() - start_len < max_keys {
            interrupt.check()?;
            let remaining = max_keys - (out.len() - start_len);
            let want = remaining.clamp(MIN_SEQ_PAGE, MAX_POSTING_PAGE);
            let entries =
                view.kv_range_limit(Some(&self.next_start), self.end.as_deref(), Some(want))?;
            self.done = entries.len() < want;
            if let Some((last, _)) = entries.last() {
                self.next_start = last.clone();
                self.next_start.push(0x00);
            }
            for (k, _) in entries {
                interrupt.tick()?;
                if let Some(rk) = self.extract_row_key(&k)
                    && !self.seen.contains(rk)
                {
                    let owned = rk.to_vec();
                    self.mem.try_grow_with(|| owned.len() + 32)?;
                    self.seen.insert(owned.clone());
                    if out.len() - start_len < max_keys {
                        out.push(owned);
                    } else {
                        self.pending.push(owned);
                    }
                }
            }
        }
        Ok(!self.done || self.pending_pos < self.pending.len())
    }

    fn ensure_sorted<V: KvView + ?Sized>(
        &mut self,
        view: &V,
        interrupt: &Interrupt,
    ) -> SqlResult<()> {
        if self.sorted.is_some() {
            return Ok(());
        }
        let mut keys = Vec::new();
        let mut start = self.prefix.clone();
        loop {
            interrupt.check()?;
            let entries =
                view.kv_range_limit(Some(&start), self.end.as_deref(), Some(MAX_POSTING_PAGE))?;
            let is_done = entries.len() < MAX_POSTING_PAGE;
            if let Some((last, _)) = entries.last() {
                start = last.clone();
                start.push(0x00);
            }
            for (k, _) in entries {
                interrupt.tick()?;
                if let Some(rk) = self.extract_row_key(&k) {
                    self.mem.try_grow_with(|| rk.len() + 24)?;
                    keys.push(rk.to_vec());
                }
            }
            if is_done {
                break;
            }
        }
        keys.sort_unstable();
        keys.dedup();
        self.done = true;
        self.sorted = Some((keys, 0));
        Ok(())
    }

    fn current(&self) -> Option<&[u8]> {
        let (keys, pos) = self.sorted.as_ref()?;
        keys.get(*pos).map(Vec::as_slice)
    }

    fn seek<V: KvView + ?Sized>(
        &mut self,
        target: &[u8],
        view: &V,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<&[u8]>> {
        self.ensure_sorted(view, interrupt)?;
        let (keys, pos) = self.sorted.as_mut().expect("sorted initialized");
        if *pos < keys.len() {
            match keys[*pos..].binary_search_by(|k| k.as_slice().cmp(target)) {
                Ok(off) | Err(off) => *pos += off,
            }
        }
        Ok(self.current())
    }

    fn advance<V: KvView + ?Sized>(
        &mut self,
        view: &V,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<&[u8]>> {
        if self.sorted.is_none() {
            return self.seek(&[], view, interrupt);
        }
        let (keys, pos) = self.sorted.as_mut().expect("sorted initialized");
        if *pos < keys.len() {
            *pos += 1;
        }
        Ok(self.current())
    }
}

/// Sorted union of 2+ `PostingStream`s, deduplicating equal `row_key`s on the fly.
struct UnionStream {
    children: Vec<PostingStream>,
    cur: Option<Vec<u8>>,
    started: bool,
    done: bool,
}

impl UnionStream {
    fn new(children: Vec<PostingStream>) -> Self {
        Self {
            children,
            cur: None,
            started: false,
            done: false,
        }
    }

    fn set_probe_mode(&mut self) {
        for child in &mut self.children {
            child.set_probe_mode();
        }
    }

    fn current(&self) -> Option<&[u8]> {
        self.cur.as_deref()
    }

    fn refresh_min(&mut self) -> Option<&[u8]> {
        let mut min_idx: Option<usize> = None;
        for (i, child) in self.children.iter().enumerate() {
            if let Some(k) = child.current()
                && min_idx.is_none_or(|m| k < self.children[m].current().unwrap())
            {
                min_idx = Some(i);
            }
        }
        match min_idx {
            Some(i) => {
                self.cur = Some(self.children[i].current().unwrap().to_vec());
                self.cur.as_deref()
            }
            None => {
                self.done = true;
                self.cur = None;
                None
            }
        }
    }

    fn seek<V: KvView + ?Sized>(
        &mut self,
        target: &[u8],
        view: &V,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<&[u8]>> {
        if self.done {
            return Ok(None);
        }
        if self.started && self.cur.as_deref().is_some_and(|c| target <= c) {
            return Ok(self.cur.as_deref());
        }
        self.started = true;
        let mut i = 0;
        while i < self.children.len() {
            if self.children[i].seek(target, view, interrupt)?.is_none() {
                self.children.swap_remove(i);
            } else {
                i += 1;
            }
        }
        Ok(self.refresh_min())
    }

    fn advance<V: KvView + ?Sized>(
        &mut self,
        view: &V,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<&[u8]>> {
        if self.done {
            return Ok(None);
        }
        if !self.started {
            return self.seek(&[], view, interrupt);
        }
        let Some(prev) = self.cur.take() else {
            self.done = true;
            return Ok(None);
        };
        let mut i = 0;
        while i < self.children.len() {
            if self.children[i].current() == Some(prev.as_slice())
                && self.children[i].advance(view, interrupt)?.is_none()
            {
                self.children.swap_remove(i);
            } else {
                i += 1;
            }
        }
        Ok(self.refresh_min())
    }
}

/// Sorted leapfrog intersection of 2+ `PostingStream`s ordered rarest-first.
struct IntersectStream {
    children: Vec<PostingStream>,
    cur: Option<Vec<u8>>,
    started: bool,
    done: bool,
}

impl IntersectStream {
    fn new(children: Vec<PostingStream>) -> Self {
        Self {
            children,
            cur: None,
            started: false,
            done: false,
        }
    }

    fn set_probe_mode(&mut self) {
        for child in &mut self.children {
            child.set_probe_mode();
        }
    }

    fn current(&self) -> Option<&[u8]> {
        self.cur.as_deref()
    }

    fn align<V: KvView + ?Sized>(
        &mut self,
        mut target: Vec<u8>,
        mut matched: usize,
        view: &V,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<&[u8]>> {
        'outer: loop {
            for i in 0..self.children.len() {
                if i == matched {
                    continue;
                }
                interrupt.tick()?;
                let Some(k) = self.children[i].seek(&target, view, interrupt)? else {
                    self.done = true;
                    self.cur = None;
                    return Ok(None);
                };
                if k != target.as_slice() {
                    target.clear();
                    target.extend_from_slice(k);
                    matched = i;
                    continue 'outer;
                }
            }
            self.cur = Some(target);
            return Ok(self.cur.as_deref());
        }
    }

    fn seek<V: KvView + ?Sized>(
        &mut self,
        target: &[u8],
        view: &V,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<&[u8]>> {
        if self.done {
            return Ok(None);
        }
        if self.started && self.cur.as_deref().is_some_and(|c| target <= c) {
            return Ok(self.cur.as_deref());
        }
        self.started = true;
        let Some(first) = self.children[0].seek(target, view, interrupt)? else {
            self.done = true;
            self.cur = None;
            return Ok(None);
        };
        let target = first.to_vec();
        self.align(target, 0, view, interrupt)
    }

    fn advance<V: KvView + ?Sized>(
        &mut self,
        view: &V,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<&[u8]>> {
        if self.done {
            return Ok(None);
        }
        if !self.started {
            return self.seek(&[], view, interrupt);
        }
        let Some(next) = self.children[0].advance(view, interrupt)? else {
            self.done = true;
            self.cur = None;
            return Ok(None);
        };
        let target = next.to_vec();
        self.align(target, 0, view, interrupt)
    }
}

enum PostingStream {
    Empty,
    Prefix(PrefixCursor),
    PrefixTerm(PrefixTermCursor),
    Union(UnionStream),
    Intersect(IntersectStream),
}

impl PostingStream {
    fn set_probe_mode(&mut self) {
        match self {
            Self::Prefix(c) => c.set_probe_mode(),
            Self::Union(u) => u.set_probe_mode(),
            Self::Intersect(i) => i.set_probe_mode(),
            Self::Empty | Self::PrefixTerm(_) => {}
        }
    }

    fn current(&self) -> Option<&[u8]> {
        match self {
            Self::Empty => None,
            Self::Prefix(c) => c.current(),
            Self::PrefixTerm(c) => c.current(),
            Self::Union(u) => u.current(),
            Self::Intersect(i) => i.current(),
        }
    }

    fn seek<V: KvView + ?Sized>(
        &mut self,
        target: &[u8],
        view: &V,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<&[u8]>> {
        match self {
            Self::Empty => Ok(None),
            Self::Prefix(c) => c.seek(target, view, interrupt),
            Self::PrefixTerm(c) => c.seek(target, view, interrupt),
            Self::Union(u) => u.seek(target, view, interrupt),
            Self::Intersect(i) => i.seek(target, view, interrupt),
        }
    }

    fn advance<V: KvView + ?Sized>(
        &mut self,
        view: &V,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<&[u8]>> {
        match self {
            Self::Empty => Ok(None),
            Self::Prefix(c) => c.advance(view, interrupt),
            Self::PrefixTerm(c) => c.advance(view, interrupt),
            Self::Union(u) => u.advance(view, interrupt),
            Self::Intersect(i) => i.advance(view, interrupt),
        }
    }
}

fn json_token_stream(table_id: u32, index_id: u32, token: &str, seek_page: usize) -> PostingStream {
    let mut cursors: Vec<PostingStream> = stored_gin_tokens(token)
        .into_iter()
        .map(|tok| gin_token_prefix(table_id, index_id, &tok))
        .filter(|pref| pref.len() <= MAX_KEY_LEN)
        .map(|pref| PostingStream::Prefix(PrefixCursor::new(pref, seek_page)))
        .collect();
    match cursors.len() {
        0 => PostingStream::Empty,
        1 => cursors.pop().unwrap(),
        _ => PostingStream::Union(UnionStream::new(cursors)),
    }
}

fn stream_has_prefix_term(stream: &PostingStream) -> bool {
    match stream {
        PostingStream::PrefixTerm(_) => true,
        PostingStream::Union(u) => u.children.iter().any(stream_has_prefix_term),
        PostingStream::Intersect(i) => i.children.iter().any(stream_has_prefix_term),
        PostingStream::Empty | PostingStream::Prefix(_) => false,
    }
}

fn build_tsquery_stream<V: KvView + ?Sized>(
    view: &V,
    index_prefix: &[u8],
    node: &tsearch::Node,
    seek_page: usize,
    term_estimates: Option<&[TsQueryTermEstimate]>,
    need_est: bool,
) -> SqlResult<Option<(PostingStream, u64)>> {
    match node {
        tsearch::Node::Term(term) => {
            let prefix = tsquery_term_prefix(index_prefix, term);
            let est = if !need_est {
                0
            } else if let Some(cached) = term_estimates.and_then(|ests| {
                ests.iter()
                    .find(|(w, p, _)| *p == term.prefix && w == &term.word)
                    .map(|(_, _, e)| *e)
            }) {
                cached
            } else {
                let end = next_prefix(&prefix);
                view_rough_size(view, Some(&prefix), end.as_deref(), FEW_PENDING_WRITES)?
            };
            let stream = if term.prefix {
                PostingStream::PrefixTerm(PrefixTermCursor::new(index_prefix.len(), prefix))
            } else {
                PostingStream::Prefix(PrefixCursor::new(prefix, seek_page))
            };
            Ok(Some((stream, est)))
        }
        tsearch::Node::Not(_) => Ok(None),
        tsearch::Node::And(_) | tsearch::Node::Phrase(_, _) => {
            let mut raw_children = Vec::new();
            collect_tsquery_and_children(node, &mut raw_children);
            let child_need_est = raw_children.len() > 1;
            let mut exact_children: Vec<(PostingStream, u64)> = Vec::new();
            let mut prefix_children: Vec<(PostingStream, u64)> = Vec::new();
            for child in raw_children {
                if let Some((stream, est)) = build_tsquery_stream(
                    view,
                    index_prefix,
                    child,
                    seek_page,
                    term_estimates,
                    child_need_est,
                )? {
                    if stream_has_prefix_term(&stream) {
                        prefix_children.push((stream, est));
                    } else {
                        exact_children.push((stream, est));
                    }
                }
            }
            if exact_children.is_empty() && prefix_children.is_empty() {
                return Ok(None);
            }
            let min_exact = exact_children.iter().map(|(_, e)| *e).min();
            let mut children = exact_children;
            // Prefix terms (`word:*`), including those nested under `OR` such as
            // `(pay:* | timeout) & rareword`, require scanning all matching words to sort by
            // `row_key`. Drop any subtree containing a prefix term whenever a smaller exact
            // conjunct exists; the row's `WHERE` re-check still verifies the full `tsquery`.
            for (stream, est) in prefix_children {
                if min_exact.is_none_or(|me| est < me) {
                    children.push((stream, est));
                }
            }
            children.sort_by_key(|(_, est)| *est);
            let rarest = children[0].1;
            if children.len() == 1 {
                return Ok(Some(children.pop().unwrap()));
            }
            let probe_cutoff = rarest.saturating_mul(PROBE_RATIO).max(PROBE_MIN_SIZE);
            let mut streams = Vec::with_capacity(children.len());
            for (idx, (mut stream, est)) in children.into_iter().enumerate() {
                if idx > 0 && est > probe_cutoff {
                    stream.set_probe_mode();
                }
                streams.push(stream);
            }
            Ok(Some((
                PostingStream::Intersect(IntersectStream::new(streams)),
                rarest,
            )))
        }
        tsearch::Node::Or(nodes) => {
            let mut streams = Vec::with_capacity(nodes.len());
            let mut total = 0u64;
            for child in nodes {
                let Some((stream, est)) = build_tsquery_stream(
                    view,
                    index_prefix,
                    child,
                    seek_page,
                    term_estimates,
                    need_est,
                )?
                else {
                    return Ok(None);
                };
                streams.push(stream);
                total = total.saturating_add(est);
            }
            Ok(Some(match streams.len() {
                0 => (PostingStream::Empty, 0),
                1 => (streams.pop().unwrap(), total),
                _ => (PostingStream::Union(UnionStream::new(streams)), total),
            }))
        }
    }
}

/// Streaming cursor yielding candidate `row_key`s from a GIN JSONB or FTS index.
pub struct GinCursor {
    stream: PostingStream,
    started: bool,
    done: bool,
}

impl GinCursor {
    fn empty() -> Self {
        Self {
            stream: PostingStream::Empty,
            started: true,
            done: true,
        }
    }

    /// Build a streaming cursor from tokens already ranked rarest-first at plan time, avoiding
    /// repeated `kv_rough_size` probes at execution.
    pub fn for_contains_ranked(
        table_id: u32,
        index_id: u32,
        ranked: &[(u64, String)],
        page_hint: usize,
    ) -> Self {
        if ranked.is_empty() {
            return Self::empty();
        }
        if ranked.len() == 1 {
            let seek_page = page_hint.clamp(16, MAX_POSTING_PAGE);
            let stream = json_token_stream(table_id, index_id, &ranked[0].1, seek_page);
            return Self {
                stream,
                started: false,
                done: false,
            };
        }
        let rarest = ranked[0].0;
        let max_est = ranked.last().map_or(0, |(e, _)| *e);
        // When all token posting lists are small (e.g. a 1,000-row table), fetch each token in one
        // page so leapfrog intersection resolves in memory without extra B-tree refills.
        let seek_page = if max_est <= SMALL_INTERSECT_LIMIT {
            MAX_POSTING_PAGE
        } else {
            page_hint.clamp(64, MAX_POSTING_PAGE)
        };
        let probe_cutoff = rarest.saturating_mul(PROBE_RATIO).max(PROBE_MIN_SIZE);
        let mut streams = Vec::with_capacity(ranked.len());
        for (idx, (est, tok)) in ranked.iter().enumerate() {
            let mut stream = json_token_stream(table_id, index_id, tok, seek_page);
            if idx > 0 && *est > probe_cutoff {
                stream.set_probe_mode();
            }
            streams.push(stream);
        }
        Self {
            stream: PostingStream::Intersect(IntersectStream::new(streams)),
            started: false,
            done: false,
        }
    }

    /// Build a streaming cursor for `col @> needle`, ordering tokens rarest-first via
    /// `kv_rough_size`. Returns `Ok(None)` when GIN cannot narrow the scan.
    pub fn for_contains<V: KvView + ?Sized>(
        view: &V,
        table_id: u32,
        index_id: u32,
        needle: &serde_json::Value,
        page_hint: usize,
    ) -> SqlResult<Option<Self>> {
        let mut tokens = Vec::new();
        extract_gin_tokens(needle, "", &mut tokens);
        tokens.sort();
        tokens.dedup();
        // A bare scalar can also be an item of an array, which has another token.
        if tokens.is_empty() || json_number::is_scalar(needle) {
            return Ok(None);
        }
        if tokens.len() == 1 {
            let seek_page = page_hint.clamp(16, MAX_POSTING_PAGE);
            let stream = json_token_stream(table_id, index_id, &tokens[0], seek_page);
            return Ok(Some(Self {
                stream,
                started: false,
                done: false,
            }));
        }
        let mut ranked: Vec<(u64, String)> = Vec::with_capacity(tokens.len());
        for tok in tokens {
            let est = json_token_rough_size(view, table_id, index_id, &tok, FEW_PENDING_WRITES)?;
            ranked.push((est, tok));
        }
        ranked.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        Ok(Some(Self::for_contains_ranked(
            table_id, index_id, &ranked, page_hint,
        )))
    }

    /// Build a streaming cursor for `tsv @@ query`, optionally reusing per-term `kv_rough_size`
    /// estimates captured during planning.
    pub fn for_tsquery_with_estimates<V: KvView + ?Sized>(
        view: &V,
        table_id: u32,
        index_id: u32,
        query: &TsQuery,
        term_estimates: Option<&[TsQueryTermEstimate]>,
        page_hint: usize,
    ) -> SqlResult<Option<Self>> {
        let Some(root) = query.root() else {
            return Ok(Some(Self::empty()));
        };
        let index_prefix = gin_index_prefix(table_id, index_id);
        let seek_page = page_hint.clamp(16, MAX_POSTING_PAGE);
        let need_est = !matches!(root, tsearch::Node::Term(_));
        let Some((stream, _)) = build_tsquery_stream(
            view,
            &index_prefix,
            root,
            seek_page,
            term_estimates,
            need_est,
        )?
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            stream,
            started: false,
            done: false,
        }))
    }

    /// Build a streaming cursor for `tsv @@ query`, ordering conjuncts rarest-first via
    /// `kv_rough_size`. Returns `Ok(None)` when any row may match (e.g. `!term`).
    pub fn for_tsquery<V: KvView + ?Sized>(
        view: &V,
        table_id: u32,
        index_id: u32,
        query: &TsQuery,
        page_hint: usize,
    ) -> SqlResult<Option<Self>> {
        Self::for_tsquery_with_estimates(view, table_id, index_id, query, None, page_hint)
    }

    /// Append up to `max_keys` candidate `row_key`s to `out`.
    /// Returns `Ok(true)` if more keys may remain, `Ok(false)` when exhausted.
    ///
    /// For exact tokens/queries, keys are yielded in ascending `row_key` order. For a standalone
    /// FTS prefix term (`word:*`), keys are streamed deduplicated without materializing the full
    /// posting list.
    pub fn next_batch<V: KvView + ?Sized>(
        &mut self,
        view: &V,
        max_keys: usize,
        interrupt: &Interrupt,
        out: &mut Vec<Vec<u8>>,
    ) -> SqlResult<bool> {
        if self.done || max_keys == 0 {
            return Ok(!self.done);
        }
        if let PostingStream::PrefixTerm(cursor) = &mut self.stream {
            let has_more = cursor.next_batch_unsorted(view, max_keys, interrupt, out)?;
            self.done = !has_more;
            return Ok(has_more);
        }
        let start_len = out.len();
        while out.len() - start_len < max_keys {
            interrupt.tick()?;
            let next = if !self.started {
                self.started = true;
                self.stream.seek(&[], view, interrupt)?
            } else {
                self.stream.advance(view, interrupt)?
            };
            match next {
                Some(k) => out.push(k.to_vec()),
                None => {
                    self.done = true;
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Collect all remaining candidate `row_key`s in ascending `row_key` order.
    pub fn collect_all<V: KvView + ?Sized>(
        mut self,
        view: &V,
        interrupt: &Interrupt,
    ) -> SqlResult<Vec<Vec<u8>>> {
        let mut out = Vec::new();
        let mut mem = MemoryReservation::new();
        // Fast path for a single exact token prefix: stream directly into `out` without a second
        // `Vec<Vec<u8>>` copy per posting.
        if !self.started
            && let PostingStream::Prefix(c) = self.stream
        {
            let pref_len = c.pref.len();
            let mut start = c.pref;
            loop {
                interrupt.check()?;
                let entries =
                    view.kv_range_limit(Some(&start), c.end.as_deref(), Some(MAX_POSTING_PAGE))?;
                let is_done = entries.len() < MAX_POSTING_PAGE;
                let next_start = if !is_done {
                    entries.last().map(|(k, _)| {
                        let mut s = k.clone();
                        s.push(0x00);
                        s
                    })
                } else {
                    None
                };
                let mut page_bytes = 0usize;
                out.reserve(entries.len());
                for (k, _) in entries {
                    interrupt.tick()?;
                    let rk = &k[pref_len..];
                    if !rk.is_empty() {
                        page_bytes += rk.len() + 24;
                        out.push(rk.to_vec());
                    }
                }
                if page_bytes > 0 {
                    mem.try_grow_with(|| page_bytes)?;
                }
                if is_done {
                    return Ok(out);
                }
                start = next_start.expect("non-empty full page");
            }
        }
        loop {
            interrupt.tick()?;
            let next = if !self.started {
                self.started = true;
                self.stream.seek(&[], view, interrupt)?
            } else {
                self.stream.advance(view, interrupt)?
            };
            match next {
                Some(k) => {
                    mem.try_grow_with(|| k.len() + 24)?;
                    out.push(k.to_vec());
                }
                None => return Ok(out),
            }
        }
    }
}

/// Scan all postings for one JSONB token via `kv_scan_prefix`, returning sorted deduplicated
/// `row_key`s without `HashSet` hashing or cursor state (used on small tables `< 2,000` rows).
fn scan_small_json_token<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    token: &str,
    interrupt: &Interrupt,
    mem: &mut MemoryReservation,
) -> SqlResult<Vec<Vec<u8>>> {
    let forms = stored_gin_tokens(token);
    let mut out = Vec::new();
    let mut non_empty_forms = 0usize;
    for tok in forms {
        let pref = gin_token_prefix(table_id, index_id, &tok);
        if pref.len() > MAX_KEY_LEN {
            continue;
        }
        let entries = view.kv_scan_prefix(&pref)?;
        if entries.is_empty() {
            continue;
        }
        non_empty_forms += 1;
        let pref_len = pref.len();
        out.reserve(entries.len());
        let mut batch_bytes = 0usize;
        for (k, _) in entries {
            interrupt.tick()?;
            let rk = &k[pref_len..];
            if !rk.is_empty() {
                batch_bytes += rk.len() + 24;
                out.push(rk.to_vec());
            }
        }
        if batch_bytes > 0 {
            mem.try_grow_with(|| batch_bytes)?;
        }
    }
    if non_empty_forms > 1 {
        out.sort_unstable();
        out.dedup();
    }
    Ok(out)
}

/// Two-pointer intersection of two sorted deduplicated `row_key` slices.
fn intersect_sorted_keys(mut a: Vec<Vec<u8>>, b: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut out = Vec::with_capacity(a.len().min(b.len()));
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].as_slice().cmp(b[j].as_slice()) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                out.push(std::mem::take(&mut a[i]));
                i += 1;
                j += 1;
            }
        }
    }
    out
}

/// Direct non-streaming GIN JSONB lookup on small tables using tokens already extracted at plan
/// time: one `kv_scan_prefix` per stored form and linear sorted merge intersection.
pub fn gin_search_contains_small_tokens<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    tokens: &[(u64, String)],
    interrupt: &Interrupt,
) -> SqlResult<Vec<Vec<u8>>> {
    let mut acc_mem: Option<MemoryReservation> = None;
    let mut acc: Option<Vec<Vec<u8>>> = None;
    for (_, tok) in tokens {
        let mut tok_mem = MemoryReservation::new();
        let keys = scan_small_json_token(view, table_id, index_id, tok, interrupt, &mut tok_mem)?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        acc = Some(match acc {
            None => {
                acc_mem = Some(tok_mem);
                keys
            }
            Some(prev) => intersect_sorted_keys(prev, &keys),
        });
        if acc.as_ref().is_some_and(Vec::is_empty) {
            return Ok(Vec::new());
        }
    }
    drop(acc_mem);
    Ok(acc.unwrap_or_default())
}

/// Direct non-streaming GIN JSONB lookup when tokens were not pre-extracted at plan time (e.g.
/// small-table or unbound-parameter fallback).
pub fn gin_search_contains_small_with_interrupt<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    needle: &serde_json::Value,
    interrupt: &Interrupt,
) -> SqlResult<Option<Vec<Vec<u8>>>> {
    let mut tokens = Vec::new();
    extract_gin_tokens(needle, "", &mut tokens);
    tokens.sort();
    tokens.dedup();
    if tokens.is_empty() || json_number::is_scalar(needle) {
        return Ok(None);
    }
    let pairs: Vec<(u64, String)> = tokens.into_iter().map(|t| (0, t)).collect();
    gin_search_contains_small_tokens(view, table_id, index_id, &pairs, interrupt).map(Some)
}

/// Accelerated GIN index lookup for `meta @> needle` using tokens already ranked rarest-first at
/// plan time (zero duplicate `kv_rough_size` probes).
pub fn gin_search_contains_ranked_with_interrupt<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    ranked: &[(u64, String)],
    interrupt: &Interrupt,
) -> SqlResult<Vec<Vec<u8>>> {
    GinCursor::for_contains_ranked(table_id, index_id, ranked, MAX_POSTING_PAGE)
        .collect_all(view, interrupt)
}

/// Accelerated GIN index lookup for `meta @> needle` using sorted posting-list intersection
/// (rarest token first, no full `HashSet`).
pub fn gin_search_contains_with_interrupt<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    needle: &serde_json::Value,
    interrupt: &Interrupt,
) -> SqlResult<Option<Vec<Vec<u8>>>> {
    let Some(cursor) = GinCursor::for_contains(view, table_id, index_id, needle, MAX_POSTING_PAGE)?
    else {
        return Ok(None);
    };
    cursor.collect_all(view, interrupt).map(Some)
}

/// Keys of all rows that may match a text search query, reusing per-term estimates captured at
/// plan time.
pub fn gin_search_tsquery_with_estimates_with_interrupt<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    query: &TsQuery,
    term_estimates: Option<&[TsQueryTermEstimate]>,
    interrupt: &Interrupt,
) -> SqlResult<Option<Vec<Vec<u8>>>> {
    let Some(cursor) = GinCursor::for_tsquery_with_estimates(
        view,
        table_id,
        index_id,
        query,
        term_estimates,
        MAX_POSTING_PAGE,
    )?
    else {
        return Ok(None);
    };
    cursor.collect_all(view, interrupt).map(Some)
}

/// Keys of all rows that may match a text search query, in ascending `row_key` order, using
/// sorted posting cursors (no full `BTreeSet` for exact terms).
pub fn gin_search_tsquery_with_interrupt<V: KvView + ?Sized>(
    view: &V,
    table_id: u32,
    index_id: u32,
    query: &TsQuery,
    interrupt: &Interrupt,
) -> SqlResult<Option<Vec<Vec<u8>>>> {
    gin_search_tsquery_with_estimates_with_interrupt(
        view, table_id, index_id, query, None, interrupt,
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kvist_store::{KvistStore, ReadSnapshot, SimClock, SimIo, StoreConfig};

    use crate::Session;
    use crate::ast::{SetExpr, Statement};
    use crate::catalog::{KvView, load_table};
    use crate::error::{SqlError, SqlResult};
    use crate::eval::RowEnv;
    use crate::interrupt::Interrupt;
    use crate::parser::parse_one;
    use crate::planner::{Planning, plan_table_scan};

    struct RoughOffloadView<'a>(&'a ReadSnapshot);

    impl KvView for RoughOffloadView<'_> {
        fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
            self.0.kv_get(key)
        }
        fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
            self.0.kv_scan_prefix(prefix)
        }
        fn kv_range(
            &self,
            start: Option<&[u8]>,
            end: Option<&[u8]>,
        ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
            self.0.kv_range(start, end)
        }
        fn kv_rough_size(&self, _: Option<&[u8]>, _: Option<&[u8]>) -> SqlResult<u64> {
            Err(SqlError::needs_offload())
        }
    }

    #[test]
    fn plan_table_scan_propagates_needs_offload_from_gin_rough_size() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SimClock::new(1_700_000_000_000)),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, payload JSONB, tsv TSVECTOR);
             INSERT INTO t VALUES (1, '{\"a\":1}', to_tsvector('english', 'hello world'));
             CREATE INDEX idx_j ON t USING gin (payload);
             CREATE INDEX idx_t ON t USING gin (tsv);",
        )
        .unwrap();
        let snap = store.read_branch("main").unwrap();
        let tbl = load_table(&snap, "t").unwrap().unwrap();
        let view = RoughOffloadView(&snap);
        let interrupt = Interrupt::default();
        let env = RowEnv::empty(&[], "main");
        let planning = Planning {
            view: &view,
            env: &env,
            interrupt: &interrupt,
            max_lookup_cost: u64::MAX,
            known_rows: &[],
            stats: None,
        };
        for sql in [
            "SELECT id FROM t WHERE payload @> '{\"a\":1,\"b\":2}' LIMIT 5",
            "SELECT id FROM t WHERE tsv @@ to_tsquery('english', 'hello & world') LIMIT 5",
        ] {
            let Statement::Query(q) = parse_one(sql).unwrap() else {
                panic!("expected query");
            };
            let SetExpr::Select(sel) = q.body else {
                panic!("expected select");
            };
            let err = plan_table_scan(
                &planning,
                &tbl,
                None,
                sel.where_clause.as_ref(),
                &[],
                Some(5),
            )
            .unwrap_err();
            assert!(
                err.is_needs_offload(),
                "expected NeedsOffload for `{sql}`, got {err:?}"
            );
        }
    }
}
