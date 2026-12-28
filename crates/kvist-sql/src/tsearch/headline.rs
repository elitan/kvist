//! `ts_headline`: extract and highlight query-matching snippets from a document.

use std::collections::HashSet;

use super::query::{Node, Term, TsQuery};
use super::{Config, MAX_LEXEME_LEN, lower_case, stem, tokenize};
use crate::error::{SqlError, SqlResult};

/// Parsed options for `ts_headline(..., options)`.
#[derive(Debug, Clone)]
pub struct HeadlineOptions {
    pub start_sel: String,
    pub stop_sel: String,
    pub max_words: usize,
    pub min_words: usize,
    pub short_word: usize,
    pub highlight_all: bool,
    pub max_fragments: usize,
    pub fragment_delimiter: String,
}

impl Default for HeadlineOptions {
    fn default() -> Self {
        Self {
            start_sel: "<b>".into(),
            stop_sel: "</b>".into(),
            max_words: 35,
            min_words: 15,
            short_word: 3,
            highlight_all: false,
            max_fragments: 0,
            fragment_delimiter: " ... ".into(),
        }
    }
}

impl HeadlineOptions {
    pub fn parse(raw: &str) -> SqlResult<Self> {
        let mut opts = Self::default();
        for pair in split_options(raw) {
            let trimmed = pair.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Some((k, v)) = trimmed.split_once('=') else {
                return Err(SqlError::Pg {
                    code: "22023",
                    message: format!("syntax error in ts_headline options near \"{trimmed}\""),
                });
            };
            let key = k.trim().to_ascii_lowercase();
            let val = unquote_option(v.trim());
            match key.as_str() {
                "startsel" => opts.start_sel = val,
                "stopsel" => opts.stop_sel = val,
                "fragmentdelimiter" => opts.fragment_delimiter = val,
                "maxwords" => opts.max_words = parse_nonneg(&key, &val)?,
                "minwords" => opts.min_words = parse_nonneg(&key, &val)?,
                "shortword" => opts.short_word = parse_nonneg(&key, &val)?,
                "maxfragments" => opts.max_fragments = parse_nonneg(&key, &val)?,
                "highlightall" => opts.highlight_all = parse_bool(&val)?,
                _ => {
                    // PostgreSQL ignores unknown options in ts_headline.
                }
            }
        }
        if opts.min_words == 0 {
            return Err(SqlError::Pg {
                code: "22023",
                message: "MinWords should be positive".into(),
            });
        }
        if opts.min_words >= opts.max_words {
            return Err(SqlError::Pg {
                code: "22023",
                message: "MinWords should be less than MaxWords".into(),
            });
        }
        Ok(opts)
    }
}

fn split_options(raw: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut quote: Option<char> = None;
    let mut prev_escape = false;
    for (idx, ch) in raw.char_indices() {
        if prev_escape {
            prev_escape = false;
            continue;
        }
        if ch == '\\' && quote.is_some() {
            prev_escape = true;
            continue;
        }
        match quote {
            Some(q) if ch == q => quote = None,
            None if ch == '\'' || ch == '"' => quote = Some(ch),
            None if ch == ',' => {
                parts.push(&raw[start..idx]);
                start = idx + 1;
            }
            _ => {}
        }
    }
    parts.push(&raw[start..]);
    parts
}

fn unquote_option(raw: &str) -> String {
    if raw.len() >= 2
        && ((raw.starts_with('"') && raw.ends_with('"'))
            || (raw.starts_with('\'') && raw.ends_with('\'')))
    {
        let q = raw.as_bytes()[0] as char;
        let inner = &raw[1..raw.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '\\'
                && let Some(next) = chars.next()
            {
                out.push(next);
            } else if c == q && chars.peek() == Some(&q) {
                chars.next();
                out.push(q);
            } else {
                out.push(c);
            }
        }
        out
    } else {
        raw.to_string()
    }
}

fn parse_nonneg(key: &str, val: &str) -> SqlResult<usize> {
    val.parse::<i64>()
        .ok()
        .and_then(|n| usize::try_from(n).ok())
        .ok_or_else(|| SqlError::Pg {
            code: "22023",
            message: format!("invalid value \"{val}\" for parameter \"{key}\""),
        })
}

fn parse_bool(val: &str) -> SqlResult<bool> {
    match val.to_ascii_lowercase().as_str() {
        "true" | "t" | "1" | "yes" | "y" | "on" => Ok(true),
        "false" | "f" | "0" | "no" | "n" | "off" => Ok(false),
        _ => Err(SqlError::Pg {
            code: "22023",
            message: format!("invalid boolean value \"{val}\" for HighlightAll"),
        }),
    }
}

/// Collects positive (non-negated) terms from a `TsQuery`.
fn collect_positive_terms<'a>(node: &'a Node, out: &mut Vec<&'a Term>) {
    match node {
        Node::Term(term) => out.push(term),
        Node::Not(_) => {}
        Node::And(nodes) | Node::Or(nodes) => {
            for n in nodes {
                collect_positive_terms(n, out);
            }
        }
        Node::Phrase(first, rest) => {
            collect_positive_terms(first, out);
            for (_, n) in rest {
                collect_positive_terms(n, out);
            }
        }
    }
}

fn normalize_token(config: Config, text: &str, is_word: bool) -> Option<String> {
    let word = lower_case(text);
    if text.len().max(word.len()) >= MAX_LEXEME_LEN {
        return None;
    }
    if config == Config::Simple || !is_word {
        Some(word)
    } else if stem::is_english_stop_word(&word) {
        None
    } else if word.len() > 1000 {
        Some(word)
    } else {
        Some(stem::stem_english(&word))
    }
}

fn matching_terms(lexeme: Option<&str>, terms: &[&Term]) -> Vec<usize> {
    let Some(lexeme) = lexeme else {
        return Vec::new();
    };
    let mut matched = Vec::new();
    for (idx, term) in terms.iter().enumerate() {
        let is_match = if term.prefix {
            lexeme.starts_with(&term.word)
        } else {
            lexeme == term.word
        };
        if is_match {
            matched.push(idx);
        }
    }
    matched
}

struct WordSpan {
    start: usize,
    end: usize,
    char_len: usize,
    matched_terms: Vec<usize>,
}

impl WordSpan {
    fn is_match(&self) -> bool {
        !self.matched_terms.is_empty()
    }
}

/// Builds non-overlapping surface word spans from the tokenizer output.
fn build_word_spans(config: Config, text: &str, terms: &[&Term]) -> Vec<WordSpan> {
    let raw_tokens = tokenize::tokenize(text);
    let mut spans = Vec::with_capacity(raw_tokens.len());
    let mut i = 0;
    while i < raw_tokens.len() {
        let tok = &raw_tokens[i];
        let lexeme = normalize_token(config, &tok.text, tok.is_word);
        let matched = matching_terms(lexeme.as_deref(), terms);

        // `tokenize` emits hyphenated compounds followed immediately by their sub-parts inside
        // `[tok.start, tok.end)`. Keep the compound span if it matches, otherwise keep its parts.
        let mut next = i + 1;
        while next < raw_tokens.len() && raw_tokens[next].end <= tok.end {
            next += 1;
        }
        let has_parts = next > i + 1;
        if has_parts && matched.is_empty() {
            for part in &raw_tokens[i + 1..next] {
                let p_lex = normalize_token(config, &part.text, part.is_word);
                let p_matched = matching_terms(p_lex.as_deref(), terms);
                spans.push(WordSpan {
                    start: part.start,
                    end: part.end,
                    char_len: part.end - part.start,
                    matched_terms: p_matched,
                });
            }
        } else {
            spans.push(WordSpan {
                start: tok.start,
                end: tok.end,
                char_len: tok.end - tok.start,
                matched_terms: matched,
            });
        }
        i = next;
    }
    spans
}

/// `ts_headline(config, document, query, options)`.
pub fn headline(
    config: Config,
    document: &str,
    query: &TsQuery,
    options: &HeadlineOptions,
) -> String {
    let chars: Vec<char> = document.chars().collect();
    let mut terms = Vec::new();
    if let Some(root) = query.root() {
        collect_positive_terms(root, &mut terms);
    }
    let words = build_word_spans(config, document, &terms);
    if words.is_empty() {
        return document.to_string();
    }

    if options.highlight_all {
        return render_range(&chars, &words, 0, chars.len(), 0..words.len(), options);
    }

    if options.max_fragments > 0 {
        return render_fragments(&chars, &words, options);
    }

    let (start_idx, end_idx) = select_best_window(&words, 0, words.len(), options);
    let char_start = words[start_idx].start;
    let char_end = words[end_idx].end;
    render_range(
        &chars,
        &words,
        char_start,
        char_end,
        start_idx..=end_idx,
        options,
    )
}

fn select_best_window(
    words: &[WordSpan],
    range_start: usize,
    range_end: usize,
    options: &HeadlineOptions,
) -> (usize, usize) {
    let slice = &words[range_start..range_end];
    let matched_positions: Vec<usize> = slice
        .iter()
        .enumerate()
        .filter_map(|(i, w)| w.is_match().then_some(i))
        .collect();

    if matched_positions.is_empty() {
        let len = slice.len().min(options.min_words);
        let end = trim_trailing_short(slice, 0, len.saturating_sub(1), options.short_word);
        return (range_start, range_start + end);
    }

    // Find the best cover within `max_words`:
    // maximize distinct matched terms, then total matched words, then minimize span length.
    let mut best: Option<(usize, usize, usize, usize, usize)> = None;
    for (mi, &start) in matched_positions.iter().enumerate() {
        let mut distinct = HashSet::new();
        let mut hits = 0usize;
        for &end in &matched_positions[mi..] {
            let span_len = end - start + 1;
            if span_len > options.max_words {
                break;
            }
            for &tid in &slice[end].matched_terms {
                distinct.insert(tid);
            }
            hits += 1;
            let cand = (distinct.len(), hits, usize::MAX - span_len, start, end);
            if best.is_none_or(|b| (cand.0, cand.1, cand.2) > (b.0, b.1, b.2)) {
                best = Some(cand);
            }
        }
    }

    let (mut start, mut end) = match best {
        Some((_, _, _, s, e)) => (s, e),
        None => (matched_positions[0], matched_positions[0]),
    };

    // Expand window with surrounding context words up to `max_words` (aiming for at least `min_words`).
    let target = options.min_words.min(slice.len());
    while end - start + 1 < target {
        let can_left = start > 0;
        let can_right = end + 1 < slice.len();
        if !can_left && !can_right {
            break;
        }
        if can_left && end - start + 1 < target {
            start -= 1;
        }
        if can_right && end - start + 1 < target {
            end += 1;
        }
    }

    // If the entire document fits within `max_words`, include remaining context words (PG behavior).
    if slice.len() <= options.max_words {
        start = 0;
        end = slice.len() - 1;
    } else {
        // Trim leading/trailing short words unless they are matched or would shrink below `min_words`.
        while start < end
            && !slice[start].is_match()
            && slice[start].char_len <= options.short_word
            && end - start + 1 > options.min_words
        {
            start += 1;
        }
        while end > start
            && !slice[end].is_match()
            && slice[end].char_len <= options.short_word
            && end - start + 1 > options.min_words
        {
            end -= 1;
        }
    }

    (range_start + start, range_start + end)
}

fn trim_trailing_short(
    words: &[WordSpan],
    start: usize,
    mut end: usize,
    short_word: usize,
) -> usize {
    while end > start && !words[end].is_match() && words[end].char_len <= short_word {
        end -= 1;
    }
    end
}

fn render_fragments(chars: &[char], words: &[WordSpan], options: &HeadlineOptions) -> String {
    let mut fragments: Vec<(usize, usize)> = Vec::new();
    let mut cursor = 0;
    while fragments.len() < options.max_fragments && cursor < words.len() {
        let Some(rel_match) = words[cursor..].iter().position(WordSpan::is_match) else {
            break;
        };
        let match_idx = cursor + rel_match;
        let half = options.min_words / 2;
        let mut start = match_idx.saturating_sub(half).max(cursor);
        let mut end = (start + options.max_words - 1).min(words.len() - 1);
        // Shrink end to last match within the window + trailing context up to `min_words`..=`max_words`.
        let last_match = (start..=end)
            .rev()
            .find(|&i| words[i].is_match())
            .unwrap_or(match_idx);
        let desired_end = (last_match + half)
            .max(start + options.min_words - 1)
            .min(start + options.max_words - 1)
            .min(words.len() - 1);
        end = desired_end;
        while start < end
            && !words[start].is_match()
            && words[start].char_len <= options.short_word
            && end - start + 1 > options.min_words
        {
            start += 1;
        }
        while end > start
            && !words[end].is_match()
            && words[end].char_len <= options.short_word
            && end - start + 1 > options.min_words
        {
            end -= 1;
        }
        fragments.push((start, end));
        cursor = end + 1;
    }

    if fragments.is_empty() {
        let (s, e) = select_best_window(words, 0, words.len(), options);
        return render_range(chars, words, words[s].start, words[e].end, s..=e, options);
    }

    let rendered: Vec<String> = fragments
        .into_iter()
        .map(|(s, e)| render_range(chars, words, words[s].start, words[e].end, s..=e, options))
        .collect();
    rendered.join(&options.fragment_delimiter)
}

fn render_range(
    chars: &[char],
    words: &[WordSpan],
    char_start: usize,
    char_end: usize,
    word_indices: impl IntoIterator<Item = usize>,
    options: &HeadlineOptions,
) -> String {
    let mut out = String::new();
    let mut pos = char_start;
    for idx in word_indices {
        let w = &words[idx];
        if w.start < pos || w.end > char_end {
            continue;
        }
        if w.start > pos {
            out.extend(&chars[pos..w.start]);
        }
        if w.is_match() {
            out.push_str(&options.start_sel);
            out.extend(&chars[w.start..w.end]);
            out.push_str(&options.stop_sel);
        } else {
            out.extend(&chars[w.start..w.end]);
        }
        pos = w.end;
    }
    if pos < char_end {
        out.extend(&chars[pos..char_end]);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basic_headline_and_options() {
        let q = TsQuery::from_operators(Config::English, "one").unwrap();
        let res = headline(Config::English, "one two", &q, &HeadlineOptions::default());
        assert_eq!(res, "<b>one</b> two");

        let q2 = TsQuery::from_operators(Config::English, "jumping & fox").unwrap();
        let res2 = headline(
            Config::English,
            "The quick brown fox jumps over the lazy dog",
            &q2,
            &HeadlineOptions::default(),
        );
        assert_eq!(
            res2,
            "The quick brown <b>fox</b> <b>jumps</b> over the lazy dog"
        );

        let opts =
            HeadlineOptions::parse("StartSel=<mark>, StopSel=</mark>, HighlightAll=true").unwrap();
        let res3 = headline(Config::English, "The quick brown fox", &q2, &opts);
        assert_eq!(res3, "The quick brown <mark>fox</mark>");
    }

    #[test]
    fn long_document_extracts_matching_window() {
        let doc = "alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu nu xi omicron \
                   pi rho sigma tau upsilon phi chi psi omega discourse search engine rocks";
        let q = TsQuery::from_operators(Config::English, "discourse & search").unwrap();
        let opts = HeadlineOptions::parse("MinWords=4, MaxWords=8").unwrap();
        let res = headline(Config::English, doc, &q, &opts);
        assert!(res.contains("<b>discourse</b>"), "{res}");
        assert!(res.contains("<b>search</b>"), "{res}");
        assert!(!res.contains("alpha"), "{res}");
    }
}
