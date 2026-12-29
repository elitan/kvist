//! Zero-copy UTF-8 `LIKE` / `ILIKE` matching and pre-compiled constant patterns.

use memchr::memmem;

use crate::error::{SqlError, SqlResult};
use crate::interrupt::count_work;

/// Byte length of the UTF-8 character starting with `first_byte`.
#[inline]
fn utf8_char_len(first_byte: u8) -> usize {
    if first_byte < 0x80 {
        1
    } else if first_byte < 0xE0 {
        2
    } else if first_byte < 0xF0 {
        3
    } else {
        4
    }
}

/// Step forward `n` UTF-8 characters from `pos` within `bytes[..end]`.
#[inline]
fn advance_chars(bytes: &[u8], mut pos: usize, end: usize, n: usize) -> Option<usize> {
    for _ in 0..n {
        if pos >= end {
            return None;
        }
        pos += utf8_char_len(bytes[pos]);
    }
    (pos <= end).then_some(pos)
}

/// Step backward `n` UTF-8 characters from `pos` without going before `min_pos`.
#[inline]
fn retreat_chars(bytes: &[u8], min_pos: usize, mut pos: usize, n: usize) -> Option<usize> {
    for _ in 0..n {
        if pos <= min_pos {
            return None;
        }
        pos -= 1;
        while pos > min_pos && (bytes[pos] & 0xC0) == 0x80 {
            pos -= 1;
        }
    }
    Some(pos)
}

fn trailing_escape_error() -> SqlError {
    SqlError::Pg {
        code: "22025",
        message: "LIKE pattern must not end with escape character".into(),
    }
}

/// SQL `LIKE` / `ILIKE` pattern matching (`%` = 0+ chars, `_` = 1 char, `\` = escape).
pub fn sql_like(text: &str, pattern: &str, case_insensitive: bool) -> SqlResult<bool> {
    if (text.len() > 2048 || pattern.len() > 128) && kvist_store::is_inline_attempt() {
        return Err(SqlError::needs_offload());
    }
    if text.len() >= 1024
        && pattern.len() >= 16
        && let Some(compiled) = LikePattern::compile(pattern, case_insensitive)
    {
        count_work(text.len())?;
        return Ok(compiled.is_match(text));
    }
    if !case_insensitive {
        like_bytes(text.as_bytes(), pattern.as_bytes())
    } else if text.is_ascii() && pattern.is_ascii() {
        like_ascii_ci(text.as_bytes(), pattern.as_bytes())
    } else {
        let t = text.to_lowercase();
        let p = pattern.to_lowercase();
        like_bytes(t.as_bytes(), p.as_bytes())
    }
}

/// Turn a `LIKE` pattern with its own escape character into one that uses `\`.
pub(crate) fn like_escape(pattern: &str, escape: &str) -> SqlResult<String> {
    let mut chars = escape.chars();
    let escape = chars.next();
    if chars.next().is_some() {
        return Err(SqlError::Pg {
            code: "22019",
            message: "invalid escape string".into(),
        });
    }
    let mut out = String::with_capacity(pattern.len());
    let mut escaped = false;
    for c in pattern.chars() {
        if !escaped && Some(c) == escape {
            escaped = true;
            continue;
        }
        if escaped || c == '\\' {
            out.push('\\');
        }
        out.push(c);
        escaped = false;
    }
    if escaped {
        out.push('\\');
    }
    Ok(out)
}

/// Case-sensitive `LIKE` directly on UTF-8 bytes without allocating.
fn like_bytes(t: &[u8], p: &[u8]) -> SqlResult<bool> {
    let (mut ti, mut pi) = (0usize, 0usize);
    let mut star_pi = usize::MAX;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() {
            let pb = p[pi];
            if pb == b'%' {
                while pi < p.len() && p[pi] == b'%' {
                    pi += 1;
                }
                if pi == p.len() {
                    return Ok(true);
                }
                star_pi = pi;
                star_ti = ti;
                continue;
            }
            if pb == b'\\' {
                let next_pi = pi + 1;
                if next_pi >= p.len() {
                    return Err(trailing_escape_error());
                }
                let plen = utf8_char_len(p[next_pi]);
                if ti + plen <= t.len() && t[ti..ti + plen] == p[next_pi..next_pi + plen] {
                    ti += plen;
                    pi = next_pi + plen;
                    continue;
                }
            } else if pb == b'_' {
                ti += utf8_char_len(t[ti]);
                pi += 1;
                continue;
            } else if pb < 0x80 {
                if t[ti] == pb {
                    ti += 1;
                    pi += 1;
                    continue;
                }
            } else {
                let plen = utf8_char_len(pb);
                if ti + plen <= t.len() && t[ti..ti + plen] == p[pi..pi + plen] {
                    ti += plen;
                    pi += plen;
                    continue;
                }
            }
        }
        if star_pi != usize::MAX {
            count_work(ti.saturating_sub(star_ti).max(1))?;
            star_ti += utf8_char_len(t[star_ti]);
            ti = star_ti;
            pi = star_pi;
        } else {
            return Ok(false);
        }
    }
    while pi < p.len() && p[pi] == b'%' {
        pi += 1;
    }
    Ok(pi == p.len())
}

/// Case-insensitive `ILIKE` when both text and pattern are pure ASCII.
fn like_ascii_ci(t: &[u8], p: &[u8]) -> SqlResult<bool> {
    let (mut ti, mut pi) = (0usize, 0usize);
    let mut star_pi = usize::MAX;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() {
            let pb = p[pi];
            if pb == b'%' {
                while pi < p.len() && p[pi] == b'%' {
                    pi += 1;
                }
                if pi == p.len() {
                    return Ok(true);
                }
                star_pi = pi;
                star_ti = ti;
                continue;
            }
            if pb == b'\\' {
                let next_pi = pi + 1;
                if next_pi >= p.len() {
                    return Err(trailing_escape_error());
                }
                if t[ti].eq_ignore_ascii_case(&p[next_pi]) {
                    ti += 1;
                    pi = next_pi + 1;
                    continue;
                }
            } else if pb == b'_' || t[ti].eq_ignore_ascii_case(&pb) {
                ti += 1;
                pi += 1;
                continue;
            }
        }
        if star_pi != usize::MAX {
            count_work(ti.saturating_sub(star_ti).max(1))?;
            star_ti += 1;
            ti = star_ti;
            pi = star_pi;
        } else {
            return Ok(false);
        }
    }
    while pi < p.len() && p[pi] == b'%' {
        pi += 1;
    }
    Ok(pi == p.len())
}

/// Find the first ASCII case-insensitive occurrence of `needle_lower` (non-empty, ASCII lowercase)
/// in `haystack`.
#[inline]
fn find_ascii_ci(haystack: &[u8], needle_lower: &[u8]) -> Option<usize> {
    let m = needle_lower.len();
    if m > haystack.len() {
        return None;
    }
    let first = needle_lower[0];
    let search = &haystack[..haystack.len() - m + 1];
    let mut pos = 0;
    if first.is_ascii_lowercase() {
        let upper = first.to_ascii_uppercase();
        if m == 1 {
            return memchr::memchr2(first, upper, search);
        }
        let last = m - 1;
        let last_byte = needle_lower[last];
        while let Some(rel) = memchr::memchr2(first, upper, &search[pos..]) {
            let i = pos + rel;
            if haystack[i + last].eq_ignore_ascii_case(&last_byte)
                && haystack[i + 1..i + last].eq_ignore_ascii_case(&needle_lower[1..last])
            {
                return Some(i);
            }
            pos = i + 1;
        }
    } else {
        if m == 1 {
            return memchr::memchr(first, search);
        }
        let last = m - 1;
        let last_byte = needle_lower[last];
        while let Some(rel) = memchr::memchr(first, &search[pos..]) {
            let i = pos + rel;
            if haystack[i + last].eq_ignore_ascii_case(&last_byte)
                && haystack[i + 1..i + last].eq_ignore_ascii_case(&needle_lower[1..last])
            {
                return Some(i);
            }
            pos = i + 1;
        }
    }
    None
}

/// Does `pattern` end with an unescaped `\`? Such patterns can raise SQLSTATE 22025 depending on
/// the text, so they are left to `sql_like`.
fn ends_with_unescaped_escape(pattern: &str) -> bool {
    pattern.bytes().rev().take_while(|&b| b == b'\\').count() % 2 == 1
}

/// Literal prefix extracted from a SQL `LIKE` / `ILIKE` pattern (with `\` escape).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LikePrefix {
    /// Unescaped literal prefix before the first unescaped `%` or `_`.
    pub prefix: String,
    /// True if the pattern has no unescaped wildcards at all (exact match `= prefix`).
    pub is_exact: bool,
    /// True if everything after `prefix` is one or more `%` wildcards (so every string
    /// starting with `prefix` matches the pattern).
    pub is_prefix_only: bool,
}

/// Extract a usable B-Tree range prefix from a SQL `LIKE` / `ILIKE` pattern (normalized to `\`
/// escape). Returns `None` if the pattern ends with an unescaped `\`, if it is `ILIKE` with any
/// character that can match case-insensitively, or if the prefix is empty and not an exact match.
pub(crate) fn extract_like_prefix(pattern: &str, ignore_case: bool) -> Option<LikePrefix> {
    if ends_with_unescaped_escape(pattern) {
        return None;
    }
    let mut prefix = String::new();
    let mut chars = pattern.chars();
    let mut wildcard: Option<char> = None;
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                let escaped = chars.next()?;
                prefix.push(escaped);
            }
            '%' | '_' => {
                wildcard = Some(c);
                break;
            }
            _ => prefix.push(c),
        }
    }
    if ignore_case
        && !prefix
            .bytes()
            .all(|b| b.is_ascii() && !b.is_ascii_alphabetic())
    {
        return None;
    }
    let (is_exact, is_prefix_only) = match wildcard {
        None => (true, false),
        Some('%') => (false, chars.as_str().bytes().all(|b| b == b'%')),
        Some('_') => (false, false),
        _ => unreachable!(),
    };
    if prefix.is_empty() && !is_exact {
        return None;
    }
    Some(LikePrefix {
        prefix,
        is_exact,
        is_prefix_only,
    })
}

/// Smallest valid UTF-8 string strictly greater than every string starting with `prefix`,
/// or `None` if every character in `prefix` is `char::MAX` (`\u{10FFFF}`).
pub(crate) fn next_text_prefix(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(c) = chars.pop() {
        let cp = c as u32;
        let next = if cp == 0xD7FF {
            char::from_u32(0xE000)
        } else {
            cp.checked_add(1).and_then(char::from_u32)
        };
        if let Some(next) = next {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

#[derive(Debug)]
enum PiecePart {
    Lit(Box<[u8]>),
    Skip(usize),
}

/// One `%`-delimited piece that contains at least one `_` (or sits next to one).
#[derive(Debug)]
struct Piece {
    parts: Box<[PiecePart]>,
    total_chars: usize,
    /// Longest literal inside this piece for fast candidate scanning, with the number of
    /// characters that precede it in the piece.
    anchor: Option<(usize, memmem::Finder<'static>)>,
}

impl Piece {
    fn from_parts(parts: Vec<PiecePart>) -> Self {
        let mut total_chars = 0usize;
        let mut best: Option<(usize, &[u8])> = None;
        for part in &parts {
            match part {
                PiecePart::Lit(lit) => {
                    if best.is_none_or(|(_, b)| lit.len() > b.len()) {
                        best = Some((total_chars, lit));
                    }
                    // `lit` is valid UTF-8.
                    total_chars += lit.iter().filter(|&&b| (b & 0xC0) != 0x80).count();
                }
                PiecePart::Skip(n) => {
                    total_chars += *n;
                }
            }
        }
        let anchor = best.map(|(before, lit)| (before, memmem::Finder::new(lit).into_owned()));
        Self {
            parts: parts.into_boxed_slice(),
            total_chars,
            anchor,
        }
    }

    #[inline]
    fn match_at(&self, bytes: &[u8], mut pos: usize, end: usize) -> Option<usize> {
        for part in &self.parts {
            match part {
                PiecePart::Lit(lit) => {
                    let next = pos.checked_add(lit.len())?;
                    if next > end || &bytes[pos..next] != lit.as_ref() {
                        return None;
                    }
                    pos = next;
                }
                PiecePart::Skip(n) => {
                    pos = advance_chars(bytes, pos, end, *n)?;
                }
            }
        }
        Some(pos)
    }

    fn find_in(&self, bytes: &[u8], start: usize, end: usize) -> Option<usize> {
        let Some((chars_before, finder)) = &self.anchor else {
            return advance_chars(bytes, start, end, self.total_chars);
        };
        let mut search = advance_chars(bytes, start, end, *chars_before)?;
        while search < end {
            let rel = finder.find(&bytes[search..end])?;
            let lit_pos = search + rel;
            let cand_start = retreat_chars(bytes, start, lit_pos, *chars_before)?;
            if let Some(match_end) = self.match_at(bytes, cand_start, end) {
                return Some(match_end);
            }
            search = lit_pos + utf8_char_len(bytes[lit_pos]);
        }
        None
    }

    #[inline]
    fn match_at_ascii_ci(&self, bytes: &[u8], mut pos: usize, end: usize) -> Option<usize> {
        if end - pos < self.total_chars {
            return None;
        }
        for part in &self.parts {
            match part {
                PiecePart::Lit(lit) => {
                    let next = pos + lit.len();
                    if !bytes[pos..next].eq_ignore_ascii_case(lit) {
                        return None;
                    }
                    pos = next;
                }
                PiecePart::Skip(n) => {
                    pos += n;
                }
            }
        }
        Some(pos)
    }

    fn find_in_ascii_ci(&self, bytes: &[u8], start: usize, end: usize) -> Option<usize> {
        if end - start < self.total_chars {
            return None;
        }
        let Some((chars_before, finder)) = &self.anchor else {
            return Some(start + self.total_chars);
        };
        let needle = finder.needle();
        let trailing = self.total_chars - chars_before - needle.len();
        let search_end = end - trailing;
        let mut search = start + chars_before;
        while search + needle.len() <= search_end {
            let rel = find_ascii_ci(&bytes[search..search_end], needle)?;
            let lit_pos = search + rel;
            let cand_start = lit_pos - chars_before;
            if let Some(match_end) = self.match_at_ascii_ci(bytes, cand_start, end) {
                return Some(match_end);
            }
            search = lit_pos + 1;
        }
        None
    }
}

#[derive(Debug)]
enum ExactMatcher {
    Empty,
    Any,
    Exact(Box<[u8]>),
    Prefix(Box<[u8]>),
    Suffix(Box<[u8]>),
    Contains(Box<memmem::Finder<'static>>),
    Literals {
        prefix: Option<Box<[u8]>>,
        suffix: Option<Box<[u8]>>,
        middle: Box<[memmem::Finder<'static>]>,
    },
    Pieces {
        prefix: Option<Box<Piece>>,
        suffix: Option<Box<Piece>>,
        middle: Box<[Piece]>,
        anchored_both: bool,
    },
}

impl ExactMatcher {
    fn compile(pattern: &str) -> Self {
        let bytes = pattern.as_bytes();
        let anchored_start = !bytes.starts_with(b"%");
        let mut ended_with_wildcard = false;
        let mut has_underscore = false;
        let mut raw_pieces: Vec<Vec<PiecePart>> = Vec::new();
        let mut cur_parts: Vec<PiecePart> = Vec::new();
        let mut cur_lit: Vec<u8> = Vec::new();

        let flush_lit = |cur_lit: &mut Vec<u8>, cur_parts: &mut Vec<PiecePart>| {
            if !cur_lit.is_empty() {
                cur_parts.push(PiecePart::Lit(std::mem::take(cur_lit).into_boxed_slice()));
            }
        };

        let mut i = 0usize;
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'%' {
                flush_lit(&mut cur_lit, &mut cur_parts);
                if !cur_parts.is_empty() {
                    raw_pieces.push(std::mem::take(&mut cur_parts));
                }
                ended_with_wildcard = true;
                i += 1;
            } else if b == b'_' {
                flush_lit(&mut cur_lit, &mut cur_parts);
                has_underscore = true;
                if let Some(PiecePart::Skip(n)) = cur_parts.last_mut() {
                    *n += 1;
                } else {
                    cur_parts.push(PiecePart::Skip(1));
                }
                ended_with_wildcard = false;
                i += 1;
            } else if b == b'\\' {
                let next = i + 1;
                let len = utf8_char_len(bytes[next]);
                cur_lit.extend_from_slice(&bytes[next..next + len]);
                ended_with_wildcard = false;
                i = next + len;
            } else {
                let len = utf8_char_len(b);
                cur_lit.extend_from_slice(&bytes[i..i + len]);
                ended_with_wildcard = false;
                i += len;
            }
        }
        flush_lit(&mut cur_lit, &mut cur_parts);
        if !cur_parts.is_empty() {
            raw_pieces.push(cur_parts);
        }
        let anchored_end = !ended_with_wildcard;

        if raw_pieces.is_empty() {
            return if anchored_start {
                Self::Empty
            } else {
                Self::Any
            };
        }

        if !has_underscore {
            let mut lits: Vec<Box<[u8]>> = raw_pieces
                .into_iter()
                .map(|mut parts| match parts.pop().unwrap() {
                    PiecePart::Lit(lit) => lit,
                    PiecePart::Skip(_) => unreachable!(),
                })
                .collect();
            if lits.len() == 1 {
                let lit = lits.pop().unwrap();
                return match (anchored_start, anchored_end) {
                    (true, true) => Self::Exact(lit),
                    (true, false) => Self::Prefix(lit),
                    (false, true) => Self::Suffix(lit),
                    (false, false) => {
                        Self::Contains(Box::new(memmem::Finder::new(&lit).into_owned()))
                    }
                };
            }
            let prefix = anchored_start.then(|| lits.remove(0));
            let suffix = anchored_end.then(|| lits.pop().unwrap());
            let middle = lits
                .into_iter()
                .map(|lit| memmem::Finder::new(&lit).into_owned())
                .collect();
            return Self::Literals {
                prefix,
                suffix,
                middle,
            };
        }

        let mut pieces: Vec<Piece> = raw_pieces.into_iter().map(Piece::from_parts).collect();
        if pieces.len() == 1 && anchored_start && anchored_end {
            return Self::Pieces {
                prefix: Some(Box::new(pieces.pop().unwrap())),
                suffix: None,
                middle: Box::new([]),
                anchored_both: true,
            };
        }
        let prefix = anchored_start.then(|| Box::new(pieces.remove(0)));
        let suffix = anchored_end.then(|| Box::new(pieces.pop().unwrap()));
        Self::Pieces {
            prefix,
            suffix,
            middle: pieces.into_boxed_slice(),
            anchored_both: false,
        }
    }

    #[inline]
    fn is_match(&self, bytes: &[u8]) -> bool {
        match self {
            Self::Empty => bytes.is_empty(),
            Self::Any => true,
            Self::Exact(lit) => bytes == lit.as_ref(),
            Self::Prefix(lit) => bytes.starts_with(lit),
            Self::Suffix(lit) => bytes.ends_with(lit),
            Self::Contains(finder) => finder.find(bytes).is_some(),
            Self::Literals {
                prefix,
                suffix,
                middle,
            } => {
                let mut pos = 0usize;
                let mut end = bytes.len();
                if let Some(p) = prefix {
                    if !bytes.starts_with(p) {
                        return false;
                    }
                    pos = p.len();
                }
                if let Some(s) = suffix {
                    if !bytes[pos..].ends_with(s) {
                        return false;
                    }
                    end -= s.len();
                }
                for finder in middle {
                    let Some(rel) = finder.find(&bytes[pos..end]) else {
                        return false;
                    };
                    pos += rel + finder.needle().len();
                }
                true
            }
            Self::Pieces {
                prefix,
                suffix,
                middle,
                anchored_both,
            } => {
                if *anchored_both {
                    return prefix.as_ref().unwrap().match_at(bytes, 0, bytes.len())
                        == Some(bytes.len());
                }
                let mut pos = 0usize;
                let mut end = bytes.len();
                if let Some(p) = prefix {
                    let Some(next) = p.match_at(bytes, 0, end) else {
                        return false;
                    };
                    pos = next;
                }
                if let Some(s) = suffix {
                    let Some(start) = retreat_chars(bytes, pos, end, s.total_chars) else {
                        return false;
                    };
                    if s.match_at(bytes, start, end) != Some(end) {
                        return false;
                    }
                    end = start;
                }
                for m in middle {
                    let Some(next) = m.find_in(bytes, pos, end) else {
                        return false;
                    };
                    pos = next;
                }
                true
            }
        }
    }

    #[inline]
    fn is_match_ascii_ci(&self, bytes: &[u8]) -> bool {
        match self {
            Self::Empty => bytes.is_empty(),
            Self::Any => true,
            Self::Exact(lit) => bytes.eq_ignore_ascii_case(lit),
            Self::Prefix(lit) => {
                bytes.len() >= lit.len() && bytes[..lit.len()].eq_ignore_ascii_case(lit)
            }
            Self::Suffix(lit) => {
                bytes.len() >= lit.len()
                    && bytes[bytes.len() - lit.len()..].eq_ignore_ascii_case(lit)
            }
            Self::Contains(finder) => find_ascii_ci(bytes, finder.needle()).is_some(),
            Self::Literals {
                prefix,
                suffix,
                middle,
            } => {
                let mut pos = 0usize;
                let mut end = bytes.len();
                if let Some(p) = prefix {
                    if end < p.len() || !bytes[..p.len()].eq_ignore_ascii_case(p) {
                        return false;
                    }
                    pos = p.len();
                }
                if let Some(s) = suffix {
                    if end - pos < s.len() || !bytes[end - s.len()..end].eq_ignore_ascii_case(s) {
                        return false;
                    }
                    end -= s.len();
                }
                for finder in middle {
                    let needle = finder.needle();
                    let Some(rel) = find_ascii_ci(&bytes[pos..end], needle) else {
                        return false;
                    };
                    pos += rel + needle.len();
                }
                true
            }
            Self::Pieces {
                prefix,
                suffix,
                middle,
                anchored_both,
            } => {
                if *anchored_both {
                    return prefix
                        .as_ref()
                        .unwrap()
                        .match_at_ascii_ci(bytes, 0, bytes.len())
                        == Some(bytes.len());
                }
                let mut pos = 0usize;
                let mut end = bytes.len();
                if let Some(p) = prefix {
                    let Some(next) = p.match_at_ascii_ci(bytes, 0, end) else {
                        return false;
                    };
                    pos = next;
                }
                if let Some(s) = suffix {
                    if end - pos < s.total_chars {
                        return false;
                    }
                    let start = end - s.total_chars;
                    if s.match_at_ascii_ci(bytes, start, end) != Some(end) {
                        return false;
                    }
                    end = start;
                }
                for m in middle {
                    let Some(next) = m.find_in_ascii_ci(bytes, pos, end) else {
                        return false;
                    };
                    pos = next;
                }
                true
            }
        }
    }
}

/// A constant `LIKE` or `ILIKE` pattern prepared once per compiled expression.
#[derive(Debug)]
pub struct LikePattern {
    exact: ExactMatcher,
    /// `None` for case-sensitive `LIKE`; `Some(is_ascii)` for `ILIKE` where `is_ascii` says
    /// whether the lowercased pattern is pure ASCII.
    ci_ascii_pattern: Option<bool>,
}

impl LikePattern {
    /// Prepare `pattern` for repeated matching. Returns `None` if `pattern` ends with an
    /// unescaped `\` so the runtime matcher can raise SQLSTATE 22025 on the exact same rows.
    pub fn compile(pattern: &str, case_insensitive: bool) -> Option<Self> {
        if ends_with_unescaped_escape(pattern) {
            return None;
        }
        if !case_insensitive {
            return Some(Self {
                exact: ExactMatcher::compile(pattern),
                ci_ascii_pattern: None,
            });
        }
        let lower = pattern.to_lowercase();
        let is_ascii = lower.is_ascii();
        Some(Self {
            exact: ExactMatcher::compile(&lower),
            ci_ascii_pattern: Some(is_ascii),
        })
    }

    #[inline]
    pub fn is_match(&self, text: &str) -> bool {
        match self.ci_ascii_pattern {
            None => self.exact.is_match(text.as_bytes()),
            Some(true) => {
                if text.is_ascii() {
                    self.exact.is_match_ascii_ci(text.as_bytes())
                } else {
                    match &self.exact {
                        ExactMatcher::Any => true,
                        ExactMatcher::Empty => false,
                        _ => {
                            let lower = text.to_lowercase();
                            self.exact.is_match(lower.as_bytes())
                        }
                    }
                }
            }
            Some(false) => {
                // Every non-ASCII byte in the lowercased pattern is a required literal, which an
                // ASCII text can never match after `to_lowercase()`.
                if text.is_ascii() {
                    return false;
                }
                let lower = text.to_lowercase();
                self.exact.is_match(lower.as_bytes())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The original `Vec<char>` implementation kept as the oracle for tests.
    fn sql_like_reference(text: &str, pattern: &str, case_insensitive: bool) -> SqlResult<bool> {
        let chars = |s: &str| -> Vec<char> {
            if case_insensitive {
                s.to_lowercase().chars().collect()
            } else {
                s.chars().collect()
            }
        };
        let (t, p) = (chars(text), chars(pattern));
        let (mut ti, mut pi) = (0usize, 0usize);
        let mut star_pi: Option<usize> = None;
        let mut star_ti = 0usize;

        while ti < t.len() {
            let escaped = p.get(pi) == Some(&'\\');
            let wanted = p.get(pi + usize::from(escaped));
            if escaped && wanted.is_none() {
                return Err(SqlError::Pg {
                    code: "22025",
                    message: "LIKE pattern must not end with escape character".into(),
                });
            }
            if !escaped && wanted == Some(&'%') {
                star_pi = Some(pi);
                star_ti = ti;
                pi += 1;
            } else if (!escaped && wanted == Some(&'_')) || wanted == Some(&t[ti]) {
                ti += 1;
                pi += 1 + usize::from(escaped);
            } else if let Some(sp) = star_pi {
                pi = sp + 1;
                star_ti += 1;
                ti = star_ti;
            } else {
                return Ok(false);
            }
        }
        while pi < p.len() && p[pi] == '%' {
            pi += 1;
        }
        Ok(pi == p.len())
    }

    fn check_pair(text: &str, pattern: &str) {
        for ci in [false, true] {
            let want = sql_like_reference(text, pattern, ci).map_err(|e| e.sqlstate());
            let got = sql_like(text, pattern, ci).map_err(|e| e.sqlstate());
            assert_eq!(got, want, "sql_like({text:?}, {pattern:?}, ci={ci})");

            let compiled = LikePattern::compile(pattern, ci);
            if ends_with_unescaped_escape(pattern) {
                assert!(
                    compiled.is_none(),
                    "expected None for trailing escape {pattern:?}"
                );
            } else {
                let pat = compiled.expect("expected compiled pattern");
                let got_compiled = Ok(pat.is_match(text));
                assert_eq!(
                    got_compiled, want,
                    "LikePattern({pattern:?}, ci={ci}).is_match({text:?})"
                );
            }
        }
    }

    #[test]
    fn matches_reference_on_tricky_cases() {
        let cases = [
            ("", ""),
            ("", "%"),
            ("", "%%"),
            ("", "_"),
            ("", "\\"),
            ("", "%\\"),
            ("a", ""),
            ("a", "%"),
            ("a", "_"),
            ("a", "\\"),
            ("a", "a\\"),
            ("ab", "a\\"),
            ("a", "a%\\"),
            ("ab", "a%\\"),
            ("a", "b%\\"),
            ("abc", "%x%\\"),
            ("axc", "%x%\\"),
            ("ax", "%x%\\"),
            ("a\\", "a\\\\"),
            ("a\\", "a\\\\\\"),
            ("a\\b", "a\\\\\\"),
            ("a%", "a\\%"),
            ("a", "a\\%"),
            ("a%b", "a\\%b"),
            ("a_b", "a\\_b"),
            ("axb", "a\\_b"),
            ("a😀b", "a_b"),
            ("a😀b", "a__b"),
            ("a😀b", "%b"),
            ("a😀b", "%😀%"),
            ("a😀b", "_😀_"),
            ("aäb", "a_b"),
            ("Ä", "ä"),
            ("ä", "%Ä%"),
            ("İ", "i_"),
            ("İ", "_"),
            ("İ", "i%"),
            ("İ", "i\u{307}"),
            ("i\u{307}", "İ"),
            ("ΟΔΟΣ", "%ς"),
            ("ΟΔΟΣ", "%σ"),
            ("Σ", "σ"),
            ("Σ ", "σ "),
            ("αΣ", "ας"),
            ("αΣα", "ασα"),
            ("K", "k"),
            ("k", "K"),
            ("aKb", "%K%"),
            ("aaab", "%a_b%"),
            ("aaab", "%a%a%b%"),
            ("abab", "a%b%b"),
            ("ab", "a%b"),
            ("a", "a%a"),
            ("aa", "%_a%"),
            ("a", "%_a%"),
            ("a😀a😀", "%_a_%"),
            ("ääb", "%ä_b%"),
            ("äää", "%ää%"),
        ];
        for (text, pattern) in cases {
            check_pair(text, pattern);
        }
    }

    #[test]
    fn matches_reference_on_random_unicode_and_errors() {
        let alphabets: &[(&str, &[&str])] = &[
            // Small alphabet with ASCII, wildcards, escape, umlaut, İ, Σ, and emoji.
            ("small", &["a", "b", "%", "_", "\\", "ä", "İ", "Σ", "😀"]),
            // Full Unicode case-folding edge cases including final sigma and Kelvin sign.
            (
                "unicode",
                &[
                    "a", "b", "A", "B", "%", "_", "\\", "ä", "Ä", "İ", "i", "\u{307}", "Σ", "σ",
                    "ς", "K", "k", "😀",
                ],
            ),
            // Pure ASCII to exercise the ASCII ILIKE fast paths thoroughly.
            ("ascii", &["a", "b", "A", "B", "1", "%", "_", "\\"]),
        ];
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |n: usize| -> usize {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        let mut matches = 0usize;
        let mut errors = 0usize;
        let mut non_errors_with_trailing_escape = 0usize;
        for (label, alphabet) in alphabets {
            for _ in 0..40_000 {
                let tlen = next(9);
                let plen = next(9);
                let mut text = String::new();
                for _ in 0..tlen {
                    text.push_str(alphabet[next(alphabet.len())]);
                }
                let mut pattern = String::new();
                for _ in 0..plen {
                    pattern.push_str(alphabet[next(alphabet.len())]);
                }
                for ci in [false, true] {
                    let want = sql_like_reference(&text, &pattern, ci).map_err(|e| e.sqlstate());
                    let got = sql_like(&text, &pattern, ci).map_err(|e| e.sqlstate());
                    assert_eq!(
                        got, want,
                        "[{label}] sql_like({text:?}, {pattern:?}, ci={ci})"
                    );
                    match &want {
                        Ok(true) => matches += 1,
                        Err(_) => errors += 1,
                        Ok(false) if ends_with_unescaped_escape(&pattern) => {
                            non_errors_with_trailing_escape += 1;
                        }
                        Ok(false) => {}
                    }
                    if let Some(pat) = LikePattern::compile(&pattern, ci) {
                        assert_eq!(
                            Ok(pat.is_match(&text)),
                            want,
                            "[{label}] LikePattern({pattern:?}, ci={ci}).is_match({text:?})"
                        );
                    }
                }
            }
        }
        assert!(matches > 5_000, "too few matches: {matches}");
        assert!(errors > 2_000, "too few 22025 errors: {errors}");
        assert!(
            non_errors_with_trailing_escape > 2_000,
            "too few non-error trailing escapes: {non_errors_with_trailing_escape}"
        );
    }

    #[test]
    fn compiles_expected_fast_shapes() {
        assert!(matches!(
            LikePattern::compile("", false).unwrap().exact,
            ExactMatcher::Empty
        ));
        assert!(matches!(
            LikePattern::compile("%%", false).unwrap().exact,
            ExactMatcher::Any
        ));
        assert!(matches!(
            LikePattern::compile("abc", false).unwrap().exact,
            ExactMatcher::Exact(_)
        ));
        assert!(matches!(
            LikePattern::compile("abc%", false).unwrap().exact,
            ExactMatcher::Prefix(_)
        ));
        assert!(matches!(
            LikePattern::compile("%abc", false).unwrap().exact,
            ExactMatcher::Suffix(_)
        ));
        assert!(matches!(
            LikePattern::compile("%abc%", false).unwrap().exact,
            ExactMatcher::Contains(_)
        ));
        assert!(matches!(
            LikePattern::compile("%a%b%", false).unwrap().exact,
            ExactMatcher::Literals { .. }
        ));
        assert!(matches!(
            LikePattern::compile("a_c%", false).unwrap().exact,
            ExactMatcher::Pieces {
                anchored_both: false,
                ..
            }
        ));
        assert!(matches!(
            LikePattern::compile("a_c", false).unwrap().exact,
            ExactMatcher::Pieces {
                anchored_both: true,
                ..
            }
        ));
        assert!(LikePattern::compile("abc\\", false).is_none());
        assert!(LikePattern::compile("abc\\\\", false).is_some());
        assert!(LikePattern::compile("a\\%", false).is_some());
        assert!(matches!(
            LikePattern::compile("a\\%", false).unwrap().exact,
            ExactMatcher::Exact(_)
        ));
    }

    #[test]
    fn extracts_like_prefixes_and_next_text_prefix() {
        assert_eq!(
            extract_like_prefix("User500%", false),
            Some(LikePrefix {
                prefix: "User500".into(),
                is_exact: false,
                is_prefix_only: true,
            })
        );
        assert_eq!(
            extract_like_prefix("User500%%%", false),
            Some(LikePrefix {
                prefix: "User500".into(),
                is_exact: false,
                is_prefix_only: true,
            })
        );
        assert_eq!(
            extract_like_prefix("User500%foo", false),
            Some(LikePrefix {
                prefix: "User500".into(),
                is_exact: false,
                is_prefix_only: false,
            })
        );
        assert_eq!(
            extract_like_prefix("User500_", false),
            Some(LikePrefix {
                prefix: "User500".into(),
                is_exact: false,
                is_prefix_only: false,
            })
        );
        assert_eq!(
            extract_like_prefix("User500", false),
            Some(LikePrefix {
                prefix: "User500".into(),
                is_exact: true,
                is_prefix_only: false,
            })
        );
        assert_eq!(
            extract_like_prefix("", false),
            Some(LikePrefix {
                prefix: String::new(),
                is_exact: true,
                is_prefix_only: false,
            })
        );
        assert_eq!(
            extract_like_prefix("User\\%500\\_a\\\\b%", false),
            Some(LikePrefix {
                prefix: "User%500_a\\b".into(),
                is_exact: false,
                is_prefix_only: true,
            })
        );
        // Empty non-exact prefixes and trailing unescaped escapes produce no range.
        for pat in ["%", "%%", "%foo", "_", "_foo", "User500\\", "User500%\\"] {
            assert_eq!(extract_like_prefix(pat, false), None, "{pat}");
        }
        // ILIKE only extracts a prefix when it has no letters (ASCII non-letters only).
        assert_eq!(extract_like_prefix("User500%", true), None);
        assert_eq!(extract_like_prefix("123a%", true), None);
        assert_eq!(extract_like_prefix("µ%", true), None);
        assert_eq!(
            extract_like_prefix("2026-01-%", true),
            Some(LikePrefix {
                prefix: "2026-01-".into(),
                is_exact: false,
                is_prefix_only: true,
            })
        );
        assert_eq!(
            extract_like_prefix("2026-01-%foo", true),
            Some(LikePrefix {
                prefix: "2026-01-".into(),
                is_exact: false,
                is_prefix_only: false,
            })
        );
        // UTF-8 boundary cases for `next_text_prefix`.
        assert_eq!(next_text_prefix("User500").as_deref(), Some("User501"));
        assert_eq!(next_text_prefix("a\u{7F}").as_deref(), Some("a\u{80}"));
        assert_eq!(next_text_prefix("a\u{D7FF}").as_deref(), Some("a\u{E000}"));
        assert_eq!(next_text_prefix("a\u{10FFFF}").as_deref(), Some("b"));
        assert_eq!(next_text_prefix("\u{10FFFF}"), None);
    }
}
