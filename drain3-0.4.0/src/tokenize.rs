//! Line preparation: masking, delimiter replacement and whitespace splitting,
//! with an optional byte map back to the original line for zero-copy params.

use std::borrow::Cow;

use smallvec::SmallVec;

use crate::mask::{Masker, Span, SPAN};

/// Inline capacity of the token buffer. Lines with more tokens spill to the heap.
pub(crate) const INLINE_TOKENS: usize = 48;
pub(crate) type Tokens<'t> = SmallVec<[&'t str; INLINE_TOKENS]>;

/// Whitespace as Python's `str.split()` sees it: Rust's `char::is_whitespace`
/// plus the ASCII information separators `\x1c`..`\x1f`.
#[inline]
pub(crate) fn is_space(c: char) -> bool {
    c.is_whitespace() || ('\x1c'..='\x1f').contains(&c)
}

/// Same predicate as Python's `any(ch.isdigit() for ch in s)`, approximated
/// for non-ASCII with `char::is_numeric`.
#[inline]
pub(crate) fn has_numbers(s: &str) -> bool {
    let b = s.as_bytes();
    if b.iter().any(u8::is_ascii_digit) {
        return true;
    }
    !s.is_ascii() && s.chars().any(|c| !c.is_ascii() && c.is_numeric())
}

/// Token separators: whitespace plus single-character extra delimiters.
#[derive(Debug, Clone)]
pub(crate) struct Separators {
    ascii: [bool; 128],
    /// No extra delimiters: whitespace only, eligible for the SWAR scan.
    plain: bool,
    other: Vec<char>,
    /// Multi-character (or whitespace-containing) delimiters that need a
    /// sequential `str::replace` pass, exactly like Drain3.
    pub(crate) general: Vec<String>,
}

impl Separators {
    pub(crate) fn new(extra: &[String]) -> Self {
        let mut ascii = [false; 128];
        for (b, slot) in ascii.iter_mut().enumerate() {
            *slot = is_space(b as u8 as char);
        }
        let mut other = Vec::new();
        let mut general = Vec::new();
        // Single-character delimiters commute with each other and with
        // whitespace splitting, so they become separators. Anything longer
        // goes through ordered replacement to keep Drain3's semantics.
        let all_single = extra.iter().all(|d| d.chars().count() <= 1);
        for d in extra {
            if d.is_empty() {
                continue;
            }
            if all_single {
                let c = d.chars().next().expect("non-empty");
                if c.is_ascii() {
                    ascii[c as usize] = true;
                } else if !is_space(c) {
                    other.push(c);
                }
            } else {
                general.push(d.clone());
            }
        }
        let plain =
            (0u8..128).all(|b| ascii[b as usize] == is_space(b as char)) && other.is_empty();
        Self {
            ascii,
            plain,
            other,
            general,
        }
    }

    #[inline]
    fn is_sep(&self, c: char) -> bool {
        if c.is_ascii() {
            self.ascii[c as usize]
        } else {
            is_space(c) || self.other.contains(&c)
        }
    }

    /// Split `text` into tokens.
    #[inline]
    pub(crate) fn split<'t>(&self, text: &'t str, out: &mut Tokens<'t>) {
        if self.plain {
            split_whitespace(text, out);
            return;
        }
        out.clear();
        let b = text.as_bytes();
        let n = b.len();
        let mut i = 0;
        // ASCII fast path; falls into the char loop at the first non-ASCII byte.
        loop {
            while i < n && b[i] < 0x80 && self.ascii[b[i] as usize] {
                i += 1;
            }
            if i == n {
                return;
            }
            if b[i] >= 0x80 {
                break;
            }
            let s = i;
            while i < n && b[i] < 0x80 && !self.ascii[b[i] as usize] {
                i += 1;
            }
            if i < n && b[i] >= 0x80 {
                // Token continues with non-ASCII; finish it in the slow loop.
                i = s;
                break;
            }
            out.push(&text[s..i]);
        }
        let mut start: Option<usize> = None;
        for (j, c) in text[i..].char_indices() {
            let j = j + i;
            if self.is_sep(c) {
                if let Some(s) = start.take() {
                    out.push(&text[s..j]);
                }
            } else if start.is_none() {
                start = Some(j);
            }
        }
        if let Some(s) = start {
            out.push(&text[s..]);
        }
    }
}

const ONES: u64 = 0x0101_0101_0101_0101;
const HIGHS: u64 = 0x8080_8080_8080_8080;

/// Any byte of `w` that is `<= 0x20` or non-ASCII (the only bytes that can
/// start whitespace).
#[inline(always)]
fn interesting(w: u64) -> bool {
    ((w.wrapping_sub(ONES * 0x21) & !w) | w) & HIGHS != 0
}

const ASCII_SPACE: [bool; 128] = {
    let mut t = [false; 128];
    let mut b = 0;
    while b < 128 {
        t[b] = matches!(b, 9..=13 | 0x1c..=0x20);
        b += 1;
    }
    t
};

/// Length of the whitespace char starting at byte `i` (a char boundary), if any.
#[inline]
fn space_at(text: &str, i: usize) -> Option<usize> {
    let b = text.as_bytes()[i];
    if b < 0x80 {
        return ASCII_SPACE[b as usize].then_some(1);
    }
    let c = text[i..].chars().next().expect("char boundary");
    is_space(c).then(|| c.len_utf8())
}

/// High bit of each byte of `x` (all bytes ASCII) that is `>= n` (`n <= 0x80`).
#[inline(always)]
fn ge(x: u64, n: u8) -> u64 {
    ((x | HIGHS).wrapping_sub(ONES * n as u64)) & HIGHS
}

/// High bit of each byte of `x` (all bytes ASCII) that is Python whitespace:
/// `\t..=\r`, `\x1c..=\x1f`, space.
#[inline(always)]
fn ascii_space_mask(x: u64) -> u64 {
    let le_space = !ge(x, 0x21) & HIGHS;
    le_space & (ge(x, 0x1c) | (ge(x, 0x09) & !ge(x, 0x0e)))
}

/// [`split_whitespace`] for ASCII text: token boundaries come from 8-byte
/// whitespace masks instead of a byte-by-byte scan.
#[inline]
fn split_ascii<'t>(text: &'t str, out: &mut Tokens<'t>) {
    out.clear();
    let b = text.as_bytes();
    let n = b.len();
    // High bit of byte 7 of the previous word: was the previous byte whitespace?
    let mut prev_ws = HIGHS;
    let mut start = 0;
    let mut base = 0;
    while base < n {
        let w = if base + 8 <= n {
            u64::from_le_bytes(b[base..base + 8].try_into().expect("8 bytes"))
        } else {
            let mut pad = [b' '; 8];
            pad[..n - base].copy_from_slice(&b[base..]);
            u64::from_le_bytes(pad)
        };
        let ws = ascii_space_mask(w);
        // Whitespace flag of the byte before each byte.
        let before = (ws << 8) | (prev_ws >> 56);
        let mut edges = (!ws & HIGHS & before) | (ws & !before & HIGHS);
        while edges != 0 {
            let bit = edges.trailing_zeros();
            let at = base + (bit / 8) as usize;
            if ws & (1u64 << bit) == 0 {
                start = at;
            } else if at <= n {
                out.push(&text[start..at.min(n)]);
            }
            edges &= edges - 1;
        }
        prev_ws = ws;
        base += 8;
    }
    if prev_ws >> 63 == 0 {
        out.push(&text[start..]);
    }
}

/// Python `str.split()` with no arguments, skipping 8 token bytes at a time.
#[inline]
fn split_whitespace<'t>(text: &'t str, out: &mut Tokens<'t>) {
    if text.is_ascii() {
        split_ascii(text, out);
        return;
    }
    out.clear();
    let b = text.as_bytes();
    let n = b.len();
    let mut i = 0;
    loop {
        while i < n {
            match space_at(text, i) {
                Some(w) => i += w,
                None => break,
            }
        }
        if i == n {
            return;
        }
        let s = i;
        loop {
            while i + 8 <= n {
                let w = u64::from_le_bytes(b[i..i + 8].try_into().expect("8 bytes"));
                if interesting(w) {
                    break;
                }
                i += 8;
            }
            if i >= n {
                break;
            }
            let c = b[i];
            if c < 0x80 {
                if ASCII_SPACE[c as usize] {
                    break;
                }
                i += 1;
            } else {
                let ch = text[i..].chars().next().expect("char boundary");
                if is_space(ch) {
                    break;
                }
                i += ch.len_utf8();
            }
        }
        out.push(&text[s..i]);
    }
}

/// A line after masking and delimiter replacement.
pub(crate) struct Prep<'a> {
    pub(crate) orig: &'a str,
    pub(crate) text: Cow<'a, str>,
    /// Per byte of `text`: original offset, or `SPAN | index` into `spans`.
    /// Empty when `text` is the original line or tracking is off.
    src: Vec<u32>,
    spans: Vec<Span>,
}

impl<'a> Prep<'a> {
    pub(crate) fn new(
        orig: &'a str,
        masker: Option<&Masker>,
        seps: &Separators,
        track: bool,
    ) -> Self {
        let (mut text, mut src, spans) = match masker.and_then(|m| m.apply(orig, track)) {
            Some(m) => (Cow::Owned(m.text), m.src, m.spans),
            None => (Cow::Borrowed(orig), Vec::new(), Vec::new()),
        };
        for d in &seps.general {
            if !text.contains(d.as_str()) {
                continue;
            }
            if track {
                if src.is_empty() {
                    src = (0..text.len() as u32).collect();
                }
                let mut out = String::with_capacity(text.len());
                let mut osrc = Vec::with_capacity(src.len());
                let mut last = 0;
                for (pos, m) in text.match_indices(d.as_str()) {
                    out.push_str(&text[last..pos]);
                    osrc.extend_from_slice(&src[last..pos]);
                    out.push(' ');
                    osrc.push(src[pos]);
                    last = pos + m.len();
                }
                out.push_str(&text[last..]);
                osrc.extend_from_slice(&src[last..]);
                text = Cow::Owned(out);
                src = osrc;
            } else {
                text = Cow::Owned(text.replace(d.as_str(), " "));
            }
        }
        Self {
            orig,
            text,
            src,
            spans,
        }
    }

    #[inline]
    fn offset(&self, tok: &str) -> usize {
        tok.as_ptr() as usize - self.text.as_ptr() as usize
    }

    #[inline]
    fn start_of(&self, i: usize) -> usize {
        let s = self.src[i];
        if s & SPAN != 0 {
            self.spans[(s & !SPAN) as usize].start as usize
        } else {
            s as usize
        }
    }

    #[inline]
    fn end_of(&self, i: usize) -> usize {
        let s = self.src[i];
        if s & SPAN != 0 {
            self.spans[(s & !SPAN) as usize].end as usize
        } else {
            s as usize + 1
        }
    }

    /// The original text behind a token of `self.text`. Requires tracking.
    pub(crate) fn original(&self, tok: &str) -> &'a str {
        let off = self.offset(tok);
        if self.src.is_empty() {
            return &self.orig[off..off + tok.len()];
        }
        if tok.is_empty() {
            return "";
        }
        let s = self.start_of(off);
        let e = self.end_of(off + tok.len() - 1).max(s);
        &self.orig[s..e]
    }

    /// Masked values inside a token, in order: `(original text, rule index)`.
    pub(crate) fn masked_values(&self, tok: &str, mut f: impl FnMut(&'a str, usize)) {
        if self.src.is_empty() {
            return;
        }
        let off = self.offset(tok);
        let mut prev = u32::MAX;
        for &s in &self.src[off..off + tok.len()] {
            if s & SPAN != 0 && s != prev {
                let sp = self.spans[(s & !SPAN) as usize];
                f(
                    &self.orig[sp.start as usize..sp.end as usize],
                    sp.rule as usize,
                );
            }
            prev = s;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn py_split(s: &str) -> Vec<&str> {
        s.split(is_space).filter(|t| !t.is_empty()).collect()
    }

    #[test]
    fn swar_split_matches_reference() {
        let seps = Separators::new(&[]);
        let cases = [
            "",
            " ",
            "a",
            "  a  b  ",
            "abcdefghijklmnop qrstuvwxyz",
            "a\tb\nc\x0bd\x0ce\rf",
            "x\x1cy\x1dz\x1ew\x1fv",
            "ctrl\x01char\x07inside token",
            "naïve café ünïcode",
            "a\u{a0}b\u{3000}c\u{2003}d\u{85}e\u{2028}f",
            "long-token-with-no-spaces-at-all-1234567890",
            "é",
            "\u{3000}",
            "tail ",
            "日本語 テキスト  です",
        ];
        for c in cases {
            let mut out = Tokens::new();
            seps.split(c, &mut out);
            assert_eq!(out.to_vec(), py_split(c), "{c:?}");
        }
        // Random ASCII with dense whitespace and control characters.
        let mut x: u64 = 0x2545_F491_4F6C_DD1D;
        let alphabet: Vec<char> = (0u8..128).map(char::from).collect();
        for len in 0..200 {
            for _ in 0..20 {
                let s: String = (0..len)
                    .map(|_| {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        if x % 3 == 0 {
                            [' ', '\t', '\n', '\x1c', '\x1f', '\x0b'][(x >> 8) as usize % 6]
                        } else {
                            alphabet[(x >> 8) as usize % 128]
                        }
                    })
                    .collect();
                let mut out = Tokens::new();
                seps.split(&s, &mut out);
                assert_eq!(out.to_vec(), py_split(&s), "{s:?}");
            }
        }
        // Every byte value position, around 8-byte boundaries.
        for b in 0u8..128 {
            for pad in 0..10 {
                let s = format!("{}{}{}", "x".repeat(pad), b as char, "y".repeat(9));
                let mut out = Tokens::new();
                seps.split(&s, &mut out);
                assert_eq!(out.to_vec(), py_split(&s), "{s:?}");
            }
        }
    }
}
