//! Regex masking with an optional byte map back to the original line.

use regex::{NoExpand, Regex, RegexSet};

use crate::config::{Error, MaskingInstruction};

pub(crate) const SPAN: u32 = 1 << 31;

/// Original byte range replaced by a mask.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Span {
    pub(crate) start: u32,
    pub(crate) end: u32,
    pub(crate) rule: u32,
}

pub(crate) struct Masked {
    pub(crate) text: String,
    pub(crate) src: Vec<u32>,
    pub(crate) spans: Vec<Span>,
}

#[derive(Clone)]
struct Rule {
    re: Regex,
    mask: String,
    literal: bool,
}

#[derive(Clone)]
pub(crate) struct Masker {
    any: RegexSet,
    rules: Vec<Rule>,
}

impl std::fmt::Debug for Masker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Masker")
            .field("rules", &self.rules.len())
            .finish()
    }
}

impl Masker {
    pub(crate) fn new(rules: &[MaskingInstruction]) -> Result<Option<Self>, Error> {
        if rules.is_empty() {
            return Ok(None);
        }
        let mut compiled = Vec::with_capacity(rules.len());
        for r in rules {
            let re = Regex::new(&r.pattern).map_err(|source| Error::InvalidMaskingRegex {
                pattern: r.pattern.clone(),
                source,
            })?;
            compiled.push(Rule {
                re,
                literal: !r.mask.contains('$'),
                mask: r.mask.clone(),
            });
        }
        let any = RegexSet::new(rules.iter().map(|r| r.pattern.as_str())).map_err(|source| {
            Error::InvalidMaskingRegex {
                pattern: rules
                    .iter()
                    .map(|r| r.pattern.as_str())
                    .collect::<Vec<_>>()
                    .join(" | "),
                source,
            }
        })?;
        Ok(Some(Self {
            any,
            rules: compiled,
        }))
    }

    /// Apply every rule in order. `None` when no rule matches the line, in
    /// which case the line is unchanged. With `track`, `src` maps every output
    /// byte to the original line.
    pub(crate) fn apply(&self, line: &str, track: bool) -> Option<Masked> {
        // If no rule matches the original line, no replacement can ever run.
        if !self.any.is_match(line) {
            return None;
        }
        let mut text = line.to_string();
        if !track {
            for r in &self.rules {
                let out = if r.literal {
                    r.re.replace_all(&text, NoExpand(&r.mask))
                } else {
                    r.re.replace_all(&text, r.mask.as_str())
                };
                if let std::borrow::Cow::Owned(s) = out {
                    text = s;
                }
            }
            return Some(Masked {
                text,
                src: Vec::new(),
                spans: Vec::new(),
            });
        }
        let mut src: Vec<u32> = (0..line.len() as u32).collect();
        let mut spans: Vec<Span> = Vec::new();
        let mut exp = String::new();
        for (ri, r) in self.rules.iter().enumerate() {
            let mut out = String::new();
            let mut osrc: Vec<u32> = Vec::new();
            let mut last = 0;
            let mut any = false;
            for caps in r.re.captures_iter(&text) {
                let m = caps.get(0).expect("group 0 always participates");
                exp.clear();
                if r.literal {
                    exp.push_str(&r.mask);
                } else {
                    caps.expand(&r.mask, &mut exp);
                }
                if !any {
                    any = true;
                    out.reserve(text.len() + 16);
                    osrc.reserve(text.len() + 16);
                }
                out.push_str(&text[last..m.start()]);
                osrc.extend_from_slice(&src[last..m.start()]);
                let matched = m.as_str();
                let (pre, suf) = trim(matched, &exp);
                let es = m.start() + pre;
                let ee = m.end() - suf;
                out.push_str(&matched[..pre]);
                osrc.extend_from_slice(&src[m.start()..es]);
                let rep = &exp[pre..exp.len() - suf];
                if !rep.is_empty() {
                    let (os, oe) = if es < ee {
                        (start_of(&src, &spans, es), end_of(&src, &spans, ee - 1))
                    } else if es < text.len() {
                        let p = start_of(&src, &spans, es);
                        (p, p)
                    } else if es > 0 {
                        let p = end_of(&src, &spans, es - 1);
                        (p, p)
                    } else {
                        (0, 0)
                    };
                    spans.push(Span {
                        start: os,
                        end: oe.max(os),
                        rule: ri as u32,
                    });
                    let id = SPAN | (spans.len() as u32 - 1);
                    out.push_str(rep);
                    osrc.extend(std::iter::repeat_n(id, rep.len()));
                }
                out.push_str(&matched[matched.len() - suf..]);
                osrc.extend_from_slice(&src[ee..m.end()]);
                last = m.end();
            }
            if !any {
                continue;
            }
            out.push_str(&text[last..]);
            osrc.extend_from_slice(&src[last..]);
            text = out;
            src = osrc;
        }
        Some(Masked { text, src, spans })
    }
}

#[inline]
fn start_of(src: &[u32], spans: &[Span], i: usize) -> u32 {
    let s = src[i];
    if s & SPAN != 0 {
        spans[(s & !SPAN) as usize].start
    } else {
        s
    }
}

#[inline]
fn end_of(src: &[u32], spans: &[Span], i: usize) -> u32 {
    let s = src[i];
    if s & SPAN != 0 {
        spans[(s & !SPAN) as usize].end
    } else {
        s + 1
    }
}

/// Common prefix and suffix (in bytes, on char boundaries) of the matched text
/// and its replacement, so re-emitted context keeps its original mapping.
fn trim(a: &str, b: &str) -> (usize, usize) {
    let (ab, bb) = (a.as_bytes(), b.as_bytes());
    let mut p = ab.iter().zip(bb).take_while(|(x, y)| x == y).count();
    while !a.is_char_boundary(p) {
        p -= 1;
    }
    let (ar, br) = (&ab[p..], &bb[p..]);
    let mut s = ar
        .iter()
        .rev()
        .zip(br.iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    while !a.is_char_boundary(a.len() - s) {
        s -= 1;
    }
    (p, s)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(rules: &[(&str, &str)]) -> Masker {
        let rules: Vec<_> = rules
            .iter()
            .map(|(p, k)| MaskingInstruction::new(*p, *k))
            .collect();
        Masker::new(&rules).unwrap().unwrap()
    }

    #[test]
    fn tracked_text_equals_untracked() {
        let mk = m(&[
            (r"\d+\.\d+\.\d+\.\d+", "<IP>"),
            (r"(^|[^\w])(-?\d+)", "${1}<NUM>"),
            (r"<IP>:<NUM>", "<ADDR>"),
        ]);
        for line in [
            "from 10.0.0.1:8080 code=-1 thread-0",
            "nothing here",
            "42",
            "a=1,b=22,c=333 10.1.1.1",
        ] {
            let a = mk.apply(line, false).map(|x| x.text);
            let b = mk.apply(line, true).map(|x| x.text);
            assert_eq!(a, b, "{line}");
        }
    }

    #[test]
    fn spans_point_at_original_values() {
        let mk = m(&[(r"(^|[^\w])(-?\d+)", "${1}<NUM>")]);
        let x = mk.apply("code=-1 n 42", true).unwrap();
        assert_eq!(x.text, "code=<NUM> n <NUM>");
        let vals: Vec<_> = x
            .spans
            .iter()
            .map(|s| &"code=-1 n 42"[s.start as usize..s.end as usize])
            .collect();
        assert_eq!(vals, ["-1", "42"]);
    }
}
