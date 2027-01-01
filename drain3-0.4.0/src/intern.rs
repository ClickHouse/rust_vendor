//! Reference-counted token interner for template tokens.
//!
//! Only constant template tokens are interned, so a line token that is not in
//! the interner cannot equal any template token. Counts drop when tokens turn
//! into wildcards or clusters are evicted, so memory stays bounded under LRU
//! churn.

use rustc_hash::FxHashMap;

/// Id of a token that is not interned; never equal to a template token.
pub(crate) const UNKNOWN: u32 = u32::MAX;

#[derive(Debug, Clone, Default)]
pub(crate) struct Interner {
    map: FxHashMap<Box<str>, u32>,
    refs: Vec<u32>,
    free: Vec<u32>,
}

impl Interner {
    #[inline]
    pub(crate) fn get(&self, s: &str) -> u32 {
        self.map.get(s).copied().unwrap_or(UNKNOWN)
    }

    pub(crate) fn acquire(&mut self, s: &str) -> u32 {
        if let Some(&id) = self.map.get(s) {
            self.refs[id as usize] += 1;
            return id;
        }
        let id = match self.free.pop() {
            Some(id) => {
                self.refs[id as usize] = 1;
                id
            }
            None => {
                self.refs.push(1);
                (self.refs.len() - 1) as u32
            }
        };
        self.map.insert(s.into(), id);
        id
    }

    pub(crate) fn release(&mut self, s: &str) {
        let Some(&id) = self.map.get(s) else {
            return;
        };
        let r = &mut self.refs[id as usize];
        *r -= 1;
        if *r == 0 {
            self.map.remove(s);
            self.free.push(id);
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }
}

/// Lazily resolved interner ids of a line's tokens.
pub(crate) struct LineIds<'t> {
    pub(crate) toks: &'t [&'t str],
    ids: smallvec::SmallVec<[u32; crate::tokenize::INLINE_TOKENS]>,
}

const PENDING: u32 = u32::MAX - 1;

impl<'t> LineIds<'t> {
    pub(crate) fn new(toks: &'t [&'t str]) -> Self {
        Self {
            toks,
            ids: smallvec::smallvec![PENDING; toks.len()],
        }
    }

    /// Whether the line token at `f.pos` equals the template token `f`.
    #[inline]
    pub(crate) fn eq(&mut self, f: &crate::drain::Fixed, interner: &Interner) -> bool {
        let i = f.pos as usize;
        self.toks[i].len() == f.len as usize && self.id(i, interner) == f.id
    }

    #[inline]
    pub(crate) fn id(&mut self, i: usize, interner: &Interner) -> u32 {
        let id = self.ids[i];
        if id != PENDING {
            return id;
        }
        let id = interner.get(self.toks[i]);
        self.ids[i] = id;
        id
    }
}
