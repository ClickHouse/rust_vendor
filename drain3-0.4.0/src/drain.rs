use std::fmt;
use std::num::NonZeroU64;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::config::{Config, Error, Search};
use crate::intern::{Interner, LineIds};
use crate::mask::Masker;
use crate::tokenize::{has_numbers, Prep, Separators, Tokens};

pub(crate) const NONE: u32 = u32::MAX;

/// Identifier of a cluster. Ids start at 1 and are never reused, matching
/// `logpai/Drain3`'s `cluster_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ClusterId(NonZeroU64);

impl ClusterId {
    /// Wrap a raw id. Returns `None` for 0.
    pub fn new(id: u64) -> Option<Self> {
        NonZeroU64::new(id).map(Self)
    }
    /// The raw id.
    pub fn get(self) -> u64 {
        self.0.get()
    }
}

impl fmt::Display for ClusterId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A constant template token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Fixed {
    pub(crate) pos: u32,
    /// Byte length, checked before the id (no hashing for most mismatches).
    pub(crate) len: u32,
    pub(crate) id: u32,
}

/// Per-cluster summary kept inline in tree leaves so most candidates are
/// rejected without touching the cluster. Leaves are sorted by `nfixed`
/// descending, then `seq` ascending; `seq` is the insertion order Drain3
/// uses to break ties.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) slot: u32,
    params: u32,
    nfixed: u32,
    /// Last constant token, compared first.
    probe: Fixed,
    pub(crate) seq: u64,
}

impl Entry {
    pub(crate) fn of(slot: u32, c: &Cluster) -> Self {
        Self {
            slot,
            params: c.param_count() as u32,
            nfixed: c.fixed.len() as u32,
            probe: c.fixed.last().copied().unwrap_or(Fixed {
                pos: 0,
                len: 0,
                id: 0,
            }),
            seq: 0,
        }
    }
}

/// Insert keeping (nfixed desc, seq asc) order.
pub(crate) fn leaf_insert(leaf: &mut Vec<Entry>, e: Entry) {
    let at =
        leaf.partition_point(|x| x.nfixed > e.nfixed || (x.nfixed == e.nfixed && x.seq < e.seq));
    leaf.insert(at, e);
}

/// A log template and the number of lines trained into it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cluster {
    pub(crate) id: ClusterId,
    pub(crate) size: u64,
    /// Template tokens joined by single spaces.
    pub(crate) text: String,
    /// End offset of each token in `text`.
    pub(crate) ends: Box<[u32]>,
    /// Non-wildcard tokens (position and interned id), ascending position.
    pub(crate) fixed: Box<[Fixed]>,
    /// Tree leaf holding this cluster.
    pub(crate) leaf: u32,
}

impl Cluster {
    pub(crate) fn build(
        id: ClusterId,
        size: u64,
        toks: impl IntoIterator<Item = impl AsRef<str>>,
        param: &str,
    ) -> Self {
        let mut text = String::new();
        let mut ends = Vec::new();
        let mut fixed = Vec::new();
        for (i, t) in toks.into_iter().enumerate() {
            let t = t.as_ref();
            if i > 0 {
                text.push(' ');
            }
            text.push_str(t);
            ends.push(text.len() as u32);
            if t != param {
                fixed.push(Fixed {
                    pos: i as u32,
                    len: t.len() as u32,
                    id: crate::intern::UNKNOWN,
                });
            }
        }
        Self {
            id,
            size,
            text,
            ends: ends.into_boxed_slice(),
            fixed: fixed.into_boxed_slice(),
            leaf: NONE,
        }
    }

    /// Cluster id.
    pub fn id(&self) -> ClusterId {
        self.id
    }
    /// Number of lines trained into this cluster.
    pub fn size(&self) -> u64 {
        self.size
    }
    /// The template: tokens joined by single spaces, wildcards as `param_str`.
    pub fn template(&self) -> &str {
        &self.text
    }
    /// Number of tokens in the template.
    pub fn len(&self) -> usize {
        self.ends.len()
    }
    /// `true` for the template of an empty line.
    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }
    /// Token at position `i`.
    ///
    /// # Panics
    /// If `i >= self.len()`.
    #[inline]
    pub fn token(&self, i: usize) -> &str {
        let s = if i == 0 {
            0
        } else {
            self.ends[i - 1] as usize + 1
        };
        &self.text[s..self.ends[i] as usize]
    }
    /// Template tokens in order.
    pub fn tokens(&self) -> impl ExactSizeIterator<Item = &str> + '_ {
        (0..self.len()).map(move |i| self.token(i))
    }
    /// Whether position `i` is a wildcard.
    pub fn is_param(&self, i: usize) -> bool {
        i < self.len()
            && self
                .fixed
                .binary_search_by_key(&(i as u32), |f| f.pos)
                .is_err()
    }
    /// Number of wildcard positions.
    pub fn param_count(&self) -> usize {
        self.len() - self.fixed.len()
    }
}

impl fmt::Display for Cluster {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

/// What training a line did to its cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Change {
    /// A new cluster was created for the line.
    Created,
    /// The line joined a cluster and turned some of its tokens into wildcards.
    TemplateChanged,
    /// The line joined a cluster without changing its template.
    Unchanged,
}

/// Result of [`Drain::train`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Trained {
    /// The cluster the line was assigned to.
    pub cluster_id: ClusterId,
    /// What happened to that cluster.
    pub change: Change,
}

/// A variable part of a line, borrowed from the original (unmasked) line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Param<'a> {
    /// Original text.
    pub value: &'a str,
    /// Index into [`Config::masking`] when the value was replaced by a mask;
    /// `None` for a plain wildcard token.
    pub mask: Option<usize>,
}

/// Result of [`Drain::parse`]: the matching cluster and the line's parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parsed<'a> {
    /// Matching cluster.
    pub cluster_id: ClusterId,
    /// Parameters in line order: every wildcard token, plus every masked value
    /// inside a constant token.
    pub params: Vec<Param<'a>>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Node {
    pub(crate) children: FxHashMap<Box<str>, u32>,
    pub(crate) wildcard: u32,
    pub(crate) clusters: Vec<Entry>,
    /// Index in `clusters` of the last training match, tried first. Only a
    /// pruning hint: any index (or a stale one) gives the same result.
    pub(crate) hint: u32,
}

impl Node {
    fn new() -> Self {
        Self {
            children: FxHashMap::default(),
            wildcard: NONE,
            clusters: Vec::new(),
            hint: 0,
        }
    }
    fn child_count(&self) -> usize {
        self.children.len() + usize::from(self.wildcard != NONE)
    }
}

/// Doubly linked recency list over cluster slots.
#[derive(Debug, Clone)]
pub(crate) struct Lru {
    pub(crate) prev: Vec<u32>,
    pub(crate) next: Vec<u32>,
    /// Most recently used.
    pub(crate) head: u32,
    /// Least recently used.
    pub(crate) tail: u32,
}

impl Lru {
    fn new() -> Self {
        Self {
            prev: Vec::new(),
            next: Vec::new(),
            head: NONE,
            tail: NONE,
        }
    }
    fn ensure(&mut self, slot: u32) {
        let need = slot as usize + 1;
        if self.prev.len() < need {
            self.prev.resize(need, NONE);
            self.next.resize(need, NONE);
        }
    }
    fn unlink(&mut self, s: u32) {
        let (p, n) = (self.prev[s as usize], self.next[s as usize]);
        if p != NONE {
            self.next[p as usize] = n;
        } else {
            self.head = n;
        }
        if n != NONE {
            self.prev[n as usize] = p;
        } else {
            self.tail = p;
        }
        self.prev[s as usize] = NONE;
        self.next[s as usize] = NONE;
    }
    pub(crate) fn push_front(&mut self, s: u32) {
        self.ensure(s);
        self.prev[s as usize] = NONE;
        self.next[s as usize] = self.head;
        if self.head != NONE {
            self.prev[self.head as usize] = s;
        } else {
            self.tail = s;
        }
        self.head = s;
    }
    fn touch(&mut self, s: u32) {
        if self.head != s {
            self.unlink(s);
            self.push_front(s);
        }
    }
}

/// A Drain log template miner.
///
/// [`train`](Self::train) clusters lines and generalizes templates;
/// [`find`](Self::find) and [`parse`](Self::parse) match lines against the
/// learned templates without changing them. Matching takes `&self`, so a
/// trained `Drain` can be shared across threads (`Arc<Drain>`) or behind a
/// `RwLock` while training continues.
///
/// ```
/// use drain3::{Change, Config, Drain};
///
/// let mut drain = Drain::new(Config::default())?;
/// drain.train("connected to 10.0.0.1");
/// let t = drain.train("connected to 10.0.0.2");
/// assert_eq!(t.change, Change::TemplateChanged);
/// assert_eq!(drain.cluster(t.cluster_id).unwrap().template(), "connected to <*>");
///
/// let parsed = drain.parse("connected to 192.168.1.9").unwrap();
/// assert_eq!(parsed.params[0].value, "192.168.1.9");
/// # Ok::<(), drain3::Error>(())
/// ```
#[derive(Clone)]
pub struct Drain {
    pub(crate) cfg: Config,
    pub(crate) masker: Option<Masker>,
    pub(crate) seps: Separators,
    pub(crate) max_node_depth: usize,
    /// Root node for each token count, `NONE` when absent.
    pub(crate) roots: Vec<u32>,
    pub(crate) nodes: Vec<Node>,
    pub(crate) slots: Vec<Option<Cluster>>,
    pub(crate) free: Vec<u32>,
    /// Id to slot, kept only when clusters can be evicted (otherwise slot = id - 1).
    pub(crate) by_id: FxHashMap<u64, u32>,
    pub(crate) lru: Option<Lru>,
    pub(crate) interner: Interner,
    /// Leaf insertion counter (Drain3's leaf list order).
    pub(crate) seq: u64,
    pub(crate) counter: u64,
    pub(crate) live: usize,
}

impl fmt::Debug for Drain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Drain")
            .field("config", &self.cfg)
            .field("clusters", &self.live)
            .field("nodes", &self.nodes.len())
            .finish()
    }
}

/// Smallest `k` with `k / n >= th` in `f64`, the exact comparison Drain3 makes.
#[inline]
fn needed(n: usize, th: f64) -> usize {
    if n == 0 {
        return 0;
    }
    let nf = n as f64;
    let mut k = ((th * nf).ceil().max(0.0) as usize).min(n + 1);
    while k > 0 && ((k - 1) as f64 / nf) >= th {
        k -= 1;
    }
    while k <= n && (k as f64 / nf) < th {
        k += 1;
    }
    k
}

impl Drain {
    /// Create an empty miner. Fails on an invalid config or masking regex.
    pub fn new(cfg: Config) -> Result<Self, Error> {
        cfg.validate()?;
        let masker = Masker::new(&cfg.masking)?;
        let seps = Separators::new(&cfg.extra_delimiters);
        Ok(Self {
            max_node_depth: cfg.depth - 2,
            lru: cfg.max_clusters.map(|_| Lru::new()),
            cfg,
            masker,
            seps,
            roots: Vec::new(),
            nodes: Vec::new(),
            slots: Vec::new(),
            free: Vec::new(),
            by_id: FxHashMap::default(),
            interner: Interner::default(),
            seq: 0,
            counter: 0,
            live: 0,
        })
    }

    /// The configuration.
    pub fn config(&self) -> &Config {
        &self.cfg
    }

    /// Number of clusters.
    pub fn len(&self) -> usize {
        self.live
    }

    /// `true` before any line is trained.
    pub fn is_empty(&self) -> bool {
        self.live == 0
    }

    /// Cluster by id; `None` if unknown or evicted.
    pub fn cluster(&self, id: ClusterId) -> Option<&Cluster> {
        let slot = self.slot_of(id)?;
        self.slots.get(slot as usize)?.as_ref()
    }

    /// All clusters. Ordered by id unless `max_clusters` evicted some.
    pub fn clusters(&self) -> impl Iterator<Item = &Cluster> + '_ {
        self.slots.iter().flatten()
    }

    /// Mask (when configured) and tokenize a line the way training does.
    /// Tokens borrow the masked line, so they are returned owned.
    pub fn tokenize(&self, line: &str) -> Vec<String> {
        let prep = Prep::new(line, self.masker.as_ref(), &self.seps, false);
        let mut toks = Tokens::new();
        self.seps.split(&prep.text, &mut toks);
        toks.iter().map(|t| t.to_string()).collect()
    }

    /// Train on one line: join the most similar cluster (generalizing its
    /// template) or create a new one. Same as Drain3's `add_log_message`.
    pub fn train(&mut self, line: &str) -> Trained {
        let prep = Prep::new(line, self.masker.as_ref(), &self.seps, false);
        let mut toks = Tokens::new();
        self.seps.split(&prep.text, &mut toks);
        let (slot, change) = self.train_tokens(&toks);
        Trained {
            cluster_id: self.slot_cluster(slot).id,
            change,
        }
    }

    /// [`train`](Self::train), also returning the line's parameters against
    /// its (possibly updated) template.
    pub fn train_with_params<'a>(&mut self, line: &'a str) -> (Trained, Vec<Param<'a>>) {
        let prep = Prep::new(line, self.masker.as_ref(), &self.seps, true);
        let mut toks = Tokens::new();
        self.seps.split(&prep.text, &mut toks);
        let (slot, change) = self.train_tokens(&toks);
        let params = self.extract(slot, &toks, &prep);
        let t = Trained {
            cluster_id: self.slot_cluster(slot).id,
            change,
        };
        (t, params)
    }

    /// Cluster a line belongs to (all constant tokens equal), using tree
    /// search only. Never changes the miner. Same as Drain3's `match`.
    pub fn find(&self, line: &str) -> Option<ClusterId> {
        self.find_with(line, Search::Never)
    }

    /// [`find`](Self::find) with an explicit [`Search`] strategy.
    pub fn find_with(&self, line: &str, search: Search) -> Option<ClusterId> {
        let prep = Prep::new(line, self.masker.as_ref(), &self.seps, false);
        let mut toks = Tokens::new();
        self.seps.split(&prep.text, &mut toks);
        self.match_tokens(&toks, search)
            .map(|s| self.slot_cluster(s).id)
    }

    /// Match a line and extract its parameters, borrowed from `line`.
    pub fn parse<'a>(&self, line: &'a str) -> Option<Parsed<'a>> {
        self.parse_with(line, Search::Never)
    }

    /// [`parse`](Self::parse) with an explicit [`Search`] strategy.
    pub fn parse_with<'a>(&self, line: &'a str, search: Search) -> Option<Parsed<'a>> {
        let prep = Prep::new(line, self.masker.as_ref(), &self.seps, true);
        let mut toks = Tokens::new();
        self.seps.split(&prep.text, &mut toks);
        let slot = self.match_tokens(&toks, search)?;
        Some(Parsed {
            cluster_id: self.slot_cluster(slot).id,
            params: self.extract(slot, &toks, &prep),
        })
    }

    // ---- internals -------------------------------------------------------

    #[inline]
    fn slot_of(&self, id: ClusterId) -> Option<u32> {
        if self.lru.is_some() {
            self.by_id.get(&id.get()).copied()
        } else {
            u32::try_from(id.get() - 1).ok()
        }
    }

    #[inline]
    fn slot_cluster(&self, slot: u32) -> &Cluster {
        self.slots[slot as usize]
            .as_ref()
            .expect("live slot holds a cluster")
    }

    fn match_tokens(&self, toks: &[&str], search: Search) -> Option<u32> {
        let mut line = LineIds::new(toks);
        match search {
            Search::Never => self.tree_search(&mut line),
            Search::Fallback => self
                .tree_search(&mut line)
                .or_else(|| self.full_search(&mut line)),
            Search::Always => self.full_search(&mut line),
        }
    }

    fn train_tokens(&mut self, toks: &[&str]) -> (u32, Change) {
        let mut line = LineIds::new(toks);
        let found = self.leaf(toks).and_then(|leaf| {
            let node = &self.nodes[leaf as usize];
            let need = needed(toks.len(), self.cfg.sim_threshold);
            let at = self.best_train(&node.clusters, node.hint as usize, &mut line, need)?;
            self.nodes[leaf as usize].hint = at as u32;
            Some(self.nodes[leaf as usize].clusters[at].slot)
        });
        if let Some(slot) = found {
            let change = self.merge(slot, &mut line);
            if let Some(lru) = self.lru.as_mut() {
                lru.touch(slot);
            }
            (slot, change)
        } else {
            (self.create(toks), Change::Created)
        }
    }

    fn extract<'a>(&self, slot: u32, toks: &[&str], prep: &Prep<'a>) -> Vec<Param<'a>> {
        let c = self.slot_cluster(slot);
        let mut out = Vec::with_capacity(c.param_count() + 2);
        let mut fi = 0;
        for (i, tok) in toks.iter().enumerate() {
            if fi < c.fixed.len() && c.fixed[fi].pos as usize == i {
                fi += 1;
                prep.masked_values(tok, |value, rule| {
                    out.push(Param {
                        value,
                        mask: Some(rule),
                    })
                });
            } else {
                out.push(Param {
                    value: prep.original(tok),
                    mask: None,
                });
            }
        }
        out
    }

    /// Generalize a cluster's template with a line. Drain3's `create_template`.
    fn merge(&mut self, slot: u32, line: &mut LineIds) -> Change {
        let c = self.slots[slot as usize].as_ref().expect("live slot");
        let mut keep: SmallVec<[bool; 48]> = SmallVec::with_capacity(c.fixed.len());
        let mut differs = false;
        for f in c.fixed.iter() {
            let same = line.eq(f, &self.interner);
            differs |= !same;
            keep.push(same);
        }
        let c = self.slots[slot as usize].as_mut().expect("live slot");
        c.size += 1;
        if !differs {
            return Change::Unchanged;
        }
        let param = self.cfg.param_str.as_str();
        let mut fi = 0;
        let new_toks: SmallVec<[&str; 48]> = (0..c.len())
            .map(|i| {
                if fi < c.fixed.len() && c.fixed[fi].pos as usize == i {
                    fi += 1;
                    if keep[fi - 1] {
                        return c.token(i);
                    }
                    self.interner.release(c.token(i));
                }
                param
            })
            .collect();
        let mut rebuilt = Cluster::build(c.id, c.size, new_toks, param);
        for (dst, (src, _)) in rebuilt
            .fixed
            .iter_mut()
            .zip(c.fixed.iter().zip(&keep).filter(|(_, &k)| k))
        {
            dst.id = src.id;
        }
        rebuilt.leaf = c.leaf;
        *c = rebuilt;
        let mut entry = Entry::of(slot, c);
        let leaf = &mut self.nodes[c.leaf as usize].clusters;
        if let Some(at) = leaf.iter().position(|e| e.slot == slot) {
            entry.seq = leaf.remove(at).seq;
            leaf_insert(leaf, entry);
        }
        Change::TemplateChanged
    }

    /// Intern a new cluster's constant tokens.
    pub(crate) fn intern(interner: &mut Interner, c: &mut Cluster) {
        for k in 0..c.fixed.len() {
            let id = interner.acquire(c.token(c.fixed[k].pos as usize));
            c.fixed[k].id = id;
        }
    }

    fn create(&mut self, toks: &[&str]) -> u32 {
        if let (Some(max), Some(_)) = (self.cfg.max_clusters, self.lru.as_ref()) {
            if self.live >= max.get() {
                self.evict_lru();
            }
        }
        self.counter += 1;
        let id = ClusterId(NonZeroU64::new(self.counter).expect("counter starts at 1"));
        let mut cluster = Cluster::build(id, 1, toks.iter().copied(), &self.cfg.param_str);
        Self::intern(&mut self.interner, &mut cluster);
        let slot = match self.free.pop() {
            Some(s) => s,
            None => {
                self.slots.push(None);
                (self.slots.len() - 1) as u32
            }
        };
        cluster.leaf = self.add_to_tree(Entry::of(slot, &cluster), toks);
        self.slots[slot as usize] = Some(cluster);
        self.live += 1;
        if let Some(lru) = self.lru.as_mut() {
            lru.push_front(slot);
            self.by_id.insert(id.get(), slot);
        }
        slot
    }

    fn evict_lru(&mut self) {
        let Some(lru) = self.lru.as_mut() else {
            return;
        };
        let slot = lru.tail;
        if slot == NONE {
            return;
        }
        lru.unlink(slot);
        let c = self.slots[slot as usize].take().expect("lru slot is live");
        for f in c.fixed.iter() {
            self.interner.release(c.token(f.pos as usize));
        }
        self.nodes[c.leaf as usize]
            .clusters
            .retain(|e| e.slot != slot);
        self.by_id.remove(&c.id.get());
        self.free.push(slot);
        self.live -= 1;
    }

    fn new_node(&mut self) -> u32 {
        self.nodes.push(Node::new());
        (self.nodes.len() - 1) as u32
    }

    fn wildcard_child(&mut self, cur: u32) -> u32 {
        let w = self.nodes[cur as usize].wildcard;
        if w != NONE {
            return w;
        }
        let n = self.new_node();
        self.nodes[cur as usize].wildcard = n;
        n
    }

    fn new_child(&mut self, cur: u32, tok: &str) -> u32 {
        if tok == self.cfg.param_str {
            return self.wildcard_child(cur);
        }
        let n = self.new_node();
        self.nodes[cur as usize].children.insert(tok.into(), n);
        n
    }

    /// Drain3's `add_seq_to_prefix_tree`. Returns the leaf.
    fn add_to_tree(&mut self, mut entry: Entry, toks: &[&str]) -> u32 {
        entry.seq = self.seq;
        self.seq += 1;
        let tc = toks.len();
        if self.roots.len() <= tc {
            self.roots.resize(tc + 1, NONE);
        }
        if self.roots[tc] == NONE {
            self.roots[tc] = self.new_node();
        }
        let mut cur = self.roots[tc];
        if tc == 0 {
            self.nodes[cur as usize].clusters = vec![entry];
            return cur;
        }
        let max_children = self.cfg.max_children;
        for (i, tok) in toks.iter().enumerate() {
            let depth = i + 1;
            if depth >= self.max_node_depth || depth >= tc {
                leaf_insert(&mut self.nodes[cur as usize].clusters, entry);
                return cur;
            }
            let node = &self.nodes[cur as usize];
            let wild = node.wildcard;
            let len = node.child_count();
            let existing = if *tok == self.cfg.param_str {
                (wild != NONE).then_some(wild)
            } else {
                node.children.get(*tok).copied()
            };
            cur = match existing {
                Some(n) => n,
                None if self.cfg.parametrize_numeric_tokens && has_numbers(tok) => {
                    self.wildcard_child(cur)
                }
                None => {
                    if wild != NONE {
                        if len < max_children {
                            self.new_child(cur, tok)
                        } else {
                            wild
                        }
                    } else if len + 1 < max_children {
                        self.new_child(cur, tok)
                    } else {
                        self.wildcard_child(cur)
                    }
                }
            };
        }
        leaf_insert(&mut self.nodes[cur as usize].clusters, entry);
        cur
    }

    /// Drain3's `tree_search` at threshold 1 with wildcards counted.
    fn tree_search(&self, line: &mut LineIds) -> Option<u32> {
        let leaf = self.leaf(line.toks)?;
        self.best_exact(&self.nodes[leaf as usize].clusters, line)
    }

    /// The tree walk of Drain3's `tree_search`: the leaf node for `toks`.
    fn leaf(&self, toks: &[&str]) -> Option<u32> {
        let tc = toks.len();
        let root = *self.roots.get(tc)?;
        if root == NONE {
            return None;
        }
        if tc == 0 {
            return Some(root);
        }
        let mut cur = root;
        let limit = (self.max_node_depth - 1).min(tc - 1);
        let param = self.cfg.param_str.as_str();
        for tok in &toks[..limit] {
            let node = &self.nodes[cur as usize];
            let next = if *tok == param {
                node.wildcard
            } else {
                match node.children.get(*tok) {
                    Some(&n) => n,
                    None => node.wildcard,
                }
            };
            if next == NONE {
                return None;
            }
            cur = next;
        }
        Some(cur)
    }

    /// Drain3's `get_clusters_ids_for_seq_len` + `fast_match` at threshold 1.
    fn full_search(&self, line: &mut LineIds) -> Option<u32> {
        let tc = line.toks.len();
        let root = *self.roots.get(tc)?;
        if root == NONE {
            return None;
        }
        let mut all = Vec::new();
        self.collect(root, &mut all);
        // Drain3 order: leaves depth first, each in insertion order. Among
        // full matches the most wildcards wins, then the earliest.
        let mut best: Option<&Entry> = None;
        for e in &all {
            if best.is_some_and(|b| e.params <= b.params) {
                continue;
            }
            if self.full_match(e, line) {
                best = Some(e);
            }
        }
        best.map(|b| b.slot)
    }

    /// Clusters under `node` in Drain3's order: node first, then children in
    /// insertion order (node indices grow with insertion).
    fn collect(&self, node: u32, out: &mut Vec<Entry>) {
        let n = &self.nodes[node as usize];
        let start = out.len();
        out.extend_from_slice(&n.clusters);
        out[start..].sort_unstable_by_key(|e| e.seq);
        let mut kids: SmallVec<[u32; 16]> = n.children.values().copied().collect();
        if n.wildcard != NONE {
            kids.push(n.wildcard);
        }
        kids.sort_unstable();
        for k in kids {
            self.collect(k, out);
        }
    }

    /// Whether every constant token of `e` equals the line's token there.
    #[inline]
    fn full_match(&self, e: &Entry, line: &mut LineIds) -> bool {
        let nfixed = e.nfixed as usize;
        if nfixed == 0 {
            return true;
        }
        if !line.eq(&e.probe, &self.interner) {
            return false;
        }
        if nfixed == 1 {
            return true;
        }
        let c = self.slots[e.slot as usize]
            .as_ref()
            .expect("leaf entry is live");
        c.fixed[..nfixed - 1]
            .iter()
            .rev()
            .all(|f| line.eq(f, &self.interner))
    }

    /// Drain3's `fast_match` at threshold 1 with wildcards counted as
    /// matches: the full match with the most wildcards, ties to the earliest.
    /// Walks the leaf from the back (most wildcards first) and stops at the
    /// first full match once its group of equal wildcard count is done.
    #[inline]
    fn best_exact(&self, leaf: &[Entry], line: &mut LineIds) -> Option<u32> {
        let mut best: Option<&Entry> = None;
        for e in leaf.iter().rev() {
            if let Some(b) = best {
                if e.nfixed != b.nfixed {
                    break;
                }
            }
            // Within a group, later entries in this walk were inserted earlier.
            if self.full_match(e, line) {
                best = Some(e);
            }
        }
        best.map(|b| b.slot)
    }

    /// Drain3's `fast_match` for training: most matching constant tokens,
    /// ties to the most wildcards, then the earliest; `None` below `needed`.
    /// The leaf is sorted by constant-token count, so the walk stops once no
    /// remaining candidate can reach the best score. Entry `hint` is scored
    /// first to start with a high bar. Returns the index in `leaf`.
    #[inline]
    fn best_train(
        &self,
        leaf: &[Entry],
        hint: usize,
        line: &mut LineIds,
        needed: usize,
    ) -> Option<usize> {
        let mut best: Option<&Entry> = None;
        let mut best_at = 0;
        let mut best_sim = 0usize;
        if let Some(h) = leaf.get(hint) {
            let sim = self.similarity(h, line, needed);
            if sim >= needed {
                best = Some(h);
                best_at = hint;
                best_sim = sim;
            }
        }
        for (at, e) in leaf.iter().enumerate() {
            let nfixed = e.nfixed as usize;
            let req = match best {
                None => {
                    if nfixed < needed {
                        break;
                    }
                    needed
                }
                Some(b) => {
                    if nfixed < best_sim {
                        break;
                    }
                    let wins_tie = e.params > b.params || (e.params == b.params && e.seq < b.seq);
                    if wins_tie {
                        best_sim.max(needed)
                    } else {
                        (best_sim + 1).max(needed)
                    }
                }
            };
            if nfixed < req || (best.is_some() && at == best_at) {
                continue;
            }
            let sim = self.similarity(e, line, req);
            if sim >= req {
                best = Some(e);
                best_at = at;
                best_sim = sim;
            }
        }
        best.map(|_| best_at)
    }

    /// Matching constant tokens of `e`, exact when it is at least `req`
    /// (scoring stops early once `req` is out of reach).
    #[inline]
    fn similarity(&self, e: &Entry, line: &mut LineIds, req: usize) -> usize {
        let nfixed = e.nfixed as usize;
        if nfixed == 0 {
            return 0;
        }
        let mut sim = usize::from(line.eq(&e.probe, &self.interner));
        let mut remaining = nfixed - 1;
        if sim + remaining < req || remaining == 0 {
            return sim;
        }
        let c = self.slots[e.slot as usize]
            .as_ref()
            .expect("leaf entry is live");
        // Back to front: leading tokens are shared by the tree path, so
        // mismatches show up sooner at the end.
        for f in c.fixed[..nfixed - 1].iter().rev() {
            if line.eq(f, &self.interner) {
                sim += 1;
            }
            remaining -= 1;
            if sim + remaining < req {
                break;
            }
        }
        sim
    }
}

#[cfg(test)]
mod tests {
    use super::needed;
    use crate::{Config, Drain};

    #[test]
    fn interner_stays_bounded_under_eviction() {
        let mut d = Drain::new(Config {
            max_clusters: std::num::NonZeroUsize::new(4),
            ..Config::default()
        })
        .unwrap();
        for i in 0..10_000 {
            d.train(&format!("w{i}a w{i}b w{i}c"));
        }
        assert_eq!(d.len(), 4);
        assert!(d.interner.len() <= 4 * 3, "{}", d.interner.len());
    }

    #[test]
    fn needed_matches_float_division() {
        for n in 1..200usize {
            for th in [0.0, 0.1, 0.2, 0.3, 0.39, 0.4, 0.5, 0.6, 0.7, 0.9, 1.0] {
                let k = needed(n, th);
                let ok = |k: usize| (k as f64 / n as f64) >= th;
                if k <= n {
                    assert!(ok(k), "n={n} th={th} k={k}");
                }
                if k > 0 {
                    assert!(!ok(k - 1), "n={n} th={th} k={k}");
                }
            }
        }
    }
}
