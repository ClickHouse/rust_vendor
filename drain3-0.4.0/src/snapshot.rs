//! Plain-data snapshot of a [`Drain`], for persistence.
//!
//! With the `serde` feature, [`Drain`] itself implements `Serialize` and
//! `Deserialize` through [`Snapshot`], so any serde format works:
//! `serde_json::to_string(&drain)`, `bincode`, `postcard`, ...

use rustc_hash::FxHashMap;

use crate::config::{Config, Error};
use crate::drain::{Cluster, ClusterId, Drain, Lru, Node, NONE};

/// Current snapshot format version.
pub const SNAPSHOT_VERSION: u32 = 1;

/// Everything needed to restore a [`Drain`] exactly, including the prefix
/// tree (whose shape depends on training history) and the LRU order.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Snapshot {
    /// Format version, [`SNAPSHOT_VERSION`].
    pub version: u32,
    /// Configuration.
    pub config: Config,
    /// Last assigned cluster id.
    pub counter: u64,
    /// Root node per token count.
    pub roots: Vec<Option<u32>>,
    /// Tree nodes, in creation order.
    pub nodes: Vec<SnapshotNode>,
    /// Clusters, most recently used first.
    pub clusters: Vec<SnapshotCluster>,
}

/// A prefix tree node.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SnapshotNode {
    /// `(token, child node)` in insertion order, wildcard excluded.
    pub children: Vec<(String, u32)>,
    /// Wildcard child.
    pub wildcard: Option<u32>,
    /// Cluster ids stored at this node, in order.
    pub clusters: Vec<u64>,
}

/// A cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SnapshotCluster {
    /// Cluster id.
    pub id: u64,
    /// Lines trained into it.
    pub size: u64,
    /// Template, tokens joined by single spaces.
    pub template: String,
}

fn bad(why: impl Into<String>) -> Error {
    Error::InvalidSnapshot(why.into())
}

impl Drain {
    /// Capture the full state.
    pub fn snapshot(&self) -> Snapshot {
        let nodes = self
            .nodes
            .iter()
            .map(|n| {
                let mut children: Vec<(String, u32)> = n
                    .children
                    .iter()
                    .map(|(k, &v)| (k.to_string(), v))
                    .collect();
                children.sort_unstable_by_key(|&(_, v)| v);
                SnapshotNode {
                    children,
                    wildcard: (n.wildcard != NONE).then_some(n.wildcard),
                    clusters: {
                        // Insertion order, which is what Drain3 stores.
                        let mut es = n.clusters.clone();
                        es.sort_unstable_by_key(|e| e.seq);
                        es
                    }
                    .iter()
                    .map(|e| self.slots[e.slot as usize].as_ref().expect("live").id.get())
                    .collect(),
                }
            })
            .collect();
        let to_snap = |c: &Cluster| SnapshotCluster {
            id: c.id.get(),
            size: c.size,
            template: c.text.clone(),
        };
        let clusters = match &self.lru {
            Some(lru) => {
                let mut out = Vec::with_capacity(self.live);
                let mut s = lru.head;
                while s != NONE {
                    out.push(to_snap(self.slots[s as usize].as_ref().expect("live")));
                    s = lru.next[s as usize];
                }
                out
            }
            None => self.clusters().map(to_snap).collect(),
        };
        Snapshot {
            version: SNAPSHOT_VERSION,
            config: self.cfg.clone(),
            counter: self.counter,
            roots: self
                .roots
                .iter()
                .map(|&r| (r != NONE).then_some(r))
                .collect(),
            nodes,
            clusters,
        }
    }

    /// Restore from a snapshot. Validates it against itself and the config.
    pub fn from_snapshot(snap: Snapshot) -> Result<Self, Error> {
        if snap.version != SNAPSHOT_VERSION {
            return Err(bad(format!("unsupported version {}", snap.version)));
        }
        let mut d = Drain::new(snap.config)?;
        let n_nodes = snap.nodes.len();
        let check = |i: u32| -> Result<u32, Error> {
            if (i as usize) < n_nodes {
                Ok(i)
            } else {
                Err(bad(format!("node index {i} out of range")))
            }
        };
        if d.lru.is_none() {
            // Without eviction, slot = id - 1 must hold.
            for (i, c) in snap.clusters.iter().enumerate() {
                if c.id != i as u64 + 1 {
                    return Err(bad("cluster ids must be 1..=n without max_clusters"));
                }
            }
        } else if let Some(max) = d.cfg.max_clusters {
            if snap.clusters.len() > max.get() {
                return Err(bad("more clusters than max_clusters"));
            }
        }
        let mut slot_of: FxHashMap<u64, u32> = FxHashMap::default();
        for (slot, c) in snap.clusters.iter().enumerate() {
            if c.id == 0 || c.id > snap.counter {
                return Err(bad(format!("cluster id {} out of range", c.id)));
            }
            if slot_of.insert(c.id, slot as u32).is_some() {
                return Err(bad(format!("duplicate cluster id {}", c.id)));
            }
            let id = ClusterId::new(c.id).expect("non-zero");
            let toks = if c.template.is_empty() {
                Vec::new()
            } else {
                c.template.split(' ').collect()
            };
            let mut cl = Cluster::build(id, c.size, toks, &d.cfg.param_str);
            Drain::intern(&mut d.interner, &mut cl);
            d.slots.push(Some(cl));
        }
        d.nodes = Vec::with_capacity(n_nodes);
        for n in &snap.nodes {
            let mut node = Node {
                wildcard: match n.wildcard {
                    Some(w) => check(w)?,
                    None => NONE,
                },
                ..Node::default()
            };
            for (k, v) in &n.children {
                node.children.insert(k.as_str().into(), check(*v)?);
            }
            for id in &n.clusters {
                let slot = *slot_of
                    .get(id)
                    .ok_or_else(|| bad(format!("node references unknown cluster {id}")))?;
                let c = d.slots[slot as usize].as_mut().expect("just built");
                if c.leaf != NONE {
                    return Err(bad(format!("cluster {id} stored in two nodes")));
                }
                c.leaf = d.nodes.len() as u32;
                let mut e = crate::drain::Entry::of(slot, c);
                e.seq = d.seq;
                d.seq += 1;
                crate::drain::leaf_insert(&mut node.clusters, e);
            }
            d.nodes.push(node);
        }
        if let Some(c) = d.slots.iter().flatten().find(|c| c.leaf == NONE) {
            return Err(bad(format!("cluster {} not in the tree", c.id)));
        }
        d.roots = snap
            .roots
            .iter()
            .map(|r| r.map_or(Ok(NONE), check))
            .collect::<Result<_, _>>()?;
        for (tc, &r) in d.roots.iter().enumerate() {
            if r == NONE {
                continue;
            }
            let mut stack = vec![r];
            let mut visited = 0usize;
            while let Some(n) = stack.pop() {
                visited += 1;
                if visited > n_nodes {
                    return Err(bad("tree has a cycle"));
                }
                let node = &d.nodes[n as usize];
                for e in &node.clusters {
                    if d.slots[e.slot as usize].as_ref().expect("live").len() != tc {
                        return Err(bad("cluster token count does not match its root"));
                    }
                }
                stack.extend(node.children.values().copied());
                if node.wildcard != NONE {
                    stack.push(node.wildcard);
                }
            }
        }
        d.counter = snap.counter;
        d.live = d.slots.len();
        if let Some(lru) = d.lru.as_mut() {
            *lru = Lru {
                prev: Vec::new(),
                next: Vec::new(),
                head: NONE,
                tail: NONE,
            };
            for slot in (0..d.slots.len() as u32).rev() {
                lru.push_front(slot);
            }
            d.by_id = slot_of;
        }
        Ok(d)
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for Drain {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.snapshot().serialize(s)
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for Drain {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let snap = Snapshot::deserialize(d)?;
        Drain::from_snapshot(snap).map_err(serde::de::Error::custom)
    }
}
