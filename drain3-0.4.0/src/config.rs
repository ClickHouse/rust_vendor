use std::fmt;
use std::num::NonZeroUsize;

/// A regex rule applied to each line before tokenization.
///
/// Every match of `pattern` is replaced by `mask` (for example `<NUM>` or
/// `<IP>`), so high-cardinality values collapse into one stable token. Rules
/// run in order; put specific patterns (UUID, IP) before generic ones (number).
///
/// `mask` expands capture references (`$1`, `${name}`; `$$` is a literal `$`).
/// Pattern `(^|[^\w])(-?\d+)` with mask `${1}<NUM>` keeps the boundary
/// character: `code=-1` becomes `code=<NUM>`, `thread-0` becomes `thread-<NUM>`.
///
/// Equivalent to `logpai/Drain3`'s `MaskingInstruction(pattern, mask_with)`
/// with the `<`/`>` prefix and suffix written into `mask`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MaskingInstruction {
    /// Regular expression ([`regex`] syntax) matched against the line.
    pub pattern: String,
    /// Replacement for each match.
    pub mask: String,
}

impl MaskingInstruction {
    /// Shorthand constructor.
    pub fn new(pattern: impl Into<String>, mask: impl Into<String>) -> Self {
        Self {
            pattern: pattern.into(),
            mask: mask.into(),
        }
    }
}

/// How [`Drain::find_with`](crate::Drain::find_with) searches for a cluster.
///
/// Same three strategies as `logpai/Drain3`'s `full_search_strategy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Search {
    /// Tree search only. Fastest; can miss a cluster whose prefix path was
    /// routed differently when it was created.
    #[default]
    Never,
    /// Tree search, then a scan of every cluster with the same token count if
    /// the tree search found nothing.
    Fallback,
    /// Always scan every cluster with the same token count and pick the best.
    Always,
}

/// Parameters of the Drain algorithm.
///
/// Defaults match `logpai/Drain3` (`depth = 4`, `sim_threshold = 0.4`,
/// `max_children = 100`, unlimited clusters, `<*>`, numeric tokens routed to
/// the wildcard branch).
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(default))]
pub struct Config {
    /// Depth of the prefix tree, counting the root and the token-count layer.
    /// `depth - 2` leading tokens are used to route a line. Must be `>= 3`.
    pub depth: usize,
    /// Fraction of a cluster's constant tokens a line must share to join it
    /// during training. In `[0, 1]`.
    pub sim_threshold: f64,
    /// Maximum children of an inner tree node (the wildcard child included).
    /// Must be `>= 1`.
    pub max_children: usize,
    /// Keep at most this many clusters; the least recently trained one is
    /// evicted. `None` keeps every cluster.
    pub max_clusters: Option<NonZeroUsize>,
    /// Extra token separators, applied (in order) in addition to whitespace.
    pub extra_delimiters: Vec<String>,
    /// Wildcard token used in templates. Non-empty, no whitespace.
    pub param_str: String,
    /// Route tokens containing a digit to the wildcard branch of the tree.
    pub parametrize_numeric_tokens: bool,
    /// Masking rules applied to each line before tokenization, in order.
    pub masking: Vec<MaskingInstruction>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            depth: 4,
            sim_threshold: 0.4,
            max_children: 100,
            max_clusters: None,
            extra_delimiters: Vec::new(),
            param_str: "<*>".to_string(),
            parametrize_numeric_tokens: true,
            masking: Vec::new(),
        }
    }
}

impl Config {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        if self.depth < 3 {
            return Err(Error::InvalidDepth(self.depth));
        }
        if !(0.0..=1.0).contains(&self.sim_threshold) {
            return Err(Error::InvalidSimThreshold(self.sim_threshold));
        }
        if self.max_children < 1 {
            return Err(Error::InvalidMaxChildren(self.max_children));
        }
        if self.param_str.is_empty() || self.param_str.chars().any(crate::tokenize::is_space) {
            return Err(Error::InvalidParamStr(self.param_str.clone()));
        }
        Ok(())
    }
}

/// Errors returned by this crate.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// `depth` is below 3.
    InvalidDepth(usize),
    /// `sim_threshold` is outside `[0, 1]`.
    InvalidSimThreshold(f64),
    /// `max_children` is 0.
    InvalidMaxChildren(usize),
    /// `param_str` is empty or contains whitespace.
    InvalidParamStr(String),
    /// A masking pattern failed to compile.
    InvalidMaskingRegex {
        /// The offending pattern.
        pattern: String,
        /// The regex compile error.
        source: regex::Error,
    },
    /// A snapshot is inconsistent (corrupt or from an incompatible version).
    InvalidSnapshot(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::InvalidDepth(d) => write!(f, "depth must be >= 3, got {d}"),
            Error::InvalidSimThreshold(t) => {
                write!(f, "sim_threshold must be in [0, 1], got {t}")
            }
            Error::InvalidMaxChildren(n) => write!(f, "max_children must be >= 1, got {n}"),
            Error::InvalidParamStr(s) => {
                write!(
                    f,
                    "param_str must be non-empty without whitespace, got {s:?}"
                )
            }
            Error::InvalidMaskingRegex { pattern, source } => {
                write!(f, "invalid masking regex {pattern:?}: {source}")
            }
            Error::InvalidSnapshot(why) => write!(f, "invalid snapshot: {why}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::InvalidMaskingRegex { source, .. } => Some(source),
            _ => None,
        }
    }
}
