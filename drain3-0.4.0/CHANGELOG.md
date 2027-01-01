# Changelog

## 0.4.0

A rewrite. The crate now implements [logpai/Drain3]'s algorithm exactly:
on the 16 Loghub-2k datasets, and on 96 parity cases with masking, LRU,
extra delimiters and every match strategy, it gives the same cluster for
every line and the same templates as Drain3 0.9.11. On BGL it trains 3.4× and matches 2.3× faster than 0.3.0.
`bench/compare/` contains the comparison against other implementations.

### Breaking changes

| 0.3.0 | 0.4.0 |
|---|---|
| `Matcher::new(cfg)` (panics on a bad regex) | `Drain::new(cfg)?` (returns `Error`) |
| `drain3::train(&lines, cfg)?` | `Drain::new(cfg)?`, then `drain.train(line)` for each line |
| `m.add_log_message(line)? -> Template` | `drain.train(line) -> Trained { cluster_id, change }` |
| `m.match_line(line) -> (id, Vec<String>, bool)` | `drain.parse(line) -> Option<Parsed { cluster_id, params }>` (params borrow from `line`) |
| `m.match_id(line) -> Option<usize>` | `drain.find(line) -> Option<ClusterId>` |
| `m.templates()`, `template_for_id(id)` | `drain.clusters()`, `drain.cluster(id)` |
| `Template::tokens()` / `is_param(i)` | `Cluster::template()`, `tokens()`, `token(i)`, `is_param(i)` |
| `matcher_from_templates(cfg, &templates)` | `drain.snapshot()` / `Drain::from_snapshot(snap)` (or serde with the `serde` feature) |
| `Config::builder()...build()` | `Config { .., ..Config::default() }` |
| `Config.similarity_threshold` | `Config.sim_threshold` |
| `Config.max_clusters: usize` (stops creating clusters) | `Config.max_clusters: Option<NonZeroUsize>` (evicts the least recently used cluster, as Drain3 does) |
| `Config.param_string: Arc<str>` | `Config.param_str: String` |
| `match_threshold`, `max_tokens`, `max_bytes`, `enable_match_prefilter` | removed: Drain3 has no such limits, and matching is always exact |
| `stride_sample` | removed |

`MaskingInstruction { pattern, mask }` is unchanged, and `$1` and `${name}` in `mask` still
expand capture groups. `MaskingInstruction::new(pattern, mask)` was added.

### Behavior changes

- Templates and cluster assignment now follow Drain3 exactly, so some
  templates differ from 0.3.0 (accuracy on Loghub-2k: grouping 0.834 → 0.874).
- The default `sim_threshold` is now 0.4, Drain3's default (it was 0.5).
  Set `sim_threshold: 0.5` to keep the old grouping.
- Long lines are no longer rejected. 0.3.0 failed on lines with more than 64 tokens or 1024 bytes.
- Tokens are split on any Unicode whitespace (Python `str.split()`), not only on ASCII spaces.
- Cluster ids start at 1 and are never reused.

### Added

- `Drain::train_with_params`: trains and returns the line's parameters in one pass.
- `Param { value, mask }`: `value` is a slice of the original line. `mask`
  holds the index of the masking rule that produced it.
- `Search::{Never, Fallback, Always}`: Drain3's `full_search_strategy`.
- `Change::{Created, TemplateChanged, Unchanged}`.
- `Snapshot`, a validated persisted form, plus `serde` support behind the `serde` feature.
- `Drain` is `Send + Sync`, and matching takes `&self`.

### Removed dependencies

`bon`, `fastrand`, `snafu`, `string-interner`.

[logpai/Drain3]: https://github.com/logpai/Drain3
