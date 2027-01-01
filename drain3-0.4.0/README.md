# drain3

[![docs.rs](https://docs.rs/drain3/badge.svg)](https://docs.rs/drain3)
[![crates.io](https://img.shields.io/crates/v/drain3.svg)](https://crates.io/crates/drain3)
![License](https://img.shields.io/crates/l/drain3.svg)

The Drain log template miner in Rust. It produces the same clusters and templates as
[logpai/Drain3](https://github.com/logpai/Drain3) and is the fastest
implementation measured below.

```rust
use drain3::{Config, Drain, MaskingInstruction};

let mut drain = Drain::new(Config {
    masking: vec![MaskingInstruction::new(r"\d+\.\d+\.\d+\.\d+", "<IP>")],
    ..Config::default()
})
.expect("valid config");

for line in [
    "user alice logged in from 10.0.0.1 after 3 attempts",
    "user bob logged in from 10.0.0.7 after 1 attempts",
] {
    drain.train(line);
}

let parsed = drain.parse("user carol logged in from 10.9.8.7 after 2 attempts").unwrap();
assert_eq!(
    drain.cluster(parsed.cluster_id).unwrap().template(),
    "user <*> logged in from <IP> after <*> attempts"
);
let values: Vec<&str> = parsed.params.iter().map(|p| p.value).collect();
assert_eq!(values, ["carol", "10.9.8.7", "2"]); // slices of the input line
```

| | |
|---|---|
| `train(line)` | add a line; returns its cluster and whether the template changed |
| `train_with_params(line)` | the same, plus the line's parameters |
| `find(line)`, `find_with(line, Search)` | match without training (`&self`) |
| `parse(line)`, `parse_with(line, Search)` | match and extract parameters |
| `snapshot()`, `from_snapshot(..)` | persist and restore (also `serde`, behind the `serde` feature) |

Every Drain3 setting is supported: `depth`, `sim_threshold`, `max_children`,
`max_clusters` (LRU), `extra_delimiters`, `param_str`,
`parametrize_numeric_tokens`, masking, and the `never`/`fallback`/`always` match strategies.
Upgrading from 0.3: see [CHANGELOG.md](CHANGELOG.md).

## Comparison

These results were measured on an Apple M4 (24 GiB, macOS 27.0.1) with rustc 1.97.1, Go 1.27.3,
CPython 3.12.12, Node 26.13.0 and OpenJDK 21.0.13 (2026-11-08). The harness,
commands and raw results are in [`bench/compare/`](bench/compare/).

**Speed and memory.**
- Input: [BGL](https://github.com/logpai/loghub) (4,747,963 lines), raw.
- Settings: Drain3 defaults (depth 4, sim 0.4, max_children 100), no masking.
- *train* feeds every line to the training call. *match* then matches every line against the trained model.
- Times are the best of 5 runs; each run waits for a quiet machine (logpai/Drain3: 1 run).
- Memory is the peak RSS of a process that streams the file into training.

| implementation | language | train lines/s | match lines/s | peak RSS | clusters |
|---|---|--:|--:|--:|--:|
| **drain3 0.4** | Rust | **2,241,298** | **2,442,325** | 3.3 MiB | 842 |
| [axiomhq/drain3](https://github.com/axiomhq/drain3) | Go | 1,692,101 | 1,201,807 | 1,476 MiB ¹ | 842 |
| [vnvo/logdrain](https://github.com/vnvo/logdrain) | Rust | 1,254,615 | 1,482,082 | 2.5 MiB | 119 |
| [drain3-js](https://www.npmjs.com/package/drain3-js) | JavaScript | 1,253,858 | — | 203 MiB | 110 |
| [drain3 0.3.0](https://crates.io/crates/drain3/0.3.0) | Rust | 654,283 | 1,044,394 | 4.2 MiB | 842 |
| [benwtrent/drain-rs](https://github.com/benwtrent/drain-rs) | Rust | 452,783 | 1,150,685 | 3.1 MiB | 538 |
| [bric3/drain-java](https://github.com/bric3/drain-java) | Java | 439,301 | 250,123 | 292 MiB | 842 |
| [kloudmate/drain3](https://github.com/kloudmate/drain3) | Go | 338,555 | 151,644 | 19.7 MiB | 881 |
| [Jaeyo/go-drain3](https://github.com/Jaeyo/go-drain3) | Go | 312,939 | 137,298 | 20.0 MiB | 842 |
| [PalanQu/LoggingDrain](https://github.com/PalanQu/LoggingDrain) | Go | 293,947 | 227,758 | 20.1 MiB | 842 |
| [faceair/drain](https://github.com/faceair/drain) | Go | 234,999 | 100,556 | 20.8 MiB | 842 |
| [logpai/Drain3](https://github.com/logpai/Drain3) | Python | 26,509 | 9,654 | 24.4 MiB | 842 |

¹ axiomhq trains only on a batch, so the input stays in memory.

<p>
<img src="bench/compare/results/train.svg" alt="Training throughput" width="49%">
<img src="bench/compare/results/match.svg" alt="Matching throughput" width="49%">
</p>

**Accuracy.**
- Input: [Loghub-2k](https://github.com/logpai/loghub) (16 datasets, corrected ground truth).
- Settings: each dataset's logparser benchmark setting (regexes, depth, sim).
- Scores are means over the 16 datasets.
- *Identical* counts the datasets where an implementation gives every line
  the same cluster as logpai/Drain3 and ends with the same templates.

| implementation | grouping accuracy | parsing accuracy | templates (truth: 1352) | identical to Drain3 |
|---|--:|--:|--:|--:|
| **drain3 0.4** | **0.874** | **0.399** | **1913** | **16/16** |
| [logpai/Drain3](https://github.com/logpai/Drain3) | 0.874 | 0.399 | 1913 | 16/16 |
| [bric3/drain-java](https://github.com/bric3/drain-java) | 0.874 | 0.399 | 1912 | 15/16 |
| [kloudmate/drain3](https://github.com/kloudmate/drain3) | 0.873 | 0.399 | 1914 | 13/16 |
| [PalanQu/LoggingDrain](https://github.com/PalanQu/LoggingDrain) | 0.842 | 0.369 | 1902 | 13/16 |
| [axiomhq/drain3](https://github.com/axiomhq/drain3) | 0.834 | 0.399 | 1911 | 8/16 |
| [drain3 0.3.0](https://crates.io/crates/drain3/0.3.0) | 0.834 | 0.399 | 1911 | 11/16 |
| [faceair/drain](https://github.com/faceair/drain) | 0.834 | 0.399 | 1913 | 12/16 |
| [Jaeyo/go-drain3](https://github.com/Jaeyo/go-drain3) | 0.834 | 0.399 | 1913 | 12/16 |
| [benwtrent/drain-rs](https://github.com/benwtrent/drain-rs) | 0.807 | 0.196 | 2084 | 0/16 |
| [drain3-js](https://www.npmjs.com/package/drain3-js) | 0.750 | 0.316 | 1149 | 0/16 |
| [vnvo/logdrain](https://github.com/vnvo/logdrain) | 0.745 | 0.347 | 3801 | 1/16 |

Beyond Loghub, `bench/compare/parity.py --raw` runs 96 more cases against
logpai/Drain3: raw logs, the `fallback` and `always` strategies, LRU eviction,
and single- and multi-character delimiters. Every case gives identical results.

**Features.**

| | Drain3 settings | masking | `max_clusters` | match strategies | parameters | persistence | concurrent matching |
|---|---|---|---|---|---|---|---|
| **drain3 0.4** | all | ✓ (`$1` expansion) | LRU | ✓ | ✓ zero-copy | snapshot, serde | ✓ `&self`, `Send + Sync` |
| logpai/Drain3 | all | ✓ | LRU | ✓ | ✓ | file, Redis, Kafka | — |
| drain3 0.3.0 | most | ✓ | cap | — | ✓ | templates | ✓ |
| vnvo/logdrain | some | ✓ | per-leaf LRU | — | ✓ | ✓ | ✓ |
| benwtrent/drain-rs | some | grok | — | — | — | serde | — |
| axiomhq/drain3 | most | — | cap | — | ✓ | templates | ✓ (sessions) |
| kloudmate/drain3 | all | ✓ | LRU | ✓ | ✓ | ✓ | ✓ |
| Jaeyo/go-drain3 | all | — | LRU | ✓ | ✓ | ✓ | — |
| PalanQu/LoggingDrain | most | ✓ | LRU | never only | — | ✓ | ✓ (mutex) |
| faceair/drain | most | — | LRU | never only | — | — | — |
| bric3/drain-java | some | — | — | — | — | ✓ (Jackson) | — |
| drain3-js | most | ✓ | LRU | no match API | — | snapshot | n/a |

## License

Apache-2.0
