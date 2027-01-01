//! Behavior tests. Cases marked "Drain3" are ported from logpai/Drain3's
//! tests/test_drain.py; bench/compare/parity.py checks full datasets.

use std::num::NonZeroUsize;

use drain3::{Change, Cluster, Config, Drain, Error, MaskingInstruction, Param, Search};

fn drain(cfg: Config) -> Drain {
    Drain::new(cfg).unwrap()
}

fn template(d: &Drain, line: &str) -> String {
    let id = d.find(line).expect("line matches");
    d.cluster(id).unwrap().template().to_string()
}

fn values<'a>(params: &[Param<'a>]) -> Vec<&'a str> {
    params.iter().map(|p| p.value).collect()
}

const SSHD: &[&str] = &[
    "Dec 10 07:07:38 LabSZ sshd[24206]: input_userauth_request: invalid user test9 [preauth]",
    "Dec 10 07:08:28 LabSZ sshd[24208]: input_userauth_request: invalid user webmaster [preauth]",
    "Dec 10 09:12:32 LabSZ sshd[24490]: Failed password for invalid user ftpuser from 0.0.0.0 port 62891 ssh2",
    "Dec 10 09:12:35 LabSZ sshd[24492]: Failed password for invalid user pi from 0.0.0.0 port 49289 ssh2",
    "Dec 10 09:12:44 LabSZ sshd[24501]: Failed password for invalid user ftpuser from 0.0.0.0 port 60836 ssh2",
    "Dec 10 07:28:03 LabSZ sshd[24245]: input_userauth_request: invalid user pgadmin [preauth]",
];

#[test]
fn drain3_add_log_message() {
    let mut d = drain(Config::default());
    let want = [
        ("Dec 10 07:07:38 LabSZ sshd[24206]: input_userauth_request: invalid user test9 [preauth]", Change::Created),
        ("Dec 10 <*> LabSZ <*> input_userauth_request: invalid user <*> [preauth]", Change::TemplateChanged),
        ("Dec 10 09:12:32 LabSZ sshd[24490]: Failed password for invalid user ftpuser from 0.0.0.0 port 62891 ssh2", Change::Created),
        ("Dec 10 <*> LabSZ <*> Failed password for invalid user <*> from 0.0.0.0 port <*> ssh2", Change::TemplateChanged),
        ("Dec 10 <*> LabSZ <*> Failed password for invalid user <*> from 0.0.0.0 port <*> ssh2", Change::Unchanged),
        ("Dec 10 <*> LabSZ <*> input_userauth_request: invalid user <*> [preauth]", Change::Unchanged),
    ];
    for (line, (tpl, change)) in SSHD.iter().zip(want) {
        let t = d.train(line);
        assert_eq!(t.change, change, "{line}");
        assert_eq!(d.cluster(t.cluster_id).unwrap().template(), tpl);
    }
    assert_eq!(d.len(), 2);
    assert_eq!(d.clusters().map(Cluster::size).sum::<u64>(), 6);
}

#[test]
fn drain3_add_log_message_sim_75() {
    let mut d = drain(Config {
        sim_threshold: 0.75,
        ..Config::default()
    });
    for l in SSHD {
        d.train(l);
    }
    let mut got: Vec<_> = d
        .clusters()
        .map(|c| (c.template().to_string(), c.size()))
        .collect();
    got.sort();
    let mut want = vec![
        (SSHD[0].to_string(), 1),
        (SSHD[1].to_string(), 1),
        (SSHD[5].to_string(), 1),
        (
            "Dec 10 <*> LabSZ <*> Failed password for invalid user <*> from 0.0.0.0 port <*> ssh2"
                .to_string(),
            3,
        ),
    ];
    want.sort();
    assert_eq!(got, want);
}

#[test]
fn drain3_short_message() {
    let mut d = drain(Config::default());
    assert_eq!(d.train("hello").change, Change::Created);
    assert_eq!(d.train("hello").change, Change::Unchanged);
    assert_eq!(d.train("otherword").change, Change::Created);
    let got: Vec<_> = d.clusters().map(|c| (c.template(), c.size())).collect();
    assert_eq!(got, [("hello", 2), ("otherword", 1)]);
}

#[test]
fn drain3_max_clusters() {
    let mut d = drain(Config {
        max_clusters: NonZeroUsize::new(1),
        ..Config::default()
    });
    let lines = [
        "A format 1",
        "A format 2",
        "B format 1",
        "B format 2",
        "A format 3",
    ];
    let want = [
        "A format 1",
        "A format <*>",
        "B format 1",
        "B format <*>",
        "A format 3",
    ];
    for (l, w) in lines.iter().zip(want) {
        let t = d.train(l);
        assert_eq!(d.cluster(t.cluster_id).unwrap().template(), w);
    }
    assert_eq!(d.len(), 1);
}

#[test]
fn drain3_max_clusters_lru_multiple_leaf_nodes() {
    let mut d = drain(Config {
        max_clusters: NonZeroUsize::new(2),
        param_str: "*".into(),
        ..Config::default()
    });
    let lines = [
        "A A A", "A A B", "B A A", "B A B", "C A A", "C A B", "B A A", "A A A",
    ];
    let want = [
        "A A A", "A A *", "B A A", "B A *", "C A A", "C A *", "B A *", "A A A",
    ];
    for (l, w) in lines.iter().zip(want) {
        let t = d.train(l);
        assert_eq!(d.cluster(t.cluster_id).unwrap().template(), w, "{l}");
    }
}

#[test]
fn drain3_max_clusters_lru_single_leaf_node() {
    let mut d = drain(Config {
        max_clusters: NonZeroUsize::new(2),
        param_str: "*".into(),
        ..Config::default()
    });
    let lines = [
        "A A A", "A A B", "A B A", "A B B", "A C A", "A C B", "A B A", "A A A",
    ];
    let want = [
        "A A A", "A A *", "A B A", "A B *", "A C A", "A C *", "A B *", "A A A",
    ];
    let want_ids = [1, 1, 2, 2, 3, 3, 2, 4];
    for ((l, w), id) in lines.iter().zip(want).zip(want_ids) {
        let t = d.train(l);
        assert_eq!(d.cluster(t.cluster_id).unwrap().template(), w, "{l}");
        assert_eq!(t.cluster_id.get(), id, "{l}");
    }
    // Ids are never reused after eviction; 2 and 4 survive (checked against Drain3).
    let mut ids: Vec<u64> = d.clusters().map(|c| c.id().get()).collect();
    ids.sort();
    assert_eq!(ids, [2, 4]);
}

#[test]
fn drain3_match_only() {
    let mut d = drain(Config::default());
    for l in ["aa aa aa", "aa aa bb", "aa aa cc", "xx yy zz"] {
        d.train(l);
    }
    assert_eq!(d.find("aa aa tt").map(|c| c.get()), Some(1));
    assert_eq!(d.find("xx yy zz").map(|c| c.get()), Some(2));
    assert_eq!(d.find("xx yy rr"), None);
    assert_eq!(d.find("nothing"), None);
}

#[test]
fn drain3_match_strategies() {
    // "Hello <*>" is created after the tree routed "Hello" under the literal
    // child, so tree search misses lines whose second token is unseen.
    let mut d = drain(Config {
        depth: 4,
        sim_threshold: 0.7,
        ..Config::default()
    });
    d.train("Hello World");
    d.train("Hello 123");
    let hello = d.find("Hello World").unwrap();
    assert_eq!(d.find_with("Hello World", Search::Always), Some(hello));
    assert_eq!(d.find_with("Bye World", Search::Fallback), None);
}

#[test]
fn empty_lines_share_one_cluster() {
    let mut d = drain(Config::default());
    let a = d.train("");
    let b = d.train("   \t ");
    assert_eq!(a.cluster_id, b.cluster_id);
    assert_eq!(b.change, Change::Unchanged);
    assert!(d.cluster(a.cluster_id).unwrap().is_empty());
    assert_eq!(d.find(""), Some(a.cluster_id));
}

#[test]
fn python_whitespace_semantics() {
    let mut d = drain(Config::default());
    // \x1c..\x1f are whitespace for Python's str.split(); so are NBSP and U+3000.
    let t = d.train("a\x1fb\u{a0}c\u{3000}d  e");
    assert_eq!(d.cluster(t.cluster_id).unwrap().len(), 5);
    assert_eq!(d.tokenize("é\u{2003}ü x"), ["é", "ü", "x"]);
}

#[test]
fn literal_param_token_is_a_wildcard() {
    let mut d = drain(Config::default());
    let t = d.train("value <*> seen");
    let c = d.cluster(t.cluster_id).unwrap();
    assert!(c.is_param(1));
    assert_eq!(c.param_count(), 1);
    assert_eq!(template(&d, "value 42 seen"), "value <*> seen");
}

#[test]
fn parse_extracts_wildcards_zero_copy() {
    let mut d = drain(Config::default());
    d.train("connection from 10.0.0.1 timeout after 5000ms");
    d.train("connection from 10.0.0.2 timeout after 3000ms");
    let line = String::from("connection from 192.168.1.1 timeout after 42ms");
    let p = d.parse(&line).unwrap();
    assert_eq!(values(&p.params), ["192.168.1.1", "42ms"]);
    // Borrowed from the input line.
    let base = line.as_ptr() as usize;
    let at = p.params[0].value.as_ptr() as usize - base;
    assert_eq!(&line[at..at + 11], "192.168.1.1");
    assert!(d.parse("no such line").is_none());
}

#[test]
fn train_with_params_reflects_updated_template() {
    let mut d = drain(Config::default());
    let (_, p) = d.train_with_params("user alice logged in");
    assert!(p.is_empty());
    let (t, p) = d.train_with_params("user bob logged in");
    assert_eq!(t.change, Change::TemplateChanged);
    assert_eq!(values(&p), ["bob"]);
}

fn num_rule() -> MaskingInstruction {
    MaskingInstruction::new(r"\d+", "<NUM>")
}

#[test]
fn masking_collapses_values_and_keeps_originals() {
    let mut d = drain(Config {
        masking: vec![num_rule()],
        ..Config::default()
    });
    d.train("user 1001 logged in from port 8080");
    d.train("user 2002 logged in from port 9090");
    assert_eq!(d.len(), 1);
    assert_eq!(
        template(&d, "user 3 logged in from port 7"),
        "user <NUM> logged in from port <NUM>"
    );
    let p = d.parse("user 3003 logged in from port 7070").unwrap();
    assert_eq!(
        p.params,
        [
            Param {
                value: "3003",
                mask: Some(0)
            },
            Param {
                value: "7070",
                mask: Some(0)
            }
        ]
    );
}

#[test]
fn without_masking_numbers_are_wildcards() {
    let mut d = drain(Config::default());
    d.train("user 1001 logged in from port 8080");
    d.train("user 2002 logged in from port 9090");
    let p = d.parse("user 3003 logged in from port 7070").unwrap();
    assert_eq!(
        p.params,
        [
            Param {
                value: "3003",
                mask: None
            },
            Param {
                value: "7070",
                mask: None
            }
        ]
    );
}

#[test]
fn masking_rules_apply_in_order() {
    let mut d = drain(Config {
        masking: vec![
            MaskingInstruction::new(r"\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b", "<IP>"),
            num_rule(),
        ],
        ..Config::default()
    });
    d.train("connection from 10.0.0.1 took 5 ms");
    d.train("connection from 10.0.0.2 took 9 ms");
    assert_eq!(
        template(&d, "connection from 192.168.1.1 took 3 ms"),
        "connection from <IP> took <NUM> ms"
    );
    let p = d.parse("connection from 192.168.1.1 took 3 ms").unwrap();
    assert_eq!(values(&p.params), ["192.168.1.1", "3"]);
    assert_eq!(p.params[0].mask, Some(0));
    assert_eq!(p.params[1].mask, Some(1));
}

#[test]
fn masking_capture_expansion_keeps_context_out_of_values() {
    let mut d = drain(Config {
        masking: vec![MaskingInstruction::new(
            r"(^|[^\w])(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)",
            "${1}<NUM>",
        )],
        ..Config::default()
    });
    d.train("worker thread-0 code=-1 took 42.5ms on user_0");
    d.train("worker thread-3 code=-7 took 13.0ms on user_0");
    assert_eq!(d.len(), 1);
    let line = "worker thread-9 code=-2 took 88.0ms on user_0";
    assert_eq!(
        template(&d, line),
        "worker thread-<NUM> code=<NUM> took <NUM>ms on user_0"
    );
    let p = d.parse(line).unwrap();
    // The re-emitted boundary character (`-`, `=`, ` `) is not part of a value.
    assert_eq!(values(&p.params), ["9", "-2", "88.0"]);
}

#[test]
fn masked_wildcard_token_reports_original() {
    let mut d = drain(Config {
        masking: vec![num_rule()],
        ..Config::default()
    });
    d.train("took 5ms in stage a");
    d.train("took 7s in stage b");
    let p = d.parse("took 12h in stage c").unwrap();
    assert_eq!(template(&d, "took 12h in stage c"), "took <*> in stage <*>");
    assert_eq!(values(&p.params), ["12h", "c"]);
}

#[test]
fn multi_char_delimiters_map_back_to_original() {
    let mut d = drain(Config {
        extra_delimiters: vec![", ".into(), "=".into()],
        ..Config::default()
    });
    d.train("k=v1, x=1");
    d.train("k=v2, x=2");
    let p = d.parse("k=abc, x=99").unwrap();
    assert_eq!(values(&p.params), ["abc", "99"]);
    assert_eq!(template(&d, "k=z, x=3"), "k <*> x <*>");
}

#[test]
fn single_char_delimiters() {
    let mut d = drain(Config {
        extra_delimiters: vec!["_".into(), "é".into()],
        ..Config::default()
    });
    let t = d.train("a_b c");
    assert_eq!(d.cluster(t.cluster_id).unwrap().template(), "a b c");
    assert_eq!(d.tokenize("xéy_z"), ["x", "y", "z"]);
}

#[test]
fn invalid_configs_are_rejected() {
    let bad = |cfg: Config| Drain::new(cfg).unwrap_err();
    assert!(matches!(
        bad(Config {
            depth: 2,
            ..Config::default()
        }),
        Error::InvalidDepth(2)
    ));
    assert!(matches!(
        bad(Config {
            sim_threshold: 1.5,
            ..Config::default()
        }),
        Error::InvalidSimThreshold(_)
    ));
    assert!(matches!(
        bad(Config {
            max_children: 0,
            ..Config::default()
        }),
        Error::InvalidMaxChildren(0)
    ));
    assert!(matches!(
        bad(Config {
            param_str: "a b".into(),
            ..Config::default()
        }),
        Error::InvalidParamStr(_)
    ));
    let e = bad(Config {
        masking: vec![MaskingInstruction::new("(", "<X>")],
        ..Config::default()
    });
    assert!(matches!(e, Error::InvalidMaskingRegex { .. }));
    assert!(e.to_string().contains("invalid masking regex"));
}

#[test]
fn max_children_routes_overflow_to_wildcard() {
    let mut d = drain(Config {
        max_children: 3,
        sim_threshold: 0.9,
        ..Config::default()
    });
    for w in ["alpha", "beta", "gamma", "delta", "epsilon"] {
        d.train(&format!("{w} event happened"));
    }
    // alpha and beta got literal children, the rest share the wildcard child.
    assert_eq!(d.len(), 5);
    for w in ["alpha", "beta", "gamma", "delta", "epsilon"] {
        let line = format!("{w} event happened");
        assert_eq!(template(&d, &line), line);
    }
}

#[test]
fn drain_is_send_sync_and_matches_concurrently() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Drain>();
    let mut d = drain(Config::default());
    for i in 0..100 {
        d.train(&format!("request {i} served in {}ms", i * 3));
    }
    let d = std::sync::Arc::new(d);
    let hs: Vec<_> = (0..4)
        .map(|t| {
            let d = d.clone();
            std::thread::spawn(move || {
                for i in 0..1000 {
                    let line = format!("request {} served in {}ms", i + t, i);
                    let p = d.parse(&line).unwrap();
                    assert_eq!(p.params.len(), 2);
                }
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
}

#[test]
fn snapshot_roundtrip_is_exact() {
    let cfg = Config {
        max_clusters: NonZeroUsize::new(3),
        masking: vec![num_rule()],
        ..Config::default()
    };
    let mut a = drain(cfg);
    let lines = [
        "A x 1", "A y 2", "B x 1", "C z", "D z q", "B y 2", "E e e", "A x 9", "C z",
    ];
    for l in &lines[..6] {
        a.train(l);
    }
    let mut b = Drain::from_snapshot(a.snapshot()).unwrap();
    assert_eq!(a.snapshot(), b.snapshot());
    for l in &lines[6..] {
        assert_eq!(a.train(l), b.train(l), "{l}");
    }
    assert_eq!(a.snapshot(), b.snapshot());
}

#[test]
fn snapshot_rejects_corruption() {
    let mut a = drain(Config::default());
    a.train("a b c");
    a.train("a b d");
    let mut s = a.snapshot();
    s.nodes[0].wildcard = Some(999);
    assert!(matches!(
        Drain::from_snapshot(s),
        Err(Error::InvalidSnapshot(_))
    ));
    let mut s = a.snapshot();
    s.version = 99;
    assert!(Drain::from_snapshot(s).is_err());
}

#[cfg(feature = "serde")]
#[test]
fn serde_json_roundtrip() {
    let mut a = drain(Config::default());
    for l in SSHD {
        a.train(l);
    }
    let json = serde_json::to_string(&a).unwrap();
    let b: Drain = serde_json::from_str(&json).unwrap();
    assert_eq!(a.snapshot(), b.snapshot());
    assert_eq!(b.find(SSHD[4]), a.find(SSHD[4]));
}
