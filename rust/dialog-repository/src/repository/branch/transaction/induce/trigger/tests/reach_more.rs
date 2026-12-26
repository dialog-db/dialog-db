//! Random programs for #1837 with shapes its own test lacks: chains, picks and
//! folds over derived relations, and rules that write onto what a link leads to
//! (`back*`). Two replicas that pull, two layers, a rule that comes and goes.
//! `SEEDS` says how many of each.
use super::super::super::oracle;
use super::{NOTES, PRIMARY, declare};
use crate::Download;
use crate::helpers::test_repo;
use anyhow::{Context as _, Result};
use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::rule::canonical::Label;
use dialog_query::{DeductiveRule, InductiveRule};
use serde_json::{Value as Json, json};

/// A small generator, so a program is its seed.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % bound as u64) as usize
    }
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `the` of `of`, bound to `is`, both variables.
fn read(the: &str, of: &str, is: &str) -> Json {
    let kind = if the == "doc/link" {
        "entity:"
    } else {
        "text:"
    };
    json!({
        "assert": { "with": { "value": { "the": the, "as": kind } } },
        "where": { "this": var(of), "value": var(is) }
    })
}

/// The rule deriving `the` of `?this` as `?is`, folded by `fold` where one is
/// given, where `when` holds.
fn derives(
    the: &str,
    when: Json,
    unless: Option<Json>,
    fold: Option<&str>,
) -> Result<DeductiveRule> {
    let mut head = json!({
        "attribute": {
            "the": the,
            "as": "text:",
            "cardinality": if fold.is_some() { "one" } else { "many" }
        },
        "of": var("this"),
        "is": var("is")
    });
    if let Some(fold) = fold {
        // What a fold makes is not of the type of what it folds.
        head["attribute"] = json!({ "the": the, "cardinality": "one" });
        head["fold"] = json!({ "apply": fold });
    }
    let mut rule = json!({ "deduce": [head], "when": when });
    if let Some(unless) = unless {
        rule["unless"] = json!([unless]);
    }
    let descriptor: DeduceDescriptor = serde_json::from_value(rule)?;
    Ok(descriptor.compile()?)
}

const NAMES: [&str; 17] = [
    "three",
    "three-joined",
    "unless-derived",
    "max-of-derived",
    "max-beneath",
    "count-of-derived",
    "one-by-two",
    "unless-count",
    "distinct-deep",
    "min-own-many",
    "two-heads",
    "back",
    "back-count",
    "back-unless",
    "back-unless-title",
    "back-over",
    "back-derived-count",
];

fn one(the: &str, when: Json) -> Result<DeductiveRule> {
    let d: DeduceDescriptor = serde_json::from_value(
        json!({ "deduce": [{ "attribute": { "the": the, "as": "text:", "cardinality": "one" }, "of": var("this"), "is": var("is") }], "when": when }),
    )?;
    Ok(d.compile()?)
}

fn rules(shape: &str) -> Result<Vec<DeductiveRule>> {
    let own = |the| json!([read(the, "this", "is")]);
    let linked = |the| json!([read("doc/link", "this", "to"), read(the, "to", "is")]);
    let blank = |the, of| {
        let mut r = read(the, of, "x");
        r["where"]["value"] = json!({ "?": {} });
        Some(r)
    };
    let picked = |the, pick| {
        let mut w = linked(the);
        w[1]["assert"]["with"]["value"]["pick"] = json!(pick);
        w
    };
    let back = |the| json!([read("doc/link", "from", "this"), read(the, "from", "is")]);
    let linker = || {
        let mut r = read("doc/link", "x", "this");
        r["where"]["this"] = json!({ "?": {} });
        Some(r)
    };
    let l = "doc/label";
    Ok(match shape {
        "three" => vec![
            derives("doc/a", own("doc/title"), None, None)?,
            derives("doc/b", own("doc/a"), None, None)?,
            derives(l, own("doc/b"), None, None)?,
        ],
        "three-joined" => vec![
            derives("doc/a", linked("doc/title"), None, None)?,
            derives("doc/b", linked("doc/a"), None, None)?,
            derives(l, linked("doc/b"), None, None)?,
        ],
        "unless-derived" => vec![
            derives(
                "doc/held",
                json!([read("doc/link", "this", "to"), read("doc/lock", "to", "is")]),
                None,
                None,
            )?,
            derives(l, linked("doc/title"), blank("doc/held", "to"), None)?,
        ],
        "max-of-derived" => vec![
            derives("doc/a", linked("doc/title"), None, None)?,
            derives(l, picked("doc/a", "max"), None, None)?,
        ],
        "max-beneath" => vec![
            derives("doc/a", picked("doc/title", "max"), None, None)?,
            derives(l, linked("doc/a"), None, None)?,
        ],
        "count-of-derived" => vec![
            derives("doc/a", linked("doc/title"), None, None)?,
            derives(l, linked("doc/a"), None, Some("count"))?,
        ],
        "one-by-two" => vec![one(l, own("doc/title"))?, one(l, linked("doc/title"))?],
        "unless-count" => vec![
            derives("doc/a", linked("doc/title"), blank("doc/lock", "to"), None)?,
            derives(l, own("doc/a"), blank("doc/lock", "this"), Some("count"))?,
        ],
        "distinct-deep" => vec![
            derives("doc/a", own("doc/title"), blank("doc/lock", "this"), None)?,
            derives(l, linked("doc/a"), None, Some("distinct"))?,
        ],
        "min-own-many" => vec![derives("doc/a", linked("doc/title"), None, None)?, {
            let mut w = own("doc/a");
            w[0]["assert"]["with"]["value"]["pick"] = json!("min");
            derives(l, w, None, None)?
        }],
        "two-heads" => vec![
            derives(
                "doc/a",
                linked("doc/title"),
                blank("doc/lock", "this"),
                None,
            )?,
            derives(l, own("doc/a"), None, None)?,
            derives(l, linked("doc/a"), None, None)?,
        ],
        "back" => vec![derives(l, back("doc/title"), None, None)?],
        "back-count" => vec![derives(l, back("doc/title"), None, Some("count"))?],
        "back-unless" => vec![derives(l, own("doc/title"), linker(), None)?],
        "back-unless-title" => vec![
            derives("doc/held", back("doc/lock"), None, None)?,
            derives(l, own("doc/title"), blank("doc/held", "this"), None)?,
        ],
        "back-over" => vec![derives(
            l,
            json!([
                read("doc/link", "from", "this"),
                read("doc/link", "from", "to"),
                read("doc/title", "to", "is")
            ]),
            None,
            Some("count"),
        )?],
        "back-derived-count" => vec![
            derives("doc/a", back("doc/title"), None, None)?,
            derives(l, linked("doc/a"), None, Some("count"))?,
        ],
        _ => unreachable!(),
    })
}
fn folds(shape: &str) -> bool {
    matches!(
        shape,
        "count-of-derived"
            | "unless-count"
            | "distinct-deep"
            | "back-count"
            | "back-over"
            | "back-derived-count"
    )
}

/// `into` is what the effect writes: `log/seen`, or `doc/lock`, which some
/// triggers are derived from.
fn effect(shape: &str, beside: usize, into: &str) -> Result<InductiveRule> {
    let label = |of| {
        let mut on = read("doc/label", of, "seen");
        if folds(shape) || shape == "one-by-two" {
            on["assert"]["with"]["value"] = json!({ "the": "doc/label", "cardinality": "one" });
            if shape == "one-by-two" {
                on["assert"]["with"]["value"]["as"] = json!("text:");
            }
        }
        on
    };
    let mut when = vec![label("this")];
    match beside {
        1 => when.push(read("doc/link", "this", "to")),
        2 => when.push(label("other")),
        _ => {}
    }
    let mut seen = json!({ "the": into, "as": "text:", "cardinality": "many" });
    if folds(shape) {
        seen = json!({ "the": into, "cardinality": "many" });
    }
    let rule: InductiveRule =
        serde_json::from_value(json!({ "assert!": { "with": { "seen": seen } }, "when": when }))?;
    Ok(rule.labeled(Label {
        trigger: Some("doc/label".into()),
    })?)
}

fn step(random: &mut Random, layers: usize) -> Result<Changes> {
    let mut changes = Changes::new();
    for _ in 0..=random.below(4) {
        let of = format!("doc:{}", random.below(5)).parse()?;
        let (the, is) = match random.below(6) {
            0 | 1 => ("doc/title", Value::String(format!("t{}", random.below(4)))),
            2..=4 => (
                "doc/link",
                Value::Entity(format!("doc:{}", random.below(5)).parse()?),
            ),
            _ => ("doc/lock", Value::String("on".into())),
        };
        let the = the.parse()?;
        let cardinality = [Cardinality::One, Cardinality::Many][random.below(2)];
        let layer = [PRIMARY, NOTES, "memory:other"][random.below(layers)];
        match (random.below(3), layer) {
            (0, PRIMARY) => changes.dissociate(the, of, is),
            (0, layer) => changes.dissociate_in(layer.parse()?, the, of, is),
            (_, PRIMARY) => changes.associate(the, of, is, cardinality),
            (_, layer) => changes.associate_in(layer.parse()?, the, of, is, cardinality),
        }
    }
    Ok(changes)
}

#[dialog_common::test]
async fn zz_more() -> Result<()> {
    let seeds: u64 = std::env::var("SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(12);
    let mut bad = Vec::new();
    for (at, shape) in NAMES.into_iter().enumerate() {
        let (mut commits, mut wholes) = (0, 0);
        for seed in 0..seeds {
            let into = if seed % 4 == 3 && !folds(shape) {
                "doc/lock"
            } else {
                "log/seen"
            };
            let case = format!("{shape} seed {seed} into {into}");
            let run = std::panic::AssertUnwindSafe(async {
                let mut random = Random(7 + 1000 * at as u64 + seed);
                let (operator, peer) = test_session_with_peer().await;
                let repo = test_repo(&operator, &peer).await;
                let mut both = Vec::new();
                for name in ["main", "other"] {
                    let branch = repo.branch(name).open().perform(&operator).await?;
                    both.push(branch);
                }
                declare(&both[0], &operator).await?;
                both[0]
                    .transaction()
                    .assert(crate::LayerDeclaration::new(
                        "memory:other".parse()?,
                        crate::LayerType::Branch,
                    ))
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await?;
                both[0].refresh(&operator).await?;
                let mut transaction =
                    both[0]
                        .transaction()
                        .assert(effect(shape, seed as usize % 3, into)?);
                let mut late = rules(shape).context(case.clone())?;
                // The last rule comes later, on one replica alone.
                let last = if seed % 2 == 1 { late.pop() } else { None };
                for rule in late {
                    transaction = transaction.assert(rule);
                }
                transaction.commit().publish().perform(&operator).await?;
                both[0].refresh(&operator).await?;
                both[1]
                    .pull(Download::MinimalRanges)
                    .from(&both[0])
                    .perform(&operator)
                    .await?;
                both[1].refresh(&operator).await?;
                let mut there = false;
                let (mut commits, mut wholes) = (0, 0);
                for turn in 0..24 {
                    let on = random.below(2);
                    if random.below(4) == 0 {
                        both[on]
                            .pull(Download::MinimalRanges)
                            .from(&both[1 - on])
                            .perform(&operator)
                            .await?;
                        both[on].refresh(&operator).await?;
                    }
                    if let Some(rule) = &last
                        && (turn == 3 || random.below(9) == 0)
                    {
                        let transaction = both[1].transaction();
                        let transaction = match there {
                            true => transaction.retract(rule.clone()),
                            false => transaction.assert(rule.clone()),
                        };
                        there = !there;
                        transaction.commit().publish().perform(&operator).await?;
                        both[1].refresh(&operator).await?;
                        continue;
                    }
                    let _ = oracle::take_full_firings();
                    let write = step(&mut random, 3)?;
                    if random.below(4) == 0 {
                        // Of the branch alone: the layer is met later.
                        both[on]
                            .transaction()
                            .assert(step(&mut random, 1)?)
                            .commit()
                            .publish()
                            .perform(&operator)
                            .await?;
                    } else {
                        let stack = both[on].stack().perform(&operator).await?;
                        stack.assert(write).perform(&operator).await?;
                    }
                    both[on].refresh(&operator).await?;
                    commits += 1;
                    wholes += usize::from(oracle::take_full_firings() > 0);
                }
                anyhow::Ok((commits, wholes))
            });
            match futures_util::FutureExt::catch_unwind(run).await {
                Ok(Ok((c, w))) => {
                    commits += c;
                    wholes += w;
                }
                Ok(Err(error)) => {
                    println!("ZZ error {case}: {error:#}");
                    bad.push(case);
                }
                Err(_) => {
                    println!("ZZ differs {case}");
                    bad.push(case);
                }
            }
        }
        println!("ZZ {shape}: {commits} commits, {wholes} with a whole read");
    }
    assert!(bad.is_empty(), "{bad:#?}");
    Ok(())
}
