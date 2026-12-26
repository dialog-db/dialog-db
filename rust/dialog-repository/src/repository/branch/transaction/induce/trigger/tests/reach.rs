//! A derived trigger is read where the round's facts can have moved it and
//! not whole, and fires as if it were read whole.
//!
//! The comparison is [`triggered_matches`](super::super::triggered_matches)'
//! own: under test it reads the relation whole as well, for every firing,
//! and fails where the two differ. Here random programs give it rules of
//! each shape a trigger can stand on, over facts of the primary and of a
//! durable layer.

use anyhow::{Context as _, Result};
use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::rule::canonical::Label;
use dialog_query::{DeductiveRule, InductiveRule};
use serde_json::{Value as Json, json};

use super::super::super::oracle;
use super::{NOTES, PRIMARY, declared};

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

/// What the trigger, `doc/label`, is derived by.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Shape {
    /// The document's own title.
    Plain,
    /// The title of the document it links to.
    Join,
    /// Its own title, where it has no lock.
    Unless,
    /// The title of a document linked to that has no lock.
    JoinUnless,
    /// The title through another derived relation, of a document linked to.
    Deep,
    /// Its own title or that of a document linked to, by two rules.
    Two,
    /// The titles of the documents linked to, folded.
    Folded(&'static str),
    /// The greatest or the least title of each document linked to.
    Picked(&'static str),
    /// How many links a document with a title has, none among them.
    Optional,
    /// The number of titles of a document linked to, which a rule counts.
    Beneath,
    /// Its own title or the label of a document linked to.
    Cycle,
    /// Its own title, where no document links to it: a link that moves from
    /// it to another moves its label, and only the value the link had leads
    /// to it.
    BackUnless,
    /// How many titles the documents have that a document linking to it
    /// links to, found in the same way.
    BackOver,
}

const SHAPES: [Shape; 15] = [
    Shape::Plain,
    Shape::Join,
    Shape::Unless,
    Shape::JoinUnless,
    Shape::Deep,
    Shape::Two,
    Shape::Folded("count"),
    Shape::Folded("distinct"),
    Shape::Picked("max"),
    Shape::Picked("min"),
    Shape::Optional,
    Shape::Beneath,
    Shape::Cycle,
    Shape::BackUnless,
    Shape::BackOver,
];

impl Shape {
    /// Whether the label is what a fold makes: a number, or a set.
    fn folds(self) -> bool {
        matches!(
            self,
            Shape::Folded(_) | Shape::Optional | Shape::Beneath | Shape::BackOver
        )
    }
}

fn rules(shape: Shape) -> Result<Vec<DeductiveRule>> {
    let own = || json!([read("doc/title", "this", "is")]);
    let linked = |the| json!([read("doc/link", "this", "to"), read(the, "to", "is")]);
    let locked = |of| {
        let mut lock = read("doc/lock", of, "lock");
        lock["where"]["value"] = json!({ "?": {} });
        Some(lock)
    };
    let label = |when, unless, fold| derives("doc/label", when, unless, fold);
    Ok(match shape {
        Shape::Plain => vec![label(own(), None, None)?],
        Shape::Join => vec![label(linked("doc/title"), None, None)?],
        Shape::Unless => vec![label(own(), locked("this"), None)?],
        Shape::JoinUnless => vec![label(linked("doc/title"), locked("to"), None)?],
        Shape::Deep => vec![
            derives("doc/name", own(), None, None)?,
            label(linked("doc/name"), None, None)?,
        ],
        Shape::Two => vec![
            label(own(), None, None)?,
            label(linked("doc/title"), None, None)?,
        ],
        Shape::Folded(fold) => vec![label(linked("doc/title"), None, Some(fold))?],
        Shape::Picked(pick) => {
            let mut when = linked("doc/title");
            when[1]["assert"]["with"]["value"]["pick"] = json!(pick);
            vec![label(when, None, None)?]
        }
        Shape::Optional => {
            let link = json!({
                "assert": { "the": { "symbol:": "doc/link" }, "cardinality": "many", "optional": true },
                "where": { "of": var("this"), "is": var("is") }
            });
            let when = json!([read("doc/title", "this", "title"), link]);
            vec![label(when, None, Some("count"))?]
        }
        Shape::Beneath => {
            let mut when = linked("doc/count");
            when[1]["assert"]["with"]["value"] =
                json!({ "the": "doc/count", "cardinality": "one" });
            let counts = json!({
                "deduce": [{
                    "attribute": { "the": "doc/label", "cardinality": "many" },
                    "of": var("this"),
                    "is": var("is")
                }],
                "when": when
            });
            let counts: DeduceDescriptor = serde_json::from_value(counts)?;
            vec![
                derives("doc/count", own(), None, Some("count"))?,
                counts.compile()?,
            ]
        }
        Shape::Cycle => vec![
            label(own(), None, None)?,
            label(linked("doc/label"), None, None)?,
        ],
        Shape::BackUnless => {
            let mut link = read("doc/link", "from", "this");
            link["where"]["this"] = json!({ "?": {} });
            vec![label(own(), Some(link), None)?]
        }
        Shape::BackOver => {
            let when = json!([
                read("doc/link", "from", "this"),
                read("doc/link", "from", "to"),
                read("doc/title", "to", "is")
            ]);
            vec![label(when, None, Some("count"))?]
        }
    })
}

/// What the effect reads beside its trigger.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Beside {
    Nothing,
    /// A link of the document, which fires nothing.
    Link,
    /// The trigger again, at any other document of the same label.
    Trigger,
}

/// On `doc/label`, copies it into `log/seen`.
fn effect(shape: Shape, beside: Beside) -> Result<InductiveRule> {
    let label = |of| {
        let mut on = read("doc/label", of, "seen");
        if shape.folds() {
            on["assert"]["with"]["value"] = json!({ "the": "doc/label", "cardinality": "one" });
        }
        on
    };
    let mut when = vec![label("this")];
    match beside {
        Beside::Nothing => {}
        Beside::Link => when.push(read("doc/link", "this", "to")),
        Beside::Trigger => when.push(label("other")),
    }
    let mut seen = json!({ "the": "log/seen", "as": "text:", "cardinality": "many" });
    if shape.folds() {
        seen = json!({ "the": "log/seen", "cardinality": "many" });
    }
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": seen } },
        "when": when
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some("doc/label".into()),
    })?)
}

/// One to three random writes over five documents: a title or a link, of one
/// value or of many, a lock, or the retraction of one.
fn step(random: &mut Random) -> Result<Changes> {
    let mut changes = Changes::new();
    for _ in 0..=random.below(3) {
        let of = format!("doc:{}", random.below(5)).parse()?;
        let (the, is) = match random.below(5) {
            0 | 1 => ("doc/title", Value::String(format!("t{}", random.below(4)))),
            2 | 3 => (
                "doc/link",
                Value::Entity(format!("doc:{}", random.below(5)).parse()?),
            ),
            _ => ("doc/lock", Value::String("on".into())),
        };
        let the = the.parse()?;
        let cardinality = match random.below(2) {
            0 => Cardinality::One,
            _ => Cardinality::Many,
        };
        let layer = [PRIMARY, NOTES][random.below(2)];
        match (random.below(4), layer) {
            (0, PRIMARY) => changes.dissociate(the, of, is),
            (0, layer) => changes.dissociate_in(layer.parse()?, the, of, is),
            (_, PRIMARY) => changes.associate(the, of, is, cardinality),
            (_, layer) => changes.associate_in(layer.parse()?, the, of, is, cardinality),
        }
    }
    Ok(changes)
}

/// Every shape under random programs, each commit's firings compared with
/// those of the relation read whole. A relation on a cycle, one a fold lies
/// beneath, and a commit a rule comes or goes with, are read whole, and
/// nothing else is.
#[dialog_common::test]
async fn it_fires_where_a_derived_trigger_moved_as_if_read_whole() -> Result<()> {
    for (at, shape) in SHAPES.into_iter().enumerate() {
        for (seed, beside) in [Beside::Nothing, Beside::Link, Beside::Trigger]
            .into_iter()
            .cycle()
            .take(6)
            .enumerate()
        {
            let case = format!("{shape:?} beside {beside:?}, seed {seed}");
            let mut random = Random(1398 + 100 * at as u64 + seed as u64);
            let (operator, peer) = test_session_with_peer().await;
            let branch = declared(&operator, &peer).await?;
            let mut transaction = branch.transaction().assert(effect(shape, beside)?);
            for rule in rules(shape).context(case.clone())? {
                transaction = transaction.assert(rule);
            }
            transaction.commit().publish().perform(&operator).await?;
            branch.refresh(&operator).await?;
            let stack = branch.stack().perform(&operator).await?;
            let mut other = false;
            for turn in 0..14 {
                let _ = oracle::take_full_firings();
                let write = step(&mut random)?;
                let moves = seed >= 3 && random.below(4) == 0;
                if moves {
                    // One more rule deriving the label comes, or goes again.
                    let lock = json!([read("doc/lock", "this", "is")]);
                    let rule = derives("doc/label", lock, None, None)?;
                    let transaction = stack.transaction().assert(write);
                    let transaction = match other {
                        true => transaction.retract(rule),
                        false => transaction.assert(rule),
                    };
                    transaction.commit().publish().perform(&operator).await?;
                    other = !other;
                } else {
                    stack.assert(write).perform(&operator).await?;
                }
                let whole = oracle::take_full_firings();
                if !moves && !matches!(shape, Shape::Cycle | Shape::Beneath) {
                    assert_eq!(whole, 0, "{case}, turn {turn}: the relation was read whole");
                }
            }
        }
    }
    Ok(())
}
