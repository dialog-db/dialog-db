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
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::rule::canonical::Label;
use dialog_query::{ConceptConclusion, DeductiveRule, InductiveRule, Parameters, Term, Type};
use serde_json::{Value as Json, json};

use super::super::super::oracle;
use super::{NOTES, PRIMARY, declared, guard};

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
    let kind = if ["doc/link", "doc/pin"].contains(&the) {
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
        "assert!": { "with": { "seen": &seen } },
        "when": when,
        "unless": guard("seen", seen)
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

/// Many documents link to one, which gets a new title: the effect fires at each
/// of them, and the labels are not read whole, however many they are. Past 256
/// what it logged there is: its guard reads that, and so many entities changed
/// in the round that wrote them.
#[dialog_common::test]
async fn it_fires_at_every_document_linked_to_a_hub_without_reading_the_rest() -> Result<()> {
    for (linked, whole) in [(200, 0), (300, 1)] {
        fires_at_a_hub(linked, whole).await?;
    }
    Ok(())
}

/// Many documents link to one, which gets a new title, and the label is of the
/// few that pin one of them: the many are only on the way to it, so past 64 of
/// them the labels are read whole, which are few.
#[dialog_common::test]
async fn it_reads_the_few_whole_that_many_linked_to_a_hub_are_on_the_way_to() -> Result<()> {
    for (linked, whole) in [(60, 0), (200, 1)] {
        fires_past_a_hub(linked, whole).await?;
    }
    Ok(())
}

/// What a document links to, its title: the rule body.
fn linked_title() -> Json {
    json!([
        read("doc/link", "this", "to"),
        read("doc/title", "to", "is")
    ])
}

/// The effect fires at each of `linked` documents, and `whole` firings read a
/// relation whole.
async fn fires_at_a_hub(linked: usize, whole: usize) -> Result<()> {
    let label = derives("doc/label", linked_title(), None, None)?;
    fires_by_a_hub((linked, linked), whole, vec![label], Vec::new()).await
}

/// The effect fires at the four documents that pin one of the `linked`.
async fn fires_past_a_hub(linked: usize, whole: usize) -> Result<()> {
    let when = json!([read("doc/pin", "this", "to"), read("doc/name", "to", "is")]);
    let rules = vec![
        derives("doc/name", linked_title(), None, None)?,
        derives("doc/label", when, None, None)?,
    ];
    let pins = (0..4).map(|at| (format!("doc:pin{at}"), format!("doc:{at}")));
    fires_by_a_hub((linked, 4), whole, rules, pins.collect()).await
}

/// `linked` documents link to one, some pin another (`pins`), and the label is
/// derived by `rules`: with the title of the one, the effect fires at `fires`.
async fn fires_by_a_hub(
    (linked, fires): (usize, usize),
    whole: usize,
    rules: Vec<DeductiveRule>,
    pins: Vec<(String, String)>,
) -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let branch = declared(&operator, &peer).await?;
    let title = |is: &str| -> Result<Changes> {
        let (the, is) = ("doc/title".parse()?, Value::String(is.into()));
        let mut changes = Changes::new();
        changes.associate(the, "doc:hub".parse()?, is, Cardinality::One);
        Ok(changes)
    };
    let mut links = title("before")?;
    for at in 0..linked {
        let hub = Value::Entity("doc:hub".parse()?);
        let of = format!("doc:{at}").parse()?;
        links.associate("doc/link".parse()?, of, hub, Cardinality::One);
    }
    for (of, to) in pins {
        let to = Value::Entity(to.parse()?);
        links.associate("doc/pin".parse()?, of.parse()?, to, Cardinality::One);
    }
    let mut written = branch.transaction();
    for rule in rules {
        written = written.assert(rule);
    }
    written
        .assert(effect(Shape::Join, Beside::Nothing)?)
        .assert(links)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;

    let _ = oracle::take_full_firings();
    stack.assert(title("after")?).perform(&operator).await?;
    assert_eq!(oracle::take_full_firings(), whole, "{linked} linked");
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("seen".into(), Term::Constant(Value::String("after".into())));
    let seen = json!({ "the": "log/seen", "as": "text:", "cardinality": "many" });
    let predicate = serde_json::from_value(json!({ "with": { "seen": seen } }))?;
    let fired: Vec<ConceptConclusion> = stack
        .query()
        .select(ConceptQuery { predicate, terms })
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(fired.len(), fires);
    Ok(())
}

/// `the` of `of` read as an integer, bound to `is`.
fn integer(the: &str, of: &str, is: &str) -> Json {
    let mut read = read(the, of, is);
    read["assert"]["with"]["value"]["as"] = json!("integer:");
    read
}

/// A number written through its attribute's type fires an effect on what is
/// derived of it where the type reads another number, and not where it reads
/// the one the cell holds already: a 4 over a stored 4.3. At the document
/// written and at one that links to it, neither of them by reading the
/// relation whole, whichever layer the number is written into.
#[dialog_common::test]
async fn it_fires_for_a_number_written_through_its_type_only_where_it_moved() -> Result<()> {
    for layer in [PRIMARY, NOTES, "session:"] {
        let fires = fires_for_a_number_that_moved(layer);
        fires.await.with_context(|| layer.to_owned())?;
    }
    Ok(())
}

async fn fires_for_a_number_that_moved(layer: &str) -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let branch = declared(&operator, &peer).await?;
    let derives = |when: Json| -> Result<DeductiveRule> {
        let rule: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{
                "attribute": { "the": "doc/label", "as": "integer:", "cardinality": "many" },
                "of": var("this"),
                "is": var("is")
            }],
            "when": when
        }))?;
        Ok(rule.compile()?)
    };
    let seen = json!({ "the": "log/seen", "as": "integer:", "cardinality": "many" });
    let effect: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": &seen } },
        "when": [integer("doc/label", "this", "seen"), read("doc/kind", "this", "kind")],
        "unless": guard("seen", seen.clone())
    }))?;
    let effect = effect.labeled(Label {
        trigger: Some("doc/label".into()),
    })?;
    let mut link = Changes::new();
    let to = Value::Entity("doc:0".parse()?);
    link.associate("doc/link".parse()?, "doc:1".parse()?, to, Cardinality::One);
    // The effect requires a kind, so taking out what it logged wakes nothing.
    for of in ["doc:0", "doc:1"] {
        let kind = Value::String("note".into());
        link.associate("doc/kind".parse()?, of.parse()?, kind, Cardinality::One);
    }
    branch
        .transaction()
        .assert(derives(json!([integer("doc/size", "this", "is")]))?)
        .assert(derives(json!([
            read("doc/link", "this", "to"),
            integer("doc/size", "to", "is")
        ]))?)
        .assert(effect)
        .assert(link)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;

    let through: Type = serde_json::from_value(json!("integer:"))?;
    let write = |is: Value, lens: Option<Type>| -> Result<Changes> {
        let mut changes = Changes::new();
        let (the, of) = ("doc/size".parse()?, "doc:0".parse()?);
        match layer {
            PRIMARY => changes.associate_through(the, of, is, Cardinality::One, lens),
            layer => {
                changes.associate_through_in(layer.parse()?, the, of, is, Cardinality::One, lens);
            }
        }
        Ok(changes)
    };
    // What the effect logged since the last time, taken out again, so that
    // the same number logged once more is seen.
    let logged = async || -> Result<Vec<(String, Value)>> {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("seen".into(), Term::var("seen"));
        let predicate = serde_json::from_value(json!({ "with": { "seen": seen } }))?;
        let rows: Vec<ConceptConclusion> = stack
            .query()
            .select(ConceptQuery { predicate, terms })
            .perform(&operator)
            .try_vec()
            .await?;
        let (mut found, mut taken) = (Vec::new(), Changes::new());
        for row in rows {
            let seen = row.source().value_of("seen").context("a number")?.clone();
            taken.dissociate("log/seen".parse()?, row.entity().clone(), seen.clone());
            found.push((row.entity().to_string(), seen));
        }
        stack.assert(taken).perform(&operator).await?;
        found.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(found)
    };
    let both = |is: i64| ["doc:0", "doc:1"].map(|of| (of.to_owned(), Value::SignedInt(is.into())));

    let _ = oracle::take_full_firings();
    stack
        .assert(write(Value::Float(4.3), None)?)
        .perform(&operator)
        .await?;
    assert_eq!(
        logged().await?,
        both(4),
        "{layer}: an integer reads 4 of a 4.3"
    );
    stack
        .assert(write(Value::SignedInt(4.into()), Some(through))?)
        .perform(&operator)
        .await?;
    assert_eq!(
        logged().await?,
        [],
        "{layer}: the cell reads as a 4 already"
    );
    stack
        .assert(write(Value::SignedInt(5.into()), Some(through))?)
        .perform(&operator)
        .await?;
    assert_eq!(logged().await?, both(5), "{layer}: a 5 is another number");
    assert_eq!(
        oracle::take_full_firings(),
        0,
        "the relation was read whole"
    );
    Ok(())
}
