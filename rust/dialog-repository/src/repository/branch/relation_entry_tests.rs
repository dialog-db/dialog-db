//! A relation `l/title` and the entry `title` of the keyed collection `l`
//! are one fact under two names, so a read under either name answers what
//! is written, what the rules concluding the relation derive and what the
//! rules concluding the collection derive (#1082).
//!
//! Each read is made of a branch holding the rules and of one holding what
//! they conclude, written in the same order, and the two answers are
//! compared, how often a row comes with them. The rules are installed by
//! a commit, laid over the query, and pulled from a peer. Each scenario
//! runs on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::{DeduceDescriptor, DeductiveRuleDescriptor, InduceDescriptor};
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, InductiveRule, Premise, Proposition, Relation,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, Stack, session_layer};

mod generated;

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A field over the relation `the`, of texts.
fn text(the: &str, cardinality: &str) -> Json {
    json!({ "the": the, "as": "text:", "cardinality": cardinality })
}

/// A field over every entry of the collection `domain`, of texts.
fn entries(domain: &str, keyed: &str, cardinality: &str) -> Json {
    json!({
        "the": { "domain": domain, "keyed": keyed }, "as": "text:", "cardinality": cardinality
    })
}

/// A read of a concept of `fields`, each bound to a variable of its name
/// and the key of a collection's entry to that name and `key`.
fn concept(fields: Json) -> Json {
    let mut terms = serde_json::Map::new();
    terms.insert("this".into(), variable("this"));
    for (name, field) in fields.as_object().into_iter().flatten() {
        terms.insert(name.clone(), variable(name));
        if field["the"].is_object() {
            terms.insert(format!("{name}/key"), variable(&format!("{name}key")));
        }
    }
    json!({ "assert": { "with": fields }, "where": terms })
}

/// An attribute premise over the relation `the`.
fn attribute(the: &str, cardinality: &str, is: Json) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
        "where": { "of": variable("this"), "is": is }
    })
}

/// An attribute premise over the entry of the dictionary `l` at `key`.
fn entry(cardinality: &str, key: Json, is: Json) -> Json {
    json!({
        "assert": { "the": { "domain": "l", "keyed": "dictionary" }, "cardinality": cardinality },
        "where": { "of": variable("this"), "is": is, "key": key }
    })
}

/// The rule concluding `head` where `when` holds.
fn rule(head: Json, when: Json) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor =
        serde_json::from_value(json!({ "deduce": { "with": head }, "when": when }))?;
    Ok(descriptor.compile()?)
}

/// `y/out` of `?v` where `when` holds and `unless` does not.
fn concluding(when: Json, unless: Json) -> Result<DeductiveRule> {
    let mut body = json!({
        "deduce": { "with": { "v": { "the": "y/out", "cardinality": "many" } } },
        "when": when
    });
    if unless != json!([]) {
        body["unless"] = unless;
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(body)?;
    Ok(descriptor.compile()?)
}

/// Where a rule concludes what it reads in any layer.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Place {
    /// In the primary, as a head that names no layer does.
    Primary,
    /// In the layer it read it in, which the head and the premise name `at`.
    Same,
}

impl Place {
    /// The rule concluding `head` from `read`, each one field, in this place.
    fn rule(self, mut head: Json, mut read: Json) -> Result<DeductiveRule> {
        if self == Place::Same {
            let fields = [&mut head, &mut read["assert"]["with"]];
            for field in fields.into_iter().filter_map(Json::as_object_mut) {
                for field in field.values_mut() {
                    field["in"] = variable("at");
                }
            }
            read["where"]["at"] = variable("at");
        }
        rule(head, json!([read]))
    }
}

/// `l {*} <- s {*}`: a rule concluding every entry of the collection.
fn collecting(keyed: &str, place: Place) -> Result<DeductiveRule> {
    place.rule(
        json!({ "l": entries("l", keyed, "many") }),
        json!({
            "assert": { "with": { "s": entries("s", keyed, "many") } },
            "where": { "this": variable("this"), "s": variable("l"), "s/key": variable("l/key") }
        }),
    )
}

/// `l/title <- source`, of values of the type `of`.
fn naming(source: &str, of: &str, place: Place) -> Result<DeductiveRule> {
    let field = |the: &str| json!({ "the": the, "as": of, "cardinality": "many" });
    place.rule(
        json!({ "a": field("l/title") }),
        json!({
            "assert": { "with": { "s": field(source) } },
            "where": { "this": variable("this"), "s": variable("a") }
        }),
    )
}

/// One write: what the branch with the rules is given, and what the
/// branch without them is given in its place, about `id:a`.
struct Write {
    derived: (&'static str, Value),
    stored: (&'static str, Value),
}

/// `source`, from which a rule derives `the`.
fn derives(source: &'static str, the: &'static str, is: &str) -> Write {
    Write {
        derived: (source, Value::String(is.into())),
        stored: (the, Value::String(is.into())),
    }
}

/// `the` written on both.
fn both(the: &'static str, is: &str) -> Write {
    derives(the, the, is)
}

/// Rules concluding one name of the fact, the other, or both, and the
/// writes they read.
struct Case {
    named: &'static str,
    rules: Vec<DeductiveRule>,
    writes: Vec<Write>,
}

fn cases(place: Place) -> Result<Vec<Case>> {
    let collected = || {
        vec![
            derives("s/title", "l/title", "one"),
            derives("s/note", "l/note", "two"),
        ]
    };
    let written = |before: bool, mut writes: Vec<Write>| {
        let at = if before { 0 } else { writes.len() };
        writes.insert(at, both("l/title", "written"));
        writes
    };
    let named = || vec![derives("s/title", "l/title", "one")];
    let each = |second: &str| {
        let mut writes = collected();
        writes.push(derives("x/e", "l/title", second));
        writes
    };
    let two = || {
        Ok::<_, anyhow::Error>(vec![
            collecting("dictionary", place)?,
            naming("x/e", "text:", place)?,
        ])
    };
    let mut typed = collected();
    typed.push(Write {
        derived: ("x/n", Value::UnsignedInt(7)),
        stored: ("l/title", Value::UnsignedInt(7)),
    });
    Ok(vec![
        Case {
            named: "a rule of the collection",
            rules: vec![collecting("dictionary", place)?],
            writes: collected(),
        },
        Case {
            named: "a rule of the collection, the entry written before",
            rules: vec![collecting("dictionary", place)?],
            writes: written(true, collected()),
        },
        Case {
            named: "a rule of the collection, the entry written after",
            rules: vec![collecting("dictionary", place)?],
            writes: written(false, collected()),
        },
        Case {
            named: "a rule of the relation",
            rules: vec![naming("s/title", "text:", place)?],
            writes: named(),
        },
        Case {
            named: "a rule of the relation, the entry written before",
            rules: vec![naming("s/title", "text:", place)?],
            writes: written(true, named()),
        },
        Case {
            named: "a rule of the relation, the entry written after",
            rules: vec![naming("s/title", "text:", place)?],
            writes: written(false, named()),
        },
        Case {
            named: "a rule of each",
            rules: two()?,
            writes: each("three"),
        },
        Case {
            named: "a rule of each, the entry written after",
            rules: two()?,
            writes: written(false, each("three")),
        },
        Case {
            named: "a rule of each, giving one value",
            rules: two()?,
            writes: each("one"),
        },
        Case {
            named: "a rule of each, the relation's of another type",
            rules: vec![
                collecting("dictionary", place)?,
                naming("x/n", "natural:", place)?,
            ],
            writes: typed,
        },
        Case {
            named: "a rule of the members of the sequence, and of the relation",
            rules: vec![
                collecting("sequence", place)?,
                naming("x/e", "text:", place)?,
            ],
            writes: vec![
                derives("s/N", "l/N", "one"),
                derives("x/e", "l/title", "three"),
            ],
        },
    ])
}

/// One read: the rules laid over the query for it, and what it selects.
struct Read {
    named: String,
    laid: Option<DeductiveRule>,
    premise: Json,
}

/// Every kind of read of either name.
fn reads() -> Result<Vec<Read>> {
    let (this, v) = (variable("this"), variable("v"));
    let of = |fields: Json, terms: Json| json!({ "assert": { "with": fields }, "where": terms });
    let single = |cardinality: &str, is: Json| {
        of(
            json!({ "a": text("l/title", cardinality) }),
            json!({ "this": this, "a": is }),
        )
    };
    let mut reads = Vec::new();

    // Read by the query itself.
    let (title, all) = (
        || text("l/title", "many"),
        || entries("l", "dictionary", "many"),
    );
    for fields in [
        json!({ "a": title() }),
        json!({ "l": all() }),
        json!({ "a": title(), "l": all() }),
        json!({ "l": all(), "z": title() }),
        json!({ "l": all(), "m": all() }),
        json!({ "p": title(), "q": title() }),
        json!({ "l": all(), "o": text("x/o", "one") }),
        json!({ "a": title(), "o": text("x/o", "one") }),
        json!({ "a": text("l/title", "one") }),
        json!({ "l": entries("l", "dictionary", "one") }),
        json!({ "a": { "the": "l/title", "cardinality": "many" } }),
        json!({ "l": { "the": { "domain": "l", "keyed": "dictionary" }, "cardinality": "many" } }),
        json!({ "l": entries("l", "sequence", "many") }),
        json!({ "o": text("x/o", "one"),
                "a": { "the": "l/title", "as": "text:", "optional": true } }),
    ] {
        reads.push(Read {
            named: format!("a concept of {fields}"),
            laid: None,
            premise: concept(fields),
        });
    }
    let positive = [
        ("the relation", attribute("l/title", "many", v.clone())),
        (
            "the relation, one-valued",
            attribute("l/title", "one", v.clone()),
        ),
        (
            "the entry at a text key",
            entry("many", json!("title"), v.clone()),
        ),
        (
            "the entry at a text key, one-valued",
            entry("one", json!("title"), v.clone()),
        ),
        (
            "the entries at a variable key",
            entry("many", variable("k"), v.clone()),
        ),
        (
            "the entries at a variable key, one-valued",
            entry("one", variable("k"), v.clone()),
        ),
        (
            "the keys of the entries",
            entry("many", v.clone(), variable("w")),
        ),
        ("a concept of the relation", single("many", v.clone())),
        (
            "a concept of the relation, one-valued",
            single("one", v.clone()),
        ),
    ];
    for (named, premise) in &positive[..2] {
        reads.push(Read {
            named: format!("{named}, by the query"),
            laid: None,
            premise: premise.clone(),
        });
    }

    // Read by the body of a rule.
    let mut bodies: Vec<(String, DeductiveRule)> = Vec::new();
    for (named, premise) in positive {
        bodies.push((named.into(), concluding(json!([premise]), json!([]))?));
    }
    let other = attribute("x/o", "one", v.clone());
    let key = attribute("x/k", "one", variable("k"));
    bodies.push((
        "the relation holding a value".into(),
        concluding(
            json!([attribute("l/title", "many", json!("one")), other]),
            json!([]),
        )?,
    ));
    bodies.push((
        "the entry at a key another premise binds".into(),
        concluding(
            json!([key, entry("many", variable("k"), v.clone())]),
            json!([]),
        )?,
    ));
    bodies.push((
        "the entry at a key an equality binds".into(),
        concluding(
            json!([
                { "assert": "==", "where": { "this": variable("k"), "is": "title" } },
                entry("many", variable("k"), v.clone())
            ]),
            json!([]),
        )?,
    ));
    for (named, unless) in [
        (
            "unless the relation",
            attribute("l/title", "many", json!({ "?": {} })),
        ),
        (
            "unless the relation holds a value",
            attribute("l/title", "many", json!("one")),
        ),
        (
            "unless a concept of the relation holds a value",
            single("many", json!("one")),
        ),
    ] {
        bodies.push((named.into(), concluding(json!([other]), json!([unless]))?));
    }
    for (named, laid) in bodies {
        reads.push(Read {
            named: format!("a rule reading {named}"),
            laid: Some(laid),
            premise: concept(json!({ "v": { "the": "y/out", "cardinality": "many" } })),
        });
    }

    // Folded by a rule.
    for (named, premise) in [
        ("the relation", attribute("l/title", "many", v.clone())),
        ("the entries", entry("many", variable("k"), v.clone())),
        ("a concept of the relation", single("many", v.clone())),
    ] {
        let counting: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{
                "attribute": { "the": "y/size", "cardinality": "one" },
                "of": this, "is": v, "fold": { "apply": "count" }
            }],
            "when": [premise]
        }))?;
        reads.push(Read {
            named: format!("a count of {named}"),
            laid: Some(counting.compile()?),
            premise: concept(json!({ "v": { "the": "y/size", "cardinality": "one" } })),
        });
    }
    Ok(reads)
}

/// The variables `premise` binds, in the order of their names.
fn bound(premise: &Json) -> Vec<String> {
    let mut names: Vec<String> = premise["where"]
        .as_object()
        .into_iter()
        .flat_map(|terms| terms.values())
        .filter_map(|term| term.pointer("/?/name").and_then(Json::as_str))
        .map(str::to_string)
        .collect();
    names.sort_unstable();
    names.dedup();
    names
}

fn selecting(premise: &Json) -> Result<PremiseQuery> {
    let read: Proposition = serde_json::from_value(premise.clone())?;
    Ok(PremiseQuery::new(
        vec![Premise::Assert(read)],
        bound(premise),
    )?)
}

/// Each row, as the values of `names`, in order.
fn listed(rows: &[PremiseRow], names: &[String]) -> Vec<String> {
    let mut listed: Vec<String> = rows
        .iter()
        .map(|row| {
            names
                .iter()
                .map(|name| match row.get(name) {
                    Some(Value::String(text)) => text.clone(),
                    Some(Value::Entity(entity)) => entity.to_string(),
                    Some(other) => format!("{other:?}"),
                    None => "-".to_string(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    listed.sort();
    listed
}

fn claim(the: &str, is: &Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: "id:a".parse()?,
        is: is.clone(),
        cardinality: Some(Cardinality::Many),
    })
}

async fn assert<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    (the, is): &(&'static str, Value),
) -> Result<()> {
    branch
        .transaction()
        .assert(claim(the, is)?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

async fn install<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: &[DeductiveRule],
) -> Result<()> {
    for rule in rules {
        branch
            .transaction()
            .assert(rule)
            .commit()
            .publish()
            .perform(session)
            .await?;
    }
    Ok(())
}

/// Where the rules come from.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Origin {
    Commit,
    Query,
    Peer,
}

/// Every read of [`reads`], in every case of [`cases`], answers beside the
/// rules what it answers where their conclusions are stored.
async fn reads_match<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    from: Origin,
) -> Result<()> {
    let reads = reads()?;
    let beside = [both("x/o", "other"), both("x/k", "title")];
    let mut wrong = Vec::new();
    for case in cases(Place::Primary)? {
        let repo = test_repo(session, peer).await;
        let derived = repo.branch("derived").open().perform(session).await?;
        let stored = repo.branch("stored").open().perform(session).await?;
        match from {
            Origin::Commit => install(&derived, session, &case.rules).await?,
            Origin::Query => {}
            Origin::Peer => {
                let remote = repo.branch("remote").open().perform(session).await?;
                let mut changes = Changes::new();
                for rule in &case.rules {
                    rule.assert(&mut changes);
                }
                arrive(&remote, session, changes).await?;
                derived
                    .pull(crate::Download::MinimalRanges)
                    .from(&remote)
                    .perform(session)
                    .await?;
            }
        }
        for write in case.writes.iter().chain(&beside) {
            assert(&derived, session, &write.derived).await?;
            assert(&stored, session, &write.stored).await?;
        }
        let mut answered = 0;
        for read in &reads {
            let names = bound(&read.premise);
            let mut answers = Vec::new();
            for (branch, laid) in [(&derived, from == Origin::Query), (&stored, false)] {
                let mut query = branch.query();
                for rule in case.rules.iter().filter(|_| laid).chain(&read.laid) {
                    query = query.with(rule);
                }
                let rows = query
                    .select(selecting(&read.premise)?)
                    .perform(session)
                    .try_vec()
                    .await;
                answers.push(
                    rows.map(|rows| listed(&rows, &names))
                        .map_err(|error| error.to_string()),
                );
            }
            let expected = answers.pop().expect("two answers");
            let Ok(expected) = expected else {
                panic!("{}: {}: stored, {expected:?}", case.named, read.named);
            };
            answered += usize::from(!expected.is_empty());
            let answer = answers.pop().expect("two answers");
            if answer.as_ref() != Ok(&expected) {
                wrong.push(format!(
                    "{}: {}: {answer:?}, stored {expected:?}",
                    case.named, read.named
                ));
            }
        }
        assert!(
            answered > reads.len() / 2,
            "{}: reads something",
            case.named
        );
    }
    assert!(
        wrong.is_empty(),
        "{} reads differ\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// `y/saw <- premise`, a rule that fires on a commit.
fn seeing(premise: Json) -> Result<InductiveRule> {
    let descriptor: InduceDescriptor = serde_json::from_value(json!({
        "when": [premise],
        "induce": { "assert": [{
            "attribute": { "the": "y/saw", "cardinality": "many" },
            "of": variable("this"),
            "is": variable("v")
        }] }
    }))?;
    Ok(descriptor.compile()?)
}

/// A rule that fires on the relation or on an entry fires on what a rule
/// derives under the other name, as it does on the same fact written.
async fn wakes<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let premise = concept(json!({ "v": { "the": "y/saw", "cardinality": "many" } }));
    let names = bound(&premise);
    let mut wrong = Vec::new();
    for case in cases(Place::Primary)? {
        for (named, reading) in [
            ("the relation", attribute("l/title", "many", variable("v"))),
            (
                "a concept of the relation",
                json!({
                    "assert": { "with": { "a": text("l/title", "many") } },
                    "where": { "this": variable("this"), "a": variable("v") }
                }),
            ),
            ("the entries", entry("many", variable("k"), variable("v"))),
        ] {
            let seeing = seeing(reading)?;
            let repo = test_repo(session, peer).await;
            let mut answers = Vec::new();
            for with in [true, false] {
                let branch = repo
                    .branch(if with { "derived" } else { "stored" })
                    .open()
                    .perform(session)
                    .await?;
                if with {
                    install(&branch, session, &case.rules).await?;
                }
                branch
                    .transaction()
                    .assert(&seeing)
                    .commit()
                    .publish()
                    .perform(session)
                    .await?;
                for write in &case.writes {
                    let given = if with { &write.derived } else { &write.stored };
                    assert(&branch, session, given).await?;
                }
                let rows = branch
                    .query()
                    .select(selecting(&premise)?)
                    .perform(session)
                    .try_vec()
                    .await?;
                answers.push(listed(&rows, &names));
            }
            if answers[0] != answers[1] {
                wrong.push(format!(
                    "{}: fires on {named}: {:?}, stored {:?}",
                    case.named, answers[0], answers[1]
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} rules differ\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A subscription opened before any fact follows every write, and the
/// withdrawal of each, under either name.
async fn follows<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let mut wrong = Vec::new();
    for case in cases(Place::Primary)? {
        for (named, premise) in [
            (
                "a concept of the relation",
                concept(json!({ "a": text("l/title", "many") })),
            ),
            (
                "a concept of the collection",
                concept(json!({ "l": entries("l", "dictionary", "many") })),
            ),
            (
                "a concept of both",
                concept(json!({
                    "a": text("l/title", "many"), "l": entries("l", "dictionary", "many")
                })),
            ),
        ] {
            let repo = test_repo(session, peer).await;
            let derived = repo.branch("derived").open().perform(session).await?;
            let stored = repo.branch("stored").open().perform(session).await?;
            let names = bound(&premise);
            let mut standing = derived.subscribe(selecting(&premise)?.this("this")?);
            standing.poll(session).await?;
            // Installed under the subscription: a rule's arrival is a
            // change of what it reads.
            install(&derived, session, &case.rules).await?;
            for retract in [false, true] {
                for write in &case.writes {
                    for (branch, (the, is)) in
                        [(&derived, &write.derived), (&stored, &write.stored)]
                    {
                        let transaction = branch.transaction();
                        let claim = claim(the, is)?;
                        match retract {
                            true => transaction.retract(claim),
                            false => transaction.assert(claim),
                        }
                        .commit()
                        .publish()
                        .perform(session)
                        .await?;
                    }
                    // Two rules giving one value: the stored value goes
                    // with its one claim, a derived one with the last rule
                    // giving it, so the withdrawals are not alike.
                    if retract && case.named.ends_with("one value") {
                        continue;
                    }
                    standing.poll(session).await?;
                    let answer = listed(standing.results(), &names);
                    let rows = stored
                        .query()
                        .select(selecting(&premise)?)
                        .perform(session)
                        .try_vec()
                        .await?;
                    let expected = listed(&rows, &names);
                    if answer != expected {
                        wrong.push(format!(
                            "{}: {named}, {:?} {}: {answer:?}, stored {expected:?}",
                            case.named,
                            write.derived,
                            if retract { "withdrawn" } else { "written" },
                        ));
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} answers differ\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// The rows `premise` answers on `stack`.
async fn stacked<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    premise: &Json,
) -> Result<Vec<String>> {
    let rows = stack
        .query()
        .select(selecting(premise)?)
        .perform(session)
        .try_vec()
        .await?;
    Ok(listed(&rows, &bound(premise)))
}

/// Within a layer named, or in each layer, a read under either name
/// answers what is written there and what the rules conclude there: all of
/// it in the primary where they name no layer, whichever layer they read it
/// in.
async fn layered<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let mut wrong = Vec::new();
    for place in [Place::Primary, Place::Same] {
        for case in cases(place)? {
            layered_in(session, peer, place, &case, &mut wrong).await?;
        }
    }
    assert!(
        wrong.is_empty(),
        "{} reads differ\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// [`layered`] of one case, the reads that differ added to `wrong`.
async fn layered_in<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    place: Place,
    case: &Case,
    wrong: &mut Vec<String>,
) -> Result<()> {
    let own: Entity = session_layer();
    let repo = test_repo(session, peer).await;
    let derived = repo.branch("derived").open().perform(session).await?;
    let stored = repo.branch("stored").open().perform(session).await?;
    install(&derived, session, &case.rules).await?;
    let (derived, stored) = (
        derived.stack().perform(session).await?,
        stored.stack().perform(session).await?,
    );
    // The writes in turn in the session and in the primary.
    let mut writes = Vec::new();
    let mut moved = Vec::new();
    for (at, write) in case.writes.iter().enumerate() {
        let upper = at % 2 == 0;
        let concluded = write.derived.0 != write.stored.0;
        writes.push((&derived, &write.derived, upper));
        match upper && concluded && place == Place::Primary {
            // What a rule concludes in the primary from the session ranks
            // as the session does, over all the primary holds.
            true => moved.push((&stored, &write.stored, false)),
            false => writes.push((&stored, &write.stored, upper)),
        }
    }
    for (stack, (the, is), upper) in writes.into_iter().chain(moved) {
        let claim = claim(the, is)?;
        let transaction = stack.transaction();
        match upper {
            true => transaction.assert(claim.at(own.clone())),
            false => transaction.assert(claim),
        }
        .commit()
        .publish()
        .perform(session)
        .await?;
    }
    for layer in [json!("memory:"), json!(own.to_string()), variable("where")] {
        for mut field in [
            text("l/title", "many"),
            text("l/title", "one"),
            entries("l", "dictionary", "many"),
            entries("l", "dictionary", "one"),
        ] {
            // One layer's read of a one-valued collection loses, where
            // the entries are stored, what another layer overrules
            // (#1260): nothing right to compare with.
            if !layer.is_object() && field["the"].is_object() && field["cardinality"] == "one" {
                continue;
            }
            field["in"] = layer.clone();
            let mut premise = concept(json!({ "l": field }));
            if layer.is_object() {
                premise["where"]["where"] = layer.clone();
            }
            let expected = stacked(&stored, session, &premise).await?;
            match stacked(&derived, session, &premise).await {
                Ok(answer) if answer == expected => {}
                other => wrong.push(format!(
                    "{place:?}, {}: {field} in {layer}: {other:?}, stored {expected:?}",
                    case.named
                )),
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_relation_and_its_entry_alike_beside_installed_rules_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    reads_match(&session, &peer, Origin::Commit).await
}

/// Native only: see
/// `it_reads_a_relation_and_its_entry_alike_beside_installed_rules_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_relation_and_its_entry_alike_beside_installed_rules_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    reads_match(&session, &peer, Origin::Commit).await
}

#[dialog_common::test]
async fn it_reads_a_relation_and_its_entry_alike_beside_laid_rules_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    reads_match(&session, &peer, Origin::Query).await
}

/// Native only: see
/// `it_reads_a_relation_and_its_entry_alike_beside_laid_rules_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_relation_and_its_entry_alike_beside_laid_rules_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    reads_match(&session, &peer, Origin::Query).await
}

#[dialog_common::test]
async fn it_reads_a_relation_and_its_entry_alike_beside_a_peers_rules_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    reads_match(&session, &peer, Origin::Peer).await
}

/// Native only: see
/// `it_reads_a_relation_and_its_entry_alike_beside_a_peers_rules_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_relation_and_its_entry_alike_beside_a_peers_rules_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    reads_match(&session, &peer, Origin::Peer).await
}

#[dialog_common::test]
async fn it_fires_on_a_relation_and_its_entry_alike_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    wakes(&session, &peer).await
}

/// Native only: see
/// `it_fires_on_a_relation_and_its_entry_alike_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_on_a_relation_and_its_entry_alike_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    wakes(&session, &peer).await
}

#[dialog_common::test]
async fn it_follows_a_relation_and_its_entry_alike_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    follows(&session, &peer).await
}

/// Native only: see
/// `it_follows_a_relation_and_its_entry_alike_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_a_relation_and_its_entry_alike_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    follows(&session, &peer).await
}

#[dialog_common::test]
async fn it_reads_a_relation_and_its_entry_alike_in_each_layer_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    layered(&session, &peer).await
}

/// Native only: see
/// `it_reads_a_relation_and_its_entry_alike_in_each_layer_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_relation_and_its_entry_alike_in_each_layer_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    layered(&session, &peer).await
}

#[dialog_common::test]
async fn it_answers_generated_programs_alike_under_either_name_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    generated::answer_alike(&session, &peer, 0..150).await
}

/// Native only: see
/// `it_answers_generated_programs_alike_under_either_name_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_generated_programs_alike_under_either_name_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    generated::answer_alike(&session, &peer, 150..200).await
}

/// A rule concluding two relations where one of them holds nothing: its
/// concept is not the one it negates, so it compiles, while the head split
/// from it for that relation negates its own.
///
/// It is set aside as any cycle through an `unless` is, and fails no read,
/// under either name.
#[dialog_common::test]
async fn it_sets_aside_a_rule_a_head_of_which_negates_itself() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    for the in ["s/title", "l/title"] {
        assert(&branch, &session, &(the, Value::String("one".into()))).await?;
    }
    let read = |the: &str| {
        json!({
            "assert": { "with": { "v": text(the, "many") } },
            "where": { "this": variable("this"), "v": variable("v") }
        })
    };
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "v": text("l/title", "many"), "w": text("l/note", "many") } },
        "when": [read("s/title"), {
            "assert": { "with": { "w": text("s/title", "many") } },
            "where": { "this": variable("this"), "w": variable("w") }
        }],
        "unless": [read("l/title")]
    }))?;
    let mut changes = Changes::new();
    let rule = descriptor.compile()?;
    rule.clone().assert(&mut changes);
    arrive(&branch, &session, changes).await?;

    let aside = generated::quarantined(&branch, &session).await?;
    assert!(aside.contains(&rule.this()), "{aside:?}");
    let entry = json!({
        "assert": { "with": { "v": entries("l", "dictionary", "many") } },
        "where": { "this": variable("this"), "v": variable("v"), "v/key": variable("k") }
    });
    for (premise, expected) in [
        (read("l/title"), vec!["id:a one"]),
        (read("l/note"), vec![]),
        (entry, vec!["title id:a one"]),
    ] {
        let names = bound(&premise);
        let query = branch.query();
        let rows = query.select(selecting(&premise)?);
        let rows = rows.perform(&session).try_vec().await?;
        assert_eq!(listed(&rows, &names), expected, "{premise}");
    }
    Ok(())
}
