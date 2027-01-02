//! A value that reaches a slot which does not take it, through a
//! variable, matches nothing for that row (#1264, #1265), and so does a
//! constant an optional field cannot hold (#1303).
//!
//! A premise is read by an entity, by the entity a layer is, by a symbol,
//! by whether a fact was deduced and by a claim's cause, and a head writes
//! about an entity and under a key that is a text. A row may
//! hold another value for the variable in such a slot, which a rule cannot
//! be refused for as it compiles: the fallback of a `coalesce`, a member of
//! a map, an optional field that is absent, a fact of any type.
//!
//! In each case the rules and the facts arrive as a peer's do, but for a rule
//! no definition says, one that reads a claim's cause or a relation a variable
//! names: that is laid over each read, and no branch holds it. The rule
//! answers for the rows that fit, and the rows of another rule concluding
//! the same relation, a subscription to it and a later commit go on
//! working. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::unsaid::{assert_never_held, compiled, laying, unsaid};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Selector, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};
use dialog_query::{
    ConceptConclusion, ConceptQuery, DeductiveRule, InductiveRule, Parameters, Term,
};
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn any() -> Json {
    json!({ "?": {} })
}

/// A read of `the`: `cardinality` is `many`, `one` or `optional`, an
/// optional read of cardinality one.
fn read(the: Json, cardinality: &str, of: &str, is: Json) -> Json {
    let the = match the {
        Json::String(the) => json!({ "symbol:": the }),
        variable => variable,
    };
    let mut assert = json!({ "the": the, "cardinality": cardinality });
    if cardinality == "optional" {
        assert["cardinality"] = json!("one");
        assert["optional"] = json!(true);
    }
    json!({ "assert": assert, "where": { "of": var(of), "is": is } })
}

/// `premise` with `slot` holding `term`.
fn at(mut premise: Json, slot: &str, term: Json) -> Json {
    premise["where"][slot] = term;
    premise
}

/// A read of `about` as a concept of one field derived and one stored.
fn two_fields(about: &str) -> Json {
    json!({
        "assert": { "with": {
            "y": { "the": "dv/c", "as": "entity:" },
            "z": { "the": "p/c" }
        } },
        "where": { "this": var(about), "y": any(), "z": any() }
    })
}

/// Binds `?name` to what `x` holds under `the`, or leaves it absent, by an
/// optional field of a concept.
fn field(the: &str, name: &str) -> Json {
    json!({
        "assert": { "with": {
            "y": { "the": "p/c" },
            "z": { "the": the, "optional": true }
        } },
        "where": { "this": var("x"), "y": any(), "z": var(name) }
    })
}

/// Binds `?k` to 5: nothing is stored under `p/none`.
fn fallback() -> Vec<Json> {
    vec![
        field("p/none", "absent"),
        json!({
            "assert": "coalesce",
            "where": { "source": var("absent"), "fallback": 5, "is": var("k") }
        }),
    ]
}

/// Binds `?k` to the member `a` of the map each thing holds, which is 5.
fn member() -> Vec<Json> {
    vec![json!({
        "assert": { "with": { "y": { "the": "p/h" } } },
        "where": {
            "this": var("x"),
            "y": { "match": { "map": [
                [{ "text:": "a" }, { "?": { "name": "k", "type": { "optional": true } } }]
            ] } }
        }
    })]
}

/// Binds `?k` to a member the map each thing holds lacks: to nothing.
fn missing() -> Vec<Json> {
    vec![json!({
        "assert": { "with": { "y": { "the": "p/h" } } },
        "where": {
            "this": var("x"),
            "y": { "match": { "map": [
                [{ "text:": "a" }, any()],
                [{ "text:": "b" }, { "?": { "name": "k", "type": { "optional": true } } }]
            ] } }
        }
    })]
}

/// Binds `?k` to 5, which a rule concludes under `dv/n`, by a field of any
/// type.
fn derived() -> Vec<Json> {
    vec![json!({
        "assert": { "with": { "y": { "the": "dv/n" } } },
        "where": { "this": var("x"), "y": var("k") }
    })]
}

/// Binds `?k` to the bytes `bytes`.
fn bytes(bytes: &[u8]) -> Vec<Json> {
    vec![json!({ "assert": "==", "where": { "this": var("k"), "is": { "bytes:": bytes } } })]
}

/// Binds `?k` to what `p/link` holds, or leaves it absent.
fn link() -> Vec<Json> {
    vec![field("p/link", "k")]
}

/// A write of `the` about `?of` holding `?is`.
fn write(the: &str, of: &str, is: &str) -> Json {
    json!({
        "attribute": { "the": the, "cardinality": "many" },
        "of": var(of),
        "is": var(is)
    })
}

/// The rule asserting `head` where `when` holds.
fn rule(head: Vec<Json>, when: Vec<Json>) -> Json {
    json!({ "deduce": head, "when": when })
}

/// The rule concluding `log/x` of each `?x` that holds `p/c`, for which
/// `given` and then `premise` hold.
fn about(given: Vec<Json>, premise: Json) -> Json {
    let mut when = vec![read(json!("p/c"), "many", "x", var("c"))];
    when.extend(given);
    when.push(premise);
    rule(vec![write("log/x", "x", "c")], when)
}

/// The rule concluding `log/x` of each thing whose link holds `p/b`:
/// `thing:good`, as the fallback of a thing with no link is 5.
fn mixed() -> Json {
    let mut given = vec![field("p/link", "to")];
    given.push(json!({
        "assert": "coalesce",
        "where": { "source": var("to"), "fallback": 5, "is": var("k") }
    }));
    about(given, read(json!("p/b"), "one", "k", var("o")))
}

/// What a rule concludes `log/x` of beside the other rule's `thing:ok`.
type Concludes = &'static [&'static str];

/// Nothing: no row holds a value the slot takes.
const NONE: Concludes = &[];
/// Every thing.
const EACH: Concludes = &["thing:1", "thing:good"];

/// Each case: its name, its rules, and what they conclude.
fn cases() -> Vec<(String, Vec<Json>, Concludes)> {
    let mut cases = Vec::new();
    let mut case = |name: &str, rule: Json, concludes: Concludes| {
        cases.push((name.to_string(), vec![rule], concludes));
    };
    for (from, given) in [
        ("fallback", fallback as fn() -> Vec<Json>),
        ("member", member),
        ("another derived value", derived),
    ] {
        let mut slot = |slot: &str, premise: Json| {
            case(&format!("{from} as {slot}"), about(given(), premise), NONE);
        };
        slot("this of two fields", two_fields("k"));
        for cardinality in ["many", "one", "optional"] {
            slot(
                &format!("of, stored, {cardinality}"),
                read(json!("p/b"), cardinality, "k", var("o")),
            );
            slot(
                &format!("of, derived, {cardinality}"),
                read(json!("dv/c"), cardinality, "k", var("o")),
            );
            for name in ["cause", "in", "deduced"] {
                slot(
                    &format!("{name}, {cardinality}"),
                    at(
                        read(json!("p/b"), cardinality, "x", var("o")),
                        name,
                        var("k"),
                    ),
                );
            }
        }
        for cardinality in ["many", "one"] {
            slot(
                &format!("the, {cardinality}"),
                read(var("k"), cardinality, "x", any()),
            );
        }
        slot(
            "the layer of a field",
            json!({
                "assert": { "with": { "y": { "the": "p/c", "in": var("at") } } },
                "where": { "this": var("x"), "y": any(), "at": var("k") }
            }),
        );
    }

    // An absent entity names nothing to read.
    for the in ["p/b", "dv/c"] {
        for cardinality in ["many", "one", "optional"] {
            case(
                &format!("a missing member as of {the}, {cardinality}"),
                about(missing(), read(json!(the), cardinality, "k", var("o"))),
                NONE,
            );
        }
    }
    case(
        "a missing member, read by nothing",
        about(missing(), read(json!("p/b"), "many", "x", var("o"))),
        EACH,
    );
    case(
        "a missing member as this",
        about(missing(), two_fields("k")),
        NONE,
    );

    // The value one scan reads is the cause another reads by: the two are
    // joined on `?x`.
    case(
        "a value as the cause of another read",
        rule(
            vec![write("log/x", "x", "c")],
            vec![
                read(json!("p/c"), "many", "x", var("c")),
                at(read(json!("p/b"), "many", "x", any()), "cause", var("c")),
            ],
        ),
        NONE,
    );

    // `thing:good` alone has a link, to `thing:1`, which holds `p/b`.
    for the in ["p/b", "dv/c"] {
        case(
            &format!("absent, then an optional read of {the}"),
            about(link(), read(json!(the), "optional", "k", var("o"))),
            &["thing:good"],
        );
    }

    // A value written or bound for an optional field that no fact holds is
    // a mismatch, and not a field left absent, whether a rule derives the
    // relation or it is stored (#1303).
    for the in ["p/b", "dv/c"] {
        let holding = |is: Json| {
            json!({
                "assert": { "with": {
                    "y": { "the": "p/c" },
                    "z": { "the": the, "optional": true }
                } },
                "where": { "this": var("x"), "y": any(), "z": is }
            })
        };
        let entity = |name: &str| json!({ "entity:": name });
        for (name, given, is, concludes) in [
            ("5 written", vec![], json!({ "natural:": 5 }), NONE),
            ("a text written", vec![], json!({ "text:": "no" }), NONE),
            ("another entity written", vec![], entity("thing:9"), NONE),
            ("its entity written", vec![], entity("thing:2"), EACH),
            ("5 bound", derived(), var("k"), NONE),
        ] {
            case(
                &format!("{name} for an optional field of {the}"),
                about(given, holding(is)),
                concludes,
            );
        }
    }

    // Every claim's cause is 32 zero bytes, and no other bytes match it.
    for (name, given, concludes) in [
        ("[1, 2]", bytes(&[1, 2]), NONE),
        ("no bytes", bytes(&[]), NONE),
        ("40 zeros", bytes(&[0; 40]), NONE),
        ("32 zeros", bytes(&[0; 32]), EACH),
    ] {
        for cardinality in ["many", "one", "optional"] {
            for the in ["p/b", "dv/c"] {
                case(
                    &format!("{name} as the cause of {the}, {cardinality}"),
                    about(
                        given.clone(),
                        at(
                            read(json!(the), cardinality, "x", var("o")),
                            "cause",
                            var("k"),
                        ),
                    ),
                    concludes,
                );
            }
        }
        let list = json!({ "match": { "tuple": [var("q")] } });
        case(
            &format!("{name} as the cause of a list pattern"),
            about(
                given,
                at(read(json!("p/l"), "one", "x", list), "cause", var("k")),
            ),
            concludes,
        );
    }

    // The same of a constant, in every way a claim is read. An optional
    // read that finds no claim leaves its value absent.
    for (name, bytes, concludes) in [
        ("[1, 2]", vec![1, 2], NONE),
        ("no bytes", vec![], NONE),
        ("40 zeros", vec![0; 40], NONE),
        ("32 zeros", vec![0; 32], EACH),
    ] {
        let cause = json!({ "bytes:": bytes });
        for the in ["p/b", "dv/c"] {
            for cardinality in ["many", "one", "optional"] {
                case(
                    &format!("the constant {name} as the cause of {the}, {cardinality}"),
                    about(
                        Vec::new(),
                        at(
                            read(json!(the), cardinality, "x", var("o")),
                            "cause",
                            cause.clone(),
                        ),
                    ),
                    if cardinality == "optional" {
                        EACH
                    } else {
                        concludes
                    },
                );
            }
        }
        for cardinality in ["many", "one"] {
            let found = read(
                json!("p/b"),
                cardinality,
                "x",
                json!({ "entity:": "thing:2" }),
            );
            case(
                &format!("the constant {name} as the cause of a value, {cardinality}"),
                rule(
                    vec![write("log/x", "x", "o")],
                    vec![
                        at(found, "cause", cause.clone()),
                        read(json!("p/n"), "many", "x", var("o")),
                    ],
                ),
                concludes,
            );
        }
    }

    // What matches nothing leaves an `unless` to pass.
    for (name, given, slot, concludes) in [
        ("fallback as of", fallback(), "of", EACH),
        ("fallback as cause", fallback(), "cause", EACH),
        ("missing member as of", missing(), "of", EACH),
        ("[1, 2] as cause", bytes(&[1, 2]), "cause", EACH),
        ("40 zeros as cause", bytes(&[0; 40]), "cause", EACH),
        ("32 zeros as cause", bytes(&[0; 32]), "cause", NONE),
    ] {
        for cardinality in ["many", "one"] {
            let mut body = given.clone();
            body.push(read(json!("p/c"), "many", "x", var("c")));
            let mut rule = rule(vec![write("log/x", "x", "c")], body);
            rule["unless"] = json!([at(
                read(json!("p/b"), cardinality, "x", any()),
                slot,
                var("k")
            )]);
            case(
                &format!("{name} under unless, {cardinality}"),
                rule,
                concludes,
            );
        }
    }

    // `thing:good` links to an entity, and `thing:1` falls back to 5.
    case(
        "a value that fits beside one that does not",
        mixed(),
        &["thing:good"],
    );

    // `p/of` of `thing:1` is 7, and of `thing:good` is `thing:2`.
    let to = |name: &str| {
        vec![
            read(json!("p/of"), "many", "x", var(name)),
            read(json!("p/c"), "many", "x", var("c")),
        ]
    };
    case(
        "a head about what is no entity",
        rule(vec![write("log/x", "v", "c")], to("v")),
        &["thing:2"],
    );
    case(
        "a head about what is no entity, beside another",
        rule(
            vec![write("log/x", "x", "c"), write("log/y", "v", "c")],
            to("v"),
        ),
        EACH,
    );
    let mut counted = write("log/x", "v", "c");
    counted["fold"] = json!({ "apply": "count" });
    case(
        "a fold about what is no entity",
        rule(vec![counted], to("v")),
        &["thing:2"],
    );
    // A rule reading back what another concluded: `log/x` of the thing a
    // chain of entries or steps leads to.
    let back = |premise: Json| {
        rule(
            vec![write("log/x", "x", "c")],
            vec![premise, read(json!("p/c"), "many", "x", var("c"))],
        )
    };
    let entries = json!({ "domain": "log.entries", "keyed": "dictionary" });
    let mut entry = write("log/x", "x", "c");
    entry["attribute"]["the"] = entries.clone();
    entry["key"] = var("v");
    let entered = back(json!({
        "assert": { "the": entries, "cardinality": "many" },
        "where": { "of": var("x"), "is": any(), "key": any() }
    }));
    let mut several = |name: &str, rules: Vec<Json>, concludes: Concludes| {
        cases.push((name.to_string(), rules, concludes));
    };
    several(
        "a head under a key that is no text",
        vec![rule(vec![entry.clone()], to("v")), entered.clone()],
        NONE,
    );
    let mut again = write("log/x", "y", "x");
    again["attribute"]["the"] = entries.clone();
    again["key"] = var("k");
    several(
        "a recursive head under a key that is no text",
        vec![
            rule(vec![entry], to("v")),
            rule(
                vec![again],
                vec![json!({
                    "assert": { "the": entries, "cardinality": "many" },
                    "where": { "of": var("x"), "is": var("y"), "key": var("k") }
                })],
            ),
            entered,
        ],
        NONE,
    );
    // `step/on` leads from each thing to what `p/of` holds of it, and on.
    several(
        "a recursive head about what is no entity",
        vec![
            rule(
                vec![write("step/on", "v", "x")],
                vec![read(json!("p/of"), "many", "x", var("v"))],
            ),
            rule(
                vec![write("step/on", "v", "y")],
                vec![
                    read(json!("step/on"), "many", "x", var("y")),
                    read(json!("p/of"), "many", "x", var("v")),
                ],
            ),
            rule(
                vec![write("log/x", "y", "x")],
                vec![read(json!("step/on"), "many", "x", var("y"))],
            ),
        ],
        &["thing:good"],
    );
    cases
}

/// The things `rows` are about.
fn things(rows: &[ConceptConclusion]) -> BTreeSet<String> {
    rows.iter().map(|row| row.entity().to_string()).collect()
}

/// A query of `the`, whatever its values are.
fn asking(the: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("x".into(), Term::var("x"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(
            json!({ "with": { "x": { "the": the, "cardinality": "many" } } }),
        )?,
        terms,
    })
}

/// What a peer holds beside the rules of a case: `dv/c` derived from `p/c`
/// and `dv/n` from `p/n`, a rule concluding `log/x` from `p/ok`, and the facts the cases read.
fn shared() -> Result<(Vec<Json>, Changes)> {
    let rules = vec![
        rule(
            vec![write("dv/c", "x", "c")],
            vec![read(json!("p/c"), "many", "x", var("c"))],
        ),
        rule(
            vec![write("log/x", "x", "c")],
            vec![read(json!("p/ok"), "many", "x", var("c"))],
        ),
        rule(
            vec![write("dv/n", "x", "n")],
            vec![read(json!("p/n"), "many", "x", var("n"))],
        ),
    ];
    let entity = |name: &str| -> Result<Value> { Ok(Value::Entity(name.parse()?)) };
    let mut facts = Changes::new();
    let mut fact = |of: &str, the: &str, is: Value| -> Result<()> {
        facts.associate(the.parse()?, of.parse()?, is, Cardinality::Many);
        Ok(())
    };
    fact("thing:ok", "p/ok", entity("thing:2")?)?;
    for thing in ["thing:1", "thing:good"] {
        fact(thing, "p/c", entity("thing:2")?)?;
        fact(thing, "p/b", entity("thing:2")?)?;
        fact(thing, "p/n", Value::UnsignedInt(5))?;
        fact(
            thing,
            "p/l",
            serde_json::from_value(json!({ "composite:tuple": { "tuple": [5] } }))
                .or_else(|_| serde_json::from_value(json!({ "composite:tuple": [5] })))?,
        )?;
        fact(
            thing,
            "p/h",
            serde_json::from_value(
                json!({ "composite:map": { "map": [[{ "text:": "a" }, { "natural:": 5 }]] } }),
            )?,
        )?;
    }
    fact("thing:1", "p/of", Value::UnsignedInt(7))?;
    fact("thing:good", "p/of", entity("thing:2")?)?;
    fact("thing:good", "p/link", entity("thing:1")?)?;
    Ok((rules, facts))
}

async fn unfit_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let mut wrong = Vec::new();
    for (name, bodies, concludes) in cases() {
        let expected: BTreeSet<String> = concludes
            .iter()
            .chain(&["thing:ok"])
            .map(|thing| thing.to_string())
            .collect();
        // What a definition can't say: these alone are laid.
        let unsaid = name.contains("cause") || name.contains("the, ");
        match unfit(session, peer, bodies, unsaid, &expected).await {
            Ok(None) => {}
            Ok(Some(found)) => wrong.push(format!("{name}: {found}")),
            Err(error) => wrong.push(format!("{name}: failed: {error}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// What differs from `expected` once a peer's rules `bodies` and the facts
/// they read arrive, or `None`. No definition says one of the rules where it
/// `lays`.
async fn unfit<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    bodies: Vec<Json>,
    lays: bool,
    expected: &BTreeSet<String>,
) -> Result<Option<String>> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let (mut rules, mut arrived) = shared()?;
    rules.extend(bodies);
    let mut laid = Vec::new();
    for rule in rules {
        let rule = compiled(serde_json::from_value::<DeduceDescriptor>(rule)?)?;
        match unsaid(&rule) {
            None => rule.assert(&mut arrived),
            Some(_) => laid.push(rule),
        }
    }
    if laid.is_empty() == lays {
        return Ok(Some(format!("{} rules are laid", laid.len())));
    }
    arrive(&branch, session, arrived).await?;
    branch.refresh(session).await?;

    // Every rule is in use: one set aside would conclude nothing too.
    for the in ["dialog.rule/invalid", "dialog.rule/quarantined"] {
        let rows = branch
            .query()
            .select(asking(the)?)
            .perform(session)
            .try_vec()
            .await?;
        if let Some(row) = rows.first() {
            let why = row.source().value_of("x");
            return Ok(Some(format!("{the} {why:?}")));
        }
    }

    let subscription = branch.subscribe(asking("log/x")?);
    let mut subscription = laid.iter().fold(subscription, |live, rule| live.with(rule));
    let first = subscription.poll(session).await?.expect("a first answer");
    if things(&first.asserted) != *expected {
        return Ok(Some(format!("subscribed {:?}", things(&first.asserted))));
    }

    // A commit of what the other rule reads lands, and both see it.
    let mut facts = Changes::new();
    let late: Entity = "thing:late".parse()?;
    facts.associate(
        "p/ok".parse()?,
        late.clone(),
        Value::Entity("thing:2".parse()?),
        Cardinality::Many,
    );
    branch
        .transaction()
        .assert(facts)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let next = subscription.poll(session).await?.expect("a next answer");
    if things(&next.asserted) != BTreeSet::from([late.to_string()]) || !next.retracted.is_empty() {
        return Ok(Some(format!("then {:?}", things(&next.asserted))));
    }
    let mut expected = expected.clone();
    expected.insert(late.to_string());
    let reopened = repo.branch("main").open().perform(session).await?;
    for branch in [&branch, &reopened] {
        let rows = laying(branch.query(), &laid)
            .select(asking("log/x")?)
            .perform(session)
            .try_vec()
            .await?;
        if things(&rows) != expected {
            return Ok(Some(format!("selected {:?}", things(&rows))));
        }
    }
    for rule in &laid {
        assert_never_held(&branch, session, rule).await?;
    }
    Ok(None)
}

/// A peer's inductive rule writes what it concludes of the rows that fit,
/// and so does the rule beside it. A row that does not fit matches nothing:
/// no firing is set aside for it.
async fn induced_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let (rules, facts) = shared()?;
    let mut arrived = Changes::new();
    for rule in rules {
        let rule: DeductiveRule = serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?;
        rule.assert(&mut arrived);
    }
    let beside = rule(
        vec![write("log/i", "x", "c")],
        vec![read(json!("p/ok"), "many", "x", var("c"))],
    );
    let mut mixed = mixed();
    mixed["deduce"] = json!([write("log/i", "x", "c")]);
    // Every row of this one holds 5 for the entity it reads by.
    let mut unfit = about(member(), two_fields("k"));
    unfit["deduce"] = json!([write("log/i", "x", "c")]);
    for rule in [beside, mixed, unfit] {
        let rule: InductiveRule = serde_json::from_value::<InduceDescriptor>(json!({
            "induce": { "assert": rule["deduce"] },
            "when": rule["when"]
        }))?
        .compile()?;
        rule.assert(&mut arrived);
    }
    arrive(&branch, session, arrived).await?;
    branch.refresh(session).await?;
    branch
        .transaction()
        .assert(facts)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let rows = branch
        .query()
        .select(asking("log/i")?)
        .perform(session)
        .try_vec()
        .await?;
    assert_eq!(
        things(&rows),
        BTreeSet::from(["thing:good".to_string(), "thing:ok".to_string()])
    );
    let set_aside: Vec<Value> = branch
        .overlay()
        .scan(&Selector::new().the("dialog.rule/set-aside".parse()?))
        .into_iter()
        .map(|fact| fact.is)
        .collect();
    assert!(set_aside.is_empty(), "{set_aside:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_induces_from_the_rows_that_fit_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    induced_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem. The web run of
/// `it_induces_from_the_rows_that_fit_on_a_volatile_branch` pins the same
/// scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_induces_from_the_rows_that_fit_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    induced_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_matches_nothing_by_a_value_a_slot_does_not_take_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    unfit_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem. The web run of
/// `it_matches_nothing_by_a_value_a_slot_does_not_take_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_matches_nothing_by_a_value_a_slot_does_not_take_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    unfit_scenario(&session, &peer).await
}

/// A read of a concept whose optional field is given a constant answers for
/// a relation a peer's rule derives as for the stored one it copies: a
/// constant no fact holds, of a type the relation has no value of or the
/// field does not declare, gives no row (#1303).
async fn constant_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let (rules, mut arrived) = shared()?;
    for rule in rules {
        let rule: DeductiveRule = serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?;
        rule.assert(&mut arrived);
    }
    arrive(&branch, session, arrived).await?;
    branch.refresh(session).await?;

    let entity = |name: &str| -> Result<Value> { Ok(Value::Entity(name.parse()?)) };
    let constants = [
        Value::UnsignedInt(5),
        Value::String("no".into()),
        entity("thing:2")?,
        entity("thing:9")?,
    ];
    let mut wrong = Vec::new();
    for (stored, derived, held) in [
        ("p/c", "dv/c", ("entity:", &constants[2])),
        ("p/n", "dv/n", ("natural:", &constants[0])),
    ] {
        for declared in [None, Some("entity:"), Some("natural:"), Some("text:")] {
            for constant in &constants {
                // Everything that holds the constant, where the field
                // reads values of its type.
                let read = declared.is_none_or(|declared| declared == held.0);
                let expected: BTreeSet<String> = match read && constant == held.1 {
                    true => EACH.iter().map(|thing| thing.to_string()).collect(),
                    false => BTreeSet::new(),
                };
                for the in [stored, derived] {
                    let mut field = json!({ "the": the, "optional": true });
                    if let Some(declared) = declared {
                        field["as"] = json!(declared);
                    }
                    let mut terms = Parameters::new();
                    terms.insert("this".into(), Term::var("this"));
                    terms.insert("y".into(), Term::var("y"));
                    terms.insert("p".into(), Term::Constant(constant.clone()));
                    let query = ConceptQuery {
                        predicate: serde_json::from_value(
                            json!({ "with": { "y": { "the": "p/c" }, "p": field } }),
                        )?,
                        terms,
                    };
                    let rows = branch
                        .query()
                        .select(query)
                        .perform(session)
                        .try_vec()
                        .await;
                    let found = match rows {
                        Ok(rows) if things(&rows) == expected => continue,
                        Ok(rows) => format!("{:?}", things(&rows)),
                        Err(error) => format!("failed: {error}"),
                    };
                    wrong.push(format!("{the} as {declared:?} is {constant:?}: {found}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_constant_no_fact_holds_as_a_mismatch_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    constant_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem. The web run of
/// `it_reads_a_constant_no_fact_holds_as_a_mismatch_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_constant_no_fact_holds_as_a_mismatch_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    constant_scenario(&session, &peer).await
}

/// What each thing leads to by `steps`: a step to what is no entity ends
/// there.
fn closure(steps: &[(String, Value)]) -> BTreeSet<String> {
    let mut pairs: Vec<(String, Value)> = steps.to_vec();
    let mut at = 0;
    while at < pairs.len() {
        let (from, to) = pairs[at].clone();
        at += 1;
        let Value::Entity(to) = to else { continue };
        for (of, is) in steps {
            let pair = (from.clone(), is.clone());
            if *of == to.to_string() && !pairs.contains(&pair) {
                pairs.push(pair);
            }
        }
    }
    pairs
        .iter()
        .map(|(from, to)| format!("{from} {to:?}"))
        .collect()
}

/// The rows of `reach/to`, as [`closure`] writes them.
fn reached(rows: &[ConceptConclusion]) -> BTreeSet<String> {
    rows.iter()
        .map(|row| {
            let to = row.source().value_of("x").expect("a value");
            format!("{} {to:?}", row.entity())
        })
        .collect()
}

/// A recursive rule goes on from the entities it reached and stops at any
/// other value, whichever of its premises binds the value first: as steps
/// arrive from a peer and are taken back, its subscription, which continues
/// the rows it derived, and a read answer the closure of the steps.
async fn recursive_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let step = |of: &str, is: &str| read(json!("step/on"), "many", of, var(is));
    let reach = |of: &str, is: &str| read(json!("reach/to"), "many", of, var(is));
    // A field declared to be an entity, over the same rows.
    let declared = |the: &str, of: &str, is: &str| {
        json!({
            "assert": { "with": { "y": { "the": the, "as": "entity:" } } },
            "where": { "this": var(of), "y": var(is) }
        })
    };
    for (name, body) in [
        ("a step first", vec![step("x", "y"), reach("y", "z")]),
        ("a step last", vec![reach("x", "y"), step("y", "z")]),
        ("twice", vec![reach("x", "y"), reach("y", "z")]),
        (
            "a declared step first",
            vec![declared("step/on", "x", "y"), reach("y", "z")],
        ),
        (
            "a declared step last",
            vec![declared("reach/to", "x", "y"), step("y", "z")],
        ),
    ] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let entity = |name: &str| -> Result<Value> { Ok(Value::Entity(name.parse()?)) };
        let mut steps = vec![
            ("at:a".to_string(), entity("at:b")?),
            ("at:b".to_string(), Value::UnsignedInt(5)),
            ("at:b".to_string(), entity("at:c")?),
        ];
        let mut arrived = Changes::new();
        for rule in [
            rule(vec![write("reach/to", "x", "y")], vec![step("x", "y")]),
            rule(vec![write("reach/to", "x", "z")], body),
        ] {
            let rule: DeductiveRule =
                serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?;
            rule.assert(&mut arrived);
        }
        for (of, is) in &steps {
            arrived.associate(
                "step/on".parse()?,
                of.parse()?,
                is.clone(),
                Cardinality::Many,
            );
        }
        arrive(&branch, session, arrived).await?;
        branch.refresh(session).await?;

        let mut subscription = branch.subscribe(asking("reach/to")?);
        let first = subscription.poll(session).await?.expect("a first answer");
        let mut held = reached(&first.asserted);
        assert_eq!(held, closure(&steps), "{name}: at first");

        for (adds, of, is) in [
            (true, "at:c", Value::String("no".into())),
            (true, "at:c", entity("at:d")?),
            (true, "at:d", Value::UnsignedInt(7)),
            (true, "at:d", entity("at:a")?),
            (false, "at:b", Value::UnsignedInt(5)),
            (false, "at:b", entity("at:c")?),
            (false, "at:c", Value::String("no".into())),
        ] {
            let at = format!("{name}: {of} {is:?} {adds}");
            let mut changes = Changes::new();
            if adds {
                steps.push((of.to_string(), is.clone()));
                changes.associate("step/on".parse()?, of.parse()?, is, Cardinality::Many);
            } else {
                steps.retain(|step| *step != (of.to_string(), is.clone()));
                changes.dissociate("step/on".parse()?, of.parse()?, is);
            }
            arrive(&branch, session, changes).await?;
            branch.refresh(session).await?;
            if let Some(delta) = subscription.poll(session).await? {
                for gone in reached(&delta.retracted) {
                    held.remove(&gone);
                }
                held.extend(reached(&delta.asserted));
            }
            assert_eq!(held, closure(&steps), "{at}: subscribed");
            let rows = branch
                .query()
                .select(asking("reach/to")?)
                .perform(session)
                .try_vec()
                .await?;
            assert_eq!(reached(&rows), closure(&steps), "{at}: selected");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_recurses_from_the_entities_reached_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    recursive_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem. The web run of
/// `it_recurses_from_the_entities_reached_on_a_volatile_branch` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_recurses_from_the_entities_reached_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    recursive_scenario(&session, &peer).await
}
