//! A concept premise against the reads it bundles: does the engine
//! answer a rule whose body reads a concept, `{with {name …, age …}}`
//! on `this`, as it answers the same rule with one attribute read per
//! field on one entity?
//!
//! Each case builds both rules through the engine's own descriptors,
//! lays each over a branch that holds the same facts, and compares
//! what the two derive. The canonical core form is to hold no concept
//! premise (decided 2026-12-24), so a case where the two differ is a
//! rule the form cannot say as reads.

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::Entity;
use dialog_notation::store::Read;
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::concept::descriptor::ConceptDescriptor;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{DeductiveRule, Parameters, Term, the};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Value as Json, json};

type Operator = Peer<VolatileSpace, Session>;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn typed(name: &str, kind: &str) -> Json {
    json!({ "?": { "name": name, "type": { "type": { kind: {} } } } })
}

fn blank() -> Json {
    json!({ "?": {} })
}

/// A concept premise: its fields and its cells.
fn concept(fields: Json, cells: Json) -> Json {
    json!({ "assert": { "with": fields }, "where": cells })
}

/// An attribute read of `the`, with what its head says beside the
/// relation and what its cells hold.
fn read(the: &str, head: Json, cells: Json) -> Json {
    let mut asserted = json!({ "the": { "symbol:": the }, "cardinality": "one" });
    if let (Some(asserted), Some(head)) = (asserted.as_object_mut(), head.as_object()) {
        asserted.extend(head.clone());
    }
    json!({ "assert": asserted, "where": cells })
}

/// The entity a read is of: a variable of entities.
fn of(name: &str) -> Json {
    typed(name, "entity")
}

/// A rule that concludes `out/value` of `this` as `value` from `body`:
/// its premises, or its premises and what it holds under `unless`.
fn rule(body: Json) -> Result<DeductiveRule> {
    let (when, unless) = match body {
        Json::Object(mut held) => (
            held.remove("when").unwrap_or(json!([])),
            held.remove("unless").unwrap_or(json!([])),
        ),
        when => (when, json!([])),
    };
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "value": { "the": "out/value", "cardinality": "many" } } },
        "when": when,
        "unless": unless,
    }))?;
    Ok(rule.compile()?)
}

/// A rule that concludes `d/x` and `d/y` of an owner together, one
/// pair for each source that names the owner.
fn pairs() -> Result<DeductiveRule> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": {
            "x": { "the": "d/x", "cardinality": "many" },
            "y": { "the": "d/y", "cardinality": "many" },
        } },
        "when": [
            read("s/owner", json!({}), json!({ "of": of("source"), "is": typed("this", "entity") })),
            read("s/x", json!({}), json!({ "of": of("source"), "is": var("x") })),
            read("s/y", json!({}), json!({ "of": of("source"), "is": var("y") })),
        ],
    }))?;
    Ok(rule.compile()?)
}

/// What `rules` derive as `out/value` over `branch`: each entity with
/// each value, as text.
async fn derived(
    branch: &Branch,
    session: &Operator,
    rules: &[DeductiveRule],
) -> Result<BTreeSet<(String, String)>> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "value": { "the": "out/value", "cardinality": "many" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    let rows = branch
        .read(ConceptQuery { predicate, terms }, rules, session)
        .await?
        .rows;
    Ok(rows
        .iter()
        .map(|row| {
            (
                row.entity().to_string(),
                format!("{:?}", row.view("value").flatten()),
            )
        })
        .collect())
}

/// The entities a set of answers is of.
fn entities(answers: &BTreeSet<(String, String)>) -> Vec<&str> {
    let mut entities: Vec<&str> = answers.iter().map(|(entity, _)| entity.as_str()).collect();
    entities.dedup();
    entities
}

async fn seeded() -> Result<(Operator, Branch)> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let entity = |name: &str| -> Result<Entity> { Ok(format!("thing:{name}").parse()?) };
    let (a, b, c, d) = (entity("a")?, entity("b")?, entity("c")?, entity("d")?);
    let (s1, s2) = (entity("s1")?, entity("s2")?);
    branch
        .transact(|transaction| {
            let (a, b, c, d) = (a.clone(), b.clone(), c.clone(), d.clone());
            let (s1, s2) = (s1.clone(), s2.clone());
            async move {
                Ok::<_, dialog_repository::CommitError>(
                    transaction
                        // `a` holds every field, `b` no age, `c` an age that is text.
                        .assert(the!("p/name").of(a.clone()).is("A".to_string()))
                        .assert(the!("p/name").of(b.clone()).is("B".to_string()))
                        .assert(the!("p/name").of(c.clone()).is("C".to_string()))
                        .assert(the!("p/age").of(a.clone()).is(30u64))
                        .assert(the!("p/age").of(c.clone()).is("old".to_string()))
                        .assert(the!("p/tag").of(a.clone()).is("x".to_string()))
                        .assert(the!("p/tag").of(a.clone()).is("y".to_string()))
                        .assert(the!("p/score").of(a.clone()).is(1u64))
                        .assert(the!("p/score").of(a.clone()).is(5u64))
                        // `a`'s peer has the inner concept's field, `c`'s has not.
                        .assert(the!("p/peer").of(a.clone()).is(b.clone()))
                        .assert(the!("p/peer").of(c.clone()).is(d.clone()))
                        .assert(the!("inner/name").of(b.clone()).is("Bee".to_string()))
                        // Two sources that name `a`, each with its own pair.
                        .assert(the!("s/owner").of(s1.clone()).is(a.clone()))
                        .assert(the!("s/x").of(s1.clone()).is(1u64))
                        .assert(the!("s/y").of(s1.clone()).is(10u64))
                        .assert(the!("s/owner").of(s2.clone()).is(a.clone()))
                        .assert(the!("s/x").of(s2.clone()).is(2u64))
                        .assert(the!("s/y").of(s2.clone()).is(20u64)),
                )
            }
        })
        .perform(&session)
        .await?;
    Ok((session, branch))
}

/// The one case that parts: under `unless` a concept premise of two
/// fields denies an entity that holds both, and each read under
/// `unless` is denied by itself, so the reads deny an entity that
/// holds either.
const UNLESS: &str = "a concept of two fields under unless";

/// One case: its name, the body with a concept premise, the body with
/// the reads it bundles, the rules laid beside either, and the entities
/// both are to answer.
struct Case {
    name: &'static str,
    bundled: Json,
    reads: Json,
    beside: Vec<DeductiveRule>,
    answers: &'static [&'static str],
}

fn cases() -> Result<Vec<Case>> {
    let this = || of("this");
    let many = || json!({ "cardinality": "many" });
    Ok(vec![
        Case {
            name: "two fields on one entity",
            bundled: json!([concept(
                json!({ "name": { "the": "p/name" }, "age": { "the": "p/age" } }),
                json!({ "this": this(), "name": var("value"), "age": var("age") }),
            )]),
            reads: json!([
                read(
                    "p/name",
                    json!({}),
                    json!({ "of": this(), "is": var("value") })
                ),
                read(
                    "p/age",
                    json!({}),
                    json!({ "of": this(), "is": var("age") })
                ),
            ]),
            beside: Vec::new(),
            answers: &["thing:a", "thing:c"],
        },
        Case {
            name: "a field no cell reads is still asked",
            bundled: json!([concept(
                json!({ "name": { "the": "p/name" }, "age": { "the": "p/age" } }),
                json!({ "this": this(), "name": var("value") }),
            )]),
            reads: json!([
                read(
                    "p/name",
                    json!({}),
                    json!({ "of": this(), "is": var("value") })
                ),
                read("p/age", json!({}), json!({ "of": this(), "is": blank() })),
            ]),
            beside: Vec::new(),
            answers: &["thing:a", "thing:c"],
        },
        Case {
            name: "a field's type is its value's",
            bundled: json!([concept(
                json!({ "name": { "the": "p/name" }, "age": { "the": "p/age", "as": "text:" } }),
                json!({ "this": this(), "name": var("value"), "age": var("age") }),
            )]),
            reads: json!([
                read(
                    "p/name",
                    json!({}),
                    json!({ "of": this(), "is": var("value") })
                ),
                read(
                    "p/age",
                    json!({}),
                    json!({ "of": this(), "is": typed("age", "text") })
                ),
            ]),
            beside: Vec::new(),
            answers: &["thing:c"],
        },
        Case {
            name: "an optional field",
            bundled: json!([concept(
                json!({
                    "name": { "the": "p/name" },
                    "age": { "the": "p/age", "optional": true },
                }),
                json!({ "this": this(), "name": var("value"), "age": var("age") }),
            )]),
            reads: json!([
                read(
                    "p/name",
                    json!({}),
                    json!({ "of": this(), "is": var("value") })
                ),
                read(
                    "p/age",
                    json!({ "optional": true }),
                    json!({ "of": this(), "is": var("age") })
                ),
            ]),
            beside: Vec::new(),
            answers: &["thing:a", "thing:b", "thing:c"],
        },
        Case {
            name: "a field of many beside a field of one",
            bundled: json!([concept(
                json!({ "name": { "the": "p/name" }, "tag": { "the": "p/tag", "cardinality": "many" } }),
                json!({ "this": this(), "name": var("name"), "tag": var("value") }),
            )]),
            reads: json!([
                read(
                    "p/name",
                    json!({}),
                    json!({ "of": this(), "is": var("name") })
                ),
                read("p/tag", many(), json!({ "of": this(), "is": var("value") })),
            ]),
            beside: Vec::new(),
            answers: &["thing:a"],
        },
        Case {
            name: "a field that picks the greatest",
            bundled: json!([concept(
                json!({ "name": { "the": "p/name" }, "score": { "the": "p/score", "pick": "max" } }),
                json!({ "this": this(), "name": var("name"), "score": var("value") }),
            )]),
            reads: json!([
                read(
                    "p/name",
                    json!({}),
                    json!({ "of": this(), "is": var("name") })
                ),
                read(
                    "p/score",
                    json!({ "pick": { "aggregate": "max", "listed": [] } }),
                    json!({ "of": this(), "is": var("value") })
                ),
            ]),
            beside: Vec::new(),
            answers: &["thing:a"],
        },
        Case {
            name: "a field that conforms to a concept",
            bundled: json!([concept(
                json!({
                    "name": { "the": "p/name" },
                    "peer": {
                        "the": "p/peer",
                        "as": "entity:",
                        "conforms": { "with": { "name": { "the": "inner/name" } } },
                    },
                }),
                json!({ "this": this(), "name": var("value") }),
            )]),
            reads: json!([
                read(
                    "p/name",
                    json!({}),
                    json!({ "of": this(), "is": var("value") })
                ),
                read(
                    "p/peer",
                    json!({}),
                    json!({ "of": this(), "is": typed("peer", "entity") })
                ),
                read(
                    "inner/name",
                    json!({}),
                    json!({ "of": of("peer"), "is": blank() })
                ),
            ]),
            beside: Vec::new(),
            answers: &["thing:a"],
        },
        Case {
            name: "two fields of many a rule concludes together",
            bundled: json!([
                concept(
                    json!({
                        "x": { "the": "d/x", "cardinality": "many" },
                        "y": { "the": "d/y", "cardinality": "many" },
                    }),
                    json!({ "this": this(), "x": var("x"), "y": var("y") }),
                ),
                { "assert": "math/sum", "where": { "of": var("x"), "with": var("y"), "is": var("value") } },
            ]),
            reads: json!([
                read("d/x", many(), json!({ "of": this(), "is": var("x") })),
                read("d/y", many(), json!({ "of": this(), "is": var("y") })),
                { "assert": "math/sum", "where": { "of": var("x"), "with": var("y"), "is": var("value") } },
            ]),
            beside: vec![pairs()?],
            answers: &["thing:a"],
        },
        Case {
            name: "a concept of a constant entity",
            bundled: json!([
                read(
                    "p/name",
                    json!({}),
                    json!({ "of": this(), "is": var("name") })
                ),
                concept(
                    json!({ "name": { "the": "p/name" }, "age": { "the": "p/age" } }),
                    json!({ "this": { "entity:": "thing:a" }, "age": var("value") }),
                ),
            ]),
            reads: json!([
                read(
                    "p/name",
                    json!({}),
                    json!({ "of": this(), "is": var("name") })
                ),
                read(
                    "p/name",
                    json!({}),
                    json!({ "of": { "entity:": "thing:a" }, "is": blank() })
                ),
                read(
                    "p/age",
                    json!({}),
                    json!({ "of": { "entity:": "thing:a" }, "is": var("value") })
                ),
            ]),
            beside: Vec::new(),
            answers: &["thing:a", "thing:b", "thing:c"],
        },
        Case {
            name: UNLESS,
            bundled: json!({
                "when": [read("p/name", json!({}), json!({ "of": this(), "is": var("value") }))],
                "unless": [concept(
                    json!({ "name": { "the": "p/name" }, "age": { "the": "p/age" } }),
                    json!({ "this": this() }),
                )],
            }),
            reads: json!({
                "when": [read("p/name", json!({}), json!({ "of": this(), "is": var("value") }))],
                "unless": [
                    read("p/name", json!({}), json!({ "of": this(), "is": blank() })),
                    read("p/age", json!({}), json!({ "of": this(), "is": blank() })),
                ],
            }),
            beside: Vec::new(),
            answers: &[],
        },
    ])
}

#[dialog_common::test]
async fn a_concept_premise_answers_as_the_reads_it_bundles() -> Result<()> {
    let (session, branch) = seeded().await?;
    let mut parted = Vec::new();
    for case in cases()? {
        let mut with_concept = vec![rule(case.bundled.clone())?];
        let mut with_reads = vec![rule(case.reads.clone())?];
        assert_ne!(
            with_concept[0].this(),
            with_reads[0].this(),
            "{}: two rules today",
            case.name
        );
        with_concept.extend(case.beside.iter().cloned());
        with_reads.extend(case.beside.iter().cloned());
        let bundled = derived(&branch, &session, &with_concept).await?;
        let reads = derived(&branch, &session, &with_reads).await?;
        println!(
            "SPIKE bundle `{}`:\n  concept {bundled:?}\n  reads   {reads:?}",
            case.name
        );
        assert_eq!(entities(&reads), case.answers, "{}", case.name);
        if bundled != reads {
            parted.push(case.name);
        }
        if case.name == UNLESS {
            assert_eq!(entities(&bundled), ["thing:b"]);
        }
    }
    assert_eq!(parted, [UNLESS]);
    Ok(())
}

/// What a rule's body holds, by walking it: each kind of head, each
/// kind of premise, each option of a read or a write, and the name
/// `this`.
fn held(body: &[u8]) -> Result<BTreeSet<String>> {
    use ipld_core::ipld::Ipld;
    fn walk(ipld: &Ipld, into: &mut BTreeSet<String>) {
        match ipld {
            Ipld::Map(held) => {
                if let Some(asserted) = held.get("assert") {
                    match asserted {
                        Ipld::String(name) => {
                            let kind = if super::constructs::CONSTRAINTS.contains(&name.as_str()) {
                                "constraint"
                            } else if super::constructs::RESOLVERS.contains(&name.as_str()) {
                                "resolver"
                            } else {
                                "formula"
                            };
                            into.insert(kind.to_string());
                            into.insert(format!("{kind} {name}"));
                        }
                        Ipld::Map(head) if head.contains_key("with") => {
                            into.insert("concept premise".into());
                            let cells = match held.get("where") {
                                Some(Ipld::Map(cells)) => cells.len(),
                                _ => 0,
                            };
                            if let Some(Ipld::Map(fields)) = head.get("with") {
                                if fields.len() > 1 {
                                    into.insert("concept premise of several fields".into());
                                }
                                if cells > fields.len() + 1 {
                                    into.insert("concept premise with a layer's cell".into());
                                }
                                for field in fields.values() {
                                    if let Ipld::Map(field) = field {
                                        for key in ["optional", "pick", "in", "conforms"] {
                                            if field.contains_key(key) {
                                                into.insert(format!("concept field `{key}`"));
                                            }
                                        }
                                        if matches!(field.get("the"), Some(Ipld::Map(_))) {
                                            into.insert("concept field keyed".into());
                                        }
                                    }
                                }
                            }
                        }
                        Ipld::Map(head) if head.contains_key("the") => {
                            into.insert("attribute read".into());
                            for key in ["optional", "pick"] {
                                if head.contains_key(key) {
                                    into.insert(format!("read `{key}`"));
                                }
                            }
                            match head.get("the") {
                                Some(Ipld::Map(the)) if the.contains_key("?") => {
                                    into.insert("read of a variable relation".into());
                                }
                                Some(Ipld::Map(the)) if the.contains_key("keyed") => {
                                    into.insert("read keyed".into());
                                }
                                _ => {}
                            }
                            if let Some(Ipld::Map(cells)) = held.get("where") {
                                for key in ["cause", "in", "deduced", "key", "by"] {
                                    if cells.contains_key(key) {
                                        into.insert(format!("read `{key}`"));
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
                if let Some(Ipld::Map(variable)) = held.get("?")
                    && variable.get("name") == Some(&Ipld::String("this".into()))
                {
                    into.insert("the name `this`".into());
                }
                if held.contains_key("match") {
                    into.insert("pattern".into());
                }
                held.values().for_each(|held| walk(held, into));
            }
            Ipld::List(held) => held.iter().for_each(|held| walk(held, into)),
            _ => {}
        }
    }
    let ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
    let mut into = BTreeSet::new();
    let Some(Ipld::Map(rule)) = ipld.get("rule").ok().flatten() else {
        anyhow::bail!("a body holds a rule");
    };
    match (rule.get("deduce"), rule.get("induce")) {
        (Some(Ipld::Map(head)), _) if head.contains_key("with") => {
            into.insert("head: a concept".into());
        }
        (Some(Ipld::Map(_)), _) => {
            into.insert("head: fields of `this`".into());
        }
        (Some(Ipld::List(_)), _) => {
            into.insert("head: writes".into());
        }
        (_, Some(_)) => {
            into.insert("head: induce".into());
        }
        _ => {}
    }
    // Under `unless` each premise is denied by itself, so a concept
    // premise there that asks more than one fact denies them together.
    if let Some(Ipld::List(denied)) = rule.get("unless") {
        for premise in denied {
            let Some(Ipld::Map(fields)) = premise
                .get("assert")
                .ok()
                .flatten()
                .and_then(|head| head.get("with").ok().flatten())
            else {
                continue;
            };
            let conforms = fields
                .values()
                .any(|field| matches!(field, Ipld::Map(field) if field.contains_key("conforms")));
            if fields.len() > 1 || conforms {
                into.insert("concept premise of several facts under `unless`".into());
            }
        }
    }
    for key in ["unless", "name", "trigger", "needs", "fold", "reduce"] {
        if rule.contains_key(key) {
            into.insert(format!("rule `{key}`"));
        }
    }
    walk(&ipld, &mut into);
    Ok(into)
}

/// What rules hold, counted over the rules compiled from documents and
/// over the whole corpus.
#[rustfmt::skip]
const ORIGIN: [(&str, usize, usize); 32] = [
    ("attribute read", 92, 19691),
    ("concept field `conforms`", 0, 14),
    ("concept field `in`", 0, 1272),
    ("concept field `optional`", 0, 65),
    ("concept field `pick`", 0, 77),
    ("concept field keyed", 0, 928),
    ("concept premise", 0, 5519),
    ("concept premise of several facts under `unless`", 0, 61),
    ("concept premise of several fields", 0, 585),
    ("concept premise with a layer's cell", 0, 411),
    ("constraint", 18, 10578),
    ("formula", 35, 1676),
    ("head: a concept", 0, 29),
    ("head: fields of `this`", 0, 20180),
    ("head: induce", 51, 1001),
    ("head: writes", 41, 3716),
    ("pattern", 83, 8673),
    ("read `cause`", 0, 42),
    ("read `deduced`", 0, 6514),
    ("read `in`", 64, 7626),
    ("read `key`", 2, 396),
    ("read `optional`", 0, 909),
    ("read `pick`", 8, 397),
    ("read keyed", 2, 396),
    ("read of a variable relation", 0, 1001),
    ("resolver", 0, 11),
    ("rule `name`", 9, 53),
    ("rule `needs`", 0, 55),
    ("rule `reduce`", 0, 29),
    ("rule `trigger`", 9, 53),
    ("rule `unless`", 15, 913),
    ("the name `this`", 25, 22668),
];

/// What a rule compiled from a document holds against what the whole
/// corpus holds: the rules of the notation's fixtures, compiled here
/// as a document's `deduce` and `induce` are, hold no concept premise,
/// no concept as a head and none of the constructs listed as the
/// interface's alone. The rest of the corpus is what the test suites
/// of three crates named while they ran: built through the Rust
/// interface, read from the wire, or derived by the notation for a
/// query, which is where its concept premises come from.
#[test]
fn what_a_document_compiles_to_and_what_only_the_rest_holds() -> Result<()> {
    let count = |rules: &[super::Stored]| -> Result<std::collections::BTreeMap<String, usize>> {
        let mut counts = std::collections::BTreeMap::new();
        for rule in rules {
            for construct in held(&rule.body)? {
                *counts.entry(construct).or_insert(0usize) += 1;
            }
        }
        Ok(counts)
    };
    let documents: Vec<super::Stored> = super::compiled()?.into_iter().collect();
    let corpus = super::corpus()?;
    let (from_documents, whole) = (count(&documents)?, count(&corpus)?);
    println!(
        "SPIKE origin: {} rules compiled from documents, {} in the corpus",
        documents.len(),
        corpus.len()
    );
    let named = |construct: &str| {
        ["formula ", "constraint ", "resolver "]
            .iter()
            .any(|named| construct.starts_with(named))
    };
    let counted: Vec<(&str, usize, usize)> = whole
        .iter()
        .filter(|(construct, _)| !named(construct))
        .map(|(construct, rules)| {
            (
                construct.as_str(),
                *from_documents.get(construct).unwrap_or(&0),
                *rules,
            )
        })
        .collect();
    for (construct, documents, rules) in &counted {
        println!("SPIKE origin: {construct}: {documents} from documents, {rules} in the corpus");
    }
    assert_eq!((documents.len(), corpus.len()), (92, 24926));
    assert_eq!(counted, ORIGIN);
    Ok(())
}

/// `value` with the variable `?this` under the name `?subject`.
fn unnamed(layout: super::Layout, value: &dialog_corpus::Value) -> Result<dialog_corpus::Value> {
    use super::value::{Form, call, form, map, set, sym, tuple, word};
    let each = |values: &[dialog_corpus::Value]| -> Result<Vec<dialog_corpus::Value>> {
        values.iter().map(|value| unnamed(layout, value)).collect()
    };
    Ok(match form(layout, value) {
        Form::Scalar(scalar) if word(&scalar) == Some("?this") => sym("?subject")?,
        Form::Scalar(scalar) => scalar,
        Form::Call(parts) if super::label::quoted(&parts) => value.clone(),
        Form::Call(parts) => call(layout, each(&parts)?)?,
        Form::Tuple(items) => tuple(layout, each(&items)?)?,
        Form::Set(members) => set(each(&members)?)?,
        Form::Map(entries) => map(entries
            .iter()
            .map(|(key, value)| Ok((key.clone(), unnamed(layout, value)?)))
            .collect::<Result<_>>()?)?,
    })
}

/// The name `this` is the engine's to give: a rule's value with its
/// `?this` under another name is read to a body, and the engine names
/// that body as it named the rule and encodes it as the body it was,
/// `this` again where it stood. So a form that numbers the variable
/// like any other loses nothing the engine cannot find again. The
/// rules it does not hold for are counted.
#[test]
fn the_name_this_is_the_engines_to_give() -> Result<()> {
    use super::{Outcome, Reader, Writer, corpus, named, outcome};
    let layout = super::Layout::TwoKinds;
    let (mut rules, mut hold, mut found_again, mut another_rule, mut unread) = (0, 0, 0, 0, 0);
    let mut shown = 0;
    for rule in corpus()? {
        let Outcome::Kept(_, value, _) = outcome(&rule, layout) else {
            continue;
        };
        rules += 1;
        let other = unnamed(layout, &value)?;
        if other == value {
            continue;
        }
        hold += 1;
        let back = Reader::new(layout)
            .rule(&other)
            .and_then(|read| named(&read.kind, &read.body))
            .and_then(|(entity, body)| Ok((entity, (Writer { layout }).rule(&body)?)));
        match back {
            Ok((entity, back)) if entity == rule.entity && back == value => found_again += 1,
            Ok((entity, back)) => {
                another_rule += 1;
                if shown < 3 {
                    shown += 1;
                    println!(
                        "SPIKE this, another rule ({}):\nSPIKE   was  {}\nSPIKE   back {}",
                        entity == rule.entity,
                        super::shown(&value),
                        super::shown(&back)
                    );
                }
            }
            Err(error) => {
                unread += 1;
                if shown < 6 {
                    shown += 1;
                    println!(
                        "SPIKE this, unread: {}\nSPIKE   was  {}",
                        super::cut(&format!("{error:#}")),
                        super::shown(&value)
                    );
                }
            }
        }
    }
    println!(
        "SPIKE this: {hold} of {rules} rules hold `?this`; under another name {found_again} are \
         named and encoded as they were, {another_rule} are another rule, {unread} are not read"
    );
    assert_eq!(
        (rules, hold, found_again, another_rule, unread),
        (24896, 22638, 22638, 0, 0)
    );
    Ok(())
}
