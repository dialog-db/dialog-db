//! A subscription over reads that match by number, pinned as tests: what a
//! change adds and takes away is what the query, asked anew, says.
//!
//! A peer may store a number under a claim of another type, a `1.5` under
//! `natural`, which reads it as `1`. A change to such a fact reaches the
//! rows the read of it gives, not those of the number stored.
//!
//! A premise that reads the attribute itself is joined from the changed
//! value, and one that reads it as a concept from the entity it is of, so
//! each is asked both ways.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Entity, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::{AttributeStatement, Relation};
use dialog_query::concept::descriptor::{ConceptConclusion, ConceptDescriptor};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::type_system::Type as Kind;
use dialog_query::types::Any;
use dialog_query::{DeductiveRule, Parameters, Term, Type, the};

use crate::helpers::test_repo;

/// How a premise spells its read of an attribute.
#[derive(Clone, Copy, Debug)]
enum Spelled {
    /// As the attribute concept of one field.
    Concept,
    /// As the attribute itself.
    Attribute,
}

/// A read of `the` as `declared`, of `this` holding `value`.
fn premise(
    spelled: Spelled,
    the: &str,
    declared: &str,
    this: &str,
    value: serde_json::Value,
) -> serde_json::Value {
    match spelled {
        Spelled::Concept => serde_json::json!({
            "assert": { "with": { "value": {
                "the": the, "as": declared, "cardinality": "many"
            } } },
            "where": { "this": variable(this), "value": value }
        }),
        Spelled::Attribute => {
            // The premise names no type of its own: its variable reads
            // through the one the relation is declared with.
            let value = match value["?"]["name"].as_str() {
                Some(name) => {
                    let kind: Type = serde_json::from_value(declared.into()).expect("a type");
                    serde_json::to_value(Term::<Any>::typed_var(name, Kind::from(kind)))
                        .expect("a term")
                }
                None => value,
            };
            serde_json::json!({
                "assert": { "the": { "symbol:": the }, "cardinality": "many" },
                "where": { "of": variable(this), "is": value }
            })
        }
    }
}

fn variable(name: &str) -> serde_json::Value {
    serde_json::json!({ "?": { "name": name } })
}

/// `the` of `this`, declared `declared`, concluded as `value` from `when`.
fn rule(the: &str, declared: &str, when: Vec<serde_json::Value>) -> Result<DeductiveRule> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "value": {
            "the": the, "as": declared, "cardinality": "many"
        } } },
        "when": when
    }))?;
    Ok(rule.compile()?)
}

/// Every entity's `the`, declared `declared`.
fn select(the: &str, declared: &str) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({
        "with": { "value": { "the": the, "as": declared, "cardinality": "many" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok(ConceptQuery { predicate, terms })
}

fn entities(rows: &[ConceptConclusion]) -> BTreeSet<Entity> {
    rows.iter().map(|row| row.entity().clone()).collect()
}

fn fact(the: &Relation, of: &Entity, is: Value) -> AttributeStatement {
    AttributeStatement {
        the: the.clone(),
        of: of.clone(),
        is,
        cardinality: None,
    }
}

/// Subscribes to `query` with `rule` laid, then stores and takes back each
/// of `changes` in turn: after each, what the deltas add up to is what the
/// query answers, and the change moved it where `moves` says so.
async fn follows(
    rule: DeductiveRule,
    query: ConceptQuery,
    held: Vec<AttributeStatement>,
    change: AttributeStatement,
    found: &Entity,
) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for fact in held {
        transaction = transaction.assert(fact);
    }
    transaction.commit().publish().perform(&operator).await?;

    let mut laid = branch.subscribe(query.clone()).with(rule.clone());
    let delta = laid
        .poll(&operator)
        .await?
        .expect("the first poll evaluates");
    let mut standing = entities(&delta.asserted);
    assert!(!standing.contains(found), "nothing holds the number yet");

    for present in [true, false, true] {
        let transaction = branch.transaction();
        let transaction = match present {
            true => transaction.assert(change.clone()),
            false => transaction.retract(change.clone()),
        };
        transaction.commit().publish().perform(&operator).await?;
        if let Some(delta) = laid.poll(&operator).await? {
            for gone in entities(&delta.retracted) {
                standing.remove(&gone);
            }
            standing.extend(entities(&delta.asserted));
        }
        let asked = branch
            .query()
            .with(rule.clone())
            .select(query.clone())
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(entities(&asked).contains(found), present, "asked anew");
        assert_eq!(standing, entities(&asked), "present: {present}");
    }
    Ok(())
}

/// A join of a `float` and a `natural` read, over a `1.5` that comes and
/// goes under the `natural` one.
#[dialog_common::test]
async fn it_follows_a_number_another_read_joins_as_its_type_reads_it() -> Result<()> {
    let (left, right) = (Entity::new()?, Entity::new()?);
    for (spelled, reversed) in [
        (Spelled::Concept, false),
        (Spelled::Concept, true),
        (Spelled::Attribute, false),
        (Spelled::Attribute, true),
    ] {
        let read = |the, declared, this| premise(spelled, the, declared, this, variable("value"));
        let mut when = vec![
            read("left/value", "float:", "this"),
            read("right/value", "natural:", "other"),
        ];
        if reversed {
            when.reverse();
        }
        follows(
            rule("joined/value", "float:", when)?,
            select("joined/value", "float:")?,
            vec![fact(&the!("left/value"), &left, Value::UnsignedInt(1))],
            fact(&the!("right/value"), &right, Value::Float(1.5)),
            &left,
        )
        .await?;
    }
    Ok(())
}

/// A decimal concluded from a read as `integer:8` and one of any number is
/// one that both give: of a stored `4.5`, the first gives `4`, so the `4` that
/// the second finds comes and goes with it, and its `4.5` does not (#2374).
#[dialog_common::test]
async fn it_follows_a_decimal_that_a_sized_read_and_another_both_give() -> Result<()> {
    let any = |the: &str| {
        serde_json::json!({
            "assert": { "with": { "value": { "the": the, "cardinality": "many" } } },
            "where": { "this": variable("this"), "value": variable("value") }
        })
    };
    for reversed in [false, true] {
        let mut when = vec![
            premise(
                Spelled::Attribute,
                "left/value",
                "integer:8",
                "this",
                variable("value"),
            ),
            any("right/value"),
        ];
        if reversed {
            when.reverse();
        }
        let rule = rule("joined/value", "decimal:", when)?;
        let query = select("joined/value", "decimal:")?;
        let (four, half) = (Entity::new()?, Entity::new()?);
        follows(
            rule.clone(),
            query.clone(),
            vec![fact(&the!("left/value"), &four, Value::Float(4.5))],
            fact(&the!("right/value"), &four, Value::UnsignedInt(4)),
            &four,
        )
        .await?;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut laid = branch.subscribe(query).with(rule);
        laid.poll(&operator).await?;
        for (the, of, is) in [
            (the!("left/value"), &four, Value::Float(4.5)),
            (the!("left/value"), &half, Value::Float(4.5)),
            (the!("right/value"), &four, Value::UnsignedInt(4)),
            (the!("right/value"), &half, Value::Float(4.5)),
        ] {
            let transaction = branch.transaction().assert(fact(&the, of, is));
            transaction.commit().publish().perform(&operator).await?;
            let found = laid.poll(&operator).await?;
            let found = found.map(|delta| entities(&delta.asserted));
            assert!(
                !found.unwrap_or_default().contains(&half),
                "4 and 4.5 are two numbers, reversed: {reversed}"
            );
        }
    }
    Ok(())
}

/// A number written out as the float `1.0`, over a natural `1` of another
/// entity than the one concluded.
#[dialog_common::test]
async fn it_follows_a_number_written_out_whatever_type_spells_it() -> Result<()> {
    let (left, right) = (Entity::new()?, Entity::new()?);
    for spelled in [Spelled::Concept, Spelled::Attribute] {
        let one = serde_json::json!(1.0);
        let when = vec![
            premise(spelled, "right/value", "natural:", "other", one),
            premise(spelled, "left/other", "entity:", "this", variable("other")),
            premise(spelled, "left/value", "float:", "this", variable("value")),
        ];
        follows(
            rule("joined/value", "float:", when)?,
            select("joined/value", "float:")?,
            vec![
                fact(&the!("left/value"), &left, Value::UnsignedInt(7)),
                fact(&the!("left/other"), &left, Value::Entity(right.clone())),
            ],
            fact(&the!("right/value"), &right, Value::UnsignedInt(1)),
            &left,
        )
        .await?;
    }
    Ok(())
}

/// A number written out for the query's own field, over one that is it in
/// another type, or that the places of a decimal read as it (R69).
#[dialog_common::test]
async fn it_follows_a_number_the_query_is_asked_with() -> Result<()> {
    let held = Entity::new()?;
    for (declared, asked, stored) in [
        (Some("decimal:0"), Value::UnsignedInt(1), Value::Float(1.5)),
        (Some("decimal:2"), Value::Float(4.36), Value::Float(4.369)),
        (Some("integer:"), Value::UnsignedInt(1), Value::Float(1.0)),
        (None, Value::Float(1.0), Value::UnsignedInt(1)),
    ] {
        for cardinality in ["one", "many"] {
            let mut value = serde_json::json!({ "the": "cell/value", "cardinality": cardinality });
            if let Some(declared) = declared {
                value["as"] = declared.into();
            }
            let predicate: ConceptDescriptor =
                serde_json::from_value(serde_json::json!({ "with": { "value": value } }))?;
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("value".into(), Term::Constant(asked.clone()));
            // A rule that concludes nothing: the query reads what is stored.
            let when = vec![premise(
                Spelled::Concept,
                "none/value",
                "natural:",
                "this",
                variable("value"),
            )];
            follows(
                rule("other/value", "natural:", when)?,
                ConceptQuery { predicate, terms },
                Vec::new(),
                fact(&the!("cell/value"), &held, stored.clone()),
                &held,
            )
            .await?;
        }
    }
    Ok(())
}

/// A relation that derives itself, a chain of entities each holding what
/// the next does, over a number stored in another type than its claim's
/// (#1299).
#[dialog_common::test]
async fn it_follows_a_number_a_recursive_relation_reads() -> Result<()> {
    let (first, last) = (Entity::new()?, Entity::new()?);
    let next = Value::Entity(last.clone());
    for (declared, stored) in [
        ("natural:", Value::Float(1.5)),
        ("integer:", Value::UnsignedInt(2)),
        ("integer:", Value::Float(-1.5)),
        ("float:", Value::UnsignedInt(2)),
        ("float:", Value::SignedInt(-2)),
    ] {
        let when = vec![
            premise(
                Spelled::Concept,
                "chain/next",
                "entity:",
                "this",
                variable("next"),
            ),
            premise(
                Spelled::Concept,
                "chain/value",
                declared,
                "next",
                variable("value"),
            ),
        ];
        follows(
            rule("chain/value", declared, when)?,
            select("chain/value", declared)?,
            vec![fact(&the!("chain/next"), &first, next.clone())],
            fact(&the!("chain/value"), &last, stored),
            &first,
        )
        .await?;
    }
    Ok(())
}

/// The same chain, where an entity holds what the next does only if it is
/// let to: the `1.5` that comes and goes is joined with the `1` the
/// relation holds by the number its `natural` read gives.
#[dialog_common::test]
async fn it_follows_a_number_a_recursive_relation_is_joined_by() -> Result<()> {
    let (first, last) = (Entity::new()?, Entity::new()?);
    let next = Value::Entity(last.clone());
    for spelled in [Spelled::Concept, Spelled::Attribute] {
        let when = vec![
            premise(spelled, "chain/next", "entity:", "this", variable("next")),
            premise(
                Spelled::Concept,
                "chain/value",
                "natural:",
                "next",
                variable("value"),
            ),
            premise(spelled, "chain/let", "natural:", "this", variable("value")),
        ];
        follows(
            rule("chain/value", "natural:", when)?,
            select("chain/value", "natural:")?,
            vec![
                fact(&the!("chain/next"), &first, next.clone()),
                fact(&the!("chain/value"), &last, Value::UnsignedInt(1)),
            ],
            fact(&the!("chain/let"), &first, Value::Float(1.5)),
            &first,
        )
        .await?;
    }
    Ok(())
}

/// Where a claim beside the number arrives from.
#[derive(Clone, Copy, Debug)]
enum Origin {
    /// A commit of the branch itself.
    Commit,
    /// The session's own layer over the branch.
    Layer,
    /// A pull of what another branch holds.
    Peer,
}

/// Every entity marked and holding `value` in its one-valued cell.
fn select_pair(value: Term<Any>) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        "mark": { "the": "mark/value", "as": "boolean:", "cardinality": "many" },
        "value": { "the": "cell/value", "as": "natural:", "cardinality": "one" }
    } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("mark".into(), Term::var("mark"));
    terms.insert("value".into(), value);
    Ok(ConceptQuery { predicate, terms })
}

/// The rule that puts the concept of [`select_pair`] on a cycle: it concludes
/// `head` from the concept itself. No `none/next` is stored, so it concludes
/// nothing and changes no answer.
fn cycling(head: &[&str]) -> Result<DeductiveRule> {
    let pair = serde_json::to_value(select_pair(Term::var("value"))?.predicate)?;
    let mut with = serde_json::Map::new();
    for field in head {
        with.insert(field.to_string(), pair["with"][field].clone());
    }
    let mut again = serde_json::Map::new();
    again.insert("this".into(), variable("next"));
    again.insert("mark".into(), variable("mark"));
    again.insert("value".into(), variable("value"));
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": with },
        "when": [
            premise(Spelled::Concept, "none/next", "entity:", "this", variable("next")),
            { "assert": pair, "where": again },
        ]
    }))?;
    Ok(rule.compile()?)
}

/// A one-valued cell holds a `1`. A claim beside it that its `natural` type
/// does not read, a text or a `-3`, takes no part in the cell: wherever it
/// comes from, while it is there and once it is taken back, the entity
/// answers. A `1.5` beside it is read as `1`, and is not the number `1`.
/// Each is asked through a concept on a cycle of rules, live and anew, and
/// answers as the concept on none does.
async fn beside_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let held = Entity::new()?;
    let cell = the!("cell/value");
    let mut index = 0;
    for from in [Origin::Commit, Origin::Layer, Origin::Peer] {
        for head in [&["mark", "value"][..], &["mark"][..]] {
            for beside in [
                Value::String("x".into()),
                Value::SignedInt(-3),
                Value::Float(1.5),
            ] {
                let read = matches!(beside, Value::Float(_));
                let beside = fact(&cell, &held, beside);
                index += 1;
                let branch = repo
                    .branch(&*format!("read-{index}"))
                    .open()
                    .perform(session)
                    .await?;
                let source = repo
                    .branch(&*format!("peer-{index}"))
                    .open()
                    .perform(session)
                    .await?;
                let written = match from {
                    Origin::Peer => &source,
                    _ => &branch,
                };
                written
                    .transaction()
                    .assert(fact(&the!("mark/value"), &held, Value::Boolean(true)))
                    .assert(fact(&cell, &held, Value::UnsignedInt(1)))
                    .commit()
                    .publish()
                    .perform(session)
                    .await?;
                if matches!(from, Origin::Peer) {
                    branch.set_upstream(&source).perform(session).await?;
                    branch
                        .pull(crate::Download::MinimalRanges)
                        .perform(session)
                        .await?;
                }

                let rule = cycling(head)?;
                let mut lives = Vec::new();
                for (written_out, term) in [
                    (false, Term::var("value")),
                    (true, Term::Constant(Value::UnsignedInt(1))),
                ] {
                    let query = select_pair(term)?;
                    let live = branch.subscribe(query.clone()).with(rule.clone());
                    lives.push((written_out, query, live, BTreeSet::new()));
                }
                for present in [false, true, false] {
                    match (from, present) {
                        (Origin::Layer, true) => {
                            branch.overlay().assert(beside.clone())?;
                        }
                        (Origin::Layer, false) => {
                            branch.overlay().retract(beside.clone())?;
                        }
                        _ => {
                            let transaction = written.transaction();
                            let transaction = match present {
                                true => transaction.assert(beside.clone()),
                                false => transaction.retract(beside.clone()),
                            };
                            transaction.commit().publish().perform(session).await?;
                        }
                    }
                    if matches!(from, Origin::Peer) {
                        branch
                            .pull(crate::Download::MinimalRanges)
                            .perform(session)
                            .await?;
                    }
                    for (written_out, query, live, standing) in &mut lives {
                        let case = format!(
                            "{from:?} {head:?} {:?} present: {present} written out: {written_out}",
                            beside.is
                        );
                        if let Some(delta) = live.poll(session).await? {
                            for gone in entities(&delta.retracted) {
                                standing.remove(&gone);
                            }
                            standing.extend(entities(&delta.asserted));
                        }
                        let anew = branch
                            .query()
                            .with(rule.clone())
                            .select(query.clone())
                            .perform(session)
                            .try_vec()
                            .await?;
                        let anew = entities(&anew);
                        let off = branch
                            .query()
                            .select(query.clone())
                            .perform(session)
                            .try_vec()
                            .await?;
                        let off = entities(&off);
                        // The `1.5` is the newer number while it is there.
                        let found = !(read && present && *written_out);
                        assert_eq!(off.contains(&held), found, "on no cycle: {case}");
                        assert_eq!(anew, off, "asked anew: {case}");
                        assert_eq!(*standing, off, "live: {case}");
                    }
                }
            }
        }
    }
    Ok(())
}

/// [`beside_scenario`] on the volatile provider.
#[dialog_common::test]
async fn it_elects_a_number_beside_other_claims_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    beside_scenario(&session, &peer).await
}

/// [`beside_scenario`] on the filesystem provider. A wasm build has no
/// filesystem: there `it_elects_a_number_beside_other_claims_on_a_volatile_branch`
/// runs the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_elects_a_number_beside_other_claims_on_a_filesystem_branch() -> Result<()> {
    use crate::helpers::filesystem_session_with_peer;

    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    beside_scenario(&session, &peer).await
}
