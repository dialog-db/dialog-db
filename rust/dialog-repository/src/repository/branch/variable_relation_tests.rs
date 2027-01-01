//! A rule reading a relation a variable names answers in every order of
//! its premises, whatever else reads the same entity beside it. A read
//! nothing constrains but its `cause` is no rule: every fact has the one
//! cause, so it says nothing to look up by. Such a body is refused where
//! its author writes it, and a peer's is set aside and reported, while
//! the relation it concludes answers from its other rules.
//!
//! No definition says a rule whose relation is a variable: each is laid over
//! the reads here, and no branch holds one. Run on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{
    Cardinality, Change, Changes, Entity, Relation, Statement as _, Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::constraint::Equality;
use dialog_query::pattern::Pattern;
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::statement::derives_entities;
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor, body::WRITES_FORMAT};
use dialog_query::types::Any;
use dialog_query::{
    AttributeStatement, ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Premise,
    Proposition, Term, TypeError, the,
};
use serde_json::{Value as Json, json};

use super::unsaid::{assert_never_held, compiled, laying, unsaid};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError, RuleError, memory_layer, session_layer};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A read of `the` of `?this` into `?name`, as a concept of one field.
fn field(the: &str, as_: &str, name: &str) -> Json {
    json!({
        "assert": { "with": { "value": { "the": the, "as": as_, "cardinality": "many" } } },
        "where": { "this": var("this"), "value": var(name) }
    })
}

/// A read of `?this` under the relation `the` names, its value `?v`,
/// with the terms of `beside`.
fn anything(the: Json, cardinality: &str, beside: Json) -> Json {
    let mut terms = json!({ "of": var("this"), "is": var("v") });
    if let (Some(terms), Some(beside)) = (terms.as_object_mut(), beside.as_object()) {
        terms.extend(beside.clone());
    }
    json!({ "assert": { "the": the, "cardinality": cardinality }, "where": terms })
}

/// The cause every claim has.
fn every_cause() -> Json {
    json!({ "bytes:": vec![0u8; 32] })
}

/// `z/u(this) = v` where `when` holds.
fn concluding(when: Vec<Json>) -> Json {
    json!({
        "deduce": [{
            "attribute": { "the": "z/u", "cardinality": "many" },
            "of": var("this"),
            "is": var("v")
        }],
        "when": when
    })
}

fn compile(rule: Json) -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(rule)?;
    Ok(compiled(descriptor)?)
}

fn orders(premises: &[Json]) -> Vec<Vec<Json>> {
    if premises.len() < 2 {
        return vec![premises.to_vec()];
    }
    (0..premises.len())
        .flat_map(|first| {
            let mut rest = premises.to_vec();
            let first = rest.remove(first);
            orders(&rest).into_iter().map(move |mut order| {
                order.insert(0, first.clone());
                order
            })
        })
        .collect()
}

/// Every fact of the relation `the`.
fn asking(the: &str) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "value": { "the": the, "cardinality": "many" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert("value".to_string(), Term::<Any>::var("value"));
    Ok(ConceptQuery { predicate, terms })
}

/// Every fact `the` of `branch`, `this value`, sorted.
async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<String>> {
    read_laying(branch, session, None, the).await
}

/// [`read`], with `rule` laid over it.
async fn read_laying<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: Option<&DeductiveRule>,
    the: &str,
) -> Result<Vec<String>> {
    let rows = laying(branch.query(), rule)
        .select(asking(the)?)
        .perform(session)
        .try_vec()
        .await?;
    let mut listed = rows
        .iter()
        .map(|row| {
            let value = row.source().lookup(&Term::<Any>::var("value"))?.content()?;
            let value = match value {
                Value::Symbol(symbol) => format!("Symbol({symbol})"),
                value => format!("{value:?}"),
            };
            Ok(format!("{} {value}", row.get::<Entity>("this")?))
        })
        .collect::<Result<Vec<_>>>()?;
    listed.sort();
    Ok(listed)
}

/// A branch where `id:a` and `id:b` have `x/n`, `id:a` names the relation
/// `x/s` under `x/which`, and `id:c` has `x/s` alone.
async fn seeded<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<Branch> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let id = |name: &str| format!("id:{name}").parse::<Entity>();
    branch
        .transaction()
        .assert(the!("x/n").of(id("a")?).is(1u32))
        .assert(the!("x/n").of(id("b")?).is(7u32))
        .assert(the!("x/s").of(id("a")?).is("one".to_string()))
        .assert(the!("x/s").of(id("c")?).is("three".to_string()))
        .assert(the!("x/which").of(id("a")?).is("x/s".parse::<Relation>()?))
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(branch)
}

const EVERY: [&str; 4] = [
    "id:a String(\"one\")",
    "id:a Symbol(x/s)",
    "id:a UnsignedInt(1)",
    "id:b UnsignedInt(7)",
];

/// The premises of each rule, and what `z/u` reads by it.
fn rules() -> Vec<(&'static str, Vec<Json>, Vec<&'static str>)> {
    let n = || field("x/n", "integer:", "n");
    let which = || field("x/which", "symbol:", "r");
    let r = || var("r");
    let blank = || json!({ "?": {} });
    vec![
        (
            "a variable",
            vec![n(), anything(r(), "many", json!({}))],
            EVERY.to_vec(),
        ),
        (
            "under one",
            vec![n(), anything(r(), "one", json!({}))],
            EVERY.to_vec(),
        ),
        (
            "a blank",
            vec![n(), anything(blank(), "many", json!({}))],
            EVERY.to_vec(),
        ),
        (
            "its layer",
            vec![n(), anything(r(), "many", json!({ "in": var("layer") }))],
            EVERY.to_vec(),
        ),
        (
            "a premise naming the relation",
            vec![n(), which(), anything(r(), "many", json!({}))],
            vec![EVERY[0]],
        ),
        (
            "a cause",
            vec![
                n(),
                anything(r(), "many", json!({ "cause": every_cause() })),
            ],
            EVERY.to_vec(),
        ),
        (
            "two of them",
            vec![
                n(),
                anything(r(), "many", json!({})),
                anything(r(), "many", json!({ "is": var("w") })),
            ],
            EVERY.to_vec(),
        ),
    ]
}

/// Each rule, in each order, laid over the read: before the branch was handed
/// the rule, and beside the body of it that the branch sets aside.
async fn answering_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let mut failed = Vec::new();
    for (name, premises, expected) in rules() {
        for (at, when) in orders(&premises).into_iter().enumerate() {
            let rule = compile(concluding(when))?;
            let branch = seeded(session, peer).await?;
            for held in ["alone", "beside its body"] {
                if held != "alone" {
                    assert_never_held(&branch, session, &rule).await?;
                    let stored = read(&branch, session, "z/u").await?;
                    assert!(stored.is_empty(), "{name}, order {at}: {stored:?}");
                }
                match read_laying(&branch, session, Some(&rule), "z/u").await {
                    Ok(rows) if rows == expected => {}
                    other => failed.push(format!("{name}, order {at}, {held}: {other:?}")),
                }
            }
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    Ok(())
}

/// Bodies holding a read nothing constrains, whatever runs before it. A
/// layer does not constrain one: a read by the primary alone reads every
/// fact of the database.
fn unconstrained() -> Vec<(&'static str, Json)> {
    let blank = || json!({ "?": {} });
    let cause = || json!({ "cause": every_cause() });
    let all = |beside: Json| {
        let mut read = anything(blank(), "many", beside);
        read["where"]["of"] = blank();
        read["where"]["is"] = blank();
        read
    };
    let copy = || field("x/n", "integer:", "v");
    // Binds `?layer` to where `x/n` of an entity stands, the primary.
    let placed = json!({
        "assert": { "the": { "symbol:": "x/n" }, "cardinality": "many" },
        "where": { "of": var("e"), "is": blank(), "in": var("layer") }
    });
    let unless = |read: Json| {
        let mut rule = concluding(vec![copy()]);
        rule["unless"] = json!([read]);
        rule
    };
    vec![
        (
            "cause",
            concluding(vec![anything(var("r"), "many", cause())]),
        ),
        (
            "layer",
            concluding(vec![
                placed,
                anything(var("r"), "many", json!({ "in": var("layer") })),
            ]),
        ),
        (
            "layer-cause",
            concluding(vec![anything(
                var("r"),
                "many",
                json!({ "in": { "entity:": "memory:" }, "cause": every_cause() }),
            )]),
        ),
        (
            "blanks-layer",
            concluding(vec![copy(), all(json!({ "in": { "entity:": "memory:" } }))]),
        ),
        ("blanks", concluding(vec![copy(), all(json!({}))])),
        ("blanks-cause", concluding(vec![copy(), all(cause())])),
        ("no-blanks", unless(all(json!({})))),
        ("no-blanks-cause", unless(all(cause()))),
    ]
}

/// The terms of an equality between two patterns, as a body stores them.
fn equality(this: impl Into<Pattern>, is: impl Into<Pattern>) -> Json {
    serde_json::to_value(Equality::between(this, is)).expect("an equality is stored")
}

/// Bodies holding a constraint with a blank where it needs a value (#1903),
/// asserted and under `unless`.
fn blank_inputs() -> Vec<(String, Json)> {
    let blank = || json!({ "?": {} });
    let one = || Pattern::Term(Term::Constant(Value::UnsignedInt(1)));
    let constraints = [
        ("less", "<", json!({ "of": var("v"), "with": blank() })),
        ("at-most", "<=", json!({ "of": blank(), "with": var("v") })),
        ("greater", ">", json!({ "of": blank(), "with": blank() })),
        (
            "at-least",
            ">=",
            json!({ "of": blank(), "with": { "natural:": 3 } }),
        ),
        ("equal", "==", json!({ "this": blank(), "is": blank() })),
        (
            "equal-parts",
            "==",
            equality(
                Pattern::tuple([one(), Term::blank().into()]),
                Pattern::tuple([Term::blank().into(), one()]),
            ),
        ),
        (
            "equal-list",
            "==",
            equality(
                Pattern::tuple([Pattern::Term(Term::var("v")), Term::blank().into()]),
                Term::<Any>::blank(),
            ),
        ),
        (
            "type",
            "type",
            json!({ "of": blank(), "is": { "type": { "int": {} } } }),
        ),
        (
            "starts-with",
            "starts-with",
            json!({ "of": blank(), "prefix": "a" }),
        ),
        (
            "partition",
            "collection/partition",
            json!({ "of": blank(), "by": { "natural:": 1 }, "match": blank(), "rest": blank() }),
        ),
        (
            "coalesce",
            "coalesce",
            json!({ "source": blank(), "fallback": { "natural:": 3 }, "is": blank() }),
        ),
    ];
    let copy = || field("x/n", "integer:", "v");
    constraints
        .into_iter()
        .flat_map(|(name, constraint, terms)| {
            let premise = json!({ "assert": constraint, "where": terms });
            let mut unless = concluding(vec![copy()]);
            unless["unless"] = json!([premise]);
            [
                (
                    format!("input-{name}"),
                    concluding(vec![copy(), premise.clone()]),
                ),
                (format!("input-unless-{name}"), unless),
            ]
        })
        .collect()
}

/// That body as an older release stored it, with the index facts of
/// `like`, a rule of the same conclusion, so that a read of `z/u` finds
/// it.
fn stored(name: &str, rule: Json, like: &DeductiveRule) -> Result<(Entity, Changes, Changes)> {
    let entity: Entity = format!("rule:{name}").parse()?;
    let mut source = Changes::new();
    source.associate(
        "dialog.rule/source".parse()?,
        entity.clone(),
        Value::Bytes(serde_ipld_dagcbor::to_vec(
            &json!({ "format": WRITES_FORMAT, "rule": rule }),
        )?),
        Cardinality::Many,
    );
    let mut whole = source.clone();
    whole.associate(
        "dialog.rule/conclusion".parse()?,
        entity.clone(),
        Value::Entity(like.conclusion().this()),
        Cardinality::Many,
    );
    for derives in derives_entities(like) {
        whole.associate(
            "dialog.rule/derives".parse()?,
            entity.clone(),
            Value::Entity(derives),
            Cardinality::Many,
        );
    }
    Ok((entity, source, whole))
}

/// A read no order of the premises constrains, and a constraint of a blank
/// that has no value, is refused as it compiles
/// and at the commit, which writes nothing. A peer's is set aside and
/// reported, and `z/u` answers from its other rule.
async fn never_running_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let copy = compile(concluding(vec![field("x/n", "integer:", "v")]))?;
    let mut failed = Vec::new();
    let unconstrained = unconstrained()
        .into_iter()
        .map(|(name, body)| (name.to_string(), body));
    for (name, body) in unconstrained.chain(blank_inputs()) {
        let name = name.as_str();
        let descriptor: DeduceDescriptor = serde_json::from_value(body.clone())?;
        let refused = descriptor.compile().map(|rule| rule.this());
        let specific = match &refused {
            Err(TypeError::RequiredBindings { required }) => {
                !name.contains("blanks") && !name.contains("input") && required.contains("this")
            }
            Err(TypeError::UnconstrainedRead { .. }) => name.contains("blanks"),
            Err(TypeError::BlankInput { .. }) => name.contains("input"),
            _ => false,
        };
        if !specific {
            failed.push(format!("{name}, compile: {refused:?}"));
        }

        let (rule, source, whole) = stored(name, body, &copy)?;
        let branch = seeded(session, peer).await?;
        let before = branch.revision();
        let refused = branch
            .transaction()
            .assert(source)
            .commit()
            .publish()
            .perform(session)
            .await;
        branch.refresh(session).await?;
        if !matches!(
            &refused,
            Err(CommitError::InvalidRule { rule: refused, reason: RuleError::IllTyped { .. } })
                if *refused == rule
        ) || branch.revision() != before
        {
            failed.push(format!("{name}, commit: {refused:?}"));
        }

        branch
            .transaction()
            .assert(copy.clone())
            .commit()
            .publish()
            .perform(session)
            .await?;
        arrive(&branch, session, whole).await?;
        branch.refresh(session).await?;
        let rows = read(&branch, session, "z/u").await;
        if !matches!(&rows, Ok(rows) if *rows == ["id:a SignedInt(1)", "id:b SignedInt(7)"]) {
            failed.push(format!("{name}, the other rule: {rows:?}"));
        }
        let said = if name.contains("input") {
            "a blank has none"
        } else if !name.contains("blanks") {
            "Required bindings"
        } else {
            "nothing in it can be looked up by"
        };
        let aside = read(&branch, session, "dialog.rule/invalid").await?;
        if !matches!(aside.as_slice(), [one] if one.starts_with(&format!("{rule} ")) && one.contains(said))
        {
            failed.push(format!("{name}, reported: {aside:?}"));
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    Ok(())
}

/// A rule that writes `the` of what `x/n` is, once `beside` holds too, where
/// it is not there.
fn writing(the: &str, beside: Vec<Json>) -> Json {
    let mut when = vec![field("x/n", "integer:", "v")];
    when.extend(beside);
    json!({
        "when": when,
        "unless": [field(the, "integer:", "v")],
        "induce": { "assert": [{
            "attribute": { "the": the, "as": "integer:", "cardinality": "many" },
            "of": var("this"),
            "is": var("v")
        }] }
    })
}

/// A peer's rule that writes, and compares a blank, writes nothing and is
/// reported once. The branch still commits, and the rule beside it, woken by
/// the same write, writes what it did.
async fn never_writing_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let sound: InduceDescriptor = serde_json::from_value(writing("w/sound", Vec::new()))?;
    let sound = sound.compile()?;
    let blank = json!({ "assert": "<", "where": { "of": var("v"), "with": { "?": {} } } });
    let body = writing("w/never", vec![blank]);
    let descriptor: InduceDescriptor = serde_json::from_value(body.clone())?;
    let refused = descriptor.compile().map(|rule| rule.this());
    assert!(
        matches!(&refused, Err(TypeError::BlankInput { input: "with", .. })),
        "{refused:?}"
    );

    // What the sound rule is stored as, under another entity, its body this.
    let never: Entity = "rule:never".parse()?;
    let mut facts = Changes::new();
    sound.clone().assert(&mut facts);
    let mut theirs = Changes::new();
    for (of, the, change) in facts.iter() {
        let Change::Assert(value, pick) = change else {
            continue;
        };
        let of = match *of == sound.this() {
            true => never.clone(),
            false => of.clone(),
        };
        let value = match the.as_str() {
            "dialog.rule/source" => Value::Bytes(serde_ipld_dagcbor::to_vec(
                &json!({ "format": WRITES_FORMAT, "rule": body }),
            )?),
            _ => value.clone(),
        };
        theirs.associate(the.clone(), of, value, *pick);
    }

    let branch = seeded(session, peer).await?;
    branch
        .transaction()
        .assert(sound)
        .commit()
        .publish()
        .perform(session)
        .await?;
    arrive(&branch, session, theirs).await?;
    branch.refresh(session).await?;
    branch
        .transaction()
        .assert(the!("x/n").of("id:c".parse::<Entity>()?).is(3u32))
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    let wrote = read(&branch, session, "w/sound").await?;
    assert!(
        wrote.contains(&"id:c UnsignedInt(3)".to_string()),
        "the rule beside it: {wrote:?}"
    );
    assert_eq!(
        read(&branch, session, "w/never").await?,
        Vec::<String>::new()
    );
    let aside = read(&branch, session, "dialog.rule/invalid").await?;
    assert!(
        matches!(aside.as_slice(), [one] if one.starts_with("rule:never ")
            && one.contains("a blank has none")),
        "{aside:?}"
    );
    Ok(())
}

/// A subscription to what such a rule concludes answers and follows a
/// write of the premise that binds the entity.
async fn subscribed_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let branch = seeded(session, peer).await?;
    let rule = compile(concluding(vec![
        field("x/n", "integer:", "n"),
        anything(var("r"), "many", json!({})),
    ]))?;
    assert!(unsaid(&rule).is_some());
    let mut subscription = branch.subscribe(asking("z/u")?).with(&rule);
    let first = subscription.poll(session).await?;
    assert_eq!(first.map(|change| change.asserted.len()), Some(4));
    branch
        .transaction()
        .assert(the!("x/n").of("id:c".parse::<Entity>()?).is(3u32))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let next = subscription.poll(session).await?;
    assert_eq!(next.map(|change| change.asserted.len()), Some(2));
    Ok(())
}

/// What `rule` concludes over two layers, sorted, installed where a definition
/// says it and laid over the reads where none does. It is in memory, where
/// its head puts it: a read binding the layer finds it there alone. The primary holds [`seeded`]'s facts and the session holds
/// `x/n`, `x/s` and `x/which` of `id:a` as the primary does, `x/s` of it
/// once more with another value, and `x/s` of `id:b`.
async fn over_two_layers<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rule: DeductiveRule,
) -> Result<Vec<String>> {
    let branch = seeded(session, peer).await?;
    if unsaid(&rule).is_none() {
        branch
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(session)
            .await?;
        branch.refresh(session).await?;
    }
    let stack = branch.stack().perform(session).await?;
    let fact = |the: &str, of: &str, is: Value| -> Result<_> {
        Ok(AttributeStatement {
            the: dialog_query::Relation::from(the.parse::<Relation>()?),
            of: of.parse()?,
            is,
            cardinality: Some(Cardinality::Many),
        }
        .at(session_layer()))
    };
    stack
        .transaction()
        .assert(fact("x/n", "id:a", Value::UnsignedInt(1))?)
        .assert(fact("x/s", "id:a", Value::String("one".into()))?)
        .assert(fact("x/s", "id:a", Value::String("two".into()))?)
        .assert(fact("x/s", "id:b", Value::String("two".into()))?)
        .assert(fact("x/which", "id:a", Value::Symbol("x/s".parse()?))?)
        .commit()
        .publish()
        .perform(session)
        .await?;

    let predicate: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "value": { "the": "z/u", "cardinality": "many", "in": var("where") } }
    }))?;
    let mut terms = Parameters::new();
    for name in ["this", "value", "where"] {
        terms.insert(name.to_string(), Term::<Any>::var(name));
    }
    let read = Premise::Assert(Proposition::Concept(ConceptQuery { predicate, terms }));
    let placed = laying(stack.query(), unsaid(&rule))
        .select(PremiseQuery::new(vec![read], ["this", "value", "where"])?)
        .perform(session)
        .try_vec()
        .await?;
    assert!(
        placed
            .iter()
            .all(|row| row.get("where") == Some(&Value::Entity(memory_layer()))),
        "in a layer: {placed:?}"
    );
    let read = Premise::Assert(Proposition::Concept(asking("z/u")?));
    let rows = laying(stack.query(), unsaid(&rule))
        .select(PremiseQuery::new(vec![read], ["this", "value"])?)
        .perform(session)
        .try_vec()
        .await?;
    assert_eq!(placed.len(), rows.len(), "in a layer");
    let mut listed: Vec<String> = rows
        .iter()
        .map(|row| format!("{:?} {:?}", row.get("this"), row.get("value")))
        .collect();
    listed.sort();
    Ok(listed)
}

/// `premise`, a read of [`field`] or [`anything`], in `layer`.
fn placed(mut premise: Json, layer: &Json) -> Json {
    match premise["assert"].get("with").is_some() {
        true => {
            premise["assert"]["with"]["value"]["in"] = layer.clone();
            // The variable of a field's layer is a parameter of its concept.
            if *layer == var("where") {
                premise["where"]["where"] = layer.clone();
            }
        }
        false => premise["where"]["in"] = layer.clone(),
    }
    premise
}

/// Whichever layer its premises read, a rule whose relation a premise names
/// answers the rows the rule with that relation written out does, in every
/// order of the premises: across the layers, in one a constant names, and
/// in one layer at a time.
///
/// Not in `session:`, where a rule laid over the read finds nothing under a
/// relation that is a variable, and a stored one did (#2527).
async fn layered_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let n = || field("x/n", "integer:", "n");
    let which = || field("x/which", "symbol:", "r");
    let written = || json!({ "symbol:": "x/s" });
    let mut failed = Vec::new();
    for layer in [
        json!({ "?": {} }),
        json!({ "entity:": "memory:" }),
        var("where"),
    ] {
        for (name, beside) in [
            ("one other", vec![which()]),
            ("two others", vec![which(), n()]),
        ] {
            let with = |the: Json| -> Vec<Json> {
                let mut premises = beside.clone();
                premises.push(anything(the, "many", json!({})));
                premises
                    .into_iter()
                    .map(|premise| placed(premise, &layer))
                    .collect()
            };
            let rule = compile(concluding(with(written())))?;
            let installed = over_two_layers(session, peer, rule.clone()).await?;
            let expected = over_two_layers(session, peer, rule.laid()).await?;
            if installed != expected {
                failed.push(format!(
                    "{name}, {layer}: laid {expected:?}, not {installed:?}"
                ));
            }
            assert!(!installed.is_empty(), "{name}, {layer}");
            for (at, when) in orders(&with(var("r"))).into_iter().enumerate() {
                let rows = over_two_layers(session, peer, compile(concluding(when))?).await;
                if !matches!(&rows, Ok(rows) if *rows == expected) {
                    failed.push(format!(
                        "{name}, {layer}, order {at}: {rows:?}, not {expected:?}"
                    ));
                }
            }
        }
        // Under a relation nothing names, beside one other read, it answers
        // what it does under each relation the entity has.
        let with = |the: Json| -> Vec<Json> {
            [n(), anything(the, "many", json!({}))]
                .into_iter()
                .map(|premise| placed(premise, &layer))
                .collect()
        };
        let mut expected = Vec::new();
        for the in ["x/n", "x/s", "x/which"] {
            let rule = compile(concluding(with(json!({ "symbol:": the }))))?;
            expected.extend(over_two_layers(session, peer, rule.laid()).await?);
        }
        expected.sort();
        for (at, when) in orders(&with(var("r"))).into_iter().enumerate() {
            let rows = over_two_layers(session, peer, compile(concluding(when))?).await;
            if !matches!(&rows, Ok(rows) if *rows == expected) {
                failed.push(format!(
                    "any, {layer}, order {at}: {rows:?}, not {expected:?}"
                ));
            }
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_answers_in_every_order_of_the_premises() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                answering_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_refuses_a_premise_that_can_never_run_and_sets_a_peers_aside() -> Result<()>
            {
                let $root = $make;
                let (session, peer) = $session;
                never_running_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_answers_in_each_layer_as_the_relation_written_out_does() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                layered_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_writes_nothing_by_a_peers_rule_that_can_never_run() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                never_writing_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_keeps_a_subscription_to_what_the_rule_concludes() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                subscribed_scenario(&session, &peer).await
            }
        }
    };
}

// The volatile provider needs no root.
cases!(volatile, _root = (), test_session_with_peer().await);

// Native only: the filesystem provider is the native one. In the browser
// a branch is kept in IndexedDB and OPFS, and the web run of the
// `volatile` cases pins the same scenarios there.
#[cfg(not(target_arch = "wasm32"))]
cases!(
    filesystem,
    root = tempfile::tempdir()?,
    filesystem_session_with_peer(root.path()).await?
);
