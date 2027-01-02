//! A read of one value whose terms name one variable twice answers the
//! rows whose terms agree and none where they differ, as a read of many
//! values does. One fact whose terms differ, a peer's included, fails no
//! read, no commit and no subscription. The elected value is what is
//! compared, not one it superseded. A rule no definition says, one that reads
//! a cause or a relation a variable names, is laid over each read, and no
//! branch holds it. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::types::Any;
use dialog_query::{
    AttributeStatement, ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule, Parameters,
    Premise, Proposition, Term,
};
use serde_json::{Value as Json, json};

use super::unsaid::{assert_never_held, compiled, laying, unsaid};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, memory_layer, session_layer};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A read of `p/b` of `?this`, its value a blank, with the terms of `terms`
/// in place of those; `the` among them stands for the relation.
fn read(cardinality: &str, terms: &Json) -> Json {
    let mut read = json!({
        "assert": { "the": { "symbol:": "p/b" }, "cardinality": cardinality },
        "where": { "of": var("this"), "is": { "?": {} } }
    });
    for (slot, term) in terms.as_object().expect("a map of terms") {
        match slot.as_str() {
            "the" => read["assert"]["the"] = term.clone(),
            slot => read["where"][slot] = term.clone(),
        }
    }
    read
}

/// A read of the greatest `p/b` of `?this`, the value and the subject one
/// variable.
fn read_greatest() -> Json {
    let mut greatest = read("one", &json!({ "is": var("this") }));
    greatest["assert"]["pick"] = json!({ "aggregate": "max", "listed": [] });
    greatest
}

/// A read of the concept whose one field is `p/b`, an entity, the field
/// and the subject one variable.
fn read_concept(cardinality: &str) -> Json {
    json!({
        "assert": { "with": {
            "value": { "the": "p/b", "as": "entity:", "cardinality": cardinality }
        } },
        "where": { "this": var("this"), "value": var("this") }
    })
}

/// `x/n` of `?this` is `?n`, which every subject has.
fn number() -> Json {
    json!({
        "assert": { "with": { "value": { "the": "x/n", "as": "integer:", "cardinality": "many" } } },
        "where": { "this": var("this"), "value": var("n") }
    })
}

/// `z/u(this) = is` where `when` holds and `unless` does not.
fn concluding(is: &str, when: Vec<Json>, unless: Vec<Json>) -> Json {
    json!({
        "deduce": [{
            "attribute": { "the": "z/u", "cardinality": "many" },
            "of": var("this"),
            "is": var(is)
        }],
        "when": when,
        "unless": unless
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

/// What is stored: a subject, its `p/b`, one value for each subject.
fn facts() -> Result<Vec<(&'static str, Value)>> {
    Ok(vec![
        ("t:0", Value::Entity("t:1".parse()?)),
        ("t:2", Value::Entity("t:2".parse()?)),
        ("t:3", Value::Symbol("p/b".parse()?)),
        ("t:4", Value::Symbol("q/x".parse()?)),
        ("t:5", Value::Entity("memory:".parse()?)),
        ("memory:", Value::Entity("memory:".parse()?)),
        ("t:6", Value::Bytes(vec![0; 32])),
        ("t:7", Value::Bytes(vec![1; 32])),
    ])
}

/// Two terms of one read that are one variable: its name, the terms, and
/// the variable a rule concludes.
fn pairs() -> Vec<(&'static str, Json, &'static str)> {
    let v = || var("v");
    vec![
        ("subject, value", json!({ "is": var("this") }), "this"),
        ("relation, value", json!({ "the": v(), "is": v() }), "v"),
        ("value, layer", json!({ "is": v(), "in": v() }), "v"),
        ("subject, layer", json!({ "in": var("this") }), "this"),
        ("value, cause", json!({ "is": v(), "cause": v() }), "v"),
        (
            "subject, value, layer",
            json!({ "is": var("this"), "in": var("this") }),
            "this",
        ),
    ]
}

/// The rules reading a pair as `cardinality`, each by a name: alone,
/// beside another premise in each order, and under `unless`.
fn rules(cardinality: &str) -> Result<Vec<(String, DeductiveRule)>> {
    written(cardinality)
        .into_iter()
        .map(|(name, rule)| {
            let rule = compile(rule).with_context(|| format!("{name}, {cardinality}"))?;
            Ok((name, rule))
        })
        .collect()
}

/// [`rules`], every premise that says no layer reading in the one layer
/// `?where`.
fn rules_in_each_layer(cardinality: &str) -> Result<Vec<(String, DeductiveRule)>> {
    // A concept takes the variable of its field's layer as a parameter.
    let placed = |premise: &mut Json| match premise["assert"].get("with").is_some() {
        true => {
            premise["assert"]["with"]["value"]["in"] = var("where");
            premise["where"]["where"] = var("where");
        }
        false if premise["where"].get("in").is_none() => premise["where"]["in"] = var("where"),
        false => {}
    };
    written(cardinality)
        .into_iter()
        .map(|(name, mut rule)| {
            for part in ["when", "unless"] {
                let premises = rule[part].as_array_mut().expect("a list of premises");
                premises.iter_mut().for_each(placed);
            }
            let rule = compile(rule).with_context(|| format!("{name}, {cardinality}"))?;
            Ok((name, rule))
        })
        .collect()
}

/// [`rules`] as written.
fn written(cardinality: &str) -> Vec<(String, Json)> {
    let mut reads: Vec<(&str, Json, &str)> = pairs()
        .into_iter()
        .map(|(name, terms, is)| (name, read(cardinality, &terms), is))
        .collect();
    reads.push(("a concept", read_concept(cardinality), "this"));
    // The greatest of many values is elected as the one of a single-valued
    // relation is.
    let greatest = match cardinality {
        "one" => read_greatest(),
        many => read(many, &json!({ "is": var("this") })),
    };
    reads.push(("the greatest", greatest, "this"));
    let mut rules = Vec::new();
    for (name, read, is) in reads {
        // A relation no premise names is looked up by its subject, which
        // another premise binds.
        if name != "relation, value" {
            rules.push((
                format!("{name}, alone"),
                concluding(is, vec![read.clone()], vec![]),
            ));
        }
        for (at, when) in orders(&[number(), read.clone()]).into_iter().enumerate() {
            rules.push((format!("{name}, order {at}"), concluding(is, when, vec![])));
        }
        // A variable `unless` names is one another premise binds.
        let mut when = vec![number()];
        if is == "v" {
            when.push(self::read("many", &json!({ "is": var("v") })));
        }
        rules.push((format!("{name}, unless"), concluding("n", when, vec![read])));
    }
    rules
}

fn stated(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: dialog_query::Relation::from(the.parse::<Relation>()?),
        of: of.parse()?,
        is,
        cardinality: Some(Cardinality::Many),
    })
}

/// Commits what `changes` holds to `branch`.
async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    changes: Changes,
) -> Result<()> {
    branch
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(())
}

/// `p/b` and `x/n` of `of`.
fn about(changes: &mut Changes, of: &str, is: Value) -> Result<()> {
    let of: Entity = of.parse()?;
    changes.associate("p/b".parse()?, of.clone(), is, Cardinality::Many);
    changes.associate("x/n".parse()?, of, Value::UnsignedInt(1), Cardinality::Many);
    Ok(())
}

/// A branch holding `rule`, if any, and nothing else. One no definition says it
/// refuses, and holds as a body it sets aside: a read has to lay the rule.
async fn holding<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rule: Option<&DeductiveRule>,
) -> Result<Branch> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    if let Some(rule) = rule.and_then(unsaid) {
        assert_never_held(&branch, session, rule).await?;
    } else if let Some(rule) = rule {
        branch
            .transaction()
            .assert(rule)
            .commit()
            .publish()
            .perform(session)
            .await?;
        branch.refresh(session).await?;
    }
    Ok(branch)
}

/// The rows of `query` on `branch`, `this value`, sorted, `rule` laid over it
/// where no definition says it.
async fn rows<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: Option<&DeductiveRule>,
    query: ConceptQuery,
) -> Result<Vec<String>> {
    let layer = laying(branch.query(), rule.and_then(unsaid));
    let rows = layer.select(query).perform(session).try_vec().await?;
    let mut listed = rows
        .iter()
        .map(|row| {
            let value = row.source().lookup(&Term::<Any>::var("value"))?.content()?;
            Ok(format!("{} {value:?}", row.get::<Entity>("this")?))
        })
        .collect::<Result<Vec<_>>>()?;
    listed.sort();
    Ok(listed)
}

/// Each rule over [`facts`], one value read as many are, whoever wrote
/// the facts.
async fn agreeing_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let mut failed = Vec::new();
    for ((name, one), (_, many)) in rules("one")?.into_iter().zip(rules("many")?) {
        let mut read = Vec::new();
        for (rule, author) in [(many, "local"), (one.clone(), "local"), (one, "peer")] {
            let branch = holding(session, peer, Some(&rule)).await?;
            let mut changes = Changes::new();
            for (of, is) in facts()? {
                about(&mut changes, of, is)?;
            }
            match author {
                "local" => commit(&branch, session, changes).await?,
                _ => {
                    arrive(&branch, session, changes).await?;
                    branch.refresh(session).await?;
                }
            }
            read.push(rows(&branch, session, Some(&rule), asking("z/u")?).await);
        }
        let mut read = read.into_iter();
        let expected = read
            .next()
            .expect("the read of many")
            .with_context(|| format!("{name}, many"))?;
        assert!(!expected.is_empty(), "{name} answers something");
        for (author, rows) in ["local", "peer"].into_iter().zip(read) {
            if !matches!(&rows, Ok(rows) if *rows == expected) {
                failed.push(format!("{name}, {author}: {rows:?}, not {expected:?}"));
            }
        }
        if name == "subject, value, alone" {
            assert_eq!(
                expected,
                ["memory: Entity(memory:)", "t:2 Entity(t:2)"],
                "{name}"
            );
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    Ok(())
}

/// A select of the concept itself, its field and its subject one
/// variable.
async fn selected_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let branch = holding(session, peer, None).await?;
    let mut changes = Changes::new();
    for (of, is) in facts()? {
        about(&mut changes, of, is)?;
    }
    commit(&branch, session, changes).await?;
    for cardinality in ["many", "one"] {
        let predicate: ConceptDescriptor =
            serde_json::from_value(read_concept(cardinality)["assert"].clone())?;
        let mut terms = Parameters::new();
        for name in ["this", "value"] {
            terms.insert(name.to_string(), Term::<Any>::var("this"));
        }
        let rows = branch
            .select(ConceptQuery { predicate, terms })
            .perform(session)
            .try_vec()
            .await?;
        let mut listed = rows
            .iter()
            .map(|row| Ok(row.get::<Entity>("this")?.to_string()))
            .collect::<Result<Vec<_>>>()?;
        listed.sort();
        assert_eq!(listed, ["memory:", "t:2"], "{cardinality}");
    }
    Ok(())
}

/// The value elected is the one compared: a subject whose own name was
/// superseded answers nothing, and one that names itself last answers. So
/// is the greatest, where the read picks that.
async fn elected_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = concluding(
        "this",
        vec![read("one", &json!({ "is": var("this") }))],
        vec![],
    );
    let branch = holding(session, peer, Some(&compile(rule)?)).await?;
    for (first, second) in [("t:8", "t:9"), ("t:9", "t:9")] {
        let mut changes = Changes::new();
        about(&mut changes, "t:8", Value::Entity(first.parse()?))?;
        about(&mut changes, "t:9", Value::Entity(second.parse()?))?;
        commit(&branch, session, changes).await?;
    }
    assert_eq!(
        rows(&branch, session, None, asking("z/u")?).await?,
        ["t:9 Entity(t:9)"]
    );
    // The greatest of several is, whichever was written last: of `t:8` and
    // `t:9`, which each hold both, only `t:9` is its own greatest.
    let greatest = concluding("this", vec![read_greatest()], vec![]);
    let none = concluding("n", vec![number()], vec![read_greatest()]);
    for order in [["t:8", "t:9"], ["t:9", "t:8"]] {
        for (rule, expected) in [(&greatest, "t:9 Entity(t:9)"), (&none, "t:8 SignedInt(1)")] {
            let branch = holding(session, peer, Some(&compile(rule.clone())?)).await?;
            for is in order {
                let mut changes = Changes::new();
                for of in ["t:8", "t:9"] {
                    about(&mut changes, of, Value::Entity(is.parse()?))?;
                }
                commit(&branch, session, changes).await?;
            }
            assert_eq!(
                rows(&branch, session, None, asking("z/u")?).await?,
                [expected],
                "{order:?}"
            );
        }
    }
    Ok(())
}

/// A commit that wakes an effect reading a pair succeeds, and the effect
/// concludes of the subjects that agree.
async fn effect_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let mut concluded = Vec::new();
    for cardinality in ["many", "one"] {
        let branch = holding(session, peer, None).await?;
        let conclusion: ConceptDescriptor = serde_json::from_value(json!({
            "with": { "value": { "the": "z/u", "cardinality": "many" } }
        }))?;
        let premises = [
            json!({
                "assert": { "with": {
                    "value": { "the": "x/n", "as": "integer:", "cardinality": "many" }
                } },
                "where": { "this": var("this"), "value": var("value") }
            }),
            read(cardinality, &json!({ "is": var("this") })),
        ]
        .into_iter()
        .map(|premise| Ok(Premise::Assert(serde_json::from_value(premise)?)))
        .collect::<Result<Vec<_>>>()?;
        branch
            .transaction()
            .assert(InductiveRule::new(conclusion, premises)?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        branch.refresh(session).await?;
        let mut changes = Changes::new();
        for (of, is) in facts()? {
            about(&mut changes, of, is)?;
        }
        commit(&branch, session, changes).await?;
        let stored = rows(&branch, session, None, asking("x/n")?).await?;
        assert_eq!(stored.len(), facts()?.len(), "{cardinality}");
        concluded.push(rows(&branch, session, None, asking("z/u")?).await?);
    }
    assert_eq!(concluded[0].len(), 2, "{concluded:?}");
    assert_eq!(concluded[0], concluded[1]);
    Ok(())
}

/// A subscription agrees with a fresh read after every commit, as facts
/// that agree and facts that differ arrive one at a time.
async fn subscribed_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let mut failed = Vec::new();
    for (name, rule) in rules("one")? {
        let branch = holding(session, peer, Some(&rule)).await?;
        let mut subscription = branch.subscribe(asking("z/u")?);
        if let Some(rule) = unsaid(&rule) {
            subscription = subscription.with(rule);
        }
        let mut live = 0;
        for (of, is) in facts()? {
            let mut changes = Changes::new();
            about(&mut changes, of, is)?;
            commit(&branch, session, changes).await?;
            match subscription.poll(session).await {
                Ok(Some(change)) => live = live + change.asserted.len() - change.retracted.len(),
                Ok(None) => {}
                Err(error) => failed.push(format!("{name}, {of}, live: {error}")),
            }
            match rows(&branch, session, Some(&rule), asking("z/u")?).await {
                Ok(fresh) if fresh.len() == live => {}
                fresh => failed.push(format!("{name}, {of}: live {live}, fresh {fresh:?}")),
            }
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    Ok(())
}

/// [`facts`] on the primary and others on the session, a subject naming
/// another value there among them, each rule matching in one layer at a
/// time. What it concludes is in memory, where its head puts it, whichever
/// layer it matched in: a read binding the layer finds it there alone.
async fn layered_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let mut failed = Vec::new();
    let (one, many) = (rules_in_each_layer("one")?, rules_in_each_layer("many")?);
    for ((name, one), (_, many)) in one.into_iter().zip(many) {
        let mut read = Vec::new();
        for rule in [many, one] {
            let branch = holding(session, peer, Some(&rule)).await?;
            let mut changes = Changes::new();
            for (of, is) in facts()? {
                about(&mut changes, of, is)?;
            }
            commit(&branch, session, changes).await?;
            let stack = branch.stack().perform(session).await?;
            let mut transaction = stack.transaction();
            let here = session_layer();
            for (of, is) in [
                ("t:0", "t:0".parse()?),
                ("t:2", "t:0".parse()?),
                ("t:8", here.clone()),
                (here.to_string().as_str(), here.clone()),
            ] {
                transaction = transaction
                    .assert(stated("p/b", of, Value::Entity(is))?.at(here.clone()))
                    .assert(stated("x/n", of, Value::UnsignedInt(1))?.at(here.clone()));
            }
            transaction.commit().publish().perform(session).await?;

            let predicate: ConceptDescriptor = serde_json::from_value(json!({
                "with": { "value": { "the": "z/u", "cardinality": "many", "in": var("where") } }
            }))?;
            let names = ["this", "value", "where"];
            let mut terms = Parameters::new();
            for name in names {
                terms.insert(name.to_string(), Term::<Any>::var(name));
            }
            let premise = Premise::Assert(Proposition::Concept(ConceptQuery { predicate, terms }));
            let placed = laying(stack.query(), unsaid(&rule))
                .select(PremiseQuery::new(vec![premise], names)?)
                .perform(session)
                .try_vec()
                .await?;
            assert!(
                placed
                    .iter()
                    .all(|row| row.get("where") == Some(&Value::Entity(memory_layer()))),
                "{name}, in a layer: {placed:?}"
            );

            let names = ["this", "value"];
            let premise = Premise::Assert(Proposition::Concept(asking("z/u")?));
            let rows = laying(stack.query(), unsaid(&rule))
                .select(PremiseQuery::new(vec![premise], names)?)
                .perform(session)
                .try_vec()
                .await;
            read.push(rows.map(|rows| {
                assert_eq!(placed.len(), rows.len(), "{name}, in a layer");
                let mut listed: Vec<String> = rows
                    .iter()
                    .map(|row| format!("{:?}", names.map(|name| row.get(name))))
                    .collect();
                listed.sort();
                listed
            }));
        }
        let one = read.pop().expect("the read of one");
        let many = read
            .pop()
            .expect("the read of many")
            .with_context(|| format!("{name}, many, in each layer"))?;
        assert!(!many.is_empty(), "{name} answers something");
        if !matches!(&one, Ok(one) if *one == many) {
            failed.push(format!("{name}: {one:?}, not {many:?}"));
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
            async fn it_answers_where_the_terms_agree_as_a_read_of_many_does() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                agreeing_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_selects_a_concept_whose_field_is_its_subject() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                selected_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_compares_the_value_elected() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                elected_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_commits_what_wakes_an_effect_reading_one_variable_twice() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                effect_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_answers_a_subscription_as_a_fresh_read() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                subscribed_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_answers_in_each_layer_as_a_read_of_many_does() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                layered_scenario(&session, &peer).await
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
