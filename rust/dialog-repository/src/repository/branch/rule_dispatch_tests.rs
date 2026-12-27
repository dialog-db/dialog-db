//! A read of a derived relation with its entity bound evaluates only the
//! rules whose guard the entity's facts can meet (see `dispatch` in
//! `dialog-query`), and answers what evaluating every rule answers, in
//! each layer: the primary, the session, each layer bound, and none
//! named. The rules' premises read the primary (`in: memory:`), or say no
//! layer in what is stored and so read every one.
//!
//! The oracle is the engine itself. Rules are indexed by guard only
//! where enough of them share one, so a branch holding the two rules
//! that can answer evaluates both for every read, and a branch holding
//! those two and three more that never match dispatches. Both hold the
//! same facts and must answer alike. The rules arrive as a peer's,
//! already written and pulled.
//!
//! Each runs on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::{
    AttributeStatement, Cardinality, ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters,
    Premise, Proposition, Relation, Term,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Stack, session_layer};

/// The attribute each rule is guarded by.
const KIND: &str = "probe.dispatch/kind";
/// The relation every rule concludes.
const SHOWN: &str = "probe.dispatch/shown";
/// The entity read.
const SUBJECT: &str = "id:a";

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The relation the rule for `kind` reads what it shows from.
fn label(kind: &str) -> String {
    format!("probe.dispatch/label-{kind}")
}

/// `shown(this) := label :- kind(this) = kind, label-kind(this) = label`,
/// its body reading every layer where `every_layer`, and the primary
/// otherwise.
fn rule(kind: &str, every_layer: bool) -> Result<DeductiveRule> {
    let mut rule = json!({
        "deduce": { "with": { "shown": { "the": SHOWN, "as": "text:", "cardinality": "many" } } },
        "when": [
            {
                "assert": { "with": { "kind": { "the": KIND, "as": "text:", "cardinality": "many" } } },
                "where": { "this": variable("this"), "kind": kind }
            },
            {
                "assert": { "with": { "label": { "the": label(kind), "as": "text:" } } },
                "where": { "this": variable("this"), "label": variable("shown") }
            }
        ]
    });
    if !every_layer {
        rule["when"][0]["assert"]["with"]["kind"]["in"] = json!("memory:");
        rule["when"][1]["assert"]["with"]["label"]["in"] = json!("memory:");
    }
    Ok(serde_json::from_value(rule)?)
}

/// A read of [`SHOWN`] of [`SUBJECT`], or of every entity, in the layer
/// `layer` names: a constant, `{"?": …}` for the variable `where`, or
/// none.
fn read(bound: bool, layer: Option<Json>) -> Result<Premise> {
    let mut field = json!({ "the": SHOWN, "as": "text:", "cardinality": "many" });
    let variable_layer = matches!(&layer, Some(Json::Object(_)));
    if let Some(layer) = layer {
        field["in"] = layer;
    }
    let predicate: ConceptDescriptor =
        serde_json::from_value(json!({ "with": { "shown": field } }))?;
    let mut terms = Parameters::new();
    let this = match bound {
        true => Term::Constant(Value::Entity(SUBJECT.parse()?)),
        false => Term::var("this"),
    };
    terms.insert("this".into(), this);
    terms.insert("shown".into(), Term::var("shown"));
    if variable_layer {
        terms.insert("where".into(), Term::var("where"));
    }
    Ok(Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate,
        terms,
    })))
}

/// What `premise` answers on `stack`, each row the values of `select`,
/// spelled and sorted.
async fn answered<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    premise: Premise,
    select: &[&str],
) -> Result<Vec<String>> {
    let query = PremiseQuery::new(vec![premise], select.iter().copied())?;
    let rows = stack
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|row| {
            select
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
    spelled.sort();
    Ok(spelled)
}

/// `the` of [`SUBJECT`] holding `value`.
fn fact(the: &str, value: &str, cardinality: Cardinality) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: SUBJECT.parse()?,
        is: Value::String(value.into()),
        cardinality: Some(cardinality),
    })
}

/// What every read of [`SHOWN`] answers on a branch `name` holding the
/// rules for `kinds`, arrived as a peer's: the subject is an order in
/// the primary and an invoice in the session, with a label for each in
/// the layer it is that kind in, and a label for a quote, which it is
/// not, in both.
async fn answers<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    name: &str,
    kinds: &[&str],
    every_layer: bool,
) -> Result<Vec<(String, Vec<String>)>> {
    let repo = test_repo(session, peer).await;
    let local = repo.branch(name).open().perform(session).await?;
    local
        .transaction()
        .assert(fact(KIND, "order", Cardinality::Many)?)
        .assert(fact(&label("order"), "purchase", Cardinality::One)?)
        .assert(fact(&label("quote"), "estimate", Cardinality::One)?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let remote = repo
        .branch(format!("{name}-remote"))
        .open()
        .perform(session)
        .await?;
    let mut changes = Changes::new();
    for kind in kinds {
        (&rule(kind, every_layer)?).assert(&mut changes);
    }
    arrive(&remote, session, changes).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    let local = repo.branch(name).open().perform(session).await?;
    let stack = local.stack().perform(session).await?;
    stack
        .transaction()
        .assert(fact(KIND, "invoice", Cardinality::Many)?.at(session_layer()))
        .assert(fact(&label("invoice"), "bill", Cardinality::One)?.at(session_layer()))
        .assert(fact(&label("quote"), "offer", Cardinality::One)?.at(session_layer()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let session_name = session_layer().to_string();

    let mut all = Vec::new();
    for bound in [true, false] {
        let layers = [
            ("primary", Some(json!("memory:")), false),
            ("session", Some(json!(session_name)), false),
            ("each", Some(variable("where")), true),
            ("none", None, false),
        ];
        for (layer, named, binds) in layers {
            let select: &[&str] = match binds {
                true => &["shown", "where"],
                false => &["shown"],
            };
            let rows = answered(&stack, session, read(bound, named)?, select).await?;
            all.push((format!("{layer} bound={bound}"), rows));
        }
    }
    Ok(all)
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    // What a rule whose head names no layer deduces is in the primary: a
    // read of it, one naming none and one binding the layer find it, and a
    // read of the session finds stored facts alone.
    for (every_layer, deduced) in [(false, vec!["purchase"]), (true, vec!["bill", "purchase"])] {
        // Two rules share the guard: too few to dispatch by, so every read
        // evaluates both.
        let every = answers(
            session,
            peer,
            &format!("every-{every_layer}"),
            &["order", "invoice"],
            every_layer,
        )
        .await?;
        // Five do: a read of the subject evaluates the rules for the kinds
        // the layers their premises read hold.
        let dispatched = answers(
            session,
            peer,
            &format!("dispatched-{every_layer}"),
            &["order", "invoice", "quote", "receipt", "refund"],
            every_layer,
        )
        .await?;
        assert_eq!(dispatched, every, "leaving rules out changes no answer");

        for (read, rows) in &dispatched {
            let expected: Vec<String> = match read.split(' ').next() {
                Some("session") => Vec::new(),
                Some("each") => deduced.iter().map(|row| format!("{row} memory:")).collect(),
                _ => deduced.iter().map(|row| row.to_string()).collect(),
            };
            assert_eq!(rows, &expected, "{read}, every layer: {every_layer}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_dispatches_in_each_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run
/// of `it_dispatches_in_each_layer_on_a_volatile_branch` pins the
/// scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_dispatches_in_each_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
