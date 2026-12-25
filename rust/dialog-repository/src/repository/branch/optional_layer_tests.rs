//! An optional read in a layer another premise names keeps its row where the
//! layer holds no value (#1331), asked anew and by a subscription as facts
//! come and go, as a query and by a rule a peer wrote, in every order of the
//! premises. The layer is bound by a read, by a derived read, by an equality
//! to a name no layer has, or written in place. Run on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::{Context as _, Result};
use dialog_corpus::{Changes, Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, memory_layer, session_layer};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A read of `the` of `?d`.
fn read(the: &str, cardinality: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
        "where": { "of": var("d"), "is": var(is) }
    })
}

/// A write of `the` about `?d`.
fn write(the: &str, is: &str) -> Json {
    json!({
        "attribute": { "the": the, "cardinality": "many" },
        "of": var("d"),
        "is": var(is)
    })
}

fn rule(head: Vec<Json>, when: &[Json]) -> Result<DeductiveRule> {
    let rule = json!({ "deduce": head, "when": when });
    Ok(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?)
}

fn fact(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse::<Entity>()?,
        is,
        cardinality: Some(Cardinality::Many),
    })
}

fn text(is: &str) -> Value {
    Value::String(is.into())
}

/// Documents enough that the engine merges their reads.
const DOCUMENTS: usize = 40;

/// How the premises name the layer, and what a document holds there.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Layer {
    Read,
    Derived,
    Equal,
    Constant,
}

/// The premises: a title, one naming the layer unless it is written in
/// place, and the optional read of the note.
fn premises(layer: Layer) -> Vec<Json> {
    let none = json!({ "entity:": "memory:none" });
    let mut note = read("doc/note", "one", "n");
    note["assert"]["optional"] = json!(true);
    note["where"]["in"] = match layer {
        Layer::Constant => none.clone(),
        _ => var("l"),
    };
    let mut premises = vec![read("doc/title", "one", "t"), note];
    match layer {
        Layer::Read => premises.push(read("doc/shared", "many", "l")),
        Layer::Derived => premises.push(read("doc/lent", "many", "l")),
        Layer::Equal => premises.push(json!({
            "assert": "==",
            "where": { "this": var("l"), "is": none }
        })),
        Layer::Constant => {}
    }
    premises
}

/// Every order of `premises`.
fn orders(premises: Vec<Json>) -> Vec<Vec<Json>> {
    if premises.len() < 2 {
        return vec![premises];
    }
    (0..premises.len())
        .flat_map(|at| {
            let mut rest = premises.clone();
            let first = rest.remove(at);
            orders(rest).into_iter().map(move |mut order| {
                order.insert(0, first.clone());
                order
            })
        })
        .collect()
}

/// Each row's document and what `name` binds there, `-` where nothing.
fn spelled(rows: &[PremiseRow], name: &str) -> BTreeSet<String> {
    rows.iter()
        .map(|row| {
            let of = |name: &str| match row.get(name) {
                Some(Value::Entity(entity)) => entity.to_string(),
                Some(Value::String(text)) => text.clone(),
                Some(other) => format!("{other:?}"),
                None => "-".to_string(),
            };
            format!("{} {}", of("d"), of(name))
        })
        .collect()
}

fn set(rows: &[&str]) -> BTreeSet<String> {
    rows.iter().map(|row| row.to_string()).collect()
}

/// A query answered anew and by one subscription, compared at each step.
struct Asked {
    query: PremiseQuery,
    name: &'static str,
    live: crate::Subscription<PremiseQuery>,
    held: BTreeSet<String>,
}

impl Asked {
    fn new(branch: &Branch, premises: &[Json], name: &'static str) -> Result<Self> {
        let premises = premises
            .iter()
            .map(|each| {
                Ok(Premise::Assert(serde_json::from_value::<Proposition>(
                    each.clone(),
                )?))
            })
            .collect::<Result<Vec<_>>>()?;
        let query = PremiseQuery::new(premises, ["d", name])?;
        Ok(Self {
            live: branch.subscribe(query.clone()),
            query,
            name,
            held: BTreeSet::new(),
        })
    }

    async fn check<S: PeerSpace>(
        &mut self,
        branch: &Branch,
        session: &Peer<S, Session>,
        expected: &[&str],
    ) -> Result<()> {
        let rows = branch
            .query()
            .select(self.query.clone())
            .perform(session)
            .try_vec()
            .await?;
        let fresh = spelled(&rows, self.name);
        if let Some(change) = self.live.poll(session).await? {
            for gone in spelled(&change.retracted, self.name) {
                self.held.remove(&gone);
            }
            self.held.extend(spelled(&change.asserted, self.name));
        }
        anyhow::ensure!(fresh == set(expected), "anew {fresh:?}, not {expected:?}");
        anyhow::ensure!(self.held == fresh, "live {:?}, anew {fresh:?}", self.held);
        Ok(())
    }
}

/// One order of the premises, on a branch of its own.
async fn keeps_rows<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    layer: Layer,
    order: &[Json],
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(&rule(
            vec![write("doc/lent", "l")],
            &[read("doc/shared", "many", "l")],
        )?)
        .assert(fact("doc/title", "doc:1", text("one"))?)
        .assert(fact("doc/shared", "doc:1", Value::Entity(session_layer()))?)
        .assert(fact("doc/note", "doc:1", text("hello"))?.at(session_layer()))
        .assert(fact("doc/title", "doc:2", text("two"))?)
        .assert(fact("doc/shared", "doc:2", Value::Entity(memory_layer()))?)
        .assert(fact("doc/note", "doc:2", text("elsewhere"))?.at(session_layer()))
        .commit()
        .publish()
        .perform(session)
        .await?;

    // The rule arrives as a peer's does, already written.
    let mut concluded = write("log/note", "n");
    concluded["optional"] = json!(true);
    let mut changes = Changes::new();
    (&rule(vec![write("log/title", "t"), concluded], order)?).assert(&mut changes);
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;

    let mut notes = Asked::new(&branch, order, "n")?;
    let mut titles = Asked::new(&branch, &[read("log/title", "many", "t")], "t")?;
    let mut logged = Asked::new(&branch, &[read("log/note", "many", "n")], "n")?;
    // Where the premises name no layer there is, no note is ever read.
    let named = matches!(layer, Layer::Read | Layer::Derived);

    let (first, log): (&[&str], &[&str]) = match named {
        true => (&["doc:1 hello", "doc:2 -"], &["doc:1 hello"]),
        false => (&["doc:1 -", "doc:2 -"], &[]),
    };
    notes.check(&branch, session, first).await?;
    logged.check(&branch, session, log).await?;
    let both = ["doc:1 one", "doc:2 two"];
    titles.check(&branch, session, &both).await?;

    // The note `doc:2` lacks is written into its layer.
    let written = fact("doc/note", "doc:2", text("there"))?;
    branch
        .transaction()
        .assert(written.clone())
        .commit()
        .publish()
        .perform(session)
        .await?;
    let (then, log): (&[&str], &[&str]) = match named {
        true => (
            &["doc:1 hello", "doc:2 there"],
            &["doc:1 hello", "doc:2 there"],
        ),
        false => (first, &[]),
    };
    notes
        .check(&branch, session, then)
        .await
        .context("written")?;
    logged
        .check(&branch, session, log)
        .await
        .context("written")?;
    titles
        .check(&branch, session, &both)
        .await
        .context("written")?;

    // And taken away: the row stays, its note gone.
    branch
        .transaction()
        .retract(written)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let log: &[&str] = if named { &["doc:1 hello"] } else { &[] };
    notes.check(&branch, session, first).await.context("gone")?;
    logged.check(&branch, session, log).await.context("gone")?;
    titles
        .check(&branch, session, &both)
        .await
        .context("gone")?;
    Ok(())
}

async fn keeps_every_row<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let mut wrong = Vec::new();
    for layer in [Layer::Read, Layer::Derived, Layer::Equal, Layer::Constant] {
        for (at, order) in orders(premises(layer)).iter().enumerate() {
            if let Err(error) = keeps_rows(session, peer, layer, order).await {
                wrong.push(format!("{layer:?}, order {at}: {error:#}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A document whose note is in no layer at all: the read merged with the
/// other premises failed as a whole, `Can not set "l" to Absent`, where it
/// did not only lose the row.
async fn answers_beside_a_document_with_no_value<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut transaction = branch.transaction();
    let mut expected = Vec::new();
    for at in 0..DOCUMENTS {
        let document = format!("doc:{at:03}");
        transaction = transaction
            .assert(fact("doc/title", &document, text("title"))?)
            .assert(fact(
                "doc/shared",
                &document,
                Value::Entity(session_layer()),
            )?);
        if at % 2 == 0 {
            transaction =
                transaction.assert(fact("doc/note", &document, text("kept"))?.at(session_layer()));
            expected.push(format!("{document} kept"));
        } else {
            expected.push(format!("{document} -"));
        }
    }
    transaction.commit().publish().perform(session).await?;
    let expected: Vec<&str> = expected.iter().map(String::as_str).collect();
    for (at, order) in orders(premises(Layer::Read)).iter().enumerate() {
        Asked::new(&branch, order, "n")?
            .check(&branch, session, &expected)
            .await
            .with_context(|| format!("order {at}"))?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_answers_beside_a_document_with_no_value_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    answers_beside_a_document_with_no_value(&session, &peer).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_answers_beside_a_document_with_no_value_on_a_volatile_branch` covers
/// the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_beside_a_document_with_no_value_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    answers_beside_a_document_with_no_value(&session, &peer).await
}

#[dialog_common::test]
async fn it_keeps_a_row_with_no_value_in_its_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    keeps_every_row(&session, &peer).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_keeps_a_row_with_no_value_in_its_layer_on_a_volatile_branch` covers
/// the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_row_with_no_value_in_its_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    keeps_every_row(&session, &peer).await
}
