//! What `Branch::export` wrote goes back in with `Branch::import`, and a file
//! says nothing on a branch that a commit or a peer could not:
//!
//! - a space of data, rules, a command, a declared attribute and long values
//!   answers in its copy as it did, through CSV;
//! - a concept of the notation has its name in the copy;
//! - the copy's history is its own, and a delegation or an asset in a file is
//!   none in the copy;
//! - a rule that a commit would refuse stays out with the error it is refused
//!   by, whatever is stored beside it, and one written by 0.5 is the
//!   rule its migration makes of it;
//! - what a rule is found by is written from its body, not from the file;
//! - what stays out does not keep the rest out.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Cursor, Error as IoError};
use std::mem::take;
use std::pin::Pin;
use std::slice::from_ref;
use std::sync::Arc;
use std::task::{Context, Poll};

use anyhow::Result;
use dialog_corpus::tree::META_MOVED_FROM;
use dialog_corpus::{
    Changes, Composite, DialogCorpusError, Entity, Exporter, Fact, InputError, Selector, Statement,
    Update, Value,
};
use dialog_csv::{CsvExporter, CsvImporter};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::{AttributeDescriptor, DeclarationError};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::migration::concept_identity_v1;
use dialog_query::query::Output as _;
use dialog_query::rule::body::FORMAT;
use dialog_query::rule::source::{Name, SourceMap, maps_at};
use dialog_query::rule::statement::index_attrs;
use dialog_query::{Cardinality, DeductiveRule, InductiveRule, Parameters, Term, Type};
use futures_util::{TryStreamExt as _, stream};
use parking_lot::Mutex;
use serde_json::{Value as Json, json};
use tokio::io::{AsyncRead, ReadBuf, Result as IoResult};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, CommitError, ImportedFacts, LeftOut, RuleError, Transaction, Transient};

#[cfg(not(target_arch = "wasm32"))]
use super::migrate_once_tests::{DEVICES, Store};
use super::rule_layer_tests::rule_facts;
use super::syntax_rule_tests::expands;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Keeps what is exported.
#[derive(Clone, Default)]
struct Collect(Arc<Mutex<Vec<Fact>>>);

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl Exporter for Collect {
    async fn write(&mut self, fact: &Fact) -> Result<(), DialogCorpusError> {
        self.0.lock().push(fact.clone());
        Ok(())
    }

    async fn close(&mut self) -> Result<(), DialogCorpusError> {
        Ok(())
    }
}

/// A premise reading a text under `the` into the variable `is`.
fn read(the: &str, is: &str) -> serde_json::Value {
    json!({
        "assert": { "with": { "text": { "the": the, "as": "text:" } } },
        "where": { "this": { "?": { "name": "this" } }, "text": { "?": { "name": is } } }
    })
}

/// The claim that `:doc/title` is the relation `doc/title` of a text, as a
/// `concept` of the notation is stored.
struct Claimed;

impl Claimed {
    fn value() -> Value {
        let the = Value::Symbol("doc/title".parse().unwrap());
        let parts = [("the", the), ("type", text("text"))];
        let parts = parts.map(|(part, is)| (text(part), is));
        Value::Composite(Composite::map(parts).unwrap())
    }
}

impl Statement for Claimed {
    fn assert(self, update: &mut impl Update) {
        let (the, of) = ("dialog.concept/value", "doc/title:");
        let (the, of) = (the.parse().unwrap(), of.parse().unwrap());
        update.record(the, of, Self::value(), Cardinality::Many);
    }

    fn retract(self, update: &mut impl Update) {
        let (the, of) = ("dialog.concept/value", "doc/title:");
        update.unrecord(the.parse().unwrap(), of.parse().unwrap(), Self::value());
    }
}

/// A deduction of a text under `to` from the one under `from`.
fn deducing(to: &str, from: &str) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "text": { "the": to, "as": "text:" } } },
        "when": [read(from, "text")]
    }))?)
}

/// An effect writing the text under `from` under `to`.
fn inducing(to: &str, from: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "text": { "the": to, "as": "text:" } } },
        "when": [read(from, "text")]
    }))?)
}

/// [`inducing`], ended by what it writes: a commit that brings its facts with it
/// takes it.
fn inducing_once(to: &str, from: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "text": { "the": to, "as": "text:" } } },
        "when": [read(from, "text")],
        "unless": [read(to, "text")]
    }))?)
}

fn fact(the: &str, of: &str, is: Value) -> Result<Fact> {
    Ok(Fact {
        the: the.parse()?,
        of: of.parse()?,
        is,
    })
}

fn text(text: &str) -> Value {
    Value::String(text.into())
}

/// What installing `rule` stores.
fn stored(rule: impl Statement) -> Vec<Fact> {
    let mut changes = Changes::new();
    rule.assert(&mut changes);
    let instructions = changes.into_instructions().into_iter();
    instructions.map(|one| one.fact().clone()).collect()
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    statement: impl Statement,
) -> Result<()> {
    let transaction = branch.transaction().assert(statement);
    transaction.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Facts an application writes.
struct Facts(Vec<Fact>);

impl Statement for Facts {
    fn assert(self, update: &mut impl Update) {
        for Fact { the, of, is } in self.0 {
            update.associate(the, of, is, Cardinality::Many);
        }
    }

    fn retract(self, update: &mut impl Update) {
        for Fact { the, of, is } in self.0 {
            update.dissociate(the, of, is);
        }
    }
}

/// The name of the definition stored under an entity, as installing it writes.
struct Named(Entity);

impl Statement for Named {
    fn assert(self, update: &mut impl Update) {
        let (the, is) = (
            "dialog.meta/name",
            Value::Entity("db:named".parse().unwrap()),
        );
        update.record(the.parse().unwrap(), self.0, is, Cardinality::Many);
    }

    fn retract(self, update: &mut impl Update) {
        let (the, is) = (
            "dialog.meta/name",
            Value::Entity("db:named".parse().unwrap()),
        );
        update.unrecord(the.parse().unwrap(), self.0, is);
    }
}

/// `branch` as the CSV file an export of it is.
async fn exported<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Vec<u8>> {
    let facts = Collect::default();
    branch.export(facts.clone()).perform(session).await?;
    let facts = facts.0.lock().clone();
    let mut file = Vec::new();
    {
        let mut exporter = CsvExporter::from(&mut file);
        for fact in &facts {
            exporter.write(fact).await?;
        }
        exporter.close().await?;
    }
    Ok(file)
}

async fn import<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    facts: Vec<Fact>,
) -> Result<ImportedFacts> {
    let rows = stream::iter(facts.into_iter().map(Ok::<_, DialogCorpusError>));
    let imported = branch.import(rows).perform(session).await?;
    branch.refresh(session).await?;
    Ok(imported)
}

/// The texts read under `the`, of whom.
async fn texts<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<(String, String)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": {
                "text": { "the": the, "as": "text:" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut texts: Vec<_> = rows
        .iter()
        .filter_map(|row| match row.source().value_of("text")? {
            Value::String(text) => Some((row.entity().to_string(), text.clone())),
            _ => None,
        })
        .collect();
    texts.sort();
    Ok(texts)
}

/// What `branch` stores under `the`.
async fn held<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<Fact>> {
    let held = branch.claims().select(Selector::new().the(the.parse()?));
    Ok(held
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?)
}

/// A session, a space to export and an empty one to import into.
async fn spaces<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<(Branch, Branch)> {
    let mut branches = Vec::new();
    for _ in 0..2 {
        let repo = test_repo(session, peer).await;
        branches.push(repo.branch("main").open().perform(session).await?);
    }
    let copy = branches.pop().expect("two");
    Ok((branches.pop().expect("two"), copy))
}

/// How a file goes in.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Goes {
    /// By itself, as [`Import::perform`](crate::Import::perform) commits it.
    Alone,
    /// In a branch's transaction, with a record of it.
    Staged,
    /// In a stack's, with a record of it.
    Stacked,
}

async fn round_trip<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    goes: Goes,
) -> Result<()> {
    let (space, copy) = spaces(session, peer).await?;
    let deduced = deducing("doc/label", "doc/title")?;
    let effect = match goes {
        Goes::Alone => inducing("doc/copied", "doc/title")?,
        _ => inducing_once("doc/copied", "doc/title")?,
    };
    let command: Entity = "concept:ping".parse()?;
    let photo = Value::Bytes((0..1_000).map(|at| (at % 251) as u8).collect());
    let titled = AttributeDescriptor::new(
        "doc/title".parse()?,
        "what it is called",
        Cardinality::One,
        Some(Type::String),
    );
    commit(&space, session, deduced.clone()).await?;
    commit(&space, session, effect.clone()).await?;
    commit(&space, session, Transient(command.clone())).await?;
    commit(&space, session, Named(effect.this())).await?;
    commit(&space, session, Claimed).await?;
    commit(&space, session, expands("app/twice", "app/made")?).await?;
    let declaring = space.transaction().declare(&titled)?;
    declaring.commit().publish().perform(session).await?;
    let gone = AttributeDescriptor::new("doc/gone".parse()?, "", Cardinality::One, None);
    space.refresh(session).await?;
    let revoking = space.transaction().revoke(&gone)?;
    revoking.commit().publish().perform(session).await?;
    space.refresh(session).await?;
    let data = Facts(vec![
        fact("doc/title", "doc:1", text("One"))?,
        fact("doc/title", "doc:2", text("Two, \"quoted\"\nand broken"))?,
        fact("doc/photo", "doc:1", photo.clone())?,
    ]);
    commit(&space, session, data).await?;
    // A person's word over the effect's stands in the copy too: importing the
    // effect does not run it.
    commit(
        &space,
        session,
        Facts(vec![fact("doc/copied", "doc:3", text("by hand"))?]),
    )
    .await?;

    let file = exported(&space, session).await?;
    let rows = CsvImporter::from(Cursor::new(file));
    let record = Facts(vec![fact("seed/from", "seed:1", text("the file"))?]);
    let imported = match goes {
        Goes::Alone => copy.import(rows).perform(session).await?,
        _ => {
            let mut read = copy.import(rows).read().await?;
            let left_out = take(&mut read.left_out);
            assert_eq!(copy.revision(), None, "reading writes nothing");
            if goes == Goes::Staged {
                let staged = copy.transaction().import(read).assert(record);
                staged.commit().publish().perform(session).await?;
            } else {
                let stack = copy.stack().perform(session).await?;
                let staged = stack.transaction().import(read).assert(record);
                staged.commit().publish().perform(session).await?;
            }
            copy.refresh(session).await?;
            let revision = copy.revision();
            ImportedFacts { revision, left_out }
        }
    };
    copy.refresh(session).await?;
    let recorded = held(&copy, session, "seed/from").await?.len();
    assert_eq!(recorded, usize::from(goes != Goes::Alone));

    for the in ["doc/title", "doc/label", "doc/copied"] {
        let texts_of_space = texts(&space, session, the).await?;
        assert!(!texts_of_space.is_empty(), "{the}");
        assert_eq!(texts(&copy, session, the).await?, texts_of_space, "{the}");
    }
    assert_eq!(held(&copy, session, "doc/photo").await?[0].is, photo);
    for the in [
        "dialog.rule/source",
        "dialog.rule/derives",
        "dialog.rule/reads",
        "dialog.rule/conclusion",
        "dialog.rule/on",
        "dialog.rule/induces",
        "dialog.rule/operator",
        "dialog.concept/transient",
        "dialog.concept/value",
        "dialog.meta/name",
        "dialog.attribute/identifier",
        "dialog.attribute/type",
        "dialog.attribute/cardinality",
        "dialog.attribute/description",
        "dialog.attribute/revoked",
    ] {
        let of_space = held(&space, session, the).await?;
        assert!(!of_space.is_empty(), "{the}");
        assert_eq!(held(&copy, session, the).await?, of_space, "{the}");
    }

    // All that stayed out is the history of the space, and it is said.
    assert!(!imported.left_out.is_empty());
    for left in &imported.left_out {
        assert!(
            matches!(left, LeftOut::Fact { fact, .. } if fact.the.as_str() == "dialog.db/revision"),
            "{left}"
        );
    }
    assert_eq!(copy.log(session, 100).await?.len(), 1, "one commit");
    assert!(imported.revision.is_some());
    assert_eq!(copy.revision(), imported.revision);

    // The copy goes on: the effect runs for what is written there.
    let data = Facts(vec![fact("doc/title", "doc:4", text("Four"))?]);
    commit(&copy, session, data).await?;
    let copied = texts(&copy, session, "doc/copied").await?;
    assert!(copied.contains(&("doc:4".into(), "Four".into())));
    assert!(copied.contains(&("doc:3".into(), "by hand".into())));
    Ok(())
}

#[dialog_common::test]
async fn it_answers_in_the_copy_what_the_space_answered_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for goes in [Goes::Alone, Goes::Staged, Goes::Stacked] {
        Box::pin(round_trip(&session, &peer, goes)).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is. The volatile one covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_in_the_copy_what_the_space_answered_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    for goes in [Goes::Alone, Goes::Staged, Goes::Stacked] {
        Box::pin(round_trip(&session, &peer, goes)).await?;
    }
    Ok(())
}

/// What a file says and the branch does not take is missing, and the history of
/// the space it came from is not. Reading writes nothing, so a caller that
/// wants the whole file or none of it has written none of it.
#[dialog_common::test]
async fn it_says_what_is_missing_of_a_file_before_anything_is_written() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let title = fact("doc/title", "doc:1", text("One"))?;
    let history = fact("dialog.db/revision", "db:1", text("of the space"))?;
    let status = fact("dialog.rule/invalid", "rule:1", text("said"))?;
    let read = async |facts: Vec<Fact>| {
        let rows = stream::iter(facts.into_iter().map(Ok::<_, DialogCorpusError>));
        copy.import(rows).read().await
    };

    let whole = read(vec![title.clone(), history.clone()]).await?;
    assert_eq!(whole.left_out.len(), 1);
    assert!(whole.missing().next().is_none());

    let spoiled = read(vec![title, history, status.clone()]).await?;
    let missing: Vec<_> = spoiled.missing().collect();
    assert!(
        matches!(missing[..], [LeftOut::Fact { fact, .. }] if *fact == status),
        "{missing:?}"
    );
    copy.refresh(&session).await?;
    assert_eq!(copy.revision(), None);
    Ok(())
}

/// A staged file lands with what is staged beside it, or not at all: where the
/// commit refuses the record, nothing of the file is written.
#[dialog_common::test]
async fn it_writes_nothing_of_a_file_whose_record_is_refused() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let mut facts = stored(deducing("doc/label", "doc/title")?);
    facts.push(fact("doc/title", "doc:1", text("One"))?);
    let rows = stream::iter(facts.into_iter().map(Ok::<_, DialogCorpusError>));
    let read = copy.import(rows).read().await?;
    assert!(read.left_out.is_empty(), "{:?}", read.left_out);
    let record = Facts(vec![fact("dialog.db/revision", "db:1", text("mine"))?]);
    let staged = copy.transaction().import(read).assert(record);
    let refused = staged.commit().publish().perform(&session).await;
    assert!(
        matches!(
            refused,
            Err(CommitError::Fact(DialogCorpusError::ReservedRelation(_)))
        ),
        "{refused:?}"
    );
    copy.refresh(&session).await?;
    assert_eq!(copy.revision(), None);
    Ok(())
}

/// On a branch that holds something of what the file says, a staged file leaves
/// what the file imported by itself does: a person's revocation, description
/// and value all stand beside the file's.
#[dialog_common::test]
async fn it_stages_a_file_beside_what_the_branch_holds() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let described = |the: &str, said: &str| -> Result<AttributeDescriptor> {
        let the = the.parse()?;
        Ok(AttributeDescriptor::new(
            the,
            said,
            Cardinality::Many,
            Some(Type::String),
        ))
    };
    let gone = described("doc/gone", "")?;
    let (space, _) = spaces(&session, &peer).await?;
    let transaction = space.transaction();
    let transaction = transaction
        .declare(&gone)?
        .declare(&described("doc/kept", "theirs")?)?;
    transaction.commit().publish().perform(&session).await?;
    let rows = Collect::default();
    space.export(rows.clone()).perform(&session).await?;
    let mut declared = take(&mut *rows.0.lock());
    declared.retain(|fact| fact.the.as_str().starts_with("dialog.attribute/"));
    let of = declared
        .iter()
        .find(|fact| fact.is == text("doc/gone"))
        .map(|fact| fact.of.clone())
        .expect("the attribute was exported");
    let revocation = Fact {
        the: "dialog.attribute/revoked".parse()?,
        of,
        is: text("doc/gone"),
    };

    for revokes in [false, true] {
        let mut facts = declared.clone();
        facts.push(fact("doc/title", "doc:1", text("Theirs"))?);
        facts.extend(revokes.then(|| revocation.clone()));
        let mut left = Vec::new();
        for goes in [Goes::Alone, Goes::Staged, Goes::Stacked] {
            let (_, copy) = spaces(&session, &peer).await?;
            let mine = copy.transaction().revoke(&gone)?;
            let mine = mine.declare(&described("doc/kept", "mine")?)?;
            mine.commit().publish().perform(&session).await?;
            copy.refresh(&session).await?;
            let title = Facts(vec![fact("doc/title", "doc:1", text("Mine"))?]);
            commit(&copy, &session, title).await?;

            let rows = stream::iter(facts.clone().into_iter().map(Ok::<_, DialogCorpusError>));
            match goes {
                Goes::Alone => {
                    copy.import(rows).perform(&session).await?;
                }
                Goes::Staged => {
                    let read = copy.import(rows).read().await?;
                    let staged = copy.transaction().import(read).commit();
                    staged.publish().perform(&session).await?;
                }
                Goes::Stacked => {
                    let read = copy.import(rows).read().await?;
                    let stack = copy.stack().perform(&session).await?;
                    let staged = stack.transaction().import(read).commit();
                    staged.publish().perform(&session).await?;
                }
            }
            copy.refresh(&session).await?;
            let mut stands = Vec::new();
            for the in [
                "doc/title",
                "dialog.attribute/identifier",
                "dialog.attribute/description",
                "dialog.attribute/revoked",
            ] {
                let mut held: Vec<String> = held(&copy, &session, the)
                    .await?
                    .iter()
                    .map(|fact| format!("{:?}", fact.is))
                    .collect();
                held.sort();
                stands.push(held);
            }
            assert_eq!(stands[0].len(), 2, "{goes:?}: both titles");
            assert_eq!(stands[1].len(), 2, "{goes:?}: both attributes declared");
            assert_eq!(stands[2].len(), 2, "{goes:?}: both descriptions");
            assert_eq!(stands[3].len(), 1, "{goes:?}: revocation stored");
            left.push(stands);
        }
        assert_eq!(left[1], left[0], "staged, as by itself");
        assert_eq!(left[2], left[0], "through a stack, as by itself");
    }
    Ok(())
}

/// A file declares an attribute beside what the transaction asked of it before,
/// and takes nothing of that back; what is asked after the file wins over it.
#[dialog_common::test]
async fn it_declares_an_attribute_beside_what_was_asked_before() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let the = "doc/gone";
    let attribute =
        AttributeDescriptor::new(the.parse()?, "", Cardinality::Many, Some(Type::String));
    let revoked = "dialog.attribute/revoked";
    let identifier = "dialog.attribute/identifier";

    for (declares, revokes) in [(true, false), (false, true), (true, true)] {
        let (space, copy) = spaces(&session, &peer).await?;
        // Declared, then revoked beside it, as two peers leave it.
        let facts = {
            let transaction = space.transaction().declare(&attribute)?;
            transaction.commit().publish().perform(&session).await?;
            let rows = Collect::default();
            space.export(rows.clone()).perform(&session).await?;
            let mut facts = take(&mut *rows.0.lock());
            facts.retain(|fact| fact.the.as_str().starts_with("dialog.attribute/"));
            let of = facts[0].of.clone();
            if !declares {
                facts.clear();
            }
            if revokes {
                let the = revoked.parse()?;
                let is = text("doc/gone");
                facts.push(Fact { the, of, is });
            }
            facts
        };
        let rows = || stream::iter(facts.clone().into_iter().map(Ok::<_, DialogCorpusError>));
        let left = async |transaction: Transaction<&Branch>, copy: &Branch| {
            transaction.commit().publish().perform(&session).await?;
            copy.refresh(&session).await?;
            let declared = held(copy, &session, identifier).await?.len();
            let revoked = held(copy, &session, revoked).await?.len();
            anyhow::Ok((declared, revoked))
        };

        let read = copy.import(rows()).read().await?;
        assert_eq!(read.missing().count(), 0);
        let transaction = copy.transaction().revoke(&attribute)?.import(read);
        let before = left(transaction, &copy).await?;
        assert_eq!(before, (usize::from(declares), 1), "revoked, then the file");

        let (_, copy) = spaces(&session, &peer).await?;
        let read = copy.import(rows()).read().await?;
        let transaction = copy.transaction().import(read).declare(&attribute)?;
        assert_eq!(left(transaction, &copy).await?, (1, 0), "then declared");

        let (_, copy) = spaces(&session, &peer).await?;
        let read = copy.import(rows()).read().await?;
        let transaction = copy.transaction().import(read).revoke(&attribute)?;
        assert_eq!(left(transaction, &copy).await?, (0, 1), "then revoked");
    }
    Ok(())
}

/// An effect that nothing ends goes in by itself, where it does not run. Staged
/// with the facts it matches it is refused, as a commit that installs it over
/// them is, and nothing of the file is written.
#[dialog_common::test]
async fn it_refuses_a_staged_effect_that_does_not_end() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let mut facts = stored(inducing("doc/copied", "doc/title")?);
    facts.push(fact("doc/title", "doc:1", text("One"))?);
    let rows = || stream::iter(facts.clone().into_iter().map(Ok::<_, DialogCorpusError>));
    let read = copy.import(rows()).read().await?;
    assert!(read.left_out().is_empty(), "{:?}", read.left_out());
    let staged = copy.transaction().import(read);
    let refused = staged.commit().publish().perform(&session).await;
    assert!(
        matches!(refused, Err(CommitError::EffectHolds { .. })),
        "{refused:?}"
    );
    copy.refresh(&session).await?;
    assert_eq!(copy.revision(), None);

    let imported = copy.import(rows()).perform(&session).await?;
    assert!(imported.left_out.is_empty(), "{:?}", imported.left_out);
    copy.refresh(&session).await?;
    assert_eq!(texts(&copy, &session, "doc/title").await?.len(), 1);
    assert!(texts(&copy, &session, "doc/copied").await?.is_empty());
    Ok(())
}

/// A file cannot write what Dialog-DB keeps of a space: each stays out with
/// the error an application's write of it is refused by, and is not stored.
#[dialog_common::test]
async fn it_leaves_out_what_only_dialog_writes() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let kept = [
        "dialog.db/revision",
        "dialog.ucan/audience",
        "dialog.ucan/subject",
        "dialog.ucan/issuer",
        "dialog.ucan/command",
        "dialog.asset/size",
        "dialog.layer/revision",
        "dialog.branch/tree",
        "dialog.branch/revision",
        "dialog.rule/invalid",
        "dialog.rule/set-aside",
        "dialog.source/names",
        "dialog.provider/command",
        "dialog.command/invoked",
        "dialog.later/unknown",
        // Read as text, it marks no command.
        "dialog.concept/transient",
        // Read as text, it claims no relation.
        "dialog.concept/value",
        // What a rule is found by, where there is no rule.
        "dialog.rule/derives",
    ];
    let mut facts = vec![fact("doc/title", "doc:1", text("One"))?];
    for the in kept {
        facts.push(fact(the, "doc:9", text("forged"))?);
    }
    let imported = import(&copy, &session, facts).await?;

    let mut left: Vec<String> = Vec::new();
    for out in &imported.left_out {
        let LeftOut::Fact { fact, reason } = out else {
            panic!("{out}");
        };
        assert!(
            matches!(
                &**reason,
                CommitError::Fact(DialogCorpusError::ReservedRelation(_))
            ),
            "{out}"
        );
        left.push(fact.the.to_string());
    }
    left.sort();
    let mut kept: Vec<String> = kept.map(String::from).to_vec();
    kept.sort();
    assert_eq!(left, kept);
    let of_nine = Selector::new().of("doc:9".parse::<Entity>()?);
    let of_nine: Vec<Fact> = copy
        .claims()
        .select(of_nine)
        .to_owned()
        .perform(&session)
        .await?
        .try_collect()
        .await?;
    assert_eq!(of_nine, Vec::new());
    assert_eq!(
        texts(&copy, &session, "doc/title").await?,
        [("doc:1".into(), "One".into())]
    );
    assert_eq!(copy.log(&session, 100).await?.len(), 1);
    Ok(())
}

/// A rule that a commit refuses is refused of a file, with the same error:
/// nothing stored under its entity goes in, and the rest of the file does.
#[dialog_common::test]
async fn it_leaves_out_a_rule_a_commit_refuses() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let good = deducing("doc/label", "doc/title")?;
    let other = deducing("doc/other", "doc/title")?;
    let entity = other.this();
    let mut newer = BTreeMap::new();
    newer.insert("format", FORMAT + 1);
    let newer = serde_ipld_dagcbor::to_vec(&newer)?;
    let under = |body: Vec<u8>| -> Vec<Fact> {
        let mut facts = stored(other.clone());
        for fact in &mut facts {
            if fact.the.as_str() == "dialog.rule/source" {
                fact.is = Value::Bytes(body.clone());
            }
        }
        facts
    };
    type Expected = fn(&CommitError) -> bool;
    let cases: Vec<(&str, Entity, Vec<Fact>, Expected)> = vec![
        (
            "another rule's body",
            entity.clone(),
            under(good.encode()),
            |reason| {
                matches!(
                    reason,
                    CommitError::InvalidRule {
                        reason: RuleError::Forged,
                        ..
                    }
                )
            },
        ),
        (
            "no body",
            entity.clone(),
            under(b"no rule".to_vec()),
            |reason| {
                matches!(
                    reason,
                    CommitError::InvalidRule {
                        reason: RuleError::Undecodable { .. },
                        ..
                    }
                )
            },
        ),
        (
            "a later release's body",
            entity.clone(),
            under(newer),
            |reason| {
                matches!(
                    reason,
                    CommitError::InvalidRule {
                        reason: RuleError::Newer { .. },
                        ..
                    }
                )
            },
        ),
        {
            let reserved = deducing("dialog.rule/invalid", "doc/title")?;
            (
                "a deduction of what Dialog-DB answers",
                reserved.this(),
                stored(reserved),
                |reason| {
                    matches!(
                        reason,
                        CommitError::InvalidRule {
                            reason: RuleError::Reserved { .. },
                            ..
                        }
                    )
                },
            )
        },
        {
            let granting = inducing("dialog.ucan/audience", "doc/title")?;
            (
                "an effect writing a delegation",
                granting.this(),
                stored(granting),
                |reason| {
                    matches!(
                        reason,
                        CommitError::Fact(DialogCorpusError::ReservedRelation(_))
                    )
                },
            )
        },
    ];
    for (case, entity, mut facts, expected) in cases {
        let (_, copy) = spaces(&session, &peer).await?;
        facts.push(Fact {
            the: "dialog.meta/name".parse()?,
            of: entity.clone(),
            is: Value::Entity("db:named".parse()?),
        });
        facts.extend(stored(good.clone()));
        facts.push(fact("doc/title", "doc:1", text("One"))?);
        let imported = import(&copy, &session, facts).await?;
        let [LeftOut::Rule { rule, reason }] = &imported.left_out[..] else {
            panic!("{case}: {:?}", imported.left_out);
        };
        assert_eq!(*rule, entity, "{case}");
        assert!(expected(reason), "{case}: {reason}");
        assert_eq!(rule_facts(&copy, &session, &entity).await?, [], "{case}");
        assert_eq!(
            held(&copy, &session, "dialog.meta/name").await?,
            [],
            "{case}"
        );
        assert_eq!(
            texts(&copy, &session, "doc/label").await?,
            [("doc:1".into(), "One".into())],
            "{case}"
        );
    }
    Ok(())
}

/// What a rule is found by comes of its body: what the file says beside it is
/// left out where the body does not say it, and written where the file does
/// not.
#[dialog_common::test]
async fn it_writes_what_a_rule_is_found_by_from_its_body() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let rule = deducing("doc/label", "doc/title")?;
    let mut facts = stored(rule.clone());
    let all = facts.len();
    facts.retain(|fact| fact.the.as_str() == "dialog.rule/source");
    let strays = [
        fact(
            "dialog.rule/derives",
            &rule.this().to_string(),
            Value::Entity("on:doc/title".parse()?),
        )?,
        fact(
            "dialog.rule/source",
            &rule.this().to_string(),
            Value::Bytes(b"no rule".to_vec()),
        )?,
    ];
    facts.extend(strays.clone());
    facts.push(fact("doc/title", "doc:1", text("One"))?);
    let imported = import(&copy, &session, facts).await?;

    assert_eq!(imported.left_out.len(), 2, "{:?}", imported.left_out);
    for stray in &strays {
        assert!(
            imported.left_out.iter().any(|left| matches!(
                left,
                LeftOut::Fact { fact, .. } if fact == stray
            )),
            "{:?}",
            imported.left_out
        );
    }
    assert_eq!(rule_facts(&copy, &session, &rule.this()).await?.len(), all);
    assert_eq!(
        texts(&copy, &session, "doc/label").await?,
        [("doc:1".into(), "One".into())]
    );
    Ok(())
}

/// How a rule was written goes in beside it, and stays out where it is no map,
/// is one of another rule, or stands beside no rule: a commit takes none of
/// these from an application.
#[dialog_common::test]
async fn it_takes_how_a_rule_was_written_beside_the_rule_alone() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let rule = deducing("doc/label", "doc/title")?;
    let named = |stored: &str| -> Result<Value> {
        let name = Name {
            stored: stored.into(),
            written: "doc".into(),
        };
        Ok(SourceMap::new([name])?.encode())
    };
    let map = |of: &Entity, is: Value| fact("dialog.source/names", &maps_at(of).to_string(), is);
    let of = rule.this();
    let own = map(&of, named("0")?)?;
    let strays = [
        map(&of, named("~99")?)?,
        map(&of, Value::Bytes(b"no map".to_vec()))?,
        map(&deducing("doc/label", "doc/other")?.this(), named("0")?)?,
    ];
    let mut facts = stored(rule);
    facts.push(own.clone());
    facts.extend(strays.clone());
    let imported = import(&copy, &session, facts).await?;

    assert_eq!(imported.left_out.len(), 3, "{:?}", imported.left_out);
    for stray in &strays {
        let left = |left: &LeftOut| match left {
            LeftOut::Fact { fact, reason } => {
                fact == stray
                    && matches!(
                        **reason,
                        CommitError::Fact(DialogCorpusError::ReservedRelation(_))
                    )
            }
            _ => false,
        };
        assert!(imported.left_out.iter().any(left), "{stray:?}");
    }
    let maps = copy.claims().select(Selector::new().the(own.the.clone()));
    let maps: Vec<Fact> = maps
        .to_owned()
        .perform(&session)
        .await?
        .try_collect()
        .await?;
    let held: Vec<_> = maps.iter().map(|map| (&map.of, &map.is)).collect();
    assert_eq!(held, [(&own.of, &own.is)]);
    Ok(())
}

/// A rule uninstalled where the file was written is found by nothing there. It
/// is taken in as it was: its body can be read, and it answers nothing.
#[dialog_common::test]
async fn it_leaves_a_rule_out_of_force_that_was_out_of_force() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let rule = deducing("doc/label", "doc/title")?;
    let mut facts = stored(rule.clone());
    facts.retain(|fact| !index_attrs().contains(&fact.the));
    let left = facts.len();
    facts.push(fact("doc/title", "doc:1", text("One"))?);
    let imported = import(&copy, &session, facts).await?;
    assert!(imported.left_out.is_empty(), "{:?}", imported.left_out);
    assert_eq!(rule_facts(&copy, &session, &rule.this()).await?.len(), left);
    assert_eq!(texts(&copy, &session, "doc/label").await?, []);
    Ok(())
}

/// An attribute's declaration that reads as none stays out, and one that does
/// goes in.
#[dialog_common::test]
async fn it_leaves_out_a_declaration_that_is_none() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let facts = vec![
        fact(
            "dialog.attribute/identifier",
            "the:forged",
            text("doc/title"),
        )?,
        fact("dialog.attribute/type", "the:forged", text("text:"))?,
        fact("dialog.attribute/cardinality", "the:forged", text("one"))?,
        fact(
            "dialog.attribute/revoked",
            "the:other",
            text("dialog.rule/source"),
        )?,
        fact(
            "dialog.layer/type",
            "session:x",
            Value::Entity("branch:".parse()?),
        )?,
        fact("doc/title", "doc:1", text("One"))?,
    ];
    let imported = import(&copy, &session, facts).await?;
    let [
        LeftOut::Attribute {
            reason: DeclarationError::Reserved(_),
            ..
        },
        LeftOut::Fact {
            fact: layer,
            reason,
        },
        LeftOut::Attribute { attribute, .. },
    ] = &imported.left_out[..]
    else {
        panic!("{:?}", imported.left_out);
    };
    assert_eq!(layer.the.as_str(), "dialog.layer/type");
    assert!(
        matches!(&**reason, CommitError::InvalidPlacement { .. }),
        "{reason}"
    );
    assert_eq!(*attribute, "the:forged".parse::<Entity>()?);
    for the in [
        "dialog.attribute/identifier",
        "dialog.attribute/type",
        "dialog.attribute/cardinality",
        "dialog.attribute/revoked",
        "dialog.layer/type",
    ] {
        assert_eq!(held(&copy, &session, the).await?, [], "{the}");
    }
    assert_eq!(texts(&copy, &session, "doc/title").await?.len(), 1);
    Ok(())
}

/// A row that is no fact is named by its number, and keeps no other row out.
#[dialog_common::test]
async fn it_names_a_row_that_is_no_fact() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let file = "the,of,as,is\n\
        doc/title,doc:1,text,One\n\
        doc/photo,doc:1,bytes,0OIl\n\
        doc/title,doc:2,text,Two\n";
    let rows = CsvImporter::from(Cursor::new(file.as_bytes().to_vec()));
    let imported = copy.import(rows).perform(&session).await?;
    copy.refresh(&session).await?;
    assert!(
        matches!(
            &imported.left_out[..],
            [LeftOut::Row {
                row: 2,
                reason: DialogCorpusError::InvalidValue(_)
            }]
        ),
        "{:?}",
        imported.left_out
    );
    assert_eq!(texts(&copy, &session, "doc/title").await?.len(), 2);
    assert_eq!(held(&copy, &session, "doc/photo").await?, []);
    Ok(())
}

/// A value a commit refuses is refused of a file, whatever importer gives it.
#[dialog_common::test]
async fn it_leaves_out_a_value_that_is_none() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let nan = fact("doc/size", "doc:1", Value::Float(f64::NAN))?;
    let written = commit(&copy, &session, Facts(vec![nan.clone()])).await;
    let refused = written.expect_err("a commit takes no NaN");
    assert!(
        matches!(
            refused.downcast_ref(),
            Some(CommitError::Fact(DialogCorpusError::InvalidValue(_)))
        ),
        "{refused:?}"
    );
    let facts = vec![nan, fact("doc/title", "doc:1", text("One"))?];
    let imported = import(&copy, &session, facts).await?;
    let [LeftOut::Fact { fact, reason }] = &imported.left_out[..] else {
        panic!("{:?}", imported.left_out);
    };
    assert_eq!(fact.the.as_str(), "doc/size");
    assert!(
        matches!(
            &**reason,
            CommitError::Fact(DialogCorpusError::InvalidValue(_))
        ),
        "{reason:?}"
    );
    assert_eq!(held(&copy, &session, "doc/size").await?, []);
    assert_eq!(texts(&copy, &session, "doc/title").await?.len(), 1);
    Ok(())
}

/// Gives the bytes it holds, and then fails.
struct Failing(Cursor<Vec<u8>>);

impl AsyncRead for Failing {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<IoResult<()>> {
        if self.0.position() < self.0.get_ref().len() as u64 {
            return Pin::new(&mut self.0).poll_read(cx, buf);
        }
        Poll::Ready(Err(IoError::other("the disk is gone")))
    }
}

/// A file that cannot be trusted as a whole is refused by what is wrong with
/// it, and nothing of it is written, the good rows before it included.
async fn refuses_a_file_as_a_whole<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (_, copy) = spaces(session, peer).await?;
    let data = Facts(vec![fact("doc/title", "doc:1", text("Mine"))?]);
    commit(&copy, session, data).await?;
    let before = copy.revision();
    let good = "the,of,as,is\ndoc/title,doc:2,text,Two\n";
    let bytes = |file: &str| Cursor::new(file.as_bytes().to_vec());
    let files = [
        (
            CsvImporter::from(bytes(&format!("{good}doc/size,doc:2,natural,12345"))),
            InputError::Unfinished,
        ),
        (
            CsvImporter::from(bytes(&format!("{good}doc/title,doc:3,text,\"Thr\n"))),
            InputError::Unfinished,
        ),
        (
            CsvImporter::from(Failing(bytes(good))),
            InputError::Reader("the disk is gone".into()),
        ),
        (
            CsvImporter::from(bytes("the,of,is\ndoc/title,doc:2,Two\n")),
            InputError::NoColumn { column: "as" },
        ),
    ];
    for (file, why) in files {
        let refused = copy.import(file).perform(session).await;
        assert!(
            matches!(
                &refused,
                Err(CommitError::Fact(DialogCorpusError::Input(reason))) if *reason == why
            ),
            "{why}: {refused:?}"
        );
        copy.refresh(session).await?;
        assert_eq!(copy.revision(), before, "{why}");
        assert_eq!(
            texts(&copy, session, "doc/title").await?,
            [("doc:1".into(), "Mine".into())]
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_writes_nothing_of_a_file_it_cannot_trust_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    refuses_a_file_as_a_whole(&session, &peer).await
}

/// Native only: the filesystem provider is. The volatile one covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_nothing_of_a_file_it_cannot_trust_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    refuses_a_file_as_a_whole(&session, &peer).await
}

/// An import with nothing to write makes no commit, and its answer says so:
/// a file of no facts, which an export of an empty branch is, and one whose
/// every row stays out.
#[dialog_common::test]
async fn it_makes_no_commit_of_nothing() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (space, copy) = spaces(&session, &peer).await?;
    let empty = exported(&space, &session).await?;
    let heading = b"the,of,as,is\n".to_vec();
    let bad = b"the,of,as,is\ndoc/size,doc:1,float,NaN\n".to_vec();
    for (file, left_out) in [(empty, 0), (heading, 0), (bad, 1)] {
        let rows = CsvImporter::from(Cursor::new(file));
        let imported = copy.import(rows).perform(&session).await?;
        assert_eq!(imported.revision, None);
        assert_eq!(imported.left_out.len(), left_out);
        copy.refresh(&session).await?;
        assert_eq!(copy.revision(), None);
    }
    Ok(())
}

/// Rules that a commit refuses for the others beside them go in, as a peer's
/// do, and the branch sets them aside and says so.
#[dialog_common::test]
async fn it_reports_an_imported_cycle_as_a_peer_s() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let unlike = |to: &str, from: &str| -> Result<DeductiveRule> {
        Ok(serde_json::from_value(json!({
            "deduce": { "with": { "text": { "the": to, "as": "text:" } } },
            "when": [read("doc/title", "text")],
            "unless": [read(from, "text")]
        }))?)
    };
    let mut facts = stored(unlike("doc/one", "doc/two")?);
    facts.extend(stored(unlike("doc/two", "doc/one")?));
    facts.extend(stored(deducing("doc/label", "doc/title")?));
    facts.push(fact("doc/title", "doc:1", text("One"))?);
    let imported = import(&copy, &session, facts).await?;
    assert!(imported.left_out.is_empty(), "{:?}", imported.left_out);
    assert_eq!(texts(&copy, &session, "doc/label").await?.len(), 1);
    assert!(
        !texts(&copy, &session, "dialog.rule/error")
            .await?
            .is_empty()
    );
    Ok(())
}

/// A file that 0.5.0's own exporter wrote
/// (`transaction/fixtures/README.md`) goes in: every value as it was, and its
/// rule, which answers.
#[dialog_common::test]
async fn it_reads_a_file_the_exporter_of_the_release_before_wrote() -> Result<()> {
    let file = include_bytes!("transaction/fixtures/v0.5.0-export.csv");
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let rows = CsvImporter::from(Cursor::new(file.to_vec()));
    let imported = copy.import(rows).perform(&session).await?;
    copy.refresh(&session).await?;
    let bytes = |length: usize| (0..length).map(|at| (at * 7 % 251) as u8).collect();
    let values = [
        ("doc/title", "doc:1", text("One")),
        (
            "doc/title",
            "doc:2",
            text("Two, \"quoted\"\nand broken\r\nin three"),
        ),
        ("doc/title", "doc:3", text("")),
        ("doc/size", "doc:1", Value::UnsignedInt(123_456)),
        ("doc/size", "doc:2", Value::UnsignedInt(u128::MAX)),
        ("doc/shift", "doc:1", Value::SignedInt(-42)),
        ("doc/open", "doc:1", Value::Boolean(true)),
        ("doc/weight", "doc:1", Value::Float(1.25)),
        ("doc/weight", "doc:2", Value::Float(f64::INFINITY)),
        ("doc/photo", "doc:1", Value::Bytes(bytes(20))),
        ("doc/photo", "doc:2", Value::Bytes(bytes(1_000))),
        ("doc/kept", "doc:1", Value::Record(bytes(20))),
        (
            "doc/author",
            "doc:1",
            Value::Entity("person:alice".parse()?),
        ),
        ("doc/field", "doc:1", Value::Symbol("doc/title".parse()?)),
    ];
    for (the, of, is) in values {
        let held = held(&copy, &session, the).await?;
        assert!(
            held.contains(&fact(the, of, is)?),
            "{the} of {of}: {held:?}"
        );
    }
    for left in &imported.left_out {
        let of_history = matches!(
            left,
            LeftOut::Fact { fact, .. } if fact.the.as_str() == "dialog.db/revision"
        );
        assert!(of_history, "{left}");
    }
    assert_eq!(imported.left_out.len(), 1);
    let titles = texts(&copy, &session, "doc/title").await?;
    assert_eq!(titles.len(), 3);
    assert_eq!(texts(&copy, &session, "doc/label").await?, titles);
    Ok(())
}

/// What the branch holds, but for what is of its own history.
#[cfg(not(target_arch = "wasm32"))]
async fn all_facts<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<BTreeSet<String>> {
    let kept = Collect::default();
    branch.export(kept.clone()).perform(session).await?;
    let facts = take(&mut *kept.0.lock());
    let facts = facts.into_iter();
    let facts = facts.filter(|fact| fact.the.as_str() != "dialog.db/revision");
    Ok(facts.map(|fact| format!("{fact:?}")).collect())
}

/// The stores earlier releases wrote: what wrote each, how many rules it holds,
/// and what those write as it is migrated.
#[cfg(not(target_arch = "wasm32"))]
const STORES: [(&str, &[u8], usize, &[&str]); 4] = [
    (
        "0.5.0",
        DEVICES,
        5,
        &["app.out/echo", "app.out/label", "app.out/later"],
    ),
    (
        "tonk 0.6.17",
        include_bytes!("transaction/fixtures/tonk-v0.6.17.json.zst"),
        27,
        &[],
    ),
    (
        "tonk 0.6.17, then 0.9.5",
        include_bytes!("transaction/fixtures/tonk-v0.6.17-v0.9.5.json.zst"),
        7,
        &[],
    ),
    (
        "tonk 0.7.0, then 0.9.5",
        include_bytes!("transaction/fixtures/tonk-v0.7.0-v0.9.5.json.zst"),
        12,
        &[],
    ),
];

/// A file of a space an earlier release wrote makes the space that
/// `Branch::migrate` makes of the original: the same rules under the same
/// entities, and the same names for what they conclude.
///
/// Native only, as the stores are. In the browser
/// `it_reads_a_file_the_exporter_of_the_release_before_wrote` covers a rule
/// that moves.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_makes_of_a_file_what_the_migration_makes_of_the_space() -> Result<()> {
    for (name, packed, rules, written) in STORES {
        let store = Store::open(packed).await?;
        let main = store.branch("main").await?;
        let file = exported(&main, &store.session).await?;
        let (session, peer) = test_session_with_peer().await;
        let (_, copy) = spaces(&session, &peer).await?;
        let rows = CsvImporter::from(Cursor::new(file));
        let imported = copy.import(rows).perform(&session).await?;
        copy.refresh(&session).await?;
        let missing = imported.left_out.iter().filter(|left| {
            !matches!(left, LeftOut::Fact { fact, .. } if fact.the.as_str() == "dialog.db/revision")
        });
        assert_eq!(missing.count(), 0, "{name}: {:?}", imported.left_out);

        let migrated = main.migrate().perform(&store.session).await?;
        assert_eq!(migrated.rules.reinstalled.len(), rules, "{name}");
        main.refresh(&store.session).await?;
        let copied = all_facts(&copy, &session).await?;
        let moved = all_facts(&main, &store.session).await?;
        assert_eq!(copied.difference(&moved).next(), None, "{name}");
        // The migration runs the rules over what had arrived, and an import
        // runs none.
        let ran = moved.difference(&copied);
        let ran: Vec<&str> = ran.filter_map(|fact| fact.split('"').nth(1)).collect();
        assert_eq!(ran, written, "{name}");

        // Each rule says what it was stored under, and goes on saying so in a
        // file this release makes of it.
        let from = migrated.rules.reinstalled.into_iter();
        let from: BTreeSet<_> = from.map(|(from, to)| (to, from)).collect();
        assert_eq!(moved_from(&main, &store.session).await?, from, "{name}");
        assert_eq!(moved_from(&copy, &session).await?, from, "{name}");
        let file = exported(&copy, &session).await?;
        let (session, peer) = test_session_with_peer().await;
        let (_, again) = spaces(&session, &peer).await?;
        let rows = CsvImporter::from(Cursor::new(file));
        again.import(rows).perform(&session).await?;
        again.refresh(&session).await?;
        assert_eq!(moved_from(&again, &session).await?, from, "{name}");
    }
    Ok(())
}

/// What an earlier release stored each rule here under that came from one.
async fn moved_from<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<BTreeSet<(Entity, Entity)>> {
    let facts = held(branch, session, META_MOVED_FROM).await?.into_iter();
    let facts = facts.map(|fact| match fact.is {
        Value::Entity(from) => Ok((fact.of, from)),
        other => anyhow::bail!("{other:?}"),
    });
    facts.collect()
}

/// A rule an earlier release wrote is told from one written here by what it was
/// stored under, until it is removed: the same rule written here after that was
/// not moved.
#[dialog_common::test]
async fn it_tells_a_moved_rule_from_one_written_here() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let (label, here) = (
        deducing("doc/label", "doc/title")?,
        deducing("doc/first", "doc/title")?,
    );
    commit(&copy, &session, here).await?;
    let mut facts = Vec::new();
    for from in ["rule:one", "rule:two"] {
        let body = older("deduce", as_text("doc/label"), "doc/title")?;
        facts.push(fact("dialog.rule/source", from, body)?);
    }
    let imported = import(&copy, &session, facts).await?;
    assert!(imported.left_out.is_empty(), "{:?}", imported.left_out);
    let from = |from: &str| -> Result<(Entity, Entity)> { Ok((label.this(), from.parse()?)) };
    let both = BTreeSet::from([from("rule:one")?, from("rule:two")?]);
    assert_eq!(moved_from(&copy, &session).await?, both);

    let gone = copy.transaction().retract(label.clone());
    gone.commit().publish().perform(&session).await?;
    copy.refresh(&session).await?;
    assert_eq!(moved_from(&copy, &session).await?, BTreeSet::new());
    commit(&copy, &session, label.clone()).await?;
    assert_eq!(moved_from(&copy, &session).await?, BTreeSet::new());
    Ok(())
}

/// An effect of a file an earlier release wrote runs for what is written after
/// the import. It writes over nothing a person edited before, and nothing for
/// `user:bob`, whose name had come from another device and whom no rule had
/// run over when the file was made: a file does not say so.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_runs_an_older_effect_for_what_is_written_after_the_import() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let file = exported(&store.branch("main").await?, &store.session).await?;
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let rows = CsvImporter::from(Cursor::new(file));
    copy.import(rows).perform(&session).await?;
    copy.refresh(&session).await?;
    let label = async || texts(&copy, &session, "app.out/label").await;
    let ann = ("user:ann".to_string(), "Edited".to_string());
    assert_eq!(label().await?, from_ref(&ann));
    let named = Facts(vec![fact("app.user/name", "user:cat", text("Cat"))?]);
    commit(&copy, &session, named).await?;
    let cat = ("user:cat".to_string(), "Cat".to_string());
    assert_eq!(label().await?, [ann, cat]);
    Ok(())
}

/// The rule by which `to` is what `from` is, as 0.5 stored it.
fn older(does: &str, to: Json, from: &str) -> Result<Value> {
    let rule = json!({
        does: { "with": { "text": to } },
        "when": [read(from, "text")]
    });
    let body = json!({ "format": 3, "rule": rule });
    Ok(Value::Bytes(serde_ipld_dagcbor::to_vec(&body)?))
}

fn as_text(the: &str) -> Json {
    json!({ "the": the, "as": "text:" })
}

/// What a file says of a rule an earlier release wrote goes with the rule, and
/// what names the rule, or the concept it concludes, names it as it is now.
#[dialog_common::test]
async fn it_moves_what_is_said_of_an_older_rule_with_it() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let entity = |named: &str| -> Result<Value> { Ok(Value::Entity(named.parse()?)) };
    let label = deducing("doc/label", "doc/title")?;
    let (first, second) = (
        deducing("doc/first", "doc/title")?,
        deducing("doc/second", "doc/title")?,
    );
    let quiet = deducing("doc/quiet", "doc/title")?;
    let writes = inducing("doc/copy", "doc/size")?;
    let concept = label.conclusion().this();
    let called = concept_identity_v1(label.conclusion());
    assert_ne!(called, concept);
    let mut facts = Vec::new();
    for (rule, to) in [
        ("rule:one", "doc/label"),
        ("rule:two", "doc/first"),
        ("rule:two", "doc/second"),
        ("rule:quiet", "doc/quiet"),
    ] {
        let body = older("deduce", as_text(to), "doc/title")?;
        facts.push(fact("dialog.rule/source", rule, body)?);
        if rule != "rule:quiet" {
            facts.push(fact("dialog.rule/derives", rule, entity("on:doc/title")?)?);
        }
    }
    let effect = older("assert!", as_text("doc/copy"), "doc/size")?;
    let called = called.to_string();
    facts.extend([
        fact("dialog.rule/source", "rule:effect", effect)?,
        fact("dialog.rule/on", "rule:effect", entity("on:doc/size")?)?,
        fact(
            "dialog.rule/name",
            "rule:effect",
            Value::Symbol("doc/copies".parse()?),
        )?,
        fact("dialog.meta/name", "rule:one", entity("doc/labels:")?)?,
        fact("app.note/text", "rule:one", text("a note"))?,
        fact("app.note/text", "rule:two", text("of both"))?,
        fact("app.page/rule", "page:1", entity("rule:one")?)?,
        fact("app.page/rule", "page:2", entity("rule:two")?)?,
        fact("app.page/shows", "page:1", entity(&called)?)?,
        fact("dialog.concept/transient", &called, Value::Boolean(true))?,
        fact("doc/title", "doc:1", text("One"))?,
    ]);
    let imported = import(&copy, &session, facts).await?;
    assert!(imported.left_out.is_empty(), "{:?}", imported.left_out);

    let one = [("doc:1".to_string(), "One".to_string())];
    for the in ["doc/label", "doc/first", "doc/second"] {
        assert_eq!(texts(&copy, &session, the).await?, one, "{the}");
    }
    // Found by nothing in the file, so it is out of force here as well.
    assert_eq!(texts(&copy, &session, "doc/quiet").await?, []);
    assert_eq!(rule_facts(&copy, &session, &quiet.this()).await?.len(), 1);
    for rule in ["rule:one", "rule:two", "rule:quiet", "rule:effect"] {
        assert_eq!(rule_facts(&copy, &session, &rule.parse()?).await?, []);
    }
    let said = [
        (
            "app.note/text",
            vec![
                (label.this().to_string(), text("a note")),
                (first.this().to_string(), text("of both")),
                (second.this().to_string(), text("of both")),
            ],
        ),
        (
            "dialog.meta/name",
            vec![
                (label.this().to_string(), entity("doc/labels:")?),
                (writes.this().to_string(), entity("doc/copies:")?),
            ],
        ),
        (
            "app.page/rule",
            vec![
                ("page:1".into(), Value::Entity(label.this())),
                ("page:2".into(), entity("rule:two")?),
            ],
        ),
        (
            "app.page/shows",
            vec![("page:1".into(), Value::Entity(concept.clone()))],
        ),
        (
            "dialog.concept/transient",
            vec![(concept.to_string(), Value::Boolean(true))],
        ),
    ];
    for (the, expected) in said {
        let found = held(&copy, &session, the).await?.into_iter();
        let mut found: Vec<_> = found.map(|fact| (fact.of.to_string(), fact.is)).collect();
        let mut expected = expected;
        for facts in [&mut found, &mut expected] {
            facts.sort_by_key(|fact| format!("{fact:?}"));
        }
        assert_eq!(found, expected, "{the}");
    }
    Ok(())
}

/// A rule an earlier release wrote that the migration would leave, or make no
/// rule of, stays out and is named with why, and nothing of it is written. The
/// rest of the file goes in.
#[dialog_common::test]
async fn it_names_an_older_rule_that_has_to_be_written_again() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let layered = |layer: &str| json!({ "the": "doc/label", "as": "text:", "in": layer });
    let number = json!({ "the": "doc/label", "as": "natural:" });
    let cases = [
        (
            older("assert!", as_text("dialog.db/label"), "doc/title")?,
            "Reserved attribute",
        ),
        (
            older("deduce", layered("control:"), "doc/title")?,
            "channel",
        ),
        (
            older("deduce", layered("no:layer"), "doc/title")?,
            "no:layer",
        ),
        (
            older("deduce", number, "doc/title")?,
            "no rule this release can store",
        ),
    ];
    for (body, why) in cases {
        let (_, copy) = spaces(&session, &peer).await?;
        let facts = vec![
            fact("dialog.rule/source", "rule:old", body)?,
            fact(
                "dialog.rule/derives",
                "rule:old",
                Value::Entity("on:doc/label".parse()?),
            )?,
            fact(
                "dialog.meta/name",
                "rule:old",
                Value::Entity("doc/labels:".parse()?),
            )?,
            fact("doc/title", "doc:1", text("One"))?,
        ];
        let imported = import(&copy, &session, facts).await?;
        match &imported.left_out[..] {
            [LeftOut::Unmoved { rule, reason }] => {
                assert_eq!(rule.to_string(), "rule:old");
                assert!(reason.contains(why), "{why}: {reason}");
            }
            other => panic!("{why}: {other:?}"),
        }
        let kept = Collect::default();
        copy.export(kept.clone()).perform(&session).await?;
        let mut kept = take(&mut *kept.0.lock());
        kept.retain(|fact| fact.the.as_str() != "dialog.db/revision");
        assert_eq!(kept, [fact("doc/title", "doc:1", text("One"))?], "{why}");
    }
    Ok(())
}
