//! A head that names a value, or a blob, that no remote of the branch holds
//! is adopted, and costs what it names there and nothing else.
//!
//! The facts are written as a peer writes them: put into the tree past the
//! commit that would store their values, and published at the remote past the
//! push that would refuse them.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result, bail, ensure};
use dialog_capability::{Command, Fork, Resume, Subject};
use dialog_common::time::{Duration, sleep};
use dialog_common::{Blake3Hash, ConditionalSend, Held};
#[cfg(not(target_arch = "wasm32"))]
use dialog_corpus::Statement as _;
use dialog_corpus::history::REVISION_ATTRIBUTE;
use dialog_corpus::{
    ArchiveDelta, Asset, AttributeKey, Cardinality, Datum, Entity, EntityKey, Fact, Instruction,
    Key, Selector, State, Value, ValueKey, make_reference,
};
use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_effects::authority::Attest;
use dialog_effects::blob::Read as BlobRead;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::canonical::Label;
#[cfg(not(target_arch = "wasm32"))]
use dialog_query::the;
use dialog_query::{ConceptConclusion, DeductiveRule, InductiveRule};
use dialog_query::{Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use futures_util::future::{Either, pending, select};
#[cfg(not(target_arch = "wasm32"))]
use futures_util::{StreamExt as _, pin_mut};
use futures_util::{TryStreamExt as _, stream};
use std::any::type_name;
use std::collections::{BTreeSet, HashSet};
#[cfg(not(target_arch = "wasm32"))]
use std::env::temp_dir;
#[cfg(not(target_arch = "wasm32"))]
use std::fs::{read as read_file, read_dir, remove_file};
#[cfg(not(target_arch = "wasm32"))]
use std::path::Path;
use std::slice;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, connect, reachable_blocks};
use crate::repository::archive::{erased, persist, write_blob};
use crate::rules::source_attr;
#[cfg(not(target_arch = "wasm32"))]
use crate::stack::sync_race_tests::{held, note, notes};
use crate::{
    ConnectedBranch, Download, Index, PullError, RemoteSite, Repository, RepositoryExt as _,
    RepositoryMemoryExt as _, SiteAddress, TreeReference,
};
#[cfg(not(target_arch = "wasm32"))]
use crate::{LayerDeclaration, LayerType, Replicated};

/// A place that serves the repository, and a branch at it.
struct Site {
    store: FileSystem,
    address: SiteAddress,
    served: ConnectedBranch,
}

/// A repository served at some sites, and the replica of its owner that
/// publishes there.
struct Rig<S: PeerSpace> {
    owner: Peer<S, Session>,
    repository: Repository<SignerCredential>,
    branch: Branch,
    sites: Vec<Site>,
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

/// A value too large for its key.
fn large(mark: &str) -> Value {
    Value::String(mark.repeat(20_000))
}

fn address_of(value: &Value) -> Blake3Hash {
    Blake3Hash::from(make_reference(value.to_bytes()))
}

impl<S: PeerSpace> Rig<S> {
    /// Served at `sites` places; the first is the one published to, and holds
    /// ten notes.
    async fn new((owner, peer): (Peer<S, Session>, Peer<S>), sites: usize) -> Result<Self> {
        let repository = peer
            .space(unique_name("held-nowhere"))
            .create()
            .perform(&owner)
            .await?;
        let branch = repository.branch("main").open().perform(&owner).await?;
        let mut places = Vec::new();
        for at in 0..sites {
            let location = Location::new(Directory::Temp, unique_name("held-nowhere-site"));
            let store = FileSystem::open(&location).await?;
            repository
                .did()
                .credential()
                .key("self")
                .save(Credential::Signer(repository.credential().clone()))
                .perform(&store)
                .await?;
            let address = SiteAddress::Fs(FsAddress::new(location));
            let name = format!("site-{at}");
            let remote = connect(&name, address.clone(), repository.did(), &owner).await?;
            let served = remote.branch("main").open().perform(&owner).await?;
            places.push(Site {
                store,
                address,
                served,
            });
        }
        let first = places[0].served.clone();
        branch.set_upstream(first).perform(&owner).await?;
        let rig = Self {
            owner,
            repository,
            branch,
            sites: places,
        };
        let notes = (0..10).map(|at| fact("note/body", &format!("note:{at}"), text("a note")));
        rig.write(notes.collect::<Result<_>>()?).await?;
        Ok(rig)
    }

    /// Commit `facts` and push them, as a sound writer does.
    async fn write(&self, facts: Vec<Fact>) -> Result<()> {
        let facts = facts.into_iter();
        let facts = facts.map(|fact| Instruction::Assert(fact, Cardinality::One));
        self.commit(facts.collect()).await
    }

    async fn commit(&self, instructions: Vec<Instruction>) -> Result<()> {
        let commit = self.branch.commit(stream::iter(instructions)).machinery();
        commit.perform(&self.owner).await?;
        let push = self.branch.push().perform(&self.owner);
        push.await?.context("the push moves the head")?;
        Ok(())
    }

    /// Put `facts` into the tree of the head and serve that head at the first
    /// site, holding back so many of its nodes. No value is stored.
    async fn publish(&self, facts: &[Fact], held_back: usize) -> Result<()> {
        self.exchange(&[], facts, held_back).await
    }

    /// [`publish`](Self::publish), with the facts `out` taken out of the tree.
    async fn exchange(&self, out: &[Fact], facts: &[Fact], held_back: usize) -> Result<()> {
        let served = self.branch.revision().context("a head")?;
        let served = Blake3Hash::from(*served.tree.hash());
        // A head of its own: one that was served is not served differently.
        let beside = fact("note/last", "note:last", text(&unique_name("last")))?;
        let beside = Instruction::Assert(beside, Cardinality::One);
        let commit = self.branch.commit(stream::iter([beside]));
        commit.perform(&self.owner).await?;
        let store = erased(&self.owner);
        let mut head = self.branch.revision().context("a head")?;
        let subject = self.branch.subject();
        let tree = Index::at(subject.clone(), Blake3Hash::from(*head.tree.hash()));
        let manifest = tree.manifest(&store).await?;
        let mut edited = tree.edit();
        let keys = |fact: &Fact| {
            [
                EntityKey::from_fact(fact, &manifest).into_key(),
                AttributeKey::from_fact(fact, &manifest).into_key(),
                ValueKey::from_fact(fact, &manifest).into_key(),
            ]
            .map(|key| Key::from(key.as_ref().to_vec()))
        };
        for key in out.iter().flat_map(keys) {
            edited = edited.delete(&key, &store).await?;
        }
        for fact in facts {
            let mut datum = Datum::for_fact(fact);
            datum.absorb_versions([&head.version()]);
            for key in keys(fact) {
                edited = edited
                    .insert(key, State::Added(datum.clone()), &store)
                    .await?;
            }
        }
        let mut delta = ArchiveDelta::zero();
        let edited = edited.persist(delta.nodes())?;
        let root = edited.root().clone();
        persist(&subject, &mut delta, &self.owner).await?;
        head.tree = TreeReference::from(*root.as_bytes());
        head.signature = Attest::new(head.payload()).perform(&self.owner).await?;
        self.branch
            .reset(head.clone())
            .perform_unchecked(&self.owner)
            .await?;

        let had = reachable_blocks(&self.owner, &self.repository.did(), [served]).await?;
        let has = reachable_blocks(&self.owner, &self.repository.did(), [root.clone()]).await?;
        let index = ArchiveScope::new(subject).index();
        let mut new: Vec<_> = has.difference(&had).filter(|node| **node != root).collect();
        new.sort();
        for node in new.into_iter().skip(held_back).chain([&root]) {
            let block = index.get(node.clone()).perform(&self.owner).await?;
            let block = block.context("the writer holds its tree")?;
            index.put(block).perform(&self.sites[0].store).await?;
        }
        self.sites[0]
            .served
            .fetch()
            .perform(&self.owner)
            .await?
            .context("the served head")?;
        let publish = self.sites[0].served.publish(head);
        publish.perform(&self.owner).await?;
        // The writer goes on from what it served.
        let pull = self.branch.pull(Download::MinimalRanges);
        pull.perform(&self.owner).await?;
        Ok(())
    }

    /// Have the site at `at` hold `bytes`.
    async fn give(&self, at: usize, bytes: &[u8]) -> Result<()> {
        let archive = ArchiveScope::new(self.branch.subject());
        let digest = Blake3Hash::hash(bytes);
        write_blob(&self.sites[at].store, &archive, &digest, bytes).await?;
        Ok(())
    }

    /// A replica of `peer`'s that tracks every site and has no head yet.
    async fn replica(&self, session: &Peer<S, Session>, peer: &Peer<S>) -> Result<Branch> {
        let access = self
            .repository
            .access()
            .claim(&self.repository)
            .delegate(peer.did())
            .perform(&self.owner)
            .await?;
        peer.access().save(access).perform(session).await?;
        let replica = peer
            .space(unique_name("held-nowhere-replica"))
            .open()
            .perform(session)
            .await?;
        let branch = replica.branch("main").open().perform(session).await?;
        for (at, site) in self.sites.iter().enumerate() {
            let of = self.repository.did();
            let remote = connect(&format!("site-{at}"), site.address.clone(), of, session).await?;
            let served = remote.branch("main").open().perform(session).await?;
            match at {
                0 => branch.set_upstream(served).perform(session).await?,
                _ => branch.pull_from(served).perform(session).await?,
            };
        }
        Ok(branch)
    }
}

/// The values of `the` that read, by the entity they are of.
async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<(String, Value)>> {
    let selector = Selector::new().the(the.parse()?);
    let facts = branch.claims().select(selector).to_owned();
    let facts: Vec<Fact> = facts.perform(session).await?.try_collect().await?;
    let mut facts: Vec<_> = facts
        .into_iter()
        .map(|fact| (fact.of.to_string(), fact.is))
        .collect();
    facts.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(facts)
}

/// The query for every text under `the`, of a field of `cardinality`.
fn texts_of(the: &str, cardinality: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({ "with": {
            "value": { "the": the, "as": "text:", "cardinality": cardinality }
        }}))?,
        terms,
    })
}

/// The value of each row of [`texts_of`].
fn values(rows: &[ConceptConclusion]) -> Vec<Value> {
    let values = rows.iter().filter_map(|row| row.view("value").flatten());
    values.filter_map(|value| value.to_value().ok()).collect()
}

/// What the list names, as the attribute and the entity of each fact.
fn named(list: &[HeldNowhere]) -> BTreeSet<(String, String)> {
    let named = list.iter().filter_map(|entry| entry.fact.as_ref());
    named
        .map(|fact| (fact.the.to_string(), fact.of.to_string()))
        .collect()
}

fn names(names: &[(&str, &str)]) -> BTreeSet<(String, String)> {
    let names = names.iter();
    names
        .map(|(the, of)| (the.to_string(), of.to_string()))
        .collect()
}

/// The pulls that promise content, each of all there is.
fn promising() -> [Download; 3] {
    [
        Download::Operational,
        Download::Everything,
        Download::Ranges(vec![Vec::new()..=vec![u8::MAX; 64]]),
    ]
}

/// The head lands, everything else on it reads, what is missing is named, and
/// the replica goes on working. Once a site holds the value, the next pull of
/// the same head brings it, to a kept query as well.
async fn assert_costs_itself<S: PeerSpace>(
    rig: &Rig<S>,
    (session, peer): (&Peer<S, Session>, &Peer<S>),
    download: Download,
) -> Result<()> {
    let case = format!("{download:?}");
    let mark = unique_name("mark");
    let doc = format!("doc:{mark}");
    let branch = rig.replica(session, peer).await?;
    branch.pull(download.clone()).perform(session).await?;
    let mut kept = branch.subscribe(texts_of("doc/title", "one")?);
    kept.poll(session).await?;

    // A cell of one value: an older one, and a newer one held nowhere.
    let gone = large(&mark);
    rig.write(vec![fact("doc/title", &doc, text("older"))?])
        .await?;
    rig.write(vec![fact("doc/other", &doc, text("beside"))?])
        .await?;
    let missing = [
        fact("doc/title", &doc, gone.clone())?,
        fact("doc/body", &doc, gone.clone())?,
    ];
    rig.publish(&missing, 0).await?;

    let pulled = branch.pull(download.clone()).report(session).await?;
    assert_eq!(pulled.revision, rig.branch.revision(), "{case}");
    let expected = names(&[("doc/title", &doc), ("doc/body", &doc)]);
    assert_eq!(named(&pulled.held_nowhere), expected, "{case}");
    for entry in &pulled.held_nowhere {
        assert_eq!(entry.block, address_of(&gone), "{case}");
        assert_eq!(entry.content, MissingContent::Value, "{case}");
        let fact = entry.fact.as_ref().context("a fact names it")?;
        assert!(!fact.cause.is_empty(), "{case}");
    }

    assert_eq!(read(&branch, session, "note/body").await?.len(), 10);
    assert_eq!(read(&branch, session, "doc/body").await?, [], "{case}");
    assert_eq!(
        read(&branch, session, "doc/other").await?,
        [(doc.clone(), text("beside"))],
        "{case}"
    );
    let all = branch.claims().select(Selector::new().of(doc.parse()?));
    let all: Vec<Fact> = all.to_owned().perform(session).await?.try_collect().await?;
    assert_eq!(all.len(), 2, "{case}: the older title and the other");

    // The older value answers for the cell, in a query and in a kept one.
    let titles = async || -> Result<Vec<Value>> {
        let query = branch.query();
        let rows = query.select(texts_of("doc/title", "one")?);
        let rows = rows.perform(session).try_vec().await?;
        Ok(values(&rows))
    };
    kept.poll(session).await?;
    assert_eq!(titles().await?, [text("older")], "{case}");
    assert_eq!(values(kept.results()), [text("older")], "{case}: kept");

    // A query can ask what was set aside.
    let report = branch.query();
    let report = report.select(texts_of("dialog.fact/held-nowhere", "many")?);
    let report = report.perform(session).try_vec().await?;
    assert_eq!(report.len(), 2, "{case}: {report:?}");
    let said = report.iter().filter(|row| row.this_uri() == doc);
    assert_eq!(said.count(), 2, "{case}");
    let said = values(&report);
    assert!(
        said.iter()
            .any(|said| matches!(said, Value::String(said) if said.contains("doc/title"))),
        "{said:?}"
    );

    // Another handle knows it too, and so does the next start of the replica,
    // which has only what is stored.
    let next = peer.session(b"next").space(peer.state());
    let next = next.allow(Subject::any()).await?;
    for session in [session, &next] {
        let again = rig_handle(&branch, session).await?;
        let list = again.held_nowhere().perform(session).await?;
        assert_eq!(named(&list), expected, "{case}");
        assert_eq!(read(&again, session, "doc/body").await?, [], "{case}");
    }

    // The replica commits and pushes, and the owner's next pull merges it.
    let own = fact("note/own", &doc, text("own"))?;
    let own = Instruction::Assert(own, Cardinality::One);
    branch.commit(stream::iter([own])).perform(session).await?;
    let pushed = branch.push().perform(session).await?;
    assert!(pushed.is_some(), "{case}: the push lands");
    assert_eq!(
        named(&branch.held_nowhere().perform(session).await?),
        expected
    );

    // Asked for again, and not there; then there.
    let pulled = branch.pull(download.clone()).report(session).await?;
    assert_eq!(named(&pulled.held_nowhere), expected, "{case}");
    rig.give(0, &gone.to_bytes()).await?;
    let pulled = branch.pull(download).report(session).await?;
    assert_eq!(pulled.held_nowhere, [], "{case}");
    assert_eq!(
        read(&branch, session, "doc/body").await?,
        [(doc.clone(), gone.clone())],
        "{case}"
    );
    kept.poll(session).await?;
    assert_eq!(
        titles().await?,
        slice::from_ref(&gone),
        "{case}: the newer title"
    );
    assert_eq!(values(kept.results()), [gone], "{case}: kept");
    let pull = rig.branch.pull(Download::MinimalRanges).perform(&rig.owner);
    pull.await?;
    Ok(())
}

/// The branch, opened anew over the same storage.
async fn rig_handle<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Branch> {
    let subject = branch.subject();
    let opened = subject.branch(branch.name()).open().perform(session);
    Ok(opened.await?)
}

#[dialog_common::test]
async fn it_costs_what_it_names_and_no_more() -> Result<()> {
    for download in promising() {
        let rig = Rig::new(test_session_with_peer().await, 1).await?;
        let (session, peer) = test_session_with_peer().await;
        assert_costs_itself(&rig, (&session, &peer), download).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. In the browser
/// `it_costs_what_it_names_and_no_more` pins the same over memory.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_costs_what_it_names_and_no_more_on_the_filesystem() -> Result<()> {
    for download in promising() {
        let root = tempfile::tempdir()?;
        let owner = filesystem_session_with_peer(&root.path().join("owner")).await?;
        let rig = Rig::new(owner, 1).await?;
        let at = root.path().join("replica");
        let (session, peer) = filesystem_session_with_peer(&at).await?;
        assert_costs_itself(&rig, (&session, &peer), download).await?;
    }
    Ok(())
}

/// A pull that promises no content fetches none, so it sets nothing aside,
/// and a read of the value is an error still: nobody has asked for it
/// everywhere.
#[dialog_common::test]
async fn it_sets_nothing_aside_that_it_did_not_look_for() -> Result<()> {
    let rig = Rig::new(test_session_with_peer().await, 1).await?;
    let (session, peer) = test_session_with_peer().await;
    rig.publish(&[fact("doc/body", "doc:1", large("a"))?], 0)
        .await?;
    let branch = rig.replica(&session, &peer).await?;
    let pulled = branch
        .pull(Download::MinimalRanges)
        .report(&session)
        .await?;
    assert_eq!(pulled.held_nowhere, []);
    let said = read(&branch, &session, "doc/body").await;
    ensure!(said.is_err(), "the value is not passed over: {said:?}");
    Ok(())
}

/// A tree node, or the record of a revision, that is held nowhere is not set
/// aside: the pull fails and the head stays.
#[dialog_common::test]
async fn it_sets_no_node_and_no_record_aside() -> Result<()> {
    for record in [false, true] {
        let rig = Rig::new(test_session_with_peer().await, 1).await?;
        let (session, peer) = test_session_with_peer().await;
        let branch = rig.replica(&session, &peer).await?;
        branch.pull(Download::Operational).perform(&session).await?;
        let head = branch.revision();
        if record {
            let gone = Value::Record(vec![7; 20_000]);
            rig.publish(&[fact(REVISION_ATTRIBUTE, "doc:1", gone)?], 0)
                .await?;
        } else {
            let notes = (0..2_000).map(|at| fact("a/b", &format!("many:{at}"), text("a note")));
            rig.publish(&notes.collect::<Result<Vec<_>>>()?, 1).await?;
        }
        for download in promising() {
            let said = branch.pull(download).report(&session).await;
            let missing = match &said {
                Err(error) => format!("{error:?}").contains("Missing"),
                Ok(_) => false,
            };
            assert!(missing, "record: {record}: {said:?}");
            assert_eq!(branch.revision(), head, "the head stays");
            assert_eq!(branch.held_nowhere().perform(&session).await?, []);
        }
    }
    Ok(())
}

/// What another remote of the branch holds is taken from there and is not on
/// the list: a value, and the bytes of a blob. Held at none, both are.
#[dialog_common::test]
async fn it_asks_every_remote() -> Result<()> {
    for held in [true, false] {
        let rig = Rig::new(test_session_with_peer().await, 3).await?;
        let (session, peer) = test_session_with_peer().await;
        let value = large("v");
        let bytes = vec![5u8; 30_000];
        if held {
            rig.give(1, &value.to_bytes()).await?;
            rig.give(2, &bytes).await?;
        }
        let blob = Asset::stored(*Blake3Hash::hash(&bytes).as_bytes(), 30_000).fact()?;
        let of = blob.of.clone();
        rig.publish(&[fact("doc/body", "doc:1", value.clone())?, blob], 0)
            .await?;
        let branch = rig.replica(&session, &peer).await?;
        let pulled = branch.pull(Download::Everything).report(&session).await?;
        if held {
            assert_eq!(pulled.held_nowhere, []);
            let read = read(&branch, &session, "doc/body").await?;
            assert_eq!(read, [("doc:1".to_string(), value)]);
            continue;
        }
        let contents: HashSet<_> = pulled.held_nowhere.iter().map(|one| one.content).collect();
        let expected = [MissingContent::Value, MissingContent::Blob { size: 30_000 }];
        assert_eq!(
            contents,
            HashSet::from(expected),
            "{:?}",
            pulled.held_nowhere
        );
        let expected = names(&[("doc/body", "doc:1"), ("dialog.asset/size", of.as_str())]);
        assert_eq!(named(&pulled.held_nowhere), expected);
        rig.give(2, &bytes).await?;
        let pulled = branch.pull(Download::Everything).report(&session).await?;
        assert_eq!(named(&pulled.held_nowhere), names(&[("doc/body", "doc:1")]));
    }
    Ok(())
}

/// With a remote that cannot be reached nobody knows that a value, or a blob,
/// is held nowhere: the head is not adopted, and nothing goes on the list.
#[dialog_common::test]
async fn it_sets_nothing_aside_while_a_remote_is_away() -> Result<()> {
    for blob in [false, true] {
        assert_waits_for_a_remote(blob).await?;
    }
    Ok(())
}

async fn assert_waits_for_a_remote(blob: bool) -> Result<()> {
    use crate::registry::{apply, pull};
    use crate::schema::Replica;
    use dialog_corpus::Changes;
    use dialog_query::Statement as _;

    let rig = Rig::new(test_session_with_peer().await, 1).await?;
    let (session, peer) = test_session_with_peer().await;
    let branch = rig.replica(&session, &peer).await?;
    branch.pull(Download::Operational).perform(&session).await?;
    let head = branch.revision();

    // Also pulls from a branch at a peer nothing says how to reach.
    let nowhere = Replica::new(
        "did:key:z6MkhaXgBZDvotDkL5257faiztiGiC2QtKLGpbnnEGta2doK".parse()?,
        branch.of().clone(),
    );
    let target = nowhere.branch("main");
    let this = Replica::new(peer.did(), branch.of().clone()).branch("main");
    let mut changes = Changes::new();
    nowhere.assert(&mut changes);
    target.clone().assert(&mut changes);
    pull(&this, &target).assert(&mut changes);
    let registry = branch.subject().registry().open();
    let registry = registry.perform(&session).await?;
    apply(&registry, changes, &session).await?;

    let missing = match blob {
        true => Asset::stored(*Blake3Hash::hash(b"gone").as_bytes(), 4).fact()?,
        false => fact("doc/body", "doc:1", large("a"))?,
    };
    rig.publish(&[missing], 0).await?;
    // The head is fetched from the site that answers. Whether the other peer
    // holds what is missing nobody can say.
    let site = connect(
        "origin",
        rig.sites[0].address.clone(),
        rig.repository.did(),
        &session,
    );
    let served = site.await?.branch("main").open().perform(&session).await?;
    let pull = branch.pull(Download::Operational).from(&served);
    let said = pull.report(&session).await;
    assert!(matches!(&said, Err(PullError::Download(_))), "{said:?}");
    assert_eq!(branch.revision(), head, "the head stays: {said:?}");
    assert_eq!(branch.held_nowhere().perform(&session).await?, []);

    // Asked of both, neither upstream lands: the head of the other is not
    // known either. Which of the two is reported goes by their order, and
    // that by their names, which are other ones in each run.
    let said = branch.pull(Download::Operational).report(&session).await;
    assert!(
        matches!(
            &said,
            Err(PullError::Unreachable { .. } | PullError::Download(_))
        ),
        "{said:?}"
    );
    assert_eq!(branch.revision(), head, "the head stays: {said:?}");
    Ok(())
}

/// The list is of what the head names: it does not grow by what a peer wrote
/// and took out again, and is empty once the head names nothing missing.
#[dialog_common::test]
async fn it_lists_what_the_head_names() -> Result<()> {
    for download in promising() {
        assert_lists_what_the_head_names(download).await?;
    }
    Ok(())
}

async fn assert_lists_what_the_head_names(download: Download) -> Result<()> {
    let rig = Rig::new(test_session_with_peer().await, 1).await?;
    let (session, peer) = test_session_with_peer().await;
    let branch = rig.replica(&session, &peer).await?;
    let mut last = Vec::new();
    for mark in ["a", "b", "c", "d"] {
        let gone = [fact("doc/body", &format!("doc:{mark}"), large(mark))?];
        rig.exchange(&last, &gone, 0).await?;
        let pulled = branch.pull(download.clone()).report(&session).await?;
        let expected = names(&[("doc/body", &format!("doc:{mark}"))]);
        assert_eq!(named(&pulled.held_nowhere), expected);
        assert_eq!(branch.based().held_nowhere().len(), 1, "as it is kept");
        last = gone.to_vec();
    }
    rig.exchange(&last, &[], 0).await?;
    let pulled = branch.pull(download.clone()).report(&session).await?;
    assert_eq!(pulled.held_nowhere, []);
    assert_eq!(branch.based().held_nowhere().len(), 0, "as it is kept");
    Ok(())
}

/// A replica takes the fact out itself, then merges what the writer did
/// meanwhile, and goes on: its pushes land, though the history it keeps may
/// name the value still.
#[dialog_common::test]
async fn it_pushes_after_it_retracted_what_is_held_nowhere() -> Result<()> {
    let rig = Rig::new(test_session_with_peer().await, 1).await?;
    let (session, peer) = test_session_with_peer().await;
    let branch = rig.replica(&session, &peer).await?;
    let gone = fact("doc/body", "doc:1", large("a"))?;
    rig.publish(slice::from_ref(&gone), 0).await?;
    branch.pull(Download::Operational).perform(&session).await?;
    let commit = branch.commit(stream::iter([Instruction::Retract(gone)]));
    commit.perform(&session).await?;

    rig.write(vec![fact("note/more", "note:1", text("more"))?])
        .await?;
    branch.pull(Download::Operational).perform(&session).await?;
    for round in 0..3 {
        let own = fact("note/own", &format!("note:{round}"), text("own"))?;
        let own = Instruction::Assert(own, Cardinality::One);
        branch.commit(stream::iter([own])).perform(&session).await?;
        let pushed = branch.push().perform(&session).await?;
        assert!(pushed.is_some(), "the push lands");
        branch.pull(Download::Operational).perform(&session).await?;
    }
    let pull = rig.branch.pull(Download::MinimalRanges).perform(&rig.owner);
    pull.await?;
    assert_eq!(rig.branch.revision(), branch.revision());
    let after = Selector::new().the("doc/body".parse()?);
    let after = branch.claims().select(after).to_owned();
    let after: Vec<Fact> = after.perform(&session).await?.try_collect().await?;
    assert_eq!(after, []);
    Ok(())
}

/// A pull with something on the list takes the trips of the same pull with
/// nothing on it, whatever it downloads, over one remote and over three: what
/// is on it is asked for beside the pull's first request.
#[dialog_common::test]
async fn it_asks_again_at_no_trip() -> Result<()> {
    let mut downloads = promising().to_vec();
    downloads.extend([Download::MinimalRanges, Download::QueriedRanges]);
    for sites in [1, 3] {
        let rig = Rig::new(test_session_with_peer().await, sites).await?;
        let gone = fact("doc/body", "doc:1", large("a"))?;
        rig.publish(slice::from_ref(&gone), 0).await?;
        let mut replicas = Vec::new();
        for has in [true, false] {
            for download in &downloads {
                let (session, peer) = test_session_with_peer().await;
                let branch = rig.replica(&session, &peer).await?;
                if has {
                    let (archive, bytes) = (branch.archive(), gone.is.to_bytes());
                    write_blob(&session, &archive, &Blake3Hash::hash(&bytes), &bytes).await?;
                }
                let pulled = branch.pull(Download::Operational).report(&session).await?;
                assert_eq!(pulled.held_nowhere.is_empty(), has);
                replicas.push((branch, session, download.clone()));
            }
        }
        let (bare, listing) = replicas.split_at(downloads.len());

        for moved in [false, true] {
            if moved {
                rig.write(vec![fact("note/more", "note:1", text("more"))?])
                    .await?;
            }
            for (without, with) in bare.iter().zip(listing) {
                let mut trips = Vec::new();
                for (branch, session, download) in [without, with] {
                    let env = Counting::new(session.clone());
                    let pulled = branch.pull(download.clone()).perform(&env).await?;
                    assert_eq!(pulled.is_some(), moved);
                    trips.push(env.fetch_chain());
                }
                let what = format!("{sites} sites, moved: {moved}, {:?}", with.2);
                assert_eq!(trips[1], trips[0], "{what}");
            }
        }
        for (branch, session, _) in listing {
            let list = branch.held_nowhere().perform(session).await?;
            assert_eq!(named(&list), names(&[("doc/body", "doc:1")]));
        }
    }
    Ok(())
}

/// The body of a rule that is held nowhere is set aside as a rule that does
/// not decode is: the replica goes on committing, and its other effects run.
/// A pull that promises no content sets nothing aside: a download of the head
/// it adopted does.
#[dialog_common::test]
async fn it_commits_while_a_rule_body_is_held_nowhere() -> Result<()> {
    for first in [Download::Operational, Download::MinimalRanges] {
        let case = format!("{first:?}");
        let rig = Rig::new(test_session_with_peer().await, 1).await?;
        let (session, peer) = test_session_with_peer().await;
        let branch = rig.replica(&session, &peer).await?;
        branch.pull(Download::Operational).perform(&session).await?;
        let rule: InductiveRule = serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "out": { "the": "doc/seen", "as": "text:" } } },
            "when": [{
                "assert": { "the": { "symbol:": "doc/title" }, "cardinality": "one" },
                "where": { "of": { "?": { "name": "this" } }, "is": { "?": { "name": "out" } } }
            }],
            "unless": [{
                "assert": { "with": { "value": { "the": "doc/seen", "as": "text:" } } },
                "where": { "this": { "?": { "name": "this" } }, "value": { "?": { "name": "out" } } }
            }]
        }))?;
        let rule = rule.labeled(Label {
            trigger: Some("doc/title".into()),
        })?;
        let staged = branch.transaction().assert(rule).commit().publish();
        staged.perform(&session).await?;

        let body = Value::Bytes(vec![7; 20_000]);
        let source = source_attr().to_string();
        rig.publish(&[fact(&source, "rule:gone", body)?], 0).await?;
        branch.pull(first.clone()).perform(&session).await?;
        if first == Download::MinimalRanges {
            assert_eq!(branch.held_nowhere().perform(&session).await?, []);
            branch
                .download(Download::Operational)
                .perform(&session)
                .await?;
        }
        let list = branch.held_nowhere().perform(&session).await?;
        let expected = names(&[(&source, "rule:gone")]);
        assert_eq!(named(&list), expected, "{case}");

        let title = dialog_query::the!("doc/title")
            .of("doc:1".parse::<Entity>()?)
            .is("a title".to_string());
        let commit = branch.transaction().assert(title).commit().publish();
        commit.perform(&session).await?;
        let seen = read(&branch, &session, "doc/seen").await?;
        assert_eq!(seen, [("doc:1".to_string(), text("a title"))], "{case}");
        branch.upgrade_rules().perform(&session).await?;
    }
    Ok(())
}

/// A rule whose body is held nowhere concludes nothing, and concludes once a
/// site holds the body, though the head is the same: what was found over the
/// facts that read is not kept.
#[dialog_common::test]
async fn it_runs_a_rule_whose_body_came() -> Result<()> {
    let rule: DeductiveRule = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "value": { "the": "doc/name", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "value": { "the": "note/body", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "value": { "?": { "name": "value" } } }
        }],
        "unless": [{
            "assert": { "with": { "value": { "the": "doc/hidden", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "value": "long ".repeat(4_000) }
        }]
    }))?;
    // What a writer stores of the rule, taken from a space of its own.
    let (session, peer) = test_session_with_peer().await;
    let space = peer.space(unique_name("rule")).create();
    let space = space.perform(&session).await?;
    let writer = space.branch("main").open().perform(&session).await?;
    let of = rule.this();
    let stored = writer.transaction().assert(rule).commit().publish();
    stored.perform(&session).await?;
    let stored = writer.claims().select(Selector::new().of(of)).to_owned();
    let stored: Vec<Fact> = stored.perform(&session).await?.try_collect().await?;
    let source = source_attr();
    let body = stored.iter().find(|fact| fact.the == source);
    let body = body.context("the rule has a body")?.is.clone();

    let rig = Rig::new(test_session_with_peer().await, 1).await?;
    let (session, peer) = test_session_with_peer().await;
    let branch = rig.replica(&session, &peer).await?;
    rig.publish(&stored, 0).await?;
    let pulled = branch.pull(Download::Operational).report(&session).await?;
    assert_eq!(pulled.held_nowhere.len(), 1, "{:?}", pulled.held_nowhere);
    let concluded = async || -> Result<usize> {
        let query = branch.query();
        let rows = query.select(texts_of("doc/name", "one")?);
        Ok(rows.perform(&session).try_vec().await?.len())
    };
    assert_eq!(concluded().await?, 0);

    let head = branch.revision();
    rig.give(0, &body.to_bytes()).await?;
    let pulled = branch.pull(Download::Operational).report(&session).await?;
    assert_eq!(pulled.held_nowhere, []);
    assert_eq!(branch.revision(), head);
    assert_eq!(concluded().await?, 10, "of each note");
    Ok(())
}

/// Two sessions of a peer open one branch, and the second closes it. The
/// first reads what it holds by reference as before: the routes both share
/// are kept for as long as either has the branch open.
#[dialog_common::test]
async fn it_reads_by_reference_after_another_session_closed_the_branch() -> Result<()> {
    let rig = Rig::new(test_session_with_peer().await, 1).await?;
    let (session, peer) = test_session_with_peer().await;
    let branch = rig.replica(&session, &peer).await?;
    let pull = branch.pull(Download::MinimalRanges);
    pull.perform(&session).await?;

    let next = peer.session(b"next").space(peer.state());
    let next = next.allow(Subject::any()).await?;
    drop(rig_handle(&branch, &next).await?);

    assert_eq!(read(&branch, &session, "note/body").await?.len(), 10);
    Ok(())
}

/// What this replica writes itself, though a peer named it before and nobody
/// held it, goes up with the push, and is off the list after the next pull.
#[dialog_common::test]
async fn it_pushes_a_value_that_it_wrote_itself() -> Result<()> {
    let rig = Rig::new(test_session_with_peer().await, 1).await?;
    let (session, peer) = test_session_with_peer().await;
    let branch = rig.replica(&session, &peer).await?;
    let value = large("a");
    rig.publish(&[fact("doc/body", "doc:1", value.clone())?], 0)
        .await?;
    let pulled = branch.pull(Download::Operational).report(&session).await?;
    assert_eq!(named(&pulled.held_nowhere), names(&[("doc/body", "doc:1")]));

    let own = fact("doc/body", "doc:2", value.clone())?;
    let own = Instruction::Assert(own, Cardinality::One);
    branch.commit(stream::iter([own])).perform(&session).await?;
    let pushed = branch.push().perform(&session).await?;
    assert!(pushed.is_some(), "the push lands");

    let both = ["doc:1", "doc:2"].map(|of| (of.to_string(), value.clone()));
    let (session_two, peer_two) = test_session_with_peer().await;
    let other = rig.replica(&session_two, &peer_two).await?;
    let pulled = other.pull(Download::Operational).report(&session_two);
    assert_eq!(pulled.await?.held_nowhere, []);
    assert_eq!(read(&other, &session_two, "doc/body").await?, both);

    rig.branch
        .pull(Download::MinimalRanges)
        .perform(&rig.owner)
        .await?;
    rig.write(vec![fact("note/more", "note:1", text("more"))?])
        .await?;
    let pulled = branch
        .pull(Download::MinimalRanges)
        .report(&session)
        .await?;
    assert_eq!(pulled.held_nowhere, []);
    assert_eq!(read(&branch, &session, "doc/body").await?, both);
    Ok(())
}

/// A value on the list that this replica holds by now goes up to a remote that
/// has nothing yet, though the leaves that name it are not here: a peer wrote
/// around them, and the pull after that left them where they are.
///
/// The list and the report of that pull are not asked for before the push.
/// Both read the leaf that names the value, which brings it here, and the push
/// looks here for what a leaf it holds names.
#[dialog_common::test]
async fn it_pushes_a_listed_value_that_it_holds_from_a_leaf_that_it_does_not() -> Result<()> {
    for around in [0, 1, 2, 10, 40, 200, 600] {
        let rig = Rig::new(test_session_with_peer().await, 2).await?;
        let (session, peer) = test_session_with_peer().await;
        let branch = rig.replica(&session, &peer).await?;
        let value = large("a");
        rig.publish(&[fact("doc/body", "doc:1", value.clone())?], 0)
            .await?;
        branch.pull(Download::Operational).perform(&session).await?;

        let beside = (0..around).map(|at| {
            let (the, of) = (["doc/body", "doc/note"][at % 2], format!("doc:{at}-beside"));
            fact(the, &of, text("beside"))
        });
        rig.publish(&beside.collect::<Result<Vec<_>>>()?, 0).await?;
        branch
            .pull(Download::MinimalRanges)
            .perform(&session)
            .await?;

        let side = branch.subject().branch("side").open();
        let side = side.perform(&session).await?;
        let own = Instruction::Assert(fact("doc/own", "doc:2", value.clone())?, Cardinality::One);
        side.commit(stream::iter([own])).perform(&session).await?;

        let (of, second) = (rig.repository.did(), rig.sites[1].address.clone());
        let remote = connect("second", second, of, &session).await?;
        let served = remote.branch("main").open().perform(&session).await?;
        let pushed = branch.push().to(&served).perform(&session).await?;
        assert!(pushed.is_some(), "{around} beside: the push lands");

        // One that knows the second remote alone.
        let only = Rig {
            sites: rig.sites.into_iter().skip(1).collect(),
            ..rig
        };
        let (session, peer) = test_session_with_peer().await;
        let other = only.replica(&session, &peer).await?;
        other.pull(Download::Operational).perform(&session).await?;
        let body = read(&other, &session, "doc/body").await?;
        assert!(
            body.contains(&("doc:1".to_string(), value)),
            "{around} beside: the value came with the push"
        );
    }
    Ok(())
}

/// What this replica holds by now, as it wrote the same itself, is off the list
/// with the next pull, though no remote holds it.
#[dialog_common::test]
async fn it_takes_off_the_list_what_it_holds() -> Result<()> {
    let rig = Rig::new(test_session_with_peer().await, 1).await?;
    let (session, peer) = test_session_with_peer().await;
    let branch = rig.replica(&session, &peer).await?;
    let value = large("a");
    rig.publish(&[fact("doc/body", "doc:1", value.clone())?], 0)
        .await?;
    branch.pull(Download::Operational).perform(&session).await?;
    let own = Instruction::Assert(fact("doc/body", "doc:2", value)?, Cardinality::One);
    branch.commit(stream::iter([own])).perform(&session).await?;
    assert_eq!(branch.held_nowhere().perform(&session).await?.len(), 1);

    let pull = branch.pull(Download::MinimalRanges).report(&session);
    assert_eq!(pull.await?.held_nowhere, []);
    assert_eq!(read(&branch, &session, "doc/body").await?.len(), 2);
    Ok(())
}

/// A value that comes beside a pull is not in that pull's report, though its
/// own download went past it before it came.
#[dialog_common::test]
async fn it_reports_nothing_that_came_with_the_pull() -> Result<()> {
    let rig = Rig::new(test_session_with_peer().await, 1).await?;
    let (session, peer) = test_session_with_peer().await;
    let branch = rig.replica(&session, &peer).await?;
    let gone = fact("doc/body", "doc:1", large("a"))?;
    rig.publish(slice::from_ref(&gone), 0).await?;
    branch.pull(Download::Operational).perform(&session).await?;
    assert_eq!(branch.held_nowhere().perform(&session).await?.len(), 1);

    rig.give(0, &gone.is.to_bytes()).await?;
    rig.write(vec![fact("note/more", "note:1", text("more"))?])
        .await?;
    let env = Silent {
        inner: session.clone(),
        answers: AtomicUsize::new(0),
        late: Some(Duration::from_secs(1)),
    };
    let whole = Download::Ranges(vec![Vec::new()..=vec![u8::MAX; 64]]);
    let pulled = branch.pull(whole).report(&env).await?;
    assert_eq!(pulled.revision, rig.branch.revision());
    assert_eq!(pulled.held_nowhere, []);
    assert_eq!(branch.held_nowhere().perform(&session).await?, []);
    Ok(())
}

/// A remote that the branch tracks since was not asked for what is on the
/// list: a read asks it, and so does a pull, for more than it asks again.
#[dialog_common::test]
async fn it_asks_a_remote_added_later() -> Result<()> {
    let mut rig = Rig::new(test_session_with_peer().await, 2).await?;
    let later = rig.sites.pop().context("a second site")?;
    let gone: Vec<_> = (0..40)
        .map(|at| {
            fact(
                "doc/body",
                &format!("doc:{at:02}"),
                large(&format!("{at:02}")),
            )
        })
        .collect::<Result<_>>()?;
    rig.publish(&gone, 0).await?;
    let all: Vec<_> = gone
        .iter()
        .map(|fact| (fact.of.to_string(), fact.is.clone()))
        .collect();
    for pulls in [
        None,
        Some(Download::MinimalRanges),
        Some(Download::Operational),
    ] {
        let (session, peer) = test_session_with_peer().await;
        let branch = rig.replica(&session, &peer).await?;
        let pulled = branch.pull(Download::Operational).report(&session).await?;
        assert_eq!(named(&pulled.held_nowhere).len(), 40);
        assert_eq!(read(&branch, &session, "doc/body").await?, []);
        let unasked = pulled.held_nowhere.iter().map(|entry| &entry.unasked);
        assert_eq!(unasked.max(), Some(&Vec::new()));

        for (_, value) in &all {
            let archive = ArchiveScope::new(rig.branch.subject());
            let bytes = value.to_bytes();
            write_blob(&later.store, &archive, &Blake3Hash::hash(&bytes), &bytes).await?;
        }
        let of = rig.repository.did();
        let remote = connect("later", later.address.clone(), of, &session).await?;
        let served = remote.branch("main").open().perform(&session).await?;
        branch.pull_from(served).perform(&session).await?;
        // The list says that one more remote may hold them.
        for entry in branch.held_nowhere().perform(&session).await? {
            assert_eq!(entry.unasked.len(), 1);
            assert!(entry.to_string().contains(&entry.unasked[0]), "{entry}");
        }
        let Some(download) = pulls else {
            assert_eq!(read(&branch, &session, "doc/body").await?, all);
            continue;
        };
        rig.write(vec![fact("note/more", "note:1", text("more"))?])
            .await?;
        let pulled = branch.pull(download).report(&session).await?;
        assert_eq!(pulled.held_nowhere, []);
        assert_eq!(read(&branch, &session, "doc/body").await?, all);
    }
    Ok(())
}

/// An env whose remotes answer so many reads of a blob and then no more, or
/// late.
struct Silent<P> {
    inner: P,
    answers: AtomicUsize,
    late: Option<Duration>,
}

impl<P: Holds> Holds for Silent<P> {
    fn held(&self, key: &str) -> Option<Held> {
        self.inner.held(key)
    }

    fn hold(&self, key: String, handle: Held) {
        self.inner.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> Held) -> Held {
        self.inner.held_or(key, make)
    }
}

impl<C, P> Provider<C> for Silent<P>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    P: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        let asked = type_name::<C>() == type_name::<Fork<RemoteSite, BlobRead>>();
        let left = |left: usize| left.checked_sub(1);
        let order = Ordering::SeqCst;
        if asked && self.answers.fetch_update(order, order, left).is_err() {
            return Resume::later(async move {
                match self.late {
                    None => pending().await,
                    Some(late) => {
                        sleep(late).await;
                        self.inner.execute(input).await
                    }
                }
            });
        }
        self.inner.execute(input)
    }
}

/// A pull asks for what is on the list only at the remote it pulls from. One
/// that never answers holds up no pull from another, and what it holds comes
/// with the next pull from it.
#[dialog_common::test]
async fn it_waits_for_no_remote_that_it_does_not_pull_from() -> Result<()> {
    let rig = Rig::new(test_session_with_peer().await, 2).await?;
    let (session, peer) = test_session_with_peer().await;
    let branch = rig.replica(&session, &peer).await?;
    let gone = fact("doc/body", "doc:1", large("a"))?;
    rig.publish(slice::from_ref(&gone), 0).await?;
    let all = branch.pull(Download::Operational).report(&session).await?;
    assert_eq!(named(&all.held_nowhere).len(), 1);
    rig.give(1, &gone.is.to_bytes()).await?;

    // The first remote is asked for the value, which is all that is answered.
    rig.write(vec![fact("note/more", "note:1", text("more"))?])
        .await?;
    let env = Silent {
        inner: session.clone(),
        answers: AtomicUsize::new(1),
        late: None,
    };
    let from = |at: usize| rig.sites[at].served.clone();
    let pull = branch.pull(Download::MinimalRanges).from(from(0));
    let pull = Box::pin(pull.report(&env));
    let Either::Left((pulled, _)) = select(pull, Box::pin(sleep(Duration::from_secs(20)))).await
    else {
        bail!("the pull waits for a remote that it does not pull from");
    };
    assert_eq!(pulled?.held_nowhere, all.held_nowhere);
    assert_eq!(branch.revision(), rig.branch.revision());

    let pull = branch.pull(Download::MinimalRanges).from(from(1));
    pull.perform(&session).await?;
    assert_eq!(branch.held_nowhere().perform(&session).await?, []);
    let read = read(&branch, &session, "doc/body").await?;
    assert_eq!(read, [("doc:1".to_string(), gone.is)]);
    Ok(())
}

/// Remove every file under `at` that holds `bytes`, and say how many.
#[cfg(not(target_arch = "wasm32"))]
fn lose(at: &Path, bytes: &[u8]) -> Result<usize> {
    let mut lost = 0;
    for entry in read_dir(at)? {
        let path = entry?.path();
        if path.is_dir() {
            lost += lose(&path, bytes)?;
        } else if read_file(&path)? == bytes {
            remove_file(&path)?;
            lost += 1;
        }
    }
    Ok(lost)
}

/// A value in a durable layer that the remote lost costs only itself in what a
/// replication of the stack pulls: the layer's two sides are merged, the rest
/// of both reads, and the list names the fact and the layer. The value comes
/// once the remote holds it again.
///
/// Native only, as the remote loses a file. The web goes the same way, and
/// `it_costs_what_it_names_and_no_more` covers a value in the head there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_costs_only_itself_in_a_layer_that_is_replicated() -> Result<()> {
    let rig = Rig::new(test_session_with_peer().await, 1).await?;
    let declared = LayerDeclaration::new(notes(), LayerType::Branch);
    let declare = rig.branch.transaction().assert(declared).commit();
    declare.publish().perform(&rig.owner).await?;
    rig.branch.push().perform(&rig.owner).await?;

    let (session, peer) = test_session_with_peer().await;
    let branch = rig.replica(&session, &peer).await?;
    branch.pull(Download::Operational).perform(&session).await?;
    let ours = branch.stack().perform(&session).await?;
    ours.assert(note("ours")).perform(&session).await?;

    let theirs = rig.branch.stack().perform(&rig.owner).await?;
    let value = large("a");
    let of = "doc:1".parse::<Entity>()?;
    let body = the!("doc/body").of(of).is("a".repeat(20_000)).at(notes());
    theirs.assert(note("theirs")).perform(&rig.owner).await?;
    theirs.assert(body).perform(&rig.owner).await?;
    let sync = theirs.sync(Download::MinimalRanges);
    sync.perform(&rig.owner).await?;
    let SiteAddress::Fs(address) = &rig.sites[0].address else {
        bail!("the site is a directory");
    };
    let at = temp_dir().join(&address.location().name);
    assert!(lose(&at, &value.to_bytes())? > 0, "the site held the value");

    for back in [false, true] {
        if back {
            rig.give(0, &value.to_bytes()).await?;
            theirs
                .sync(Download::MinimalRanges)
                .perform(&rig.owner)
                .await?;
            theirs.assert(note("more")).perform(&rig.owner).await?;
            theirs
                .sync(Download::MinimalRanges)
                .perform(&rig.owner)
                .await?;
        }
        let mut expected = vec!["String(\"ours\")", "String(\"theirs\")"];
        if back {
            expected.insert(0, "String(\"more\")");
        }
        {
            let replicate = ours.replicate(Download::Operational);
            let events = replicate.every(stream::iter([(), ()])).perform(&session);
            pin_mut!(events);
            // What the first round merges, it pushes.
            let mut pushed = back;
            while !pushed || held(&ours, &session).await? != expected {
                let late = Box::pin(sleep(Duration::from_secs(20)));
                let Either::Left((event, _)) = select(events.next(), late).await else {
                    bail!("the replication stands still, pushed: {pushed}");
                };
                let event = event.context("the replication goes on")??;
                pushed |= matches!(event, Replicated::Pushed(_));
            }
        }
        assert_eq!(held(&ours, &session).await?, expected);
        assert_eq!(read(&branch, &session, "note/body").await?.len(), 10);
        let list = branch.held_nowhere().perform(&session).await?;
        if back {
            assert_eq!(list, []);
        } else {
            assert_eq!(named(&list), names(&[("doc/body", "doc:1")]));
            assert_eq!(list[0].layer, Some(notes()));
        }
    }
    Ok(())
}
