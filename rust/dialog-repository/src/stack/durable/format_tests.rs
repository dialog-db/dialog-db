//! A stack layer's head is read back from the revision record its commit
//! wrote into the layer's tree, not from a cell. The record does not carry
//! the head's format fields: the level lives in the branch's revision cell
//! alone, so the layer's tree is laid out as before heads carried it, and
//! the head read back carries none. What keeps an older reader off a layer
//! a newer release wrote is the primary: a layer is found only through the
//! pointer in a primary's tree, the primary's head is at the newer level,
//! and a head refused for its level is never taken into a branch handle.

use dialog_capability::identity::{Fields, MINTS, READS_UP_TO};
use dialog_corpus::Entity;
use dialog_corpus::history::RevisionRecord;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};

use super::{Pointed, revision_from};
use crate::{CommitError, ResolveError, Revision, TreeReference};

fn head() -> Revision {
    let issuer = "did:key:z6Mkon3Necd6NkkyfoGoHxid2znGc59LU3K7mubaRcFbLfLX"
        .parse()
        .expect("a did");
    Revision::new(
        TreeReference::from([7u8; 32]),
        "branch:layer"
            .parse::<dialog_corpus::Entity>()
            .expect("an entity"),
        issuer,
    )
}

fn pointed(head: &Revision) -> Pointed {
    Pointed {
        revision: head.version().entity(),
        tree: head.tree.clone(),
        standing: None,
    }
}

fn record(head: &Revision) -> RevisionRecord {
    let authority = head.issuer.clone();
    RevisionRecord::create(head, &authority, Vec::new(), Vec::new())
}

/// A head's record encodes the same whatever the head's format level: the
/// level lives in the head, in the branch's revision cell, and not in the
/// tree, so minting at a level moves no node boundary. A layer head read
/// back from its record carries no fields.
#[dialog_common::test]
fn it_keeps_a_heads_level_out_of_its_record() {
    let head = head();
    assert_eq!(head.format.level().ok(), Some(MINTS));
    let unleveled = Revision {
        format: Fields::default(),
        ..head.clone()
    };
    assert_eq!(
        record(&head).to_bytes().expect("encodes"),
        record(&unleveled).to_bytes().expect("encodes"),
        "the record does not carry the level"
    );
    let read = revision_from(record(&head), &pointed(&head)).expect("read back");
    assert!(read.format.is_empty(), "{:?}", read.format);
}

/// The `doc/note` values a read through `stack` finds in `layer`, sorted.
async fn notes<S: PeerSpace>(
    stack: &crate::Stack,
    layer: &Entity,
    env: &Peer<S, Session>,
) -> anyhow::Result<Vec<String>> {
    use dialog_query::attribute::Relation as QueryRelation;
    use dialog_query::{AttributeQuery, Output as _, Term};
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from(
            "doc/note".parse::<dialog_corpus::Relation>()?,
        ))
        .of(Term::<Entity>::var("e"))
        .is(Term::<String>::var("v")),
    )
    .with_layer(Term::Constant(dialog_corpus::Value::Entity(layer.clone())));
    let claims: Vec<dialog_query::Claim> =
        stack.query().select(query).perform(env).try_vec().await?;
    let mut rows: Vec<String> = claims
        .iter()
        .map(|claim| format!("{:?}", claim.is))
        .collect();
    rows.sort();
    Ok(rows)
}

/// `doc/note` of `doc` as `text`, written into `layer`.
fn note(doc: &str, text: &str, layer: &Entity) -> impl dialog_corpus::Statement {
    use dialog_corpus::Statement as _;
    dialog_query::the!("doc/note")
        .of(doc.parse::<Entity>().expect("an entity"))
        .is(text.to_string())
        .at(layer.clone())
}

/// A durable layer a newer release wrote, and nothing else: the write
/// lands in the layer's tree, and the only change to the primary is the
/// pointer naming that tree, made by the commit of the primary that
/// carries it. That commit is minted by the newer release, so the
/// primary's head is at its level, whatever the layer's own head states
/// (here the level this release mints). A reader limited to a lower level
/// then:
///
/// - cannot open the primary, so cannot open a stack on it;
/// - cannot dispatch through a stack it opened before the write, and reads
///   through that stack the layer as it stood before;
/// - cannot pull the primary into a replica tracking it, whose head and
///   layer stay where they were.
///
/// Each refusal is the primary head's `NewerFormat`, before the newer
/// layer is read.
async fn a_layer_a_newer_release_wrote_is_refused<S: PeerSpace>(
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> anyhow::Result<()> {
    use crate::helpers::test_repo;
    use crate::{Download, LayerDeclaration, LayerType, LoadBranchError, PullError, SyncError};
    use dialog_effects::authority::Attest;

    let refused = |error: &ResolveError| {
        matches!(error, ResolveError::NewerFormat { level, reads_up_to }
            if *level == READS_UP_TO + 1 && *reads_up_to == READS_UP_TO)
    };
    let before = vec!["String(\"before\")".to_string()];

    let repo = test_repo(operator, profile).await;
    let main = repo.branch("main").open().perform(operator).await?;
    let layer: Entity = "memory:notes".parse()?;
    main.transaction()
        .assert(LayerDeclaration::new(layer.clone(), LayerType::Branch))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    main.refresh(operator).await?;
    let writer = main.stack().perform(operator).await?;
    writer
        .assert(note("doc:1", "before", &layer))
        .perform(operator)
        .await?;

    // A replica tracking the primary, synced while it is readable.
    let replica = repo.branch("replica").open().perform(operator).await?;
    replica.set_upstream(&main).perform(operator).await?;
    let mirrored = replica
        .stack()
        .declare(LayerDeclaration::new(layer.clone(), LayerType::Branch))
        .perform(operator)
        .await?;
    mirrored
        .sync(Download::Everything)
        .perform(operator)
        .await?;
    assert_eq!(notes(&mirrored, &layer, operator).await?, before);
    let replica_head = replica.revision();
    let replica_layer = mirrored.pointed(&layer).map(|head| head.entity());

    // The older reader's stack, opened while the primary is readable.
    let older = repo.branch("main").open().perform(operator).await?;
    let older_stack = older.stack().perform(operator).await?;

    // The newer release writes the layer alone, and its commit of the
    // primary, the one carrying the pointer, is at its level.
    writer
        .assert(note("doc:2", "after", &layer))
        .perform(operator)
        .await?;
    let written = writer.pointed(&layer).expect("the layer moved");
    assert_eq!(
        written.format.level()?,
        MINTS,
        "the layer's head states no level past this release's"
    );
    let mut head = main.revision().expect("a head");
    head.format = Fields::at_level(READS_UP_TO + 1);
    head.signature = Attest::new(head.payload()).perform(operator).await?;
    main.reset(head.clone()).perform_unchecked(operator).await?;

    // Opening the primary, and so a stack on it.
    let opened = repo.branch("main").open().perform(operator).await;
    assert!(
        matches!(&opened, Err(error) if refused(error)),
        "open: {:?}",
        opened.err()
    );

    // Dispatching through the stack opened before, twice: the refused
    // head is not taken into the handle, so the second dispatch is refused
    // as the first was, before it reads or writes anything.
    let held = older.revision();
    for attempt in ["first", "second"] {
        let dispatched = older_stack
            .assert(note("doc:3", "older", &layer))
            .perform(operator)
            .await;
        assert!(
            matches!(&dispatched, Err(CommitError::Resolve(error)) if refused(error)),
            "{attempt} dispatch: {dispatched:?}"
        );
        assert_eq!(
            older.revision(),
            held,
            "the handle keeps its head after the {attempt} refused dispatch"
        );
        assert_eq!(
            notes(&older_stack, &layer, operator).await?,
            before,
            "the older stack reads the layer as it stood before, not the newer write"
        );
        assert_eq!(
            notes(&older.stack().perform(operator).await?, &layer, operator).await?,
            before,
            "a stack opened on the refused handle reads the layer as it stood before"
        );
    }

    // A dispatch that writes nothing re-reads the head to tell whether it
    // went stale: refused too, and the handle keeps its head.
    let idle = older_stack.invocation().perform(operator).await;
    assert!(
        matches!(&idle, Err(CommitError::Resolve(error)) if refused(error)),
        "empty dispatch: {:?}",
        idle.as_ref().map(|_| ())
    );
    assert_eq!(older.revision(), held, "the handle keeps its head");

    // Refreshing the handle, twice: refused each time, and the handle
    // keeps the head it had, so a read through it is what it held before.
    for attempt in ["first", "second"] {
        let refreshed = older.refresh(operator).await;
        assert!(
            matches!(&refreshed, Err(error) if refused(error)),
            "{attempt} refresh: {refreshed:?}"
        );
        assert_eq!(
            older.revision(),
            held,
            "the handle keeps its head after the {attempt} refused refresh"
        );
        assert_eq!(
            notes(&older.stack().perform(operator).await?, &layer, operator).await?,
            before,
            "a stack opened on the refused handle reads the layer as it stood before"
        );
    }

    // Pulling the primary into the replica.
    let synced = mirrored.sync(Download::Everything).perform(operator).await;
    assert!(
        matches!(
            &synced,
            Err(SyncError::Pull(PullError::LoadBranch(LoadBranchError::Resolve(error))))
                if refused(error)
        ),
        "sync: {synced:?}"
    );
    replica.refresh(operator).await?;
    assert_eq!(replica.revision(), replica_head, "the replica did not move");
    assert_eq!(
        mirrored.pointed(&layer).map(|head| head.entity()),
        replica_layer,
        "the replica's layer did not move"
    );
    assert_eq!(notes(&mirrored, &layer, operator).await?, before);

    let cell = repo.branch("main").revision();
    cell.resolve().perform(operator).await?;
    assert_eq!(
        cell.content(),
        Some(head),
        "the newer head is left as it was"
    );
    Ok(())
}

/// A primary a newer release wrote, read by an older reader through a
/// branch handle it opened before: refreshing the handle is refused by the
/// head's level, every time, and the handle keeps the head it had, so a
/// read through it returns what it held before and nothing of the newer
/// tree.
async fn a_refused_refresh_keeps_the_head_the_handle_had<S: PeerSpace>(
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> anyhow::Result<()> {
    use crate::helpers::test_repo;
    use dialog_effects::authority::Attest;

    let refused = |error: &ResolveError| {
        matches!(error, ResolveError::NewerFormat { level, reads_up_to }
            if *level == READS_UP_TO + 1 && *reads_up_to == READS_UP_TO)
    };
    let repo = test_repo(operator, profile).await;
    let main = repo.branch("main").open().perform(operator).await?;
    let primary: Entity = crate::MEMORY.parse()?;
    let writer = main.stack().perform(operator).await?;
    writer
        .assert(note("doc:1", "before", &primary))
        .perform(operator)
        .await?;
    let older = repo.branch("main").open().perform(operator).await?;
    let held = older.revision();

    writer
        .assert(note("doc:2", "after", &primary))
        .perform(operator)
        .await?;
    let mut head = main.revision().expect("a head");
    head.format = Fields::at_level(READS_UP_TO + 1);
    head.signature = Attest::new(head.payload()).perform(operator).await?;
    main.reset(head).perform_unchecked(operator).await?;

    for attempt in ["first", "second"] {
        let refreshed = older.refresh(operator).await;
        assert!(
            matches!(&refreshed, Err(error) if refused(error)),
            "{attempt} refresh: {refreshed:?}"
        );
        assert_eq!(older.revision(), held, "the handle keeps its head");
        assert_eq!(
            notes(&older.stack().perform(operator).await?, &primary, operator).await?,
            vec!["String(\"before\")".to_string()],
            "a read through the handle is what it held before"
        );
    }
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_keeps_the_head_a_refused_refresh_found_out_of_the_handle_on_a_volatile_branch()
-> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    a_refused_refresh_keeps_the_head_the_handle_had(&operator, &profile).await
}

/// On the filesystem provider. Native only, as
/// `it_refuses_a_layer_a_newer_release_wrote_on_a_filesystem_branch` is;
/// the volatile case runs on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_head_a_refused_refresh_found_out_of_the_handle_on_a_filesystem_branch()
-> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;
    let (operator, profile) = filesystem_session_with_peer(root.path()).await?;
    a_refused_refresh_keeps_the_head_the_handle_had(&operator, &profile).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_refuses_a_layer_a_newer_release_wrote_on_a_volatile_branch() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    a_layer_a_newer_release_wrote_is_refused(&operator, &profile).await
}

/// On the filesystem provider. Native only: in the browser a branch is
/// kept in IndexedDB and OPFS, and the web run of
/// `it_refuses_a_layer_a_newer_release_wrote_on_a_volatile_branch` pins
/// the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_layer_a_newer_release_wrote_on_a_filesystem_branch() -> anyhow::Result<()> {
    use dialog_capability::Subject;
    use dialog_effects::storage::Location;
    use dialog_peer::helpers::{open_peer, test_owned, unique_name};
    use dialog_storage::provider::storage::Storage;

    let storage = test_owned(Storage::temp()).await;
    let profile = open_peer(storage, Location::profile(unique_name("layer"))).await?;
    let operator = profile
        .session(b"test")
        .space(profile.state())
        .allow(Subject::any())
        .await?;
    a_layer_a_newer_release_wrote_is_refused(&operator, &profile).await
}
