//! Stored entries whose keys this release cannot read: a claim of a value
//! type it does not know, and a retraction record whose entity it does not
//! read.
//!
//! A newer release, or another implementation this replica syncs with, can
//! write either, and a pull checks neither. A key's value slot is a type
//! byte and a payload whose length the type decides, so a claim of an
//! unknown type has a key this release does not parse at all. Every read,
//! query, subscription, commit and merge proceeds as if such an entry did
//! not exist, and none of them deletes or rewrites it.
//!
//! Each case runs as the older reader: the bytes are crafted directly and
//! written below the typed write path, as the other writer stored them.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{Cause, Claim as HistoryClaim, Record};
use dialog_corpus::{Cardinality, Datum, Entity, Fact, Instruction, Key, State};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::Output as _;
use dialog_query::types::Any;
use dialog_query::{AttributeQuery, Claim, InductiveRule, Term, Value, the};
use futures_util::stream;
use serde_json::json;

use super::undecodable_tests::{ITEM, claim, next_version, read_one, undecodable};
use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;

/// Value type bytes this release keys no value under: one among the sized
/// number types' bytes, whose key sorts inside its cell's key range, and
/// one past every type, whose key sorts above it, so a read of the cell
/// does not meet it while a read of every claim of the entity does.
const UNKNOWN_TYPES: [u8; 2] = [10, 250];

/// The index entries of a claim of `the` of [`ITEM`] whose value is of
/// the type `type_byte`, which this release does not know, standing at
/// `branch`'s next version: the entries of the text `QZ` with the text's
/// type byte replaced.
fn unknown_typed(branch: &Branch, the: &str, type_byte: u8) -> Result<Vec<(Key, State<Datum>)>> {
    undecodable(
        &claim(the, Value::String("QZ".into()))?,
        b"\x03QZ",
        &[type_byte, b'Q', b'Z'],
        &next_version(branch)?,
    )
}

/// `the` of `of` as the text `is`, asserted under cardinality many.
fn assert(the: &str, of: &str, is: &str) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: the.parse()?,
            of: of.parse()?,
            is: Value::String(is.into()),
        },
        Cardinality::Many,
    ))
}

/// Writes `entries` to `branch` in one commit with `instructions`, below
/// the typed write path, as another writer stored them. The keys written.
async fn write<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    instructions: Vec<Instruction>,
    entries: Vec<(Key, State<Datum>)>,
) -> Result<Vec<Key>> {
    let keys = entries.iter().map(|(key, _)| key.clone()).collect();
    branch
        .commit(stream::iter(instructions))
        .with_entries(entries)
        .perform(session)
        .await?;
    Ok(keys)
}

/// Whether `branch`'s head stores every one of `keys`, read off its tree,
/// as no query sees an entry this release cannot read.
async fn holds<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    keys: &[Key],
) -> Result<bool> {
    let head = branch.revision().context("the branch has a head")?;
    let tree = crate::Index::at(branch.subject(), NodeHash::from(*head.tree.hash()));
    for key in keys {
        if !matches!(tree.get(key, session).await?, Some(State::Added(_))) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Every claim of `the` of `of` on `branch`, as a query reads it.
async fn every<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    of: &str,
) -> Result<Vec<Value>> {
    let rows: Vec<Claim> = branch
        .query()
        .select(query(the, of)?)
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows.into_iter().map(|row| row.is().clone()).collect())
}

/// A query of every claim of `the` of `of`.
fn query(the: &str, of: &str) -> Result<AttributeQuery> {
    Ok(AttributeQuery::new(
        Term::from(the.parse::<Relation>()?),
        Term::from(of.parse::<Entity>()?),
        Term::<Any>::var("is"),
        Term::var("cause"),
        None,
    ))
}

/// A query of every claim of every attribute of `of`.
fn entity_query(of: &str) -> Result<AttributeQuery> {
    Ok(AttributeQuery::new(
        Term::<Relation>::var("the"),
        Term::from(of.parse::<Entity>()?),
        Term::<Any>::var("is"),
        Term::var("cause"),
        None,
    ))
}

/// A rule tagging every entity with a `doc/title` with that title.
fn tagger() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": {
            "with": { "tag": { "the": "derived/tag", "as": "text:" } }
        },
        "when": [{
            "assert": {
                "with": { "title": { "the": "doc/title", "as": "text:" } }
            },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "tag" } }
            }
        }]
    }))?)
}

/// The revision `branch`'s induction watermark stands at.
async fn watermark<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Option<crate::Revision>> {
    let cell = branch.induction_cell();
    cell.resolve().perform(session).await?;
    Ok(cell.content())
}

/// A cell holding a readable claim and a newer claim of a type this
/// release does not know answers the readable one, to a cardinality-one
/// read, a read of every claim of the cell and a read of every claim of
/// the entity; the claim stays stored.
async fn reads<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for type_byte in UNKNOWN_TYPES {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        write(
            &branch,
            session,
            vec![assert("item/size", ITEM, "large")?],
            vec![],
        )
        .await?;
        let entries = unknown_typed(&branch, "item/size", type_byte)?;
        let keys = write(&branch, session, vec![], entries).await?;

        let large = vec![Value::String("large".into())];
        assert_eq!(read_one(&branch, "item/size", session).await?, large);
        assert_eq!(every(&branch, session, "item/size", ITEM).await?, large);
        let rows: Vec<Claim> = branch
            .query()
            .select(entity_query(ITEM)?)
            .perform(session)
            .try_vec()
            .await?;
        assert_eq!(
            rows.into_iter()
                .map(|row| row.is().clone())
                .collect::<Vec<_>>(),
            large,
            "type {type_byte}: every claim of the entity"
        );
        assert!(holds(&branch, session, &keys).await?, "the claim stays");
    }
    Ok(())
}

/// A cardinality-one write to a cell holding a claim of a type this
/// release does not know lands and reads back, and leaves the claim in
/// place: its stratum cannot be read off its key.
async fn cardinality_one_write<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for type_byte in UNKNOWN_TYPES {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        write(
            &branch,
            session,
            vec![assert("item/size", ITEM, "large")?],
            vec![],
        )
        .await?;
        let entries = unknown_typed(&branch, "item/size", type_byte)?;
        let keys = write(&branch, session, vec![], entries).await?;
        branch
            .transaction()
            .assert(
                the!("item/size")
                    .of(ITEM.parse::<Entity>()?)
                    .is("fine".to_string()),
            )
            .commit()
            .publish()
            .perform(session)
            .await?;
        assert_eq!(
            read_one(&branch, "item/size", session).await?,
            vec![Value::String("fine".into())],
            "type {type_byte}"
        );
        assert!(holds(&branch, session, &keys).await?, "the claim stays");
    }
    Ok(())
}

/// A subscription polled over a commit that writes a readable claim and a
/// claim of a type this release does not know reports the readable one
/// alone; the poll does not fail.
async fn subscription<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for type_byte in UNKNOWN_TYPES {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        write(
            &branch,
            session,
            vec![assert("item/size", ITEM, "large")?],
            vec![],
        )
        .await?;
        let mut subscription = branch.subscribe(entity_query(ITEM)?);
        subscription
            .poll(session)
            .await?
            .context("the first poll evaluates")?;

        let entries = unknown_typed(&branch, "item/size", type_byte)?;
        let keys = write(
            &branch,
            session,
            vec![assert("item/size", ITEM, "more")?],
            entries,
        )
        .await?;
        let delta = subscription
            .poll(session)
            .await?
            .context("the commit changed the subscription's range")?;
        assert_eq!(
            delta
                .asserted
                .iter()
                .map(|row| row.is().clone())
                .collect::<Vec<_>>(),
            vec![Value::String("more".into())],
            "type {type_byte}"
        );
        assert!(delta.retracted.is_empty(), "type {type_byte}");
        assert!(holds(&branch, session, &keys).await?, "the claim stays");
    }
    Ok(())
}

/// The induction lag over a commit that wrote a claim of a type this
/// release does not know beside a readable claim advances past it: the
/// readable claim induces, the watermark reaches the head, and a second
/// induction is settled.
async fn induction_lag<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for type_byte in UNKNOWN_TYPES {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        branch
            .transaction()
            .assert(tagger()?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        branch.refresh(session).await?;

        let entries = unknown_typed(&branch, "doc/title", type_byte)?;
        let keys = write(
            &branch,
            session,
            vec![assert("doc/title", "item:2", "hello")?],
            entries,
        )
        .await?;
        branch.refresh(session).await?;

        let induced = branch.induce(session).await?;
        branch.refresh(session).await?;
        assert_eq!(
            every(&branch, session, "derived/tag", "item:2").await?,
            vec![Value::String("hello".into())],
            "type {type_byte}: the readable claim induces"
        );
        assert_eq!(
            every(&branch, session, "derived/tag", ITEM).await?,
            Vec::<Value>::new(),
            "type {type_byte}: the unread claim induces nothing"
        );
        assert_eq!(watermark(&branch, session).await?, branch.revision());
        assert_eq!(branch.induce(session).await?, induced, "settled");
        assert!(holds(&branch, session, &keys).await?, "the claim stays");
    }
    Ok(())
}

/// A replica that pulled a claim of a type this release does not know
/// commits, twice, through transactions that induce over the pulled
/// commit: neither fails, the pulled readable claim induces, and the
/// pulled claim stays stored.
async fn commits_after_a_pull<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for type_byte in UNKNOWN_TYPES {
        let repo = test_repo(session, peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        main.transaction()
            .assert(tagger()?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        let upstream = repo.branch("upstream").open().perform(session).await?;
        write(
            &upstream,
            session,
            vec![assert("doc/title", "item:9", "first")?],
            vec![],
        )
        .await?;
        let entries = unknown_typed(&upstream, "doc/title", type_byte)?;
        let keys = write(
            &upstream,
            session,
            vec![assert("doc/title", "item:2", "hello")?],
            entries,
        )
        .await?;

        main.pull(crate::Download::MinimalRanges)
            .from(&upstream)
            .perform(session)
            .await?;
        for note in ["one", "two"] {
            main.transaction()
                .assert(
                    the!("doc/note")
                        .of(ITEM.parse::<Entity>()?)
                        .is(note.to_string()),
                )
                .commit()
                .publish()
                .perform(session)
                .await?;
        }
        main.refresh(session).await?;
        assert_eq!(
            every(&main, session, "doc/note", ITEM).await?.len(),
            2,
            "type {type_byte}: both commits land"
        );
        assert_eq!(
            every(&main, session, "derived/tag", "item:2").await?,
            vec![Value::String("hello".into())],
            "type {type_byte}: the pulled readable claim induces"
        );
        assert_eq!(watermark(&main, session).await?, main.revision());
        assert!(
            holds(&main, session, &keys).await?,
            "the pulled claim stays"
        );
    }
    Ok(())
}

/// Claims of `item/size` of `count` entities sorting below [`ITEM`] and
/// `count` sorting above it: enough that each fact ordering's region of
/// the tree spans several leaves, so the leaf a claim of [`ITEM`] lands in
/// holds keys of its ordering alone, whatever else the tree holds.
fn neighbours(count: usize) -> Result<Vec<Instruction>> {
    let mut instructions = Vec::with_capacity(2 * count);
    for at in 0..count {
        instructions.push(assert(
            "item/size",
            &format!("item:0{at:05}"),
            &format!("size {at}"),
        )?);
        instructions.push(assert(
            "item/size",
            &format!("item:2{at:05}"),
            &format!("size {at}"),
        )?);
    }
    Ok(instructions)
}

/// A replica pulls, merges and then commits over a claim of a type this
/// release does not know that sits in a leaf whose every other key is of
/// its ordering: the leaf cannot be split into that ordering's columns, so
/// it is kept whole-key. Neither the pull nor the commit fails, the claims
/// beside it read, and the claim stays stored. The leaf's keys are fixed,
/// so where the claim lands does not depend on the identities the test
/// draws, as it did for [`commits_after_a_pull`], which failed in some
/// runs only.
async fn a_pull_into_a_leaf_of_its_ordering<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for type_byte in UNKNOWN_TYPES {
        let repo = test_repo(session, peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        write(
            &main,
            session,
            vec![assert("doc/note", ITEM, "ours")?],
            vec![],
        )
        .await?;
        let upstream = repo.branch("upstream").open().perform(session).await?;
        write(&upstream, session, neighbours(1_000)?, vec![]).await?;
        let entries = unknown_typed(&upstream, "item/size", type_byte)?;
        let keys = write(
            &upstream,
            session,
            vec![assert("item/size", ITEM, "large")?],
            entries,
        )
        .await?;

        main.pull(crate::Download::MinimalRanges)
            .from(&upstream)
            .perform(session)
            .await?;
        write(
            &main,
            session,
            vec![assert("item/size", "item:000000", "small")?],
            vec![],
        )
        .await?;
        main.refresh(session).await?;
        assert_eq!(
            every(&main, session, "item/size", ITEM).await?,
            vec![Value::String("large".into())],
            "type {type_byte}: the readable claim beside it reads"
        );
        assert_eq!(
            every(&main, session, "item/size", "item:000000")
                .await?
                .len(),
            2,
            "type {type_byte}: the commit after the pull lands"
        );
        assert_eq!(
            every(&main, session, "doc/note", ITEM).await?,
            vec![Value::String("ours".into())],
            "type {type_byte}: the local claim stands"
        );
        assert!(
            holds(&main, session, &keys).await?,
            "the pulled claim stays"
        );
    }
    Ok(())
}

/// The history and coverage entries of a retraction of `doc/title` of an
/// entity that is not a URI (`r f:qq`), as `first`, standing at
/// `branch`'s next version and covering its head's: the entries of a
/// retraction of `ref:qq` with the entity's bytes replaced.
fn unreadable_retraction(branch: &Branch) -> Result<Vec<(Key, State<Datum>)>> {
    let version = next_version(branch)?;
    let head = branch.revision().context("the branch has a head")?;
    let record = Record::Retract(HistoryClaim {
        the: "doc/title".parse()?,
        of: "ref:qq".parse()?,
        is: Value::String("first".into()),
        cause: Cause::new(vec![head.version()]),
    });
    let coverage = record
        .coverage_entry(&version, &dialog_search_tree::Manifest::default())
        .context("a retraction with a cause covers")?;
    let history = record.into_entry(&version, &dialog_search_tree::Manifest::default());
    [history, coverage]
        .into_iter()
        .map(|(key, value)| {
            let mut bytes = key.as_ref().to_vec();
            let at = bytes
                .windows(6)
                .position(|window| window == b"ref:qq")
                .context("the key holds the entity")?;
            bytes[at..at + 6].copy_from_slice(b"r f:qq");
            Ok((Key::from(bytes), value))
        })
        .collect()
}

/// A pull merging a head that carries a retraction record whose entity
/// this release does not read succeeds: the readable changes beside it
/// apply, the local claims stand, the claim of another cell the record
/// names stays, and the record is carried into the merged head. The two
/// lines share history, so the merge screens the record's coverage rather
/// than integrating it unscreened. `ours` commits of ours and `theirs`
/// more of the upstream's than the record's own choose the merge: more of
/// ours than of theirs screens the upstream's records directly, and more
/// than `SMALL_DIVERGENCE` on both sides grafts and repairs coverage.
async fn merge_of_an_unreadable_retraction<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    ours: usize,
    theirs: usize,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let upstream = repo.branch("upstream").open().perform(session).await?;
    write(
        &upstream,
        session,
        vec![assert("doc/title", "item:9", "first")?],
        vec![],
    )
    .await?;
    // The pull adopts the upstream's head, the base of the merge below.
    let main = repo.branch("main").open().perform(session).await?;
    main.pull(crate::Download::MinimalRanges)
        .from(&upstream)
        .perform(session)
        .await?;
    write(
        &main,
        session,
        vec![assert("doc/title", "item:1", "ours")?],
        vec![],
    )
    .await?;
    for at in 1..ours {
        let of = format!("item:ours{at}");
        write(
            &main,
            session,
            vec![assert("doc/title", &of, "ours")?],
            vec![],
        )
        .await?;
    }
    // The record covers the upstream's head, whose claim (`item:9`) is of
    // another cell than the record's.
    let entries = unreadable_retraction(&upstream)?;
    let keys = write(
        &upstream,
        session,
        vec![assert("doc/title", "item:3", "news")?],
        entries,
    )
    .await?;
    for at in 0..theirs {
        let of = format!("item:theirs{at}");
        write(
            &upstream,
            session,
            vec![assert("doc/title", &of, "theirs")?],
            vec![],
        )
        .await?;
    }

    main.pull(crate::Download::MinimalRanges)
        .from(&upstream)
        .perform(session)
        .await?;
    assert_eq!(
        every(&main, session, "doc/title", "item:3").await?,
        vec![Value::String("news".into())],
        "the readable change applies"
    );
    assert_eq!(
        every(&main, session, "doc/title", "item:9").await?,
        vec![Value::String("first".into())]
    );
    assert_eq!(
        every(&main, session, "doc/title", "item:1").await?,
        vec![Value::String("ours".into())],
        "the local claim stands"
    );
    assert!(holds(&main, session, &keys).await?, "the record is carried");
    Ok(())
}

/// [`merge_of_an_unreadable_retraction`] screening the upstream's records.
async fn screened_merge<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    merge_of_an_unreadable_retraction(session, peer, 2, 0).await
}

/// [`merge_of_an_unreadable_retraction`] grafting both sides and
/// repairing coverage.
async fn grafted_merge<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let past = usize::try_from(super::pull::SMALL_DIVERGENCE)? + 1;
    merge_of_an_unreadable_retraction(session, peer, past + 1, past).await
}

macro_rules! on_both {
    ($scenario:ident, $volatile:ident, $filesystem:ident) => {
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (session, peer) = test_session_with_peer().await;
            $scenario(&session, &peer).await
        }

        /// Native only: the filesystem provider is the native one. In the
        /// browser the volatile run of the same scenario pins it.
        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (session, peer) = filesystem_session_with_peer(root.path()).await?;
            $scenario(&session, &peer).await
        }
    };
}

on_both!(
    reads,
    a_read_passes_over_a_claim_of_a_type_it_does_not_know,
    a_read_passes_over_a_claim_of_a_type_it_does_not_know_on_the_filesystem
);
on_both!(
    cardinality_one_write,
    a_cardinality_one_write_lands_beside_a_claim_of_a_type_it_does_not_know,
    a_cardinality_one_write_lands_beside_a_claim_of_a_type_it_does_not_know_on_the_filesystem
);
on_both!(
    subscription,
    a_subscription_passes_over_a_claim_of_a_type_it_does_not_know,
    a_subscription_passes_over_a_claim_of_a_type_it_does_not_know_on_the_filesystem
);
on_both!(
    induction_lag,
    the_induction_lag_advances_past_a_claim_of_a_type_it_does_not_know,
    the_induction_lag_advances_past_a_claim_of_a_type_it_does_not_know_on_the_filesystem
);
on_both!(
    commits_after_a_pull,
    commits_after_pulling_a_claim_of_a_type_it_does_not_know_land,
    commits_after_pulling_a_claim_of_a_type_it_does_not_know_land_on_the_filesystem
);
on_both!(
    a_pull_into_a_leaf_of_its_ordering,
    a_pull_lands_a_claim_of_a_type_it_does_not_know_in_a_leaf_of_its_ordering,
    a_pull_lands_a_claim_of_a_type_it_does_not_know_in_a_leaf_of_its_ordering_on_the_filesystem
);
on_both!(
    screened_merge,
    a_pull_merges_a_retraction_whose_entity_does_not_parse,
    a_pull_merges_a_retraction_whose_entity_does_not_parse_on_the_filesystem
);
on_both!(
    grafted_merge,
    a_grafted_pull_merges_a_retraction_whose_entity_does_not_parse,
    a_grafted_pull_merges_a_retraction_whose_entity_does_not_parse_on_the_filesystem
);
