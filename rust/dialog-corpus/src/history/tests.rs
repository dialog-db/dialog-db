//! Tests reproducing the scenarios illustrated in `notes/version-control.md`

use dialog_effects::archive::prelude::ArchiveScope;
use dialog_search_tree::helpers::{canonical, test_subject};
use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::ArchiveDelta;
use anyhow::Result;
use dialog_search_tree::helpers::Blocks;
use ed25519_dalek::SigningKey;
use futures_util::TryStreamExt as _;
use ipld_core::ipld::Ipld;

use crate::tree::{Corpus, CorpusExt as _, SpillCache};
use crate::{DialogCorpusError, Entity, Fact, Instruction, Relation, Value, encode_bytes};

use super::{
    Authority, Causality, CausalityCache, Cause, Claim, Edition, History, HistorySelector,
    MemoryHistory, Origin, Revision, RevisionRecord, TreeHistory, Version, causality,
    common_ancestor, context_of, extend_skips, log, novelty, recovered,
};

#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test;
#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn signing_key(seed: u8) -> SigningKey {
    SigningKey::from_bytes(&[seed; 32])
}

fn authority_of(key: &SigningKey) -> Authority {
    Authority::from(key.verifying_key())
}

fn tree(seed: u8) -> [u8; 32] {
    [seed; 32]
}

fn name_attribute() -> Relation {
    Relation::from_str("profile/name").unwrap()
}

fn name_claim(of: &Entity, value: &str, cause: Cause) -> Claim {
    Claim {
        the: name_attribute(),
        of: of.clone(),
        is: Value::String(value.into()),
        cause,
    }
}

/// A revision on top of the given parents, issued by `key` against `subject`
fn revise(subject: &Entity, key: &SigningKey, parents: &[&Revision], seed: u8) -> Revision {
    Revision::issue(
        tree(seed),
        subject.clone(),
        authority_of(key),
        parents.iter().map(|parent| parent.version()).collect(),
        key,
    )
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn it_derives_editions_from_the_revision_dag() -> Result<()> {
    let repo = Entity::new()?;
    let alice = signing_key(1);
    let bob = signing_key(2);

    // Conflict Detection Illustrated: Alice commits twice, Bob commits once,
    // then Bob pulls Alice's work before committing again
    let genesis = revise(&repo, &bob, &[], 0);
    assert_eq!(genesis.edition(), Edition::GENESIS);
    genesis.verify()?;

    let a1 = revise(&repo, &alice, &[&genesis], 1);
    let a2 = revise(&repo, &alice, &[&a1], 2);
    let b1 = revise(&repo, &bob, &[&genesis], 3);

    assert_eq!(a1.edition(), Edition::new(1));
    assert_eq!(a2.edition(), Edition::new(2));
    assert_eq!(b1.edition(), Edition::new(1));

    // Bob pulls: his next revision references both heads and lands at
    // max(2, 1) + 1 = 3
    let b3 = revise(&repo, &bob, &[&a2, &b1], 4);
    assert_eq!(b3.edition(), Edition::new(3));
    b3.verify()?;

    Ok(())
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn it_derives_distinct_origins_per_repository() -> Result<()> {
    let repo_a = Entity::new()?;
    let repo_b = Entity::new()?;
    let key = signing_key(1);

    let in_a = revise(&repo_a, &key, &[], 0);
    let in_b = revise(&repo_b, &key, &[], 0);

    // The same principal acting on two different repositories produces two
    // distinct origins, so identical editions do not collide on merge
    assert_ne!(in_a.origin(), in_b.origin());
    assert_eq!(in_a.edition(), in_b.edition());
    assert_ne!(in_a.version(), in_b.version());

    Ok(())
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn it_verifies_signatures_and_rejects_tampering() -> Result<()> {
    let repo = Entity::new()?;
    let key = signing_key(1);

    let genesis = revise(&repo, &key, &[], 0);
    let revision = revise(&repo, &key, &[&genesis], 1);
    revision.verify()?;

    // Tamper with the edition: structural rule violation
    let mut tampered = serde_json::to_value(&revision)?;
    tampered["edition"] = serde_json::json!(7);
    let tampered: Revision = serde_json::from_value(tampered)?;
    assert!(matches!(
        tampered.verify(),
        Err(DialogCorpusError::InvalidSignature(_))
    ));

    // Tamper with the tree: signature no longer covers the payload
    let mut tampered = serde_json::to_value(&revision)?;
    tampered["tree"] = serde_json::to_value(tree(9).to_vec())?;
    let tampered: Revision = serde_json::from_value(tampered)?;
    assert!(matches!(
        tampered.verify(),
        Err(DialogCorpusError::InvalidSignature(_))
    ));

    // Content addresses differ for different content, and are stable
    assert_eq!(revision.reference(), revision.clone().reference());
    assert_ne!(revision.reference(), genesis.reference());

    Ok(())
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_detects_concurrent_claims_and_supersession() -> Result<()> {
    let repo = Entity::new()?;
    let entity = Entity::new()?;
    let alice = signing_key(1);
    let bob = signing_key(2);

    let genesis = revise(&repo, &bob, &[], 0);
    let a1 = revise(&repo, &alice, &[&genesis], 1);
    let a2 = revise(&repo, &alice, &[&a1], 2);
    let b1 = revise(&repo, &bob, &[&genesis], 3);

    // Alice writes the name twice; Bob writes it once, concurrently
    let alice_first = name_claim(&entity, "Alicia", Cause::genesis());
    let alice_second = name_claim(&entity, "Alice", Cause::from(a1.version()));
    let bob_first = name_claim(&entity, "Robert", Cause::genesis());

    let mut history = MemoryHistory::default();
    history.record(&a1.version(), alice_first.clone());
    history.record(&a2.version(), alice_second.clone());
    history.record(&b1.version(), bob_first.clone());

    // Same claim: causally equal
    assert_eq!(
        causality(
            (&alice_second, &a2.version()),
            (&alice_second, &a2.version()),
            &history
        )
        .await?,
        Causality::Equal
    );

    // Same edition, different origin: concurrent by inspection (tier 0)
    assert_eq!(
        causality(
            (&alice_first, &a1.version()),
            (&bob_first, &b1.version()),
            &history
        )
        .await?,
        Causality::Concurrent
    );

    // Same origin: ordered by edition (tier 0)
    assert_eq!(
        causality(
            (&alice_second, &a2.version()),
            (&alice_first, &a1.version()),
            &history
        )
        .await?,
        Causality::Supersedes
    );

    // Different edition and origin: tier 2 traversal finds only A:1 at
    // edition 1, which does not match B:1's version — concurrent
    assert_eq!(
        causality(
            (&alice_second, &a2.version()),
            (&bob_first, &b1.version()),
            &history
        )
        .await?,
        Causality::Concurrent
    );

    // Bob pulls Alice's work and deliberately supersedes both concurrent
    // claims; his cause lists both, so tier 1 resolves in O(1)
    let b3 = revise(&repo, &bob, &[&a2, &b1], 4);
    let bob_resolution = name_claim(&entity, "Bob", Cause::new(vec![a2.version(), b1.version()]));
    history.record(&b3.version(), bob_resolution.clone());

    assert_eq!(
        causality(
            (&bob_resolution, &b3.version()),
            (&alice_second, &a2.version()),
            &history
        )
        .await?,
        Causality::Supersedes
    );
    assert_eq!(
        causality(
            (&alice_second, &a2.version()),
            (&bob_resolution, &b3.version()),
            &history
        )
        .await?,
        Causality::Superseded
    );

    Ok(())
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_traverses_multi_cause_lineages() -> Result<()> {
    let repo = Entity::new()?;
    let entity = Entity::new()?;
    let alice = signing_key(1);
    let bob = signing_key(2);
    let carol = signing_key(3);

    let genesis = revise(&repo, &alice, &[], 0);
    let a1 = revise(&repo, &alice, &[&genesis], 1);
    let b1 = revise(&repo, &bob, &[&genesis], 2);

    // Alice and Bob write concurrently; Carol resolves both; a later claim
    // builds on Carol's resolution
    let alice_claim = name_claim(&entity, "Alice", Cause::genesis());
    let bob_claim = name_claim(&entity, "Robert", Cause::genesis());

    let c2 = revise(&repo, &carol, &[&a1, &b1], 3);
    let carol_resolution = name_claim(
        &entity,
        "Carol",
        Cause::new(vec![a1.version(), b1.version()]),
    );

    let c3 = revise(&repo, &carol, &[&c2], 4);
    let carol_followup = name_claim(&entity, "Caroline", Cause::from(c2.version()));

    let mut history = MemoryHistory::default();
    history.record(&a1.version(), alice_claim.clone());
    history.record(&b1.version(), bob_claim.clone());
    history.record(&c2.version(), carol_resolution.clone());
    history.record(&c3.version(), carol_followup.clone());

    // The follow-up's history is a DAG: traversal must branch through the
    // resolution's multi-entry cause to find both concurrent ancestors
    assert_eq!(
        causality(
            (&carol_followup, &c3.version()),
            (&alice_claim, &a1.version()),
            &history
        )
        .await?,
        Causality::Supersedes
    );
    assert_eq!(
        causality(
            (&carol_followup, &c3.version()),
            (&bob_claim, &b1.version()),
            &history
        )
        .await?,
        Causality::Supersedes
    );

    // A claim from an origin outside the DAG remains concurrent
    let mallory = signing_key(4);
    let m1 = revise(&repo, &mallory, &[&genesis], 5);
    let mallory_claim = name_claim(&entity, "Mallory", Cause::genesis());
    history.record(&m1.version(), mallory_claim.clone());

    assert_eq!(
        causality(
            (&carol_followup, &c3.version()),
            (&mallory_claim, &m1.version()),
            &history
        )
        .await?,
        Causality::Concurrent
    );

    Ok(())
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_blocks_on_incomplete_replication() -> Result<()> {
    let repo = Entity::new()?;
    let entity = Entity::new()?;
    let alice = signing_key(1);
    let bob = signing_key(2);

    let genesis = revise(&repo, &alice, &[], 0);
    let a1 = revise(&repo, &alice, &[&genesis], 1);
    let a2 = revise(&repo, &alice, &[&a1], 2);
    let a3 = revise(&repo, &alice, &[&a2], 3);
    let b1 = revise(&repo, &bob, &[&genesis], 4);

    let alice_second = name_claim(&entity, "Alice", Cause::from(a1.version()));
    let alice_third = name_claim(&entity, "Ally", Cause::from(a2.version()));
    let bob_first = name_claim(&entity, "Robert", Cause::genesis());

    // The intermediate claim at A:2 has not been replicated
    let mut history = MemoryHistory::default();
    history.record(&a3.version(), alice_third.clone());
    history.record(&b1.version(), bob_first.clone());

    assert!(matches!(
        causality(
            (&alice_third, &a3.version()),
            (&bob_first, &b1.version()),
            &history
        )
        .await,
        Err(DialogCorpusError::IncompleteHistory(_))
    ));

    // Once the missing claim arrives, resolution proceeds
    history.record(&a2.version(), alice_second.clone());
    assert_eq!(
        causality(
            (&alice_third, &a3.version()),
            (&bob_first, &b1.version()),
            &history
        )
        .await?,
        Causality::Concurrent
    );

    Ok(())
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_supports_collaborators_joining() -> Result<()> {
    let bob_repo = Entity::new()?;
    let bob = signing_key(1);
    let carol = signing_key(2);

    let genesis = revise(&bob_repo, &bob, &[], 0);
    let b1 = revise(&bob_repo, &bob, &[&genesis], 1);
    let b2 = revise(&bob_repo, &bob, &[&b1], 2);

    // Carol joins with no prior history: her first commit references Bob's
    // head and lands at edition 3 = max(2, 0) + 1
    let c3 = revise(&bob_repo, &carol, &[&b2], 3);
    assert_eq!(c3.edition(), Edition::new(3));

    // Carol joins with prior history: her pre-join revisions in her own
    // repository keep their editions and origins; her first post-join
    // revision merges both heads
    let carol_repo = Entity::new()?;
    let carol_genesis = revise(&carol_repo, &carol, &[], 0);
    let c1 = revise(&carol_repo, &carol, &[&carol_genesis], 1);
    let c2 = revise(&carol_repo, &carol, &[&c1], 2);

    let merge = revise(&bob_repo, &carol, &[&b2, &c2], 4);
    assert_eq!(merge.edition(), Edition::new(3));
    assert_ne!(c2.origin(), merge.origin());

    Ok(())
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_forks_and_merges_across_repositories() -> Result<()> {
    let bob_repo = Entity::new()?;
    let alice_repo = Entity::new()?;
    let bob = signing_key(1);
    let alice = signing_key(2);

    let mut history = MemoryHistory::default();

    // Fork and Merge Illustrated: Bob commits twice, Alice forks at his
    // edition 2, both continue independently, then Alice merges Bob
    let genesis = revise(&bob_repo, &bob, &[], 0);
    let b1 = revise(&bob_repo, &bob, &[&genesis], 1);
    let b2 = revise(&bob_repo, &bob, &[&b1], 2);

    let a3 = revise(&alice_repo, &alice, &[&b2], 3);
    let a4 = revise(&alice_repo, &alice, &[&a3], 4);
    assert_eq!(a3.edition(), Edition::new(3));
    assert_eq!(a4.edition(), Edition::new(4));

    let b3 = revise(&bob_repo, &bob, &[&b2], 5);
    let b4 = revise(&bob_repo, &bob, &[&b3], 6);

    // The merge is the revision A:5: its cause references both lineages and
    // its edition is max(4, 4) + 1 = 5
    let a5 = revise(&alice_repo, &alice, &[&a4, &b4], 7);
    assert_eq!(a5.edition(), Edition::new(5));
    assert!(a5.cause().contains(&a4.version()));
    assert!(a5.cause().contains(&b4.version()));

    for revision in [&genesis, &b1, &b2, &a3, &a4, &b3, &b4, &a5] {
        revision.verify()?;
        history.record_revision(revision)?;
    }

    // The common ancestor of the two pre-merge heads is Bob's edition 2
    assert_eq!(
        common_ancestor(&a4.version(), &b4.version(), &history).await?,
        Some(b2.version())
    );

    // Every revision's record is retrievable and carries its parents
    let merged = history
        .revision_record(&a5.version())
        .await?
        .expect("the merge's record is retrievable");
    assert!(merged.parents.contains(&a4.version()));
    assert!(merged.parents.contains(&b4.version()));
    assert_eq!(merged.parents.len(), 2);
    assert_eq!(merged.branch, alice_repo);

    // Independent lineages share no history
    let stranger_repo = Entity::new()?;
    let stranger = signing_key(9);
    let s0 = revise(&stranger_repo, &stranger, &[], 0);
    history.record_revision(&s0)?;
    assert_eq!(
        common_ancestor(&a5.version(), &s0.version(), &history).await?,
        None
    );

    Ok(())
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn it_orders_versions_by_causal_depth() -> Result<()> {
    let origin_a = Origin::from([1u8; 32]);
    let origin_b = Origin::from([2u8; 32]);

    let mut versions = vec![
        Version::new(origin_b, Edition::new(300)),
        Version::new(origin_a, Edition::new(4)),
        Version::new(origin_b, Edition::new(4)),
        Version::new(origin_a, Edition::new(0)),
    ];
    versions.sort();

    assert_eq!(
        versions
            .iter()
            .map(|version| version.edition.value())
            .collect::<Vec<_>>(),
        vec![0, 4, 4, 300]
    );

    // Key encoding preserves the ordering lexicographically
    let mut encoded = versions
        .iter()
        .map(|version| version.key_bytes())
        .collect::<Vec<_>>();
    let sorted = encoded.clone();
    encoded.sort();
    assert_eq!(encoded, sorted);

    // Round trip
    for version in versions {
        assert_eq!(Version::from_key_bytes(&version.key_bytes())?, version);
    }

    Ok(())
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_records_multiple_values_per_attribute() -> Result<()> {
    let repo = Entity::new()?;
    let entity = Entity::new()?;
    let alice = signing_key(1);

    let genesis = revise(&repo, &alice, &[], 0);
    let a1 = revise(&repo, &alice, &[&genesis], 1);

    // A cardinality-many attribute written twice in one revision: both
    // claims are recorded under the same (version, entity, attribute)
    let first = name_claim(&entity, "Alice", Cause::genesis());
    let second = name_claim(&entity, "Alicia", Cause::genesis());

    let mut history = MemoryHistory::default();
    history.record(&a1.version(), first.clone());
    history.record(&a1.version(), second.clone());

    let claims = history
        .claims_at(&a1.version(), &entity, &name_attribute())
        .await?;
    assert_eq!(claims.len(), 2);

    Ok(())
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_records_history_in_the_fact_tree() -> Result<()> {
    use futures_util::stream;

    let store = Blocks::new();

    let entity = Entity::new()?;
    let the: Relation = "post/title".parse()?;
    let title = |value: &str| Fact {
        the: the.clone(),
        of: entity.clone(),
        is: Value::String(value.into()),
    };

    let first = Version::new(Origin::from([7u8; 32]), Edition::new(0));
    let second = Version::new(Origin::from([8u8; 32]), Edition::new(1));
    let third = Version::new(Origin::from([8u8; 32]), Edition::new(2));

    // Persist each version-tagged batch so the next edit can read the
    // spine back — data and history land in the same tree, so one root
    // covers both.
    let mut tree = Corpus::empty_in(test_subject());
    let apply = async |tree: &mut Corpus,
                       store: &Blocks,
                       version: Version,
                       instruction: Instruction|
           -> Result<()> {
        let mut delta = ArchiveDelta::zero();
        tree.apply_versioned(
            store,
            &mut delta,
            Some(version),
            stream::iter(vec![instruction]),
        )
        .await?;
        delta.flush_into(store);
        Ok(())
    };

    apply(
        &mut tree,
        &store,
        first,
        Instruction::Assert(title("Hej"), crate::Cardinality::Many),
    )
    .await?;
    apply(
        &mut tree,
        &store,
        second,
        Instruction::Assert(title("Hi"), crate::Cardinality::One),
    )
    .await?;

    // The replacement's record supersedes the first claim, detectable via
    // the tiered conflict detection over the same tree
    let history = TreeHistory::new(tree.clone(), store.clone());
    let records = history
        .select(HistorySelector::All)
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(records.len(), 2);
    let (first_version, hej) = &records[0];
    let (second_version, hi) = &records[1];
    assert_eq!(*first_version, first);
    assert_eq!(*second_version, second);
    assert!(hej.claim().cause.is_genesis());
    assert!(hi.claim().cause.contains(&first));
    assert_eq!(
        causality((hi.claim(), &second), (hej.claim(), &first), &history).await?,
        Causality::Supersedes
    );

    // Retraction records the assertion it withdraws, and the data region
    // reflects the retraction while the history region keeps all records
    apply(&mut tree, &store, third, Instruction::Retract(title("Hi"))).await?;
    let history = TreeHistory::new(tree.clone(), store.clone());
    let records = history
        .select(HistorySelector::All)
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(records.len(), 3);
    let (_, retraction) = &records[2];
    assert!(!retraction.is_assertion());
    assert!(retraction.claim().cause.contains(&second));
    assert!(
        tree.select_data(store.clone(), &entity, &the)
            .await?
            .is_empty()
    );

    Ok(())
}

/// A succession elects among the cell's stored claims in the write that
/// lands its value: the elected claim is retracted, the new claim's
/// record cites its versions, and every other claim stays. Writing a
/// value the cell holds records nothing.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_succeeds_the_claim_the_succession_elects() -> Result<()> {
    use crate::Cardinality;
    use futures_util::stream;

    let store = Blocks::new();
    let entity = Entity::new()?;
    let the: Relation = "org/salary".parse()?;
    let salary = |value: u32| Fact {
        the: the.clone(),
        of: entity.clone(),
        is: Value::UnsignedInt(value.into()),
    };
    let first = Version::new(Origin::from([7u8; 32]), Edition::new(0));
    let second = Version::new(Origin::from([7u8; 32]), Edition::new(1));
    let third = Version::new(Origin::from([7u8; 32]), Edition::new(2));
    let fourth = Version::new(Origin::from([7u8; 32]), Edition::new(3));
    let fifth = Version::new(Origin::from([7u8; 32]), Edition::new(4));

    let mut tree = Corpus::empty_in(test_subject());
    let apply = async |tree: &mut Corpus,
                       store: &Blocks,
                       version: Version,
                       instruction: Instruction|
           -> Result<bool> {
        let mut delta = ArchiveDelta::zero();
        let changed = tree
            .apply_versioned(
                store,
                &mut delta,
                Some(version),
                stream::iter(vec![instruction]),
            )
            .await?;
        delta.flush_into(store);
        Ok(changed)
    };
    let held = async |tree: &Corpus, store: &Blocks| -> Result<Vec<u128>> {
        let selector = crate::Selector::new().of(entity.clone()).the(the.clone());
        let rows: Vec<Fact> = tree
            .clone()
            .scan_owned(store.clone(), SpillCache::with_budget(0), selector)
            .try_collect()
            .await?;
        let mut values: Vec<u128> = rows
            .into_iter()
            .filter_map(|fact| match fact.is {
                Value::UnsignedInt(value) => Some(value),
                _ => None,
            })
            .collect();
        values.sort();
        Ok(values)
    };

    apply(
        &mut tree,
        &store,
        first,
        Instruction::Assert(salary(100), crate::Cardinality::Many),
    )
    .await?;
    apply(
        &mut tree,
        &store,
        second,
        Instruction::Assert(salary(200), crate::Cardinality::Many),
    )
    .await?;

    // One elects 200, the newest, and 150 succeeds it; 100 stays.
    assert!(
        apply(
            &mut tree,
            &store,
            third,
            Instruction::Assert(salary(150), Cardinality::One)
        )
        .await?
    );
    assert_eq!(held(&tree, &store).await?, vec![100, 150]);
    let history = TreeHistory::new(tree.clone(), store.clone());
    let records = history
        .select(HistorySelector::All)
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(records.len(), 3);
    let (version, record) = &records[2];
    assert_eq!(*version, third);
    assert!(record.is_assertion());
    assert!(record.claim().cause.contains(&second));
    assert!(!record.claim().cause.contains(&first));

    // The value stands already: nothing changes, nothing is recorded.
    assert!(
        !apply(
            &mut tree,
            &store,
            fourth,
            Instruction::Assert(salary(150), Cardinality::One)
        )
        .await?
    );
    assert_eq!(held(&tree, &store).await?, vec![100, 150]);

    // One elects the newest, 150, and 300 succeeds it; 100 stays.
    apply(
        &mut tree,
        &store,
        fifth,
        Instruction::Assert(salary(300), Cardinality::One),
    )
    .await?;
    assert_eq!(held(&tree, &store).await?, vec![100, 300]);
    let history = TreeHistory::new(tree.clone(), store.clone());
    let records = history
        .select(HistorySelector::All)
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(records.len(), 4);
    assert!(records[3].1.claim().cause.contains(&third));

    Ok(())
}

/// `select(version)` returns exactly the records one revision wrote, and
/// `select(All)` the whole region — the same records `records()` collects.
///
/// The three versions here deliberately span TWO origins: the history key
/// is origin-major, so a version scan must not spill into the neighbouring
/// writer's span, and the two editions under origin 8 must not collapse
/// into one another.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_selects_the_records_of_one_revision() -> Result<()> {
    use futures_util::stream;

    let store = Blocks::new();

    let entity = Entity::new()?;
    let the: Relation = "post/title".parse()?;
    let title = |value: &str| Fact {
        the: the.clone(),
        of: entity.clone(),
        is: Value::String(value.into()),
    };

    let first = Version::new(Origin::from([7u8; 32]), Edition::new(0));
    let second = Version::new(Origin::from([8u8; 32]), Edition::new(1));
    let third = Version::new(Origin::from([8u8; 32]), Edition::new(2));

    let mut tree = Corpus::empty_in(test_subject());
    let apply = async |tree: &mut Corpus,
                       store: &Blocks,
                       version: Version,
                       instructions: Vec<Instruction>|
           -> Result<()> {
        let mut delta = ArchiveDelta::zero();
        tree.apply_versioned(store, &mut delta, Some(version), stream::iter(instructions))
            .await?;
        delta.flush_into(store);
        Ok(())
    };

    // The middle revision writes TWO claims, so the scan has to return a
    // set rather than a single record.
    let other: Relation = "post/slug".parse()?;
    apply(
        &mut tree,
        &store,
        first,
        vec![Instruction::Assert(title("Hej"), crate::Cardinality::Many)],
    )
    .await?;
    apply(
        &mut tree,
        &store,
        second,
        vec![
            Instruction::Assert(title("Hi"), crate::Cardinality::One),
            Instruction::Assert(
                Fact {
                    the: other.clone(),
                    of: entity.clone(),
                    is: Value::String("hi".into()),
                },
                crate::Cardinality::Many,
            ),
        ],
    )
    .await?;
    apply(
        &mut tree,
        &store,
        third,
        vec![Instruction::Retract(title("Hi"))],
    )
    .await?;

    let history = TreeHistory::new(tree.clone(), store.clone());

    // The lone claim of the first revision, in the neighbouring origin.
    let at_first: Vec<_> = history.select(first).try_collect().await?;
    assert_eq!(at_first.len(), 1);
    assert_eq!(at_first[0].0, first);
    assert!(at_first[0].1.is_assertion());
    assert_eq!(at_first[0].1.claim().is, Value::String("Hej".into()));

    // Both claims of the second, and neither of its origin-mate's.
    let at_second: Vec<_> = history.select(second).try_collect().await?;
    assert_eq!(at_second.len(), 2);
    assert!(at_second.iter().all(|(version, _)| *version == second));
    let mut attributes: Vec<_> = at_second
        .iter()
        .map(|(_, record)| record.claim().the.as_str().to_string())
        .collect();
    attributes.sort();
    assert_eq!(attributes, vec!["post/slug", "post/title"]);

    // The retraction alone, adjacent in the same origin to the above.
    let at_third: Vec<_> = history.select(third).try_collect().await?;
    assert_eq!(at_third.len(), 1);
    assert!(!at_third[0].1.is_assertion());
    assert!(at_third[0].1.claim().cause.contains(&second));

    // A revision that wrote nothing selects nothing, rather than
    // spilling into an adjacent version's span.
    let absent = Version::new(Origin::from([8u8; 32]), Edition::new(3));
    let at_absent: Vec<_> = history.select(absent).try_collect().await?;
    assert!(at_absent.is_empty());

    // `All` is the whole region: every revision's records together.
    let all: Vec<_> = history
        .select(HistorySelector::All)
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(all.len(), 4);
    #[allow(deprecated)]
    let collected = history
        .select(HistorySelector::All)
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(all, collected);

    Ok(())
}

/// A value large enough to spill out of its key still reconstructs through
/// a version scan: the record's value lives in an archive block, and
/// `select` must fetch it rather than hand back a truncated claim.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_selects_records_whose_values_spilled() -> Result<()> {
    use futures_util::stream;

    let store = Blocks::new();

    let entity = Entity::new()?;
    let the: Relation = "post/body".parse()?;
    // Well above any inline threshold, so the value lands in its own block.
    let body = "x".repeat(4096);
    let version = Version::new(Origin::from([9u8; 32]), Edition::new(0));

    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    tree.apply_versioned(
        &store,
        &mut delta,
        Some(version),
        stream::iter(vec![Instruction::Assert(
            Fact {
                the: the.clone(),
                of: entity.clone(),
                is: Value::String(body.clone()),
            },
            crate::Cardinality::Many,
        )]),
    )
    .await?;
    delta.flush_into(&store);

    let history = TreeHistory::new(tree.clone(), store.clone());
    let records: Vec<_> = history.select(version).try_collect().await?;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1.claim().is, Value::String(body));

    Ok(())
}

/// A revision's records fetch their spilled values together, not one
/// record at a time. Over a hydrating store every spilled value is its own
/// round trip, and the history region is exactly what a freshly joined
/// device does not hold locally, so a version scan that awaited each
/// record's block in turn read an account's install provenance one round
/// trip per claim, in sequence, on every sign-in. The records still come
/// out whole and in key order.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_fetches_spilled_history_values_concurrently() -> Result<()> {
    use dialog_capability::Provider;
    use dialog_common::{Blake3Hash, Buffer};
    use dialog_effects::archive::{self, ArchiveError};
    use dialog_effects::blob;
    use futures_util::stream;
    use std::future::poll_fn;
    use std::sync::Arc;
    use std::task::Poll;

    /// Counts reads in flight; every read parks once so concurrently
    /// polled reads overlap.
    #[derive(Clone)]
    struct Gauge {
        inner: Blocks,
        in_flight: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
    }

    impl Gauge {
        async fn read(&self, hash: &Blake3Hash) -> Option<Buffer> {
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(now, Ordering::SeqCst);
            let mut yielded = false;
            poll_fn(|context| {
                if yielded {
                    Poll::Ready(())
                } else {
                    yielded = true;
                    context.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
            let value = self.inner.get(hash);
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            value
        }
    }

    /// Holds nothing, so every node read is a gauged read.
    impl dialog_common::Holds for Gauge {
        fn held(&self, _key: &str) -> Option<dialog_common::Held> {
            None
        }

        fn hold(&self, _key: String, _handle: dialog_common::Held) {}
    }

    #[dialog_capability::provider]
    impl Provider<archive::Load> for Gauge {
        async fn execute(&self, load: archive::Load) -> Result<Option<Buffer>, ArchiveError> {
            Ok(self.read(&load.digest).await)
        }
    }

    dialog_search_tree::reads_nodes_through_blocks!(Gauge);

    #[dialog_capability::provider]
    impl Provider<blob::Load> for Gauge {
        async fn execute(&self, load: blob::Load) -> Result<Option<Buffer>, ArchiveError> {
            Ok(self.read(&load.digest).await)
        }
    }

    let store = Gauge {
        inner: Blocks::new(),
        in_flight: Arc::new(AtomicUsize::new(0)),
        peak: Arc::new(AtomicUsize::new(0)),
    };
    let the: Relation = "post/body".parse()?;
    let version = Version::new(Origin::from([9u8; 32]), Edition::new(0));
    // Well above any inline threshold, so every value lands in its own
    // block; distinct per claim so each is its own fetch.
    let bodies: Vec<String> = (0..24)
        .map(|index| format!("{index}:").repeat(2048))
        .collect();
    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    let mut claims = Vec::new();
    for body in &bodies {
        claims.push(Instruction::Assert(
            Fact {
                the: the.clone(),
                of: Entity::new()?,
                is: Value::String(body.clone()),
            },
            crate::Cardinality::Many,
        ));
    }
    tree.apply_versioned(&store, &mut delta, Some(version), stream::iter(claims))
        .await?;
    delta.flush_into(&store.inner);

    // A cold reader: no node or spill cache holds anything yet, so every
    // spilled block reads from the store.
    let history = TreeHistory::new(
        Corpus::at(test_subject(), tree.root().clone()),
        store.clone(),
    );
    store.peak.store(0, Ordering::SeqCst);
    let records: Vec<_> = history.select(version).try_collect().await?;
    assert_eq!(records.len(), bodies.len());
    let mut read: Vec<String> = records
        .iter()
        .map(|(_, record)| match &record.claim().is {
            Value::String(body) => body.clone(),
            other => panic!("a spilled string came back as {other:?}"),
        })
        .collect();
    read.sort();
    let mut expected = bodies.clone();
    expected.sort();
    assert_eq!(read, expected, "every spilled value comes out whole");
    let keys: Vec<_> = records.iter().map(|(version, _)| *version).collect();
    assert!(
        keys.windows(2).all(|pair| pair[0] == pair[1]),
        "one revision's records carry its version"
    );

    let peak = store.peak.load(Ordering::SeqCst);
    assert!(
        peak > 1,
        "a version scan must fetch its records' spilled blocks together, \
         but only {peak} read was ever in flight: one round trip per record"
    );
    Ok(())
}

/// A [`History`] wrapper counting revision record reads, to assert the
/// skip links actually shrink traversals rather than merely not breaking
/// them.
struct CountingHistory<'a> {
    inner: &'a MemoryHistory,
    reads: AtomicUsize,
}

impl<'a> CountingHistory<'a> {
    fn new(inner: &'a MemoryHistory) -> Self {
        Self {
            inner,
            reads: AtomicUsize::new(0),
        }
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

impl History for CountingHistory<'_> {
    async fn claims_at(
        &self,
        version: &Version,
        of: &Entity,
        the: &Relation,
    ) -> Result<Vec<Claim>, DialogCorpusError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.claims_at(version, of, the).await
    }

    async fn revision_record(
        &self,
        version: &Version,
    ) -> Result<Option<RevisionRecord>, DialogCorpusError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.revision_record(version).await
    }
}

/// Skip links let `common_ancestor` leap over long linear runs: a head far
/// ahead of the other descends to the other's causal depth in
/// logarithmically many reads, and the result is exactly what the stepwise
/// walk would find.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_finds_ancestors_in_logarithmic_reads_via_skip_links() -> Result<()> {
    let repo = Entity::new()?;
    let alice = signing_key(1);
    let bob = signing_key(2);

    // A long linear run by Alice, each revision recording the skip table
    // lifted from its parent's.
    let mut history = MemoryHistory::default();
    let mut chain = vec![revise(&repo, &alice, &[], 0)];
    history.record_revision(&chain[0])?;
    for _ in 1..=128 {
        let parent = chain.last().expect("chain is nonempty");
        let skips = extend_skips(&history, &parent.version()).await?;
        let next = revise(&repo, &alice, &[parent], 1);
        history.record_revision(&next)?;
        history.record_skips(&next.version(), skips);
        chain.push(next);
    }

    // Bob forked early and made one commit of his own.
    let fork = revise(&repo, &bob, &[&chain[5]], 2);
    history.record_revision(&fork)?;

    let counting = CountingHistory::new(&history);
    let ancestor = common_ancestor(
        &chain.last().expect("chain is nonempty").version(),
        &fork.version(),
        &counting,
    )
    .await?;
    assert_eq!(
        ancestor,
        Some(chain[5].version()),
        "the accelerated traversal finds the exact fork point"
    );
    assert!(
        counting.reads() < 30,
        "the 123-revision gap should be leapt, not walked: {} reads",
        counting.reads()
    );

    Ok(())
}

/// A leap must never cross a merge: ancestry entering the run through a
/// merge's second parent stays reachable, because merges record no skip
/// table and the chains recorded after one never lift across it.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_never_leaps_over_a_merge() -> Result<()> {
    let repo = Entity::new()?;
    let alice = signing_key(1);
    let bob = signing_key(2);

    let mut history = MemoryHistory::default();
    let extend = async |history: &mut MemoryHistory,
                        parents: &[&Revision],
                        key: &SigningKey|
           -> Result<Revision> {
        let skips = match parents {
            [parent] => extend_skips(&*history, &parent.version()).await?,
            _ => Vec::new(),
        };
        let next = revise(&repo, key, parents, 3);
        history.record_revision(&next)?;
        history.record_skips(&next.version(), skips);
        Ok(next)
    };

    // Alice's chain, with a dormant branch by Bob hanging off revision 2;
    // the dormant work merges back in at revision 10, and the chain runs
    // long past the merge.
    let mut chain = vec![revise(&repo, &alice, &[], 0)];
    history.record_revision(&chain[0])?;
    for _ in 1..=10 {
        let next = extend(&mut history, &[chain.last().expect("nonempty")], &alice).await?;
        chain.push(next);
    }
    let dormant = extend(&mut history, &[&chain[2]], &bob).await?;
    let merge = extend(
        &mut history,
        &[chain.last().expect("nonempty"), &dormant],
        &alice,
    )
    .await?;
    chain.push(merge);
    for _ in 0..40 {
        let next = extend(&mut history, &[chain.last().expect("nonempty")], &alice).await?;
        chain.push(next);
    }

    // Bob continues the dormant line without ever seeing the merge. The
    // only meeting point is his dormant revision, reachable from Alice's
    // head solely through the merge's second parent.
    let bob_head = extend(&mut history, &[&dormant], &bob).await?;

    let ancestor = common_ancestor(
        &chain.last().expect("nonempty").version(),
        &bob_head.version(),
        &history,
    )
    .await?;
    assert_eq!(
        ancestor,
        Some(dormant.version()),
        "ancestry through the merge's second parent must not be leapt over"
    );

    Ok(())
}

/// A batch that asserts and retracts the same fact leaves one history
/// record — the retraction, degenerated to a genesis retraction since a
/// record must not claim itself as its cause — and no data.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_collapses_a_same_batch_assert_and_retract() -> Result<()> {
    use futures_util::stream;

    let store = Blocks::new();

    let entity = Entity::new()?;
    let the: Relation = "post/title".parse()?;
    let title = Fact {
        the: the.clone(),
        of: entity.clone(),
        is: Value::String("Hej".into()),
    };
    let version = Version::new(Origin::from([7u8; 32]), Edition::new(0));

    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    let changed = tree
        .apply_versioned(
            &store,
            &mut delta,
            Some(version),
            stream::iter(vec![
                Instruction::Assert(title.clone(), crate::Cardinality::Many),
                Instruction::Retract(title),
            ]),
        )
        .await?;
    assert!(changed);
    delta.flush_into(&store);

    let history = TreeHistory::new(tree.clone(), store.clone());
    let records = history
        .select(HistorySelector::All)
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(records.len(), 1, "the retraction overwrites the assertion");
    let (recorded_version, record) = &records[0];
    assert_eq!(*recorded_version, version);
    assert!(!record.is_assertion());
    assert!(
        record.claim().cause.is_genesis(),
        "a record must not claim its own version as its cause"
    );
    assert!(
        tree.select_data(store.clone(), &entity, &the)
            .await?
            .is_empty()
    );

    Ok(())
}

/// A batch that RETRACTS a standing fact and re-asserts it keeps the
/// fact, and the record cites what it overrode.
///
/// The sibling above pins the other order, where the fact ends absent
/// and the pair cancels. This order is what an update looks like —
/// withdraw the old set, assert the new one, in a single atomic commit —
/// and the overlap between the two sets lands here. If the erase won,
/// an unchanged fact would vanish from an update that should have left
/// it alone.
#[dialog_common::test]
async fn it_keeps_a_fact_retracted_and_re_asserted_in_one_batch() -> Result<()> {
    use futures_util::stream;

    let store = Blocks::new();

    let entity = Entity::new()?;
    let the: Relation = "post/title".parse()?;
    let title = Fact {
        the: the.clone(),
        of: entity.clone(),
        is: Value::String("Hej".into()),
    };
    let first = Version::new(Origin::from([7u8; 32]), Edition::new(0));
    let second = Version::new(Origin::from([7u8; 32]), Edition::new(1));

    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();

    // Establish the fact, so the retraction below has something standing
    // to withdraw — a retract of an absent fact is a no-op and would
    // prove nothing.
    tree.apply_versioned(
        &store,
        &mut delta,
        Some(first),
        stream::iter(vec![Instruction::Assert(
            title.clone(),
            crate::Cardinality::Many,
        )]),
    )
    .await?;
    delta.flush_into(&store);

    // The update: withdraw it, then assert it again, one batch.
    let changed = tree
        .apply_versioned(
            &store,
            &mut delta,
            Some(second),
            stream::iter(vec![
                Instruction::Retract(title.clone()),
                Instruction::Assert(title.clone(), crate::Cardinality::Many),
            ]),
        )
        .await?;
    assert!(changed);
    delta.flush_into(&store);

    assert!(
        !tree
            .select_data(store.clone(), &entity, &the)
            .await?
            .is_empty(),
        "the fact survives: the re-assert follows the erase"
    );

    let history = TreeHistory::new(tree.clone(), store.clone());
    let records: Vec<_> = history.select(second).try_collect().await?;
    let (_, folded) = records.first().expect("the update recorded a version");
    assert!(
        folded.is_assertion(),
        "the later polarity wins, so the update reads as an assertion"
    );
    assert!(
        folded.claim().cause.versions().contains(&first),
        "the re-assert cites the version it overrode: {:?}",
        folded.claim().cause
    );

    Ok(())
}

/// A claim on a value that spilled out of its key (larger than the inline
/// threshold) must still read back through the history API: the raw bytes
/// live in the archive under the key's 32-byte reference, and the reader
/// resolves them. Tier-2 conflict detection walks supersedes chains
/// through `claims_at`, so an unresolvable spilled claim broke causality
/// for any chain passing through a large value.
#[dialog_common::test]
async fn it_reads_spilled_claim_values_back_through_history() -> Result<()> {
    use futures_util::stream;

    let store = Blocks::new();

    let inline_n = dialog_search_tree::Manifest::default().inline_n as usize;
    let big = Value::String("z".repeat(inline_n + 1));
    let entity = Entity::new()?;
    let the: Relation = "doc/body".parse()?;
    let doc = |value: Value| Fact {
        the: the.clone(),
        of: entity.clone(),
        is: value,
    };
    let first = Version::new(Origin::from([7u8; 32]), Edition::new(0));
    let second = Version::new(Origin::from([7u8; 32]), Edition::new(1));

    let mut tree = Corpus::empty_in(test_subject());
    for (version, instruction) in [
        (
            first,
            Instruction::Assert(doc(big.clone()), crate::Cardinality::Many),
        ),
        (
            second,
            Instruction::Assert(doc(Value::String("v2".into())), crate::Cardinality::One),
        ),
    ] {
        let mut delta = ArchiveDelta::zero();
        tree.apply_versioned(
            &store,
            &mut delta,
            Some(version),
            stream::iter(vec![instruction]),
        )
        .await?;
        delta.flush_into(&store);
    }

    let history = TreeHistory::new(tree.clone(), store.clone());
    let claims = history.claims_at(&first, &entity, &the).await?;
    assert_eq!(claims.len(), 1, "the spilled claim reads back");
    assert_eq!(claims[0].is, big, "with its full value resolved");

    let records = history
        .select(HistorySelector::All)
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(records.len(), 2, "the whole log lists, spilled or not");
    Ok(())
}

/// Retracting a fact that was never asserted is a no-op, exactly as the
/// spec states: no index change, no history record, and `changed` stays
/// false so no revision is minted. An idempotent "delete if present"
/// issued twice must not grow the log or advance the edition.
#[dialog_common::test]
async fn it_ignores_a_retraction_of_a_nonexistent_fact() -> Result<()> {
    use futures_util::stream;

    let store = Blocks::new();

    let entity = Entity::new()?;
    let the: Relation = "post/title".parse()?;
    let title = Fact {
        the: the.clone(),
        of: entity.clone(),
        is: Value::String("Hej".into()),
    };
    let version = Version::new(Origin::from([7u8; 32]), Edition::new(0));

    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    let changed = tree
        .apply_versioned(
            &store,
            &mut delta,
            Some(version),
            stream::iter(vec![Instruction::Retract(title)]),
        )
        .await?;
    assert!(!changed, "retracting a nonexistent fact changes nothing");
    // The batch still persists the (untouched, empty) tree, which lands on
    // its canonical persisted form: the derived empty root for the format.
    assert_eq!(
        *tree.root(),
        Corpus::empty_root(&dialog_search_tree::Manifest::default())?,
        "the tree is still the empty tree"
    );
    delta.flush_into(&store);

    let history = TreeHistory::new(tree.clone(), store.clone());
    assert!(
        history
            .select(HistorySelector::All)
            .try_collect::<Vec<_>>()
            .await?
            .is_empty(),
        "no record is minted for a withdrawal that never happened"
    );
    Ok(())
}

/// Two instructions on the same (entity, attribute, value) in one batch
/// land at ONE history key; last-write-wins there silently dropped the
/// earlier record's lineage. A retract-then-re-assert of one value lost
/// the retract's cause from the log while its coverage mirror survived,
/// so the screened merge path (which fires R3 from history records) never
/// retired a stale peer's copy while the graft path (which fires from
/// coverage) did — path-dependent merge outcomes. The fold keeps the
/// later polarity and unions the causes: a re-assert citing what it
/// overrode, with log and mirror agreeing.
#[dialog_common::test]
async fn it_folds_same_batch_records_at_one_history_key() -> Result<()> {
    use futures_util::{StreamExt as _, stream};

    use crate::State;
    use crate::merge::coverage_scope;

    let store = Blocks::new();

    let entity = Entity::new()?;
    let the: Relation = "post/title".parse()?;
    let title = Fact {
        the: the.clone(),
        of: entity.clone(),
        is: Value::String("Hej".into()),
    };
    let old = Version::new(Origin::from([7u8; 32]), Edition::new(0));
    let new = Version::new(Origin::from([7u8; 32]), Edition::new(1));

    let mut tree = Corpus::empty_in(test_subject());
    for (version, instructions) in [
        (
            old,
            vec![Instruction::Assert(title.clone(), crate::Cardinality::Many)],
        ),
        (
            new,
            vec![
                Instruction::Retract(title.clone()),
                Instruction::Assert(title.clone(), crate::Cardinality::Many),
            ],
        ),
    ] {
        let mut delta = ArchiveDelta::zero();
        tree.apply_versioned(
            &store,
            &mut delta,
            Some(version),
            stream::iter(instructions),
        )
        .await?;
        delta.flush_into(&store);
    }

    // The fact stands, re-asserted under the new version.
    let data = tree.select_data(store.clone(), &entity, &the).await?;
    assert_eq!(data.len(), 1);
    assert_eq!(data[0].version, Some(new));

    // The log holds ONE record at the new version for this claim: an
    // assertion citing the version it overrode — not a genesis assert
    // that forgot the retract's cause.
    let history = TreeHistory::new(tree.clone(), store.clone());
    let records = history
        .select(HistorySelector::All)
        .try_collect::<Vec<_>>()
        .await?;
    let at_new: Vec<_> = records
        .iter()
        .filter(|(version, _)| *version == new)
        .collect();
    assert_eq!(at_new.len(), 1, "one folded record for the batch");
    let (_, record) = at_new[0];
    assert!(record.is_assertion(), "the later polarity stands");
    assert_eq!(
        record.claim().cause.versions(),
        &[old],
        "the fold keeps the withdrawn version as the cause"
    );

    // The coverage mirror agrees with the folded log record.
    let storage = store.clone();
    let scope = coverage_scope();
    let entries: Vec<_> = tree
        .stream_range(scope[0].clone(), &storage)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(entries.len(), 1, "one covering write, one mirror entry");
    let State::Added(mirror) = &entries[0].value else {
        panic!("coverage entries are plain adds");
    };
    assert_eq!(mirror.supersedes, vec![old]);
    assert_eq!(mirror.version, Some(new));
    assert!(!mirror.retraction, "the mirror carries the folded polarity");

    Ok(())
}

/// Spec D3 on identical values: a retraction covers every claim of the
/// fact its author observed. Same-value claims from different writers
/// share one `(entity, attribute, value)` key, so the standing datum
/// collapses their versions (`Datum::collapsed`) instead of overwriting
/// — an overwrite left the earlier claim uncovered by the retract
/// record, and the orphaned claim could resurrect the fact through a
/// later merge (the four-writer D3 scenario with Mallory asserting the
/// identical value).
#[dialog_common::test]
async fn it_covers_every_observed_claim_of_a_retracted_value() -> Result<()> {
    use futures_util::stream;

    let store = Blocks::new();

    let entity = Entity::new()?;
    let the: Relation = "task/label".parse()?;
    let urgent = Fact {
        the: the.clone(),
        of: entity.clone(),
        is: Value::String("urgent".into()),
    };
    // Two writers assert the IDENTICAL value; both claims are observed
    // here (both records enter the log), but the fact's index keys are
    // value-addressed, so the standing datum keeps only the later
    // version.
    let bob = Version::new(Origin::from([1u8; 32]), Edition::new(0));
    let mallory = Version::new(Origin::from([2u8; 32]), Edition::new(1));
    let retractor = Version::new(Origin::from([3u8; 32]), Edition::new(2));

    let mut tree = Corpus::empty_in(test_subject());
    for (version, instruction) in [
        (
            bob,
            Instruction::Assert(urgent.clone(), crate::Cardinality::Many),
        ),
        (
            mallory,
            Instruction::Assert(urgent.clone(), crate::Cardinality::Many),
        ),
        (retractor, Instruction::Retract(urgent.clone())),
    ] {
        let mut delta = ArchiveDelta::zero();
        tree.apply_versioned(
            &store,
            &mut delta,
            Some(version),
            stream::iter(vec![instruction]),
        )
        .await?;
        delta.flush_into(&store);
    }

    let history = TreeHistory::new(tree.clone(), store.clone());
    let retract = history
        .select(retractor)
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .find_map(|(_, record)| (!record.is_assertion()).then_some(record))
        .expect("the retraction is recorded");
    let mut covered = retract.claim().cause.versions().to_vec();
    covered.sort();
    assert_eq!(
        covered,
        vec![bob, mallory],
        "a retraction covers every observed claim of the value, not just \
         the one the standing datum remembered"
    );
    Ok(())
}

/// Reconcile overlap, case B: two replicas concurrently assert the
/// IDENTICAL value under different versions, then exchange full-state
/// differentials (the empty-sync-base pull shape). The tree is
/// policy-agnostic here — the value type owns the merge
/// (`Value::prevails_over`/`Value::fuse` on `State<Datum>`) — and the
/// datum's policy is a canonical union: whichever direction integrates
/// first, the contested slot must end up carrying BOTH claim versions
/// in `absorb_versions` canonical form, and the two replicas must land
/// on byte-identical roots. An overwrite would pass mere convergence
/// checks (both sides agree on the winner) while orphaning the loser's
/// claim — this pins the union itself.
#[dialog_common::test]
async fn it_unions_contended_claim_versions_in_either_direction() -> Result<()> {
    use dialog_search_tree::TreeDifference;
    use futures_util::{StreamExt as _, stream};

    let store = Blocks::new();

    let entity = Entity::new()?;
    let the: Relation = "task/label".parse()?;
    let urgent = Fact {
        the: the.clone(),
        of: entity.clone(),
        is: Value::String("urgent".into()),
    };

    let bob = Version::new(Origin::from([1u8; 32]), Edition::new(0));
    let mallory = Version::new(Origin::from([2u8; 32]), Edition::new(1));

    // Both replicas write into one content-addressed store: blocks are
    // keyed by hash, so sharing a backend changes nothing about what
    // either tree can see and spares the test a block-transfer step.
    let mut replicas = Vec::new();
    for version in [bob, mallory] {
        let mut tree = Corpus::empty_in(test_subject());
        let mut delta = ArchiveDelta::zero();
        tree.apply_versioned(
            &store,
            &mut delta,
            Some(version),
            stream::iter(vec![Instruction::Assert(
                urgent.clone(),
                crate::Cardinality::Many,
            )]),
        )
        .await?;
        delta.flush_into(&store);
        replicas.push(tree);
    }
    let mut b = replicas.pop().expect("two replicas were built");
    let mut a = replicas.pop().expect("two replicas were built");

    let storage = store.clone();
    let empty = Corpus::empty_in(test_subject());

    // Each side's full state as a change stream, the shape a pull ships
    // when the sync base is empty: bare adds, no removes, so the
    // receiver's copy contests the incoming one instead of being
    // deleted out from under it.
    let mut shipped = Vec::new();
    for tree in [&a, &b] {
        let difference = TreeDifference::compute(&empty, tree, &storage, &storage).await?;
        let changes = difference
            .changes()
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        shipped.push(changes);
    }
    let from_b = shipped.pop().expect("two differentials were computed");
    let from_a = shipped.pop().expect("two differentials were computed");

    let mut delta = ArchiveDelta::zero();
    a = a
        .edit()
        .integrate(stream::iter(from_b.into_iter().map(Ok)), &storage)
        .await?
        .persist(delta.nodes())?;
    b = b
        .edit()
        .integrate(stream::iter(from_a.into_iter().map(Ok)), &storage)
        .await?
        .persist(delta.nodes())?;
    delta.flush_into(&store);

    assert_eq!(
        canonical(&a, &storage).await?,
        canonical(&b, &storage).await?,
        "opposite integration directions must land on byte-identical canonical roots"
    );

    let data = a.select_data(store.clone(), &entity, &the).await?;
    assert_eq!(data.len(), 1, "one value, one standing entry");
    let mut versions: Vec<Version> = data[0].versions().copied().collect();
    versions.sort();
    assert_eq!(
        versions,
        vec![bob, mallory],
        "the contested slot unions both claim versions instead of \
         orphaning the loser's"
    );
    assert_eq!(
        data[0].version,
        Some(bob),
        "canonical form: the smallest version is primary, the rest \
         collapsed"
    );
    assert_eq!(data[0].collapsed, vec![mallory]);
    Ok(())
}

/// A replacement over a cardinality-many anomaly — several values standing
/// at one (entity, attribute), one of them already the replacement's value
/// — supersedes exactly the different-valued claims: they are removed and
/// listed as the record's cause, while the same-valued claim survives at
/// its original version.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_supersedes_only_different_values_when_replacing_many() -> Result<()> {
    use futures_util::stream;

    let store = Blocks::new();

    let entity = Entity::new()?;
    let the: Relation = "post/title".parse()?;
    let title = |value: &str| Fact {
        the: the.clone(),
        of: entity.clone(),
        is: Value::String(value.into()),
    };

    let first = Version::new(Origin::from([7u8; 32]), Edition::new(0));
    let second = Version::new(Origin::from([7u8; 32]), Edition::new(1));
    let third = Version::new(Origin::from([7u8; 32]), Edition::new(2));

    let mut tree = Corpus::empty_in(test_subject());
    let apply = async |tree: &mut Corpus,
                       store: &Blocks,
                       version: Version,
                       instruction: Instruction|
           -> Result<bool> {
        let mut delta = ArchiveDelta::zero();
        let changed = tree
            .apply_versioned(
                store,
                &mut delta,
                Some(version),
                stream::iter(vec![instruction]),
            )
            .await?;
        delta.flush_into(store);
        Ok(changed)
    };

    // Two values stand at the same (entity, attribute) — assertions are
    // additive, so this is the cardinality-many shape.
    apply(
        &mut tree,
        &store,
        first,
        Instruction::Assert(title("Hej"), crate::Cardinality::Many),
    )
    .await?;
    apply(
        &mut tree,
        &store,
        second,
        Instruction::Assert(title("Hi"), crate::Cardinality::Many),
    )
    .await?;

    // A `last` write succeeds the one claim a `last` read returns, the
    // newer: that claim is superseded, the other stays beside the
    // written value.
    let changed = apply(
        &mut tree,
        &store,
        third,
        Instruction::Assert(title("Hello"), crate::Cardinality::One),
    )
    .await?;
    assert!(changed, "succeeding a standing value is a change");

    let mut data = tree.select_data(store.clone(), &entity, &the).await?;
    data.sort_by_key(|datum| datum.version.map(|version| version.edition));
    assert_eq!(data.len(), 2);
    assert_eq!(
        data[0].version,
        Some(first),
        "the older claim keeps its original version"
    );
    assert_eq!(data[1].version, Some(third));

    let history = TreeHistory::new(tree.clone(), store.clone());
    let records = history
        .select(HistorySelector::All)
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(records.len(), 3);
    let (_, replacement) = &records[2];
    assert!(replacement.claim().cause.contains(&second));
    assert!(
        !replacement.claim().cause.contains(&first),
        "the older claim the read did not return is not superseded"
    );

    // Writing a value the cell holds is a pure no-op.
    let changed = apply(
        &mut tree,
        &store,
        Version::new(Origin::from([7u8; 32]), Edition::new(3)),
        Instruction::Assert(title("Hello"), crate::Cardinality::One),
    )
    .await?;
    assert!(!changed, "re-writing a standing value is a no-op");

    Ok(())
}

/// History keys truncate entity and attribute to raw heads; queries must
/// disambiguate collisions against the stored record. Two attributes
/// sharing the 57-byte head — and two entities sharing the 32-byte URI
/// head — recorded at the same version must not bleed into each other's
/// `claims_at`.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_disambiguates_truncated_history_keys_in_queries() -> Result<()> {
    use futures_util::stream;

    let store = Blocks::new();

    let head = "test/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let long_x: Relation = format!("{head}x").parse()?;
    let long_y: Relation = format!("{head}y").parse()?;
    let shared = "test:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let left: Entity = format!("{shared}left").parse()?;
    let right: Entity = format!("{shared}right").parse()?;

    let version = Version::new(Origin::from([7u8; 32]), Edition::new(0));
    let claim = |of: &Entity, the: &Relation, value: &str| {
        Instruction::Assert(
            Fact {
                the: the.clone(),
                of: of.clone(),
                is: Value::String(value.into()),
            },
            crate::Cardinality::Many,
        )
    };

    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    tree.apply_versioned(
        &store,
        &mut delta,
        Some(version),
        stream::iter(vec![
            claim(&left, &long_x, "left-x"),
            claim(&left, &long_y, "left-y"),
            claim(&right, &long_x, "right-x"),
        ]),
    )
    .await?;
    delta.flush_into(&store);

    let history = TreeHistory::new(tree.clone(), store.clone());
    let x_claims = history.claims_at(&version, &left, &long_x).await?;
    assert_eq!(x_claims.len(), 1, "head-sharing neighbors are filtered out");
    assert_eq!(x_claims[0].is, Value::String("left-x".into()));
    assert_eq!(x_claims[0].the, long_x);

    let y_claims = history.claims_at(&version, &left, &long_y).await?;
    assert_eq!(y_claims.len(), 1);
    assert_eq!(y_claims[0].is, Value::String("left-y".into()));

    let right_claims = history.claims_at(&version, &right, &long_x).await?;
    assert_eq!(right_claims.len(), 1);
    assert_eq!(right_claims[0].is, Value::String("right-x".into()));

    Ok(())
}

/// A [`RevisionRecord`] is bound to its issuer and its slot: the version it
/// was recorded under is derivable from the record's own contents, and the
/// signature covers every other field. Tampering with any of them — or
/// replaying a valid record at another version — fails verification.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_verifies_signed_revision_records() -> Result<()> {
    use base58::ToBase58 as _;
    use ed25519_dalek::Signer as _;

    let key = signing_key(7);
    let did_key = {
        let mut bytes = vec![0xed, 0x01];
        bytes.extend_from_slice(key.verifying_key().as_bytes());
        format!("did:key:z{}", bytes.to_base58())
    };

    let lineage = Entity::new()?;
    let parent = Version::new(Origin::from([3u8; 32]), Edition::new(4));
    let mut record = RevisionRecord {
        format: super::REVISION_RECORD_FORMAT,
        branch: lineage,
        issuer: did_key.clone(),
        authority: did_key.clone(),
        parents: vec![parent],
        skips: vec![parent],
        signature: Vec::new(),
        rest: BTreeMap::new(),
    };
    record.signature = key.sign(&record.payload()?).to_bytes().to_vec();

    // The derived version reflects the record's own contents: origin from
    // (lineage, issuer), edition from the parents.
    let version = record.version();
    assert_eq!(version.edition, Edition::new(5));
    record.verify(&version)?;

    // A valid record replayed at a different slot is rejected.
    let elsewhere = Version::new(version.origin, Edition::new(9));
    assert!(record.verify(&elsewhere).is_err());

    // Tampering with a signed field breaks the signature.
    let mut tampered = record.clone();
    tampered.skips = Vec::new();
    assert!(matches!(
        tampered.verify(&tampered.version()),
        Err(DialogCorpusError::InvalidSignature(_))
    ));

    // Reattributing the record to another key changes the derived origin
    // *and* fails the signature; verifying at the reattributed slot still
    // fails because the original issuer's signature does not verify under
    // the new issuer's key.
    let other = signing_key(8);
    let mut reattributed = record.clone();
    reattributed.issuer = {
        let mut bytes = vec![0xed, 0x01];
        bytes.extend_from_slice(other.verifying_key().as_bytes());
        format!("did:key:z{}", bytes.to_base58())
    };
    assert!(reattributed.verify(&reattributed.version()).is_err());

    // An issuer that names no resolvable key cannot vouch for anything.
    let mut unresolvable = record.clone();
    unresolvable.issuer = "did:web:example.com".to_string();
    assert!(unresolvable.verify(&unresolvable.version()).is_err());

    Ok(())
}

/// The durable history reader refuses records that don't vouch for
/// themselves: an unsigned (or badly signed) record planted in the tree at
/// a revision entity errors out of `revision_record`, while a properly
/// signed one is returned.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_refuses_forged_revision_records_in_the_tree() -> Result<()> {
    use base58::ToBase58 as _;

    use ed25519_dalek::Signer as _;

    let store = Blocks::new();

    let key = signing_key(7);
    let did_key = {
        let mut bytes = vec![0xed, 0x01];
        bytes.extend_from_slice(key.verifying_key().as_bytes());
        format!("did:key:z{}", bytes.to_base58())
    };
    let mut signed = RevisionRecord {
        format: super::REVISION_RECORD_FORMAT,
        branch: Entity::new()?,
        issuer: did_key,
        authority: "did:web:example.com".to_string(),
        parents: Vec::new(),
        skips: Vec::new(),
        signature: Vec::new(),
        rest: BTreeMap::new(),
    };
    let forged = RevisionRecord {
        branch: Entity::new()?,
        ..signed.clone()
    };
    signed.signature = key.sign(&signed.payload()?).to_bytes().to_vec();

    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    tree.record(
        &store,
        &mut delta,
        signed.entries(&dialog_search_tree::Manifest::default())?,
    )
    .await?;
    tree.record(
        &store,
        &mut delta,
        forged.entries(&dialog_search_tree::Manifest::default())?,
    )
    .await?;
    delta.flush_into(&store);

    let history = TreeHistory::new(tree, store);
    assert_eq!(
        history.revision_record(&signed.version()).await?,
        Some(signed),
        "a properly signed record reads back"
    );
    assert!(
        matches!(
            history.revision_record(&forged.version()).await,
            Err(DialogCorpusError::InvalidSignature(_))
        ),
        "an unsigned record planted in the tree is refused"
    );

    Ok(())
}

/// A record as a later release writes it: the bytes of one of `version`
/// `edit`ed, and signed by `key` over all it holds then.
fn later_record(
    record: &RevisionRecord,
    key: &SigningKey,
    edit: impl FnOnce(&mut BTreeMap<String, Ipld>),
) -> Result<Vec<u8>> {
    use ed25519_dalek::Signer as _;

    let mut fields: BTreeMap<String, Ipld> = serde_ipld_dagcbor::from_slice(&record.to_bytes()?)?;
    edit(&mut fields);
    fields.insert("signature".into(), Ipld::Bytes(Vec::new()));
    let mut payload = super::RECORD_SIGNING_DOMAIN.to_vec();
    payload.extend(serde_ipld_dagcbor::to_vec(&fields)?);
    let signature = key.sign(&payload).to_bytes().to_vec();
    fields.insert("signature".into(), Ipld::Bytes(signature));
    Ok(serde_ipld_dagcbor::to_vec(&fields)?)
}

/// A record of `key`, not signed yet.
fn unsigned_record(key: &SigningKey) -> Result<RevisionRecord> {
    use base58::ToBase58 as _;

    let mut bytes = vec![0xed, 0x01];
    bytes.extend_from_slice(key.verifying_key().as_bytes());
    Ok(RevisionRecord {
        format: super::REVISION_RECORD_FORMAT,
        branch: Entity::new()?,
        issuer: format!("did:key:z{}", bytes.to_base58()),
        authority: "did:web:example.com".to_string(),
        parents: vec![Version::new(Origin::from([3; 32]), Edition::new(3))],
        skips: Vec::new(),
        signature: Vec::new(),
        rest: BTreeMap::new(),
    })
}

/// A record signed with a field this release does not know verifies, reads as
/// it does without the field, and is written back byte for byte, whatever the
/// field holds and wherever its name sorts. A changed, removed or added field
/// is a forgery.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_reads_a_record_signed_with_a_field_added_later() -> Result<()> {
    let key = signing_key(7);
    let known = unsigned_record(&key)?;
    let version = known.version();
    let nested = Ipld::Map(BTreeMap::from([
        ("a longer name".to_string(), Ipld::Float(1.5)),
        (
            "b".to_string(),
            Ipld::List(vec![Ipld::Null, Ipld::Bool(true)]),
        ),
    ]));
    let values = [
        Ipld::Bytes(vec![7; 32]),
        Ipld::Integer(-1),
        Ipld::Integer(i128::from(u64::MAX)),
        Ipld::String("text".into()),
        nested,
    ];
    for name in ["a", "digest", "zz", "a name longer than every other"] {
        for value in &values {
            let case = format!("{name}: {value:?}");
            let add = |fields: &mut BTreeMap<String, Ipld>| {
                fields.insert(name.into(), value.clone());
            };
            let bytes = later_record(&known, &key, add)?;
            let record = RevisionRecord::read(&bytes, &version)?;
            assert_eq!(record.to_bytes()?, bytes, "{case}");
            assert_eq!(record.rest, [(name.to_string(), value.clone())].into());
            let same = RevisionRecord {
                signature: Vec::new(),
                rest: BTreeMap::new(),
                ..record.clone()
            };
            assert_eq!(same, known, "{case}");

            let mut changed = record.clone();
            changed.rest.insert(name.into(), Ipld::Integer(2));
            let mut removed = record.clone();
            removed.rest.clear();
            let mut added = record;
            added.rest.insert("another".into(), Ipld::Null);
            for forged in [changed, removed, added] {
                let read = RevisionRecord::read(&forged.to_bytes()?, &version);
                assert!(
                    matches!(read, Err(DialogCorpusError::InvalidSignature(_))),
                    "{case}: {read:?}"
                );
            }
        }
    }
    Ok(())
}

/// A record of a later format is another release's, also where its signature
/// holds or it does not decode: this release does not know what it says.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_refuses_a_record_of_a_later_format() -> Result<()> {
    let key = signing_key(7);
    let known = unsigned_record(&key)?;
    let version = known.version();
    for format in [1, 255, 256, i128::from(u64::MAX)] {
        for without in [None, Some("skips")] {
            let bytes = later_record(&known, &key, |fields| {
                fields.insert("format".into(), Ipld::Integer(format));
                without.map(|field| fields.remove(field));
            })?;
            let read = RevisionRecord::read(&bytes, &version);
            assert!(
                matches!(read, Err(DialogCorpusError::OtherRelease(_))),
                "{format}, without {without:?}: {read:?}"
            );
            if let Ok(record) = RevisionRecord::try_from_bytes(&bytes) {
                let verified = record.verify(&version);
                assert!(
                    matches!(verified, Err(DialogCorpusError::OtherRelease(_))),
                    "{format}: {verified:?}"
                );
            }
        }
    }
    Ok(())
}

/// A peer can put anything in a field this release does not know. Values
/// nested however deep are refused, and do not exhaust the stack.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_refuses_a_record_with_a_field_nested_without_end() -> Result<()> {
    let key = signing_key(7);
    let known = unsigned_record(&key)?;
    let version = known.version();
    let bytes = later_record(&known, &key, |fields| {
        fields.insert("deep".into(), Ipld::Null);
    })?;
    let name = b"\x64deep";
    let at = bytes.windows(name.len()).position(|window| window == name);
    let at = at.expect("the field is there") + name.len();
    // A list of one, a map of one, a tag.
    for (open, close) in [
        (&b"\x81"[..], 0xf6),
        (&b"\xa1\x61a"[..], 0xf6),
        (&b"\xd8\x2a"[..], 0xf6),
    ] {
        let mut deep = bytes[..at].to_vec();
        deep.extend(open.repeat(1_000_000));
        deep.push(close);
        deep.extend(&bytes[at + 1..]);
        let read = RevisionRecord::read(&deep, &version);
        assert!(
            matches!(read, Err(DialogCorpusError::InvalidValue(_))),
            "{open:?}: {:?}",
            read.err()
        );
    }
    Ok(())
}

/// Anyone can plant a second record at a revision's slot. One whose value
/// spilled to a block nobody holds is passed over there: the genuine record
/// beside it is read, and alone it reads as no record.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_passes_over_a_revision_record_whose_value_is_held_nowhere() -> Result<()> {
    use base58::ToBase58 as _;
    use dialog_search_tree::Manifest;
    use ed25519_dalek::Signer as _;

    let key = signing_key(7);
    let did_key = {
        let mut bytes = vec![0xed, 0x01];
        bytes.extend_from_slice(key.verifying_key().as_bytes());
        format!("did:key:z{}", bytes.to_base58())
    };
    let mut genuine = RevisionRecord {
        format: super::REVISION_RECORD_FORMAT,
        branch: Entity::new()?,
        issuer: did_key,
        authority: "did:web:example.com".to_string(),
        parents: Vec::new(),
        skips: Vec::new(),
        signature: Vec::new(),
        rest: BTreeMap::new(),
    };
    let version = genuine.version();
    for (beside, before) in [(false, false), (true, false), (true, true)] {
        // Its order beside the genuine one is the order of their bytes.
        let planted = RevisionRecord {
            authority: if before { "a" } else { "z" }.repeat(20_000),
            ..genuine.clone()
        };
        let mut planted = planted.entries(&Manifest::default())?;
        assert!(planted.spill.take().is_some(), "the planted record spills");
        genuine.signature = Vec::new();
        genuine.signature = key.sign(&genuine.payload()?).to_bytes().to_vec();

        let store = Blocks::new();
        let mut tree = Corpus::empty_in(test_subject());
        let mut delta = ArchiveDelta::zero();
        tree.record(&store, &mut delta, planted).await?;
        if beside {
            let entries = genuine.entries(&Manifest::default())?;
            tree.record(&store, &mut delta, entries).await?;
        }
        delta.flush_into(&store);
        let history = TreeHistory::new(tree, store);
        assert_eq!(
            history.revision_record(&version).await?,
            beside.then(|| genuine.clone())
        );
        if !beside {
            assert!(extend_skips(&history, &version).await?.is_empty());
        }
        assert_eq!(
            context_of(&version, &history).await?.missing().is_empty(),
            beside
        );
    }
    Ok(())
}

/// A history whose every read of a record fails.
struct FailingHistory(fn() -> DialogCorpusError);

impl History for FailingHistory {
    async fn claims_at(
        &self,
        _: &Version,
        _: &Entity,
        _: &Relation,
    ) -> Result<Vec<Claim>, DialogCorpusError> {
        Err(self.0())
    }

    async fn revision_record(
        &self,
        _: &Version,
    ) -> Result<Option<RevisionRecord>, DialogCorpusError> {
        Err(self.0())
    }
}

/// A record that cannot be trusted or decoded leaves out the skip links. A
/// store that fails to answer says nothing of the record, and is an error.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_carries_no_skips_from_a_record_it_cannot_read() -> Result<()> {
    let version = Version::new(Origin::from([7; 32]), Edition::new(2));
    for of_the_record in [
        (|| DialogCorpusError::InvalidSignature("forged".into())) as fn() -> DialogCorpusError,
        || DialogCorpusError::InvalidValue("garbage".into()),
    ] {
        let skips = extend_skips(&FailingHistory(of_the_record), &version).await?;
        assert!(skips.is_empty());
    }
    for of_the_store in [
        (|| DialogCorpusError::Storage("offline".into())) as fn() -> DialogCorpusError,
        || DialogCorpusError::Tree("offline".into()),
    ] {
        let failed = extend_skips(&FailingHistory(of_the_store), &version).await;
        assert_eq!(failed, Err(of_the_store()));
    }
    Ok(())
}

/// A tree a release before the `revision:` scheme wrote holds a
/// revision's record under `did:key:z6Mk…`. The history reader finds it
/// there, and verifies it as any other.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_reads_a_revision_record_under_its_older_name() -> Result<()> {
    use base58::ToBase58 as _;
    use ed25519_dalek::Signer as _;

    let store = Blocks::new();
    let key = signing_key(7);
    let did_key = {
        let mut bytes = vec![0xed, 0x01];
        bytes.extend_from_slice(key.verifying_key().as_bytes());
        format!("did:key:z{}", bytes.to_base58())
    };
    let mut signed = RevisionRecord {
        format: super::REVISION_RECORD_FORMAT,
        branch: Entity::new()?,
        issuer: did_key,
        authority: "did:web:example.com".to_string(),
        parents: Vec::new(),
        skips: Vec::new(),
        signature: Vec::new(),
        rest: BTreeMap::new(),
    };
    signed.signature = key.sign(&signed.payload()?).to_bytes().to_vec();
    let version = signed.version();
    assert!(version.entity().to_string().starts_with("revision:"));
    assert!(
        version
            .legacy_entity()
            .to_string()
            .starts_with("did:key:z6Mk")
    );

    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    tree.record(
        &store,
        &mut delta,
        signed.legacy_entries(&dialog_search_tree::Manifest::default())?,
    )
    .await?;
    delta.flush_into(&store);

    let history = TreeHistory::new(tree, store);
    assert_eq!(history.revision_record(&version).await?, Some(signed));

    Ok(())
}

/// A tree whose `inline_n` is below a revision record's size spills the
/// record out of its key. Writing it stores the value block beside the
/// tree, history reads the record back through that block, and the pull
/// merge's revision observer reads its version from it too.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_reads_a_spilled_revision_record_back() -> Result<()> {
    use crate::merge::observe_revisions;
    use base58::ToBase58 as _;
    use dialog_search_tree::{Manifest, PersistentTree};
    use ed25519_dalek::Signer as _;
    use std::collections::BTreeSet;
    use std::sync::{Arc, Mutex};

    let store = Blocks::new();

    let key = signing_key(9);
    let did_key = {
        let mut bytes = vec![0xed, 0x01];
        bytes.extend_from_slice(key.verifying_key().as_bytes());
        format!("did:key:z{}", bytes.to_base58())
    };
    let mut record = RevisionRecord {
        format: super::REVISION_RECORD_FORMAT,
        branch: Entity::new()?,
        issuer: did_key.clone(),
        authority: did_key,
        parents: Vec::new(),
        skips: Vec::new(),
        signature: Vec::new(),
        rest: BTreeMap::new(),
    };
    record.signature = key.sign(&record.payload()?).to_bytes().to_vec();

    let small = Manifest {
        inline_n: 32,
        ..Manifest::default()
    };
    let entries = record.entries(&small)?;
    let Some((reference, _)) = entries.spill.clone() else {
        panic!("a record larger than inline_n spills");
    };

    let mut tree: Corpus = PersistentTree::empty_with_manifest(test_subject(), small.clone());
    let mut delta = ArchiveDelta::zero();
    tree.record(&store, &mut delta, entries).await?;
    delta.flush_into(&store);
    assert!(
        store.get(&reference.into()).is_some(),
        "the spilled block is stored with the entries"
    );

    let storage = store.clone();
    let observed = Arc::new(Mutex::new(BTreeSet::new()));
    let empty: Corpus = PersistentTree::empty_with_manifest(test_subject(), small);
    let changes = observe_revisions(
        empty.differentiate(&tree, &storage, &storage),
        observed.clone(),
        store.clone(),
        ArchiveScope::new(tree.subject().clone()),
    );
    let _: Vec<_> = changes.try_collect().await?;
    assert!(
        observed
            .lock()
            .expect("observer lock")
            .contains(&record.version()),
        "the observer reads the spilled record's version"
    );

    let history = TreeHistory::new(tree, store);
    assert_eq!(
        history.revision_record(&record.version()).await?,
        Some(record),
        "history reads the spilled record back"
    );

    Ok(())
}

/// `log` lists the revisions reachable from a head, newest first, in
/// reverse topological order — every revision before any of its
/// ancestors, concurrent revisions ordered deterministically. The limit
/// caps the walk from the newest end, and a replication hole truncates
/// the walk instead of failing it.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_logs_ancestry_newest_first() -> Result<()> {
    let repo = Entity::new()?;
    let alice = signing_key(1);
    let bob = signing_key(2);

    // A diamond with a tip: alice and bob fork from genesis, merge, and
    // alice commits once more on top.
    let genesis = revise(&repo, &alice, &[], 0);
    let a1 = revise(&repo, &alice, &[&genesis], 1);
    let b1 = revise(&repo, &bob, &[&genesis], 2);
    let merge = revise(&repo, &alice, &[&a1, &b1], 3);
    let tip = revise(&repo, &alice, &[&merge], 4);

    let mut history = MemoryHistory::default();
    for revision in [&genesis, &a1, &b1, &merge, &tip] {
        history.record_revision(revision)?;
    }

    let entries = log(&tip.version(), &history, usize::MAX).await?;
    let versions: Vec<_> = entries.iter().map(|(version, _)| *version).collect();
    // The concurrent pair shares an edition; the tie breaks by origin.
    let mut concurrent = [a1.version(), b1.version()];
    concurrent.sort();
    assert_eq!(
        versions,
        vec![
            tip.version(),
            merge.version(),
            concurrent[1],
            concurrent[0],
            genesis.version(),
        ],
        "newest first, every revision before its ancestors"
    );

    // The limit caps the walk from the newest end.
    let top = log(&tip.version(), &history, 2).await?;
    let versions: Vec<_> = top.iter().map(|(version, _)| *version).collect();
    assert_eq!(versions, vec![tip.version(), merge.version()]);

    // A hole where genesis's record should be truncates the walk after
    // everything still reachable.
    let mut sparse = MemoryHistory::default();
    for revision in [&a1, &b1, &merge, &tip] {
        sparse.record_revision(revision)?;
    }
    let entries = log(&tip.version(), &sparse, usize::MAX).await?;
    assert_eq!(
        entries.len(),
        4,
        "a replication hole truncates the walk instead of failing it"
    );

    Ok(())
}

/// The novelty of a head is what a replica lacks of its history, ancestors
/// first, and a revision of that history whose record is not present is
/// named, with what lies beyond it still listed.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_lists_the_novelty_of_a_head_and_names_a_hole() -> Result<()> {
    let repo = Entity::new()?;
    let alice = signing_key(1);
    let bob = signing_key(2);

    let genesis = revise(&repo, &alice, &[], 0);
    let a1 = revise(&repo, &alice, &[&genesis], 1);
    let b1 = revise(&repo, &bob, &[&genesis], 2);
    let merge = revise(&repo, &bob, &[&a1, &b1], 3);
    let tip = revise(&repo, &bob, &[&merge], 4);

    let mut upstream = MemoryHistory::default();
    for revision in [&genesis, &a1, &b1, &merge, &tip] {
        upstream.record_revision(revision)?;
    }
    // The replica holds alice's line.
    let mut known = MemoryHistory::default();
    for revision in [&genesis, &a1] {
        known.record_revision(revision)?;
    }

    let novel = novelty(&tip.version(), &upstream, &known).await?.whole()?;

    let versions: Vec<_> = novel.iter().map(|(version, _)| *version).collect();
    assert_eq!(
        versions,
        vec![b1.version(), merge.version(), tip.version()],
        "what the replica lacks, ancestors first"
    );
    assert_eq!(novel[0].1.authority, authority_of(&bob).to_string());
    assert!(
        novelty(&a1.version(), &upstream, &known)
            .await?
            .whole()?
            .is_empty(),
        "a head the replica holds brings nothing"
    );

    // A hole: b1's record is absent from the upstream's history. The rest
    // is listed, b1 is named, and the answer is not had as a whole.
    let mut holed = MemoryHistory::default();
    for revision in [&genesis, &a1, &merge, &tip] {
        holed.record_revision(revision)?;
    }
    let walked = novelty(&tip.version(), &holed, &known).await?;
    assert_eq!(walked.missing(), [b1.version()]);
    assert!(matches!(
        walked.clone().whole(),
        Err(DialogCorpusError::IncompleteHistory(named)) if named == b1.version().to_string()
    ));
    let listed = |novel: &[(Version, RevisionRecord)]| -> Vec<Version> {
        novel.iter().map(|(version, _)| *version).collect()
    };
    let (rest, _) = walked.into_parts();
    assert_eq!(listed(&rest), vec![merge.version(), tip.version()]);
    // A head with no record is itself what is missing.
    let nothing = novelty(&b1.version(), &holed, &known).await?;
    assert_eq!(nothing.missing(), [b1.version()]);

    // A replica that went on without b1 asks for it again: of the same
    // history in vain, and of one that has come to hold it with success,
    // where the novelty of the head no longer lists it.
    for revision in [&merge, &tip] {
        known.record_revision(revision)?;
    }
    let again = recovered(&[b1.version()], &holed, &known).await?;
    assert_eq!(again.missing(), [b1.version()]);
    let later = novelty(&tip.version(), &upstream, &known).await?.whole()?;
    assert!(later.is_empty());
    let found = recovered(&[b1.version()], &upstream, &known)
        .await?
        .whole()?;
    assert_eq!(listed(&found), vec![b1.version()]);
    // It is listed too once the replica holds it.
    known.record_revision(&b1)?;
    let held = recovered(&[b1.version()], &holed, &known).await?.whole()?;
    assert_eq!(listed(&held), vec![b1.version()]);

    // The context of the head counts b1, and names it.
    let walked = context_of(&tip.version(), &holed).await?;
    assert_eq!(walked.missing(), [b1.version()]);
    let (context, _) = walked.into_parts();
    let whole = context_of(&tip.version(), &upstream).await?.whole()?;
    assert_eq!(context, whole, "every ancestor is reached another way");

    Ok(())
}

/// A causal verdict between two fixed claims is immutable, so the memo
/// answers repeat questions — in either argument order — without touching
/// the history index again.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_memoizes_causality_verdicts() -> Result<()> {
    let repo = Entity::new()?;
    let entity = Entity::new()?;
    let alice = signing_key(1);
    let bob = signing_key(2);

    // The conflict-detection scenario: Bob resolves Alice's and his own
    // concurrent writes with a merge claim.
    let genesis = revise(&repo, &bob, &[], 0);
    let a1 = revise(&repo, &alice, &[&genesis], 1);
    let a2 = revise(&repo, &alice, &[&a1], 2);
    let b1 = revise(&repo, &bob, &[&genesis], 3);
    let b3 = revise(&repo, &bob, &[&a2, &b1], 4);

    let alice_first = name_claim(&entity, "Alicia", Cause::genesis());
    let alice_second = name_claim(&entity, "Alice", Cause::from(a1.version()));
    let bob_resolution = name_claim(&entity, "Bob", Cause::new(vec![a2.version(), b1.version()]));

    let mut history = MemoryHistory::default();
    history.record(&a1.version(), alice_first.clone());
    history.record(&a2.version(), alice_second.clone());
    history.record(&b3.version(), bob_resolution.clone());

    // Resolving b3's claim against a1's needs a tier-2 walk: a1 is not in
    // b3's direct cause, so the traversal reads the index.
    let counting = CountingHistory::new(&history);
    let memo = CausalityCache::new();
    assert_eq!(
        memo.causality(
            (&bob_resolution, &b3.version()),
            (&alice_first, &a1.version()),
            &counting
        )
        .await?,
        Causality::Supersedes
    );
    let walked = counting.reads();
    assert!(walked > 0, "the first resolution walks the DAG");

    // Same question again: answered from memory.
    assert_eq!(
        memo.causality(
            (&bob_resolution, &b3.version()),
            (&alice_first, &a1.version()),
            &counting
        )
        .await?,
        Causality::Supersedes
    );
    assert_eq!(counting.reads(), walked, "the memo answers without reads");

    // The mirrored question shares the entry, reoriented.
    assert_eq!(
        memo.causality(
            (&alice_first, &a1.version()),
            (&bob_resolution, &b3.version()),
            &counting
        )
        .await?,
        Causality::Superseded
    );
    assert_eq!(
        counting.reads(),
        walked,
        "the inverse also comes from memory"
    );

    Ok(())
}

/// Common ancestry between two fixed revisions is likewise immutable —
/// including the "no shared history" outcome — so both memoize.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_memoizes_common_ancestors() -> Result<()> {
    let repo = Entity::new()?;
    let alice = signing_key(1);
    let bob = signing_key(2);

    let genesis = revise(&repo, &bob, &[], 0);
    let a1 = revise(&repo, &alice, &[&genesis], 1);
    let a2 = revise(&repo, &alice, &[&a1], 2);
    let b1 = revise(&repo, &bob, &[&genesis], 3);

    let mut history = MemoryHistory::default();
    for revision in [&genesis, &a1, &a2, &b1] {
        history.record_revision(revision)?;
    }

    let counting = CountingHistory::new(&history);
    let memo = CausalityCache::new();

    let ancestor = memo
        .common_ancestor(&a2.version(), &b1.version(), &counting)
        .await?;
    assert_eq!(ancestor, Some(genesis.version()));
    let walked = counting.reads();
    assert!(walked > 0, "the first resolution walks the DAG");

    // Repeat and mirrored questions come from memory.
    assert_eq!(
        memo.common_ancestor(&a2.version(), &b1.version(), &counting)
            .await?,
        Some(genesis.version())
    );
    assert_eq!(
        memo.common_ancestor(&b1.version(), &a2.version(), &counting)
            .await?,
        Some(genesis.version())
    );
    assert_eq!(counting.reads(), walked, "the memo answers without reads");

    // Disjoint lineages: `None` is a definitive verdict and memoizes too.
    let elsewhere = Entity::new()?;
    let foreign = revise(&elsewhere, &alice, &[], 0);
    history.record_revision(&foreign)?;
    let counting = CountingHistory::new(&history);

    assert_eq!(
        memo.common_ancestor(&genesis.version(), &foreign.version(), &counting)
            .await?,
        None
    );
    let walked = counting.reads();
    assert_eq!(
        memo.common_ancestor(&foreign.version(), &genesis.version(), &counting)
            .await?,
        None
    );
    assert_eq!(counting.reads(), walked, "no shared history never re-walks");

    Ok(())
}

/// `IncompleteHistory` is the one revisable outcome — replication can
/// complete the chain — so it must never be memoized: after the missing
/// claims arrive, the same cache resolves the definitive verdict.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_does_not_memoize_incomplete_history() -> Result<()> {
    let repo = Entity::new()?;
    let entity = Entity::new()?;
    let alice = signing_key(1);
    let bob = signing_key(2);
    let carol = signing_key(3);

    let genesis = revise(&repo, &bob, &[], 0);
    let a1 = revise(&repo, &alice, &[&genesis], 1);
    let a2 = revise(&repo, &alice, &[&a1], 2);
    let b1 = revise(&repo, &bob, &[&genesis], 3);
    let b3 = revise(&repo, &bob, &[&a2, &b1], 4);
    let c1 = revise(&repo, &carol, &[&genesis], 5);

    let alice_second = name_claim(&entity, "Alice", Cause::from(a1.version()));
    let bob_resolution = name_claim(&entity, "Bob", Cause::new(vec![a2.version(), b1.version()]));
    let carol_first = name_claim(&entity, "Caroline", Cause::genesis());

    // Alice's claim at a2 has not replicated yet: the walk from b3 toward
    // c1 dead-ends there.
    let mut history = MemoryHistory::default();
    history.record(&b3.version(), bob_resolution.clone());
    history.record(&c1.version(), carol_first.clone());

    let memo = CausalityCache::new();
    assert!(matches!(
        memo.causality(
            (&bob_resolution, &b3.version()),
            (&carol_first, &c1.version()),
            &history
        )
        .await,
        Err(DialogCorpusError::IncompleteHistory(_))
    ));

    // The missing claim replicates; the same cache now resolves — the
    // error was not remembered as an answer.
    history.record(&a2.version(), alice_second.clone());
    assert_eq!(
        memo.causality(
            (&bob_resolution, &b3.version()),
            (&carol_first, &c1.version()),
            &history
        )
        .await?,
        Causality::Concurrent
    );

    Ok(())
}

/// Covering writes mirror themselves into the coverage region: a
/// compact, value-free entry per retraction or replacement, none for
/// plain assertions. This is what makes "every deletion or replacement
/// since the sync base" enumerable as a scoped diff without streaming
/// the value-bearing assert records — the repair source for graft
/// merges.
#[dialog_common::test]
async fn it_mirrors_covering_records_into_the_coverage_region() -> Result<()> {
    use futures_util::{StreamExt as _, stream};

    use crate::State;
    use crate::key::varkey::{ValuePayload, parse_key};
    use crate::merge::coverage_scope;

    let store = Blocks::new();

    let entity = Entity::new()?;
    let the: Relation = "post/title".parse()?;
    let title = |value: &str| Fact {
        the: the.clone(),
        of: entity.clone(),
        is: Value::String(value.into()),
    };

    let first = Version::new(Origin::from([7u8; 32]), Edition::new(0));
    let second = Version::new(Origin::from([8u8; 32]), Edition::new(1));
    let third = Version::new(Origin::from([8u8; 32]), Edition::new(2));

    let mut tree = Corpus::empty_in(test_subject());
    for (version, instruction) in [
        (
            first,
            Instruction::Assert(title("Hej"), crate::Cardinality::Many),
        ),
        (
            second,
            Instruction::Assert(title("Hi"), crate::Cardinality::One),
        ),
        (third, Instruction::Retract(title("Hi"))),
    ] {
        let mut delta = ArchiveDelta::zero();
        tree.apply_versioned(
            &store,
            &mut delta,
            Some(version),
            stream::iter(vec![instruction]),
        )
        .await?;
        delta.flush_into(&store);
    }

    let storage = store.clone();
    let scope = coverage_scope();
    let entries: Vec<_> = tree
        .stream_range(scope[0].clone(), &storage)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

    // The assert mirrors nothing; the replace and the retract each
    // mirror one entry carrying the covered versions and no value bytes.
    assert_eq!(entries.len(), 2, "one coverage entry per covering write");
    for entry in &entries {
        let State::Added(datum) = &entry.value else {
            panic!("coverage entries are plain adds");
        };
        // Coverage stays value-free: the key carries the 32-byte whole-value
        // hash (coverage matches claims by version, never by content), and the
        // payload carries only the lineage. Under the in-band spill encoding
        // that is a spilled payload whose in-key prefix is EMPTY: the value
        // slot holds the encoding of zero raw bytes, so the key still parses,
        // and no value bytes ride along.
        let parts = parse_key(entry.key.as_ref()).expect("coverage key parses");
        let ValuePayload::Spilled { prefix, hash } = &parts.value else {
            panic!("coverage carries the whole-value hash, never value bytes");
        };
        let mut empty = Vec::new();
        encode_bytes(&[], &mut empty);
        assert_eq!(prefix, &empty, "coverage carries no value bytes");
        assert_eq!(hash.len(), 32, "coverage carries the whole-value hash");
        assert!(!datum.supersedes.is_empty(), "coverage names its versions");
    }
    let State::Added(replace) = &entries[0].value else {
        unreachable!()
    };
    let State::Added(retract) = &entries[1].value else {
        unreachable!()
    };
    assert_eq!(replace.supersedes, vec![first]);
    assert!(!replace.retraction);
    assert_eq!(retract.supersedes, vec![second]);
    assert!(retract.retraction);

    Ok(())
}

/// A record buffered on the route to its slot that does not verify does not
/// stand in for the record: the reader falls back to the walk, which finds
/// the valid one in the leaf the replica holds, past the failing candidate.
///
/// A revision's record is read from a buffer above the leaf when one there
/// verifies, so a record minted a moment ago is read without the leaf. A
/// candidate there that fails verification (a hostile peer can plant a
/// second, garbage-signed record at a genuine slot) must not end the read.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
async fn it_reads_past_a_buffered_record_that_does_not_verify() -> Result<()> {
    use base58::ToBase58 as _;
    use dialog_search_tree::{HitchhikerTree, NoveltyOp};
    use ed25519_dalek::Signer as _;

    let store = Blocks::new();
    let key = signing_key(7);
    let did_key = {
        let mut bytes = vec![0xed, 0x01];
        bytes.extend_from_slice(key.verifying_key().as_bytes());
        format!("did:key:z{}", bytes.to_base58())
    };
    let signed_for = |branch: Entity| -> Result<RevisionRecord> {
        let mut record = RevisionRecord {
            format: super::REVISION_RECORD_FORMAT,
            branch,
            issuer: did_key.clone(),
            authority: "did:web:example.com".to_string(),
            parents: Vec::new(),
            skips: Vec::new(),
            signature: Vec::new(),
            rest: BTreeMap::new(),
        };
        record.signature = key.sign(&record.payload()?).to_bytes().to_vec();
        Ok(record)
    };

    // Enough records that the tree's root is an index, with buffers, and
    // the valid one among them, in a leaf.
    let signed = signed_for(Entity::new()?)?;
    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    let manifest = dialog_search_tree::Manifest::default();
    tree.record(&store, &mut delta, signed.entries(&manifest)?)
        .await?;
    for _ in 0..2000 {
        tree.record(
            &store,
            &mut delta,
            signed_for(Entity::new()?)?.entries(&manifest)?,
        )
        .await?;
    }
    delta.flush_into(&store);

    // A candidate at the same slot that does not verify, in a buffer on
    // the route to it.
    let forged = RevisionRecord {
        signature: vec![0; 64],
        ..signed.clone()
    };
    assert_eq!(forged.version(), signed.version(), "the same slot");
    let mut buffered = HitchhikerTree::open(&tree).with_op_buf_size(64);
    for (entry, state) in forged.entries(&manifest)?.entries {
        buffered = buffered.insert(entry, state, &store).await?;
    }
    let mut delta = dialog_search_tree::Delta::zero();
    let root = buffered.persist(&mut delta)?;
    store.flush(&mut delta);
    let tree = Corpus::at(test_subject(), root);

    let version = signed.version();
    let (start, end) = {
        use crate::{
            AttributeKey, AttributeKeyPart, EntityKeyPart, Key, KeyViewConstruct, KeyViewMut as _,
        };
        let the = Relation::from_str(super::REVISION_ATTRIBUTE)?;
        let of = version.entity();
        (
            <AttributeKey<Key> as KeyViewConstruct>::min()
                .set_attribute(AttributeKeyPart::from(&the))
                .set_entity(EntityKeyPart::from(&of))
                .into_key(),
            <AttributeKey<Key> as KeyViewConstruct>::max()
                .set_attribute(AttributeKeyPart::from(&the))
                .set_entity(EntityKeyPart::from(&of))
                .into_key(),
        )
    };
    let mut buffered = 0;
    tree.first_buffered(&start, &end, &store, |_, op| {
        if matches!(op, NoveltyOp::Assert(_)) {
            buffered += 1;
        }
        None::<()>
    })
    .await?;
    assert_eq!(
        buffered, 1,
        "the fixture's layout moved: the failing candidate, and it alone, \
         is buffered on the route to the slot"
    );

    let history = TreeHistory::new(tree, store);
    assert_eq!(
        history.revision_record(&version).await?,
        Some(signed),
        "the valid record in the leaf is read past the failing candidate"
    );
    Ok(())
}
