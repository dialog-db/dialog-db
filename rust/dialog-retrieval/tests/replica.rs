use anyhow::Result;
use dialog_capability::did;
use dialog_corpus::{
    ArchiveDelta, Entity, Revision,
    search::SearchPublication,
    tree::{Corpus, CorpusExt},
};
use dialog_retrieval::replica::{Projection, Replica};
use dialog_search_tree::helpers::{Blocks, JournaledBlocks, test_subject};
use std::collections::HashSet;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[dialog_common::test]
async fn cold_replica_can_answer_from_only_the_blocks_it_touched() -> Result<()> {
    let remote = JournaledBlocks::new();
    let mut tree = Corpus::empty_in(test_subject());
    let issuer = did!("key:zSearchTreeTest");
    let branch = Entity::new()?;
    let base = Revision::new(
        (*tree.root().as_bytes()).into(),
        branch.clone(),
        issuer.clone(),
    );
    let ns = [5; 32];
    let mut projection = Projection::default();
    for id in 0..4096u64 {
        let needle = if id == 501 { "rare phrase" } else { "" };
        projection.add(
            id,
            &format!("common term{id} {needle}"),
            id.to_be_bytes().to_vec(),
        )?;
    }
    let mut entries = projection
        .prepare(ns, &base, &tree, remote.blocks())
        .await?
        .into_entries();
    let mut head = base.advance(base.tree.clone(), branch.clone(), issuer.clone());
    assert!(SearchPublication::stamp(&mut entries, None, head.version()).is_err());
    SearchPublication::stamp(&mut entries, Some(&base), head.version())?;
    let mut delta = ArchiveDelta::zero();
    tree.record(remote.blocks(), &mut delta, entries.into())
        .await?;
    let total = delta.nodes().len();
    delta.flush_into(remote.blocks());
    head.tree = (*tree.root().as_bytes()).into();
    let cold = Corpus::at(test_subject(), tree.root().clone());
    remote.clear_journal();
    let replica = Replica::open(ns, &head, &cold, &remote).await?.unwrap();
    let hits = replica.search("rare phrase", 5, false).await?;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].0, 501);
    assert_eq!(replica.locator(501).await?, 501u64.to_be_bytes());
    let touched = remote.get_reads().into_iter().collect::<HashSet<_>>();
    eprintln!(
        "cold query and locator read {} of {total} nodes",
        touched.len()
    );
    assert!(!touched.is_empty() && touched.len() < total / 2);
    let partial = Blocks::new();
    for name in touched {
        partial.store(remote.get(&name).unwrap());
    }
    let offline = Replica::open(ns, &head, &cold, &partial).await?.unwrap();
    assert_eq!(offline.search("rare phrase", 5, false).await?, hits);
    assert_eq!(offline.locator(501).await?, 501u64.to_be_bytes());
    assert!(
        Replica::open([4; 32], &head, &cold, &remote)
            .await?
            .is_none()
    );
    let later = head.advance(head.tree.clone(), branch.clone(), issuer.clone());
    assert!(Replica::open(ns, &later, &cold, &remote).await?.is_none());
    let expected = head.version();
    let verified = Replica::open_with(ns, &later, &cold, &remote, |seal| async move {
        Ok(seal == expected)
    })
    .await?
    .unwrap();
    assert_eq!(verified.search("rare phrase", 5, false).await?, hits);
    let merged = head.merge(&base, head.tree.clone(), branch.clone(), issuer.clone());
    assert!(Replica::open(ns, &merged, &cold, &remote).await?.is_none());
    let mut replacement = Projection::default();
    replacement.add(502, "other phrase", vec![1])?;
    let mut changes = replacement
        .prepare(ns, &head, &tree, remote.blocks())
        .await?
        .into_entries();
    let mut next = head.advance(head.tree.clone(), branch, issuer);
    assert!(SearchPublication::stamp(&mut changes, Some(&base), next.version()).is_err());
    SearchPublication::stamp(&mut changes, Some(&head), next.version())?;
    tree.record(remote.blocks(), &mut delta, changes.into())
        .await?;
    delta.flush_into(remote.blocks());
    next.tree = (*tree.root().as_bytes()).into();
    let updated = Replica::open(ns, &next, &tree, &remote).await?.unwrap();
    assert!(updated.search("rare common", 5, false).await?.is_empty());
    assert_eq!(updated.search("other", 1, false).await?[0].0, 502);
    Ok(())
}
