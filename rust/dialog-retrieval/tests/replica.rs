use anyhow::Result;
use dialog_capability::did;
use dialog_corpus::{
    ArchiveDelta, Entity, Revision,
    search::SearchPublication,
    tree::{Corpus, CorpusExt},
};
use dialog_retrieval::replica::{Projection, Replica};
use dialog_search_tree::helpers::{Blocks, JournaledBlocks, test_catalog};
use std::collections::HashSet;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[dialog_common::test]
async fn cold_replica_can_answer_from_only_the_blocks_it_touched() -> Result<()> {
    let remote = JournaledBlocks::new();
    let mut tree = Corpus::empty_in(test_catalog());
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
    let cold = Corpus::at(test_catalog(), tree.root().clone());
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

#[dialog_common::test]
async fn sparse_edits_share_blocks_and_match_clean_projection() -> Result<()> {
    use dialog_retrieval::replica::Edits;
    use std::collections::BTreeMap;
    let ns = [7; 32];
    let store = JournaledBlocks::new();
    let mut tree = Corpus::empty_in(test_catalog());
    let branch = Entity::new()?;
    let issuer = did!("key:zSearchTreeTest");
    let mut head = Revision::new(
        (*tree.root().as_bytes()).into(),
        branch.clone(),
        issuer.clone(),
    );
    // Real paragraphs supply positional variety. Stable IDs and a repeated
    // footer exercise long lists spanning many interior block boundaries.
    let paragraphs: Vec<_> = [
        include_str!("../../dialog-stack/README.md"),
        include_str!("../../dialog-query/README.md"),
        include_str!("../../dialog-chronicle/README.md"),
    ]
    .into_iter()
    .flat_map(|doc| doc.split("\n\n"))
    .filter(|p| !p.trim().is_empty())
    .collect();
    let mut docs: BTreeMap<_, _> = (0..4096u64)
        .map(|id| {
            let paragraph = paragraphs[id as usize % paragraphs.len()];
            (id, format!("{paragraph}\nDialog documentation section{id}"))
        })
        .collect();
    fn rebuild(docs: &BTreeMap<u64, String>) -> Result<Projection> {
        let mut full = Projection::default();
        for (&id, text) in docs {
            full.add(id, text, id.to_be_bytes().to_vec())?;
        }
        Ok(full)
    }
    let initial = rebuild(&docs)?
        .prepare(ns, &head, &tree, store.blocks())
        .await?;
    let mut entries = initial.into_entries();
    let mut next = head.advance(head.tree.clone(), branch.clone(), issuer.clone());
    SearchPublication::stamp(&mut entries, Some(&head), next.version())?;
    let mut delta = ArchiveDelta::zero();
    tree.record(store.blocks(), &mut delta, entries.into())
        .await?;
    let total = delta.nodes().len();
    delta.flush_into(store.blocks());
    next.tree = (*tree.root().as_bytes()).into();
    head = next;

    let cold = Corpus::at(test_catalog(), tree.root().clone());
    let mut wrong = Edits::default();
    wrong.change(42, Some("stale"), None)?;
    assert!(
        wrong
            .prepare(ns, &head, &cold, &store, |_| async { Ok(false) })
            .await
            .is_err()
    );
    let mut edits = Edits::default();
    let changed = docs[&42].replace("section42", "lighthouse");
    edits.change(
        42,
        Some(&docs[&42]),
        Some((&changed, 42u64.to_be_bytes().to_vec())),
    )?;
    store.clear_journal();
    let mut patch = edits
        .prepare(ns, &head, &cold, &store, |_| async { Ok(false) })
        .await?
        .unwrap()
        .into_entries();
    let reads = store.get_reads().into_iter().collect::<HashSet<_>>().len();
    // Seal, locator, old term and new term (plus an optional anchor).
    assert!(patch.len() <= 6);
    assert!(reads < total / 2, "{reads} reads of {total}");
    let mut next = head.advance(head.tree.clone(), branch.clone(), issuer.clone());
    SearchPublication::stamp(&mut patch, Some(&head), next.version())?;
    let mut delta = ArchiveDelta::zero();
    tree.record(store.blocks(), &mut delta, patch.into())
        .await?;
    eprintln!(
        "4096 fields, one word replaced: {reads} distinct nodes read for preparation, {} nodes emitted, {total} initial nodes",
        delta.nodes().len()
    );
    assert!(delta.nodes().len() < total / 2);
    delta.flush_into(store.blocks());
    next.tree = (*tree.root().as_bytes()).into();
    docs.insert(42, changed);
    let snapshot = tree.clone();
    let previous = Replica::open(ns, &next, &snapshot, &store).await?.unwrap();
    assert_eq!(previous.search("lighthouse", 1, false).await?[0].0, 42);
    assert!(previous.search("section42", 1, false).await?.is_empty());

    // Change a list spanning many anchors. Delete several old fields and
    // insert a new one at the final possible ID.
    head = next;
    let mut edits = Edits::default();
    for id in [0, 42, 80, 300, 2047, 4095] {
        edits.change(id, Some(&docs[&id]), None)?;
    }
    let text = "Dialog documentation for lighthouse navigation";
    edits.change(
        u64::MAX,
        None,
        Some((text, u64::MAX.to_be_bytes().to_vec())),
    )?;
    let mut patch = edits
        .prepare(ns, &head, &tree, &store, |_| async { Ok(false) })
        .await?
        .unwrap()
        .into_entries();
    let mut next = head.advance(head.tree.clone(), branch, issuer);
    SearchPublication::stamp(&mut patch, Some(&head), next.version())?;
    let mut delta = ArchiveDelta::zero();
    tree.record(store.blocks(), &mut delta, patch.into())
        .await?;
    delta.flush_into(store.blocks());
    next.tree = (*tree.root().as_bytes()).into();
    for id in [0, 42, 80, 300, 2047, 4095] {
        docs.remove(&id);
    }
    docs.insert(u64::MAX, text.into());
    // A clean rebuild diffs every active byte. Only its revision seal may differ.
    let clean = rebuild(&docs)?
        .prepare(ns, &next, &tree, &store)
        .await?
        .into_entries();
    assert_eq!(clean.len(), 1);
    let index = Replica::open(ns, &next, &tree, &store).await?.unwrap();
    assert_eq!(index.search("lighthouse", 1, false).await?[0].0, u64::MAX);
    assert_eq!(previous.search("lighthouse", 1, false).await?[0].0, 42);
    Ok(())
}
