//! Two peers point a layer at revisions that each claim to have seen the
//! other (#2408). One of the two claims is false, so no honest replica makes
//! such a pair, but one that takes both in must still sync, read and write.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::*;

/// Point `replica`'s layer at the revision it stands at, in a tree whose
/// context claims to have seen `other`, as a peer can.
async fn claim<S: PeerSpace>(
    replica: &Replica,
    other: &Replica,
    operator: &Peer<S, Session>,
) -> Result<()> {
    let layer = notes();
    let [stood, seen] = [replica, other].map(|one| one.stack.pointed(&layer).expect("it stands"));
    let store = crate::erased(operator);
    let subject = replica.stack.primary().subject();
    let watermark = Watermark {
        edition: seen.edition,
        count: seen.edition.value() + 1,
    };
    let (key, entry) = context_entry(&seen.origin(), &watermark);
    let tree = Index::at(subject.clone(), NodeHash::from(*stood.tree.hash()));
    let edited = tree.edit().insert(key, entry, &store).await?;
    let mut delta = ArchiveDelta::zero();
    let edited = edited.persist(delta.nodes())?;
    crate::persist(&subject, &mut delta, operator).await?;
    let mut planted = stood.clone();
    planted.tree = TreeReference::from(*edited.root().as_bytes());
    let mut changes = Changes::new();
    let [before, after] = [&stood, &planted].map(|revision| Pointer {
        layer: &layer,
        revision,
    });
    before.retract(&mut changes);
    after.assert(&mut changes);
    let head = replica.stack.primary().revision();
    let pointed = replica.stack.pointing(changes, head);
    pointed.perform(operator).await?;
    let stands = replica.stack.pointed(&layer).expect("it stands");
    assert_eq!(stands.tree, planted.tree, "it stands at the planted tree");
    Ok(())
}

/// `a` and `c` each write, and each claims the other's commit. `b`, which holds
/// the layer from before, and `d`, which never saw it, take both in: they sync,
/// `b` goes on writing, and all four read what was written before and after.
async fn take_both<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<()> {
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, 4).await?;
    let [a, b, c, d] = &replicas[..] else {
        unreachable!()
    };
    b.write(operator, "base").await?;
    quiesce(&replicas[..3], operator).await?;
    a.write(operator, "a").await?;
    c.write(operator, "c").await?;
    claim(a, c, operator).await?;
    claim(c, a, operator).await?;
    a.deliver(operator).await?;
    c.deliver(operator).await?;

    d.sync(operator).await?;
    b.sync(operator).await?;
    b.write(operator, "b").await?;
    quiesce(&replicas, operator).await?;
    for replica in &replicas {
        let held = replica.read(operator).await?;
        for id in ["base", "b"] {
            let read = held.iter().any(|note| note == id);
            assert!(read, "{} reads {id}, not {held:?}", replica.name);
        }
        // Which of the two is hidden is the false claim's doing. The side
        // kept is read whole.
        let kept = held.iter().any(|note| note == "a" || note == "c");
        assert!(kept, "{} reads one of the two: {held:?}", replica.name);
    }
    Ok(())
}

#[dialog_common::test]
async fn it_syncs_two_revisions_of_a_layer_that_each_claim_the_other() -> Result<()> {
    for value in 0..8 {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        take_both(&seed, &operator, &profile).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one; in the browser
/// `it_syncs_two_revisions_of_a_layer_that_each_claim_the_other` pins the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_syncs_two_such_revisions_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(0);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
    take_both(&seed, &operator, &profile).await
}
