//! The round-5 layers review's probes, kept as tests: a replica's own
//! write committed under a claim a peer then supersedes with one it
//! cannot read is never dropped without an error; a pull of a head
//! pointing the layer at a tree only an untracked remote holds follows
//! its download in every mode; and a head adopted by reference over a
//! tree with a hole is never read as partial or empty.

use super::*;

/// What a replica's primary stands at, the claims it holds of the
/// layer, what the stack reports, and the tree each upstream was last in
/// sync at with its recorded base: for a check that a refused pull moved
/// nothing.
type State = (
    Option<crate::Revision>,
    Vec<Pointed>,
    Vec<String>,
    Vec<crate::Synced>,
    String,
);

async fn state<S: PeerSpace>(replica: &Apart<S>) -> Result<State> {
    let primary = replica.stack.primary();
    Ok((
        primary.revision(),
        replica.claims().await?,
        replica.reports(),
        primary.tracked().synced,
        format!("{:?}", primary.based()),
    ))
}

/// `a` writes `a1` and syncs; `b` syncs and replaces `a`'s claim with
/// one at a tree no store holds, publishing the head alone. Before it
/// syncs, `a` commits `a2` into the layer at its own claim: a write that
/// is `a`'s own, committed and never published. `a` then pulls `b`'s
/// head by reference, either through the stack's sync
/// ([`Download::MinimalRanges`]) or a plain pull of the primary
/// (`via_pull`). Whatever it answers, `a2` must not vanish without an
/// error: `b` withdraws its claim, every replica syncs until nothing
/// moves, and `a` reads `a1` and `a2`, live and opened afresh, and so
/// does `b`.
async fn own_unpublished_write<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
    via_pull: bool,
) -> Result<()> {
    let (mut a, mut b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    arrive(
        b.stack.primary(),
        &b.operator,
        pointer_at_nothing(&nowhere()),
    )
    .await?;
    b.stack.repoint(&b.operator).await?;
    b.bare_push().await?;

    a.write("a2").await?;
    assert_eq!(a.read().await?, ids(&["a1", "a2"]), "a reads its own write");
    let own = a.stack.pointed(&notes()).expect("a points the layer");

    if via_pull {
        a.pull().await?;
    } else {
        let synced = a.synced(Download::MinimalRanges).await;
        // The pull adopts by reference; the push cannot carry `b`'s
        // claim, so the sync fails with the push's error.
        assert!(
            matches!(
                &synced,
                Ok(()) | Err(SyncError::Push(PushError::Uncarried { .. }))
            ),
            "{synced:?}"
        );
    }
    let claims = a.claims().await?;
    if env::var("DIALOG_APART_TRACE").is_ok() {
        eprintln!(
            "PROBE via_pull {via_pull}: claims {claims:?}, reports {:?}, read {:?}",
            a.reports(),
            read(&a.stack, &a.operator)
                .await
                .map_err(|error| error.to_string())
        );
    }
    assert!(
        claims.iter().any(|claim| claim.tree == own.tree),
        "a's own claim, holding a2, is still in its primary: {claims:?}"
    );
    // Either the layer stands at `b`'s claim, blocked, and a read fails
    // naming it, or it stands at `a`'s own and reads a2.
    match read(&a.stack, &a.operator).await {
        Ok(read) => assert_eq!(read, ids(&["a1", "a2"]), "a reads its own write"),
        Err(error) => assert!(
            unread_layer(&Err::<(), _>(error), &nowhere()),
            "a read of a blocked layer names the claim"
        ),
    }

    arrive(
        b.stack.primary(),
        &b.operator,
        pointer_withdrawn(&nowhere()),
    )
    .await?;
    b.stack.repoint(&b.operator).await?;
    b.sync(Download::QueriedRanges).await?;
    let replicas = vec![a, b];
    quiesce(&replicas).await?;
    let mut replicas = replicas;
    let failures = unsettled(&mut replicas, &ids(&["a1", "a2"])).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    let mut drain = replicas.drain(..);
    a = drain.next().unwrap();
    b = drain.next().unwrap();
    assert_eq!(a.read().await?, ids(&["a1", "a2"]));
    assert_eq!(b.read().await?, ids(&["a1", "a2"]));
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_its_own_unpublished_write_under_a_superseding_claim_it_cannot_read() -> Result<()>
{
    for (value, via_pull) in [(5101, false), (5102, true)] {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        own_unpublished_write(
            apart(&seed, volatile_peers(&seed, 2).await).await?,
            via_pull,
        )
        .await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_its_own_unpublished_write_under_a_superseding_claim_it_cannot_read_on_the_filesystem()
-> Result<()> {
    for (value, via_pull) in [(5103, false), (5104, true)] {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        own_unpublished_write(
            apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?,
            via_pull,
        )
        .await?;
    }
    Ok(())
}

/// `b` writes [`MANY`] notes into the layer and pushes its primary, with
/// the tree, to a mirror no replica tracks; then publishes the head
/// alone to the origin. `a`, which reads a note of its own, syncs with
/// `mode`, twice. Under every mode but [`Download::MinimalRanges`] the
/// pull cannot bring the tree from the origin and fails with
/// `Unbrought` naming the layer and the tree, and nothing moves: head,
/// claims, reports, reads. Under `MinimalRanges` the sync's pull adopts
/// the head by reference, and the layer stands at `b`'s claim: a read
/// fails with `UnreadLayer` and a write with `LayerUnread`, naming it,
/// and nothing is written.
async fn mirror_only_in_a_mode<S: PeerSpace>(
    seed: &Seed,
    peers: Vec<(Peer<S, Session>, Peer<S>)>,
    mode: Download,
) -> Result<()> {
    let described = format!("{mode:?}");
    let (replicas, mirrors) = apart_mirrored(seed, peers, 1).await?;
    let (a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    let (notes_of_b, _) = many("b");
    b.commit(notes_of_b).await?;
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");
    let mirror = connect("mirror", mirrors[0].clone(), b.origin.did(), &b.operator).await?;
    let target = mirror.branch("main").open().perform(&b.operator).await?;
    b.stack
        .primary()
        .push()
        .to(&target)
        .perform(&b.operator)
        .await
        .map_err(|error| anyhow!("b pushes to the mirror: {error}"))?;
    b.bare_push().await?;
    let root = Blake3Hash::from(*theirs.tree.hash());
    assert!(
        !a.upstream_holds(&root).await?,
        "{described}: the origin does not hold b's tree"
    );

    if mode == Download::MinimalRanges {
        let head = a.stack.primary().revision();
        a.synced(mode.clone())
            .await
            .map_err(|error| anyhow!("{described}: a syncs: {error}"))?;
        assert_ne!(a.stack.primary().revision(), head, "{described}: adopted");
        let read = read(&a.stack, &a.operator).await;
        assert!(unread_layer(&read, &theirs.tree), "{described}: {read:?}");
        let head = a.stack.primary().revision();
        let written = a.attempt(noted("a2", true)).await;
        assert!(
            unwritable_layer(&written, &theirs.tree),
            "{described}: {written:?}"
        );
        assert_eq!(a.stack.primary().revision(), head, "{described}");
        return Ok(());
    }
    let before = state(&a).await?;
    for turn in ["first", "again"] {
        let synced = a.synced(mode.clone()).await;
        assert!(
            matches!(
                &synced,
                Err(SyncError::Pull(PullError::Unbrought { layer, tree, .. }))
                    if *layer == notes() && *tree == theirs.tree
            ),
            "{described}, {turn}: {synced:?}"
        );
        assert_eq!(
            state(&a).await?,
            before,
            "{described}, {turn}: nothing moved"
        );
        assert_eq!(a.read().await?, ids(&["a1"]), "{described}, {turn}");
        assert_eq!(
            a.stack.pointed(&notes()).map(|at| at.tree),
            before.1.first().map(|claim| claim.tree.clone()),
            "{described}, {turn}: the layer stands where it stood"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_follows_its_download_past_a_tree_only_an_untracked_mirror_holds() -> Result<()> {
    for (index, mode) in every_mode().into_iter().enumerate() {
        let seed = Seed::new(5110 + index as u64);
        let _entropy = seed.entropy();
        mirror_only_in_a_mode(&seed, volatile_peers(&seed, 2).await, mode).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_follows_its_download_past_a_tree_only_an_untracked_mirror_holds_on_the_filesystem()
-> Result<()> {
    for (index, mode) in every_mode().into_iter().enumerate() {
        let seed = Seed::new(5120 + index as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        mirror_only_in_a_mode(&seed, filesystem_peers(&seed, 2, root.path()).await?, mode).await?;
    }
    Ok(())
}

/// `b` publishes a head whose layer tree's root is upstream and blocks
/// under it are on no remote (as in `hole_in_a_mode`). `a`, holding no
/// tree of the layer, pulls it with [`Download::MinimalRanges`] and
/// [`Download::QueriedRanges`] (open question 2: the latter walks no tree
/// of the layer and adopts by reference). Either way, a read of the
/// layer never answers a partial or empty list: it fails with
/// `UnreadLayer` naming the layer, and a write into it with
/// `LayerUnread`, writing nothing.
async fn hole_by_reference<S: PeerSpace>(replicas: Vec<Apart<S>>, mode: Download) -> Result<()> {
    let described = format!("{mode:?}");
    let (a, b) = pair(replicas);
    let (notes_of_b, written) = many("b");
    b.commit(notes_of_b).await?;
    let bare = b.stack.pointed(&notes()).expect("b points the layer");
    b.bare_push().await?;
    b.write("z-last").await?;
    b.delta_push(&bare.tree).await?;
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");
    assert!(a.stack.pointed(&notes()).is_none(), "a holds no tree");
    let synced = a.synced(mode.clone()).await;
    if env::var("DIALOG_APART_TRACE").is_ok() {
        eprintln!("PROBE {described}: synced {synced:?}");
    }
    if mode != Download::MinimalRanges {
        // A replica with no tree of the layer may still be refused: the
        // ruling allows either, so long as nothing moves.
        if let Err(error) = &synced {
            assert!(
                matches!(error, SyncError::Pull(PullError::Unbrought { layer, .. }) if *layer == notes()),
                "{described}: {error:?}"
            );
            assert!(a.stack.pointed(&notes()).is_none(), "{described}");
            return Ok(());
        }
    }
    synced.map_err(|error| anyhow!("{described}: a syncs: {error}"))?;
    let read = read(&a.stack, &a.operator).await;
    if env::var("DIALOG_APART_TRACE").is_ok() {
        eprintln!("PROBE {described}: read {:?}", read.as_ref().map(Vec::len));
    }
    match &read {
        Ok(notes) => {
            let mut all = written.clone();
            all.push("z-last".into());
            all.sort();
            assert_eq!(
                notes, &all,
                "{described}: a read that answers answers every note"
            );
        }
        Err(_) => assert!(
            read.as_ref().err().is_some_and(|error| matches!(
                error.downcast_ref::<dialog_query::EvaluationError>(),
                Some(dialog_query::EvaluationError::UnreadLayer { layer, tree, .. })
                    if *layer == notes() && *tree == theirs.tree.to_string()
            )),
            "{described}: {read:?}"
        ),
    }
    let head = a.stack.primary().revision();
    let written = a.attempt(noted("a1", true)).await;
    if read.is_err() {
        assert!(
            matches!(&written, Err(CommitError::LayerUnread { layer, tree, .. })
                if *layer == notes() && *tree == theirs.tree),
            "{described}: {written:?}"
        );
        assert_eq!(a.stack.primary().revision(), head, "{described}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_never_reads_a_layer_adopted_over_a_hole_as_partial() -> Result<()> {
    for (index, mode) in [Download::MinimalRanges, Download::QueriedRanges]
        .into_iter()
        .enumerate()
    {
        let seed = Seed::new(5130 + index as u64);
        let _entropy = seed.entropy();
        hole_by_reference(apart(&seed, volatile_peers(&seed, 2).await).await?, mode).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_never_reads_a_layer_adopted_over_a_hole_as_partial_on_the_filesystem() -> Result<()> {
    for (index, mode) in [Download::MinimalRanges, Download::QueriedRanges]
        .into_iter()
        .enumerate()
    {
        let seed = Seed::new(5140 + index as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        hole_by_reference(
            apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?,
            mode,
        )
        .await?;
    }
    Ok(())
}
