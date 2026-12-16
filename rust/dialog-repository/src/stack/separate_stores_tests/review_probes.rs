//! The layers re-review's probes, kept as tests: a retraction in a
//! batch or beside a rule read is refused alike every run, the merge
//! blames the side whose tree names the missing block, and no push
//! leaves a claim on the remote that does not read through.

use super::*;
use crate::Revision;

/// The blocks of `tree` the remote does not hold, when it holds the
/// root: a remote that holds a root and not every block under it is not
/// closure-complete, and a delta pushed against that tree leaves a hole.
async fn remote_holes<S: PeerSpace>(
    replica: &Apart<S>,
    tree: &TreeReference,
) -> Result<Vec<Blake3Hash>> {
    let root = Blake3Hash::from(*tree.hash());
    if !replica.upstream_holds(&root).await? {
        return Ok(Vec::new());
    }
    let mut missing = Vec::new();
    for block in
        reachable_blocks(&replica.operator, replica.stack.primary().of(), once(root)).await?
    {
        if !replica.upstream_holds(&block).await? {
            missing.push(block);
        }
    }
    Ok(missing)
}

/// Every claim of the layer in `replica`'s primary head whose root the
/// remote holds, with the blocks under it the remote does not hold.
async fn claims_with_holes<S: PeerSpace>(replica: &Apart<S>) -> Result<Vec<String>> {
    let mut holes = Vec::new();
    for claim in replica.claims().await? {
        let missing = remote_holes(replica, &claim.tree).await?;
        if !missing.is_empty() {
            holes.push(format!(
                "{:?}: {} blocks missing",
                claim.tree,
                missing.len()
            ));
        }
    }
    Ok(holes)
}

/// M1 neighbour: a retraction in a batch, after a link that writes into
/// the primary, fails with `RetractionUnread`. A link that writes into
/// the layer meets the block, and the layer's newest claim does not
/// read: it is refused with `LayerUnread`, naming the layer, the tree
/// and the block, on every run, so no link retracts after it. Nothing is
/// published; once the blocks read, the note is there.
///
/// Before the maintainer's ruling of 2026-12-16, the link into the layer
/// landed beside the claim, which was passed over, and the link after it
/// that retracts failed with `RetractionUnread`.
async fn batch_retraction<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, _, failing, mut expected, branch, stack) = own_tree_beyond(replicas).await?;
    let own = stack.pointed(&notes()).expect("a points the layer").tree;
    let target = expected[MANY / 2].clone();
    let head = branch.revision();
    // Link one into the primary, link two retracts.
    let first = stack
        .transaction()
        .assert(tagged("batch-1"))
        .commit()
        .perform(&failing)
        .await?;
    let second = first
        .transaction()
        .assert(noted(&target, false))
        .commit()
        .perform(&failing)
        .await;
    let second = second.map(|_| ());
    // A later link of a batch cannot write a durable layer at all yet
    // (`UnboundLayer`, dialog-db/dialog-db#1039): until it can, what
    // must hold is that the retraction never lands and is never the
    // retry signal. Narrow both asserts to `RetractionUnread` with #1039.
    assert!(
        retraction_unread(&second, &own)
            || matches!(&second, Err(CommitError::UnboundLayer { .. })),
        "link two: {}",
        shown(&second)
    );
    // Link one writes a note into the layer. Run as a caller runs a
    // batch refused as stale: again from the start.
    for run in ["first", "second", "third"] {
        let first = stack
            .transaction()
            .assert(noted("z-batch", true))
            .commit()
            .perform(&failing)
            .await
            .map(|_| ());
        assert!(
            matches!(
                &first,
                Err(CommitError::LayerUnread { layer, tree, reason })
                    if *layer == notes() && *tree == own && reason.contains("blake3#")
            ),
            "{run}: link one into the layer: {}",
            shown(&first)
        );
    }
    branch.refresh(&failing).await?;
    assert_eq!(branch.revision(), head, "nothing was published");
    a.reopen().await?;
    a.sync(Download::QueriedRanges).await?;
    expected.sort();
    assert_eq!(a.read().await?, expected);
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_retraction_in_a_batch() -> Result<()> {
    let seed = Seed::new(4101);
    let _entropy = seed.entropy();
    batch_retraction(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_refuses_a_retraction_in_a_batch_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(4102);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    batch_retraction(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// M1 neighbour: a commit that fires a rule whose body reads a range of
/// the layer's tree that does not read through (the path that is still
/// refused with `VersionMismatch` and run again) and, in the same
/// commit, retracts a note of that tree. Through an `Invocation`, which
/// runs it again by itself, and through a `StackTransaction` run as a
/// caller runs one refused as stale: no run lands. Once the commit has
/// met the block, the layer stands at a claim that does not read, its
/// newest, so the run after it is refused as one whose rule reads that
/// layer, with `UnreadLayer` naming the layer, the tree and the block.
/// Once the blocks read, the note is there.
///
/// Before the maintainer's ruling of 2026-12-16, the claim was passed
/// over, the rule read the layer as empty, and the run after it failed
/// with `RetractionUnread`.
async fn rule_and_retraction<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
    invocation: bool,
) -> Result<()> {
    let (mut a, _) = pair(replicas);
    let (notes_of_a, written) = many("a");
    a.commit(notes_of_a).await?;
    let mut rule = Changes::new();
    seen_note()?.assert(&mut rule);
    arrive(a.stack.primary(), &a.operator, rule).await?;
    a.stack.repoint(&a.operator).await?;
    a.sync(Download::QueriedRanges).await?;
    let own = a.stack.pointed(&notes()).expect("a points the layer");
    let root = Blake3Hash::from(*own.tree.hash());
    let recording = Failing::new(a.operator.clone());
    let branch = a
        .repository
        .branch("main")
        .open()
        .perform(&recording)
        .await?;
    let stack = branch.stack().perform(&recording).await?;
    stack
        .transaction()
        .assert(tagged("plain"))
        .commit()
        .publish()
        .perform(&recording)
        .await?;
    let own_reads = recording.asked();
    let beyond: Vec<Blake3Hash> =
        reachable_blocks(&a.operator, a.stack.primary().of(), once(root.clone()))
            .await?
            .into_iter()
            .filter(|block| *block != root && !own_reads.contains(block))
            .collect();
    assert!(!beyond.is_empty());
    let failing = Failing::new(a.operator.clone());
    for block in &beyond {
        failing.fault(block.clone(), Fault::Absent);
    }
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    let head = branch.revision();
    let mut pings = Changes::new();
    for id in [&written[0], &written[MANY / 2], &written[MANY - 1]] {
        pings.merge(ping(id));
    }
    let target = written[MANY / 3].clone();
    let mut changes = pings.clone();
    changes.merge(noted(&target, false));
    // A commit refused as one whose rule reads the layer, standing at a
    // claim that does not read: the error names the layer, the tree and
    // a block of it that no store holds.
    let unread = |outcome: &Result<(), CommitError>| {
        beyond.iter().any(|block| {
            let block = block.as_bytes().to_base58();
            matches!(
                outcome,
                Err(CommitError::Fact(DialogCorpusError::UnreadLayer { layer, tree, reason }))
                    if *layer == notes() && *tree == own.tree.to_string() && reason.contains(&block)
            )
        })
    };
    let mut outcomes = Vec::new();
    if invocation {
        let outcome = stack.assert(changes).perform(&failing).await.map(|_| ());
        outcomes.push(shown(&outcome));
        assert!(unread(&outcome), "{}", shown(&outcome));
    } else {
        for run in ["first", "second", "third"] {
            let outcome = stack
                .transaction()
                .assert(changes.clone())
                .commit()
                .publish()
                .perform(&failing)
                .await
                .map(|_| ());
            outcomes.push(format!("{run}: {}", shown(&outcome)));
            if run == "first" {
                // The first run meets the block, and is refused as one
                // whose layers moved under it.
                assert!(
                    matches!(
                        &outcome,
                        Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
                    ),
                    "{outcomes:?}"
                );
            } else {
                assert!(unread(&outcome), "{outcomes:?}");
            }
        }
    }
    branch.refresh(&failing).await?;
    assert_eq!(branch.revision(), head, "nothing written: {outcomes:?}");
    a.reopen().await?;
    a.sync(Download::QueriedRanges).await?;
    let mut expected = written.clone();
    expected.sort();
    assert_eq!(a.read().await?, expected, "{outcomes:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_retraction_beside_a_rule_read_in_an_invocation() -> Result<()> {
    let seed = Seed::new(4103);
    let _entropy = seed.entropy();
    rule_and_retraction(apart(&seed, volatile_peers(&seed, 2).await).await?, true).await
}

#[dialog_common::test]
async fn it_refuses_a_retraction_beside_a_rule_read_in_an_invocation_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(4104);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    rule_and_retraction(
        apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?,
        true,
    )
    .await
}

#[dialog_common::test]
async fn it_refuses_a_retraction_beside_a_rule_read_in_a_transaction() -> Result<()> {
    let seed = Seed::new(4105);
    let _entropy = seed.entropy();
    rule_and_retraction(apart(&seed, volatile_peers(&seed, 2).await).await?, false).await
}

/// The setup of the fixer's `own_merge_unread`: `c`, `d` write and sync,
/// `a` writes [`MANY`] notes and never syncs, then syncs through `failing`
/// under which every block of its tree is absent except those it reads
/// as it opens and as it reads its tree's history. The sync's pull
/// lands and its push, which cannot carry `ours`, is refused with
/// `Uncarried`, publishing nothing: the sync returns that refusal.
/// Answers `a`, `c`, `d`, the env, `a`'s notes, the tree `ours`, and the
/// branch and stack opened through `failing`, after the sync.
///
/// Before the maintainer's ruling of 2026-12-16, the expectation was a
/// sync that landed whole.
#[allow(clippy::type_complexity)]
async fn own_merge_synced<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
) -> Result<(
    Apart<S>,
    Apart<S>,
    Apart<S>,
    Failing<Peer<S, Session>>,
    Vec<String>,
    Revision,
    crate::Branch,
    Stack,
)> {
    let mut drain = replicas.into_iter();
    let (a, c, d) = (
        drain.next().unwrap(),
        drain.next().unwrap(),
        drain.next().unwrap(),
    );
    c.write("c1").await?;
    c.sync(Download::QueriedRanges).await?;
    d.write("d1").await?;
    d.sync(Download::QueriedRanges).await?;
    let (notes_of_a, expected) = many("a");
    a.commit(notes_of_a).await?;
    let ours = a.stack.pointed(&notes()).expect("a points the layer");
    let root = Blake3Hash::from(*ours.tree.hash());
    let recording = Failing::new(a.operator.clone());
    let branch = a
        .repository
        .branch("main")
        .open()
        .perform(&recording)
        .await?;
    branch.stack().perform(&recording).await?;
    context_of(
        &ours,
        &ContextCache::with_capacity(64),
        &Subject::from(a.stack.primary().of().clone()),
        crate::erased(&recording),
    )
    .await?;
    let read_here = recording.asked();
    let beyond: Vec<Blake3Hash> =
        reachable_blocks(&a.operator, a.stack.primary().of(), once(root.clone()))
            .await?
            .into_iter()
            .filter(|block| *block != root && !read_here.contains(block))
            .collect();
    assert!(!beyond.is_empty());
    let failing = Failing::new(a.operator.clone());
    for block in &beyond {
        failing.fault(block.clone(), Fault::Absent);
    }
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    let upstream = a.origin.branch("main").open().perform(&a.operator).await?;
    let published = upstream.fetch().perform(&a.operator).await?;
    let synced = stack.sync(Download::QueriedRanges).perform(&failing).await;
    // The pull lands; the push cannot carry `ours`, whose blocks no store
    // `a` reaches holds, and the sync returns its refusal.
    assert!(
        matches!(
            &synced,
            Err(SyncError::Push(PushError::Uncarried { layer, tree, .. }))
                if *layer == notes() && *tree == ours.tree
        ),
        "{synced:?}"
    );
    assert_eq!(
        upstream.fetch().perform(&a.operator).await?,
        published,
        "the refused push published nothing"
    );
    assert!(failing.failed() > 0, "the merge read into `ours`");
    Ok((a, c, d, failing, expected, ours, branch, stack))
}

/// S1 blame direction: the merge of a sync builds on `a`'s own
/// revision, whose tree does not read through, and the rival names no
/// block of it. The layer must point at the rival, with `ours` beside it,
/// and read the rival's notes.
async fn own_merge_blame<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, _c, _d, failing, _, ours, branch, stack) = own_merge_synced(replicas).await?;
    branch.refresh(&failing).await?;
    let head = branch.revision().expect("a head");
    let claims = pointed(
        &branch.archive(),
        &head.tree,
        &notes(),
        crate::erased(&failing),
    )
    .await?;
    assert!(
        claims.iter().any(|claim| claim.tree == ours.tree),
        "`ours` stands beside the rival: {claims:?}"
    );
    assert_ne!(
        stack.pointed(&notes()).map(|revision| revision.tree),
        Some(ours.tree.clone()),
        "the layer points at the rival, not at `ours`: {:?}",
        a_reports(&stack)
    );
    let read = read(&stack, &a.operator).await?;
    assert!(
        read.contains(&"c1".to_string()) && read.contains(&"d1".to_string()),
        "{read:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_blames_the_side_whose_tree_names_the_block() -> Result<()> {
    let seed = Seed::new(3157);
    let _entropy = seed.entropy();
    own_merge_blame(apart(&seed, volatile_peers(&seed, 3).await).await?).await
}

#[dialog_common::test]
async fn it_blames_the_side_whose_tree_names_the_block_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(3158);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    own_merge_blame(apart(&seed, filesystem_peers(&seed, 3, root.path()).await?).await?).await
}

/// The convergence failure: after the sync of [`own_merge_synced`], and
/// after every later sync, no claim the remote's head holds names a tree
/// whose root the remote holds and some block under which it does not;
/// once `a` reads its blocks again, the replicas converge.
async fn own_merge_closure<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, c, d, _failing, mut expected, _ours, _branch, _stack) =
        own_merge_synced(replicas).await?;
    let mut steps = Vec::new();
    a.reopen().await?;
    steps.push(format!(
        "after a's sync through the faults: {:?}",
        claims_with_holes(&a).await?
    ));
    let mut replicas = vec![a, c, d];
    for round in 0..4 {
        for replica in &replicas {
            let synced = replica.sync(Download::QueriedRanges).await;
            steps.push(format!(
                "round {round}, {} syncs: {:?}; holes {:?}",
                replica.name,
                synced.as_ref().map_err(|error| error.to_string()),
                claims_with_holes(replica).await?
            ));
        }
    }
    let holey: Vec<&String> = steps
        .iter()
        .filter(|step| step.contains("blocks missing"))
        .collect();
    assert!(holey.is_empty(), "{}", steps.join("\n"));
    expected.extend(ids(&["c1", "d1"]));
    expected.sort();
    let failures = unsettled(&mut replicas, &expected).await?;
    assert!(
        failures.is_empty(),
        "{}\n{}",
        failures.join("\n"),
        steps.join("\n")
    );
    Ok(())
}

#[dialog_common::test]
async fn it_pushes_no_claim_the_remote_cannot_read_through() -> Result<()> {
    let seed = Seed::new(3157);
    let _entropy = seed.entropy();
    own_merge_closure(apart(&seed, volatile_peers(&seed, 3).await).await?).await
}

#[dialog_common::test]
async fn it_pushes_no_claim_the_remote_cannot_read_through_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(3158);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    own_merge_closure(apart(&seed, filesystem_peers(&seed, 3, root.path()).await?).await?).await
}

/// S1 blame direction on the write path: `a`'s own claim `ours` (never
/// synced, [`MANY`] notes) and the rival `c` and `d` merged stand
/// contested in `a`'s primary after a plain pull. Every block of `ours`
/// is absent except what the open, the read of its history and a write
/// of `a0001x` on `ours` alone read. `a` writes `a0001x`: the write's
/// merge builds on `ours` (the side holding `a`'s own latest revision)
/// and cannot read through it where the rival's notes go. The side
/// whose tree names the block is `ours`: the write must land on the
/// rival, `ours` beside, and the layer must read the rival's notes and
/// the write, through the same store.
///
/// With the old blame (the side merged in now), the rival was left out,
/// the write landed on `ours`, and the layer stood on a tree that does
/// not read through.
async fn own_merge_write<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let mut drain = replicas.into_iter();
    let (a, c, d) = (
        drain.next().unwrap(),
        drain.next().unwrap(),
        drain.next().unwrap(),
    );
    c.write("c1").await?;
    c.sync(Download::QueriedRanges).await?;
    d.write("d1").await?;
    d.sync(Download::QueriedRanges).await?;
    let (notes_of_a, _) = many("a");
    a.commit(notes_of_a).await?;
    let ours = a.stack.pointed(&notes()).expect("a points the layer");
    let root = Blake3Hash::from(*ours.tree.hash());
    let recording = Failing::new(a.operator.clone());
    let branch = a
        .repository
        .branch("main")
        .open()
        .perform(&recording)
        .await?;
    let stack = branch.stack().perform(&recording).await?;
    let staged = stack
        .transaction()
        .assert(noted("a0001x", true))
        .commit()
        .perform(&recording)
        .await?;
    drop(staged);
    context_of(
        &ours,
        &ContextCache::with_capacity(64),
        &Subject::from(a.stack.primary().of().clone()),
        crate::erased(&recording),
    )
    .await?;
    let read_here = recording.asked();
    let beyond: Vec<Blake3Hash> =
        reachable_blocks(&a.operator, a.stack.primary().of(), once(root.clone()))
            .await?
            .into_iter()
            .filter(|block| *block != root && !read_here.contains(block))
            .collect();
    assert!(!beyond.is_empty());
    a.pull().await?;
    let failing = Failing::new(a.operator.clone());
    for block in &beyond {
        failing.fault(block.clone(), Fault::Absent);
    }
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    let written = stack
        .transaction()
        .assert(noted("a0001x", true))
        .commit()
        .publish()
        .perform(&failing)
        .await;
    let written = match written {
        Err(CommitError::Publish(PublishError::VersionMismatch { .. })) => stack
            .transaction()
            .assert(noted("a0001x", true))
            .commit()
            .publish()
            .perform(&failing)
            .await
            .map(|_| ()),
        other => other.map(|_| ()),
    };
    assert!(written.is_ok(), "{}", shown(&written));
    assert!(failing.failed() > 0, "the write's merge met the block");
    let stands = stack.pointed(&notes()).map(|revision| revision.tree);
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from("doc/note".parse::<Relation>().unwrap()))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    )
    .with_layer(Term::Constant(Value::Entity(notes())));
    let read: Result<Vec<String>, String> = stack
        .query()
        .select(query)
        .perform(&failing)
        .try_vec()
        .await
        .map(|claims: Vec<dialog_query::Claim>| {
            claims
                .iter()
                .filter_map(|claim| match &claim.is {
                    Value::String(text) => text.strip_prefix("from ").map(str::to_string),
                    _ => None,
                })
                .collect()
        })
        .map_err(|error| error.to_string());
    assert!(
        matches!(&read, Ok(read) if read.contains(&"c1".to_string())
            && read.contains(&"d1".to_string())
            && read.contains(&"a0001x".to_string())),
        "stands at ours: {}; reads {read:?}; reports {:?}",
        stands == Some(ours.tree.clone()),
        a_reports(&stack)
    );
    Ok(())
}

#[dialog_common::test]
async fn it_blames_ours_on_the_write_path() -> Result<()> {
    let seed = Seed::new(4111);
    let _entropy = seed.entropy();
    own_merge_write(apart(&seed, volatile_peers(&seed, 3).await).await?).await
}

#[dialog_common::test]
async fn it_blames_ours_on_the_write_path_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(4112);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    own_merge_write(apart(&seed, filesystem_peers(&seed, 3, root.path()).await?).await?).await
}
