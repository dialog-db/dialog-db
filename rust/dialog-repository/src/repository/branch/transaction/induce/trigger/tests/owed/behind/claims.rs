//! A layer two replicas moved is pointed at two trees, and one of them may not
//! read: what the other brings fires at once, and once the first reads, only
//! what the effects did not run over does.

use super::*;

/// [`point_at`] beside the claims the layer has: the pointer as a pull of
/// another replica's leaves it.
pub(super) async fn point_beside<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    layer: &str,
    minted: &Revision,
) -> Result<()> {
    let layer: Entity = layer.parse()?;
    let many = Cardinality::Many;
    let mut pointer = Changes::new();
    let named = revision_entity(minted);
    pointer.associate(branch_revision_attr(), layer.clone(), named, many);
    pointer.associate(branch_tree_attr(), layer, tree_value(&minted.tree), many);
    arrive(branch, operator, pointer).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// Commits that read everything, and how often each document fired by the
/// end of them.
async fn told<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<Vec<(String, usize)>> {
    HeldCaches::of(operator).clear();
    let mut counts = BTreeMap::new();
    for at in 0..3 {
        count(branch, operator, &mut counts).await?;
        stacked!(branch, operator, note(&format!("doc:3{at}"))?);
    }
    count(branch, operator, &mut counts).await?;
    Ok(counts.into_iter().collect())
}

/// Each of `documents` fired once.
fn once_each(documents: &[&str]) -> Vec<(String, usize)> {
    documents.iter().map(|of| (row(of, "a"), 1)).collect()
}

/// The layer the facts arrive in: what the claim that does not read holds of
/// an earlier tree fired before, and does not again. Neither does it where
/// this replica writes into the layer meanwhile.
async fn facts<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let titled = ["doc:1", "doc:2", "doc:3", "doc:4", "doc:5"];
    for (newest_reads, all) in [(true, true), (true, false), (false, true), (false, false)] {
        for writes in [false, true] {
            // A layer standing at the claim that does not read takes no write.
            if writes && !newest_reads {
                continue;
            }
            let case =
                format!("the newest reads: {newest_reads}, all do: {all}, written into: {writes}");
            let name = format!("facts-{newest_reads}-{writes}-{all}");
            let branch = layered(&repo, &operator, &name, &titled).await?;
            stacked!(branch, &operator, named_effect("kept", NOTES)?);
            let line = format!("{name}-line");
            let first = mint_apart(&repo, &operator, &line, done(&["doc:1"])?).await?;
            point(&branch, &operator, &first).await?;
            stacked!(branch, &operator, note("doc:6")?);
            assert_eq!(
                fired(&branch, &operator).await?,
                [row("doc:1", "a")],
                "{case}"
            );

            let later = mint_apart(&repo, &operator, &line, done(&["doc:2"])?).await?;
            let apart = format!("{name}-apart");
            let apart = mint_apart(&repo, &operator, &apart, done(&["doc:3"])?).await?;
            let (one, other) = match newest_reads {
                true => (&later, &apart),
                false => (&apart, &later),
            };
            point(&branch, &operator, one).await?;
            point_beside(&branch, &operator, NOTES, other).await?;
            let away = [(root(&later), Fault::Away)];
            let away = &away[usize::from(all)..];
            for of in ["doc:4", "doc:5"] {
                let change = match writes {
                    true => write(NOTES, "cmd/done", of, "a")?,
                    false => note(of)?,
                };
                commit_without(&repo, &operator, &name, away, change).await?;
            }
            let mut fires = vec!["doc:2", "doc:3"];
            if writes {
                fires.extend(["doc:4", "doc:5"]);
            }
            assert_eq!(told(&branch, &operator).await?, once_each(&fires), "{case}");
        }
    }
    Ok(())
}

/// The layer the effect is stored in: an effect held only by the claim that
/// does not read runs, once it does, over what came since it last ran.
async fn effects<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let titled = ["doc:1", "doc:2", "doc:3", "doc:4"];
    // With the newest standing apart and both read, the effect is on the side
    // of the layer that is not (#1445).
    for (newest_reads, all) in [(true, false), (false, true), (false, false)] {
        let case = format!("the newest reads: {newest_reads}, all do: {all}");
        let name = format!("effects-{newest_reads}-{all}");
        let branch = layered(&repo, &operator, &name, &titled).await?;
        let line = format!("{name}-line");
        let rule = named_effect("kept", NOTES)?;
        let first = mint_apart(&repo, &operator, &line, rule).await?;
        point_at(&branch, &operator, OTHER, &first).await?;
        let arriving = format!("{name}-notes");
        let notes = mint_apart(&repo, &operator, &arriving, done(&["doc:1"])?).await?;
        point(&branch, &operator, &notes).await?;
        stacked!(branch, &operator, note("doc:6")?);
        assert_eq!(
            fired(&branch, &operator).await?,
            [row("doc:1", "a")],
            "{case}"
        );

        let later = mint_apart(&repo, &operator, &line, note("doc:7")?).await?;
        let apart = format!("{name}-apart");
        let apart = mint_apart(&repo, &operator, &apart, note("doc:8")?).await?;
        let (one, other) = match newest_reads {
            true => (&later, &apart),
            false => (&apart, &later),
        };
        point_at(&branch, &operator, OTHER, one).await?;
        point_beside(&branch, &operator, OTHER, other).await?;
        let away = [(root(&later), Fault::Away)];
        let away = &away[usize::from(all)..];
        for of in ["doc:2", "doc:3"] {
            let notes = mint_apart(&repo, &operator, &arriving, done(&[of])?).await?;
            point(&branch, &operator, &notes).await?;
            commit_without(&repo, &operator, &name, away, note(of)?).await?;
        }
        // Written by this replica into the part that reads.
        if newest_reads {
            let change = write(OTHER, "doc/body", "doc:9", "b")?;
            commit_without(&repo, &operator, &name, away, change).await?;
        }
        let notes = mint_apart(&repo, &operator, &arriving, done(&["doc:4"])?).await?;
        point(&branch, &operator, &notes).await?;
        assert_eq!(
            told(&branch, &operator).await?,
            once_each(&["doc:2", "doc:3", "doc:4"]),
            "{case}"
        );
    }
    Ok(())
}

/// A layer that reads in part, at the tree that holds an effect, and then not
/// at all: the effect runs in the first commit and not in the second, and once
/// the layer reads fires on what the second brought, and not again on the
/// first's.
async fn in_turn<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let titled = ["doc:1", "doc:2", "doc:3"];
    let branch = layered(&repo, &operator, "in-turn", &titled).await?;
    let first = mint_apart(&repo, &operator, "first", named_effect("kept", NOTES)?).await?;
    let second = mint_apart(&repo, &operator, "second", note("doc:7")?).await?;
    // The layer is read at the one it was pointed at last.
    point_at(&branch, &operator, OTHER, &second).await?;
    point_beside(&branch, &operator, OTHER, &first).await?;

    let other = [(root(&second), Fault::Away)];
    let both = [(root(&second), Fault::Away), (root(&first), Fault::Away)];
    let none = [];
    let mut fires = Vec::new();
    for (of, away) in [("doc:1", &other[..]), ("doc:2", &both), ("doc:3", &none)] {
        let notes = mint_apart(&repo, &operator, "arriving", done(&[of])?).await?;
        point(&branch, &operator, &notes).await?;
        commit_without(&repo, &operator, "in-turn", away, note(of)?).await?;
        HeldCaches::of(&operator).clear();
        fires.push(of);
    }
    assert_eq!(told(&branch, &operator).await?, once_each(&fires));
    Ok(())
}

/// The tree that read goes away, and one that holds the effect comes: whether
/// the effect ran over what came before cannot be told until the first reads
/// again, so it waits, and then fires once.
async fn swapped<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let titled = ["doc:1", "doc:2"];
    let branch = layered(&repo, &operator, "swapped", &titled).await?;
    let rule = mint_apart(&repo, &operator, "line", named_effect("kept", NOTES)?).await?;
    point_at(&branch, &operator, OTHER, &rule).await?;
    stacked!(branch, &operator, note("doc:6")?);

    let apart = mint_apart(&repo, &operator, "apart", note("doc:7")?).await?;
    point_beside(&branch, &operator, OTHER, &apart).await?;
    let notes = mint_apart(&repo, &operator, "arriving", done(&["doc:1"])?).await?;
    point(&branch, &operator, &notes).await?;
    let away = [(root(&rule), Fault::Away)];
    commit_without(&repo, &operator, "swapped", &away, note("doc:1")?).await?;
    HeldCaches::of(&operator).clear();

    let later = mint_apart(&repo, &operator, "line", note("doc:8")?).await?;
    point_beside(&branch, &operator, OTHER, &later).await?;
    let notes = mint_apart(&repo, &operator, "arriving", done(&["doc:2"])?).await?;
    point(&branch, &operator, &notes).await?;
    let away = [(root(&rule), Fault::Away), (root(&apart), Fault::Away)];
    commit_without(&repo, &operator, "swapped", &away, note("doc:2")?).await?;
    let fires = once_each(&["doc:1", "doc:2"]);
    assert_eq!(told(&branch, &operator).await?, fires);
    Ok(())
}

/// Whatever the order in which layers are pointed at one more tree, go away
/// in part or whole and come back, no document fires twice, and one that
/// fires while everything reads fires as well where some of it did not.
///
/// A layer standing at several trees is read at one of them, so what an
/// effect finds there is not all it holds (#1445): the same order with
/// everything read is the measure, not every document.
async fn rival_orders<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let (mut ran, mut wrong) = (0, Vec::new());
    for seed in SEEDS {
        let read = Box::pin(order(&repo, &operator, seed, Pointing::RivalsRead)).await?;
        let told = Box::pin(order(&repo, &operator, seed, Pointing::Rivals)).await?;
        let (Some(read), Some(told)) = (read, told) else {
            continue;
        };
        ran += 1;
        for (at, (count, read)) in told.counts.iter().zip(&read.counts).enumerate() {
            if *count > 1 || count < read {
                let steps = &told.steps;
                wrong.push(format!(
                    "{seed}: doc:{at} fired {count}, not {read}, {steps}"
                ));
            }
        }
    }
    assert!(ran > 0);
    assert!(wrong.is_empty(), "of {ran} orders: {wrong:#?}");
    Ok(())
}

on_both_providers! {
    facts:
        it_fires_once_what_two_claims_brought_on_a_volatile_replica,
        it_fires_once_what_two_claims_brought_on_a_filesystem_replica;
    effects:
        it_runs_an_effect_one_of_two_claims_holds_on_a_volatile_replica,
        it_runs_an_effect_one_of_two_claims_holds_on_a_filesystem_replica;
    in_turn:
        it_runs_what_was_in_part_and_then_away_on_a_volatile_replica,
        it_runs_what_was_in_part_and_then_away_on_a_filesystem_replica;
    swapped:
        it_loses_nothing_when_one_claim_goes_and_another_comes_on_a_volatile_replica,
        it_loses_nothing_when_one_claim_goes_and_another_comes_on_a_filesystem_replica;
    rival_orders:
        it_fires_once_in_any_order_of_claims_on_a_volatile_replica,
        it_fires_once_in_any_order_of_claims_on_a_filesystem_replica;
}
