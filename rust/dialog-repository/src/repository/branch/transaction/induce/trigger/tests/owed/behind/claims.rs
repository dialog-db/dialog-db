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

/// Another layer is pointed at one more tree, which stays away, once the
/// effects of a layer in part have run over different trees of it. They do not
/// wait for it: what else arrives fires at once. Should it read after all,
/// each effect fires on what it brought that it did not run over.
///
/// The effects' layer is moved before each commit, as in [`one_of_three`].
async fn beside_one_away<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let titled = ["doc:1", "doc:2", "doc:3", "doc:4", "doc:5", "doc:6"];
    let away = |minted: &Revision| (root(minted), Fault::Away);
    for on in [NOTES, THIRD] {
        for in_first in [true, false] {
            for (slept, whole) in [(false, true), (true, true), (true, false), (false, false)] {
                let case = format!("on {on}, in the first: {in_first}, {slept}, {whole}");
                let name = format!("{}-{in_first}-{slept}-{whole}", &on[7..]);
                let branch = layered(&repo, &operator, &name, &titled).await?;
                let mint = async |line: &str, changes: Changes| {
                    mint_apart(&repo, &operator, &format!("{name}-{line}"), changes).await
                };
                let rule = named_effect("kept", on)?;
                let (one, two) = match in_first {
                    true => (rule, note("doc:7")?),
                    false => (note("doc:7")?, rule),
                };
                let (first, second) = (mint("one", one).await?, mint("two", two).await?);
                let third = mint("third", note("doc:8")?).await?;
                point_at(&branch, &operator, THIRD, &third).await?;
                point_at(&branch, &operator, OTHER, &second).await?;
                point_beside(&branch, &operator, OTHER, &first).await?;
                let mut counts = BTreeMap::new();
                let mut changes = note("doc:9")?;
                let mut stood = vec![first.clone()];

                let mut arrive = async |third: Option<&str>, notes, blocks: &[_], extra: bool| {
                    let mut blocks = blocks.to_vec();
                    let moved = mint("one", note("doc:7")?).await?;
                    point_beside(&branch, &operator, OTHER, &moved).await?;
                    stood.push(moved);
                    if blocks.contains(&away(&first)) {
                        blocks = stood.iter().map(away).collect();
                        blocks.push(away(&second));
                    }
                    if let Some(of) = third {
                        // One that goes away leaves the layer standing at
                        // the tree before it.
                        let line = if extra { "third-apart" } else { "third" };
                        let minted = mint(line, done(&[of])?).await?;
                        point_at(&branch, &operator, THIRD, &minted).await?;
                        if extra {
                            blocks.push(away(&minted));
                            let stands = mint("third", note("doc:8")?).await?;
                            point_beside(&branch, &operator, THIRD, &stands).await?;
                        }
                    }
                    let notes = mint("notes", done(&[notes])?).await?;
                    point(&branch, &operator, &notes).await?;
                    let commit = commit_without(&repo, &operator, &name, &blocks, changes.clone());
                    commit.await.with_context(|| case.clone())?;
                    HeldCaches::of(&operator).clear();
                    let branch = repo.branch(&name).open().perform(&operator).await?;
                    let stack = branch.stack().perform(&operator).await?;
                    let rows = seen(&stack, &operator, Some(LOG)).await?;
                    changes = note("doc:9")?;
                    changes.merge(taken(&rows)?);
                    for row in rows {
                        *counts.entry(row).or_insert(0) += 1;
                    }
                    Ok::<_, anyhow::Error>((blocks.pop(), counts.clone()))
                };
                let part = [away(&second)];
                let none = [away(&second), away(&first)];
                arrive(None, "doc:9", &part, false).await?;
                arrive(Some("doc:1"), "doc:2", &part, false).await?;
                // What fired is taken out while every layer stands at a tree
                // that reads: a retraction reads each.
                arrive(None, "doc:9", &part, false).await?;
                let blocks = if slept { &none[..] } else { &part };
                let (gone, _) = arrive(Some("doc:3"), "doc:4", blocks, true).await?;
                let gone = gone.expect("the tree that goes away");
                let blocks = [away(&second), gone];
                let blocks = &blocks[usize::from(whole)..];
                arrive(None, "doc:5", blocks, false).await?;
                let (_, now) = arrive(None, "doc:6", blocks, false).await?;
                if on == NOTES && (in_first || whole) {
                    let fires = once_each(&["doc:2", "doc:4", "doc:5", "doc:6"]);
                    assert_eq!(now.into_iter().collect::<Vec<_>>(), fires, "{case}");
                }
                HeldCaches::of(&operator).clear();
                let moved = mint("one", note("doc:7")?).await?;
                point_beside(&branch, &operator, OTHER, &moved).await?;
                stacked!(branch, &operator, changes);
                for (row, times) in told(&branch, &operator).await? {
                    *counts.entry(row).or_insert(0) += times;
                }
                let fires = match on {
                    NOTES => once_each(&["doc:2", "doc:4", "doc:5", "doc:6"]),
                    _ => once_each(&["doc:1", "doc:3"]),
                };
                assert_eq!(counts.into_iter().collect::<Vec<_>>(), fires, "{case}");
            }
        }
    }
    Ok(())
}

/// Another layer is pointed at a tree that never reads, once the effects of a
/// layer at two trees stand behind. They go on as those of a layer at one tree
/// do: what came meanwhile fires at the first commit at which the layer reads.
async fn beside_one_gone<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let titled = ["doc:1", "doc:2", "doc:3", "doc:4", "doc:5"];
    for two in [false, true] {
        let name = format!("gone-{two}");
        let branch = layered(&repo, &operator, &name, &titled).await?;
        let mint = async |line: &str, changes: Changes| {
            mint_apart(&repo, &operator, &format!("{name}-{line}"), changes).await
        };
        let first = mint("first", named_effect("kept", PRIMARY)?).await?;
        let second = mint("second", note("doc:17")?).await?;
        let (mut half, mut whole) = (Vec::new(), vec![(root(&first), Fault::Away)]);
        if two {
            point_at(&branch, &operator, OTHER, &second).await?;
            point_beside(&branch, &operator, OTHER, &first).await?;
            half.push((root(&second), Fault::Away));
            whole.push((root(&second), Fault::Away));
        } else {
            point_at(&branch, &operator, OTHER, &first).await?;
        }
        stacked!(branch, &operator, named_effect("unrelated", NOTES)?);
        let notes = mint("notes", note("doc:21")?).await?;
        point(&branch, &operator, &notes).await?;
        commit_without(&repo, &operator, &name, &half, done(&["doc:1"])?).await?;
        commit_without(&repo, &operator, &name, &whole, done(&["doc:2"])?).await?;
        HeldCaches::of(&operator).clear();
        branch.refresh(&operator).await?;

        let notes = mint("notes", note("doc:23")?).await?;
        point(&branch, &operator, &notes).await?;
        for at in 2..titled.len() {
            for fault in [Fault::Away, Fault::Absent] {
                let changes = match fault {
                    Fault::Away => done(&titled[at..=at])?,
                    _ => note("doc:24")?,
                };
                let gone = [(root(&notes), fault)];
                commit_without(&repo, &operator, &name, &gone, changes).await?;
                HeldCaches::of(&operator).clear();
                let branch = repo.branch(&name).open().perform(&operator).await?;
                let stack = branch.stack().perform(&operator).await?;
                let fires: Vec<String> = titled[..=at].iter().map(|of| row(of, "a")).collect();
                assert_eq!(seen(&stack, &operator, Some(LOG)).await?, fires, "{name}");
            }
        }
    }
    Ok(())
}

/// A layer pointed at three trees, of which one never reads, and the one that
/// holds the effect goes away for a commit: the effect fires on what that
/// commit brought once it is back, and not again on what it ran over before.
///
/// The layer is moved before each commit: an effect at a tree it does not
/// stand at is found only then (#1445).
async fn one_of_three<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let titled = ["doc:1", "doc:2", "doc:3", "doc:4"];
    let branch = layered(&repo, &operator, "three", &titled).await?;
    let never = mint_apart(&repo, &operator, "never", note("doc:7")?).await?;
    let rule = mint_apart(&repo, &operator, "rule", named_effect("kept", NOTES)?).await?;
    let last = mint_apart(&repo, &operator, "last", note("doc:8")?).await?;
    point_at(&branch, &operator, OTHER, &never).await?;
    point_beside(&branch, &operator, OTHER, &rule).await?;
    point_beside(&branch, &operator, OTHER, &last).await?;

    let away = [(root(&never), Fault::Away), (root(&rule), Fault::Away)];
    let mut counts = BTreeMap::new();
    let mut changes = note("doc:9")?;
    for (of, blocks) in [
        ("doc:1", &away[..1]),
        ("doc:2", &away),
        ("doc:3", &away[..1]),
        ("doc:4", &away[..1]),
    ] {
        let notes = mint_apart(&repo, &operator, "arriving", done(&[of])?).await?;
        point(&branch, &operator, &notes).await?;
        let last = mint_apart(&repo, &operator, "last", note("doc:8")?).await?;
        point_beside(&branch, &operator, OTHER, &last).await?;
        commit_without(&repo, &operator, "three", blocks, changes).await?;
        HeldCaches::of(&operator).clear();
        let branch = repo.branch("three").open().perform(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let rows = seen(&stack, &operator, Some(LOG)).await?;
        changes = note("doc:9")?;
        changes.merge(taken(&rows)?);
        for row in rows {
            *counts.entry(row).or_insert(0) += 1;
        }
    }
    assert_eq!(counts.into_iter().collect::<Vec<_>>(), once_each(&titled));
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
    beside_one_away:
        it_waits_for_no_other_layer_that_is_away_on_a_volatile_replica,
        it_waits_for_no_other_layer_that_is_away_on_a_filesystem_replica;
    beside_one_gone:
        it_goes_on_beside_a_layer_that_never_reads_on_a_volatile_replica,
        it_goes_on_beside_a_layer_that_never_reads_on_a_filesystem_replica;
    one_of_three:
        it_fires_once_when_one_of_three_claims_goes_and_comes_on_a_volatile_replica,
        it_fires_once_when_one_of_three_claims_goes_and_comes_on_a_filesystem_replica;
    rival_orders:
        it_fires_once_in_any_order_of_claims_on_a_volatile_replica,
        it_fires_once_in_any_order_of_claims_on_a_filesystem_replica;
}
