//! An effect fires once for a fact, also where the writer that ran it has
//! moved the head and not the watermark yet, as another writer or the next
//! one finds it (#1737).

use super::*;

/// Who comes next once a commit that woke the effect has moved the head and
/// not the watermark.
#[derive(Clone, Copy, Debug)]
enum Next {
    /// Another commit.
    Commit,
    /// A commit that wakes no rule, and another after it.
    Quiet,
    /// A raw commit, which runs no rules, and a commit after it.
    Raw,
    /// A pull of what a peer wrote, and a commit after it.
    Pull,
    /// A pull that has nothing to merge with, and a commit after it.
    PullOfNews,
}

const NEXT: [Next; 5] = [
    Next::Commit,
    Next::Quiet,
    Next::Raw,
    Next::Pull,
    Next::PullOfNews,
];

/// Where the effect is stored, read and written: in the primary, or in a
/// durable layer.
const PLACES: [(&str, Option<&str>); 2] = [(PRIMARY, None), (NOTES, Some(NOTES))];

/// The branch `name` with the effect read `on` a layer, stored there too, and
/// titles for three documents.
async fn effected<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    on: Option<&str>,
) -> Result<Branch> {
    let branch = repo.branch(name).open().perform(operator).await?;
    declare(&branch, operator).await?;
    let mut changes = Changes::new();
    effect(on, None)?.assert(&mut changes);
    match on {
        Some(layer) => {
            let mut placed = Changes::new();
            placed.merge(changes.into_layer(layer.parse()?));
            stacked!(branch, operator, placed);
        }
        None => stacked!(branch, operator, changes),
    }
    for of in ["doc:1", "doc:2", "doc:3"] {
        stacked!(branch, operator, write(PRIMARY, "doc/title", of, "a")?);
    }
    Ok(branch)
}

/// What another branch of the repository, which `branch` pulls from, holds
/// new: one title nothing reads.
async fn pull<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    branch: &Branch,
    from: &str,
) -> Result<()> {
    let donor = repo.branch(from).open().perform(operator).await?;
    let pull = branch.pull(Download::MinimalRanges).from(&donor);
    pull.perform(operator).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// Do what `next` says on `branch`.
async fn go_on<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    branch: &Branch,
    next: Next,
) -> Result<()> {
    branch.refresh(operator).await?;
    match next {
        Next::Commit => {}
        Next::Quiet => alone!(branch, operator, note("doc:5")?),
        Next::Raw => {
            arrive(branch, operator, note("doc:5")?).await?;
        }
        Next::Pull => pull(repo, operator, branch, "peer").await?,
        Next::PullOfNews => {
            let ahead = format!("{}-ahead", branch.name());
            let news = repo.branch(&ahead).open().perform(operator).await?;
            pull(repo, operator, &news, branch.name()).await?;
            arrive(&news, operator, note("doc:5")?).await?;
            pull(repo, operator, branch, &ahead).await?;
        }
    }
    Ok(())
}

/// A process that ends once it moved the head and before it moves the
/// watermark: the effect ran, and whatever comes next does not run it again.
async fn ended<S: PeerSpace + 'static>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    minted_as(&repo, &operator, "peer").await?;
    for (layer, on) in PLACES {
        for next in NEXT {
            let case = format!("{layer} {next:?}");
            let name = format!("{}-{next:?}", layer.replace(':', "-"));
            effected(&repo, &operator, &name, on).await?;
            let cells = Cells::new(operator.clone());
            let stopping = repo.branch(&name).open().perform(&cells).await?;
            let (stop, stopped) = oneshot::channel();
            cells.before("induction", move |_| {
                Box::pin(async move {
                    let _ = stop.send(());
                    pending::<()>().await
                })
            });
            let stack = stopping.stack().perform(&cells).await?;
            let dispatched = stack.assert(write(layer, "cmd/done", "doc:1", "a")?);
            let commit = Box::pin(dispatched.perform(&cells));
            let Either::Right(_) = select(commit, stopped).await else {
                anyhow::bail!("{case}: the commit was not stopped");
            };

            HeldCaches::of(&operator).clear();
            let branch = repo.branch(&name).open().perform(&operator).await?;
            go_on(&repo, &operator, &branch, next).await?;
            let fires = fired(&branch, &operator).await?;
            assert_eq!(fires, [row("doc:1", "a")], "{case}");
            assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: once");
            let done = write(layer, "cmd/done", "doc:2", "a")?;
            stacked!(branch, &operator, done);
            let fires = fired(&branch, &operator).await?;
            assert_eq!(fires, [row("doc:2", "a")], "{case}: then on what is new");
            assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: once");
        }
    }
    Ok(())
}

/// A branch `name` with a fact nothing here reads.
async fn minted_as<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
) -> Result<()> {
    let donor = repo.branch(name).open().perform(operator).await?;
    arrive(&donor, operator, note("doc:6")?).await?;
    Ok(())
}

/// Another writer over the same store that commits, takes away what the
/// effect wrote, or pulls, while the first has moved the head and not the
/// watermark.
async fn meanwhile<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    peer: Peer<S>,
) -> Result<()> {
    let repo = Arc::new(test_repo(&operator, &peer).await);
    minted_as(&repo, &operator, "peer").await?;
    for (layer, on) in PLACES {
        for next in NEXT {
            let case = format!("{layer} {next:?}");
            let name = format!("{}-{next:?}", layer.replace(':', "-"));
            let branch = effected(&repo, &operator, &name, on).await?;
            let cells = Cells::new(operator.clone());
            let first = repo.branch(&name).open().perform(&cells).await?;
            let second = repo.branch(&name).open().perform(&operator).await?;
            let raced: Arc<Mutex<Option<Result<Vec<String>>>>> = Arc::default();
            let outcome = Arc::clone(&raced);
            let there = Arc::clone(&repo);
            cells.before("induction", move |operator| {
                Box::pin(async move {
                    let commit = async {
                        go_on(&there, operator, &second, next).await?;
                        fired(&second, operator).await
                    };
                    let fires = commit.await;
                    *outcome.lock() = Some(fires);
                })
            });
            stacked!(first, &cells, write(layer, "cmd/done", "doc:1", "a")?);
            let fires = raced.lock().take().expect("the second committed")?;
            assert_eq!(fires, [row("doc:1", "a")], "{case}: the first's");
            assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: once");
            assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: once");
        }
    }
    Ok(())
}

/// Two writers that both ran the effect for a head only one of them lands:
/// what the other would have landed is no head, and counts for nothing.
async fn lost<S: PeerSpace + 'static>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    for (layer, on) in PLACES {
        let name = layer.replace(':', "-");
        let branch = effected(&repo, &operator, &name, on).await?;
        let cells = Cells::new(operator.clone());
        let first = repo.branch(&name).open().perform(&cells).await?;
        let second = repo.branch(&name).open().perform(&operator).await?;
        let raced: Arc<Mutex<Option<Result<()>>>> = Arc::default();
        let outcome = Arc::clone(&raced);
        cells.before("owed", move |operator| {
            Box::pin(async move {
                let commit = async {
                    stacked!(second, operator, write(layer, "cmd/done", "doc:2", "a")?);
                    Ok(())
                };
                let committed = commit.await;
                *outcome.lock() = Some(committed);
            })
        });
        let change = write(layer, "cmd/done", "doc:1", "a")?;
        let commit = async {
            stacked!(first, &cells, change);
            Ok::<_, anyhow::Error>(())
        };
        let landed = commit.await.is_ok();
        raced.lock().take().expect("the second committed")?;
        let mut fires = vec![row("doc:2", "a")];
        if landed {
            fires.insert(0, row("doc:1", "a"));
        }
        assert_eq!(fired(&branch, &operator).await?, fires, "{layer}");
        assert_eq!(fired(&branch, &operator).await?, NONE, "{layer}: once");
        if !landed {
            stacked!(first, &cells, write(layer, "cmd/done", "doc:1", "a")?);
            let fires = fired(&branch, &operator).await?;
            assert_eq!(fires, [row("doc:1", "a")], "{layer}: made again");
            assert_eq!(fired(&branch, &operator).await?, NONE, "{layer}: once");
        }
    }
    Ok(())
}

/// A commit whose blocks fail to be written after its head was named lands
/// nothing, and what it named is no head: made again, the effect fires.
async fn unwritten<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let branch = effected(&repo, &operator, "main", None).await?;
    let stood = branch.revision();
    let cells = Cells::new(operator.clone());
    let losing = repo.branch("main").open().perform(&cells).await?;
    cells.lose_nodes_after_owed();
    let done = write(PRIMARY, "cmd/done", "doc:1", "a")?;
    let transaction = losing.transaction().assert(done.clone());
    let landed = transaction.commit().publish().perform(&cells).await;
    assert!(
        matches!(landed, Err(CommitError::Tree(_) | CommitError::Fact(_))),
        "{landed:?}"
    );
    branch.refresh(&operator).await?;
    assert_eq!(branch.revision(), stood, "nothing landed");
    assert_eq!(fired(&branch, &operator).await?, NONE);
    stacked!(branch, &operator, done);
    let fires = fired(&branch, &operator).await?;
    assert_eq!(fires, [row("doc:1", "a")], "made again");
    assert_eq!(fired(&branch, &operator).await?, NONE, "once");
    Ok(())
}

/// The head is named beside the watermark by a commit that woke a rule, and
/// by no other: a commit that wakes none writes and reads what it did.
async fn cost<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let branch = effected(&repo, &operator, "main", None).await?;
    let cells = Cells::new(operator.clone());
    let branch = repo.branch(branch.name()).open().perform(&cells).await?;
    // The first write of a handle that never read the cell reads it.
    stacked!(branch, &cells, write(PRIMARY, "cmd/done", "doc:3", "a")?);
    cells.marks();
    let quiet = ["read induction", "write induction"];
    for at in 0..2 {
        stacked!(branch, &cells, note(&format!("doc:1{at}"))?);
        assert_eq!(cells.marks(), quiet);
    }
    for at in 0..2 {
        let done = write(PRIMARY, "cmd/done", &format!("doc:{}", at + 1), "a")?;
        stacked!(branch, &cells, done);
        assert_eq!(
            cells.marks(),
            ["read induction", "write owed", "write induction"]
        );
        stacked!(branch, &cells, note(&format!("doc:2{at}"))?);
        assert_eq!(cells.marks(), quiet);
    }
    // A run of raw commits looks for a named head once at most.
    let mut looked = Vec::new();
    for at in 0..3 {
        arrive(&branch, &cells, note(&format!("doc:3{at}"))?).await?;
        looked.extend(cells.marks());
    }
    assert_eq!(looked, NONE);
    Ok(())
}

on_both_providers! {
    ended:
        it_fires_once_where_a_writer_ended_before_its_watermark_on_a_volatile_replica,
        it_fires_once_where_a_writer_ended_before_its_watermark_on_a_filesystem_replica;
    meanwhile:
        it_fires_once_where_another_writer_comes_before_the_watermark_on_a_volatile_replica,
        it_fires_once_where_another_writer_comes_before_the_watermark_on_a_filesystem_replica;
    lost:
        it_counts_a_head_that_was_not_won_for_nothing_on_a_volatile_replica,
        it_counts_a_head_that_was_not_won_for_nothing_on_a_filesystem_replica;
    unwritten:
        it_fires_again_where_the_blocks_were_not_written_on_a_volatile_replica,
        it_fires_again_where_the_blocks_were_not_written_on_a_filesystem_replica;
    cost:
        it_names_a_head_only_where_a_rule_woke_on_a_volatile_replica,
        it_names_a_head_only_where_a_rule_woke_on_a_filesystem_replica;
}
