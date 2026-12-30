//! An effect fires once for a fact, also where the writer that ran it has
//! moved the head and not the watermark yet, as another writer or the next
//! one finds it (#1737).

use dialog_query::ConceptDescriptor;

use super::*;
use crate::Transient;

/// Who comes next once a commit that woke the effect has moved the head and
/// not the watermark.
#[derive(Clone, Copy, Debug)]
pub(super) enum Next {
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

pub(super) const NEXT: [Next; 5] = [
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
pub(super) async fn effected<S: PeerSpace>(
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
pub(super) async fn go_on<S: PeerSpace>(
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

/// How a commit that ends before its watermark is made.
#[derive(Clone, Copy, Debug, PartialEq)]
enum How {
    Stack,
    Alone,
    /// Two commits published at once.
    Chain,
    /// One that runs no rules.
    Raw,
}

/// Commit `changes` on the branch `name` as `how` says, by a process that
/// ends once the head moved and before the watermark does. A raw commit moves
/// no watermark, and so runs through.
async fn end<S: PeerSpace + 'static>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    how: How,
    changes: Changes,
) -> Result<()> {
    let cells = Cells::new(operator.clone());
    let branch = repo.branch(name).open().perform(&cells).await?;
    if how == How::Raw {
        arrive(&branch, &cells, changes).await?;
        HeldCaches::of(operator).clear();
        return Ok(());
    }
    let (stop, stopped) = oneshot::channel();
    cells.before("induction", move |_| {
        Box::pin(async move {
            let _ = stop.send(());
            pending::<()>().await
        })
    });
    let commit = async {
        if how == How::Stack {
            let stack = branch.stack().perform(&cells).await?;
            stack.assert(changes).perform(&cells).await?;
            return Ok(());
        }
        let commit = branch.transaction().assert(changes).commit();
        if how == How::Alone {
            commit.publish().perform(&cells).await?;
            return Ok(());
        }
        let batch = commit.perform(&cells).await?.assert(note("doc:7")?);
        let batch = batch.commit().perform(&cells).await?;
        batch.publish().perform(&cells).await?;
        Ok::<_, anyhow::Error>(())
    };
    let ran = select(Box::pin(commit), stopped).await;
    anyhow::ensure!(
        matches!(ran, Either::Right(_)),
        "{name}: the commit was not stopped"
    );
    HeldCaches::of(operator).clear();
    Ok(())
}

/// Processes that end one after another, each once it moved the head and
/// before the watermark: the first woke the effect and the later ones, which
/// went on from its head, wake nothing. The effect does not run again.
async fn ended_after_another<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    peer: Peer<S>,
) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    for (layer, on) in PLACES {
        for first in [How::Stack, How::Alone, How::Chain] {
            // On the branch alone nothing is dispatched into a layer.
            if on.is_some() && first != How::Stack {
                continue;
            }
            for then in [How::Stack, How::Alone, How::Chain, How::Raw] {
                let case = format!("{layer} {first:?}, then {then:?}");
                let name = format!("{}-{first:?}-{then:?}", layer.replace(':', "-"));
                effected(&repo, &operator, &name, on).await?;
                let done = write(layer, "cmd/done", "doc:1", "a")?;
                end(&repo, &operator, &name, first, done).await?;
                for of in ["doc:8", "doc:9"] {
                    end(&repo, &operator, &name, then, note(of)?).await?;
                }

                let branch = repo.branch(&name).open().perform(&operator).await?;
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
    }
    Ok(())
}

/// A handle opened after a writer moved the head and before it moved the
/// watermark, which goes on, by a raw commit or a pull, only once others have
/// landed more: it leaves the watermark where those put it, and the effect
/// does not run again on what came between.
async fn behind_the_others<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    peer: Peer<S>,
) -> Result<()> {
    let repo = Arc::new(test_repo(&operator, &peer).await);
    minted_as(&repo, &operator, "peer").await?;
    for pulls in [false, true] {
        let name = format!("pulls-{pulls}");
        let branch = effected(&repo, &operator, &name, None).await?;
        let cells = Cells::new(operator.clone());
        let first = repo.branch(&name).open().perform(&cells).await?;
        let opened: Arc<Mutex<Option<Branch>>> = Arc::default();
        let (there, put, called) = (Arc::clone(&repo), Arc::clone(&opened), name.clone());
        cells.before("induction", move |operator| {
            Box::pin(async move {
                // One of another process, which shares nothing in memory.
                HeldCaches::of(operator).clear();
                let handle = there.branch(&called).open().perform(operator).await;
                *put.lock() = handle.ok();
                HeldCaches::of(operator).clear();
            })
        });
        stacked!(first, &cells, write(PRIMARY, "cmd/done", "doc:1", "a")?);
        let handle = opened.lock().take().expect("the handle was opened");
        stacked!(branch, &operator, write(PRIMARY, "cmd/done", "doc:2", "a")?);
        let fires = fired(&branch, &operator).await?;
        assert_eq!(fires, [row("doc:1", "a"), row("doc:2", "a")], "{name}");
        stacked!(branch, &operator, note("doc:5")?);

        let mark = async || -> Result<_> {
            let mark = branch.induction_cell();
            mark.resolve().perform(&operator).await?;
            Ok(mark.read(|mark| mark.edition))
        };
        let stood = mark().await?;
        assert!(
            stood > handle.revision().map(|head| head.edition),
            "{name}: the handle is behind"
        );
        if pulls {
            let donor = repo.branch("peer").open().perform(&operator).await?;
            let pull = handle.pull(Download::MinimalRanges).from(&donor);
            let refused = pull.perform(&operator).await;
            assert!(
                matches!(
                    refused,
                    Err(PullError::Publish(PublishError::VersionMismatch { .. }))
                ),
                "{name}: {refused:?}"
            );
        } else {
            arrive(&handle, &operator, note("doc:8")?).await?;
        }
        assert_eq!(mark().await?, stood, "{name}: the watermark stands");
        assert_eq!(fired(&branch, &operator).await?, NONE, "{name}: once");
        stacked!(branch, &operator, note("doc:9")?);
        assert_eq!(fired(&branch, &operator).await?, NONE, "{name}: once");
    }
    Ok(())
}

/// A branch `name` with a fact nothing here reads.
pub(super) async fn minted_as<S: PeerSpace>(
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

/// A rule woken for nothing, as no command it reads was given, says nothing of
/// the head: what gives the command wakes it. An effect does, or it would meet
/// its trigger again beside a command that came later.
async fn for_nothing<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    for trigger in [None, Some("doc/shown")] {
        let name = format!("branch-{}", trigger.is_some());
        let branch = repo.branch(&name).open().perform(&operator).await?;
        let var = |name: &str| json!({ "?": { "name": name } });
        let command = json!({ "with": { "wanted": text("cmd/wanted", None) } });
        let rule: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": { "seen": text("log/seen", None) } },
            "when": [
                {
                    "assert": { "with": { "shown": text("doc/shown", None) } },
                    "where": { "this": var("this"), "shown": var("seen") }
                },
                {
                    "assert": command,
                    "where": { "this": var("this"), "wanted": var("wanted") }
                }
            ]
        }))?;
        let rule = match trigger {
            Some(trigger) => rule.labeled(Label {
                trigger: Some(trigger.into()),
            })?,
            None => rule,
        };
        let command: ConceptDescriptor = serde_json::from_value(command)?;
        let mut changes = Changes::new();
        Transient(command.this()).assert(&mut changes);
        copied("doc/shown", "doc/title", Some("text:"))?.assert(&mut changes);
        rule.assert(&mut changes);
        alone!(branch, &operator, changes);
        let cells = Cells::new(operator.clone());
        let branch = repo.branch(&name).open().perform(&cells).await?;
        // The first write of a handle that never read the cell reads it.
        alone!(branch, &cells, note("doc:0")?);
        cells.marks();
        alone!(branch, &cells, write(PRIMARY, "doc/title", "doc:1", "a")?);
        let marks = cells.marks();
        let named = marks.iter().any(|mark| mark == "write owed");
        assert_eq!(named, trigger.is_some(), "{trigger:?}: {marks:?}");
        assert_eq!(fired(&branch, &operator).await?, NONE, "{trigger:?}");
        branch.refresh(&cells).await?;
        let mut both = write(PRIMARY, "doc/title", "doc:2", "b")?;
        both.merge(write(PRIMARY, "cmd/wanted", "doc:2", "a")?);
        cells.marks();
        alone!(branch, &cells, both);
        let marks = cells.marks();
        assert!(marks.contains(&"write owed".to_string()), "{marks:?}");
        assert_eq!(fired(&branch, &operator).await?, [row("doc:2", "b")]);
    }
    Ok(())
}

on_both_providers! {
    ended:
        it_fires_once_where_a_writer_ended_before_its_watermark_on_a_volatile_replica,
        it_fires_once_where_a_writer_ended_before_its_watermark_on_a_filesystem_replica;
    ended_after_another:
        it_fires_once_where_writers_ended_one_after_another_on_a_volatile_replica,
        it_fires_once_where_writers_ended_one_after_another_on_a_filesystem_replica;
    behind_the_others:
        it_leaves_the_watermark_where_others_moved_it_on_a_volatile_replica,
        it_leaves_the_watermark_where_others_moved_it_on_a_filesystem_replica;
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
    for_nothing:
        it_names_no_head_where_a_rule_woke_for_nothing_on_a_volatile_replica,
        it_names_no_head_where_a_rule_woke_for_nothing_on_a_filesystem_replica;
}
