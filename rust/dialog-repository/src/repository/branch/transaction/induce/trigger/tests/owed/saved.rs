//! An effect saved again unchanged is not installed again (#1762): it fires on
//! what came since it last ran, and on nothing it fired on before.

use super::behind::{THIRD, commit_without, effect_on, fired, layered, root, rule_on};
use std::future::poll_fn;
use std::task::Poll;

use super::*;
use crate::rules::source_attr;
use dialog_corpus::Change;

/// What takes back [`rule_on`].
fn taken(on: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    rule_on(on)?.retract(&mut changes);
    Ok(changes)
}

/// An effect saved again unchanged, while its layer is away or as it comes
/// back, fires once on what came meanwhile, as where its layer was never away
/// (`read`). Where another layer is first to hold it while the one that did is
/// behind, it is installed there, and runs over all that stands.
async fn away<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let settled = mint_apart(&repo, &operator, "settled", done(&["doc:1"])?).await?;
    let arrived = mint_apart(&repo, &operator, "settled", done(&["doc:2"])?).await?;
    for (case, times, while_away, elsewhere) in [
        ("read", 1, false, false),
        ("returns", 1, false, false),
        ("away", 1, true, false),
        ("twice", 2, true, false),
        ("elsewhere", 1, false, true),
    ] {
        let donor = format!("rule-{case}");
        let mut rule = mint_apart(&repo, &operator, &donor, effect_on(NOTES)?).await?;
        let branch = layered(&repo, &operator, case, &["doc:1", "doc:2", "doc:3"]).await?;
        point_at(&branch, &operator, OTHER, &rule).await?;
        point(&branch, &operator, &settled).await?;
        stacked!(branch, &operator, note("doc:5")?);
        assert_eq!(fired(&branch, &operator).await?, [row("doc:1", "a")]);

        let mut away = vec![(root(&rule), Fault::Away)];
        point(&branch, &operator, &arrived).await?;
        if case != "read" {
            let failed = commit_without(&repo, &operator, case, &away, note("doc:6")?).await?;
            assert!(failed > 0, "{case}: the commit asked for the layer");
        }
        for at in 0..times {
            let again = mint_apart(&repo, &operator, &donor, effect_on(NOTES)?).await?;
            assert_ne!(root(&again), root(&rule), "{case}: it was written again");
            rule = again;
            point_at(&branch, &operator, OTHER, &rule).await?;
            if while_away {
                away.push((root(&rule), Fault::Away));
                let body = note(&format!("doc:7{at}"))?;
                commit_without(&repo, &operator, case, &away, body).await?;
            }
        }
        HeldCaches::of(&operator).clear();
        let branch = repo.branch(case).open().perform(&operator).await?;
        if elsewhere {
            stacked!(branch, &operator, effect_on(NOTES)?);
        }
        stacked!(branch, &operator, note("doc:8")?);
        let fires = [row("doc:1", "a"), row("doc:2", "a")];
        let fires = &fires[usize::from(!elsewhere)..];
        assert_eq!(fired(&branch, &operator).await?, fires, "{case}");
        for at in 0..2 {
            stacked!(branch, &operator, note(&format!("doc:2{at}"))?);
            assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: once");
        }
        // It goes on firing on what comes later.
        stacked!(branch, &operator, write(NOTES, "cmd/done", "doc:3", "a")?);
        assert_eq!(
            fired(&branch, &operator).await?,
            [row("doc:3", "a")],
            "{case}"
        );
    }
    Ok(())
}

/// An effect this replica saves again, through a stack or on the branch alone,
/// in the layer that holds it or in another, fires on what the commit brings
/// and on nothing else. Taken back and saved in one commit it was never gone;
/// in two it was, and is installed anew.
async fn here<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    for (case, held, saved) in [
        ("primary", PRIMARY, PRIMARY),
        ("layer", OTHER, OTHER),
        ("another", OTHER, PRIMARY),
        ("into-a-layer", PRIMARY, OTHER),
    ] {
        let titled = ["doc:1", "doc:2", "doc:3"];
        let branch = layered(&repo, &operator, case, &titled).await?;
        let effect = |layer: &str| -> Result<Changes> {
            let effect = effect_on(PRIMARY)?;
            Ok(match layer {
                PRIMARY => effect,
                layer => effect.into_layer(layer.parse()?),
            })
        };
        stacked!(branch, &operator, done(&["doc:1"])?);
        stacked!(branch, &operator, effect(held)?);
        let installed = fired(&branch, &operator).await?;
        assert_eq!(installed, [row("doc:1", "a")], "{case}: installed");

        stacked!(branch, &operator, effect(saved)?);
        assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: again");
        // A branch alone holds no layer to save it in.
        if saved == PRIMARY {
            alone!(branch, &operator, effect(saved)?);
            stacked!(branch, &operator, note("doc:5")?);
            assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: alone");
        }
        let mut both = effect(saved)?;
        both.merge(done(&["doc:2"])?);
        stacked!(branch, &operator, both);
        let brought = fired(&branch, &operator).await?;
        assert_eq!(brought, [row("doc:2", "a")], "{case}: with a fact");
        // Another effect on the same relation is installed all the same.
        stacked!(branch, &operator, effect_on(THIRD)?);
        assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: another");

        if held != saved {
            continue;
        }
        let taken = || -> Result<Changes> {
            let taken = taken(PRIMARY)?;
            Ok(match saved {
                PRIMARY => taken,
                layer => taken.into_layer(layer.parse()?),
            })
        };
        let mut anew = taken()?;
        anew.merge(effect(saved)?);
        stacked!(branch, &operator, anew);
        assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: one commit");
        stacked!(branch, &operator, taken()?);
        stacked!(branch, &operator, done(&["doc:3"])?);
        assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: gone");
        stacked!(branch, &operator, effect(saved)?);
        let stands = ["doc:1", "doc:2", "doc:3"].map(|of| row(of, "a"));
        assert_eq!(fired(&branch, &operator).await?, stands, "{case}: anew");
    }
    Ok(())
}

/// What a peer does to an effect this replica ran arrives: saved again it is
/// not installed, retracted and saved anew it is.
async fn there<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let facts = mint_apart(&repo, &operator, "facts", done(&["doc:1"])?).await?;
    for (case, retracted) in [("again", false), ("anew", true)] {
        let donor = format!("rule-{case}");
        let rule = mint_apart(&repo, &operator, &donor, effect_on(NOTES)?).await?;
        let branch = layered(&repo, &operator, case, &["doc:1"]).await?;
        point_at(&branch, &operator, OTHER, &rule).await?;
        point(&branch, &operator, &facts).await?;
        stacked!(branch, &operator, note("doc:5")?);
        assert_eq!(fired(&branch, &operator).await?, [row("doc:1", "a")]);
        if retracted {
            let taken = taken(NOTES)?;
            mint_apart(&repo, &operator, &donor, taken).await?;
        }
        let rule = mint_apart(&repo, &operator, &donor, effect_on(NOTES)?).await?;
        point_at(&branch, &operator, OTHER, &rule).await?;
        stacked!(branch, &operator, note("doc:6")?);
        let fires = [row("doc:1", "a")];
        let fires = &fires[usize::from(!retracted)..];
        assert_eq!(fired(&branch, &operator).await?, fires, "{case}");
        stacked!(branch, &operator, note("doc:7")?);
        assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: once");
    }
    Ok(())
}

/// What saves [`rule_on`], its body left out, or the body alone.
fn part(on: &str, body: bool) -> Result<Changes> {
    let mut part = Changes::new();
    for (of, the, change) in effect_on(on)?.iter() {
        if let Change::Assert(is, _) = change
            && (*the == source_attr()) == body
        {
            part.associate(the.clone(), of.clone(), is.clone(), Cardinality::Many);
        }
    }
    Ok(part)
}

/// The rows of an effect without its body start nothing, so they do not count
/// as it being held: the whole of it, saved here or by a peer, or the body
/// that was missing, installs it, once.
async fn bodiless<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let facts = mint_apart(&repo, &operator, "facts", done(&["doc:1"])?).await?;
    for layer in [PRIMARY, OTHER] {
        for how in ["here", "peer", "body", "withdrawn"] {
            let case = format!("{how}-{}", layer.len());
            let donor = format!("rule-{case}");
            let branch = layered(&repo, &operator, &case, &["doc:1"]).await?;
            let arrives = async |changes: Changes| -> Result<()> {
                if layer == PRIMARY {
                    branch.refresh(&operator).await?;
                    arrive(&branch, &operator, changes).await?;
                    branch.refresh(&operator).await?;
                    return Ok(());
                }
                let minted = mint_apart(&repo, &operator, &donor, changes).await?;
                point_at(&branch, &operator, layer, &minted).await
            };
            if how == "withdrawn" {
                arrives(effect_on(NOTES)?).await?;
                stacked!(branch, &operator, note("doc:5")?);
                let mut withdrawn = Changes::new();
                for (of, the, change) in part(NOTES, true)?.iter() {
                    withdrawn.dissociate(the.clone(), of.clone(), change.value().clone());
                }
                arrives(withdrawn).await?;
            } else {
                arrives(part(NOTES, false)?).await?;
            }
            point(&branch, &operator, &facts).await?;
            stacked!(branch, &operator, note("doc:6")?);
            assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: nothing");

            match how {
                "peer" => arrives(effect_on(NOTES)?).await?,
                "body" => arrives(part(NOTES, true)?).await?,
                _ if layer == PRIMARY => stacked!(branch, &operator, effect_on(NOTES)?),
                _ => {
                    let effect = effect_on(NOTES)?.into_layer(layer.parse()?);
                    stacked!(branch, &operator, effect);
                }
            }
            stacked!(branch, &operator, note("doc:7")?);
            let now = fired(&branch, &operator).await?;
            assert_eq!(now, [row("doc:1", "a")], "{case}: installed");
            stacked!(branch, &operator, effect_on(NOTES)?);
            assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: once");
        }
    }
    Ok(())
}

/// An effect a handle of a session layer put there never ran over what
/// stood: saved into the primary, it does.
async fn in_a_session<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let branch = layered(&repo, &operator, "main", &["doc:1"]).await?;
    stacked!(branch, &operator, done(&["doc:1"])?);
    let stack = branch.stack().perform(&operator).await?;
    let session = stack.session(&"session:".parse()?)?;
    session.assert(rule_on(PRIMARY)?)?;
    stack.assert(note("doc:5")?).perform(&operator).await?;
    assert_eq!(fired(&branch, &operator).await?, NONE, "it met nothing");
    stack.assert(effect_on(PRIMARY)?).perform(&operator).await?;
    assert_eq!(fired(&branch, &operator).await?, [row("doc:1", "a")]);
    stack.assert(effect_on(PRIMARY)?).perform(&operator).await?;
    assert_eq!(fired(&branch, &operator).await?, NONE, "once");
    Ok(())
}

/// An effect first saved on the branch alone met no layer. Saved again
/// through a stack it runs over what it did not meet, and nothing else: once,
/// and not again for being saved on the branch alone since.
async fn first_alone<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let documents = ["doc:1", "doc:2", "doc:3"];
    let branch = layered(&repo, &operator, "main", &documents).await?;
    let seen = async || super::fired(&branch, &operator).await;
    stacked!(branch, &operator, done(&["doc:1"])?);
    stacked!(branch, &operator, write(NOTES, "cmd/done", "doc:2", "a")?);
    alone!(branch, &operator, anywhere()?);
    assert_eq!(seen().await?, [row("doc:1", "a")], "the primary's");
    stacked!(branch, &operator, note("doc:5")?);
    assert_eq!(seen().await?, NONE);

    let mut brought = anywhere()?;
    brought.merge(done(&["doc:3"])?);
    stacked!(branch, &operator, brought);
    let fires = [row("doc:2", "a"), row("doc:3", "a")];
    assert_eq!(seen().await?, fires, "what it had not met");
    stacked!(branch, &operator, anywhere()?);
    assert_eq!(seen().await?, NONE, "again");
    alone!(branch, &operator, anywhere()?);
    stacked!(branch, &operator, anywhere()?);
    assert_eq!(seen().await?, NONE, "alone again");
    Ok(())
}

/// The effect of [`first_alone`].
fn anywhere() -> Result<Changes> {
    let mut changes = Changes::new();
    effect(None, None)?.assert(&mut changes);
    Ok(changes)
}

/// Waits until `branch` is left at another revision than `before`, letting
/// what it is raced against run between two looks.
async fn moved<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    before: Option<Revision>,
) -> Result<()> {
    loop {
        let branch = repo.branch(name).open().perform(operator).await?;
        if branch.revision() != before {
            return Ok(());
        }
        let mut waited = false;
        poll_fn(|context| {
            if take(&mut waited) {
                return Poll::Ready(());
            }
            waited = true;
            context.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
    }
}

/// A writer that saves an effect on the branch alone and stops once its head
/// landed, before the mark moved: the effect is not lost to the layers. The
/// next commit takes the rules to have run up to that head and does not
/// install it, so what is said of the effect has to stand before the head.
async fn alone_and_stopped<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    peer: Peer<S>,
) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    for through_a_stack in [true, false] {
        let name = format!("stack-{through_a_stack}");
        let branch = layered(&repo, &operator, &name, &["doc:2"]).await?;
        stacked!(branch, &operator, write(NOTES, "cmd/done", "doc:2", "a")?);
        let before = branch.revision();
        let cells = Cells::new(operator.clone());
        let stopping = repo.branch(&name).open().perform(&cells).await?;
        cells.before("induction", |_| Box::pin(pending::<()>()));
        let transaction = stopping.transaction().assert(anywhere()?);
        let commit = Box::pin(transaction.commit().publish().perform(&cells));
        let landed = Box::pin(moved(&repo, &operator, &name, before));
        let Either::Right((landed, _)) = select(commit, landed).await else {
            anyhow::bail!("{name}: the commit was not stopped");
        };
        landed?;

        HeldCaches::of(&operator).clear();
        let branch = repo.branch(&name).open().perform(&operator).await?;
        match through_a_stack {
            true => stacked!(branch, &operator, note("doc:5")?),
            false => alone!(branch, &operator, note("doc:5")?),
        }
        stacked!(branch, &operator, anywhere()?);
        let now = super::fired(&branch, &operator).await?;
        assert_eq!(now, [row("doc:2", "a")], "{name}");
        stacked!(branch, &operator, anywhere()?);
        assert_eq!(super::fired(&branch, &operator).await?, NONE, "{name}");
    }
    Ok(())
}

/// What is said of the effects that met no layer, in a form this release does
/// not read: every commit lands, it is left as it is, and an effect saved
/// again runs over the layers, since it may be one of them.
async fn undecodable<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let branch = layered(&repo, &operator, "main", &["doc:1", "doc:2"]).await?;
    let cell = repo.branch("main").cell::<String>("alone");
    cell.publish("later".into()).perform(&operator).await?;
    stacked!(branch, &operator, done(&["doc:1"])?);
    stacked!(branch, &operator, write(NOTES, "cmd/done", "doc:2", "a")?);
    alone!(branch, &operator, anywhere()?);
    let primary = super::fired(&branch, &operator).await?;
    assert_eq!(primary, [row("doc:1", "a")]);
    alone!(branch, &operator, anywhere()?);
    stacked!(branch, &operator, note("doc:5")?);
    assert_eq!(super::fired(&branch, &operator).await?, NONE);
    stacked!(branch, &operator, anywhere()?);
    let layers = super::fired(&branch, &operator).await?;
    assert_eq!(layers, [row("doc:2", "a")]);
    let cell = repo.branch("main").cell::<String>("alone");
    cell.resolve().perform(&operator).await?;
    assert_eq!(cell.content().as_deref(), Some("later"));
    Ok(())
}

on_both_providers! {
    away:
        it_fires_an_effect_saved_again_while_its_layer_was_away_on_what_came_on_a_volatile_replica,
        it_fires_an_effect_saved_again_while_its_layer_was_away_on_what_came_on_a_filesystem_replica;
    here:
        it_installs_no_effect_saved_again_here_on_a_volatile_replica,
        it_installs_no_effect_saved_again_here_on_a_filesystem_replica;
    there:
        it_installs_no_effect_saved_again_by_a_peer_on_a_volatile_replica,
        it_installs_no_effect_saved_again_by_a_peer_on_a_filesystem_replica;
    bodiless:
        it_installs_an_effect_whose_rows_were_held_without_its_body_on_a_volatile_replica,
        it_installs_an_effect_whose_rows_were_held_without_its_body_on_a_filesystem_replica;
    in_a_session:
        it_installs_an_effect_a_session_layer_held_on_a_volatile_replica,
        it_installs_an_effect_a_session_layer_held_on_a_filesystem_replica;
    first_alone:
        it_runs_an_effect_first_saved_on_the_branch_alone_over_the_layers_on_a_volatile_replica,
        it_runs_an_effect_first_saved_on_the_branch_alone_over_the_layers_on_a_filesystem_replica;
    alone_and_stopped:
        it_loses_no_effect_of_a_writer_stopped_on_the_branch_alone_on_a_volatile_replica,
        it_loses_no_effect_of_a_writer_stopped_on_the_branch_alone_on_a_filesystem_replica;
    undecodable:
        it_commits_over_a_note_of_effects_it_does_not_read_on_a_volatile_replica,
        it_commits_over_a_note_of_effects_it_does_not_read_on_a_filesystem_replica;
}
/// Probe: an effect saved on the branch alone by a writer that ends before
/// each write, or that loses the head to another.
async fn zz_alone<S: PeerSpace + 'static>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = Arc::new(test_repo(&operator, &peer).await);
    let mut at = 0;
    for cell in ["alone", "owed", "revision", "induction"] {
        for lost in ["", "quiet", "stack", "alone"] {
            for next in ["stack", "alone", "raw"] {
                at += 1;
                let name = format!("z{at}");
                let branch = layered(&repo, &operator, &name, &["doc:2"]).await?;
                stacked!(branch, &operator, write(NOTES, "cmd/done", "doc:2", "a")?);
                let cells = Cells::new(operator.clone());
                let stopping = repo.branch(&name).open().perform(&cells).await?;
                let (stop, stopped) = oneshot::channel();
                let (there, called) = (Arc::clone(&repo), name.clone());
                cells.before(cell, move |operator| {
                    Box::pin(async move {
                        if lost.is_empty() {
                            let _ = stop.send(());
                            return pending::<()>().await;
                        }
                        let other = async {
                            let other = there.branch(&called).open().perform(operator).await?;
                            match lost {
                                "quiet" => alone!(other, operator, note("doc:6")?),
                                "stack" => stacked!(other, operator, anywhere()?),
                                _ => alone!(other, operator, anywhere()?),
                            }
                            Ok::<_, anyhow::Error>(())
                        };
                        other.await.expect("the other commits");
                    })
                });
                let commit = async {
                    let transaction = stopping.transaction().assert(anywhere()?);
                    let done = transaction.commit().publish().perform(&cells).await;
                    Ok::<_, anyhow::Error>(done.is_ok())
                };
                let said = match select(Box::pin(commit), stopped).await {
                    Either::Left((done, _)) => format!("landed {:?}", done?),
                    Either::Right(_) => "stopped".into(),
                };
                HeldCaches::of(&operator).clear();
                let branch = repo.branch(&name).open().perform(&operator).await?;
                match next {
                    "stack" => stacked!(branch, &operator, note("doc:5")?),
                    "alone" => alone!(branch, &operator, note("doc:5")?),
                    _ => drop(crate::helpers::arrive(&branch, &operator, note("doc:5")?).await?),
                }
                stacked!(branch, &operator, anywhere()?);
                let one = super::fired(&branch, &operator).await?;
                stacked!(branch, &operator, anywhere()?);
                let two = super::fired(&branch, &operator).await?;
                stacked!(branch, &operator, anywhere()?);
                let three = super::fired(&branch, &operator).await?;
                println!(
                    "ZZ ALONE before {cell} lost to [{lost}] ({said}) then {next}: {one:?} {two:?} {three:?}"
                );
            }
        }
    }
    Ok(())
}

on_both_providers! { zz_alone: zz_alone_volatile, zz_alone_filesystem; }
