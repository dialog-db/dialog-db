//! A save that wakes an effect lands while a layer the effect reads is away,
//! and the effect fires once the layer reads (#1598).

use dialog_corpus::DialogCorpusError;

use super::behind::{LOG, commit_without, root};
use super::*;
use crate::{CommitError, WaitingEffect};

const CHANNEL: &str = "channel:";
const SESSION: &str = "session:";

/// The branch `name` with titles for `documents`, `effects` in the primary,
/// and `memory:other` at `minted`, all of it run over.
async fn holding<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    effects: Vec<InductiveRule>,
    minted: &Revision,
) -> Result<Branch> {
    let branch = repo.branch(name).open().perform(operator).await?;
    declare(&branch, operator).await?;
    for layer in [OTHER, LOG] {
        let layer = LayerDeclaration::new(layer.parse()?, LayerType::Branch);
        alone!(branch, operator, layer);
    }
    for effect in effects {
        stacked!(branch, operator, effect);
    }
    for of in ["doc:1", "doc:2", "doc:3"] {
        stacked!(branch, operator, write(PRIMARY, "doc/title", of, "a")?);
    }
    point_at(&branch, operator, OTHER, minted).await?;
    stacked!(branch, operator, note("doc:50")?);
    assert_eq!(fired(&branch, operator).await?, NONE, "{name}");
    Ok(branch)
}

/// Commit twice, and answer what fired at each.
async fn after<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<[Vec<String>; 2]> {
    let mut rows = [Vec::new(), Vec::new()];
    for (at, rows) in rows.iter_mut().enumerate() {
        stacked!(branch, operator, note(&format!("doc:6{at}"))?);
        *rows = fired(branch, operator).await?;
    }
    Ok(rows)
}

/// What a stack opened anew on the branch `name`, where `faults` stand in the
/// way, says waits.
async fn waiting<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    faults: &[(dialog_common::Blake3Hash, Fault)],
) -> Result<Vec<WaitingEffect>> {
    HeldCaches::of(operator).clear();
    let failing = Failing::new(operator.clone());
    for (block, fault) in faults {
        failing.fault(block.clone(), *fault);
    }
    let branch = repo.branch(name).open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    Ok(stack.waiting().perform(&failing).await?)
}

fn gone(of: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    changes.dissociate("cmd/done".parse()?, of.parse()?, Value::String("a".into()));
    Ok(changes)
}

/// Every save lands, whichever way a layer is away, and what they woke fires
/// once when it is back: on each save, and on none whose trigger is gone by
/// then.
async fn lands<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    for (case, fault, alone) in [
        ("away", Fault::Away, false),
        ("absent", Fault::Absent, false),
        ("beside", Fault::Away, true),
    ] {
        let effects = vec![effect(None, None)?];
        let branch = holding(&repo, &operator, case, effects, &minted).await?;
        let away = [(root(&minted), fault)];
        for changes in [
            done(&["doc:1"])?,
            done(&["doc:2", "doc:3"])?,
            note("doc:7")?,
            gone("doc:3")?,
        ] {
            let before = branch.revision();
            commit_without(&repo, &operator, case, &away, changes).await?;
            branch.refresh(&operator).await?;
            assert_ne!(branch.revision(), before, "{case}: it landed");
        }
        if alone {
            alone!(branch, &operator, note("doc:8")?);
        }
        // The layer away may hold effects too, which nobody can name.
        let held = |layers: &[&str]| -> Result<Vec<WaitingEffect>> {
            let layers = layers.iter().map(|layer| Ok(layer.parse()?));
            let layers = layers.collect::<Result<Vec<Entity>>>()?;
            let named = Some(effect(None, None)?.this());
            Ok(vec![
                WaitingEffect {
                    effect: named,
                    held_in: PRIMARY.parse()?,
                    layers: layers.clone(),
                },
                WaitingEffect {
                    effect: None,
                    held_in: OTHER.parse()?,
                    layers,
                },
            ])
        };
        let waits = waiting(&repo, &operator, case, &away).await?;
        assert_eq!(waits, held(&[OTHER])?, "{case}: away");
        let waits = waiting(&repo, &operator, case, &[]).await?;
        assert_eq!(waits, held(&[])?, "{case}: back, and nothing committed");
        HeldCaches::of(&operator).clear();
        let branch = repo.branch(case).open().perform(&operator).await?;
        assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: before");
        let fires = after(&branch, &operator).await?;
        let once = [vec![row("doc:1", "a"), row("doc:2", "a")], vec![]];
        assert_eq!(fires, once, "{case}");
        let waits = waiting(&repo, &operator, case, &[]).await?;
        assert_eq!(waits, [], "{case}: fired");
        stacked!(branch, &operator, done(&["doc:3"])?);
        let then = fired(&branch, &operator).await?;
        assert_eq!(then, [row("doc:3", "a")], "{case}: on what comes then");
    }
    Ok(())
}

/// An effect that reads the primary alone and writes into a layer that is away
/// waits for it too: the save lands, and the effect writes there once the
/// layer is back.
async fn into_away<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let var = |name: &str| json!({ "?": { "name": name } });
    let copies: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": text("log/seen", Some(OTHER)) } },
        "when": [{
            "assert": { "with": { "done": text("cmd/done", Some(PRIMARY)) } },
            "where": { "this": var("this"), "done": var("seen") }
        }]
    }))?;
    let branch = holding(&repo, &operator, "main", vec![copies], &minted).await?;
    let away = [(root(&minted), Fault::Away)];
    let before = branch.revision();
    commit_without(&repo, &operator, "main", &away, done(&["doc:1"])?).await?;
    branch.refresh(&operator).await?;
    assert_ne!(branch.revision(), before, "it landed");
    HeldCaches::of(&operator).clear();
    stacked!(branch, &operator, note("doc:60")?);
    let stack = branch.stack().perform(&operator).await?;
    let rows = seen(&stack, &operator, Some(OTHER)).await?;
    assert_eq!(rows, [row("doc:1", "a")]);
    Ok(())
}

/// An effect that reads and writes layers that read fires with the save, and
/// one it wakes in turn, which reads every layer, once the one away is back.
async fn in_turn<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let var = |name: &str| json!({ "?": { "name": name } });
    let mut into = text("cmd/done", Some(LOG));
    into["cardinality"] = json!("many");
    let first: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "done": into } },
        "when": [{
            "assert": { "with": { "go": text("cmd/go", Some(PRIMARY)) } },
            "where": { "this": var("this"), "go": var("done") }
        }]
    }))?;
    let effects = vec![first, effect(Some(LOG), None)?];
    let branch = holding(&repo, &operator, "main", effects, &minted).await?;
    let away = [(root(&minted), Fault::Away)];
    let go = write(PRIMARY, "cmd/go", "doc:1", "a")?;
    commit_without(&repo, &operator, "main", &away, go).await?;
    HeldCaches::of(&operator).clear();
    branch.refresh(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("done".into(), Term::var("done"));
    let with = json!({ "with": { "done": text("cmd/done", Some(LOG)) } });
    let predicate = serde_json::from_value(with)?;
    let reader = stack.query();
    let query = reader.select(ConceptQuery { predicate, terms });
    let rows: Vec<ConceptConclusion> = query.perform(&operator).try_vec().await?;
    assert_eq!(rows.len(), 1, "the first fired with the save");
    let fires = after(&branch, &operator).await?;
    assert_eq!(fires, [vec![row("doc:1", "a")], vec![]]);
    Ok(())
}

/// What no later commit would find again is refused, and nothing is written:
/// a command, a write into the session, and an effect that writes there. An
/// effect that waits already refuses a command no less.
async fn refuses<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    for (case, wrote, into, waits) in [
        ("command", CHANNEL, None, false),
        ("session", SESSION, None, false),
        ("into-session", PRIMARY, Some(SESSION), false),
        ("command-waiting", CHANNEL, None, true),
        ("session-waiting", SESSION, None, true),
    ] {
        let effects = vec![effect(None, into)?];
        let branch = holding(&repo, &operator, case, effects, &minted).await?;
        let away = [(root(&minted), Fault::Away)];
        if waits {
            commit_without(&repo, &operator, case, &away, done(&["doc:2"])?).await?;
        }
        branch.refresh(&operator).await?;
        let before = branch.revision();
        let changes = write(wrote, "cmd/done", "doc:1", "a")?;
        let refused = commit_without(&repo, &operator, case, &away, changes).await;
        let refused = refused.expect_err("the save is refused");
        assert!(
            matches!(
                refused.downcast_ref::<CommitError>(),
                Some(CommitError::Fact(DialogCorpusError::UnreadLayer { layer, .. }))
                    if layer.to_string() == OTHER
            ),
            "{case}: {refused:?}"
        );
        branch.refresh(&operator).await?;
        assert_eq!(branch.revision(), before, "{case}: nothing is written");
        let held = waiting(&repo, &operator, case, &away).await?;
        let named = held.iter().filter(|waiting| waiting.effect.is_some());
        assert_eq!(named.count(), usize::from(waits), "{case}: {held:?}");
        HeldCaches::of(&operator).clear();
        let fires = after(&branch, &operator).await?;
        let owed: &[String] = &[row("doc:2", "a")];
        assert_eq!(fires[0], owed[usize::from(!waits)..], "{case}");
        assert_eq!(fires[1], NONE, "{case}: once");
    }
    Ok(())
}

/// An effect a peer saved, new here or again, arrives while a layer it reads is
/// away. It stops no save here, not even its own retraction, and waits as one
/// held before does: it fires once on what stands when the layer is back.
async fn arrives<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let mut saved = Changes::new();
    effect(None, None)?.assert(&mut saved);
    let mut withdrawn = Changes::new();
    effect(None, None)?.retract(&mut withdrawn);
    for (case, held) in [("new", vec![]), ("again", vec![effect(None, None)?])] {
        for (then, last, fires) in [
            ("kept", done(&["doc:2"])?, true),
            ("retracted", withdrawn.clone(), false),
        ] {
            let name = format!("{case}-{then}");
            let branch = holding(&repo, &operator, &name, held.clone(), &minted).await?;
            let away = [(root(&minted), Fault::Away)];
            arrive(&branch, &operator, saved.clone()).await?;
            for changes in [note("doc:7")?, done(&["doc:1"])?, last] {
                branch.refresh(&operator).await?;
                let before = branch.revision();
                commit_without(&repo, &operator, &name, &away, changes).await?;
                branch.refresh(&operator).await?;
                assert_ne!(branch.revision(), before, "{name}: it landed");
            }
            HeldCaches::of(&operator).clear();
            let branch = repo.branch(&name).open().perform(&operator).await?;
            assert_eq!(fired(&branch, &operator).await?, NONE, "{name}: before");
            let once = match fires {
                true => vec![row("doc:1", "a"), row("doc:2", "a")],
                false => vec![],
            };
            let then = after(&branch, &operator).await?;
            assert_eq!(then, [once, vec![]], "{name}");
            let waits = waiting(&repo, &operator, &name, &[]).await?;
            assert_eq!(waits, [], "{name}: nothing waits any more");
        }
    }
    Ok(())
}

/// An effect that waits and is saved again unchanged is no install: the save
/// lands, also one that wakes it too, and it fires once on all that came,
/// also where the commit that finds the layer back saves it again.
async fn again<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let saves = |of: &[&str]| -> Result<Changes> {
        let mut changes = done(of)?;
        effect(None, None)?.assert(&mut changes);
        Ok(changes)
    };
    for (case, first, second) in [
        ("held", saves(&[])?, done(&["doc:1", "doc:2"])?),
        ("alone", done(&["doc:1", "doc:2"])?, saves(&[])?),
        ("woken", done(&["doc:1"])?, saves(&["doc:2"])?),
        ("both", saves(&["doc:1"])?, saves(&["doc:2"])?),
    ] {
        for (back, last) in [("unrelated", note("doc:8")?), ("saved", saves(&["doc:3"])?)] {
            let name = format!("{case}-{back}");
            let held = vec![effect(None, None)?];
            let branch = holding(&repo, &operator, &name, held, &minted).await?;
            let away = [(root(&minted), Fault::Away)];
            for changes in [first.clone(), second.clone()] {
                let before = branch.revision();
                commit_without(&repo, &operator, &name, &away, changes).await?;
                branch.refresh(&operator).await?;
                assert_ne!(branch.revision(), before, "{name}: it landed");
            }
            HeldCaches::of(&operator).clear();
            let branch = repo.branch(&name).open().perform(&operator).await?;
            assert_eq!(fired(&branch, &operator).await?, NONE, "{name}: before");
            stacked!(branch, &operator, last);
            let mut once = vec![row("doc:1", "a"), row("doc:2", "a")];
            if back == "saved" {
                once.push(row("doc:3", "a"));
            }
            assert_eq!(fired(&branch, &operator).await?, once, "{name}");
            let then = after(&branch, &operator).await?;
            assert_eq!(then, [NONE, NONE], "{name}: once");
        }
    }
    Ok(())
}

/// Commits staged as one batch: an effect the first leaves waiting waits in
/// the later ones too, and fires once on what each wrote. One that a later
/// commit is the first to wake has nowhere to wait from, as that commit reads
/// no branch: it is refused, and none of the batch lands.
async fn batched<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    for (case, first, lands) in [
        ("woken-first", done(&["doc:1"])?, true),
        ("woken-later", note("doc:5")?, false),
    ] {
        let effects = vec![effect(None, None)?];
        let branch = holding(&repo, &operator, case, effects, &minted).await?;
        let before = branch.revision();
        HeldCaches::of(&operator).clear();
        let failing = Failing::new(operator.clone());
        failing.fault(root(&minted), Fault::Away);
        let through = repo.branch(case).open().perform(&failing).await?;
        let stack = through.stack().perform(&failing).await?;
        let batch = stack.transaction().assert(first).commit();
        let batch = batch.perform(&failing).await?;
        let later = batch.assert(done(&["doc:2"])?).commit().publish();
        let landed = later.perform(&failing).await;
        branch.refresh(&operator).await?;
        if lands {
            landed?;
            assert_ne!(branch.revision(), before, "{case}: it landed");
        } else {
            assert!(
                matches!(
                    landed,
                    Err(CommitError::Fact(DialogCorpusError::UnreadLayer { .. }))
                ),
                "{case}: {landed:?}"
            );
            assert_eq!(branch.revision(), before, "{case}: nothing is written");
        }
        HeldCaches::of(&operator).clear();
        let rows = [row("doc:1", "a"), row("doc:2", "a")];
        let fires = if lands { rows.to_vec() } else { vec![] };
        assert_eq!(after(&branch, &operator).await?, [fires, vec![]], "{case}");
    }
    Ok(())
}

on_both_providers! {
    again:
        it_waits_on_when_it_is_saved_again_on_a_volatile_replica,
        it_waits_on_when_it_is_saved_again_on_a_filesystem_replica;
    arrives:
        it_saves_after_a_peers_effect_arrives_while_a_layer_is_away_on_a_volatile_replica,
        it_saves_after_a_peers_effect_arrives_while_a_layer_is_away_on_a_filesystem_replica;
    into_away:
        it_saves_while_a_layer_an_effect_writes_into_is_away_on_a_volatile_replica,
        it_saves_while_a_layer_an_effect_writes_into_is_away_on_a_filesystem_replica;
    batched:
        it_saves_a_batch_whose_first_commit_leaves_an_effect_waiting_on_a_volatile_replica,
        it_saves_a_batch_whose_first_commit_leaves_an_effect_waiting_on_a_filesystem_replica;
    lands:
        it_saves_while_a_layer_an_effect_reads_is_away_on_a_volatile_replica,
        it_saves_while_a_layer_an_effect_reads_is_away_on_a_filesystem_replica;
    in_turn:
        it_fires_what_reads_and_leaves_what_does_not_on_a_volatile_replica,
        it_fires_what_reads_and_leaves_what_does_not_on_a_filesystem_replica;
    refuses:
        it_refuses_what_no_later_commit_would_find_on_a_volatile_replica,
        it_refuses_what_no_later_commit_would_find_on_a_filesystem_replica;
}
