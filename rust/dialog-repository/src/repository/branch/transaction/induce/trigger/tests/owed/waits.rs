//! A save that wakes an effect lands while a layer the effect reads is away,
//! and the effect fires once the layer reads (#1598).

use dialog_corpus::DialogCorpusError;

use super::behind::{LOG, commit_without, root};
use super::once::{NEXT, go_on, minted_as};
use super::*;
use crate::helpers::Interposing;
use crate::rules::source_attr;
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

/// An effect over what a rule derives waits as well: the save that moves the
/// derived value of a document linked to lands, and the effect fires once the
/// layer is back, for that document alone. What was derived and is not any more
/// by then fires nothing.
async fn derived<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let var = |name: &str| json!({ "?": { "name": name } });
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "done": text("cmd/done", None) } },
        "when": [
            {
                "assert": { "with": { "to": { "the": "doc/link", "as": "entity:" } } },
                "where": { "this": var("this"), "to": var("to") }
            },
            {
                "assert": { "with": { "asked": text("cmd/asked", None) } },
                "where": { "this": var("to"), "asked": var("done") }
            }
        ]
    }))?;
    for (case, fault) in [("away", Fault::Away), ("absent", Fault::Absent)] {
        let effects = vec![effect(None, None)?];
        let branch = holding(&repo, &operator, case, effects, &minted).await?;
        stacked!(branch, &operator, rule.clone().compile()?);
        let mut links = Changes::new();
        for (from, to) in [
            ("doc:1", "doc:11"),
            ("doc:2", "doc:12"),
            ("doc:3", "doc:13"),
        ] {
            let to = Value::Entity(to.parse()?);
            links.associate("doc/link".parse()?, from.parse()?, to, Cardinality::One);
        }
        stacked!(branch, &operator, links);
        stacked!(
            branch,
            &operator,
            write(PRIMARY, "cmd/asked", "doc:13", "a")?
        );
        let fires = fired(&branch, &operator).await?;
        assert_eq!(fires, [row("doc:3", "a")], "{case}: with every layer there");
        let away = [(root(&minted), fault)];
        let mut undone = Changes::new();
        let a = Value::String("a".into());
        undone.dissociate("cmd/asked".parse()?, "doc:12".parse()?, a);
        for changes in [
            write(PRIMARY, "cmd/asked", "doc:11", "a")?,
            write(PRIMARY, "cmd/asked", "doc:12", "a")?,
            undone,
        ] {
            let before = branch.revision();
            commit_without(&repo, &operator, case, &away, changes).await?;
            branch.refresh(&operator).await?;
            assert_ne!(branch.revision(), before, "{case}: it landed");
        }
        HeldCaches::of(&operator).clear();
        assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: before");
        let fires = after(&branch, &operator).await?;
        assert_eq!(fires, [vec![row("doc:1", "a")], vec![]], "{case}");
    }
    Ok(())
}

/// A layer whose tree is here, and a value of it too large for its row is not,
/// is away for the effect that reads the value: the save lands, and the effect
/// fires once the value is there. A save that wakes no such read lands too,
/// and fires what it wakes.
async fn too_large<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let large = "z".repeat(40_000);
    let mut rows = write(PRIMARY, "doc/title", "doc:8", &large)?;
    rows.merge(write(PRIMARY, "doc/title", "doc:9", &large)?);
    let minted = mint_apart(&repo, &operator, "rows", rows).await?;
    let value = Blake3Hash::hash(large.as_bytes());
    for (case, fault) in [("away", Fault::Away), ("absent", Fault::Absent)] {
        let effects = vec![effect(None, None)?];
        let branch = holding(&repo, &operator, case, effects, &minted).await?;
        let written = async || -> Result<Vec<String>> {
            HeldCaches::of(&operator).clear();
            branch.refresh(&operator).await?;
            let stack = branch.stack().perform(&operator).await?;
            seen(&stack, &operator, None).await
        };
        stacked!(branch, &operator, done(&["doc:8"])?);
        let mut fires = vec![row("doc:8", &large)];
        assert!(written().await? == fires, "{case}: with every layer there");
        let away = [(value.clone(), fault)];
        let failed = commit_without(&repo, &operator, case, &away, done(&["doc:2"])?).await?;
        assert_eq!(failed, 0, "{case}: nothing asks for the value");
        fires.insert(0, row("doc:2", "a"));
        assert!(written().await? == fires, "{case}: it fires with the save");
        let before = branch.revision();
        let failed = commit_without(&repo, &operator, case, &away, done(&["doc:9"])?).await?;
        assert_ne!(failed, 0, "{case}: the effect asks for the value");
        assert!(written().await? == fires, "{case}: before");
        assert_ne!(branch.revision(), before, "{case}: it landed");
        stacked!(branch, &operator, note("doc:60")?);
        fires.push(row("doc:9", &large));
        assert!(written().await? == fires, "{case}: once it is there");
        lacking(&branch, &operator, case, &away, &large).await?;
    }
    Ok(())
}

/// While one stack lacks a large value of `memory:other`, the layer is read and
/// written as before, by a save that wakes the effect too, and the value is
/// asked for once. What waited fires once in a stack that has it.
async fn lacking<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    case: &str,
    away: &[(Blake3Hash, Fault)],
    large: &str,
) -> Result<()> {
    HeldCaches::of(operator).clear();
    let mut gone = Changes::new();
    gone.dissociate(
        "log/seen".parse()?,
        "doc:9".parse()?,
        Value::String(large.into()),
    );
    gone.dissociate(
        "cmd/done".parse()?,
        "doc:9".parse()?,
        Value::String("a".into()),
    );
    stacked!(branch, operator, gone);
    HeldCaches::of(operator).clear();
    let failing = Failing::new(operator.clone());
    for (value, fault) in away {
        failing.fault(value.clone(), *fault);
    }
    branch.refresh(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    stack.assert(done(&["doc:9"])?).perform(&failing).await?;
    let fetched = failing.fetched();
    assert_ne!(fetched, 0, "{case}: the effect asks for the value");
    for changes in [
        write(OTHER, "doc/title", "doc:4", "a")?,
        write(OTHER, "cmd/done", "doc:4", "a")?,
        write(OTHER, "doc/body", "doc:5", "a")?,
    ] {
        stack.assert(changes).perform(&failing).await?;
    }
    // Nor does a stack opened anew ask, and it says which layer lacks it.
    HeldCaches::of(operator).clear();
    branch.refresh(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    stack.assert(note("doc:62")?).perform(&failing).await?;
    assert_eq!(failing.fetched(), fetched, "{case}: it is asked for once");
    let named = effect(None, None)?.this();
    let waits = stack.waiting().perform(&failing).await?;
    let waits: Vec<_> = waits.into_iter().map(|it| (it.effect, it.layers)).collect();
    assert_eq!(waits, [(Some(named), vec![OTHER.parse()?])], "{case}");
    HeldCaches::of(operator).clear();
    branch.refresh(operator).await?;
    let read = branch.stack().perform(operator).await?;
    let rows = seen(&read, operator, None).await?;
    let fires = rows.iter().any(|row| row.starts_with("doc:4"));
    assert!(!fires, "{case}: what wakes it now waits with it");
    stacked!(branch, operator, note("doc:61")?);
    let stack = branch.stack().perform(operator).await?;
    let rows = seen(&stack, operator, None).await?;
    let fires = ["doc:4", "doc:9"].map(|of| rows.iter().filter(|row| row.starts_with(of)).count());
    assert_eq!(fires, [1, 1], "{case}: both, once the value is there");
    assert_eq!(stack.waiting().perform(operator).await?, [], "{case}");
    Ok(())
}

/// `changes` as written into `layer`, or into the primary.
fn placed(layer: &str, changes: Changes) -> Result<Changes> {
    Ok(match layer {
        PRIMARY => changes,
        layer => changes.into_layer(layer.parse()?),
    })
}

/// An effect withdrawn while it waits, for a value or for a whole layer, waits
/// no more from that save on, whether this replica takes it back, replaces it
/// by another, or takes in what a peer took back. It never fires, once what it
/// waited for is there.
async fn withdrawn<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let large = "z".repeat(40_000);
    let rows = write(PRIMARY, "doc/title", "doc:9", &large)?;
    let minted = mint_apart(&repo, &operator, "rows", rows).await?;
    let value = Blake3Hash::hash(large.as_bytes());
    let waits_for = [
        ("value", value, Fault::Absent),
        ("gone", root(&minted), Fault::Absent),
        ("failing", root(&minted), Fault::Away),
    ];
    let whole = effect(None, None)?;
    // Another effect on the same trigger, which reads nothing that is away.
    let var = |name: &str| json!({ "?": { "name": name } });
    let other: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "is": text("log/other", None) } },
        "when": [{
            "assert": { "with": { "is": text("cmd/done", Some(PRIMARY)) } },
            "where": { "this": var("this"), "is": var("is") }
        }]
    }))?;
    let other = other.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?;
    let (mut held, mut gone) = (Changes::new(), Changes::new());
    whole.clone().assert(&mut held);
    whole.clone().retract(&mut gone);
    let mut replaced = gone.clone();
    other.assert(&mut replaced);
    // A layer that does not read is listed beside them, for its own effects.
    let named = |listed: Vec<WaitingEffect>| -> Vec<Option<Entity>> {
        let effects = listed.into_iter().map(|it| it.effect);
        effects.filter(Option::is_some).collect()
    };
    for (why, block, fault) in waits_for {
        let away = [(block, fault)];
        for holder in [PRIMARY, LOG] {
            for how in ["taken-back", "replaced", "by-a-peer", "by-a-peer-alone"] {
                // What a peer writes into a layer arrives with the layer, and
                // nothing is retracted from one while another does not read.
                let by_peer = how.starts_with("by-a-peer");
                if holder != PRIMARY && (by_peer || why != "value") {
                    continue;
                }
                // An effect is installed through a stack only where every layer
                // reads; on the branch alone it always is.
                let apart = how == "replaced" && why != "value";
                let case = &format!("{why}-{how}-{}", holder.replace(':', "-"));
                let branch = holding(&repo, &operator, case, vec![], &minted).await?;
                stacked!(branch, &operator, placed(holder, held.clone())?);
                commit_without(&repo, &operator, case, &away, done(&["doc:9"])?).await?;
                let listed = named(waiting(&repo, &operator, case, &away).await?);
                assert_eq!(listed, [Some(whole.this())], "{case}");
                commit_without(&repo, &operator, case, &away, note("doc:60")?).await?;
                let listed = named(waiting(&repo, &operator, case, &away).await?);
                assert_eq!(listed, [Some(whole.this())], "{case}");
                if by_peer {
                    let from = format!("{case}-peer");
                    let theirs = repo.branch(&from).open().perform(&operator).await?;
                    branch.refresh(&operator).await?;
                    let pull = theirs.pull(Download::MinimalRanges).from(&branch);
                    pull.perform(&operator).await?;
                    alone!(theirs, &operator, gone.clone());
                    let pull = branch.pull(Download::MinimalRanges).from(&theirs);
                    pull.perform(&operator).await?;
                    branch.refresh(&operator).await?;
                    match how {
                        "by-a-peer" => {
                            let note = note("doc:61")?;
                            commit_without(&repo, &operator, case, &away, note).await?;
                        }
                        _ => alone!(branch, &operator, note("doc:61")?),
                    }
                } else {
                    let changes = match how {
                        "replaced" => replaced.clone(),
                        _ => gone.clone(),
                    };
                    let changes = placed(holder, changes)?;
                    match apart {
                        true => alone!(branch, &operator, changes),
                        false => {
                            commit_without(&repo, &operator, case, &away, changes).await?;
                        }
                    }
                }
                let listed = named(waiting(&repo, &operator, case, &away).await?);
                assert_eq!(listed, [], "{case}");
                HeldCaches::of(&operator).clear();
                branch.refresh(&operator).await?;
                assert_eq!(after(&branch, &operator).await?, [NONE, NONE], "{case}");
            }
        }
    }
    Ok(())
}

/// An effect that needed the missing value through a rule waits no more from the
/// save after the one that withdraws the rule, and does not fire.
async fn through<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let large = "z".repeat(40_000);
    let rows = write(PRIMARY, "doc/heading", "doc:9", &large)?;
    let minted = mint_apart(&repo, &operator, "rows", rows).await?;
    let away = [(Blake3Hash::hash(large.as_bytes()), Fault::Absent)];
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str| {
        json!({
            "assert": { "with": { "is": text(the, None) } },
            "where": { "this": var("this"), "is": var("is") }
        })
    };
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "is": text("doc/shown", None) } },
        "when": [read("doc/heading")]
    }))?;
    let rule = rule.compile()?;
    let waits: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "is": text("log/seen", None) } },
        "when": [
            {
                "assert": { "with": { "done": text("cmd/done", None) } },
                "where": { "this": var("this"), "done": var("done") }
            },
            read("doc/shown")
        ]
    }))?;
    let waits = waits.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?;
    let (mut held, mut gone) = (Changes::new(), Changes::new());
    waits.assert(&mut held);
    rule.clone().retract(&mut gone);
    for holder in [PRIMARY, LOG] {
        let case = &holder.replace(':', "-");
        let branch = holding(&repo, &operator, case, vec![], &minted).await?;
        stacked!(branch, &operator, placed(holder, held.clone())?);
        stacked!(branch, &operator, rule.clone());
        commit_without(&repo, &operator, case, &away, done(&["doc:9"])?).await?;
        let listed = waiting(&repo, &operator, case, &away).await?;
        assert_eq!(listed.len(), 1, "{case}");
        // The save that withdraws the rule still reads through it.
        commit_without(&repo, &operator, case, &away, gone.clone()).await?;
        commit_without(&repo, &operator, case, &away, note("doc:61")?).await?;
        let listed = waiting(&repo, &operator, case, &away).await?;
        assert_eq!(listed, [], "{case}");
        branch.refresh(&operator).await?;
        assert_eq!(after(&branch, &operator).await?, [NONE, NONE], "{case}");
    }
    Ok(())
}

/// A save that touches nothing a waiting effect reads does no more for the
/// many documents it waits with than for a few, and looks for the value that
/// is missing in the local store alone.
async fn beside_many<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let large = "z".repeat(40_000);
    let rows = write(PRIMARY, "doc/title", "doc:9", &large)?;
    let minted = mint_apart(&repo, &operator, "rows", rows).await?;
    let away = [(Blake3Hash::hash(large.as_bytes()), Fault::Absent)];
    let mut took = Vec::new();
    for (name, waits, count) in [
        ("none", false, 1_500),
        ("few", true, 3),
        ("many", true, 1_500),
    ] {
        let effects = vec![effect(None, None)?];
        holding(&repo, &operator, name, effects, &minted).await?;
        let documents: Vec<String> = (0..count).map(|at| format!("item:{at}")).collect();
        let mut woken: Vec<&str> = documents.iter().map(String::as_str).collect();
        woken.extend(waits.then_some("doc:9"));
        commit_without(&repo, &operator, name, &away, done(&woken)?).await?;
        let failing = Failing::new(operator.clone());
        for (value, fault) in &away {
            failing.fault(value.clone(), *fault);
        }
        let counting = Interposing::new(failing);
        HeldCaches::of(&operator).clear();
        let through = repo.branch(name).open().perform(&counting).await?;
        let stack = through.stack().perform(&counting).await?;
        let listed = stack.waiting().perform(&counting).await?;
        assert_eq!(listed.len(), usize::from(waits), "{name}");
        let mut saves = Vec::new();
        for of in ["doc:60", "doc:61"] {
            let before = (counting.reads(), counting.loads());
            stack.assert(note(of)?).perform(&counting).await?;
            saves.push((counting.reads() - before.0, counting.loads() - before.1));
        }
        assert_eq!(counting.inner().fetched(), 0, "{name}: no remote is asked");
        took.push((name, saves));
    }
    let [(_, none), (_, few), (_, many)] = &took[..] else {
        unreachable!("three cases");
    };
    // The first save of a stack reads the rules as well.
    let (none, few, many) = (none[1], few[1], many[1]);
    // Where the seams of a tree fall is by its keys, which moves a read or two.
    // Reading what waits would be a leaf for every few of the 1,500.
    assert!(many.0 <= few.0 + 4, "{many:?} for many, {few:?} for few");
    assert!(many.0 <= none.0 + 4, "{many:?}, {none:?} where none waits");
    let looks = [many.1, few.1, none.1];
    assert_eq!(looks, [1, 1, 0], "the value is looked for once");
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

/// An effect an earlier release stored, which an upgrade moves while a layer
/// it reads is away: here, or on a peer, whose move arrives. It fires for what
/// came since the earlier release stopped, once, as with the layer there, and
/// not for what it had met, however long it waits and also where the layer is
/// away again when it is saved again.
async fn moves<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let before: Entity = "rule:11111111111111111111111111111111".parse()?;
    let rule = effect(None, None)?;
    let body = Value::Bytes(rule.encode());
    for (case, here, last) in [
        ("arrives", false, note("doc:7")?),
        ("arrives-woken", false, done(&["doc:2"])?),
        ("arrives-again", false, {
            let mut saved = done(&["doc:2"])?;
            rule.clone().assert(&mut saved);
            saved
        }),
        ("here", true, note("doc:7")?),
        ("here-woken", true, done(&["doc:2"])?),
    ] {
        let mut fires = Vec::new();
        for (way, away) in [
            ("there", vec![]),
            ("away", vec![(root(&minted), Fault::Away)]),
        ] {
            let name = format!("{case}-{way}");
            // What the branch holds when this release first runs its rules is
            // what the earlier one ran them over.
            let branch = repo.branch(&name).open().perform(&operator).await?;
            let mut stored = done(&["doc:1"])?;
            let source = body.clone();
            stored.associate(source_attr(), before.clone(), source, Cardinality::One);
            arrive(&branch, &operator, stored).await?;
            let branch = holding(&repo, &operator, &name, vec![], &minted).await?;

            let mut since = done(&["doc:3"])?;
            if !here {
                rule.clone().assert(&mut since);
                since.dissociate(source_attr(), before.clone(), body.clone());
            }
            arrive(&branch, &operator, since).await?;
            branch.refresh(&operator).await?;
            if here {
                branch.upgrade_rules().perform(&operator).await?;
            }
            for changes in [note("doc:8")?, last.clone(), note("doc:9")?] {
                branch.refresh(&operator).await?;
                let at = branch.revision();
                commit_without(&repo, &operator, &name, &away, changes).await?;
                branch.refresh(&operator).await?;
                assert_ne!(branch.revision(), at, "{name}: it landed");
            }
            HeldCaches::of(&operator).clear();
            let branch = repo.branch(&name).open().perform(&operator).await?;
            let mut rows = fired(&branch, &operator).await?;
            if !here && !away.is_empty() {
                assert_eq!(rows, NONE, "{name}: it waits");
            }
            let [then, later] = after(&branch, &operator).await?;
            assert_eq!(later, NONE, "{name}: once");
            rows.extend(then);
            rows.sort();
            fires.push(rows);
            let waits = waiting(&repo, &operator, &name, &[]).await?;
            assert_eq!(waits, [], "{name}: nothing waits any more");
        }
        let expected = match case.ends_with("woken") || case.ends_with("again") {
            true => vec![row("doc:2", "a"), row("doc:3", "a")],
            false => vec![row("doc:3", "a")],
        };
        assert_eq!(fires, [expected.clone(), expected], "{case}");
    }
    Ok(())
}

/// An effect that runs here and waits, whose body a peer still on an earlier
/// release brings back, and which is then moved again, here or there. That is
/// no install: it fires once for what came while the layer was away, and never
/// again for what it fired for before.
async fn moves_again<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let before: Entity = "rule:11111111111111111111111111111111".parse()?;
    let rule = effect(None, None)?;
    let body = Value::Bytes(rule.encode());
    for here in [true, false] {
        for (way, away) in [
            ("there", vec![]),
            ("away", vec![(root(&minted), Fault::Away)]),
        ] {
            let name = format!("{way}-{here}");
            let effects = vec![rule.clone()];
            let branch = holding(&repo, &operator, &name, effects, &minted).await?;
            stacked!(branch, &operator, done(&["doc:3"])?);
            let mut rows = fired(&branch, &operator).await?;
            commit_without(&repo, &operator, &name, &away, done(&["doc:1"])?).await?;

            let mut back = Changes::new();
            let source = body.clone();
            back.associate(source_attr(), before.clone(), source, Cardinality::One);
            branch.refresh(&operator).await?;
            arrive(&branch, &operator, back).await?;
            commit_without(&repo, &operator, &name, &away, note("doc:7")?).await?;
            branch.refresh(&operator).await?;
            if here {
                branch.upgrade_rules().perform(&operator).await?;
            } else {
                let mut moved = Changes::new();
                rule.clone().assert(&mut moved);
                moved.dissociate(source_attr(), before.clone(), body.clone());
                arrive(&branch, &operator, moved).await?;
            }
            commit_without(&repo, &operator, &name, &away, done(&["doc:2"])?).await?;
            HeldCaches::of(&operator).clear();
            let branch = repo.branch(&name).open().perform(&operator).await?;
            rows.extend(fired(&branch, &operator).await?);
            for fired in after(&branch, &operator).await? {
                rows.extend(fired);
            }
            rows.sort();
            let once = [row("doc:1", "a"), row("doc:2", "a"), row("doc:3", "a")];
            assert_eq!(rows, once, "{name}");
            let waits = waiting(&repo, &operator, &name, &[]).await?;
            assert_eq!(waits, [], "{name}: nothing waits any more");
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

/// The documents an effect wrote `log/also` of into [`LOG`], taken away as
/// [`fired`] does.
async fn logged<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<Vec<String>> {
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    let with = json!({ "with": { "also": text("log/also", Some(LOG)) } });
    let predicate = serde_json::from_value(with)?;
    let reader = stack.query();
    let query = reader.select(ConceptQuery { predicate, terms });
    let rows: Vec<ConceptConclusion> = query.perform(operator).try_vec().await?;
    let mut taken = Changes::new();
    for row in &rows {
        let also = Value::String("a".into());
        taken.dissociate("log/also".parse()?, row.entity().clone(), also);
    }
    if !rows.is_empty() {
        let mut placed = Changes::new();
        placed.merge(taken.into_layer(LOG.parse()?));
        stacked!(branch, operator, placed);
    }
    Ok(rows.iter().map(|row| row.entity().to_string()).collect())
}

/// A process that ends once a save that left an effect waiting moved the head,
/// and before it moves the watermark: whoever comes next, while the layer is
/// away or once it is back, finds what waits beside that head. It fires once,
/// and the effect that did run with the save does not run again.
async fn ends<S: PeerSpace + 'static>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    minted_as(&repo, &operator, "peer").await?;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let away = [(root(&minted), Fault::Away)];
    let var = |name: &str| json!({ "?": { "name": name } });
    let mut into = text("log/also", Some(LOG));
    into["cardinality"] = json!("many");
    let reads_what_reads: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "also": into } },
        "when": [{
            "assert": { "with": { "done": text("cmd/done", Some(PRIMARY)) } },
            "where": { "this": var("this"), "done": var("also") }
        }]
    }))?;
    for next in NEXT {
        for back in [true, false] {
            let name = format!("{next:?}-{back}");
            let effects = vec![effect(None, None)?, reads_what_reads.clone()];
            let branch = holding(&repo, &operator, &name, effects, &minted).await?;
            let before = branch.revision();
            HeldCaches::of(&operator).clear();
            let failing = Failing::new(operator.clone());
            failing.fault(root(&minted), Fault::Away);
            let cells = Cells::new(failing);
            let stopping = repo.branch(&name).open().perform(&cells).await?;
            let (stop, stopped) = oneshot::channel();
            cells.before("induction", move |_| {
                Box::pin(async move {
                    let _ = stop.send(());
                    pending::<()>().await
                })
            });
            let stack = stopping.stack().perform(&cells).await?;
            let commit = Box::pin(stack.assert(done(&["doc:1"])?).perform(&cells));
            let Either::Right(_) = select(commit, stopped).await else {
                anyhow::bail!("{name}: the commit was not stopped");
            };

            HeldCaches::of(&operator).clear();
            let branch = repo.branch(&name).open().perform(&operator).await?;
            assert_ne!(branch.revision(), before, "{name}: it landed");
            let waits = waiting(&repo, &operator, &name, &away).await?;
            let named = waits.iter().filter_map(|waiting| waiting.effect.clone());
            let named: Vec<Entity> = named.collect();
            assert_eq!(named, [effect(None, None)?.this()], "{name}: it waits");
            HeldCaches::of(&operator).clear();
            if !back {
                commit_without(&repo, &operator, &name, &away, note("doc:7")?).await?;
                HeldCaches::of(&operator).clear();
            }
            go_on(&repo, &operator, &branch, next).await?;
            // Either of the two takes away what it reads by a commit through a
            // stack, which fires what waits.
            let also = logged(&branch, &operator).await?;
            assert_eq!(also, ["doc:1"], "{name}: it fired with the save");
            let fires = fired(&branch, &operator).await?;
            assert_eq!(fires, [row("doc:1", "a")], "{name}: it fired once back");
            assert_eq!(
                after(&branch, &operator).await?,
                [NONE, NONE],
                "{name}: once"
            );
            let also = logged(&branch, &operator).await?;
            assert_eq!(also, NONE, "{name}: once");
            let waits = waiting(&repo, &operator, &name, &[]).await?;
            assert_eq!(waits, [], "{name}: nothing waits any more");
        }
    }
    Ok(())
}

on_both_providers! {
    ends:
        it_finds_what_waits_after_a_writer_that_ended_on_a_volatile_replica,
        it_finds_what_waits_after_a_writer_that_ended_on_a_filesystem_replica;
    again:
        it_waits_on_when_it_is_saved_again_on_a_volatile_replica,
        it_waits_on_when_it_is_saved_again_on_a_filesystem_replica;
    arrives:
        it_saves_after_a_peers_effect_arrives_while_a_layer_is_away_on_a_volatile_replica,
        it_saves_after_a_peers_effect_arrives_while_a_layer_is_away_on_a_filesystem_replica;
    derived:
        it_saves_while_an_effect_over_what_is_derived_waits_on_a_volatile_replica,
        it_saves_while_an_effect_over_what_is_derived_waits_on_a_filesystem_replica;
    too_large:
        it_saves_while_a_large_value_an_effect_reads_is_away_on_a_volatile_replica,
        it_saves_while_a_large_value_an_effect_reads_is_away_on_a_filesystem_replica;
    withdrawn:
        it_waits_no_more_once_what_waited_is_withdrawn_on_a_volatile_replica,
        it_waits_no_more_once_what_waited_is_withdrawn_on_a_filesystem_replica;
    through:
        it_waits_no_more_once_the_rule_it_reads_through_is_withdrawn_on_a_volatile_replica,
        it_waits_no_more_once_the_rule_it_reads_through_is_withdrawn_on_a_filesystem_replica;
    beside_many:
        it_saves_beside_an_effect_that_waits_with_many_on_a_volatile_replica,
        it_saves_beside_an_effect_that_waits_with_many_on_a_filesystem_replica;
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
    moves:
        it_fires_a_moved_effect_once_after_a_layer_was_away_on_a_volatile_replica,
        it_fires_a_moved_effect_once_after_a_layer_was_away_on_a_filesystem_replica;
    moves_again:
        it_fires_a_waiting_effect_moved_again_once_on_a_volatile_replica,
        it_fires_a_waiting_effect_moved_again_once_on_a_filesystem_replica;
    refuses:
        it_refuses_what_no_later_commit_would_find_on_a_volatile_replica,
        it_refuses_what_no_later_commit_would_find_on_a_filesystem_replica;
}

/// Over every short order: an earlier release's body comes, is moved here or
/// by a peer, a second layer is pointed at a tree with rows, a save. What
/// fires with blocks away until the end against what fires with them there.
async fn zz_moved<S: PeerSpace>(
    operator: Peer<S, Session>,
    peer: Peer<S>,
    deep: usize,
) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let more = mint_apart(&repo, &operator, "more", done(&["doc:3"])?).await?;
    let before: Entity = "rule:11111111111111111111111111111111".parse()?;
    let rule = effect(None, None)?;
    let body = Value::Bytes(rule.encode());
    let ops = ["S1", "S2", "N", "L", "B", "U", "M"];
    let mut scripts: Vec<Vec<&str>> = vec![vec![]];
    let mut last = scripts.clone();
    for depth in 1..=deep {
        last = last
            .iter()
            .flat_map(|script| {
                ops.iter().map(|op| {
                    let mut script = script.clone();
                    script.push(*op);
                    script
                })
            })
            .filter(|script| {
                let once = |op: &str| script.iter().filter(|it| **it == op).count() < 2;
                once("L")
                    && once("S1")
                    && once("S2")
                    && once("N")
                    && script.windows(2).all(|two| two[0] != two[1])
            })
            .collect();
        // The longest ones only where a rule can move with a layer behind.
        scripts.extend(
            last.iter()
                .filter(|script| {
                    depth < 4
                        || script.contains(&"L") && (script.contains(&"U") || script.contains(&"M"))
                })
                .cloned(),
        );
    }
    let (mut total, mut differ, mut left_over) = (0, 0, 0);
    let mut wrote = 0;
    for (at, script) in scripts.iter().enumerate() {
        for old in [false, true] {
            let mut told: Vec<(&str, Vec<String>)> = Vec::new();
            for way in ["there", "other", "log", "both"] {
                total += 1;
                let name = format!("m{at}-{old}-{way}");
                let mut faults = Vec::new();
                if way == "other" || way == "both" {
                    faults.push((root(&minted), Fault::Away));
                }
                if way == "log" || way == "both" {
                    faults.push((root(&more), Fault::Away));
                }
                if old {
                    let branch = repo.branch(&name).open().perform(&operator).await?;
                    let mut stored = Changes::new();
                    stored.associate(
                        source_attr(),
                        before.clone(),
                        body.clone(),
                        Cardinality::One,
                    );
                    arrive(&branch, &operator, stored).await?;
                }
                let effects = if old { vec![] } else { vec![rule.clone()] };
                let branch = holding(&repo, &operator, &name, effects, &minted).await?;
                let mut rows: Vec<String> = Vec::new();
                let take_away = async |rows: &mut Vec<String>| -> Result<()> {
                    branch.refresh(&operator).await?;
                    let stack = branch.stack().perform(&operator).await?;
                    let now = seen(&stack, &operator, None).await?;
                    let mut taken = Changes::new();
                    for row in &now {
                        let of = row.split(' ').next().unwrap_or_default().parse()?;
                        taken.dissociate("log/seen".parse()?, of, Value::String("a".into()));
                    }
                    if !now.is_empty() {
                        arrive(&branch, &operator, taken).await?;
                        branch.refresh(&operator).await?;
                    }
                    rows.extend(now);
                    Ok(())
                };
                for op in script {
                    branch.refresh(&operator).await?;
                    match *op {
                        "S1" => commit_without(&repo, &operator, &name, &faults, done(&["doc:1"])?)
                            .await
                            .map(|_| ())?,
                        "S2" => commit_without(&repo, &operator, &name, &faults, done(&["doc:2"])?)
                            .await
                            .map(|_| ())?,
                        "N" => commit_without(&repo, &operator, &name, &faults, note("doc:9")?)
                            .await
                            .map(|_| ())?,
                        "L" => point_at(&branch, &operator, LOG, &more).await?,
                        "B" => {
                            let mut back = Changes::new();
                            back.associate(
                                source_attr(),
                                before.clone(),
                                body.clone(),
                                Cardinality::One,
                            );
                            arrive(&branch, &operator, back).await?;
                        }
                        "U" => {
                            HeldCaches::of(&operator).clear();
                            let failing = Failing::new(operator.clone());
                            for (block, fault) in &faults {
                                failing.fault(block.clone(), *fault);
                            }
                            let through = repo.branch(&name).open().perform(&failing).await?;
                            through.upgrade_rules().perform(&failing).await?;
                        }
                        _ => {
                            let mut moved = Changes::new();
                            rule.clone().assert(&mut moved);
                            moved.dissociate(source_attr(), before.clone(), body.clone());
                            arrive(&branch, &operator, moved).await?;
                        }
                    }
                    take_away(&mut rows).await?;
                }
                commit_without(&repo, &operator, &name, &faults, note("doc:8")?).await?;
                take_away(&mut rows).await?;
                HeldCaches::of(&operator).clear();
                for of in ["doc:71", "doc:72"] {
                    stacked!(branch, &operator, note(of)?);
                    take_away(&mut rows).await?;
                }
                rows.sort();
                if !rows.is_empty() {
                    wrote += 1;
                }
                if !waiting(&repo, &operator, &name, &[]).await?.is_empty() {
                    left_over += 1;
                    println!("ZZ LEFT {script:?} old {old} {way}");
                }
                told.push((way, rows));
            }
            let there = told[0].1.clone();
            for (way, rows) in &told[1..] {
                if *rows != there {
                    differ += 1;
                    println!("ZZ DIFFER {script:?} old {old} {way}: {rows:?} there {there:?}");
                }
            }
        }
    }
    println!("ZZ MOVED {total} runs, {wrote} wrote, {differ} differ, {left_over} left");
    Ok(())
}

#[dialog_common::test]
async fn zz_moved_volatile() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let deep = std::env::var("DEEP")
        .ok()
        .and_then(|it| it.parse().ok())
        .unwrap_or(4);
    zz_moved(operator, peer, deep).await
}
/// The layer the effect of the orders concludes in, `INTO`, or the primary.
fn zz_into() -> Option<&'static str> {
    match std::env::var("INTO").as_deref() {
        Ok("other") => Some(OTHER),
        Ok("log") => Some(LOG),
        _ => None,
    }
}

fn zz_effect() -> Result<InductiveRule> {
    effect(None, zz_into())
}

/// As [`fired`], of the layer the effect concludes in.
async fn zz_fired<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<Vec<String>> {
    let Some(into) = zz_into() else {
        return fired(branch, operator).await;
    };
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let rows = seen(&stack, operator, None).await?;
    assert_eq!(
        rows,
        seen(&stack, operator, Some(into)).await?,
        "it lands there"
    );
    let mut taken = Changes::new();
    for row in &rows {
        let of = row.split(' ').next().unwrap_or_default().parse()?;
        let is = Value::String("a".into());
        taken.dissociate_in(into.parse()?, "log/seen".parse()?, of, is);
    }
    if !rows.is_empty() {
        stack.assert(taken).perform(operator).await?;
        branch.refresh(operator).await?;
    }
    Ok(rows)
}

async fn zz_after<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<[Vec<String>; 2]> {
    let mut fires = [Vec::new(), Vec::new()];
    for (at, of) in ["doc:61", "doc:62"].into_iter().enumerate() {
        stacked!(branch, operator, note(of)?);
        fires[at] = zz_fired(branch, operator).await?;
    }
    Ok(fires)
}

fn zz_change(op: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    match op.trim_start_matches('P') {
        "S1" => done(&["doc:1"])?.assert(&mut changes),
        "S2" => done(&["doc:2"])?.assert(&mut changes),
        "G1" => gone("doc:1")?.assert(&mut changes),
        "E-" => zz_effect()?.retract(&mut changes),
        "E+" => zz_effect()?.assert(&mut changes),
        "B" => {
            done(&["doc:1"])?.assert(&mut changes);
            zz_effect()?.assert(&mut changes);
        }
        "N" => note("doc:9")?.assert(&mut changes),
        _ => unreachable!(),
    }
    Ok(changes)
}

/// Commit `changes` as a process that ends before it moves the watermark.
/// Whether it did: one that moves none commits as any other.
async fn zz_ends<S: PeerSpace + 'static>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    blocks: &[(dialog_common::Blake3Hash, Fault)],
    changes: Changes,
) -> Result<bool> {
    HeldCaches::of(operator).clear();
    let failing = Failing::new(operator.clone());
    for (block, fault) in blocks {
        failing.fault(block.clone(), *fault);
    }
    let cells = Cells::new(failing);
    let branch = repo.branch(name).open().perform(&cells).await?;
    let (stop, stopped) = oneshot::channel();
    cells.before("induction", move |_| {
        Box::pin(async move {
            let _ = stop.send(());
            pending::<()>().await
        })
    });
    let stack = branch.stack().perform(&cells).await?;
    let commit = Box::pin(stack.assert(changes).perform(&cells));
    let ended = match select(commit, stopped).await {
        Either::Left((done, _)) => {
            done?;
            false
        }
        Either::Right(_) => true,
    };
    HeldCaches::of(operator).clear();
    Ok(ended)
}

async fn zz_sequences<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    peer: Peer<S>,
    depth: usize,
    present: bool,
) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    // `A` before one: that commit is on the branch alone.
    let ops = [
        "S1", "S2", "G1", "E-", "E+", "B", "N", "PS1", "PG1", "PE-", "PE+", "AS1", "AN", "AE+",
        // `K` before one: its process ends once the head moved.
        "KS1", "KG1", "KB", "KN", "KE-", "KE+",
    ];
    let mut scripts: Vec<Vec<&str>> = vec![vec![]];
    let mut last = scripts.clone();
    for _ in 0..depth {
        last = last
            .iter()
            .flat_map(|script| {
                ops.iter().map(|op| {
                    let mut script = script.clone();
                    script.push(*op);
                    script
                })
            })
            .collect();
        scripts.extend(last.clone());
    }
    if std::env::var("ENDS_ONLY").is_ok() {
        scripts.retain(|script| script.iter().any(|op| op.starts_with('K')));
    }
    let (mut total, mut refusals, mut twice, mut lost, mut left_over) = (0, 0, 0, 0, 0);
    let mut stopped = 0;
    for (at, script) in scripts.iter().enumerate() {
        for held in [true, false] {
            total += 1;
            let name = format!("z{at}-{held}");
            let effects = if held { vec![zz_effect()?] } else { vec![] };
            let branch = holding(&repo, &operator, &name, effects, &minted).await?;
            let blocks = match present {
                true => vec![],
                false => vec![(root(&minted), Fault::Away)],
            };
            let (mut there, mut one_there, mut two_there) = (held, false, false);
            // Taken after each step where the layer is there, so that a
            // fire that writes what stands already shows too.
            let mut fires: Vec<String> = Vec::new();
            for op in script {
                branch.refresh(&operator).await?;
                let (apart, bare) = match op.strip_prefix('A') {
                    Some(bare) => (true, bare),
                    None => (false, op.trim_start_matches('K')),
                };
                let changes = zz_change(bare)?;
                let before = branch.revision();
                let landed = if op.starts_with('K') {
                    match zz_ends(&repo, &operator, &name, &blocks, changes).await {
                        Ok(ended) => {
                            stopped += usize::from(ended);
                            Ok(())
                        }
                        Err(error) => Err(error),
                    }
                } else if bare.starts_with('P') {
                    arrive(&branch, &operator, changes)
                        .await
                        .map(|_| ())
                        .map_err(anyhow::Error::from)
                } else if apart {
                    let alone = async {
                        HeldCaches::of(&operator).clear();
                        let failing = Failing::new(operator.clone());
                        for (block, fault) in &blocks {
                            failing.fault(block.clone(), *fault);
                        }
                        let through = repo.branch(&name).open().perform(&failing).await?;
                        alone!(through, &failing, changes);
                        Ok::<_, anyhow::Error>(())
                    };
                    alone.await
                } else {
                    commit_without(&repo, &operator, &name, &blocks, changes)
                        .await
                        .map(|_| ())
                };
                branch.refresh(&operator).await?;
                if let Err(error) = landed {
                    refusals += 1;
                    assert_eq!(before, branch.revision(), "{script:?} wrote on a refusal");
                    println!(
                        "ZZ REFUSED {op} there {there}: {script:?} held {held} {}",
                        error.to_string().chars().take(60).collect::<String>()
                    );
                    continue;
                }
                if present {
                    fires.extend(zz_fired(&branch, &operator).await?);
                    branch.refresh(&operator).await?;
                }
                match bare.trim_start_matches('P') {
                    "S1" => one_there = true,
                    "S2" => two_there = true,
                    "G1" => one_there = false,
                    "E-" => there = false,
                    "E+" => there = true,
                    "B" => (there, one_there) = (true, true),
                    _ => {}
                }
            }
            HeldCaches::of(&operator).clear();
            let branch = repo.branch(&name).open().perform(&operator).await?;
            let early = zz_fired(&branch, &operator).await?;
            let [one, two] = zz_after(&branch, &operator).await?;
            let left = waiting(&repo, &operator, &name, &[]).await?.len();
            let mut rows = [early.clone(), one.clone(), two.clone()].concat();
            fires.extend(rows.iter().cloned());
            fires.sort();
            println!("ZZ FIRES {present} {script:?} held {held}: {fires:?}");
            let count = rows.len();
            rows.sort();
            rows.dedup();
            let said = format!("{script:?} held {held}: {early:?} {one:?} {two:?} left {left}");
            if rows.len() != count {
                twice += 1;
                println!("ZZ TWICE {present} {said}");
            }
            let missing =
                |stands: bool, of: &str| there && stands && !fires.contains(&row(of, "a"));
            if missing(one_there, "doc:1") || missing(two_there, "doc:2") {
                lost += 1;
                println!("ZZ LOST {said}");
            }
            if left > 0 {
                left_over += 1;
                println!("ZZ LEFT {said}");
            }
        }
    }
    println!("ZZ ENDED {stopped}");
    println!("ZZ TOTAL {total} refused {refusals} twice {twice} lost {lost} left {left_over}");
    Ok(())
}

/// Two branches that wait for one layer, one of which gets it back first.
async fn zz_two<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let away = [(root(&minted), Fault::Away)];
    for own in [false, true] {
        for back in ["a", "b", "both"] {
            let (one, two) = (format!("a-{own}-{back}"), format!("b-{own}-{back}"));
            let a = holding(&repo, &operator, &one, vec![effect(None, None)?], &minted).await?;
            let b = repo.branch(&two).open().perform(&operator).await?;
            let pull = async |to: &str, from: &str| -> Result<()> {
                let from = repo.branch(from).open().perform(&operator).await?;
                let to = repo.branch(to).open().perform(&operator).await?;
                to.pull(Download::MinimalRanges)
                    .from(&from)
                    .perform(&operator)
                    .await?;
                Ok(())
            };
            pull(&two, &one).await?;
            b.refresh(&operator).await?;
            stacked!(b, &operator, note("doc:51")?);
            commit_without(&repo, &operator, &one, &away, done(&["doc:1"])?).await?;
            if own {
                commit_without(&repo, &operator, &two, &away, done(&["doc:2"])?).await?;
            }
            pull(&two, &one).await?;
            commit_without(&repo, &operator, &two, &away, note("doc:7")?).await?;
            pull(&one, &two).await?;
            commit_without(&repo, &operator, &one, &away, note("doc:8")?).await?;
            let mut said = Vec::new();
            let order: &[&String] = match back {
                "a" => &[&one, &two],
                "b" => &[&two, &one],
                _ => &[&one, &two],
            };
            for name in order {
                HeldCaches::of(&operator).clear();
                let branch = repo.branch(name.as_str()).open().perform(&operator).await?;
                stacked!(branch, &operator, note("doc:60")?);
                if back == "both" {
                    let branch = repo
                        .branch(order[1].as_str())
                        .open()
                        .perform(&operator)
                        .await?;
                    stacked!(branch, &operator, note("doc:62")?);
                }
                let stack = branch.stack().perform(&operator).await?;
                said.push(format!("{name} {:?}", seen(&stack, &operator, None).await?));
                pull(order[1], order[0]).await?;
                pull(order[0], order[1]).await?;
            }
            for name in order {
                let branch = repo.branch(name.as_str()).open().perform(&operator).await?;
                said.push(format!(
                    "then {name} {:?} {:?}",
                    fired(&branch, &operator).await?,
                    after(&branch, &operator).await?
                ));
                said.push(format!(
                    "left {}",
                    waiting(&repo, &operator, name, &[]).await?.len()
                ));
            }
            println!("ZZ TWO own {own} back {back}: {said:?}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn zz_volatile() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let deep = std::env::var("DEEP").ok().and_then(|it| it.parse().ok());
    let deep = deep.unwrap_or(2);
    zz_sequences(operator.clone(), peer.clone(), deep, false).await?;
    zz_sequences(operator, peer, deep, true).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn zz_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = crate::helpers::filesystem_session_with_peer(root.path()).await?;
    zz_two(operator.clone(), peer.clone()).await?;
    zz_sequences(operator, peer, 1, true).await
}

/// What fired with the layer there, and is saved again unchanged: with the
/// layer there, and while it is away.
#[dialog_common::test]
async fn zz_restated() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    for (at, script) in [
        &["S1"][..],
        &["B"],
        &["E+"],
        &["N"],
        &["S2"],
        &["S1", "S1"],
        &["S1", "S2"],
        &["N", "S1"],
        &["G1", "S1"],
        &["PS1"],
        &["N", "PS1"],
    ]
    .into_iter()
    .enumerate()
    {
        for away in [false, true] {
            for held_open in [false, true] {
                let name = format!("r{at}-{away}-{held_open}");
                let effects = vec![effect(None, None)?];
                let branch = holding(&repo, &operator, &name, effects, &minted).await?;
                stacked!(branch, &operator, zz_change("S1")?);
                let first = fired(&branch, &operator).await?;
                stacked!(branch, &operator, note("doc:70")?);
                let blocks = match away {
                    true => vec![(root(&minted), Fault::Away)],
                    false => vec![],
                };
                for op in script {
                    branch.refresh(&operator).await?;
                    if op.starts_with('P') {
                        arrive(&branch, &operator, zz_change(op)?).await?;
                        if held_open {
                            commit_without(&repo, &operator, &name, &blocks, note("doc:71")?)
                                .await?;
                        }
                    } else {
                        commit_without(&repo, &operator, &name, &blocks, zz_change(op)?).await?;
                    }
                }
                HeldCaches::of(&operator).clear();
                let branch = repo.branch(&name).open().perform(&operator).await?;
                let then = fired(&branch, &operator).await?;
                let [one, two] = after(&branch, &operator).await?;
                println!(
                    "ZZ RESTATED {script:?} away {away} {held_open}: first {first:?} then {then:?} {one:?} {two:?}"
                );
            }
        }
    }
    Ok(())
}
