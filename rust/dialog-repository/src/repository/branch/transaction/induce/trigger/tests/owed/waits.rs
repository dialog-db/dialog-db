//! A save that wakes an effect lands while a layer the effect reads is away,
//! and the effect fires once the layer reads (#1598).

use dialog_capability::identity::Fields;
use dialog_corpus::{Composite, DialogCorpusError, MAX_DEPTH, Selector};
use dialog_query::DeductiveRule;

use dialog_effects::archive::prelude::ArchiveScope;
use dialog_query::rule::InduceDescriptor;
use dialog_query::rule::canonical::Trigger;
use dialog_query::rule::statement::{RuleFact, index_attrs, on_attr};
use dialog_query::unmade::ValueLimit;

use super::behind::{LOG, commit_without, root};
use super::once::{NEXT, go_on, minted_as};
use super::*;
use crate::helpers::{Interposing, fail_recursion};
use crate::repository::archive::erased;
use crate::rules::error::set_aside_attr;
use crate::rules::source_attr;
use crate::stack::durable::on_entity;
use crate::{CommitError, Entry, Report, WaitingEffect, session_layer};

const CHANNEL: &str = "channel:";
const SESSION: &str = "session:";

/// The branch `name` with titles for `documents`, `effects` in the primary,
/// and `memory:other` at `minted`, all of it run over.
pub(super) async fn holding<S: PeerSpace>(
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
pub(super) async fn after<S: PeerSpace>(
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
pub(super) async fn waiting<S: PeerSpace>(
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

/// A rule with no trigger that waits for a layer writes, once that is back, for
/// what came to hold meanwhile and for nothing else: what it wrote before, and
/// someone took away since, stays away.
async fn with_no_trigger<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let var = |name: &str| json!({ "?": { "name": name } });
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": text("log/seen", None) } },
        "when": [
            {
                "assert": { "with": { "done": text("cmd/done", None) } },
                "where": { "this": var("this"), "done": var("done") }
            },
            {
                "assert": { "with": { "title": text("doc/title", None) } },
                "where": { "this": var("this"), "title": var("seen") }
            }
        ]
    }))?;
    for (case, faults) in [
        ("here", vec![]),
        ("away", vec![(root(&minted), Fault::Away)]),
        ("absent", vec![(root(&minted), Fault::Absent)]),
    ] {
        let branch = holding(&repo, &operator, case, vec![rule.clone()], &minted).await?;
        stacked!(branch, &operator, done(&["doc:1"])?);
        // This takes the row away again, as a person would.
        let fires = fired(&branch, &operator).await?;
        assert_eq!(fires, [row("doc:1", "a")], "{case}: before");
        for changes in [
            done(&["doc:2"])?,
            note("doc:7")?,
            done(&["doc:3"])?,
            gone("doc:3")?,
        ] {
            let before = branch.revision();
            commit_without(&repo, &operator, case, &faults, changes).await?;
            branch.refresh(&operator).await?;
            assert_ne!(branch.revision(), before, "{case}: it landed");
        }
        let waits = waiting(&repo, &operator, case, &faults).await?;
        let named: Vec<_> = waits
            .into_iter()
            .filter(|it| it.effect == Some(rule.this()))
            .map(|it| (it.held_in, it.layers))
            .collect();
        HeldCaches::of(&operator).clear();
        branch.refresh(&operator).await?;
        let before = fired(&branch, &operator).await?;
        let then = after(&branch, &operator).await?;
        if faults.is_empty() {
            // It fired as each came, for `doc:3` while that was done.
            assert_eq!(named, [], "{case}: nothing waits");
            assert_eq!(before, [row("doc:2", "a"), row("doc:3", "a")], "{case}");
            assert_eq!(then, [NONE, NONE], "{case}: once");
        } else {
            let waits = [(PRIMARY.parse()?, vec![OTHER.parse()?])];
            assert_eq!(named, waits, "{case}: it waits");
            assert_eq!(before, NONE, "{case}: until the next save");
            assert_eq!(then, [vec![row("doc:2", "a")], vec![]], "{case}: once");
        }
        assert_eq!(waiting(&repo, &operator, case, &[]).await?, [], "{case}");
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
        }],
        "unless": guard("seen", text("log/seen", Some(OTHER)))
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

/// [`effect`], which reads `probe/climb` of its document too.
fn climbing_effect() -> Result<InductiveRule> {
    let mut rule = serde_json::to_value(effect(None, None)?)?;
    let when = rule["when"].as_array_mut().context("premises")?;
    when.push(climb("probe/climb", "n"));
    let rule: InductiveRule = serde_json::from_value(rule)?;
    Ok(rule.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?)
}

/// The read of the whole numbers `the` of `?this` as `?is`.
fn climb(the: &str, is: &str) -> serde_json::Value {
    json!({
        "assert": { "with": {
            "n": { "the": the, "as": "integer:", "cardinality": "many" }
        } },
        "where": {
            "this": { "?": { "name": "this" } },
            "n": { "?": { "name": is } }
        }
    })
}

/// A recursion that makes one more `probe/climb` of each that has a
/// `probe/step`, whichever, so that nothing but the facts bounds it, and
/// `doc:1`, which has one of the first and none of the other. A test can have
/// it raise ([`fail_recursion`]).
fn climbs() -> Result<Changes> {
    let rule: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": {
            "next": { "the": "probe/climb", "as": "integer:", "cardinality": "many" }
        } },
        "when": [
            climb("probe/climb", "n"),
            climb("probe/step", "step"),
            {
                "assert": "math/sum",
                "where": {
                    "of": { "?": { "name": "n" } },
                    "with": 1,
                    "is": { "?": { "name": "next" } }
                }
            }
        ]
    }))?;
    let mut changes = Changes::new();
    rule.assert(&mut changes);
    let (the, one) = ("probe/climb".parse()?, Value::UnsignedInt(1));
    changes.associate(the, "doc:1".parse()?, one, Cardinality::Many);
    Ok(changes)
}

/// The save also writes a value that a rule concludes another of, and what the
/// rule reads is in the layer that is away. What the effect is to read of that
/// value is not known then, so the effect waits, and the save lands as it does
/// where it wakes nothing. The wait ends at the first commit that finds the
/// layer back, whoever wrote the effect, also where it raises an error then: it
/// is set aside with why, waits no more, and stops no save.
async fn settles<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    for (at, fault) in [("away", Fault::Away), ("absent", Fault::Absent)] {
        for whose in ["own", "peers", "raises"] {
            let case = &format!("{at}-{whose}");
            let rule = match whose {
                "raises" => climbing_effect()?,
                _ => effect(None, None)?,
            };
            let held = match whose {
                "peers" => vec![],
                _ => vec![rule.clone()],
            };
            let branch = holding(&repo, &operator, case, held, &minted).await?;
            stacked!(branch, &operator, climbs()?);
            stacked!(branch, &operator, copied("doc/state", "doc/draft", None)?);
            if whose == "peers" {
                let mut saved = Changes::new();
                rule.clone().assert(&mut saved);
                arrive(&branch, &operator, saved).await?;
            }
            let away = [(root(&minted), fault)];
            for (of, wakes) in [("doc:1", true), ("doc:2", false)] {
                let mut changes = match wakes {
                    true => done(&[of])?,
                    false => Changes::new(),
                };
                let state = Value::String("open".into());
                changes.associate("doc/state".parse()?, of.parse()?, state, Cardinality::One);
                branch.refresh(&operator).await?;
                let before = branch.revision();
                commit_without(&repo, &operator, case, &away, changes).await?;
                branch.refresh(&operator).await?;
                assert_ne!(branch.revision(), before, "{case}, {of}: it landed");
            }
            let waits = waiting(&repo, &operator, case, &away).await?;
            let named = waits.iter().filter_map(|waiting| waiting.effect.as_ref());
            let named: Vec<&Entity> = named.collect();
            assert_eq!(named, [&rule.this()], "{case}: it waits");

            HeldCaches::of(&operator).clear();
            let branch = repo.branch(case).open().perform(&operator).await?;
            if whose == "raises" {
                fail_recursion(&branch, "probe/climb");
            }
            assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: before");
            let stack = branch.stack().perform(&operator).await?;
            stack.assert(note("doc:60")?).perform(&operator).await?;
            let own = stack.layer(&session_layer()).context("its own layer")?;
            let own = own.ephemeral().context("a session layer")?;
            let said = Selector::new().the(set_aside_attr()).of(rule.this());
            let said = own.scan(&said).len();
            let (fires, raised) = match whose {
                "raises" => (vec![], 1),
                _ => (vec![row("doc:1", "a")], 0),
            };
            assert_eq!(fired(&branch, &operator).await?, fires, "{case}");
            assert_eq!(said, raised, "{case}: it says why it is set aside");
            let waits = waiting(&repo, &operator, case, &[]).await?;
            assert_eq!(waits, [], "{case}: it waits no more");
            assert_eq!(after(&branch, &operator).await?, [NONE, NONE], "{case}");
        }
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

/// What `(uninstall rule:…)` writes of a rule `gone` takes back: it takes the
/// facts the rule is found by and leaves its body.
fn uninstall(gone: &Changes) -> Changes {
    let found_by = index_attrs();
    let mut changes = Changes::new();
    for (of, the, change) in gone.iter() {
        if found_by.contains(the) {
            let found = RuleFact {
                the: the.clone(),
                of: of.clone(),
                is: change.value().clone(),
            };
            found.retract(&mut changes);
        }
    }
    changes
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
        }],
        "unless": guard("is", text("log/other", Some(PRIMARY)))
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
            for how in [
                "taken-back",
                "uninstalled",
                "replaced",
                "by-a-peer",
                "by-a-peer-alone",
                "uninstalled-by-a-peer",
                "uninstalled-by-a-peer-alone",
            ] {
                // What a peer writes into a layer arrives with the layer, and
                // nothing is retracted from one while another does not read
                // (see `refuses_apart`).
                let by_peer = how.contains("by-a-peer");
                if holder != PRIMARY && (by_peer || why != "value") {
                    continue;
                }
                // Nor is an effect installed there whose trigger holds already;
                // on the branch alone it is.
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
                    let takes = match how.starts_with("uninstalled") {
                        true => uninstall(&gone),
                        false => gone.clone(),
                    };
                    alone!(theirs, &operator, takes);
                    let pull = branch.pull(Download::MinimalRanges).from(&theirs);
                    pull.perform(&operator).await?;
                    branch.refresh(&operator).await?;
                    match how.ends_with("alone") {
                        true => alone!(branch, &operator, note("doc:61")?),
                        false => {
                            let note = note("doc:61")?;
                            commit_without(&repo, &operator, case, &away, note).await?;
                        }
                    }
                } else {
                    let changes = match how {
                        "replaced" => replaced.clone(),
                        "uninstalled" => uninstall(&gone),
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
        ],
        "unless": guard("is", text("log/seen", Some(PRIMARY)))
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
        "assert!": { "with": { "done": &into } },
        "when": [{
            "assert": { "with": { "go": text("cmd/go", Some(PRIMARY)) } },
            "where": { "this": var("this"), "go": var("done") }
        }],
        "unless": guard("done", into)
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

/// An effect fires on what reads, and meets the layer that is away in the round
/// after, where what it wrote is a part of its `unless`, which reads that layer
/// too. The save lands without what the effect wrote, and the effect fires
/// once, when the layer is back.
async fn unread_by_its_unless<S: PeerSpace>(
    operator: Peer<S, Session>,
    peer: Peer<S>,
) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let known = write(PRIMARY, "probe/known", "doc:1", "a")?;
    let minted = mint_apart(&repo, &operator, "rows", known).await?;
    let var = |name: &str| json!({ "?": { "name": name } });
    let done = |name: &str| {
        json!({
            "assert": { "with": { "done": text("cmd/done", Some(PRIMARY)) } },
            "where": { "this": var("this"), "done": var(name) }
        })
    };
    let flag = text("log/flag", Some(PRIMARY));
    let known = text("probe/known", Some(OTHER));
    let flags: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": text("log/seen", Some(PRIMARY)), "flag": &flag } },
        "when": [done("seen"), done("flag")],
        "unless": [{
            "assert": { "with": { "flag": flag, "known": known } },
            "where": { "this": var("this"), "flag": var("flag"), "known": var("seen") }
        }]
    }))?;
    let flags = flags.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?;
    for (case, fault) in [("away", Fault::Away), ("absent", Fault::Absent)] {
        let branch = holding(&repo, &operator, case, vec![flags.clone()], &minted).await?;
        let away = [(root(&minted), fault)];
        let before = branch.revision();
        commit_without(&repo, &operator, case, &away, super::done(&["doc:1"])?).await?;
        branch.refresh(&operator).await?;
        assert_ne!(branch.revision(), before, "{case}: it landed");
        let waits = waiting(&repo, &operator, case, &away).await?;
        let named: Vec<Entity> = waits.into_iter().filter_map(|it| it.effect).collect();
        assert_eq!(named, [flags.this()], "{case}: it waits");
        HeldCaches::of(&operator).clear();
        let stack = branch.stack().perform(&operator).await?;
        let rows = seen(&stack, &operator, None).await?;
        assert_eq!(rows, NONE, "{case}: nothing it wrote landed");
        let fires = after(&branch, &operator).await?;
        assert_eq!(fires, [vec![row("doc:1", "a")], vec![]], "{case}");
        let waits = waiting(&repo, &operator, case, &[]).await?;
        assert_eq!(waits, [], "{case}: fired");
    }
    Ok(())
}

/// What ends an effect is concluded by a rule, from what the effect writes and
/// from the layer that is away. Where the `unless` names the primary, the layer
/// is read only once the commit has settled, to see that the effect ended;
/// where it names none, as the effect fires. Either way the save lands without
/// what the effect wrote, and the effect fires once, when the layer is back.
async fn unread_at_its_end<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let known = write(PRIMARY, "probe/known", "doc:9", "a")?;
    let minted = mint_apart(&repo, &operator, "rows", known).await?;
    let var = |name: &str| json!({ "?": { "name": name } });
    let entity = |the: &str| json!({ "the": the, "as": "entity:", "in": PRIMARY });
    let ends: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "ended": text("log/ended", None) } },
        "when": [
            {
                "assert": { "with": { "to": entity("log/to") } },
                "where": { "this": var("this"), "to": var("to") }
            },
            {
                "assert": { "with": { "known": text("probe/known", Some(OTHER)) } },
                "where": { "this": var("to"), "known": var("ended") }
            }
        ]
    }))?;
    for (case, layer, fault) in [
        ("settled", Some(PRIMARY), Fault::Away),
        ("settled-absent", Some(PRIMARY), Fault::Absent),
        ("firing", None, Fault::Away),
        ("firing-absent", None, Fault::Absent),
    ] {
        let links: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": {
                "to": entity("log/to"),
                "seen": text("log/seen", Some(PRIMARY))
            } },
            "when": [
                {
                    "assert": { "with": { "done": text("cmd/done", Some(PRIMARY)) } },
                    "where": { "this": var("this"), "done": var("seen") }
                },
                {
                    "assert": { "with": { "link": entity("doc/link") } },
                    "where": { "this": var("this"), "link": var("to") }
                }
            ],
            "unless": [{
                "assert": { "with": { "ended": text("log/ended", layer) } },
                "where": { "this": var("this"), "ended": var("seen") }
            }]
        }))?;
        let links = links.labeled(Label {
            trigger: Some("cmd/done".into()),
        })?;
        let branch = holding(&repo, &operator, case, vec![links.clone()], &minted).await?;
        stacked!(branch, &operator, ends.clone().compile()?);
        let mut link = Changes::new();
        let to = Value::Entity("doc:9".parse()?);
        link.associate("doc/link".parse()?, "doc:1".parse()?, to, Cardinality::One);
        stacked!(branch, &operator, link);
        let away = [(root(&minted), fault)];
        let before = branch.revision();
        commit_without(&repo, &operator, case, &away, done(&["doc:1"])?).await?;
        branch.refresh(&operator).await?;
        assert_ne!(branch.revision(), before, "{case}: it landed");
        let waits = waiting(&repo, &operator, case, &away).await?;
        let named: Vec<Entity> = waits.into_iter().filter_map(|it| it.effect).collect();
        assert_eq!(named, [links.this()], "{case}: it waits");
        HeldCaches::of(&operator).clear();
        let stack = branch.stack().perform(&operator).await?;
        let rows = seen(&stack, &operator, None).await?;
        assert_eq!(rows, NONE, "{case}: nothing it wrote landed");
        let fires = after(&branch, &operator).await?;
        assert_eq!(fires, [vec![row("doc:1", "a")], vec![]], "{case}");
        let waits = waiting(&repo, &operator, case, &[]).await?;
        assert_eq!(waits, [], "{case}: fired");
    }
    Ok(())
}

/// A layer that goes away under an open stack stops no save there either: the
/// first after it lands, and what it woke fires once the layer is back.
async fn goes_away<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    for (case, fault) in [("away", Fault::Away), ("absent", Fault::Absent)] {
        let effects = vec![effect(None, None)?];
        let branch = holding(&repo, &operator, case, effects, &minted).await?;
        HeldCaches::of(&operator).clear();
        let failing = Failing::new(operator.clone());
        let through = repo.branch(case).open().perform(&failing).await?;
        let stack = through.stack().perform(&failing).await?;
        HeldCaches::of(&operator).clear();
        failing.fault(root(&minted), fault);
        stack
            .assert(done(&["doc:1"])?)
            .perform(&failing)
            .await
            .with_context(|| case.to_string())?;
        HeldCaches::of(&operator).clear();
        assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: before");
        let fires = after(&branch, &operator).await?;
        assert_eq!(fires, [vec![row("doc:1", "a")], vec![]], "{case}");
    }
    Ok(())
}

/// What lifts the `unless` of an effect is a value of the session replaced,
/// which no later commit would find again: the save is refused while a layer
/// the effect reads is away, and nothing is written. One that replaces a value
/// no effect asks for lands. In a stack opened once the layer is back, the same
/// value replaced fires the effect.
async fn refuses_what_lifts<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let var = |name: &str| json!({ "?": { "name": name } });
    let mut unless = guard("seen", text("log/seen", Some(PRIMARY)));
    unless.as_array_mut().context("its guard")?.push(json!({
        "assert": { "with": { "held": text("app/held", Some(SESSION)) } },
        "where": { "this": var("this"), "held": "yes" }
    }));
    let held: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": text("log/seen", Some(PRIMARY)) } },
        "when": [{
            "assert": { "with": { "done": text("cmd/done", None) } },
            "where": { "this": var("this"), "done": var("seen") }
        }],
        "unless": unless
    }))?;
    let held = held.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?;
    let branch = holding(&repo, &operator, "main", vec![held], &minted).await?;
    let set = |the: &str, is: &str| -> Result<Changes> {
        let mut changes = Changes::new();
        let (the, of, one) = (the.parse()?, "doc:1".parse()?, Cardinality::One);
        changes.associate_in(SESSION.parse()?, the, of, Value::String(is.into()), one);
        Ok(changes)
    };
    let failing = Failing::new(operator.clone());
    let through = repo.branch("main").open().perform(&failing).await?;
    let stack = through.stack().perform(&failing).await?;
    for the in ["app/held", "app/other"] {
        stack.assert(set(the, "yes")?).perform(&failing).await?;
    }
    stack.assert(done(&["doc:1"])?).perform(&failing).await?;
    assert_eq!(seen(&stack, &operator, None).await?, NONE, "it is held");

    HeldCaches::of(&operator).clear();
    failing.fault(root(&minted), Fault::Away);
    stack
        .assert(set("app/other", "no")?)
        .perform(&failing)
        .await?;
    branch.refresh(&operator).await?;
    let before = branch.revision();
    // The first is refused by the read that finds the layer gone, and the next
    // for what it lifts.
    for run in ["first", "again"] {
        let refused = stack.assert(set("app/held", "no")?).perform(&failing).await;
        let refused = refused.expect_err("the save is refused");
        assert!(
            matches!(
                &refused,
                CommitError::Fact(DialogCorpusError::UnreadLayer { layer, .. })
                    if layer.to_string() == OTHER
            ),
            "{run}: {refused:?}"
        );
    }
    branch.refresh(&operator).await?;
    assert_eq!(branch.revision(), before, "nothing is written");

    HeldCaches::of(&operator).clear();
    let stack = branch.stack().perform(&operator).await?;
    let yes = set("app/held", "yes")?;
    stack.assert(yes).perform(&operator).await?;
    assert_eq!(seen(&stack, &operator, None).await?, NONE, "held again");
    let no = set("app/held", "no")?;
    stack.assert(no).perform(&operator).await?;
    assert_eq!(seen(&stack, &operator, None).await?, [row("doc:1", "a")]);
    Ok(())
}

/// Two saves are refused through a stack while a layer does not read, as they
/// were before effects waited, and nothing is written: one that retracts from
/// another layer, which has to tell whether a rule concludes the fact, and one
/// that installs an effect whose trigger holds already. The first is
/// what keeps an effect of a layer from being taken back there.
async fn refuses_apart<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let mut retracted = Changes::new();
    let a = Value::String("a".into());
    retracted.dissociate_in(LOG.parse()?, "log/plain".parse()?, "doc:1".parse()?, a);
    let mut installed = Changes::new();
    effect(None, None)?.assert(&mut installed);
    for (what, changes) in [("retracted", retracted), ("installed", installed)] {
        for (why, fault) in [("absent", Fault::Absent), ("away", Fault::Away)] {
            let case = &format!("{what}-{why}");
            let branch = holding(&repo, &operator, case, vec![], &minted).await?;
            stacked!(branch, &operator, write(LOG, "log/plain", "doc:1", "a")?);
            stacked!(branch, &operator, done(&["doc:1"])?);
            let before = branch.revision();
            let away = [(root(&minted), fault)];
            let saved = commit_without(&repo, &operator, case, &away, changes.clone()).await;
            let refused = saved.expect_err("the save is refused");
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
        }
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

/// An effect an earlier release stored, which `Branch::migrate` moves while a
/// layer it reads is away. It fires for what came since the earlier release
/// stopped, once, as with the layer there, and not for what it had met, however
/// long it waits.
async fn moves<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let before: Entity = "rule:11111111111111111111111111111111".parse()?;
    let rule = effect(None, None)?;
    let body = Value::Bytes(rule.encode());
    for (case, last) in [("unrelated", note("doc:7")?), ("woken", done(&["doc:2"])?)] {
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

            arrive(&branch, &operator, done(&["doc:3"])?).await?;
            branch.refresh(&operator).await?;
            let migrated = branch.migrate().perform(&operator).await?.rules;
            assert_eq!(migrated.reinstalled, [(before.clone(), rule.this())]);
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
            let [then, later] = after(&branch, &operator).await?;
            assert_eq!(later, NONE, "{name}: once");
            rows.extend(then);
            rows.sort();
            fires.push(rows);
            let waits = waiting(&repo, &operator, &name, &[]).await?;
            assert_eq!(waits, [], "{name}: nothing waits any more");
        }
        let expected = match case == "woken" {
            true => vec![row("doc:2", "a"), row("doc:3", "a")],
            false => vec![row("doc:3", "a")],
        };
        assert_eq!(fires, [expected.clone(), expected], "{case}");
    }
    Ok(())
}

/// Leave the mark of `branch` as the release before this one would have.
async fn ran_before<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<()> {
    let cell = branch.induction_cell();
    cell.resolve().perform(operator).await?;
    let mut mark = cell.content().expect("the rules ran");
    mark.format = Fields::at_level(0);
    cell.publish(mark).perform(operator).await?;
    branch.refresh(operator).await?;
    assert!(branch.needs_migration(operator).await?);
    Ok(())
}

/// One device migrates an effect the earlier release ran, and another that
/// holds it still pulls that and migrates, while a layer the effect reads is
/// there or away. On neither does it fire again for what it had met. It fires
/// for what came since, once on each, as it does for any fact that arrives.
async fn moves_elsewhere<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let before: Entity = "rule:11111111111111111111111111111111".parse()?;
    let body = Value::Bytes(effect(None, None)?.encode());
    for (case, since) in [("nothing", &[][..]), ("since", &["doc:3"])] {
        for (way, away) in [
            ("there", vec![]),
            ("away", vec![(root(&minted), Fault::Away)]),
        ] {
            let names = ["first", "second"].map(|it| format!("{case}-{way}-{it}"));
            let first = repo.branch(&names[0]).open().perform(&operator).await?;
            let mut stored = done(&["doc:1"])?;
            let source = body.clone();
            stored.associate(source_attr(), before.clone(), source, Cardinality::One);
            arrive(&first, &operator, stored).await?;
            let first = holding(&repo, &operator, &names[0], vec![], &minted).await?;
            let second = repo.branch(&names[1]).open().perform(&operator).await?;
            let pull = second.pull(Download::MinimalRanges).from(&first);
            pull.perform(&operator).await?;
            stacked!(second, &operator, note("doc:51")?);
            for branch in [&first, &second] {
                ran_before(branch, &operator).await?;
            }
            if !since.is_empty() {
                arrive(&first, &operator, done(since)?).await?;
                first.refresh(&operator).await?;
            }

            let expected: Vec<String> = since.iter().map(|of| row(of, "a")).collect();
            for (at, name) in names.iter().enumerate() {
                let (branch, from) = match at {
                    0 => (&first, None),
                    _ => (&second, Some(&first)),
                };
                if let Some(from) = from {
                    let pull = branch.pull(Download::MinimalRanges).from(from);
                    pull.perform(&operator).await?;
                    branch.refresh(&operator).await?;
                }
                assert!(branch.needs_migration(&operator).await?, "{name}");
                branch.migrate().perform(&operator).await?;
                commit_without(&repo, &operator, name, &away, note("doc:8")?).await?;
                HeldCaches::of(&operator).clear();
                let mut rows = fired(branch, &operator).await?;
                let [then, later] = after(branch, &operator).await?;
                rows.extend(then);
                assert_eq!(rows, expected, "{name}");
                assert_eq!(later, NONE, "{name}: once");
            }
            for (to, from) in [(&first, &second), (&second, &first)] {
                let pull = to.pull(Download::MinimalRanges).from(from);
                pull.perform(&operator).await?;
                to.refresh(&operator).await?;
                let fires = after(to, &operator).await?;
                assert_eq!(fires, [NONE, NONE], "{case}-{way}: synced");
            }
            for name in &names {
                let waits = waiting(&repo, &operator, name, &[]).await?;
                assert_eq!(waits, [], "{name}: nothing waits any more");
            }
        }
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
                branch.migrate().perform(&operator).await?;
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
        "assert!": { "with": { "also": &into } },
        "when": [
            {
                "assert": { "with": { "done": text("cmd/done", Some(PRIMARY)) } },
                "where": { "this": var("this"), "done": var("also") }
            },
            {
                "assert": { "with": { "title": text("doc/title", Some(PRIMARY)) } },
                "where": { "this": var("this"), "title": var("title") }
            }
        ],
        "unless": guard("also", into)
    }))?;
    let reads_what_reads = reads_what_reads.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?;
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

/// An effect taken out while it waits, whether with its body or by an
/// uninstall that leaves it, waits no more. Written again it starts over, as a
/// new effect does: it runs over all that is stored then, and once.
async fn uninstalls<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let whole = effect(None, None)?;
    let (mut held, mut gone) = (Changes::new(), Changes::new());
    whole.clone().assert(&mut held);
    whole.clone().retract(&mut gone);
    let named = |listed: Vec<WaitingEffect>| -> Vec<Option<Entity>> {
        let effects = listed.into_iter().map(|it| it.effect);
        effects.filter(Option::is_some).collect()
    };
    for (body, takes) in [("body", gone.clone()), ("uninstall", uninstall(&gone))] {
        for when in ["away", "back", "together", "never"] {
            let case = &format!("{body}-{when}");
            let branch = holding(&repo, &operator, case, vec![whole.clone()], &minted).await?;
            stacked!(branch, &operator, done(&["doc:1"])?);
            assert_eq!(
                fired(&branch, &operator).await?,
                [row("doc:1", "a")],
                "{case}"
            );
            let away = [(root(&minted), Fault::Away)];
            commit_without(&repo, &operator, case, &away, done(&["doc:2"])?).await?;
            let listed = named(waiting(&repo, &operator, case, &away).await?);
            assert_eq!(listed, [Some(whole.this())], "{case}");
            commit_without(&repo, &operator, case, &away, takes.clone()).await?;
            let taken = named(waiting(&repo, &operator, case, &away).await?);
            assert_eq!(taken, [], "{case}: listed");
            if when == "away" {
                branch.refresh(&operator).await?;
                alone!(branch, &operator, held.clone());
            }
            HeldCaches::of(&operator).clear();
            branch.refresh(&operator).await?;
            let all = [row("doc:1", "a"), row("doc:2", "a")];
            let first = fired(&branch, &operator).await?;
            match when {
                "away" => assert_eq!(first, all, "{case}: written again"),
                _ => assert_eq!(first, NONE, "{case}: out of force"),
            }
            if when == "back" {
                assert_eq!(after(&branch, &operator).await?, [NONE, NONE], "{case}");
            }
            if when == "back" || when == "together" {
                stacked!(branch, &operator, held.clone());
                assert_eq!(
                    fired(&branch, &operator).await?,
                    all,
                    "{case}: written again"
                );
            }
            assert_eq!(
                after(&branch, &operator).await?,
                [NONE, NONE],
                "{case}: once"
            );
        }
    }
    Ok(())
}

/// An effect is found by every relation its body reads. One that loses a fact
/// it is found by, here or as a peer took it, waits on while it holds another,
/// and fires once the layer is back. It waits no more once the last has gone,
/// though each went in a save of its own.
async fn loses_one<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let whole = effect(None, None)?;
    let mut gone = Changes::new();
    whole.clone().retract(&mut gone);
    let keeps: Entity = "on:cmd/done".parse()?;
    let (mut one, mut rest) = (Changes::new(), Changes::new());
    let mut lost = 0;
    for (of, the, change) in uninstall(&gone).iter() {
        let is = change.value().clone();
        let first = *the == on_attr() && is != Value::Entity(keeps.clone());
        lost += usize::from(first);
        let fact = RuleFact {
            the: the.clone(),
            of: of.clone(),
            is,
        };
        fact.retract(if first { &mut one } else { &mut rest });
    }
    assert!(lost > 0, "the effect is found by another relation too");
    let named = |listed: Vec<WaitingEffect>| -> Vec<Option<Entity>> {
        let effects = listed.into_iter().map(|it| it.effect);
        effects.filter(Option::is_some).collect()
    };
    for by_peer in [false, true] {
        for last in [false, true] {
            let case = &format!("loses-one-{by_peer}-{last}");
            let branch = holding(&repo, &operator, case, vec![whole.clone()], &minted).await?;
            let away = [(root(&minted), Fault::Away)];
            commit_without(&repo, &operator, case, &away, done(&["doc:2"])?).await?;
            let takes = [Some(one.clone()), last.then(|| rest.clone())];
            for (at, takes) in takes.into_iter().flatten().enumerate() {
                if by_peer {
                    let theirs = repo.branch(format!("{case}-peer-{at}"));
                    let theirs = theirs.open().perform(&operator).await?;
                    branch.refresh(&operator).await?;
                    let pull = theirs.pull(Download::MinimalRanges).from(&branch);
                    pull.perform(&operator).await?;
                    alone!(theirs, &operator, takes);
                    let pull = branch.pull(Download::MinimalRanges).from(&theirs);
                    pull.perform(&operator).await?;
                    branch.refresh(&operator).await?;
                    let note = note(&format!("doc:7{at}"))?;
                    commit_without(&repo, &operator, case, &away, note).await?;
                } else {
                    commit_without(&repo, &operator, case, &away, takes).await?;
                }
                let listed = named(waiting(&repo, &operator, case, &away).await?);
                let expected = (at == 0).then(|| Some(whole.this()));
                assert_eq!(listed, Vec::from_iter(expected), "{case}: {at}");
            }
            HeldCaches::of(&operator).clear();
            branch.refresh(&operator).await?;
            let mut fires = vec![fired(&branch, &operator).await?];
            fires.extend(after(&branch, &operator).await?);
            let expected = (!last).then(|| row("doc:2", "a"));
            assert_eq!(fires.concat(), Vec::from_iter(expected), "{case}");
        }
    }
    Ok(())
}

/// The blocks a read of the facts `effect` is found by asks for at the head of
/// `branch`, and how many facts that read finds.
async fn finds<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    effect: &Entity,
) -> Result<(HashSet<Blake3Hash>, usize)> {
    HeldCaches::of(operator).clear();
    let asked = Failing::new(operator.clone());
    let head = branch.revision().context("the branch has a head")?;
    let archive = ArchiveScope::new(branch.subject());
    let on = on_attr();
    let found = on_entity(&archive, &head.tree, &on, effect, erased(&asked)).await?;
    Ok((asked.asked(), found.len()))
}

/// The facts an effect is found by may lie in more than one leaf, and a
/// replica need not hold the ones that did not change. A save beside which one
/// of those facts leaves lands all the same. The effect waits until the leaf
/// reads, also where the layer it waited for is back before that, and then
/// fires, as it is found by others still. A replica that takes such a fact
/// itself reads all the effect holds, so this is of one a peer took.
async fn neighbour<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let whole = effect(None, None)?;
    let on = |at: usize| -> Result<RuleFact> {
        let is: Entity = format!("on:other/r{at}").parse()?;
        Ok(RuleFact {
            the: on_attr(),
            of: whole.this(),
            is: Value::Entity(is),
        })
    };
    for alone in [false, true] {
        let case = &format!("neighbour-{alone}");
        let branch = holding(&repo, &operator, case, vec![whole.clone()], &minted).await?;
        let mut many = Changes::new();
        for at in 0..1500 {
            on(at)?.assert(&mut many);
        }
        stacked!(branch, &operator, many);
        let twin = repo.branch(format!("{case}-twin"));
        let twin = twin.open().perform(&operator).await?;
        let pull = twin.pull(Download::MinimalRanges).from(&branch);
        pull.perform(&operator).await?;
        stacked!(twin, &operator, note("doc:90")?);
        let layer = [(root(&minted), Fault::Away)];
        commit_without(&repo, &operator, case, &layer, done(&["doc:2"])?).await?;
        branch.refresh(&operator).await?;

        let theirs = repo.branch(format!("{case}-peer"));
        let theirs = theirs.open().perform(&operator).await?;
        let pull = theirs.pull(Download::MinimalRanges).from(&branch);
        pull.perform(&operator).await?;
        let (before, _) = finds(&theirs, &operator, &whole.this()).await?;
        let mut one = Changes::new();
        on(700)?.retract(&mut one);
        alone!(theirs, &operator, one);
        let (after, held) = finds(&theirs, &operator, &whole.this()).await?;
        assert!(held > 1000, "{case}: it is found by others");
        // Some of the leaves they lie in are ones a commit does not read
        // where no effect waits.
        let pull = twin.pull(Download::MinimalRanges).from(&theirs);
        pull.perform(&operator).await?;
        HeldCaches::of(&operator).clear();
        let reads = Failing::new(operator.clone());
        let through = twin.name().to_string();
        let through = repo.branch(through).open().perform(&reads).await?;
        stacked!(through, &reads, note("doc:91")?);
        let reads = reads.asked();
        let leaves = after.intersection(&before);
        let leaves = leaves.filter(|leaf| !reads.contains(*leaf)).cloned();
        let leaves: Vec<_> = leaves.map(|leaf| (leaf, Fault::Away)).collect();
        assert!(!leaves.is_empty(), "{case}: a commit reads every leaf");
        let both: Vec<_> = leaves.iter().cloned().chain(layer).collect();

        let pull = branch.pull(Download::MinimalRanges).from(&theirs);
        pull.perform(&operator).await?;
        branch.refresh(&operator).await?;
        if alone {
            HeldCaches::of(&operator).clear();
            let failing = Failing::new(operator.clone());
            for (block, fault) in &both {
                failing.fault(block.clone(), *fault);
            }
            let through = repo.branch(case).open().perform(&failing).await?;
            alone!(through, &failing, note("doc:70")?);
        } else {
            commit_without(&repo, &operator, case, &both, note("doc:70")?).await?;
        }
        for (at, away) in [&both, &leaves].into_iter().enumerate() {
            let note = note(&format!("doc:8{at}"))?;
            commit_without(&repo, &operator, case, away, note).await?;
            let listed = waiting(&repo, &operator, case, away).await?;
            let listed: Vec<_> = listed.into_iter().filter_map(|it| it.effect).collect();
            assert_eq!(listed, [whole.this()], "{case}: {at}");
        }
        HeldCaches::of(&operator).clear();
        assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: not yet");
        assert_eq!(
            after_two(&branch, &operator).await?,
            [row("doc:2", "a")],
            "{case}: once"
        );
    }
    Ok(())
}

/// What fires at the next two commits.
async fn after_two<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<Vec<String>> {
    Ok(after(branch, operator).await?.concat())
}

/// An effect fires on whichever fact completes its row, so one completed while
/// a layer is away, by the fact it is not named for, fires once it is back.
async fn completed<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let both = ["cmd/done".to_string(), "doc/title".to_string()];
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, layer: Option<&str>, is: &str| {
        json!({
            "assert": { "with": { "is": text(the, layer) } },
            "where": { "this": var("this"), "is": var(is) }
        })
    };
    // It reads a relation it is not named for, so it does not act again where
    // what it wrote is taken away.
    let either: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": text("log/seen", None) } },
        "when": [
            read("cmd/done", None, "done"),
            read("doc/title", None, "seen"),
            read("doc/kind", Some(PRIMARY), "kind")
        ],
        "unless": guard("seen", text("log/seen", Some(PRIMARY)))
    }))?;
    let either = either.labeled(Label {
        trigger: Trigger::new(both),
    })?;
    for (case, faults) in [
        ("here", vec![]),
        ("away", vec![(root(&minted), Fault::Away)]),
    ] {
        let effects = vec![either.clone()];
        let branch = holding(&repo, &operator, case, effects, &minted).await?;
        stacked!(branch, &operator, write(PRIMARY, "doc/kind", "doc:4", "a")?);
        let title = write(PRIMARY, "doc/title", "doc:4", "a")?;
        for changes in [done(&["doc:4"])?, title] {
            commit_without(&repo, &operator, case, &faults, changes).await?;
        }
        HeldCaches::of(&operator).clear();
        branch.refresh(&operator).await?;
        let mut fires = vec![fired(&branch, &operator).await?];
        fires.extend(after(&branch, &operator).await?);
        assert_eq!(fires.concat(), [row("doc:4", "a")], "{case}: {fires:?}");
    }
    Ok(())
}

/// The values of `the` in the primary, and why the effects of the branch that
/// were set aside were.
async fn stands<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    the: &str,
) -> Result<(Vec<String>, Vec<String>)> {
    HeldCaches::of(operator).clear();
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let mut answers = [Vec::new(), Vec::new()];
    let reads = [(the, Some(PRIMARY)), ("dialog.rule/set-aside", None)];
    for (answer, (the, layer)) in answers.iter_mut().zip(reads) {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("is".into(), Term::var("is"));
        let predicate = serde_json::from_value(json!({ "with": { "is": text(the, layer) } }))?;
        let reader = stack.query();
        let query = reader.select(ConceptQuery { predicate, terms });
        let rows: Vec<ConceptConclusion> = query.perform(operator).try_vec().await?;
        for row in rows {
            answer.push(format!(
                "{} {:?}",
                row.entity(),
                row.source().value_of("is")
            ));
        }
    }
    let [rows, aside] = answers;
    Ok((rows, aside))
}

/// `rule`, which fires on `trigger`: only one that says so is held to its end.
fn named(rule: InductiveRule, trigger: &str) -> Result<InductiveRule> {
    Ok(rule.labeled(Label {
        trigger: Some(trigger.into()),
    })?)
}

/// One effect may leave it to another to end the match it acted on. Where that
/// other one waits, for a layer or for a value, the first waits with it: its
/// match would hold on, and it would be set aside and its write be lost. Both
/// act once what was away is there. Where the other is uninstalled meanwhile,
/// nothing is left that could end it, and it is set aside then.
async fn ends_another<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let large = "z".repeat(40_000);
    let rows = write(PRIMARY, "doc/heading", "doc:1", &large)?;
    let minted = mint_apart(&repo, &operator, "rows", rows).await?;
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, layer: Option<&str>, is: &str| {
        json!({
            "assert": { "with": { "is": text(the, layer) } },
            "where": { "this": var("this"), "is": var(is) }
        })
    };
    // The first acts until the second has copied the heading.
    let first: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "is": text("log/other", Some(PRIMARY)) } },
        "when": [read("cmd/asked", Some(PRIMARY), "is")],
        "unless": [{
            "assert": { "with": { "is": text("log/also", Some(PRIMARY)) } },
            "where": { "this": var("this"), "is": { "?": {} } }
        }]
    }))?;
    let first = named(first, "cmd/asked")?;
    let second: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "is": text("log/also", Some(PRIMARY)) } },
        "when": [
            read("log/other", Some(PRIMARY), "other"),
            read("doc/heading", None, "is")
        ],
        "unless": guard("is", text("log/also", Some(PRIMARY)))
    }))?;
    let second = named(second, "log/other")?;
    let mut held = Changes::new();
    second.clone().assert(&mut held);
    let asked = || write(PRIMARY, "cmd/asked", "doc:1", "a");
    for (case, block, uninstalled) in [
        ("here", None, false),
        ("layer", Some(root(&minted)), false),
        ("value", Some(Blake3Hash::hash(large.as_bytes())), false),
        (
            "value-uninstalled",
            Some(Blake3Hash::hash(large.as_bytes())),
            true,
        ),
    ] {
        let effects = vec![first.clone(), second.clone()];
        let branch = holding(&repo, &operator, case, effects, &minted).await?;
        let away: Vec<_> = block
            .map(|block| (block, Fault::Absent))
            .into_iter()
            .collect();
        let before = branch.revision();
        commit_without(&repo, &operator, case, &away, asked()?).await?;
        branch.refresh(&operator).await?;
        assert_ne!(branch.revision(), before, "{case}: it landed");
        if !away.is_empty() {
            let (written, aside) = stands(&branch, &operator, "log/other").await?;
            assert_eq!((written, aside), (vec![], vec![]), "{case}: both wait");
            let listed = waiting(&repo, &operator, case, &away).await?;
            let listed: BTreeSet<_> = listed.into_iter().filter_map(|it| it.effect).collect();
            let both = [first.this(), second.this()];
            assert_eq!(listed, BTreeSet::from(both), "{case}");
            // A save beside them leaves them so.
            commit_without(&repo, &operator, case, &away, note("doc:61")?).await?;
        }
        if uninstalled {
            commit_without(&repo, &operator, case, &away, uninstall(&held)).await?;
            commit_without(&repo, &operator, case, &away, note("doc:62")?).await?;
            let listed = waiting(&repo, &operator, case, &away).await?;
            assert_eq!(listed, [], "{case}: nothing is left to wait for");
            let (written, _) = stands(&branch, &operator, "log/other").await?;
            assert_eq!(written, NONE, "{case}: it is set aside, with no end");
            continue;
        }
        stacked!(branch, &operator, note("doc:60")?);
        let (written, aside) = stands(&branch, &operator, "log/other").await?;
        assert_eq!((written.len(), aside), (1, vec![]), "{case}: it acted");
        let (ended, _) = stands(&branch, &operator, "log/also").await?;
        assert_eq!(ended.len(), 1, "{case}: and the other ended it");
        assert_eq!(waiting(&repo, &operator, case, &[]).await?, [], "{case}");
    }
    Ok(())
}

/// What an effect writes can lead its guard on to what is away, so that its
/// firing read and the state it leaves does not. The save lands, the effect
/// waits, and it acts once that is there.
async fn leads_on<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let large = "z".repeat(40_000);
    let rows = write(PRIMARY, "doc/heading", "shelf:1", &large)?;
    let minted = mint_apart(&repo, &operator, "rows", rows).await?;
    let away = [(Blake3Hash::hash(large.as_bytes()), Fault::Absent)];
    let var = |name: &str| json!({ "?": { "name": name } });
    let on = |the: &str| json!({ "the": the, "as": "entity:", "in": PRIMARY });
    // It is placed where the shelf it is on has a heading.
    let placed: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "is": text("doc/placed", None) } },
        "when": [
            {
                "assert": { "with": { "on": on("doc/on") } },
                "where": { "this": var("this"), "on": var("shelf") }
            },
            {
                "assert": { "with": { "is": text("doc/heading", None) } },
                "where": { "this": var("shelf"), "is": var("is") }
            }
        ]
    }))?;
    let places: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "on": on("doc/on") } },
        "when": [{
            "assert": { "with": { "on": on("cmd/place") } },
            "where": { "this": var("this"), "on": var("on") }
        }],
        "unless": [{
            "assert": { "with": { "is": text("doc/placed", None) } },
            "where": { "this": var("this"), "is": { "?": {} } }
        }]
    }))?;
    let places = named(places, "cmd/place")?;
    let branch = holding(&repo, &operator, "main", vec![], &minted).await?;
    stacked!(branch, &operator, placed.compile()?);
    stacked!(branch, &operator, places.clone());
    let mut asked = Changes::new();
    let shelf = Value::Entity("shelf:1".parse()?);
    asked.associate(
        "cmd/place".parse()?,
        "doc:1".parse()?,
        shelf,
        Cardinality::One,
    );
    let before = branch.revision();
    commit_without(&repo, &operator, "main", &away, asked).await?;
    branch.refresh(&operator).await?;
    assert_ne!(branch.revision(), before, "it landed");
    let listed = waiting(&repo, &operator, "main", &away).await?;
    let listed: Vec<_> = listed.into_iter().map(|it| it.effect).collect();
    assert_eq!(listed, [Some(places.this())]);
    let written = async || -> Result<usize> {
        HeldCaches::of(&operator).clear();
        branch.refresh(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        let predicate = serde_json::from_value(json!({ "with": { "on": on("doc/on") } }))?;
        let reader = stack.query();
        let query = reader.select(ConceptQuery { predicate, terms });
        let rows: Vec<ConceptConclusion> = query.perform(&operator).try_vec().await?;
        Ok(rows.len())
    };
    assert_eq!(written().await?, 0, "it waits");
    stacked!(branch, &operator, note("doc:60")?);
    assert_eq!(written().await?, 1, "it acted");
    assert_eq!(waiting(&repo, &operator, "main", &[]).await?, []);
    let (_, aside) = stands(&branch, &operator, "log/other").await?;
    assert_eq!(aside, NONE);
    Ok(())
}

/// An effect that waits says nothing yet of a row it left out for a value past
/// a limit: it did not run. It says so with the commit it fires in.
async fn outgrown<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let large = "z".repeat(40_000);
    let data = |of: &str, is: Value| -> Result<Changes> {
        let mut changes = Changes::new();
        changes.associate("doc/data".parse()?, of.parse()?, is, Cardinality::Many);
        Ok(changes)
    };
    let mut deep = Value::String("core".into());
    for _ in 0..MAX_DEPTH {
        deep = Value::Composite(Composite::list([deep])?);
    }
    let held = data("doc:9", Value::String(large.clone()))?;
    let minted = mint_apart(&repo, &operator, "rows", held).await?;
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, is: &str| {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": var("t"), "is": var(is) }
        })
    };
    let lists: InduceDescriptor = serde_json::from_value(json!({
        "induce": { "assert": [{
            "attribute": { "the": "log/listed", "cardinality": "many" },
            "of": var("t"),
            "is": { "match": { "list": [var("n")] } }
        }] },
        "when": [read("cmd/done", "d"), read("doc/data", "n")]
    }))?;
    let lists = lists.compile()?;
    let entry = Entry::RowsLeftOut {
        rule: Some(lists.this()),
        limit: ValueLimit::Depth,
    };
    let branch = holding(&repo, &operator, "main", vec![lists], &minted).await?;
    stacked!(branch, &operator, data("doc:2", deep)?);
    HeldCaches::of(&operator).clear();
    let failing = Failing::new(operator.clone());
    failing.fault(Blake3Hash::hash(large.as_bytes()), Fault::Away);
    let through = repo.branch("main").open().perform(&failing).await?;
    let stack = through.stack().perform(&failing).await?;
    let report = Report::default();
    let save = stack.transaction().reporting(&report);
    let save = save.assert(done(&["doc:2", "doc:9"])?).commit().publish();
    save.perform(&failing).await?;
    assert_ne!(failing.failed(), 0, "the effect asks for the value");
    assert_eq!(report.entries(), [], "it waits, and left nothing out");

    HeldCaches::of(&operator).clear();
    branch.refresh(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;
    let report = Report::default();
    let save = stack.transaction().reporting(&report);
    let save = save.assert(note("doc:60")?).commit().publish();
    save.perform(&operator).await?;
    assert_eq!(report.entries(), [entry], "it ran");
    Ok(())
}

on_both_providers! {
    outgrown:
        it_says_what_an_effect_that_waits_leaves_out_once_it_fires_on_a_volatile_replica,
        it_says_what_an_effect_that_waits_leaves_out_once_it_fires_on_a_filesystem_replica;
    ends_another:
        it_waits_with_the_effect_that_ends_its_match_on_a_volatile_replica,
        it_waits_with_the_effect_that_ends_its_match_on_a_filesystem_replica;
    leads_on:
        it_waits_where_what_it_wrote_leads_to_what_is_away_on_a_volatile_replica,
        it_waits_where_what_it_wrote_leads_to_what_is_away_on_a_filesystem_replica;
    loses_one:
        it_waits_on_while_one_fact_finds_it_on_a_volatile_replica,
        it_waits_on_while_one_fact_finds_it_on_a_filesystem_replica;
    neighbour:
        it_waits_on_where_the_facts_it_is_found_by_do_not_read_on_a_volatile_replica,
        it_waits_on_where_the_facts_it_is_found_by_do_not_read_on_a_filesystem_replica;
    completed:
        it_fires_what_was_completed_while_a_layer_was_away_on_a_volatile_replica,
        it_fires_what_was_completed_while_a_layer_was_away_on_a_filesystem_replica;
    uninstalls:
        it_starts_an_uninstalled_effect_over_on_a_volatile_replica,
        it_starts_an_uninstalled_effect_over_on_a_filesystem_replica;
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
    settles:
        it_saves_a_value_a_rule_concludes_from_a_layer_that_is_away_on_a_volatile_replica,
        it_saves_a_value_a_rule_concludes_from_a_layer_that_is_away_on_a_filesystem_replica;
    with_no_trigger:
        it_writes_once_for_what_held_while_a_layer_was_away_on_a_volatile_replica,
        it_writes_once_for_what_held_while_a_layer_was_away_on_a_filesystem_replica;
    in_turn:
        it_fires_what_reads_and_leaves_what_does_not_on_a_volatile_replica,
        it_fires_what_reads_and_leaves_what_does_not_on_a_filesystem_replica;
    moves:
        it_fires_a_moved_effect_once_after_a_layer_was_away_on_a_volatile_replica,
        it_fires_a_moved_effect_once_after_a_layer_was_away_on_a_filesystem_replica;
    moves_elsewhere:
        it_fires_nothing_again_on_a_device_that_pulls_a_migration_on_a_volatile_replica,
        it_fires_nothing_again_on_a_device_that_pulls_a_migration_on_a_filesystem_replica;
    moves_again:
        it_fires_a_waiting_effect_moved_again_once_on_a_volatile_replica,
        it_fires_a_waiting_effect_moved_again_once_on_a_filesystem_replica;
    refuses_apart:
        it_refuses_to_retract_or_install_beside_a_layer_that_is_away_on_a_volatile_replica,
        it_refuses_to_retract_or_install_beside_a_layer_that_is_away_on_a_filesystem_replica;
    refuses:
        it_refuses_what_no_later_commit_would_find_on_a_volatile_replica,
        it_refuses_what_no_later_commit_would_find_on_a_filesystem_replica;
    refuses_what_lifts:
        it_refuses_what_lifts_an_effect_and_is_not_found_again_on_a_volatile_replica,
        it_refuses_what_lifts_an_effect_and_is_not_found_again_on_a_filesystem_replica;
    goes_away:
        it_saves_after_a_layer_goes_away_under_an_open_stack_on_a_volatile_replica,
        it_saves_after_a_layer_goes_away_under_an_open_stack_on_a_filesystem_replica;
    unread_at_its_end:
        it_saves_while_the_layer_that_ends_an_effect_is_away_on_a_volatile_replica,
        it_saves_while_the_layer_that_ends_an_effect_is_away_on_a_filesystem_replica;
    unread_by_its_unless:
        it_saves_while_the_layer_an_unless_reads_is_away_on_a_volatile_replica,
        it_saves_while_the_layer_an_unless_reads_is_away_on_a_filesystem_replica;
}
