//! A save that wakes an effect lands while a layer the effect reads is away,
//! and the effect fires once the layer reads (#1598).

use dialog_corpus::{Composite, DialogCorpusError, MAX_DEPTH, Selector};
use dialog_query::rule::DeduceDescriptor;

use super::behind::{LOG, commit_without, root};
use super::once::{NEXT, go_on, minted_as};
use super::*;
use crate::rules::error::set_aside_attr;
use crate::rules::source_attr;
use crate::{CommitError, WaitingEffect, session_layer};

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

/// [`effect`], which reads `probe/parts` of its document too.
fn listing_effect() -> Result<InductiveRule> {
    let mut rule = serde_json::to_value(effect(None, None)?)?;
    let when = rule["when"].as_array_mut().context("premises")?;
    when.push(json!({
        "assert": { "with": { "parts": { "the": "probe/parts", "cardinality": "one" } } },
        "where": {
            "this": { "?": { "name": "this" } },
            "parts": { "?": { "name": "parts" } }
        }
    }));
    let rule: InductiveRule = serde_json::from_value(rule)?;
    Ok(rule.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?)
}

/// What makes every read of `probe/parts` raise: a rule that folds each
/// `probe/part` into a list, and one that nests as deep as a value may.
fn parts() -> Result<Changes> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, is: &str| {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "one" },
            "where": { "of": var("this"), "is": var(is) }
        })
    };
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "probe/parts", "cardinality": "one" },
            "of": var("this"),
            "is": var("part"),
            "fold": { "apply": "list", "by": var("place") }
        }],
        "when": [read("probe/part", "part"), read("probe/place", "place")]
    }))?;
    let mut changes = Changes::new();
    rule.compile()?.assert(&mut changes);
    let mut deepest = Value::UnsignedInt(1);
    for _ in 0..MAX_DEPTH {
        deepest = Value::Composite(Composite::list([deepest])?);
    }
    for (the, is) in [
        ("probe/part", deepest),
        ("probe/place", Value::UnsignedInt(1)),
    ] {
        changes.associate(the.parse()?, "id:d".parse()?, is, Cardinality::Many);
    }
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
                "raises" => listing_effect()?,
                _ => effect(None, None)?,
            };
            let held = match whose {
                "peers" => vec![],
                _ => vec![rule.clone()],
            };
            let branch = holding(&repo, &operator, case, held, &minted).await?;
            stacked!(branch, &operator, parts()?);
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
    }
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
    let refused = stack.assert(set("app/held", "no")?).perform(&failing).await;
    let refused = refused.expect_err("the save is refused");
    assert!(
        matches!(
            &refused,
            CommitError::Fact(DialogCorpusError::UnreadLayer { layer, .. })
                if layer.to_string() == OTHER
        ),
        "{refused:?}"
    );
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
    refuses_what_lifts:
        it_refuses_what_lifts_an_effect_and_is_not_found_again_on_a_volatile_replica,
        it_refuses_what_lifts_an_effect_and_is_not_found_again_on_a_filesystem_replica;
    unread_at_its_end:
        it_saves_while_the_layer_that_ends_an_effect_is_away_on_a_volatile_replica,
        it_saves_while_the_layer_that_ends_an_effect_is_away_on_a_filesystem_replica;
    unread_by_its_unless:
        it_saves_while_the_layer_an_unless_reads_is_away_on_a_volatile_replica,
        it_saves_while_the_layer_an_unless_reads_is_away_on_a_filesystem_replica;
}
