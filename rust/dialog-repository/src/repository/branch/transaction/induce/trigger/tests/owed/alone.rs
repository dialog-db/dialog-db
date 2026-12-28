//! An effect that needs a layer to act, woken by a commit on the branch alone,
//! which reads none, acts at the next commit through a stack (#2102).

use super::behind::LOG;
use super::waits::{holding, named, stands, waiting};
use super::*;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, layer: Option<&str>, is: &str) -> Json {
    json!({
        "assert": { "with": { "is": text(the, layer) } },
        "where": { "this": var("this"), "is": var(is) }
    })
}

/// The effects listed as waiting, each with the layers it waits for.
async fn listed<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
) -> Result<Vec<(Option<Entity>, Vec<Entity>)>> {
    let listed = waiting(repo, operator, name, &[]).await?;
    Ok(listed
        .into_iter()
        .map(|it| (it.effect, it.layers))
        .collect())
}

/// What `memory:log` holds of `log/seen`.
async fn logged<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<Vec<String>> {
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    seen(&stack, operator, Some(LOG)).await
}

/// An effect that writes into a layer, woken on the branch alone, waits and
/// writes once at the next commit through a stack. It does not where the fact
/// is gone by then. It is listed once, however many commits wake it, and one
/// that writes into the primary fires with the commit that wakes it.
async fn into_a_layer<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let into = effect(None, Some(LOG))?;
    for (case, takes, by_peer) in [
        ("kept", false, false),
        ("taken", true, false),
        ("a-peers", false, true),
    ] {
        let effects = match by_peer {
            true => vec![],
            false => vec![into.clone()],
        };
        let branch = holding(&repo, &operator, case, effects, &minted).await?;
        if by_peer {
            let mut theirs = Changes::new();
            into.clone().assert(&mut theirs);
            arrive(&branch, &operator, theirs).await?;
            stacked!(branch, &operator, note("doc:51")?);
        }
        alone!(branch, &operator, done(&["doc:1"])?);
        alone!(branch, &operator, note("doc:52")?);
        alone!(branch, &operator, done(&["doc:2"])?);
        assert_eq!(
            listed(&repo, &operator, case).await?,
            [(Some(into.this()), vec![])],
            "{case}: it waits"
        );
        let (_, aside) = stands(&branch, &operator, "log/other").await?;
        assert_eq!(aside, NONE, "{case}: nothing is set aside");
        assert_eq!(logged(&branch, &operator).await?, NONE, "{case}: not yet");
        if takes {
            let mut gone = Changes::new();
            let a = Value::String("a".into());
            gone.dissociate("cmd/done".parse()?, "doc:1".parse()?, a);
            alone!(branch, &operator, gone);
        }
        let expected = match takes {
            true => vec![row("doc:2", "a")],
            false => vec![row("doc:1", "a"), row("doc:2", "a")],
        };
        stacked!(branch, &operator, note("doc:60")?);
        assert_eq!(logged(&branch, &operator).await?, expected, "{case}");
        assert_eq!(listed(&repo, &operator, case).await?, [], "{case}: it ran");
        // Taken away, a second firing would write them again.
        let mut away = Changes::new();
        for of in ["doc:1", "doc:2"] {
            let a = Value::String("a".into());
            away.dissociate_in(LOG.parse()?, "log/seen".parse()?, of.parse()?, a);
        }
        stacked!(branch, &operator, away);
        stacked!(branch, &operator, note("doc:61")?);
        assert_eq!(logged(&branch, &operator).await?, NONE, "{case}: once");
    }
    let here = effect(None, None)?;
    let case = "primary";
    let branch = holding(&repo, &operator, case, vec![here], &minted).await?;
    alone!(branch, &operator, done(&["doc:1"])?);
    assert_eq!(listed(&repo, &operator, case).await?, [], "{case}");
    assert_eq!(
        fired(&branch, &operator).await?,
        [row("doc:1", "a")],
        "{case}"
    );
    Ok(())
}

/// One effect may leave it to another to end the match it acted on, and that
/// one may read a layer to do so. Woken on the branch alone the first waits,
/// and is not said to have no end. One that has none is told so by the next
/// commit through a stack.
async fn ended_through_a_layer<S: PeerSpace>(
    operator: Peer<S, Session>,
    peer: Peer<S>,
) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let rows = write(PRIMARY, "doc/heading", "doc:1", "h")?;
    let minted = mint_apart(&repo, &operator, "rows", rows).await?;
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
        "when": [read("log/other", Some(PRIMARY), "other"), read("doc/heading", None, "is")],
        "unless": guard("is", text("log/also", Some(PRIMARY)))
    }))?;
    let second = named(second, "log/other")?;
    for ends in [true, false] {
        let case = &format!("ends-{ends}");
        let mut effects = vec![first.clone()];
        effects.extend(ends.then(|| second.clone()));
        let branch = holding(&repo, &operator, case, effects, &minted).await?;
        let asked = write(PRIMARY, "cmd/asked", "doc:1", "a")?;
        alone!(branch, &operator, asked);
        assert_eq!(
            listed(&repo, &operator, case).await?,
            [(Some(first.this()), vec![])],
            "{case}: it waits"
        );
        let (written, aside) = stands(&branch, &operator, "log/other").await?;
        assert_eq!((written, aside), (vec![], vec![]), "{case}: not yet");
        for at in 0..2 {
            stacked!(branch, &operator, note(&format!("doc:6{at}"))?);
            let (other, _) = stands(&branch, &operator, "log/other").await?;
            let (also, aside) = stands(&branch, &operator, "log/also").await?;
            assert_eq!(listed(&repo, &operator, case).await?, [], "{case}: {at}");
            if ends {
                assert_eq!(aside, NONE, "{case}: {at}");
                assert_eq!(other, [r#"doc:1 Some(String("a"))"#], "{case}: {at}");
                assert_eq!(also, [r#"doc:1 Some(String("h"))"#], "{case}: {at}");
            } else {
                assert_eq!((other, also), (vec![], vec![]), "{case}: {at}");
            }
        }
    }
    Ok(())
}

/// An effect that writes into a layer is refused where a commit on the branch
/// alone installs it beside what wakes it, as its writer is there to be told,
/// and nothing is written. Installed on the branch alone before that, it waits.
async fn installed_alone<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = mint_apart(&repo, &operator, "rows", note("doc:30")?).await?;
    let into = effect(None, Some(LOG))?;
    let branch = holding(&repo, &operator, "main", vec![], &minted).await?;
    let before = branch.revision();
    let mut both = done(&["doc:1"])?;
    into.clone().assert(&mut both);
    let refused = branch.transaction().assert(both).commit().publish();
    let refused = refused.perform(&operator).await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::UnboundLayer { attribute, layer })
                if attribute == "log/seen" && layer == LOG
        ),
        "{refused:?}"
    );
    branch.refresh(&operator).await?;
    assert_eq!(branch.revision(), before, "nothing is written");
    assert_eq!(listed(&repo, &operator, "main").await?, []);

    alone!(branch, &operator, into.clone());
    alone!(branch, &operator, done(&["doc:1"])?);
    let waits = listed(&repo, &operator, "main").await?;
    assert_eq!(waits, [(Some(into.this()), vec![])]);
    assert_eq!(logged(&branch, &operator).await?, NONE);
    stacked!(branch, &operator, note("doc:60")?);
    assert_eq!(logged(&branch, &operator).await?, [row("doc:1", "a")]);
    assert_eq!(listed(&repo, &operator, "main").await?, []);
    let mut away = Changes::new();
    let a = Value::String("a".into());
    away.dissociate_in(LOG.parse()?, "log/seen".parse()?, "doc:1".parse()?, a);
    stacked!(branch, &operator, away);
    stacked!(branch, &operator, note("doc:61")?);
    assert_eq!(logged(&branch, &operator).await?, NONE, "once");
    Ok(())
}

on_both_providers! {
    into_a_layer:
        it_waits_to_write_into_a_layer_on_a_volatile_replica,
        it_waits_to_write_into_a_layer_on_a_filesystem_replica;
    ended_through_a_layer:
        it_waits_to_be_ended_through_a_layer_on_a_volatile_replica,
        it_waits_to_be_ended_through_a_layer_on_a_filesystem_replica;
    installed_alone:
        it_refuses_an_effect_it_wakes_beside_its_install_on_a_volatile_replica,
        it_refuses_an_effect_it_wakes_beside_its_install_on_a_filesystem_replica;
}
