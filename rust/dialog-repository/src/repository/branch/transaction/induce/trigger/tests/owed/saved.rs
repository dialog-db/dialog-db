//! An effect saved again unchanged is not installed again (#1762): it fires on
//! what came since it last ran, and on nothing it fired on before.

use super::behind::{THIRD, commit_without, effect_on, fired, layered, root, rule_on};
use super::*;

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
}
