//! What this replica retracts itself wakes no effect, also where the effect's
//! layer did not read meanwhile and it runs over what came late (#1790).

use std::collections::HashSet;

use dialog_common::Blake3Hash;
use dialog_query::rule::canonical::Label;
use serde_json::json;

use super::*;
use crate::helpers::{Failing, Fault, reachable_blocks};

/// What became of the rule while the layer of the effect was away.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Taken {
    /// This replica retracted it.
    Here,
    /// A peer did.
    ByPeer,
    /// A peer did, and then this replica, which held it no more.
    ByPeerAndHere,
    /// This replica did, a peer installed it again and then retracted it.
    HereAndByPeer,
    /// A peer did, and then this replica retracted the rule that answered in
    /// its place, so what that derived came and went.
    ByPeerAndGone,
}

const TAKEN: [Taken; 5] = [
    Taken::Here,
    Taken::ByPeer,
    Taken::ByPeerAndHere,
    Taken::HereAndByPeer,
    Taken::ByPeerAndGone,
];

/// An effect that fires for each `x/v`, which rules derive, until it has said
/// so.
fn on_derived() -> Result<InductiveRule> {
    let on: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": "log/seen", "cardinality": "many" } } },
        "when": [{
            "assert": { "with": { "value": { "the": "x/v" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "seen" } }
            }
        }],
        "unless": guard("seen", json!({
            "the": "log/seen", "cardinality": "many", "in": PRIMARY
        }))
    }))?;
    Ok(on.labeled(Label {
        trigger: Some("x/v".into()),
    })?)
}

/// `rule` retracted, or installed again.
fn change(rule: &DeductiveRule, installs: bool) -> Changes {
    let mut changes = Changes::new();
    match installs {
        true => rule.clone().assert(&mut changes),
        false => rule.clone().retract(&mut changes),
    }
    changes
}

/// What the effect has written, through a stack opened afresh.
async fn said<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<Vec<String>> {
    branch.refresh(operator).await?;
    seen(&branch.stack().perform(operator).await?, operator, None).await
}

/// An effect lies in a layer that does not read for a while. Three rules lie
/// in the primary, or in the layer beside it, and the one between leaves
/// another set aside. It is retracted meanwhile, so the other answers. The
/// effect ends as on a replica that reads the layer all along: it fires for
/// that where a peer retracted the rule, and not where this replica did, and in
/// both it fires for a fact written meanwhile.
///
/// It runs on what stands when its layer is back, not on what came and went:
/// where the other rule was retracted too before that, it fires nothing, though
/// a replica that read all along has fired while that rule answered.
async fn withdrew<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let closing = copied("x/v", "x/v", None)?;
    let rules = [
        copied("x/v", "x/n", Some("integer:"))?,
        closing.clone(),
        copied("x/v", "x/s", Some("text:"))?,
    ];
    for in_layer in [false, true] {
        for taken in TAKEN {
            // The layer alone is moved by a peer in one step here.
            if in_layer && !matches!(taken, Taken::Here | Taken::ByPeer) {
                continue;
            }
            let repo = test_repo(&operator, &peer).await;
            let mut stands = None;
            for rule in &rules {
                if in_layer {
                    let rows = change(rule, true);
                    stands = Some(mint_apart(&repo, &operator, "rules", rows).await?);
                }
            }
            let mut rows = Changes::new();
            on_derived()?.assert(&mut rows);
            stands = Some(mint_apart(&repo, &operator, "rules", rows).await?).or(stands);
            let stands = stands.context("the layer")?;
            let mut rows = Changes::new();
            for at in 0..1500 {
                let of = format!("doc:x{at}").parse()?;
                let body = Value::String("a".into());
                rows.associate("doc/body".parse()?, of, body, Cardinality::Many);
            }
            let later = mint_apart(&repo, &operator, "rules", rows).await?;
            let without = mint_apart(&repo, &operator, "rules", change(&closing, false)).await?;

            let mut asked: HashSet<Blake3Hash> = HashSet::new();
            for reads in [true, false] {
                let case = format!("{taken:?}, rules in the layer: {in_layer}, reads: {reads}");
                let name = format!("reads-{reads}");
                let branch = repo.branch(name.as_str()).open().perform(&operator).await?;
                declare(&branch, &operator).await?;
                let other = LayerDeclaration::new(OTHER.parse()?, LayerType::Branch);
                alone!(branch, &operator, other);
                if !in_layer {
                    // The last arrives: a save here of a rule that is set
                    // aside is refused.
                    for rule in &rules {
                        arrive(&branch, &operator, change(rule, true)).await?;
                    }
                }
                point_at(&branch, &operator, OTHER, &stands).await?;
                stacked!(branch, &operator, note("doc:7")?);
                stacked!(branch, &operator, write(PRIMARY, "x/s", "doc:1", "a")?);
                assert_eq!(said(&branch, &operator).await?, NONE, "{case}: set aside");

                point_at(&branch, &operator, OTHER, &later).await?;
                let failing = Failing::new(operator.clone());
                match reads {
                    true => stacked!(branch, &operator, note("doc:9")?),
                    false => {
                        let root = Blake3Hash::from(*later.tree.hash());
                        let blocks = reachable_blocks(&operator, branch.of(), [root]).await?;
                        // Where the rules lie in the layer, it is written into:
                        // that much of it reads.
                        let lacks = |block: &Blake3Hash| !in_layer || !asked.contains(block);
                        for block in blocks.into_iter().filter(lacks) {
                            failing.fault(block, Fault::Away);
                        }
                    }
                }
                HeldCaches::of(&operator).clear();
                let through = repo.branch(name.as_str()).open().perform(&failing).await?;
                let mut here = change(&closing, false);
                if in_layer {
                    here = here.into_layer(OTHER.parse()?);
                }
                match (taken, in_layer) {
                    (Taken::Here, _) => stacked!(through, &failing, here),
                    (Taken::ByPeer, true) => {}
                    (Taken::ByPeer, false) => {
                        arrive(&through, &failing, here).await?;
                    }
                    (Taken::ByPeerAndHere, _) => {
                        arrive(&through, &failing, here.clone()).await?;
                        stacked!(through, &failing, note("doc:12")?);
                        stacked!(through, &failing, here);
                    }
                    (Taken::HereAndByPeer, _) => {
                        stacked!(through, &failing, here.clone());
                        // The rule is the newest then, so the one set aside. The
                        // other is installed after it, to be that again.
                        for (rule, installs) in
                            [(&closing, true), (&rules[2], false), (&rules[2], true)]
                        {
                            arrive(&through, &failing, change(rule, installs)).await?;
                        }
                        stacked!(through, &failing, note("doc:12")?);
                        arrive(&through, &failing, here).await?;
                    }
                    (Taken::ByPeerAndGone, _) => {
                        arrive(&through, &failing, here).await?;
                        stacked!(through, &failing, note("doc:12")?);
                        stacked!(through, &failing, change(&rules[2], false));
                    }
                }
                stacked!(through, &failing, note("doc:13")?);
                asked.extend(failing.asked());
                assert_eq!(failing.failed() > 0, !reads, "{case}: what was away");
                failing.heal();
                HeldCaches::of(&operator).clear();
                if in_layer && taken == Taken::ByPeer {
                    point_at(&branch, &operator, OTHER, &without).await?;
                }
                stacked!(branch, &operator, note("doc:10")?);
                // What it wrote stays: taken away, its `unless` would hold no
                // more, and that alone fires it.
                let late = said(&branch, &operator).await?;
                stacked!(branch, &operator, note("doc:11")?);
                assert_eq!(said(&branch, &operator).await?, late, "{case}: later");
                stacked!(branch, &operator, write(PRIMARY, "x/s", "doc:2", "a")?);
                let gone = taken == Taken::ByPeerAndGone;
                let fact = [row("doc:2", "a")];
                let fact = [&late, &fact[usize::from(gone)..]].concat();
                assert_eq!(said(&branch, &operator).await?, fact, "{case}: a fact");
                let fires = match taken {
                    Taken::Here => false,
                    Taken::ByPeerAndGone => reads,
                    _ => true,
                };
                let expected = [row("doc:1", "a")];
                let expected = &expected[usize::from(!fires)..];
                assert_eq!(late, expected, "{case}");
            }
        }
    }
    Ok(())
}

on_both_providers! {
    withdrew:
        it_fires_nothing_late_for_a_rule_this_replica_retracted_on_a_volatile_replica,
        it_fires_nothing_late_for_a_rule_this_replica_retracted_on_a_filesystem_replica;
}
