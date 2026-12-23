//! That a commit of a rule on a replica holding part of a branch fetches
//! what the rule can reach, however many rules the branch holds, and a
//! commit of facts no rule for the check at all.
//!
//! The cases count the blocks fetched, and the rules the graph a commit
//! leaves holds, which are the ones it read. What the crate's tests
//! compare a verdict with reads every rule, and is off here
//! (`RuleCache::uncompared`).
//!
//! Native only, as `remote` is. The walk is the same code on wasm, where
//! the other cases of this suite run it and compare it with every rule.

use std::sync::atomic::Ordering;

use super::remote::Shared;
use super::*;
use crate::helpers::Counting;

/// `to` from `from`, integers.
fn link(to: &str, from: &str) -> Result<DeductiveRule> {
    let integer = Some("integer:");
    copy(Order::Written, to, integer, from, integer)
}

/// What some act on a replica fetched.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Fetched {
    blocks: u64,
    bytes: u64,
}

/// What a fresh replica of a branch holding `held` rules apart, a chain of
/// five and one reading any relation fetches to do each of: the commit of a
/// fact, of a rule apart from every rule, of a rule at the end of the
/// chain, of a rule reading what the one reading any relation concludes,
/// and a read of the chain's end. The first is what a commit costs whatever
/// it writes.
struct Costs {
    fact: Fetched,
    apart: Fetched,
    chained: Fetched,
    any: Fetched,
    read: Fetched,
}

async fn costs<S: PeerSpace>(
    (owner, owner_profile): (Peer<S, Session>, Peer<S>),
    replicas: Vec<(Peer<S, Session>, Peer<S>)>,
    held: usize,
) -> Result<Costs> {
    let shared = Shared::new(&owner, &owner_profile).await?;
    let compared = shared.main.rule_cache();
    compared.uncompared.store(true, Ordering::Relaxed);
    let mut rules = vec![reading_anything("z/any", None)?];
    for at in 0..held {
        rules.push(link(
            &format!("held.a{at}/to"),
            &format!("held.b{at}/from"),
        )?);
    }
    for at in 0..5 {
        rules.push(link(&format!("c/r{}", at + 1), &format!("c/r{at}"))?);
    }
    install(&shared.main, &owner, &rules.iter().collect::<Vec<_>>()).await?;
    shared.main.push().perform(&owner).await?;

    let mut fetched = Vec::new();
    for (act, (operator, profile)) in replicas.iter().enumerate() {
        let branch = shared.replica(&owner, operator, profile).await?;
        branch
            .pull(Download::MinimalRanges)
            .perform(operator)
            .await?;
        let cache = branch.rule_cache();
        cache.uncompared.store(true, Ordering::Relaxed);
        let env = Counting::new(operator.clone());
        let transaction = branch.transaction();
        let transaction = match act {
            0 => transaction.assert(the!("own/a").of("id:own".parse::<Entity>()?).is(1i64)),
            1 => transaction.assert(link("own/a", "own/b")?),
            2 => transaction.assert(link("own/a", "c/r5")?),
            3 => transaction.assert(copy(Order::Written, "own/a", None, "z/any", None)?),
            _ => {
                let rows = branch.select(query("c/r5", None, None)?);
                rows.perform(&env).try_vec().await?;
                fetched.push(Fetched {
                    blocks: env.count("Hydrate"),
                    bytes: env.fetched_bytes(),
                });
                continue;
            }
        };
        transaction.commit().publish().perform(&env).await?;
        let kept = cache.kept_graph(branch.revision().as_ref());
        match act {
            0 => assert!(kept.is_none(), "a commit of facts asks about no rule"),
            1 => assert_eq!(kept, Some(1), "no rule held is read"),
            2 => assert_eq!(kept, Some(6), "the chain is read, and no other rule"),
            _ => assert_eq!(kept, Some(2), "a read of any relation reaches no rule"),
        }
        fetched.push(Fetched {
            blocks: env.count("Hydrate"),
            bytes: env.fetched_bytes(),
        });
    }
    let [fact, apart, chained, any, read] = fetched[..] else {
        anyhow::bail!("five replicas");
    };
    Ok(Costs {
        fact,
        apart,
        chained,
        any,
        read,
    })
}

/// How many blocks more a lookup may read of a tree holding ten times the
/// rules: a level more of it, on each of the few keys looked up.
const DEEPER: u64 = 4;

/// How many trees of one size are measured, the least of what they cost
/// counting. Where a tree is cut follows the identities it is written by,
/// which are new in each, and one in fifty stands a level taller.
const TREES: usize = 3;

/// The rules of the chain a commit reaches: each is a key looked up and a
/// body read, each in a leaf of its own at most.
const CHAIN: u64 = 5;

/// The first commit of a rule on a fresh replica fetches the keys it looks
/// up beside what a commit of a fact does, over ten times the rules as
/// well, one that reads any relation among them. One at the end of a chain
/// fetches what the chain is long beside that, whatever else is held, and
/// no more than the first read of that end, and one that reaches the
/// rule reading any relation reads that one alone.
#[dialog_common::test]
async fn it_fetches_only_what_a_written_rule_can_reach() -> Result<()> {
    let mut beside = Vec::new();
    for held in [60, 600] {
        let mut least = u64::MAX;
        for _ in 0..TREES {
            let mut replicas = Vec::new();
            for _ in 0..5 {
                replicas.push(test_session_with_peer().await);
            }
            let costs = costs(test_session_with_peer().await, replicas, held).await?;
            let more = |of: Fetched| of.blocks.saturating_sub(costs.fact.blocks);
            assert!(
                more(costs.chained) <= costs.read.blocks,
                "{held}: {:?} beside {:?}, a read {:?}",
                costs.chained,
                costs.fact,
                costs.read
            );
            assert!(
                costs.chained.blocks <= costs.apart.blocks + 2 * CHAIN,
                "{held}: the chain costs what it is long: {:?} beside {:?}",
                costs.chained,
                costs.apart
            );
            least = least.min(more(costs.apart).max(more(costs.any)));
        }
        beside.push(least);
    }
    assert!(
        beside[1] <= beside[0] + DEEPER,
        "what a rule adds to a commit grows with the rules held: {beside:?}"
    );
    Ok(())
}
