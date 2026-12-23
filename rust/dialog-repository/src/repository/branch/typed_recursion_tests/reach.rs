//! That a commit of a rule on a replica holding part of a branch fetches
//! what the rule can reach, however many rules the branch holds, and a
//! commit of facts no rule for the check at all.
//!
//! The cases count the blocks fetched, the round trips that took, and the
//! rules the graph a commit
//! leaves holds, which are the ones it read. What the crate's tests
//! compare a verdict with reads every rule, and is off here
//! (`RuleCache::uncompared`).
//!
//! Native only, as `remote` is. The walk is the same code on wasm, where
//! the other cases of this suite run it and compare it with every rule.

use std::sync::atomic::Ordering;

use dialog_common::Blake3Hash;
use dialog_corpus::tree::CorpusNode;
use dialog_search_tree::{NodeBody, nodes};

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
    /// The fetches that waited for the answer of one before, and one.
    trips: u64,
}

impl Fetched {
    /// What `env` counted since it was last reset.
    fn of<P>(env: &Counting<P>) -> Self {
        let (blocks, bytes) = env.fetched_blocks();
        Fetched {
            blocks,
            bytes,
            trips: env.round_trips(),
        }
    }
}

/// What a fresh replica of a branch holding `held` rules apart, a chain of
/// five and one reading any relation fetches to do each of: the commit of a
/// fact, of a rule apart from every rule, of a rule at the end of the
/// chain, of a rule reading what the one reading any relation concludes,
/// and a read of the chain's end; and a read of what the rule at the end of
/// the chain concludes, straight after its commit. The first is what a commit
/// costs whatever it writes.
#[derive(Debug)]
struct Costs {
    height: u64,
    fact: Fetched,
    apart: Fetched,
    chained: Fetched,
    any: Fetched,
    read: Fetched,
    then_read: Fetched,
}

/// How many levels the tree `branch` stands at has.
async fn height<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<u64> {
    let revision = branch.revision().expect("the branch has a revision");
    let mut at = Blake3Hash::from(*revision.tree.hash());
    let mut levels = 1;
    loop {
        let node = nodes::Read::<CorpusNode>::new(branch.subject(), at)
            .perform(operator)
            .await?
            .expect("the owner holds its tree");
        match node.body() {
            NodeBody::Index(index) if !index.is_empty() => at = index.hash_at(0)?.clone(),
            _ => return Ok(levels),
        }
        levels += 1;
    }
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
    let mut then_read = None;
    for (act, (operator, profile)) in replicas.iter().enumerate() {
        let branch = shared.replica(&owner, operator, profile).await?;
        branch
            .pull(Download::MinimalRanges)
            .perform(operator)
            .await?;
        let cache = branch.rule_cache();
        cache.uncompared.store(true, Ordering::Relaxed);
        let env = Counting::new(operator.clone()).in_rounds().on_demand();
        let transaction = branch.transaction();
        let transaction = match act {
            0 => transaction.assert(the!("own/a").of("id:own".parse::<Entity>()?).is(1i64)),
            1 => transaction.assert(link("own/a", "own/b")?),
            2 => transaction.assert(link("own/a", "c/r5")?),
            3 => transaction.assert(copy(Order::Written, "own/a", None, "z/any", None)?),
            _ => {
                let rows = branch.select(query("c/r5", None, None)?);
                rows.perform(&env).try_vec().await?;
                fetched.push(Fetched::of(&env));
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
        fetched.push(Fetched::of(&env));
        if act == 2 {
            env.reset();
            let rows = branch.select(query("own/a", None, None)?);
            rows.perform(&env).try_vec().await?;
            then_read = Some(Fetched::of(&env));
        }
    }
    let [fact, apart, chained, any, read] = fetched[..] else {
        anyhow::bail!("five replicas");
    };
    Ok(Costs {
        height: height(&shared.main, &owner).await?,
        fact,
        apart,
        chained,
        any,
        read,
        then_read: then_read.ok_or_else(|| anyhow::anyhow!("a read after a commit"))?,
    })
}

/// Rules enough that reading them all is far past the bound at any height:
/// about thirty blocks more than a fact's commit, where the bound of a tree
/// of three levels is twelve.
const MANY: usize = 2_000;

/// The keys the commit of a rule of two names looks up beside what the
/// commit of a fact does.
const LOOKUPS: u64 = 4;

/// The rules of the chain a commit reaches.
const CHAIN: u64 = 5;

/// The most blocks a commit that reaches `rules` rules may fetch beside what
/// a commit of a fact does, over a tree of `height` levels. A lookup reads
/// a path below the root, and the leaf beside it where its key is at an
/// edge. A rule reached is a key and a body, each in a leaf of its own at
/// most.
fn bound(height: u64, rules: u64) -> u64 {
    LOOKUPS * height + 2 * rules
}

/// The first commit of a rule on a fresh replica fetches the keys it looks
/// up beside what a commit of a fact does, and the rules it reaches: as
/// many over [`MANY`] rules held as over sixty, but for the levels the tree has,
/// and with one that reads any relation among them. Where a tree is cut
/// follows the identities it is written by, so its height is read rather
/// than assumed, and every tree has to hold to the bound of its own.
#[dialog_common::test]
async fn it_fetches_only_what_a_written_rule_can_reach() -> Result<()> {
    for held in [60, MANY] {
        let mut replicas = Vec::new();
        for _ in 0..5 {
            replicas.push(test_session_with_peer().await);
        }
        let costs = costs(test_session_with_peer().await, replicas, held).await?;
        let more = |of: Fetched| of.blocks.saturating_sub(costs.fact.blocks);
        for (name, of, rules) in [
            ("apart", costs.apart, 0),
            ("chained", costs.chained, CHAIN),
            ("any", costs.any, 1),
        ] {
            assert!(
                more(of) <= bound(costs.height, rules),
                "{held} held, {name}: {} blocks more than a fact: {costs:?}",
                more(of)
            );
        }
        assert!(
            more(costs.chained) <= costs.read.blocks,
            "{held} held: more than the first read of the chain's end: {costs:?}"
        );
        // The lookups that wait for none go beside what the commit reads
        // anyway. A rule reached waits for the one before it: a key and a
        // body each, at most.
        for (name, of, rules) in [
            ("apart", costs.apart, 0),
            ("chained", costs.chained, CHAIN),
            ("any", costs.any, 1),
        ] {
            assert!(
                of.trips <= costs.fact.trips + 1 + 2 * rules,
                "{held} held, {name}: more round trips than its chain: {costs:?}"
            );
        }
        // What the check fetched is kept: a read of what the rule concludes
        // waits for the facts alone, and the two together for no more than a
        // commit that checks nothing and that read.
        assert!(
            costs.then_read.trips <= costs.height
                && costs.then_read.blocks + CHAIN <= costs.chained.blocks + costs.read.blocks,
            "{held} held: the read fetches rules again: {costs:?}"
        );
        assert!(
            costs.chained.trips + costs.then_read.trips <= costs.fact.trips + costs.read.trips + 1,
            "{held} held: the check adds round trips to the two: {costs:?}"
        );
    }
    Ok(())
}
