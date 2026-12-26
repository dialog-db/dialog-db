//! A commit pays nothing for the effects its branch holds and nobody
//! triggers: with a thousand held it reads the blocks it reads with none,
//! and fetches none.
//!
//! The first commit after a pull is the exception: it learns what the
//! branch's rules watch by a scan that grows with them (#1489), so what
//! that commit costs is not asserted here.

use std::future::Future;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Selector, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::InductiveRule;
use dialog_query::rule::canonical::Label;
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use futures_util::StreamExt as _;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Order, connect};
use crate::{Branch, Download, RepositoryExt as _, SiteAddress};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The effects a branch holds before the commits measured.
#[derive(Debug, Clone, Copy)]
enum Holds {
    /// This many, all on one trigger.
    OneTrigger(usize),
    /// This many, each on a trigger of its own.
    OwnTriggers(usize),
    /// This many, all on the trigger of the one that comes.
    Shared(usize),
}

fn text(the: &str, of: &str, is: &str) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: the.parse()?,
            of: of.parse()?,
            is: Value::String(is.into()),
        },
        Cardinality::One,
    ))
}

/// The effect `at`: copies a fact of the relation `on` into `log.effect/n<at>`.
fn effect(at: usize, on: &str) -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": format!("log.effect/n{at}"), "as": "text:" } } },
        "when": [{
            "assert": { "with": { "done": { "the": on, "as": "text:" } } },
            "where": { "this": var("this"), "done": var("seen") }
        }]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some(on.into()),
    })?)
}

/// A branch of `holds` on a replica that held none of its tree when it
/// pulled it, and the env the pull was counted in.
async fn cold<S: PeerSpace>(
    holds: Holds,
    (session, peer): (Peer<S, Session>, Peer<S>),
) -> Result<(Branch, Counting<Peer<S, Session>>)> {
    let seed = Seed::new(1313);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("untriggered"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("untriggered"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let facts = (0..500)
        .map(|at| text("plain/name", &format!("id:{at}"), &format!("{at:0>400}")))
        .collect::<Result<Changes>>()?;
    let mut held = upstream.transaction().integrate(facts);
    let (count, trigger): (usize, fn(usize) -> String) = match holds {
        Holds::OneTrigger(count) => (count, |_| "cmd.effect/n0".into()),
        Holds::OwnTriggers(count) => (count, |at| format!("cmd.effect/n{at}")),
        Holds::Shared(count) => (count, |_| "cmd.other/a".into()),
    };
    let (ahead, old, rule, stacked) = *CASE.lock().unwrap();
    if !old {
        for at in 0..count {
            held = held.assert(effect(at, &trigger(at))?);
        }
    }
    held.commit().publish().perform(&operator).await?;
    if old {
        let mut bodies = Vec::new();
        for at in 0..count {
            bodies.push(Instruction::Assert(
                Fact {
                    the: crate::rules::source_attr(),
                    of: format!("rule:{at:1>32}").parse()?,
                    is: Value::Bytes(effect(at, &trigger(at))?.encode()),
                },
                Cardinality::Many,
            ));
        }
        crate::helpers::arrive(
            &upstream,
            &operator,
            bodies.into_iter().collect::<Changes>(),
        )
        .await?;
        upstream.refresh(&operator).await?;
    }
    upstream.push().perform(&operator).await?.context("push")?;

    peer.access()
        .save(
            repository
                .access()
                .claim(&repository)
                .delegate(peer.did())
                .perform(&operator)
                .await?,
        )
        .perform(&session)
        .await?;
    let replica = peer
        .space(unique_name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let env = Counting::new(session);
    let env = if ahead { env } else { env.on_demand() };
    branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the replica adopts the head")?;
    if std::env::var("UPG").is_ok() {
        let plain = |of: &str| -> Result<Changes> {
            Ok([text("plain/name", of, "ours")?]
                .into_iter()
                .collect::<Changes>())
        };
        branch
            .transaction()
            .integrate(plain("id:first")?)
            .commit()
            .publish()
            .perform(&env)
            .await?;
        let theirs = upstream.transaction().integrate(
            [text("plain/name", "id:theirs", "theirs")?]
                .into_iter()
                .collect::<Changes>(),
        );
        let theirs = if rule {
            theirs.assert(effect(50_000, "cmd.other/a")?)
        } else {
            theirs
        };
        theirs.commit().publish().perform(&operator).await?;
        upstream.push().perform(&operator).await?;
        let stack = branch.stack().perform(&env).await?;
        env.reset();
        let pull = if stacked {
            let (done, pull) = env
                .rounds(
                    Order::Together,
                    stack.sync(Download::MinimalRanges).perform(&env),
                )
                .await;
            done?;
            pull
        } else {
            let (done, pull) = env
                .rounds(
                    Order::Together,
                    branch.pull(Download::MinimalRanges).perform(&env),
                )
                .await;
            done?;
            pull
        };
        let next = if stacked {
            let commit = stack
                .transaction()
                .integrate(plain("id:second")?)
                .commit()
                .publish();
            let (done, next) = env.rounds(Order::Together, commit.perform(&env)).await;
            done?;
            next
        } else {
            let commit = branch
                .transaction()
                .integrate(plain("id:second")?)
                .commit()
                .publish();
            let (done, next) = env.rounds(Order::Together, commit.perform(&env)).await;
            done?;
            next
        };
        println!(
            "UPG|{}|{}|{}|{}|{count}|{}/{}|{}/{}|{pull:?}{next:?}",
            if old { "0.5" } else { "0.6" },
            if stacked { "stack sync" } else { "branch pull" },
            if ahead { "ahead" } else { "on demand" },
            if rule { "one rule" } else { "facts" },
            pull.len(),
            pull.iter().sum::<usize>(),
            next.len(),
            next.iter().sum::<usize>()
        );
    }
    Ok((branch, env))
}

/// What each of three commits of one plain fact read, as blocks read from
/// the replica's own store and blocks fetched from upstream, once a first
/// commit was made: on a replica that held none of the tree when it pulled
/// a branch of `holds`. Each starts with no node of the tree in memory, so
/// what it looks at is counted, and with what the branch has learned of its
/// triggers, as a commit does whose nodes made room for others.
async fn reads_of_commits<S: PeerSpace>(
    holds: Holds,
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<Vec<(u64, u64)>> {
    let (branch, env) = cold(holds, peers).await?;
    let (Holds::OneTrigger(count) | Holds::OwnTriggers(count) | Holds::Shared(count)) = holds;
    let commit = async |the: &str, of: &str| -> Result<(u64, u64)> {
        env.reset();
        branch
            .transaction()
            .integrate([text(the, of, "ours")?].into_iter().collect::<Changes>())
            .commit()
            .publish()
            .perform(&env)
            .await?;
        Ok((env.block_reads(), env.count("Hydrate")))
    };
    commit("plain/name", "id:first").await?;
    let mut reads = Vec::new();
    for at in 0..3 {
        branch.node_cache().clear();
        reads.push(commit("plain/name", &format!("id:ours-{at}")).await?);
    }

    // The effects are there: the trigger of one fires it.
    if count > 0 {
        commit("cmd.effect/n0", "id:fired").await?;
        let fired = branch
            .claims()
            .select(Selector::new().the("log.effect/n0".parse()?))
            .to_owned()
            .perform(&env)
            .await?
            .collect::<Vec<_>>()
            .await;
        assert_eq!(fired.len(), 1, "{holds:?}: an effect fires on its trigger");
    }
    Ok(reads)
}

async fn assert_pays_nothing<S, Make, Made>(peers: Make) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    let none = reads_of_commits(Holds::OneTrigger(0), peers().await?).await?;
    assert!(
        none.iter()
            .all(|(read, fetched)| *read > 0 && *fetched == 0),
        "a commit reads the paths it writes, all of them held: {none:?}"
    );
    let one_trigger = reads_of_commits(Holds::OneTrigger(1_000), peers().await?).await?;
    let own_triggers = reads_of_commits(Holds::OwnTriggers(1_000), peers().await?).await?;
    assert_eq!(
        [&one_trigger, &own_triggers],
        [&none; 2],
        "blocks read and fetched by each commit beside 1,000 effects, on one trigger and on one each, as with no effect"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_nothing_for_effects_nobody_triggers_on_a_volatile_replica() -> Result<()> {
    assert_pays_nothing(|| async { Ok(test_session_with_peer().await) }).await
}

/// Native only: the filesystem provider is the native one. In the browser a
/// replica is kept in IndexedDB and OPFS, and the web run of
/// `it_reads_nothing_for_effects_nobody_triggers_on_a_volatile_replica` pins
/// the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_nothing_for_effects_nobody_triggers_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    assert_pays_nothing(|| filesystem_session_with_peer(root.path())).await
}

/// Saving an effect waits for no more round trips to the remote than any
/// commit does there, however many effects share its trigger and whether the
/// branch holds it already: the look at whether it does reads the effect's
/// own rows, where the commit writes them.
#[dialog_common::test]
async fn it_saves_an_effect_in_no_more_round_trips_than_a_fact() -> Result<()> {
    for holds in [
        Holds::OneTrigger(3),
        Holds::OneTrigger(300),
        Holds::OwnTriggers(300),
    ] {
        for order in Order::ALL {
            let trips = async |saved: Option<usize>| -> Result<usize> {
                let (branch, env) = cold(holds, test_session_with_peer().await).await?;
                let commit = branch.transaction();
                let commit = match saved {
                    Some(at) => commit.assert(effect(at, "cmd.effect/n0")?),
                    None => {
                        let fact = [text("plain/name", "id:first", "ours")?];
                        commit.integrate(fact.into_iter().collect::<Changes>())
                    }
                };
                let commit = commit.commit().publish();
                let (done, rounds) = env.rounds(order, commit.perform(&env)).await;
                done?;
                Ok(rounds.len())
            };
            let fact = trips(None).await?;
            for (case, at) in [("again", 0), ("new", 9_999)] {
                let effect = trips(Some(at)).await?;
                assert!(
                    effect <= fact,
                    "{holds:?}, {order:?}: saved {case} in {effect} round trips, a fact in {fact}"
                );
            }
        }
    }
    Ok(())
}

/// Run with UPG=1 and --nocapture. Prints form|way|fetching|brings|held|trips/blocks of the pull or sync|of the next commit.
static CASE: std::sync::Mutex<(bool, bool, bool, bool)> =
    std::sync::Mutex::new((true, false, false, false));
#[dialog_common::test]
async fn zz_counts_a_pull_that_brings_a_rule() -> Result<()> {
    for old in [false, true] {
        for stacked in [false, true] {
            for ahead in [false, true] {
                for rule in [false, true] {
                    for held in [1, 20, 300, 3000] {
                        *CASE.lock().unwrap() = (ahead, old, rule, stacked);
                        cold(Holds::OwnTriggers(held), test_session_with_peer().await).await?;
                    }
                    if rule {
                        // All on the relation of the one that comes.
                        println!("SHARED");
                        for held in [20, 300, 3000] {
                            *CASE.lock().unwrap() = (ahead, old, rule, stacked);
                            cold(Holds::Shared(held), test_session_with_peer().await).await?;
                        }
                        println!("OWN");
                    }
                }
            }
        }
    }
    Ok(())
}
