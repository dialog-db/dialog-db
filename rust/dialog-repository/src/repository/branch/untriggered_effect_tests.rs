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

/// The effect `at`: copies a fact of the relation `on` into `log.effect/n<at>`
/// where it is not there.
fn effect(at: usize, on: &str) -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let seen = json!({ "with": { "seen": { "the": format!("log.effect/n{at}"), "as": "text:" } } });
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": &seen,
        "when": [{
            "assert": { "with": { "done": { "the": on, "as": "text:" } } },
            "where": { "this": var("this"), "done": var("seen") }
        }],
        "unless": [{
            "assert": seen,
            "where": { "this": var("this"), "seen": var("seen") }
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
    };
    for at in 0..count {
        held = held.assert(effect(at, &trigger(at))?);
    }
    held.commit().publish().perform(&operator).await?;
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
    branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the replica adopts the head")?;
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
    let (Holds::OneTrigger(count) | Holds::OwnTriggers(count)) = holds;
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

fn copy_layer(at: usize, on: &str) -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let seen = json!({ "with": { "seen": { "the": format!("log.effect/n{at}"), "as": "text:", "in":"memory:log0" } } });
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": &seen,
        "when": [{
            "assert": { "with": { "done": { "the": on, "as": "text:" } } },
            "where": { "this": var("this"), "done": var("seen") }
        }],
        "unless": [{
            "assert": seen,
            "where": { "this": var("this"), "seen": var("seen") }
        }]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some(on.into()),
    })?)
}

/// A branch of `holds` on a replica that held none of its tree when it
/// pulled it, and the env the pull was counted in.
async fn cold_layer<S: PeerSpace>(
    holds: Holds,
    layers: usize,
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
    for at in 0..layers {
        held = held.assert(crate::LayerDeclaration::new(
            format!("memory:log{at}").parse()?,
            crate::LayerType::Branch,
        ));
    }
    let (count, trigger): (usize, fn(usize) -> String) = match holds {
        Holds::OneTrigger(count) => (count, |_| "cmd.effect/n0".into()),
        Holds::OwnTriggers(count) => (count, |at| format!("cmd.effect/n{at}")),
    };

    held.commit().publish().perform(&operator).await?;
    upstream.refresh(&operator).await?;
    for at in 0..count {
        upstream
            .stack()
            .perform(&operator)
            .await?
            .assert(copy_layer(at, &trigger(at))?)
            .perform(&operator)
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
    branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the replica adopts the head")?;
    Ok((branch, env))
}
#[dialog_common::test]
async fn zz_cold_branch() -> Result<()> {
    for n in [1, 3] {
        for count in [0, 1, 3] {
            for order in Order::ALL {
                let (branch, env) =
                    cold_layer(Holds::OneTrigger(count), n, test_session_with_peer().await).await?;
                let save = branch
                    .transaction()
                    .integrate(
                        [text("cmd.effect/n0", "id:first", "ours")?]
                            .into_iter()
                            .collect::<Changes>(),
                    )
                    .commit()
                    .publish();
                let (result, a) = env.rounds(order, save.perform(&env)).await;
                result?;
                branch.refresh(&env).await?;
                let next = async {
                    let stack = branch.stack().perform(&env).await?;
                    stack
                        .assert(
                            [text("plain/name", "id:next", "later")?]
                                .into_iter()
                                .collect::<Changes>(),
                        )
                        .perform(&env)
                        .await?;
                    Ok::<_, anyhow::Error>(())
                };
                let (result, b) = env.rounds(order, next).await;
                result?;
                println!(
                    "COLD layers {n} effects {count} {order:?} branch {} stack {}",
                    a.len(),
                    b.len()
                );
            }
        }
    }
    Ok(())
}
