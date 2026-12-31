//! A commit pays nothing for the effects its branch holds and nobody
//! triggers: with a thousand held it reads the blocks it reads with three
//! hundred, a block more than with none as the tree is deeper, and fetches none.
//!
//! The first commit after a pull is the exception: it learns what the
//! branch's rules watch by a scan that grows with them (#1489), so what
//! that commit costs is not asserted here. A pull or a sync after it brings
//! an effect at a cost that doesn't grow with those held.

use std::future::Future;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Selector, Value};
use dialog_credentials::SignerCredential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::canonical::Label;
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use futures_util::StreamExt as _;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Order, connect, test_repo};
use crate::{Branch, Download, Repository, RepositoryExt as _, SiteAddress};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The effects a branch holds before the commits measured.
#[derive(Debug, Clone, Copy)]
enum Holds {
    /// This many, all on one trigger.
    OneTrigger(usize),
    /// This many, each on a trigger of its own.
    OwnTriggers(usize),
    /// One that reads `plain/name` and is written with no trigger, or with
    /// that one.
    Reads(Option<&'static str>, Copied),
}

/// What the rule of [`Holds::Reads`] copies.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Copied {
    /// The facts of `plain/name`.
    Stored,
    /// Those of an entity `plain/gone` says nothing of.
    Unhidden,
    /// `plain/alias`, which a deductive rule concludes from `plain/name`.
    Deduced,
}

impl Copied {
    const ALL: [Self; 3] = [Self::Stored, Self::Unhidden, Self::Deduced];

    fn relation(self) -> &'static str {
        match self {
            Self::Stored | Self::Unhidden => "plain/name",
            Self::Deduced => "plain/alias",
        }
    }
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

/// The rule that copies what `copied` says into `log.effect/name` where that says
/// nothing.
fn copies(trigger: Option<&str>, copied: Copied) -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let absent = |the: &str| {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "one" },
            "where": { "of": var("this"), "is": { "?": {} }, "in": "memory:" }
        })
    };
    let mut unless = vec![absent("log.effect/name")];
    if copied == Copied::Unhidden {
        unless.push(absent("plain/gone"));
    }
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "name": { "the": "log.effect/name", "as": "text:" } } },
        "when": [{
            "assert": { "the": { "symbol:": copied.relation() }, "cardinality": "one" },
            "where": { "of": var("this"), "is": var("name"), "in": "memory:" }
        }],
        "unless": unless
    }))?;
    Ok(rule.labeled(Label {
        trigger: trigger.map(Into::into),
    })?)
}

/// The deductive rule that concludes `plain/alias` from `plain/name`.
fn alias() -> Result<DeductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let named = |the: &str| json!({ "with": { "name": { "the": the, "as": "text:" } } });
    Ok(serde_json::from_value(json!({
        "deduce": named("plain/alias"),
        "when": [{
            "assert": named("plain/name"),
            "where": { "this": var("this"), "name": var("name") }
        }]
    }))?)
}

/// A branch of `holds` on a replica that held none of its tree when it
/// pulled it, and the env the pull was counted in.
async fn cold<S: PeerSpace>(
    holds: Holds,
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<(Branch, Counting<Peer<S, Session>>)> {
    let seed = Seed::new(1313);
    let _entropy: entropy::Seeded = seed.entropy();
    let origin = Origin::of(holds, &seed).await?;
    let (branch, session) = origin.replica(peers).await?;
    let env = Counting::new(session);
    first_pull(&branch, &env).await?;
    Ok((branch, env))
}

/// The pull that gives a replica its first head.
async fn first_pull<S: PeerSpace>(branch: &Branch, env: &Counting<Peer<S, Session>>) -> Result<()> {
    branch
        .pull(Download::MinimalRanges)
        .perform(env)
        .await?
        .context("the replica adopts the head")?;
    Ok(())
}

/// A branch pushed to a remote, for replicas to pull.
struct Origin {
    branch: Branch,
    repository: Repository<SignerCredential>,
    operator: Peer<VolatileSpace, Session>,
    address: SiteAddress,
}

impl Origin {
    /// One whose branch holds what `holds` says.
    async fn of(holds: Holds, seed: &Seed) -> Result<Self> {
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
            Holds::Reads(..) => (0, |_| String::new()),
        };
        for at in 0..count {
            held = held.assert(effect(at, &trigger(at))?);
        }
        if let Holds::Reads(trigger, copied) = holds {
            held = held.assert(copies(trigger, copied)?);
            if copied == Copied::Deduced {
                held = held.assert(alias()?);
            }
        }
        held.commit().publish().perform(&operator).await?;
        upstream.push().perform(&operator).await?.context("push")?;
        Ok(Self {
            branch: upstream,
            repository,
            operator,
            address,
        })
    }

    /// The branch on a replica of `peer` that has pulled nothing yet.
    async fn replica<S: PeerSpace>(
        &self,
        (session, peer): (Peer<S, Session>, Peer<S>),
    ) -> Result<(Branch, Peer<S, Session>)> {
        let Self {
            repository,
            operator,
            address,
            ..
        } = self;
        peer.access()
            .save(
                repository
                    .access()
                    .claim(repository)
                    .delegate(peer.did())
                    .perform(operator)
                    .await?,
            )
            .perform(&session)
            .await?;
        let replica = peer
            .space(unique_name("replica"))
            .open()
            .perform(&session)
            .await?;
        let origin = connect("origin", address.clone(), repository.did(), &session).await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = origin.branch("main").open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        Ok((branch, session))
    }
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
    let count = match holds {
        Holds::OneTrigger(count) | Holds::OwnTriggers(count) => count,
        Holds::Reads(..) => 0,
    };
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
    // An effect is a few rows of the tree a commit reads its way into, and a
    // larger tree is deeper.
    for holds in [Holds::OneTrigger, Holds::OwnTriggers] {
        let some = reads_of_commits(holds(300), peers().await?).await?;
        let many = reads_of_commits(holds(1_000), peers().await?).await?;
        assert_eq!(
            many,
            some,
            "{:?}: blocks read and fetched by each commit, as with 300",
            holds(1_000)
        );
        assert!(
            many.iter()
                .zip(&none)
                .all(|(it, bare)| it.0 <= bare.0 + 1 && it.1 == 0),
            "{:?}: {many:?}, a block more than with none: {none:?}",
            holds(1_000)
        );
    }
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

/// Saving an effect the branch holds already waits for no more round trips to
/// the remote than any commit does there, however many effects share its
/// trigger: the look at whether it is held reads the effect's own rows, where
/// the commit writes them. Saving a new one waits for one more: it fires over
/// what stands, and only its own rows say that it is new. To read what it
/// fires over before that is known would fetch it for nothing each time an
/// effect is saved again.
///
/// The round trips themselves are bounded too: of a fact, of an effect saved
/// again, and of a new one.
#[dialog_common::test]
async fn it_saves_an_effect_in_no_more_round_trips_than_a_fact() -> Result<()> {
    for (holds, [plain, again, new]) in [
        (Holds::OneTrigger(3), [2, 2, 3]),
        (Holds::OneTrigger(300), [3, 3, 4]),
        (Holds::OwnTriggers(300), [3, 3, 4]),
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
            assert!(
                fact <= plain,
                "{holds:?}, {order:?}: a fact in {fact} round trips"
            );
            for (case, at, more, most) in [("again", 0, 0, again), ("new", 9_999, 1, new)] {
                let effect = trips(Some(at)).await?;
                assert!(
                    effect <= fact + more && effect <= most,
                    "{holds:?}, {order:?}: saved {case} in {effect} round trips, a fact in {fact}"
                );
            }
        }
    }
    Ok(())
}

/// A rule that reads a relation and has no trigger asks what held before a
/// commit of what the commit read already: it waits for no more round trips
/// than one written with that relation for its trigger, which asks nothing.
#[dialog_common::test]
async fn it_asks_what_held_before_in_no_more_round_trips() -> Result<()> {
    for (order, copied) in Order::ALL
        .into_iter()
        .flat_map(|order| Copied::ALL.map(|copied| (order, copied)))
    {
        let trips = async |trigger| -> Result<Vec<(usize, usize)>> {
            let holds = Holds::Reads(trigger, copied);
            let (branch, env) = cold(holds, test_session_with_peer().await).await?;
            let hidden = text("plain/gone", "id:late", "yes")?;
            let Instruction::Assert(fact, _) = hidden.clone() else {
                unreachable!("it is asserted")
            };
            let mut trips = Vec::new();
            for written in [
                text("plain/name", "id:first", "one")?,
                text("plain/name", "id:7", "two")?,
                hidden,
                text("plain/name", "id:late", "three")?,
                Instruction::Retract(fact),
            ] {
                let commit = branch
                    .transaction()
                    .integrate([written].into_iter().collect::<Changes>())
                    .commit()
                    .publish();
                env.reset();
                let (done, rounds) = env.rounds(order, commit.perform(&env)).await;
                done?;
                trips.push((rounds.len(), rounds.iter().sum()));
            }
            Ok(trips)
        };
        let with = trips(Some(copied.relation())).await?;
        let without = trips(None).await?;
        let more = without
            .iter()
            .zip(&with)
            .any(|(without, with)| without.0 > with.0 || without.1 > with.1);
        assert!(
            !more,
            "{order:?}, {copied:?}: round trips and blocks of each commit, {without:?} without a \
             trigger and {with:?} with one"
        );
    }
    Ok(())
}

/// An effect that arrives by a pull or a sync costs what it costs whatever
/// the branch holds beside it: the pull and the commit after it wait for the
/// same round trips with 3,000 effects held as with 1,000, four at most, and
/// fetch no more than 16 blocks. Neither reads the effects held (#1904),
/// which was a round trip of 23 blocks at 3,000.
///
/// The replica fetches nothing ahead, so each block it asks for is one it
/// reads. How many those are goes by the shape of the tree and not by what is
/// held: 7 to 14 over four seeds, from 1,000 effects to 9,000. A branch of 300
/// is less deep, and can take a round trip fewer.
#[dialog_common::test]
async fn it_takes_in_an_effect_at_a_cost_that_does_not_grow_with_those_held() -> Result<()> {
    let few = arrival(1_000).await?;
    let many = arrival(3_000).await?;
    for ((way, few), (_, many)) in few.iter().zip(&many) {
        assert!(
            many.len() == few.len() && many.len() <= 4,
            "{way}: the blocks of each round trip, {many:?} at 3,000 effects and {few:?} at 1,000"
        );
        for (held, trips) in [(1_000, few), (3_000, many)] {
            let blocks: usize = trips.iter().sum();
            assert!(
                blocks <= 16,
                "{way}: {blocks} blocks at {held} effects, by round trip {trips:?}"
            );
        }
    }
    Ok(())
}

/// The round trips, by the blocks of each, in which a cold replica takes in
/// one effect over `held` others, each on a trigger of its own, and commits a
/// fact: by a pull of the branch, and by a sync of its stack.
async fn arrival(held: usize) -> Result<[(&'static str, Vec<usize>); 2]> {
    const COMES: usize = 50_000;
    let seed = Seed::new(1904);
    let _entropy: entropy::Seeded = seed.entropy();
    let origin = Origin::of(Holds::OwnTriggers(held), &seed).await?;
    let fact = |the: &str, of: &str| -> Result<Changes> {
        Ok([text(the, of, "ours")?].into_iter().collect())
    };

    let mut replicas = Vec::new();
    for peers in [1905, 1906] {
        let peers = Seed::new(peers).session_with_peer().await;
        let (branch, session) = origin.replica(peers).await?;
        let env = Counting::new(session).on_demand().await;
        first_pull(&branch, &env).await?;
        branch
            .transaction()
            .integrate(fact("plain/name", "id:first")?)
            .commit()
            .publish()
            .perform(&env)
            .await?;
        replicas.push((branch, env));
    }
    let comes = origin.branch.transaction();
    let comes = comes.assert(effect(COMES, "cmd.effect/n0")?);
    comes.commit().publish().perform(&origin.operator).await?;
    origin.branch.push().perform(&origin.operator).await?;

    let [(pulls, pulling), (syncs, syncing)] = &replicas[..] else {
        unreachable!("two replicas were made")
    };
    pulling.reset();
    let pull = pulls.pull(Download::MinimalRanges).perform(pulling);
    let (done, mut pulled) = pulling.rounds(Order::Together, pull).await;
    done?;
    let next = pulls
        .transaction()
        .integrate(fact("plain/name", "id:second")?)
        .commit()
        .publish()
        .perform(pulling);
    let (done, next) = pulling.rounds(Order::Together, next).await;
    done?;
    pulled.extend(next);

    let stack = syncs.stack().perform(syncing).await?;
    syncing.reset();
    let sync = stack.sync(Download::MinimalRanges).perform(syncing);
    let (done, mut synced) = syncing.rounds(Order::Together, sync).await;
    done?;
    let next = stack.transaction();
    let next = next.integrate(fact("plain/name", "id:second")?);
    let next = next.commit().publish().perform(syncing);
    let (done, next) = syncing.rounds(Order::Together, next).await;
    done?;
    synced.extend(next);

    // The effect came: its trigger fires it on both.
    for (branch, env) in &replicas {
        branch.refresh(env).await?;
        branch
            .transaction()
            .integrate(fact("cmd.effect/n0", "id:fired")?)
            .commit()
            .publish()
            .perform(env)
            .await?;
        let wrote = Selector::new().the(format!("log.effect/n{COMES}").parse()?);
        let wrote = branch.claims().select(wrote).to_owned().perform(env);
        let wrote = wrote.await?.collect::<Vec<_>>().await;
        assert_eq!(wrote.len(), 1, "{held} held: the effect that came fires");
    }
    Ok([("a pull", pulled), ("a sync", synced)])
}

/// A rule with no trigger that reads two facts writes for the one that
/// changed, also where the commit says the other again.
#[dialog_common::test]
async fn it_follows_a_fact_written_beside_one_said_again() -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, is: &str, kind: &str| {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "one" },
            "where": { "of": var("this"), "is": { "?": { "name": is, "type": { "type": { kind: {} } } } }, "in": "memory:" }
        })
    };
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "name": { "the": "log.effect/name", "as": "text:" } } },
        "when": [read("plain/name", "name", "text"), read("plain/count", "count", "int")]
    }))?;
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    let branch = repository.branch("main").open().perform(&session).await?;
    branch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(&session)
        .await?;
    for name in ["Milk", "Oat milk", "Skimmed milk"] {
        let item = [
            text("plain/name", "item:milk", name)?,
            Instruction::Assert(
                Fact {
                    the: "plain/count".parse()?,
                    of: "item:milk".parse()?,
                    is: Value::SignedInt(1),
                },
                Cardinality::One,
            ),
        ];
        branch
            .transaction()
            .integrate(item.into_iter().collect::<Changes>())
            .commit()
            .publish()
            .perform(&session)
            .await?;
        let said = Selector::new().the("log.effect/name".parse()?);
        let said: Vec<_> = branch
            .claims()
            .select(said)
            .perform(&session)
            .await?
            .collect::<Vec<_>>()
            .await;
        let said: Vec<_> = said
            .into_iter()
            .map(|fact| Ok(fact?.value()?))
            .collect::<Result<_>>()?;
        assert_eq!(said, [Value::String(name.into())]);
    }
    Ok(())
}
