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
use dialog_query::rule::canonical::Label;
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use futures_util::StreamExt as _;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Order, connect, test_repo};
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

/// Scratch: trips and blocks of a live relation's polls after a pull.
#[dialog_common::test]
async fn zs_live() -> Result<()> {
    use dialog_query::query::Output as _;
    use dialog_query::types::Any;
    use dialog_query::{AttributeQuery, Entity, Relation, Term};
    let var = |name: &str| json!({ "?": { "name": name } });
    let one = |the: &str| json!({ "with": { "value": { "the": the, "cardinality": "one" } } });
    let read = |the: &str, this: &str, value: &str| json!({ "assert": one(the), "where": { "this": var(this), "value": var(value) } });
    let same: DeductiveRule = serde_json::from_value(json!({ "deduce": one("row/same"), "when": [read("row/title", "this", "value")] }))?;
    let joined: DeductiveRule = serde_json::from_value(json!({ "deduce": one("row/label"), "when": [read("row/link", "this", "to"), read("row/title", "to", "value")] }))?;
    let link = |of: &str, to: &str| -> Result<Instruction> {
        Ok(Instruction::Assert(Fact { the: "row/link".parse()?, of: of.parse()?, is: Value::Entity(to.parse()?) }, Cardinality::One))
    };
    for rules in [0usize, 300] {
        for the in ["row/title", "row/same", "row/label", "row/none"] {
            for pinned in [false, true] {
                for (start, shape) in (0..5).flat_map(|start| ["plain", "worth", "memory", "anylayer"].map(|shape| (start, shape))) {
                    let order = Order::Together;
                    let seed = Seed::new(2599);
                    let _entropy: entropy::Seeded = seed.entropy();
                    let (operator, profile) = seed.session_with_peer().await;
                    let repository = profile.space(seed.name("live")).create().with_credential(seed.signer("space").await?).perform(&operator).await?;
                    let location = Location::new(Directory::Temp, unique_name("live"));
                    let site = FileSystem::open(&location).await?;
                    repository.did().credential().key("self").save(dialog_credentials::Credential::Signer(repository.credential().clone())).perform(&site).await?;
                    let address = SiteAddress::Fs(FsAddress::new(location));
                    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
                    let upstream = repository.branch("main").open().perform(&operator).await?;
                    let served = remote.branch("main").open().perform(&operator).await?;
                    upstream.set_upstream(served).perform(&operator).await?;
                    let mut facts = Vec::new();
                    for at in 0..400 {
                        facts.push(text("plain/name", &format!("id:{at}"), &format!("{at:0>400}"))?);
                        facts.push(text("row/title", &format!("doc:t{at:03}"), &format!("title {at}"))?);
                        facts.push(link(&format!("doc:l{at:03}"), &format!("doc:t{:03}", at % 40))?);
                    }
                    let mut held = upstream.transaction().integrate(facts.into_iter().collect::<Changes>()).assert(same.clone()).assert(joined.clone());
                    for at in 0..rules {
                        held = held.assert(effect(at, &format!("cmd.effect/n{at}"))?);
                    }
                    held.commit().publish().perform(&operator).await?;
                    upstream.push().perform(&operator).await?.context("push")?;
                    let (session, peer) = test_session_with_peer().await;
                    peer.access().save(repository.access().claim(&repository).delegate(peer.did()).perform(&operator).await?).perform(&session).await?;
                    let replica = peer.space(unique_name("replica")).open().perform(&session).await?;
                    let origin = connect("origin", address, repository.did(), &session).await?;
                    let branch = replica.branch("main").open().perform(&session).await?;
                    let tracked = origin.branch("main").open().perform(&session).await?;
                    branch.set_upstream(tracked).perform(&session).await?;
                    let env = Counting::new(session);
                    branch.pull(Download::MinimalRanges).perform(&env).await?;
                    let of: Term<Entity> = if pinned {
                        Term::Constant(Value::Entity(if the == "row/label" { "doc:l001" } else { "doc:t001" }.parse()?))
                    } else {
                        Term::var("this")
                    };
                    let query = AttributeQuery::new(Term::from(the.parse::<Relation>()?), of, Term::<Any>::var("value"), Term::blank(), Some(dialog_query::Cardinality::One));
                    let query = match shape {
                        "worth" => AttributeQuery::new(Term::from(the.parse::<Relation>()?), query.of().clone(), Term::Constant(Value::String("moved".into())), Term::blank(), Some(dialog_query::Cardinality::One)),
                        "memory" => query.with_layer(Term::Constant(Value::Entity("memory:".parse()?))),
                        "anylayer" => query.with_layer(Term::var("layer")),
                        _ => query,
                    };
                    let mut live = branch.subscribe(query.clone());
                    let mut line = Vec::new();
                    let (first, trips) = env.rounds(order, live.poll(&env)).await;
                    let mut kept: Vec<_> = first?.map(|delta| delta.asserted).unwrap_or_default();
                    line.push(format!("first {}", trips.len()));
                    for step in (0..5).map(|step| (step + start) % 5) {
                        let mut changed = Vec::new();
                        match step {
                            0 => changed.push(text("row/title", "doc:t001", "moved")?),
                            1 => for at in 0..20 { changed.push(text("row/title", &format!("doc:t{at:03}"), "all")?) },
                            2 => changed.push(text("plain/name", "id:1", "aside")?),
                            3 => changed.push(link("doc:l001", "doc:t030")?),
                            _ => {}
                        }
                        let mut change = upstream.transaction().integrate(changed.into_iter().collect::<Changes>());
                        if step == 4 { change = change.assert(effect(900, "cmd.effect/late")?).integrate([text("row/title", "doc:t030", "late")?].into_iter().collect::<Changes>()); }
                        change.commit().publish().perform(&operator).await?;
                        upstream.push().perform(&operator).await?.context("push")?;
                        branch.pull(Download::MinimalRanges).perform(&env).await?;
                        env.reset();
                        let (delta, trips) = env.rounds(order, live.poll(&env)).await;
                        let (fetched, _) = env.fetched_blocks();
                        let read = env.block_reads();
                        let mut moved = (0, 0);
                        if let Some(delta) = delta? {
                            moved = (delta.asserted.len(), delta.retracted.len());
                            for gone in &delta.retracted {
                                if let Some(at) = kept.iter().position(|row| row == gone) { kept.remove(at); }
                            }
                            kept.extend(delta.asserted);
                        }
                        let says = |rows: &[dialog_query::Claim]| {
                            let mut rows: Vec<_> = rows.iter().map(|row| format!("{} {:?}", row.of(), row.is())).collect();
                            rows.sort();
                            rows
                        };
                        let anew = branch.select(query.clone()).perform(&env).try_vec().await?;
                        let right = says(&kept) == says(&anew);
                        line.push(format!("{step}: {} trips {fetched} blocks {read} reads {moved:?} {}", trips.len(), if right { "right" } else { "STALE" }));
                    }
                    println!("ZL {rules} rules {the} pinned={pinned} {shape} from {start} | {}", line.join(" | "));
                }
            }
        }
    }
    Ok(())
}

/// Scratch: trips and blocks of a live relation's polls after a pull.
#[dialog_common::test]
async fn zs_select() -> Result<()> {
    use dialog_query::query::Output as _;
    use dialog_query::types::Any;
    use dialog_query::{AttributeQuery, Entity, Relation, Term};
    let var = |name: &str| json!({ "?": { "name": name } });
    let one = |the: &str| json!({ "with": { "value": { "the": the, "cardinality": "one" } } });
    let read = |the: &str, this: &str, value: &str| json!({ "assert": one(the), "where": { "this": var(this), "value": var(value) } });
    let same: DeductiveRule = serde_json::from_value(json!({ "deduce": one("row/same"), "when": [read("row/title", "this", "value")] }))?;
    let joined: DeductiveRule = serde_json::from_value(json!({ "deduce": one("row/label"), "when": [read("row/link", "this", "to"), read("row/title", "to", "value")] }))?;
    let link = |of: &str, to: &str| -> Result<Instruction> {
        Ok(Instruction::Assert(Fact { the: "row/link".parse()?, of: of.parse()?, is: Value::Entity(to.parse()?) }, Cardinality::One))
    };
    for rules in [0usize, 300] {
        for the in ["row/label"] {
            for pinned in [false] {
                for (start, shape) in (0..5).flat_map(|start| ["plain", "worth"].map(|shape| (start, shape))) {
                    let order = Order::Together;
                    let seed = Seed::new(2599);
                    let _entropy: entropy::Seeded = seed.entropy();
                    let (operator, profile) = seed.session_with_peer().await;
                    let repository = profile.space(seed.name("live")).create().with_credential(seed.signer("space").await?).perform(&operator).await?;
                    let location = Location::new(Directory::Temp, unique_name("live"));
                    let site = FileSystem::open(&location).await?;
                    repository.did().credential().key("self").save(dialog_credentials::Credential::Signer(repository.credential().clone())).perform(&site).await?;
                    let address = SiteAddress::Fs(FsAddress::new(location));
                    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
                    let upstream = repository.branch("main").open().perform(&operator).await?;
                    let served = remote.branch("main").open().perform(&operator).await?;
                    upstream.set_upstream(served).perform(&operator).await?;
                    let mut facts = Vec::new();
                    for at in 0..400 {
                        facts.push(text("plain/name", &format!("id:{at}"), &format!("{at:0>400}"))?);
                        facts.push(text("row/title", &format!("doc:t{at:03}"), &format!("title {at}"))?);
                        facts.push(link(&format!("doc:l{at:03}"), &format!("doc:t{:03}", at % 40))?);
                    }
                    let mut held = upstream.transaction().integrate(facts.into_iter().collect::<Changes>()).assert(same.clone()).assert(joined.clone());
                    for at in 0..rules {
                        held = held.assert(effect(at, &format!("cmd.effect/n{at}"))?);
                    }
                    held.commit().publish().perform(&operator).await?;
                    upstream.push().perform(&operator).await?.context("push")?;
                    let (session, peer) = test_session_with_peer().await;
                    peer.access().save(repository.access().claim(&repository).delegate(peer.did()).perform(&operator).await?).perform(&session).await?;
                    let replica = peer.space(unique_name("replica")).open().perform(&session).await?;
                    let origin = connect("origin", address, repository.did(), &session).await?;
                    let branch = replica.branch("main").open().perform(&session).await?;
                    let tracked = origin.branch("main").open().perform(&session).await?;
                    branch.set_upstream(tracked).perform(&session).await?;
                    let env = Counting::new(session);
                    branch.pull(Download::MinimalRanges).perform(&env).await?;
                    let of: Term<Entity> = if pinned {
                        Term::Constant(Value::Entity(if the == "row/label" { "doc:l001" } else { "doc:t001" }.parse()?))
                    } else {
                        Term::var("this")
                    };
                    let query = AttributeQuery::new(Term::from(the.parse::<Relation>()?), of, Term::<Any>::var("value"), Term::blank(), Some(dialog_query::Cardinality::One));
                    let query = match shape {
                        "worth" => AttributeQuery::new(Term::from(the.parse::<Relation>()?), query.of().clone(), Term::Constant(Value::String("moved".into())), Term::blank(), Some(dialog_query::Cardinality::One)),
                        "memory" => query.with_layer(Term::Constant(Value::Entity("memory:".parse()?))),
                        "anylayer" => query.with_layer(Term::var("layer")),
                        _ => query,
                    };
                    let names: &[&str] = if shape == "worth" { &["this"] } else { &["this", "value"] };
                    let query = dialog_query::query::PremiseQuery::new(vec![query.into()], names.iter().copied())?.this("this")?;
                    let mut live = branch.subscribe(query.clone());
                    let mut line = Vec::new();
                    let (first, trips) = env.rounds(order, live.poll(&env)).await;
                    let mut kept: Vec<_> = first?.map(|delta| delta.asserted).unwrap_or_default();
                    line.push(format!("first {}", trips.len()));
                    for step in (0..5).map(|step| (step + start) % 5) {
                        let mut changed = Vec::new();
                        match step {
                            0 => changed.push(text("row/title", "doc:t001", "moved")?),
                            1 => for at in 0..20 { changed.push(text("row/title", &format!("doc:t{at:03}"), "all")?) },
                            2 => changed.push(text("plain/name", "id:1", "aside")?),
                            3 => changed.push(link("doc:l001", "doc:t030")?),
                            _ => {}
                        }
                        let mut change = upstream.transaction().integrate(changed.into_iter().collect::<Changes>());
                        if step == 4 { change = change.assert(effect(900, "cmd.effect/late")?).integrate([text("row/title", "doc:t030", "late")?].into_iter().collect::<Changes>()); }
                        change.commit().publish().perform(&operator).await?;
                        upstream.push().perform(&operator).await?.context("push")?;
                        branch.pull(Download::MinimalRanges).perform(&env).await?;
                        env.reset();
                        let (delta, trips) = env.rounds(order, live.poll(&env)).await;
                        let (fetched, _) = env.fetched_blocks();
                        let read = env.block_reads();
                        let mut moved = (0, 0);
                        if let Some(delta) = delta? {
                            moved = (delta.asserted.len(), delta.retracted.len());
                            for gone in &delta.retracted {
                                if let Some(at) = kept.iter().position(|row| row == gone) { kept.remove(at); }
                            }
                            kept.extend(delta.asserted);
                        }
                        let says = |rows: &[dialog_query::query::PremiseRow]| {
                            let mut rows: Vec<_> = rows.iter().map(|row| format!("{:?} {:?}", dialog_query::Conclusion::this(row), row.get("value"))).collect();
                            rows.sort();
                            rows
                        };
                        let anew = branch.select(query.clone()).perform(&env).try_vec().await?;
                        let right = says(&kept) == says(&anew);
                        line.push(format!("{step}: {} trips {fetched} blocks {read} reads {moved:?} {}", trips.len(), if right { "right" } else { "STALE" }));
                    }
                    println!("ZQ {rules} rules {the} pinned={pinned} {shape} from {start} | {}", line.join(" | "));
                }
            }
        }
    }
    Ok(())
}
