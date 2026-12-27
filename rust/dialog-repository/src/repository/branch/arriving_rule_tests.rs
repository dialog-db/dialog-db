//! What a rule that arrives costs the replica that receives it, in round trips
//! to the remote, however many rules the replica holds. An upgrade moves a rule
//! to another entity, so the commit that runs one looks for the body it had
//! (`transaction/induce/alike.rs`), and that look waits for nothing the commit
//! does not wait for (#1904).
//!
//! None takes more than before there was such a look, counted by these tests at
//! aa740c447, but where the replica still holds effects an earlier release
//! stored: there the look takes one more, once.

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, Instruction, Relation, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::migration::concept_identity_v1;
use dialog_query::rule::canonical::Label;
use dialog_query::rule::statement::{induces_attr, lasting_on_entities};
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use serde_json::{Value as Json, json};

use crate::helpers::{Counting, Order, arrive, connect};
use crate::rules::{on_attr, source_attr};
use crate::{
    Branch, Download, LayerDeclaration, LayerType, RepositoryExt as _, SiteAddress, Transaction,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What the replica holds, and how what arrives reaches it.
#[derive(Debug, Clone, Copy)]
struct Case {
    rules: Rules,
    /// Whether each held rule reads a relation of its own, not the one that
    /// the arriving rule reads.
    apart: bool,
    /// The type of what the arriving rule writes.
    writes: &'static str,
    /// The branch layers of the stack beside the primary.
    layers: usize,
    /// Whether a sync of the stack brings it, or a pull of the branch.
    stacked: bool,
    /// Whether the replica fetches ahead of what it reads.
    ahead: bool,
    /// Whether the handle that receives it is a new one.
    reopened: bool,
    /// Whether the replica installs the rule itself, and nothing arrives.
    installs: bool,
}

/// The rules held, and the one that arrives.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Rules {
    Effects,
    /// Effects held as 0.5 stored them.
    OldEffects,
    Deductions,
}

const CASE: Case = Case {
    rules: Rules::Effects,
    apart: false,
    writes: "text:",
    layers: 0,
    stacked: false,
    ahead: false,
    reopened: false,
    installs: false,
};

/// The relation the arriving rule reads.
const SHARED: &str = "cmd.shared/done";

fn premise(on: &str, kind: &str) -> Json {
    let var = |name: &str| json!({ "?": { "name": name } });
    json!({
        "assert": { "with": { "done": { "the": on, "as": kind } } },
        "where": { "this": var("this"), "done": var("seen") }
    })
}

/// Copies a fact of the relation `on` into `log.effect/n<at>`.
fn effect(at: usize, on: &str, kind: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": format!("log.effect/n{at}"), "as": kind } } },
        "when": [premise(on, kind)]
    }))?)
}

/// Deduces `log.effect/n<at>` from the relation `on`.
fn deduction(at: usize, on: &str) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "seen": { "the": format!("log.effect/n{at}"), "as": "text:" } } },
        "when": [premise(on, "text:")]
    }))?)
}

fn names(facts: impl IntoIterator<Item = (String, String)>) -> Result<Changes> {
    let mut changes = Changes::new();
    for (of, is) in facts {
        let is = Value::String(is);
        changes.associate("plain/name".parse()?, of.parse()?, is, Cardinality::One);
    }
    Ok(changes)
}

fn named(of: &str, is: &str) -> Result<Changes> {
    names([(of.to_string(), is.to_string())])
}

fn triggered(rule: InductiveRule, on: &str) -> Result<InductiveRule> {
    let trigger = Some(on.into());
    Ok(rule.labeled(Label { trigger })?)
}

/// The rows 0.5 stored the effect `at` as: its body, the relation it reads,
/// and its concept under the name it had there. No trigger.
fn old_rows(at: usize, on: &str) -> Result<Vec<Instruction>> {
    let rule = effect(at, on, "text:")?;
    let of: Entity = format!("rule:{at:1>32}").parse()?;
    let concept = concept_identity_v1(rule.conclusion());
    let mut rows: Vec<(Relation, Value)> = vec![
        (source_attr(), Value::Bytes(rule.encode())),
        (induces_attr(), Value::Entity(concept)),
    ];
    let reads = lasting_on_entities(&rule);
    rows.extend(reads.into_iter().map(|on| (on_attr(), Value::Entity(on))));
    let rows = rows.into_iter().map(|(the, is)| {
        let of = of.clone();
        Instruction::Assert(Fact { the, of, is }, Cardinality::Many)
    });
    Ok(rows.collect())
}

type Volatile = Peer<VolatileSpace, Session>;

/// The branch that writes, and the env it writes in.
struct Writer {
    branch: Branch,
    env: Volatile,
}

impl Writer {
    /// Fill the branch with what `case` holds, `count` rules beside 500 facts.
    async fn fill(&self, case: Case, count: usize) -> Result<()> {
        let facts = names((0..500).map(|at| (format!("id:{at}"), format!("{at:0>400}"))))?;
        let mut held = self.branch.transaction().integrate(facts);
        let mut old = Vec::new();
        for at in 0..count {
            let on = match case.apart {
                true => format!("cmd.effect/n{at}"),
                false => SHARED.into(),
            };
            match case.rules {
                Rules::Effects => {
                    held = held.assert(triggered(effect(at, &on, "text:")?, &on)?);
                }
                Rules::Deductions => held = held.assert(deduction(at, &on)?),
                Rules::OldEffects => old.extend(old_rows(at, &on)?),
            }
        }
        for at in 0..case.layers {
            held = held.assert(LayerDeclaration::new(layer(at)?, LayerType::Branch));
        }
        held.commit().publish().perform(&self.env).await?;
        if !old.is_empty() {
            arrive(&self.branch, &self.env, old.into_iter().collect()).await?;
            self.branch.refresh(&self.env).await?;
        }
        if case.layers == 0 {
            return self.push().await;
        }
        self.branch.refresh(&self.env).await?;
        let stack = self.branch.stack().perform(&self.env).await?;
        for at in 0..case.layers {
            let mut noted = Changes::new();
            for fact in 0..50 {
                noted.record_in(
                    layer(at)?,
                    "plain/note".parse()?,
                    format!("id:{at}-{fact}").parse()?,
                    Value::String(format!("{fact:0>400}")),
                    Cardinality::One,
                );
            }
            let commit = stack.transaction().integrate(noted).commit().publish();
            commit.perform(&self.env).await?;
        }
        let sync = stack.sync(Download::MinimalRanges);
        sync.perform(&self.env).await?;
        self.branch.refresh(&self.env).await?;
        Ok(())
    }

    /// Commit the rule `at` that arrives in `case`, and push it.
    async fn send(&self, case: Case, at: usize) -> Result<()> {
        // A sync of the replica's stack pushes too.
        let pull = self.branch.pull(Download::MinimalRanges);
        pull.perform(&self.env).await?;
        let theirs = self.branch.transaction();
        let theirs = theirs.integrate(named("id:theirs", &format!("theirs {at}"))?);
        installing(theirs, case, at)?
            .commit()
            .publish()
            .perform(&self.env)
            .await?;
        self.push().await
    }

    async fn push(&self) -> Result<()> {
        let push = self.branch.push().perform(&self.env).await?;
        push.context("push")?;
        Ok(())
    }
}

/// `transaction`, with the rule `at` that arrives in `case`.
fn installing<'a>(
    transaction: Transaction<&'a Branch>,
    case: Case,
    at: usize,
) -> Result<Transaction<&'a Branch>> {
    Ok(match case.rules {
        Rules::Effects => transaction.assert(triggered(effect(at, SHARED, case.writes)?, SHARED)?),
        // The rule an upgrade moves an old one to has no trigger.
        Rules::OldEffects => transaction.assert(effect(at, SHARED, case.writes)?),
        Rules::Deductions => transaction.assert(deduction(at, SHARED)?),
    })
}

fn layer(at: usize) -> Result<Entity> {
    Ok(format!("memory:aside{at}").parse()?)
}

/// How many round trips the replica of `case` takes for its first commit, and
/// then to receive a rule, and a second and a third: the pull or the sync, and
/// the commit after it.
async fn trips(case: Case, count: usize) -> Result<[usize; 4]> {
    let (session, peer) = test_session_with_peer().await;
    let seed = Seed::new(1904);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("arriving"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("arriving"));
    let site = FileSystem::open(&location).await?;
    let signer = repository.credential().clone();
    let save = repository.did().credential().key("self");
    save.save(dialog_credentials::Credential::Signer(signer))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let writer = Writer {
        branch: upstream,
        env: operator,
    };
    writer.fill(case, count).await?;

    let claim = repository.access().claim(&repository);
    let access = claim.delegate(peer.did()).perform(&writer.env).await?;
    peer.access().save(access).perform(&session).await?;
    let replica = peer.space(unique_name("replica")).open();
    let replica = replica.perform(&session).await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let env = Counting::new(session);
    let env = if case.ahead { env } else { env.on_demand() };
    let pulled = branch.pull(Download::MinimalRanges).perform(&env).await?;
    pulled.context("the replica adopts the head")?;
    let first = branch.transaction().integrate(named("id:first", "ours")?);
    env.reset();
    let first = first.commit().publish().perform(&env);
    let (done, opens) = env.rounds(Order::Together, first).await;
    done?;
    let branch = match case.reopened {
        true => replica.branch("main").open().perform(&env).await?,
        false => branch,
    };
    let stack = branch.stack().perform(&env).await?;

    let mut trips = [opens.len(), 0, 0, 0];
    for (at, trips) in trips[1..].iter_mut().enumerate() {
        let ours = named("id:second", &format!("ours {at}"))?;
        if case.installs {
            let install = installing(branch.transaction().integrate(ours), case, 50_000 + at)?;
            env.reset();
            let install = install.commit().publish().perform(&env);
            let (done, commits) = env.rounds(Order::Together, install).await;
            done?;
            *trips = commits.len();
            continue;
        }
        writer.send(case, 50_000 + at).await?;
        env.reset();
        let (receives, commits) = match case.stacked {
            true => {
                let sync = stack.sync(Download::MinimalRanges).perform(&env);
                let (done, receives) = env.rounds(Order::Together, sync).await;
                done?;
                let commit = stack.transaction().integrate(ours).commit().publish();
                let (done, commits) = env.rounds(Order::Together, commit.perform(&env)).await;
                done?;
                (receives, commits)
            }
            false => {
                let pull = branch.pull(Download::MinimalRanges).perform(&env);
                let (done, receives) = env.rounds(Order::Together, pull).await;
                done?;
                let commit = branch.transaction().integrate(ours).commit().publish();
                let (done, commits) = env.rounds(Order::Together, commit.perform(&env)).await;
                done?;
                (receives, commits)
            }
        };
        *trips = receives.len() + commits.len();
    }
    Ok(trips)
}

/// Asserts that of three rules that arrive one after another, none takes more
/// trips than `allowed` says of it, for 1, 300 and 3,000 held. Nor does the
/// commit before them take more than it did without a look.
///
/// What is allowed is what a version that read every body at the first arrival
/// took, or less. With 300 effects on one relation the third takes one more
/// than there, as that read held what it needs: 3, 2, 2 trips, and 5, 2, 1.
async fn assert_trips(case: Case, allowed: [[usize; 3]; 3]) -> Result<()> {
    for ((count, allowed), at) in [1, 300, 3_000].into_iter().zip(allowed).zip(0..) {
        let [opens, taken @ ..] = trips(case, count).await?;
        let many = case.apart || case.rules == Rules::Deductions;
        let opened = [4, 6 + usize::from(many), 7][at];
        assert!(opens <= opened, "{case:?}, {count} held: {opens} to open");
        assert!(
            taken
                .iter()
                .zip(&allowed)
                .all(|(taken, allowed)| taken <= allowed),
            "{case:?}, {count} held: three rules in {taken:?} trips where {allowed:?} are allowed",
        );
    }
    Ok(())
}

/// The ways a rule arrives at a replica of one layer.
fn ways(case: Case) -> impl Iterator<Item = Case> {
    let ways = [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (true, false, true),
        (true, true, false),
    ];
    ways.into_iter()
        .map(move |(stacked, ahead, reopened)| Case {
            stacked,
            ahead,
            reopened,
            ..case
        })
}

/// An effect that arrives at a replica of this release.
#[dialog_common::test]
async fn it_receives_an_effect_in_no_more_round_trips_than_without_a_look() -> Result<()> {
    for case in ways(CASE) {
        assert_trips(case, [[2, 1, 1], [3, 2, 2], [3, 3, 3]]).await?;
    }
    for case in ways(Case {
        apart: true,
        ..CASE
    }) {
        assert_trips(case, [[2, 1, 1], [5, 2, 2], [4, 3, 2]]).await?;
    }
    Ok(())
}

/// A deductive rule that arrives. What it was before is asked for beside the
/// read that says it came.
#[dialog_common::test]
async fn it_receives_a_deductive_rule_in_no_more_round_trips_than_without_a_look() -> Result<()> {
    for case in ways(Case {
        rules: Rules::Deductions,
        ..CASE
    }) {
        assert_trips(case, [[2, 1, 1], [3, 2, 2], [3, 3, 3]]).await?;
    }
    Ok(())
}

/// An effect that arrives where those of an earlier release are held, on the
/// relation they read: one round trip more, once, whatever it writes. The
/// second to arrive takes none more.
#[dialog_common::test]
async fn it_looks_for_an_old_effect_in_one_round_trip_once() -> Result<()> {
    for writes in ["text:", "entity:"] {
        for case in ways(Case {
            rules: Rules::OldEffects,
            writes,
            ..CASE
        }) {
            assert_trips(case, [[2, 1, 1], [3, 1, 1], [4, 1, 1]]).await?;
        }
    }
    Ok(())
}

/// Where the old effects read other relations than the one that arrives, there
/// is no look, neither for the first nor for the second, which has the first
/// beside it: that one is held, and is in the form of this release.
#[dialog_common::test]
async fn it_looks_for_no_old_effect_where_none_reads_the_same_relation() -> Result<()> {
    for case in ways(Case {
        rules: Rules::OldEffects,
        apart: true,
        ..CASE
    }) {
        assert_trips(case, [[2, 1, 1], [2, 1, 1], [2, 2, 1]]).await?;
    }
    Ok(())
}

/// The same through a sync of a stack of three layers beside the primary.
#[dialog_common::test]
async fn it_receives_a_rule_through_a_stack_of_layers_in_no_more_round_trips() -> Result<()> {
    let stacked = Case {
        layers: 3,
        stacked: true,
        ..CASE
    };
    let ahead = Case {
        ahead: true,
        ..stacked
    };
    for case in [stacked, ahead] {
        assert_trips(case, [[3, 1, 1], [4, 1, 1], [4, 2, 2]]).await?;
    }
    let apart = Case {
        apart: true,
        ..ahead
    };
    assert_trips(apart, [[3, 1, 1], [5, 2, 2], [4, 2, 2]]).await?;
    let old = Case {
        rules: Rules::OldEffects,
        writes: "entity:",
        ..stacked
    };
    assert_trips(old, [[3, 1, 1], [4, 1, 1], [4, 1, 1]]).await
}

/// Rules the application installs itself, a commit each, on a branch that holds
/// what the others do. Where effects of an earlier release are held on the
/// relation they read, a round trip of the first is the look for one.
#[dialog_common::test]
async fn it_installs_a_rule_in_no_more_round_trips_than_without_a_look() -> Result<()> {
    let none = [0, 0, 0];
    for (rules, apart, allowed) in [
        (Rules::Effects, false, [none, [1, 0, 0], [1, 1, 1]]),
        (Rules::Effects, true, [none, [2, 1, 1], [2, 1, 1]]),
        (Rules::Deductions, false, [none, [2, 0, 1], [3, 1, 1]]),
        (Rules::Deductions, true, [none, [3, 1, 1], [3, 1, 1]]),
        (Rules::OldEffects, false, [none, [1, 0, 0], [2, 0, 0]]),
        (Rules::OldEffects, true, [none, none, none]),
    ] {
        for ahead in [false, true] {
            let case = Case {
                rules,
                apart,
                ahead,
                installs: true,
                ..CASE
            };
            assert_trips(case, allowed).await?;
        }
    }
    Ok(())
}
