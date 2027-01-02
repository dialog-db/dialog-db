//! How many round trips a cold replica waits for to read what `(max ?v)`
//! picks beside another read of the same entities (#1814): no more than one
//! beyond the same select of every value. The picks were looked up a group of
//! entities at a time, each group after the one before it.
//!
//! And what it waits for to read an optional field beside what a rule computes:
//! the field was looked up one row after another. And for a field that few
//! entities have, beside a rule that reads them all.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. `picked_beside.rs` holds what is
//! picked on both.
#![cfg(not(target_arch = "wasm32"))]
// Seeds with the one-shot commit.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, FetchBudget, Speculation, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::{Analyzer, answer, compiler::check, stage};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{Download, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

/// How many of them hold `app.p/few`, far apart.
const FEW: usize = 4;

/// Enough entities for several groups of lookups, each of blocks of its own.
const ENTITIES: usize = 1_500;

const CLAIMS: &str = "
(concept :p/n :the app.p/n :as natural)
(concept :p/m :the app.p/m :as natural)
(concept :p/sum :the app.p/sum :as natural)
(concept :p/both :the app.p/both :as natural)
(concept :p/filled :the app.p/filled :as natural)
(concept :p/few :the app.p/few :as natural)
(concept :p/below :the app.p/below :as natural)
(rule (deduce (?c :p/below* ?x)) (?c :p/both* ?x) (?c :p/m ?y) (?x < ?y))
(concept :p/next :the app.p/next :as entity)
(concept :p/over :the app.p/over :as natural)
(rule (deduce (?c :p/over* ?x)) (?c :p/next ?d) (?d :p/n ?x))
(concept :p/some :the app.p/some :as natural)
(concept :p/beyond :the app.p/beyond :as natural)
(rule (deduce (?c :p/beyond* ?x)) (?c :p/next ?d) (?d :p/some ?x))
(concept :p/rest :the app.p/rest :as natural)
(rule (deduce (?c :p/rest* ?x)) (?c :p/sum ?x) (unless (?c :p/few _)))
(rule (deduce (?c :p/sum* ?z)) (?c :p/n ?x) (?c :p/m ?y) ({:of ?x :with ?y} math-sum ?z))
(rule (deduce (?c :p/both* ?x)) (?c :p/n ?x) (?c :p/m ?y))
(rule (deduce (?c :p/filled* ?z)) (?c :p/sum* ?x) (?c :p/n (option ?y)) ({:source ?y :fallback 0} coalesce ?z))
";

/// The round trips each of `selects` waits for one after another, each on a
/// replica of its own that pulled the head and holds no block of the tree,
/// and how many rows it answers.
async fn costs(selects: &[&str], ahead: bool) -> Result<Vec<(u64, usize)>> {
    simulation::configure(None);
    let seed = Seed::new(1814);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("picked"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("picked"));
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
    let origin = contact(seed.signer("origin").await?.did());
    origin
        .clone()
        .add_address(address.clone())
        .name("origin")
        .perform(&operator)
        .await?;
    let remote = origin
        .clone()
        .connect()
        .repository(repository.did())
        .open()
        .perform(&operator)
        .await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let mut facts = Changes::new();
    for at in 0..ENTITIES {
        let of: dialog_corpus::Entity = format!("p:{at:05}").parse()?;
        let next = format!("p:{:05}", at * 7_919 % ENTITIES).parse()?;
        facts.record(
            "app.p/next".parse()?,
            of.clone(),
            Value::Entity(next),
            Cardinality::Many,
        );
        let mut hold = |the: &str, is: u128| -> Result<()> {
            let is = Value::UnsignedInt(is);
            facts.record(the.parse()?, of.clone(), is, Cardinality::Many);
            Ok(())
        };
        hold("app.p/n", at as u128)?;
        if at % 7 == 0 {
            hold("app.p/some", at as u128)?;
        }
        if at % (ENTITIES / FEW) == 0 {
            hold("app.p/few", ENTITIES as u128)?;
        }
        for value in 0..4 {
            hold("app.p/m", (at * 7 + value * 1_000) as u128)?;
        }
    }
    let author = Analyzer::new()?;
    let told = check(&author, CLAIMS);
    assert_eq!(told.refusals().next(), None);
    let transaction = upstream.transaction();
    let (transaction, _) = stage(transaction, &author, &told, &operator).await?;
    transaction
        .integrate(facts)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let mut costs = Vec::with_capacity(selects.len());
    for select in selects {
        let (session, peer) = Seed::new(1815).session_with_peer().await;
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
        let replica = peer.space("replica").open().perform(&session).await?;
        origin
            .clone()
            .add_address(address.clone())
            .name("origin")
            .perform(&session)
            .await?;
        let remote = origin
            .clone()
            .connect()
            .repository(repository.did())
            .open()
            .perform(&session)
            .await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = remote.branch("main").open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        branch
            .pull(Download::MinimalRanges)
            .perform(&session)
            .await?
            .context("the replica adopts the head")?;

        if !ahead {
            let queue = Provider::<Speculation>::execute(&session, ()).await;
            queue.set_budget(FetchBudget::ZERO);
        }
        let mut analyzer = Analyzer::new()?;
        let told = check(&analyzer, CLAIMS);
        analyzer.applied(&told);
        let checked = check(&analyzer, select);
        assert_eq!(checked.refusals().next(), None);
        simulation::lockstep(true);
        let before = simulation::longest_chain();
        let answers = answer(&branch, &checked, &session).await;
        let trips = simulation::longest_chain() - before;
        simulation::lockstep(false);
        let mut rows = 0;
        for form in answers.forms {
            rows += form.answered?.len();
        }
        costs.push((trips, rows));
    }
    Ok(costs)
}

#[tokio::test(start_paused = true)]
async fn it_picks_beside_another_read_within_a_trip_of_reading_both() -> Result<()> {
    let _alone = simulation::counting().await;
    for ahead in [false, true] {
        let costs = costs(
            &[
                "(query (deduce (my:row :my/row* [?c ?k ?v])) (?c :p/n ?k) (?c :p/m* ?v))",
                "(query (deduce (my:row :my/row* [?c ?k ?v])) (?c :p/n ?k) (?c :p/m* ?v-each) (?v = (max ?v-each)))",
                "(query (deduce (my:row :my/row* [?c ?v ?k])) (?c :p/m* ?v-each) (?v = (max ?v-each)) (?c :p/n ?k))",
                "(query (deduce (my:row :my/row* [?c ?k ?v])) (?c :p/n ?k) (?c :p/m* ?v-each) (?v = (min ?v-each)))",
            ],
            ahead,
        )
        .await?;
        let [(both, _), picks @ ..] = &costs[..] else {
            unreachable!("one of each select");
        };
        for (trips, rows) in picks {
            assert_eq!(*rows, ENTITIES);
            assert!(*trips <= both + 1, "ahead {ahead}: {costs:?}");
        }
    }
    Ok(())
}

/// Read beside a rule's rows, an optional field and a computed step cost no
/// wave for each row: the field is merged with them, and where the plan can't
/// tell how many rows a rule gives and looks it up, for many rows at once.
#[tokio::test(start_paused = true)]
async fn it_reads_an_optional_field_beside_what_a_rule_computes() -> Result<()> {
    let _alone = simulation::counting().await;
    for ahead in [false, true] {
        let costs = costs(
            &[
                "(?c :p/sum* ?x)",
                "(query (deduce (my:row :my/row* [?c ?x ?s (option ?o)])) (?c :p/sum* ?x) (?c :p/n (option ?o)) ({:of ?x :with 1} math-sum ?s))",
                "(?c :p/both* ?x)",
                "(query (deduce (my:row :my/row* [?c ?x ?s (option ?o)])) (?c :p/both* ?x) (?c :p/n (option ?o)) ({:of ?x :with 1} math-sum ?s))",
                "(?c :p/filled* ?x)",
            ],
            ahead,
        )
        .await?;
        let [pairs @ .., (looked_up, _)] = &costs[..] else {
            unreachable!("one of each select");
        };
        // Each rule's rows alone, then with the field and the step beside.
        for pair in pairs.chunks(2) {
            let [(alone, _), (beside, rows)] = pair else {
                unreachable!("two selects of a rule");
            };
            assert_eq!(*rows, ENTITIES);
            assert!(*beside <= alone + 1, "ahead {ahead}: {costs:?}");
        }
        assert!(*looked_up <= 12, "ahead {ahead}: {costs:?}");
    }
    Ok(())
}

/// Beside a field that few entities have, what a rule derives is asked for of
/// these alone, and not of all it reads: the comparison of the two is no
/// reason to derive the whole relation.
#[tokio::test(start_paused = true)]
async fn it_asks_a_rule_for_the_few_entities_that_hold_a_field() -> Result<()> {
    let _alone = simulation::counting().await;
    for ahead in [false, true] {
        let costs = costs(
            &[
                "(?c :p/below* ?x)",
                "(query (deduce (my:row :my/row* [?c ?x ?y])) (?c :p/below* ?x) (?c :p/few ?y) (?x < ?y))",
                "(query (deduce (my:row :my/row* [?c ?y ?x])) (?c :p/few ?y) (?c :p/below* ?x) (?x < ?y))",
            ],
            ahead,
        )
        .await?;
        let [(_, all), few @ ..] = &costs[..] else {
            unreachable!("one of each select");
        };
        assert!(*all > FEW);
        for (trips, rows) in few {
            assert!(*rows >= FEW, "ahead {ahead}: {costs:?}");
            // One for each of them, and those to the first.
            assert!(*trips <= FEW as u64 + 6, "ahead {ahead}: {costs:?}");
        }
    }
    Ok(())
}

/// What a rule derives is looked up for many entities at once: where it reads
/// another thing, which is known only once the first is read, and where a rule
/// that computes is read twice of one thing. One after another each took a wave
/// for nearly every leaf, 22 to 30.
#[tokio::test(start_paused = true)]
async fn it_looks_up_what_a_rule_derives_for_many_entities_at_once() -> Result<()> {
    let _alone = simulation::counting().await;
    for ahead in [false, true] {
        let costs = costs(
            &[
                "(query (deduce (my:row :my/row* [?c ?x (option ?o)])) (?c :p/sum* ?x) (?c :p/over (option ?o)))",
                "(query (deduce (my:row :my/row* [?c ?x (option ?o)])) (?c :p/n ?x) (?c :p/over (option ?o)))",
                "(query (deduce (my:row :my/row* [?c ?x (option ?o)])) (?c :p/n ?x) (?c :p/over (option ?o)) (unless (?c :p/few _)))",
                "(query (deduce (my:row :my/row* [?c ?x ?y])) (?c :p/sum* ?x) (?c :p/sum* ?y) (unless (?c :p/few _)))",
            ],
            ahead,
        )
        .await?;
        for (trips, rows) in &costs {
            assert!(*rows >= ENTITIES - FEW, "ahead {ahead}: {costs:?}");
            assert!(*trips <= 12, "ahead {ahead}: {costs:?}");
        }
    }
    Ok(())
}

/// NOT CURED, and held here so that it gets no worse: what a rule derives
/// through another thing, read as a field that must be there, is looked up one
/// entity after another where the plan loops over it (#2773).
#[tokio::test(start_paused = true)]
async fn it_waits_no_longer_than_it_did_for_a_required_field_of_another_entity() -> Result<()> {
    let _alone = simulation::counting().await;
    for (ahead, most) in [(false, 26), (true, 19)] {
        let costs = costs(
            &[
                "(query (deduce (my:row :my/row* [?c ?x ?y (option ?o)])) (?c :p/beyond* ?x) (?c :p/sum* ?y) (?c :p/rest (option ?o)))",
                "(query (deduce (my:row :my/row* [?c ?x ?y (option ?o)])) (?c :p/beyond* ?x) (?c :p/n ?y) (?c :p/rest (option ?o)))",
            ],
            ahead,
        )
        .await?;
        for (trips, rows) in &costs {
            assert!(*rows > ENTITIES / 8, "ahead {ahead}: {costs:?}");
            assert!(*trips <= most, "ahead {ahead}: {costs:?}");
        }
    }
    Ok(())
}
