//! What a join of two written values costs a replica that holds none of the
//! database: it begins with the value that fewest entities have, whichever
//! relation holds it (#2292).
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. That each read a join can begin
//! with finds the same rows is held on both in `dialog-query`
//! (`it_finds_the_same_rows_whichever_read_a_join_begins_with`).
#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, answer, apply, check_on};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{CommitError, Download, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

const CONCEPTS: &str = "(concept :a/v :the app.a/v :as any)
     (concept :b/v :the app.b/v :as any)
     (concept :c/v :the app.c/v :as any)
     (concept :e/to :the app.e/to :as entity)
     (concept :e/n :the app.e/n :as natural)
     (concept :v/a :the app.v/a :as natural)
     (concept :v/b :the app.v/b :as natural)
     (concept :v/c :the app.v/c :as natural)
     (concept :v/n :the app.v/n :as natural)
     (concept :v/to :the app.v/to :as entity)
     (concept :v/both :the app.v/both :as natural)
     (concept :v/up :the app.v/up :as entity)
     (rule (deduce (?p :v/both* ?n)) (?p :v/a* 1) (?p :v/b* 3) (?p :v/n* ?n))
     (rule (deduce (?p :v/up* ?q)) (?p :v/to ?q) (?p :v/a* 1) (?p :v/b* 2))
     (rule (deduce (?p :v/up* ?q)) (?p :v/up* ?m) (?m :v/to ?q) (?m :v/a* 1) (?m :v/b* 2))";

fn name(at: usize) -> String {
    format!("id:{at:0>5}")
}

/// What the entity at `at` has of each relation. Of `app.a/v` and `app.b/v`
/// one in eight has 4 and every entity a number and a text of its own; of
/// `app.c/v` one in eight has 5.
fn held(at: usize) -> Vec<(&'static str, Value)> {
    let own = at as u128 + 100;
    let mut held = vec![
        ("app.a/v", Value::from(own)),
        ("app.b/v", Value::from(own)),
        ("app.a/v", Value::String(format!("t{own}"))),
        ("app.b/v", Value::String(format!("t{own}"))),
    ];
    if at.is_multiple_of(8) {
        held.push(("app.a/v", Value::from(4u128)));
        held.push(("app.b/v", Value::from(4u128)));
        held.push(("app.c/v", Value::from(5u128)));
        held.push(("app.a/v", Value::String("most".into())));
        held.push(("app.b/v", Value::String("most".into())));
    }
    held
}

/// How many entities have [`linked`].
const LINKED: usize = 8_000;

/// [`held`], and a 7 for one entity in 56, and for each one entity of
/// `app.e/to` and one number of `app.e/n`, no two of them the same.
fn linked(at: usize) -> Vec<(&'static str, Value)> {
    let to = name((at * 7 + 1) % LINKED).parse().expect("an entity");
    let mut held = held(at);
    held.push(("app.e/to", Value::Entity(to)));
    held.push(("app.e/n", Value::from(at as u128)));
    if at.is_multiple_of(56) {
        held.push(("app.a/v", Value::from(7u128)));
        held.push(("app.b/v", Value::from(7u128)));
    }
    held
}

/// How many entities have [`drawn`].
const DRAWN: usize = 2_000;

/// Values drawn at random: of each of `app.v/a` to `app.v/f` half the entities
/// have 1, one in 8 has 2 and one in 200 has 3, the others a number of their
/// own. One in three has a second value beside. Each has half its place in
/// `app.v/n` and one other entity in `app.v/to`.
fn drawn(at: usize) -> Vec<(&'static str, Value)> {
    let to = name((at * 7 + 1) % DRAWN).parse().expect("an entity");
    let mut held = vec![
        ("app.v/n", Value::from(at as u128 / 2)),
        ("app.v/to", Value::Entity(to)),
    ];
    let relations = [
        "app.v/a", "app.v/b", "app.v/c", "app.v/d", "app.v/e", "app.v/f",
    ];
    for (nth, relation) in relations.into_iter().enumerate() {
        for again in 0..=usize::from(at % 3 == 1) {
            let mut drawn = (at * 16 + nth + 8 * again) as u64 + 1 + (1 << 40);
            for _ in 0..3 {
                drawn = (drawn ^ (drawn >> 31)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            }
            held.push((
                relation,
                Value::from(match (drawn >> 32) % 200 {
                    0 => 3,
                    1..26 => 2,
                    26..126 => 1,
                    _ => at as u128 + 100,
                }),
            ));
        }
    }
    held
}

/// The trips one after another that each of `texts` takes a replica of its
/// own, which pulled the head and holds no block of the tree, and its rows.
/// Each of `entities` has what `held` says.
async fn trips(
    entities: usize,
    held: fn(usize) -> Vec<(&'static str, Value)>,
    texts: &[&str],
) -> Result<Vec<(u128, Vec<String>)>> {
    simulation::configure(None);
    let seed = Seed::new(2292);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("rarer"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("rarer"));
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
    let mut author = Analyzer::new()?;
    let checked = check_on(&author, &upstream, CONCEPTS, &operator).await?;
    apply(&mut author, &upstream, &checked, &operator).await?;
    let mut facts = Changes::new();
    for at in 0..entities {
        for (relation, value) in held(at) {
            let of = name(at).parse()?;
            facts.record(relation.parse()?, of, value, Cardinality::Many);
        }
    }
    upstream
        .transact(async |transaction| Ok::<_, CommitError>(transaction.integrate(facts.clone())))
        .perform(&operator)
        .await?;
    upstream.refresh(&operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let mut told = Vec::with_capacity(texts.len());
    for text in texts {
        let (session, peer) = Seed::new(2293).session_with_peer().await;
        let access = repository
            .access()
            .claim(&repository)
            .delegate(peer.did())
            .perform(&operator)
            .await?;
        peer.access().save(access).perform(&session).await?;
        // Only what is asked for, so that each trip is one the join waits for.
        Provider::<dialog_corpus::Speculation>::execute(&session, ())
            .await
            .set_budget(dialog_corpus::FetchBudget::ZERO);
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

        let mut analyzer = Analyzer::new()?;
        analyzer.applied(&check(&analyzer, CONCEPTS));
        let checked = check(&analyzer, text);
        assert_eq!(checked.refusals().next(), None, "{text}");
        simulation::lockstep(true);
        let started = tokio::time::Instant::now();
        let answered = Box::pin(answer(&branch, &checked, &session)).await;
        // In lockstep a round of requests is one millisecond.
        let trips = started.elapsed().as_millis();
        simulation::lockstep(false);
        let mut rows: Vec<String> = Vec::new();
        for form in answered.forms {
            rows.extend(
                form.answered
                    .unwrap_or_default()
                    .iter()
                    .map(ToString::to_string),
            );
        }
        told.push((trips, rows));
    }
    Ok(told)
}

/// A join of a value that an eighth of 16,000 entities have with one that a
/// single entity has waits for a few trips whichever relation has the rarer,
/// and in either written order. Begun with the text that sorts first, as every
/// such join was, the two of texts wait for 11 and 12.
#[tokio::test(start_paused = true)]
async fn it_waits_for_a_few_trips_whichever_relation_has_the_rarer_value() -> Result<()> {
    let _alone = simulation::counting().await;
    let joins = [
        // 900 is of the entity at 800, which has 4 as well.
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/v* 4) (?p :b/v* 900))",
            3,
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/v* 900) (?p :b/v* 4))",
            3,
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :b/v* 900) (?p :a/v* 4))",
            3,
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :b/v* 4) (?p :a/v* 900))",
            3,
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/v* \"most\") (?p :b/v* \"t900\"))",
            3,
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/v* \"t900\") (?p :b/v* \"most\"))",
            3,
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/v* 4) (?p :c/v* 5) (?p :b/v* 900))",
            4,
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :b/v* 4) (?p :c/v* 5) (?p :a/v* 900))",
            3,
        ),
    ];
    let told = trips(16_000, held, &joins.map(|(text, _)| text)).await?;
    for ((text, most), (trips, rows)) in joins.iter().zip(&told) {
        assert_eq!(rows.len(), 1, "{text}: {rows:?}");
        assert!(trips <= most, "{text}: {trips} trips");
    }
    Ok(())
}

/// What follows the values of a join is looked up for each entity they leave,
/// and each lookup is asked for beside the others: past a relation that an
/// earlier premise reads, and of a relation of one value too, read by what it
/// holds. One after another, as many of those were, the four wait for 34, 58,
/// 18 and 9 trips.
#[tokio::test(start_paused = true)]
async fn it_looks_up_what_follows_the_two_values_beside_one_another() -> Result<()> {
    let _alone = simulation::counting().await;
    let joins = [
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/v* 4) (?p :b/v* 7) (?q :e/to ?p))",
            14,
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/v* 4) (?p :b/v* 7) (?p :e/n ?n) (?q :e/n ?n))",
            7,
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/v* 4) (?p :e/to ?q) (?q :b/v* 7))",
            9,
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/v* 7) (?q :b/v* 4) (?p :e/n ?n) (?q :e/n ?n))",
            8,
        ),
    ];
    let told = trips(LINKED, linked, &joins.map(|(text, _)| text)).await?;
    let longer: Vec<_> = (joins.iter().zip(&told))
        .filter(|((_, most), (trips, _))| trips > most)
        .map(|((text, most), (trips, rows))| (text, most, trips, rows.len()))
        .collect();
    assert!(longer.is_empty(), "{longer:#?}");
    Ok(())
}

/// Where another beginning saves nothing the join begins as it was planned:
/// where it reads the ranges side by side whichever is first, and where a rule
/// that reads itself follows, whose rounds wait for less where a longer read
/// fetched what they come to. Begun anew, they wait for 6 and 35 trips.
#[tokio::test(start_paused = true)]
async fn it_begins_as_planned_where_another_beginning_saves_nothing() -> Result<()> {
    let _alone = simulation::counting().await;
    let joins = [
        ("(?p :v/both* ?n)", 5),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :v/c* 2) (?p :v/a* 3) (?p :v/up* ?q))",
            9,
        ),
    ];
    let told = trips(DRAWN, drawn, &joins.map(|(text, _)| text)).await?;
    for ((text, most), (trips, rows)) in joins.iter().zip(&told) {
        assert!(!rows.is_empty(), "{text}");
        assert!(trips <= most, "{text}: {trips} trips");
    }
    Ok(())
}
