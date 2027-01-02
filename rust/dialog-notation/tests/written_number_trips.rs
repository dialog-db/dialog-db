//! How many round trips a read of a number written out waits for on a replica
//! that holds none of the tree. Such a number is found through the claim's
//! type, `4.3` by the `4` of an `integer`, so its read is a range of what is
//! stored and no one value of it (#1592): it is no input of a merge, and in a
//! join it is read first or looked up for each entity the other finds.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the reads answer is held on
//! both by `number_reads`.
#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, FetchBudget, Speculation, Update as _, Value};
use dialog_credentials::Credential;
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

const CLAIMS: &str = "
(concept :n/i :the app.n/e :as integer)
(concept :n/any :the app.n/e :as any)
(concept :one/i :the app.one/e :as integer)
(concept :f/i :the app.f/e :as integer)
(concept :a/any :the app.a/e :as any)
";

const RELATIONS: [&str; 4] = ["app.a/e", "app.f/e", "app.n/e", "app.one/e"];

/// What the entity at `at` of `count` holds of `relation`: of `one` one holds
/// `4.3`, of `f` each a number from 4 up to 5, of `n` every eighth a 4, and
/// each a number of its own from 100 on.
fn held(relation: &str, at: usize, count: usize) -> Vec<Value> {
    let own = Value::from(at as i128 + 100);
    match relation {
        "app.one/e" if at == 7 => vec![Value::Float(4.3)],
        "app.f/e" => vec![Value::Float(4.0 + at as f64 / count as f64)],
        "app.n/e" if at.is_multiple_of(8) => vec![Value::from(4i128), own],
        _ => vec![own],
    }
}

/// What a read cost, and how many rows it answered.
struct Cost {
    trips: u128,
    blocks: u64,
    rows: usize,
}

/// What answering each of `texts` costs a replica of its own that pulled the
/// head of a branch of `count` entities and holds no block of the tree,
/// fetching ahead of what it reads or not.
async fn costs(texts: &[&str], count: usize, ahead: bool) -> Result<Vec<Cost>> {
    simulation::configure(None);
    let seed = Seed::new(2098);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("trips"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("trips"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(Credential::Signer(repository.credential().clone()))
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
    let checked = check_on(&author, &upstream, CLAIMS, &operator).await?;
    apply(&mut author, &upstream, &checked, &operator).await?;
    let mut facts = Changes::new();
    for at in 0..count {
        for relation in RELATIONS {
            for value in held(relation, at, count) {
                facts.record(
                    relation.parse()?,
                    format!("id:{at:0>5}").parse()?,
                    value,
                    Cardinality::Many,
                );
            }
        }
    }
    upstream
        .transact(async |transaction| Ok::<_, CommitError>(transaction.integrate(facts.clone())))
        .perform(&operator)
        .await?;
    upstream.refresh(&operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let mut costs = Vec::with_capacity(texts.len());
    for text in texts {
        let (session, peer) = Seed::new(2099).session_with_peer().await;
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
        if !ahead {
            let queue = Provider::<Speculation>::execute(&session, ()).await;
            queue.set_budget(FetchBudget::ZERO);
        }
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
        let told = check(&analyzer, CLAIMS);
        analyzer.applied(&told);
        let checked = check(&analyzer, text);
        assert_eq!(checked.refusals().next(), None, "{text}");
        simulation::lockstep(true);
        // A read begins from the stack a client holds open.
        let stack = branch.stack().perform(&session).await?;
        let asked = simulation::get_ledger();
        let started = tokio::time::Instant::now();
        let answers = Box::pin(answer(&stack, &checked, &session)).await;
        // In lockstep a round of requests is one millisecond.
        let trips = started.elapsed().as_millis();
        let blocks = simulation::get_ledger().since(&asked).unique_blocks();
        simulation::lockstep(false);
        let form = answers.forms.into_iter().next().context("one form")?;
        let rows = form.answered.unwrap_or_default().len();
        costs.push(Cost {
            trips,
            blocks,
            rows,
        });
    }
    Ok(costs)
}

/// Fails where one of `reads`, each with the rows it answers and the most
/// round trips it may wait for, answers others or waits for more.
async fn within(reads: &[(&str, usize, u128)], count: usize, aheads: &[bool]) -> Result<()> {
    let _counted = simulation::counting().await;
    let texts: Vec<&str> = reads.iter().map(|(text, ..)| *text).collect();
    let mut over = Vec::new();
    for ahead in aheads {
        let told = Box::pin(costs(&texts, count, *ahead)).await?;
        for ((text, rows, most), cost) in reads.iter().zip(told) {
            if cost.rows != *rows || cost.trips > *most {
                over.push(format!(
                    "{text} over {count}, ahead {ahead}: {} rows of {rows}, {} trips of {most}",
                    cost.rows, cost.trips
                ));
            }
        }
    }
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}

/// A join of two written numbers begins with the one that finds fewer, or
/// with either where both find few: looking one up for each of the thousands
/// the other finds would take a round trip for every few hundred.
#[tokio::test(start_paused = true)]
async fn it_joins_two_written_numbers_in_few_trips() -> Result<()> {
    let joins = |most| {
        [
            (
                "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/any* 505) (?p :n/i* 4))",
                0,
                most,
            ),
            (
                "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/any* 505) (?p :n/any* 4))",
                0,
                most,
            ),
            (
                "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/any* 90005) (?p :n/i* 4))",
                0,
                most,
            ),
            (
                "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/any* 505) (?p :n/i* 3))",
                0,
                most,
            ),
            (
                "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/any* 116) (?p :n/i* 4))",
                1,
                most,
            ),
        ]
    };
    within(&joins(2), 50, &[true, false]).await?;
    within(&joins(3), 8_000, &[true]).await
}

/// Read alone, a written number waits for the range it is found in, all of
/// whose leaves are asked for at once, and where one number is picked for
/// each entity for what tells which.
#[tokio::test(start_paused = true)]
async fn it_reads_the_range_of_a_written_number_at_once() -> Result<()> {
    let reads = [
        ("(?p :one/i* 4)", 1, 1),
        ("(?p :one/i 4)", 1, 2),
        ("(?p :f/i* 4)", 1_000, 1),
        ("(?p :f/i 4)", 1_000, 5),
    ];
    within(&reads, 1_000, &[true, false]).await
}

/// An `unless` is settled by its first match: it waits for no other, however
/// many the range of a written number holds. Reading them all took a trip more
/// and the range's every leaf.
#[tokio::test(start_paused = true)]
async fn it_settles_an_unless_by_the_first_match() -> Result<()> {
    let _counted = simulation::counting().await;
    let text = "(query (deduce (my:row :my/row* {:p ?p})) (?p :a/any* 117) (unless (_ :f/i* 4)))";
    for ahead in [true, false] {
        let told = Box::pin(costs(&[text], 16_000, ahead)).await?;
        for Cost {
            trips,
            blocks,
            rows,
        } in told
        {
            assert_eq!((rows, trips, blocks), (0, 1, 1), "ahead {ahead}");
        }
    }
    Ok(())
}
