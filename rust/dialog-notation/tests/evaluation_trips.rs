//! What evaluating a whole document costs a replica that holds none of the
//! database: the round trips it waits for one after another, from the check
//! to the answers, with the names it does not claim looked up in the
//! database and with an analyzer told them before (#1484).
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. `claimed_names_cost.rs` holds the
//! fetches on both.
#![cfg(not(target_arch = "wasm32"))]
// Seeds with the one-shot commit.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::{Analyzer, answer, apply, check, check_on, stage};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Download, LayerDeclaration, LayerType, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

use crate::claimed_names_cost::REMOTE;

/// A document that only makes a rule that reads a concept.
const RULE: &str = "(claim (:k400/loud* text) :app.k400/loud)
     (deduce (?t :k400/loud* ?x) (?t :k7/card* {:v ?x}))";

/// How many claims the database holds.
const HELD: usize = 400;

/// How many facts it holds of each claim: enough beside the claims that
/// storing them leaves the tree as deep as it was.
const FACTS: usize = 20;

/// A concept no claim is written for.
const CONCEPT: &str = "(concept (?t :k7/card* {:v ?x}) (?t :k7/v ?x))\n";

/// Where a document's names come from.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Names {
    /// Looked up in the database.
    Stored,
    /// Told the analyzer by an earlier document.
    Told,
    /// Claimed by the document itself, with nothing told and nothing looked
    /// up.
    Claimed,
}

/// The round trips the document waited for one after another, and the
/// requests. A request made ahead that nothing waits for is no trip.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Cost {
    trips: u128,
    requests: u64,
}

fn claim(at: usize) -> String {
    format!("(claim (:k{at}/v text) :app.k{at}/v)\n")
}

fn uses(at: usize) -> String {
    format!("(assert (new:{at} :k{at}/v \"new\")) (select (id:{at}-3 :k{at}/v ?x))\n")
}

fn reads(at: usize) -> String {
    format!("(select (id:{at}-3 :k{at}/v ?x))\n")
}

/// A select of every fact of a relation, which is read by the relation's
/// name in full.
fn all_of(at: usize) -> String {
    format!("(select (?t :k{at}/v ?x))\n")
}

/// The documents that claim names the database holds claims of, each beside
/// the same document without them.
fn claiming() -> Vec<(&'static str, String, String)> {
    let names = || (0..16).map(|at| at * 23);
    let all = |form: fn(usize) -> String| -> (String, String) {
        (
            names().map(|at| claim(at) + &form(at)).collect(),
            names().map(form).collect(),
        )
    };
    let (reads_all, only_reads) = all(reads);
    let (uses_all, only_uses) = all(uses);
    vec![
        ("1 claim, 1 select", claim(7) + &reads(7), reads(7)),
        ("1 claim, 1 select of all", claim(7) + &all_of(7), all_of(7)),
        ("16 claims, 16 selects", reads_all, only_reads),
        ("1 claim, 1 write, 1 select", claim(7) + &uses(7), uses(7)),
        ("16 claims, 16 writes, 16 selects", uses_all, only_uses),
        (
            "1 claim, another name read",
            claim(7) + &reads(99),
            reads(99),
        ),
    ]
}

/// The documents measured.
fn documents() -> Vec<(&'static str, String)> {
    let names = || (0..16).map(|at| at * 23);
    vec![
        (
            "claims all",
            names().map(|at| claim(at) + &uses(at)).collect(),
        ),
        ("one name", uses(7)),
        (
            "a concept by its name",
            "(select (id:7-3 :k7/card* ?r))".to_string(),
        ),
        (
            "a concept and a write",
            uses(9) + "(select (id:7-3 :k7/card* {:v ?x}))",
        ),
        (
            "every row of a concept",
            "(select (?t :k7/card* ?r))".to_string(),
        ),
        (
            "an effect that reads a concept",
            "(claim (:k400/loud* text) :app.k400/loud)
             (effect (?t :k7/card* {:v ?x}) (assert (?t :k400/loud* ?x)))"
                .to_string(),
        ),
        (
            "a rule that reads a name",
            "(deduce (?t :k400/loud* ?x) (?t :k7/v ?x))
             (claim (:k400/loud* text) :app.k400/loud)"
                .to_string(),
        ),
        ("one name read", reads(7)),
        (
            "one name written",
            "(assert (new:7 :k7/v \"new\"))".to_string(),
        ),
        ("16 names", names().map(uses).collect()),
        (
            "rule and effect",
            "(deduce (?t :k400/loud ?x) (?t :k7/v ?x))
             (claim (:k400/loud text) :app.k400/loud)
             (effect (?t :k99/v ?x) (?t :k200/v ?y) (assert (?t :k300/v ?x)))
             (assert (id:99-3 :k99/v \"new\")) (select (id:7-3 :k400/loud ?x))"
                .to_string(),
        ),
    ]
}

/// What evaluating `text` costs a replica that pulled the head and holds no
/// block of the tree, over a stack of `layers` layers.
async fn cost(text: &str, names: Names, layers: usize, ahead: bool) -> Result<Cost> {
    simulation::configure(None);
    let seed = Seed::new(1484);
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
    let claims: String = (0..HELD).map(claim).collect::<String>() + CONCEPT;
    let mut held = claims.clone();
    held.push_str("(assert (id:0 :k0/v \"first\"))");
    let mut author = Analyzer::new()?;
    let checked = check(&author, &held);
    apply(&mut author, &upstream, &checked, &operator).await?;
    let mut facts = dialog_corpus::Changes::new();
    for at in 0..HELD {
        for of in 0..FACTS {
            use dialog_corpus::Update as _;
            facts.record(
                format!("app.k{at}/v").parse()?,
                format!("id:{at}-{of}").parse()?,
                dialog_corpus::Value::String(format!("{at:0>200}")),
                dialog_corpus::Cardinality::Many,
            );
        }
    }
    upstream
        .transaction()
        .integrate(facts)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    upstream.refresh(&operator).await?;
    for layer in 1..layers {
        let layer: dialog_corpus::Entity = format!("memory:l{layer}").parse()?;
        upstream
            .transaction()
            .assert(LayerDeclaration::new(layer.clone(), LayerType::Branch))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        upstream.refresh(&operator).await?;
        let stack = upstream.stack().perform(&operator).await?;
        let mut transaction = stack.transaction();
        for at in 0..HELD {
            use dialog_corpus::Statement as _;
            let the: dialog_query::Relation = format!("app.k{at}/v").parse()?;
            transaction = transaction.assert(
                the.of(format!("own:{at}").parse::<dialog_corpus::Entity>()?)
                    .is(format!("{at:0>400}"))
                    .at(layer.clone()),
            );
        }
        transaction.commit().publish().perform(&operator).await?;
        upstream.refresh(&operator).await?;
    }
    upstream.push().perform(&operator).await?.context("push")?;

    let (session, peer) = Seed::new(1485).session_with_peer().await;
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
        let queue = Provider::<dialog_corpus::Speculation>::execute(&session, ()).await;
        queue.set_budget(dialog_corpus::FetchBudget::ZERO);
    }
    let replica = peer.space("replica").open().perform(&session).await?;
    origin
        .clone()
        .add_address(address)
        .name("origin")
        .perform(&session)
        .await?;
    let remote = origin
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
    if names == Names::Told {
        let told = check(&analyzer, &claims);
        analyzer.applied(&told);
    }
    simulation::lockstep(true);
    simulation::reset_tally();
    let started = tokio::time::Instant::now();
    let tally = simulation::tally();
    let errors = match layers {
        1 => {
            let checked = match names {
                Names::Stored => check_on(&analyzer, &branch, text, &session).await?,
                Names::Told | Names::Claimed => check(&analyzer, text),
            };
            assert_eq!(checked.refusals().next(), None);
            let applied = apply(&mut analyzer, &branch, &checked, &session).await?;
            applied
                .answers
                .forms
                .into_iter()
                .filter(|form| form.answered.is_err())
                .count()
        }
        _ => {
            let stack = branch.stack().perform(&session).await?;
            let checked = match names {
                Names::Stored => check_on(&analyzer, &stack, text, &session).await?,
                Names::Told | Names::Claimed => check(&analyzer, text),
            };
            assert_eq!(checked.refusals().next(), None);
            let (transaction, _) =
                stage(stack.transaction(), &analyzer, &checked, &session).await?;
            transaction.commit().publish().perform(&session).await?;
            let answers = answer(&stack, &checked, &session).await;
            answers
                .forms
                .into_iter()
                .filter(|form| form.answered.is_err())
                .count()
        }
    };
    assert_eq!(errors, 0);
    let cost = Cost {
        // In lockstep a round of requests is one millisecond.
        trips: started.elapsed().as_millis(),
        requests: simulation::tally().since(&tally).total().0,
    };
    simulation::lockstep(false);
    Ok(cost)
}

/// Two kinds of document have nothing to ask for before what a name means is
/// there, and wait one round trip more than told it. No other measured does
/// ([`documents`]).
///
/// - One that only reads every fact of a relation: the name gives the claim,
///   the claim the relation, and the relation the facts.
/// - One that only makes a rule that reads a concept: the name gives the
///   concept's rules, their bodies say the concept is there, and only then is
///   the rule, and where it is stored, known. That is one more than with the
///   concept's claim written in the document as well.
#[tokio::test(start_paused = true)]
async fn it_waits_once_more_where_a_name_is_all_there_is_to_ask_for() -> Result<()> {
    let _alone = REMOTE.lock().await;
    let many = (0..16).map(|at| all_of(at * 23)).collect::<String>();
    for (text, waits) in [
        (all_of(7), [3, 7]),
        (many, [20, 24]),
        (RULE.to_string(), [5, 8]),
    ] {
        for (layers, waits) in [1, 3].into_iter().zip(waits) {
            for ahead in [false, true] {
                let told = cost(&text, Names::Told, layers, ahead).await?;
                let stored = cost(&text, Names::Stored, layers, ahead).await?;
                assert_eq!((told.trips, stored.trips), (waits, waits + 1), "{text}");
                if text == RULE {
                    let claimed = format!("(claim (:k7/card* any) :concept.k7/card) {RULE}");
                    let claimed = cost(&claimed, Names::Claimed, layers, ahead).await?;
                    assert_eq!(claimed.trips, waits);
                }
            }
        }
    }
    Ok(())
}

/// With the names of a document looked up in the database, evaluating it
/// takes no more round trips than with an analyzer told them before.
#[tokio::test(start_paused = true)]
async fn it_looks_names_up_beside_what_the_evaluation_reads() -> Result<()> {
    let _alone = REMOTE.lock().await;
    let mut dearer = Vec::new();
    for layers in [1, 3] {
        for ahead in [false, true] {
            for (name, text) in documents() {
                let told = cost(&text, Names::Told, layers, ahead).await?;
                let stored = cost(&text, Names::Stored, layers, ahead).await?;
                // Seen with `--nocapture`.
                println!("{layers} layers, ahead {ahead}, {name}: {told:?}, looked up {stored:?}");
                if stored.trips > told.trips {
                    dearer.push((layers, name, stored.trips - told.trips));
                }
            }
        }
    }
    assert_eq!(dearer, []);
    Ok(())
}

/// A document that claims names the database holds the claims of already
/// takes no more round trips than the same document without the claims, by
/// an analyzer told them: a claim that is there is asked for beside what
/// the document reads, and not written again.
#[tokio::test(start_paused = true)]
async fn it_asks_for_a_claim_beside_what_the_evaluation_reads() -> Result<()> {
    let _alone = REMOTE.lock().await;
    let mut dearer = Vec::new();
    for layers in [1, 3] {
        for ahead in [false, true] {
            for (name, claims, without) in claiming() {
                let without = cost(&without, Names::Told, layers, ahead).await?;
                for names in [Names::Told, Names::Stored] {
                    let with = cost(&claims, names, layers, ahead).await?;
                    // Seen with `--nocapture`.
                    println!(
                        "{layers} layers, ahead {ahead}, {name}, {names:?}: without {without:?}, \
                         with {with:?}"
                    );
                    if with.trips > without.trips {
                        dearer.push((layers, ahead, name, names, with.trips - without.trips));
                    }
                }
            }
        }
    }
    assert_eq!(dearer, []);
    Ok(())
}
