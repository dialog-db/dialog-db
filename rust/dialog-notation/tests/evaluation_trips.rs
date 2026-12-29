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
use dialog_capability::access::AuthorizeError;
use dialog_common::helpers::entropy;
use dialog_effects::Rejection;
use dialog_effects::archive::ArchiveError;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::live::Live;
use dialog_notation::view::followed::Shown;
use dialog_notation::{
    Analyzer, ApplyError, Step, answer, apply, check, check_on, compiler, stage,
};
use dialog_peer::Peer;
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Branch, CommitError, Download, LayerDeclaration, LayerType, RepositoryExt as _, SiteAddress,
    contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

/// How many claims the database holds.
const HELD: usize = 400;

/// How many facts it holds of each claim: enough beside the claims that
/// storing them leaves the tree as deep as it was.
const FACTS: usize = 20;

/// How many concepts it holds, each a rule: enough that the rules, and the
/// index that finds them, are blocks of their own.
const RULES: std::ops::Range<usize> = 8..308;

/// A rule about syntax the database holds, that writes a name it claims.
const SAY: &str = "(deduce {:when #{(?f :syntax-form `(app/say ?t ?x))}
                            :assert #{(?f :syntax-expansion* `(assert (?t :k7/v ?x)))}})";

/// A document that uses four names.
const RULE_AND_EFFECT: &str = "(rule (deduce (?t :k400/loud ?x)) (?t :k7/v ?x))
     (concept :k400/loud :the app.k400/loud :as text)
     (induce {:on :k99/v :when #{(?t :k99/v ?x) (?t :k200/v ?y)} :assert #{(?t :k300/v ?x)}})
     (assert (id:99-3 :k99/v \"new\")) (select (id:7-3 :k400/loud ?x))";

/// Where a document's names come from.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Names {
    /// Looked up in the database.
    Stored,
    /// Told the analyzer by an earlier document.
    Told,
}

/// The stacks measured, by how many layers each has, and whether the replica
/// may fetch ahead of what it reads.
const OVER: [(usize, bool); 3] = [(1, false), (1, true), (3, false)];

/// What the replica read before the document measured.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Before {
    /// Nothing: it holds no block of the tree.
    Nothing,
    /// The names the document uses, looked up for another document.
    Names,
    /// Nothing, of a space the document was evaluated in elsewhere.
    Evaluated,
    /// The document itself, evaluated here.
    Again,
}

/// The round trips the document waited for one after another, and the
/// requests. A request made ahead that nothing waits for is no trip.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Cost {
    trips: u128,
    requests: u64,
}

fn claim(at: usize) -> String {
    format!("(concept :k{at}/v :the app.k{at}/v :as text)\n")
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
        (
            "16 claims, 16 selects of all",
            names().map(|at| claim(at) + &all_of(at)).collect(),
            names().map(all_of).collect(),
        ),
        (
            "2 claims, 1 rule",
            claim(7)
                + "(rule (deduce (?t :k400/loud ?x)) (?t :k7/v ?x))
                   (concept :k400/loud :the app.k400/loud :as text)",
            "(rule (deduce (?t :k400/loud ?x)) (?t :k7/v ?x))
             (concept :k400/loud :the app.k400/loud :as text)"
                .to_string(),
        ),
        (
            "claims, rule and effect",
            [7, 99, 200, 300].map(claim).concat() + RULE_AND_EFFECT,
            RULE_AND_EFFECT.to_string(),
        ),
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
        ("one name read", reads(7)),
        (
            "one name written",
            "(assert (new:7 :k7/v \"new\"))".to_string(),
        ),
        ("16 names", names().map(uses).collect()),
        // The name gives the relation, and only that its facts.
        ("every fact of one name", all_of(7)),
        ("every fact of 16 names", names().map(all_of).collect()),
        // The rule is stored where what it says puts it.
        (
            "a rule that reads a name",
            "(rule (deduce (?t :k400/loud ?x)) (?t :k7/v ?x))
             (concept :k400/loud :the app.k400/loud :as text)"
                .to_string(),
        ),
        ("rule and effect", RULE_AND_EFFECT.to_string()),
        // The rules of the word are asked for beside the name.
        (
            "a stored word and a name",
            "(app/say new:7 \"new\") ".to_string() + &reads(99),
        ),
    ]
}

/// The documents measured that write or read a relation in the primitive
/// form, whose claims are looked up by the relation.
fn primitives() -> Vec<(&'static str, String)> {
    let write = |at: usize| {
        format!("(assert (:memory claim-one {{:the :app.k{at}/v :of new:{at} :is \"new\"}}))\n")
    };
    let read = |at: usize| {
        format!("(select (:memory claim-one {{:the :app.k{at}/v :of id:{at}-3 :is ?x}}))\n")
    };
    let rule = "(induce {:when #{(:memory claim-one {:the :app.k7/v :of ?e :is (text ?x)})}
                         :assert #{(:memory claim-one {:the :app.k99/v :of ?e :is (text ?x)})}})";
    vec![
        ("one relation written", write(7)),
        (
            "16 relations written",
            (0..16).map(|at| write(at * 23)).collect(),
        ),
        ("one relation read", read(7)),
        ("one relation written and read", write(7) + &read(7)),
        ("one relation written, one name read", write(7) + &reads(99)),
        ("a primitive rule", rule.to_string()),
        ("a primitive rule and a name", rule.to_string() + &uses(200)),
        ("a relation that no claim is of", write(700)),
    ]
}

/// What evaluating `text` costs a replica that pulled the head and holds no
/// block of the tree, over a stack of `layers` layers.
async fn cost(text: &str, names: Names, layers: usize, ahead: bool) -> Result<Cost> {
    cost_after(Before::Nothing, text, names, layers, ahead).await
}

/// A replica that pulled the head of a space of [`HELD`] claims, over a
/// stack of `layers` layers, and what it reads through.
struct Device {
    session: Peer<VolatileSpace, dialog_peer::Session>,
    branch: Branch,
    /// The claims the space holds, as text.
    claims: String,
    /// Where the remote keeps its blocks.
    blocks: std::path::PathBuf,
    /// What pulling the head cost.
    pull: Cost,
}

/// How many of the claims of its [`HELD`] names a space stores.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Claims {
    None,
    All,
}

/// A [`Device`] that holds no block of the tree. `text` was evaluated in the
/// space elsewhere where `before` says so.
async fn device(before: Before, text: &str, layers: usize, ahead: bool) -> Result<Device> {
    device_of(Claims::All, before, text, layers, ahead).await
}

/// [`device`], of a space that stores `stored` of its claims: the author who
/// wrote its facts and rules knew all of them.
async fn device_of(
    stored: Claims,
    before: Before,
    text: &str,
    layers: usize,
    ahead: bool,
) -> Result<Device> {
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
    let name = unique_name("trips");
    let blocks = std::env::temp_dir().join(&name).join("archive/index");
    let location = Location::new(Directory::Temp, name);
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
    let claims: String = (0..HELD).map(claim).collect();
    let mut held = match stored {
        Claims::None => String::new(),
        Claims::All => claims.clone(),
    };
    held.push_str("(assert (id:0 :k0/v \"first\"))");
    held.extend(
        RULES.map(|at| format!("(rule (deduce (?t :k{at}/card* {{:v ?x}})) (?t :k{at}/v ?x))\n")),
    );
    held.push_str(SAY);
    // The author knows the claims of the concepts and does not store them, so
    // what is held stays what the numbers below were counted over.
    let mut author = Analyzer::new()?.with_policies(dialog_html::policies());
    let mut known: String = RULES
        .map(|at| format!("(concept :k{at}/card :the concept.k{at}/card :as {{:v text}})\n"))
        .collect();
    if stored == Claims::None {
        known.push_str(&claims);
    }
    let told = dialog_notation::compiler::check(&author, &known);
    author.applied(&told);
    let checked = check(&author, &upstream, &held, &operator).await?;
    apply(&mut author, &upstream, &checked, &operator).await?;
    if matches!(before, Before::Evaluated | Before::Again) {
        upstream.refresh(&operator).await?;
        let checked = check_on(&author, &upstream, text, &operator).await?;
        apply(&mut author, &upstream, &checked, &operator).await?;
        upstream.refresh(&operator).await?;
    }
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
    simulation::lockstep(true);
    simulation::reset_tally();
    let started = tokio::time::Instant::now();
    let tally = simulation::tally();
    branch
        .pull(Download::MinimalRanges)
        .perform(&session)
        .await?
        .context("the replica adopts the head")?;
    let pull = Cost {
        trips: started.elapsed().as_millis(),
        requests: simulation::tally().since(&tally).total().0,
    };
    simulation::lockstep(false);
    Ok(Device {
        session,
        branch,
        claims,
        blocks,
        pull,
    })
}

/// What [`cost`] gives, after the replica read what `before` says.
async fn cost_after(
    before: Before,
    text: &str,
    names: Names,
    layers: usize,
    ahead: bool,
) -> Result<Cost> {
    let Device {
        session,
        branch,
        claims,
        ..
    } = device(before, text, layers, ahead).await?;
    let mut analyzer = Analyzer::new()?;
    if names == Names::Told {
        let told = compiler::check(&analyzer, &claims);
        analyzer.applied(&told);
    }
    if before == Before::Names {
        let other: String = (0..16)
            .map(|at| at * 23)
            .chain([7, 99, 200, 300])
            .map(|at| format!("(select (id:{at}-9 :k{at}/v ?x))\n"))
            .collect();
        let analyzer = Analyzer::new()?;
        let checked = match layers {
            1 => check_on(&analyzer, &branch, &other, &session).await?,
            _ => {
                let stack = branch.stack().perform(&session).await?;
                check_on(&analyzer, &stack, &other, &session).await?
            }
        };
        assert_eq!(checked.refusals().next(), None);
    }
    if before == Before::Again {
        let mut analyzer = Analyzer::new()?;
        if layers == 1 {
            let checked = check_on(&analyzer, &branch, text, &session).await?;
            apply(&mut analyzer, &branch, &checked, &session).await?;
        } else {
            let stack = branch.stack().perform(&session).await?;
            let checked = check_on(&analyzer, &stack, text, &session).await?;
            let (transaction, _) =
                stage(stack.transaction(), &analyzer, &checked, &session).await?;
            transaction.commit().publish().perform(&session).await?;
            answer(&stack, &checked, &session).await;
        }
        branch.refresh(&session).await?;
    }
    simulation::lockstep(true);
    simulation::reset_tally();
    let started = tokio::time::Instant::now();
    let tally = simulation::tally();
    let errors = match layers {
        1 => {
            let checked = match names {
                Names::Stored => check_on(&analyzer, &branch, text, &session).await?,
                Names::Told => check(&analyzer, &branch, text, &session).await?,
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
                Names::Told => check(&analyzer, stack.primary(), text, &session).await?,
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

/// The names of a document are looked up beside what its evaluation reads
/// first, and what is read by the relations they came to is then asked for
/// together, so most documents wait no more round trips than with an analyzer
/// told the names. One that makes a rule of a name waits for one more on a
/// replica that holds nothing yet: the rule is stored under what it says, the
/// relation included, and the commit waits for what the effects watch and
/// read, asked for beside it. With the claims written in the document none
/// does ([`it_asks_for_a_claim_beside_what_the_evaluation_reads`]).
#[tokio::test(start_paused = true)]
async fn it_waits_at_most_once_more_for_the_names_of_a_document() -> Result<()> {
    let _alone = simulation::counting().await;
    assert_eq!(
        dearer(Before::Nothing, documents()).await?,
        [1, 3]
            .map(|layers| {
                ["a rule that reads a name", "rule and effect"].map(|name| (layers, name, 1))
            })
            .concat()
    );
    Ok(())
}

/// The first pull of a space takes one round trip and one request, with none
/// of its names' claims stored and with all of them: a claim is read by the
/// check that needs it, and not by the pull that brings it.
#[tokio::test(start_paused = true)]
async fn it_pulls_a_space_in_one_trip_however_many_claims_it_stores() -> Result<()> {
    let _alone = simulation::counting().await;
    for (layers, ahead) in OVER {
        for stored in [Claims::None, Claims::All] {
            let device = device_of(stored, Before::Nothing, "", layers, ahead).await?;
            // The claims are there, or are not, once the head is.
            let text = "(select (id:7-1 :k7/v ?x))";
            let analyzer = Analyzer::new()?;
            let checked = check_on(&analyzer, &device.branch, text, &device.session).await?;
            let refused = checked.refusals().next().is_some();
            assert_eq!(refused, stored == Claims::None, "{layers} layers");
            assert_eq!(
                device.pull,
                Cost {
                    trips: 1,
                    requests: 1
                },
                "{stored:?}, {layers} layers, ahead {ahead}"
            );
        }
    }
    Ok(())
}

/// Only the first use of a name on a replica waits for it: where the block
/// it is in is held, a document waits as long as one told the names.
#[tokio::test(start_paused = true)]
async fn it_waits_no_longer_for_names_looked_up_before() -> Result<()> {
    let _alone = simulation::counting().await;
    assert_eq!(dearer(Before::Names, documents()).await?, []);
    Ok(())
}

/// The claims of a relation a document names in the primitive form are
/// looked up beside what its evaluation reads first, so it waits no longer
/// than it did when nothing was looked up for it (#1296): on a replica that
/// holds nothing, and on one that read other claims.
#[tokio::test(start_paused = true)]
async fn it_waits_no_longer_for_the_claims_of_a_relation() -> Result<()> {
    let _alone = simulation::counting().await;
    for before in [Before::Nothing, Before::Names, Before::Again] {
        assert_eq!(dearer(before, primitives()).await?, []);
    }
    Ok(())
}

/// What a replica that holds nothing pays to look up the claims of a relation
/// it reads or writes in the primitive form, on demand and with reads ahead:
/// the claims are asked for beside another read and never after one, so what
/// is paid is requests and no round trip. Over one layer it is one request.
/// Over three it is three, as what the document reads by the relation is then
/// asked for in every layer at once.
#[tokio::test(start_paused = true)]
async fn it_pays_requests_and_no_round_trip_for_the_claims_of_a_relation() -> Result<()> {
    let _alone = simulation::counting().await;
    let documents = primitives();
    let mut paid = Vec::new();
    for (layers, ahead) in OVER {
        for of in ["one relation read", "one relation written"] {
            let (_, text) = (documents.iter().find(|(name, _)| *name == of)).expect("a document");
            let Cost { trips, requests } = cost(text, Names::Stored, layers, ahead).await?;
            paid.push((layers, ahead, of, trips, requests));
        }
    }
    // Told the claims, the first takes 3 round trips and 3 requests over one
    // layer, 6 and 9 over three. The second takes 6 and 6, and 9 and 12: it
    // waits less here, as what it reads is asked for with the claims.
    assert_eq!(
        paid,
        [
            (1, false, "one relation read", 3, 4),
            (1, false, "one relation written", 4, 7),
            (1, true, "one relation read", 3, 4),
            (1, true, "one relation written", 4, 7),
            (3, false, "one relation read", 6, 12),
            (3, false, "one relation written", 7, 15),
        ]
    );
    Ok(())
}

/// The documents that wait longer with their names looked up than told, after
/// what `before` says: over how many layers, which, and how much longer.
async fn dearer(
    before: Before,
    documents: Vec<(&'static str, String)>,
) -> Result<Vec<(usize, &'static str, u128)>> {
    let mut dearer = Vec::new();
    for (layers, ahead) in OVER {
        for (name, text) in &documents {
            let told = cost_after(before, text, Names::Told, layers, ahead).await?;
            let stored = cost_after(before, text, Names::Stored, layers, ahead).await?;
            // Seen with `--nocapture`.
            println!(
                "{before:?}, {layers} layers, ahead {ahead}, {name}: {told:?}, looked up {stored:?}"
            );
            if stored.trips > told.trips
                && !dearer.contains(&(layers, *name, stored.trips - told.trips))
            {
                dearer.push((layers, *name, stored.trips - told.trips));
            }
        }
    }
    Ok(dearer)
}

/// A document that claims names the database holds the claims of already
/// takes no more round trips than the same document without the claims, by
/// an analyzer told them: a claim that is there is asked for beside what
/// the document reads, and not written again.
#[tokio::test(start_paused = true)]
async fn it_asks_for_a_claim_beside_what_the_evaluation_reads() -> Result<()> {
    let _alone = simulation::counting().await;
    let mut dearer = Vec::new();
    for (layers, ahead) in OVER {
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
    assert_eq!(dearer, []);
    Ok(())
}

/// What is said of a claim.
const SAYS: &str = "@description \"What it is.\"";

/// A rule, and the claim of what it derives.
const RULE: &str = "(concept :k400/loud :the app.k400/loud :as text)
                    (rule (deduce (?t :k400/loud ?x)) (?t :k500/v ?x))";

/// The documents that write claims, each with the round trips it waits for,
/// and those it waited for before claims were stored (commit `5a2ca088f`,
/// over a database made by the same documents, with the names of "the names
/// held" read as entities): over one layer and over three, each for a replica
/// that holds nothing, one that holds the names, a new replica of a space the
/// document was evaluated in, and one that evaluated it itself.
type Waits = [[u128; 4]; 2];
fn storing() -> Vec<(&'static str, String, Waits, Waits)> {
    let new = |said: &str| format!("(concept :k500/v :the app.k500/v :as text {said})\n");
    let was = |said: &str| format!("(concept :k99/v :the app.k99/v :as text {said})\n");
    vec![
        (
            "a new claim",
            new(""),
            [[3, 2, 2, 0], [6, 2, 5, 0]],
            [[1, 0, 1, 0], [4, 0, 4, 0]],
        ),
        (
            "16 new claims",
            (500..516)
                .map(|at| format!("(concept :k{at}/v :the app.k{at}/v :as text)\n"))
                .collect(),
            [[3, 2, 2, 0], [6, 2, 5, 0]],
            [[1, 0, 1, 0], [4, 0, 4, 0]],
        ),
        (
            "16 stored claims, 16 selects",
            claiming().swap_remove(2).1,
            [[2, 1, 2, 0], [5, 1, 5, 0]],
            [[3, 2, 3, 0], [6, 2, 6, 0]],
        ),
        (
            "a stored claim",
            was(""),
            [[2, 1, 2, 0], [5, 1, 5, 0]],
            [[1, 0, 1, 0], [4, 0, 4, 0]],
        ),
        (
            "a new claim, described",
            new(SAYS),
            [[3, 2, 2, 0], [6, 2, 5, 0]],
            [[6, 5, 6, 0], [8, 4, 8, 0]],
        ),
        (
            "a stored claim, now described",
            was(SAYS),
            [[3, 2, 2, 0], [6, 2, 5, 0]],
            [[6, 5, 6, 0], [8, 4, 8, 0]],
        ),
        (
            "a new claim, named and described",
            new(&format!("@name :other/v {SAYS}")),
            [[3, 2, 2, 0], [6, 2, 5, 0]],
            [[6, 5, 6, 0], [8, 4, 8, 0]],
        ),
        (
            "a described claim, a write",
            new(SAYS) + "(assert (new:7 :k500/v \"new\"))",
            [[3, 2, 3, 0], [6, 2, 6, 0]],
            [[7, 6, 7, 0], [9, 5, 9, 0]],
        ),
        (
            "a described claim, a select",
            new(SAYS) + &all_of(500),
            [[3, 2, 2, 0], [6, 2, 5, 0]],
            [[8, 7, 8, 0], [10, 6, 10, 0]],
        ),
        (
            "described claims, a rule",
            new(SAYS) + &was(SAYS) + RULE,
            [[3, 2, 3, 0], [6, 2, 6, 0]],
            [[6, 5, 6, 0], [8, 4, 8, 0]],
        ),
        (
            "claims, a rule",
            new("") + &was("") + RULE,
            [[3, 2, 3, 0], [6, 2, 6, 0]],
            [[6, 5, 5, 0], [8, 4, 7, 0]],
        ),
        (
            "one fact",
            "(assert (new:7 :k7/v \"new\"))".to_string(),
            [[6, 4, 5, 0], [9, 4, 8, 0]],
            [[7, 5, 5, 0], [9, 4, 8, 0]],
        ),
    ]
}

/// What a claim says is asked for beside what the commit reads whatever it
/// writes, so a document waits no longer than it did before claims were
/// stored, but for one of claims with nothing said of them and nothing else,
/// which wrote nothing then. Storing a claim waits no longer than writing one
/// fact, and a document evaluated here before waits for nothing.
#[tokio::test(start_paused = true)]
async fn it_stores_a_claim_beside_what_the_commit_reads() -> Result<()> {
    let _alone = simulation::counting().await;
    let mut wrong = Vec::new();
    let table = storing();
    let fact = table.last().context("a fact")?.2;
    for (name, text, waits, waited) in &table {
        let claims = matches!(*name, "a new claim" | "16 new claims" | "a stored claim");
        for (at, layers) in [1, 3].into_iter().enumerate() {
            for (of, before) in [
                Before::Nothing,
                Before::Names,
                Before::Evaluated,
                Before::Again,
            ]
            .into_iter()
            .enumerate()
            {
                // The fact is of a name the document does not claim.
                let names = match *name {
                    "one fact" => Names::Told,
                    _ => Names::Stored,
                };
                let cost = cost_after(before, text, names, layers, false).await?;
                // Seen with `--nocapture`.
                println!("{layers} layers, {before:?}, {name}: {cost:?}");
                if cost.trips != waits[at][of] {
                    wrong.push((layers, before, *name, cost.trips, waits[at][of]));
                }
                match claims {
                    true => assert!(waits[at][of] <= fact[at][of], "{name}"),
                    false => assert!(waits[at][of] <= waited[at][of], "{name}"),
                }
            }
        }
    }
    assert_eq!(wrong, []);
    Ok(())
}

/// A claim of a name the space does not hold.
const FRESH: &str = "(concept :k500/v :the app.k500/v :as text)";

/// Have no request to the remote answered, or every one.
fn offline(on: bool) {
    match on {
        true => simulation::answer_gets_with(Rejection::unavailable("no network").into()),
        false => simulation::fail_gets(0..0),
    }
}

/// A [`Device`] that has read facts by the names it was told, written
/// nothing, and then lost its remote, beside the analyzer it read with.
async fn cut_off(layers: usize) -> Result<(Device, Analyzer)> {
    simulation::configure(None);
    offline(false);
    let device = device(Before::Names, "", layers, false).await?;
    let mut analyzer = Analyzer::new()?;
    let told = compiler::check(&analyzer, &device.claims);
    analyzer.applied(&told);
    let reads: String = (0..16).map(|at| reads(at * 23)).collect();
    let checked = check_on(&analyzer, &device.branch, &reads, &device.session).await?;
    let read = answer(&device.branch, &checked, &device.session).await;
    assert!(read.forms.iter().all(|form| form.answered.is_ok()));
    if layers > 1 {
        // Opening the stack reads where its layers stand.
        device.branch.stack().perform(&device.session).await?;
    }
    offline(true);
    Ok((device, analyzer))
}

/// How many rows the one select of `text` answers, by an analyzer no text
/// told anything.
async fn answered_anew(device: &Device, text: &str) -> Result<usize> {
    let Device {
        session, branch, ..
    } = device;
    let checked = check_on(&Analyzer::new()?, branch, text, session).await?;
    assert_eq!(checked.refusals().next(), None);
    let answers = answer(branch, &checked, session).await;
    let form = answers.forms.first().context("a select")?;
    Ok(form
        .answered
        .as_ref()
        .map_err(|e| anyhow::anyhow!("{e:?}"))?
        .len())
}

/// A text of plain claims is applied where the commit cannot read what the
/// remote holds: it says that its claims are not saved, a later text uses
/// them, and the next that writes saves them, once. In a browser the same
/// code runs; there is no simulated remote to cut off there.
#[tokio::test(start_paused = true)]
async fn it_applies_plain_claims_offline_and_saves_them_with_the_next_write() -> Result<()> {
    let _alone = simulation::counting().await;
    let (device, mut analyzer) = cut_off(1).await?;
    let Device {
        session, branch, ..
    } = &device;
    let head = branch.revision();

    let checked = check_on(&analyzer, branch, FRESH, session).await?;
    let applied = apply(&mut analyzer, branch, &checked, session).await?;
    let error = applied.saved.expect_err("nothing could be read");
    assert!(error.unfetched(), "{error}");
    assert!(
        applied.diagnostics.iter().any(|said| said.refusal.is_none()
            && said.message.contains("are not saved yet")
            && said.message.contains("could not hydrate")),
        "{:?}",
        applied.diagnostics
    );
    assert_eq!(branch.revision(), head);

    // Offline still: a text uses the claim, and another adds one.
    let used = check_on(&analyzer, branch, "(select (id:7-9 :k500/v ?x))", session).await?;
    let applied = apply(&mut analyzer, branch, &used, session).await?;
    assert!(applied.saved.is_ok(), "it writes nothing");
    assert!(
        applied
            .answers
            .forms
            .iter()
            .all(|form| form.answered.is_ok())
    );
    let second = "(concept :k501/v :the app.k501/v :as text)";
    let checked = check_on(&analyzer, branch, second, session).await?;
    let applied = apply(&mut analyzer, branch, &checked, session).await?;
    assert!(applied.saved.is_err());

    offline(false);
    // A text that writes nothing does not wait to save them.
    let read = check_on(&analyzer, branch, "(select (id:7-9 :k500/v ?x))", session).await?;
    let applied = apply(&mut analyzer, branch, &read, session).await?;
    assert!(applied.report.saved.is_empty());
    assert_eq!(branch.revision(), head);

    let write = check_on(
        &analyzer,
        branch,
        "(assert (new:7 :k500/v \"new\"))",
        session,
    )
    .await?;
    let applied = apply(&mut analyzer, branch, &write, session).await?;
    assert!(applied.saved.is_ok());
    let saved: Vec<_> = applied.report.saved.iter().map(|one| &*one.name).collect();
    assert_eq!(saved, ["k500/v", "k501/v"]);
    assert_eq!(
        answered_anew(&device, "(select (new:7 :k500/v ?x))").await?,
        1
    );
    assert_eq!(
        answered_anew(&device, "(select (new:7 :k501/v ?x))").await?,
        0
    );

    // They are owed no more.
    let write = check_on(
        &analyzer,
        branch,
        "(assert (new:8 :k500/v \"new\"))",
        session,
    )
    .await?;
    let applied = apply(&mut analyzer, branch, &write, session).await?;
    assert!(applied.report.saved.is_empty());
    Ok(())
}

/// [`it_applies_plain_claims_offline_and_saves_them_with_the_next_write`]
/// through a stack, whose host commits itself.
#[tokio::test(start_paused = true)]
async fn it_owes_plain_claims_through_a_stack() -> Result<()> {
    let _alone = simulation::counting().await;
    let (device, mut analyzer) = cut_off(3).await?;
    let Device {
        session, branch, ..
    } = &device;
    let stack = branch.stack().perform(session).await?;
    let checked = check_on(&analyzer, &stack, FRESH, session).await?;
    assert!(checked.only_claims());
    let (transaction, _) = stage(stack.transaction(), &analyzer, &checked, session).await?;
    let error = match transaction.commit().publish().perform(session).await {
        Ok(_) => anyhow::bail!("nothing could be read"),
        Err(error) => error,
    };
    assert!(error.unfetched(), "{error}");
    analyzer.applied_unsaved(&checked);

    offline(false);
    let write = check_on(
        &analyzer,
        &stack,
        "(assert (new:7 :k500/v \"new\"))",
        session,
    )
    .await?;
    let (transaction, report) = stage(stack.transaction(), &analyzer, &write, session).await?;
    transaction.commit().publish().perform(session).await?;
    analyzer.applied(&write);
    analyzer.saved(&report);
    assert_eq!(report.saved.len(), 1);
    branch.refresh(session).await?;
    assert_eq!(
        answered_anew(&device, "(select (new:7 :k500/v ?x))").await?,
        1
    );
    let write = check_on(
        &analyzer,
        &stack,
        "(assert (new:8 :k500/v \"new\"))",
        session,
    )
    .await?;
    let (_, report) = stage(stack.transaction(), &analyzer, &write, session).await?;
    assert!(report.saved.is_empty());
    Ok(())
}

/// A session that ends before a text writes takes its unsaved claims with it,
/// and a claim taken back before then is never stored.
#[tokio::test(start_paused = true)]
async fn it_stores_no_unsaved_claim_of_a_closed_session_or_one_taken_back() -> Result<()> {
    let _alone = simulation::counting().await;
    let (device, mut analyzer) = cut_off(1).await?;
    let Device {
        session, branch, ..
    } = &device;
    let checked = check_on(&analyzer, branch, FRESH, session).await?;
    let applied = apply(&mut analyzer, branch, &checked, session).await?;
    assert!(applied.saved.is_err());
    offline(false);

    let anew = check_on(&Analyzer::new()?, branch, &reads(500), session).await?;
    let refused: Vec<_> = anew.refusals().map(|said| &*said.message).collect();
    assert!(
        matches!(refused[..], [said] if said.contains("no concept declares")),
        "{refused:?}"
    );

    let claimed = applied.report.forms.iter().flat_map(|form| &form.did);
    let claim = claimed
        .filter_map(|did| match did {
            dialog_notation::apply::Did::Claimed(claim) => Some(claim.this.clone()),
            _ => None,
        })
        .next()
        .context("a claim")?;
    let text = format!("(uninstall {claim}) (assert (new:7 :k7/v \"new\"))");
    let back = check_on(&analyzer, branch, &text, session).await?;
    assert_eq!(back.refusals().next(), None);
    let applied = apply(&mut analyzer, branch, &back, session).await?;
    assert!(applied.report.saved.is_empty());
    let write = check_on(&analyzer, branch, "(assert (new:8 :k7/v \"new\"))", session).await?;
    let applied = apply(&mut analyzer, branch, &write, session).await?;
    assert!(applied.report.saved.is_empty());
    let anew = check_on(&Analyzer::new()?, branch, &reads(500), session).await?;
    assert!(anew.refusals().next().is_some());
    Ok(())
}

/// A text that writes anything but claims is refused as ever where the commit
/// cannot read what the remote holds, and none of it is in force.
#[tokio::test(start_paused = true)]
async fn it_applies_nothing_offline_that_writes_more_than_claims() -> Result<()> {
    let _alone = simulation::counting().await;
    let (device, mut analyzer) = cut_off(1).await?;
    let Device {
        session, branch, ..
    } = &device;
    let head = branch.revision();
    for more in [
        "(assert (new:7 :k7/v \"new\"))",
        "(rule (deduce (?t :k500/v ?x)) (?t :k7/v ?x))",
        // Stored as rules, though its program keeps its shape as well.
        "(concept :k502/v :the app.k502/v :as any)
         (rule (deduce (?t :k502/v {:v ?v :many (count ?x)})) (?t :k7/v ?v) (?x :k8/v _))",
    ] {
        let text = format!("{FRESH} {more}");
        let checked = check_on(&analyzer, branch, &text, session).await?;
        assert_eq!(checked.refusals().next(), None);
        assert!(!checked.only_claims());
        let refused = apply(&mut analyzer, branch, &checked, session).await;
        assert!(
            matches!(&refused, Err(ApplyError::Commit(error)) if error.unfetched()),
            "{more}: {refused:?}"
        );
        assert_eq!(branch.revision(), head);
        let used = check_on(&analyzer, branch, &reads(500), session).await?;
        assert!(used.refusals().next().is_some(), "{more}");
    }
    offline(false);
    Ok(())
}

/// A text of plain claims fails, and none is in force, where the remote does
/// answer and the commit still cannot read what it needs: the access is
/// refused, the remote fails itself, it holds no such block, or it sends other
/// bytes. Each goes through the peer, as in an application. A store that fails
/// on the device is `it_tells_a_failing_store_of_this_device_from_a_silent_remote`
/// in `dialog-repository`.
#[tokio::test(start_paused = true)]
async fn it_applies_no_claim_where_a_remote_answered_and_the_commit_failed() -> Result<()> {
    let _alone = simulation::counting().await;
    for case in ["refused", "failed", "missing", "other bytes"] {
        let (device, mut analyzer) = cut_off(1).await?;
        let Device {
            session,
            branch,
            blocks,
            ..
        } = &device;
        let head = branch.revision();
        let checked = check_on(&analyzer, branch, FRESH, session).await?;
        offline(false);
        match case {
            "refused" => simulation::answer_gets_with(ArchiveError::Authorization(
                AuthorizeError::UnavailableProof {
                    link: "withdrawn".into(),
                },
            )),
            "failed" => simulation::answer_gets_with(ArchiveError::Storage("a full disk".into())),
            _ => {
                for block in std::fs::read_dir(blocks)? {
                    let block = block?.path();
                    match case {
                        "missing" => std::fs::remove_file(block)?,
                        _ => std::fs::write(block, b"other bytes")?,
                    }
                }
            }
        }
        let refused = apply(&mut analyzer, branch, &checked, session).await;
        assert!(
            matches!(&refused, Err(ApplyError::Commit(error)) if !error.unfetched()),
            "{case}: {refused:?}"
        );
        assert_eq!(branch.revision(), head, "{case}");
        offline(true);
        let used = compiler::check(&analyzer, &reads(500));
        assert!(used.refusals().next().is_some(), "{case}");
        offline(false);
    }
    Ok(())
}

/// The description of a claim that is read is the last one given, offline as
/// online, whether the text that saves it writes a fact alone, gives another
/// itself, or one before it did and wrote nothing. Every name given is one.
/// These are all that is saved with a claim: `@app.k7/v`, a relation of the
/// application, is a fact, and a text with one is not of claims alone.
#[tokio::test(start_paused = true)]
async fn it_reads_the_last_description_given_offline() -> Result<()> {
    let _alone = simulation::counting().await;
    let fact = "(assert (new:7 :k7/v \"new\"))";
    let says =
        |said: &str| format!("(concept :k500/v :the app.k500/v :as text @description \"{said}\")");
    let and = |said: &str| format!("{} {fact}", says(said));
    // What is given offline, and online after it.
    let cases: [(&[&str], Vec<String>, &str); 6] = [
        (&["A", "B"], vec![fact.into()], "B"),
        (&["B", "A"], vec![fact.into()], "A"),
        (&["C", "A", "C"], vec![fact.into()], "C"),
        (&["A"], vec![and("B")], "B"),
        (&["B"], vec![and("A")], "A"),
        (&["B", "A"], vec![and("A"), says("B"), fact.into()], "B"),
    ];
    for layers in [1, 3] {
        for (given, after, last) in &cases {
            let (device, mut analyzer) = cut_off(layers).await?;
            let Device {
                session, branch, ..
            } = &device;
            for (at, said) in given.iter().enumerate() {
                let text = format!(
                    "{} (concept :k500/v :the app.k500/v :as text @name :k50{at}/w)",
                    says(said)
                );
                let checked = check_on(&analyzer, branch, &text, session).await?;
                assert_eq!(checked.refusals().next(), None);
                assert!(
                    submit(&mut analyzer, branch, &checked, layers, session)
                        .await?
                        .is_err()
                );
            }
            offline(false);
            for text in after {
                let checked = check_on(&analyzer, branch, text, session).await?;
                submit(&mut analyzer, branch, &checked, layers, session).await??;
                branch.refresh(session).await?;
            }
            let claim = compiler::check(&Analyzer::new()?, &says("A"));
            let this = claim
                .steps()
                .iter()
                .find_map(|step| match step {
                    dialog_notation::Step::Relate(said) => Some(said.of.clone()),
                    _ => None,
                })
                .context("a description")?;
            let read = format!(
                "(concept :meta/description :the dialog.meta/description :as text)
                 (select ({this} :meta/description ?said))"
            );
            let checked = check_on(&Analyzer::new()?, branch, &read, session).await?;
            assert_eq!(checked.refusals().next(), None);
            let rows = answer(branch, &checked, session).await;
            let rows = format!("{:?}", rows.forms.last().context("a select")?.answered);
            for said in ["A", "B", "C"] {
                assert_eq!(
                    rows.contains(&format!("{said:?}")),
                    said == *last,
                    "{layers} layers, {given:?} then {after:?}: {rows}"
                );
            }
            for at in 0..given.len() {
                let read = format!("(select (new:7 :k50{at}/w ?x))");
                assert_eq!(answered_anew(&device, &read).await?, 0);
            }
        }
    }
    let (device, analyzer) = cut_off(1).await?;
    let tagged = "(concept :k500/v :the app.k500/v :as text @k7/v \"a\")";
    let checked = check_on(&analyzer, &device.branch, tagged, &device.session).await?;
    assert_eq!(checked.refusals().next(), None);
    assert!(!checked.only_claims());
    offline(false);
    Ok(())
}

/// Apply `checked` on the branch or, of several layers, as a host does that
/// commits through their stack. The error is of a text whose claims hold and
/// are not saved.
async fn submit(
    analyzer: &mut Analyzer,
    branch: &Branch,
    checked: &dialog_notation::Checked,
    layers: usize,
    session: &Peer<VolatileSpace, dialog_peer::Session>,
) -> Result<std::result::Result<(), CommitError>> {
    if layers == 1 {
        return Ok(apply(analyzer, branch, checked, session).await?.saved);
    }
    let stack = branch.stack().perform(session).await?;
    let (transaction, report) = stage(stack.transaction(), analyzer, checked, session).await?;
    match transaction.commit().publish().perform(session).await {
        Ok(_) => {
            analyzer.applied(checked);
            analyzer.saved(&report);
            Ok(Ok(()))
        }
        Err(error) if error.unfetched() && checked.only_claims() => {
            analyzer.applied_unsaved(checked);
            Ok(Err(error))
        }
        Err(error) => Err(error.into()),
    }
}

/// A write that saves claims an earlier text left unsaved waits for no round
/// trip more than the write alone.
#[tokio::test(start_paused = true)]
async fn it_saves_unsaved_claims_in_no_trip_more() -> Result<()> {
    let _alone = simulation::counting().await;
    let mut trips = Vec::new();
    for owed in [false, true] {
        let (device, mut analyzer) = cut_off(1).await?;
        let Device {
            session, branch, ..
        } = &device;
        if owed {
            let checked = check_on(&analyzer, branch, FRESH, session).await?;
            let applied = apply(&mut analyzer, branch, &checked, session).await?;
            assert!(applied.saved.is_err());
        }
        offline(false);
        simulation::lockstep(true);
        let started = tokio::time::Instant::now();
        let write = "(assert (new:7 :k7/v \"new\"))";
        let checked = check_on(&analyzer, branch, write, session).await?;
        let applied = apply(&mut analyzer, branch, &checked, session).await?;
        trips.push(started.elapsed().as_millis());
        simulation::lockstep(false);
        assert_eq!(applied.report.saved.len(), usize::from(owed));
    }
    assert!(trips[0] > 0, "{trips:?}");
    assert_eq!(trips[0], trips[1]);
    Ok(())
}

/// A rule stored for its shape, a count or rows in its value, is stored
/// already where an app starts again: applying it waits no longer than
/// applying a rule of plain facts does, as what the commit reads is asked for
/// beside the rest.
#[tokio::test(start_paused = true)]
async fn it_waits_no_longer_to_apply_a_shape_again_than_a_rule() -> Result<()> {
    let _alone = simulation::counting().await;
    let text = |value: &str| {
        format!(
            "(concept :k400/loud :the app.k400/loud :as any)
             (rule (deduce (?t :k400/loud {value})) (?t :k7/v ?v) (?t :k8/v ?x))"
        )
    };
    let mut waited = Vec::new();
    for value in [
        "{:v ?v :x ?x}",
        "{:v ?v :many (count ?x)}",
        "{:v ?v :rows [... (distinct ?x)]}",
    ] {
        let text = text(value);
        waited.push(
            cost_after(Before::Evaluated, &text, Names::Told, 1, true)
                .await?
                .trips,
        );
    }
    assert_eq!(waited[1..], [waited[0]; 2], "{waited:?}");
    Ok(())
}

/// A page that follows its view waits, on a replica that holds nothing, for
/// the trips a page that keeps the view it was checked with does, where the
/// program knows the view and where it reads it of the branch; and for none
/// once it is drawn, whatever fact changes.
#[tokio::test(start_paused = true)]
async fn it_waits_no_longer_to_follow_a_view_than_to_keep_one() -> Result<()> {
    let _alone = simulation::counting().await;
    let claim = "(concept :k400/view :the app.k400/view :as {:html any})\n";
    let view = "(view/html (?t :k400/view [:p ?v ?x]) (?t :k7/v ?v) (?t :k8/v ?x))";
    let text = format!("{claim}{view}");
    let shown = "(select (id:7-3 :k400/view {:html ?html}))";
    for known in [true, false] {
        let mut waited = Vec::new();
        for follow in [false, true] {
            let Device {
                session,
                branch,
                claims,
                ..
            } = device(Before::Evaluated, &text, 1, true).await?;
            let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
            for told in [claims.as_str(), if known { &text } else { claim }] {
                let told = compiler::check(&analyzer, told);
                assert_eq!(told.refusals().next(), None);
                analyzer.applied(&told);
            }
            let live = Live::from(&branch);
            simulation::lockstep(true);
            let started = tokio::time::Instant::now();
            let mut costs = Vec::new();
            let write = "(assert (id:7-3 :k8/v \"new\"))";
            if follow {
                let mut followed = live.follow(&analyzer, shown, &session).await?;
                let first = followed.poll(&session).await?;
                assert!(matches!(first, Shown::Drawn { .. }), "{first:?}");
                costs.push(started.elapsed().as_millis());
                let checked = check(&analyzer, &branch, write, &session).await?;
                apply(&mut analyzer, &branch, &checked, &session).await?;
                let started = tokio::time::Instant::now();
                let changed = followed.poll(&session).await?;
                assert!(matches!(changed, Shown::Changed(_)), "{changed:?}");
                costs.push(started.elapsed().as_millis());
            } else {
                let checked = check(&analyzer, &branch, shown, &session).await?;
                let [Step::Subscribed(select)] = checked.steps() else {
                    anyhow::bail!("no view: {:?}", checked.diagnostics());
                };
                let mut leveled = live.watch(select)?;
                leveled.poll(&session).await?;
                costs.push(started.elapsed().as_millis());
                let checked = check(&analyzer, &branch, write, &session).await?;
                apply(&mut analyzer, &branch, &checked, &session).await?;
                let started = tokio::time::Instant::now();
                assert!(!leveled.poll(&session).await?.is_empty());
                costs.push(started.elapsed().as_millis());
            }
            simulation::lockstep(false);
            waited.push(costs);
        }
        assert!(waited[0][0] > 0, "{waited:?}");
        assert_eq!(waited[0], waited[1], "known: {known}");
    }
    Ok(())
}

/// What `text`, which only reads, costs a replica that holds no block of a
/// space where `held` was evaluated, how many of the blocks it asks for hold
/// the body of a rule, and whether any block of the space does.
async fn read_only(held: &str, text: &str, layers: usize, ahead: bool) -> Result<(Cost, usize)> {
    /// In the body of each rule a space is seeded with, and in no index of it.
    const BODY: &[u8] = b"\"when\"";
    let Device {
        session,
        branch,
        blocks,
        ..
    } = device(Before::Evaluated, held, layers, ahead).await?;
    let mut analyzer = Analyzer::new()?;
    simulation::lockstep(true);
    simulation::reset_tally();
    let started = tokio::time::Instant::now();
    let tally = simulation::tally();
    let gets = simulation::get_ledger();
    let forms = match layers {
        1 => {
            let checked = check_on(&analyzer, &branch, text, &session).await?;
            assert_eq!(checked.refusals().next(), None);
            let applied = apply(&mut analyzer, &branch, &checked, &session).await?;
            applied.answers.forms
        }
        _ => {
            let stack = branch.stack().perform(&session).await?;
            let checked = check_on(&analyzer, &stack, text, &session).await?;
            assert_eq!(checked.refusals().next(), None);
            let (transaction, _) =
                stage(stack.transaction(), &analyzer, &checked, &session).await?;
            transaction.commit().publish().perform(&session).await?;
            answer(&stack, &checked, &session).await.forms
        }
    };
    assert!(forms.iter().all(|form| form.answered.is_ok()), "{text}");
    let cost = Cost {
        trips: started.elapsed().as_millis(),
        requests: simulation::tally().since(&tally).total().0,
    };
    simulation::lockstep(false);
    let gets = simulation::get_ledger().since(&gets);
    let (mut asked, mut bodies, mut every) = (0, 0, 0);
    for block in std::fs::read_dir(blocks)? {
        let block = block?;
        let body = std::fs::read(block.path())?
            .windows(BODY.len())
            .any(|bytes| bytes == BODY);
        let fetched = gets.record(&block.file_name().to_string_lossy()).requests > 0;
        every += usize::from(body);
        asked += u64::from(fetched);
        bodies += usize::from(body && fetched);
    }
    assert_eq!(asked, gets.unique_blocks(), "each block asked for is found");
    assert!(every > 1, "the rules are in blocks of their own");
    Ok((cost, bodies))
}

/// Which rules conclude a relation that a document reads by itself, as
/// `claim-many` does, is asked for beside its names, as it is for one read by
/// a name: it waits for no trip more, and asks for no block more. Of the
/// rules the space holds only that one's body is asked for, and none is where
/// no rule concludes the relation.
#[tokio::test(start_paused = true)]
async fn it_asks_which_rules_give_a_relation_beside_the_names() -> Result<()> {
    let _alone = simulation::counting().await;
    let held = "(concept :k400/left :the app.k400/left :as natural)
        (rule (deduce (?t :k400/left (count ?x))) (?t :k7/v* ?x))";
    let alone = |at: &str| format!("(_ claim-many {{:the :app.{at} :of ?t :is ?n :deduced true}})");
    let mut counted = Vec::new();
    for (layers, ahead) in OVER {
        let read = async |text: String| read_only(held, &text, layers, ahead).await;
        for beside in ["", " (?t :k7/v ?x)", " (?t :k8/v ?x)"] {
            let (named, body) = read(format!("(select (?t :k400/left ?n){beside})")).await?;
            let (by_itself, its_body) =
                read(format!("(select {}{beside})", alone("k400/left"))).await?;
            // Seen with `--nocapture`.
            println!(
                "{layers} layers, ahead {ahead}, beside{beside}: by name {named:?} {body}, by \
                 itself {by_itself:?} {its_body}"
            );
            assert!(by_itself.trips <= named.trips, "{layers} {ahead}{beside}");
            assert!(
                by_itself.requests <= named.requests,
                "{layers} {ahead}{beside}"
            );
            assert_eq!(its_body, body, "{layers} {ahead}{beside}");
        }
        let (cost, bodies) = read(format!("(select {})", alone("k399/v"))).await?;
        counted.push((layers, ahead, cost.trips, cost.requests, bodies));
    }
    assert_eq!(counted, []);
    Ok(())
}
