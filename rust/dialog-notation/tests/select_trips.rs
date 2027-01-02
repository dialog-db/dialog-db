//! The round trips a replica that holds none of the database waits for to
//! answer a document of several selects: they are read together, so as many
//! as are read at once take the trips of the slowest (#1682).
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the selects answer is held on
//! both by the other tests of `answer`.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

#[path = "support/row.rs"]
mod row;

use std::fmt::Write as _;
use std::ops::Range;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Statement as _, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, answer, apply};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Download, LayerDeclaration, LayerType, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

/// How many relations the database holds, and how many facts of each.
const HELD: usize = 400;
const FACTS: usize = 20;

/// The relation the document's select at `at` reads, no two in one leaf.
fn relation(at: usize, of: usize) -> usize {
    at * (HELD / of)
}

fn claims() -> String {
    (0..HELD).fold(String::new(), |mut claims, at| {
        let _ = writeln!(claims, "(concept :k{at}/v :the app.k{at}/v :as text)");
        claims
    })
}

/// The kinds of document measured, each of as many selects as asked.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    /// Every fact of a relation.
    Plain,
    /// A view that repeats a relation's values twice, side by side.
    View,
    /// A page of two lists that share nothing.
    Page,
    /// A view that shows a count, whose fold is laid while it is read.
    Folding,
}

impl Kind {
    fn document(self, relations: impl Iterator<Item = usize>) -> String {
        relations.fold(String::new(), |mut text, at| {
                let _ = match self {
                    Kind::Plain => writeln!(text, "(?t :k{at}/v* ?x)"),
                    Kind::View => writeln!(
                        text,
                        "(concept :v{at}/line :the app.v{at}/line :as {{:html any}})
                         (view/html (?t :v{at}/line ?line) (?t :k{at}/v* _) (?t :k{at}/v* ?x)
                           (?line = [:li ... (distinct [:b ?x]) ... (distinct [:i ?x])]))
                         (?t :v{at}/line {{:html ?line}})"
                    ),
                    Kind::Page => writeln!(
                        text,
                        "(concept :v{at}/line :the app.v{at}/line :as {{:html any}})
                         (view/html (app:main :v{at}/line ?line)
                           (?a :k{at}/v* ?x) (?b :k{other}/v* ?y)
                           (?line = [:li ... (distinct [:b {{:id ?a}} ?x]) ... (distinct [:i {{:id ?b}} ?y])]))
                         (?t :v{at}/line {{:html ?line}})",
                        other = (at + HELD / 2) % HELD,
                    ),
                    Kind::Folding => writeln!(
                        text,
                        "(concept :v{at}/line :the app.v{at}/line :as {{:html any}})
                         (view/html (?t :v{at}/line ?line) (?t :k{at}/v* _) (?t :k{at}/v* ?each) (?n = (count ?each))
                           (?line = [:li ?n]))
                         (?t :v{at}/line {{:html ?line}})"
                    ),
                };
                text
            })
    }
}

/// The round trips a document waited for one after another, the requests,
/// what each form answered, and how many failed, which answer nothing. A
/// request made ahead that nothing waits for is no trip.
#[derive(Debug, Clone, PartialEq)]
struct Cost {
    trips: u128,
    requests: u64,
    answers: Vec<Vec<String>>,
    failed: usize,
    /// The GETs the remote answered, with a block or an error.
    answered: u64,
}

/// What answering each of `texts` costs a replica of its own, which pulled
/// the head and holds no block of the tree, over a stack of `layers`
/// layers.
async fn costs(texts: &[String], layers: usize) -> Result<Vec<Cost>> {
    let runs: Vec<(&str, Range<u64>)> = texts.iter().map(|text| (text.as_str(), 0..0)).collect();
    let costs = costs_failing(&runs, layers).await?;
    assert_eq!(costs.iter().map(|cost| cost.failed).sum::<usize>(), 0);
    Ok(costs)
}

/// [`costs`], the GETs of each text's run failing, counted from 1.
async fn costs_failing(texts: &[(&str, Range<u64>)], layers: usize) -> Result<Vec<Cost>> {
    costs_over(texts, layers, &Joined::default()).await
}

/// What a database holds besides the relations of [`claims`].
#[derive(Default)]
struct Joined {
    /// How many cards there are, each with one number of `:a/v`.
    cards: usize,
    /// One card in how many has a number of `:b/v` too.
    every: usize,
    /// The rules stored with them.
    rules: String,
}

/// A database that holds the rules of `stored` and nothing else of its own.
fn joined(stored: &str) -> Joined {
    Joined {
        rules: stored.to_string(),
        ..Joined::default()
    }
}

/// [`costs_failing`], over a database that holds `joined` too.
async fn costs_over(
    texts: &[(&str, Range<u64>)],
    layers: usize,
    joined: &Joined,
) -> Result<Vec<Cost>> {
    simulation::configure(None);
    let seed = Seed::new(1682);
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
    let mut facts = Changes::new();
    for at in 0..HELD {
        for of in 0..FACTS {
            facts.record(
                format!("app.k{at}/v").parse()?,
                format!("id:{at}-{of}").parse()?,
                Value::String(format!("{at:0>200}")),
                Cardinality::Many,
            );
        }
    }
    for card in 0..joined.cards {
        for (the, every, step, of) in [("app.a/v", 1, 1, 5000), ("app.b/v", joined.every, 7, 4999)]
        {
            if card % every != 0 {
                continue;
            }
            facts.record(
                the.parse()?,
                format!("card:{card}").parse()?,
                Value::UnsignedInt((card * step % of) as u128),
                Cardinality::One,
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
    if !joined.rules.is_empty() {
        let mut analyzer = Analyzer::new()?;
        let stored = check(&analyzer, &joined.rules);
        assert_eq!(stored.refusals().next(), None);
        apply(&mut analyzer, &upstream, &stored, &operator).await?;
        upstream.refresh(&operator).await?;
    }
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

    let mut costs = Vec::with_capacity(texts.len());
    for (text, failing) in texts {
        let (session, peer) = Seed::new(1683).session_with_peer().await;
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

        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let told = check(&analyzer, &claims());
        analyzer.applied(&told);
        let checked = check(&analyzer, text);
        assert_eq!(checked.refusals().next(), None);
        simulation::lockstep(true);
        simulation::reset_tally();
        let started = tokio::time::Instant::now();
        let tally = simulation::tally();
        let answers = match layers {
            1 => {
                simulation::fail_gets(failing.clone());
                answer(&branch, &checked, &session).await
            }
            _ => {
                let stack = branch.stack().perform(&session).await?;
                simulation::fail_gets(failing.clone());
                answer(&stack, &checked, &session).await
            }
        };
        let trips = started.elapsed().as_millis();
        let answered = simulation::get_ledger().requests();
        let requests = simulation::tally().since(&tally).total().0;
        simulation::fail_gets(0..0);
        simulation::lockstep(false);
        let failed = answers.forms.iter().filter(|form| form.answered.is_err());
        let failed = failed.count();
        let answers = answers
            .forms
            .into_iter()
            .map(|form| form.answered.unwrap_or_default())
            .map(|rows| rows.iter().map(row::value).collect())
            .collect();
        costs.push(Cost {
            // In lockstep a round of requests is one millisecond.
            trips,
            requests,
            answers,
            failed,
            answered,
        });
    }
    Ok(costs)
}

/// Selects side by side wait for the trips of the slowest of them alone,
/// and answer what each does, in the order written; more than are read at
/// once wait in as many rounds as it takes.
#[tokio::test(start_paused = true)]
async fn it_answers_many_selects_in_the_trips_of_the_slowest() -> Result<()> {
    let _alone = simulation::counting().await;
    let mut dearer = Vec::new();
    for layers in [1, 3] {
        for kind in [Kind::Plain, Kind::View, Kind::Page, Kind::Folding] {
            let mut texts: Vec<String> = (0..16)
                .map(|at| kind.document(std::iter::once(relation(at, 16))))
                .collect();
            for selects in [16, 200] {
                texts.push(kind.document((0..selects).map(|at| relation(at, selects))));
            }
            let mut alone = costs(&texts, layers).await?;
            let many = alone.pop().context("200 selects")?;
            let together = alone.pop().context("16 selects")?;
            let trips: Vec<u128> = alone.iter().map(|cost| cost.trips).collect();
            let slowest = trips.iter().copied().max().context("some alone")?;
            // Seen with `--nocapture`.
            println!(
                "{kind:?}, {layers} layers: alone {trips:?}, 16 {}/{}, 200 {}/{}",
                together.trips, together.requests, many.trips, many.requests,
            );
            let each: Vec<Vec<String>> =
                alone.iter().flat_map(|cost| cost.answers.clone()).collect();
            assert_eq!(together.answers, each, "{kind:?}, {layers} layers");
            // 64 are read at once.
            if together.trips > slowest || many.trips > 4 * slowest {
                dearer.push((kind, layers, together.trips, many.trips, slowest));
            }
        }
    }
    assert_eq!(dearer, []);
    Ok(())
}

/// A select that gathers waits at most once more than one that shows the rows
/// it gathers over, which are read side by side: what it gathers for a thing is
/// asked for once the thing is known. One that gathers over all of them names
/// nothing of theirs beside, and waits for the trips of a stored rule that says
/// the same.
#[tokio::test(start_paused = true)]
async fn it_gathers_in_the_trips_of_the_rows() -> Result<()> {
    let _alone = simulation::counting().await;
    let premises = "(?t :k3/v* _) (?t :k3/v* ?x) (?t :k3/v ?y)";
    let concept = "(concept :z/many :the app.z/many :as integer)";
    let stored = format!(
        "{}{concept}(rule (deduce (z:1 :z/many (count ?x))) {premises})",
        claims()
    );
    let select = |head: &str| format!("(query (deduce (my:row :my/row* {head})) {premises})");
    for (more, texts) in [
        (
            1,
            [
                select("[?t ?x ?y]"),
                select("{:t ?t :most (max ?x)}"),
                select("{:t ?t :many (count ?x) :all (distinct ?x)}"),
                // A list is told of a condition that none of its rows reads.
                select("[?t ?y (list ?x :by ?x)]").replace("(?t :k3/v* _) ", ""),
            ],
        ),
        (
            0,
            [
                format!("{concept} (z:1 :z/many ?n)"),
                select("{:most (max ?x)}"),
                select("{:many (count ?x) :all (distinct ?y)}"),
                select("(list [?t ?x] :by ?y)"),
            ],
        ),
    ] {
        for layers in [1, 3] {
            let runs = texts.each_ref().map(|text| (text.as_str(), 0..0));
            let costs = costs_over(&runs, layers, &joined(&stored)).await?;
            for (text, cost) in texts.iter().zip(&costs) {
                // Seen with `--nocapture`.
                println!("{layers} layers: {}/{} {text}", cost.trips, cost.requests);
                assert_eq!(cost.failed, 0, "{text}");
                assert!(cost.answers.iter().any(|rows| !rows.is_empty()), "{text}");
                assert!(
                    cost.trips <= costs[0].trips + more,
                    "{layers} layers: {text}"
                );
                // A list needs one block more of three layers, asked for beside the
                // others.
                let listed = text.contains("(list ");
                assert!(
                    cost.requests <= costs[0].requests + layers as u64 + u64::from(listed),
                    "{layers} layers: {text}"
                );
            }
        }
    }
    Ok(())
}

/// A search of the stored definitions waits for no more trips than a select of
/// one relation: their bodies are read beside the claims they are given by.
/// Definitions are long, so 200 of them fill enough blocks to give the tree
/// there one more level, which is one trip more.
#[tokio::test(start_paused = true)]
async fn it_reads_definitions_beside_their_claims() -> Result<()> {
    let _alone = simulation::counting().await;
    for (effects, more) in [(150, 0), (200, 1)] {
        let stored = (0..effects).fold(claims(), |mut stored, at| {
            let _ = writeln!(
                stored,
                "(rule (?t :k{at}/v ?x) (unless (?t :k{to}/v ?x)) (assert (?t :k{to}/v ?x)))",
                to = at + effects
            );
            stored
        });
        let texts = [
            "(?t :k7/v* ?x)",
            "(?def :syntax ?form)",
            "(?def :syntax `(rule (_ :k7/v _) ... _))",
        ];
        let runs = texts.map(|text| (text, 0..0));
        let costs = costs_over(&runs, 1, &joined(&stored)).await?;
        let rows: Vec<usize> = (costs.iter())
            .map(|cost| cost.answers.iter().flatten().count())
            .collect();
        assert!(rows[1] > effects, "{rows:?}");
        assert_eq!(rows[2], 1);
        for (text, cost) in texts.iter().zip(&costs).skip(1) {
            assert!(
                cost.trips <= costs[0].trips + more,
                "{text} over {effects}: {} trips, {} for a plain select",
                cost.trips,
                costs[0].trips
            );
        }
    }
    Ok(())
}

/// A page of lists that share nothing waits for the trips of the slowest
/// of them, each on a page of its own.
#[tokio::test(start_paused = true)]
async fn it_answers_a_page_of_many_lists_in_the_trips_of_the_slowest() -> Result<()> {
    let _alone = simulation::counting().await;
    let page = |lists: std::ops::Range<usize>| {
        let mut premises = String::new();
        let mut shown = String::new();
        for at in lists {
            let held = relation(at, 16);
            let _ = write!(premises, " (?t{at} :k{held}/v* ?x{at})");
            let _ = write!(shown, " ... (distinct [:b {{:id ?t{at}}} ?x{at}])");
        }
        format!(
            "(concept :page/line :the app.page/line :as {{:html any}})
             (view/html (app:main :page/line ?line){premises} (?line = [:li{shown}]))
             (?t :page/line {{:html ?line}})"
        )
    };
    for layers in [1, 3] {
        let mut texts: Vec<String> = (0..16).map(|at| page(at..at + 1)).collect();
        texts.push(page(0..16));
        let mut alone = costs(&texts, layers).await?;
        let together = alone.pop().context("a page of 16")?;
        let slowest = alone.iter().map(|cost| cost.trips).max().context("some")?;
        println!(
            "A page of 16 lists, {layers} layers: {}/{}, the slowest alone {slowest}",
            together.trips, together.requests,
        );
        assert!(
            together.trips <= slowest,
            "{layers} layers: {} trips, {slowest} alone",
            together.trips
        );
    }
    Ok(())
}

/// Whichever GET a link drops, once, no select fails of it: those that wait
/// for its block are read again, and only that block is asked for twice.
/// `requests` can count one more for each read of a view: one that fails drops
/// the GET it has in flight beside, which is issued and brings nothing. A view
/// asks for its rules beside what is stored, and all of them wait for the block
/// their rules are listed in.
#[tokio::test(start_paused = true)]
async fn it_answers_every_select_where_one_request_is_dropped() -> Result<()> {
    let _alone = simulation::counting().await;
    for layers in [1, 3] {
        for (kind, selects) in [(Kind::Plain, 200), (Kind::Folding, 16)] {
            let text = kind.document((0..selects).map(|at| relation(at, selects)));
            let mut runs = vec![(text.as_str(), 0..0)];
            runs.extend((1..=21).map(|nth| (text.as_str(), nth..nth + 1)));
            let mut costs = costs_failing(&runs, layers).await?;
            let whole = costs.remove(0);
            for (nth, cost) in (1..).zip(costs) {
                let said = format!("{kind:?}, {layers} layers, GET {nth}");
                assert_eq!(cost.failed, 0, "{said}");
                assert_eq!(cost.answers, whole.answers, "{said}");
                assert!(
                    cost.answered <= whole.answered + 1,
                    "{} GETs answered, not {}: {said}",
                    cost.answered,
                    whole.answered + 1
                );
                let dropped = match kind {
                    Kind::Plain => 1,
                    _ => selects as u64,
                };
                assert!(
                    cost.requests <= whole.requests + 1 + dropped,
                    "{} requests, not {}: {said}",
                    cost.requests,
                    whole.requests + 1 + dropped
                );
            }
            assert_eq!(whole.failed, 0, "{kind:?}, {layers} layers");
        }
    }
    Ok(())
}

/// Over a link that is down every select fails, and is read again once: the
/// block they all wait for is asked for twice, not again and again.
#[tokio::test(start_paused = true)]
async fn it_asks_a_link_that_is_down_twice() -> Result<()> {
    let _alone = simulation::counting().await;
    const SELECTS: usize = 16;
    for kind in [Kind::Plain, Kind::Folding] {
        let text = kind.document((0..SELECTS).map(|at| relation(at, SELECTS)));
        let costs = costs_failing(&[(text.as_str(), 1..u64::MAX)], 1).await?;
        let down = costs.first().context("the link down")?;
        assert_eq!((down.failed, down.requests), (SELECTS, 2), "{kind:?}");
    }
    Ok(())
}

/// The bodies of rules over two reads of one card: first the reads alone,
/// then with what is computed of the numbers they give.
const BESIDE: [&str; 10] = [
    "(?p :a/v ?x) (?p :b/v ?f)",
    "(?p :a/v ?u) (?p :b/v ?f) ([?u ?f] math-sum ?x)",
    "(?p :a/v ?u) (?p :b/v ?f) ([?u ?f] math-sum ?s) ([?s 1] math-sum ?x)",
    "(?p :a/v ?x) (?p :b/v ?f) (?x <= ?f)",
    "(?p :a/v ?x) (?p :b/v ?f) (unless (?x <= ?f))",
    "(?p :a/v ?x) (?p :b/v ?f) (unless ([?x ?f] math-sum 10))",
    "(?p :a/v ?x) (?p :b/v (option ?f))",
    "(?p :a/v ?u) (?p :b/v (option ?f)) ({:value ?f :default 3} coalesce ?x)",
    "(?p :a/v (option ?u)) (?p :b/v ?x)",
    "(?p :a/v (option ?u)) (?p :b/v ?f) ({:value ?u :default ?f} coalesce ?x)",
];

/// Beside a relation a rule derives, a rule that compares drives from what is
/// stored: how much is derived is not known before it is read, and no more
/// than its first rows are for the cards that have no number of `:b/v` (#2048).
/// Those are read while the plan is chosen, in no trip more.
#[tokio::test(start_paused = true)]
async fn it_reads_no_more_of_a_derived_relation_than_a_few_cards_need() -> Result<()> {
    let _alone = simulation::counting().await;
    const HEAD: &str = "(concept :a/v :the app.a/v :as natural) \
         (concept :b/v :the app.b/v :as natural) \
         (concept :d/v :the app.d/v :as natural) \
         (concept :s/v :the out.s/v :as any)";
    let rules = format!(
        "{HEAD} (rule (deduce (?p :d/v ?x)) (?p :a/v ?x)) \
         (rule (deduce (?p :s/v ?x)) (?p :d/v ?x) (?p :b/v ?f) (?x <= ?f))"
    );
    let text = format!("{HEAD} (?p :s/v ?v)");
    for layers in [1, 3] {
        let mut costs = Vec::new();
        for cards in [200, 2_000] {
            let joined = Joined {
                cards,
                every: cards / 2,
                rules: rules.clone(),
            };
            costs.extend(costs_over(&[(text.as_str(), 0..0)], layers, &joined).await?);
        }
        let [few, many] = &costs[..] else {
            anyhow::bail!("two databases");
        };
        // Seen with `--nocapture`.
        println!(
            "{layers} layers: {}/{} of 200 cards, {}/{} of 2,000",
            few.trips, few.requests, many.trips, many.requests,
        );
        assert_eq!(few.answers.concat().len(), many.answers.concat().len());
        assert!(!many.answers.concat().is_empty());
        assert!(many.trips <= few.trips + 1, "{layers} layers");
        assert!(many.requests <= few.requests + 8, "{layers} layers");
    }
    Ok(())
}

/// A relation that a rule derives of one relation, read twice, which a rule
/// derives too, is read in the trips of what is stored of them, alone and
/// beside another read. Looked up card by card it waited for three times as
/// many.
#[tokio::test(start_paused = true)]
async fn it_reads_what_is_derived_twice_of_one_relation_in_few_trips() -> Result<()> {
    let _alone = simulation::counting().await;
    const HEAD: &str = "(concept :a/v :the app.a/v :as natural) \
         (concept :b/v :the app.b/v :as natural) \
         (concept :r/zero :the out.r/zero :as any) \
         (concept :r/one :the out.r/one :as any)";
    let joined = Joined {
        cards: 2_000,
        every: 1,
        rules: format!(
            "{HEAD} (rule (deduce (?p :r/zero* ?z)) \
               (?z = {{:inner ?m :v ?x}}) (?p :b/v ?x) (?m = {{:v ?x :w ?x}})) \
             (rule (deduce (?p :r/one* ?z)) \
               (?z = [?x ?p]) (?p :r/zero* ?y) (?p :r/zero* ?x))"
        ),
    };
    let texts = [
        "(?p :b/v ?x)",
        "(?p :r/one* ?z)",
        "(query (deduce (my:row :my/row* [?p ?z])) (?p :r/one* ?z) (?p :a/v ?y))",
        "(query (deduce (my:row :my/row* [?p ?z])) (?p :r/zero* ?z) (?p :a/v ?y))",
    ]
    .map(|select| format!("{HEAD} {select}"));
    let runs = texts.each_ref().map(|text| (text.as_str(), 0..0));
    for layers in [1, 3] {
        let costs = costs_over(&runs, layers, &joined).await?;
        for (text, cost) in texts.iter().zip(&costs) {
            // Seen with `--nocapture`.
            let asked = &text[HEAD.len() + 1..];
            println!("{layers} layers: {}/{} {asked}", cost.trips, cost.requests);
            assert_eq!(cost.failed, 0, "{text}");
            assert_eq!(cost.answers.concat().len(), 2_000, "{text}");
            assert!(cost.trips <= costs[0].trips + 2, "{layers} layers: {text}");
        }
    }
    Ok(())
}

/// A formula or a comparison of the numbers two reads give costs no trip and
/// no request beyond those of the reads: each relation is read once, in
/// order, however many cards there are (#2048). An optional read is one of
/// them (#2049), and the choice to read so costs a small database no trip either.
#[tokio::test(start_paused = true)]
async fn it_computes_beside_two_reads_in_the_trips_of_the_reads() -> Result<()> {
    let _alone = simulation::counting().await;
    const HEAD: &str =
        "(concept :a/v :the app.a/v :as natural) (concept :b/v :the app.b/v :as natural)";
    let claim = |at: usize| format!("(concept :s{at}/v :the out.s{at}/v :as any)");
    let rules = BESIDE
        .iter()
        .enumerate()
        .fold(HEAD.to_string(), |rules, (at, body)| {
            format!(
                "{rules} {} (rule (deduce (?p :s{at}/v ?x)) {body})",
                claim(at)
            )
        });
    let texts: Vec<String> = (0..BESIDE.len())
        .map(|at| format!("{HEAD} {} (?p :s{at}/v ?v)", claim(at)))
        .collect();
    let runs: Vec<(&str, Range<u64>)> = texts.iter().map(|text| (text.as_str(), 0..0)).collect();
    let mut dearer = Vec::new();
    // The most trips and requests of the two reads alone, then of the others.
    // Looked up card by card, those of 2,000 cards take three times the trips.
    // An optional read asks for two blocks more in three layers.
    for (layers, cards, every, reads, most) in [
        (1, 20, 1, (4, 7), (4, 7)),
        (1, 2_000, 1, (5, 21), (5, 21)),
        (1, 2_000, 50, (4, 13), (4, 13)),
        (3, 20, 1, (7, 10), (7, 12)),
        (3, 2_000, 1, (8, 24), (8, 26)),
        (3, 2_000, 50, (7, 16), (7, 18)),
    ] {
        let joined = Joined {
            cards,
            every,
            rules: rules.clone(),
        };
        let costs = costs_over(&runs, layers, &joined).await?;
        let alone = costs.first().context("the reads alone")?;
        for (at, (body, cost)) in BESIDE.iter().zip(&costs).enumerate() {
            // Seen with `--nocapture`.
            println!(
                "{layers} layers, {cards} cards, one in {every}, {body}: {}/{}, the reads {}/{}",
                cost.trips, cost.requests, alone.trips, alone.requests,
            );
            assert_eq!(cost.failed, 0, "{body}");
            // Of so few cards none has a number of `:b/v` below that of `:a/v`.
            let some = cost.answers.iter().any(|rows| !rows.is_empty());
            assert!(some || cards == 20, "{body}");
            let (trips, requests) = if at == 0 { reads } else { most };
            if cost.trips > trips || cost.requests > requests {
                dearer.push((layers, cards, every, *body, cost.trips, cost.requests));
            }
        }
    }
    assert_eq!(dearer, []);
    Ok(())
}
