//! What a read under `unless` costs a replica that holds none of its blocks:
//! as of the type its variable has outside (#1851) it waits for no more round
//! trips than it did as of every type.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the reads answer is held on
//! both by `unless_parts.rs`.
#![cfg(not(target_arch = "wasm32"))]

use anyhow::Result;
use dialog_capability::Provider;
use dialog_corpus::{FetchBudget, Speculation};
use dialog_remote_fs::simulation;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[path = "support/replicas.rs"]
mod replicas;
use replicas::Origin;

const CLAIMS: &str =
    "(concept :c/label :the up.c/label :as text) (concept :c/x :the up.c/x :as entity)
    (concept :k/w :the up.k/w :as any) (concept :k/p :the up.k/w :as any)
    (concept :k/d :the up.k/d :as any) (concept :k/one :the up.k/one :as any)
    (concept :k/two :the up.k/two :as any)
    (rule (deduce (?x :k/d ?v)) (?x :k/one ?v)) (rule (deduce (?x :k/d ?v)) (?x :k/two ?v))
    (concept :fill/v :the up.fill/v :as text)";

/// A read, and how many entities it finds.
type Asked = (i32, &'static str, bool);

/// The most each read waits, fetching ahead and on demand: of 3 entities and of
/// 40, of a relation that is stored and of one that two rules give, and the
/// same denied.
const MOST: [(Asked, [u128; 2]); 8] = [
    ((3, "(?x :k/p ?v)", false), [3, 3]),
    ((3, "(?x :k/d ?v)", false), [3, 4]),
    ((3, "(?x :k/p ?v)", true), [3, 3]),
    ((3, "(?x :k/d ?v)", true), [3, 4]),
    ((40, "(?x :k/p ?v)", false), [3, 4]),
    ((40, "(?x :k/d ?v)", false), [3, 5]),
    ((40, "(?x :k/p ?v)", true), [3, 3]),
    ((40, "(?x :k/d ?v)", true), [4, 5]),
];

/// How many spaces a read is counted in before it is over its most. Who wrote a
/// space is part of its keys and is made anew for each, and where a leaf is cut
/// follows the keys: in about one space of fifteen a cut costs these reads a
/// wait. What costs one in every space is over in all of them.
const SPACES: usize = 5;

#[tokio::test(start_paused = true)]
async fn it_waits_for_no_more_trips_than_a_read_of_every_type() -> Result<()> {
    for count in [3, 40] {
        let asked: Vec<_> = (MOST.into_iter())
            .filter(|((of, ..), _)| *of == count)
            .collect();
        let mut least = vec![[u128::MAX; 2]; asked.len()];
        for _ in 0..SPACES {
            let origin = written(count).await?;
            for (((_, read, denied), _), least) in asked.iter().zip(&mut least) {
                for (ahead, least) in [true, false].into_iter().zip(least) {
                    let trips = trips(&origin, count, (read, *denied), ahead).await?;
                    *least = trips.min(*least);
                }
            }
            if over(&asked, &least).is_empty() {
                break;
            }
        }
        let over = over(&asked, &least);
        assert!(over.is_empty(), "in {SPACES} spaces: {over:?}");
    }
    Ok(())
}

/// Each read that waited more than its most, with the least it waited.
fn over(asked: &[(Asked, [u128; 2])], least: &[[u128; 2]]) -> Vec<(Asked, [u128; 2], [u128; 2])> {
    let each = asked.iter().zip(least);
    each.filter(|((_, most), least)| least[0] > most[0] || least[1] > most[1])
        .map(|((asked, most), least)| (*asked, *most, *least))
        .collect()
}

/// A space in which `count` of 600 entities are named by another.
async fn written(count: i32) -> Result<Origin> {
    let origin = Origin::counting().await?;
    let mut author = Notebook::on(origin.writer.clone(), origin.branch.clone())?;
    author.submit(CLAIMS).await?;
    let pad = "p".repeat(160);
    let mut facts = String::from("(assert (c:1 :c/label* \"done\"))");
    for at in 0..600 {
        facts += &format!(
            "(assert (x:{at} :k/w* \"done\")) (assert (x:{at} :k/one \"done\")) (assert (x:{at} :fill/v \"{at}{pad}\"))"
        );
        if at % (600 / count) == 0 {
            facts += &format!("(assert (c:1 :c/x* x:{at}))");
        }
    }
    author.submit(&facts).await?;
    let newer: Vec<String> = (0..600)
        .map(|at| format!("(assert (x:{at} :k/w* :done)) (assert (x:{at} :k/two :done))"))
        .collect();
    author.submit(&newer.join(" ")).await?;
    Ok(origin)
}

/// How often a replica that holds no block waits for `read`, or for what denies
/// it, fetching `ahead` or on demand.
async fn trips(
    origin: &Origin,
    count: i32,
    (read, denied): (&str, bool),
    ahead: bool,
) -> Result<u128> {
    let form = match denied {
        true => format!("(unless {read})"),
        false => read.to_string(),
    };
    let (reader, branch) = origin.replica().await?;
    if !ahead {
        let queue = Provider::<Speculation>::execute(&reader, ()).await;
        queue.set_budget(FetchBudget::ZERO);
    }
    let mut notebook = Notebook::on(reader, branch)?;
    notebook.reopen(&[CLAIMS])?;
    let select =
        format!("(query (deduce (my:row :my/row* [?x])) (c:1 :c/x* ?x) (c:1 :c/label* ?v) {form})");
    simulation::lockstep(true);
    simulation::reset_tally();
    let started = tokio::time::Instant::now();
    let rows = notebook.submit(&select).await;
    let trips = started.elapsed().as_millis();
    simulation::lockstep(false);
    let kept = if denied { 0 } else { count };
    assert_eq!(rows?.0.len(), kept as usize, "{count} {form}");
    Ok(trips)
}
