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

#[tokio::test(start_paused = true)]
async fn it_waits_for_no_more_trips_than_a_read_of_every_type() -> Result<()> {
    // For each read, the trips it took before, fetching ahead and on demand.
    let before = |count: i32, absent: bool, derived: bool| match (count, absent, derived) {
        (3, _, _) => [4, 4],
        (_, true, _) => [5, 5],
        (_, false, false) => [4, 5],
        (_, false, true) => [11, 11],
    };
    for count in [3, 40] {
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
        for read in ["(?x :k/p ?v)", "(?x :k/d ?v)"] {
            let absent = format!("(unless {read})");
            for (form, ahead) in [
                (read, true),
                (read, false),
                (&absent, true),
                (&absent, false),
            ] {
                let (reader, branch) = origin.replica().await?;
                if !ahead {
                    let queue = Provider::<Speculation>::execute(&reader, ()).await;
                    queue.set_budget(FetchBudget::ZERO);
                }
                let mut notebook = Notebook::on(reader, branch)?;
                notebook.reopen(&[CLAIMS])?;
                let select = format!("(select [?x] (c:1 :c/x* ?x) (c:1 :c/label* ?v) {form})");
                simulation::lockstep(true);
                simulation::reset_tally();
                let started = tokio::time::Instant::now();
                let rows = notebook.submit(&select).await;
                let trips = started.elapsed().as_millis();
                simulation::lockstep(false);
                let rows = rows?.0.len();
                let kept = if form == read { count } else { 0 };
                assert_eq!(rows, kept as usize, "{count} {form}");
                let most = before(count, form != read, read.contains(":k/d"));
                let most = most[usize::from(!ahead)];
                assert!(
                    trips <= most,
                    "{count} {form}, ahead {ahead}: {trips} trips for {most}"
                );
            }
        }
    }
    Ok(())
}
