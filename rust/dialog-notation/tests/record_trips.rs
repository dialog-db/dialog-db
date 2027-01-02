//! What a record or a listing read whole costs a replica that holds none of
//! its blocks: held to the type its concept says (#1891) it waits for no more
//! round trips, and fetches no more blocks, than read as `any`.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the reads answer is held on
//! both by `record_reads.rs`.
#![cfg(not(target_arch = "wasm32"))]

use anyhow::Result;
use dialog_capability::Provider;
use dialog_corpus::{FetchBudget, Speculation};
use dialog_remote_fs::simulation;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[path = "support/replicas.rs"]
mod replicas;
use replicas::Origin;

/// Each relation under a concept of its type and under one of `any`.
const CONCEPTS: &str = "(concept :c/of :the up.c/of :as entity)
    (concept :r/is :the up.r/is :as {:x text :n natural})
    (concept :r/any :the up.r/is :as any)
    (concept :l/is :the up.l/is :as #[:a :b])
    (concept :l/any :the up.l/is :as any)
    (concept :fill/v :the up.fill/v :as text)";

const SUBJECTS: usize = 1_000;

#[tokio::test(start_paused = true)]
async fn it_reads_a_typed_record_whole_for_what_any_value_takes() -> Result<()> {
    let origin = Origin::counting().await?;
    let mut author = Notebook::on(origin.writer.clone(), origin.branch.clone())?;
    author.submit(CONCEPTS).await?;
    let pad = "p".repeat(160);
    let mut older = String::new();
    let mut newer = String::new();
    for at in 0..SUBJECTS {
        // The newest value of every third subject is of another type. Every
        // sixth holds one of the type beneath it, which a typed read has to
        // look further back for.
        let (record, case) = match at % 3 {
            0 => ("{:x 7}".to_string(), ":z"),
            _ => (format!("{{:x \"{at}\" :n {at}}}"), ":a"),
        };
        if at % 6 == 0 {
            older += &format!(
                "(assert (x:{at} :r/any {{:x \"old\" :n 1}})) (assert (x:{at} :l/any :b))"
            );
        }
        let (into, star) = if at % 6 == 0 {
            (&mut newer, "*")
        } else {
            (&mut older, "")
        };
        *into += &format!(
            "(assert (x:{at} :r/any{star} {record})) (assert (x:{at} :l/any{star} {case}))"
        );
        older += &format!("(assert (x:{at} :fill/v \"{at}{pad}\"))");
        if at % 25 == 0 {
            older += &format!("(assert (c:1 :c/of* x:{at}))");
        }
    }
    author.submit(&older).await?;
    author.submit(&newer).await?;
    for relation in [":r", ":l"] {
        // The subjects each answers, read as `any` and as the type.
        for (place, before, after, answered) in [
            ("all", "", "", [1_000, 833]),
            ("a few", "(c:1 :c/of* ?s)", "", [40, 33]),
            ("under unless", "(c:1 :c/of* ?s) (unless", ")", [0, 7]),
        ] {
            for ahead in [true, false] {
                let mut costs = Vec::new();
                for word in ["any", "is"] {
                    let (reader, branch) = origin.replica().await?;
                    if !ahead {
                        let queue = Provider::<Speculation>::execute(&reader, ()).await;
                        queue.set_budget(FetchBudget::ZERO);
                    }
                    let mut notebook = Notebook::on(reader, branch)?;
                    notebook.reopen(&[CONCEPTS])?;
                    let value = if after.is_empty() { "?v" } else { "_" };
                    let select = asking(&format!("{before} (?s {relation}/{word} {value}){after}"));
                    simulation::lockstep(true);
                    simulation::reset_tally();
                    let started = tokio::time::Instant::now();
                    let rows = notebook.submit(&select).await;
                    let trips = started.elapsed().as_millis();
                    let fetched = simulation::tally().total().0;
                    simulation::lockstep(false);
                    costs.push((rows?.0.len(), trips, fetched));
                }
                let [(any, any_trips, any_blocks), (typed, trips, blocks)] = costs[..] else {
                    unreachable!("each is read twice")
                };
                let read = format!("{relation}, {place}, ahead {ahead}: {costs:?}");
                assert_eq!([any, typed], answered, "{read}");
                assert!(trips <= any_trips && blocks <= any_blocks, "{read}");
            }
        }
    }
    Ok(())
}
