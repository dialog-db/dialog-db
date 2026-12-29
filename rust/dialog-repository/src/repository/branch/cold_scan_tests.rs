//! A scan over a replica that holds none of the tree: a value in a block of
//! its own is fetched ahead of the row that is due, and the facts whose value
//! is in their entry wait for no fetch but the ones before them.

use anyhow::Result;
use dialog_capability::Provider;
use dialog_corpus::{Changes, FactView, FetchBudget, Selector, Speculation, Value};
use dialog_peer::helpers::Seed;
use futures_util::TryStreamExt as _;

use super::cold_lookup_tests::{fact, replica_of};
use crate::helpers::Order;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The facts upstream holds: how many, of which every so many is long, and
/// the round trips a scan of them takes.
struct Held {
    facts: usize,
    long: usize,
    trips: usize,
}

const fn held(facts: usize, long: usize, trips: usize) -> Held {
    Held { facts, long, trips }
}

const HELD: [Held; 7] = [
    held(1, 1, 3),
    held(1, 2, 2),
    held(3, 2, 3),
    held(12, 3, 3),
    held(40, 1, 5),
    held(400, 7, 21),
    held(400, 401, 2),
];

impl Held {
    /// The value of the fact at `at`. The first is short where there is
    /// another, so a long one waits between two that are finished.
    fn value(&self, at: usize) -> Value {
        let value = format!("{at:0>5}");
        Value::String(match (at + 1) % self.long {
            0 => value.repeat(2_000),
            _ => value,
        })
    }
}

#[dialog_common::test]
async fn it_fetches_the_long_values_of_a_scan_together_on_demand() -> Result<()> {
    scans_in_its_trips(FetchBudget::ZERO).await
}

#[dialog_common::test]
async fn it_fetches_the_long_values_of_a_scan_together_reading_ahead() -> Result<()> {
    scans_in_its_trips(FetchBudget::default()).await
}

/// Scans each of [`HELD`], whichever answer comes first.
async fn scans_in_its_trips(budget: FetchBudget) -> Result<()> {
    for held in HELD {
        for order in Order::ALL {
            let (env, branch) = replica_of(&Seed::new(2264), async |upstream, operator| {
                let facts = (0..held.facts)
                    .map(|at| fact("doc/body", &format!("id:{at:0>5}"), held.value(at)))
                    .collect::<Result<Changes>>()?;
                let written = upstream.transaction().integrate(facts).commit();
                written.publish().perform(operator).await?;
                Ok(())
            })
            .await?;
            Provider::<Speculation>::execute(&env, ())
                .await
                .set_budget(budget);
            let selector = Selector::new().the("doc/body".parse()?);
            let read = async {
                let rows = branch.claims().select(selector).perform(&env).await?;
                let rows: Vec<FactView> = rows.try_collect().await?;
                let row = |row: &FactView| anyhow::Ok((row.entity()?.to_string(), row.value()?));
                rows.iter().map(row).collect::<Result<Vec<_>>>()
            };
            let (rows, rounds) = env.rounds(order, read).await;
            let expected: Vec<(String, Value)> = (0..held.facts)
                .map(|at| (format!("id:{at:0>5}"), held.value(at)))
                .collect();
            assert!(rows? == expected, "every fact, in the order of the scan");
            let Held { facts, long, trips } = held;
            assert_eq!(
                rounds.len(),
                trips,
                "{facts} facts, every {long} long, {order:?}: {rounds:?}"
            );
        }
    }
    Ok(())
}
