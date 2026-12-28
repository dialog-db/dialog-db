//! A live query that finds a value whose entity it does not name answers a
//! change from what its last answer read. To look up the values that moved,
//! or each row's, fetches blocks no answer had (#2233).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::live::Live;
use dialog_repository::Download;
use dialog_repository::helpers::{Counting, Order};
use std::fmt::Write as _;

#[path = "support/replicas.rs"]
mod replicas;
use replicas::Origin;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CONCEPTS: &str = "(concept :game/score :the app.game/score :as natural)
(concept :prize/at :the app.prize/at :as natural)";

/// The trips one changed score costs a live `read`, beside `games` games and
/// as many prizes, of which three are at a score. It then answers `standing`
/// rows.
async fn trips(read: &str, games: usize, standing: usize) -> Result<usize> {
    let origin = Origin::new().await?;
    let mut book = Notebook::on(origin.writer.clone(), origin.branch.clone())?;
    book.submit(CONCEPTS).await?;
    let mut facts = String::new();
    for at in 0..games {
        let prize = if at < 3 { at } else { at + 10 * games };
        writeln!(facts, "(assert (game:{at} :game/score {at}))")?;
        writeln!(facts, "(assert (prize:{at} :prize/at {prize}))")?;
    }
    book.submit(&facts).await?;
    let (reader, branch) = origin.replica().await?;
    let env = Counting::new(reader.clone()).on_demand();
    let mut live = Live::new(branch.clone()).standing(book.select(read)?)?;
    live.poll(&env).await?.context("the first answer")?;

    book.submit(&format!("(assert (game:1 :game/score {}))", 2 * games))
        .await?;
    let pushed = origin.branch.push().perform(&origin.writer).await?;
    pushed.context("the change is pushed")?;
    let pulled = branch.pull(Download::MinimalRanges).perform(&reader);
    pulled.await?.context("the replica adopts it")?;
    let (rows, rounds) = env.rounds(Order::ALL[0], live.poll(&env)).await;
    assert_eq!(rows?.context("another answer")?.iter().count(), standing);
    Ok(rounds.len())
}

#[dialog_common::test]
async fn it_answers_a_value_that_moved_by_what_it_read() -> Result<()> {
    let read = "(select (?p :prize/at ?n) (?g :game/score ?n))";
    let trips = trips(read, 1000, 2).await?;
    assert!(trips <= 4, "{trips} trips");
    Ok(())
}

#[dialog_common::test]
async fn it_answers_a_value_denied_no_longer_by_what_it_read() -> Result<()> {
    let read = "(select (?p :prize/at ?n) (unless (_ :game/score ?n)))";
    let trips = trips(read, 1000, 998).await?;
    assert!(trips <= 4, "{trips} trips");
    Ok(())
}
