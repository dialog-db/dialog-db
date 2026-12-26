//! Times what a host opening a branch does with a peer's claims of the
//! author's own names over the author's own attributes (#1863, #1605).
//!
//! The author has `CONCEPTS` concepts of one relation, each over a name of its
//! own. A peer claims each name over `TURNS` of the author's other attributes,
//! each claim a document. `AWAY=1` puts the peer's claims over attributes no
//! rule reads instead.
//!
//! CONCEPTS=16 TURNS=15 cargo run --release -p dialog-notation --example landed_crosswise
#![allow(deprecated)]

use std::time::Instant;

use anyhow::{Result, ensure};
use dialog_notation::{Analyzer, apply, check, landed};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

fn count(name: &str, default: usize) -> Result<usize> {
    Ok(std::env::var(name).map_or(Ok(default), |count| count.parse())?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let concepts = count("CONCEPTS", 16)?;
    let turns = count("TURNS", 15)?;
    let away = std::env::var_os("AWAY").is_some();
    let (operator, peer) = test_session_with_peer().await;
    let repository = test_repo(&operator, &peer).await;
    let branch = repository.branch("main").open().perform(&operator).await?;
    let mut documents = Vec::new();
    let mut author = Analyzer::new()?;
    for at in 0..concepts {
        for text in [
            format!("(claim (:n/a{at} text) :zz.mine/a{at})"),
            format!("(concept (?t :u/r ?p) (?t :n/a{at} ?p))"),
        ] {
            let checked = check(&author, &text);
            ensure!(checked.refusals().next().is_none(), "{text}");
            apply(&mut author, &branch, &checked, &operator).await?;
            documents.push(text);
        }
    }
    for turn in 1..=turns {
        for at in 0..concepts {
            let over = match away {
                true => format!("zz.peer{turn}/a{at}"),
                false => format!("zz.mine/a{}", (at + turn) % concepts),
            };
            let text = format!("(claim (:n/a{at} text) :{over})");
            let mut one = Analyzer::new()?;
            let checked = check(&one, &text);
            ensure!(checked.refusals().next().is_none(), "{text}");
            apply(&mut one, &branch, &checked, &operator).await?;
            documents.push(text);
        }
    }
    let texts: Vec<&str> = documents.iter().map(String::as_str).collect();
    let mut opened = Analyzer::new()?;
    let start = Instant::now();
    let told = landed(&mut opened, &branch, &texts, &operator).await?;
    let took = start.elapsed();
    let aside = told
        .iter()
        .filter(|document| document.refusals().next().is_some())
        .count();
    println!(
        "{concepts} concepts, {} claims of a peer: {took:?}, {aside} documents set aside",
        turns * concepts
    );
    Ok(())
}
