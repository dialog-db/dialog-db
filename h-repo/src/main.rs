//! Review of #2404: whether a branch takes each fold body given on stdin (what
//! `zz_fold write` prints), committed as a rule; then notation documents given
//! as arguments, each submitted to a new branch, with the bodies they store.
use futures_util::StreamExt as _;
use std::io::BufRead as _;

use dialog_notation::{Analyzer, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::DeductiveRule;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    if std::env::args().len() == 1 {
        for line in std::io::stdin().lock().lines() {
            let line = line?;
            let Some((what, hex)) = line.split_once(' ') else { continue };
            if hex.starts_with('{') {
                let rule = serde_json::from_str::<dialog_query::rule::DeduceDescriptor>(hex)?.compile()?;
                #[allow(deprecated)]
                let done = branch.transaction().assert(rule).commit().publish().perform(&operator).await;
                println!("{what}: {}", match done { Ok(_) => "taken".into(), Err(error) => format!("refused: {error}") });
                continue;
            }
            let body: Vec<u8> = (0..hex.len() / 2).map(|at| u8::from_str_radix(&hex[2 * at..2 * at + 2], 16)).collect::<Result<_, _>>()?;
            let rule = DeductiveRule::decode(&body).map_err(anyhow::Error::msg)?;
            #[allow(deprecated)]
            let done = branch.transaction().assert(rule).commit().publish().perform(&operator).await;
            println!("{what}: {}", match done { Ok(_) => "taken".into(), Err(error) => format!("refused: {error}") });
        }
        return Ok(());
    }
    for (at, text) in std::env::args().skip(1).enumerate() {
        let branch = repo.branch(format!("b{at}")).open().perform(&operator).await?;
        let mut analyzer = Analyzer::new()?;
        let checked = dialog_notation::check(&analyzer, &branch, &text, &operator).await?;
        match apply(&mut analyzer, &branch, &checked, &operator).await {
            Ok(_) => {
                println!("taken: {text}");
                let facts: Vec<_> = dialog_repository::Branch::claims(&branch)
                    .select(dialog_corpus::Selector::new().the("dialog.rule/source".parse()?)).perform(&operator).await?.collect().await;
                for fact in facts {
                    let fact = fact?;
                    if let dialog_corpus::Value::Bytes(body) = fact.value()? {
                        let hex: String = body.iter().map(|it| format!("{it:02x}")).collect();
                        println!("  body {hex}");
                    }
                }
            },
            Err(error) => println!("refused: {error}: {text}"),
        }
    }
    Ok(())
}
