//! Runs the programs of a file and prints what each answers, asserting
//! nothing (#1346). `== title` starts a case on two new replicas; a line
//! `--` ends a submission; `@main` and `@other` say which replica speaks,
//! `@pull` pulls the other's branch into it, `@fresh` gives it an analyzer
//! that read nothing.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::Error;
use dialog_repository::Download;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

fn short(text: &str) -> String {
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    line.chars().take(420).collect()
}

async fn said(notebook: &mut Notebook, text: &str) {
    println!("$   > {}", short(text));
    match notebook.submitted(text).await {
        Ok((rows, said)) => {
            println!("$     rows {}", short(&format!("{rows:?}")));
            for diagnostic in said {
                println!("$     says {}", short(&diagnostic.message));
            }
        }
        Err(error) => println!(
            "$     REFUSED {} | {}",
            short(&format!("{:?}", error.downcast_ref::<Error>())),
            short(&format!("{error:#}"))
        ),
    }
}

#[dialog_common::test]
async fn zz_programs() -> Result<()> {
    let text = std::fs::read_to_string(std::env::var("PROGRAMS")?)?;
    for case in text.split("\n== ").skip(1) {
        let (title, body) = case.split_once('\n').unwrap_or((case, ""));
        println!("$ == {title}");
        let (main, other) = Notebook::open_two().await?;
        let mut both = [main, other];
        let mut at = 0;
        let mut pending = String::new();
        for line in body.lines().chain(["--"]) {
            let command = line.trim();
            if !command.starts_with('@') && command != "--" {
                pending += line;
                pending += "\n";
                continue;
            }
            if !pending.trim().is_empty() {
                said(&mut both[at], &pending).await;
            }
            pending.clear();
            match command {
                "@main" => at = 0,
                "@other" => at = 1,
                "@pull" => {
                    let from = both[1 - at].branch.clone();
                    let into = &mut both[at];
                    let pulled = into
                        .branch
                        .pull(Download::MinimalRanges)
                        .from(&from)
                        .perform(&into.operator)
                        .await;
                    println!("$     pulled {}", pulled.is_ok());
                    if let Err(error) = pulled {
                        println!("$     {}", short(&error.to_string()));
                    }
                }
                "@fresh" => {
                    let old = &both[at];
                    both[at] = Notebook::on(old.operator.clone(), old.branch.clone())?;
                    println!("$     a fresh analyzer");
                }
                _ => {}
            }
        }
    }
    Ok(())
}
