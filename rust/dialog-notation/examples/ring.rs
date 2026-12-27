//! #1363: inductive rules in a ring, on two open stacks of one upstream.
//! Not for landing. `cargo run -p dialog-notation --example ring -- RUNS`
//! says how often each outcome came. `control` is a ring of one: its rule has
//! to fire on what a sync brings, or the rest of the table says nothing.
#![allow(deprecated)]
use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, answer, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Download, Stack};
use dialog_storage::provider::storage::VolatileSpace;

const CLAIMS: &str = "(claim :doc/tag :the xyz.doc/tag :as text) (claim :doc/at :the xyz.doc/at :as text) (claim :doc/copy :the xyz.doc/copy :as text)";
const R1: &str =
    r#"(induce {:when #{(?t :doc/tag ?x) (?x = "w") (?y = "v")} :assert #{(?t :doc/tag ?y)}})"#;
const R2: &str =
    r#"(induce {:when #{(?t :doc/tag ?x) (?x = "v") (?y = "w")} :assert #{(?t :doc/tag ?y)}})"#;

type Env = Peer<VolatileSpace, Session>;

async fn write(branch: &Stack, env: &Env, text: &str) -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    analyzer.applied(&claims);
    let checked = check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("{text}: {}", refused.message);
    }
    let (transaction, _) = stage(branch.transaction(), &analyzer, &checked, env)
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    transaction
        .commit()
        .publish()
        .perform(env)
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(())
}

async fn read(branch: &Stack, env: &Env) -> Result<String> {
    let mut analyzer = Analyzer::new()?;
    analyzer.applied(&check(&analyzer, CLAIMS));
    let checked = check(&analyzer, "(select (doc:1 :doc/tag ?x))");
    let mut out = String::new();
    for form in answer(branch, &checked, env).await.forms {
        for row in form.answered? {
            out.push_str(&row.to_string());
        }
    }
    Ok(out
        .trim_start_matches("(doc:1 :doc/tag ")
        .trim_end_matches(')')
        .to_string())
}

async fn sync(branch: &Stack, env: &Env) -> Result<()> {
    branch.sync(Download::MinimalRanges).perform(env).await?;
    Ok(())
}

const R3: &str =
    r#"(induce {:when #{(?t :doc/tag ?x) (?x = "v") (?y = "x")} :assert #{(?t :doc/tag ?y)}})"#;
const R4: &str =
    r#"(induce {:when #{(?t :doc/tag ?x) (?x = "x") (?y = "w")} :assert #{(?t :doc/tag ?y)}})"#;
const COPY: &str = r#"(induce {:when #{(?t :doc/tag ?x)} :assert #{(?t :doc/copy ?x)}})"#;
const BACK: &str = r#"(induce {:when #{(?t :doc/copy ?x)} :assert #{(?t :doc/tag ?x)}})"#;

async fn aside(branch: &Stack, env: &Env) -> Result<Vec<String>> {
    let mut analyzer = Analyzer::new()?;
    analyzer.applied(&check(
        &analyzer,
        "(claim :r/aside* :the dialog.rule/set-aside :as any)",
    ));
    let mut out = Vec::new();
    for layer in ["", " :in _"] {
        let checked = check(&analyzer, &format!("(select (?r :r/aside* ?x{layer}))"));
        for form in answer(branch, &checked, env).await.forms {
            match form.answered {
                Ok(rows) => out.extend(
                    rows.iter()
                        .map(|row| row.to_string().chars().take(24).collect::<String>()),
                ),
                Err(error) => out.push(error.to_string()),
            }
        }
    }
    out.sort();
    out.dedup();
    Ok(out)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut seen: std::collections::BTreeMap<String, usize> = Default::default();
    let seeds: usize = std::env::args()
        .nth(1)
        .and_then(|n| n.parse().ok())
        .unwrap_or(10);
    for (ring, one, two) in [
        ("control", R1.to_string(), COPY.to_string()),
        ("two", R1.to_string(), R2.to_string()),
        ("three", format!("{R1} {R3}"), R4.to_string()),
        ("two+copy", format!("{R1} {COPY}"), R2.to_string()),
        ("copies", COPY.to_string(), BACK.to_string()),
    ] {
        for way in ["local", "whole", "merge"] {
            for (first, second) in [("w", "v"), ("w", "w"), ("w", "x")] {
                for _ in 0..seeds {
                    let said = match case(way, &one, &two, first, second).await {
                        Ok(said) => said,
                        Err(error) => format!("ERR {error}"),
                    };
                    *seen
                        .entry(format!("{ring} {way} ({first}, {second}): {said}"))
                        .or_default() += 1;
                }
            }
        }
    }
    for (said, count) in seen {
        println!("{count:>3} {said}");
    }
    Ok(())
}

async fn case(way: &str, one: &str, two: &str, first: &str, second: &str) -> Result<String> {
    let (env, profile) = test_session_with_peer().await;
    let repo = test_repo(&env, &profile).await;
    let hub = repo.branch("hub").open().perform(&env).await?;
    let a = repo.branch("a").open().perform(&env).await?;
    let b = repo.branch("b").open().perform(&env).await?;
    write(
        &hub.stack().perform(&env).await?,
        &env,
        &format!("{CLAIMS} (assert (doc:9 :doc/at \"here\"))"),
    )
    .await?;
    for branch in [&a, &b] {
        branch.set_upstream(&hub).perform(&env).await?;
    }
    let (a_branch, b_branch) = (a, b);
    let a = a_branch.stack().perform(&env).await?;
    let b = b_branch.stack().perform(&env).await?;
    let tag = |value: &str| format!("(assert (doc:1 :doc/tag \"{value}\"))");
    match way {
        "local" => {
            write(&a, &env, &format!("{CLAIMS} {one} {two}")).await?;
            sync(&a, &env).await?;
            sync(&b, &env).await?;
            write(&a, &env, &tag(first)).await?;
            write(&b, &env, &tag(second)).await?;
        }
        "whole" => {
            write(&b, &env, &tag(second)).await?;
            write(&a, &env, &format!("{CLAIMS} {one} {two}")).await?;
            write(&a, &env, &tag(first)).await?;
            sync(&a, &env).await?;
        }
        _ => {
            write(&a, &env, &format!("{CLAIMS} {one}")).await?;
            write(&a, &env, &tag(first)).await?;
            write(&b, &env, &format!("{CLAIMS} {two}")).await?;
            write(&b, &env, &tag(second)).await?;
        }
    }
    let mut moved = 0;
    for round in 0..12 {
        for (branch, of) in [(&a, &a_branch), (&b, &b_branch)] {
            of.refresh(&env).await?;
            let before = of.revision();
            sync(branch, &env).await?;
            of.refresh(&env).await?;
            if of.revision() != before {
                moved = round + 1;
            }
        }
    }
    let (left, right) = (read(&a, &env).await?, read(&b, &env).await?);
    let (one, two) = (aside(&a, &env).await?, aside(&b, &env).await?);
    Ok(format!(
        "{} {left}{right} aside {one:?} {}",
        if moved > 9 { "NEVER RESTS" } else { "rests" },
        if one == two {
            "alike".to_string()
        } else {
            format!("{two:?}")
        }
    ))
}
