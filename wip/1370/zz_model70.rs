#![allow(deprecated)]
#![cfg(not(target_arch = "wasm32"))]
use anyhow::{Result, bail};
use dialog_notation::{Analyzer, Step, answer, apply, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::{Branch, Download, Stack};
use std::collections::BTreeMap;

async fn scenario(body: &str) -> Result<String> {
    let (op, profile) = test_session_with_peer().await;
    let repo = test_repo(&op, &profile).await;
    let main = repo.branch("main").open().perform(&op).await?;
    let mut books: BTreeMap<String, (Branch, Option<Stack>)> = BTreeMap::new();
    books.insert("main".into(), (main.clone(), None));
    let (mut on, mut out, mut analyzer) = ("main".to_string(), String::new(), Analyzer::new()?);
    for part in body.split("\n---").map(str::trim).filter(|p| !p.is_empty()) {
        if let Some(name) = part.strip_prefix("!on ") {
            on = name.into();
            if !books.contains_key(name) {
                let branch = repo.branch(name).open().perform(&op).await?;
                branch.set_upstream(&main).perform(&op).await?;
                books.insert(on.clone(), (branch, None));
            }
            books[&on].0.refresh(&op).await?;
            continue;
        }
        let (branch, stack) = books.get_mut(&on).unwrap();
        if part == "!pull" { branch.pull(Download::MinimalRanges).perform(&op).await?; continue; }
        if part == "!alone" { *stack = None; continue; }
        if part == "!stack" { *stack = Some(branch.stack().perform(&op).await?); continue; }
        let checked = check(&mut analyzer, part);
        if let Some(r) = checked.refusals().next() { bail!("refused: {}: {part}", r.message); }
        if part.starts_with("!") { bail!("unknown {part}"); }
        let writes = checked.steps().iter().any(|s| !matches!(s, Step::Query(_) | Step::Subscribed(_)));
        let answers = match stack {
            None => apply(branch, &checked, &op).await?.answers,
            Some(stack) => {
                if writes {
                    let (tx, _) = stage(stack.transaction(), &checked, &op).await?;
                    tx.commit().publish().perform(&op).await?;
                    branch.refresh(&op).await?;
                }
                answer(stack, &checked, &op).await
            }
        };
        if part.starts_with("(select") {
            let mut rows = vec![];
            for form in answers.forms { rows.extend(form.answered?.iter().map(ToString::to_string)); }
            out += &format!("ROWS {rows:?}\n");
        }
        for step in checked.steps() { if let Step::Deduce(rule) = step { out += &format!("RULE {}\n", rule.this()); } }
    }
    Ok(out)
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model() -> Result<()> {
    let text = std::fs::read_to_string(std::env::var("PROBE")?)?;
    let mut all = String::new();
    for part in format!("\n{text}").split("\n## ").filter(|p| !p.trim().is_empty()) {
        let (name, body) = part.split_once('\n').unwrap();
        let said = scenario(body).await.unwrap_or_else(|e| format!("FAILED {e:#}\n"));
        all += &format!("## {name}\n{said}");
    }
    Ok(std::fs::write(std::env::var("PROBE_OUT")?, all)?)
}
