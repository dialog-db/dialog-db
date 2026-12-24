#![allow(unused_imports, dead_code)]
//! The election and determination table of
//! `design/notation-integration.md` §3, "What a read elects", one test a
//! row. Each asserts what the read answers (after a second layer's or a
//! second replica's value where that applies) and what follows for a
//! view's row: a value the read elects one of is not part of the row's
//! identity, so a change of it is an `Edit::Set` in place, and a second
//! value written concurrently never makes a subscription fail.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result, bail};
use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::{Edit, Mount};
use dialog_notation::view::shape::{ShapeError, Subscription, ValueHost};
use dialog_notation::{Analyzer, Error, Step, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, LayerDeclaration, LayerType, Stack};
use dialog_storage::provider::storage::VolatileSpace;

type Operator = Peer<VolatileSpace, Session>;

/// A replica: a branch, a stack over it with two durable layers,
/// `memory:a` and `memory:b`, and the analyzer of what was submitted.
struct Replica {
    operator: Operator,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    /// One replica, `text` installed.
    async fn open(text: &str) -> Result<Self> {
        let mut replicas = Self::open_many(&["main"], text).await?;
        replicas.pop().context("a replica")
    }

    /// A replica on each branch `names` names, of one repository, each
    /// with `text` installed.
    async fn open_many(names: &[&str], text: &str) -> Result<Vec<Self>> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let mut opened = Vec::new();
        for name in names {
            let branch = repo.branch(*name).open().perform(&operator).await?;
            branch
                .transaction()
                .assert(LayerDeclaration::new(
                    "memory:a".parse()?,
                    LayerType::Branch,
                ))
                .assert(LayerDeclaration::new(
                    "memory:b".parse()?,
                    LayerType::Branch,
                ))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            branch.refresh(&operator).await?;
            let stack = branch.stack().perform(&operator).await?;
            let mut replica = Replica {
                operator: operator.clone(),
                branch,
                stack,
                analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
            };
            replica.write(text).await?;
            opened.push(replica);
        }
        Ok(opened)
    }

    /// `text` checked and committed through the stack.
    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = check(&mut self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let (transaction, _) = stage(self.stack.transaction(), &checked, &self.operator).await?;
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    /// The rows `select` answers, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        Ok(self.warned(select).await?.0)
    }

    /// The rows `select` answers, sorted, and what is said of what its
    /// read left out.
    async fn warned(&self, select: &str) -> Result<(Vec<String>, Vec<String>)> {
        let checked = check(&mut self.analyzer.clone(), select);
        if let Some(refused) = checked.refusals().next() {
            bail!("{select}: {}", refused.message);
        }
        let mut rows = Vec::new();
        let answers = dialog_notation::answer(&self.stack, &checked, &self.operator).await;
        for form in answers.forms {
            let answered = form.answered?;
            rows.extend(answered.iter().map(ToString::to_string));
        }
        rows.sort();
        let warned = answers.diagnostics.into_iter();
        Ok((rows, warned.map(|warning| warning.message).collect()))
    }

}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zz_gen() -> Result<()> {
    let text = std::fs::read_to_string(std::env::var("ZZ_IN")?)?;
    let blocks: Vec<String> = text.split("\n----\n").map(str::to_string).collect();
    let mut out = String::new();
    for block in blocks {
        let (mut program, mut asks, mut title) = (Vec::new(), Vec::new(), String::new());
        let mut writes: Vec<String> = Vec::new();
        for line in block.lines() {
            if let Some(ask) = line.strip_prefix("? ") { asks.push(ask.to_string()) }
            else if let Some(name) = line.strip_prefix("# ") { title = name.to_string() }
            else if let Some(write) = line.strip_prefix("!") { writes.push(write.to_string()) }
            else { program.push(line) }
        }
        let program = program.join("\n");
        let mut replica = match Replica::open(&program).await {
            Ok(replica) => replica,
            Err(error) => { out += &format!("{title} | OPEN | {}\n", format!("{error:#}").replace('\n', " ").rsplit(": ").next().unwrap_or("")); continue }
        };
        let mut standing = Vec::new();
        for ask in &asks {
            let checked = check(&mut replica.analyzer.clone(), ask);
            let query = checked.steps().iter().find_map(|step| match step {
                Step::Query(query) => Some((**query).clone()),
                _ => None,
            });
            if let Some(query) = query
                && let Ok(kept) = Live::over(replica.stack.clone()).standing(query) { standing.push((ask.clone(), kept, Vec::<String>::new())); }
        }
        for (ask, kept, rows) in &mut standing { match kept.poll(&replica.operator).await { Ok(Some(now)) => *rows = now.iter().map(ToString::to_string).collect(), Ok(None) => {}, Err(error) => out += &format!("{title} | STANDING {ask} at 0 | ERR {error:#}\n") } }
        for (nth, write) in writes.iter().enumerate() {
            replica.write(write).await?;
            for (ask, kept, held) in &mut standing {
                let polled = match kept.poll(&replica.operator).await {
                    Ok(Some(now)) => { *held = now.iter().map(ToString::to_string).collect(); held.sort(); Ok(()) }
                    Ok(None) => Ok(()),
                    Err(error) => Err(error),
                };
                let left = kept.left_out().len();
                let held = match polled { Ok(()) => format!("{held:?}"), Err(error) => format!("ERR {error:#}") };
                let (fresh, warned) = match replica.warned(ask).await { Ok((rows, warned)) => (format!("{rows:?}"), warned), Err(error) => (format!("ERR {error:#}"), Vec::new()) };
                if left != warned.len() { out += &format!("{title} | REPORTS {ask} after {} {write} | kept {left} fresh {} {:?}\n", nth + 1, warned.len(), warned.first().map(|w| w.chars().take(160).collect::<String>())); }
                if warned.iter().any(|warned| warned.contains("set aside") || warned.contains("cycle")) { out += &format!("{title} | SETASIDE {ask}\n"); }
                if held != fresh { out += &format!("{title} | STANDING {ask} after {} {write} | held {held} fresh {fresh}\n", nth + 1).replace("\n", " "); out.push('\n'); }
            }
        }
        for ask in asks {
            let said = match replica.warned(&ask).await {
                Ok((rows, warned)) => format!("{rows:?} ~ {warned:?}"),
                Err(error) => format!("ERR {error:#}").replace('\n', " "),
            };
            out += &format!("{title} | {ask} | {said}\n");
        }
    }
    std::fs::write(std::env::var("ZZ_OUT")?, out)?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zz_dump() -> Result<()> {
    if std::env::var("ZZ_DUMP").is_err() { return Ok(()); }
    let mut analyzer = Analyzer::new()?;
    let text = std::fs::read_to_string(std::env::var("ZZ_IN")?)?;
    for block in text.split("\n----\n") {
        let text: String = block.lines().filter(|l| !l.starts_with(['#','?','!'])).collect::<Vec<_>>().join("\n");
        let checked = check(&mut analyzer, &text);
        for refused in checked.refusals() { println!("REFUSED {}", refused.message); }
        for step in checked.steps() { println!("STEP {step:?}\n"); }
    }
    Ok(())
}
