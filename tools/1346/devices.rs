#![allow(deprecated, dead_code)]
//! Tonk's own rules on devices that sync: saves and clears of one cell, two
//! reports of one turn. `devices LIBRARY`, a file of one document.
use anyhow::{Context, Result, bail};
use dialog_notation::compiler::check;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Step, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, Download, Stack};
use dialog_storage::provider::storage::VolatileSpace;

struct Replica {
    operator: Peer<VolatileSpace, Session>,
    branch: Branch,
    repo: std::sync::Arc<dialog_repository::Repository<dialog_credentials::Credential>>,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    async fn open(text: &str) -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let mut replica = Replica {
            operator,
            branch,
            repo: std::sync::Arc::new(repo),
            stack,
            analyzer: Analyzer::new()?,
        };
        replica.write(text).await?;
        Ok(replica)
    }

    /// Another line, which has pulled what this one holds.
    async fn device(&self, name: &str) -> Result<Self> {
        let line = self.repo.branch(name).open().perform(&self.operator).await?;
        line
            .pull(Download::MinimalRanges)
            .from(&self.branch)
            .perform(&self.operator)
            .await?;
        Ok(Replica {
            operator: self.operator.clone(),
            branch: line.clone(),
            repo: self.repo.clone(),
            stack: line.stack().perform(&self.operator).await?,
            analyzer: self.analyzer.clone(),
        })
    }

    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let (transaction, _) = stage(
            self.stack.transaction(),
            &self.analyzer,
            &checked,
            &self.operator,
        )
        .await?;
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        self.analyzer.applied(&checked);
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    /// Pull what `other` holds into this line.
    async fn pull(&self, other: &Replica) -> Result<()> {
        self.branch
            .pull(Download::MinimalRanges)
            .from(&other.branch)
            .perform(&self.operator)
            .await?;
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    /// The rows `select` answers asked anew, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let checked = check(&self.analyzer, select);
        let mut rows = Vec::new();
        for form in dialog_notation::answer(&self.stack, &checked, &self.operator)
            .await
            .forms
        {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }

    /// `select`, kept current.
    fn keep(&self, select: &str) -> Result<Standing> {
        let query = check(&self.analyzer, select)
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Query(query) => Some((**query).clone()),
                _ => None,
            })
            .with_context(|| format!("{select} is kept"))?;
        Ok(Live::over(self.stack.clone()).standing(query)?)
    }

    /// The rows `kept` holds, `held` when a poll moved nothing.
    async fn poll(&self, kept: &mut Standing, held: &mut Vec<String>) -> Result<()> {
        if let Some(rows) = kept.poll(&self.operator).await? {
            *held = rows.iter().map(ToString::to_string).collect();
            held.sort();
        }
        Ok(())
    }
}



const CELL: &str = "(select (?c :table/cell {:content ?v}))";
const HELD: &str = "(select (c:1 :cell/content* ?v))";

fn edit(n: usize, to: &str) -> String {
    format!("(assert (cmd:{n} :table/edit-cell! {{:cell c:1 :content \"{to}\"}}))")
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let library = std::fs::read_to_string(std::env::args().nth(1).context("a library")?)?;
    let start = "(assert (c:1 :cell/sheet s:1 :cell/at \"A1\" :cell/content \"start\"))";
    for count in [2, 3] {
        let mut lost = Vec::new();
        for round in 0..12 {
            let mut lines = vec![Replica::open(&library).await?];
            lines[0].write(start).await?;
            for n in 1..count {
                let line = lines[0].device(&format!("d{n}")).await?;
                lines.push(line);
            }
            for (n, line) in lines.iter_mut().enumerate() {
                line.write(&edit(n, ["a", "b", "c"][n])).await?;
            }
            for n in 1..count {
                lines[0].pull(&lines[n]).await?;
            }
            let before = lines[0].rows(CELL).await?;
            let says = ["a", "b", "c", "new"][round % 4];
            lines[0].write(&edit(9, says)).await?;
            let after = lines[0].rows(CELL).await?;
            if after.len() != 1 || !after[0].contains(&format!("\"{says}\"")) {
                lost.push(format!("{before:?}, saved {says}: {after:?}, held {:?}", lines[0].rows(HELD).await?));
            }
            if round == 3 {
                lines[0].write("(assert (cmd:10 :table/clear-cell! {:cell c:1}))").await?;
                println!("{count} devices edit, sync, one saves \"new\" and clears the cell: the page shows {:?}, held {:?}",
                    lines[0].rows(CELL).await?, lines[0].rows(HELD).await?);
            }
        }
        println!("{count} devices: {} of 12 saves lost {lost:#?}", lost.len());
        let mut lines = vec![Replica::open(&library).await?];
        lines[0].write(start).await?;
        let line = lines[0].device("d1").await?;
        lines.push(line);
        lines[0].write(&edit(1, "ours")).await?;
        lines[1].write(&edit(2, "theirs")).await?;
        let theirs = lines.pop().context("two")?;
        lines[0].pull(&theirs).await?;
        lines[0].write("(assert (cmd:3 :table/clear-cell! {:cell c:1}))").await?;
        println!("two devices edit, sync, one clears the cell: the page shows {:?}", lines[0].rows(CELL).await?);
    }
    let mut one = Replica::open(&library).await?;
    one.write(start).await?;
    one.write(&format!("{} {}", edit(1, "first"), edit(2, "second"))).await?;
    println!("two edits in one document: shows {:?}, held {:?}", one.rows(CELL).await?, one.rows(HELD).await?);
    one.write("(assert (cmd:3 :table/clear-cell! {:cell c:1}))").await?;
    println!("  and then cleared: shows {:?}", one.rows(CELL).await?);
    // Two reports of one command read in one turn.
    let mut seen = std::collections::BTreeMap::<String, usize>::new();
    for _ in 0..30 {
        let mut one = Replica::open(&library).await?;
        one.write("(assert (cmd:1 :command/invoked! {:at 1.5 :concept x:y}))").await?;
        one.write("(assert (cmd:1 :invocation/invoked 1.5 :in :session)) (assert (cmd:1 :invocation/of x:y :in :session))").await?;
        let channel = one.stack.channel(&dialog_repository::channel_layer())?;
        for said in ["Creating", "Done"] {
            let of: dialog_corpus::Entity = "status:x".parse()?;
            channel.send(dialog_query::the!("xyz.tonk.state/reported").of(of).is(said.to_string()));
        }
        one.write("(assert (x:1 :cell/at \"B1\"))").await?;
        *seen.entry(format!("{:?}", one.rows("(select (status:x :state/status ?s :in :session))").await?)).or_default() += 1;
    }
    println!("two reports in one turn: {seen:?}");
    Ok(())
}
