// A standing read of a recursive relation holds what the same read asked
// anew answers, also where a rule of the recursion reads rows that rules
// outside it derive: a change to what those are derived from moves the
// recursion with them (#1317).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result, bail};
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Step, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, Download, Stack};
use dialog_storage::provider::storage::VolatileSpace;

struct Replica {
    operator: Peer<VolatileSpace, Session>,
    branch: Branch,
    /// Another line of the repository, which holds nothing until
    /// [`sibling`](Replica::sibling).
    other: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    async fn open(text: &str) -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let other = repo.branch("other").open().perform(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let mut replica = Replica {
            operator,
            branch,
            other,
            stack,
            analyzer: Analyzer::new()?,
        };
        replica.write(text).await?;
        Ok(replica)
    }

    /// The other line, which has pulled what this one holds.
    async fn sibling(&self) -> Result<Self> {
        self.other
            .pull(Download::MinimalRanges)
            .from(&self.branch)
            .perform(&self.operator)
            .await?;
        Ok(Replica {
            operator: self.operator.clone(),
            branch: self.other.clone(),
            other: self.branch.clone(),
            stack: self.other.stack().perform(&self.operator).await?,
            analyzer: self.analyzer.clone(),
        })
    }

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
        let checked = check(&mut self.analyzer.clone(), select);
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
        let query = check(&mut self.analyzer.clone(), select)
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


const N: usize = 600;
const RULES: &str = "(claim (:d/next entity) :app.d/next)
(claim (:d/title* text) :app.d/title)
(claim (:d/hidden text) :app.d/hidden)
(claim (:r/t* text) :demo.r/t)
(deduce (?a :r/t* ?x) (?a :d/next ?b) (?b :r/t* ?x))";

#[dialog_common::test]
async fn bench() -> Result<()> {
    let read = "(select (?t :r/t* ?x))";
    let mut r = Replica::open(RULES).await?;
    let field = |the: &str| serde_json::json!({ "with": { "value": { "the": the, "as": "text:", "cardinality": "many" } } });
    let this = serde_json::json!({ "?": { "name": "this" } });
    let value = serde_json::json!({ "?": { "name": "value" } });
    let rule: dialog_query::rule::DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": field("demo.r/t"),
        "when": [{ "assert": field("app.d/title"), "where": { "this": this, "value": value } }],
        "unless": [{ "assert": field("app.d/hidden"), "where": { "this": this, "value": { "?": {} } } }]
    }))?;
    let rule = rule.compile()?;
    r.branch
        .transact(|transaction| {
            let staged = transaction.assert(rule.clone());
            async move { Ok::<_, dialog_repository::CommitError>(staged) }
        })
        .perform(&r.operator)
        .await?;
    r.branch.refresh(&r.operator).await?;
    let mut text = String::new();
    for i in 0..N {
        if i + 1 < N { text += &format!("(assert (n:d{i:04} :d/next n:d{:04}))\n", i + 1); }
        if i % 20 == 19 || i == 0 { text += &format!("(assert (n:d{i:04} :d/title* \"t{i}\"))\n"); }
    }
    r.write(&text).await?;
    let mut kept = r.keep(read)?;
    let mut held = Vec::new();
    r.poll(&mut kept, &mut held).await?;
    eprintln!("ROWS {}", held.len());
    let (l, m, k) = (N - 1, N / 2 - 1, N - 2);
    for (name, w) in [
        ("title-end-withdrawn", format!("(retract (n:d{l:04} :d/title* \"t{l}\"))")),
        ("title-end-added", format!("(assert (n:d{l:04} :d/title* \"t{l}\"))")),
        ("middle-hidden", format!("(assert (n:d{m:04} :d/hidden \"y\"))")),
        ("middle-shown", format!("(retract (n:d{m:04} :d/hidden \"y\"))")),
        ("last-hidden", format!("(assert (n:d{l:04} :d/hidden \"y\"))")),
        ("last-shown", format!("(retract (n:d{l:04} :d/hidden \"y\"))")),
        ("title-start-added", "(assert (n:d0000 :d/title* \"new\"))".to_string()),
        ("last-link-withdrawn", format!("(retract (n:d{k:04} :d/next n:d{l:04}))")),
    ] {
        r.write(&w).await?;
        let at = std::time::Instant::now();
        let rows = kept.poll(&r.operator).await?;
        let took = at.elapsed().as_secs_f64() * 1e3;
        if let Some(rows) = rows { held = rows.iter().map(ToString::to_string).collect(); held.sort(); }
        assert_eq!(held, r.rows(read).await?, "{name}");
        eprintln!("MS {name} {took:.1} rows {}", held.len());
    }
    Ok(())
}
