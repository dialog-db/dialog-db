#![allow(dead_code, unused_imports)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail};
use dialog_notation::apply::Writer;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Step, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, CommitError, LayerDeclaration, LayerType, Stack};
use dialog_storage::provider::storage::VolatileSpace;

struct Replica<E = Peer<VolatileSpace, Session>> {
    operator: E,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    /// A volatile replica holding `text` ([`over`](Replica::over)).
    async fn open(text: &str) -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        Replica::over(operator, branch, text).await
    }
}

impl<E: Writer> Replica<E> {
    /// `branch` with the layers `memory:a` and `memory:b`, holding `text`.
    async fn over(operator: E, branch: Branch, text: &str) -> Result<Self> {
        let declared = |name: &str| -> Result<LayerDeclaration> {
            Ok(LayerDeclaration::new(name.parse()?, LayerType::Branch))
        };
        let (a, b) = (declared("memory:a")?, declared("memory:b")?);
        branch
            .transact(|transaction| {
                let staged = transaction.assert(a.clone()).assert(b.clone());
                async move { Ok::<_, CommitError>(staged) }
            })
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let mut replica = Replica {
            operator,
            branch,
            stack,
            analyzer: Analyzer::new()?,
        };
        replica.write(text).await?;
        Ok(replica)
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

    /// The rows `select` answers asked anew, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let checked = check(&mut self.analyzer.clone(), select);
        if let Some(refused) = checked.refusals().next() {
            bail!("{select}: {}", refused.message);
        }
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

    /// How many deductions `select` says it left out.
    async fn left_out(&self, select: &str) -> Result<usize> {
        let checked = check(&mut self.analyzer.clone(), select);
        let answers = dialog_notation::answer(&self.stack, &checked, &self.operator).await;
        Ok(answers.forms.iter().map(|form| form.left_out.len()).sum())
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
}


#[dialog_common::test]
async fn zz() -> Result<()> {
    let base = "(claim (:n/m text) :app.n/m)
(claim (:n/s natural) :app.n/s)
(claim (:h/m text) :demo.h/m)
(claim (:h/v natural) :demo.h/v)
(concept (?t :c/k* {:mark ?m :value ?v}) (?t :h/m ?m) (?t :h/v ?v))";
    let sources = [
        ("whole", "(deduce (?t :c/k* {:mark ?m :value ?v}) (?t :n/m ?m) (?t :n/s ?v))"),
        ("field", "(deduce (?t :h/v ?v) (?t :n/s ?v))"),
    ];
    let whole = "(deduce (?t :c/k* {:mark ?m :value ?v}) (?t :c/k* {:mark ?m :value ?v}))";
    for (source, rule) in sources {
    for (stored, derived) in [(1, 2), (2, 1)] {
        for stored_first in [true, false] {
            for (name, cycle) in [("none", ""), ("cycle", whole)] {
                let mut replica = match Replica::open(&format!("{base}\n{rule}\n{cycle}")).await {
                    Ok(replica) => replica,
                    Err(error) => { println!("ZZ {source} {name}: {}", error.to_string().chars().rev().take(700).collect::<Vec<_>>().into_iter().rev().collect::<String>()); continue; }
                };
                let mut writes = vec![format!("(assert (n:1 :h/v {stored}))\n(assert (n:1 :h/m \"a\"))"), format!("(assert (n:1 :n/s {derived}))\n(assert (n:1 :n/m \"a\"))")];
                if !stored_first { writes.reverse(); }
                let mut kept = replica.keep("(select (?t :c/k* {:mark ?m :value ?v}))")?;
                kept.poll(&replica.operator).await?;
                let mut held = None;
                for write in &writes { replica.write(write).await?; if let Some(rows) = kept.poll(&replica.operator).await? { held = Some(rows.iter().map(ToString::to_string).collect::<Vec<_>>()); } }
                println!("ZZ {source} stored {stored} derived {derived} stored first {stored_first} {name}: {:?} kept {held:?} | {:?}",
                    replica.rows("(select (?t :c/k* {:mark ?m :value ?v}))").await, replica.rows("(select (?t :h/v ?v))").await);
            }
        }
    }
    }
    Ok(())
}
