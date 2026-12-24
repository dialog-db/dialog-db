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
    let base = "(claim (:n/x* natural) :app.n/x)
(claim (:n/a* natural) :app.n/a)
(claim (:n/b* natural) :app.n/b)
(claim (:n/o natural) :app.n/o)
(claim (:n/e {text natural}) :app.n.e)
(concept (?t :c/k* {:v ?v}) (?t :n/a* ?v))";
    let mut facts = String::new();
    for r in ["n:1", "n:2"] {
        facts += &format!(
            "(assert ({r} :n/x* 7)) (assert ({r} :n/x* 8)) (assert ({r} :n/a* 1)) (assert ({r} :n/a* 2)) (assert ({r} :n/b* 1)) (assert ({r} :n/b* 2)) (assert ({r} :n/o 1)) (assert ({r} :n/e {{\"a\" 1}})) (assert ({r} :n/e {{\"b\" 1}}))\n"
        );
    }
    let mut replica = Replica::open(base).await?;
    replica.write(&facts).await?;
    let members = [
        "(?t :n/a* _)",
        "(?t :n/b* _)",
        "(_ :n/a* _)",
        "(_ :n/b* 1)",
        "(_ :n/o _)",
        "(_ :n/a* ?y)",
        "(_ :c/k* _)",
        "(?t :n/e {_ _})",
        "(?t :n/e {_ ?y})",
        "(?t :c/k* {:v _})",
    ];
    let mut bodies = vec![String::new()];
    for a in members {
        bodies.push(a.into());
        for b in members {
            if a != b {
                bodies.push(format!("{a} {b}"));
                bodies.push(format!("{a} {b} (_ :n/o 1)"));
            }
        }
    }
    for body in bodies {
        let mut said = Vec::new();
        for fold in ["count", "sum"] {
            said.push(
                match replica
                    .rows(&format!("(select (?t :n/x* ({fold} ?x)) {body})"))
                    .await
                {
                    Ok(r) => format!("{r:?}"),
                    Err(e) => e.to_string().chars().take(160).collect(),
                },
            );
        }
        said.push(match replica.rows(&format!("(select (?t :n/x* ?x) {body})")).await { Ok(r) => format!("{r:?}"), Err(e) => e.to_string().chars().take(160).collect() });
        println!("ZZ {body} => {}", said.join(" | "));
    }
    Ok(())
}
