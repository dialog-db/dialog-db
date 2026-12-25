//! What a rule concludes is in no layer, whichever layers its premises were
//! read in: a read that names no layer, or `:memory`, finds it, and one that
//! binds its layer or names another finds none (#1261, #1423). So one body
//! answers the same as a select, with its subject named, as a concept and as
//! a deduction, in every order of its premises, asked anew or kept live, on
//! the volatile and the filesystem providers.

// The commits publish through `CommitTransaction::publish`: one writer, so
// no race to lose.
#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result, ensure};
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Query, Step, answer, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::{Branch, Stack};

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}

struct Space<E> {
    env: E,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl<E: Writer> Space<E> {
    async fn over(env: E, branch: Branch) -> Result<Self> {
        let stack = branch.stack().perform(&env).await?;
        Ok(Space {
            env,
            branch,
            stack,
            analyzer: Analyzer::new()?,
        })
    }

    async fn submit(&mut self, text: &str) -> Result<()> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("{text}: {}", refused.message);
        }
        let transaction = self.stack.transaction();
        let (staged, _) = stage(transaction, &self.analyzer, &checked, &self.env).await?;
        staged.commit().publish().perform(&self.env).await?;
        self.analyzer.applied(&checked);
        self.branch.refresh(&self.env).await?;
        Ok(())
    }

    /// Asserts that each of `selects` answers its count of rows once `facts`
    /// are written: asked then, and kept from before the first of them.
    async fn answers(&mut self, selects: &[(String, usize)], facts: &[&str]) -> Result<()> {
        let live = Live::over(self.stack.clone());
        let mut kept = Vec::new();
        for (select, _) in selects {
            let checked = check(&self.analyzer, select);
            ensure!(checked.refusals().next().is_none(), "{select}");
            let query: &Query = (checked.steps().iter())
                .find_map(|step| match step {
                    Step::Query(query) => Some(&**query),
                    _ => None,
                })
                .context("a select")?;
            let mut standing = live.standing(query)?;
            let rows = standing.poll(&self.env).await?.unwrap_or_default();
            assert_eq!(rows.len(), 0, "{select} before a fact");
            kept.push((standing, rows));
        }
        for fact in facts {
            self.submit(fact).await?;
            for (standing, rows) in &mut kept {
                if let Some(now) = standing.poll(&self.env).await? {
                    *rows = now;
                }
            }
        }
        for ((select, expected), (_, kept)) in selects.iter().zip(&kept) {
            let checked = check(&self.analyzer, select);
            let mut anew = Vec::new();
            for form in answer(&self.stack, &checked, &self.env).await.forms {
                anew.extend(form.answered?);
            }
            assert_eq!(anew.len(), *expected, "{select} asked anew: {anew:?}");
            assert_eq!(kept.len(), *expected, "{select} kept: {kept:?}");
        }
        Ok(())
    }
}

/// A rule over a derived relation whose own premise reads every layer, and
/// one in the primary.
async fn finds_what_a_chain_concludes_in_no_layer<E: Writer>(mut space: Space<E>) -> Result<()> {
    space
        .submit(
            r#"(claim (:p/link* entity) :app.part/link)
               (claim (:p/a natural) :app.part/a)
               (claim (:q/r* entity) :app.whole/r)
               (claim (:q/b* natural) :app.whole/b)
               (deduce (?x :q/r* ?y) (?x :p/link* ?y :in _))
               (deduce (?x :q/b* ?v) (?x :q/r* ?y) (?y :p/a ?v))"#,
        )
        .await?;
    let selects = [
        ("(select (?x :q/b* ?v))", 1),
        ("(select (e:4 :q/b* ?v))", 1),
        ("(select (?x :q/b* ?v :in :memory))", 1),
        ("(select (e:4 :q/b* ?v :in :memory))", 1),
        ("(select (?x :q/b* ?v :in ?at))", 0),
        ("(select (e:4 :q/b* ?v :in ?at))", 0),
    ]
    .map(|(select, rows)| (select.to_string(), rows));
    let facts = [
        "(assert (e:4 :p/link* e:0 :in :session))",
        "(assert (e:0 :p/a 4))",
    ];
    space.answers(&selects, &facts).await
}

#[dialog_common::test]
async fn it_finds_what_a_chain_concludes_in_no_layer() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    finds_what_a_chain_concludes_in_no_layer(Space::over(env, branch).await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_finds_what_a_chain_concludes_in_no_layer` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_finds_what_a_chain_concludes_in_no_layer_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, branch) = support::filesystem::branch(root.path()).await?;
    finds_what_a_chain_concludes_in_no_layer(Space::over(env, branch).await?).await
}

/// Bodies over a derived relation and, as the control, over a stored one,
/// each asked in the four ways a body can be written.
async fn answers_one_body_alike_however_it_is_asked<E: Writer>(mut space: Space<E>) -> Result<()> {
    space
        .submit(
            r#"(claim (:doc/note* text) :app.doc/note)
               (claim (:doc/pick entity) :app.doc/pick)
               (claim (:doc/s* text) :app.doc/s)
               (claim (:doc/every* text) :app.doc/every)
               (deduce (?d :doc/every* ?n) (?d :doc/note* ?n :in _))"#,
        )
        .await?;
    let bodies = [
        ("(?d :doc/every* ?n)", 1),
        ("(?d :doc/every* ?n :in :memory)", 1),
        ("(?d :doc/every* ?n :in :session)", 0),
        ("(?d :doc/every* ?n :in memory:none)", 0),
        ("(?d :doc/every* ?n :in ?l)", 0),
        ("(?d :doc/pick ?l) (?d :doc/every* ?n :in ?l)", 0),
        ("(?d :doc/every* ?n :in ?l) (?d :doc/pick ?l)", 0),
        // The layer is bound, and a stored fact in it is found.
        ("(?d :doc/pick ?l) (?d :doc/s* ?n :in ?l)", 1),
        ("(?d :doc/s* ?n :in ?l) (?d :doc/pick ?l)", 1),
    ];
    let mut definitions = String::new();
    let mut selects = Vec::new();
    for (at, (body, rows)) in bodies.into_iter().enumerate() {
        definitions += &format!(
            "(claim (:o/shown{at}* text) :app.out/shown{at})
             (deduce (?d :o/shown{at}* ?n) {body})
             (concept (?d :o/held{at}* {{:n ?n}}) {body})\n"
        );
        for select in [
            format!("(select {body})"),
            format!("(select {})", body.replace("?d", "d:1")),
            format!("(select (?d :o/held{at}* {{:n ?n}}))"),
            format!("(select (?d :o/shown{at}* ?n))"),
        ] {
            selects.push((select, rows));
        }
    }
    space.submit(&definitions).await?;
    let facts = [
        r#"(assert (d:1 :doc/note* "n1" :in :session))"#,
        "(assert (d:1 :doc/pick :memory))",
        r#"(assert (d:1 :doc/s* "s" :in :memory))"#,
    ];
    space.answers(&selects, &facts).await
}

#[dialog_common::test]
async fn it_answers_one_body_alike_however_it_is_asked() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    answers_one_body_alike_however_it_is_asked(Space::over(env, branch).await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_answers_one_body_alike_however_it_is_asked` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_one_body_alike_however_it_is_asked_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, branch) = support::filesystem::branch(root.path()).await?;
    answers_one_body_alike_however_it_is_asked(Space::over(env, branch).await?).await
}
