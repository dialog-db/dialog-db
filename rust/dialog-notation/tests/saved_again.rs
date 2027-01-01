//! A definition retracted on one device while another saves it again from Rust:
//! the save writes claims the retraction did not see, so it stands on both, and
//! stands whole. A text applied again saves nothing (`syntax_rules_synced.rs`).

use anyhow::{Context as _, Result, bail};
use dialog_corpus::{Entity, Fact, Selector};
use dialog_notation::apply::Writer;
use dialog_notation::{Analyzer, Step, check, compiler};
use dialog_query::rule::source::names_attr;
use dialog_repository::{Download, PullEnv};
use futures_util::TryStreamExt as _;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

mod support {
    #[cfg(not(target_arch = "wasm32"))]
    pub mod filesystem;
    pub mod session;
}
use support::session::Notebook;

const CLAIMS: &str = "(concept :g/low :the app.g/low :as text)
    (concept :g/seen :the app.g/seen :as text)
    (concept :g/look :the app.g/look :as {:at entity})";

/// The macro, a rule that derives and a rule that writes, each with what is written once it is stored
/// and what a select then answers.
const DEFINITIONS: [(&str, &str, &str); 3] = [
    (
        "(rule (deduce (?form :syntax-expansion* `(assert (?who :g/low \"m\"))))
           (?form :syntax-form `(app/mark ?who)))",
        "(app/mark item:1)",
        "(select (item:1 :g/low ?v))",
    ),
    (
        "(rule (deduce (?x :g/seen ?v)) (?x :g/low ?v))",
        "(assert (item:1 :g/low \"m\"))",
        "(select (item:1 :g/seen ?v))",
    ),
    (
        "(rule (_ :g/look! {:at ?x}) (assert (?x :g/seen \"m\")))",
        "(:g/look! {:at item:1})",
        "(select (item:1 :g/seen ?v))",
    ),
];

/// Every fact stored of `of`.
async fn stored<E: Writer>(notebook: &Notebook<E>, of: &Entity) -> Result<usize> {
    let selector = Selector::new().of(of.clone());
    let claims = notebook.branch.claims().select(selector);
    let found = claims.to_owned().perform(&notebook.operator).await?;
    // How it was written is taken with it, and a rule built in Rust has none.
    let found: Vec<Fact> = found.try_collect().await?;
    Ok(found.iter().filter(|fact| fact.the != names_attr()).count())
}

async fn pull<E: Writer + PullEnv>(into: &Notebook<E>, from: &Notebook<E>) -> Result<()> {
    let tracked = into.branch.set_upstream(&from.branch);
    tracked.perform(&into.operator).await?;
    let pulled = into.branch.pull(Download::MinimalRanges);
    pulled.perform(&into.operator).await?;
    Ok(())
}

/// `one` stores each definition, and `other` uninstalls it or takes all of it
/// out, as an older release does. `one`, which has not seen that, saves it
/// again from Rust, and it stands whole on both and runs.
macro_rules! saved_again {
    ($open:expr) => {
        for (text, write, select) in DEFINITIONS {
            for uninstalled in [true, false] {
                let (mut one, mut other) = $open;
                one.submit(CLAIMS).await?;
                other.submit(CLAIMS).await?;
                let mut analyzer = Analyzer::new()?;
                analyzer.applied(&compiler::check(&analyzer, CLAIMS));
                let checked = check(&analyzer, &one.branch, text, &one.operator).await?;
                let step = checked.steps().last().cloned();
                one.submit(text).await.context(text)?;
                pull(&other, &one).await?;

                let (taking, saving) = (other.branch.transaction(), one.branch.transaction());
                let (entity, taken, saved) = match step {
                    Some(Step::Syntax(rule)) => {
                        let saved = saving.assert((*rule).clone());
                        (rule.entity().clone(), taking.retract(*rule), saved)
                    }
                    Some(Step::Deduce(rule)) => {
                        let saved = saving.assert(rule.rule.clone());
                        (rule.this(), taking.retract(rule.rule), saved)
                    }
                    Some(Step::Induce(rule)) => {
                        let saved = saving.assert(rule.rule.clone());
                        (rule.this(), taking.retract(rule.rule), saved)
                    }
                    step => bail!("{text}: {step:?}, {:?}", checked.diagnostics()),
                };
                let whole = stored(&other, &entity).await?;
                assert!(whole > 1, "{text}");
                if uninstalled {
                    let uninstall = format!("(uninstall {entity})");
                    other.submit(&uninstall).await.context(uninstall)?;
                    assert!(stored(&other, &entity).await? < whole, "{text}");
                } else {
                    // Nothing else writes to the branch, so no race is lost.
                    #[allow(deprecated)]
                    taken.commit().publish().perform(&other.operator).await?;
                    assert_eq!(stored(&other, &entity).await?, 0, "{text}");
                }

                #[allow(deprecated)]
                saved.commit().publish().perform(&one.operator).await?;
                pull(&other, &one).await?;
                pull(&one, &other).await?;
                for (who, notebook) in [("one", &mut one), ("other", &mut other)] {
                    let case = format!("{who}, uninstalled {uninstalled}: {text}");
                    assert_eq!(stored(notebook, &entity).await?, whole, "{case}");
                    notebook.submit(write).await.context(text)?;
                    let (rows, _) = notebook.submit(select).await?;
                    assert_eq!(rows.len(), 1, "{case}: {rows:?}");
                }
            }
        }
    };
}

#[dialog_common::test]
async fn it_keeps_a_definition_saved_again_whole() -> Result<()> {
    saved_again!(Notebook::open_two().await?);
    Ok(())
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_keeps_a_definition_saved_again_whole` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_definition_saved_again_whole_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut at = 0;
    saved_again!({
        at += 1;
        let root = root.path().join(at.to_string());
        let (session, branches) = support::filesystem::branches(&root, &["one", "other"]).await?;
        let mut opened = Vec::new();
        for branch in branches {
            opened.push(Notebook::on(session.clone(), branch)?);
        }
        let other = opened.pop().context("two branches")?;
        (opened.pop().context("two branches")?, other)
    });
    Ok(())
}
