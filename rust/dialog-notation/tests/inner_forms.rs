//! A form inside a form: a premise of a rule, a premise under `unless`,
//! a part of markup. Specification 001, "Rules about syntax"
//! (`design/specification/001-rules-about-syntax.md`), section "Forms
//! inside a form".
//!
//! `syntax_rules_engine.rs` holds most of its cases, each compared with
//! what the expander before this one gave: a form at any depth, two in
//! one form, one that expands again, a part read as written, a form
//! around that is not asked about again, a form in a backtick, the
//! bounds, and an error said of a form inside. Here is what those leave:
//! where a fact made of a premise is refused, many forms in one rule,
//! and a macro under `unless` in a rule a branch runs.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::Analyzer;

#[path = "support/driven.rs"]
mod driven;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// `(app/overdue ?t)` stands for a fact.
const OVERDUE: &str = "(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) \
     (?f :syntax-form `(app/overdue ?t)))";

/// A fact that a rule made of a premise is said where the premise was
/// written: a refusal of it in a later phase points at the form the
/// author wrote.
#[dialog_common::test]
async fn a_fact_made_of_a_premise_is_refused_where_the_premise_was_written() -> Result<()> {
    let text = format!(
        "(concept :todo/title :the app.todo/title :as text)\n\
         (concept :todo/late :the app.todo/late :as boolean)\n\
         (concept :todo/overdue :the app.todo/overdue :as text)\n\
         {OVERDUE}\n\
         (deduce {{:when #{{(?t :todo/title ?x) (app/overdue ?t)}} \
         :assert #{{(?t :todo/late true)}}}})"
    );
    let checked = driven::check(&Analyzer::new()?, &text).await?;
    let refused: Vec<_> = checked.refusals().collect();
    let [refusal] = refused.as_slice() else {
        anyhow::bail!("one refusal: {refused:?}");
    };
    let span = refusal.span.as_ref().context("a place")?;
    let line = text
        .lines()
        .nth(span.start.line as usize)
        .context("a line")?;
    assert!(
        line[span.start.column as usize..].starts_with("(app/overdue ?t)"),
        "{refusal:?}"
    );
    Ok(())
}

/// Many forms inside one rule are each expanded.
#[dialog_common::test]
async fn many_forms_inside_one_rule_are_each_expanded() -> Result<()> {
    let many: String = (0..200)
        .map(|at| format!("(app/overdue ?t{at})"))
        .collect::<Vec<_>>()
        .join(" ");
    let core = driven::core(
        &[OVERDUE],
        &format!("(rule (deduce (thing:1 :app/all true)) {many})"),
    )
    .await?;
    assert_eq!(core.when.len(), 200);
    assert_eq!(
        core.when[199].form.to_string(),
        "(?t199 :todo/overdue true)"
    );
    Ok(())
}

/// Through a notebook: a rule about syntax for a premise, a concept that
/// uses it under `unless`, and what the concept derives.
#[dialog_common::test]
async fn it_derives_through_a_form_inside_a_premise() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"
(concept :todo/title :the app.todo/title :as text)
(concept :todo/done :the app.todo/done :as boolean)
(concept :todo/open :the app.todo/open :as {:title text})
(deduce {:when #{(?f :syntax-form `(app/done ?t))} :assert #{(?f :syntax-expansion* `(?t :todo/done true))}})
(rule (deduce (?t :todo/open {:title ?title}))
  (?t :todo/title ?title)
  (unless (app/done ?t)))
"#,
        )
        .await?;
    notebook
        .submit(r#"(assert (todo:1 :todo/title "milk" :todo/done false))"#)
        .await?;
    notebook
        .submit(r#"(assert (todo:2 :todo/title "eggs" :todo/done true))"#)
        .await?;
    assert_eq!(
        notebook.submit("(select (?t :todo/open ?open))").await?.0,
        [r#"(todo:1 :todo/open {:title "milk"})"#]
    );
    Ok(())
}
