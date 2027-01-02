//! A document staged into a durable layer through a stack lands after
//! other documents were applied to the branch the stack is on
//! (dialog-db/dialog-db#1886).

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, answer, stage};
use dialog_repository::{LayerDeclaration, LayerType, Stack};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const DECLARED: &str = "(concept :doc/note :the app.doc/note :as text)";

/// Stage `text` into one transaction of `stack` and publish it, once.
async fn staged(notebook: &Notebook, stack: &Stack, text: &str) -> Result<()> {
    let analyzer = Analyzer::new()?;
    let checked = check(&analyzer, &format!("{DECLARED} {text}"));
    let refused: Vec<_> = checked.refusals().map(|said| &said.message).collect();
    assert!(refused.is_empty(), "{text}: {refused:?}");
    let (transaction, _) =
        stage(stack.transaction(), &analyzer, &checked, &notebook.operator).await?;
    transaction
        .commit()
        .publish()
        .perform(&notebook.operator)
        .await?;
    Ok(())
}

#[dialog_common::test]
async fn it_stages_into_a_layer_after_a_document_applied_to_the_branch() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DECLARED).await?;
    let stack = notebook
        .branch
        .stack()
        .declare(LayerDeclaration::new(
            "memory:notes".parse()?,
            LayerType::Branch,
        ))
        .perform(&notebook.operator)
        .await?;

    staged(
        &notebook,
        &stack,
        r#"(assert (x:1 :doc/note* "one" :in memory:notes))"#,
    )
    .await?;
    notebook
        .submit(&format!(
            r#"{DECLARED} (assert (x:1 :doc/note* "primary"))"#
        ))
        .await?;
    staged(
        &notebook,
        &stack,
        r#"(assert (x:1 :doc/note* "two" :in memory:notes))"#,
    )
    .await?;

    let read = check(
        &Analyzer::new()?,
        &format!("{DECLARED} (select (x:1 :doc/note* ?n :in memory:notes))"),
    );
    let mut rows = Vec::new();
    for form in answer(&stack, &read, &notebook.operator).await.forms {
        rows.extend(form.answered?.iter().map(ToString::to_string));
    }
    rows.sort();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(
        rows[0].contains("\"one\"") && rows[1].contains("\"two\""),
        "{rows:?}"
    );
    Ok(())
}
