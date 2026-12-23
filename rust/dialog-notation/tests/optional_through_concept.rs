//! A concept that reads another concept's optional field into a field of
//! its own keeps the rows where it is absent, as a concept reading the
//! relations directly does (#1262): the field is optional in the new
//! concept as well, whether its head says `(option ?y)` or `?y`.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Step, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Claims of a title and a flag, and a concept in which the flag may be
/// missing.
const DEFINED: &str = "
    (claim (:todo/title text) :app.todo/title)
    (claim (:todo/flag text) :app.todo/flag)
    (concept (?t :c/opt {:x ?x :y (option ?y)})
      (?t :todo/title ?x) (?t :todo/flag (option ?y)))";

/// A todo with a flag, and one without.
const TODOS: &str = r#"
    (assert (t:1 :todo/title "with")) (assert (t:1 :todo/flag "f"))
    (assert (t:2 :todo/title "without"))"#;

/// The selects each concept is read by: a field it always has, the whole
/// record, its optional field as one that may be missing, and as one that
/// may not.
const SELECTS: [&str; 4] = [
    "(select (?t :c/read {:x ?x}))",
    "(select (?t :c/read ?v))",
    "(select (?t :c/read {:x ?x :y (option ?y)}))",
    "(select (?t :c/read {:y ?y}))",
];

/// What each of [`SELECTS`] answers where `concepts` define `:c/read`,
/// over [`TODOS`].
async fn answers(concepts: &str) -> Result<Vec<Vec<String>>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(TODOS).await?;
    notebook.submit(concepts).await?;
    let mut answers = Vec::new();
    for select in SELECTS {
        let mut rows = notebook.submit(select).await?.0;
        rows.sort();
        answers.push(rows);
    }
    Ok(answers)
}

/// What a concept that reads the relations themselves answers.
const DIRECT: &str = "(concept (?t :c/read {:x ?x :y ?y})
    (?t :todo/title ?x) (?t :todo/flag (option ?y)))";

const WITH: &str = r#"(t:1 :c/read {:x "with" :y "f"})"#;
const WITHOUT: &str = r#"(t:2 :c/read {:x "without"})"#;

/// Every spelling of the read answers what the direct one does: the head
/// saying the field optional or not, the variables named otherwise, the
/// members and the premises in another order, and through a chain.
#[dialog_common::test]
async fn it_keeps_a_row_missing_the_field_another_concept_may_miss() -> Result<()> {
    let direct = answers(DIRECT).await?;
    assert_eq!(
        direct,
        vec![
            vec![WITH, WITHOUT],
            vec![WITH, WITHOUT],
            vec![WITH, WITHOUT],
            vec![WITH],
        ]
    );
    for through in [
        "(concept (?t :c/read {:x ?x :y ?y}) (?t :c/opt {:x ?x :y (option ?y)}))",
        "(concept (?t :c/read {:x ?x :y (option ?y)}) (?t :c/opt {:x ?x :y (option ?y)}))",
        "(concept (?a :c/read {:y ?b :x ?z}) (?a :c/opt {:y (option ?b) :x ?z}))",
        "(concept (?t :c/read {:x ?x :y ?y}) (?t :todo/title ?x) (?t :c/opt {:y (option ?y)}))",
        "(concept (?t :c/read {:x ?x :y ?y}) (?t :c/opt {:y (option ?y)}) (?t :todo/title ?x))",
        "(concept (?t :c/mid {:x ?x :y ?y}) (?t :c/opt {:x ?x :y (option ?y)}))
         (concept (?t :c/read {:x ?x :y ?y}) (?t :c/mid {:x ?x :y (option ?y)}))",
    ] {
        assert_eq!(answers(through).await?, direct, "{through}");
    }
    Ok(())
}

/// A read that requires the field, or a second one of the same variable
/// that does, still leaves out the row without it.
#[dialog_common::test]
async fn it_leaves_out_a_row_missing_a_field_the_body_requires() -> Result<()> {
    for requires in [
        "(concept (?t :c/read {:x ?x :y ?y}) (?t :c/opt {:x ?x :y ?y}))",
        "(concept (?t :c/read {:x ?x :y ?y})
           (?t :c/opt {:x ?x :y (option ?y)}) (?t :todo/flag ?y))",
        "(concept (?t :c/read {:x ?x :y ?y})
           (?t :todo/flag ?y) (?t :c/opt {:x ?x :y (option ?y)}))",
    ] {
        assert_eq!(answers(requires).await?, vec![vec![WITH]; 4], "{requires}");
    }
    Ok(())
}

/// The field may be missing inside a record of the record as well.
#[dialog_common::test]
async fn it_keeps_a_row_missing_a_member_of_a_nested_record() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(TODOS).await?;
    notebook
        .submit("(concept (?t :c/nested {:in {:x ?x :y ?y}}) (?t :c/opt {:x ?x :y (option ?y)}))")
        .await?;
    let mut rows = notebook.submit("(select (?t :c/nested ?v))").await?.0;
    rows.sort();
    assert_eq!(
        rows,
        vec![
            r#"(t:1 :c/nested {:in {:x "with" :y "f"}})"#,
            r#"(t:2 :c/nested {:in {:x "without"}})"#,
        ]
    );
    Ok(())
}

/// A rule that concludes the variable itself requires it, whatever record
/// it holds it in too: such a rule was taken before the field was kept in
/// the record, so one may be stored, and it answers as it did.
#[dialog_common::test]
async fn it_requires_a_field_the_head_concludes_by_itself() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(TODOS).await?;
    notebook
        .submit(
            "(claim (:todo/pair any) :app.todo/pair)
             (claim (:todo/copy text) :app.todo/copy)
             (concept (?t :c/greatest {:x ?x :top (max ?y)}) (?t :c/opt {:x ?x :y (option ?y)}))
             (deduce (?t :todo/copy ?y)
               (?t :c/opt {:x ?x :y (option ?y)}) (?r = {:x ?x :y ?y}) (?t :todo/pair ?r))",
        )
        .await?;
    notebook
        .submit(r#"(assert (t:1 :todo/pair {:x "with" :y "f"}))"#)
        .await?;
    assert_eq!(
        notebook.submit("(select (?t :c/greatest ?v))").await?.0,
        vec![r#"(t:1 :c/greatest {:top "f" :x "with"})"#]
    );
    assert_eq!(
        notebook.submit("(select (?t :todo/copy ?v))").await?.0,
        vec![r#"(t:1 :todo/copy "f")"#]
    );
    Ok(())
}

/// The row follows the field as it is retracted and asserted.
#[dialog_common::test]
async fn it_follows_the_field_as_it_goes_and_comes() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(TODOS).await?;
    notebook
        .submit("(concept (?t :c/read {:x ?x :y ?y}) (?t :c/opt {:x ?x :y (option ?y)}))")
        .await?;
    notebook
        .submit(r#"(retract (t:1 :todo/flag "f")) (assert (t:2 :todo/flag "g"))"#)
        .await?;
    let mut rows = notebook.submit("(select (?t :c/read ?v))").await?.0;
    rows.sort();
    assert_eq!(
        rows,
        vec![
            r#"(t:1 :c/read {:x "with"})"#,
            r#"(t:2 :c/read {:x "without" :y "g"})"#,
        ]
    );
    Ok(())
}

/// The rules of these concepts are the ones stored before the field was
/// kept: only what they answer changed.
#[dialog_common::test]
fn it_keeps_the_identity_of_the_rules() -> Result<()> {
    for (concept, recorded) in [
        (
            "(concept (?t :c/read {:x ?x :y ?y}) (?t :c/opt {:x ?x :y (option ?y)}))",
            "rule:5jrJ56BczsWUvPUzjLhLVksitgCic4qVX9BR8o6Bk58i",
        ),
        (
            "(concept (?t :c/read {:x ?x :y (option ?y)}) (?t :c/opt {:x ?x :y (option ?y)}))",
            "rule:GNvRtBSb9yedFz7X62qKtopgJkmojdJFbFgk1MrmJYof",
        ),
        (DIRECT, "rule:CAdM4TJFrNz9LhqiRYaB6v7NbJrP9oB1fUSWxNRmhKYK"),
    ] {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&mut analyzer, &format!("{DEFINED}\n{concept}"));
        let last = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this().to_string()),
                _ => None,
            })
            .next_back();
        assert_eq!(last.as_deref(), Some(recorded), "{concept}");
    }
    Ok(())
}
