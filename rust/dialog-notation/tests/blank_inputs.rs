//! A premise that needs a value and holds a blank, `(?a > _)`, is refused in
//! every form (#1903). A blank has no value, so the premise failed every read
//! of what the rule holding it concludes, the stored facts included.

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;

use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "(claim (:c/v natural) :xyz.c/v) (claim (:o/r* any) :xyz.o/r)";

/// Each form that holds premises, one of them at the `%`.
const FORMS: [&str; 5] = [
    "(select (?e :c/v ?a) %)",
    "(concept (?e :k/r* ?a) (?e :c/v ?a) %)",
    "(deduce (?e :o/r* 1) (?e :c/v ?a) %)",
    "(induce {:when #{(?e :c/v ?a) %} :assert #{(?e :o/r* 1)}})",
    "(effect (?e :c/v ?a) @name :xyz.e/f % (assert (?e :o/r* 1)))",
];

/// Premises that need a value where a blank stands.
const BLANK: [&str; 9] = [
    "(?a > _)",
    "(_ < ?a)",
    "(_ >= 3)",
    "(_ <= _)",
    "(_ = _)",
    "(natural _)",
    "({:source _ :fallback 1} coalesce _)",
    "({:of _ :with 1} math-sum _)",
    "({:of _ :by [1 _]} collection-partition {:match _ :rest _})",
];

fn refusals(text: &str) -> Result<Vec<Error>> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    assert_eq!(claims.refusals().next(), None);
    analyzer.applied(&claims);
    Ok(check(&analyzer, text)
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

#[dialog_common::test]
fn it_refuses_a_blank_where_a_value_is_needed() -> Result<()> {
    for form in FORMS {
        for premise in BLANK {
            for premise in [premise.to_string(), format!("(unless {premise})")] {
                let text = form.replace('%', &premise);
                let found = refusals(&text)?;
                assert!(
                    matches!(found.as_slice(), [Error::Refused(why)] if why.contains("blank")),
                    "{text}: {found:?}"
                );
            }
        }
    }
    Ok(())
}

/// The refused document writes nothing, and the relation it would have
/// concluded into answers what is stored.
#[dialog_common::test]
async fn it_writes_nothing_of_a_document_with_one() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit("(assert (c:1 :c/v 3)) (assert (c:2 :o/r* 9))")
        .await?;
    let submitted = notebook
        .submit("(assert (c:3 :o/r* 8)) (deduce (?e :o/r* 1) (?e :c/v ?a) (?a > _))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&submitted, Err(Ok(Error::Refused(_)))),
        "{submitted:?}"
    );
    let answered = notebook.submit("(select (?e :o/r* ?x))").await?;
    assert_eq!(answered.0, ["(c:2 :o/r* 9)"]);
    Ok(())
}

/// One blank side of an equality takes the value of the other, and a
/// `coalesce` whose fallback is a blank passes the rows whose source has a
/// value.
#[dialog_common::test]
async fn it_runs_a_blank_that_needs_no_value() -> Result<()> {
    for premise in [
        "(?a = _)",
        "(_ = ?a)",
        "({:source ?a :fallback _} coalesce _)",
        "({:source ?a :fallback 1} coalesce _)",
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook.submit("(assert (c:1 :c/v 3))").await?;
        notebook
            .submit(&format!("(deduce (?e :o/r* 1) (?e :c/v ?a) {premise})"))
            .await?;
        let answered = notebook.submit("(select (?e :o/r* ?x))").await?;
        assert_eq!(answered.0, ["(c:1 :o/r* 1)"], "{premise}");
    }
    Ok(())
}
