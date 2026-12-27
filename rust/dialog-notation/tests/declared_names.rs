//! A name a claim declares, its relation's and each member's of its
//! record, is spelled as every declared name is (`syntax::unspelled`):
//! strict kebab-case, one word a part. What a replica already holds under
//! another spelling is read as before.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Each error of a check of `document`.
fn refused(document: &str) -> Result<Vec<Error>> {
    Ok(check(&Analyzer::new()?, document)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect())
}

/// Each spelling a claim's name and a member's may not have is refused at
/// the check, naming the name and the part of it that is wrong.
#[dialog_common::test]
async fn it_refuses_a_name_no_declared_name_is_spelled_as() -> Result<()> {
    let cases = [
        (
            "(claim :t/Todo :the demo.t/x :as text)",
            ":t/Todo",
            "`Todo` starts with `T`",
        ),
        (
            "(claim :T/todo :the demo.t/x :as text)",
            ":T/todo",
            "`T` starts with `T`",
        ),
        (
            "(claim :t/to_do :the demo.t/x :as text)",
            ":t/to_do",
            "`to_do` holds `_`",
        ),
        (
            "(claim :t/to--do :the demo.t/x :as text)",
            ":t/to--do",
            "`to--do` holds `--`",
        ),
        (
            "(claim :t/todo- :the demo.t/x :as text)",
            ":t/todo-",
            "`todo-` ends with `-`",
        ),
        (
            "(claim :t/a :the demo.t/a :as {:Bad text})",
            ":Bad",
            "`Bad` starts with `B`",
        ),
        (
            "(claim :t/a :the demo.t/a :as {:good text :to_do (option text)})",
            ":to_do",
            "`to_do` holds `_`",
        ),
        (
            "(claim :g/card :the demo.g/card :as {:tags* text})",
            ":tags*",
            "`tags*` holds `*`",
        ),
        // The short form, still read.
        (
            "(claim (:t/Todo text) :demo.t/x)",
            ":t/Todo",
            "`Todo` starts with `T`",
        ),
        (
            "(claim (:t/a {:Bad text}) :demo.t/a)",
            ":Bad",
            "`Bad` starts with `B`",
        ),
        // A record a rule concludes with no claim to declare its members.
        (
            "(claim :t/x :the demo.t/x :as text) (assert (?i :demo.t/r {:Bad ?x}) (?i :t/x ?x))",
            ":Bad",
            "`Bad` starts with `B`",
        ),
        (
            "(claim :t/x :the demo.t/x :as text) (assert (?i :demo.t/r {:tag* ?x}) (?i :t/x ?x))",
            ":tag*",
            "`tag*` holds `*`",
        ),
    ];
    for (document, name, part) in cases {
        let errors = refused(document)?;
        assert!(
            matches!(errors.as_slice(), [Error::Unspelled(said, why)]
                if said == name && why.starts_with(part)),
            "{document}: {errors:?}"
        );
    }
    Ok(())
}

/// The names the rule takes, and a document refused writes nothing.
#[dialog_common::test]
async fn it_declares_the_names_the_rule_takes() -> Result<()> {
    for document in [
        "(claim :t/to-2do :the demo.t/x :as text)",
        "(claim :notebook/count-open :the demo.t/y :as {:made-at natural :v2 (option text)})",
        "(claim :t/tag :the demo.t/tag :as text)",
    ] {
        let errors = refused(document)?;
        assert!(errors.is_empty(), "{document}: {errors:?}");
    }
    let mut notebook = Notebook::open().await?;
    let document = "(claim :t/x :the demo.t/x :as text)
         (claim :t/Bad :the demo.t/bad :as text)
         (assert (x:1 :t/x \"beside\"))";
    let said = notebook
        .submit(document)
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(matches!(said, Err(Ok(Error::Unspelled(..)))), "{said:?}");
    let (rows, _) = notebook
        .submit("(claim :t/x :the demo.t/x :as text) (select (?i :t/x ?x))")
        .await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}

/// A record with members no claim may declare now, as an older release or
/// a peer stored it, is read through a claim typed `any`, by its member
/// too, and the reads beside it answer as before. A record holds a
/// member's name as a text, so the facts written here are the ones a
/// claim of `{:Bad text :tags* text}` kept.
#[dialog_common::test]
async fn it_reads_a_record_stored_with_such_members() -> Result<()> {
    const CLAIMS: &str = "(claim :t/x :the demo.t/x :as text) (claim :t/a :the demo.t/a :as any)";
    let mut notebook = Notebook::open().await?;
    let stored = r#"(assert (x:1 :t/a {"Bad" "x" "tags*" "y"})) (assert (x:1 :t/x "beside"))"#;
    notebook.submit(&format!("{CLAIMS} {stored}")).await?;
    for (select, row) in [
        (
            "(select (?i :t/a ?a))",
            r#"(x:1 :t/a {"Bad" "x" "tags*" "y"})"#,
        ),
        (
            "(select (?i :t/a {:Bad ?a}))",
            r#"(x:1 :t/a {"Bad" "x" "tags*" "y"})"#,
        ),
        ("(select (?i :t/x ?x))", r#"(x:1 :t/x "beside")"#),
    ] {
        let (rows, _) = notebook.submit(&format!("{CLAIMS} {select}")).await?;
        assert_eq!(rows, [row], "{select}");
    }
    Ok(())
}
