//! A list, `(1 2)`, and a tuple, `[1 2]`, are two values: each is written,
//! stored, matched and said as itself, and a pattern of the one does not
//! take the other. Parentheses are a list where a value stands and they do
//! not begin with a word; with a word they are a call, a typed term or a
//! fold.

use anyhow::Result;
use dialog_notation::Error;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A notebook holding a relation of any value, and one that keeps what a
/// rule takes out of it.
async fn open() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit("(claim (:t/pair any) :xyz.t/pair) (claim (:t/first any) :xyz.t/first)")
        .await?;
    Ok(notebook)
}

/// The two are held apart, a pattern takes its own kind alone, and an item
/// or a run it takes out of either is said as what it is.
#[dialog_common::test]
async fn it_takes_a_list_and_a_tuple_apart_each_by_its_own_pattern() -> Result<()> {
    let mut notebook = open().await?;
    for write in [
        r#"(assert (x:list :t/pair ("a" 2 3)))"#,
        r#"(assert (x:tuple :t/pair ["a" 2 3]))"#,
    ] {
        notebook.submit(write).await?;
    }
    let list = r#"(x:list :t/pair ("a" 2 3))"#;
    let tuple = r#"(x:tuple :t/pair ["a" 2 3])"#;
    for (select, expected) in [
        ("(select (?x :t/pair _))", vec![list, tuple]),
        ("(select (?x :t/pair (?a ?b ?c)))", vec![list]),
        ("(select (?x :t/pair [?a ?b ?c]))", vec![tuple]),
        ("(select (?x :t/pair (?a ... ?more)))", vec![list]),
        ("(select (?x :t/pair [?a ... ?more]))", vec![tuple]),
        ("(select (?x :t/pair (... ?all)))", vec![list]),
        (r#"(select (?x :t/pair ("a" ...)))"#, vec![list]),
        (r#"(select (?x :t/pair ("b" ...)))"#, vec![]),
        ("(select (?x :t/pair (?a ?b)))", vec![]),
        (r#"(select (?x :t/pair ("a" 2 3)))"#, vec![list]),
        (r#"(select (?x :t/pair ["a" 2 3]))"#, vec![tuple]),
    ] {
        let (rows, said) = notebook.submit(select).await?;
        assert_eq!(rows, expected, "{select}: {said:?}");
    }
    Ok(())
}

/// A rule over a list derives from lists alone, and what it takes the rest
/// as is a list.
#[dialog_common::test]
async fn it_derives_from_a_list_and_binds_a_run_as_a_list() -> Result<()> {
    let mut notebook = open().await?;
    let (_, said) = notebook
        .submit("(deduce (?x :t/first ?more) (?x :t/pair (_ ... ?more)))")
        .await?;
    assert!(said.is_empty(), "{said:?}");
    for write in [
        "(assert (x:list :t/pair (1 2 3)))",
        "(assert (x:tuple :t/pair [1 2 3]))",
    ] {
        notebook.submit(write).await?;
    }
    let (rows, said) = notebook.submit("(select (?x :t/first ?m))").await?;
    assert_eq!(rows, vec!["(x:list :t/first (2 3))"], "{said:?}");
    Ok(())
}

/// What an answer says a list as is written back as the same list, nested
/// in another value and beginning with an entity too.
#[dialog_common::test]
async fn it_says_a_list_as_what_reads_back_as_it() -> Result<()> {
    for value in [
        "(1)",
        "(1 2)",
        "((1 2) [3 4])",
        "[(1 2) (3)]",
        "(a:one b:two)",
        "{:at (1 2)}",
        "(true false)",
        "([:done :todo] 1)",
    ] {
        let mut notebook = open().await?;
        let row = format!("(x:1 :t/pair {value})");
        let (_, said) = notebook.submit(&format!("(assert {row})")).await?;
        assert!(said.is_empty(), "{value}: {said:?}");
        let (rows, _) = notebook.submit("(select (?x :t/pair _))").await?;
        assert_eq!(rows, vec![row], "{value}");
    }
    Ok(())
}

/// Parentheses that begin with a word or a keyword apply it, a listing
/// before a variable types it, and any other tuple first is an election that
/// is not built, so none of them is a list.
#[dialog_common::test]
async fn it_reads_a_call_and_a_typed_listing_as_no_list() -> Result<()> {
    let mut notebook = open().await?;
    for call in ["(:done 1)", "(frob 1)"] {
        let refusal = notebook
            .submit(&format!("(assert (x:1 :t/pair {call}))"))
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refusal, Err(Ok(Error::Refused(_)))),
            "{call}: {refusal:?}"
        );
    }
    notebook.submit("(assert (x:2 :t/pair :done))").await?;
    let refusal = notebook
        .submit("(assert (x:3 :t/pair ([:done] 1)))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&refusal, Err(Ok(Error::Unbuilt(..)))),
        "{refusal:?}"
    );
    let (rows, _) = notebook
        .submit("(select (?x :t/pair ([:done] ?v)))")
        .await?;
    assert_eq!(rows, vec!["(x:2 :t/pair :done)"]);
    Ok(())
}
