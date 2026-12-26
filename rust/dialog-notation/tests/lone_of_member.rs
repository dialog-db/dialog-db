//! A record whose one member is `:of` is that record wherever a fact holds
//! it, written with a subject or with none (#1865).

use anyhow::Result;
use dialog_notation::{Error, parse};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The values the rows of `select` hold under `relation`, sorted.
async fn values(notebook: &mut Notebook, relation: &str) -> Result<Vec<String>> {
    let (rows, _) = notebook
        .submit(&format!("(select (?e {relation} ?v))"))
        .await?;
    let mut held: Vec<String> = rows
        .iter()
        .filter_map(|row| row.split_once(&format!(" {relation} ")))
        .map(|(_, value)| value.trim_end_matches(')').to_string())
        .collect();
    held.sort();
    Ok(held)
}

async fn declared(claims: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(claims).await?;
    Ok(notebook)
}

/// What `text` is refused with.
async fn refused(notebook: &mut Notebook, text: &str) -> Result<Error> {
    match notebook.submit(text).await {
        Ok(answered) => anyhow::bail!("{text} is accepted: {answered:?}"),
        Err(error) => error.downcast::<Error>(),
    }
}

#[dialog_common::test]
async fn it_stores_a_record_of_one_of_member_as_written() -> Result<()> {
    let mut notebook = declared("(claim (:app/sum {:of integer}) :demo.app/sum)").await?;
    notebook.submit("(assert (:app/sum {:of 3}))").await?;
    notebook.submit("(assert (t:1 :app/sum {:of 4}))").await?;
    assert_eq!(
        values(&mut notebook, ":app/sum").await?,
        ["{:of 3}", "{:of 4}"]
    );
    let (rows, _) = notebook.submit("(select (?e :app/sum {:of ?v}))").await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    for bare in ["(assert (:app/sum 3))", "(assert (t:1 :app/sum 3))"] {
        let error = refused(&mut notebook, bare).await?;
        assert!(
            matches!(&error, Error::Refused(said) if said.contains("3 where a record, ")),
            "{bare}: {error:?}"
        );
    }
    Ok(())
}

/// Under a claim of a number the record is refused, and is not the number.
#[dialog_common::test]
async fn it_refuses_the_record_where_its_member_would_stand() -> Result<()> {
    let mut notebook = declared("(claim (:app/sum integer) :demo.app/sum)").await?;
    let error = refused(&mut notebook, "(assert (:app/sum {:of 3}))").await?;
    assert!(
        matches!(&error, Error::Refused(said) if said.contains("{:of 3} where integer stands")),
        "{error:?}"
    );
    assert_eq!(values(&mut notebook, ":app/sum").await?, [""; 0]);
    Ok(())
}

/// The record and what it holds are two values, whatever the depth.
#[dialog_common::test]
async fn it_tells_the_record_from_its_member() -> Result<()> {
    let mut notebook = declared("(claim (:app/sum any) :demo.app/sum)").await?;
    for value in ["{:of 4}", "4", "{:of {:of 1}}", "{:of 1}", "{:by 2 :of 4}"] {
        notebook
            .submit(&format!("(assert (:app/sum {value}))"))
            .await?;
    }
    assert_eq!(
        values(&mut notebook, ":app/sum").await?,
        ["4", "{:by 2 :of 4}", "{:of 1}", "{:of 4}", "{:of {:of 1}}"]
    );
    Ok(())
}

/// A command sends the record, and an effect receives it.
#[dialog_common::test]
async fn it_sends_and_receives_the_record() -> Result<()> {
    let mut notebook = declared(
        "(claim (:app/sum {:of integer}) :demo.app/sum)
         (claim (:app/told* integer) :demo.app/told)
         (effect (_ :app/sum! {:of ?v}) @name :app/tell (assert (t:9 :app/told* ?v)))",
    )
    .await?;
    notebook.submit("(:app/sum! {:of 3})").await?;
    assert_eq!(values(&mut notebook, ":app/told*").await?, ["3"]);
    Ok(())
}

/// A rule concludes it, and writes it with no subject.
#[dialog_common::test]
async fn it_concludes_and_writes_the_record_in_a_rule() -> Result<()> {
    let mut notebook = declared(
        "(claim (:app/n integer) :demo.app/n)
         (claim (:app/two {:of integer}) :demo.app/two)
         (claim (:app/sum {:of integer}) :demo.app/sum)
         (deduce (?t :app/two {:of ?n}) (?t :app/n ?n))
         (induce {:when #{(?t :app/n ?n)} :assert #{(:app/sum {:of ?n})}})",
    )
    .await?;
    notebook.submit("(assert (t:1 :app/n 7))").await?;
    assert_eq!(values(&mut notebook, ":app/two").await?, ["{:of 7}"]);
    assert_eq!(values(&mut notebook, ":app/sum").await?, ["{:of 7}"]);
    Ok(())
}

/// A rule about syntax writes the record where it names the relation and
/// where it is given one, and takes the record apart.
#[dialog_common::test]
async fn it_keeps_the_record_in_a_rule_about_syntax() -> Result<()> {
    let claims = "(claim (:app/sum any) :demo.app/sum)";
    for (rule, call, stored) in [
        (
            "(expand (app/keep ?v))} :assert #{(syntax (assert (:app/sum {:of ?v})))",
            "(app/keep 3)",
            "{:of 3}",
        ),
        (
            "(expand (app/keep ?r ?v))} :assert #{(syntax (assert (?r {:of ?v})))",
            "(app/keep :app/sum 3)",
            "{:of 3}",
        ),
        (
            "(expand (app/keep (:app/sum {:of ?v})))} :assert #{(syntax (assert (:app/sum {:by ?v})))",
            "(app/keep (:app/sum {:of 3}))",
            "{:by 3}",
        ),
        (
            "(expand (app/keep (?r {:of ?v})))} :assert #{(syntax (assert (?r {:by ?v})))",
            "(app/keep (:app/sum {:of 3}))",
            "{:by 3}",
        ),
        // Of a word, it is the call with one part, as written.
        (
            "(expand (app/keep (?w {:of ?v})))} :assert #{(syntax (assert (:app/sum {:by ?v})))",
            "(app/keep (todo 3))",
            "{:by 3}",
        ),
    ] {
        let mut notebook = declared(claims).await?;
        let text = format!("(deduce {{:when #{{{rule}}} :name :app/keep}}) {call}");
        notebook
            .submit(&text)
            .await
            .map_err(|error| error.context(text.clone()))?;
        assert_eq!(values(&mut notebook, ":app/sum").await?, [stored], "{text}");
    }
    Ok(())
}

/// What is printed reads back as the same syntax.
#[dialog_common::test]
fn it_prints_the_record_as_it_reads() -> Result<()> {
    for (text, printed) in [
        ("(:app/sum {:of 3})", "(:app/sum {:of 3})"),
        ("(:app/sum 3)", "(:app/sum 3)"),
        ("(todo {:of 3})", "(todo 3)"),
    ] {
        let read = parse(text)?;
        let said = read[0].to_string();
        assert_eq!(said, printed);
        assert_eq!(parse(&said)?, read);
    }
    Ok(())
}
