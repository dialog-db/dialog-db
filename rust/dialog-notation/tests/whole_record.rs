//! A record a rule writes whole fits the claim it is written into (#1280):
//! the rule is refused where the claim the record was read by does not say
//! that it fits.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;

use dialog_notation::{Analyzer, Error, Step, check};
use session::Notebook;

const CLAIMS: &str = "(claim (:out/r* {:a text}) :xyz.out/r)
    (claim (:out/may* {:a text :b (option natural)}) :xyz.out/may)
    (claim (:in/r* {:b natural}) :xyz.in/r)
    (claim (:in/same* {:a text}) :xyz.in/same)
    (claim (:in/more* {:a text :b natural}) :xyz.in/more)
    (claim (:in/may* {:a (option text)}) :xyz.in/may)
    (claim (:in/kind* {:a natural}) :xyz.in/kind)
    (claim (:in/any* {:a any}) :xyz.in/any)
    (claim (:in/t text) :xyz.in/t)";

/// Submit `rule` after [`CLAIMS`] and assert that it is refused as a value of
/// another type than its claim's, and that nothing of it is kept.
async fn refused(rule: &str) -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let error = notebook.submit(rule).await.expect_err(rule);
    assert!(
        matches!(error.downcast_ref::<Error>(), Some(Error::Mistyped(_))),
        "{rule}: {error:#}"
    );
    notebook
        .submit(
            "(assert (c:1 :in/r* {:b 1})) (assert (c:1 :in/more* {:a \"x\" :b 1}))
             (assert (c:1 :in/kind* {:a 1})) (assert (c:1 :in/t \"t\"))",
        )
        .await?;
    let (rows, _) = notebook.submit("(select (?t :out/r* ?v))").await?;
    assert!(rows.is_empty(), "{rule}: {rows:?}");
    Ok(())
}

/// A record of other members than the claim's, of fewer or of more, or with
/// a member of another type, is refused where a rule writes it whole.
#[dialog_common::test]
async fn it_refuses_a_whole_record_its_claim_does_not_describe() -> Result<()> {
    for source in ["in/r*", "in/more*", "in/may*", "in/kind*"] {
        refused(&format!("(deduce (?t :out/r* ?v) (?t :{source} ?v))")).await?;
        refused(&format!(
            "(induce {{:when #{{(?t :{source} ?v)}} :assert #{{(?t :out/r* ?v)}}}})"
        ))
        .await?;
    }
    Ok(())
}

/// A value that is no record is refused in a claim of one, and a record in a
/// claim of a text.
#[dialog_common::test]
async fn it_refuses_a_value_that_is_no_record() -> Result<()> {
    refused("(deduce (?t :out/r* ?v) (?t :in/t ?v))").await?;
    refused("(claim (:out/t* text) :xyz.out/t) (deduce (?t :out/t* ?v) (?t :in/same* ?v))").await
}

/// A concept with no written claim says nothing of the record it gives, so
/// the record is refused whole, and taken by its members.
#[dialog_common::test]
async fn it_refuses_a_whole_record_of_a_concept_with_no_written_claim() -> Result<()> {
    for concept in [
        "(concept (?x :k/w* {:a ?v}) (?x :in/t ?v))",
        "(concept (?x :k/w* ?v) (?x :in/t ?v))",
    ] {
        refused(&format!("{concept} (deduce (?t :out/r* ?v) (?t :k/w* ?v))")).await?;
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(concept (?x :k/w* {:a ?v}) (?x :in/t ?v))
             (deduce (?t :out/r* {:a ?a}) (?t :k/w* {:a ?a}))
             (assert (c:1 :in/t \"t\"))",
        )
        .await?;
    let (rows, _) = notebook.submit("(select (?t :out/r* {:a ?v}))").await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    Ok(())
}

/// The claim the refusal says to write is one that has the record taken.
#[dialog_common::test]
async fn it_takes_the_record_once_the_claim_it_names_is_written() -> Result<()> {
    let concept = "(concept (?x :k/w* {:a ?v}) (?x :in/t ?v))";
    let write = "(deduce (?t :out/r* ?v) (?t :k/w* ?v))";
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let error = notebook
        .submit(&format!("{concept} {write}"))
        .await
        .expect_err("no claim is written for the concept");
    let Some(Error::Mistyped(misfit)) = error.downcast_ref::<Error>() else {
        panic!("{error:#}");
    };
    let why = misfit.whole.as_deref().expect("a record is written whole");
    let claim = why
        .split('`')
        .find(|part| part.starts_with("(claim "))
        .expect("the claim to write");
    notebook
        .submit(&format!(
            "{claim} {concept} {write} (assert (c:1 :in/t \"t\"))"
        ))
        .await?;
    let (rows, _) = notebook.submit("(select (?t :out/r* {:a ?v}))").await?;
    assert_eq!(rows.len(), 1, "{claim}: {rows:?}");
    Ok(())
}

/// A record every value of which the claim takes is written whole: of the same
/// members, with a required one the claim makes optional, and with one
/// claimed `any`.
#[dialog_common::test]
async fn it_takes_a_whole_record_its_claim_describes() -> Result<()> {
    for (into, source, record) in [
        ("out/r*", "in/same*", "{:a \"x\"}"),
        ("out/may*", "in/same*", "{:a \"x\"}"),
        ("out/may*", "in/more*", "{:a \"x\" :b 1}"),
        ("out/r*", "in/any*", "{:a \"x\"}"),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit(&format!(
                "(deduce (?t :{into} ?v) (?t :{source} ?v)) (assert (c:1 :{source} {record}))"
            ))
            .await?;
        let (rows, _) = notebook
            .submit(&format!("(select (?t :{into} ?v))"))
            .await?;
        assert_eq!(rows.len(), 1, "{source} into {into}: {rows:?}");
    }
    Ok(())
}

/// A relation with no written claim takes whatever its definitions conclude:
/// a value that is no record, a record whole, and one of other members than
/// another definition of it has.
#[dialog_common::test]
async fn it_judges_no_write_into_a_relation_with_no_written_claim() -> Result<()> {
    for (definitions, expected) in [
        ("(concept (?x :k/w* ?v) (?x :in/t ?v))", 1),
        ("(concept (?x :k/w* ?v) (?x :in/r* ?v))", 1),
        (
            "(concept (?x :k/w* {:a ?v}) (?x :in/t ?v)) (concept (?x :k/w* ?v) (?x :in/r* ?v))",
            2,
        ),
        (
            "(concept (?x :k/w* ?v) (?x :in/r* ?v)) (concept (?x :k/w* {:a ?v}) (?x :in/t ?v))",
            2,
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook.submit(definitions).await?;
        notebook
            .submit("(assert (c:1 :in/t \"t\")) (assert (c:1 :in/r* {:b 1}))")
            .await?;
        let (rows, _) = notebook.submit("(select (?t :k/w* ?v))").await?;
        assert_eq!(rows.len(), expected, "{definitions}: {rows:?}");
    }
    Ok(())
}

/// A rule that writes a record whole and is taken compiles to the rule it
/// was, so one a replica holds is the one its document writes again: the
/// identities are those of integration before the check.
#[dialog_common::test]
fn it_keeps_the_identity_of_a_rule_it_takes() -> Result<()> {
    for (rule, expected) in [
        (
            "(deduce (?t :out/r* ?v) (?t :in/same* ?v))",
            "rule:4qyHC12iJpvcXWfBPVKZK9A8MidkyQqwovdwN5bJCMAk",
        ),
        (
            "(deduce (?t :out/may* ?v) (?t :in/more* ?v))",
            "rule:52sEQe5ER1dUxU5KDVh9KoNecJpx11Xq3ScTR2B74Nbn",
        ),
        (
            "(deduce (?t :out/r* ?v) (?t :in/any* ?v))",
            "rule:FZTtwQw78S51opwFJFoeejMDR4Ax9jLXhnXkhdLWt71t",
        ),
        (
            "(induce {:when #{(?t :in/same* ?v)} :assert #{(?t :out/r* ?v)}})",
            "rule:6nLSfUXqz2iEkRE6zV3u9i7oLeuA6TShWuYP7LrFY46r",
        ),
    ] {
        let checked = check(&mut Analyzer::new()?, &format!("{CLAIMS} {rule}"));
        assert_eq!(checked.refusals().count(), 0, "{rule}");
        let found: Vec<String> = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this().to_string()),
                Step::Induce(rule) => Some(rule.this().to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(found, [expected], "{rule}");
    }
    Ok(())
}
