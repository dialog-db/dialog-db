//! A concept's optional field, `optional: true` on its line, as the
//! engine has it since #932 (the maintainer, 2026-12-01): binding an
//! optional field to a variable means present or absent. An entity
//! without the field is read, its variable absent; a write may leave
//! the field out; a read may leave it out without `...`, and is then
//! the read that does not say it.
//!
//! What an absent variable does where it is read again is the engine's,
//! pinned here as the notation reaches it: it equals only another
//! absent, so a second optional field read into it holds where both are
//! absent or both equal; a required field read into it, or `(== ?r v)`,
//! never holds; `(!= ?r v)`, the absence of `==`, always holds.
//!
//! A variable bound by an optional field and read nowhere else tests
//! nothing, present and absent alike, and the engine drops it: the
//! notation refuses it, saying to drop it or read it.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Declaration, check};
use dialog_query::ConceptDescriptor;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// An account: a required name, an optional `retired-at`, an optional
/// `noted-at`, and a required label. Alice retired in 2026 and is
/// labelled 2026; bob has not retired and is labelled x.
const ACCOUNTS: &str = r#"
    (concept (account ?a name: ?n retired-at: ?r noted-at: ?t label: ?l)
      (xyz.account/name of: ?a is: ?n as: :text cardinality: :one)
      (xyz.account/retired-at of: ?a is: ?r as: :text cardinality: :one optional: true)
      (xyz.account/noted-at of: ?a is: ?t as: :text cardinality: :one optional: true)
      (xyz.account/label of: ?a is: ?l as: :text cardinality: :one))
    (assert (account account:alice name: "alice" retired-at: "2026" label: "2026"))
    (assert (account account:bob name: "bob" label: "x"))
"#;

/// A notebook holding `ACCOUNTS`.
async fn accounts() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(ACCOUNTS).await?;
    Ok(notebook)
}

/// The names `premises` select, over `ACCOUNTS`.
async fn named(premises: &str) -> Result<Vec<String>> {
    let mut notebook = accounts().await?;
    Ok(notebook
        .submit(&format!(
            "(query (account/named ?a is: ?n) (account ?a name: ?n ...) {premises})\n(select (account/named ?a is: ?n))"
        ))
        .await?
        .0)
}

/// The refusal `text` meets over `ACCOUNTS`.
async fn refused(text: &str) -> Result<String> {
    let mut notebook = accounts().await?;
    match notebook.submit(text).await {
        Ok(answer) => anyhow::bail!("{text} is answered: {answer:?}"),
        Err(error) => Ok(format!("{error:#}")),
    }
}

#[dialog_common::test]
fn it_gives_an_optional_field_the_concept_the_engine_gives_its_descriptor() {
    let text = "(concept (account ?a name: ?n retired-at: ?r)\n  \
        (xyz.account/name of: ?a is: ?n as: :text cardinality: :one)\n  \
        (xyz.account/retired-at of: ?a is: ?r as: :text cardinality: :one optional: true))\n";
    let checked = check(&mut Analyzer::new().expect("the prelude"), text);
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let Some(Declaration::Concept(concept)) = checked.declarations().first() else {
        panic!("a concept: {:?}", checked.declarations());
    };
    let engine: ConceptDescriptor = serde_json::from_value(serde_json::json!({
        "with": {
            "name": { "the": "xyz.account/name", "as": "text:", "cardinality": "one" },
            "retired-at": {
                "the": "xyz.account/retired-at",
                "as": "text:",
                "cardinality": "one",
                "optional": true
            }
        }
    }))
    .expect("the engine reads the descriptor");
    assert_eq!(concept.descriptors[0].this(), engine.this());
    assert!(concept.lines[1].optional);
    assert!(!concept.lines[0].optional);
}

#[dialog_common::test]
async fn it_writes_an_entity_without_its_optional_field_and_reads_it_absent() -> Result<()> {
    let mut notebook = accounts().await?;
    assert_eq!(
        notebook
            .submit("(select (account ?a name: ?n retired-at: ?r noted-at: ?t label: ?l))")
            .await?
            .0,
        vec![
            r#"(xyz.account account:alice label: "2026" name: "alice" retired-at: "2026")"#,
            r#"(xyz.account account:bob label: "x" name: "bob")"#,
        ]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_concept_leaving_its_optional_fields_out() -> Result<()> {
    let mut notebook = accounts().await?;
    assert_eq!(
        notebook
            .submit("(select (account ?a name: ?n label: ?l))")
            .await?
            .0,
        vec![
            r#"(xyz.account account:alice label: "2026" name: "alice")"#,
            r#"(xyz.account account:bob label: "x" name: "bob")"#,
        ]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_still_refuses_a_write_leaving_out_a_required_field() -> Result<()> {
    let refusal = refused(r#"(assert (account account:carol name: "carol"))"#).await?;
    assert!(refusal.contains("xyz.account/label"), "{refusal}");
    assert!(!refusal.contains("retired-at"), "{refusal}");
    Ok(())
}

#[dialog_common::test]
async fn it_reads_an_absent_variable_again_as_the_engine_does() -> Result<()> {
    // A second optional field: both absent, or both the same.
    assert_eq!(
        named("(account ?a retired-at: ?r noted-at: ?r ...)").await?,
        vec![r#"(account/named account:bob is: "bob")"#]
    );
    // A required field: never absent.
    assert_eq!(
        named("(account ?a retired-at: ?r label: ?r ...)").await?,
        vec![r#"(account/named account:alice is: "alice")"#]
    );
    // `==` never holds of an absent value, and `!=` always does.
    assert_eq!(
        named(r#"(account ?a retired-at: ?r ...) (== ?r is: "2026")"#).await?,
        vec![r#"(account/named account:alice is: "alice")"#]
    );
    assert_eq!(
        named(r#"(account ?a retired-at: ?r ...) (!= ?r is: "2026")"#).await?,
        vec![r#"(account/named account:bob is: "bob")"#]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_an_optional_field_bound_to_a_variable_read_nowhere_else() -> Result<()> {
    let refusal = refused(
        "(query (account/named ?a is: ?n) (account ?a name: ?n retired-at: ?r ...))\n\
         (select (account/named ?a is: ?n))",
    )
    .await?;
    assert!(
        refusal.contains("?r") && refusal.contains("retired-at") && refusal.contains("optional"),
        "{refusal}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_optional_other_than_true() -> Result<()> {
    let text = "(concept (account ?a name: ?n retired-at: ?r)\n  \
        (xyz.account/name of: ?a is: ?n as: :text cardinality: :one)\n  \
        (xyz.account/retired-at of: ?a is: ?r as: :text cardinality: :one optional: :yes))\n";
    let checked = check(&mut Analyzer::new()?, text);
    let refused = checked
        .refusals()
        .map(|refusal| refusal.message.clone())
        .collect::<Vec<_>>();
    assert!(
        refused
            .iter()
            .any(|message| message.contains("optional: true")),
        "{refused:?}"
    );
    Ok(())
}

/// A head that says a variable only optional fields bind would say
/// nothing where the field is absent, and Dialog-DB refuses such a rule
/// (`RequiredHeadFromOptional`): a rule or a query so written is refused
/// in the author's terms. A select reports the field where there is one.
#[dialog_common::test]
async fn it_refuses_a_head_saying_what_only_an_optional_field_binds() -> Result<()> {
    for form in ["rule", "query"] {
        let refusal = refused(&format!(
            "({form} (account/retired ?a is: ?r) (account ?a retired-at: ?r ...))\n\
             (select (account/retired ?a is: ?r))"
        ))
        .await?;
        assert!(
            refusal.contains("?r") && refusal.contains("only the optional `retired-at:`"),
            "{form}: {refusal}"
        );
    }
    let mut notebook = accounts().await?;
    assert_eq!(
        notebook
            .submit("(select (account ?a retired-at: ?r ...))")
            .await?
            .0,
        vec![
            r#"(xyz.account account:alice retired-at: "2026")"#,
            "(xyz.account account:bob)",
        ]
    );
    Ok(())
}
