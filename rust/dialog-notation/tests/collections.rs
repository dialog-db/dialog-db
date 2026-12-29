//! A collection claim names the domain its entries are kept in: each
//! entry is kept under `<domain>/<key>`, the key (or position) the
//! attribute's name, as `main` and Tonk keep them. The star says how many
//! values that one attribute holds: a positional relation is always
//! starred, a text- or keyword-keyed collection is unstarred where a key
//! holds one value. A domain may be shared with ordinary attributes and
//! other collections; a separate domain is only good practice
//! (`design/notation-integration.md`, calls table, 2026-12-13).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Error;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// What `text` is refused with.
async fn refused(notebook: &mut Notebook, text: &str) -> Error {
    match notebook.submit(text).await {
        Ok(answered) => panic!("{text} is answered: {answered:?}"),
        Err(error) => match error.downcast::<Error>() {
            Ok(error) => error,
            Err(error) => panic!("{text} fails with no notation error: {error:#}"),
        },
    }
}

/// Write `the` of `of` as `is` through the engine's own spelling, as a
/// peer's fact arrives, past the checked claim.
async fn planted(notebook: &Notebook, the: &str, of: &str, is: dialog_query::Value) -> Result<()> {
    let statement = dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            the.to_string(),
        )?),
        of: of.parse::<dialog_query::Entity>()?,
        is,
        cardinality: Some(dialog_query::Cardinality::Many),
    };
    notebook
        .branch
        .transact(|transaction| {
            let statement = statement.clone();
            async move { Ok::<_, dialog_repository::CommitError>(transaction.assert(statement)) }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(())
}

/// A collection claim whose `:the` is an attribute is refused,
/// `Error::CollectionAttribute`, naming the domain it meant; nothing is
/// declared, so a write through its name is refused after it.
#[dialog_common::test]
async fn it_refuses_a_collection_claim_naming_an_attribute() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    for claim in [
        "(concept :list/item :the app.list/item :as {text entity})",
        "(concept :list/item :the app.list/item :as {position entity})",
        "(concept :list/item :the app.list/item :as {keyword entity})",
    ] {
        let error = refused(&mut notebook, claim).await;
        assert!(
            matches!(&error, Error::CollectionAttribute(_, the, domain)
                if the == ":app.list/item" && domain == ":app.list.item"),
            "{claim}: {error:?}"
        );
    }
    let error = refused(
        &mut notebook,
        r#"(assert (list:1 :list/item {"a" todo:a}))"#,
    )
    .await;
    assert!(
        !matches!(&error, Error::CollectionAttribute(..)),
        "{error:?}"
    );
    Ok(())
}

/// A claim that is no collection whose `:the` is a bare domain is
/// refused, `Error::AttributeDomain`: its facts are kept under one
/// attribute, a domain and a name.
#[dialog_common::test]
async fn it_refuses_a_claim_naming_a_bare_domain() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    for claim in [
        "(concept :todo/title :the app.todo :as text)",
        "(concept :todo/tag :the app.todo.tag :as text)",
        "(concept :todo/model :the app.todo.model :as {:title text})",
    ] {
        let error = refused(&mut notebook, claim).await;
        assert!(
            matches!(&error, Error::AttributeDomain(..)),
            "{claim}: {error:?}"
        );
    }
    Ok(())
}

/// The claims over one domain, `app.todo`: two ordinary attributes and a
/// dictionary of text over the same domain.
const SHARED: &str = r#"
(concept :todo/title :the app.todo/title :as text)
(concept :todo/done :the app.todo/done :as boolean)
(concept :todo/field :the app.todo :as {text text})"#;

/// A keyed read over a domain an ordinary attribute shares reads that
/// attribute as an entry where its value fits the entry's type, and skips
/// one whose value does not, without an error.
#[dialog_common::test]
async fn a_keyed_read_over_a_shared_domain_reads_the_attributes_that_fit() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(SHARED).await?;
    notebook
        .submit(r#"(assert (todo:a :todo/title "Milk")) (assert (todo:a :todo/done true))"#)
        .await?;
    let (rows, _) = notebook
        .submit("(select (todo:a :todo/field {?key ?value}))")
        .await?;
    assert_eq!(rows.len(), 1, "the title alone, a text: {rows:?}");
    assert!(rows[0].contains("{\"title\" \"Milk\"}"), "{rows:?}");
    Ok(())
}

/// A text key equal to an ordinary attribute's name writes that
/// attribute: the entry `{"title" …}` of `app.todo` is kept under
/// `app.todo/title`. That is the consequence of sharing a domain, and why
/// a separate domain is recommended.
#[dialog_common::test]
async fn a_text_key_equal_to_an_attributes_name_writes_that_attribute() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(SHARED).await?;
    notebook
        .submit(r#"(assert (todo:a :todo/field {"title" "Tea"}))"#)
        .await?;
    let (rows, _) = notebook.submit("(select (todo:a :todo/title ?t))").await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(rows[0].contains("\"Tea\""), "{rows:?}");
    Ok(())
}

/// A positional read over a domain an ordinary attribute shares reads
/// position names only: `app.list.item/note` is no member. What a peer
/// writes into the domain past the checked claim, a name that is no
/// position or a member of the wrong type, is skipped and is no error.
#[dialog_common::test]
async fn a_positional_read_over_a_shared_domain_reads_positions_only() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :list/item :the app.list.item :as {position entity})
(concept :list/note :the app.list.item/note :as text)
(concept :list/append :the app.list/append :as {:list entity :item entity})
(induce {:when   #{(_ :list/append! {:list ?l :item ?t})
                   ({:member ?t :after "" :before ""} position ?at)}
         :assert #{(?l :list/item* {?at ?t})}})"#,
        )
        .await?;
    notebook
        .submit(r#"(assert (list:1 :list/note "errands"))"#)
        .await?;
    notebook
        .submit("(:list/append! {:list list:1 :item todo:a})")
        .await?;
    planted(
        &notebook,
        "app.list.item/stray",
        "list:1",
        dialog_query::Value::Entity("todo:b".parse()?),
    )
    .await?;
    planted(
        &notebook,
        "app.list.item/V",
        "list:1",
        dialog_query::Value::String("no entity".into()),
    )
    .await?;
    let (rows, _) = notebook
        .submit("(select (list:1 :list/item* {?at ?t}))")
        .await?;
    assert_eq!(rows.len(), 1, "the appended member alone: {rows:?}");
    assert!(rows[0].contains("todo:a"), "{rows:?}");
    let (notes, _) = notebook.submit("(select (list:1 :list/note ?n))").await?;
    assert_eq!(notes.len(), 1, "the note reads as before: {notes:?}");
    Ok(())
}
