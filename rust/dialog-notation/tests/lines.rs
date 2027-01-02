//! What a document writes where the primitive forms read a value wrapped in a
//! type, a pick, a cardinality or a layer: a line, `of:`, `is:`, `as:`,
//! `cardinality:` and `in:`, in every position (gaps row 56).

#![allow(deprecated)]

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

async fn report(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(text).await?.0)
}

/// A claim's relation is written by a fact at the top level and in a
/// write's head, and its cardinality decides whether the write succeeds
/// the newest claim.
#[dialog_common::test]
async fn it_writes_a_domain_through_a_line_in_every_write() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :n/v :the xyz.n/v :as integer)
             (concept :n/w :the xyz.n/w :as integer)
             (assert (x:1 :n/v 3))",
        )
        .await?;
    notebook.submit("(assert (x:1 :n/v 4))").await?;
    let read = "(select (?x :n/v ?v))";
    assert_eq!(report(&mut notebook, read).await?, vec!["(x:1 :n/v 4)"]);
    notebook
        .submit(
            "(induce {:when   #{(?x :n/v ?v) (unless (?x :n/w ?v))}
                      :assert #{(?x :n/w ?v)}})
             (assert (x:1 :n/v 6))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?x :n/w ?v))").await?,
        vec!["(x:1 :n/w 6)"]
    );
    Ok(())
}

/// A deduction's head derives a claim's relation, read as the claim
/// types it.
#[dialog_common::test]
async fn it_derives_a_domain_through_a_line() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :n/v :the xyz.n/v :as integer)
             (concept :out/v :the xyz.out/v :as integer)
             (rule (deduce (?t :out/v ?v)) (?t :n/v ?v))
             (assert (x:1 :n/v 3))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :out/v ?v))").await?,
        vec!["(x:1 :out/v 3)"]
    );
    Ok(())
}

/// The greatest and the least of a deduced relation's values are gathered as
/// those of a stored one are.
#[dialog_common::test]
async fn it_elects_a_derived_attributes_value_as_a_line_does() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :item/list :the xyz.item/list :as entity)
             (concept :item/size :the xyz.item/size :as integer)
             (concept :list/size :the xyz.list/size :as integer)
             (rule (deduce (?l :list/size* ?n))
               (?i :item/list ?l)
               (?i :item/size ?n))
             (assert (item:a :item/list list:home :item/size 3))
             (assert (item:b :item/list list:home :item/size 7))",
        )
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select {:l ?l :n ?n} (?l :list/size* ?each) (?n = (max ?each)))"
        )
        .await?,
        vec!["{:l list:home :n 7}"]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select {:l ?l :n ?n} (?l :list/size* ?each) (?n = (min ?each)))"
        )
        .await?,
        vec!["{:l list:home :n 3}"]
    );
    Ok(())
}

/// A deduced relation of a listed type, `#[:open :done]`, holds every
/// case its deduction concludes.
#[dialog_common::test]
async fn it_lists_a_derived_attributes_cases_as_a_line_does() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :item/list :the xyz.item/list :as entity)
             (concept :item/state :the xyz.item/state :as #[:open :done])
             (concept :list/state :the xyz.list/state :as #[:open :done])
             (rule (deduce (?l :list/state* ?s))
               (?i :item/list ?l)
               (?i :item/state ?s))
             (assert (item:a :item/list list:home :item/state :open))
             (assert (item:b :item/list list:home :item/state :done))",
        )
        .await?;
    let mut every = report(&mut notebook, "(select (?l :list/state* ?s))").await?;
    every.sort();
    assert_eq!(
        every,
        vec![
            "(list:home :list/state* :done)",
            "(list:home :list/state* :open)"
        ]
    );
    Ok(())
}

/// Waits for A2 (ranked order): electing by the listing order of a listed
/// type `#[:open :done]`. Until then it is refused (`unranked_listing.rs`).
#[dialog_common::test]
#[ignore = "waits for A2 (ranked order)"]
async fn it_elects_a_derived_attributes_cases_by_their_listing() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :item/list :the xyz.item/list :as entity)
             (concept :item/state :the xyz.item/state :as #[:open :done])
             (concept :list/state :the xyz.list/state :as #[:open :done])
             (rule (deduce (?l :list/state* ?s))
               (?i :item/list ?l)
               (?i :item/state ?s))
             (assert (item:a :item/list list:home :item/state :open))
             (assert (item:b :item/list list:home :item/state :done))",
        )
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select {:l ?l :s ?s} (?l :list/state* ?each) (?s = (max ?each)))"
        )
        .await?,
        vec!["{:l list:home :s :done}"]
    );
    Ok(())
}
