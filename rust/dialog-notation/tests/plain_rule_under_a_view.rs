//! A view that reads a record a plain rule concludes, in a space that is
//! opened again: the rule is read as any rule and nothing is said of it. It
//! builds nothing in parts, so it is no view a page fails to draw.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CONCEPTS: [&str; 4] = [
    "(concept :person/name :the io.gozala.person/name :as text)",
    "(concept :person/age :the io.gozala.person/age :as natural)",
    "(concept :gozala/person :the io.gozala/person :as {:name text :age natural})",
    "(concept :show/person :the io.gozala.show/person :as {:html any})",
];

const PERSON: &str = "(rule
  (deduce (?p :gozala/person {:name ?n :age ?a}))
  (?p :person/name ?n)
  (?p :person/age ?a))";

/// The view with its markup set by `=`, and with it written in the head.
const VIEWS: [&str; 2] = [
    "(view/html
  (?person :show/person ?view)
  (?person :gozala/person {:name ?name :age ?age})
  (?view = [:div [:p ?name] [:p ?age]]))",
    "(view/html
  (?person :show/person [:div [:p ?name] [:p ?age]])
  (?person :gozala/person {:name ?name :age ?age}))",
];

const FACTS: &str = "(assert (:gozala :person/name \"Irakli\")) (assert (:gozala :person/age 41))";

#[dialog_common::test]
async fn it_says_nothing_of_a_plain_rule_a_view_reads() -> Result<()> {
    for view in VIEWS {
        let mut notebook = Notebook::open().await?;
        for text in CONCEPTS.into_iter().chain([PERSON, FACTS, view]) {
            let (_, said) = notebook.submit(text).await?;
            assert!(said.is_empty(), "{text}: {said:?}");
        }
        notebook.reopen(&CONCEPTS)?;
        for (select, row) in [
            (
                "(select (?p :show/person ?v))",
                "(:gozala :show/person {:html [:div [:p \"Irakli\"] [:p 41]]})",
            ),
            (
                "(select (?p :gozala/person ?v))",
                "(:gozala :gozala/person {:age 41 :name \"Irakli\"})",
            ),
        ] {
            let (rows, said) = notebook.submit(select).await?;
            assert_eq!(rows, [row], "{view}");
            assert!(said.is_empty(), "{select} after {view}: {said:?}");
        }
    }
    Ok(())
}
