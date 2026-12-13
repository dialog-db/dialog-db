//! `query` is no word of the notation (`track-concept.md` C7): a
//! document writing `(query …)` with no macro of that name fails as any
//! form nothing defines does, `(frobnicate …)`, and the name is free for
//! a document's own macro.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CARDS: &str = "(claim (:card/title text) :xyz.card/title)\n";

/// The one refusal of `text`, checked with nothing installed.
fn refusal(text: &str) -> Error {
    let checked = check(&mut Analyzer::new().expect("the prelude"), text);
    let refused: Vec<Error> = checked
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect();
    match refused.as_slice() {
        [one] => one.clone(),
        _ => panic!("{text}: {:?}", checked.diagnostics()),
    }
}

/// `(query …)` fails exactly as `(frobnicate …)` does: the same
/// variant, and a message that differs only by the word written.
#[dialog_common::test]
fn a_query_form_fails_as_any_undefined_form_does() {
    let form = |word: &str| {
        format!("{CARDS}({word} (?c :card/heading {{:title ?t}}) (?c :card/title ?t))")
    };
    let query = refusal(&form("query"));
    let frobnicate = refusal(&form("frobnicate"));
    assert_eq!(
        std::mem::discriminant(&query),
        std::mem::discriminant(&frobnicate),
        "{query:?} against {frobnicate:?}"
    );
    assert_eq!(
        query.to_string().replace("query", "frobnicate"),
        frobnicate.to_string(),
    );
}

/// A document may define a macro named `query`, a rule about syntax in
/// the agreed spelling: here one that expands to a `concept`. It checks, installs, and a select of the concept it
/// defines answers.
#[dialog_common::test]
async fn a_document_may_define_a_macro_named_query() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let document = format!(
        "{CARDS}\
         (deduce {{:when #{{(expand (query ?head ?premise))}}\n\
                   :assert #{{(syntax (concept ?head ?premise))}}\n\
                   :name :query}})\n\
         (query (?c :card/heading {{:title ?t}}) (?c :card/title ?t))\n\
         (assert (card:a :card/title \"one\"))\n\
         (select (?c :card/heading {{:title ?t}}))"
    );
    let (report, diagnostics) = notebook.submit(&document).await?;
    assert!(
        diagnostics.iter().all(|said| said.refusal.is_none()),
        "{diagnostics:?}"
    );
    assert_eq!(report, [r#"(concept.card card:a heading: {:title "one"})"#]);
    Ok(())
}
