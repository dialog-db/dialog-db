//! `query` is no word of the notation (`track-concept.md` C7): a
//! document writing `(query …)` with no macro of that name fails as any
//! form nothing defines does, `(frobnicate …)`. A document's own query
//! macro is named under a namespace, `app/query`: a macro word without
//! one is the dialog core's (D2), and is refused at the check.
//!
//! A macro word has one definition, the clauses one document writes for
//! it, tried in the order written. A second definition of a word in force
//! is refused at the check, each definition listed so the author can
//! choose (D1, option C).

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

/// A document may define its own query macro under a namespace,
/// `app/query`, a rule about syntax in the agreed spelling: here one that
/// expands to a `concept`. It checks, installs, and a select of the
/// concept it defines answers.
#[dialog_common::test]
async fn a_document_may_define_a_macro_named_app_query() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let document = format!(
        "{CARDS}\
         (deduce {{:when #{{(expand (app/query ?head ?premise))}}\n\
                   :assert #{{(syntax (concept ?head ?premise))}}\n\
                   :name :app/query}})\n\
         (app/query (?c :card/heading {{:title ?t}}) (?c :card/title ?t))\n\
         (assert (card:a :card/title \"one\"))\n\
         (select (?c :card/heading {{:title ?t}}))"
    );
    let (report, diagnostics) = notebook.submit(&document).await?;
    assert!(
        diagnostics.iter().all(|said| said.refusal.is_none()),
        "{diagnostics:?}"
    );
    assert_eq!(report, [r#"(card:a :card/heading {:title "one"})"#]);
    Ok(())
}

/// Every refusal of `text`, checked with nothing installed.
fn refusals(text: &str) -> Vec<Error> {
    check(&mut Analyzer::new().expect("the prelude"), text)
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect()
}

/// A rule about syntax for `word`, named `name`, that asserts `title`
/// of `card:a`.
fn titling(word: &str, name: &str, title: &str) -> String {
    format!(
        "(deduce {{:when #{{(expand ({word}))}}\n\
                  :assert #{{(syntax (assert (card:a :card/title \"{title}\")))}}\n\
                  :name :{name}}})\n"
    )
}

/// What the first refusal of submitting `text` to `notebook` is, as the
/// notation's error.
async fn refused(notebook: &mut Notebook, text: &str) -> Error {
    match notebook.submit(text).await {
        Ok(submitted) => panic!("{text} was taken: {submitted:?}"),
        Err(error) => error
            .downcast::<Error>()
            .unwrap_or_else(|error| panic!("{error:#}")),
    }
}

/// A bare `query` macro is refused where it is defined, as a word
/// without a namespace, the core's (D2): its use is then a form nothing
/// defines, and the document holds nothing of the macro.
#[dialog_common::test]
fn a_bare_query_macro_is_refused_as_the_cores() {
    let refused = refusals(&format!(
        "{CARDS}\
         (deduce {{:when #{{(expand (query ?head ?premise))}}\n\
                   :assert #{{(syntax (concept ?head ?premise))}}\n\
                   :name :query}})\n\
         (query (?c :card/heading {{:title ?t}}) (?c :card/title ?t))"
    ));
    assert!(
        matches!(refused.first(), Some(Error::Unnamespaced(word, why))
            if word == "query" && why.contains("`app/query`")),
        "{refused:?}"
    );
    assert!(
        matches!(refused.as_slice(), [_, Error::Unknown(_)]),
        "the use reads as a form nothing defines: {refused:?}"
    );
}

/// A document's rule for a word of the prelude is refused as the core's
/// word (D2), naming the prelude, not as a second definition: the author
/// wrote one definition, and the cure is a namespace.
#[dialog_common::test]
fn a_rule_for_a_word_of_the_prelude_is_refused_as_the_cores() {
    let refused = refusals(&format!("{CARDS}{}", titling("command", "mine", "one")));
    assert!(
        matches!(refused.as_slice(), [Error::Unnamespaced(word, why)]
            if word == "command" && why.contains("a written form of the prelude")),
        "{refused:?}"
    );
}

/// The clauses of one definition are tried in the order written, the
/// first that applies taking the form; written the other way round, the
/// other one takes it. Clauses named apart are still the one definition
/// of their word.
#[dialog_common::test]
async fn the_clauses_of_a_definition_apply_in_the_order_written() -> Result<()> {
    for (first, second) in [("one", "two"), ("two", "one")] {
        let mut notebook = Notebook::open().await?;
        let document = format!(
            "{CARDS}{}{}(app/title)\n(select (card:a :card/title ?t))",
            titling("app/title", "app/first", first),
            titling("app/title", "app/second", second),
        );
        let (report, diagnostics) = notebook.submit(&document).await?;
        assert!(
            diagnostics.iter().all(|said| said.refusal.is_none()),
            "{diagnostics:?}"
        );
        assert_eq!(report, [format!(r#"(card:a :card/title "{first}")"#)]);
    }
    Ok(())
}

/// A later document's definition of a word an earlier document defined
/// is refused at its check, listing both definitions, and nothing of it
/// is written: the word keeps the definition in force, and the use
/// beside the refused definition writes nothing either.
#[dialog_common::test]
async fn a_second_definition_of_a_word_is_refused_listing_each() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            "{CARDS}{}",
            titling("app/title", "app/title", "one")
        ))
        .await?;
    let error = refused(
        &mut notebook,
        &format!("{}(app/title)", titling("app/title", "app/title", "two")),
    )
    .await;
    assert!(
        matches!(&error, Error::Definitions(word, each)
            if word == "app/title"
                && matches!(each.as_slice(), [earlier, this]
                    if earlier.starts_with("an earlier document's")
                        && earlier.contains("\"one\"")
                        && this.starts_with("this document's")
                        && this.contains("\"two\""))),
        "{error:?}"
    );
    let (report, _) = notebook.submit("(select (card:a :card/title ?t))").await?;
    assert_eq!(report, Vec::<String>::new(), "nothing was written");
    let (report, _) = notebook
        .submit("(app/title)\n(select (card:a :card/title ?t))")
        .await?;
    assert_eq!(report, [r#"(card:a :card/title "one")"#]);
    Ok(())
}

/// The definition in force written again by a later document is the
/// same definition, not a second: it is taken.
#[dialog_common::test]
async fn the_definition_in_force_written_again_is_taken() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let definition = titling("app/title", "app/title", "one");
    notebook.submit(&format!("{CARDS}{definition}")).await?;
    let (report, diagnostics) = notebook
        .submit(&format!(
            "{definition}(app/title)\n(select (card:a :card/title ?t))"
        ))
        .await?;
    assert!(
        diagnostics.iter().all(|said| said.refusal.is_none()),
        "{diagnostics:?}"
    );
    assert_eq!(report, [r#"(card:a :card/title "one")"#]);
    Ok(())
}

/// A word one document defines both as a rule about syntax and as a
/// rule of the older spelling has two definitions: each form is refused,
/// listing both, and the document writes nothing.
#[dialog_common::test]
async fn a_word_defined_in_both_spellings_is_refused_listing_each() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CARDS).await?;
    let document = format!(
        "{}(rule (syntax (assert (card:a :card/title \"two\"))) (expand (app/title)))\n\
         (assert (card:b :card/title \"three\"))",
        titling("app/title", "app/title", "one")
    );
    let each = refusals(&format!("{CARDS}{document}"));
    let listed = |error: &Error| {
        matches!(error, Error::Definitions(word, each)
            if word == "app/title"
                && matches!(each.as_slice(), [this, older]
                    if this.starts_with("this document's,")
                        && older.starts_with("this document's in the older spelling")))
    };
    assert!(
        matches!(each.as_slice(), [one, two] if listed(one) && listed(two)),
        "{each:?}"
    );
    let error = refused(&mut notebook, &document).await;
    assert!(listed(&error), "{error:?}");
    let (report, _) = notebook.submit("(select (?c :card/title ?t))").await?;
    assert_eq!(report, Vec::<String>::new(), "nothing was written");
    Ok(())
}
