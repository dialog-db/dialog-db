//! `query` is no word of the notation (`track-concept.md` C7): a
//! document writing `(query …)` with no macro of that name fails as any
//! form nothing defines does, `(frobnicate …)`. A document's own query
//! macro is named under a namespace, `app/query`: a macro word without
//! one is the dialog core's (D2), and is refused at the check.
//!
//! A macro word has one definition in force, the clauses one document
//! writes for it, tried in the order written, taken whole or not at all.
//! A later document's definition replaces it whole. Two definitions in
//! force at once, a word one document defines in both spellings, are
//! refused at the check, each definition listed so the author can choose
//! (D1, option C).

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Checked, Error, check, check_forms};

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

/// The refusals `checked` holds.
fn refused_in(checked: &Checked) -> Vec<Error> {
    checked
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect()
}

/// What `checked` expanded its forms to, as text.
fn analyzed(checked: &Checked) -> String {
    checked
        .analyzed()
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n")
}

/// A later document's definition of a word an earlier document defined
/// replaces it whole, every clause of it whatever each is named: the use
/// expands by the new definition alone.
#[dialog_common::test]
async fn a_later_document_replaces_a_words_definition_whole() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            "{CARDS}{}{}",
            titling("app/title", "app/first", "one"),
            titling("app/title", "app/second", "two"),
        ))
        .await?;
    let (report, diagnostics) = notebook
        .submit(&format!(
            "{}(app/title)\n(select (card:a :card/title ?t))",
            titling("app/title", "app/title", "three")
        ))
        .await?;
    assert!(
        diagnostics.iter().all(|said| said.refusal.is_none()),
        "{diagnostics:?}"
    );
    assert_eq!(report, [r#"(card:a :card/title "three")"#]);
    Ok(())
}

/// An author edits a macro: a document checked with one definition, then
/// checked again edited, is taken, and a use expands by the edit. So
/// whether the analyzer checks a document whole or form by form.
#[dialog_common::test]
fn an_edited_definition_checked_again_replaces_the_one_checked() {
    let document = |title: &str| {
        format!(
            "{CARDS}{}(app/title)",
            titling("app/title", "app/title", title)
        )
    };
    for whole in [true, false] {
        let mut analyzer = Analyzer::new().expect("the prelude");
        let mut checking = |text: &str| match whole {
            true => check(&mut analyzer, text),
            false => check_forms(&mut analyzer, text),
        };
        let first = checking(&document("one"));
        assert_eq!(refused_in(&first), Vec::<Error>::new(), "whole: {whole}");
        let edited = checking(&document("two"));
        assert_eq!(refused_in(&edited), Vec::<Error>::new(), "whole: {whole}");
        let said = analyzed(&edited);
        assert!(
            said.contains("\"two\"") && !said.contains("\"one\""),
            "whole: {whole}: {said}"
        );
    }
}

/// A refused document's definitions are not kept: after it, a use of
/// the word it defined is a form nothing defines.
#[dialog_common::test]
fn a_refused_documents_definitions_are_not_kept() {
    let mut analyzer = Analyzer::new().expect("the prelude");
    let refused = check(
        &mut analyzer,
        &format!(
            "{CARDS}{}(frobnicate 1)",
            titling("app/title", "app/title", "one")
        ),
    );
    assert!(
        matches!(refused_in(&refused).as_slice(), [Error::Unknown(_)]),
        "{:?}",
        refused_in(&refused)
    );
    let used = refused_in(&check(&mut analyzer, &format!("{CARDS}(app/title)")));
    assert!(
        matches!(used.as_slice(), [Error::Refused(why)] if why.starts_with("(app/title)")),
        "{used:?}"
    );
}

/// A definition is taken whole or not at all: checked form by form, a
/// word one of whose clauses is refused (its code has no namespace) has
/// every clause refused, the sound one saying why, and a use of the word
/// is a form nothing defines. The document mended is then taken on the
/// same analyzer, and the use expands by it.
#[dialog_common::test]
fn a_word_with_a_refused_clause_is_refused_whole() {
    let refusing = |code: &str| {
        format!(
            "(deduce {{:when #{{(expand (app/title ?x))}}\n\
                      :assert #{{(refusal ?x \"is not taken\" {code})}}\n\
                      :name :app/title}})\n"
        )
    };
    let document = |code: &str| {
        format!(
            "{CARDS}{}{}(app/title)",
            titling("app/title", "app/title", "one"),
            refusing(code)
        )
    };
    let mut analyzer = Analyzer::new().expect("the prelude");
    let checked = check_forms(&mut analyzer, &document(":bare"));
    let refused = refused_in(&checked);
    assert!(
        matches!(refused.as_slice(), [Error::Refused(whole), Error::Refused(code), Error::Refused(used)]
            if whole.contains("taken whole")
                && code.contains("a code without a namespace")
                && used.starts_with("(app/title)")),
        "{refused:?}"
    );
    let mended = check_forms(&mut analyzer, &document(":app/untaken"));
    assert_eq!(refused_in(&mended), Vec::<Error>::new());
    assert!(
        analyzed(&mended).contains("\"one\""),
        "{}",
        analyzed(&mended)
    );
}

/// A definition is taken whole however its refused clause is refused:
/// a `deduce` that is no rule about syntax as written (its `:assert` no
/// set, a key no keyword), one that writes a name the notation keeps,
/// one refused after its rules are read (a spelling not built), and one
/// whose `(expand …)` is written anywhere `:when` is read or further (a
/// set within its set, a `when:` beside the map, a vector).
/// Checked form by form, the sound clause is refused beside it, and a use
/// of the word on the same analyzer is a form nothing defines.
#[dialog_common::test]
fn a_word_is_refused_whole_whatever_refuses_its_clause() {
    for bad in [
        "(deduce {:when #{(expand (app/title ?x))} :assert (refusal ?x \"no\" :app/no) :name :app/t2})",
        "(deduce {:when #{(expand (app/title ?x))} :assert #{(refusal ?x \"no\" :app/no)} \"k\" 1})",
        "(deduce {:when #{(expand (app/title ?x))} :assert #{(syntax (assert (card:a :dialog.n/x \"two\")))} :name :app/t2})",
        "(deduce {:when #{(expand (app/title ?x))} :assert #{(syntax ([1 2] ?x))} :name :app/t2})",
        "(deduce {:when #{#{(expand (app/title ?x)) (:keyword ?x)}} :assert #{(refusal ?x \"no\" :bare)} :name :app/t2})",
        "(deduce {:when #{(expand (app/title ?x))} :assert (refusal ?x \"no\" :app/no) :name :app/t2} when: #{(:keyword ?x)})",
        "(deduce {:when [(expand (app/title ?x))] :assert #{(syntax ?x)} :name :app/t2})",
    ] {
        let mut analyzer = Analyzer::new().expect("the prelude");
        let checked = check_forms(
            &mut analyzer,
            &format!("{CARDS}{}{bad}\n", titling("app/title", "app/title", "one")),
        );
        let refused = refused_in(&checked);
        assert!(
            matches!(refused.as_slice(), [Error::Refused(whole), _] if whole.contains("taken whole")),
            "{bad}: {refused:?}"
        );
        let used = refused_in(&check_forms(&mut analyzer, &format!("{CARDS}(app/title)")));
        assert!(
            matches!(used.as_slice(), [Error::Refused(why)] if why.starts_with("(app/title)")),
            "{bad}: {used:?}"
        );
    }
}

/// A refused clause whose premises expand two words spoils both: each
/// word's sound clause is refused beside it, and neither word is defined.
#[dialog_common::test]
fn a_refused_clause_spoils_every_word_it_expands() {
    let mut analyzer = Analyzer::new().expect("the prelude");
    let checked = check_forms(
        &mut analyzer,
        &format!(
            "{CARDS}{}{}(deduce {{:when #{{(expand (app/aaa ?x)) (expand (app/title ?y))}} \
             :assert #{{(syntax ?x)}} :name :app/t2}})\n",
            titling("app/title", "app/title", "one"),
            titling("app/aaa", "app/aaa", "two"),
        ),
    );
    let refused = refused_in(&checked);
    assert!(
        matches!(refused.as_slice(), [Error::Refused(title), Error::Refused(aaa), _]
            if title.contains("taken whole") && aaa.contains("taken whole")),
        "{refused:?}"
    );
    for word in ["app/title", "app/aaa"] {
        let used = refused_in(&check_forms(&mut analyzer, &format!("{CARDS}({word})")));
        assert!(
            matches!(used.as_slice(), [Error::Refused(why)] if why.starts_with(&format!("({word})"))),
            "{word}: {used:?}"
        );
    }
}

/// An `(expand …)` a premise holds as data, in a record among `:when`,
/// is no premise and names no word: a refused clause holding one spoils
/// only the word its own premise expands, and a sound redefinition of
/// the other word in the same document is taken.
#[dialog_common::test]
fn an_expand_held_as_data_spoils_no_word() {
    let mut analyzer = Analyzer::new().expect("the prelude");
    let first = check_forms(
        &mut analyzer,
        &format!("{CARDS}{}", titling("app/other", "app/other", "old")),
    );
    assert_eq!(refused_in(&first), Vec::<Error>::new());
    let again = check_forms(
        &mut analyzer,
        &format!(
            "{CARDS}{}(deduce {{:when #{{(expand (app/title ?x)) {{:k (expand (app/other ?y))}}}} \
             :assert #{{(syntax ?x)}} :name :app/t2}})\n",
            titling("app/other", "app/other", "new")
        ),
    );
    let refused = refused_in(&again);
    assert!(
        !refused
            .iter()
            .any(|error| matches!(error, Error::Refused(why) if why.contains("taken whole"))),
        "{refused:?}"
    );
    let used = check_forms(&mut analyzer, &format!("{CARDS}(app/other)"));
    assert_eq!(refused_in(&used), Vec::<Error>::new());
    assert!(analyzed(&used).contains("\"new\""), "{}", analyzed(&used));
}

/// A set within a set within `:when`'s set is one premise whose form is
/// a set, data, as the reader takes it: an `(expand …)` in it names no
/// word, so a refused clause holding one spoils only the word its own
/// premise expands, and a sound redefinition of the other word is taken.
#[dialog_common::test]
fn an_expand_in_a_set_within_a_set_within_when_spoils_no_word() {
    let mut analyzer = Analyzer::new().expect("the prelude");
    let first = check_forms(
        &mut analyzer,
        &format!("{CARDS}{}", titling("app/other", "app/other", "old")),
    );
    assert_eq!(refused_in(&first), Vec::<Error>::new());
    let again = check_forms(
        &mut analyzer,
        &format!(
            "{CARDS}{}(deduce {{:when #{{(expand (app/title ?x)) #{{#{{(expand (app/other ?y)) \
             (:keyword ?y)}}}}}} :assert #{{(syntax ?x)}} :name :app/t2}})\n",
            titling("app/other", "app/other", "new")
        ),
    );
    let refused = refused_in(&again);
    assert!(
        !refused
            .iter()
            .any(|error| matches!(error, Error::Refused(why) if why.contains("taken whole"))),
        "{refused:?}"
    );
    let used = check_forms(&mut analyzer, &format!("{CARDS}(app/other)"));
    assert_eq!(refused_in(&used), Vec::<Error>::new());
    assert!(analyzed(&used).contains("\"new\""), "{}", analyzed(&used));
}

/// Checked form by form, a document whose definition of a word anew is
/// refused (one clause of it is) defines nothing of the word: the
/// earlier document's definition stays in force, and the document's own
/// use of the word expands by it, as what a refused definition would
/// have replaced.
#[dialog_common::test]
fn a_refused_definition_anew_leaves_the_earlier_in_force() {
    let mut analyzer = Analyzer::new().expect("the prelude");
    let first = check_forms(
        &mut analyzer,
        &format!("{CARDS}{}", titling("app/title", "app/title", "one")),
    );
    assert_eq!(refused_in(&first), Vec::<Error>::new());
    let again = check_forms(
        &mut analyzer,
        &format!(
            "{CARDS}{}(deduce {{:when #{{(expand (app/title ?x))}} \
             :assert #{{(refusal ?x \"no\" :bare)}} :name :app/t2}})\n(app/title)",
            titling("app/title", "app/title", "two")
        ),
    );
    let refused = refused_in(&again);
    assert!(
        matches!(refused.as_slice(), [Error::Refused(whole), Error::Refused(_)]
            if whole.contains("taken whole")),
        "{refused:?}"
    );
    let said = analyzed(&again);
    assert!(
        said.contains("\"one\"") && !said.contains("\"two\""),
        "{said}"
    );
}

/// A macro of the older spelling, read where a premise uses its word.
const OLDER_TITLE: &str =
    "(rule (syntax (xyz.card ?e title: ?t)) (expand (app/title ?e ?t)) (:variable ?e))\n";

/// A use of `app/title` the older spelling's macro expands: a premise.
const PREMISE: &str = "(select (app/title ?e ?t))";

/// A later document's definition of a word in the older spelling
/// replaces an earlier one's in that spelling: the use expands by the
/// later alone, not by both as two that tie.
#[dialog_common::test]
fn a_later_older_spelling_definition_replaces_the_earlier() {
    let later =
        "(rule (syntax (xyz.card ?e title: \"B\")) (expand (app/title ?e ?t)) (:variable ?e))\n";
    for whole in [true, false] {
        let mut checking = {
            let mut analyzer = Analyzer::new().expect("the prelude");
            move |text: &str| match whole {
                true => check(&mut analyzer, text),
                false => check_forms(&mut analyzer, text),
            }
        };
        let first = checking(&format!("{CARDS}{OLDER_TITLE}{PREMISE}"));
        assert_eq!(refused_in(&first), Vec::<Error>::new(), "whole: {whole}");
        let second = checking(&format!("{CARDS}{later}{PREMISE}"));
        assert_eq!(refused_in(&second), Vec::<Error>::new(), "whole: {whole}");
        let used = checking(&format!("{CARDS}{PREMISE}"));
        assert_eq!(refused_in(&used), Vec::<Error>::new(), "whole: {whole}");
        assert!(
            analyzed(&used).contains("title: \"B\""),
            "whole: {whole}: {}",
            analyzed(&used)
        );
    }
}

/// A later document's definition replaces the earlier one whole in
/// whichever spelling either is written: a word the older spelling
/// defined, written again as a rule about syntax, expands by it, and the
/// older spelling's macro is let go; written again in the older spelling,
/// a rule about syntax's word expands by that, and the rule about syntax
/// is let go. No word is held for good by the spelling it was first
/// defined in. So whether the analyzer checks whole or form by form.
#[dialog_common::test]
fn a_later_definition_replaces_the_earlier_in_either_spelling() {
    for whole in [true, false] {
        let mut checking = {
            let mut analyzer = Analyzer::new().expect("the prelude");
            move |text: &str| match whole {
                true => check(&mut analyzer, text),
                false => check_forms(&mut analyzer, text),
            }
        };
        let older = checking(&format!("{CARDS}{OLDER_TITLE}{PREMISE}"));
        assert_eq!(refused_in(&older), Vec::<Error>::new(), "whole: {whole}");
        assert!(analyzed(&older).contains("(xyz.card ?e title: ?t)"));
        let agreed = checking(&format!(
            "{CARDS}{}(app/title)",
            titling("app/title", "app/title", "one")
        ));
        assert_eq!(refused_in(&agreed), Vec::<Error>::new(), "whole: {whole}");
        assert!(analyzed(&agreed).contains("\"one\""), "whole: {whole}");
        let gone = refused_in(&checking(&format!("{CARDS}{PREMISE}")));
        assert!(
            matches!(gone.as_slice(), [Error::Refused(why)] if why.contains("`app/title` names no attribute")),
            "whole: {whole}: {gone:?}"
        );
        let older = checking(&format!("{CARDS}{OLDER_TITLE}{PREMISE}"));
        assert_eq!(refused_in(&older), Vec::<Error>::new(), "whole: {whole}");
        assert!(analyzed(&older).contains("(xyz.card ?e title: ?t)"));
        let gone = refused_in(&checking(&format!("{CARDS}(app/title)")));
        assert!(
            matches!(gone.as_slice(), [Error::Refused(why)] if why.starts_with("(app/title)")),
            "whole: {whole}: {gone:?}"
        );
    }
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
