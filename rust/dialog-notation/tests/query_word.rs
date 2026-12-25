//! `query` is no word of the notation (`track-concept.md` C7): a
//! document writing `(query …)` with no macro of that name fails as any
//! form nothing defines does, `(frobnicate …)`. A document's own query
//! macro is named under a namespace, `app/query`: a macro word without
//! one is the dialog core's (D2), and is refused at the check.
//!
//! A macro word is defined by the rules that take a form of it, and each has
//! its say. A refused clause is no clause, and the word's other clauses are
//! kept. A definition in a later document stands beside the one the branch
//! stores. The expander under the check, which the tests with no branch ask,
//! has one definition in force, the clauses one document writes.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::{Analyzer, Checked, Error, Syntax, read};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CARDS: &str = "(claim (:card/title text) :xyz.card/title)\n";

/// The one refusal of `text`, checked with nothing installed.
fn refusal(text: &str) -> Error {
    let checked = check(&Analyzer::new().expect("the prelude"), text);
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
         (deduce {{:when #{{(?f :syntax/form `(app/query ?head ?premise))}}\n\
                   :assert #{{(?f :syntax/expansion* `(concept ?head ?premise))}}\n\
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
    check(&Analyzer::new().expect("the prelude"), text)
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect()
}

/// A rule about syntax for `word`, named `name`, that asserts `title`
/// of `card:a`.
fn titling(word: &str, name: &str, title: &str) -> String {
    format!(
        "(deduce {{:when #{{(?f :syntax/form `({word}))}}\n\
                  :assert #{{(?f :syntax/expansion* `(assert (card:a :card/title \"{title}\")))}}\n\
                  :name :{name}}})\n"
    )
}

/// A bare `query` macro is refused where it is defined, as a word
/// without a namespace, the core's (D2): its use is then a form nothing
/// defines, and the document holds nothing of the macro.
#[dialog_common::test]
fn a_bare_query_macro_is_refused_as_the_cores() {
    let refused = refusals(&format!(
        "{CARDS}\
         (deduce {{:when #{{(?f :syntax/form `(query ?head ?premise))}}\n\
                   :assert #{{(?f :syntax/expansion* `(concept ?head ?premise))}}\n\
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
    let refused = refusals(&format!("{CARDS}{}", titling("effect", "mine", "one")));
    assert!(
        matches!(refused.as_slice(), [Error::Unnamespaced(word, why)]
            if word == "effect" && why.contains("a written form of the prelude")),
        "{refused:?}"
    );
}

/// The titles `notebook` holds of the card.
async fn titles(notebook: &mut Notebook) -> Result<Vec<String>> {
    Ok(notebook
        .submit("(select (card:a :card/title* ?t))")
        .await?
        .0)
}

/// `titles` as a select answers them.
fn titled(titles: &[&str]) -> Vec<String> {
    let row = |title: &&str| format!(r#"(card:a :card/title* "{title}")"#);
    titles.iter().map(row).collect()
}

/// The claim and the rules of [`titling`] where a card has many titles, so that
/// what each rule of a word says is seen.
fn many(text: &str) -> String {
    text.replace(":card/title ", ":card/title* ")
        .replace("(claim (:card/title text)", "(claim (:card/title* text)")
}

/// Clauses named apart are the rules of their word, and each has its say,
/// whichever is written first. That two give a form different expansions is
/// warned of at the form.
#[dialog_common::test]
async fn every_clause_of_a_definition_applies_in_any_order() -> Result<()> {
    for (first, second) in [("one", "two"), ("two", "one")] {
        let mut notebook = Notebook::open().await?;
        let document = many(&format!(
            "{CARDS}{}{}(app/title)",
            titling("app/title", "app/first", first),
            titling("app/title", "app/second", second),
        ));
        let (_, diagnostics) = notebook.submit(&document).await?;
        assert!(
            matches!(diagnostics.as_slice(), [said] if said.refusal.is_none()),
            "{diagnostics:?}"
        );
        assert_eq!(titles(&mut notebook).await?, titled(&["one", "two"]));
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

/// A definition of a word in a later document stands beside the one stored
/// before it, as two rules of one relation do, until that one is retracted.
#[dialog_common::test]
async fn a_later_definition_stands_beside_the_stored_one_until_it_is_retracted() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let first = many(&titling("app/title", "app/first", "one"));
    notebook.submit(&many(CARDS)).await?;
    notebook.submit(&first).await?;
    let second = many(&titling("app/title", "app/first", "two"));
    let (_, diagnostics) = notebook.submit(&format!("{second}(app/title)")).await?;
    assert!(
        matches!(diagnostics.as_slice(), [said] if said.refusal.is_none()),
        "{diagnostics:?}"
    );
    assert_eq!(titles(&mut notebook).await?, titled(&["one", "two"]));

    let written = Syntax::try_from(&read(&first)?[0])?;
    let stored = dialog_notation::syntax_rules::stored(&written, &[])?;
    notebook
        .submit(&format!("(retract {})", stored.entity()))
        .await?;
    notebook
        .submit("(retract (card:a :card/title* \"one\")) (retract (card:a :card/title* \"two\"))")
        .await?;
    let (_, diagnostics) = notebook.submit("(app/title)").await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(titles(&mut notebook).await?, titled(&["two"]));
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
        let analyzer = Analyzer::new().expect("the prelude");
        let checking = |text: &str| match whole {
            true => check(&analyzer, text),
            false => check_forms(&analyzer, text),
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
        &analyzer,
        &format!(
            "{CARDS}{}(frobnicate 1)",
            titling("app/title", "app/title", "one")
        ),
    );
    analyzer.applied(&refused);
    assert!(
        matches!(refused_in(&refused).as_slice(), [Error::Unknown(_)]),
        "{:?}",
        refused_in(&refused)
    );
    let used = refused_in(&check(&analyzer, &format!("{CARDS}(app/title)")));
    assert!(
        matches!(used.as_slice(), [Error::Unknown(form)] if form == "(app/title)"),
        "{used:?}"
    );
}

/// A rule about syntax `word` whose pattern takes one part, the card
/// it titles `title`, named `name`.
fn titling_one(word: &str, name: &str, title: &str) -> String {
    format!(
        "(deduce {{:when #{{(?f :syntax/form `({word} ?c))}}\n\
                  :assert #{{(?f :syntax/expansion* `(assert (?c :card/title \"{title}\")))}}\n\
                  :name :{name}}})\n"
    )
}

/// Two clauses of one word in a document, under names of their own,
/// are not refused: both are taken, and each takes the forms it
/// matches, in either written order.
#[dialog_common::test]
async fn two_clauses_of_a_word_each_take_the_forms_they_match() -> Result<()> {
    let none = titling("app/title", "app/first", "one");
    let one = titling_one("app/title", "app/second", "two");
    for (first, second) in [(&none, &one), (&one, &none)] {
        let mut notebook = Notebook::open().await?;
        let (mut report, diagnostics) = notebook
            .submit(&format!(
                "{CARDS}{first}{second}(app/title)\n(app/title card:b)\n\
                 (select (?c :card/title ?t))"
            ))
            .await?;
        assert!(
            diagnostics.iter().all(|said| said.refusal.is_none()),
            "{diagnostics:?}"
        );
        report.sort();
        assert_eq!(
            report,
            [
                r#"(card:a :card/title "one")"#,
                r#"(card:b :card/title "two")"#
            ]
        );
    }
    Ok(())
}

/// A refused clause is no clause, and leaves the other clauses of its
/// word: checked form by form, a word one of whose clauses is refused
/// (its code has no namespace) has that clause refused alone, and a use
/// of the word expands by the sound clause. The document mended is then
/// taken on the same analyzer, and the use still expands by it.
#[dialog_common::test]
fn a_refused_clause_leaves_the_other_clauses_of_its_word() {
    let refusing = |code: &str| {
        format!(
            "(deduce {{:when #{{(?f :syntax/form `(app/title ?x))}}\n\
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
    let checked = check_forms(&analyzer, &document(":bare"));
    analyzer.applied(&checked);
    let refused = refused_in(&checked);
    assert!(
        matches!(refused.as_slice(), [Error::Refused(code)]
            if code.contains("a code without a namespace")),
        "{refused:?}"
    );
    assert!(
        analyzed(&checked).contains("\"one\""),
        "{}",
        analyzed(&checked)
    );
    let mended = check_forms(&analyzer, &document(":app/untaken"));
    assert_eq!(refused_in(&mended), Vec::<Error>::new());
    assert!(
        analyzed(&mended).contains("\"one\""),
        "{}",
        analyzed(&mended)
    );
}

/// However a clause is refused, it is refused alone: a `deduce` that is
/// no rule about syntax as written (its `:assert` no set, a key no
/// keyword), one that writes a name the notation keeps, one refused after
/// its rules are read (a spelling not built), and one whose `(expand …)`
/// is written anywhere `:when` is read or further (a set within its set,
/// a `when:` beside the map, a vector). Checked form by form, the sound
/// clause beside it is taken, and a use of the word on the same analyzer
/// expands by it.
#[dialog_common::test]
fn a_clause_is_refused_alone_whatever_refuses_it() {
    fn refused_for(why: &str) -> impl Fn(&Error) -> bool + '_ {
        move |error| matches!(error, Error::Refused(said) if said.contains(why))
    }
    let reserved = |error: &Error| matches!(error, Error::Reserved(name) if name == "dialog.n/x");
    let unbuilt = |error: &Error| matches!(error, Error::Unbuilt(part, _) if part == "([1 2] ?x)");
    type Expected<'a> = &'a dyn Fn(&Error) -> bool;
    let cases: [(&str, Expected); 7] = [
        (
            "(deduce {:when #{(?f :syntax/form `(app/title ?x))} :assert (refusal ?x \"no\" :app/no) :name :app/t2})",
            &refused_for("gives `:assert`"),
        ),
        (
            "(deduce {:when #{(?f :syntax/form `(app/title ?x))} :assert #{(refusal ?x \"no\" :app/no)} \"k\" 1})",
            &refused_for("a key is a keyword"),
        ),
        (
            "(deduce {:when #{(?f :syntax/form `(app/title ?x))} :assert #{(?f :syntax/expansion* `(assert (card:a :dialog.n/x \"two\")))} :name :app/t2})",
            &reserved,
        ),
        (
            "(deduce {:when #{(?f :syntax/form `(app/title ?x))} :assert #{(?f :syntax/expansion* `([1 2] ?x))} :name :app/t2})",
            &unbuilt,
        ),
        (
            "(deduce {:when #{#{(?f :syntax/form `(app/title ?x)) (keyword ?x)}} :assert #{(refusal ?x \"no\" :bare)} :name :app/t2})",
            &refused_for("a code without a namespace"),
        ),
        (
            "(deduce {:when #{(?f :syntax/form `(app/title ?x))} :assert (refusal ?x \"no\" :app/no) :name :app/t2} when: #{(keyword ?x)})",
            &refused_for("gives `:assert`"),
        ),
        (
            "(deduce {:when [(?f :syntax/form `(app/title ?x))] :assert #{(?f :syntax/expansion* `?x)} :name :app/t2})",
            &refused_for("gives `:when`"),
        ),
    ];
    for (bad, expected) in cases {
        let mut analyzer = Analyzer::new().expect("the prelude");
        let checked = check_forms(
            &analyzer,
            &format!("{CARDS}{}{bad}\n", titling("app/title", "app/title", "one")),
        );
        analyzer.applied(&checked);
        let refused = refused_in(&checked);
        assert!(
            matches!(refused.as_slice(), [one] if expected(one)),
            "{bad}: {refused:?}"
        );
        let used = check_forms(&analyzer, &format!("{CARDS}(app/title)"));
        assert_eq!(refused_in(&used), Vec::<Error>::new(), "{bad}");
        assert!(
            analyzed(&used).contains("\"one\""),
            "{bad}: {}",
            analyzed(&used)
        );
    }
}

/// A refused clause whose premises expand two words leaves both: each
/// word's sound clause is taken, and a use of each expands by it.
#[dialog_common::test]
fn a_refused_clause_expanding_two_words_leaves_both_defined() {
    let mut analyzer = Analyzer::new().expect("the prelude");
    let checked = check_forms(
        &analyzer,
        &format!(
            "{CARDS}{}{}(deduce {{:when #{{(?f :syntax/form `(app/aaa ?x)) (?f :syntax/form `(app/title ?y))}} \
             :assert #{{(?f :syntax/expansion* `?x)}} :name :app/t2}})\n",
            titling("app/title", "app/title", "one"),
            titling("app/aaa", "app/aaa", "two"),
        ),
    );
    analyzer.applied(&checked);
    let refused = refused_in(&checked);
    assert!(
        matches!(refused.as_slice(), [Error::Refused(why)]
            if why.contains("one `(?f :syntax/form `pattern)` among its premises")),
        "{refused:?}"
    );
    for (word, title) in [("app/title", "one"), ("app/aaa", "two")] {
        let used = check_forms(&analyzer, &format!("{CARDS}({word})"));
        analyzer.applied(&used);
        assert_eq!(refused_in(&used), Vec::<Error>::new(), "{word}");
        assert!(
            analyzed(&used).contains(&format!("\"{title}\"")),
            "{word}: {}",
            analyzed(&used)
        );
    }
}

/// Checked form by form, a document that defines a word anew with one
/// clause refused defines the word by its other clauses: they replace
/// the earlier document's definition, and the document's own use of the
/// word expands by them.
#[dialog_common::test]
fn a_definition_anew_with_a_refused_clause_replaces_the_earlier() {
    let mut analyzer = Analyzer::new().expect("the prelude");
    let first = check_forms(
        &analyzer,
        &format!("{CARDS}{}", titling("app/title", "app/title", "one")),
    );
    analyzer.applied(&first);
    assert_eq!(refused_in(&first), Vec::<Error>::new());
    let again = check_forms(
        &analyzer,
        &format!(
            "{CARDS}{}(deduce {{:when #{{(?f :syntax/form `(app/title ?x))}} \
             :assert #{{(refusal ?x \"no\" :bare)}} :name :app/t2}})\n(app/title)",
            titling("app/title", "app/title", "two")
        ),
    );
    let refused = refused_in(&again);
    assert!(
        matches!(refused.as_slice(), [Error::Refused(code)]
            if code.contains("a code without a namespace")),
        "{refused:?}"
    );
    let said = analyzed(&again);
    assert!(
        said.contains("\"two\"") && !said.contains("\"one\""),
        "{said}"
    );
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

/// A starred word keeps every candidate: each clause that applies takes
/// the form, and the form becomes the forms of each, in the order
/// written, as a rule concluding several `(syntax …)` does.
#[dialog_common::test]
async fn a_starred_word_keeps_every_candidate() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let titled = |name: &str, card: &str| {
        format!(
            "(deduce {{:when #{{(?f :syntax/form `(app/title*))}}\n\
                      :assert #{{(?f :syntax/expansion* `(assert ({card} :card/title \"{name}\")))}}\n\
                      :name :app/{name}}})\n"
        )
    };
    let (report, diagnostics) = notebook
        .submit(&format!(
            "{CARDS}{}{}(app/title*)\n(select (?c :card/title ?t))",
            titled("one", "card:a"),
            titled("two", "card:b"),
        ))
        .await?;
    assert!(
        diagnostics.iter().all(|said| said.refusal.is_none()),
        "{diagnostics:?}"
    );
    let mut report = report;
    report.sort();
    assert_eq!(
        report,
        [
            r#"(card:a :card/title "one")"#,
            r#"(card:b :card/title "two")"#
        ]
    );
    Ok(())
}
