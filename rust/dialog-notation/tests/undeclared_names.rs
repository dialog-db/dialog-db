//! What is said of a name nothing defines. Of a relation no concept declares:
//! the declared name that may be meant, where one alone is near, and the
//! concept to declare, with the type its use asks for and the domain of the
//! concepts beside it. What it says to write is accepted. Of a word that
//! begins a form: the word, and the one that may be meant.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Severity};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// What the check of `document`, after `before` is applied, refuses.
fn said(before: &str, document: &str) -> Result<Vec<String>> {
    let mut analyzer = Analyzer::new()?;
    let declared = check(&analyzer, before);
    anyhow::ensure!(
        declared.refusals().next().is_none(),
        "{:?}",
        declared.diagnostics()
    );
    analyzer.applied(&declared);
    let checked = check(&analyzer, document);
    Ok(checked.refusals().map(|it| it.message.clone()).collect())
}

/// What `message` shows between the last two backticks.
fn shown(message: &str) -> Result<&str> {
    let parts: Vec<&str> = message.split('`').collect();
    let [.., shown, _] = parts.as_slice() else {
        anyhow::bail!("it shows nothing to write: {message}");
    };
    Ok(shown)
}

const PERSON: &str = "(concept :gozala/person :as {:name text :age natural} :the io.gozala/person)";

const PARTS: &str = "(concept :person/age :as natural :the io.gozala.person/age)
    (concept :person/name :as text :the io.gozala.person/name)";

/// A rule that reads the parts of a record by the record's own prefix is told
/// the names that are declared, and a concept of the type its head gives.
#[dialog_common::test]
fn it_asks_whether_a_declared_name_is_meant() -> Result<()> {
    let rule = "(rule
      (deduce (?person :gozala/person {:name ?name :age ?age}))
      (?person :gozala/name ?name)
      (?person :gozala/age ?age))";
    let refused = said(PERSON, &format!("{PARTS}\n{rule}"))?;
    assert_eq!(
        refused,
        [
            ":gozala/name is a relation no concept declares: did you mean `:person/name`? If \
             not, declare it, `(concept :gozala/name :the io.gozala/name :as text)`",
            ":gozala/age is a relation no concept declares: did you mean `:person/age`? If not, \
             declare it, `(concept :gozala/age :the io.gozala/age :as natural)`",
        ]
    );

    // Either is accepted: the names it asks about, and the concepts it shows.
    let meant = rule
        .replace(":gozala/name", ":person/name")
        .replace(":gozala/age", ":person/age");
    assert_eq!(
        said(PERSON, &format!("{PARTS}\n{meant}"))?,
        Vec::<String>::new()
    );
    let shown: Result<Vec<&str>> = refused.iter().map(|message| shown(message)).collect();
    let declared = shown?.join("\n");
    assert_eq!(
        said(PERSON, &format!("{PARTS}\n{declared}\n{rule}"))?,
        Vec::<String>::new()
    );
    Ok(())
}

/// Which name is asked about, and that none is where several are as near, or
/// where the one that is near can't hold what is written.
#[dialog_common::test]
fn it_asks_about_one_name_or_none() -> Result<()> {
    const TODO: &str = "(concept :todo/title :the app.todo/title :as text)
        (concept :todo/toggle :the app.todo/toggle :as {:item entity})
        (concept :todo/tag :the app.todo/tag :as text)";
    const NAMES: &str = "(concept :person/name :the app.person/name :as text)
        (concept :shop/name :the app.shop/name :as text)";
    let cases = [
        (TODO, "(select (?t :todo/titel ?x))", Some(":todo/title")),
        (TODO, "(select (?t :tood/title ?x))", Some(":todo/title")),
        (TODO, "(select (?t :task/title ?x))", Some(":todo/title")),
        // As it is used: of every value, and sent.
        (TODO, "(select (?t :todo/tags* ?x))", Some(":todo/tag*")),
        (TODO, "(select (?t :task/tag* ?x))", Some(":todo/tag*")),
        (TODO, "(:todo/togle! {:item todo:1})", Some(":todo/toggle!")),
        // It holds a text.
        (TODO, "(assert (todo:1 :task/title 3))", None),
        // Nothing is near.
        (TODO, "(select (?t :todo/done ?x))", None),
        // Two are, and the document's own goes before.
        (NAMES, "(select (?p :team/name ?x))", None),
        (
            NAMES,
            "(concept :club/name :the app.club/name :as text) (select (?p :team/name ?x))",
            Some(":club/name"),
        ),
    ];
    for (before, text, meant) in cases {
        let refused = said(before, text)?;
        let [message] = refused.as_slice() else {
            anyhow::bail!("{text}: {refused:?}");
        };
        let asked = message
            .split_once("did you mean `")
            .and_then(|(_, rest)| Some(rest.split_once('`')?.0));
        assert_eq!(asked, meant, "{text}: {message}");
    }
    Ok(())
}

/// The concept shown has the type and the domain that the use and the concepts
/// beside it give, and with it the text is accepted.
#[dialog_common::test]
fn it_shows_the_concept_the_use_asks_for() -> Result<()> {
    const SHOP: &str = "(concept :shop/name :the app.shop/name :as text)";
    let cases = [
        // By a value written.
        (
            "",
            "(assert (item:1 :grocery/amount 3))",
            "(concept :grocery/amount :the domain.name/amount :as natural)",
        ),
        (
            "",
            "(assert (item:1 :grocery/done true))",
            "(concept :grocery/done :the domain.name/done :as boolean)",
        ),
        (
            "",
            "(assert (item:1 :grocery/shop shop:1))",
            "(concept :grocery/shop :the domain.name/shop :as entity)",
        ),
        // By a type written.
        (
            "",
            "(select (?i :grocery/amount (integer ?n)))",
            "(concept :grocery/amount :the domain.name/amount :as integer)",
        ),
        // By what else reads the variable, here as an entity.
        (
            SHOP,
            "(select [?i ?n] (?i :grocery/seller ?s) (?s :shop/name ?n))",
            "(concept :grocery/seller :the domain.name/seller :as entity)",
        ),
        // A record, and what a command carries.
        (
            "",
            "(assert (item:1 :grocery/card {:label \"Milk\" :amount 2}))",
            "(concept :grocery/card :the domain.name/card :as {:label text :amount natural})",
        ),
        (
            "",
            "(:grocery/add! {:item item:1})",
            "(concept :grocery/add :the domain.name/add :as {:item entity})",
        ),
        // Nothing says it.
        (
            "",
            "(select (?i :grocery/note ?n))",
            "(concept :grocery/note :the domain.name/note :as text)",
        ),
        // In the domain of the concepts of its prefix, or the text's only one.
        (
            SHOP,
            "(select (?s :shop/phone ?n))",
            "(concept :shop/phone :the app.shop/phone :as text)",
        ),
        (
            "",
            "(concept :a/first :the app.list/first :as text) (select (?s :list/size ?n))",
            "(concept :list/size :the app.list/size :as text)",
        ),
        // Another concept keeps its facts there by that word.
        (
            "",
            "(concept :shop/title :the app.shop/name :as natural) (select (?s :shop/name ?n))",
            "(concept :shop/name :the domain.name/name :as text)",
        ),
        // A rule's conclusion.
        (
            SHOP,
            "(rule (deduce (?s :shop/label ?n)) (?s :shop/name ?n))",
            "(concept :shop/label :the app.shop/label :as text)",
        ),
    ];
    for (before, text, concept) in cases {
        let refused = said(before, text)?;
        let message = refused.first().context("it is refused")?;
        assert_eq!(shown(message)?, concept, "{text}: {message}");
        assert_eq!(
            said(before, &format!("{concept}\n{text}"))?,
            Vec::<String>::new(),
            "{text}"
        );
    }
    Ok(())
}

/// The refusal itself is as before, by the name alone.
#[dialog_common::test]
fn it_refuses_the_name_as_undeclared() -> Result<()> {
    let text = format!("{PARTS}\n(select (?p :gozala/age ?age))");
    let checked = check(&Analyzer::new()?, &text);
    let refused: Vec<&Error> = checked
        .refusals()
        .filter_map(|it| it.refusal.as_ref())
        .collect();
    assert!(
        matches!(refused.as_slice(), [Error::Undeclared(name)] if name == ":gozala/age"),
        "{refused:?}"
    );
    Ok(())
}

/// A word nothing defines is refused alone, where it stands, and with the word
/// it may be a slip for: one of the notation's, its halves swapped, or a
/// macro's.
#[dialog_common::test]
fn it_says_which_word_nothing_defines() -> Result<()> {
    let view = "(html/view (?person :show/card ?view)
    (?person :person/name ?name)
    (?view = [:div [:p ?name]]))";
    let cases = [
        (view, "html/view", Some("view/html")),
        (
            "(asert (p:1 :person/name \"Ann\"))",
            "asert",
            Some("assert"),
        ),
        (
            "(selcet [?n] (?p :person/name ?n))",
            "selcet",
            Some("select"),
        ),
        (
            "(select [?n] (?p :person/name ?n) (unles (?p :person/age _)))",
            "unles",
            Some("unless"),
        ),
        ("(app/toggle ?p)", "app/toggle", None),
    ];
    for (text, word, meant) in cases {
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let declared = check(&analyzer, PARTS);
        analyzer.applied(&declared);
        let checked = check(&analyzer, text);
        let refused: Vec<_> = checked
            .diagnostics()
            .iter()
            .filter(|it| it.severity() == Severity::Error)
            .collect();
        let [refused] = refused.as_slice() else {
            anyhow::bail!("{text}: {refused:?}");
        };
        let said = match meant {
            Some(meant) => format!("nothing defines `{word}`: did you mean `{meant}`?"),
            None => format!("nothing defines `{word}`"),
        };
        assert_eq!(refused.message, said);
        assert!(
            matches!(refused.refusal, Some(Error::Unknown(_))),
            "{refused:?}"
        );
        let span = refused.span.context("it is somewhere")?;
        let line = text
            .lines()
            .nth(span.start.line as usize)
            .context("in the text")?;
        assert_eq!(span.start.line, span.end.line);
        assert_eq!(
            &line[span.start.column as usize..span.end.column as usize],
            word
        );
        if let Some(meant) = meant {
            let text = text.replace(word, meant);
            let checked = check(&analyzer, &text);
            assert_eq!(checked.refusals().next(), None, "{text}");
        }
    }
    Ok(())
}

/// A word the notation has, where it is no form of its own, is not said to be
/// undefined, nor is one a rule of the same text takes.
#[dialog_common::test]
fn it_says_of_no_known_word_that_nothing_defines_it() -> Result<()> {
    for form in ["(count ?x)", "(max ?x)", "(min ?x)", "(distinct ?x)"] {
        assert_eq!(said(PARTS, form)?, [format!("nothing says what {form} is")]);
    }
    Ok(())
}

/// The concept shown takes the value it is shown for, whatever it is.
#[dialog_common::test]
fn it_shows_a_concept_that_takes_the_value() -> Result<()> {
    for (value, kind) in [
        ("(natural 4)", "natural"),
        ("(integer 4)", "integer"),
        ("[1 2]", "any"),
        ("#{1 2}", "any"),
        ("'x", "any"),
        ("'(a b)", "any"),
    ] {
        let fact = format!("(assert (p:1 :person/held {value}))");
        let refused = said(PARTS, &fact)?;
        let [message] = refused.as_slice() else {
            anyhow::bail!("{value}: {refused:?}");
        };
        let concept = shown(message)?;
        assert!(concept.ends_with(&format!(":as {kind})")), "{message}");
        let written = said(PARTS, &format!("{concept}\n{fact}"))?;
        assert_eq!(written, Vec::<String>::new(), "{value}");
    }
    Ok(())
}

/// A name an earlier text declared is suggested to a session that has read
/// nothing of it, from the store the text is checked against, with its domain
/// for a name of the same group. What was stored is not what is taken: the text
/// stays refused, and what it is led to is accepted.
#[dialog_common::test]
async fn it_asks_whether_a_stored_name_is_meant() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(PARTS).await?;
    let (branch, operator) = (&notebook.branch, &notebook.operator);
    let cases = [
        (
            "(select (?p :person/agee ?a))",
            ":person/agee is a relation no concept declares: did you mean `:person/age`? If not, \
             declare it, `(concept :person/agee :the io.gozala.person/agee :as text)`",
        ),
        (
            "(assert (p:1 :person/born 1990))",
            ":person/born is a relation no concept declares: declare it, `(concept :person/born \
             :the io.gozala.person/born :as natural)`",
        ),
        // Of the wrong type, so it isn't what is meant.
        (
            "(assert (p:1 :person/agee \"old\"))",
            ":person/agee is a relation no concept declares: declare it, `(concept :person/agee \
             :the io.gozala.person/agee :as text)`",
        ),
    ];
    for (text, says) in cases {
        for form_by_form in [false, true] {
            let analyzer = Analyzer::new()?;
            let checked = match form_by_form {
                true => dialog_notation::check_forms_on(&analyzer, branch, text, operator).await?,
                false => dialog_notation::check_on(&analyzer, branch, text, operator).await?,
            };
            let refused: Vec<_> = checked.refusals().collect();
            let [refused] = refused.as_slice() else {
                anyhow::bail!("{text}: {refused:?}");
            };
            assert_eq!(refused.message, says);
            assert!(
                matches!(refused.refusal, Some(Error::Undeclared(_))),
                "{refused:?}"
            );
            assert!(checked.steps().is_empty());
        }
    }
    let meant = "(select (?p :person/age ?a))";
    let checked = dialog_notation::check_on(&Analyzer::new()?, branch, meant, operator).await?;
    assert_eq!(checked.refusals().next(), None);
    Ok(())
}
