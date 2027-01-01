//! A value that is one of several keywords is typed `#[:open :done]`, which is
//! short for `(variant :open :done)`. A list of keywords is no type, and a
//! choice of anything but keywords is none yet.

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step, parse, parse_written, print};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CONCEPTS: &str = "(concept :t/title :the xyz.t/title :as text)
    (concept :t/state :the xyz.t/state :as #[:open :done :gone])
    (concept :t/any :the xyz.t/any :as any)
    (assert (t:1 :t/title \"one\" :t/state :open))
    (assert (t:2 :t/title \"two\" :t/state :done))
    (assert (t:3 :t/title \"three\" :t/state :gone))";

async fn open() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CONCEPTS).await?;
    Ok(notebook)
}

async fn answers(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let (mut rows, _) = notebook.submit(select).await?;
    rows.sort();
    Ok(rows)
}

async fn refusal(notebook: &mut Notebook, document: &str) -> Result<Error> {
    match notebook.submit(document).await {
        Ok(answered) => Err(anyhow::anyhow!("{document} is taken: {answered:?}")),
        Err(error) => error.downcast::<Error>(),
    }
}

/// The names of the rules that `text` stores.
fn names(text: &str) -> Result<Vec<String>> {
    let checked = check(&Analyzer::new()?, text);
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("{text}: {refused:?}");
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            Step::Induce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect())
}

/// The short and the long form are one: they store the same rules, under the
/// names the rules had when a choice was written
/// `[:open :done]`.
#[dialog_common::test]
fn it_names_a_rule_alike_in_the_short_and_the_long_form() -> Result<()> {
    let text = "(concept :c/state :the t.c/state :as #[:open :done])
        (concept :c/maybe :the t.c/maybe :as (option #[:open :done]))
        (concept :c/card :the t.c/card :as {:state #[:open :done] :title text})
        (concept :c/all :the t.c.all :as {text #[:open :done]})
        (concept :c/any :the t.c/any :as any)
        (rule (deduce (?x :c/state ?s)) (?x :c/any (#[:open :done] ?s)))
        (rule (deduce (?x :c/any 1)) (?x :c/state (#[:open] _)))
        (rule (?x :c/any (#[:open] ?s)) (retract (?x :c/state ?s)))";
    let long = text
        .replace("#[:open :done]", "(variant :open :done)")
        .replace("#[:open]", "(variant :open)");
    assert_ne!(text, long);
    assert_eq!(names(text)?, NAMES);
    assert_eq!(names(&long)?, NAMES);
    Ok(())
}

const NAMES: [&str; 3] = [
    "deduce:1:ANzMMaeDUuT542y6qkoK8GXWHSU9zDs2XTv5rQZX2m5T",
    "deduce:1:2mDTVXLWGYpHYZfbL4Uh4gCVaHKW28ze2qhsMtrh5hH8",
    "induce:1:8CZ1F5tNnZ7e8q1xQcxJibJJphWQFeB8w9toyURqy4DT",
];

/// A concept declared in both forms is one: a read fits one definition.
#[dialog_common::test]
async fn it_declares_one_concept_in_either_form() -> Result<()> {
    let mut notebook = open().await?;
    notebook
        .submit("(concept :t/state :the xyz.t/state :as (variant :open :done :gone))")
        .await?;
    assert_eq!(
        answers(&mut notebook, "(select (?t :t/state :open))").await?,
        ["(t:1 :t/state :open)"]
    );
    Ok(())
}

/// A choice narrows a read, as a whole, as a member and where a value may be
/// missing, in either form.
#[dialog_common::test]
async fn it_reads_by_a_choice() -> Result<()> {
    let mut notebook = open().await?;
    let found = ["(t:1 :t/state :open)", "(t:2 :t/state :done)"];
    for select in [
        "(select (?t :t/state (#[:open :done] ?s)))",
        "(select (?t :t/state (#[:done, :open] _)))",
        "(select (?t :t/state ((variant :open :done) ?s)))",
    ] {
        assert_eq!(answers(&mut notebook, select).await?, found, "{select}");
    }
    notebook
        .submit(
            "(concept :t/card :the xyz.t/card :as {:state #[:open :done]})
             (assert (t:1 :t/card {:state :open}))",
        )
        .await?;
    for select in [
        "(select (?t :t/card {:state (#[:open] ?s)}))",
        "(select (?t :t/card ({:state #[:open]} ?c)))",
    ] {
        let found = ["(t:1 :t/card {:state :open})"];
        assert_eq!(answers(&mut notebook, select).await?, found, "{select}");
    }
    Ok(())
}

/// A text is printed as it was written, and a form made by no text in the
/// short form.
#[dialog_common::test]
fn it_prints_a_choice_as_it_was_written() -> Result<()> {
    for text in [
        "(concept :t/state :the xyz.t/state :as #[:open :done])",
        "(concept :t/state :the xyz.t/state :as #[:open, :done])",
        "(concept :t/state :the xyz.t/state :as #[\n  ; not begun\n  :open\n  :done ; over\n  ; no more\n])",
        "(concept :t/state :the xyz.t/state :as (variant :open :done))",
        "(select (?t :t/state (#[:open] ?s)))",
        "#[]",
    ] {
        let (trees, written) = parse_written(text)?;
        assert_eq!(print(&trees, &written), text);
    }
    let long = &parse("((variant :open :done) ?s)")?[0];
    assert_eq!(long.to_string(), "(#[:open :done] ?s)");
    assert_eq!(
        print(std::slice::from_ref(long), &Default::default()),
        "(#[:open :done] ?s)"
    );
    Ok(())
}

/// A list of keywords is no type, wherever a type stands, and the refusal says
/// what to write.
#[dialog_common::test]
async fn it_refuses_a_list_where_a_type_stands() -> Result<()> {
    let mut notebook = open().await?;
    for document in [
        "(concept :a/a :the t.a/a :as [:open :done])",
        "(concept :a/a :the t.a/a :as (option [:open :done]))",
        "(concept :a/a :the t.a/a :as {:s [:open :done]})",
        "(concept :a/a :the t.a/a :as {:s (option [:open :done])})",
        "(concept :a/a :the t.a/a :as {text [:open :done]})",
        "(select (?t :t/state ([:open :done] ?s)))",
        "(select (?t :t/state ([:open :done] _)))",
        "(select (?t :t/title _ :t/state (option ([:open :done] ?s))))",
        "(rule (deduce (?t :t/any 1)) (?t :t/state ([:open :done] ?s)))",
        "(rule (deduce (?t :t/any 1)) (?t :t/title _) (unless (?t :t/state ([:open :done] _))))",
        "(rule (?t :t/state ([:open :done] ?s)) (retract (?t :t/state ?s)))",
    ] {
        let refused = refusal(&mut notebook, document).await?;
        assert!(
            matches!(&refused, Error::ListForChoice(list, choice)
                if list == "[:open :done]" && choice == "#[:open :done]"),
            "{document}: {refused:?}"
        );
    }
    Ok(())
}

/// A choice holds keywords, one at least. One of types or of tuples is
/// refused, and so is a tuple in the long form, `(variant [:open :done])`.
#[dialog_common::test]
async fn it_refuses_a_choice_of_anything_but_keywords() -> Result<()> {
    let mut notebook = open().await?;
    for choice in [
        "#[]",
        "(variant)",
        "(variant [:open :done])",
        "#[text natural]",
        "#[:open text]",
        "#[\"a\" \"b\"]",
        "#[1 2]",
        "#[t:1 t:2]",
        "#[[:circle natural] [:box natural natural]]",
        "#[{:a text}]",
    ] {
        for document in [
            format!("(concept :a/a :the t.a/a :as {choice})"),
            format!("(concept :a/a :the t.a/a :as {{:s {choice}}})"),
            format!("(select (?t :t/state ({choice} ?s)))"),
        ] {
            let refused = refusal(&mut notebook, &document).await?;
            assert!(
                matches!(&refused, Error::Cases(_)),
                "{document}: {refused:?}"
            );
        }
    }
    Ok(())
}

/// A choice is no value. After a quote it is a form, as any call is.
#[dialog_common::test]
async fn it_refuses_a_choice_where_a_value_stands() -> Result<()> {
    let mut notebook = open().await?;
    for document in [
        "(select (?t :t/state #[:open :done]))",
        "(assert (t:1 :t/state #[:open]))",
        "(assert (t:1 :t/any #[:open]))",
    ] {
        let refused = refusal(&mut notebook, document).await?;
        assert!(
            matches!(&refused, Error::ChoiceForValue(_)),
            "{document}: {refused:?}"
        );
    }
    notebook
        .submit("(assert (t:1 :t/any '#[:open :done]))")
        .await?;
    for select in [
        "(select (?t :t/any ?form))",
        "(select (?t :t/any '(variant :open :done)))",
    ] {
        assert_eq!(
            answers(&mut notebook, select).await?,
            ["(t:1 :t/any '#[:open :done])"],
            "{select}"
        );
    }
    Ok(())
}

/// `variant` is a word of the notation's own, so no macro takes it.
#[dialog_common::test]
async fn it_keeps_its_word_from_a_macro() -> Result<()> {
    let mut notebook = open().await?;
    let refused = refusal(
        &mut notebook,
        "(rule (deduce (?f :syntax-expansion* `(assert (t:1 :t/title \"x\"))))
           (?f :syntax-form `(variant ?x)))",
    )
    .await?;
    assert!(matches!(&refused, Error::Refused(_)), "{refused:?}");
    Ok(())
}

/// A macro hands a choice on, and puts one together from the parts it is
/// given.
#[dialog_common::test]
async fn it_takes_a_choice_a_macro_writes() -> Result<()> {
    let mut notebook = open().await?;
    notebook
        .submit(
            "(rule (deduce (?f :syntax-expansion* `(concept ?name :the ?the :as #[... ?cases])))
               (?f :syntax-form `(app/choice ?name ?the ... ?cases)))
             (rule (deduce (?f :syntax-expansion* `(concept ?name :the ?the :as ?type)))
               (?f :syntax-form `(app/typed ?name ?the ?type)))",
        )
        .await?;
    for (document, name) in [
        ("(app/choice :a/one xyz.a/one :open :done)", ":a/one"),
        ("(app/typed :a/two xyz.a/two #[:open :done])", ":a/two"),
    ] {
        notebook.submit(document).await?;
        notebook
            .submit(&format!("(assert (a:1 {name} :open))"))
            .await?;
        let refused = refusal(&mut notebook, &format!("(assert (a:1 {name} :gone))")).await?;
        assert!(
            matches!(&refused, Error::Refused(why) if why.contains("is no #[:open :done]")),
            "{refused:?}"
        );
    }
    Ok(())
}

/// A macro stored by a build that wrote a choice as a list still loads, and the
/// rest of the space answers. Its use is refused, with the choice to write.
#[dialog_common::test]
async fn it_loads_a_macro_that_writes_a_list_for_a_type() -> Result<()> {
    let mut notebook = open().await?;
    notebook
        .submit(
            "(rule (deduce (?f :syntax-expansion* `(concept ?name :the ?the :as [:open :done])))
               (?f :syntax-form `(app/old ?name ?the)))
             (rule (deduce (?f :syntax-expansion* `(rule (deduce (?t :t/any 1)) (?t :t/state ([:open] _)))))
               (?f :syntax-form `(app/cast)))",
        )
        .await?;
    // A session that has not seen the text reads all of it from the store.
    let (branch, operator) = (&notebook.branch, &notebook.operator);
    let good = "(rule (deduce (?t :t/title \"x\")) (?t :t/state (#[:open] _)))";
    let checked = dialog_notation::check_on(&Analyzer::new()?, branch, good, operator).await?;
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    for document in ["(app/old :a/a xyz.a/a)", "(app/cast)"] {
        let checked =
            dialog_notation::check_on(&Analyzer::new()?, branch, document, operator).await?;
        let refused = checked.refusals().next();
        let refused = refused.and_then(|refused| refused.refusal.as_ref());
        assert!(
            matches!(refused, Some(Error::ListForChoice(..))),
            "{document}: {refused:?}"
        );
    }
    Ok(())
}
