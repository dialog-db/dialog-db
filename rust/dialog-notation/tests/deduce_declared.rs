//! A `deduce` concludes a relation a concept declares, by the name the
//! concept gives it. The attribute's name in full is refused there, as it is
//! where a fact is read or written. A rule stored before that concludes it
//! still is held, printed and read back.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"(concept :t/name :the t.p/name :as text)
    (concept :t/tag :the t.p/tag :as text)
    (assert (t:a :t/name "A"))"#;

/// What `text` is refused with after [`CLAIMS`]; nothing is written.
async fn refused(text: &str) -> Result<Error> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let before = notebook.branch.revision();
    let refused = match notebook.submit(text).await {
        Ok(taken) => anyhow::bail!("{text}: {taken:?}"),
        Err(error) => error.downcast::<Error>()?,
    };
    assert_eq!(notebook.branch.revision(), before, "{text}");
    Ok(refused)
}

/// The name in full is refused in the head of a rule, of a relation nothing
/// declares and of one a concept declares, of a value, a record, every value
/// and in a layer, and the refusal says the concept to write.
#[dialog_common::test]
async fn it_refuses_the_name_in_full_in_the_head_of_a_rule() -> Result<()> {
    for (head, name, says) in [
        (
            "(?p :t.zork/zork ?n)",
            "t.zork/zork",
            "(concept :zork/zork :the t.zork/zork :as text)",
        ),
        (
            "(?p :t.zork/zork {:n ?n})",
            "t.zork/zork",
            "(concept :zork/zork :the t.zork/zork :as {:n text})",
        ),
        ("(?p :t.zork/zork* ?n)", "t.zork/zork", "(concept "),
        (
            "(?p :t.zork/zork ?n :in :session)",
            "t.zork/zork",
            "(concept ",
        ),
        ("(?p :t.p/tag ?n)", "t.p/tag", "(concept "),
        ("(?p :t/tag ?n :t.zork/zork ?n)", "t.zork/zork", "(concept "),
    ] {
        let text = format!("(rule (deduce {head}) (?p :t/name ?n))");
        let refused = refused(&text).await?;
        assert!(
            matches!(&refused, Error::ClaimlessConcept(_, of, _) if of.starts_with(name)),
            "{text}: {refused:?}"
        );
        assert!(refused.to_string().contains(says), "{text}: {refused}");
    }
    Ok(())
}

/// It is refused in the `deduce` of a map alike.
#[dialog_common::test]
async fn it_refuses_the_name_in_full_in_a_map() -> Result<()> {
    for name in ["t.zork/zork", "t.p/tag"] {
        let text = format!("(deduce {{:when #{{(?p :t/name ?n)}} :assert #{{(?p :{name} ?n)}}}})");
        let refused = refused(&text).await?;
        assert!(
            matches!(&refused, Error::Undeclared(of) if of.contains(name)),
            "{text}: {refused:?}"
        );
    }
    Ok(())
}

/// What the refusal says to write is taken, and what the rule concludes is
/// read by the name the concept gives, by a session that opens later too.
#[dialog_common::test]
async fn it_takes_the_concept_the_refusal_names() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(concept :zork/zork :the t.zork/zork :as text)
             (rule (deduce (?p :zork/zork ?n)) (?p :t/name ?n))",
        )
        .await?;
    let read = "(select (?p :zork/zork ?n))";
    assert_eq!(notebook.submit(read).await?.0, [r#"(t:a :zork/zork "A")"#]);
    let later = dialog_notation::check_on(
        &Analyzer::new()?,
        &notebook.branch,
        read,
        &notebook.operator,
    )
    .await?;
    assert!(later.refusals().next().is_none(), "{later:?}");
    Ok(())
}

/// A rule that concludes an attribute no concept declares, as a head in full
/// was stored before it was refused, is the rule it was: it is held, printed
/// in its core form, which is taken as the same rule, and printed by the
/// concept's name once one is declared.
#[dialog_common::test]
async fn it_keeps_a_rule_stored_of_a_relation_nothing_declares() -> Result<()> {
    // The rule `(rule (deduce (?p :t.zork/zork ?n)) (?p :t/name ?n))` was
    // stored as while it was taken.
    const STORED: &str = "deduce:1:6WkiAA";
    let core = "(deduce {:when #{(?p :t/name ?n)}
                         :assert #{(_ claim-one {:the :t.zork/zork :of ?p :is ?n})}})";
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(core).await?;
    notebook.reopen(&[])?;
    let (printed, _) = notebook
        .submit("(select (?r :syntax `(deduce ?m)))")
        .await?;
    let [printed] = printed.as_slice() else {
        panic!("{printed:?}");
    };
    assert!(printed.starts_with(&format!("({STORED}")), "{printed}");
    assert!(printed.contains(":the :t.zork/zork"), "{printed}");

    // Taken as it is printed, it is the same rule.
    let form = printed
        .split_once('\'')
        .map(|(_, form)| form.strip_suffix(')').unwrap_or(form))
        .expect("a quoted form");
    notebook.submit(form).await?;
    let (rules, _) = notebook
        .submit("(select (?r :syntax `(deduce ?m)))")
        .await?;
    assert_eq!(rules.as_slice(), std::slice::from_ref(printed));

    notebook
        .submit("(concept :zork/zork :the t.zork/zork :as text)")
        .await?;
    assert_eq!(
        notebook.submit("(select (?p :zork/zork ?n))").await?.0,
        [r#"(t:a :zork/zork "A")"#]
    );
    let (printed, _) = notebook
        .submit("(select (?r :syntax `(rule (deduce ?h) ?c ...)))")
        .await?;
    assert!(
        matches!(printed.as_slice(), [rule] if rule.contains(":zork/zork")
            && rule.contains(STORED)),
        "{printed:?}"
    );
    Ok(())
}

/// A rule about syntax that expands to a head in full is refused where it is
/// used.
#[dialog_common::test]
async fn it_refuses_the_name_in_full_a_rule_about_syntax_writes() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(rule (deduce (?form :syntax-expansion* `(rule (deduce (?p :t.zork/zork ?x)) (?p :t/name ?x))))
               (?form :syntax-form `(t/z ?x)))",
        )
        .await?;
    let refused = notebook.submit("(t/z ?q)").await;
    assert!(
        matches!(
            refused
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::ClaimlessConcept(..)))
        ),
        "{refused:?}"
    );
    let checked = check(
        &Analyzer::new()?,
        "(rule (deduce (?p :t.zork/zork ?n)) (?p :t.zork/other ?n))",
    );
    assert!(checked.steps().is_empty(), "{checked:?}");
    Ok(())
}

/// A view written under a name in full is stored as it was while a rule
/// could be: under that attribute, as the same rule.
#[dialog_common::test]
fn it_stores_a_view_named_in_full_as_it_did() -> Result<()> {
    let text = format!("{CLAIMS} (view/html (?p :t.zork/page [:h1 ?n]) (?p :t/name ?n))");
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &text);
    let stored: Vec<_> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Shaped(view) => Some(&view.stored),
            _ => None,
        })
        .flatten()
        .map(|rule| {
            let of = rule
                .conclusion()
                .with()
                .iter()
                .next()
                .map(|(_, field)| field.the().to_string());
            (rule.this().to_string(), of.unwrap_or_default())
        })
        .collect();
    assert_eq!(
        stored,
        [(
            "deduce:1:4HeFwWCJQ42RkmyLKkGTgwXBHqSgNa3frSvHXStFBBQ9".to_string(),
            "t.zork/page".to_string()
        )]
    );
    Ok(())
}

/// Such a view is drawn through a concept of its attribute by a session that
/// opens later, prints as the view it is, and leaves no claim beside it.
#[dialog_common::test]
async fn it_draws_a_view_named_in_full_through_a_concept() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let stored = "(select (?r :syntax ?form))";
    let before = notebook.submit(stored).await?.0;
    notebook
        .submit("(view/html (?p :t.zork/page [:h1 ?n]) (?p :t/name ?n))")
        .await?;
    notebook.reopen(&[CLAIMS])?;
    let after = notebook.submit(stored).await?.0;
    let new: Vec<_> = after.iter().filter(|row| !before.contains(row)).collect();
    assert!(
        matches!(new.as_slice(), [view] if view.contains("(view/html (?0 :t.zork/page")),
        "{new:?}"
    );
    let drawn = notebook
        .submit("(concept :zork/page :the t.zork/page :as {:html any}) (select (?p :zork/page ?h))")
        .await?
        .0;
    assert_eq!(drawn, [r#"(t:a :zork/page {:html [:h1 "A"]})"#]);
    Ok(())
}
