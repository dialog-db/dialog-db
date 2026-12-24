//! What a `coalesce` gives is its source or its fallback, so each is held
//! to the claim the result is written into, as any value written there is
//! (#1316).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(claim (:c/r {:m (option [:done :todo]) :n any}) :xyz.c/r)
    (claim (:c/one [:done :todo]) :xyz.c/one)
    (claim (:c/some [:done]) :xyz.c/some)
    (claim (:c/wide [:done :todo :huge]) :xyz.c/wide)
    (claim (:c/keyword keyword) :xyz.c/keyword)
    (claim (:c/any any) :xyz.c/any)
    (claim (:c/text text) :xyz.c/text)
    (claim (:c/n natural) :xyz.c/n)
    (claim (:out/v* [:done :todo]) :xyz.out/v)
    (claim (:out/record* {:state [:done :todo] :n any}) :xyz.out/record)
    (claim (:out/keyed* {text [:done :todo]}) :xyz.out.keyed)
    (claim (:out/n* natural) :xyz.out/n)
    (claim (:out/any* any) :xyz.out/any)
    (concept (?x :k/any ?v) (?x :c/any ?v))";

/// The error `text` is refused with beside [`CLAIMS`].
fn refused(text: &str) -> Result<Option<Error>> {
    let mut analyzer = Analyzer::new()?;
    if let Some(refused) = check(&mut analyzer, CLAIMS).refusals().next() {
        return Err(anyhow!("{}", refused.message));
    }
    let checked = check(&mut analyzer, text);
    Ok(checked
        .refusals()
        .next()
        .and_then(|refused| refused.refusal.clone()))
}

/// Where a rule writes `?v` into the listing.
const LISTED: [&str; 3] = [
    "(?t :out/v* ?v)",
    "(?t :out/record* {:state ?v :n 1})",
    "(?t :out/keyed* {:a ?v})",
];

/// A fallback, or a source, that may be a case the claim does not list is
/// refused, wherever the listing stands, in every order of the premises, and
/// the refusal names it and the cases.
#[dialog_common::test]
fn it_refuses_what_a_coalesce_may_give_that_is_not_listed() -> Result<()> {
    let source = "(?t :c/r {:m (option ?u) :n ?n})";
    for (premises, named) in [
        (
            vec![source, "({:source ?u :fallback :huge} coalesce ?v)"],
            ":huge",
        ),
        (
            vec![
                source,
                "({:source ?u :fallback :huge} coalesce ?w)",
                "(?v = ?w)",
            ],
            ":huge",
        ),
        (
            vec![
                source,
                "({:source ?u :fallback :huge} coalesce ?w)",
                "({:source ?w :fallback :done} coalesce ?v)",
            ],
            ":huge",
        ),
        (
            vec![
                source,
                "(?f = :huge)",
                "({:source ?u :fallback ?f} coalesce ?v)",
            ],
            ":huge",
        ),
        (
            vec![
                source,
                "(?t :c/keyword ?f)",
                "({:source ?u :fallback ?f} coalesce ?v)",
            ],
            "keyword",
        ),
        (
            vec![
                source,
                "(?t :c/wide ?f)",
                "({:source ?u :fallback ?f} coalesce ?v)",
            ],
            "[:done :todo :huge]",
        ),
        (
            vec![
                "(?t :c/any ?u)",
                "({:source ?u :fallback :done} coalesce ?v)",
            ],
            "any",
        ),
        (
            vec![
                "(?t :k/any ?u)",
                "({:source ?u :fallback :done} coalesce ?v)",
            ],
            "any",
        ),
    ] {
        for write in LISTED {
            let mut turned = premises.clone();
            turned.reverse();
            for premises in [&premises, &turned] {
                let text = format!("(deduce {write} {})", premises.join(" "));
                let error = refused(&text)?;
                assert!(
                    matches!(&error, Some(Error::Unlisted(unlisted))
                        if unlisted.bound == named && unlisted.listing == "[:done :todo]"),
                    "{text}: {error:?}"
                );
                let said = error.map(|error| error.to_string()).unwrap_or_default();
                assert!(
                    said.contains(named) && said.contains("[:done :todo]"),
                    "{said}"
                );
            }
        }
    }
    Ok(())
}

/// A fallback of a type the claim does not hold is refused, as a value of
/// that type written there is.
#[dialog_common::test]
fn it_refuses_a_fallback_of_another_type() -> Result<()> {
    for (write, source) in [
        ("(?t :out/n* ?v)", "(?t :c/n ?u)"),
        ("(?t :out/n* ?v)", "(?t :c/any ?u)"),
    ] {
        for (premise, fallback, bound) in [
            ("", "\"none\"", "text"),
            ("", ":none", "keyword"),
            ("(?t :c/text ?f)", "?f", "text"),
        ] {
            let text = format!(
                "(deduce {write} {source} {premise} \
                 ({{:source ?u :fallback {fallback}}} coalesce ?v))"
            );
            let error = refused(&text)?;
            assert!(
                matches!(&error, Some(Error::Mistyped(mistyped))
                    if mistyped.declared == "natural" && mistyped.bound == bound),
                "{text}: {error:?}"
            );
        }
    }
    Ok(())
}

/// A count gives 0 where nothing is counted, by a fallback no author wrote: a
/// count written where a case or a text is held is refused as a natural.
#[dialog_common::test]
fn it_says_a_count_is_a_natural_and_no_fallback() -> Result<()> {
    let premises = "(?t :c/text _) (?t :out/any* (count ?v))";
    let error = refused(&format!("(deduce (?t :out/v* ?v) {premises})"))?;
    assert!(
        matches!(&error, Some(Error::Unlisted(unlisted)) if unlisted.bound == "natural"),
        "{error:?}"
    );
    let claim = "(claim (:out/text* text) :xyz.out/text)";
    let error = refused(&format!("{claim} (deduce (?t :out/text* ?v) {premises})"))?;
    assert!(
        matches!(&error, Some(Error::Mistyped(mistyped)) if mistyped.bound == "natural"),
        "{error:?}"
    );
    assert!(refused(&format!("(deduce (?t :out/n* ?v) {premises})"))?.is_none());
    Ok(())
}

/// An `induce` and an effect that write or retract, and a handler that sends,
/// are held to it alike.
#[dialog_common::test]
fn it_refuses_an_unlisted_fallback_a_rule_writes_or_a_page_sends() -> Result<()> {
    let premises = "(?t :c/r {:m (option ?u) :n ?n}) ({:source ?u :fallback :huge} coalesce ?v)";
    let command = "(claim (:c/set {:to [:done :todo]}) :xyz.c/set)
                   (claim (:c/page {:html any}) :xyz.c/page)";
    for text in [
        format!("(induce {{:when #{{{premises}}} :assert #{{(?t :out/v* ?v)}}}})"),
        format!("(induce {{:when #{{{premises}}} :assert #{{(?t :out/keyed* {{:a ?v}})}}}})"),
        format!("(induce {{:when #{{{premises}}} :retract #{{(?t :out/v* ?v)}}}})"),
        format!("(effect (?t :c/text ?x) :name :app/e {premises} (assert (?t :out/v* ?v)))"),
        format!("(effect (?t :c/text ?x) :name :app/e {premises} (retract (?t :out/v* ?v)))"),
        format!(
            "{command} (view/html (?t :c/page [:button {{:onclick (:c/set! {{:to ?v}})}} \"set\"]) \
             {premises})"
        ),
    ] {
        let error = refused(&text)?;
        assert!(
            matches!(&error, Some(Error::Unlisted(unlisted)) if unlisted.bound == ":huge"),
            "{text}: {error:?}"
        );
    }
    Ok(())
}

/// What a coalesce gives is taken where each of the two is a listed case,
/// where another premise reads the result as one, and where the claim takes
/// any value.
#[dialog_common::test]
fn it_takes_what_a_coalesce_gives_that_is_listed() -> Result<()> {
    for premises in [
        "(?t :c/r {:m (option ?u) :n ?n}) ({:source ?u :fallback :todo} coalesce ?v)",
        "(?t :c/some ?f) (?t :c/r {:m (option ?u) :n ?n}) ({:source ?u :fallback ?f} coalesce ?v)",
        "(?t :c/any ([:done] ?u)) ({:source ?u :fallback :todo} coalesce ?v)",
        "(?t :c/text _) (?t :c/any (option ([:done] ?u))) ({:source ?u :fallback :todo} coalesce ?v)",
        "(?t :c/one ?v) (?t :c/r {:m (option ?u) :n ?n}) \
         ({:source ?u :fallback :huge} coalesce ?v)",
    ] {
        for write in LISTED {
            let text = format!("(deduce {write} {premises})");
            let error = refused(&text)?;
            assert!(error.is_none(), "{text}: {error:?}");
        }
    }
    let premises = "(?t :c/r {:m (option ?u) :n ?n}) ({:source ?u :fallback :huge} coalesce ?v)";
    assert!(refused(&format!("(deduce (?t :out/any* ?v) {premises})"))?.is_none());
    Ok(())
}

/// A rule whose fallback is listed answers it where the source is missing.
#[dialog_common::test]
async fn it_answers_a_listed_fallback() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(assert (t:1 :c/r {:n 1})) (assert (t:2 :c/r {:m :done :n 1}))
             (deduce (?t :out/v* ?v) (?t :c/r {:m (option ?u) :n ?n})
               ({:source ?u :fallback :todo} coalesce ?v))",
        )
        .await?;
    let mut answers = notebook.submit("(select (?t :out/v* ?v))").await?.0;
    answers.sort();
    assert_eq!(answers, ["(t:1 :out/v* :todo)", "(t:2 :out/v* :done)"]);
    Ok(())
}
