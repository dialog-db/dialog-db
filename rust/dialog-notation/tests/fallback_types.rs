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
    let claims = check(&analyzer, CLAIMS);
    if let Some(refused) = claims.refusals().next() {
        return Err(anyhow!("{}", refused.message));
    }
    analyzer.applied(&claims);
    let checked = check(&analyzer, text);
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

const RECORDS: &str = "(claim (:c/z natural) :xyz.c/z)
    (claim (:rec/a* {:a text}) :xyz.rec/a)
    (claim (:rec/any* {:a any}) :xyz.rec/any)
    (claim (:rec/b* {:b natural}) :xyz.rec/b)
    (claim (:rec/more* {:a text :b (option natural)}) :xyz.rec/more)
    (claim (:out/a* {:a text}) :xyz.out/a)
    (claim (:out/more* {:a text :b (option natural)}) :xyz.out/more)
    (claim (:out/s* {:s [:done :todo]}) :xyz.out/s)";

/// A member of a record written by an equality is held as one written in
/// place is.
#[dialog_common::test]
fn it_refuses_an_unlisted_fallback_in_a_record_an_equality_writes() -> Result<()> {
    let given = "(?t :c/r {:m (option ?u) :n _}) ({:source ?u :fallback :huge} coalesce ?v)";
    for text in [
        format!("(deduce (?t :out/s* ?r) {given} (?r = {{:s ?v}}))"),
        format!("(deduce (?t :out/s* ?r) (?r = {{:s ?v}}) {given})"),
        format!("(deduce (?t :out/s* ?q) (?q = ?r) (?r = {{:s ?v}}) {given})"),
        format!("(deduce (?t :out/s* {{:s ?v}}) {given})"),
    ] {
        let error = refused(&format!("{RECORDS} {text}"))?;
        assert!(
            matches!(&error, Some(Error::Unlisted(unlisted)) if unlisted.bound == ":huge"),
            "{text}: {error:?}"
        );
    }
    let taken = given.replace(":huge", ":done");
    let text = format!("{RECORDS} (deduce (?t :out/s* ?r) {taken} (?r = {{:s ?v}}))");
    assert_eq!(refused(&text)?, None);
    Ok(())
}

/// A record given whole is held to the members the claim declares.
#[dialog_common::test]
fn it_holds_a_record_a_coalesce_gives_whole() -> Result<()> {
    let source = "(?t :c/z _) (?t :rec/a* (option ?u))";
    for (premise, fallback, fits) in [
        ("", "\"none\"", false),
        ("", "7", false),
        ("(?t :rec/b* ?f)", "?f", false),
        ("(?t :rec/more* ?f)", "?f", false),
        ("(?f = {:b 2})", "?f", false),
        ("(?f = {:a 2})", "?f", false),
        ("(?t :c/n ?n) (?f = {:a ?n})", "?f", false),
        ("(?t :rec/a* ?f)", "?f", true),
        ("(?t :rec/any* ?f)", "?f", false),
        ("(?t :c/any ?f)", "?f", false),
        ("(?t :c/any ?x) (?f = {:a ?x})", "?f", false),
        ("(?t :rec/any* {:a (text ?x)}) (?f = {:a ?x})", "?f", true),
        ("(?f = {:a \"none\"})", "?f", true),
        ("(?t :c/text ?x) (?f = {:a ?x})", "?f", true),
    ] {
        let given = format!("({{:source ?u :fallback {fallback}}} coalesce ?v)");
        for premises in [
            format!("{source} {premise} {given}"),
            format!("{given} {premise} {source}"),
        ] {
            let text = format!("(deduce (?t :out/a* ?v) {premises})");
            let error = refused(&format!("{RECORDS} {text}"))?;
            match fits {
                true => assert_eq!(error, None, "{text}"),
                false => assert!(
                    matches!(&error, Some(Error::Mistyped(_))),
                    "{text}: {error:?}"
                ),
            }
        }
    }
    // A record of fewer members goes where the others may be missing.
    let text = format!(
        "{RECORDS} (deduce (?t :out/more* ?v) {source} (?t :rec/more* ?f) \
         ({{:source ?u :fallback ?f}} coalesce ?v))"
    );
    assert_eq!(refused(&text)?, None);
    Ok(())
}

/// A variable two of them give is what both do, so one that fits holds it.
#[dialog_common::test]
fn it_takes_what_two_give_where_one_of_them_fits() -> Result<()> {
    let source = "(?t :c/r {:m (option ?u) :n _})";
    let (huge, done) = (
        "({:source ?u :fallback :huge} coalesce ?v)",
        "({:source ?u :fallback :done} coalesce ?v)",
    );
    for premises in [[source, huge, done], [done, huge, source]] {
        let text = format!("(deduce (?t :out/v* ?v) {})", premises.join(" "));
        assert_eq!(refused(&text)?, None, "{text}");
    }
    Ok(())
}

/// The refusal says which of the two does not fit, and what to write.
#[dialog_common::test]
fn it_says_which_part_does_not_fit_and_what_to_write() -> Result<()> {
    for (text, said) in [
        (
            "(deduce (?t :out/n* ?v) (?t :c/z _) (?t :c/n (option ?u)) \
             ({:source ?u :fallback \"none\"} coalesce ?v))",
            "a `coalesce` gives ?v, and its fallback is `\"none\"`, which is text: write a value of \
             natural in its place",
        ),
        (
            "(deduce (?t :out/v* ?v) (?t :c/r {:m (option ?u) :n _}) (?t :c/keyword ?f) \
             ({:source ?u :fallback ?f} coalesce ?v))",
            "its fallback is ?f, read as keyword: read ?f as the cases where it is read, \
             `([:done :todo] ?f)`",
        ),
        (
            "(deduce (?t :out/v* ?v) (?t :c/z _) (?t :c/any (option ?u)) \
             ({:source ?u :fallback :done} coalesce ?v))",
            "its source is ?u, read as any: read ?u as the cases where it is read, \
             `([:done :todo] ?u)`",
        ),
        (
            "(deduce (?t :out/v* ?v) (?t :c/one ?u) ({:source ?u :fallback :huge} coalesce ?v))",
            "its fallback is `:huge`: write one of the cases in its place. Its source ?u is \
             always there, so the fallback is given only where ?u is read as `(option ?u)`",
        ),
    ] {
        let error = refused(&format!("{RECORDS} {text}"))?;
        let shown = error.map(|error| error.to_string()).unwrap_or_default();
        assert!(shown.contains(said), "{text}: {shown}");
    }
    // A record read whole is not narrowed, as a member read by name is.
    let error = refused(&format!(
        "{RECORDS} (deduce (?t :out/a* ?v) (?t :c/z _) (?t :rec/a* (option ?u)) \
         (?t :rec/any* ?f) ({{:source ?u :fallback ?f}} coalesce ?v))"
    ))?;
    let shown = error.map(|error| error.to_string()).unwrap_or_default();
    assert!(
        shown.contains("read ?f by its members and the type of each, `{:a (text ?a)}`"),
        "{shown}"
    );
    // What it tells the author to write is taken.
    for text in [
        "(deduce (?t :out/v* ?v) (?t :c/z _) (?t :c/any (option ([:done :todo] ?u))) \
         ({:source ?u :fallback :done} coalesce ?v))",
        "(deduce (?t :out/v* ?v) (?t :c/r {:m (option ?u) :n _}) \
         (?t :c/keyword ([:done :todo] ?f)) ({:source ?u :fallback ?f} coalesce ?v))",
    ] {
        assert_eq!(refused(&format!("{RECORDS} {text}"))?, None, "{text}");
    }
    Ok(())
}

/// A fallback is held by the types a write of it is checked by: an integer
/// that `=` ties to a float is one a float field holds (#1438).
#[dialog_common::test]
fn it_holds_a_fallback_tied_to_a_float_in_any_order() -> Result<()> {
    let claims = "(claim (:c/z natural) :xyz.c/z) (claim (:c/int integer) :xyz.c/int)
        (claim (:c/float float) :xyz.c/float) (claim (:out/f* float) :xyz.out/f)";
    let given = [
        "(?t :c/z _)",
        "(?t :c/float (option ?u))",
        "(?t :c/int ?f)",
        "({:source ?u :fallback ?f} coalesce ?v)",
    ];
    for tied in [
        ["(?t :c/float ?g)", "(?f = ?g)"],
        ["(?f = ?g)", "(?t :c/float ?g)"],
    ] {
        for premises in [[&given[..], &tied].concat(), [&tied[..], &given].concat()] {
            let text = format!("(deduce (?t :out/f* ?v) {})", premises.join(" "));
            assert_eq!(refused(&format!("{claims} {text}"))?, None, "{text}");
        }
    }
    Ok(())
}

/// A value of `any` that a `coalesce` gives is taken where the engine
/// narrows it to the claim's type, a value or a member written by its name:
/// what is of another type is not written.
#[dialog_common::test]
async fn it_writes_of_any_only_what_the_claim_holds() -> Result<()> {
    for head in ["(?t :out/n* ?v)", "(?t :out/member* {:n ?v})"] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit("(claim (:c/z natural) :xyz.c/z) (claim (:out/member* {:n natural}) :xyz.out/member)")
            .await?;
        notebook
            .submit(&format!(
                "(deduce {head} (?t :c/z _) (?t :c/any (option ?u))
                   ({{:source ?u :fallback 7}} coalesce ?v))
                 (assert (t:1 :c/z 1)) (assert (t:1 :c/any 4))
                 (assert (t:2 :c/z 1)) (assert (t:2 :c/any \"text\"))
                 (assert (t:3 :c/z 1))"
            ))
            .await?;
        let held = notebook.submit(&format!("(select {head})")).await?.0;
        assert_eq!(held.len(), 3, "{held:?}");
        assert!(held.iter().all(|row| !row.contains("text")), "{held:?}");
    }
    Ok(())
}
