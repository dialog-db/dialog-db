//! What the check accepts runs: every input that could fail a shaped
//! rule, a view or its select after the check let it through is either
//! refused at the check, by a variant of its own, or selected and
//! subscribed to without failing (`design/views/differential-subscriptions.md`,
//! §2, "Accepted is kept"). One table, one row per error that was raised
//! after the check before.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// What the claims of every row's document declare.
const CLAIMS: &str = r#"
(concept :app/title :the demo.app/title :as text)
(concept :app/tag :the demo.app/tag :as text)
(concept :app/source :the demo.app/source :as text)
(concept :app/label :the demo.app/label :as {:name text})
(concept :app/score :the demo.app/score :as integer)
(concept :app/local-card :the demo.app/local-card :as {:state #[:draft :published] :title text})
(concept :app/page :the demo.app/page :as {:html any})"#;

/// What a row's document does at the check.
enum Then {
    /// Refused at the check, with this variant.
    Refused(fn(&Error) -> bool),
    /// Accepted: its select of `app:main`'s page answers the first, and
    /// the page a subscription draws is the second, the answer's markup
    /// drawn.
    Runs(&'static str, &'static str),
}

/// The refusal `text` meets at the check, and how many steps it was
/// checked to.
fn checked(text: &str) -> Result<(Option<Error>, usize)> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, text);
    let refusal = checked
        .refusals()
        .find_map(|diagnostic| diagnostic.refusal.clone());
    Ok((refusal, checked.steps().len()))
}

/// One row each of `design/views/differential-subscriptions.md`'s table
/// in §2 that an author's input reaches: a refusal by its variant, with
/// nothing kept, or a document that runs.
#[dialog_common::test]
async fn it_refuses_at_check_or_runs_whatever_failed_after_it() -> Result<()> {
    let rows: [(&str, &str, Then); 18] = [
        (
            "a notation formula in a shape's premises (was `Error::Unsupported` at watch): \
             a rule's premise asks only the engine's formulas, so the check refuses it \
             before a shape is laid out",
            r#"(rule (deduce (?p :app/page {:html [:p ?a]}))
                 (?p :app/source ?s)
                 ({:text ?s} syntax-read ?a))"#,
            Then::Refused(
                |error| matches!(error, Error::Unsupported(why) if why.contains("syntax-read")),
            ),
        ),
        (
            "a shown variable no premise binds (was `Error::Refused` at watch)",
            r#"(rule (deduce (?p :app/page {:html [:p ?x]})) (?p :app/title _))"#,
            Then::Refused(|error| matches!(error, Error::Shape(ShapeError::Unbound(_)))),
        ),
        (
            "a root that reads nothing (was `LowerError::Empty`)",
            r#"(view/html (app:main :app/page [:h1 "Hi"]))"#,
            Then::Runs(r#"(app:main :app/page {:html [:h1 "Hi"]})"#, "<h1>Hi</h1>"),
        ),
        (
            "a root that shows a starred value (was `LowerError::Undetermined` at poll)",
            r#"(rule (deduce (?p :app/page {:html [:p ?t]})) (?p :app/tag* ?t))"#,
            Then::Refused(|error| matches!(error, Error::Shape(ShapeError::Undetermined(_)))),
        ),
        (
            "an element the renderer refuses as a way to script (was `PlaceError::Template` \
             when drawn)",
            r#"(view/html (app:main :app/page [:script ?t]) (app:main :app/title ?t))"#,
            Then::Refused(|error| matches!(error, Error::Unsafe(_))),
        ),
        (
            "an element the renderer does not make (was `PlaceError::Template` when drawn)",
            r#"(view/html (app:main :app/page [:line ?t]) (app:main :app/title ?t))"#,
            Then::Refused(|error| matches!(error, Error::Shape(ShapeError::Template(_)))),
        ),
        (
            "a spread of text placed in markup (was `PlaceError::Unplaced` when drawn): a page \
             draws a row as an element",
            r#"(rule (deduce (?p :app/page {:html [:ul ... (distinct ?t)]})) (?p :app/title _) (?p :app/tag* ?t))"#,
            Then::Refused(|error| matches!(error, Error::Shape(ShapeError::Unelemented(_)))),
        ),
        (
            "the whole of a read put in markup (was `PlaceError::Unplaced` when drawn)",
            r#"(concept :app/tags :the demo.app/tags :as {:all any})
               (rule (deduce (?p :app/tags {:all [... (distinct ?t)]})) (?p :app/title _) (?p :app/tag* ?t))
               (rule (deduce (?p :app/page {:html [:ul ?all]})) (?p :app/tags {:all ?all}))"#,
            Then::Refused(|error| matches!(error, Error::Shape(ShapeError::Unplaced { .. }))),
        ),
        (
            "election table: a root showing a starred record's value",
            r#"(rule (deduce (?p :app/page {:html [:p ?l]})) (?p :app/label* {:name ?l}))"#,
            Then::Refused(|error| matches!(error, Error::Shape(ShapeError::Undetermined(_)))),
        ),
        (
            "election table: a root showing a read `:in` a free layer, one value a layer (R45)",
            r#"(rule (deduce (?p :app/page {:html [:p ?t]})) (?p :app/title ?t :in ?layer))"#,
            Then::Refused(|error| matches!(error, Error::Shape(ShapeError::Undetermined(_)))),
        ),
        (
            "election table: a root showing a read of a blank subject",
            r#"(rule (deduce (?p :app/page {:html [:p ?n ?t]})) (?p :app/source ?n) (_ :app/title ?t))"#,
            Then::Refused(|error| matches!(error, Error::Shape(ShapeError::Undetermined(_)))),
        ),
        (
            "election table: a root showing a formula over a starred value",
            r#"(rule (deduce (?p :app/page {:html [:p ?s]}))
                 (?p :app/title _)
                 (?p :app/tag* ?x)
                 (?x text-length ?s))"#,
            Then::Refused(|error| matches!(error, Error::Shape(ShapeError::Undetermined(_)))),
        ),
        (
            "election table: a ranked sentinel in a concept head (A2, not built)",
            r#"(concept :app/card :the demo.app/card :as {:state any :title text})
               (rule (deduce (?d :app/card {:state (#[:draft :published] ?state) :title ?t}))
                 (?d :app/local-card {:state ?state :title ?t}))"#,
            Then::Refused(
                |error| matches!(error, Error::Unbuilt(_, what) if what.contains("ranked")),
            ),
        ),
        (
            "election table: `:in (max ?layer)` (not built)",
            r#"(rule (deduce (?p :app/page {:html [:p ?t]})) (?p :app/title ?t :in (max ?layer)))"#,
            Then::Refused(
                |error| matches!(error, Error::Unbuilt(_, what) if what.contains("layer")),
            ),
        ),
        (
            "a claim that says how many values its relation has: each use says so, so \
             the check refuses it",
            r#"(concept :app/note :the demo.app/note :as {:text text} :cardinality :many)"#,
            Then::Refused(|error| matches!(error, Error::Refused(_))),
        ),
        (
            "a positional relation used without a star: a position holds every member \
             written at it, as the engine keeps a sequence",
            r#"(concept :app/item :the demo.app.item :as {position entity})
               (concept :app/first :the demo.app/first :as {:item entity})
               (rule (deduce (?p :app/first {:item ?t})) (?p :app/item {?at ?t}))"#,
            Then::Refused(
                |error| matches!(error, Error::UnstarredPosition(_, starred) if starred == ":app/item*"),
            ),
        ),
        (
            "a view with a starred head: a view holds one page a subject",
            r#"(concept :app/pages :the demo.app/pages :as {:html any})
               (view/html (?p :app/pages* [:p ?t]) (?p :app/title ?t))"#,
            Then::Refused(
                |error| matches!(error, Error::StarredView(relation) if relation.contains("app/pages*")),
            ),
        ),
        (
            "a root whose holes its subject determines runs",
            r#"(view/html (app:main :app/page [:h1 ?t]) (app:main :app/title ?t))"#,
            Then::Runs(
                r#"(app:main :app/page {:html [:h1 "Home"]})"#,
                "<h1>Home</h1>",
            ),
        ),
    ];
    for (case, rule, then) in rows {
        let document = format!("{CLAIMS}\n{rule}");
        let (refusal, steps) = checked(&document)?;
        match then {
            Then::Refused(expected) => {
                assert!(
                    refusal.as_ref().is_some_and(expected),
                    "{case}: {refusal:?}"
                );
                assert_eq!(steps, 0, "{case}: nothing is kept");
                let mut notebook = Notebook::open().await?;
                let installed = notebook.submit(&document).await;
                assert!(
                    matches!(
                        installed.as_ref().map_err(|e| e.downcast_ref::<Error>()),
                        Err(Some(error)) if expected(error)
                    ),
                    "{case}: {installed:?}"
                );
            }
            Then::Runs(answer, drawn) => {
                assert!(refusal.is_none(), "{case}: {refusal:?}");
                let mut notebook = Notebook::open().await?;
                notebook.submit(&document).await?;
                notebook
                    .submit(r#"(assert (app:main :app/title "Home"))"#)
                    .await?;
                let (rows, diagnostics) =
                    notebook.submit("(select (app:main :app/page ?v))").await?;
                assert!(diagnostics.is_empty(), "{case}: {diagnostics:?}");
                assert_eq!(rows, [answer], "{case}");
                let mut page = notebook
                    .page(
                        "(select (app:main :app/page {:html ?h}))",
                        dialog_html::StringHost::default(),
                    )
                    .await?;
                notebook.frame(&mut page).await?;
                assert_eq!(page.html.host().html(), drawn, "{case}: drawn");
            }
        }
    }
    Ok(())
}

/// A view's markup is read under the page renderer's policy wherever it
/// is checked, never skipped: checked with no renderer, a view is refused
/// as unchecked, `Error::Unchecked`, so no document is accepted without a
/// renderer that one is refused by. With the HTML renderer, markup it
/// refuses as a way to script is `Error::Unsafe`, and markup it accepts
/// runs.
#[dialog_common::test]
fn it_reads_a_views_markup_under_a_renderer_or_refuses_it() -> Result<()> {
    for markup in ["[:h1 ?t]", "[:script ?t]"] {
        let document =
            format!("{CLAIMS}\n(view/html (app:main :app/page {markup}) (app:main :app/title ?t))");
        let bare = Analyzer::new()?;
        let refused = check(&bare, &document)
            .refusals()
            .find_map(|diagnostic| diagnostic.refusal.clone());
        assert!(
            matches!(&refused, Some(Error::Unchecked(display)) if display == "ui"),
            "{markup} with no renderer: {refused:?}"
        );
    }
    let (refused, steps) = checked(&format!(
        "{CLAIMS}\n(view/html (app:main :app/page [:script ?t]) (app:main :app/title ?t))"
    ))?;
    assert!(matches!(&refused, Some(Error::Unsafe(_))), "{refused:?}");
    assert_eq!(steps, 0, "nothing is kept");
    Ok(())
}

/// A repeat whose row is itself a repeat, the one input whose nested
/// place would not extend its parent's (`PlaceError::Hanging`), is
/// refused before the page is laid out: bare, `ShapeError::Malformed`;
/// in a vector of its own, `ShapeError::Unread`. A repeat nested in an
/// element of its parent's row is accepted.
#[dialog_common::test]
fn it_refuses_a_repeat_whose_row_is_a_repeat_before_laying_it_out() -> Result<()> {
    let page = |markup: &str| {
        format!(
            "{CLAIMS}\n(rule (deduce (?p :app/page {{:html {markup}}})) (?p :app/title _) \
             (?p :app/label* {{:name ?l}}) (?p :app/tag* ?t))"
        )
    };
    let (refusal, _) = checked(&page("[:ul ... #{... (distinct [:li ?t])}]"))?;
    assert!(
        matches!(refusal, Some(Error::Shape(ShapeError::Malformed(_)))),
        "{refusal:?}"
    );
    let (refusal, _) = checked(&page("[:ul ... (distinct [... (distinct [:li ?t])])]"))?;
    assert!(
        matches!(refusal, Some(Error::Shape(ShapeError::Unread(_)))),
        "{refusal:?}"
    );
    let (refusal, _) = checked(&page(
        "[:ul ... (distinct [:li ?l ... (distinct [:b ?t])])]",
    ))?;
    assert!(refusal.is_none(), "{refusal:?}");
    Ok(())
}

/// A rule writing a value its premises read as a type the claim's type
/// holds no value of is refused at check, `Error::Mistyped`, naming the
/// write and the variable, and nothing of the document is kept: before,
/// it was accepted and concluded nothing. A plain field and a
/// collection's key are refused; a field typed `any` is accepted and
/// runs. An integer written where a float stands is two number
/// annotations that disagree, refused, `Error::Mistyped` (the maintainer,
/// 2026-12-14: "We share one number band but if two type annotations
/// disagree that should be a compile error"); before, it ran and was read
/// `7.0`.
#[dialog_common::test]
async fn it_refuses_a_write_whose_value_cannot_be_its_fields_type() -> Result<()> {
    const TYPES: &str = r#"
(concept :message/t :the app.message/t :as text)
(concept :message/n :the app.message/n :as integer)
(concept :message/k :the app.message/k :as text)
(concept :message/any :the app.message/any :as any)
(concept :message/at :the app.message.at :as {text text})
(concept :message/score :the app.message/score :as float)"#;
    let mut notebook = Notebook::open().await?;
    notebook.submit(TYPES).await?;
    for rule in [
        "(induce {:when   #{(?m :message/n ?n)}
                  :assert #{(?m :message/t ?n)}})",
        "(rule (deduce (?m :message/t ?n)) (?m :message/n ?n))",
        "(induce {:when   #{(?m :message/n ?n)
                            (?m :message/k ?k)}
                  :assert #{(?m :message/at* {?n ?k})}})",
    ] {
        let (refusal, _) = checked(&format!("{TYPES}\n{rule}"))?;
        assert!(
            matches!(&refusal, Some(Error::Mistyped(mistyped))
                if rule.contains(mistyped.write.as_str()) && mistyped.variable == "?n"
                    && mistyped.declared == "text" && mistyped.bound == "integer"),
            "{rule}: {refusal:?}"
        );
        let refused = notebook
            .submit(&format!("(assert (m:9 :message/k \"kept?\"))\n{rule}"))
            .await;
        assert!(
            matches!(
                refused
                    .as_ref()
                    .map_err(|error| error.downcast_ref::<Error>()),
                Err(Some(Error::Mistyped(..)))
            ),
            "{rule}: {refused:?}"
        );
    }
    notebook
        .submit("(assert (m:1 :message/n 7))\n(assert (m:1 :message/k \"seven\"))")
        .await?;
    let (rows, _) = notebook.submit("(select (?m :message/k ?k))").await?;
    assert_eq!(rows, vec![r#"(m:1 :message/k "seven")"#], "nothing written");
    let (rows, _) = notebook
        .submit("(select (?m :message/t ?t))\n(select (?m :message/at* {?key ?value}))")
        .await?;
    assert!(rows.is_empty(), "no rule installed: {rows:?}");
    notebook
        .submit(
            "(induce {:when   #{(?m :message/n ?n) (unless (?m :message/any ?n))}
                          :assert #{(?m :message/any ?n)}})",
        )
        .await?;
    // An integer written where a float stands: two annotations that
    // disagree, a compile error (the maintainer, 2026-12-14). Before, it
    // ran and the float lens read `7.0`.
    let score = "(induce {:when   #{(?m :message/n ?n)}
                          :assert #{(?m :message/score ?n)}})";
    let (refusal, _) = checked(&format!("{TYPES}\n{score}"))?;
    assert!(
        matches!(&refusal, Some(Error::Mistyped(mistyped))
            if mistyped.variable == "?n" && mistyped.declared == "float"
                && mistyped.bound == "integer"),
        "{score}: {refusal:?}"
    );
    let refused = notebook.submit(score).await;
    assert!(
        matches!(
            refused
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Mistyped(..)))
        ),
        "{score}: {refused:?}"
    );
    let (rows, _) = notebook
        .submit("(select (?m :message/any ?a))\n(select (?m :message/score ?s))")
        .await?;
    assert_eq!(
        rows,
        vec!["(m:1 :message/any 7)"],
        "any runs, and an integer into a float is refused"
    );
    Ok(())
}

/// A write between numbers whose annotations agree, the value's type
/// contained in the field's, is accepted and runs (`integer64` into
/// `integer`, `natural` into `integer`,
/// `natural8` into `natural`). One whose annotations disagree is a
/// compile error, `Error::Mistyped` naming both (the maintainer,
/// 2026-12-14: "We share one number band but if two type annotations
/// disagree that should be a compile error"): `integer` into `integer64`
/// or `integer8`, of a size the check cannot bound, `integer` into
/// `float`, and `integer` into `natural`. Before, every annotation fit
/// every other: the first two ran, `7` and `7.0`, and `300` and `-3`
/// concluded nothing. The rule is not installed, and the data written
/// beside it, an unrelated fact among it, lands. A retract is checked as
/// an assert is: one whose value is read as a type the claim holds no
/// value of is refused, `Error::Mistyped`.
#[dialog_common::test]
async fn it_runs_a_write_between_numbers_of_any_size() -> Result<()> {
    for (from, to, value, shown) in [
        ("integer", "integer64", "7", Err(("integer64", "integer"))),
        ("integer64", "integer", "7", Ok("7")),
        ("natural", "integer", "7", Ok("7")),
        ("float", "float", "1.5", Ok("1.5")),
        ("integer", "float", "7", Err(("float", "integer"))),
        ("natural8", "natural", "7", Ok("7")),
        ("integer", "integer8", "300", Err(("integer8", "integer"))),
        ("integer", "natural", "-3", Err(("natural", "integer"))),
    ] {
        let program = format!(
            "(concept :a/n :the x.a/n :as {from})\n(concept :b/n :the x.b/n :as {to})\n\
             (concept :c/t :the x.c/t :as text)"
        );
        let rule = "(rule (deduce (?x :b/n ?n)) (?x :a/n ?n))";
        let mut notebook = Notebook::open().await?;
        notebook.submit(&program).await?;
        let submitted = notebook.submit(rule).await;
        match shown {
            Ok(_) => assert!(submitted.is_ok(), "{from} into {to}: {submitted:?}"),
            Err((declared, bound)) => {
                let (refusal, _) = checked(&format!("{program}\n{rule}"))?;
                assert!(
                    matches!(&refusal, Some(Error::Mistyped(mistyped))
                        if mistyped.variable == "?n" && mistyped.declared == declared
                            && mistyped.bound == bound),
                    "{from} into {to}: {refusal:?}"
                );
                assert!(
                    matches!(
                        submitted
                            .as_ref()
                            .map_err(|error| error.downcast_ref::<Error>()),
                        Err(Some(Error::Mistyped(..)))
                    ),
                    "{from} into {to}: {submitted:?}"
                );
            }
        }
        notebook
            .submit(&format!(
                "(assert (e:1 :a/n {value}))\n(assert (e:1 :c/t \"beside\"))"
            ))
            .await?;
        let (rows, _) = notebook
            .submit("(select (?x :b/n ?n))\n(select (?x :c/t ?t))")
            .await?;
        let mut expected: Vec<String> = shown
            .ok()
            .map(|shown| format!("(e:1 :b/n {shown})"))
            .into_iter()
            .collect();
        expected.push(r#"(e:1 :c/t "beside")"#.into());
        assert_eq!(rows, expected, "{from} into {to}, {value}");
    }
    let (refusal, _) = checked(
        "(concept :a/n :the x.a/n :as integer)\n(concept :c/t :the x.c/t :as text)\n\
         (induce {:when    #{(?x :a/n ?n)}
                  :retract #{(?x :c/t ?n)}})",
    )?;
    assert!(
        matches!(&refusal, Some(Error::Mistyped(mistyped))
            if mistyped.variable == "?n" && mistyped.declared == "text"
                && mistyped.bound == "integer"),
        "{refusal:?}"
    );
    Ok(())
}
