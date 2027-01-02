//! A concept's head field bound by an `=` among its premises to a list
//! written out, `(rule (deduce (?p :app/page {:html ?h})) … (?h = [:h1 ?t]))`,
//! holds the list in its head, and the list is put wherever else the
//! variable is written (`prelude.clj`, `:bound`; `syntax-bound`). Nothing
//! of it knows a display: any field is put so, and the concept answers
//! what the same premises answer with the `=` kept.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Two pages: app:main's cached value differs from the markup its title
/// makes, app:sec's is that markup.
const PAGES: &str = r#"
(concept :app/title :the demo.app/title :as text)
(concept :app/cached :the demo.app/cached :as any)
(concept :app/page :the demo.app/page :as {:html any})
(concept :app/both :the demo.app/both :as {:html any :more any})
(concept :app/screen :the demo.app/screen :as {:tui any})
(assert (app:main :app/title "Home"))
(assert (app:main :app/cached "other"))
(assert (app:sec :app/title "Second"))
(assert (app:sec :app/cached [:h1 "Second"]))"#;

/// The subjects `select` answers, after [`PAGES`] and `definition`.
async fn subjects(definition: &str, select: &str) -> Result<Vec<String>> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(&format!("{PAGES}\n{definition}")).await?;
    assert!(said.is_empty(), "{definition}: {said:?}");
    let (rows, _) = notebook.submit(select).await?;
    let mut subjects: Vec<String> = ["app:main", "app:sec"]
        .into_iter()
        .filter(|subject| rows.iter().any(|row| row.contains(subject)))
        .map(str::to_string)
        .collect();
    subjects.sort();
    Ok(subjects)
}

/// A premise that reads the bound variable reads the list: a page whose
/// cached value differs from its markup is not answered, directly,
/// through `(?h = ?g)` or `(?g = ?h)`, in a concept and in the view a
/// display macro expands to one. The answers are those of the same
/// premises with the `=` kept, as a select reads them.
#[dialog_common::test]
async fn a_premise_reading_a_bound_field_reads_the_list() -> Result<()> {
    let kept = subjects(
        "",
        "(query (deduce (my:row :my/row* {:p ?p :t ?t})) (?p :app/title ?t) (?h = [:h1 ?t]) (?p :app/cached ?h))",
    )
    .await?;
    assert_eq!(kept, ["app:sec"]);
    for definition in [
        "(rule (deduce (?p :app/page {:html ?h})) (?p :app/title ?t) (?h = [:h1 ?t]) (?p :app/cached ?h))",
        "(rule (deduce (?p :app/page {:html ?h})) (?p :app/title ?t) (?h = [:h1 ?t]) (?h = ?g) (?p :app/cached ?g))",
        "(rule (deduce (?p :app/page {:html ?h})) (?p :app/title ?t) (?h = [:h1 ?t]) (?g = ?h) (?p :app/cached ?g))",
        "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:h1 ?t]) (?p :app/cached ?h))",
    ] {
        let answered = subjects(definition, "(?p :app/page ?page)").await?;
        assert_eq!(answered, kept, "{definition}");
    }
    Ok(())
}

/// Under `unless` the list is put too: the page answered is the one whose
/// cached value is not its markup.
#[dialog_common::test]
async fn an_unless_reading_a_bound_field_reads_the_list() -> Result<()> {
    let answered = subjects(
        "(rule (deduce (?p :app/page {:html ?h})) (?p :app/title ?t) (?h = [:h1 ?t])
           (unless (?p :app/cached ?h)))",
        "(?p :app/page ?page)",
    )
    .await?;
    assert_eq!(answered, ["app:main"]);
    Ok(())
}

/// Whatever the field is named, a second display's `{:tui ?h}` as much as
/// `{:html ?h}`, the list is put in the head and the `=` goes; and put
/// everywhere in the head the variable is written, `{:more {:x ?h}}` too.
#[dialog_common::test]
async fn a_list_bound_to_any_field_is_put_in_the_head() -> Result<()> {
    let concept = dialog_notation::parse(
        "(concept :demo-app/screen :the demo.app/screen :as {:tui any}) (rule (deduce (?p :demo-app/screen {:tui ?h})) (?p :demo.app/title ?t) (?h = [:h1 ?t]))",
    )?
    .remove(1);
    let core = dialog_notation::phase::expand(&concept)
        .map_err(|(_, error)| error)?
        .expect("a concept expands to a rule");
    let head = core.assert[0].form.to_string();
    assert!(head.contains("{:tui [:h1 ?t]}"), "{head}");
    assert!(
        core.when
            .iter()
            .all(|premise| !premise.form.to_string().contains(" = ")),
        "{:?}",
        core.when
    );
    let answered = subjects(
        "(rule (deduce (?p :app/screen {:tui ?h})) (?p :app/title ?t) (?h = [:h1 ?t]) (?p :app/cached ?h))",
        "(?p :app/screen ?screen)",
    )
    .await?;
    assert_eq!(answered, ["app:sec"]);

    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            "{PAGES}\n(rule (deduce (?p :app/both {{:html ?h :more {{:x ?h}}}})) (?p :app/title ?t) \
             (?h = [:h1 ?t]))"
        ))
        .await?;
    let (rows, _) = notebook.submit("(app:main :app/both ?both)").await?;
    assert_eq!(
        rows,
        [r#"(app:main :app/both {:html [:h1 "Home"] :more {:x [:h1 "Home"]}})"#]
    );
    Ok(())
}

/// A premise reading the bound variable where the list cannot stand, a
/// formula's input or a fact's subject, is refused at check,
/// `Error::Unsubstituted`, naming the variable, its binding and the
/// premise, and nothing of the document is kept: it would read a
/// variable nothing binds and answer more.
#[dialog_common::test]
fn a_bound_field_read_where_the_list_cannot_stand_is_refused() -> Result<()> {
    for premise in [r#"(?h starts-with "x")"#, "(?h :app/title ?x)"] {
        let checked = check(
            &Analyzer::new()?,
            &format!(
                "{PAGES}\n(rule (deduce (?p :app/page {{:html ?h}})) (?p :app/title ?t) (?h = [:h1 \
                 ?t]) {premise})"
            ),
        );
        let refusals: Vec<Error> = checked
            .refusals()
            .filter_map(|said| said.refusal.clone())
            .collect();
        assert!(
            matches!(refusals.as_slice(), [Error::Unsubstituted(variable, binding, read)]
                if variable == "h" && binding == "(?h = [:h1 ?t])" && read == premise),
            "{premise}: {refusals:?}"
        );
        assert_eq!(checked.steps().len(), 0, "a refused document keeps nothing");
    }
    Ok(())
}

/// The refusals of `document` checked after [`PAGES`], with the HTML
/// display's policies, asserting nothing of it is kept when one is.
fn refusals(document: &str) -> Result<Vec<Error>> {
    let checked = check(
        &Analyzer::new()?.with_policies(dialog_html::policies()),
        &format!("{PAGES}\n{document}"),
    );
    let refusals: Vec<Error> = checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    if !refusals.is_empty() {
        assert_eq!(checked.steps().len(), 0, "a refused document keeps nothing");
    }
    Ok(refusals)
}

/// A list bound to a field that holds a spread of rows, `[:ul ...
/// (distinct [:li ?t])]`, read by a premise where the list cannot stand, is
/// refused as any other list is, `Error::Unsubstituted`, in a concept
/// and in the view a display macro expands to, and never as a head the
/// engine does not take (`track-concept.md` C35 item 5).
#[dialog_common::test]
fn a_bound_spread_read_where_the_list_cannot_stand_is_refused() -> Result<()> {
    let binding = "(?h = [:ul ... (distinct [:li ?t])])";
    for head in [
        "(rule (deduce (?p :app/page {:html ?h}))",
        "(view/html (?p :app/page ?h)",
    ] {
        for premise in [r#"(?h starts-with "x")"#, "(?h :app/title ?x)"] {
            let document = format!("{head} (?p :app/title ?t) {binding} {premise})");
            let refusals = refusals(&document)?;
            assert!(
                matches!(refusals.as_slice(), [Error::Unsubstituted(variable, bound, read)]
                    if variable == "h" && bound == binding && read == premise),
                "{document}: {refusals:?}"
            );
        }
    }
    Ok(())
}

/// A field bound to a list and equated to a variable the list holds,
/// `(?h = [:h1 ?t]) (?h = ?t)`, would bind `?t` to a list holding
/// itself, which no value is: the field is bound twice, `Error::BoundTwice`,
/// in a concept and in the view a display macro expands to, written
/// either way round, and nothing is kept (`track-concept.md` C35 item 4).
#[dialog_common::test]
fn a_bound_field_equated_to_a_variable_its_list_holds_is_refused() -> Result<()> {
    let binding = "(?h = [:h1 ?t])";
    for head in [
        "(rule (deduce (?p :app/page {:html ?h}))",
        "(view/html (?p :app/page ?h)",
    ] {
        for again in ["(?h = ?t)", "(?t = ?h)"] {
            let document = format!("{head} (?p :app/title ?t) {binding} {again})");
            let refusals = refusals(&document)?;
            assert!(
                matches!(refusals.as_slice(), [Error::BoundTwice(variable, first, second)]
                    if variable == "h" && first == binding && second == again),
                "{document}: {refusals:?}"
            );
        }
    }
    Ok(())
}

/// A field bound to a list and tied to a variable the list holds through
/// another variable, `(?h = [:h1 ?t]) (?t = ?u) (?u = ?h)`, is the same
/// list holding itself: refused as the direct one is,
/// `Error::BoundTwice`, naming the binding and the first equality of the
/// chain, by the same closure of the equalities in a concept and in the
/// view a display macro expands to, and nothing is kept. Accepted, the
/// view answered nothing (`track-concept.md` C35 item 4).
#[dialog_common::test]
fn a_bound_field_tied_to_its_list_through_another_variable_is_refused() -> Result<()> {
    let binding = "(?h = [:h1 ?t])";
    for head in [
        "(rule (deduce (?p :app/page {:html ?h}))",
        "(view/html (?p :app/page ?h)",
    ] {
        for (chain, tying) in [
            ("(?t = ?u) (?u = ?h)", "(?t = ?u)"),
            ("(?h = ?u) (?u = ?t)", "(?h = ?u)"),
        ] {
            let document = format!("{head} (?p :app/title ?t) {binding} {chain})");
            let refusals = refusals(&document)?;
            assert!(
                matches!(refusals.as_slice(), [Error::BoundTwice(variable, first, second)]
                    if variable == "h" && first == binding && second == tying),
                "{document}: {refusals:?}"
            );
        }
    }
    Ok(())
}

/// A select and a `deduce`, in either form, whose premises equate a list
/// to a variable it holds, directly or through another variable, are
/// refused as a concept is, `Error::BoundTwice`, and nothing is kept:
/// accepted, each answered nothing (`track-concept.md` C35 item 4, a
/// supervisor's call recorded for the maintainer to confirm).
#[dialog_common::test]
fn a_select_or_deduce_equating_a_list_to_a_variable_it_holds_is_refused() -> Result<()> {
    let binding = "(?h = [1 ?t])";
    let forms: [fn(&str) -> String; 3] = [
        |premises| {
            format!("(query (deduce (my:row :my/row* [?p ?t])) (?p :app/title ?t) {premises})")
        },
        |premises| format!("(rule (deduce (?p :app/cached ?h)) (?p :app/title ?t) {premises})"),
        |premises| {
            format!(
                "(deduce {{:when #{{(?p :app/title ?t) {premises}}} \
                 :assert #{{(?p :app/cached ?h)}}}})"
            )
        },
    ];
    for form in forms {
        for (chain, tying) in [
            ("(?h = ?t)", "(?h = ?t)"),
            ("(?t = ?u) (?u = ?h)", "(?t = ?u)"),
        ] {
            let document = form(&format!("{binding} {chain}"));
            let refusals = refusals(&document)?;
            assert!(
                matches!(refusals.as_slice(), [Error::BoundTwice(variable, first, second)]
                    if variable == "h" && first == binding && second == tying),
                "{document}: {refusals:?}"
            );
        }
    }
    Ok(())
}

/// A list equated to a variable is the same binding written either way
/// round: `([:h1 ?t] = ?h)` beside `(?h = ?t)` is refused as the list
/// holding itself, `Error::BoundTwice`, and is no ranked sentinel; alone
/// in a select it answers what `(?h = [:h1 ?t])` does.
#[dialog_common::test]
async fn a_list_written_left_of_an_equality_binds_as_one_written_right() -> Result<()> {
    for head in [
        "(rule (deduce (?p :app/page {:html ?h}))",
        "(view/html (?p :app/page ?h)",
        "(query (deduce (my:row :my/row* {:p ?p :h ?h}))",
    ] {
        let document = format!("{head} (?p :app/title ?t) ([:h1 ?t] = ?h) (?h = ?t))");
        let refusals = refusals(&document)?;
        assert!(
            matches!(refusals.as_slice(), [Error::BoundTwice(variable, first, second)]
                if variable == "h" && first == "([:h1 ?t] = ?h)" && second == "(?h = ?t)"),
            "{document}: {refusals:?}"
        );
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(PAGES).await?;
    let (left, _) = notebook
        .submit("(query (deduce (my:row :my/row* {:t ?t})) (app:sec :app/title ?t) ([:h1 ?t] = ?h) (app:sec :app/cached ?h))")
        .await?;
    let (right, _) = notebook
        .submit("(query (deduce (my:row :my/row* {:t ?t})) (app:sec :app/title ?t) (?h = [:h1 ?t]) (app:sec :app/cached ?h))")
        .await?;
    assert_eq!(left, right);
    assert_eq!(right.len(), 1, "{right:?}");
    Ok(())
}

/// A list bound to a variable that a second list holds, which is bound
/// to a variable the first holds, `(?h = [:h1 ?x]) (?x = [:b ?h])`, is a
/// list holding itself through the other: refused at check,
/// `Error::Circular`, naming the variable and both bindings, in a
/// concept, a view and a select, and nothing is kept. It was refused as
/// a value a subject has several of.
#[dialog_common::test]
fn a_list_holding_itself_through_another_list_is_refused() -> Result<()> {
    for head in [
        "(rule (deduce (?p :app/page {:html ?h}))",
        "(view/html (?p :app/page ?h)",
        "(query (deduce (my:row :my/row* {:p ?p :h ?h}))",
    ] {
        let document = format!("{head} (?p :app/title ?t) (?h = [:h1 ?x]) (?x = [:b ?h]))");
        let refusals = refusals(&document)?;
        assert!(
            matches!(refusals.as_slice(), [Error::Circular(variable, through)]
                if variable == "h" && through == &["(?h = [:h1 ?x])", "(?x = [:b ?h])"]),
            "{document}: {refusals:?}"
        );
    }
    Ok(())
}

/// An `induce` that asserts or retracts, or an effect, whose premises
/// equate a list to a variable it holds is refused as a `deduce` is,
/// `Error::BoundTwice`, and nothing is kept: accepted, it wrote nothing.
#[dialog_common::test]
async fn an_induce_or_effect_equating_a_list_to_what_it_holds_is_refused() -> Result<()> {
    let premises = "(?p :app/title ?t) (?h = [1 ?t]) (?h = ?t)";
    for document in [
        format!("(induce {{:when #{{{premises}}} :assert #{{(?p :app/cached ?h)}}}})"),
        format!("(induce {{:when #{{{premises}}} :retract #{{(?p :app/cached ?h)}}}})"),
        "(rule (?p :app/title ?t) @name :app/cache (?h = [1 ?t]) (?h = ?t)
           (assert (?p :app/cached ?h)))"
            .to_string(),
    ] {
        let refusals = refusals(&document)?;
        assert!(
            matches!(refusals.as_slice(), [Error::BoundTwice(variable, first, second)]
                if variable == "h" && first == "(?h = [1 ?t])" && second == "(?h = ?t)"),
            "{document}: {refusals:?}"
        );
        let mut notebook = Notebook::open().await?;
        notebook.submit(PAGES).await?;
        let submitted = notebook.submit(&document).await;
        assert!(
            matches!(
                submitted
                    .as_ref()
                    .map_err(|error| error.downcast_ref::<Error>()),
                Err(Some(Error::BoundTwice(..)))
            ),
            "{document}: {submitted:?}"
        );
        let (rows, _) = notebook.submit("(?p :app/cached ?h)").await?;
        let mut rows: Vec<&str> = rows.iter().map(String::as_str).collect();
        rows.sort();
        assert_eq!(
            rows,
            [
                r#"(app:main :app/cached "other")"#,
                r#"(app:sec :app/cached [:h1 "Second"])"#
            ],
            "{document}"
        );
    }
    Ok(())
}

/// A variable bound to a value that would hold itself, or to two values,
/// is refused at check wherever the premises are written, with an error
/// that names the conflict, and nothing is kept: a record holding the
/// variable it is tied to, `(?h = {:a ?t}) (?h = ?t)`, is bound twice; a
/// list holding the variable it is bound to, `(?h = [:a ?h])`, is
/// circular, as it was refused only as a variable nothing determines;
/// two lists that are no one value, `(?h = [:h1 ?t]) (?h = [:h2 ?t])`,
/// and a list and a constant, `([:h1 ?t] = ?h) (?h = 5)`, are the
/// variable bound twice. Each of these was accepted and answered nothing.
#[dialog_common::test]
fn a_variable_bound_to_itself_or_to_two_values_is_refused() -> Result<()> {
    for (head, close) in [
        ("(rule (deduce (?p :app/page {:html ?h}))", ")"),
        ("(view/html (?p :app/page ?h)", ")"),
        ("(query (deduce (my:row :my/row* [?p ?h]))", ")"),
        ("(rule (deduce (?p :app/cached ?h))", ")"),
        ("(induce {:assert #{(?p :app/cached ?h)} :when #{", "}})"),
        (
            "(rule (?p :app/title ?t) @name :app/cache",
            " (assert (?p :app/cached ?h)))",
        ),
    ] {
        for (premises, expected) in [
            (
                "(?h = {:a ?t}) (?h = ?t)",
                Error::BoundTwice("h".into(), "(?h = {:a ?t})".into(), "(?h = ?t)".into()),
            ),
            (
                "(?h = [:a ?h])",
                Error::Circular("h".into(), vec!["(?h = [:a ?h])".into()]),
            ),
            (
                "(?h = [:h1 ?t]) (?h = [:h2 ?t])",
                Error::BoundTwice(
                    "h".into(),
                    "(?h = [:h1 ?t])".into(),
                    "(?h = [:h2 ?t])".into(),
                ),
            ),
            (
                "([:h1 ?t] = ?h) (?h = 5)",
                Error::BoundTwice("h".into(), "([:h1 ?t] = ?h)".into(), "(?h = 5)".into()),
            ),
        ] {
            let document = format!("{head} (?p :app/title ?t) {premises}{close}");
            let refusals = refusals(&document)?;
            assert_eq!(refusals, [expected], "{document}");
        }
    }
    // Lists that may be one value are no conflict.
    for premises in [
        "(?h = [:h1 ?t]) (?h = [:h1 ?u])",
        "(?h = {:a ?t}) (?h = {:a ?u})",
        "(?h = [:a ?t]) (?g = [:b ?t])",
    ] {
        let document =
            format!("(query (deduce (my:row :my/row* [?p ?t])) (?p :app/title ?t) {premises})");
        let refusals = refusals(&document)?;
        assert!(
            !refusals
                .iter()
                .any(|error| matches!(error, Error::BoundTwice(..) | Error::Circular(..))),
            "{document}: {refusals:?}"
        );
    }
    Ok(())
}

/// A read of a concept is not refused for what one of its clauses binds
/// (#1046): facts, other clauses and a peer's rules answer the relation
/// too. A read a clause would hold a list in itself for, `(?p :x/pair {:a
/// ?h :b ?h})` of a clause binding `(?a = [:w ?b])`, is accepted in the
/// document that defines the clause and in a later one, in a select, a
/// deduction and a view, and answers what the other clause holds.
#[dialog_common::test]
async fn a_read_of_a_concept_is_not_refused_for_what_a_clause_binds() -> Result<()> {
    let claims = "(concept :x/pair :the demo.x/pair :as {:a any :b any})
(concept :x/seen :the demo.x/seen :as any)";
    let holding =
        "(rule (deduce (?p :x/pair* {:a ?a :b ?b})) (?p :app/title ?t) (?a = [:w ?b]) (?b = ?t))";
    let agreeing =
        "(rule (deduce (?p :x/pair* {:a ?a :b ?b})) (?p :app/title ?t) (?a = ?t) (?b = ?t))";
    let read = "(?p :x/pair* {:a ?h :b ?h})";
    let document = format!("{claims}\n{holding}\n{read}");
    let refused = refusals(&document)?;
    assert!(refused.is_empty(), "{document}: {refused:?}");

    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(PAGES).await?;
    let (rows, _) = notebook.submit(&document).await?;
    assert!(rows.is_empty(), "the clause alone holds none: {rows:?}");
    notebook.submit(agreeing).await?;
    let (rows, _) = notebook.submit(read).await?;
    assert_eq!(rows.len(), 2, "a page by the other clause: {rows:?}");
    for definition in [
        "(rule (deduce (?p :x/seen* ?h)) (?p :x/pair* {:a ?h :b ?h}))",
        "(view/html (?p :app/page [:ul ... (distinct [:li ?h])]) (?p :app/title _) (?p :x/pair* {:a ?h :b ?h}))",
    ] {
        let (_, said) = notebook.submit(definition).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{definition}: {said:?}"
        );
    }
    let (rows, _) = notebook.submit("(?p :x/seen* ?h)").await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    let (rows, _) = notebook.submit("(?p :app/page {:html ?h})").await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    Ok(())
}

/// A read's verdict and answer do not depend on whether the analyzer
/// saw the concept defined (#1046): the session that defined it and one
/// opened afresh over the branch, whose analyzer declares the claims
/// alone, both accept the read and answer it alike. The warm one was
/// refused, `Error::Circular`.
#[dialog_common::test]
async fn a_read_of_a_concept_is_answered_warm_as_cold() -> Result<()> {
    let claim = "(concept :x/pair :the demo.x/pair :as {:a any :b any})";
    let read = "(?p :x/pair* {:a ?h :b ?h})";
    let mut warm = Notebook::open_with(dialog_html::policies()).await?;
    warm.submit(PAGES).await?;
    warm.submit(claim).await?;
    for clause in ["(?a = [:w ?b]) (?b = ?t)", "(?a = ?t) (?b = ?t)"] {
        warm.submit(&format!(
            "(rule (deduce (?p :x/pair* {{:a ?a :b ?b}})) (?p :app/title ?t) {clause})"
        ))
        .await?;
    }
    let mut cold = Notebook::on(warm.operator.clone(), warm.branch.clone())?;
    let (mut warmly, _) = warm.submit(read).await?;
    let (mut coldly, _) = cold.submit(&format!("{claim}\n{read}")).await?;
    warmly.sort();
    coldly.sort();
    assert_eq!(warmly.len(), 2, "{warmly:?}");
    assert_eq!(warmly, coldly);
    Ok(())
}

/// Two lists or records bound to one variable that differ only by how a
/// number in them is written, `1` and `1.0`, `-2` and `-2.0`, are one
/// value (one number band) and no conflict, however deep the number is:
/// checked as the same value written twice, and a select of lists so
/// written answers what one written twice answers. Lists whose numbers
/// differ, `1` and `2`, `1` and `1.5`, `-1` and `1`, or a number and
/// text, are bound twice, `Error::BoundTwice`, as before.
#[dialog_common::test]
async fn lists_differing_only_by_how_a_number_is_written_are_one_value() -> Result<()> {
    let select = |first: &str, second: &str| {
        format!(
            "(query (deduce (my:row :my/row* [?p ?t])) (?p :app/title ?t) (?h = {first}) (?h = {second}))"
        )
    };
    for (first, second) in [
        ("[:a 1]", "[:a 1.0]"),
        ("{:a 1}", "{:a 1.0}"),
        ("[:a -2]", "[:a -2.0]"),
        ("[[:a 3]]", "[[:a 3.0]]"),
        ("[:a 0]", "[:a -0.0]"),
    ] {
        let document = select(first, second);
        let refused = refusals(&document)?;
        assert!(
            !refused
                .iter()
                .any(|error| matches!(error, Error::BoundTwice(..) | Error::Circular(..))),
            "{document}: {refused:?}"
        );
        assert_eq!(refused, refusals(&select(first, first))?, "{document}");
    }
    for (first, second) in [("[:a 1]", "[:a 1.0]"), ("[[:a 3]]", "[[:a 3.0]]")] {
        let both = subjects("", &select(first, second)).await?;
        assert_eq!(both, subjects("", &select(first, first)).await?, "{first}");
        assert_eq!(both, ["app:main", "app:sec"], "{first} {second}");
    }
    for (first, second) in [
        ("[:a 1]", "[:a 2]"),
        ("[:a 1]", "[:a 1.5]"),
        ("[:a -1]", "[:a 1]"),
        ("{:a 1}", "{:a 2.0}"),
        ("[:a 1]", "[:a \"1\"]"),
    ] {
        let document = select(first, second);
        let refused = refusals(&document)?;
        assert!(
            matches!(refused.as_slice(), [Error::BoundTwice(variable, ..)] if variable == "h"),
            "{document}: {refused:?}"
        );
    }
    Ok(())
}
