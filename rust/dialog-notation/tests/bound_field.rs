//! A concept's head field bound by an `=` among its premises to a list
//! written out, `(concept (?p :app/page {:html ?h}) … (?h = [:h1 ?t]))`,
//! holds the list in its head, and the list is put wherever else the
//! variable is written (`prelude.clj`, `:bound`; `syntax/bound`). Nothing
//! of it knows a display: any field is put so, and the concept answers
//! what the same premises answer with the `=` kept.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Two pages: app:main's cached value differs from the markup its title
/// makes, app:sec's is that markup.
const PAGES: &str = r#"
(claim (:app/title text) :demo.app/title)
(claim (:app/cached any) :demo.app/cached)
(claim (:app/page {:html any}) :demo.app/page)
(claim (:app/both {:html any :more any}) :demo.app/both)
(claim (:app/screen {:tui any}) :demo.app/screen)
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
        "(select (?p :app/title ?t) (?h = [:h1 ?t]) (?p :app/cached ?h))",
    )
    .await?;
    assert_eq!(kept, ["app:sec"]);
    for definition in [
        "(concept (?p :app/page {:html ?h}) (?p :app/title ?t) (?h = [:h1 ?t]) (?p :app/cached ?h))",
        "(concept (?p :app/page {:html ?h}) (?p :app/title ?t) (?h = [:h1 ?t]) (?h = ?g) (?p :app/cached ?g))",
        "(concept (?p :app/page {:html ?h}) (?p :app/title ?t) (?h = [:h1 ?t]) (?g = ?h) (?p :app/cached ?g))",
        "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:h1 ?t]) (?p :app/cached ?h))",
    ] {
        let answered = subjects(definition, "(select (?p :app/page ?page))").await?;
        assert_eq!(answered, kept, "{definition}");
    }
    Ok(())
}

/// Under `unless` the list is put too: the page answered is the one whose
/// cached value is not its markup.
#[dialog_common::test]
async fn an_unless_reading_a_bound_field_reads_the_list() -> Result<()> {
    let answered = subjects(
        "(concept (?p :app/page {:html ?h}) (?p :app/title ?t) (?h = [:h1 ?t])
           (unless (?p :app/cached ?h)))",
        "(select (?p :app/page ?page))",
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
        "(concept (?p :demo.app/screen {:tui ?h}) (?p :demo.app/title ?t) (?h = [:h1 ?t]))",
    )?
    .remove(0);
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
        "(concept (?p :app/screen {:tui ?h}) (?p :app/title ?t) (?h = [:h1 ?t]) (?p :app/cached ?h))",
        "(select (?p :app/screen ?screen))",
    )
    .await?;
    assert_eq!(answered, ["app:sec"]);

    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            "{PAGES}\n(concept (?p :app/both {{:html ?h :more {{:x ?h}}}}) (?p :app/title ?t) \
             (?h = [:h1 ?t]))"
        ))
        .await?;
    let (rows, _) = notebook
        .submit("(select (app:main :app/both ?both))")
        .await?;
    assert_eq!(
        rows,
        [r#"(demo.app app:main both: {:html [:h1 "Home"] :more {:x [:h1 "Home"]}})"#]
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
            &mut Analyzer::new()?,
            &format!(
                "{PAGES}\n(concept (?p :app/page {{:html ?h}}) (?p :app/title ?t) (?h = [:h1 \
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
        &mut Analyzer::new()?.with_policies(dialog_html::policies()),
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
/// #{[:li ?t]}]`, read by a premise where the list cannot stand, is
/// refused as any other list is, `Error::Unsubstituted`, in a concept
/// and in the view a display macro expands to, and never as a head the
/// engine does not take (`track-concept.md` C35 item 5).
#[dialog_common::test]
fn a_bound_spread_read_where_the_list_cannot_stand_is_refused() -> Result<()> {
    let binding = "(?h = [:ul ... #{[:li ?t]}])";
    for head in [
        "(concept (?p :app/page {:html ?h})",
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
        "(concept (?p :app/page {:html ?h})",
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
