//! A display is a macro of its own: a second display, registered beside
//! `view/html` through the interface a host crate has
//! ([`dialog_notation::phase::Macro`], [`Analyzer::with_macro`]), checks
//! its own vocabulary at check time and expands to a `concept`, and
//! nothing of `view/html` changes for it (`design/notation-integration.md`,
//! the notation section, "a display macro checks its markup and expands
//! to a concept").

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::phase::{Macro, Refusal};
use dialog_notation::{Analyzer, Error, Parameters, Segment, Syntax, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A display of lines, the least a display may be: a view of it writes
/// its markup in its head, `(view/lines (?t :app/line {:lines [:line
/// ?title]}) premise…)`, one `[:line text]`, which holds its text and no
/// attribute, and is the text it holds. Its head is one value a subject.
#[derive(Debug)]
struct Lines;

/// The name `part` writes, a keyword or a word.
fn label(part: &Syntax) -> Option<&str> {
    match part {
        Syntax::Reference(name) => Some(name),
        other => other.as_label(),
    }
}

impl Macro for Lines {
    fn word(&self) -> &str {
        "view/lines"
    }

    fn expand(&self, form: &Syntax) -> Result<Syntax, Refusal> {
        let refused = |at: Vec<Segment>, why: String| Err((at, Error::Refused(why)));
        let Some(operand) = form.operand() else {
            return refused(Vec::new(), format!("{form} is no view of lines"));
        };
        let Some(Syntax::Application(subject, head)) = operand.items.first() else {
            return refused(vec![Segment::Item(0)], format!("{form} has no head"));
        };
        let [relation, Syntax::Map(entries)] = head.items.as_slice() else {
            return refused(
                vec![Segment::Item(0)],
                format!("{form}: a head of a record"),
            );
        };
        if relation.to_string().ends_with('*') {
            return Err((
                vec![Segment::Item(0)],
                Error::StarredView(relation.to_string()),
            ));
        }
        let mut value = Vec::new();
        for (key, entry) in entries {
            if label(key) != Some("lines") {
                value.push((key.clone(), entry.clone()));
                continue;
            }
            let text = match entry {
                Syntax::Tuple(items) if items.first().and_then(label) == Some("line") => {
                    match &items[1..] {
                        [text @ (Syntax::Variable(_) | Syntax::Constant(_))] => text.clone(),
                        [Syntax::Map(_), ..] => {
                            return refused(
                                vec![Segment::Item(0)],
                                format!(
                                    "{entry}: a line holds its text and no attribute, `[:line \
                                     ?title]`"
                                ),
                            );
                        }
                        _ => return refused(vec![Segment::Item(0)], format!("{entry}: one text")),
                    }
                }
                other => {
                    return refused(
                        vec![Segment::Item(0)],
                        format!(
                            "{other} is no markup of lines: a view of lines is `[:line ?text]`"
                        ),
                    );
                }
            };
            value.push((key.clone(), text));
        }
        let mut items = vec![Syntax::Application(
            subject.clone(),
            Parameters {
                items: vec![relation.clone(), Syntax::Map(value)],
                terms: Default::default(),
            },
        )];
        items.extend(operand.items[1..].iter().cloned());
        Ok(Syntax::Application(
            Box::new(Syntax::Reference("concept".into())),
            Parameters {
                items,
                terms: operand.terms.clone(),
            },
        ))
    }
}

/// The analyzer of a page that also draws lines.
fn analyzer() -> Result<Analyzer> {
    Ok(Analyzer::new()?
        .with_policies(dialog_html::policies())
        .with_macro(Lines))
}

const DOCUMENT: &str = r#"
(claim (:app/title text) :demo.app/title)
(claim (:app/line {:lines text}) :demo.app/line)
(claim (:app/page {:html any}) :demo.app/page)
(assert (app:main :app/title "Home"))
(view/lines (?p :app/line {:lines [:line ?t]}) (?p :app/title ?t))
(view/html (?p :app/page {:html [:h1 ?t]}) (?p :app/title ?t))"#;

/// A second display's view checks, expands to a concept, and answers
/// as one; a `view/html` in the same document is the page it was.
#[dialog_common::test]
async fn a_second_display_macro_expands_to_a_concept_beside_view_html() -> Result<()> {
    let mut notebook = Notebook::open_analyzed(analyzer()?).await?;
    let (_, diagnostics) = notebook.submit(DOCUMENT).await?;
    assert!(
        diagnostics.iter().all(|said| said.refusal.is_none()),
        "{diagnostics:?}"
    );
    let (lines, _) = notebook
        .submit("(select (app:main :app/line ?line))")
        .await?;
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains(r#"{:lines "Home"}"#), "{lines:?}");
    let (page, _) = notebook
        .submit("(select (app:main :app/page ?page))")
        .await?;
    assert_eq!(page.len(), 1, "{page:?}");
    assert!(page[0].contains(r#"[:h1 "Home"]"#), "{page:?}");
    Ok(())
}

/// What the second display does not hold is refused by its macro at
/// check, where the author can act, and nothing of the document is
/// kept; `view/html` holds the same attribute.
#[dialog_common::test]
async fn a_second_display_macro_refuses_what_its_display_does_not_hold() -> Result<()> {
    let refused = |text: &str| -> Result<(Option<Error>, usize)> {
        let checked = check(&mut analyzer()?, text);
        let refusal = checked
            .refusals()
            .find_map(|diagnostic| diagnostic.refusal.clone());
        Ok((refusal, checked.steps().len()))
    };
    let claims = r#"(claim (:app/title text) :demo.app/title)
        (claim (:app/line {:lines text}) :demo.app/line)
        (claim (:app/lines* {:lines text}) :demo.app/lines)"#;
    let (refusal, steps) = refused(&format!(
        r#"{claims} (view/lines (?p :app/line {{:lines [:line {{:class "big"}} ?t]}}) (?p :app/title ?t))"#
    ))?;
    assert!(
        matches!(&refusal, Some(Error::Refused(why)) if why.contains("no attribute")),
        "{refusal:?}"
    );
    assert_eq!(steps, 0, "nothing of a refused document is kept");
    let (refusal, steps) = refused(&format!(
        r#"{claims} (view/lines (?p :app/lines* {{:lines [:line ?t]}}) (?p :app/title ?t))"#
    ))?;
    assert!(
        matches!(&refusal, Some(Error::StarredView(relation)) if relation.contains("app/lines*")),
        "{refusal:?}"
    );
    assert_eq!(steps, 0);
    // The attribute the lines refuse is one a page holds.
    let (refusal, _) = refused(
        r#"(claim (:app/title text) :demo.app/title)
           (claim (:app/page {:html any}) :demo.app/page)
           (view/html (?p :app/page {:html [:h1 {:class "big"} ?t]}) (?p :app/title ?t))"#,
    )?;
    assert!(refusal.is_none(), "{refusal:?}");
    Ok(())
}

/// A document may write no rule about syntax for a display macro's word:
/// the macro would be tried first, and the rule would never apply.
#[dialog_common::test]
fn a_document_writes_no_rule_for_a_display_macros_word() -> Result<()> {
    let checked = check(
        &mut analyzer()?,
        r#"(deduce {:when #{(expand (view/lines ?x))} :assert #{(syntax (frob ?x))} :name :lines})"#,
    );
    let refusal = checked
        .refusals()
        .find_map(|diagnostic| diagnostic.refusal.clone());
    assert!(
        matches!(&refusal, Some(Error::Refused(why)) if why.contains("`view/lines`")),
        "{refusal:?}"
    );
    Ok(())
}

/// A view is a concept once its display macro has expanded it: written
/// in full, its relation is declared a claim of one value a subject, as
/// any unstarred concept's is, and the steps after the macro's are the
/// concept's.
#[dialog_common::test]
fn a_view_expands_to_a_concept_whose_claim_is_one_value_a_subject() -> Result<()> {
    let view = dialog_notation::parse(
        "(view/html (?p :demo.app/page {:html [:h1 ?t]}) (?p :demo.app/title ?t))",
    )?
    .remove(0);
    let steps: Vec<String> = dialog_notation::phase::steps(&view)
        .map_err(|(_, error)| error)?
        .into_iter()
        .map(|step| step.rule)
        .collect();
    assert_eq!(steps, ["view/html", "concept"]);
    let declared = dialog_notation::phase::Rules::prelude()
        .declared(&view)
        .map_err(|(_, error)| error)?
        .map(|claim| claim.to_string());
    assert!(
        declared
            .as_deref()
            .is_some_and(|claim| claim.contains(":cardinality :one")),
        "{declared:?}"
    );
    Ok(())
}

/// A concept holds markup as a view does, written in its head: its
/// select answers the markup, as the view's does.
#[dialog_common::test]
async fn a_concept_holds_markup_in_its_head_as_a_view_does() -> Result<()> {
    let mut notebook = Notebook::open_analyzed(analyzer()?).await?;
    notebook
        .submit(
            r#"(claim (:app/title text) :demo.app/title)
               (claim (:app/page {:html any}) :demo.app/page)
               (assert (app:main :app/title "Home"))
               (concept (?p :app/page {:html [:h1 ?t]}) (?p :app/title ?t))"#,
        )
        .await?;
    let (page, _) = notebook
        .submit("(select (app:main :app/page ?page))")
        .await?;
    assert_eq!(page.len(), 1, "{page:?}");
    assert!(page[0].contains(r#"[:h1 "Home"]"#), "{page:?}");
    Ok(())
}

/// A handler is checked by the display whose markup holds it: one in a
/// concept, which no display macro checked, is refused at check,
/// `Error::Handler`, naming the display macro to write, and nothing of
/// the document is kept.
#[dialog_common::test]
fn a_handler_in_a_concept_no_display_checked_is_refused() -> Result<()> {
    let checked = check(
        &mut analyzer()?,
        r#"(command (:app/open! {:page entity}) :demo.app/open)
           (claim (:app/title text) :demo.app/title)
           (claim (:app/page {:html any}) :demo.app/page)
           (concept (?p :app/page {:html [:h1 {:onclick (:app/open! {:page ?p})} ?t]})
             (?p :app/title ?t))"#,
    );
    let refusal = checked
        .refusals()
        .find_map(|diagnostic| diagnostic.refusal.clone());
    assert!(
        matches!(&refusal, Some(Error::Handler(handler, why))
            if handler.contains(":onclick") && why.contains("view")),
        "{refusal:?}"
    );
    assert_eq!(checked.steps().len(), 0);
    Ok(())
}

/// `view` is no word of the notation: a view is written by its display
/// macro, `(view/html …)`, and `(view …)` fails as any form nothing
/// defines does, `(frobnicate …)`: the same variant, and a message that
/// differs only by the word written. Nothing of the document is kept.
#[dialog_common::test]
fn a_plain_view_fails_as_any_undefined_form_does() -> Result<()> {
    let refused = |word: &str| -> Result<(Vec<Error>, usize)> {
        let checked = check(
            &mut analyzer()?,
            &format!(
                "(claim (:app/title text) :demo.app/title)
                 (claim (:app/page {{:html any}}) :demo.app/page)
                 ({word} (?p :app/page {{:html [:h1 ?t]}}) (?p :app/title ?t))"
            ),
        );
        let refusals = checked
            .refusals()
            .filter_map(|diagnostic| diagnostic.refusal.clone())
            .collect();
        Ok((refusals, checked.steps().len()))
    };
    let (view, kept) = refused("view")?;
    let (frobnicate, _) = refused("frobnicate")?;
    let ([view], [frobnicate]) = (view.as_slice(), frobnicate.as_slice()) else {
        panic!("one refusal each: {view:?} {frobnicate:?}");
    };
    assert_eq!(
        std::mem::discriminant(view),
        std::mem::discriminant(frobnicate),
        "{view:?} against {frobnicate:?}"
    );
    assert_eq!(
        view.to_string().replace("view", "frobnicate"),
        frobnicate.to_string()
    );
    assert_eq!(kept, 0);
    Ok(())
}
