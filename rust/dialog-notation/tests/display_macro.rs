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
use dialog_notation::compiler::check;
use dialog_notation::phase::{Macro, Refusal};
use dialog_notation::{Analyzer, Error, Parameters, Segment, Step, Syntax};

#[path = "support/driven.rs"]
mod driven;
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
        let drawn = Syntax::Application(
            subject.clone(),
            Parameters {
                items: vec![relation.clone(), Syntax::Map(value)],
                terms: Default::default(),
            },
        );
        let mut items = vec![Syntax::Application(
            Box::new(Syntax::Reference("deduce".into())),
            Parameters {
                items: vec![drawn],
                terms: Default::default(),
            },
        )];
        items.extend(operand.items[1..].iter().cloned());
        Ok(Syntax::Application(
            Box::new(Syntax::Reference("rule".into())),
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
        .with_macro(Lines)?)
}

const DOCUMENT: &str = r#"
(concept :app/title :the demo.app/title :as text)
(concept :app/line :the demo.app/line :as {:lines text})
(concept :app/page :the demo.app/page :as {:html any})
(assert (app:main :app/title "Home"))
(view/lines (?p :app/line {:lines [:line ?t]}) (?p :app/title ?t))
(view/html (?p :app/page [:h1 ?t]) (?p :app/title ?t))"#;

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
        let checked = check(&analyzer()?, text);
        let refusal = checked
            .refusals()
            .find_map(|diagnostic| diagnostic.refusal.clone());
        Ok((refusal, checked.steps().len()))
    };
    let claims = r#"(concept :app/title :the demo.app/title :as text)
        (concept :app/line :the demo.app/line :as {:lines text})
        (concept :app/lines :the demo.app/lines :as {:lines text})"#;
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
        r#"(concept :app/title :the demo.app/title :as text)
           (concept :app/page :the demo.app/page :as {:html any})
           (view/html (?p :app/page [:h1 {:class "big"} ?t]) (?p :app/title ?t))"#,
    )?;
    assert!(refusal.is_none(), "{refusal:?}");
    Ok(())
}

/// A document may write no rule about syntax for a display macro's word,
/// a host's, which its macro expands, or `view/html`, which every host's
/// does. It is refused at check, and nothing of the document is kept.
#[dialog_common::test]
async fn a_document_writes_no_rule_for_a_display_macros_word() -> Result<()> {
    for word in ["view/lines", "view/html"] {
        let checked = driven::check(
            &analyzer()?,
            &format!(
                r#"(deduce {{:when #{{(?f :syntax-form `({word} ?x))}} :assert #{{(?f :syntax-expansion* `(app/frob ?x))}}}} @name :lines)"#
            ),
        )
        .await?;
        let refusal = checked
            .refusals()
            .find_map(|diagnostic| diagnostic.refusal.clone());
        assert!(
            match &refusal {
                Some(Error::Builtin(taken, _)) => word == "view/lines" && taken == word,
                Some(Error::Refused(why)) =>
                    word == "view/html"
                        && why.contains("the operator `view/html`, which is Dialog-DB's own"),
                _ => false,
            },
            "{word}: {refusal:?}"
        );
        assert_eq!(checked.steps().len(), 0);
    }
    Ok(())
}

/// A view is a concept once its display macro has expanded it: written
/// in full, its relation is the attribute itself, of one value a subject,
/// as any unstarred concept's is, and the steps after the macro's are the
/// concept's.
#[dialog_common::test]
fn a_view_expands_to_a_concept_whose_claim_is_one_value_a_subject() -> Result<()> {
    let view =
        dialog_notation::parse("(view/html (?p :demo.app/page [:h1 ?t]) (?p :demo.app/title ?t))")?
            .remove(0);
    let steps: Vec<String> = dialog_notation::phase::steps(&view)
        .map_err(|(_, error)| error)?
        .into_iter()
        .map(|step| step.rule)
        .collect();
    assert_eq!(steps, ["view/html", "deduce"]);
    let mut relations = dialog_notation::phase::Relations::new();
    let read = "(concept :app/title :the demo.app/title :as text)
        (view/html (?p :demo.app/page [:h1 ?t]) (?p :app/title ?t))";
    let refused =
        dialog_notation::phase::declare(&dialog_notation::phase::read(read)?, &mut relations);
    assert!(refused.is_empty(), "{refused:?}");
    let claims = relations.claims("demo.app/page");
    assert!(
        matches!(claims, [claim] if claim.the == "demo.app/page"
            && claim.cardinality == dialog_notation::phase::claim::Cardinality::One),
        "{claims:?}"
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
            r#"(concept :app/title :the demo.app/title :as text)
               (concept :app/page :the demo.app/page :as {:html any})
               (assert (app:main :app/title "Home"))
               (rule (deduce (?p :app/page {:html [:h1 ?t]})) (?p :app/title ?t))"#,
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
        &analyzer()?,
        r#"(concept :app/open :the demo.app/open :as {:page entity})
           (concept :app/title :the demo.app/title :as text)
           (concept :app/page :the demo.app/page :as {:html any})
           (rule (deduce (?p :app/page {:html [:h1 {:onclick (:app/open! {:page ?p})} ?t]}))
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
            &analyzer()?,
            &format!(
                "(concept :app/title :the demo.app/title :as text)
                 (concept :app/page :the demo.app/page :as {{:html any}})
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

/// The claims of a page whose button opens it, and of a second page.
const PAGES: &str = r#"
(concept :app/title :the demo.app/title :as text)
(concept :app/page :the demo.app/page :as {:html any})
(concept :app/aside :the demo.app/aside :as {:html any})
(concept :app/open :the demo.app/open :as {:page entity})"#;

/// A document's rule about syntax that writes a view of the markup it
/// is given: `(app/page ?p ?t MARKUP)`.
const PAGE_RULE: &str = r#"(deduce {:when   #{(?f :syntax-form `(app/page ?p ?t ?m))}
         :assert #{(?f :syntax-expansion* `(view/html (?p :app/page ?m) (?p :app/title ?t)))}} @name :page)"#;

/// A view of a host's own that a rule about syntax writes is a definition, and
/// has what is said of the form, beside a write and beside a concept. No rule
/// is looked for that would expand its word: the check asked for one without
/// end.
#[dialog_common::test]
async fn it_says_of_a_view_a_rule_wrote_what_is_said_of_the_form() -> Result<()> {
    let claims = "(concept :app/title :the demo.app/title :as text)
        (concept :app/line :the demo.app/line :as {:lines text})
        (concept :app/copy :the demo.app/copy :as text)";
    let view = "(view/lines (?p :app/line {:lines [:line ?t]}) (?p :app/title ?t))";
    for (beside, named) in [
        ("(assert (app:main :app/title \"Home\"))", 1),
        ("(rule (deduce (?q :app/copy* ?s)) (?q :app/title ?s))", 2),
    ] {
        let text = format!(
            "{claims} (deduce {{:when #{{(?f :syntax-form `(app/lined ?x))}}
               :assert #{{(?f :syntax-expansion* `{view}) (?f :syntax-expansion* `{beside})}}}})
             (app/lined 1 @name :app/lined)"
        );
        let checked = driven::check(&analyzer()?, &text).await?;
        assert!(
            checked.refusals().next().is_none(),
            "{:?}",
            checked.diagnostics()
        );
        let of: std::collections::BTreeSet<_> = (checked.steps().iter())
            .filter_map(|step| match step {
                Step::Relate(said) => Some(said.of.clone()),
                _ => None,
            })
            .collect();
        assert!(of.len() >= named, "{beside}: {of:?}");
    }
    Ok(())
}

/// A rule about syntax may write a view of a host's own, whether the text
/// defines the rule or the branch stores it, as one a peer wrote. No rule is
/// looked for that would expand the host's word: the check asked for one
/// without end.
#[dialog_common::test]
async fn it_ends_the_check_where_a_rule_writes_a_view_of_a_hosts_own() -> Result<()> {
    let claims = "(concept :app/title :the demo.app/title :as text)
        (concept :app/line :the demo.app/line :as {:lines text})";
    let view = "(view/lines (?p :app/line {:lines [:line ?t]}) (?p :app/title ?t))";
    let rule = format!(
        "(rule (deduce (?f :syntax-expansion* `{view})) (?f :syntax-form `(app/lined ?x)))"
    );
    let by_hand = check(&analyzer()?, &format!("{claims} {view}"));
    let expected: Vec<_> = by_hand.steps().iter().filter_map(deduced).collect();
    assert!(!expected.is_empty(), "{:?}", by_hand.diagnostics());

    let text = format!("{claims} {rule} (app/lined 1)");
    let checked = driven::check(&analyzer()?, &text).await?;
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let made: Vec<_> = checked.steps().iter().filter_map(deduced).collect();
    assert_eq!(made, expected);

    let mut notebook = Notebook::open_analyzed(analyzer()?).await?;
    notebook.submit(&format!("{claims} {rule}")).await?;
    let (_, diagnostics) = notebook
        .submit("(app/lined 1) (assert (app:main :app/title \"Home\"))")
        .await?;
    assert!(
        diagnostics.iter().all(|said| said.refusal.is_none()),
        "{diagnostics:?}"
    );
    let (lines, _) = notebook
        .submit("(select (app:main :app/line ?line))")
        .await?;
    assert_eq!(lines.len(), 1, "{lines:?}");
    Ok(())
}

/// The entity of the rule `step` installs.
fn deduced(step: &Step) -> Option<dialog_corpus::Entity> {
    match step {
        Step::Deduce(rule) => Some(rule.this()),
        _ => None,
    }
}

/// The refusals of `document` checked whole, after [`PAGES`], asserting
/// nothing of it is kept.
async fn refusals_of(document: &str) -> Result<Vec<(Error, Vec<Segment>)>> {
    let checked = driven::check(&analyzer()?, &format!("{PAGES}\n{document}")).await?;
    let refusals: Vec<(Error, Vec<Segment>)> = checked
        .refusals()
        .filter_map(|said| Some((said.refusal.clone()?, said.path.clone())))
        .collect();
    if !refusals.is_empty() {
        assert_eq!(checked.steps().len(), 0, "a refused document keeps nothing");
    }
    Ok(refusals)
}

/// What a refusal is expected to be.
type Expected = fn(&Error) -> bool;

/// A display macro's refusal is kept wherever the walk reaches the
/// macro: through a document's rule about syntax, and as one of the
/// several forms a rule about syntax concludes, nested or not. Each is the macro's own variant, `EventRead`,
/// `Inert`, `EventKey`, said at the handler as written, and never the
/// `Handler` of markup no display checked.
#[dialog_common::test]
async fn it_keeps_a_display_macros_refusal_wherever_the_macro_is_reached() -> Result<()> {
    let through_rule =
        |handler: &str| format!("{PAGE_RULE}\n(app/page app:main ?t [:h1 {{{handler}}} ?t])");
    let view = |handler: &str| {
        format!("(view/html (?p :app/page [:h1 {{{handler}}} ?t]) (?p :app/title ?t))")
    };
    // One of several forms a rule about syntax concludes (R10, which
    // replaced `(all form…)`), and the same reached through a rule whose
    // form is that rule's use: nested.
    const BOTH: &str = "(deduce {:when #{(?f :syntax-form `(app/both ?form))}
                                 :assert #{(?f :syntax-expansion* ?form)
                                           (?f :syntax-expansion* `(assert (app:main :app/title \"Home\")))}} @name :both)";
    let several = |form: &str| format!("{BOTH}\n(app/both {form})");
    let nested = |form: &str| {
        format!(
            "{BOTH}\n(deduce {{:when #{{(?f :syntax-form `(app/nest ?form))}} :assert #{{(?f :syntax-expansion* `(app/both ?form))}}}} @name :nest)\n(app/nest {form})"
        )
    };
    let cases: Vec<(String, Expected)> = vec![
        (
            through_rule(":onclick (:app/open! {:page .target.nope})"),
            |error| matches!(error, Error::EventRead(read, _) if read.contains(".target.nope")),
        ),
        (
            through_rule(":onclick {}"),
            |error| matches!(error, Error::Inert(handler) if handler.contains(":onclick {}")),
        ),
        (
            through_rule(":on-click (:app/open! {:page ?p})"),
            |error| matches!(error, Error::EventKey(key, instead) if key == ":on-click" && instead == ":onclick"),
        ),
        (
            several(&view(":on-click (:app/open! {:page ?p})")),
            |error| matches!(error, Error::EventKey(key, _) if key == ":on-click"),
        ),
        (
            nested(&view(":on-click (:app/open! {:page ?p})")),
            |error| matches!(error, Error::EventKey(key, _) if key == ":on-click"),
        ),
        (nested(&view(":onclick {}")), |error| {
            matches!(error, Error::Inert(_))
        }),
    ];
    for (document, expected) in cases {
        let refusals = refusals_of(&document).await?;
        let [(error, path)] = refusals.as_slice() else {
            panic!("{document}: one refusal: {refusals:?}");
        };
        assert!(expected(error), "{document}: {error:?}");
        // Said at the part written: the handler's markup, inside the
        // form after the claims, not the form as a whole.
        assert!(path.len() > 1, "{document}: {path:?}");
    }
    Ok(())
}

/// A rule about syntax that writes a view beside a concept, `:assert
/// #{(?f :syntax-expansion* `(view/html …)) (?f :syntax-expansion* `(assert …))}`, has every form checked: the view by its
/// macro, and a handler in the concept, which no display checked, is
/// refused as `Error::Handler`, and nothing of the document is kept.
#[dialog_common::test]
async fn it_refuses_a_handler_a_rule_writes_beside_a_view() -> Result<()> {
    let refusals = refusals_of(
        r#"(deduce {:when   #{(?f :syntax-form `(app/pages ?p ?t ?m))}
                     :assert #{(?f :syntax-expansion* `(view/html (?p :app/page [:h1 ?t]) (?p :app/title ?t)))
                               (?f :syntax-expansion* `(rule (deduce (?p :app/aside {:html ?m})) (?p :app/title ?t)))}} @name :pages)
           (app/pages ?p ?t [:h1 {:onclick (:app/open! {:page ?p})} ?t])"#,
    ).await?;
    assert!(
        matches!(refusals.as_slice(), [(Error::Handler(handler, why), _)]
            if handler.contains(":onclick") && why.contains("display macro")),
        "{refusals:?}"
    );
    // The same rule with no handler beside the view is accepted.
    let refusals = refusals_of(
        r#"(deduce {:when   #{(?f :syntax-form `(app/pages ?p ?t ?m))}
                     :assert #{(?f :syntax-expansion* `(view/html (?p :app/page [:h1 ?t]) (?p :app/title ?t)))
                               (?f :syntax-expansion* `(rule (deduce (?p :app/aside {:html ?m})) (?p :app/title ?t)))}} @name :pages)
           (app/pages ?p ?t [:h2 ?t])"#,
    ).await?;
    assert!(refusals.is_empty(), "{refusals:?}");
    Ok(())
}

/// A handler a view holds, written through a document's rule about
/// syntax, is checked by the macro and accepted: the page selects and
/// draws it, and fired it posts its command, which is accepted as data.
#[dialog_common::test]
async fn a_handler_a_rule_about_syntax_writes_into_a_view_draws_and_fires() -> Result<()> {
    let mut notebook = Notebook::open_analyzed(analyzer()?).await?;
    let (_, said) = notebook
        .submit(&format!(
            r#"{PAGES}
               {PAGE_RULE}
               (assert (app:main :app/title "Home"))
               (app/page app:main ?t [:h1 {{:onclick (:app/open! {{:page app:main}})}} ?t])"#
        ))
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let (rows, _) = notebook
        .submit("(select (app:main :app/page ?page))")
        .await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    let mut page = notebook
        .page(
            "(select (app:main :app/page {:html ?h}))",
            dialog_html::StringHost::default(),
        )
        .await?;
    notebook.frame(&mut page).await?;
    assert!(
        page.html.host().html().contains("<h1>Home</h1>"),
        "{}",
        page.html.host().html()
    );
    let sent = page
        .html
        .fired(&dialog_html::Fired {
            binding: 0,
            data: Vec::new(),
            command: None,
        })?
        .text()?;
    assert_eq!(sent, "(:app/open! {:page app:main})");
    let (_, said) = notebook.submit(&sent).await?;
    assert!(said.is_empty(), "{said:?}");
    Ok(())
}

/// A rule about syntax that declares a command and writes a view whose
/// handler posts it, `:assert #{(?f :syntax-expansion* `(concept …)) (?f :syntax-expansion* `(view/html
/// …))}`, is accepted: the
/// command the expansion declares is declared before the macro checks
/// the handler, and the page draws and fires it.
#[dialog_common::test]
async fn a_view_posts_a_command_the_same_expansion_declares() -> Result<()> {
    let mut notebook = Notebook::open_analyzed(analyzer()?).await?;
    let (_, said) = notebook
        .submit(
            r#"(concept :app/title :the demo.app/title :as text)
               (concept :app/page :the demo.app/page :as {:html any})
               (deduce {:when   #{(?f :syntax-form `(app/go-page ?p ?t ?m))}
                        :assert #{(?f :syntax-expansion* `(concept :app/go :the demo.app/go :as {:page entity}))
                                  (?f :syntax-expansion* `(view/html (?p :app/page ?m) (?p :app/title ?t)))}} @name :go-page)
               (assert (app:main :app/title "Home"))
               (app/go-page app:main ?t [:h1 {:onclick (:app/go! {:page app:main})} ?t])"#,
        )
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut page = notebook
        .page(
            "(select (app:main :app/page {:html ?h}))",
            dialog_html::StringHost::default(),
        )
        .await?;
    notebook.frame(&mut page).await?;
    assert!(page.html.host().html().contains("<h1>Home</h1>"));
    let sent = page
        .html
        .fired(&dialog_html::Fired {
            binding: 0,
            data: Vec::new(),
            command: None,
        })?
        .text()?;
    assert_eq!(sent, "(:app/go! {:page app:main})");
    let (_, said) = notebook.submit(&sent).await?;
    assert!(said.is_empty(), "{said:?}");
    // A command the expansion does not declare is still refused.
    let refusals = refusals_of(
        r#"(deduce {:when   #{(?f :syntax-form `(app/go-page ?p ?t ?m))}
                    :assert #{(?f :syntax-expansion* `(view/html (?p :app/page ?m) (?p :app/title ?t)))}} @name :go-page)
           (app/go-page app:main ?t [:h1 {:onclick (:app/gone! {:page app:main})} ?t])"#,
    ).await?;
    assert!(
        matches!(refusals.as_slice(), [(Error::Refused(why), _)]
            if why.contains("app/gone!") && why.contains("no concept in the channel")),
        "{refusals:?}"
    );
    Ok(())
}

/// A concept whose premise binds its head's markup, `(?h = [:h1 ?t])`,
/// is the concept a view of the same body expands to: both select the
/// same markup and both draw it.
#[dialog_common::test]
async fn a_concept_binding_its_markup_by_a_premise_draws_as_the_view_does() -> Result<()> {
    for definition in [
        "(rule (deduce (?p :app/page {:html ?h})) (?p :app/title ?t) (?h = [:h1 ?t]))",
        "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:h1 ?t]))",
    ] {
        let mut notebook = Notebook::open_analyzed(analyzer()?).await?;
        let (_, said) = notebook
            .submit(&format!(
                r#"{PAGES}
                   (assert (app:main :app/title "Home"))
                   {definition}"#
            ))
            .await?;
        assert!(said.is_empty(), "{definition}: {said:?}");
        let (rows, _) = notebook
            .submit("(select (app:main :app/page ?page))")
            .await?;
        assert_eq!(rows.len(), 1, "{definition}: {rows:?}");
        assert!(
            rows[0].contains(r#"[:h1 "Home"]"#),
            "{definition}: {rows:?}"
        );
        let mut page = notebook
            .page(
                "(select (app:main :app/page {:html ?h}))",
                dialog_html::StringHost::default(),
            )
            .await?;
        notebook.frame(&mut page).await?;
        assert_eq!(page.html.host().html(), "<h1>Home</h1>", "{definition}");
    }
    Ok(())
}

/// Markup bound twice to one head field, `(?h = [:h1 …]) (?h = [:h2
/// …])`, is refused at check, `Error::BoundTwice`, in a concept and in a
/// view alike, and nothing of the document is kept.
#[dialog_common::test]
async fn it_refuses_markup_bound_twice_in_a_concept_and_a_view() -> Result<()> {
    for head in [
        "rule (deduce (?p :app/page {:html ?h}))",
        "view/html (?p :app/page ?h)",
    ] {
        let refusals = refusals_of(&format!(
            "({head} (?p :app/title ?t) (?h = [:h1 ?t]) (?h = [:h2 ?t]))"
        ))
        .await?;
        assert!(
            matches!(refusals.as_slice(), [(Error::BoundTwice(name, first, second), _)]
                if name == "h" && first.contains(":h1") && second.contains(":h2")),
            "{head}: {refusals:?}"
        );
    }
    Ok(())
}

/// Two views of one relation in one document are two rules kept as the
/// shape of one relation: refused at check, `ShapeError::Redefined`, and
/// nothing kept. Electing among shaped definitions is not built.
#[dialog_common::test]
async fn it_refuses_two_views_of_one_relation_in_one_document() -> Result<()> {
    let refusals = refusals_of(
        "(view/html (?p :app/page [:h1 ?t]) (?p :app/title ?t))
         (view/html (?p :app/page [:h2 ?t]) (?p :app/title ?t))",
    )
    .await?;
    assert!(
        refusals.iter().any(|(error, _)| matches!(error,
            Error::Shape(dialog_notation::view::shape::ShapeError::Redefined { relation })
                if relation == "demo.app/page")),
        "{refusals:?}"
    );
    Ok(())
}

/// A macro for a word another expands, the prelude's `concept` or the
/// built-in `view/html`, or a host's macro registered twice, is refused
/// by `Analyzer::with_macro`, `Error::Builtin`, and replaces nothing.
#[dialog_common::test]
fn it_refuses_a_macro_for_a_word_already_expanded() -> Result<()> {
    #[derive(Debug)]
    struct Named(&'static str);
    impl Macro for Named {
        fn word(&self) -> &str {
            self.0
        }
        fn expand(&self, form: &Syntax) -> Result<Syntax, Refusal> {
            Ok(form.clone())
        }
    }
    for word in ["concept", "view/html"] {
        let refused = Analyzer::new()?.with_macro(Named(word));
        assert!(
            matches!(&refused, Err(Error::Builtin(taken, _)) if taken == word),
            "{word}: {refused:?}"
        );
    }
    let refused = analyzer()?.with_macro(Named("view/lines"));
    assert!(
        matches!(&refused, Err(Error::Builtin(taken, why))
            if taken == "view/lines" && why.contains("already registered")),
        "{refused:?}"
    );
    // A word nothing expands is registered.
    assert!(analyzer()?.with_macro(Named("view/other")).is_ok());
    Ok(())
}

/// A view's head holds its markup itself, or a variable a premise binds
/// to it; the macro puts it under `:html`. A head written with a record,
/// `{:html …}`, with or without other fields, or a set, is no markup: it
/// is refused at check, `Error::Refused`, with a message showing the
/// direct form, and nothing of the document is kept; so is a head whose
/// value is text.
#[dialog_common::test]
async fn it_refuses_a_views_head_written_with_a_record() -> Result<()> {
    for head in [
        "(?p :app/page {:html [:h1 ?t]})",
        "(?p :app/page {:html ?h})",
        r#"(?p :app/page {:html [:h1 ?t] :side "x"})"#,
        "(?p :app/page #{[:h1 ?t]})",
        r#"(?p :app/page "text")"#,
    ] {
        let refusals = refusals_of(&format!(
            "(view/html {head} (?p :app/title ?t) (?h = [:h1 ?t]))"
        ))
        .await?;
        assert!(
            matches!(refusals.as_slice(), [(Error::Refused(why), path)]
                if why.contains("is no markup")
                    && why.contains("(view/html (?p :todo/page [:main …])")
                    && path.ends_with(&[Segment::Item(0), Segment::Item(1)])),
            "{head}: {refusals:?}"
        );
    }
    Ok(())
}

/// A view whose head holds a variable no premise binds to markup, bound
/// by a value, by another variable, read from a fact, bound by nothing,
/// or bound only under `unless`, would be a query that draws nothing: it
/// is refused at check by the macro, `Error::Unmarked`, naming the
/// variable, at the head's value, and nothing of the document is kept.
#[dialog_common::test]
async fn it_refuses_a_view_whose_head_variable_no_premise_binds_to_markup() -> Result<()> {
    for premises in [
        r#"(?p :app/title ?t) (?h = "x")"#,
        "(?p :app/title ?t) (?h = ?t)",
        "(?p :app/title ?h)",
        "(?p :app/title ?t)",
        "(?p :app/title ?t) (unless (?h = [:h1 ?t]))",
    ] {
        let refusals = refusals_of(&format!("(view/html (?p :app/page ?h) {premises})")).await?;
        assert!(
            matches!(refusals.as_slice(), [(Error::Unmarked(head, variable), path)]
                if head.contains(":app/page") && variable == "h"
                    && path.ends_with(&[Segment::Item(0), Segment::Item(1)])),
            "{premises}: {refusals:?}"
        );
    }
    Ok(())
}

/// A rule about syntax may have any name, a word of Dialog's included: a
/// name is no part of what a rule is, and takes nothing.
#[dialog_common::test]
async fn a_document_may_name_a_rule_anything() -> Result<()> {
    for name in ["command", "concept", "bound", "view/html"] {
        let refusals = refusals_of(&format!(
            r#"(deduce {{:when #{{(?f :syntax-form `(app/frob ?r ?the))}}
                        :assert #{{(?f :syntax-expansion* `(concept ?r :the ?the :as {{:page entity}}))}}}} @name :{name})
               (app/frob :app/go demo.app/go)"#
        ))
        .await?;
        assert!(refusals.is_empty(), "{name}: {refusals:?}");
    }
    Ok(())
}

/// A claim an expansion writes is sent by its `!` name, as any claim is,
/// whatever the rule that wrote it is called: a view's handler may post
/// it, the page draws it, and fired it posts the command, which is
/// accepted. (The expansion wrote the claim `:in :channel` under the `!`
/// name until a claim came to say no layer, decision A' of 2026-12-20.)
#[dialog_common::test]
async fn a_claim_a_document_rule_writes_as_a_command_is_a_command() -> Result<()> {
    let document = format!(
        r#"{PAGES}
           (deduce {{:when #{{(?f :syntax-form `(app/frob ?r ?the))}}
                     :assert #{{(?f :syntax-expansion* `(concept ?r :the ?the :as {{:page entity}}))}}}} @name :frob)
           (app/frob :app/go demo.app/go)
           (assert (app:main :app/title "Home"))
           (view/html (?p :app/page [:h1 {{:onclick (:app/go! {{:page ?p}})}} ?t]) (?p :app/title ?t))"#
    );
    let checked = driven::check(&analyzer()?, &document).await?;
    let refusals: Vec<Error> = checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    assert!(refusals.is_empty(), "{refusals:?}");
    let mut notebook = Notebook::open_analyzed(analyzer()?).await?;
    let (_, said) = notebook.submit(&document).await?;
    assert!(said.is_empty(), "{said:?}");
    let mut page = notebook
        .page(
            "(select (app:main :app/page {:html ?h}))",
            dialog_html::StringHost::default(),
        )
        .await?;
    notebook.frame(&mut page).await?;
    assert_eq!(page.html.host().html(), "<h1>Home</h1>");
    let sent = page
        .html
        .fired(&dialog_html::Fired {
            binding: 0,
            data: Vec::new(),
            command: None,
        })?
        .text()?;
    assert_eq!(sent, "(:app/go! {:page app:main})");
    let (_, said) = notebook.submit(&sent).await?;
    assert!(said.is_empty(), "{said:?}");
    Ok(())
}

/// Every word the notation itself gives meaning, a form, `option`, a
/// constraint, an elector or an aggregator, is refused as a macro's word
/// by `Analyzer::with_macro`, `Error::Builtin`, and replaces nothing.
#[dialog_common::test]
fn it_refuses_a_macro_for_a_word_the_notation_gives_meaning() -> Result<()> {
    #[derive(Debug)]
    struct Named(&'static str);
    impl Macro for Named {
        fn word(&self) -> &str {
            self.0
        }
        fn expand(&self, form: &Syntax) -> Result<Syntax, Refusal> {
            Ok(form.clone())
        }
    }
    for word in [
        "concept",
        "select",
        "induce",
        "deduce",
        "syntax",
        "expand",
        "refusal",
        "unless",
        "option",
        "quote",
        "quasiquote",
        "=",
        "<",
        "max",
        "min",
        "last",
        "count",
        "distinct",
    ] {
        let refused = Analyzer::new()?.with_macro(Named(word));
        assert!(
            matches!(&refused, Err(Error::Builtin(taken, why))
                if taken == word && why.contains("gives meaning")),
            "{word}: {refused:?}"
        );
    }
    Ok(())
}

/// What a handler sends is typed against the command's field at check: a
/// variable the view's premises read as text, sent where the command
/// takes an entity, is refused, `Error::Mistyped`, and a value written
/// in the send that the field holds none of, `Error::EventType`; nothing
/// is kept. The entity the view reads is accepted.
#[dialog_common::test]
async fn it_types_what_a_handler_sends_against_the_commands_field() -> Result<()> {
    let refusals = refusals_of(
        "(view/html (?p :app/page [:h1 {:onclick (:app/open! {:page ?t})} ?t]) (?p :app/title ?t))",
    )
    .await?;
    assert!(
        matches!(refusals.as_slice(), [(Error::Mistyped(mistyped), _)]
            if mistyped.variable == "?t" && mistyped.declared == "entity"
                && mistyped.bound == "text" && mistyped.write.contains("app/open!")),
        "{refusals:?}"
    );
    let refusals = refusals_of(
        r#"(view/html (?p :app/page [:h1 {:onclick (:app/open! {:page "x"})} ?t]) (?p :app/title ?t))"#,
    ).await?;
    assert!(
        matches!(refusals.as_slice(), [(Error::EventType(handler, sent, field), _)]
            if handler.contains(":page") && sent == "text" && field == "entity"),
        "{refusals:?}"
    );
    let refusals = refusals_of(
        "(view/html (?p :app/page [:h1 {:onclick (:app/open! {:page ?p})} ?t]) (?p :app/title ?t))",
    )
    .await?;
    assert!(refusals.is_empty(), "{refusals:?}");
    Ok(())
}

/// A variable a handler sends that no fact reads is typed by what binds
/// it: an `=` to a value, an `=` to another typed variable, or a formula
/// whose result it is. Sent where the command takes an entity, each is
/// refused at check, `Error::Mistyped`, naming the type it is bound as,
/// and nothing is kept (`track-concept.md` C35 item 1): accepted, the
/// page would draw a button whose post is refused.
#[dialog_common::test]
async fn it_types_a_sent_variable_by_what_binds_it_other_than_a_fact() -> Result<()> {
    for (binds, bound) in [
        (r#"(?n = "x")"#, "text"),
        (r#"(?m = "x") (?n = ?m)"#, "text"),
        ("(?n = 5)", "natural"),
        ("(?n = true)", "boolean"),
        ("(?t text-upper-case ?n)", "text"),
        ("(?t text-length ?n)", "natural"),
    ] {
        let refusals = refusals_of(&format!(
            "(view/html (?p :app/page [:h1 {{:onclick (:app/open! {{:page ?n}})}} ?t]) \
             (?p :app/title ?t) {binds})"
        ))
        .await?;
        assert!(
            matches!(refusals.as_slice(), [(Error::Mistyped(mistyped), _)]
                if mistyped.variable == "?n" && mistyped.declared == "entity"
                    && mistyped.bound == bound && mistyped.write.contains("app/open!")),
            "{binds}: {refusals:?}"
        );
    }
    Ok(())
}

/// The claims a handler's sends are typed against beyond [`PAGES`]: a
/// command of each field type, and two relations an election and a fold
/// read.
const SENDS: &str = r#"
(concept :board/score :the demo.board/score :as text)
(concept :board/num :the demo.board/num :as natural)
(concept :app/say :the demo.app/say :as {:t text})
(concept :app/n :the demo.app/n :as {:n natural})
(concept :app/i :the demo.app/i :as {:n integer})
(concept :app/a :the demo.app/a :as {:v any})"#;

/// The view whose button sends `send`, its premises `binds` beside the
/// title it draws.
fn sending(send: &str, binds: &str) -> String {
    format!(
        "{SENDS}\n(view/html (?p :app/page [:h1 {{:onclick {send}}} ?t]) (?p :app/title ?t) \
         {binds})"
    )
}

/// What a handler sends is typed by whatever binds it, as the post
/// types it: an entity or a keyword written out, the entity `entity-from`
/// derives, what a count makes, the value an election elects, what
/// `math-sum` makes, the set `distinct` gathers, and a list written out.
/// Sent where the command's field holds none of it, each is refused at
/// check, `Error::Mistyped`, naming what it is bound as, and nothing is
/// kept (`track-concept.md` C35 item 1, R1): accepted, the page would
/// draw a button whose post is refused.
#[dialog_common::test]
async fn it_types_a_sent_variable_by_every_kind_of_binding() -> Result<()> {
    let say = "(:app/say! {:t ?n})";
    let natural = "(:app/n! {:n ?n})";
    for (send, binds, declared, bound) in [
        (say, "(?n = x:1)", "text", "entity"),
        (say, "(?n = :foo)", "text", "keyword"),
        (natural, "(?n = :foo)", "natural", "keyword"),
        (
            say,
            "({:relation :demo.app/title :payload ?t} entity-from ?n)",
            "text",
            "entity",
        ),
        (
            say,
            "(?p :board/score* ?each) (?n = (count ?each))",
            "text",
            "natural",
        ),
        (
            say,
            "(?p :board/num* ?n-each) (?n = (max ?n-each))",
            "text",
            "natural",
        ),
        (
            say,
            "(?p :board/num* ?n-each) (?n = (min ?n-each))",
            "text",
            "natural",
        ),
        (
            say,
            "(?p :board/num* ?x-each) (?x = (max ?x-each)) ({:of ?x :with 1} math-sum ?n)",
            "text",
            "natural",
        ),
        (
            say,
            "(?p :board/num* ?each) (?n = (distinct ?each))",
            "text",
            "a set",
        ),
        (natural, "(?n = [1 2])", "natural", "a list"),
    ] {
        let refusals = refusals_of(&sending(send, binds)).await?;
        assert!(
            matches!(refusals.as_slice(), [(Error::Mistyped(mistyped), _)]
                if mistyped.variable == "?n" && mistyped.declared == declared
                    && mistyped.bound == bound),
            "{send} {binds}: {refusals:?}"
        );
    }
    Ok(())
}

/// A list or a record written out with a variable in it, bound to what
/// is sent, `(?n = [:b ?t])`, `([:b ?t] = ?n)` or `(?n = {:a ?t})`, is
/// typed as the list or record it is: sent into a text field it is
/// refused at check, `Error::Mistyped`, naming it "a list" or "a record",
/// and nothing is kept. Before, the variable in it made it untyped, so
/// it was accepted, and the post was refused. A list sent into a field
/// of any value is accepted. (A record built from a variable in a view's
/// handler is refused as a pattern its head does not build,
/// `ShapeError::Unlowered`, whatever its field; that is no typing.)
#[dialog_common::test]
async fn it_types_a_sent_list_or_record_holding_a_variable() -> Result<()> {
    for (binds, bound) in [
        ("(?n = [:b ?t])", "a list"),
        ("([:b ?t] = ?n)", "a list"),
        ("(?n = {:a ?t})", "a record"),
    ] {
        let refusals = refusals_of(&sending("(:app/say! {:t ?n})", binds)).await?;
        assert!(
            matches!(refusals.as_slice(), [(Error::Mistyped(mistyped), _)]
                if mistyped.variable == "?n" && mistyped.declared == "text"
                    && mistyped.bound == bound),
            "{binds}: {refusals:?}"
        );
        if bound == "a list" {
            let refusals = refusals_of(&sending("(:app/a! {:v ?n})", binds)).await?;
            assert!(refusals.is_empty(), "{binds}: {refusals:?}");
        }
    }
    Ok(())
}

/// A send typed by what binds it is accepted where the command's field
/// holds it: a count and a sum of naturals sent as a natural, a number
/// and a length as an integer, a keyword as an entity, the text
/// `text-like` matched as text, and a set where the field holds any
/// value. What `math-floor` makes is an integer, as Dialog-DB computes
/// it, and a natural field's annotation disagrees with it: refused,
/// `Error::Mistyped` (the maintainer, 2026-12-14: "We share one number
/// band but if two type annotations disagree that should be a compile
/// error"). Before, it was accepted, and the page posted the floor of a
/// natural as the natural it is.
#[dialog_common::test]
async fn it_accepts_a_send_its_field_holds_whatever_binds_it() -> Result<()> {
    for (send, binds, mistyped) in [
        (
            "(:app/n! {:n ?n})",
            "(?p :board/score* ?each) (?n = (count ?each))",
            None,
        ),
        (
            "(:app/n! {:n ?n})",
            "(?p :board/num* ?x-each) (?x = (max ?x-each)) (?x math-floor ?n)",
            Some(("natural", "integer")),
        ),
        (
            "(:app/n! {:n ?n})",
            "(?p :board/num* ?x-each) (?x = (max ?x-each)) ({:of ?x :with 1} math-sum ?n)",
            None,
        ),
        ("(:app/i! {:n ?n})", "(?n = 5)", None),
        ("(:app/i! {:n ?n})", "(?t text-length ?n)", None),
        ("(:app/open! {:page ?n})", "(?n = :foo)", None),
        (
            "(:app/say! {:t ?n})",
            r#"({:text ?t :pattern "H*"} text-like ?n)"#,
            None,
        ),
        (
            "(:app/a! {:v ?n})",
            "(?p :board/num* ?each) (?n = (distinct ?each))",
            None,
        ),
    ] {
        let refusals = refusals_of(&sending(send, binds)).await?;
        match mistyped {
            None => assert!(refusals.is_empty(), "{send} {binds}: {refusals:?}"),
            Some((declared, bound)) => assert!(
                matches!(refusals.as_slice(), [(Error::Mistyped(mistyped), _)]
                    if mistyped.variable == "?n" && mistyped.declared == declared
                        && mistyped.bound == bound),
                "{send} {binds}: {refusals:?}"
            ),
        }
    }
    Ok(())
}

/// A view sending what its field holds none of is refused when it is
/// written, `Error::Mistyped`, and nothing of it is kept: the page it
/// would have drawn answers nothing, where it would have drawn a button
/// whose post is refused (`track-concept.md` C35 item 1).
#[dialog_common::test]
async fn it_keeps_nothing_of_a_view_sending_what_its_field_holds_none_of() -> Result<()> {
    for binds in [
        "(?n = x:1)",
        "(?n = :foo)",
        "({:relation :demo.app/title :payload ?t} entity-from ?n)",
        "(?p :board/score* ?each) (?n = (count ?each))",
        "(?p :board/num* ?n-each) (?n = (max ?n-each))",
    ] {
        let mut notebook = Notebook::open_analyzed(analyzer()?).await?;
        notebook
            .submit(&format!(
                r#"{PAGES}{SENDS}
                   (assert (app:main :app/title "Home"))
                   (assert (app:main :board/score* "s"))
                   (assert (app:main :board/num* 4))"#
            ))
            .await?;
        let view = format!(
            "(view/html (?p :app/page [:h1 {{:onclick (:app/say! {{:t ?n}})}} ?t]) \
             (?p :app/title ?t) {binds})"
        );
        let refused = notebook.submit(&view).await;
        assert!(
            matches!(
                refused.as_ref().map_err(|error| error.downcast_ref::<Error>()),
                Err(Some(Error::Mistyped(mistyped))) if mistyped.declared == "text"
            ),
            "{binds}: {refused:?}"
        );
        let (rows, _) = notebook
            .submit("(select (?p :app/page {:html ?h}))")
            .await?;
        assert!(rows.is_empty(), "{binds}: {rows:?}");
    }
    Ok(())
}

/// The core form a view expands to, a primitive `deduce` whose head
/// holds markup, types what its handler sends as a view does: by the
/// facts of its premises and by what else binds a variable. Sent where
/// the command takes an entity, each is refused at check,
/// `Error::Mistyped`, and nothing is kept (`track-concept.md` C35 item
/// 1).
#[dialog_common::test]
async fn it_types_what_a_primitive_deduce_sends_against_the_commands_field() -> Result<()> {
    let refusals = async |binds: &str, sent: &str| {
        refusals_of(&format!(
            "(deduce {{:when #{{(?p :app/title ?t) {binds}}}
                      :assert #{{(?p :app/page {{:html [:h1 {{:on/click (app/open! {{:page \
             {sent}}})}} ?t]}})}}}})"
        ))
        .await
    };
    let read = refusals("", "?t").await?;
    assert!(
        matches!(read.as_slice(), [(Error::Mistyped(mistyped), _)]
            if mistyped.variable == "?t" && mistyped.declared == "entity"
                && mistyped.bound == "text"),
        "{read:?}"
    );
    // A variable tied to a constant is the constant, so it is refused as
    // one written in the handler is.
    let written = refusals("", r#""x""#).await?;
    assert!(
        matches!(written.as_slice(), [(Error::EventType(_, sent, declared), _)]
            if sent == "text" && declared == "entity"),
        "{written:?}"
    );
    for tied in [r#"(?n = "x")"#, r#"("x" = ?n)"#] {
        assert_eq!(
            format!("{:?}", refusals(tied, "?n").await?),
            format!("{written:?}"),
            "{tied}"
        );
    }
    Ok(())
}

/// The claim a concept's or a view's relation needs, where the claim
/// declared holds another record, is suggested as an unstarred concept's
/// claim is: one value a subject, with no `:cardinality :many`, which a
/// document may not write for an unstarred name.
#[dialog_common::test]
async fn it_suggests_a_claim_of_one_value_for_a_views_relation() -> Result<()> {
    for definition in [
        "(view/html (?p :app/strip [:p ?t]) (?p :app/title ?t))",
        "(rule (deduce (?p :app/strip {:other ?t})) (?p :app/title ?t))",
    ] {
        let refusals = refusals_of(&format!(
            "(concept :app/strip :the demo.app/strip :as {{:side text}})\n{definition}"
        ))
        .await?;
        assert!(
            matches!(refusals.as_slice(), [(Error::Refused(why), _)]
                if why.contains("(concept :app/strip :the ") && !why.contains(":cardinality :many")),
            "{definition}: {refusals:?}"
        );
    }
    Ok(())
}

/// A rule about syntax whose template writes a concept holding a handler
/// is a template: it is not read as a primitive `deduce` and is accepted
/// as written; a form that uses it is refused, `Error::Handler`, as the
/// concept written out is, and nothing is kept. One whose template writes
/// the handler inside a view is accepted, and so is its use.
#[dialog_common::test]
async fn a_rule_about_syntax_writing_a_handler_is_refused_where_it_is_used() -> Result<()> {
    let rule = r#"(deduce {:when   #{(?f :syntax-form `(app/panel ?p))}
                         :assert #{(?f :syntax-expansion* `(rule (deduce (?p :app/aside {:html [:h1 {:onclick (:app/open! {:page ?p})} "x"]}))
                                               (?p :app/title _)))}} @name :panel)"#;
    let alone = refusals_of(rule).await?;
    assert!(alone.is_empty(), "{alone:?}");
    let refusals = refusals_of(&format!("{rule}\n(app/panel app:main)")).await?;
    assert!(
        matches!(refusals.as_slice(), [(Error::Handler(handler, _), _)] if handler.contains(":onclick")),
        "{refusals:?}"
    );
    let view = r#"(deduce {:when   #{(?f :syntax-form `(app/panel ?p))}
                         :assert #{(?f :syntax-expansion* `(view/html (?p :app/aside [:h1 {:onclick (:app/open! {:page ?p})} ?t])
                                               (?p :app/title ?t)))}} @name :panel)
                  (app/panel app:main)"#;
    let refusals = refusals_of(view).await?;
    assert!(refusals.is_empty(), "{refusals:?}");
    Ok(())
}
