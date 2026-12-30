//! Views in the agreed spelling (`guide/src/definitions.md`, "What Bob
//! wrote"): a `view` expands to one rule whose head holds its markup,
//! each handler in it the event a page posts, and is kept as the shape
//! of its value whether it repeats or not
//! (`design/views/differential-subscriptions.md`). Each phase's form, the
//! view read on a branch as its subscription's fold, its handler fired on
//! a page and sent, a renamed command, and the refusals.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::Value;
use dialog_notation::compiler::check;
use dialog_notation::phase::{self, Core, Relations};
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error, Segment, Step, Syntax};
use dialog_query::{AttributeStatement, Cardinality, DeductiveRule};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Bob's grocery list, with its row view.
const GROCERY: &str = include_str!("fixtures/grocery.clj");

/// `text` read as one form.
fn one(text: &str) -> Syntax {
    dialog_notation::parse(text)
        .expect("reads")
        .into_iter()
        .next()
        .expect("one form")
}

/// `text`, a core form, as a phase prints it.
fn core_form(text: &str) -> Syntax {
    Core::read(&one(text))
        .expect("a core form")
        .expect("a core form")
        .form()
}

/// The relations the claims and the concepts of `text` declare.
fn relations(text: &str) -> Result<Relations> {
    let mut relations = Relations::new();
    let refused = phase::declare(&phase::read(text)?, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    Ok(relations)
}

/// The form of `text` that applies `word`.
fn form(text: &str, word: &str) -> Result<Syntax> {
    phase::read(text)?
        .into_iter()
        .find(|form| form.applies() == Some(word))
        .ok_or_else(|| anyhow::anyhow!("no {word}"))
}

/// The uses, printed, a claim's reference shown as its kind.
fn uses(resolved: &phase::Resolved) -> Vec<String> {
    resolved
        .uses
        .iter()
        .map(|used| {
            used.form()
                .to_string()
                .split_whitespace()
                .map(|word| match word.split_once(':') {
                    Some((kind @ ("concept" | "inferred"), _)) => format!("{kind}:‹›"),
                    _ => word.to_string(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

/// The refusals `text` meets after `GROCERY`, each with where it is said.
fn refusals(text: &str) -> Result<Vec<(Vec<Segment>, Error)>> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{GROCERY}\n{text}"));
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| {
            diagnostic
                .refusal
                .clone()
                .map(|error| (diagnostic.path.clone(), error))
        })
        .collect())
}

/// The row view expands first, by its display macro, to the concept
/// whose premise binds its markup, the handler in it the event a page
/// posts, `:on/change`; the concept's `markup` rule puts the markup in
/// its head, as it does for a concept written so by hand, and then it is
/// a `deduce` in short names; resolved, its reads and its head are in the
/// primitive spelling and the handler stays the event it is.
#[dialog_common::test]
fn it_expands_and_resolves_the_row_view_and_its_handler() -> Result<()> {
    let view = form(GROCERY, "view/html")?;
    let step = phase::expand_once(&view)
        .map_err(|(_, error)| error)?
        .expect("a step");
    assert_eq!(step.rule, "view/html");
    let [lowered] = step.forms().try_into().expect("one form");
    assert_eq!(
        lowered.to_string(),
        one(r#"(rule (deduce (?item :grocery/row {:html ?view}))
                 :description "An item as a line of the list."
                 (?item :grocery/item {:name ?name :done ?done})
                 (?view = [:li
                           [:input {:type "checkbox" :checked ?done
                                    :on/change (grocery/toggle! {:item ?item})}]
                           ?name]))"#)
        .to_string()
    );
    let core = phase::expand(&view)
        .map_err(|(_, error)| error)?
        .expect("a core form");
    assert_eq!(
        core.form(),
        core_form(
            r#"(deduce
                {:when        #{(?item :grocery/item {:name ?name :done ?done})}
                  :assert      #{(?item :grocery/row
                                   {:html [:li
                                           [:input {:type "checkbox" :checked ?done
                                                    :on/change (grocery/toggle! {:item ?item})}]
                                           ?name]})}
                  :name        :grocery/row
                  :description "An item as a line of the list."})"#
        )
    );
    let resolved = phase::resolve(&core, &relations(GROCERY)?).map_err(|(_, error)| error)?;
    assert_eq!(
        resolved.primitive.form(),
        core_form(
            r#"(deduce
                 {:when   #{(:memory claim-one
                              {:the :demo.grocery/item :of ?item
                               :is {:name (text ?name) :done (boolean ?done) ... _}})}
                  :assert #{(_ claim-one 
                              {:the :demo.grocery/row :of ?item
                               :is {:html [:li
                                           [:input {:type "checkbox" :checked ?done
                                                    :on/change (grocery/toggle! {:item ?item})}]
                                           ?name]}})}
                  :name        :grocery/row
                  :description "An item as a line of the list."})"#
        )
    );
    assert_eq!(
        uses(&resolved),
        [
            "{:name :grocery/item :refers concept:‹› :produced [:when 0]}",
            "{:name :grocery/row :refers concept:‹› :produced [:assert 0]}",
        ]
    );
    // The primitive form reads back as itself.
    assert_eq!(
        phase::Definition::read(&resolved.primitive.form())
            .map_err(|(_, error)| error)?
            .form(),
        resolved.primitive.form()
    );
    Ok(())
}

/// The rules `text` compiles to, by their entities, after `claims`, and
/// the shapes it keeps, each as it is laid out.
fn rules(claims: &str, text: &str) -> Result<Vec<String>> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{claims}\n{text}"));
    anyhow::ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Induce(rule) => Some(format!("induce {}", rule.this())),
            Step::Deduce(rule) => Some(format!("deduce {}", rule.this())),
            Step::Shaped(shaped) => {
                // The rules it is stored as by their entities: a compiled
                // rule holds variables numbered as it was compiled.
                let stored: Vec<_> = shaped.stored.iter().map(DeductiveRule::this).collect();
                let mut shape = (**shaped).clone();
                shape.stored.clear();
                shape.source = None;
                Some(format!("shaped {shape:?} stored {stored:?}"))
            }
            _ => None,
        })
        .collect())
}

/// The row view's primitive form, given as text, is kept as the shape
/// the written view is kept as, and neither stores a rule.
#[dialog_common::test]
fn it_compiles_the_primitive_row_view_to_the_shape_of_the_written_one() -> Result<()> {
    let claims: String = phase::read(GROCERY)?
        .iter()
        .filter(|form| matches!(form.applies(), Some("concept" | "command")))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let written = rules(&claims, &form(GROCERY, "view/html")?.to_string())?;
    assert_eq!(written.len(), 1, "{written:?}");
    assert!(written[0].starts_with("shaped "), "{written:?}");
    let primitive = rules(
        &claims,
        r#"(deduce
             {:when   #{(:memory claim-one
                          {:the :demo.grocery/item :of ?item
                           :is {:name (text ?name) :done (boolean ?done) ... _}})}
              :assert #{(_ claim-one 
                          {:the :demo.grocery/row :of ?item
                           :is {:html [:li
                                       [:input {:type "checkbox" :checked ?done
                                                :on/change (grocery/toggle! {:item ?item})}]
                                       ?name]}})}})"#,
    )?;
    assert_eq!(primitive, written);
    Ok(())
}

/// The row of `item`, as `(select …)` reports it: the fold of the
/// view's subscription.
async fn row(notebook: &mut Notebook, item: &str) -> Result<String> {
    let found = notebook
        .submit("(select (?i :grocery/row {:html ?h}))")
        .await?
        .0;
    found
        .into_iter()
        .find(|row| row.starts_with(&format!("({item} ")))
        .ok_or_else(|| anyhow::anyhow!("no row of {item}"))
}

/// The row view on a branch: two items, each row's markup exact, its
/// handler the event a page posts, the toggle of that item, answered as
/// an author writes it, `:onchange (:grocery/toggle! {:item item:1})`. Drawn by
/// `dialog-html` on its wire host with no browser, the checkbox's
/// handler crosses to the page as a binding of `change` with an id and
/// nothing of the command; the event the page sends back, `Fired` of
/// that id, is turned by the mount into the toggle of item:1, which
/// sent toggles item:1 alone, and the row read again shows it, as the
/// page's next frame does.
#[dialog_common::test]
async fn it_toggles_an_item_through_the_event_dialog_html_posts_for_its_row() -> Result<()> {
    use dialog_html::wire::{WireHost, WireOp};
    use dialog_html::{Binding, Fired, HtmlNode};

    let mut notebook = Notebook::open().await?;
    notebook.submit(GROCERY).await?;
    notebook
        .submit(
            r#"(assert (item:1 :grocery/name "milk" :grocery/done false))
               (assert (item:2 :grocery/name "eggs" :grocery/done true))"#,
        )
        .await?;
    let milk = r#"(item:1 :grocery/row {:html [:li [:input {:type "checkbox" :checked false :onchange (:grocery/toggle! {:item item:1})}] "milk"]})"#;
    let eggs = r#"(item:2 :grocery/row {:html [:li [:input {:type "checkbox" :checked true :onchange (:grocery/toggle! {:item item:2})}] "eggs"]})"#;
    // The row read back is the tree the authored text reads to.
    assert_eq!(
        dialog_notation::parse(&row(&mut notebook, "item:1").await?)?,
        dialog_notation::parse(milk)?
    );
    assert_eq!(
        dialog_notation::parse(&row(&mut notebook, "item:2").await?)?,
        dialog_notation::parse(eggs)?
    );

    let mut page = notebook
        .page("(select (item:1 :grocery/row {:html ?h}))", WireHost::new())
        .await?;
    notebook.frame(&mut page).await?;
    let ops = page.html.host_mut().take();
    // What the box posts is said by its digest, the same after a `Set`.
    let posts = ops.iter().find_map(|op| match op {
        WireOp::Create {
            node: HtmlNode::Element { events, .. },
            ..
        } => events.first()?.command.clone(),
        _ => None,
    });
    assert!(posts.is_some(), "{ops:?}");
    let change = Binding {
        kind: "change".into(),
        binding: 0,
        reads: Vec::new(),
        posts: true,
        command: posts.clone(),
        prevent_default: false,
        stop_propagation: false,
    };
    // The row's outermost node alone says which row it is.
    let whose = ops.iter().find_map(|op| match op {
        WireOp::Create { id: 0, row, .. } => row.clone(),
        _ => None,
    });
    assert!(whose.is_some(), "{ops:?}");
    assert_eq!(
        ops,
        [
            WireOp::Begin { version: 5 },
            WireOp::Create {
                id: 0,
                node: HtmlNode::Element {
                    tag: "li".into(),
                    namespace: dialog_html::Namespace::Html,
                    attributes: Vec::new(),
                    events: Vec::new(),
                },
                row: whose,
            },
            WireOp::Create {
                id: 1,
                node: HtmlNode::Element {
                    tag: "input".into(),
                    namespace: dialog_html::Namespace::Html,
                    attributes: vec![
                        ("type".into(), Some("checkbox".into())),
                        ("checked".into(), None),
                    ],
                    events: vec![change],
                },
                row: None,
            },
            WireOp::Place {
                id: 1,
                parent: Some(0),
                before: None,
            },
            WireOp::Create {
                id: 2,
                node: HtmlNode::Text("milk".into()),
                row: None,
            },
            WireOp::Place {
                id: 2,
                parent: Some(0),
                before: None,
            },
            WireOp::Place {
                id: 0,
                parent: None,
                before: None,
            },
        ]
    );
    // The page sends back the id and what it read, nothing.
    let command = page.html.fired(&Fired {
        binding: 0,
        data: Vec::new(),
        command: None,
    })?;
    let sent = command.text()?;
    assert_eq!(sent, "(:grocery/toggle! {:item item:1})");
    let (_, said) = notebook.submit(&sent).await?;
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(
        notebook.submit("(select (?i :grocery/done ?d))").await?.0,
        ["(item:1 :grocery/done true)", "(item:2 :grocery/done true)"]
    );
    assert_eq!(
        dialog_notation::parse(&row(&mut notebook, "item:1").await?)?,
        dialog_notation::parse(&milk.replace(":checked false", ":checked true"))?
    );
    assert_eq!(
        dialog_notation::parse(&row(&mut notebook, "item:2").await?)?,
        dialog_notation::parse(eggs)?
    );
    notebook.frame(&mut page).await?;
    // The page's next frame sets the checkbox, and nothing else.
    assert_eq!(
        page.html.host_mut().take(),
        [WireOp::Set {
            id: 1,
            node: HtmlNode::Element {
                tag: "input".into(),
                namespace: dialog_html::Namespace::Html,
                attributes: vec![
                    ("type".into(), Some("checkbox".into())),
                    ("checked".into(), Some(String::new())),
                ],
                events: vec![Binding {
                    kind: "change".into(),
                    binding: 0,
                    reads: Vec::new(),
                    posts: true,
                    command: posts,
                    prevent_default: false,
                    stop_propagation: false,
                }],
            },
        }]
    );
    Ok(())
}

/// A handler whose entity is not the one its payload derives, changed
/// after the rule built it, is refused as forged where it is sent.
#[dialog_common::test]
fn it_refuses_a_handler_whose_entity_its_payload_does_not_derive() -> Result<()> {
    let markup = one(
        "[:input {:onchange {:claim :one :in :channel :is {:item item:2} \
           :of id:8mxMc9XuGYn9WACC6gLNrSrtaEJFjKDSqrfajAJafbSF :the :demo.grocery/toggle}}]",
    );
    let [handler] = phase::handler::handlers(&markup)
        .try_into()
        .expect("one handler");
    let refused = phase::handler::send(&handler);
    assert!(
        matches!(&refused, Err(Error::Forged(fact)) if fact.contains("item:2")),
        "{refused:?}"
    );
    Ok(())
}

/// A handler is a command: what a handler record writes is in the
/// channel, through `claim-one`, under the attribute its entity
/// is derived from. A handler record edited to write into another layer,
/// through another selector, or another attribute, its entity left as
/// built, is refused where it is sent, and nothing is written.
#[dialog_common::test]
async fn it_refuses_a_handler_edited_to_another_layer_selector_or_attribute() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(GROCERY).await?;
    notebook
        .submit(r#"(assert (item:1 :grocery/name "milk" :grocery/done false))"#)
        .await?;
    // The toggle of item:1 as a handler record: its entity the invocation
    // `(:grocery/toggle! {:item item:1})` derives.
    let milk = "[:input {:onchange {:claim :one :in :channel :is {:item item:1} \
                :of id:8mxMc9XuGYn9WACC6gLNrSrtaEJFjKDSqrfajAJafbSF :the :demo.grocery/toggle}}]";
    let [handler] = phase::handler::handlers(&one(milk))
        .try_into()
        .expect("one handler");
    phase::handler::send(&handler)?;
    for (from, to, said) in [
        (":in :channel", ":in :memory", ":in :memory"),
        (":claim :one", ":claim :many", ":claim :many"),
        (
            ":the :demo.grocery/toggle",
            ":the :demo.grocery/done",
            ":the :demo.grocery/done",
        ),
    ] {
        assert!(milk.contains(from), "{milk}");
        let edited = milk.replace(from, to);
        let [handler] = phase::handler::handlers(&one(&edited))
            .try_into()
            .expect("one handler");
        let refused = phase::handler::send(&handler);
        // Said as the record written, never the primitive write.
        assert!(
            matches!(&refused, Err(Error::Forged(fact))
                if fact.contains(said) && !fact.contains("claim/")),
            "{to}: {refused:?}"
        );
    }
    assert_eq!(
        notebook.submit("(select (?i :grocery/done ?d))").await?.0,
        ["(item:1 :grocery/done false)"]
    );
    Ok(())
}

/// The command's short name changed in its claim and in the document:
/// the view's handler posts the event under the name written, and the
/// command that event is, sent, resolves to the same attribute, the use
/// recording it under that name.
#[dialog_common::test]
fn it_resolves_a_handler_of_a_renamed_command_to_the_same_attribute() -> Result<()> {
    let renamed = GROCERY.replace(":grocery/toggle", ":grocery/check");
    assert!(renamed.contains("(concept :grocery/check :the "));
    assert!(renamed.contains(":onchange (:grocery/check! {:item ?item})"));
    let resolve = |text: &str, form: &Syntax| -> Result<phase::Resolved> {
        let core = phase::expand(form)
            .map_err(|(_, error)| error)?
            .expect("a core form");
        phase::resolve(&core, &relations(text)?).map_err(|(_, error)| error.into())
    };
    let view = resolve(&renamed, &form(&renamed, "view/html")?)?;
    assert!(
        view.primitive
            .form()
            .to_string()
            .contains(":on/change (grocery/check! {:item ?item})"),
        "{}",
        view.primitive.form()
    );
    let before = resolve(GROCERY, &one("(:grocery/toggle! {:item item:1})"))?;
    let after = resolve(&renamed, &one("(:grocery/check! {:item item:1})"))?;
    assert_eq!(after.primitive.form(), before.primitive.form());
    assert!(
        uses(&after)
            .iter()
            .any(|used| used.starts_with("{:name :grocery/check! :refers concept:‹›")),
        "{:?}",
        uses(&after)
    );
    Ok(())
}

/// Claims a view of the grocery list may conclude into, and a note an
/// item may have.
const MORE: &str = r#"(concept :grocery/note :the demo.grocery/note :as text)
(concept :grocery/card :the demo.grocery/card :as {:html any})
(concept :grocery/listing :the demo.grocery/listing :as {:html any})"#;

/// `text`'s one form expanded, then resolved through the grocery list's
/// claims and `MORE`'s.
fn phases(text: &str) -> Result<(Syntax, Syntax)> {
    let core = phase::expand(&one(text))
        .map_err(|(_, error)| error)?
        .expect("a core form");
    let resolved = phase::resolve(&core, &relations(&format!("{GROCERY}\n{MORE}"))?)
        .map_err(|(_, error)| error)?;
    Ok((core.form(), resolved.primitive.form()))
}

/// A view whose markup repeats, `... (distinct X)`, is one rule whose head holds
/// its markup (`prelude.clj`, `repeat`; the list end to end is
/// `tests/lists.rs`), each handler in it the event a page posts, and the
/// analyzer keeps it as the shape of its value. A view whose subject only
/// the repeat reads has no value for a subject with no rows, and is
/// refused, `Unsupported`, where it is checked; so is a primitive form
/// holding a repeat in a premise, where it is compiled. (That form holds
/// no handler: a handler in markup a rule computes as a value is refused
/// before, `Error::Handler`, `tests/view_shapes.rs`.)
#[dialog_common::test]
fn it_puts_the_markup_of_a_view_that_repeats_in_its_head_and_refuses_one_it_cannot_shape()
-> Result<()> {
    let listing = |outside: &str| {
        format!(
            r#"(view/html (?item :grocery/listing ?view)
                 {outside}
                 (?item :grocery/name ?name)
                 (?view = [:ul ... (distinct [:li [:button {{:onclick (:grocery/toggle! {{:item ?item}})}}]
                                         ?name])]))"#
        )
    };
    let view = listing("(?item :grocery/done _)");
    let cores: Vec<String> = phase::expand_all(&one(&view))
        .map_err(|(_, error)| error)?
        .iter()
        .map(|core| core.form().to_string())
        .collect();
    assert_eq!(
        cores,
        [core_form(
            r#"(deduce
                 {:when   #{(?item :grocery/done _)
                            (?item :grocery/name ?name)}
                  :assert #{(?item :grocery/listing
                              {:html [:ul ... (distinct [:li [:button {:on/click (grocery/toggle! {:item ?item})}]
                                                    ?name])]})}
                  :name   :grocery/listing})"#
        )
        .to_string()]
    );
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{GROCERY}\n{MORE}\n{view}"));
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    assert!(
        checked
            .steps()
            .iter()
            .any(|step| matches!(step, Step::Shaped(shaped) if shaped.parts.len() == 2)),
        "{:?}",
        checked.steps()
    );

    let inside = listing("");
    let refused = refusals(&format!("{MORE}\n{inside}"))?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Shape(ShapeError::Unrooted(subject)))]
            if subject == "item"),
        "{inside}: {refused:?}"
    );
    let primitive = r#"(deduce
         {:when   #{(_ claim-one {:the :demo.grocery/name :of ?item :is (text ?name)})
                    (?view = [:ul ... (distinct [:li ?name])])}
          :assert #{(_ claim-one {:the :demo.grocery/listing :of ?item :is {:html ?view}})}})"#;
    let refused = refusals(&format!("{MORE}\n{primitive}"))?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Unsupported(message))]
            if message.starts_with("... (distinct [:li") && message.contains("in the rule's head")),
        "{primitive}: {refused:?}"
    );
    Ok(())
}

/// A view with an element that uses an optional variable, `[:small
/// ?note]`: it expands and resolves to the rule whose head holds its
/// markup, and the written view and its primitive form given as text are
/// kept as one shape. The item with no note has a card without the
/// element that mentions the note: the read of the note is optional, so
/// the row is there without it, and an element that mentions an optional
/// field is drawn once where it has a value and not at all where it has
/// none, as one that mentions a field of cardinality many is drawn once
/// a value (the maintainer, 2026-12-03, `design/macros/gaps.md` rows 8
/// and 63).
#[dialog_common::test]
async fn it_expands_and_resolves_a_view_with_an_optional_element() -> Result<()> {
    let view = r#"(view/html (?item :grocery/card ?view)
                   (?item :grocery/name ?name :grocery/note (option ?note))
                   (?view = [:li ?name (option [:small ?note])]))"#;
    let (expanded, resolved) = phases(view)?;
    assert_eq!(
        expanded,
        core_form(
            r#"(deduce
                 {:when   #{(?item :grocery/name ?name)
                            (?item :grocery/note (option ?note))}
                  :assert #{(?item :grocery/card {:html [:li ?name (option [:small ?note])]})}
                  :name   :grocery/card})"#
        )
    );
    let primitive = r#"(deduce
         {:when   #{(:memory claim-one {:the :demo.grocery/name :of ?item :is (text ?name)})
                    (:memory claim-one {:the :demo.grocery/note :of ?item :is (option (text ?note))})}
          :assert #{(_ claim-one {:the :demo.grocery/card :of ?item
                                  :is {:html [:li ?name (option [:small ?note])]}})}})"#;
    assert_eq!(
        resolved,
        core_form(&primitive.replace("]}})}})", "]}})}\n :name :grocery/card})"))
    );
    let claims: String = phase::read(&format!("{GROCERY}\n{MORE}"))?
        .iter()
        .filter(|form| matches!(form.applies(), Some("concept" | "command")))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let written = rules(&claims, view)?;
    assert_eq!(written.len(), 1, "{written:?}");
    assert_eq!(rules(&claims, primitive)?, written);

    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!("{GROCERY}\n{MORE}\n{view}"))
        .await?;
    notebook
        .submit(
            r#"(assert (item:1 :grocery/name "milk" :grocery/note "oat"))
               (assert (item:2 :grocery/name "eggs"))"#,
        )
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?i :grocery/card {:html ?h}))")
            .await?
            .0,
        [
            r#"(item:1 :grocery/card {:html [:li "milk" [:small "oat"]]})"#,
            r#"(item:2 :grocery/card {:html [:li "eggs"]})"#
        ]
    );
    // The element that mentions the absent note is not drawn, on a page
    // as in the select's value (the maintainer, 2026-12-03,
    // `design/macros/gaps.md` rows 8 and 63).
    let mut page = notebook
        .page(
            "(select (item:2 :grocery/card {:html ?h}))",
            dialog_html::StringHost::default(),
        )
        .await?;
    notebook.frame(&mut page).await?;
    assert_eq!(page.html.host().html(), "<li>eggs</li>");
    Ok(())
}

/// A handler field marked `(option ?note)`, read by `(?item
/// :grocery/note (option ?note))`, sends the command without that field
/// where the read finds nothing, so the command declares it optional,
/// `:note (option text)`: an item with no note sends `{:item item:2}`,
/// one with a note sends it. A command that declares the field required
/// is refused at check, naming the field and the variable, and nothing
/// is installed: a page would have no value to send for it.
#[dialog_common::test]
async fn it_sends_a_handler_field_an_optional_read_leaves_empty_only_where_its_command_declares_it_optional()
-> Result<()> {
    let view = r#"(view/html (?item :grocery/card ?view)
                   (?item :grocery/name ?name :grocery/note (option ?note))
                   (?view = [:li {:onclick (:grocery/annotate! {:item ?item :note (option ?note)})} ?name]))"#;
    let optional = "(concept :grocery/annotate :the demo.grocery/annotate
                      :as {:item entity :note (option text)})";
    let required = "(concept :grocery/annotate :the demo.grocery/annotate
                      :as {:item entity :note text})";

    let refused = refusals(&format!("{MORE}\n{required}\n{view}"))?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Unfilled(kind, command, field, variable))]
            if kind == "click" && command == "grocery/annotate!"
                && field == "note" && variable == "note"),
        "{refused:?}"
    );
    let mut notebook = Notebook::open().await?;
    notebook.submit(GROCERY).await?;
    let installed = notebook
        .submit(&format!("{MORE}\n{required}\n{view}"))
        .await;
    assert!(
        matches!(
            installed.as_ref().map_err(|e| e.downcast_ref::<Error>()),
            Err(Some(Error::Unfilled(..)))
        ),
        "{installed:?}"
    );
    let card = notebook
        .submit("(select (?i :grocery/card {:html ?h}))")
        .await;
    assert!(
        matches!(
            card.as_ref().map_err(|e| e.downcast_ref::<Error>()),
            Err(Some(Error::Undeclared(_)))
        ),
        "nothing of the refused document is installed: {card:?}"
    );

    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!("{GROCERY}\n{MORE}\n{optional}\n{view}"))
        .await?;
    notebook
        .submit(
            r#"(assert (item:1 :grocery/name "milk" :grocery/note "oat"))
               (assert (item:2 :grocery/name "eggs"))"#,
        )
        .await?;
    for (item, sent) in [
        (
            "item:1",
            r#"(:grocery/annotate! {:item item:1 :note "oat"})"#,
        ),
        ("item:2", "(:grocery/annotate! {:item item:2})"),
    ] {
        let mut page = notebook
            .page(
                &format!("(select ({item} :grocery/card {{:html ?h}}))"),
                dialog_html::StringHost::default(),
            )
            .await?;
        notebook.frame(&mut page).await?;
        let command = page.html.fired(&dialog_html::Fired {
            binding: 0,
            data: Vec::new(),
            command: None,
        })?;
        assert_eq!(command.text()?, sent);
    }
    Ok(())
}

/// A variable a required read binds has a value in every row, whatever
/// else reads it optional: `?note`, read `(option ?note)` and read again
/// where a row must hold one, fills a command's required field, and the
/// view is accepted. A row with no note is no row of it.
#[dialog_common::test]
async fn it_sends_a_required_field_a_required_read_binds_though_another_reads_it_optional()
-> Result<()> {
    let view = r#"(view/html (?item :grocery/card ?view)
                   (?item :grocery/name ?name :grocery/note (option ?note))
                   (?item :grocery/note ?note)
                   (?view = [:li {:onclick (:grocery/annotate! {:item ?item :note ?note})} ?name]))"#;
    let required = "(concept :grocery/annotate :the demo.grocery/annotate
                      :as {:item entity :note text})";
    let refused = refusals(&format!("{MORE}\n{required}\n{view}"))?;
    assert!(refused.is_empty(), "{refused:?}");

    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!("{GROCERY}\n{MORE}\n{required}\n{view}"))
        .await?;
    notebook
        .submit(
            r#"(assert (item:1 :grocery/name "milk" :grocery/note "oat"))
               (assert (item:2 :grocery/name "eggs"))"#,
        )
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?i :grocery/card {:html ?h}))")
            .await?
            .0
            .len(),
        1,
        "the item with a note alone has a card"
    );
    Ok(())
}

/// Every name a type has is an attribute's name too, `:entity` of
/// `<tonk-display>` or `:text` of `<tab-title>`: it draws a constant, a
/// row's value and a list of both as any other name does, and changes with
/// the row (#2100).
#[dialog_common::test]
async fn it_draws_an_attribute_named_as_a_type_is() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :page/title :the xyz.page/title :as text)
             (concept :page/size :the xyz.page/size :as natural)
             (concept :page/head :the xyz.page/head :as {:html any})",
        )
        .await?;
    let types = [
        "text",
        "natural",
        "integer",
        "float",
        "boolean",
        "entity",
        "bytes",
        "symbol",
        "natural8",
        "integer128",
        "keyword",
        "any",
        "position",
    ];
    assert!(types.iter().all(|name| phase::is_type_word(name)));
    let (mut attributes, mut drawn) = (String::new(), String::new());
    for (at, name) in types.into_iter().enumerate() {
        let (written, shown) = match at % 4 {
            0 => ("\"fixed\"", "fixed"),
            1 => ("?page", "page:1"),
            2 => ("?size", "3"),
            _ => ("[?title \" – \" ?size]", "Home – 3"),
        };
        attributes += &format!(" :{name} {written}");
        drawn += &format!(" {name}=\"{shown}\"");
    }
    let view = format!(
        "(view/html (?page :page/head ?head)
           (?page :page/title ?title)
           (?page :page/size ?size)
           (?head = [:div [:page-head {{{attributes}}}] [:p {{:text ?title}} ?title]]))"
    );
    notebook.submit(&view).await?;
    notebook
        .submit("(assert (page:1 :page/title \"Home\")) (assert (page:1 :page/size 3))")
        .await?;
    let mut page = notebook
        .page(
            "(select (page:1 :page/head {:html ?head}))",
            dialog_html::StringHost::default(),
        )
        .await?;
    notebook.frame(&mut page).await?;
    let html = |drawn: &str, title: &str| {
        format!("<div><page-head{drawn}></page-head><p text=\"{title}\">{title}</p></div>")
    };
    assert_eq!(page.html.host().html(), html(&drawn, "Home"));

    notebook
        .submit("(assert (page:1 :page/title \"Away\"))")
        .await?;
    notebook.frame(&mut page).await?;
    assert_eq!(
        page.html.host().html(),
        html(&drawn.replace("Home", "Away"), "Away")
    );
    Ok(())
}

/// An attribute's name is a keyword still: text or a variable is none. Nor is
/// the text of a handler's name, whatever its capitals: no page would run it.
#[dialog_common::test]
fn it_refuses_an_attribute_named_by_no_keyword() -> Result<()> {
    for name in [
        "\"text\"",
        "?name",
        "3",
        "\"on/click\"",
        "\"on/Click\"",
        "\"ON/click\"",
        "\"onClick\"",
    ] {
        let refused = refusals(&format!(
            "(view/html (?item :grocery/row ?view)
               (?item :grocery/item {{:name ?name :done ?done}})
               (?view = [:li {{{name} ?done}} ?name]))"
        ))?;
        assert!(
            matches!(
                refused.as_slice(),
                [(_, Error::Refused(said))]
                    if said.contains("an attribute's name is a keyword")
            ),
            "{name}: {refused:?}"
        );
    }
    Ok(())
}

/// A view that places another's whole record, `(?t :page/part ?part)`, in
/// its markup is told which premise and variable, and what to read in its
/// place, in the author's words (#2103); what it is told to write draws.
#[dialog_common::test]
async fn it_says_which_whole_record_markup_places() -> Result<()> {
    let caller = |read: &str| {
        // What may be missing is marked where it is shown too.
        let shown = if read == "(option ?part)" {
            read
        } else {
            "?part"
        };
        format!(
            "(view/html (?page :page/whole ?whole)
               (?page :page/title ?title)
               (?page :page/part {read})
               (?whole = [:div ?title {shown}]))"
        )
    };
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :page/title :the xyz.page/title :as text)
             (concept :page/part :the xyz.page/part :as {:html any})
             (concept :page/whole :the xyz.page/whole :as {:html any})",
        )
        .await?;
    notebook
        .submit(
            "(view/html (?page :page/part ?part)
               (?page :page/title ?title)
               (?part = [:p {:title ?title} ?title]))",
        )
        .await?;
    for read in ["?part", "(option ?part)"] {
        // `submit` also asserts that the message names no variable the
        // compiler made.
        let Err(refused) = notebook.submit(&caller(read)).await else {
            anyhow::bail!("{read} is accepted");
        };
        assert!(
            matches!(
                refused.downcast_ref::<Error>(),
                Some(Error::Shape(ShapeError::WholeInMarkup { premise, variable, member }))
                    if *premise == format!("(?page :page/part {read})")
                        && variable == "part"
                        && member == "{:html ?part}"
            ),
            "{read}: {refused:?}"
        );
    }
    notebook.submit(&caller("{:html ?part}")).await?;
    notebook
        .submit("(assert (page:1 :page/title \"Home\"))")
        .await?;
    let mut page = notebook
        .page(
            "(select (page:1 :page/whole {:html ?whole}))",
            dialog_html::StringHost::default(),
        )
        .await?;
    notebook.frame(&mut page).await?;
    assert_eq!(
        page.html.host().html(),
        "<div>Home<p title=\"Home\">Home</p></div>"
    );
    Ok(())
}

/// A handler that sends another view's whole record or its markup is told
/// which premise and variable, and the member to read in its place, in the
/// author's words and with none of the other view's template (#2103); what
/// it is told to write is accepted, and so is a member of one value.
#[dialog_common::test]
async fn it_says_which_whole_record_a_handler_sends() -> Result<()> {
    let caller = |read: &str| {
        format!(
            "(view/html (?page :page/whole ?whole)
               (?page :page/part {read})
               (?whole = [:button {{:onclick (:page/pick! {{:part ?part}})}} \"Pick\"]))"
        )
    };
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :page/title :the xyz.page/title :as text)
             (concept :page/pick :the xyz.page/pick :as {:part any})
             (concept :page/part :the xyz.page/part :as {:html any :title text})
             (concept :page/whole :the xyz.page/whole :as {:html any})",
        )
        .await?;
    notebook
        .submit(
            "(rule (deduce (?page :page/part {:html [:p {:title ?title} ?title] :title ?title}))
               (?page :page/title ?title))",
        )
        .await?;
    for (read, instead) in [("?part", Some("{:title ?part}")), ("{:html ?part}", None)] {
        let Err(refused) = notebook.submit(&caller(read)).await else {
            anyhow::bail!("{read} is accepted");
        };
        assert!(
            matches!(
                refused.downcast_ref::<Error>(),
                Some(Error::Shape(ShapeError::WholeSent { premise, variable, member }))
                    if *premise == format!("(?page :page/part {read})")
                        && variable == "part"
                        && member.as_deref() == instead
            ),
            "{read}: {refused:?}"
        );
        let said = refused.to_string();
        assert!(!said.contains("[:p"), "{said}");
    }
    notebook.submit(&caller("{:title ?part}")).await?;

    // Where the markup shows the variable too, that is refused first, and the
    // handler once there is markup to show.
    let both = |read: &str| caller(read).replace("\"Pick\"", "?part");
    let Err(refused) = notebook.submit(&both("?part")).await else {
        anyhow::bail!("a record drawn and sent is accepted");
    };
    assert!(
        matches!(
            refused.downcast_ref::<Error>(),
            Some(Error::Shape(ShapeError::WholeInMarkup { premise, variable, member }))
                if premise == "(?page :page/part ?part)"
                    && variable == "part"
                    && member == "{:html ?part}"
        ),
        "{refused:?}"
    );
    let Err(refused) = notebook.submit(&both("{:html ?part}")).await else {
        anyhow::bail!("markup drawn and sent is accepted");
    };
    assert!(
        matches!(
            refused.downcast_ref::<Error>(),
            Some(Error::Shape(ShapeError::WholeSent { premise, variable, member: None }))
                if premise == "(?page :page/part {:html ?part})" && variable == "part"
        ),
        "{refused:?}"
    );
    Ok(())
}

/// What another view puts together is no attribute's value, alone or as a
/// part of one: it is refused at the check by the premise that reads it, with
/// a member to read in its place, and that member is taken. A list of parts,
/// written here or by the other rule, stays a value.
#[dialog_common::test]
async fn it_refuses_the_markup_of_another_view_in_an_attribute() -> Result<()> {
    let held = "(concept :card/title :the xyz.card/title :as text)
         (concept :card/item :the xyz.card/item :as {:html any :title text})
         (concept :card/path :the xyz.card/path :as {:href any})
         (concept :card/page :the xyz.card/page :as {:html any})
         (assert (a:1 :card/title \"T\"))";
    let item = |markup: &str| {
        format!(
            "(rule (deduce (?x :card/item {{:html {markup} :title ?s}})) (?x :card/title ?s))
             (rule (deduce (?x :card/path {{:href [\"/n/\" ?s]}})) (?x :card/title ?s))"
        )
    };
    let page = |read: &str, value: &str| {
        format!(
            "(view/html (?x :card/page ?p) {read}
               (?p = [:ul [:li {{:title {value}}} \"x\"]]))"
        )
    };
    let markups = [
        "[:b ?s]",
        "[:b]",
        "[:b \"x\" ?s]",
        "[:b {:title ?s} ?s]",
        "[:b [:i ?s]]",
    ];
    for markup in markups {
        for value in ["?c", "[\"a \" ?c]"] {
            for read in ["(?x :card/item {:html ?c})", "(?x :card/item ?c)"] {
                let mut notebook = Notebook::open().await?;
                notebook.submit(held).await?;
                notebook.submit(&item(markup)).await?;
                let Err(refused) = notebook.submit(&page(read, value)).await else {
                    anyhow::bail!("{markup} is accepted as {value}, {read}");
                };
                assert!(
                    matches!(
                        refused.downcast_ref::<Error>(),
                        Some(Error::Shape(ShapeError::MarkupInAttribute {
                            premise, variable, attribute, member: Some(member),
                        })) if **premise == *read && **variable == *"c" && **attribute == *"title"
                            && **member == *"{:title ?c}"
                    ),
                    "{markup} as {value}, {read}: {refused:?}"
                );
            }
        }
    }
    // Markup that a rule between the two puts in a list is refused alike.
    for list in ["[\"/n/\" ?c]", "[\"/n/\" [\"a \" ?c]]"] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(held).await?;
        let between = format!(
            "(rule (deduce (?x :card/item {{:html [:b ?s] :title ?s}})) (?x :card/title ?s))
             (rule (deduce (?x :card/path {{:href {list}}})) (?x :card/item {{:html ?c}}))"
        );
        notebook.submit(&between).await?;
        let read = "(?x :card/path {:href ?c})";
        let Err(refused) = notebook.submit(&page(read, "?c")).await else {
            anyhow::bail!("{list} is accepted");
        };
        assert!(
            matches!(
                refused.downcast_ref::<Error>(),
                Some(Error::Shape(ShapeError::MarkupInAttribute {
                    premise, variable, attribute, member: None,
                })) if **premise == *read && **variable == *"c" && **attribute == *"title"
            ),
            "{list}: {refused:?}"
        );
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(held).await?;
    notebook.submit(&item("[:b ?s]")).await?;
    let taken: [(&str, &str, &[&str]); 3] = [
        ("(?x :card/item {:title ?c})", "?c", &["\"T\""]),
        (
            "(?x :card/item {:title ?c})",
            "[\"a \" ?c]",
            &["\"a \"", "\"T\""],
        ),
        ("(?x :card/path {:href ?c})", "?c", &["\"/n/\"", "\"T\""]),
    ];
    for (read, value, shown) in taken {
        notebook.submit(&page(read, value)).await?;
        let (rows, _) = notebook
            .submit("(select (a:1 :card/page {:html ?h}))")
            .await?;
        let said = rows.concat();
        anyhow::ensure!(
            rows.len() == 1 && shown.iter().all(|part| said.contains(part)),
            "{read} as {value}: {rows:?}"
        );
    }
    Ok(())
}

/// A view read under `unless` is a filter as any relation is: the page is
/// there where the other view concludes nothing.
#[dialog_common::test]
async fn it_filters_by_a_view_read_under_unless() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let documents = [
        "(concept :page/title :the xyz.page/title :as text)
         (concept :page/draft :the xyz.page/draft :as boolean)
         (concept :page/part :the xyz.page/part :as {:html any :title text})
         (concept :page/bare :the xyz.page/bare :as {:html any})",
        "(rule (deduce (?page :page/part {:html [:p ?title] :title ?title}))
           (?page :page/title ?title) (?page :page/draft true))",
        "(view/html (?page :page/bare ?bare) (?page :page/title ?title)
           (unless (?page :page/part _)) (?bare = [:p ?title]))",
        r#"(assert (page:1 :page/title "Milk" :page/draft true))
           (assert (page:2 :page/title "Eggs" :page/draft false))"#,
    ];
    for document in documents {
        notebook.submit(document).await?;
    }
    let (rows, _) = notebook
        .submit("(select (?page :page/bare {:html ?html}))")
        .await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(rows[0].contains("Eggs"), "{rows:?}");
    Ok(())
}

/// A handler is the event a page posts, a send of a declared command:
/// one of a command no claim declares is refused at the handler as
/// written, `[:input {:onchange …}]`'s attribute,
/// and so is a fact written as a handler; a view of a short name whose
/// record no claim of the name has is refused naming it.
#[dialog_common::test]
fn it_refuses_what_a_handler_or_a_view_may_not_say() -> Result<()> {
    let view = |handler: &str| {
        format!(
            "(view/html (?item :grocery/row ?view)
               (?item :grocery/item {{:name ?name :done ?done}})
               (?view = [:li [:input {{:onchange {handler}}}] ?name]))"
        )
    };
    // The view is the form after those of the fixture; its markup is the
    // constraint's part 1, and the constraint its item 2.
    let forms = phase::read(GROCERY)?.len();
    let at = vec![Segment::Item(forms), Segment::Item(2)];
    let refused = refusals(&view("(:grocery/untoggle {:item ?item})"))?;
    assert!(
        matches!(refused.as_slice(), [(path, Error::Refused(message))]
            if message.contains("grocery/untoggle") && message.contains("no concept in the channel")
                && *path == [at.clone(), vec![Segment::Item(1), Segment::Item(1),
                                              Segment::Item(1), Segment::Value(0)]].concat()),
        "{refused:?}"
    );
    // A fact written as the handler, naming the entity it writes, is no
    // event a page can post: the command is built where the event fires.
    let refused = refusals(&view("(?item :grocery/toggle! {:item ?item})"))?;
    assert!(
        matches!(refused.as_slice(), [(path, Error::Refused(message))]
            if message.contains("a handler is a send") && *path == at),
        "{refused:?}"
    );
    // A view of a short name no claim declares infers its claim, as a
    // concept does (`tests/inferred.rs`); one whose record no claim of
    // its name has is refused naming it.
    let line = "(view/html (?item :grocery/line ?view)
           (?item :grocery/name ?name)
           (?view = [:li ?name]))";
    assert!(refusals(line)?.is_empty());
    let refused = refusals(&format!(
        "(concept :grocery/line :the demo.grocery/line :as {{:text text}})
         {line}"
    ))?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Refused(message))]
            if message.contains(":grocery/line") && message.contains("no concept")),
        "{refused:?}"
    );
    Ok(())
}

/// A page draws bytes as a select answers them, `[1 2]`, as an element's
/// child, as an attribute's value and as one part of a list of them. It
/// drew the program's own debug text, `Bytes([1, 2])` (#1428). Bytes have no
/// written form, so they are stored as a program stores them.
#[dialog_common::test]
async fn it_draws_bytes_as_an_answer_writes_them() -> Result<()> {
    for value in [Value::Bytes(vec![1, 2]), Value::Record(vec![1, 2])] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(
                r#"(concept :st/v :the xyz.st/v :as any)
                   (concept :st/card :the xyz.st/card :as {:html any})
                   (view/html (?t :st/card ?view)
                     (?t :st/v ?v)
                     (?view = [:p {:title ?v :class ["is " ?v]} ?v]))"#,
            )
            .await?;
        let fact = AttributeStatement {
            the: "xyz.st/v".parse::<dialog_corpus::Relation>()?.into(),
            of: "s:1".parse()?,
            is: value.clone(),
            cardinality: Some(Cardinality::One),
        };
        notebook
            .branch
            .transaction()
            .assert(fact)
            .commit()
            .publish()
            .perform(&notebook.operator)
            .await?;
        notebook.branch.refresh(&notebook.operator).await?;
        let answered = notebook.submit("(select (s:1 :st/v ?v))").await?.0;
        assert_eq!(answered, ["(s:1 :st/v [1 2])"], "{value:?}");
        let mut shown = notebook
            .page(
                "(select (s:1 :st/card {:html ?h}))",
                dialog_html::StringHost::default(),
            )
            .await?;
        notebook.frame(&mut shown).await?;
        assert_eq!(
            shown.html.host().html(),
            r#"<p title="[1 2]" class="is [1 2]">[1 2]</p>"#,
            "{value:?}"
        );
    }
    Ok(())
}

/// What a page draws of each kind of value, as an element's child, as an
/// attribute's value and as one part of a list of them: text as it is, a
/// case of a listing by its name, and a record or a collection as an answer
/// writes it. Never the program's own debug text, which a record was drawn
/// as before (#1428). A truth as an attribute's value is the attribute
/// there with nothing in it, or not there.
#[dialog_common::test]
async fn it_draws_each_kind_of_value_as_it_is_written() -> Result<()> {
    let page = r#"
        (concept :st/v :the xyz.st/v :as any)
        (concept :st/card :the xyz.st/card :as {:html any})
        (view/html (?t :st/card ?view)
          (?t :st/v ?v)
          (?view = [:p {:title ?v :class ["is " ?v]} ?v]))"#;
    let titled = |said: &str| format!(r#"<p title="{said}" class="is {said}">{said}</p>"#);
    for (value, drawn) in [
        (r#""a <b>""#, titled("a &lt;b&gt;")),
        ("3", titled("3")),
        ("-3", titled("-3")),
        ("2.5", titled("2.5")),
        ("true", r#"<p title="" class="is true">true</p>"#.into()),
        ("false", r#"<p class="is false">false</p>"#.into()),
        (":done", titled("done")),
        (":app/done", titled("app/done")),
        ("item:1", titled("item:1")),
        (r#"{:a "good"}"#, titled("{:a &quot;good&quot;}")),
        ("{:a 1 :b {:c [1 2]}}", titled("{:a 1 :b {:c [1 2]}}")),
        ("[1 2]", titled("[1 2]")),
        ("'(1 2)", titled("&#39;(1 2)")),
        ("#{2 1}", titled("#{1 2}")),
        ("{}", titled("{}")),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(page).await?;
        notebook
            .submit(&format!("(assert (s:1 :st/v {value}))"))
            .await?;
        let mut shown = notebook
            .page(
                "(select (s:1 :st/card {:html ?h}))",
                dialog_html::StringHost::default(),
            )
            .await?;
        notebook.frame(&mut shown).await?;
        assert_eq!(shown.html.host().html(), drawn, "{value}");
    }
    Ok(())
}
