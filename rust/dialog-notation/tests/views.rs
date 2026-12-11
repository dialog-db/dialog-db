//! Views in the agreed spelling (`guide/src/definitions.md`, "What Bob
//! wrote"): a `view` expands as a `concept` does, its markup an `=`
//! constraint in `:when`, and a handler in the markup is a send inside a
//! value, resolved through its claim like any other send. Each phase's
//! form, the view read on a branch, its handler taken from the markup
//! and sent, a renamed command, and the refusals.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::phase::{self, Core, Relations};
use dialog_notation::{Analyzer, Error, Segment, Step, Syntax, check};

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
                    Some((kind @ ("claim" | "concept"), _)) => format!("{kind}:‹›"),
                    _ => word.to_string(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

/// The refusals `text` meets after `GROCERY`, each with where it is said.
fn refusals(text: &str) -> Result<Vec<(Vec<Segment>, Error)>> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &format!("{GROCERY}\n{text}"));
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

/// The row view expands to a `deduce` in short names, its markup an `=`
/// constraint in `:when` and the handler in it as written (listing E3);
/// resolved, the handler is the write a send is, its entity derived in
/// `:when`, and the uses record it at its place in the markup.
#[dialog_common::test]
fn it_expands_and_resolves_the_row_view_and_its_handler() -> Result<()> {
    let view = form(GROCERY, "view")?;
    let step = phase::expand_once(&view)
        .map_err(|(_, error)| error)?
        .expect("a step");
    assert_eq!(step.rule, "view");
    let [deduce] = step.forms().try_into().expect("one form");
    assert_eq!(
        deduce,
        core_form(
            r#"(deduce
                 {:when        #{(?item :grocery/item {:name ?name :done ?done})
                                 (?view = [:li
                                           [:input {:type "checkbox" :checked ?done
                                                    :onchange (:grocery/toggle {:item ?item})}]
                                           ?name])}
                  :assert      #{(?item :grocery/row {:html ?view})}
                  :name        :grocery/row
                  :description "An item as a line of the list."})"#
        )
    );
    let core = phase::expand(&view)
        .map_err(|(_, error)| error)?
        .expect("a core form");
    let resolved = phase::resolve(&core, &relations(GROCERY)?).map_err(|(_, error)| error)?;
    assert_eq!(
        resolved.primitive.form(),
        core_form(
            r#"(deduce
                 {:when   #{(_ claim/many
                              {:the :demo.grocery/item :of ?item
                               :is {:name (text ?name) :done (boolean ?done) ... _}})
                            (?view = [:li
                                      [:input {:type "checkbox" :checked ?done
                                               :onchange (:control claim/many
                                                           {:the :demo.grocery/toggle
                                                            :of ?invocation
                                                            :is {:item ?item}})}]
                                      ?name])
                            ({:relation :demo.grocery/toggle :payload {:item ?item}} entity/from ?invocation)}
                  :assert #{(_ claim/many {:the :demo.grocery/row :of ?item :is {:html ?view}})}
                  :name        :grocery/row
                  :description "An item as a line of the list."})"#
        )
    );
    assert_eq!(
        uses(&resolved),
        [
            "{:name :grocery/item :refers claim:‹› :produced [:when 0]}",
            "{:name :grocery/toggle :refers claim:‹› :produced [:when 1 2 1 1 :onchange]}",
            "{:name :grocery/toggle :refers claim:‹› :produced [:when 2]}",
            "{:name :grocery/row :refers claim:‹› :produced [:assert 0]}",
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

/// The rules `text` compiles to, by their entities, after `claims`.
fn rules(claims: &str, text: &str) -> Result<Vec<String>> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &format!("{claims}\n{text}"));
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
            _ => None,
        })
        .collect())
}

/// The row view's primitive form, given as text, compiles to the rule
/// the written view compiles to.
#[dialog_common::test]
fn it_compiles_the_primitive_row_view_to_the_rule_of_the_written_one() -> Result<()> {
    let claims: String = phase::read(GROCERY)?
        .iter()
        .filter(|form| matches!(form.applies(), Some("claim" | "command")))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let written = rules(&claims, &form(GROCERY, "view")?.to_string())?;
    assert_eq!(written.len(), 1, "{written:?}");
    assert!(written[0].starts_with("deduce rule:"), "{written:?}");
    let primitive = rules(
        &claims,
        r#"(deduce
             {:when   #{(_ claim/many
                          {:the :demo.grocery/item :of ?item
                           :is {:name (text ?name) :done (boolean ?done) ... _}})
                        (?view = [:li
                                  [:input {:type "checkbox" :checked ?done
                                           :onchange (:control claim/many
                                                       {:the :demo.grocery/toggle
                                                        :of ?invocation
                                                        :is {:item ?item}})}]
                                  ?name])
                        ({:relation :demo.grocery/toggle :payload {:item ?item}} entity/from ?invocation)}
              :assert #{(_ claim/many {:the :demo.grocery/row :of ?item :is {:html ?view}})}})"#,
    )?;
    assert_eq!(primitive, written);
    Ok(())
}

/// The row of `item`, as `(select …)` reports it.
async fn row(notebook: &mut Notebook, item: &str) -> Result<String> {
    let found = notebook
        .submit("(select (?i :grocery/row {:html ?h}))")
        .await?
        .0;
    found
        .into_iter()
        .find(|row| row.starts_with(&format!("(demo.grocery {item} ")))
        .ok_or_else(|| anyhow::anyhow!("no row of {item}"))
}

/// The markup a row reports: the value of its `:html`.
fn markup(row: &str) -> Syntax {
    let Syntax::Application(_, operand) = one(row) else {
        panic!("{row} is no row");
    };
    let Some(Syntax::Map(entries)) = operand.terms.get("row") else {
        panic!("{row} has no record");
    };
    entries
        .iter()
        .find_map(|(key, value)| (key == &Syntax::Reference("html".into())).then(|| value.clone()))
        .expect("an :html")
}

/// The row view on a branch: two items, each row's markup exact, its
/// handler the toggle of that item under the invocation the send of it
/// derives. The handler taken from item:1's markup and sent toggles
/// item:1 alone, and the row read again shows it.
#[dialog_common::test]
async fn it_reads_the_row_view_and_toggles_an_item_through_its_handler() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(GROCERY).await?;
    notebook
        .submit(
            r#"(item:1 :grocery/name "milk" :grocery/done false)
               (item:2 :grocery/name "eggs" :grocery/done true)"#,
        )
        .await?;
    // The entity a handler holds is the invocation `(:grocery/toggle
    // {:item …})` derives: the same for a row and for a send.
    let milk = r#"(demo.grocery item:1 row: {:html [:li [:input {:checked false :onchange {:claim :many :in :control :is {:item item:1} :of id:2GTqegQoHRKazhLCqPxexbi1FR79Ug3j4YR2sYzpYMYE :the :demo.grocery/toggle} :type "checkbox"}] "milk"]})"#;
    let eggs = r#"(demo.grocery item:2 row: {:html [:li [:input {:checked true :onchange {:claim :many :in :control :is {:item item:2} :of id:C5bZttZ1D8CCmjPxBJXvL8sr3p7f4erP4rxi1238H5iH :the :demo.grocery/toggle} :type "checkbox"}] "eggs"]})"#;
    assert_eq!(row(&mut notebook, "item:1").await?, milk);
    assert_eq!(row(&mut notebook, "item:2").await?, eggs);

    let [handler] = phase::handler::handlers(&markup(milk))
        .try_into()
        .expect("one handler");
    assert_eq!(
        handler.form(),
        one("(:control claim/many {:the :demo.grocery/toggle \
               :of id:2GTqegQoHRKazhLCqPxexbi1FR79Ug3j4YR2sYzpYMYE :is {:item item:1}})")
    );
    let send = phase::handler::send(&handler)?;
    assert_eq!(
        send.form(),
        core_form(
            r#"(induce {:when #{({:relation :demo.grocery/toggle :payload {:item item:1}} entity/from ?invocation)}
                        :assert #{(:control claim/many {:the :demo.grocery/toggle :of ?invocation
                                                        :is {:item item:1}})}})"#
        )
    );
    // The send is the one the toggle written as data resolves to.
    let written = phase::resolve(
        &phase::expand(&one("(:grocery/toggle {:item item:1})"))
            .map_err(|(_, error)| error)?
            .expect("a core form"),
        &relations(GROCERY)?,
    )
    .map_err(|(_, error)| error)?;
    // The rule that sends names its variable apart, `?invocation[0]`.
    assert_eq!(
        written
            .primitive
            .form()
            .to_string()
            .replace("?invocation[0]", "?invocation"),
        send.form().to_string()
    );

    let (_, said) = notebook.submit(&send.form().to_string()).await?;
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(
        row(&mut notebook, "item:1").await?,
        milk.replace(":checked false", ":checked true")
    );
    assert_eq!(row(&mut notebook, "item:2").await?, eggs);
    assert_eq!(
        notebook.submit("(select (?i :grocery/done ?d))").await?.0,
        [
            "(demo.grocery item:1 done: true)",
            "(demo.grocery item:2 done: true)"
        ]
    );
    Ok(())
}

/// The row of item:1 drawn by `dialog-html` on its wire host: the ops a
/// page is sent, and the id of the one event bound, the checkbox's
/// `change`.
fn drawn(
    row: &str,
) -> Result<(
    dialog_html::markup::Markup<dialog_html::wire::WireHost>,
    Vec<dialog_html::wire::WireOp>,
)> {
    let mut drawn = dialog_html::markup::Markup::new(dialog_html::wire::WireHost::new());
    drawn.draw(&markup(row))?;
    let ops = drawn.host_mut().take();
    Ok((drawn, ops))
}

/// The grocery row end to end through `dialog-html`, with no browser:
/// the row view read on a branch, its markup drawn on the wire host, the
/// checkbox's handler crossing to the page as a binding of `change` with
/// an id and nothing of the command, the event the page sends back for
/// it, `Fired` of that id, turned by the mount into the handler's fact,
/// sent by `phase::handler::send`, and the item read toggled. A handler
/// changed after the rule built it, its payload naming another item, is
/// drawn and fired the same way and refused as `Error::Forged` where it
/// is sent, and nothing is written.
#[dialog_common::test]
async fn it_toggles_an_item_through_the_event_dialog_html_posts_for_its_row() -> Result<()> {
    use dialog_html::wire::WireOp;
    use dialog_html::{Binding, Fired, HtmlNode};

    let mut notebook = Notebook::open().await?;
    notebook.submit(GROCERY).await?;
    notebook
        .submit(
            r#"(item:1 :grocery/name "milk" :grocery/done false)
               (item:2 :grocery/name "eggs" :grocery/done true)"#,
        )
        .await?;
    let milk = row(&mut notebook, "item:1").await?;
    let (page, ops) = drawn(&milk)?;
    let change = Binding {
        kind: "change".into(),
        binding: 0,
        reads: Vec::new(),
        prevent_default: false,
        stop_propagation: false,
    };
    assert_eq!(
        ops,
        [
            WireOp::Begin { version: 3 },
            WireOp::Create {
                id: 0,
                node: HtmlNode::Element {
                    tag: "li".into(),
                    attributes: Vec::new(),
                    events: Vec::new(),
                },
            },
            WireOp::Create {
                id: 1,
                node: HtmlNode::Element {
                    tag: "input".into(),
                    attributes: vec![
                        ("checked".into(), None),
                        ("type".into(), Some("checkbox".into())),
                    ],
                    events: vec![change],
                },
            },
            WireOp::Place {
                id: 1,
                parent: Some(0),
                before: None,
            },
            WireOp::Create {
                id: 2,
                node: HtmlNode::Text("milk".into()),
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
    let handler = page.fired(&Fired {
        binding: 0,
        data: Vec::new(),
    })?;
    let send = phase::handler::send(&handler)?;
    let (_, said) = notebook.submit(&send.form().to_string()).await?;
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(
        notebook.submit("(select (?i :grocery/done ?d))").await?.0,
        [
            "(demo.grocery item:1 done: true)",
            "(demo.grocery item:2 done: true)"
        ]
    );

    // The row's handler changed after the rule built it: its payload names
    // item:2 under item:1's invocation.
    let forged = milk.replace(":is {:item item:1}", ":is {:item item:2}");
    assert_ne!(forged, milk);
    let (page, _) = drawn(&forged)?;
    let handler = page.fired(&Fired {
        binding: 0,
        data: Vec::new(),
    })?;
    let refused = phase::handler::send(&handler);
    assert!(
        matches!(&refused, Err(Error::Forged(fact)) if fact.contains("item:2")),
        "{refused:?}"
    );
    assert_eq!(
        notebook.submit("(select (?i :grocery/done ?d))").await?.0,
        [
            "(demo.grocery item:1 done: true)",
            "(demo.grocery item:2 done: true)"
        ]
    );
    Ok(())
}

/// A handler whose entity is not the one its payload derives, changed
/// after the rule built it, is refused as forged where it is sent.
#[dialog_common::test]
fn it_refuses_a_handler_whose_entity_its_payload_does_not_derive() -> Result<()> {
    let markup = one(
        "[:input {:onchange {:claim :many :in :control :is {:item item:2} \
           :of id:2GTqegQoHRKazhLCqPxexbi1FR79Ug3j4YR2sYzpYMYE :the :demo.grocery/toggle}}]",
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

/// A handler is a command: what a row's handler writes is in the
/// control layer, through `claim/many`, under the attribute its entity
/// is derived from. A handler record edited after the rule built it to
/// write into another layer, through another selector, or another
/// attribute, its entity left as built, is refused where it is sent,
/// and nothing is written.
#[dialog_common::test]
async fn it_refuses_a_handler_edited_to_another_layer_selector_or_attribute() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(GROCERY).await?;
    notebook
        .submit(r#"(item:1 :grocery/name "milk" :grocery/done false)"#)
        .await?;
    let milk = row(&mut notebook, "item:1").await?;
    for (from, to, said) in [
        (":in :control", ":in :active", "(:active claim/many"),
        (":claim :many", ":claim :one", "(:control claim/one"),
        (
            ":the :demo.grocery/toggle",
            ":the :demo.grocery/done",
            ":the :demo.grocery/done",
        ),
    ] {
        assert!(milk.contains(from), "{milk}");
        let edited = milk.replace(from, to);
        let [handler] = phase::handler::handlers(&markup(&edited))
            .try_into()
            .expect("one handler");
        let refused = phase::handler::send(&handler);
        assert!(
            matches!(&refused, Err(Error::Forged(fact)) if fact.contains(said)),
            "{to}: {refused:?}"
        );
    }
    assert_eq!(
        notebook.submit("(select (?i :grocery/done ?d))").await?.0,
        ["(demo.grocery item:1 done: false)"]
    );
    Ok(())
}

/// The command's short name changed in its claim and in the document:
/// the handler resolves to the same attribute, and the uses record the
/// handler under the name written.
#[dialog_common::test]
fn it_resolves_a_handler_of_a_renamed_command_to_the_same_attribute() -> Result<()> {
    let renamed = GROCERY.replace(":grocery/toggle", ":grocery/check");
    assert!(renamed.contains("(command (:grocery/check {:item entity})"));
    assert!(renamed.contains(":onchange (:grocery/check {:item ?item})"));
    let resolve = |text: &str| -> Result<phase::Resolved> {
        let core = phase::expand(&form(text, "view")?)
            .map_err(|(_, error)| error)?
            .expect("a core form");
        phase::resolve(&core, &relations(text)?).map_err(|(_, error)| error.into())
    };
    let (before, after) = (resolve(GROCERY)?, resolve(&renamed)?);
    assert_eq!(after.primitive.form(), before.primitive.form());
    assert_eq!(
        uses(&after)[1],
        "{:name :grocery/check :refers claim:‹› :produced [:when 1 2 1 1 :onchange]}"
    );
    assert_ne!(after.uses[1].refers, before.uses[1].refers);
    Ok(())
}

/// Claims a view of the grocery list may conclude into, and a note an
/// item may have.
const MORE: &str = r#"(claim (:grocery/note text) {:the :demo.grocery/note :cardinality :one})
(claim (:grocery/card {:html any}) {:the :demo.grocery/card :cardinality :many})
(claim (:grocery/listing {:html any}) {:the :demo.grocery/listing :cardinality :many})"#;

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

/// A view whose markup repeats, `(... X)`, is two rules (`prelude.clj`,
/// `repeat`; the list end to end is `tests/lists.rs`): one folds a row
/// for each match of what the repeat reads into a list, a handler in the
/// row sent from it, its invocation derived there; the other draws the
/// markup with the list where the repeat stood. Each resolves through the
/// claims, the rows' to the claim the split declares. A view whose
/// subject only the repeat reads could not be drawn with no row, and is
/// refused, `Unsupported`, where it is expanded; a primitive form holding
/// a repeat, which writes the two rules itself, where it is compiled. A
/// page, a query, repeats markup (`tests/pages.rs`).
#[dialog_common::test]
fn it_splits_a_view_that_repeats_and_refuses_one_it_cannot_split() -> Result<()> {
    let listing = |outside: &str| {
        format!(
            r#"(view (?item :grocery/listing {{:html ?view}})
                 {outside}
                 (?item :grocery/name ?name)
                 (?view = [:ul (... [:li [:button {{:onclick (:grocery/toggle {{:item ?item}})}}]
                                         ?name])]))"#
        )
    };
    let view = listing("(?item :grocery/done _)");
    let cores = phase::expand_all(&one(&view)).map_err(|(_, error)| error)?;
    // Declaring the view declares the relation its rows are folded
    // into, `:dialog.view/rows`, as the document would.
    let relations = relations(&format!("{GROCERY}\n{MORE}\n{view}"))?;
    let resolved = cores
        .iter()
        .map(|core| {
            phase::resolve(core, &relations)
                // Untagged: what the template names apart, `?row[0]`,
                // does not read back as text.
                .map(|resolved| resolved.primitive.form().to_string().replace("[0]", ""))
                .map_err(|(_, error)| error)
        })
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        resolved,
        [
            core_form(
                r#"(deduce
                     {:when   #{(_ claim/one {:the :demo.grocery/name :of ?item :is (text ?name)})
                                (?row = [:li [:button {:onclick (:control claim/many
                                                                     {:the :demo.grocery/toggle
                                                                      :of ?invocation
                                                                      :is {:item ?item}})}]
                                            ?name])
                                ({:view :grocery/listing :of ?item} entity/from ?listed)
                                ({:relation :demo.grocery/toggle :payload {:item ?item}} entity/from ?invocation)}
                      :assert #{(_ claim/one {:the :dialog.view/rows :of ?listed
                                              :is (list ?row by: ?row)})}})"#
            )
            .to_string(),
            core_form(
                r#"(deduce
                     {:when   #{(_ claim/one {:the :demo.grocery/done :of ?item :is (boolean _)})
                                (?view = [:ul ?rows])
                                ({:view :grocery/listing :of ?item} entity/from ?listed)
                                (_ claim/one {:the :dialog.view/rows :of ?listed :is (option ?found)})
                                (?none = [])
                                ({:source ?found :fallback ?none} coalesce ?rows)}
                      :assert #{(_ claim/many {:the :demo.grocery/listing :of ?item :is {:html ?view}})}
                      :name   :grocery/listing})"#
            )
            .to_string(),
        ]
    );

    let inside = listing("");
    let refused = refusals(&format!("{MORE}\n{inside}"))?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Unsupported(message))]
            if message.starts_with("(... [:li") && message.contains("only inside the repeat")),
        "{inside}: {refused:?}"
    );
    let primitive = r#"(deduce
         {:when   #{(_ claim/one {:the :demo.grocery/name :of ?item :is (text ?name)})
                    (?view = [:ul (... [:li [:button {:onclick (:control claim/many
                                                                 {:the :demo.grocery/toggle
                                                                  :of ?invocation
                                                                  :is {:item ?item}})}]
                                            ?name])])
                    ({:relation :demo.grocery/toggle :payload {:item ?item}} entity/from ?invocation)}
          :assert #{(_ claim/many {:the :demo.grocery/listing :of ?item :is {:html ?view}})}})"#;
    let refused = refusals(&format!("{MORE}\n{primitive}"))?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Unsupported(message))]
            if message.starts_with("(... [:li") && message.contains("(list ?row by: ?position)")),
        "{primitive}: {refused:?}"
    );
    Ok(())
}

/// A view with an element that uses an optional variable, `[:small
/// ?note]`: it expands and resolves as written, and the written view and
/// its primitive form given as text compile to one rule. Stored, the
/// element is not left out where the variable has no value: Dialog-DB
/// builds a list of what its items are, and an item holding a variable
/// with no value makes no list (`Pattern::build`,
/// `rust/dialog-query/src/pattern.rs:419`; only a record's member is left
/// out where it is absent), so the item with no note has no card at all.
/// A page, a query, leaves the element out (`tests/pages.rs`).
#[dialog_common::test]
async fn it_expands_and_resolves_a_view_with_an_optional_element() -> Result<()> {
    let view = r#"(view (?item :grocery/card {:html ?view})
                   (?item :grocery/name ?name :grocery/note (option ?note))
                   (?view = [:li ?name [:small ?note]]))"#;
    let (expanded, resolved) = phases(view)?;
    assert_eq!(
        expanded,
        core_form(
            r#"(deduce
                 {:when   #{(?item :grocery/name ?name)
                            (?item :grocery/note (option ?note))
                            (?view = [:li ?name [:small ?note]])}
                  :assert #{(?item :grocery/card {:html ?view})}
                  :name   :grocery/card})"#
        )
    );
    let primitive = r#"(deduce
         {:when   #{(_ claim/one {:the :demo.grocery/name :of ?item :is (text ?name)})
                    (_ claim/one {:the :demo.grocery/note :of ?item :is (option (text ?note))})
                    (?view = [:li ?name [:small ?note]])}
          :assert #{(_ claim/many {:the :demo.grocery/card :of ?item :is {:html ?view}})}})"#;
    assert_eq!(
        resolved,
        core_form(&primitive.replace("}})}})", "}})}\n :name :grocery/card})"))
    );
    let claims: String = phase::read(&format!("{GROCERY}\n{MORE}"))?
        .iter()
        .filter(|form| matches!(form.applies(), Some("claim" | "command")))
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
            r#"(item:1 :grocery/name "milk" :grocery/note "oat")
               (item:2 :grocery/name "eggs")"#,
        )
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?i :grocery/card {:html ?h}))")
            .await?
            .0,
        [r#"(demo.grocery item:1 card: {:html [:li "milk" [:small "oat"]]})"#]
    );
    Ok(())
}

/// A handler is a send like any other: one of a relation no claim
/// declares is refused at the handler as written, and one that names the
/// entity it writes is a write like any; a view of a short name whose
/// record no claim of the name has is refused naming it.
#[dialog_common::test]
fn it_refuses_what_a_handler_or_a_view_may_not_say() -> Result<()> {
    let view = |handler: &str| {
        format!(
            "(view (?item :grocery/row {{:html ?view}})
               (?item :grocery/item {{:name ?name :done ?done}})
               (?view = [:li [:input {{:onchange {handler}}}] ?name]))"
        )
    };
    // The view is the 7th form after the 7 of the fixture; its markup is
    // the constraint's part 1, the `[:input …]` its item 1, the
    // attributes its item 1, and `:onchange` their value 0.
    let at = |form: usize| {
        vec![
            Segment::Item(form),
            Segment::Item(2),
            Segment::Item(1),
            Segment::Item(1),
            Segment::Item(1),
            Segment::Value(0),
        ]
    };
    let forms = phase::read(GROCERY)?.len();
    let refused = refusals(&view("(:grocery/untoggle {:item ?item})"))?;
    assert!(
        matches!(refused.as_slice(), [(path, Error::Undeclared(name))]
            if name == ":grocery/untoggle" && path.starts_with(&at(forms))),
        "{refused:?}"
    );
    let refused = refusals(&view("(?item :grocery/toggle {:item ?item})"))?;
    assert!(refused.is_empty(), "{refused:?}");
    // A view of a short name no claim declares infers its claim, as a
    // concept does (`tests/inferred.rs`); one whose record no claim of
    // its name has is refused naming it.
    let line = "(view (?item :grocery/line {:html ?view})
           (?item :grocery/name ?name)
           (?view = [:li ?name]))";
    assert!(refusals(line)?.is_empty());
    let refused = refusals(&format!(
        "(claim (:grocery/line {{:text text}}) {{:the :demo.grocery/line :cardinality :many}})
         {line}"
    ))?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Refused(message))]
            if message.contains(":grocery/line") && message.contains("no claim")),
        "{refused:?}"
    );
    Ok(())
}
