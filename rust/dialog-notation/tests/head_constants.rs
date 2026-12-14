//! A constant in a head, as Datalog has it (the maintainer, 2026-12-01:
//! "Constraints in heads should be allowed is so common in datalog we
//! can't not support it and we should fix support for it"). Each test
//! states the standard behaviour: a rule whose head holds a constant
//! concludes it; several rules of one head are a union; an ask with a
//! constant selects; an ask with a variable binds it. Definitions of one
//! concept name are sources of one relation (A1): a constant in their
//! heads tells them apart, a read giving it answers the definitions it
//! fits, and one leaving it free answers them all (`tests/signature.rs`
//! has the rest). A rule is a rule, a concept is a concept: nothing here
//! is a feature of views.
#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Step, check};
use dialog_query::DeductiveRule;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The report of a document.
async fn report(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(text).await?.0)
}

/// Two things, one of size 3 and one of size 30.
const SIZES: &str = r#"
    (concept (thing ?x size: ?n)
      (xyz.thing/size of: ?x is: ?n as: :integer cardinality: :one))
    (assert (xyz.thing/size of: thing:a is: 3 as: :integer cardinality: :one))
    (assert (xyz.thing/size of: thing:b is: 30 as: :integer cardinality: :one))
"#;

/// A notebook holding `SIZES` and `document`.
async fn holding(document: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open_with(session::renderers()).await?;
    notebook.submit(SIZES).await?;
    notebook.submit(document).await?;
    Ok(notebook)
}

/// The rule of (a): a small thing is `:small`.
const SMALL: &str = r#"
    (rule (thing/kind ?x is: :small)
      (xyz.thing/size of: ?x is: ?n as: :integer cardinality: :one)
      (< ?n : 10))
"#;

/// (a) A rule whose head has a constant on a field concludes it: a read
/// with a variable binds it, a read with the constant selects, a read
/// with another constant answers nothing.
#[dialog_common::test]
async fn it_concludes_the_constant_in_a_rules_head() -> Result<()> {
    let mut notebook = holding(SMALL).await?;
    assert_eq!(
        report(&mut notebook, "(select (thing/kind ?x is: ?k))").await?,
        vec!["(thing/kind thing:a is: :small)"]
    );
    assert_eq!(
        report(&mut notebook, "(select (thing/kind ?x is: :small))").await?,
        vec!["(thing/kind thing:a is: :small)"]
    );
    assert_eq!(
        report(&mut notebook, "(select (thing/kind ?x is: :large))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// (a), a concept's head: a rule concluding a declared concept with a
/// constant on one of its fields. A concept's rows are shown under its
/// domain, `xyz.kind`, as they are with no rule at all.
#[dialog_common::test]
async fn it_concludes_the_constant_in_a_concepts_head() -> Result<()> {
    let mut notebook = holding(
        r#"
        (concept (kind ?x class: ?k)
          (xyz.kind/class of: ?x is: ?k as: :entity cardinality: :one))
        (rule (kind ?x class: :small)
          (xyz.thing/size of: ?x is: ?n as: :integer cardinality: :one)
          (< ?n : 10))
        "#,
    )
    .await?;
    assert_eq!(
        report(&mut notebook, "(select (kind ?x class: ?k))").await?,
        vec!["(xyz.kind thing:a class: :small)"]
    );
    assert_eq!(
        report(&mut notebook, "(select (kind ?x class: :small))").await?,
        vec!["(xyz.kind thing:a class: :small)"]
    );
    assert_eq!(
        report(&mut notebook, "(select (kind ?x class: :large))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// (b) Two rules for one head that differ by its constant are a union,
/// and a read with one constant answers that rule's rows alone.
#[dialog_common::test]
async fn it_unites_the_rules_of_one_head_that_differ_by_a_constant() -> Result<()> {
    let mut notebook = holding(&format!(
        "{SMALL}
        (rule (thing/kind ?x is: :large)
          (xyz.thing/size of: ?x is: ?n as: :integer cardinality: :one)
          (>= ?n : 10))"
    ))
    .await?;
    assert_eq!(
        report(&mut notebook, "(select (thing/kind ?x is: ?k))").await?,
        vec![
            "(thing/kind thing:a is: :small)",
            "(thing/kind thing:b is: :large)"
        ]
    );
    assert_eq!(
        report(&mut notebook, "(select (thing/kind ?x is: :large))").await?,
        vec!["(thing/kind thing:b is: :large)"]
    );
    Ok(())
}

/// The query of (c): a parameter name for each thing, for the terminal.
/// The claim of a thing's size, which a concept reads, and the kind of
/// a small thing, `:small`, as a concept.
const KIND: &str = r#"
    (claim (:thing/size integer) :xyz.thing/size)
    (concept (?x :thing/kind {:is :small})
      (?x :thing/size ?n)
      (?n < 10))
"#;

/// The concept of (c): a label for each thing, for the terminal.
const TUI: &str = r#"
    (concept (?x :thing/label* {:display :tui :label ?l})
      (?x :thing/kind {:is ?l}))
"#;

/// (c) A constant on a concept's field that is no attribute's value,
/// read with that constant, with a variable, with another constant, and
/// left out.
#[dialog_common::test]
async fn it_answers_a_concepts_head_constant_however_it_is_read() -> Result<()> {
    let mut notebook = holding(&format!("{KIND}{TUI}")).await?;
    let small = "(concept.thing thing:a label: {:display :tui :label :small})";
    assert_eq!(
        report(
            &mut notebook,
            "(select (?x :thing/label* {:display :tui :label ?l}))"
        )
        .await?,
        vec![small]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (?x :thing/label* {:display ?d :label ?l}))"
        )
        .await?,
        vec![small]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (?x :thing/label* {:display :gui :label ?l}))"
        )
        .await?,
        Vec::<String>::new()
    );
    assert_eq!(
        report(&mut notebook, "(select (?x :thing/label* {:label ?l}))").await?,
        vec![small]
    );
    Ok(())
}

/// The second definition of (d): the label for the browser says the
/// thing is sized, a keyword as the terminal's label is, so the two
/// definitions give one record (`Error::Unlike` refuses two that type
/// `:label` apart).
const GUI: &str = r#"
    (concept (?x :thing/label* {:display :gui :label ?l})
      (?x :thing/size _)
      (?l = :sized))
"#;

/// The reads of (d), and what each answers when both definitions stand:
/// each display its own definition's rows, and a read that leaves the
/// display a variable both definitions' rows.
async fn asks_both(notebook: &mut Notebook) -> Result<()> {
    let small = "(concept.thing thing:a label: {:display :tui :label :small})";
    let sized = [
        "(concept.thing thing:a label: {:display :gui :label :sized})",
        "(concept.thing thing:b label: {:display :gui :label :sized})",
    ];
    assert_eq!(
        report(
            notebook,
            "(select (?x :thing/label* {:display :tui :label ?l}))"
        )
        .await?,
        vec![small]
    );
    assert_eq!(
        report(
            notebook,
            "(select (?x :thing/label* {:display :gui :label ?l}))"
        )
        .await?,
        sized
    );
    assert_eq!(
        report(
            notebook,
            "(select (?x :thing/label* {:display ?d :label ?l}))"
        )
        .await?,
        vec![sized[0], small, sized[1]]
    );
    Ok(())
}

/// (d) Two definitions of one starred name whose heads differ by a
/// constant are two sources of one relation, side by side, in one
/// document.
#[dialog_common::test]
async fn it_keeps_two_definitions_of_a_concept_in_one_document() -> Result<()> {
    let mut notebook = holding(&format!("{KIND}{TUI}{GUI}")).await?;
    asks_both(&mut notebook).await
}

/// (d), across documents: the second does not replace the first.
#[dialog_common::test]
async fn it_keeps_two_definitions_of_a_concept_across_documents() -> Result<()> {
    let mut notebook = holding(&format!("{KIND}{TUI}")).await?;
    notebook.submit(GUI).await?;
    asks_both(&mut notebook).await
}

/// (e) A read's constant on a concept's subject selects, also where the
/// subject is no thing: two windows read apart answer apart.
#[dialog_common::test]
async fn it_selects_by_an_asks_constant_on_a_label() -> Result<()> {
    let mut notebook = holding(
        r#"
        (assert (xyz.window/width of: window:1 is: 1 as: :integer cardinality: :one))
        (assert (xyz.window/width of: window:2 is: 2 as: :integer cardinality: :one))
        (claim (:window/width integer) :xyz.window/width)
        (concept (?w :window/page ?p)
          (?w :window/width ?p))
        "#,
    )
    .await?;
    assert_eq!(
        report(&mut notebook, "(select (window:2 :window/page ?p))").await?,
        vec!["(concept.window window:2 page: 2)"]
    );
    assert_eq!(
        report(&mut notebook, "(select (window:1 :window/page ?p))").await?,
        vec!["(concept.window window:1 page: 1)"]
    );
    Ok(())
}

/// The card of (f) and of (d) through a read: a concept passing its own
/// `:display ?d` down to the label it reads.
const CARD: &str = r#"
    (concept (?x :thing/card* {:display ?d :card {:label ?l}})
      (?x :thing/label* {:display ?d :label ?l}))
"#;

/// (f) A head variable bound only by a read of a concept whose head has
/// a constant there: the card's `:display ?d` is the label's constant,
/// or the reader's.
#[dialog_common::test]
async fn it_threads_a_head_constant_through_a_call() -> Result<()> {
    let mut notebook = holding(&format!("{KIND}{TUI}{CARD}")).await?;
    let small = "(concept.thing thing:a card: {:card {:label :small} :display :tui})";
    assert_eq!(
        report(
            &mut notebook,
            "(select (?x :thing/card* {:display ?d :card ?c}))"
        )
        .await?,
        vec![small]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (?x :thing/card* {:display :tui :card ?c}))"
        )
        .await?,
        vec![small]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (?x :thing/card* {:display :gui :card ?c}))"
        )
        .await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// (g) A rule with a constant in its head is stored as it is: read back
/// from its bytes it is the same rule, of the same bytes, and it commits
/// (each test above commits one).
#[dialog_common::test]
fn it_stores_a_rule_with_a_head_constant_as_it_is() -> Result<()> {
    let checked = check(
        &mut Analyzer::new()?.with_policies(dialog_html::policies()),
        &format!("{SIZES}{SMALL}"),
    );
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let rules: Vec<&DeductiveRule> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(&**rule),
            _ => None,
        })
        .collect();
    assert!(!rules.is_empty(), "{:?}", checked.steps());
    for rule in rules {
        let bytes = rule.encode();
        let read = DeductiveRule::decode(&bytes).map_err(anyhow::Error::msg)?;
        assert_eq!(read.this(), rule.this());
        assert_eq!(read.encode(), bytes);
    }
    Ok(())
}

/// Two rules of `thing/label`, written as `word`, both for `thing:a`:
/// the terminal's parameter name `:small` and the browser's, the size 3.
fn one_entity(word: &str) -> String {
    format!(
        "{SMALL}
        ({word} (thing/label ?x is: ?l display: :tui)
          (thing/kind ?x is: ?l))
        ({word} (thing/label ?x is: ?l display: :gui)
          (xyz.thing/size of: ?x is: ?l as: :integer cardinality: :one)
          (< ?l : 10))"
    )
}

/// (b), one entity, rules, a plain field: `display:` is an independent
/// attribute of the entity, so two rules giving `thing:a` two values of
/// it, and two of `is:`, read back as every pairing of them. That is
/// the meaning of a plain field, kept by the decision of 2026-12-01
/// (`design/macros/design-row-identity.md`, rule 5): a variant that
/// tells rows apart is written as a key, `(display ?i variant: ?d …)`
/// over `xyz.display/?d`, pinned in `tests/keyed.rs`. Not a defect to
/// fix here.
#[dialog_common::test]
async fn it_reads_a_plain_field_of_two_rules_as_independent_attributes() -> Result<()> {
    let mut notebook = holding(&one_entity("rule")).await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label thing:a is: ?l display: :tui))"
        )
        .await?,
        vec![
            "(thing/label thing:a display: :tui is: 3)",
            "(thing/label thing:a display: :tui is: :small)"
        ]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label thing:a is: ?l display: ?d))"
        )
        .await?,
        vec![
            "(thing/label thing:a display: :gui is: 3)",
            "(thing/label thing:a display: :gui is: :small)",
            "(thing/label thing:a display: :tui is: 3)",
            "(thing/label thing:a display: :tui is: :small)"
        ]
    );
    Ok(())
}

/// (e) with a view: a view's subject is its head's parameter, and an
/// ask's constant there selects as it does for a query with no view
/// (spike finding 4): two windows asked apart answer apart.
#[dialog_common::test]
async fn it_selects_a_views_rows_by_an_asks_constant_on_a_label() -> Result<()> {
    let mut notebook = holding(
        r#"
        (assert (xyz.window/width of: window:1 is: 1 as: :integer cardinality: :one))
        (assert (xyz.window/width of: window:2 is: 2 as: :integer cardinality: :one))
        (claim (:window/width integer) :xyz.window/width)
        (claim (:window/shown {:html any}) :xyz.window/shown)
        (view (?w :window/shown {:html ?v})
          (?w :window/width ?n)
          (?v = [:p ?n]))
        "#,
    )
    .await?;
    let two = report(
        &mut notebook,
        "(select (window:2 :window/shown {:html ?v}))",
    )
    .await?;
    let one = report(
        &mut notebook,
        "(select (window:1 :window/shown {:html ?v}))",
    )
    .await?;
    assert_ne!(two, one);
    assert_eq!(two.len(), 1, "{two:?}");
    assert!(two[0].contains('2') && !two[0].contains('1'), "{two:?}");
    Ok(())
}

/// (d), a definition written again as it was is the same definition,
/// as a rule written twice is one rule: its answers are not doubled.
#[dialog_common::test]
async fn it_keeps_a_definition_written_twice_once() -> Result<()> {
    let mut notebook = holding(&format!("{KIND}{TUI}")).await?;
    notebook.submit(TUI).await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (?x :thing/label* {:display ?d :label ?l}))"
        )
        .await?,
        vec!["(concept.thing thing:a label: {:display :tui :label :small})"]
    );
    Ok(())
}

/// A read's constant on a field the premises build, `(?d = :tui)`,
/// checks what was built: read with `:tui` it answers, read with
/// another constant nothing.
#[dialog_common::test]
async fn it_checks_an_asks_constant_on_a_field_the_body_builds() -> Result<()> {
    let mut notebook = holding(&format!(
        "{KIND}
        (concept (?x :thing/label* {{:display ?d :label ?l}})
          (?x :thing/kind {{:is ?l}})
          (?d = :tui))"
    ))
    .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (?x :thing/label* {:display :tui :label ?l}))"
        )
        .await?,
        vec!["(concept.thing thing:a label: {:display :tui :label :small})"]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (?x :thing/label* {:display :gui :label ?l}))"
        )
        .await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// A view asked for one subject, `list:1`, spreads the rows of another
/// view it reads: the page of `list:1` lays out that list's rows alone,
/// in the order of their todos, never `list:2`'s. (At d778d09bb this
/// test threaded a `display:` the ask gave through a query view's
/// collecting read; `display:` went with that view, a worker call the
/// maintainer has not confirmed.)
#[dialog_common::test]
async fn it_lays_out_only_the_asked_lists_rows_through_a_view_it_spreads() -> Result<()> {
    let mut notebook = Notebook::open_with(session::renderers()).await?;
    notebook
        .submit(
            r#"(claim (:todo/title text) :xyz.todo/title)
            (claim (:todo/list entity) :xyz.todo/list)
            (claim (:list/name text) :xyz.list/name)
            (list:1 :list/name "Groceries")
            (list:2 :list/name "Chores")
            (todo:1 :todo/title "Milk" :todo/list list:1)
            (todo:2 :todo/title "Bread" :todo/list list:1)
            (todo:3 :todo/title "Sweep" :todo/list list:2)
            (claim (:todo/row {:html any}) :xyz.todo/row)
            (view (?t :todo/row {:html ?r})
              (?t :todo/title ?title)
              (?r = [:li ?title]))
            (claim (:todo/page {:html any}) :xyz.todo/page)
            (view (?l :todo/page {:html ?page})
              (?l :list/name _)
              (?t :todo/list ?l)
              (?t :todo/row {:html ?row})
              (?page = [:ol ... #{?row}]))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (list:1 :todo/page {:html ?page}))").await?,
        vec![r#"(xyz.todo list:1 page: {:html [:ol [:li "Milk"] [:li "Bread"]]})"#]
    );
    Ok(())
}
