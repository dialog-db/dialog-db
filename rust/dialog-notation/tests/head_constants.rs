//! A constant in a head, as Datalog has it (the maintainer, 2026-12-01:
//! "Constraints in heads should be allowed is so common in datalog we
//! can't not support it and we should fix support for it"). Each test
//! states the standard behaviour: a rule whose head holds a constant
//! concludes it; several rules of one head are a union; an ask with a
//! constant selects; an ask with a variable binds it. A query has one
//! body (the maintainer, 2026-12-02): its head's constants are part of
//! its signature, so two definitions whose heads differ by a constant
//! are two queries, and a later definition of the same signature
//! supersedes the earlier. An ask is answered by the one definition it
//! fits, and one that fits several is refused (`tests/signature.rs` has
//! the rest). A rule is a rule, a query is a query: nothing here is a
//! feature of views.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Step, check};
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
const TUI: &str = r#"
    (query (thing/label ?x is: ?l display: :tui)
      (thing/kind ?x is: ?l))
"#;

/// (c) A constant on a head's parameter name that is no attribute's value, a
/// query's parameter, asked with that constant, with a variable, with
/// another constant, and left out.
#[dialog_common::test]
async fn it_answers_a_querys_head_constant_however_it_is_asked() -> Result<()> {
    let mut notebook = holding(&format!("{SMALL}{TUI}")).await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label ?x is: ?l display: :tui))"
        )
        .await?,
        vec!["(thing/label thing:a display: :tui is: :small)"]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label ?x is: ?l display: ?d))"
        )
        .await?,
        vec!["(thing/label thing:a display: :tui is: :small)"]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label ?x is: ?l display: :gui))"
        )
        .await?,
        Vec::<String>::new()
    );
    assert_eq!(
        report(&mut notebook, "(select (thing/label ?x is: ?l))").await?,
        vec!["(thing/label thing:a is: :small)"]
    );
    Ok(())
}

/// The second definition of (d): the parameter name for the browser is the size.
const GUI: &str = r#"
    (query (thing/label ?x is: ?l display: :gui)
      (xyz.thing/size of: ?x is: ?l as: :integer cardinality: :one))
"#;

/// What refuses `text` in `notebook`, as the analyzer refuses it.
async fn refusal(notebook: &mut Notebook, text: &str) -> Result<Error> {
    match notebook.submit(text).await {
        Ok(answered) => Err(anyhow::anyhow!("{text} answered {answered:?}")),
        Err(error) => error.downcast::<Error>().map_err(anyhow::Error::msg),
    }
}

/// Whether `refused` is the refusal of a call of `thing/label` that
/// fits both its definitions, naming each display.
fn fits_both(refused: &Error) -> bool {
    matches!(refused, Error::Several(_, heads, write)
        if heads.len() == 2
            && write.contains("`display: :tui`")
            && write.contains("`display: :gui`"))
}

/// The asks of (d), and what each answers when both definitions stand:
/// each display its own query's rows, and an ask that leaves the display
/// a variable fits both and is refused, naming them.
async fn asks_both(notebook: &mut Notebook) -> Result<()> {
    assert_eq!(
        report(notebook, "(select (thing/label ?x is: ?l display: :tui))").await?,
        vec!["(thing/label thing:a display: :tui is: :small)"]
    );
    assert_eq!(
        report(notebook, "(select (thing/label ?x is: ?l display: :gui))").await?,
        vec![
            "(thing/label thing:a display: :gui is: 3)",
            "(thing/label thing:b display: :gui is: 30)"
        ]
    );
    let refused = refusal(notebook, "(select (thing/label ?x is: ?l display: ?d))").await?;
    assert!(fits_both(&refused), "{refused:?}");
    Ok(())
}

/// (d) Two definitions of one name whose heads differ by a constant are
/// two signatures, and stand side by side as two queries, in one
/// document.
#[dialog_common::test]
async fn it_keeps_two_definitions_of_a_query_in_one_document() -> Result<()> {
    let mut notebook = holding(&format!("{SMALL}{TUI}{GUI}")).await?;
    asks_both(&mut notebook).await
}

/// (d), across documents: the second is of another signature, and does
/// not replace the first.
#[dialog_common::test]
async fn it_keeps_two_definitions_of_a_query_across_documents() -> Result<()> {
    let mut notebook = holding(&format!("{SMALL}{TUI}")).await?;
    notebook.submit(GUI).await?;
    asks_both(&mut notebook).await
}

/// (e) An ask's constant on a head's parameter name selects, also where the head
/// has no entity: two windows asked apart answer apart.
#[dialog_common::test]
async fn it_selects_by_an_asks_constant_on_a_label() -> Result<()> {
    let mut notebook = holding(
        r#"
        (assert (xyz.window/width of: window:1 is: 1 as: :integer cardinality: :one))
        (assert (xyz.window/width of: window:2 is: 2 as: :integer cardinality: :one))
        (query (window/page window: ?w is: ?p)
          (xyz.window/width of: ?w is: ?p as: :integer cardinality: :one))
        "#,
    )
    .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (window/page window: window:2 is: ?p))"
        )
        .await?,
        vec!["(window/page is: 2 window: window:2)"]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (window/page window: window:1 is: ?p))"
        )
        .await?,
        vec!["(window/page is: 1 window: window:1)"]
    );
    Ok(())
}

/// (e) A head parameter that the body only compares is bound by the
/// ask's constant: a bound is the query's own parameter.
#[dialog_common::test]
async fn it_binds_a_compared_parameter_by_the_asks_constant() -> Result<()> {
    let mut notebook = holding(
        r#"
        (query (thing/under ?x below: ?limit is: ?n)
          (xyz.thing/size of: ?x is: ?n as: :integer cardinality: :one)
          (< ?n : ?limit))
        "#,
    )
    .await?;
    assert_eq!(
        report(&mut notebook, "(select (thing/under ?x below: 10 is: ?n))").await?,
        vec!["(thing/under thing:a below: 10 is: 3)"]
    );
    assert_eq!(
        report(&mut notebook, "(select (thing/under ?x below: 100 is: ?n))").await?,
        vec![
            "(thing/under thing:a below: 100 is: 3)",
            "(thing/under thing:b below: 100 is: 30)"
        ]
    );
    Ok(())
}

/// (f) A head variable bound only by a call to a definition whose head
/// has a constant there: the parent's `display: ?d` is the child's
/// constant, or the asker's.
#[dialog_common::test]
async fn it_threads_a_head_constant_through_a_call() -> Result<()> {
    let mut notebook = holding(&format!(
        "{SMALL}{TUI}
        (query (thing/card ?x is: ?c display: ?d)
          (thing/label ?x is: ?l display: ?d)
          (is ?c {{:label ?l}}))"
    ))
    .await?;
    assert_eq!(
        report(&mut notebook, "(select (thing/card ?x is: ?c display: ?d))").await?,
        vec!["(thing/card thing:a display: :tui is: {:label :small})"]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/card ?x is: ?c display: :tui))"
        )
        .await?,
        vec!["(thing/card thing:a display: :tui is: {:label :small})"]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/card ?x is: ?c display: :gui))"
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

/// Two definitions of `thing/label`, written as `word` (`rule` or
/// `query`), both for `thing:a`: the terminal's parameter name `:small` and the
/// browser's, the size 3.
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

/// (b), one entity, queries: the same as rules. The ask's constant
/// selects one definition's row, not a field of the other's.
#[dialog_common::test]
async fn it_selects_one_of_two_queries_for_one_entity_by_a_constant() -> Result<()> {
    let mut notebook = holding(&one_entity("query")).await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label thing:a is: ?l display: :tui))"
        )
        .await?,
        vec!["(thing/label thing:a display: :tui is: :small)"]
    );
    Ok(())
}

/// (b), one entity, queries: each display's ask answers its own query's
/// row, never a field of one crossed with a field of the other, and an
/// ask that leaves the display a variable fits both and is refused.
#[dialog_common::test]
async fn it_answers_each_of_two_queries_for_one_entity_by_its_own_constant() -> Result<()> {
    let mut notebook = holding(&one_entity("query")).await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label thing:a is: ?l display: :gui))"
        )
        .await?,
        vec!["(thing/label thing:a display: :gui is: 3)"]
    );
    let refused = refusal(
        &mut notebook,
        "(select (thing/label thing:a is: ?l display: ?d))",
    )
    .await?;
    assert!(fits_both(&refused), "{refused:?}");
    Ok(())
}

/// (e) with a view: an ask's constant on a head parameter name selects as it does
/// for a query with no view (spike finding 4).
#[dialog_common::test]
async fn it_selects_a_views_rows_by_an_asks_constant_on_a_label() -> Result<()> {
    let mut notebook = holding(
        r#"
        (assert (xyz.window/width of: window:1 is: 1 as: :integer cardinality: :one))
        (assert (xyz.window/width of: window:2 is: 2 as: :integer cardinality: :one))
        (query (window/shown window: ?w is: ?v)
          (xyz.window/width of: ?w is: ?n as: :integer cardinality: :one)
          (view ?v [:p ?n]))
        "#,
    )
    .await?;
    let two = report(
        &mut notebook,
        "(select (window/shown window: window:2 is: ?v))",
    )
    .await?;
    let one = report(
        &mut notebook,
        "(select (window/shown window: window:1 is: ?v))",
    )
    .await?;
    assert_ne!(two, one);
    assert_eq!(two.len(), 1, "{two:?}");
    assert!(two[0].contains('2') && !two[0].contains('1'), "{two:?}");
    Ok(())
}

/// (e) with a view: a head parameter the body only compares is bound by
/// the ask's constant (spike finding 2).
#[dialog_common::test]
async fn it_binds_a_views_compared_parameter_by_the_asks_constant() -> Result<()> {
    let mut notebook = holding(
        r#"
        (query (thing/shown ?x below: ?limit is: ?v)
          (xyz.thing/size of: ?x is: ?n as: :integer cardinality: :one)
          (< ?n : ?limit)
          (view ?v [:p ?n]))
        "#,
    )
    .await?;
    let ten = report(&mut notebook, "(select (thing/shown ?x below: 10 is: ?v))").await?;
    let hundred = report(&mut notebook, "(select (thing/shown ?x below: 100 is: ?v))").await?;
    assert_eq!(ten.len(), 1, "{ten:?}");
    assert_eq!(hundred.len(), 2, "{hundred:?}");
    Ok(())
}

/// (d), one signature: two definitions whose heads are the same, name,
/// parameter names and constant, are one query, and the later
/// supersedes the earlier: the ask answers the later one's rows alone,
/// and the document is told so of the earlier form, without refusing.
#[dialog_common::test]
async fn it_answers_the_later_of_two_definitions_of_one_signature() -> Result<()> {
    let mut notebook = Notebook::open_with(session::renderers()).await?;
    notebook.submit(SIZES).await?;
    let (_, diagnostics) = notebook
        .submit(&format!(
            "{SMALL}{TUI}
            (query (thing/label ?x is: ?l display: :tui)
              (xyz.thing/size of: ?x is: ?l as: :integer cardinality: :one)
              (< ?l : 10))"
        ))
        .await?;
    assert!(
        matches!(diagnostics.as_slice(), [warning]
            if warning.refusal.is_none() && warning.message.contains("superseded")),
        "{diagnostics:?}"
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label ?x is: ?l display: :tui))"
        )
        .await?,
        vec!["(thing/label thing:a display: :tui is: 3)"]
    );
    Ok(())
}

/// (d), a definition written again as it was is the same definition,
/// as a rule written twice is one rule: its answers are not doubled.
#[dialog_common::test]
async fn it_keeps_a_definition_written_twice_once() -> Result<()> {
    let mut notebook = holding(&format!("{SMALL}{TUI}")).await?;
    notebook.submit(TUI).await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label ?x is: ?l display: ?d))"
        )
        .await?,
        vec!["(thing/label thing:a display: :tui is: :small)"]
    );
    Ok(())
}

/// (d) through a call: a query whose call of a two-signature query
/// leaves the display a head parameter of its own is answered by the
/// definition the ask's display chooses. Asked with the display a
/// variable, the call fits both and is refused, naming them: one call
/// ranging over several definitions, chosen per row, is not built.
#[dialog_common::test]
async fn it_answers_a_called_query_by_the_definition_the_ask_chooses() -> Result<()> {
    let mut notebook = holding(&format!(
        "{SMALL}{TUI}{GUI}
        (query (thing/card ?x is: ?c display: ?d)
          (thing/label ?x is: ?l display: ?d)
          (is ?c {{:label ?l}}))"
    ))
    .await?;
    let refused = refusal(&mut notebook, "(select (thing/card ?x is: ?c display: ?d))").await?;
    assert!(fits_both(&refused), "{refused:?}");
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/card ?x is: ?c display: :gui))"
        )
        .await?,
        vec![
            "(thing/card thing:a display: :gui is: {:label 3})",
            "(thing/card thing:b display: :gui is: {:label 30})"
        ]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/card ?x is: ?c display: :tui))"
        )
        .await?,
        vec!["(thing/card thing:a display: :tui is: {:label :small})"]
    );
    Ok(())
}

/// (d), a view: two views of one name whose heads differ by a constant
/// are two views, and each is laid out for the ask that fits it. An ask
/// that leaves the choice open fits both and is refused, naming the
/// constant that would choose (`tests/display.rs` has the rest).
#[dialog_common::test]
async fn it_lays_out_a_view_of_two_definitions_from_the_one_the_ask_answers() -> Result<()> {
    let mut notebook = holding(
        r#"
        (query (thing/shown ?x is: ?v display: :tui)
          (xyz.thing/size of: ?x is: ?n as: :integer cardinality: :one)
          (view ?v [:p ?n]))
        (query (thing/shown ?x is: ?v display: :gui)
          (xyz.thing/size of: ?x is: ?n as: :integer cardinality: :one)
          (view ?v [:b ?n]))
        "#,
    )
    .await?;
    let shown = notebook
        .submit("(select (thing/shown ?x is: ?v display: :tui))")
        .await?
        .0;
    assert!(
        !shown.is_empty() && shown.iter().all(|row| row.starts_with("[:p ")),
        "{shown:?}"
    );
    let refused = notebook
        .submit("(select (thing/shown ?x is: ?v))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&refused, Err(Ok(Error::Several(_, heads, write)))
            if heads.len() == 2
                && write.contains("`display: :tui`")
                && write.contains("`display: :gui`")),
        "{refused:?}"
    );
    Ok(())
}

/// (d), a query and a concept of one name are still refused naming
/// both: a second definition is one of the same kind.
#[dialog_common::test]
async fn it_refuses_a_query_named_as_a_concept_beside_it() -> Result<()> {
    let checked = check(
        &mut Analyzer::new()?.with_policies(dialog_html::policies()),
        &format!(
            "{SIZES}{TUI}
            (concept (thing/label ?x is: ?l)
              (xyz.thing/label of: ?x is: ?l as: :text cardinality: :one))"
        ),
    );
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|diagnostic| diagnostic.message.contains("defined twice")),
        "{:?}",
        checked.diagnostics()
    );
    Ok(())
}

/// An ask's constant on a field the body builds, `(is ?d :tui)`, checks
/// what was built rather than being put into the body: `(is :tui :tui)`
/// is no condition. Answered as a variable there would be, then matched.
#[dialog_common::test]
async fn it_checks_an_asks_constant_on_a_field_the_body_builds() -> Result<()> {
    let mut notebook = holding(&format!(
        "{SMALL}
        (query (thing/label ?x is: ?l display: ?d)
          (thing/kind ?x is: ?l)
          (is ?d :tui))"
    ))
    .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label ?x is: ?l display: :tui))"
        )
        .await?,
        vec!["(thing/label thing:a display: :tui is: :small)"]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label ?x is: ?l display: :gui))"
        )
        .await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// To-dos on a list, for threading a head parameter through a parent
/// that collects.
const TODOS: &str = r#"
    (concept (todo ?t title: ?title list: ?l)
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one)
      (xyz.todo/list of: ?t is: ?l as: :entity cardinality: :one))
    (assert (todo todo:1 title: "Milk" list: list:1))
    (assert (todo todo:2 title: "Bread" list: list:1))
"#;

/// A head parameter the ask gives is bound by the ask: a parent whose
/// collecting read names it, `display: ?d`, is defined, and asked with
/// `display: :tui` collects the `:tui` definition's rows alone. Asked
/// with no `display:`, nothing binds it, and it is refused naming it.
#[dialog_common::test]
async fn it_threads_an_asked_head_parameter_through_a_collecting_read() -> Result<()> {
    let mut notebook = Notebook::open_with(session::renderers()).await?;
    notebook
        .submit(&format!(
            r#"{TODOS}
            (query (todo/item ?t display: :tui is: ?r list: ?l)
              (todo ?t title: ?title list: ?l)
              (is ?r {{:tui ?title}}))
            (query (todo/item ?t display: :gui is: ?r list: ?l)
              (todo ?t title: ?title list: ?l)
              (is ?r {{:gui ?title}}))
            (query (todo/items ?l is: ?all display: ?d)
              (todo/item _ display: ?d is: (distinct ?rows) list: ?l)
              (is ?all {{:rows ?rows}}))"#
        ))
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (todo/items list:1 is: ?all display: :tui))"
        )
        .await?,
        vec![r#"(todo/items list:1 display: :tui is: {:rows #{{:tui "Bread"} {:tui "Milk"}}})"#]
    );
    let unbound = notebook
        .submit("(select (todo/items list:1 is: ?all))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&unbound, Err(Ok(Error::Refused(why))) if why.contains("?d")),
        "{unbound:?}"
    );
    Ok(())
}

/// The same with a view: the list's page lays out the rows of the
/// `display:` the ask gives.
#[dialog_common::test]
async fn it_threads_an_asked_head_parameter_through_a_views_collecting_read() -> Result<()> {
    let mut notebook = Notebook::open_with(session::renderers()).await?;
    notebook
        .submit(&format!(
            r#"{TODOS}
            (query (todo/row ?t display: :tui is: ?r list: ?l)
              (todo ?t title: ?title list: ?l)
              (view ?r [:li ?title]))
            (query (todo/list ?l is: ?page display: ?d)
              (todo/row _ display: ?d is: (distinct ?rows) list: ?l)
              (view ?page [:ol ?rows]))"#
        ))
        .await?;
    let tui = report(
        &mut notebook,
        "(select (todo/list list:1 is: ?page display: :tui))",
    )
    .await?;
    assert_eq!(tui.len(), 1, "{tui:?}");
    assert!(
        tui[0].contains("Milk") && tui[0].contains("Bread"),
        "{tui:?}"
    );
    // Asked with `:gui`, the call's constant differs from the row's head
    // constant, and a view's layer does not filter by it yet: refused,
    // never laid out with the `:tui` rows.
    let gui = notebook
        .submit("(select (todo/list list:1 is: ?page display: :gui))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&gui, Err(Ok(Error::Unsupported(why))) if why.contains("display:")),
        "{gui:?}"
    );
    Ok(())
}
