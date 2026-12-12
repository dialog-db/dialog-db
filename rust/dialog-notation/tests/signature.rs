//! A query has one body, and is kept under its signature (the
//! maintainer, 2026-12-02): its name, what it names, its parameter names
//! and its head's constants. A head parameter its body's equalities tie
//! to a constant is that head constant, so two spellings of one query
//! are one definition, of one entity and one signature. Definitions of
//! other signatures under one name are other queries, side by side, and
//! a later definition of the same signature supersedes the earlier: "it
//! should be more like last write wins".
//!
//! A call is answered by the one definition its labels and constants fit.
//! One that fits several, because it leaves the constant that tells them
//! apart a variable, is refused for now, naming them and what to write:
//! whether one call may range over several definitions, chosen per row,
//! is open with the maintainer.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::definition::Definition;
use dialog_notation::{Analyzer, Error, Signature, Syntax, check, parse};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The one form `text` reads as.
fn form(text: &str) -> Result<Syntax> {
    let mut forms = parse(text)?;
    anyhow::ensure!(forms.len() == 1, "one form: {text}");
    Ok(forms.remove(0))
}

/// Two things, one of size 3 and one of size 30, each with a title.
const THINGS: &str = r#"
    (concept (thing ?x size: ?n title: ?t)
      (xyz.thing/size of: ?x is: ?n as: :integer cardinality: :one)
      (xyz.thing/title of: ?x is: ?t as: :text cardinality: :one))
    (assert (thing thing:a size: 3 title: "small"))
    (assert (thing thing:b size: 30 title: "large"))
"#;

/// A label per display: the terminal's is the title, the browser's the
/// size.
const LABELS: &str = r#"
    (query (thing/label ?x is: ?l display: :tui)
      (thing ?x title: ?l ...))
    (query (thing/label ?x is: ?l display: :ui)
      (thing ?x size: ?l ...))
"#;

/// A notebook holding `THINGS` and `document`, which it says nothing of.
async fn holding(document: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open_with(session::renderers()).await?;
    notebook.submit(THINGS).await?;
    let (_, diagnostics) = notebook.submit(document).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(notebook)
}

/// The rows a document's asks answer.
async fn report(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(text).await?.0)
}

/// What refuses `text`, as the analyzer refuses it.
async fn refusal(notebook: &mut Notebook, text: &str) -> Result<Error> {
    match notebook.submit(text).await {
        Ok(answered) => Err(anyhow::anyhow!("{text} answered {answered:?}")),
        Err(error) => error.downcast::<Error>().map_err(anyhow::Error::msg),
    }
}

/// The signature holds the head's constants, by parameter name, with
/// the name, what is named and the parameter names: two heads that
/// differ only by a constant are two signatures.
#[dialog_common::test]
fn it_keeps_the_head_constants_in_the_signature() -> Result<()> {
    let tui = Signature::of(&form("(thing/label ?x is: ?l display: :tui)")?, "query")
        .expect("a signature");
    let ui = Signature::of(&form("(thing/label ?y is: ?m display: :ui)")?, "query")
        .expect("a signature");
    assert_eq!(tui.name, "thing/label");
    assert_eq!(
        tui.parameters.iter().collect::<Vec<_>>(),
        vec!["display", "is"]
    );
    assert_eq!(
        tui.constants
            .iter()
            .map(|(label, constant)| format!("{label}: {constant}"))
            .collect::<Vec<_>>(),
        vec!["display: :tui"]
    );
    assert_ne!(tui, ui);
    // Its variables' names are no part of it.
    assert_eq!(
        tui,
        Signature::of(&form("(thing/label ?a display: :tui is: ?b)")?, "query")
            .expect("a signature")
    );
    // A head of no constant has none.
    assert!(
        Signature::of(&form("(thing/label ?x is: ?l)")?, "query")
            .expect("a signature")
            .constants
            .is_empty()
    );
    Ok(())
}

/// The two pinned together: a head constant written as a body
/// equality, directly or through a chain, is the head constant, in the
/// definition's entity and in its signature alike, since both are
/// computed from the one closure of its equalities.
#[dialog_common::test]
fn it_makes_one_entity_and_one_signature_of_a_head_constant_and_its_equalities() -> Result<()> {
    let written = Definition::of(&form(
        "(query (open ?t is: ?x display: :tui)
           (todo ?t title: ?x done: false))",
    )?)?;
    for spelled in [
        "(query (open ?t is: ?x display: ?d)
           (todo ?t title: ?x done: false)
           (== ?d is: :tui))",
        "(query (open ?t is: ?x display: ?d)
           (== ?d is: ?e)
           (todo ?t title: ?x done: false)
           (== :tui is: ?e))",
    ] {
        let equal = Definition::of(&form(spelled)?)?;
        assert_eq!(equal.entity, written.entity, "{spelled}");
        assert_eq!(equal.signature, written.signature, "{spelled}");
    }
    assert_eq!(
        written
            .signature
            .constants
            .get("display")
            .map(String::as_str),
        Some(":tui")
    );
    // Another constant is another entity and another signature.
    let ui = Definition::of(&form(
        "(query (open ?t is: ?x display: :ui)
           (todo ?t title: ?x done: false))",
    )?)?;
    assert_ne!(ui.entity, written.entity);
    assert_ne!(ui.signature, written.signature);
    Ok(())
}

/// Definitions of one name whose signatures differ by a constant are
/// two queries, side by side: each call is answered by the one its
/// constant fits, and neither is a union with the other.
#[dialog_common::test]
async fn it_keeps_two_signatures_of_one_name_side_by_side() -> Result<()> {
    let mut notebook = holding(LABELS).await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label ?x is: ?l display: :tui))"
        )
        .await?,
        vec![
            r#"(thing/label thing:a display: :tui is: "small")"#,
            r#"(thing/label thing:b display: :tui is: "large")"#,
        ]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label ?x is: ?l display: :ui))"
        )
        .await?,
        vec![
            "(thing/label thing:a display: :ui is: 3)",
            "(thing/label thing:b display: :ui is: 30)",
        ]
    );
    Ok(())
}

/// Views are queries: a view per display, under one name, are two views,
/// each laid out for the display asked.
#[dialog_common::test]
async fn it_keeps_a_ui_view_and_a_tui_view_of_one_name_side_by_side() -> Result<()> {
    let mut notebook = holding(
        r#"
        (query (thing/shown ?x is: ?v display: :tui)
          (thing ?x title: ?t ...)
          (view ?v [:line ?t]))
        (query (thing/shown ?x is: ?v display: :ui)
          (thing ?x title: ?t ...)
          (view ?v [:li ?t]))
        "#,
    )
    .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/shown thing:a is: ?v display: :tui))"
        )
        .await?,
        vec![r#"[:line "small"]"#]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/shown thing:a is: ?v display: :ui))"
        )
        .await?,
        vec![r#"[:li "small"]"#]
    );
    Ok(())
}

/// A later definition of the same signature, in one document, is the
/// query: the earlier one is not answered beside it, and the document
/// stands, with a warning on the earlier form naming the later.
#[dialog_common::test]
async fn it_answers_the_later_of_two_definitions_of_one_signature_in_one_document() -> Result<()> {
    let document = r#"
        (query (thing/label ?x is: ?l display: :tui)
          (thing ?x title: ?l ...))
        (query (thing/label ?x is: ?l display: :tui)
          (thing ?x size: ?l ...))
    "#;
    let checked = check(
        &mut Analyzer::new()?.with_policies(session::renderers()),
        &format!("{THINGS}{document}"),
    );
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let [warning] = checked.diagnostics() else {
        panic!("one warning: {:?}", checked.diagnostics());
    };
    assert!(
        warning.refusal.is_none()
            && warning.message.contains("superseded")
            && warning
                .form
                .as_ref()
                .is_some_and(|form| form.to_string().contains("title: ?l")),
        "{warning:?}"
    );
    let mut notebook = Notebook::open_with(session::renderers()).await?;
    notebook.submit(THINGS).await?;
    notebook.submit(document).await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label ?x is: ?l display: :tui))"
        )
        .await?,
        vec![
            "(thing/label thing:a display: :tui is: 3)",
            "(thing/label thing:b display: :tui is: 30)",
        ]
    );
    Ok(())
}

/// A later document's definition of the same signature supersedes the
/// earlier one's, and one of another signature stands beside it.
#[dialog_common::test]
async fn it_answers_the_later_of_two_definitions_of_one_signature_across_documents() -> Result<()> {
    let mut notebook = holding(LABELS).await?;
    notebook
        .submit(
            r#"(query (thing/label ?x is: ?l display: :tui)
                 (thing ?x size: ?l ...)
                 (< ?l : 10))"#,
        )
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label ?x is: ?l display: :tui))"
        )
        .await?,
        vec!["(thing/label thing:a display: :tui is: 3)"]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label ?x is: ?l display: :ui))"
        )
        .await?,
        vec![
            "(thing/label thing:a display: :ui is: 3)",
            "(thing/label thing:b display: :ui is: 30)",
        ]
    );
    Ok(())
}

/// A definition that ties its display by a body equality has the
/// signature of one that writes it in its head: the later of the two
/// supersedes the earlier, and an ask that leaves the display a
/// variable fits the one query there is.
#[dialog_common::test]
async fn it_supersedes_a_head_constant_by_its_equality() -> Result<()> {
    let mut notebook = holding(
        r#"
        (query (thing/label ?x is: ?l display: :tui)
          (thing ?x title: ?l ...))
        "#,
    )
    .await?;
    notebook
        .submit(
            r#"(query (thing/label ?x is: ?l display: ?d)
                 (thing ?x size: ?l ...)
                 (== ?d is: :tui))"#,
        )
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/label ?x is: ?l display: ?d))"
        )
        .await?,
        vec![
            "(thing/label thing:a display: :tui is: 3)",
            "(thing/label thing:b display: :tui is: 30)",
        ]
    );
    Ok(())
}

/// A call that fits exactly one definition gets it: by a constant, by
/// a parameter name only one definition has, and through a query that
/// calls it.
#[dialog_common::test]
async fn it_answers_a_call_by_the_one_definition_it_fits() -> Result<()> {
    let mut notebook = holding(&format!(
        r#"{LABELS}
        (query (thing/label ?x is: ?l size: ?n)
          (thing ?x size: ?n title: ?l))
        (query (thing/card ?x is: ?c)
          (thing/label ?x is: ?l display: :ui)
          (is ?c {{:label ?l}}))
        "#
    ))
    .await?;
    assert_eq!(
        report(&mut notebook, "(select (thing/label ?x is: ?l size: 3))").await?,
        vec![r#"(thing/label thing:a is: "small" size: 3)"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (thing/card ?x is: ?c))").await?,
        vec![
            "(thing/card thing:a is: {:label 3})",
            "(thing/card thing:b is: {:label 30})",
        ]
    );
    Ok(())
}

/// A call that leaves the constant that tells two definitions apart a
/// variable fits both, and is refused, naming each and what to write:
/// asked, and through a query that calls it.
#[dialog_common::test]
async fn it_refuses_a_call_that_fits_several_definitions() -> Result<()> {
    let mut notebook = holding(&format!(
        r#"{LABELS}
        (query (thing/card ?x is: ?c)
          (thing/label ?x is: ?l display: ?d)
          (is ?c {{:label ?l :display ?d}}))
        "#
    ))
    .await?;
    for asked in [
        "(select (thing/label ?x is: ?l display: ?d))",
        "(select (thing/label ?x is: ?l))",
        "(select (thing/card ?x is: ?c))",
    ] {
        let refused = refusal(&mut notebook, asked).await?;
        assert!(
            matches!(&refused, Error::Several(call, candidates, write)
                if call.starts_with("(thing/label")
                    && candidates.len() == 2
                    && candidates.iter().any(|head| head.contains("display: :tui"))
                    && candidates.iter().any(|head| head.contains("display: :ui"))
                    && write.contains("`display: :tui`")
                    && write.contains("`display: :ui`")),
            "{asked}: {refused:?}"
        );
    }
    Ok(())
}

/// Three queries in a chain: the top and the middle each take
/// `display: ?d` in their head and pass it down, and only the leaf,
/// `thing/label`, has two definitions, told apart by that constant.
const CHAIN: &str = r#"
    (query (thing/mid ?x is: ?l display: ?d)
      (thing/label ?x is: ?l display: ?d))
    (query (thing/top ?x is: ?l display: ?d)
      (thing/mid ?x is: ?l display: ?d))
"#;

/// A constant the ask gives is threaded through every call that passes
/// the caller's own head parameter down, however deep: the leaf call is
/// answered by the one definition that constant fits, and by no other.
#[dialog_common::test]
async fn it_threads_an_asked_constant_through_a_chain_of_calls() -> Result<()> {
    let mut notebook = holding(&format!("{LABELS}{CHAIN}")).await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/top ?x is: ?l display: :tui))"
        )
        .await?,
        vec![
            r#"(thing/top thing:a display: :tui is: "small")"#,
            r#"(thing/top thing:b display: :tui is: "large")"#,
        ]
    );
    assert_eq!(
        report(&mut notebook, "(select (thing/top ?x is: ?l display: :ui))").await?,
        vec![
            "(thing/top thing:a display: :ui is: 3)",
            "(thing/top thing:b display: :ui is: 30)",
        ]
    );
    Ok(())
}

/// The middle of the chain reached along two paths, one giving `:tui`
/// and one `:ui`: each path's leaf call resolves by its own constant,
/// and each answers its own definition's rows.
#[dialog_common::test]
async fn it_resolves_each_path_to_a_leaf_by_its_own_constant() -> Result<()> {
    let mut notebook = holding(&format!(
        "{LABELS}{CHAIN}
        (query (thing/both ?x is: ?c)
          (thing/mid ?x is: ?a display: :tui)
          (thing/mid ?x is: ?b display: :ui)
          (is ?c {{:tui ?a :ui ?b}}))"
    ))
    .await?;
    assert_eq!(
        report(&mut notebook, "(select (thing/both ?x is: ?c))").await?,
        vec![
            r#"(thing/both thing:a is: {:tui "small" :ui 3})"#,
            r#"(thing/both thing:b is: {:tui "large" :ui 30})"#,
        ]
    );
    Ok(())
}

/// The same chain asked with the display a variable, or left out,
/// leaves the leaf's call open: it fits both of the leaf's definitions
/// and is refused, naming them.
#[dialog_common::test]
async fn it_refuses_a_chain_asked_with_its_constant_left_open() -> Result<()> {
    let mut notebook = holding(&format!("{LABELS}{CHAIN}")).await?;
    for asked in [
        "(select (thing/top ?x is: ?l display: ?d))",
        "(select (thing/top ?x is: ?l))",
    ] {
        let refused = refusal(&mut notebook, asked).await?;
        assert!(
            matches!(&refused, Error::Several(call, candidates, write)
                if call.starts_with("(thing/label")
                    && candidates.len() == 2
                    && write.contains("`display: :tui`")
                    && write.contains("`display: :ui`")),
            "{asked}: {refused:?}"
        );
    }
    Ok(())
}

/// The views of the maintainer's design: a root view takes `display:
/// ?d` and threads it through a view it collects to the leaf view that
/// one collects, which has a definition per display. Each ask is laid
/// out by its display's leaf alone, and an ask that leaves the display
/// open is refused.
#[dialog_common::test]
async fn it_threads_an_asked_display_through_a_chain_of_views() -> Result<()> {
    let mut notebook = holding(
        r#"
        (query (thing/shown ?x is: ?v display: :tui)
          (thing ?x title: ?t ...)
          (view ?v [:line ?t]))
        (query (thing/shown ?x is: ?v display: :ui)
          (thing ?x title: ?t ...)
          (view ?v [:li ?t]))
        (query (thing/box ?x is: ?b display: ?d)
          (thing ?x size: ?n ...)
          (thing/shown ?x is: (distinct ?shown) display: ?d)
          (view ?b [:section ?n ?shown]))
        (query (thing/page ?x is: ?p display: ?d)
          (thing ?x title: ?t ...)
          (thing/box ?x is: (distinct ?boxes) display: ?d)
          (view ?p [:div ?t ?boxes]))
        "#,
    )
    .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/page thing:a is: ?p display: :tui))"
        )
        .await?,
        vec![r#"[:div "small" [:section "3" [:line "small"]]]"#]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (thing/page thing:a is: ?p display: :ui))"
        )
        .await?,
        vec![r#"[:div "small" [:section "3" [:li "small"]]]"#]
    );
    // A view collects the view it calls, so a display left open is an
    // input of the collecting read nothing binds: refused there, before
    // any leaf is resolved, as `tests/display.rs` pins for one level.
    let refused = refusal(
        &mut notebook,
        "(select (thing/page thing:a is: ?p display: ?d))",
    )
    .await?;
    assert!(
        matches!(&refused, Error::Refused(why) if why.contains("ask with `display:` bound")),
        "{refused:?}"
    );
    Ok(())
}

/// A pin, not a decision: a call that writes `display: :tui` fits both
/// a definition whose head holds `:tui` there and one whose head holds
/// a variable, and is refused as fitting several. Whether the more
/// specific one wins is open with the maintainer (gaps row 65).
#[dialog_common::test]
async fn it_refuses_a_constant_that_fits_a_constant_head_and_a_variable_one() -> Result<()> {
    let mut notebook = holding(
        r#"
        (query (thing/label ?x is: ?l display: :tui)
          (thing ?x title: ?l ...))
        (query (thing/label ?x is: ?l display: ?d)
          (thing ?x size: ?l title: ?d))
        "#,
    )
    .await?;
    let refused = refusal(
        &mut notebook,
        "(select (thing/label ?x is: ?l display: :tui))",
    )
    .await?;
    assert!(
        matches!(&refused, Error::Several(_, candidates, _) if candidates.len() == 2),
        "{refused:?}"
    );
    Ok(())
}
