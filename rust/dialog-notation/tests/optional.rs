//! A concept's optional field, `optional: true` on its line, as the
//! engine has it since #932 (the maintainer, 2026-12-01): binding an
//! optional field to a variable means present or absent. An entity
//! without the field is read, its variable absent; a write may leave
//! the field out; a read may leave it out without `...`, and is then
//! the read that does not say it.
//!
//! What an absent variable does where it is read again is the engine's,
//! pinned here as the notation reaches it: it equals only another
//! absent, so a second optional field read into it holds where both are
//! absent or both equal; a required field read into it, or `(== ?r v)`,
//! never holds; `(!= ?r v)`, the absence of `==`, always holds.
//!
//! A variable bound by an optional field and read nowhere else tests
//! nothing, present and absent alike, and the engine drops it: the
//! notation refuses it, saying to drop it or read it.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::view::mount::Edit;
use dialog_notation::{Analyzer, Declaration, check};
use dialog_query::ConceptDescriptor;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// An account: a required name, an optional `retired-at`, an optional
/// `noted-at`, and a required label. Alice retired in 2026 and is
/// labelled 2026; bob has not retired and is labelled x.
const ACCOUNTS: &str = r#"
    (concept (account ?a name: ?n retired-at: ?r noted-at: ?t label: ?l)
      (xyz.account/name of: ?a is: ?n as: :text cardinality: :one)
      (xyz.account/retired-at of: ?a is: ?r as: :text cardinality: :one optional: true)
      (xyz.account/noted-at of: ?a is: ?t as: :text cardinality: :one optional: true)
      (xyz.account/label of: ?a is: ?l as: :text cardinality: :one))
    (assert (account account:alice name: "alice" retired-at: "2026" label: "2026"))
    (assert (account account:bob name: "bob" label: "x"))
"#;

/// A notebook holding `ACCOUNTS`.
async fn accounts() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(ACCOUNTS).await?;
    Ok(notebook)
}

/// The names `premises` select, over `ACCOUNTS`.
async fn named(premises: &str) -> Result<Vec<String>> {
    let mut notebook = accounts().await?;
    Ok(notebook
        .submit(&format!(
            "(query (account/named ?a is: ?n) (account ?a name: ?n ...) {premises})\n(select (account/named ?a is: ?n))"
        ))
        .await?
        .0)
}

/// The refusal `text` meets over `ACCOUNTS`.
async fn refused(text: &str) -> Result<String> {
    let mut notebook = accounts().await?;
    match notebook.submit(text).await {
        Ok(answer) => anyhow::bail!("{text} is answered: {answer:?}"),
        Err(error) => Ok(format!("{error:#}")),
    }
}

#[dialog_common::test]
fn it_gives_an_optional_field_the_concept_the_engine_gives_its_descriptor() {
    let text = "(concept (account ?a name: ?n retired-at: ?r)\n  \
        (xyz.account/name of: ?a is: ?n as: :text cardinality: :one)\n  \
        (xyz.account/retired-at of: ?a is: ?r as: :text cardinality: :one optional: true))\n";
    let checked = check(&mut Analyzer::new().expect("the prelude"), text);
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let Some(Declaration::Concept(concept)) = checked.declarations().first() else {
        panic!("a concept: {:?}", checked.declarations());
    };
    let engine: ConceptDescriptor = serde_json::from_value(serde_json::json!({
        "with": {
            "name": { "the": "xyz.account/name", "as": "text:", "cardinality": "one" },
            "retired-at": {
                "the": "xyz.account/retired-at",
                "as": "text:",
                "cardinality": "one",
                "optional": true
            }
        }
    }))
    .expect("the engine reads the descriptor");
    assert_eq!(concept.descriptors[0].this(), engine.this());
    assert!(concept.lines[1].optional);
    assert!(!concept.lines[0].optional);
}

#[dialog_common::test]
async fn it_writes_an_entity_without_its_optional_field_and_reads_it_absent() -> Result<()> {
    let mut notebook = accounts().await?;
    assert_eq!(
        notebook
            .submit("(select (account ?a name: ?n retired-at: ?r noted-at: ?t label: ?l))")
            .await?
            .0,
        vec![
            r#"(xyz.account account:alice label: "2026" name: "alice" retired-at: "2026")"#,
            r#"(xyz.account account:bob label: "x" name: "bob")"#,
        ]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_concept_leaving_its_optional_fields_out() -> Result<()> {
    let mut notebook = accounts().await?;
    assert_eq!(
        notebook
            .submit("(select (account ?a name: ?n label: ?l))")
            .await?
            .0,
        vec![
            r#"(xyz.account account:alice label: "2026" name: "alice")"#,
            r#"(xyz.account account:bob label: "x" name: "bob")"#,
        ]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_still_refuses_a_write_leaving_out_a_required_field() -> Result<()> {
    let refusal = refused(r#"(assert (account account:carol name: "carol"))"#).await?;
    assert!(refusal.contains("xyz.account/label"), "{refusal}");
    assert!(!refusal.contains("retired-at"), "{refusal}");
    Ok(())
}

#[dialog_common::test]
async fn it_reads_an_absent_variable_again_as_the_engine_does() -> Result<()> {
    // A second optional field: both absent, or both the same.
    assert_eq!(
        named("(account ?a retired-at: ?r noted-at: ?r ...)").await?,
        vec![r#"(account/named account:bob is: "bob")"#]
    );
    // A required field: never absent.
    assert_eq!(
        named("(account ?a retired-at: ?r label: ?r ...)").await?,
        vec![r#"(account/named account:alice is: "alice")"#]
    );
    // `==` never holds of an absent value, and `!=` always does.
    assert_eq!(
        named(r#"(account ?a retired-at: ?r ...) (== ?r is: "2026")"#).await?,
        vec![r#"(account/named account:alice is: "alice")"#]
    );
    assert_eq!(
        named(r#"(account ?a retired-at: ?r ...) (!= ?r is: "2026")"#).await?,
        vec![r#"(account/named account:bob is: "bob")"#]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_an_optional_field_bound_to_a_variable_read_nowhere_else() -> Result<()> {
    let refusal = refused(
        "(query (account/named ?a is: ?n) (account ?a name: ?n retired-at: ?r ...))\n\
         (select (account/named ?a is: ?n))",
    )
    .await?;
    assert!(
        refusal.contains("?r") && refusal.contains("retired-at") && refusal.contains("optional"),
        "{refusal}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_optional_other_than_true() -> Result<()> {
    let text = "(concept (account ?a name: ?n retired-at: ?r)\n  \
        (xyz.account/name of: ?a is: ?n as: :text cardinality: :one)\n  \
        (xyz.account/retired-at of: ?a is: ?r as: :text cardinality: :one optional: :yes))\n";
    let checked = check(&mut Analyzer::new()?, text);
    let refused = checked
        .refusals()
        .map(|refusal| refusal.message.clone())
        .collect::<Vec<_>>();
    assert!(
        refused
            .iter()
            .any(|message| message.contains("optional: true")),
        "{refused:?}"
    );
    Ok(())
}

/// A stored rule's head that says a variable only optional fields bind
/// would conclude nothing where the field is absent, and Dialog-DB
/// refuses such a rule (`RequiredHeadFromOptional`): it is refused in
/// the author's terms. A query so written keeps the row instead
/// (`it_keeps_the_row_of_a_query_saying_an_absent_value`). A select
/// reports the field where there is one.
#[dialog_common::test]
async fn it_refuses_a_head_saying_what_only_an_optional_field_binds() -> Result<()> {
    for form in ["rule"] {
        let refusal = refused(&format!(
            "({form} (account/retired ?a is: ?r) (account ?a retired-at: ?r ...))\n\
             (select (account/retired ?a is: ?r))"
        ))
        .await?;
        assert!(
            refusal.contains("?r") && refusal.contains("only the optional `retired-at:`"),
            "{form}: {refusal}"
        );
    }
    let mut notebook = accounts().await?;
    assert_eq!(
        notebook
            .submit("(select (account ?a retired-at: ?r ...))")
            .await?
            .0,
        vec![
            r#"(xyz.account account:alice retired-at: "2026")"#,
            "(xyz.account account:bob)",
        ]
    );
    Ok(())
}

/// The claims of the accounts' fields a view reads, of the attributes
/// `ACCOUNTS` declares.
const FIELDS: &str = r#"
    (claim (:account/name text) :xyz.account/name)
    (claim (:account/retired-at text) :xyz.account/retired-at)
    (claim (:account/label text) :xyz.account/label)"#;

/// A view template reads what it says: a hole, an attribute's value, a
/// field an event posts. A variable bound by an optional field and said
/// in the template is read, and the definition stands.
#[dialog_common::test]
fn it_counts_what_a_view_template_says_as_read() {
    let text = format!(
        "{ACCOUNTS}{FIELDS}\n(claim (:account/row {{:html any}}) :xyz.account/row)\n\
         (view (?a :account/row {{:html ?row}})\n  \
         (?a :account/name ?n)\n  \
         (?a :account/retired-at (option ?r))\n  \
         (?row = [:li {{:title ?r}} ?n]))\n"
    );
    let checked = check(
        &mut Analyzer::new()
            .expect("the prelude")
            .with_policies(dialog_html::policies()),
        &text,
    );
    let refused: Vec<String> = checked
        .refusals()
        .map(|refusal| refusal.message.clone())
        .collect();
    assert!(refused.is_empty(), "{refused:?}");
}

/// A template reads only its own definition's variables: a view's
/// template saying a variable of the same name reads nothing of a query
/// beside it.
#[dialog_common::test]
async fn it_counts_no_other_querys_template_as_read() -> Result<()> {
    let refusal = refused(&format!(
        "{FIELDS}\n(claim (:account/shown {{:html any}}) :xyz.account/shown)\n\
         (view (?a :account/shown {{:html ?row}})\n  \
           (?a :account/label ?r)\n  \
           (?row = [:li ?r]))\n\
         (query (account/named ?a is: ?n) (account ?a name: ?n retired-at: ?r ...))\n\
         (select (account/named ?a is: ?n))"
    ))
    .await?;
    assert!(
        refusal.contains("?r") && refusal.contains("retired-at"),
        "{refusal}"
    );
    Ok(())
}

/// What a query's head says that only optional fields bind is an
/// optional column: the row stays, the value absent, as a select of the
/// concept leaves the field out. A required premise binding it too makes
/// it required again.
#[dialog_common::test]
async fn it_keeps_the_row_of_a_query_saying_an_absent_value() -> Result<()> {
    let mut notebook = accounts().await?;
    assert_eq!(
        notebook
            .submit(
                "(query (account/retired ?a is: ?r) (account ?a retired-at: ?r ...))\n\
                 (select (account/retired ?a is: ?r))"
            )
            .await?
            .0,
        vec![
            r#"(account/retired account:alice is: "2026")"#,
            "(account/retired account:bob)",
        ]
    );
    assert_eq!(
        notebook
            .submit(
                "(query (account/same ?a is: ?r) (account ?a retired-at: ?r label: ?r ...))\n\
                 (select (account/same ?a is: ?r))"
            )
            .await?
            .0,
        vec![r#"(account/same account:alice is: "2026")"#]
    );
    Ok(())
}

/// A call that says a value, a constant or a variable already bound, of a
/// parameter the callee answers absent, is not answered by that row: an
/// absent value equals no value, through a call as through a read.
#[dialog_common::test]
async fn it_matches_no_said_value_to_an_absent_answer_of_a_call() -> Result<()> {
    let callee = "(query (account/retired ?a is: ?r) (account ?a retired-at: ?r ...))";
    let mut notebook = accounts().await?;
    notebook.submit(callee).await?;
    assert_eq!(
        notebook
            .submit(
                "(query (account/old ?a is: ?a) (account/retired ?a is: \"1999\"))\n\
                 (select (account/old ?a is: ?a))"
            )
            .await?
            .0,
        Vec::<String>::new()
    );
    assert_eq!(
        notebook
            .submit(
                "(query (account/then ?a is: ?a) (account/retired ?a is: \"2026\"))\n\
                 (select (account/then ?a is: ?a))"
            )
            .await?
            .0,
        vec!["(account/then account:alice is: account:alice)"]
    );
    assert_eq!(
        notebook
            .submit(
                "(query (account/match ?a is: ?l) (account ?a label: ?l ...) (account/retired ?a is: ?l))\n\
                 (select (account/match ?a is: ?l))"
            )
            .await?
            .0,
        vec![r#"(account/match account:alice is: "2026")"#]
    );
    Ok(())
}

/// Two queries of one name, told apart by a head constant, each have a
/// parameter optional where their own body binds it only optionally:
/// the ask is answered by the one it fits, and that one's absent row is
/// kept. A query has one body, so neither's rows are the other's.
#[dialog_common::test]
async fn it_keeps_the_absent_row_of_the_definition_an_ask_fits() -> Result<()> {
    let mut notebook = accounts().await?;
    let definitions = "(query (account/note ?a is: ?x field: :name) (account ?a name: ?x ...))\n\
         (query (account/note ?a is: ?x field: :retired) (account ?a retired-at: ?x ...))";
    let mut named = notebook
        .submit(&format!(
            "{definitions}\n(select (account/note ?a is: ?x field: :name))"
        ))
        .await?
        .0;
    named.sort();
    assert_eq!(
        named,
        vec![
            r#"(account/note account:alice field: :name is: "alice")"#,
            r#"(account/note account:bob field: :name is: "bob")"#,
        ]
    );
    let mut retired = notebook
        .submit("(select (account/note ?a is: ?x field: :retired))")
        .await?
        .0;
    retired.sort();
    assert_eq!(
        retired,
        vec![
            r#"(account/note account:alice field: :retired is: "2026")"#,
            "(account/note account:bob field: :retired)",
        ]
    );
    Ok(())
}

/// The calls of a query that exposes an optional field, two deep: a
/// caller reads its parameter as optional, and says it as an optional
/// column. The same whichever is defined first.
#[dialog_common::test]
async fn it_carries_an_optional_parameter_through_a_call_in_either_order() -> Result<()> {
    let callee = "(query (account/retired ?a is: ?r) (account ?a retired-at: ?r ...))";
    let caller = "(query (account/later ?a is: ?x) (account/retired ?a is: ?x))";
    let ask = "(select (account/later ?a is: ?x))";
    for (first, second) in [(callee, caller), (caller, callee)] {
        let mut notebook = accounts().await?;
        assert_eq!(
            notebook
                .submit(&format!("{first}\n{second}\n{ask}"))
                .await?
                .0,
            vec![
                r#"(account/later account:alice is: "2026")"#,
                "(account/later account:bob)",
            ],
            "{first} then {second}"
        );
    }
    Ok(())
}

/// A caller that binds an optional parameter and reads it nowhere else
/// is refused, as a read of an optional field is.
#[dialog_common::test]
async fn it_refuses_a_call_binding_an_optional_parameter_once() -> Result<()> {
    let refusal = refused(
        "(query (account/retired ?a is: ?r) (account ?a retired-at: ?r ...))\n\
         (query (account/called ?a is: ?n) (account ?a name: ?n ...) (account/retired ?a is: ?x))\n\
         (select (account/called ?a is: ?n))",
    )
    .await?;
    assert!(refusal.contains("?x"), "{refusal}");
    Ok(())
}

/// A row is keyed by its entity, and nothing keys no row: an entity only
/// an optional field binds is refused, naming the field.
#[dialog_common::test]
async fn it_refuses_a_row_keyed_by_an_absent_value() -> Result<()> {
    let refusal = refused(
        "(query (account/by ?r is: ?n) (account ?a name: ?n retired-at: ?r ...))\n\
         (select (account/by ?r is: ?n))",
    )
    .await?;
    assert!(
        refusal.contains("?r") && refusal.contains("retired-at"),
        "{refusal}"
    );
    Ok(())
}

/// The query asked says which of its columns are optional, so a reader
/// of its plan sees a parameter that can be absent.
#[dialog_common::test]
fn it_says_which_columns_a_query_answers_optionally() {
    let text = format!(
        "{ACCOUNTS}\n(query (account/retired ?a is: ?r) (account ?a retired-at: ?r ...))\n\
         (select (account/retired ?a is: ?r))\n"
    );
    let checked = check(&mut Analyzer::new().expect("the prelude"), &text);
    let optional: Vec<String> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            dialog_notation::Step::Select(selection) => Some(selection),
            _ => None,
        })
        .flat_map(|selection| selection.optional())
        .collect();
    assert_eq!(optional, ["is"], "{:?}", checked.diagnostics());
}

/// Blocks with a name and an optional tag, a command that may leave the
/// tag out and one that may not.
const BLOCKS: &str = r#"
(claim (:app/name text) :app.app/name)
(claim (:blk/name text) :app.blk/name)
(claim (:blk/tag text) :app.blk/tag)
(command (:blk/untag! {:block entity :tag (option text)}) :app.blk/untag)
(command (:blk/strict! {:block entity :tag text}) :app.blk/strict)
(claim (:app/blocks {:html any}) :app.app/blocks)
(assert (app:main :app/name "main"))
(assert (blk:1 :blk/name "one"))
(assert (blk:1 :blk/tag "red"))
(assert (blk:2 :blk/name "two"))"#;

/// A view of `BLOCKS` whose row is `ROW`.
fn blocks(row: &str) -> String {
    format!(
        r#"(view (app:main :app/blocks {{:html ?h}})
             (app:main :app/name _)
             (?b :blk/name ?l)
             (?b :blk/tag (option ?t))
             (?h = [:ul ... #{{{row}}}]))"#
    )
}

/// An optional field shown in an element and sent by a handler of the
/// same row (the maintainer, 2026-12-03): the element that shows it is
/// drawn once where the field has a value and not at all where it has
/// none, the row stays, and the handler sends the command without the
/// field where it is absent. The same through a select, a page drawn
/// from the subscription, kept as the tag is written, and a fired
/// handler.
#[dialog_common::test]
async fn it_leaves_out_only_the_element_showing_an_absent_field_a_handler_sends() -> Result<()> {
    let row = r#"[:li ?l [:small ?t] [:button {:onclick (:blk/untag! {:block ?b :tag ?t})} "x"]]"#;
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!("{BLOCKS}\n{}", blocks(row)))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    let select = "(select (app:main :app/blocks {:html ?h}))";
    let (answer, _) = notebook.submit(select).await?;
    assert_eq!(
        answer,
        [concat!(
            r#"(app.app app:main blocks: {:html [:ul "#,
            r#"[:li "one" [:small "red"] [:button {:onclick (:blk/untag! block: blk:1 tag: "red")} "x"]] "#,
            r#"[:li "two" [:button {:onclick (:blk/untag! block: blk:2)} "x"]]]})"#
        )]
    );
    let mut page = notebook
        .page(select, dialog_html::StringHost::default())
        .await?;
    notebook.frame(&mut page).await?;
    assert_eq!(
        page.html.host().html(),
        "<ul><li>one<small>red</small><button>x</button></li><li>two<button>x</button></li></ul>"
    );
    // The second row's button sends the command without the tag.
    let command = page.html.fired(&dialog_html::Fired {
        binding: 1,
        data: Vec::new(),
    })?;
    assert_eq!(command.text()?, "(:blk/untag! {:block blk:2})");
    // Tagged, the second row gains its `small`, and its button the tag
    // it sends: an insert and a set of that row, nothing else.
    notebook
        .submit(r#"(assert (blk:2 :blk/tag "blue"))"#)
        .await?;
    let edits = notebook.frame(&mut page).await?;
    assert!(
        matches!(edits.as_slice(), [Edit::Insert { .. }, Edit::Set { .. }]),
        "{edits:?}"
    );
    let command = page.html.fired(&dialog_html::Fired {
        binding: 1,
        data: Vec::new(),
    })?;
    assert_eq!(
        command.text()?,
        r#"(:blk/untag! {:block blk:2 :tag "blue"})"#
    );
    assert_eq!(
        page.html.host().html(),
        "<ul><li>one<small>red</small><button>x</button></li><li>two<small>blue</small><button>x</button></li></ul>"
    );
    // Untagged again, only its `small` goes, and the button sends no tag.
    notebook
        .submit(r#"(retract (blk:2 :blk/tag "blue"))"#)
        .await?;
    let edits = notebook.frame(&mut page).await?;
    assert!(
        matches!(edits.as_slice(), [Edit::Remove { .. }, Edit::Set { .. }]),
        "{edits:?}"
    );
    assert_eq!(
        page.html.host().html(),
        "<ul><li>one<small>red</small><button>x</button></li><li>two<button>x</button></li></ul>"
    );
    Ok(())
}

/// A handler sending an optional field to a command whose field is
/// required is refused where the view is defined, naming the field: it
/// would have no value to send where the field is absent.
#[dialog_common::test]
async fn it_refuses_a_handler_sending_an_absent_field_to_a_required_one() -> Result<()> {
    let row = r#"[:li ?l [:small ?t] [:button {:onclick (:blk/strict! {:block ?b :tag ?t})} "x"]]"#;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{BLOCKS}\n{}", blocks(row)));
    let refused: Vec<_> = checked
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect();
    assert!(
        refused.iter().any(
            |error| matches!(error, dialog_notation::Error::Unfilled(..))
                && error.to_string().contains("tag")
        ),
        "{refused:?}"
    );
    assert!(checked.steps().is_empty(), "nothing is kept");
    Ok(())
}

/// A row whose own element shows the optional field, `[:li ?t [:small
/// ?t]]`, has no row where the field is absent (the element that shows
/// it is the row's own), and no repeat the author did not write is
/// refused: the second block has no row.
#[dialog_common::test]
async fn it_leaves_out_a_row_whose_own_element_shows_an_absent_field() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!("{BLOCKS}\n{}", blocks("[:li ?t [:small ?t]]")))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    let select = "(select (app:main :app/blocks {:html ?h}))";
    let (answer, _) = notebook.submit(select).await?;
    assert_eq!(
        answer,
        [r#"(app.app app:main blocks: {:html [:ul [:li "red" [:small "red"]]]})"#]
    );
    let mut page = notebook
        .page(select, dialog_html::StringHost::default())
        .await?;
    notebook.frame(&mut page).await?;
    assert_eq!(
        page.html.host().html(),
        "<ul><li>red<small>red</small></li></ul>"
    );
    notebook
        .submit(r#"(assert (blk:2 :blk/tag "blue"))"#)
        .await?;
    notebook.frame(&mut page).await?;
    assert_eq!(
        page.html.host().html(),
        "<ul><li>red<small>red</small></li><li>blue<small>blue</small></li></ul>"
    );
    Ok(())
}
