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
//! absent or both equal; a required field read into it, or `(?r = v)`,
//! never holds; `(?r != v)`, the absence of `=`, always holds.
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

/// The claims of the accounts' fields, of the attributes `ACCOUNTS`
/// declares, that a concept's premises read.
const FIELDS: &str = r#"
    (claim (:account/name text) :xyz.account/name)
    (claim (:account/retired-at text) :xyz.account/retired-at)
    (claim (:account/noted-at text) :xyz.account/noted-at)
    (claim (:account/label text) :xyz.account/label)"#;

/// A notebook holding `ACCOUNTS` and their `FIELDS`.
async fn accounts() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(ACCOUNTS).await?;
    notebook.submit(FIELDS).await?;
    Ok(notebook)
}

/// The names `premises` select, over `ACCOUNTS`.
async fn named(premises: &str) -> Result<Vec<String>> {
    let mut notebook = accounts().await?;
    Ok(notebook
        .submit(&format!(
            "(concept (?a :account/named ?n) (?a :account/name ?n) {premises})\n(select (?a :account/named ?n))"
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
        named("(?a :account/retired-at (option ?r)) (?a :account/noted-at (option ?r))").await?,
        vec![r#"(concept.account account:bob named: "bob")"#]
    );
    // A required field: never absent.
    assert_eq!(
        named("(?a :account/retired-at (option ?r)) (?a :account/label ?r)").await?,
        vec![r#"(concept.account account:alice named: "alice")"#]
    );
    // `=` never holds of an absent value, and `!=` always does.
    assert_eq!(
        named(r#"(?a :account/retired-at (option ?r)) (?r = "2026")"#).await?,
        vec![r#"(concept.account account:alice named: "alice")"#]
    );
    assert_eq!(
        named(r#"(?a :account/retired-at (option ?r)) (?r != "2026")"#).await?,
        vec![r#"(concept.account account:bob named: "bob")"#]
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
/// the author's terms. A concept so written keeps the answer instead
/// (`it_keeps_the_answer_of_a_concept_saying_an_absent_value`). A select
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

/// A view template reads what it says: a hole, an attribute's value, a
/// field an event posts. A variable bound by an optional field and said
/// in the template is read, and the definition stands.
#[dialog_common::test]
fn it_counts_what_a_view_template_says_as_read() {
    let text = format!(
        "{ACCOUNTS}{FIELDS}\n(claim (:account/row {{:html any}}) :xyz.account/row)\n\
         (view/html (?a :account/row {{:html ?row}})\n  \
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

/// A concept of each account's `retired-at`, a field only an optional
/// premise binds, the account itself bound by its required name.
const RETIRED: &str = "(concept (?a :account/retired {:is ?r})\n  \
    (?a :account/name _)\n  \
    (?a :account/retired-at (option ?r)))";

/// What a concept's head says that only optional fields bind is an
/// optional member of its record: the answer stays, the member left out,
/// as a select of the older concept leaves the field out. A required
/// premise binding it too makes it required again.
#[dialog_common::test]
async fn it_keeps_the_answer_of_a_concept_saying_an_absent_value() -> Result<()> {
    let mut notebook = accounts().await?;
    assert_eq!(
        notebook
            .submit(&format!("{RETIRED}\n(select (?a :account/retired ?v))"))
            .await?
            .0,
        vec![
            r#"(concept.account account:alice retired: {:is "2026"})"#,
            "(concept.account account:bob retired: {})",
        ]
    );
    assert_eq!(
        notebook
            .submit(
                "(concept (?a :account/same {:is ?r})\n  \
                   (?a :account/retired-at (option ?r))\n  \
                   (?a :account/label ?r))\n\
                 (select (?a :account/same ?v))"
            )
            .await?
            .0,
        vec![r#"(concept.account account:alice same: {:is "2026"})"#]
    );
    Ok(())
}

/// A read of a concept that says a value, a constant or a variable
/// already bound, of a member the concept answers absent, is not
/// answered by that subject: an absent value equals no value, through a
/// concept as through a claim.
#[dialog_common::test]
async fn it_matches_no_said_value_to_an_absent_answer_of_a_concept() -> Result<()> {
    let mut notebook = accounts().await?;
    notebook.submit(RETIRED).await?;
    assert_eq!(
        notebook
            .submit(
                "(concept (?a :account/old ?a) (?a :account/retired {:is \"1999\"}))\n\
                 (select (?a :account/old ?a))"
            )
            .await?
            .0,
        Vec::<String>::new()
    );
    assert_eq!(
        notebook
            .submit(
                "(concept (?a :account/then ?a) (?a :account/retired {:is \"2026\"}))\n\
                 (select (?a :account/then ?a))"
            )
            .await?
            .0,
        vec!["(concept.account account:alice then: account:alice)"]
    );
    assert_eq!(
        notebook
            .submit(
                "(concept (?a :account/match ?l) (?a :account/label ?l) (?a :account/retired {:is ?l}))\n\
                 (select (?a :account/match ?l))"
            )
            .await?
            .0,
        vec![r#"(concept.account account:alice match: "2026")"#]
    );
    Ok(())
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
        r#"(view/html (app:main :app/blocks {{:html ?h}})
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
