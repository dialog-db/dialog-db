//! An optional field, a premise `(?a :account/retired-at (option ?r))`,
//! as the engine has it since #932 (the maintainer, 2026-12-01): binding
//! an optional field to a variable means present or absent. An entity
//! without the field is read, its variable absent; an entity may be
//! written without the field; a read of a concept's record may leave the
//! field out, and is then the read that does not say it.
//!
//! What an absent variable does where it is read again is the engine's,
//! pinned here as the notation reaches it: it equals only another
//! absent, so a second optional field read into it holds where both are
//! absent or both equal; a required field read into it, or `(?r = v)`,
//! never holds; `(unless (?r = v))`, the absence of `=`, always holds.
//!
//! A variable bound by an optional field and read nowhere else tests
//! nothing, present and absent alike, and the engine drops it: the
//! notation refuses it, saying to drop it or read it.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Analyzer;
use dialog_notation::compiler::check;
use dialog_notation::view::mount::Edit;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The claims of the accounts' fields: a required name, an optional
/// `retired-at`, an optional `noted-at`, and a required label, as the
/// concept `RECORD` reads them.
const FIELDS: &str = r#"
    (concept :account/name :the xyz.account/name :as text)
    (concept :account/retired-at :the xyz.account/retired-at :as text)
    (concept :account/noted-at :the xyz.account/noted-at :as text)
    (concept :account/label :the xyz.account/label :as text)"#;

/// Two accounts of `FIELDS`. Alice retired in 2026 and is labelled 2026;
/// bob has not retired, is written without the field, and is labelled x.
const ACCOUNTS: &str = r#"
    (assert (account:alice :account/name "alice" :account/retired-at "2026" :account/label "2026"))
    (assert (account:bob :account/name "bob" :account/label "x"))
"#;

/// An account's record: its required name and label, and its optional
/// `retired-at` and `noted-at`.
const RECORD: &str =
    "(concept :account/record :the xyz.account/record :as {:label text :name text :noted-at (option text) :retired-at (option text)})
     (rule (deduce (?a :account/record {:name ?n :retired-at (option ?r) :noted-at (option ?t) :label ?l}))
      (?a :account/name ?n)
      (?a :account/retired-at (option ?r))
      (?a :account/noted-at (option ?t))
      (?a :account/label ?l))";

/// A notebook holding `FIELDS`, `ACCOUNTS` and the `RECORD` of each.
async fn accounts() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(FIELDS).await?;
    notebook.submit(ACCOUNTS).await?;
    notebook.submit(RECORD).await?;
    Ok(notebook)
}

/// The names `premises` select, over `ACCOUNTS`.
async fn named(premises: &str) -> Result<Vec<String>> {
    let mut notebook = accounts().await?;
    Ok(notebook
        .submit(&format!(
            "(concept :account/named :the app.account/named :as text)\n(rule (deduce (?a :account/named ?n)) (?a :account/name ?n) {premises})\n(select (?a :account/named ?n))"
        ))
        .await?
        .0)
}

#[dialog_common::test]
async fn it_writes_an_entity_without_its_optional_field_and_reads_it_absent() -> Result<()> {
    let mut notebook = accounts().await?;
    assert_eq!(
        notebook.submit("(select (?a :account/record ?v))").await?.0,
        vec![
            r#"(account:alice :account/record {:label "2026" :name "alice" :retired-at "2026"})"#,
            r#"(account:bob :account/record {:label "x" :name "bob"})"#,
        ]
    );
    Ok(())
}

/// A read of the record that says only its required fields answers
/// every account, the record whole, optional fields and all.
#[dialog_common::test]
async fn it_reads_a_concept_leaving_its_optional_fields_out() -> Result<()> {
    let mut notebook = accounts().await?;
    assert_eq!(
        notebook
            .submit("(select (?a :account/record {:name ?n :label ?l}))")
            .await?
            .0,
        vec![
            r#"(account:alice :account/record {:label "2026" :name "alice" :retired-at "2026"})"#,
            r#"(account:bob :account/record {:label "x" :name "bob"})"#,
        ]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_an_absent_variable_again_as_the_engine_does() -> Result<()> {
    // A second optional field: both absent, or both the same.
    assert_eq!(
        named("(?a :account/retired-at (option ?r)) (?a :account/noted-at (option ?r))").await?,
        vec![r#"(account:bob :account/named "bob")"#]
    );
    // A required field: never absent.
    assert_eq!(
        named("(?a :account/retired-at (option ?r)) (?a :account/label ?r)").await?,
        vec![r#"(account:alice :account/named "alice")"#]
    );
    // `=` never holds of an absent value, and its absence always does.
    assert_eq!(
        named(r#"(?a :account/retired-at (option ?r)) (?r = "2026")"#).await?,
        vec![r#"(account:alice :account/named "alice")"#]
    );
    assert_eq!(
        named(r#"(?a :account/retired-at (option ?r)) (unless (?r = "2026"))"#).await?,
        vec![r#"(account:bob :account/named "bob")"#]
    );
    Ok(())
}

/// A `deduce` whose head says `?r`, which only an optional premise binds.
const RETIRED_RULE: &str = "(concept :account/retired :the xyz.account/retired :as text)
     (rule (deduce (?a :account/retired ?r))
       (?a :account/name _)
       (?a :account/retired-at (option ?r)))";

/// A stored rule's head that says a variable only optional fields bind
/// would conclude nothing where the field is absent, which its concept says
/// is always there: it is refused when the document is checked, naming the
/// variable, and nothing is kept. A
/// concept so written keeps the answer instead
/// (`it_keeps_the_answer_of_a_concept_saying_an_absent_value`).
#[dialog_common::test]
fn it_refuses_a_head_saying_what_only_an_optional_field_binds() -> Result<()> {
    let checked = check(&Analyzer::new()?, &format!("{FIELDS}\n{RETIRED_RULE}"));
    let refused: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refused.as_slice(), [refusal]
            if matches!(refusal.refusal, Some(dialog_notation::Error::WritesUnmarked(_)))
                && refusal.message.contains("add the premise `(text ?r)`")),
        "{refused:?}"
    );
    assert!(checked.steps().is_empty(), "nothing is kept");
    Ok(())
}

/// The refusal of `it_refuses_a_head_saying_what_only_an_optional_field_binds`
/// in the author's terms: it names nothing the author did not write.
#[dialog_common::test]
fn it_refuses_a_head_saying_what_only_an_optional_field_binds_in_the_authors_terms() -> Result<()> {
    let text = format!("{FIELDS}\n{RETIRED_RULE}");
    let checked = check(&Analyzer::new()?, &text);
    let refused: Vec<String> = checked
        .refusals()
        .map(|refusal| refusal.message.clone())
        .collect();
    assert_eq!(refused.len(), 1, "{refused:?}");
    for message in &refused {
        session::spoken(&text, message);
        assert!(!message.contains("concept:"), "{message}");
    }
    Ok(())
}

/// A view template reads what it says: a hole, an attribute's value, a
/// field an event posts. A variable bound by an optional field and said
/// in the template is read, and the definition stands.
#[dialog_common::test]
fn it_counts_what_a_view_template_says_as_read() {
    let text = format!(
        "{FIELDS}{ACCOUNTS}\n(concept :account/row :the xyz.account/row :as {{:html any}})\n\
         (view/html (?a :account/row ?row)\n  \
         (?a :account/name ?n)\n  \
         (?a :account/retired-at (option ?r))\n  \
         (?row = [:li {{:title (option ?r)}} ?n]))\n"
    );
    let checked = check(
        &Analyzer::new()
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
const RETIRED: &str = "(concept :app-account/retired :the app.account/retired :as {:is (option any)}) (rule (deduce (?a :app-account/retired {:is (option ?r)}))\n  \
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
            .submit(&format!("{RETIRED}\n(select (?a :app-account/retired ?v))"))
            .await?
            .0,
        vec![
            r#"(account:alice :app-account/retired {:is "2026"})"#,
            "(account:bob :app-account/retired {})",
        ]
    );
    assert_eq!(
        notebook
            .submit(
                "(concept :account/same :the xyz.account/same :as {:is text})
                 (rule (deduce (?a :account/same {:is ?r}))\n  \
                   (?a :account/retired-at (option ?r))\n  \
                   (?a :account/label ?r))\n\
                 (select (?a :account/same ?v))"
            )
            .await?
            .0,
        vec![r#"(account:alice :account/same {:is "2026"})"#]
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
                "(concept :account/old :the app.account/old :as any) (rule (deduce (?a :account/old ?a)) (?a :app-account/retired {:is \"1999\"}))\n\
                 (select (?a :account/old ?a))"
            )
            .await?
            .0,
        Vec::<String>::new()
    );
    assert_eq!(
        notebook
            .submit(
                "(concept :account/then :the app.account/then :as any) (rule (deduce (?a :account/then ?a)) (?a :app-account/retired {:is \"2026\"}))\n\
                 (select (?a :account/then ?a))"
            )
            .await?
            .0,
        vec!["(account:alice :account/then account:alice)"]
    );
    assert_eq!(
        notebook
            .submit(
                "(concept :account/match :the app.account/match :as any) (rule (deduce (?a :account/match ?l)) (?a :account/label ?l) (?a :app-account/retired {:is (option ?l)}))\n\
                 (select (?a :account/match ?l))"
            )
            .await?
            .0,
        vec![r#"(account:alice :account/match "2026")"#]
    );
    Ok(())
}

/// Blocks with a name and an optional tag, a command that may leave the
/// tag out and one that may not.
const BLOCKS: &str = r#"
(concept :app/name :the app.app/name :as text)
(concept :blk/name :the app.blk/name :as text)
(concept :blk/tag :the app.blk/tag :as text)
(concept :blk/untag :the app.blk/untag :as {:block entity :tag (option text)})
(concept :blk/strict :the app.blk/strict :as {:block entity :tag text})
(concept :app/blocks :the app.app/blocks :as {:html any})
(assert (app:main :app/name "main"))
(assert (blk:1 :blk/name "one"))
(assert (blk:1 :blk/tag "red"))
(assert (blk:2 :blk/name "two"))"#;

/// A view of `BLOCKS` whose row is `ROW`.
fn blocks(row: &str) -> String {
    format!(
        r#"(view/html (app:main :app/blocks ?h)
             (app:main :app/name _)
             (?b :blk/name ?l)
             (?b :blk/tag (option ?t))
             (?h = [:ul ... (distinct {row})]))"#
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
    let row = r#"[:li ?l (option [:small ?t]) [:button {:onclick (:blk/untag! {:block ?b :tag (option ?t)})} "x"]]"#;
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
            r#"(app:main :app/blocks {:html [:ul "#,
            r#"[:li "one" [:small "red"] [:button {:onclick (:blk/untag! {:block blk:1 :tag "red"})} "x"]] "#,
            r#"[:li "two" [:button {:onclick (:blk/untag! {:block blk:2})} "x"]]]})"#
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
        command: None,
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
        command: None,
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
    let row = r#"[:li ?l (option [:small ?t]) [:button {:onclick (:blk/strict! {:block ?b :tag ?t})} "x"]]"#;
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{BLOCKS}\n{}", blocks(row)));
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

/// A premise that needs the optional field, `(text ?t)`, leaves out the rows
/// where it is absent, so the row's own element shows it without a mark, `[:li
/// ?t [:small ?t]]`: the second block has no row.
#[dialog_common::test]
async fn it_leaves_out_a_row_whose_premises_need_an_absent_field() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!(
            "{BLOCKS}\n{}",
            blocks("[:li ?t [:small ?t]]").replace("(option ?t))", "(option ?t)) (text ?t)")
        ))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    let select = "(select (app:main :app/blocks {:html ?h}))";
    let (answer, _) = notebook.submit(select).await?;
    assert_eq!(
        answer,
        [r#"(app:main :app/blocks {:html [:ul [:li "red" [:small "red"]]]})"#]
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
        "<ul><li>blue<small>blue</small></li><li>red<small>red</small></li></ul>"
    );
    Ok(())
}
