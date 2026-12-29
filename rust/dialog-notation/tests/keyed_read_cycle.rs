//! A cycle through a negation closed by a stored rule reading a keyed
//! collection and a stored rule concluding entries of it is set aside
//! whatever order the two arrive in: in one document, the reader first,
//! the concluder first, or the second rule synced from a peer. The
//! newest rule of the cycle is reported quarantined, and every read
//! answers, the unrelated ones as before.

use anyhow::Result;
use dialog_notation::LeftOut;
use dialog_query::Entity;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The collection, the concept reading it at every key, a to-do and the
/// rule reading the collection into `todo/done`.
const READER: &str = r#"
(concept :list/item :the xyz.list.item :as {text entity})
(concept :todo/title :the xyz.todo/title :as text)
(concept :list/keyed :the xyz.list/keyed :as {:key text :member entity})
(rule (deduce (?l :list/keyed* {:key ?k :member ?r}))
  (?l :list/item* {?k ?r}))
(concept :todo/done :the xyz.todo/done :as text)
(assert (todo:b :todo/title "b"))
(rule (deduce (?t :todo/done "y"))
  (?l :list/item* {?k ?t}))
"#;

/// The rule concluding entries of the collection from what `todo/done`
/// does not hold, which closes the cycle through the negation.
const CONCLUDER: &str = r#"
(rule (deduce (list:todos :list/item* {?x ?t}))
  (?t :todo/title ?x)
  (unless (?t :todo/done _)))
"#;

/// [`READER`] reading the collection by a text key.
const READER_AT_KEY: &str = r#"
(concept :list/item :the xyz.list.item :as {text entity})
(concept :todo/title :the xyz.todo/title :as text)
(concept :list/keyed :the xyz.list/keyed :as {:key text :member entity})
(rule (deduce (?l :list/keyed* {:key ?k :member ?r}))
  (?l :list/item* {?k ?r}))
(concept :todo/done :the xyz.todo/done :as text)
(assert (todo:b :todo/title "b"))
(rule (deduce (?t :todo/done "y"))
  (?l :list/item* {"b" ?t}))
"#;

/// [`READER`] reading the collection optionally.
const READER_OPTIONAL: &str = r#"
(concept :list/item :the xyz.list.item :as {text entity})
(concept :todo/title :the xyz.todo/title :as text)
(concept :list/keyed :the xyz.list/keyed :as {:key text :member entity})
(rule (deduce (?l :list/keyed* {:key ?k :member ?r}))
  (?l :list/item* {?k ?r}))
(concept :todo/done :the xyz.todo/done :as text)
(concept :todo/seen :the xyz.todo/seen :as text)
(assert (todo:b :todo/title "b"))
(assert (todo:b :todo/seen "s"))
(rule (deduce (?t :todo/done "y"))
  (?t :todo/seen _)
  (list:todos :list/item* {"b" (option ?t)}))
"#;

/// A relation nothing in the cycle touches, written beside it.
const UNRELATED: &str = r#"
(concept :note/body :the xyz.note/body :as text)
(assert (note:a :note/body "kept"))
"#;

/// `into` pulls `from`: what `from` committed arrives as a peer's data.
async fn pull(into: &mut Notebook, from: &Notebook) -> Result<()> {
    into.branch
        .set_upstream(&from.branch)
        .perform(&into.operator)
        .await?;
    into.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&into.operator)
        .await?;
    Ok(())
}

async fn submitted(notebook: &mut Notebook, text: &str) -> Result<()> {
    // As a peer's where the text closes a cycle, which no commit takes.
    let diagnostics = notebook.lands(text).await?.unwrap_or_default();
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

/// The rows `select` answers, and the rules the read says it left out;
/// any other diagnostic is an error.
async fn read(notebook: &mut Notebook, select: &str) -> Result<(Vec<String>, Vec<Entity>)> {
    let (answers, diagnostics) = notebook.submit(select).await?;
    let mut left_out = Vec::new();
    for diagnostic in diagnostics {
        match diagnostic.left_out {
            Some(LeftOut::Rule { rule, .. }) => left_out.push(rule),
            _ => anyhow::bail!("{diagnostic:?}"),
        }
    }
    Ok((answers, left_out))
}

async fn answers(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    Ok(read(notebook, select).await?.0)
}

/// Every read of the replica answers, the unrelated note as written with
/// nothing left out, and one rule of the cycle is reported quarantined,
/// the one the reads through the cycle say they left out.
async fn set_aside(notebook: &mut Notebook) -> Result<String> {
    let mut left = Vec::new();
    for select in [
        "(select (?t :todo/done ?x))",
        "(select (?l :list/keyed* {:key ?k :member ?r}))",
        "(select (?l :list/item* {?k ?r}))",
    ] {
        let (_, left_out) = read(notebook, select).await?;
        left.extend(left_out.into_iter().map(|rule| (select, rule)));
    }
    let quarantined = answers(
        notebook,
        "(concept :rule/quarantined :the dialog.rule/quarantined :as entity)
         (select (?r :rule/quarantined ?c))",
    )
    .await?;
    let [quarantined] = <[String; 1]>::try_from(quarantined)
        .map_err(|rows| anyhow::anyhow!("one rule is set aside: {rows:?}"))?;
    for (select, rule) in left {
        assert!(
            quarantined.contains(&rule.to_string()),
            "{select} leaves out only the quarantined rule, not {rule}: {quarantined}"
        );
    }
    assert_eq!(
        read(notebook, "(select (?n :note/body ?b))").await?,
        (vec![r#"(note:a :note/body "kept")"#.to_string()], vec![]),
        "an unrelated read answers as before"
    );
    Ok(quarantined)
}

/// The two rules installed by one document: the cycle is set aside.
#[dialog_common::test]
async fn a_negation_cycle_through_a_keyed_read_in_one_document_is_set_aside() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, UNRELATED).await?;
    submitted(&mut notebook, &format!("{READER}{CONCLUDER}")).await?;
    set_aside(&mut notebook).await?;
    Ok(())
}

/// The reader installed first and the concluder after it: the concluder,
/// the newest, is set aside, and the reader answers as it did.
#[dialog_common::test]
async fn a_negation_cycle_closed_by_a_concluder_after_the_reader_is_set_aside() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, UNRELATED).await?;
    submitted(&mut notebook, READER).await?;
    submitted(&mut notebook, CONCLUDER).await?;
    set_aside(&mut notebook).await?;
    assert_eq!(
        answers(&mut notebook, "(select (?t :todo/done ?x))").await?,
        Vec::<String>::new(),
        "with the concluder set aside, the list holds nothing to read"
    );
    Ok(())
}

/// The concluder installed first and the reader after it: the reader,
/// the newest, is set aside, and the concluder answers as it did.
#[dialog_common::test]
async fn a_negation_cycle_closed_by_a_reader_after_the_concluder_is_set_aside() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, UNRELATED).await?;
    submitted(
        &mut notebook,
        r#"(concept :list/item :the xyz.list.item :as {text entity})
           (concept :todo/title :the xyz.todo/title :as text)
           (concept :todo/done :the xyz.todo/done :as text)"#,
    )
    .await?;
    submitted(&mut notebook, CONCLUDER).await?;
    submitted(&mut notebook, READER).await?;
    set_aside(&mut notebook).await?;
    assert_eq!(
        answers(&mut notebook, "(select (?l :list/item* {?k ?r}))").await?,
        [r#"(list:todos :list/item* {"b" todo:b})"#],
        "with the reader set aside, nothing is done and the list holds the to-do"
    );
    Ok(())
}

/// The reader on this replica, the concluder synced from a peer that
/// installed it: the merged replica opens, answers, and sets the
/// concluder aside.
#[dialog_common::test]
async fn a_negation_cycle_a_peer_closes_through_a_keyed_read_is_set_aside() -> Result<()> {
    let (mut main, mut other) = Notebook::open_two().await?;
    submitted(&mut main, UNRELATED).await?;
    submitted(&mut main, READER).await?;
    submitted(
        &mut other,
        r#"(concept :list/item :the xyz.list.item :as {text entity})
           (concept :todo/title :the xyz.todo/title :as text)
           (concept :todo/done :the xyz.todo/done :as text)"#,
    )
    .await?;
    submitted(&mut other, CONCLUDER).await?;
    pull(&mut main, &other).await?;
    set_aside(&mut main).await?;
    Ok(())
}

/// The cycle through a read of the collection at a text key, the
/// concluder installed after the reader: set aside.
#[dialog_common::test]
async fn a_negation_cycle_through_a_read_at_a_text_key_is_set_aside() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, UNRELATED).await?;
    submitted(&mut notebook, READER_AT_KEY).await?;
    submitted(&mut notebook, CONCLUDER).await?;
    set_aside(&mut notebook).await?;
    Ok(())
}

/// The cycle through an optional read of the collection, the concluder
/// installed after the reader: set aside.
#[dialog_common::test]
async fn a_negation_cycle_through_an_optional_keyed_read_is_set_aside() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, UNRELATED).await?;
    submitted(&mut notebook, READER_OPTIONAL).await?;
    submitted(&mut notebook, CONCLUDER).await?;
    set_aside(&mut notebook).await?;
    Ok(())
}

/// The same cycle through a named relation: the concluder installed
/// after the reader is set aside.
#[dialog_common::test]
async fn a_negation_cycle_through_a_named_relation_is_set_aside() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, UNRELATED).await?;
    submitted(
        &mut notebook,
        r#"(concept :list/item :the xyz.list.item :as {text entity})
           (concept :list/next :the xyz.list/next :as entity)
           (concept :todo/title :the xyz.todo/title :as text)
           (concept :list/keyed :the xyz.list/keyed :as {:key text :member entity})
           (rule (deduce (?l :list/keyed* {:key ?k :member ?r}))
             (?l :list/item* {?k ?r}))
           (concept :todo/done :the xyz.todo/done :as text)
           (assert (todo:b :todo/title "b"))
           (rule (deduce (?t :todo/done "y"))
             (?l :list/next* ?t))"#,
    )
    .await?;
    submitted(
        &mut notebook,
        r#"(rule (deduce (list:todos :list/next* ?t))
             (?t :todo/title ?x)
             (unless (?t :todo/done _)))"#,
    )
    .await?;
    set_aside(&mut notebook).await?;
    Ok(())
}

/// A recursion through a named relation read as a fact reaches its
/// fixpoint: the list after next holds every member.
#[dialog_common::test]
async fn a_recursion_through_a_named_relation_reaches_its_fixpoint() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submitted(
        &mut notebook,
        r#"(concept :list/member :the xyz.list/member :as entity)
           (concept :list/next :the xyz.list/next :as entity)
           (assert (list:a :list/member* todo:a))
           (assert (list:a :list/next list:b))
           (assert (list:b :list/next list:c))
           (assert (list:c :list/next list:a))"#,
    )
    .await?;
    submitted(
        &mut notebook,
        r#"(rule (deduce (?after :list/member* ?r))
             (?l :list/member* ?r)
             (?l :list/next ?after))"#,
    )
    .await?;
    assert_eq!(
        answers(&mut notebook, "(select (?l :list/member* ?r))").await?,
        [
            "(list:a :list/member* todo:a)",
            "(list:b :list/member* todo:a)",
            "(list:c :list/member* todo:a)",
        ]
    );
    Ok(())
}

/// The rules `notebook` stores, the ones it answers an error of, and the
/// ones it answers as quarantined, each by the identity it says.
async fn identities(notebook: &mut Notebook) -> Result<[Vec<String>; 3]> {
    let mut listed: [Vec<String>; 3] = Default::default();
    for (at, (name, kind)) in [
        ("source", "bytes"),
        ("error", "text"),
        ("quarantined", "entity"),
    ]
    .into_iter()
    .enumerate()
    {
        let rows = answers(
            notebook,
            &format!(
                "(concept :rule/{name} :the dialog.rule/{name} :as {kind})
                 (select (?r :rule/{name} _))"
            ),
        )
        .await?;
        for row in rows {
            let rule = row.trim_start_matches('(').split(' ').next();
            listed[at].push(rule.unwrap_or_default().to_string());
        }
    }
    Ok(listed)
}

/// What is set aside is reported under the identity it is stored by,
/// where the read rewrote the rule to read a collection's entries, and
/// where it did not.
#[dialog_common::test]
async fn it_reports_a_rule_set_aside_under_its_stored_identity() -> Result<()> {
    const CLAIMS: &str = r#"
(concept :doc/tags :the xyz.doc.tags :as {text text})
(concept :doc/label :the xyz.doc/label :as text)
(concept :doc/key :the xyz.doc/key :as text)
(concept :doc/seen :the xyz.doc/seen :as text)
"#;
    const A: &str = r#"
(rule (deduce (?d :doc/tags* {?key ?label}))
  (?d :doc/label ?label)
  (?d :doc/key ?key)
  (unless (?d :doc/seen* ?label)))
"#;
    const B: &str = r#"
(rule (deduce (?d :doc/seen* ?tag))
  (?d :doc/tags* {"a" ?tag}))
"#;
    for [first, last] in [[A, B], [B, A]] {
        let (mut mine, mut peer) = Notebook::open_two().await?;
        submitted(&mut mine, CLAIMS).await?;
        submitted(&mut mine, first).await?;
        let [older, ..] = identities(&mut mine).await?;
        pull(&mut peer, &mine).await?;
        submitted(&mut peer, CLAIMS).await?;
        submitted(&mut peer, last).await?;
        pull(&mut mine, &peer).await?;
        let mut left_out = Vec::new();
        for select in [
            "(select (?d :doc/seen* ?s))",
            "(select (?d :doc/tags* {?k ?l}))",
        ] {
            let (_, left) = read(&mut mine, select).await?;
            left_out.push(left.iter().map(ToString::to_string).collect::<Vec<_>>());
        }
        let [stored, errors, quarantined] = identities(&mut mine).await?;
        assert_eq!(stored.len(), 2, "{stored:?}");
        let newer: Vec<_> = stored
            .into_iter()
            .filter(|rule| !older.contains(rule))
            .collect();
        assert_eq!(left_out, [newer.clone(), newer.clone()]);
        assert_eq!(quarantined, newer);
        assert_eq!(errors, newer);
    }
    Ok(())
}
