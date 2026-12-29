//! Review probes for port A (`wip/m1-port-a-cloud` at 3002d7dbe).
//!
//! - A5: a select answers the facts an author could write back. Two
//!   probes fail at 3002d7dbe: a select of two relations whose names end
//!   alike answers one relation's value for both, and a select of
//!   several relations whose value is a pattern or `_` answers in the
//!   older label form, which no author writes back.
//! - What A5 prints for records, keyed entries, entities, text and
//!   floats reads back as the same tree and writes back as the same
//!   fact.
//! - A deduction says nowhere its conclusion goes: spellings the slice's
//!   own test does not name are refused at the check with the specific
//!   variant, nothing installed.

use anyhow::{Context as _, Result};
use dialog_notation::{Error, Syntax};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The claims the A5 probes read and write.
const CLAIMS: &str = r#"(concept :t/rec :the xyz.t/rec :as {:b text :a integer :c (option text)})
    (concept :t/text :the xyz.t/text :as text)
    (concept :t/num :the xyz.t/num :as integer)
    (concept :t/real :the xyz.t/real :as float)
    (concept :t/ref :the xyz.t/ref :as entity)
    (concept :t/nest :the xyz.t/nest :as {:inner any})
    (concept :t/at :the xyz.t.at :as {text entity})
    (concept :t/name :the xyz.t/name :as text)
    (concept :u/name :the xyz.u/name :as text)"#;

/// The rows `text` answers on `notebook`'s branch, as trees, checked by
/// a fresh analyzer (so `text` carries its claims).
async fn rows(notebook: &Notebook, text: &str) -> Result<Vec<Syntax>> {
    let mut analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = dialog_notation::compiler::check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("refused: {}", refused.message);
    }
    let applied = dialog_notation::apply(
        &mut analyzer,
        &notebook.branch,
        &checked,
        &notebook.operator,
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let mut found = Vec::new();
    for form in applied.answers.forms {
        found.extend(
            form.answered
                .map_err(|error| anyhow::anyhow!("{error:?}"))?,
        );
    }
    Ok(found)
}

/// A notebook holding [`CLAIMS`] and `writes`.
async fn holding(writes: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for write in writes {
        notebook.submit(write).await?;
    }
    Ok(notebook)
}

/// A select of two relations whose names end alike, `:t/name` and
/// `:u/name`, answers each relation with its own value. At 3002d7dbe it
/// answers `(x:1 :t/name "A" :u/name "A")`, and in the other order
/// `(x:1 :u/name "B" :t/name "B")`: `Query::reported` finds a relation's
/// field by the last segment of its name, so both find the first field.
/// The answer is a fact the store does not hold.
#[dialog_common::test]
async fn a_select_of_two_relations_named_alike_answers_each_its_own_value() -> Result<()> {
    let mut notebook = holding(&[
        r#"(assert (x:1 :t/name "A"))"#,
        r#"(assert (x:1 :u/name "B"))"#,
    ])
    .await?;
    let (rows, _) = notebook
        .submit("(select (?x :t/name ?a :u/name ?b))")
        .await?;
    assert_eq!(rows, vec![r#"(x:1 :t/name "A" :u/name "B")"#]);
    let (rows, _) = notebook
        .submit("(select (?x :u/name ?b :t/name ?a))")
        .await?;
    assert_eq!(rows, vec![r#"(x:1 :u/name "B" :t/name "A")"#]);
    Ok(())
}

/// A select of several relations reports each (NI, "How a select's
/// answer is printed"), a pattern said as what it matched (the comment
/// in `Query::reported`). At 3002d7dbe a relation written with a pattern
/// that binds no field, `{:a 1 ...}`, or with `_`, makes the whole row
/// fall back to the older label form, `(xyz.t x:1 name: "A")`: an
/// answer no author writes back, of a select written in the agreed
/// spelling.
#[dialog_common::test]
async fn a_select_of_several_relations_never_answers_in_the_label_form() -> Result<()> {
    let mut notebook = holding(&[
        r#"(assert (x:1 :t/name "A"))"#,
        r#"(assert (x:1 :t/num 1))"#,
        r#"(assert (x:1 :t/rec {:a 1 :b "b"}))"#,
    ])
    .await?;
    for (select, expected) in [
        (
            "(select (?x :t/name ?a :t/rec {:a 1 ...}))",
            r#"(x:1 :t/name "A" :t/rec {:a 1 :b "b"})"#,
        ),
        (
            "(select (?x :t/name ?a :t/num _))",
            r#"(x:1 :t/name "A" :t/num 1)"#,
        ),
    ] {
        let (rows, _) = notebook.submit(select).await?;
        assert_eq!(rows, vec![expected], "{select}");
    }
    Ok(())
}

/// What a select answers reads back as the same tree, and written back
/// into another notebook answers the same: a record with quotes, a
/// backslash and a newline in its text, its keys in the order of their
/// words; a record nested under `any`; a keyed entry; an entity; text
/// with quotes, a backslash and a tab; negative and positive floats.
#[dialog_common::test]
async fn what_a_select_answers_reads_back_as_the_same_tree_and_fact() -> Result<()> {
    let writes = [
        r#"(assert (x:1 :t/rec {:b "q\"uote\\back\nnl" :a 1}))"#,
        r#"(assert (x:2 :t/rec {:b "b" :a -3 :c "c"}))"#,
        r#"(assert (x:1 :t/nest {:inner {:z "zz" :y 2}}))"#,
        r#"(assert (x:1 :t/at* {"k1" y:9}))"#,
        r#"(assert (x:1 :t/ref y:2))"#,
        r#"(assert (x:1 :t/text "say \"hi\" \\ 	 tab"))"#,
        r#"(assert (x:1 :t/real 1.0))"#,
        r#"(assert (x:2 :t/real -2.5))"#,
        r#"(assert (x:3 :t/real 1e300))"#,
    ];
    let notebook = holding(&writes).await?;
    for select in [
        "(select (?x :t/rec ?v))",
        "(select (?x :t/rec {:a ?a :b ?b ...}))",
        "(select (?x :t/nest ?v))",
        "(select (?x :t/at* {?k ?v}))",
        "(select (?x :t/ref ?v))",
        "(select (?x :t/text ?v))",
        "(select (?x :t/real ?v))",
    ] {
        let answered = rows(&notebook, &format!("{CLAIMS} {select}")).await?;
        assert!(!answered.is_empty(), "{select}: answers");
        let mut copy = holding(&[]).await?;
        for row in &answered {
            let printed = row.to_string();
            let back = dialog_notation::parse(&printed)?;
            assert_eq!(
                back.as_slice(),
                std::slice::from_ref(row),
                "{select}: {printed}"
            );
            copy.submit(&format!("(assert {printed})")).await?;
        }
        assert_eq!(
            rows(&copy, &format!("{CLAIMS} {select}")).await?,
            answered,
            "{select}: written back, it answers the same"
        );
    }
    Ok(())
}

/// Every spelling by which a deduction says where its conclusion goes: a
/// named memory, the primary named, the primitive fact in a named layer or a
/// variable one, several facts at once, and a record claim's head with
/// `:in`. Each installs its rule, but one into a channel, refused at the check
/// (`Error::Concluded`) with nothing installed.
#[dialog_common::test]
async fn it_takes_every_spelling_of_where_a_deduction_concludes_but_a_channel() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :doc/title :the xyz.doc/title :as text)
        (concept :doc/layer :the xyz.doc/layer :as entity)
        (concept :mail/body :the xyz.mail/body :as text)
        (concept :mail/kept :the xyz.mail/kept :as text)
        (concept :mail/mem :the xyz.mail/mem :as text)
        (concept :mail/card :the xyz.mail/card :as {:text text})
        (assert (doc:1 :doc/title "hello"))"#,
        )
        .await?;
    for (written, installs) in [
        (
            "(rule (deduce (?d :mail/body ?t :in memory:x)) (?d :doc/title ?t))",
            true,
        ),
        (
            "(rule (deduce (?d :mail/mem ?t :in :memory)) (?d :doc/title ?t))",
            true,
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(session:x claim-one {:the :xyz.mail/body :of ?d :is ?t})}})",
            true,
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t) (?d :doc/layer ?l)} :assert #{(?l claim-one {:the :xyz.mail/body :of ?d :is ?t})}})",
            true,
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(channel:outbox claim-one {:the :xyz.mail/body :of ?d :is ?t})}})",
            false,
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(?d :mail/body ?t :in session:x)}})",
            true,
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(?d :mail/body ?t :in channel:outbox)}})",
            false,
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(?d :mail/body ?t) (?d :mail/kept ?t :in :session)}})",
            true,
        ),
        (
            "(rule (deduce (?d :mail/card {:text ?t} :in session:x)) (?d :doc/title ?t))",
            true,
        ),
    ] {
        let before = notebook.branch.revision();
        let result = notebook.submit(written).await;
        if installs {
            result.with_context(|| written.to_string())?;
            continue;
        }
        let refused = result
            .as_ref()
            .map_err(|error| error.downcast_ref::<Error>());
        assert!(
            matches!(refused, Err(Some(Error::Concluded(_)))),
            "{written}: {result:?}"
        );
        assert_eq!(
            notebook.branch.revision(),
            before,
            "{written}: nothing is installed"
        );
    }
    Ok(())
}
