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

use anyhow::Result;
use dialog_notation::{Error, Syntax};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The claims the A5 probes read and write.
const CLAIMS: &str = r#"(claim (:t/rec {:b text :a integer :c (option text)}) :xyz.t/rec)
    (claim (:t/text text) :xyz.t/text)
    (claim (:t/num integer) :xyz.t/num)
    (claim (:t/real float) :xyz.t/real)
    (claim (:t/ref entity) :xyz.t/ref)
    (claim (:t/nest {:inner any}) :xyz.t/nest)
    (claim (:t/at* {text entity}) :xyz.t.at)
    (claim (:t/name text) :xyz.t/name)
    (claim (:u/name text) :xyz.u/name)"#;

/// The rows `text` answers on `notebook`'s branch, as trees, checked by
/// a fresh analyzer (so `text` carries its claims).
async fn rows(notebook: &Notebook, text: &str) -> Result<Vec<Syntax>> {
    let mut analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = dialog_notation::check(&analyzer, text);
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

/// The deduction spellings the slice's own test does not name, each
/// refused at the check with its variant and the layer as written, and
/// nothing installed: a named memory, the primary named, the primitive
/// fact in a named layer or a variable one, `deduce*`'s list of heads,
/// and a record claim's head with `:in`. (Two of them named their layer
/// through a claim declared in it, which a claim no longer says, decision
/// A' of 2026-12-20: they name it on the head.)
#[dialog_common::test]
async fn it_refuses_every_spelling_of_a_deduction_saying_where_its_conclusion_goes() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:doc/title text) :xyz.doc/title)
        (claim (:doc/layer entity) :xyz.doc/layer)
        (claim (:mail/body text) :xyz.mail/body)
        (claim (:mail/kept text) :xyz.mail/kept)
        (claim (:mail/mem text) :xyz.mail/mem)
        (claim (:mail/card {:text text}) :xyz.mail/card)
        (assert (doc:1 :doc/title "hello"))"#,
        )
        .await?;
    let before = notebook.branch.revision();
    for (written, layer) in [
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(?d :mail/body ?t :in memory:x)}})",
            Some("memory:x"),
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(?d :mail/mem ?t :in :memory)}})",
            Some(":memory"),
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(session:x claim/one {:the :xyz.mail/body :of ?d :is ?t})}})",
            Some("session:x"),
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t) (?d :doc/layer ?l)} :assert #{(?l claim/one {:the :xyz.mail/body :of ?d :is ?t})}})",
            Some("?l"),
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(channel:outbox claim/one {:the :xyz.mail/body :of ?d :is ?t})}})",
            None,
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(?d :mail/body ?t :in session:x)}})",
            Some("session:x"),
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(?d :mail/body ?t :in channel:outbox)}})",
            None,
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(?d :mail/body ?t) (?d :mail/kept ?t :in :session)}})",
            Some(":session"),
        ),
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(?d :mail/card {:text ?t} :in session:x)}})",
            Some("session:x"),
        ),
    ] {
        let result = notebook.submit(written).await;
        let refused = result
            .as_ref()
            .map_err(|error| error.downcast_ref::<Error>());
        match layer {
            Some(layer) => assert!(
                matches!(refused, Err(Some(Error::Placed(_, said))) if said == layer),
                "{written}: {result:?}"
            ),
            None => assert!(
                matches!(refused, Err(Some(Error::Concluded(_)))),
                "{written}: {result:?}"
            ),
        }
        assert_eq!(
            notebook.branch.revision(),
            before,
            "{written}: nothing is installed"
        );
    }
    Ok(())
}
