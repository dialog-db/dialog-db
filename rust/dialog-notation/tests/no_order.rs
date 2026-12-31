//! The forms of one text have no order: what it retracts goes first, found as
//! the text found it, and what it asserts stands after it. Texts sent one after
//! another do have one.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::{Analyzer, Error, Segment};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :t/name :the demo.t/name :as text)
(concept :t/tag :the demo.t/tag :as text)
(concept :t/at :the demo.t.at :as {text text})
(concept :t/add :the demo.t/add :as {:title text})
(concept :t/heard :the demo.t/heard :as text)
(rule (_ :t/add! {:title ?t}) (assert (t:heard :t/heard* ?t)))
"#;

const READ: &str = "(select (?e :t/name ?v)) (select (?e :t/tag* ?v)) (select (?e :t/at {?k ?v}))";

/// What `text` leaves of a branch that holds a name and two tags, or its
/// refusal, with what is there after.
async fn after(text: &str) -> Result<(Vec<String>, Option<Error>, Vec<String>)> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            r#"(assert (t:1 :t/name "old")) (assert (t:1 :t/tag* "a")) (assert (t:1 :t/tag* "b"))"#,
        )
        .await?;
    let (said, refused) = match notebook.submit(text).await {
        Ok((_, said)) => (said.into_iter().map(|said| said.message).collect(), None),
        Err(error) => (Vec::new(), Some(error.downcast::<Error>()?)),
    };
    Ok((notebook.submit(READ).await?.0, refused, said))
}

/// Every order of `forms`.
fn orders(forms: &[&str]) -> Vec<String> {
    let Some((first, rest)) = forms.split_first() else {
        return vec![String::new()];
    };
    let within = |text: String| -> Vec<String> {
        let forms: Vec<&str> = text.split('\n').filter(|form| !form.is_empty()).collect();
        let places = 0..=forms.len();
        places
            .map(|at| [&forms[..at], &[*first], &forms[at..]].concat().join("\n"))
            .collect()
    };
    orders(rest).into_iter().flat_map(within).collect()
}

/// Whatever the order, a text comes to the same: a value retracted makes way,
/// one retracted and asserted stands, and a pattern takes what was there and
/// nothing the text writes.
#[dialog_common::test]
async fn it_comes_to_the_same_in_every_order() -> Result<()> {
    for (forms, left) in [
        (
            &[
                r#"(retract (t:1 :t/name "old"))"#,
                r#"(assert (t:1 :t/name "new"))"#,
                r#"(assert (t:1 :t/tag* "c"))"#,
            ][..],
            &[
                r#"(t:1 :t/name "new")"#,
                r#"(t:1 :t/tag* "a")"#,
                r#"(t:1 :t/tag* "b")"#,
                r#"(t:1 :t/tag* "c")"#,
            ][..],
        ),
        (
            &[
                "(retract (t:1 :t/tag* _))",
                r#"(assert (t:1 :t/tag* "a"))"#,
                r#"(retract (t:1 :t/tag* "b"))"#,
            ],
            &[r#"(t:1 :t/name "old")"#, r#"(t:1 :t/tag* "a")"#],
        ),
        (
            &[
                "(retract (_ :t/name _))",
                r#"(assert (t:2 :t/name "x"))"#,
                "(retract (t:1 :t/tag* _))",
            ],
            &[r#"(t:2 :t/name "x")"#],
        ),
        (
            &[
                r#"(assert (t:1 :t/name "new"))"#,
                r#"(retract (t:1 :t/name "new"))"#,
                "(retract (t:1 :t/tag* _))",
            ],
            &[r#"(t:1 :t/name "new")"#],
        ),
    ] {
        for text in orders(forms) {
            let (rows, refused, _) = after(&text).await?;
            assert!(refused.is_none(), "{text}: {refused:?}");
            assert_eq!(rows, left, "{text}");
        }
    }
    Ok(())
}

/// Two values of one entity under a name that keeps one are refused, wherever
/// the two are written, and nothing of the text is applied.
#[dialog_common::test]
async fn it_refuses_two_values_where_one_is_kept() -> Result<()> {
    for (text, name) in [
        (
            r#"(assert (t:1 :t/name "x")) (assert (t:2 :t/name "y")) (assert (t:1 :t/name "z"))"#,
            ":t/name",
        ),
        (
            r#"(assert #{(t:1 :t/name "x") (t:1 :t/name "z")})"#,
            ":t/name",
        ),
        (
            r#"(assert (t:1 :t/name "x" :in :session)) (assert (t:1 :t/name "z" :in :session))"#,
            ":t/name",
        ),
        (
            r#"(assert (t:1 :t/name "x")) (assert (t:1 :t/name "z" :in :memory))"#,
            ":t/name",
        ),
        (
            r#"(assert (t:1 :t/add! {:title "x"})) (assert (t:1 :t/add! {:title "z"}))"#,
            ":t/add!",
        ),
        (
            r#"(assert (t:1 :t/at {"k" "x"})) (assert (t:1 :t/at {"k" "z"}))"#,
            ":t/at",
        ),
    ] {
        let (rows, refused, _) = after(text).await?;
        assert!(
            matches!(&refused, Some(Error::TwoWritten(of, one, two))
                if of == name && one.contains("\"x\"") && two.contains("\"z\"")),
            "{text}: {refused:?}"
        );
        assert_eq!(rows.len(), 3, "{text}: {rows:?}");
    }
    Ok(())
}

/// Read form by form, the later of the two is refused and the first stands.
#[dialog_common::test]
fn it_refuses_the_later_form() -> Result<()> {
    let analyzer = Analyzer::new()?;
    let text = format!(
        "{CLAIMS}{}",
        r#"(assert (t:1 :t/name "x")) (assert (t:2 :t/name "y")) (assert (t:1 :t/name "z"))"#
    );
    let apart = check_forms(&analyzer, &text);
    let refused: Vec<_> = apart.refusals().collect();
    let [refused] = refused.as_slice() else {
        anyhow::bail!("one form is refused: {refused:?}");
    };
    assert!(matches!(refused.refusal, Some(Error::TwoWritten(..))));
    assert!(
        matches!(refused.path.first(), Some(Segment::Item(8))),
        "{refused:?}"
    );
    assert_eq!(apart.steps().len(), 3, "a rule and two facts");
    let whole = check(&analyzer, &text);
    assert!(whole.steps().is_empty());
    let span = whole.refusals().next().context("it is refused")?.span;
    assert!(span.is_some());
    Ok(())
}

/// What says one value, or several under a star, is taken: the same twice, one
/// for each layer, one for each entity or key, and one for each use of a star.
#[dialog_common::test]
async fn it_takes_one_value_and_several_under_a_star() -> Result<()> {
    for (text, held) in [
        (
            r#"(assert (t:1 :t/name "x")) (assert (t:1 :t/name "x"))"#,
            &[r#"(t:1 :t/name "x")"#][..],
        ),
        (
            r#"(assert (t:2 :t/name "x")) (assert (t:3 :t/name "y"))"#,
            &[r#"(t:2 :t/name "x")"#, r#"(t:3 :t/name "y")"#],
        ),
        (
            r#"(assert (t:1 :t/at {"k" "x"})) (assert (t:1 :t/at {"l" "y"}))"#,
            &[r#"(t:1 :t/at {"k" "x"})"#, r#"(t:1 :t/at {"l" "y"})"#],
        ),
        (
            r#"(assert (t:1 :t/tag* "x")) (assert (t:1 :t/tag* "y"))"#,
            &[r#"(t:1 :t/tag* "x")"#, r#"(t:1 :t/tag* "y")"#],
        ),
        (
            r#"(assert (t:1 :t/at* {"k" "x"})) (assert (t:1 :t/at* {"k" "y"}))"#,
            &[],
        ),
        (
            r#"(assert (t:1 :t/name "x")) (assert (t:1 :t/name "y" :in :session))"#,
            &[],
        ),
    ] {
        let (rows, refused, said) = after(text).await?;
        assert!(refused.is_none(), "{text}: {refused:?}");
        assert!(said.is_empty(), "{text}: {said:?}");
        for row in held {
            assert!(rows.iter().any(|it| it == row), "{text}: {rows:?}");
        }
    }
    Ok(())
}

/// Two commands that name no entity are two, whatever each says, and both are
/// heard.
#[dialog_common::test]
async fn it_sends_every_command_that_names_no_entity() -> Result<()> {
    for text in [
        r#"(assert (:t/add! {:title "x"})) (assert (:t/add! {:title "y"}))"#,
        r#"(:t/add! {:title "y"}) (:t/add! {:title "x"})"#,
        r#"(assert #{(:t/add! {:title "x"}) (:t/add! {:title "y"})})"#,
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook.submit(text).await?;
        assert_eq!(
            notebook.submit("(select (?e :t/heard* ?v))").await?.0,
            [r#"(t:heard :t/heard* "x")"#, r#"(t:heard :t/heard* "y")"#],
            "{text}"
        );
    }
    Ok(())
}

/// One value and another under the star of its name stand beside each other,
/// as two writes of one rule do: the text is told, and reads the same in either
/// order.
#[dialog_common::test]
async fn it_warns_of_one_value_beside_another() -> Result<()> {
    let one = r#"(assert (t:9 :t/tag "x"))"#;
    let beside = r#"(assert (t:9 :t/tag* "y"))"#;
    let mut left = Vec::new();
    for text in orders(&[one, beside]) {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        let (_, said) = notebook.submit(&text).await?;
        assert!(
            matches!(said.as_slice(), [said] if said.message.contains("`:t/tag*` of one entity")),
            "{text}: {said:?}"
        );
        let every = notebook.submit("(select (t:9 :t/tag* ?v))").await?.0;
        assert_eq!(every.len(), 2, "{text}: {every:?}");
        left.push(notebook.submit("(select (t:9 :t/tag ?v))").await?.0);
    }
    assert_eq!(left[0], left[1]);
    Ok(())
}

/// Texts sent one after another have an order: the last value stands, and one
/// retracted after it is asserted is gone.
#[dialog_common::test]
async fn it_keeps_the_order_of_texts() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for value in ["x", "y"] {
        let text = format!(r#"(assert (t:1 :t/name "{value}"))"#);
        notebook.submit(&text).await?;
    }
    let read = "(select (?e :t/name ?v))";
    assert_eq!(notebook.submit(read).await?.0, [r#"(t:1 :t/name "y")"#]);
    notebook.submit(r#"(retract (t:1 :t/name "y"))"#).await?;
    assert!(notebook.submit(read).await?.0.is_empty());
    Ok(())
}
