//! A variable read from a relation typed `any` is narrowed, by inference,
//! to the type of the field it is sent, asserted or concluded into (the
//! maintainer, 2026-12-14: "inference should narrow down any to a type it
//! will be sent to"; the calls table of `design/notation-integration.md`).
//! The read is then typed, and the engine reads a typed variable only
//! where the stored value is of its type: a value of another type is no
//! match, so nothing of it is drawn, sent, posted or concluded. A number is
//! read as the engine reads a number under a number type
//! (`dialog_query::Type::view`): a natural read as a float is that float,
//! a fraction read as a natural or an integer is floored, and a negative is
//! no natural. Two writes that ask types no value is of both are refused,
//! `Error::Mistyped`, naming both. Before, the read was untyped: every
//! value was sent, and the post refused, or the head stored a value of
//! another type than its claim's.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A relation typed `any` holding a value of each type, one a subject,
/// and a command and a relation of each type to send or write it into.
const HELD: &str = r#"
(claim (:app/page {:html any}) :demo.app/page)
(claim (:got/v any) :demo.got/v)
(claim (:seen/v any) :demo.seen/v)
(claim (:app/t {:v text}) :demo.app/t)
(claim (:app/n {:v natural}) :demo.app/n)
(claim (:app/i {:v integer}) :demo.app/i)
(claim (:app/f {:v float}) :demo.app/f)
(claim (:app/e {:v entity}) :demo.app/e)
(claim (:app/r {:v text :at natural}) :demo.app/r)
(claim (:board/txt text) :demo.board/txt)
(claim (:board/num natural) :demo.board/num)
(claim (:board/ded text) :demo.board/ded)
(claim (:board/flt float) :demo.board/flt)"#;

/// The values [`HELD`]'s `any` relation holds, a subject each.
const VALUES: &str = r#"
(assert (x:1 :got/v "hello"))
(assert (x:2 :got/v 5))
(assert (x:3 :got/v -3))
(assert (x:4 :got/v 2.5))
(assert (x:5 :got/v true))
(assert (x:6 :got/v app:ent))"#;

/// The refusals of `document` checked whole after [`HELD`].
fn refusals(document: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new()
        .expect("an analyzer")
        .with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{HELD}\n{document}"));
    checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

/// A notebook holding [`HELD`] and [`VALUES`].
async fn held() -> Result<Notebook> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    let (_, said) = notebook.submit(HELD).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let (_, said) = notebook.submit(VALUES).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    Ok(notebook)
}

/// A view whose button sends what `?v`, read from the `any` relation, is
/// into a field of each type is checked, draws a page only for a subject
/// whose value the field's type reads, fires the send, has its post
/// accepted, and reads back as the command's value: nothing of another
/// type is drawn, sent or stored. The markup and the command are records,
/// which keep a number in one band (`decode_number`), so a whole float
/// read as a float is drawn, posted and received as the whole number it
/// is: `5`, not `5.0`.
#[dialog_common::test]
async fn it_narrows_a_read_of_any_to_the_field_it_is_sent_into() -> Result<()> {
    for (send, drawn, posted) in [
        (
            "(:app/t! {:v ?v})",
            vec!["x:1"],
            vec![r#"(:app/t! {:v "hello"})"#],
        ),
        (
            "(:app/e! {:v ?v})",
            vec!["x:6"],
            vec!["(:app/e! {:v app:ent})"],
        ),
        (
            "(:app/r! {:v ?v :at 1})",
            vec!["x:1"],
            vec![r#"(:app/r! {:at 1 :v "hello"})"#],
        ),
        (
            "(:app/n! {:v ?v})",
            vec!["x:2", "x:4"],
            vec!["(:app/n! {:v 5})", "(:app/n! {:v 2})"],
        ),
        (
            "(:app/i! {:v ?v})",
            vec!["x:2", "x:3", "x:4"],
            vec!["(:app/i! {:v 5})", "(:app/i! {:v -3})", "(:app/i! {:v 2})"],
        ),
        (
            "(:app/f! {:v ?v})",
            vec!["x:2", "x:3", "x:4"],
            vec![
                "(:app/f! {:v 5})",
                "(:app/f! {:v -3})",
                "(:app/f! {:v 2.5})",
            ],
        ),
    ] {
        let view = format!(
            "(view/html (?p :app/page [:button {{:onclick {send}}} \"go\"]) (?p :got/v ?v))"
        );
        let refused = refusals(&view);
        assert!(refused.is_empty(), "{send}: {refused:?}");
        let mut notebook = held().await?;
        let (_, said) = notebook.submit(&view).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{send}: {said:?}"
        );
        // A command is kept in the channel for its tick only: a rule
        // receiving it keeps what it was sent.
        let received = format!(
            "(induce {{:when #{{(?i {}}} :assert #{{(?i :seen/v ?v)}}}})",
            &send[1..]
        );
        let (_, said) = notebook.submit(&received).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{received}: {said:?}"
        );
        let (rows, _) = notebook.submit("(select (?p :app/page ?h))").await?;
        let subjects: Vec<&str> = ["x:1", "x:2", "x:3", "x:4", "x:5", "x:6"]
            .into_iter()
            .filter(|subject| {
                rows.iter()
                    .any(|row| row.starts_with(&format!("({subject} ")))
            })
            .collect();
        assert_eq!(subjects, drawn, "{send}: {rows:?}");
        for (subject, expected) in drawn.iter().zip(&posted) {
            let mut page = notebook
                .page(
                    &format!("(select ({subject} :app/page {{:html ?h}}))"),
                    dialog_html::StringHost::default(),
                )
                .await?;
            notebook.frame(&mut page).await?;
            let sent = page
                .html
                .fired(&dialog_html::Fired {
                    binding: 0,
                    data: Vec::new(),
                })?
                .text()?;
            assert_eq!(&sent, expected, "{send} at {subject}");
            let (_, said) = notebook.submit(&sent).await?;
            assert!(said.is_empty(), "{sent}: {said:?}");
        }
        let (mut stored, _) = notebook.submit("(select (?i :seen/v ?v))").await?;
        stored.sort();
        let mut values: Vec<String> = posted
            .iter()
            .map(|post| {
                let value = post.rsplit(":v ").next().unwrap_or_default();
                format!("v: {}", value.trim_end_matches(')').trim_end_matches('}'))
            })
            .collect();
        values.sort();
        let seen: Vec<String> = stored
            .iter()
            .map(|row| {
                let value = row.rsplit(":seen/v ").next().unwrap_or_default();
                format!("v: {}", value.trim_end_matches(')'))
            })
            .collect();
        let mut seen = seen;
        seen.sort();
        assert_eq!(seen, values, "{send}: {stored:?}");
    }
    Ok(())
}

/// A rule's head, an inductive rule's and a deduction's, narrows what it
/// writes of the `any` relation to its claim's type: only the text is
/// concluded into a text relation, only the numbers a natural reads into a
/// natural one, and nothing of another type is stored.
#[dialog_common::test]
async fn it_narrows_a_read_of_any_to_the_head_it_concludes() -> Result<()> {
    for (rule, read, expected) in [
        (
            "(induce {:when   #{(?p :got/v ?v)}
                      :assert #{(?p :board/txt ?v)}})",
            "(select (?p :board/txt ?v))",
            vec![r#"(x:1 :board/txt "hello")"#],
        ),
        (
            "(deduce (?p :board/ded ?v) (?p :got/v ?v))",
            "(select (?p :board/ded ?v))",
            vec![r#"(x:1 :board/ded "hello")"#],
        ),
        (
            "(deduce (?p :board/num ?v) (?p :got/v ?v))",
            "(select (?p :board/num ?v))",
            vec!["(x:2 :board/num 5)", "(x:4 :board/num 2)"],
        ),
        (
            "(induce {:when   #{(?p :got/v ?v)}
                      :assert #{(?p :board/flt ?v)}})",
            "(select (?p :board/flt ?v))",
            vec![
                "(x:2 :board/flt 5.0)",
                "(x:3 :board/flt -3.0)",
                "(x:4 :board/flt 2.5)",
            ],
        ),
    ] {
        let refused = refusals(rule);
        assert!(refused.is_empty(), "{rule}: {refused:?}");
        let mut notebook = held().await?;
        let (_, said) = notebook.submit(rule).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{rule}: {said:?}"
        );
        let (mut rows, _) = notebook.submit(read).await?;
        rows.sort();
        assert_eq!(rows, expected, "{rule}");
    }
    Ok(())
}

/// One variable read from the `any` relation and asked to be of two types
/// no value is of both, text and a natural, or a natural and a float, is
/// refused at the check, `Error::Mistyped`, naming both; a natural and an
/// integer are both asked of a natural, and accepted.
#[dialog_common::test]
fn it_refuses_two_demands_no_value_meets() {
    let two = |first: &str, second: &str| {
        format!(
            "(view/html (?p :app/page [:div [:button {{:onclick {first}}} \"a\"] \
             [:button {{:onclick {second}}} \"b\"]]) (?p :got/v ?v))"
        )
    };
    for (document, declared, bound) in [
        (
            two("(:app/t! {:v ?v})", "(:app/n! {:v ?v})"),
            "natural",
            "text",
        ),
        (
            two("(:app/n! {:v ?v})", "(:app/f! {:v ?v})"),
            "float",
            "natural",
        ),
        (
            "(deduce {:when #{(?p :got/v ?v)} :assert #{(?p :board/txt ?v) (?p :board/num ?v)}})"
                .to_string(),
            "",
            "",
        ),
    ] {
        let refused = refusals(&document);
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                if mistyped.variable == "?v"
                    && (declared.is_empty() || mistyped.declared == declared)
                    && mistyped.bound.starts_with(bound)),
            "{document}: {refused:?}"
        );
    }
    let refused = refusals(&two("(:app/n! {:v ?v})", "(:app/i! {:v ?v})"));
    assert!(refused.is_empty(), "{refused:?}");
}

/// A read of `any` reaches what it is written into through variables
/// `=` renames it to, `(?w = ?v)`, either way round and through as many
/// as there are, and is narrowed as if the write named it itself: a
/// rule's head concludes, and a view draws and sends, only the values
/// the field's type reads. Two writes through renamings that ask types
/// no value is of both are refused, `Error::Mistyped`. Before, the
/// renamed read was untyped: every value was concluded or drawn, and the
/// post of a value of another type was refused.
#[dialog_common::test]
async fn it_narrows_a_read_of_any_through_every_renaming() -> Result<()> {
    for (rule, read, expected) in [
        (
            "(deduce (?p :board/num ?w) (?p :got/v ?v) (?w = ?v))",
            "(select (?p :board/num ?v))",
            vec!["(x:2 :board/num 5)", "(x:4 :board/num 2)"],
        ),
        (
            "(induce {:when   #{(?p :got/v ?v)
                                (?v = ?u)
                                (?w = ?u)}
                      :assert #{(?p :board/txt ?w)}})",
            "(select (?p :board/txt ?v))",
            vec![r#"(x:1 :board/txt "hello")"#],
        ),
    ] {
        let refused = refusals(rule);
        assert!(refused.is_empty(), "{rule}: {refused:?}");
        let mut notebook = held().await?;
        let (_, said) = notebook.submit(rule).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{rule}: {said:?}"
        );
        let (mut rows, _) = notebook.submit(read).await?;
        rows.sort();
        assert_eq!(rows, expected, "{rule}");
    }
    let view = "(view/html (?p :app/page [:button {:onclick (:app/t! {:v ?w})} \"go\"]) \
                (?p :got/v ?v) (?u = ?v) (?w = ?u))";
    let refused = refusals(view);
    assert!(refused.is_empty(), "{refused:?}");
    let mut notebook = held().await?;
    let (_, said) = notebook.submit(view).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let (rows, _) = notebook.submit("(select (?p :app/page ?h))").await?;
    assert!(
        matches!(rows.as_slice(), [row] if row.starts_with("(x:1 ")),
        "only the text is drawn: {rows:?}"
    );
    let refused = refusals(
        "(deduce {:when #{(?p :got/v ?v) (?w = ?v)} :assert #{(?p :board/txt ?v) (?p :board/num ?w)}})",
    );
    assert!(
        matches!(refused.as_slice(), [Error::Mistyped(_)]),
        "{refused:?}"
    );
    Ok(())
}
