//! The checks the round-4 review of the legacy-removal slice probed:
//! the number ruling (one band; two annotations that disagree are a
//! compile error; a literal takes its type from where it flows and must
//! hold its value exactly and in bounds), the narrowing of a read of
//! `any`, a value holding itself, and the command contract of 2026-12-14
//! (an inductive rule's assert may name a channel).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:src/n natural) :xyz.src/n)
(claim (:src/i integer) :xyz.src/i)
(claim (:src/f float) :xyz.src/f)
(claim (:src/any any) :xyz.src/any)
(claim (:dst/n natural) :xyz.dst/n)
(claim (:dst/i integer) :xyz.dst/i)
(claim (:dst/f float) :xyz.dst/f)
(claim (:dst/f32 float32) :xyz.dst/f32)
(claim (:dst/t text) :xyz.dst/t)
(claim (:app/title text) :xyz.app/title)
(claim (:app/page {:html any}) :xyz.app/page)
(claim (:app/n {:n natural}) :xyz.app/n)
(claim (:app/t {:t text}) :xyz.app/t)"#;

fn refusals(document: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new()
        .expect("an analyzer")
        .with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{CLAIMS}\n{document}"));
    checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

fn sending(send: &str, binds: &str) -> String {
    format!("(view/html (?p :app/page [:h1 {{:onclick {send}}} ?t]) (?p :app/title ?t) {binds})")
}

/// Submits `rule` after the claims and `data`, then reads `read`.
async fn run(rule: &str, data: &str, read: &str) -> Result<Vec<String>> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    let (_, said) = notebook.submit(CLAIMS).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let (_, said) = notebook.submit(rule).await?;
    assert!(
        said.iter().all(|said| said.refusal.is_none()),
        "{rule}: {said:?}"
    );
    let (_, said) = notebook.submit(data).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let (mut rows, _) = notebook.submit(read).await?;
    rows.sort();
    Ok(rows)
}

fn mistyped(refused: &[Error], declared: &str) -> bool {
    matches!(refused, [Error::Mistyped(m)] if m.variable == "?r" && m.declared == declared)
}

/// Ruling (2026-12-15): `({:of ?x :with 1.0} math/sum ?n)` with `?x`
/// natural flowing into a natural field is accepted, and it must run:
/// the natural field reads the sum.
#[dialog_common::test]
async fn it_accepts_and_runs_a_sum_with_a_whole_float_literal_into_a_natural() -> Result<()> {
    let rule = "(deduce (?p :dst/n ?r) (?p :src/n ?x) ({:of ?x :with 1.0} math/sum ?r))";
    let refused = refusals(rule);
    assert!(refused.is_empty(), "{refused:?}");
    let send = sending(
        "(:app/n! {:n ?r})",
        "(?p :src/n ?x) ({:of ?x :with 1.0} math/sum ?r)",
    );
    let refused = refusals(&send);
    assert!(refused.is_empty(), "send: {refused:?}");
    let rows = run(rule, "(assert (e:1 :src/n 3))", "(select (?p :dst/n ?v))").await?;
    assert_eq!(rows, ["(e:1 :dst/n 4)"]);
    Ok(())
}

/// Ruling: literals take their type from where they flow. A formula of
/// literals alone, `2 + 1.0`, flowing into a natural field is 3, a
/// natural: accepted, and read back `3`. Before the fix `arithmetic`
/// types it `float` (a literal with a point wins) and refuses it.
#[dialog_common::test]
async fn it_accepts_a_sum_of_literals_into_a_natural() -> Result<()> {
    let rule = "(deduce (?p :dst/n ?r) (?p :src/n ?x) ({:of 2 :with 1.0} math/sum ?r))";
    let refused = refusals(rule);
    assert!(refused.is_empty(), "{refused:?}");
    let rows = run(rule, "(assert (e:1 :src/n 9))", "(select (?p :dst/n ?v))").await?;
    assert_eq!(rows, ["(e:1 :dst/n 3)"]);
    Ok(())
}

/// A literal in a rule's head: `5.0` concluded into a natural is accepted
/// and reads `5`; `2.5` into an integer is refused.
#[dialog_common::test]
async fn it_types_a_literal_in_a_rule_head_by_where_it_flows() -> Result<()> {
    let refused = refusals("(deduce (?p :dst/i 2.5) (?p :src/n ?x))");
    assert!(
        matches!(refused.as_slice(), [Error::Refused(why)] if why.contains("`2.5` is no integer")),
        "2.5 into an integer head: {refused:?}"
    );
    let rule = "(deduce (?p :dst/n 5.0) (?p :src/n ?x))";
    assert!(refusals(rule).is_empty(), "{:?}", refusals(rule));
    let rows = run(rule, "(assert (e:1 :src/n 9))", "(select (?p :dst/n ?v))").await?;
    assert_eq!(rows, ["(e:1 :dst/n 5)"]);
    Ok(())
}

/// Ruling (the maintainer, 2026-12-15): a literal flowing into a float
/// type takes the nearest value of that type and is refused only past
/// the type's range; a natural or an integer field keeps the exact rule.
/// So `16777217` and `0.1` into `float32` are accepted, each read back as
/// the `float32` nearest it: `16777216`, and `0.1`'s nearest `float32`,
/// printed as the 64-bit float it is, `0.10000000149011612`; `1e39`, past
/// `float32`'s range, is refused; `7` into a float and `5.0` into a
/// natural are accepted, and `2.5` into an integer is refused.
///
/// What the reader cannot write: a whole number past 64 bits, `2^128 -
/// 1` (within a 64-bit float's range) or `2^128` (past `float32`'s), is
/// refused as it is read ("past what 64 bits hold", d8d807cb3), before
/// any field's type is asked, so `u64::MAX` stands for a whole number a
/// float holds only to its nearest value; and a literal past a 64-bit
/// float's range, `1e309`, is refused as it is read too ("not a number a
/// float holds").
#[dialog_common::test]
async fn it_takes_the_nearest_float_of_a_literal_within_the_types_range() -> Result<()> {
    for (write, refused_expected) in [
        ("(assert (x:1 :dst/f32 16777217))", false),
        ("(assert (x:1 :dst/f32 16777216))", false),
        ("(assert (x:1 :dst/f32 0.1))", false),
        ("(assert (x:1 :dst/f32 1e39))", true),
        ("(assert (x:1 :dst/f32 -1e39))", true),
        ("(assert (x:1 :dst/f 7))", false),
        ("(assert (x:1 :dst/f 18446744073709551615))", false),
        ("(assert (x:1 :dst/f 1e308))", false),
        ("(assert (x:1 :dst/f 1e309))", true),
        ("(assert (x:1 :dst/n 5.0))", false),
        ("(assert (x:1 :dst/i 2.5))", true),
        (
            "(assert (x:1 :dst/f 340282366920938463463374607431768211455))",
            true,
        ),
        (
            "(assert (x:1 :dst/f32 340282366920938463463374607431768211456))",
            true,
        ),
    ] {
        let refused = refusals(write);
        if refused_expected {
            assert!(
                matches!(refused.as_slice(), [Error::Refused(_)]),
                "{write}: {refused:?}"
            );
        } else {
            assert!(refused.is_empty(), "{write}: {refused:?}");
        }
    }
    for (write, read, expected) in [
        (
            "(assert (x:1 :dst/f32 16777217))",
            "(select (?p :dst/f32 ?v))",
            "(x:1 :dst/f32 16777216.0)",
        ),
        (
            "(assert (x:1 :dst/f32 0.1))",
            "(select (?p :dst/f32 ?v))",
            "(x:1 :dst/f32 0.10000000149011612)",
        ),
    ] {
        let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
        notebook.submit(CLAIMS).await?;
        let (_, said) = notebook.submit(write).await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        let (rows, _) = notebook.submit(read).await?;
        assert_eq!(rows, [expected], "{write}");
    }
    Ok(())
}

/// Ruling, literal in a read: `5.0` where a natural stands is the number
/// 5, so a read `(?p :src/n 5.0)` matches the stored `5`.
#[dialog_common::test]
async fn it_matches_a_whole_float_literal_in_a_read_to_the_one_number() -> Result<()> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit("(assert (e:1 :src/n 5))").await?;
    let (rows, said) = notebook.submit("(select (?p :src/n 5.0))").await?;
    assert_eq!(rows.len(), 1, "{rows:?} {said:?}");
    Ok(())
}

/// `any` narrowing neighbour: the read of `any` reaches the send through
/// an alias, `(?w = ?v)`. Narrowing follows only direct writes of the
/// variable read, so `?v` is read untyped, the check accepts the send,
/// and the page draws a button for the text value too, whose post the
/// natural field refuses. Required: narrowed (only x:2 drawn) or refused.
#[dialog_common::test]
async fn it_narrows_a_read_of_any_through_an_alias() -> Result<()> {
    let view = "(view/html (?p :app/page [:button {:onclick (:app/n! {:n ?w})} \"go\"]) \
                (?p :src/any ?v) (?w = ?v))";
    let refused = refusals(view);
    if !refused.is_empty() {
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(_)]),
            "{refused:?}"
        );
        return Ok(());
    }
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit("(assert (x:1 :src/any \"hello\")) (assert (x:2 :src/any 5))")
        .await?;
    let (_, said) = notebook.submit(view).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let (rows, _) = notebook.submit("(select (?p :app/page ?h))").await?;
    assert!(
        !rows.iter().any(|row| row.starts_with("(x:1 ")),
        "the text value is drawn with a natural send: {rows:?}"
    );
    Ok(())
}

/// Contract of 2026-12-14: "an inductive rule's assert may say `:in
/// channel:outbox`". An assert of a command-declared claim into a named
/// channel is refused by `resolve.rs` ("needs a layer compatible with its
/// declaration").
#[dialog_common::test]
fn it_accepts_an_inductive_assert_of_a_command_into_a_named_channel() {
    let document = "(claim (:mail/send {:to text}) :xyz.mail/send)
(claim (:mail/relay {:to text}) :xyz.mail/relay)
(induce {:when   #{(?i :mail/send! {:to ?t})}
         :assert #{(?i :mail/relay {:to ?t} :in channel:outbox)}})";
    let refused = refusals(document);
    assert!(refused.is_empty(), "{refused:?}");
}

/// Neighbour of the self-held fixes: a list holding itself through a
/// record nested in a list, and through two lists of two variables, in
/// each form.
#[dialog_common::test]
fn it_refuses_every_neighbour_of_a_self_held_value_as_circular() {
    for (head, close) in [
        ("(concept (?p :app/page {:html ?h})", ")"),
        ("(view/html (?p :app/page ?h)", ")"),
        ("(select", ")"),
        ("(deduce (?p :app/page {:html ?h})", ")"),
        (
            "(induce {:assert #{(?p :app/page {:html ?h})} :when #{",
            "}})",
        ),
        (
            "(induce {:retract #{(?p :app/page {:html ?h})} :when #{",
            "}})",
        ),
        (
            "(effect (?p :app/title ?t) :name :app/page",
            " (assert (?p :app/page {:html ?h})))",
        ),
    ] {
        for premises in [
            "(?h = {:a [:x ?h]})",
            "(?h = [:a ?g]) (?g = {:b ?h})",
            "(?h = [:a ?g]) (?g = ?k) (?k = [:b ?h])",
        ] {
            let document = format!("{head} (?p :app/title ?t) {premises}{close}");
            let refused = refusals(&document);
            assert!(
                matches!(refused.as_slice(), [Error::Circular(..)]),
                "{document}: {refused:?}"
            );
        }
    }
}

/// One band: `1` and `1.0` are one number, so two lists that differ only
/// by how a number is written may be one value and are no conflict
/// (`expand/closure.rs` `clash` compares constants by their syntax).
#[dialog_common::test]
fn it_takes_lists_differing_only_by_how_a_number_is_written_as_no_conflict() {
    let document = "(select (?p :app/title ?t) (?h = [:a 1]) (?h = [:a 1.0]))";
    let refused = refusals(document);
    assert!(
        !refused
            .iter()
            .any(|error| matches!(error, Error::BoundTwice(..))),
        "{refused:?}"
    );
}

/// Neighbour of `a_read_of_a_concept_whose_bindings_would_hold_themselves_is_refused`
/// (4cc45c049): the same concept installed by an earlier document, then
/// read in a later one. `concept_bindings` reads only the concepts of the
/// document being checked, so the later select is accepted and answers
/// nothing.
#[dialog_common::test]
async fn it_refuses_a_read_of_an_earlier_documents_concept_holding_itself() -> Result<()> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(CLAIMS).await?;
    let (_, said) = notebook
        .submit(
            "(claim (:x/pair {:a any :b any}) :xyz.x/pair)
(concept (?p :x/pair {:a ?a :b ?b}) (?p :app/title ?t) (?a = [:w ?b]) (?b = ?t))
(assert (p:1 :app/title \"t\"))",
        )
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let submitted = notebook.submit("(select (?p :x/pair {:a ?h :b ?h}))").await;
    assert!(
        matches!(
            submitted
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Circular(..)))
        ),
        "{submitted:?}"
    );
    Ok(())
}

/// Ruling: a literal a natural cannot hold exactly (`1.5`, `-1`, `0.5`,
/// `2.0` into an integer division that must stay whole), or two operands
/// of different kinds, are refused at the check. Holds on 0524c4b83, but
/// by Dialog-DB's own type inference, `Error::Refused("Dialog-DB refuses
/// the rule: Type inference failed: variable with has conflicting kinds
/// across premises: constraint conflict between Primitive { bits: 4 } and
/// Primitive { bits: 16 }")`, not `Error::Mistyped`.
#[dialog_common::test]
fn it_refuses_inexact_literals_and_mixed_kinds_in_a_formula_as_mistyped() {
    for rule in [
        "(deduce (?p :dst/n ?r) (?p :src/n ?x) ({:of ?x :with 1.5} math/sum ?r))",
        "(deduce (?p :dst/n ?r) (?p :src/n ?x) ({:of ?x :with -1} math/sum ?r))",
        "(deduce (?p :dst/n ?r) (?p :src/n ?x) ({:of ?x :times -1} math/product ?r))",
        "(deduce (?p :dst/i ?r) (?p :src/i ?x) ({:of ?x :times 0.5} math/product ?r))",
        "(deduce (?p :dst/n ?r) (?p :src/n ?x) (?p :src/i ?y) ({:of ?x :with ?y} math/sum ?r))",
        "(deduce (?p :dst/n ?r) (?p :src/n ?x) (?p :src/f ?y) ({:of ?x :with ?y} math/sum ?r))",
    ] {
        let refused = refusals(rule);
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(_)]),
            "{rule}: {refused:?}"
        );
    }
}

/// Regression from aee5b96bf: there `math/sum` was `Bound::Number`, which
/// fit only a number or `any` field, so a sum sent into a text field was
/// refused at the check. Now a sum with an operand read from `any` is
/// untyped (`arithmetic` returns `None`), and the text field accepts it;
/// the page then posts a number into a text field, which the post
/// refuses. The same sum concluded into a text relation is accepted too.
#[dialog_common::test]
fn it_refuses_a_sum_sent_or_concluded_into_text() {
    let binds = "(?p :src/any ?x) ({:of ?x :with 1} math/sum ?r)";
    let refused = refusals(&sending("(:app/t! {:t ?r})", binds));
    assert!(mistyped(&refused, "text"), "send: {refused:?}");
    let rule = "(deduce (?p :dst/t ?r) (?p :src/any ?x) ({:of ?x :with 1} math/sum ?r))";
    let refused = refusals(rule);
    assert!(mistyped(&refused, "text"), "{rule}: {refused:?}");
}
