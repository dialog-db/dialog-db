//! Numbers share one band, and two number annotations that disagree are a
//! compile error (the maintainer, 2026-12-14: "We share one number band
//! but if two type annotations disagree that should be a compile error";
//! the calls table of `design/notation-integration.md`). One number is
//! stored at any precision, `2`, `2.0` and `+2` one number, and
//! `natural`, `integer`, `float` and the sized words are lenses an
//! attribute reads it through. A variable typed by one annotation written
//! where a field of another stands fits where its type is contained in
//! the field's: a natural into an integer field, a sized value into a
//! field of its kind of no fewer bits. An integer or a float into a
//! natural field, a float into an integer field, a natural into a float
//! field, and an unsized or wider value into a sized field, are
//! `Error::Mistyped`. A number written out has no annotation: it fits
//! where the field's lens holds it exactly, `5` and `5.0` a natural, an
//! integer, a float and a `natural8`, and is refused where it does not,
//! `-3` into a natural, `2.5` into an integer, `300` into a `natural8`.
//! What `math/*` makes is typed by its inputs as the engine computes it:
//! the difference of two naturals is an integer. A number written out
//! in a formula takes the kind of the inputs read beside it where it is
//! that number exactly, `1.0` beside a natural the natural 1, and is
//! refused where it is not, as two inputs of two kinds are; a formula of
//! numbers written out alone is the number it computes, which fits where
//! that number written out would (the maintainer: "We want to use general
//! inference to decide types"). The same rule holds for
//! a handler's send, a direct write and a rule's head. Before, every
//! number annotation fit every other, and the lens saw the value as
//! nothing or rounded it down when it ran (R1).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A relation and a command of each kind and size of number.
const NUMBERS: &str = r#"
(concept :app/title :the demo.app/title :as text)
(concept :app/page :the demo.app/page :as {:html any})
(concept :board/num :the demo.board/num :as natural)
(concept :board/int :the demo.board/int :as integer)
(concept :board/flt :the demo.board/flt :as float)
(concept :board/n8 :the demo.board/n8 :as natural8)
(concept :board/score :the demo.board/score :as text)
(concept :app/n :the demo.app/n :as {:n natural})
(concept :app/n8 :the demo.app/n8 :as {:n natural8})
(concept :app/i :the demo.app/i :as {:n integer})
(concept :app/f :the demo.app/f :as {:n float})
(concept :got/v :the demo.got/v :as any)"#;

/// The refusals of `document` checked whole after [`NUMBERS`].
fn refusals(document: &str) -> Vec<Error> {
    let analyzer = Analyzer::new()
        .expect("an analyzer")
        .with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{NUMBERS}\n{document}"));
    let refused: Vec<Error> = checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    if !refused.is_empty() {
        assert_eq!(checked.steps().len(), 0, "a refused document keeps nothing");
    }
    refused
}

/// The view whose button sends `send`, its premises `binds` beside the
/// title it draws.
fn sending(send: &str, binds: &str) -> String {
    format!("(view/html (?p :app/page [:h1 {{:onclick {send}}} ?t]) (?p :app/title ?t) {binds})")
}

/// A send of a number whose annotation disagrees with its field's, or a
/// number written out the field's lens does not hold exactly, is refused
/// at the check, `Error::Mistyped`, naming the type it is bound as (the
/// maintainer, 2026-12-14). Each of these was accepted, and the post was
/// accepted too; the field's lens then saw nothing (`-3`, `2.5`, `-1`, a
/// float sum, a negative floor, a parsed float or a least integer into a
/// natural, `300` into a `natural8`) or saw it rounded down.
#[dialog_common::test]
fn it_refuses_a_send_of_a_number_of_another_kind_or_size() {
    let natural = "(:app/n! {:n ?n})";
    let natural8 = "(:app/n8! {:n ?n})";
    let integer = "(:app/i! {:n ?n})";
    let float = "(:app/f! {:n ?n})";
    for (send, binds, declared, bound) in [
        (natural, "(?p :board/int ?n)", "natural", "integer"),
        (natural, "(?p :board/flt ?n)", "natural", "float"),
        (integer, "(?p :board/flt ?n)", "integer", "float"),
        (
            natural8,
            "(?p :board/num* ?n-each) (?n = (max ?n-each))",
            "natural8",
            "natural",
        ),
        (
            float,
            "(?p :board/num* ?n-each) (?n = (max ?n-each))",
            "float",
            "natural",
        ),
        (float, "(?p :board/int ?n)", "float", "integer"),
        (natural, "(?n = -5)", "natural", "integer"),
        (natural, "(?n = 2.5)", "natural", "float"),
        (integer, "(?n = 2.5)", "integer", "float"),
        (natural8, "(?n = 300)", "natural8", "natural"),
        (
            natural,
            "(?p :board/num* ?x-each) (?x = (max ?x-each)) ({:of ?x :subtract 5} math-difference ?n)",
            "natural",
            "integer",
        ),
        (
            natural,
            "(?p :board/flt ?x) ({:of ?x :with 1.0} math-sum ?n)",
            "natural",
            "float",
        ),
        (
            natural,
            "(?p :board/int ?x) (?x math-floor ?n)",
            "natural",
            "integer",
        ),
        (natural, "(\"2.5\" float-parse ?n)", "natural", "float"),
        (
            natural,
            "(?p :board/int ?each) (?n = (min ?each))",
            "natural",
            "integer",
        ),
        (
            natural8,
            "(?p :board/score* ?each) (?n = (count ?each))",
            "natural8",
            "natural",
        ),
        (float, "(?t text-length ?n)", "float", "natural"),
    ] {
        let refused = refusals(&sending(send, binds));
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(mistyped), others @ ..]
                if mistyped.variable == "?n" && mistyped.declared == declared
                    && mistyped.bound == bound
                    && !others.iter().any(|other| matches!(other, Error::Mistyped(_)))),
            "{send} {binds}: {refused:?}"
        );
    }
    // A `natural8` product is a `natural8`, which a `natural8` field holds
    // (the maintainer, 2026-12-17).
    let product = sending(
        natural8,
        "(?p :board/n8 ?x) ({:of ?x :times 1} math-product ?n)",
    );
    let refused = refusals(&product);
    assert!(refused.is_empty(), "{product}: {refused:?}");
}

/// A send of a number its field holds is accepted: a value of the field's
/// kind, a natural where an integer stands, a sized one of no more bits,
/// and a number written out the field's lens holds exactly, `5` and
/// `5.0`, one number, of a natural, an integer, a float and a `natural8`.
#[dialog_common::test]
fn it_accepts_a_send_of_a_number_its_field_holds() {
    let natural = "(:app/n! {:n ?n})";
    let natural8 = "(:app/n8! {:n ?n})";
    let integer = "(:app/i! {:n ?n})";
    let float = "(:app/f! {:n ?n})";
    for (send, binds) in [
        (natural, "(?p :board/num* ?n-each) (?n = (max ?n-each))"),
        (natural, "(?p :board/n8 ?n)"),
        (natural8, "(?p :board/n8 ?n)"),
        (integer, "(?p :board/num* ?n-each) (?n = (max ?n-each))"),
        (integer, "(?t text-length ?n)"),
        (float, "(?p :board/flt ?n)"),
        (natural, "(?n = 5)"),
        (integer, "(?n = 5)"),
        (float, "(?n = 5)"),
        (natural8, "(?n = 5)"),
        (natural, "(?n = 5.0)"),
        (integer, "(?n = 5.0)"),
        (float, "(?n = 5.0)"),
        (natural8, "(?n = 5.0)"),
        (integer, "(?n = -5)"),
        (float, "(?n = 2.5)"),
        (
            natural,
            "(?p :board/num* ?x-each) (?x = (max ?x-each)) ({:of ?x :with 1} math-sum ?n)",
        ),
        (
            integer,
            "(?p :board/num* ?x-each) (?x = (max ?x-each)) ({:of ?x :subtract 5} math-difference ?n)",
        ),
        (float, "(?p :board/flt ?x) ({:of ?x :with 1} math-sum ?n)"),
        (integer, "(?p :board/flt ?x) (?x math-floor ?n)"),
        (float, "(\"2.5\" float-parse ?n)"),
    ] {
        let refused = refusals(&sending(send, binds));
        assert!(refused.is_empty(), "{send} {binds}: {refused:?}");
    }
}

/// A number written into a relation whose lens does not hold it exactly
/// is refused at the check, and nothing is stored: before, `-3` into a
/// natural was accepted and the natural lens saw nothing, and `2.5` into
/// a natural or an integer was accepted and read back through the lens
/// rounded down, `2`.
#[dialog_common::test]
async fn it_refuses_writing_a_number_its_relation_holds_none_of() -> Result<()> {
    for (write, read) in [
        (
            "(assert (x:1 :board/num* -3))",
            "(select (x:1 :board/num* ?v))",
        ),
        (
            "(assert (x:1 :board/num* 2.5))",
            "(select (x:1 :board/num* ?v))",
        ),
        (
            "(assert (x:1 :board/int 2.5))",
            "(select (x:1 :board/int ?v))",
        ),
        (
            "(assert (x:1 :board/n8 300))",
            "(select (x:1 :board/n8 ?v))",
        ),
        ("(:app/n! {:n -3})", "(select (?i :app/n! ?v))"),
        ("(:app/i! {:n 2.5})", "(select (?i :app/i! ?v))"),
    ] {
        let refused = refusals(write);
        assert!(
            matches!(refused.as_slice(), [Error::Refused(why)] if why.contains(" is no ")),
            "{write}: {refused:?}"
        );
        let mut notebook = Notebook::open().await?;
        notebook.submit(NUMBERS).await?;
        let submitted = notebook.submit(write).await;
        assert!(
            matches!(
                submitted
                    .as_ref()
                    .map_err(|error| error.downcast_ref::<Error>()),
                Err(Some(Error::Refused(_)))
            ),
            "{write}: {submitted:?}"
        );
        let (rows, _) = notebook.submit(read).await?;
        assert!(rows.is_empty(), "{write}: {rows:?}");
    }
    Ok(())
}

/// A number written out where its relation's lens holds it is stored as
/// the one number it is, and read back through the relation's lens: `4`
/// written where a float stands reads back `4.0`, and `5.0` written where
/// a natural, an integer or a `natural8` stands, or sent to a command of
/// one, reads back `5`. The band does not record how a number was written
/// (`dialog_corpus`'s `decode_number`: `3`, `3.0` and the natural `3` are
/// one value), so the stored value is the same however it is written.
#[dialog_common::test]
async fn it_reads_a_number_written_out_through_its_relations_lens() -> Result<()> {
    for (write, read, expected) in [
        (
            "(assert (x:1 :board/flt 4))",
            "(select (x:1 :board/flt ?v))",
            "(x:1 :board/flt 4.0)",
        ),
        (
            "(assert (x:1 :board/int 5))",
            "(select (x:1 :board/int ?v))",
            "(x:1 :board/int 5)",
        ),
        (
            "(assert (x:1 :board/int 5.0))",
            "(select (x:1 :board/int ?v))",
            "(x:1 :board/int 5)",
        ),
        (
            "(assert (x:1 :board/num* 5.0))",
            "(select (x:1 :board/num* ?v))",
            "(x:1 :board/num* 5)",
        ),
        (
            "(assert (x:1 :board/n8 5.0))",
            "(select (x:1 :board/n8 ?v))",
            "(x:1 :board/n8 5)",
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(NUMBERS).await?;
        let (_, said) = notebook.submit(write).await?;
        assert!(said.is_empty(), "{write}: {said:?}");
        let (rows, _) = notebook.submit(read).await?;
        assert_eq!(rows, [expected], "{write}");
    }
    for send in [
        "(:app/n! {:n 5.0})",
        "(:app/i! {:n 5.0})",
        "(:app/n8! {:n 5.0})",
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(NUMBERS).await?;
        let received = format!(
            "(induce {{:when #{{(?i {}}} :assert #{{(?i :got/v* ?v)}}}})",
            &send[1..]
        )
        .replace("5.0", "?v");
        let (_, said) = notebook.submit(&received).await?;
        assert!(said.is_empty(), "{received}: {said:?}");
        let (_, said) = notebook.submit(send).await?;
        assert!(said.is_empty(), "{send}: {said:?}");
        let (rows, _) = notebook.submit("(select (?i :got/v* ?v))").await?;
        assert!(
            matches!(rows.as_slice(), [row] if row.ends_with(":got/v* 5)")),
            "{send}: {rows:?}"
        );
    }
    Ok(())
}

/// A rule's head is typed as a send is: a variable its premises bind to
/// a number of another kind than its claim's, or what `math-difference`
/// of two naturals makes, an integer, concluded into a natural, is
/// refused, `Error::Mistyped`; a natural concluded into an integer is
/// accepted. Before, a negative difference or integer concluded nothing,
/// and a float concluded into an integer was cut to a whole number.
#[dialog_common::test]
fn it_types_a_rules_head_by_its_numbers_kind() {
    for (rule, declared, bound) in [
        (
            "(rule (deduce (?p :board/num* ?r)) (?p :board/int ?x) ({:of ?x :subtract 1} math-difference ?r))",
            "natural",
            "integer",
        ),
        (
            "(rule (deduce (?p :board/num* ?r)) (?p :board/n8 ?x) ({:of ?x :subtract 1} math-difference ?r))",
            "natural",
            "integer",
        ),
        (
            "(induce {:when   #{(?p :board/int ?x)}
                      :assert #{(?p :board/num* ?x)}})",
            "natural",
            "integer",
        ),
        (
            "(rule (deduce (?p :board/int ?x)) (?p :board/flt ?x))",
            "integer",
            "float",
        ),
        (
            "(induce {:when   #{(?p :board/int ?x)}
                      :assert #{(?p :board/flt ?x)}})",
            "float",
            "integer",
        ),
        (
            "(rule (deduce (?p :board/n8 ?x)) (?p :board/num* ?x))",
            "natural8",
            "natural",
        ),
    ] {
        let refused = refusals(rule);
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                if mistyped.declared == declared && mistyped.bound == bound),
            "{rule}: {refused:?}"
        );
    }
    for rule in [
        "(rule (deduce (?p :board/int ?x)) (?p :board/n8 ?x))",
        "(rule (deduce (?p :board/int ?r)) (?p :board/n8 ?x) ({:of ?x :subtract 1} math-difference ?r))",
        "(rule (deduce (?p :board/num* ?x)) (?p :board/n8 ?x))",
    ] {
        let refused = refusals(rule);
        assert!(refused.is_empty(), "{rule}: {refused:?}");
    }
}

/// A number written out in a formula takes its type from where it flows,
/// as one written into a field does (the maintainer, 2026-12-14: "if it's
/// constant flowing into float it's probably fine, unless it's out of
/// bound. We want to use general inference to decide types"): beside an
/// operand read as a natural, `2.0` is the natural 2, so the product is a
/// natural; beside an integer, `-2.0` is the integer -2. A formula of
/// numbers written out alone is the number it computes, which fits where
/// that number fits: `2 + 1` and `2.0 + 1.0` are 3, a natural, an integer
/// and a float, and `1.0 / 2.0` is 0.5, a float alone. Into a float a
/// literal takes the float nearest it, `2^53 + 1` beside a float the
/// float 2^53 (the maintainer, 2026-12-15). Each was refused
/// before, by the engine (a float written out pinned the formula to
/// floats) or by the check (numbers written out alone were typed by how
/// they were written).
#[dialog_common::test]
async fn it_types_a_number_written_in_a_formula_by_where_it_flows() -> Result<()> {
    for (send, binds) in [
        (
            "(:app/n! {:n ?n})",
            "(?p :board/num* ?x-each) (?x = (max ?x-each)) ({:of ?x :times 2.0} math-product ?n)",
        ),
        (
            "(:app/i! {:n ?n})",
            "(?p :board/int ?x) ({:of ?x :with -2.0} math-sum ?n)",
        ),
        ("(:app/n! {:n ?n})", "({:of 2.0 :with 1.0} math-sum ?n)"),
        ("(:app/f! {:n ?n})", "({:of 2 :with 1} math-sum ?n)"),
        ("(:app/n8! {:n ?n})", "({:of 2 :times 3} math-product ?n)"),
        ("(:app/f! {:n ?n})", "({:of 1.0 :by 2.0} math-quotient ?n)"),
        // Into a float a literal takes the float nearest it (the
        // maintainer, 2026-12-15), past 2^53 too.
        (
            "(:app/f! {:n ?n})",
            "(?p :board/flt ?x) ({:of ?x :with 9007199254740993} math-sum ?n)",
        ),
    ] {
        let refused = refusals(&sending(send, binds));
        assert!(refused.is_empty(), "{send} {binds}: {refused:?}");
    }
    for (send, binds, declared, bound) in [
        (
            "(:app/n! {:n ?n})",
            "({:of 1.0 :by 2.0} math-quotient ?n)",
            "natural",
            "float",
        ),
        (
            "(:app/n! {:n ?n})",
            "({:of 1 :subtract 3} math-difference ?n)",
            "natural",
            "integer",
        ),
        (
            "(:app/n8! {:n ?n})",
            "({:of 200 :times 2} math-product ?n)",
            "natural8",
            "natural",
        ),
    ] {
        let refused = refusals(&sending(send, binds));
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(mistyped), others @ ..]
                if mistyped.variable == "?n" && mistyped.declared == declared
                    && mistyped.bound == bound
                    && !others.iter().any(|other| matches!(other, Error::Mistyped(_)))),
            "{send} {binds}: {refused:?}"
        );
    }
    // A `natural8` product concluded into a natural relation is a mix of
    // number types, refused at the check (the maintainer, 2026-12-17).
    let mixed = "(rule (deduce (?p :board/num* ?r)) (?p :board/n8 ?x) ({:of ?x :times 2.0} math-product ?r))";
    let refused = refusals(mixed);
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(_)]),
        "{mixed}: {refused:?}"
    );
    for (rule, data, read, expected) in [
        (
            "(concept :board/less :the demo.board/less :as integer)
(rule (deduce (?p :board/less ?r)) (?p :board/int ?x) ({:of ?x :with -2.0} math-sum ?r))",
            "(assert (x:1 :board/int 3))",
            "(select (?p :board/less ?v))",
            "(x:1 :board/less 1)",
        ),
        (
            "(rule (deduce (?p :board/flt ?r)) (?p :board/n8 ?x) ({:of 2 :with 1} math-sum ?r))",
            "(assert (x:1 :board/n8 3))",
            "(select (?p :board/flt ?v))",
            "(x:1 :board/flt 3.0)",
        ),
        (
            "(concept :board/more :the demo.board/more :as float)
(rule (deduce (?p :board/more ?r)) (?p :board/flt ?x) ({:of ?x :with 9007199254740993} math-sum ?r))",
            "(assert (x:1 :board/flt 0.0))",
            "(select (?p :board/more ?v))",
            "(x:1 :board/more 9007199254740992.0)",
        ),
    ] {
        let refused = refusals(rule);
        assert!(refused.is_empty(), "{rule}: {refused:?}");
        let mut notebook = Notebook::open().await?;
        notebook.submit(NUMBERS).await?;
        let (_, said) = notebook.submit(rule).await?;
        assert!(said.is_empty(), "{rule}: {said:?}");
        notebook.submit(data).await?;
        let (rows, _) = notebook.submit(read).await?;
        assert!(rows.iter().any(|row| row == expected), "{rule}: {rows:?}");
    }
    Ok(())
}

/// Arithmetic whose operands are no one kind of number is refused at the
/// check, `Error::Mistyped`, naming the types the author wrote: two
/// operands read as two kinds, or a number written out that the
/// operands' kind cannot hold exactly. It is refused at the formula
/// whatever its result flows into, in a view's send, a deduction, an
/// inductive rule and a select alike. Before, the engine refused each
/// with a conflict of its own types (`Primitive { bits: 4 }`), which no
/// author wrote.
#[dialog_common::test]
fn it_refuses_arithmetic_of_two_kinds_naming_them() {
    for (document, variable, declared, bound) in [
        // A quotient divides floats whatever its operands (the
        // maintainer, 2026-12-15), so `?x / 0.5` is no misfit: what is
        // refused is its float concluded into a natural field.
        (
            "(rule (deduce (?p :board/num* ?r)) (?p :board/num* ?x) ({:of ?x :by 0.5} math-quotient ?r))",
            "?r",
            "natural",
            "float",
        ),
        (
            "(rule (deduce (?p :board/int ?r)) (?p :board/num* ?x) ({:of ?x :subtract 1.5} math-difference ?r))",
            "1.5",
            "natural",
            "float",
        ),
        (
            "(rule (deduce (?p :board/int ?r)) (?p :board/n8 ?x) ({:of ?x :with -1} math-sum ?r))",
            "-1",
            "natural",
            "integer",
        ),
        (
            "(rule (deduce (?p :board/flt ?r)) (?p :board/flt ?x) (?p :board/int ?y) ({:of ?x :by ?y} math-modulo ?r))",
            "?y",
            "float",
            "integer",
        ),
        (
            "(induce {:when   #{(?p :board/int ?y)
                                (?p :board/flt ?x)
                                ({:of ?y :times ?x} math-product ?r)}
                      :assert #{(?p :board/flt ?r)}})",
            "?x",
            "integer",
            "float",
        ),
        (
            "(select {:p ?p :x ?x} (?p :board/n8 ?x) (?p :board/int ?y) ({:of ?x :with ?y} math-sum ?r))",
            "?y",
            "natural8",
            "integer",
        ),
        (
            sending(
                "(:app/f! {:n ?n})",
                "(?p :board/int ?x) ({:of ?x :times 0.5} math-product ?n)",
            )
            .as_str(),
            "0.5",
            "integer",
            "float",
        ),
    ] {
        let refused = refusals(document);
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                if mistyped.variable == variable && mistyped.declared == declared
                    && mistyped.bound == bound),
            "{document}: {refused:?}"
        );
    }
    // Two sizes of a kind are two number types, a mix refused at the
    // check (the maintainer, 2026-12-16, "Approve narrowing").
    let mixed = "(rule (deduce (?p :board/num* ?r)) (?p :board/n8 ?x) (?p :board/num* ?y) ({:of ?x :with ?y} math-sum ?r))";
    let refused = refusals(mixed);
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(_)]),
        "{mixed}: {refused:?}"
    );
    // One type, and a number written out the type holds exactly, are
    // accepted.
    for rule in [
        "(rule (deduce (?p :board/num* ?r)) (?p :board/num* ?x) (?p :board/num* ?y) ({:of ?x :with ?y} math-sum ?r))",
        "(rule (deduce (?p :board/flt ?r)) (?p :board/flt ?x) ({:of ?x :with 1} math-sum ?r))",
        "(rule (deduce (?p :board/int ?r)) (?p :board/int ?x) ({:of ?x :times -1} math-product ?r))",
    ] {
        let refused = refusals(rule);
        assert!(refused.is_empty(), "{rule}: {refused:?}");
    }
}

/// What a formula makes is of its kind whatever its operands are read
/// as: a sum, a difference, a product and a remainder are numbers, a
/// quotient a float, a floor an integer, a concatenation text, `entity-from` an
/// entity, even of an operand read from `any`. Sent or concluded into a
/// field of another type, it is refused at the check, `Error::Mistyped`;
/// into a field of `any`, accepted. Before, arithmetic of an operand read
/// from `any` was typed nothing, and a text field accepted it; the post
/// was then refused.
#[dialog_common::test]
fn it_types_what_a_formula_makes_whatever_its_operands_are() {
    const MORE: &str = r#"
(concept :any/v :the demo.any/v :as any)
(concept :any/out :the demo.any/out :as any)
(concept :dst/t :the demo.dst/t :as text)
(concept :dst/e :the demo.dst/e :as entity)
(concept :app/t :the demo.app/t :as {:t text})
(concept :app/b :the demo.app/b :as {:b boolean})"#;
    for (formula, send, declared, bound) in [
        (
            "({:of ?x :subtract 1} math-difference ?r)",
            "(:app/t! {:t ?r})",
            "text",
            "a number",
        ),
        (
            "({:of ?x :times 2} math-product ?r)",
            "(:app/b! {:b ?r})",
            "boolean",
            "a number",
        ),
        // A quotient is a float whatever it divides (the maintainer,
        // 2026-12-15).
        (
            "({:of ?x :by 2} math-quotient ?r)",
            "(:app/t! {:t ?r})",
            "text",
            "float",
        ),
        (
            "({:of ?x :by 2} math-modulo ?r)",
            "(:app/t! {:t ?r})",
            "text",
            "a number",
        ),
        ("(?x math-floor ?r)", "(:app/t! {:t ?r})", "text", "integer"),
        (
            "({:first ?x :second \"!\"} text-concatenate ?r)",
            "(:app/n! {:n ?r})",
            "natural",
            "text",
        ),
        (
            "({:of ?x} entity-from ?r)",
            "(:app/t! {:t ?r})",
            "text",
            "entity",
        ),
    ] {
        let binds = format!("(?p :any/v ?x) {formula}");
        let view = format!("{MORE}\n{}", sending(send, &binds));
        let refused = refusals(&view);
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                if mistyped.variable == "?r" && mistyped.declared == declared
                    && mistyped.bound == bound),
            "{send} {binds}: {refused:?}"
        );
    }
    for (head, declared) in [("(?p :dst/t ?r)", "text"), ("(?p :dst/e ?r)", "entity")] {
        for formula in [
            "({:of ?x :with 1} math-sum ?r)",
            "({:of 1 :subtract ?x} math-difference ?r)",
        ] {
            let rule = format!("{MORE}\n(rule (deduce {head}) (?p :any/v ?x) {formula})");
            let refused = refusals(&rule);
            assert!(
                matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                    if mistyped.variable == "?r" && mistyped.declared == declared
                        && mistyped.bound == "a number"),
                "{rule}: {refused:?}"
            );
        }
    }
    let rule = format!(
        "{MORE}\n(rule (deduce (?p :any/out ?r)) (?p :any/v ?x) ({{:of ?x :with 1}} math-sum ?r))"
    );
    let refused = refusals(&rule);
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(_)]),
        "{rule}: {refused:?}"
    );
}
