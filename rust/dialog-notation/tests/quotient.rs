//! A quotient is a float whatever it divides (the maintainer, 2026-12-15:
//! "it probably should be inferred as float even if it's / 2"): `3 / 2`
//! is `1.5`, a quotient flowing into a natural or an integer field is
//! `Error::Mistyped` at the check, integer division is `math/floor` of
//! the quotient, a quotient concluded into a `float` field is kept as it
//! is, and a division by an integer zero still answers
//! nothing (#1042).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim :src/n :the xyz.src/n :as natural)
(claim :src/i :the xyz.src/i :as integer)
(claim :src/f :the xyz.src/f :as float)
(claim :src/any :the xyz.src/any :as any)
(claim :src/t :the xyz.src/t :as text)
(claim :src/e :the xyz.src/e :as entity)
(claim :src/m* :the xyz.src/m :as natural)
(claim :dst/fs* :the xyz.dst/fs :as float)
(claim :dst/n :the xyz.dst/n :as natural)
(claim :dst/i :the xyz.dst/i :as integer)
(claim :dst/f :the xyz.dst/f :as float)
(claim :dst/f2 :the xyz.dst/f2 :as float)
(claim :dst/any :the xyz.dst/any :as any)"#;

/// The refusals of `document` checked after [`CLAIMS`].
fn refusals(document: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new().expect("an analyzer");
    let landed = check(&analyzer, CLAIMS);
    assert!(landed.refusals().next().is_none());
    analyzer.applied(&landed);
    check(&analyzer, document)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

/// A notebook holding [`CLAIMS`] and then each of `steps`, none refused.
async fn notebook(steps: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for step in steps {
        let (_, said) = notebook.submit(step).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{step}: {said:?}"
        );
    }
    Ok(notebook)
}

/// A quotient of naturals, of integers and of floats is the float
/// quotient, written as a formula by name, in a `deduce` and an inductive
/// rule, into a `float` and an `any` field. One of a natural by a float or
/// by an integer, and of a read of `any`, is a mix of number types,
/// refused at the check (the maintainer, 2026-12-16, "Approve narrowing").
#[dialog_common::test]
async fn it_divides_as_floats_whatever_the_operands() -> Result<()> {
    for premises in [
        "(?p :src/n ?x) (?p :src/f ?y) ({:of ?x :by ?y} math/quotient ?r)",
        "(?p :src/any ?x) ({:of ?x :by 2} math/quotient ?r)",
        "(?p :src/any ?x) ({:of ?x :by 2.0} math/quotient ?r)",
        "(?p :src/n ?x) (?p :src/i ?y) ({:of ?x :by ?y} math/quotient ?q) \
         ({:of ?q :by 2} math/quotient ?r)",
    ] {
        for rule in [
            format!("(assert (?p :dst/f ?r) {premises})"),
            format!(
                "(induce {{:when   #{{{premises}}}
                              :assert #{{(?p :dst/any ?r)}}}})"
            ),
        ] {
            let refused = refusals(&rule);
            assert!(
                matches!(refused.as_slice(), [Error::Unsupported(_)]),
                "{rule}: {refused:?}"
            );
        }
    }
    let data = "(assert (e:1 :src/n 3)) (assert (e:1 :src/i -3)) (assert (e:1 :src/f 2.0)) \
                (assert (e:1 :src/any 3))";
    for (premises, quotient) in [
        ("(?p :src/n ?x) ({:of ?x :by 2} math/quotient ?r)", "1.5"),
        ("(?p :src/i ?x) ({:of ?x :by 2} math/quotient ?r)", "-1.5"),
        ("(?p :src/f ?x) ({:of ?x :by 4} math/quotient ?r)", "0.5"),
        ("(?p :src/n ?x) ({:of 3 :by 2} math/quotient ?r)", "1.5"),
        ("(?p :src/n ?x) ({:of ?x :by 2.5} math/quotient ?r)", "1.2"),
    ] {
        for (rule, read) in [
            (
                format!("(assert (?p :dst/f ?r) {premises})"),
                "(select (?p :dst/f ?v))",
            ),
            (
                format!(
                    "(induce {{:when   #{{{premises}}}
                                  :assert #{{(?p :dst/any ?r)}}}})"
                ),
                "(select (?p :dst/any ?v))",
            ),
        ] {
            let mut notebook = notebook(&[&rule, data]).await?;
            let (rows, _) = notebook.submit(read).await?;
            assert!(
                matches!(rows.as_slice(), [row] if row.ends_with(&format!(" {quotient})"))),
                "{rule}: {rows:?}"
            );
        }
    }
    Ok(())
}

/// A quotient flowing into a natural or an integer field is refused at
/// the check, `Error::Mistyped` naming the field's type and `float`, and
/// nothing is written: the document is refused whole.
#[dialog_common::test]
async fn it_refuses_a_quotient_into_a_natural_or_an_integer_field() -> Result<()> {
    for (rule, declared, read) in [
        (
            "(assert (?p :dst/n ?r) (?p :src/n ?x) ({:of ?x :by 2} math/quotient ?r))",
            "natural",
            "(select (?p :dst/n ?v))",
        ),
        (
            "(induce {:when   #{(?p :src/i ?x)
                                ({:of ?x :by 2} math/quotient ?r)}
                      :assert #{(?p :dst/i ?r)}})",
            "integer",
            "(select (?p :dst/i ?v))",
        ),
    ] {
        let refused = refusals(rule);
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                if mistyped.variable == "?r" && mistyped.declared == declared
                    && mistyped.bound == "float"),
            "{rule}: {refused:?}"
        );
        let mut notebook = notebook(&["(assert (e:1 :src/n 4)) (assert (e:1 :src/i 4))"]).await?;
        let submitted = notebook.submit(rule).await;
        assert!(
            matches!(
                submitted
                    .as_ref()
                    .map_err(|error| error.downcast_ref::<Error>()),
                Err(Some(Error::Mistyped(_)))
            ),
            "{rule}: {submitted:?}"
        );
        let (rows, _) = notebook.submit(read).await?;
        assert!(rows.is_empty(), "{rule} wrote {rows:?}");
    }
    Ok(())
}

/// Integer division is the floor of the quotient, which is an integer:
/// `math/floor` of `7 / 2` concluded into an integer field is `3`, and
/// of `-7 / 2` is `-4`.
#[dialog_common::test]
async fn it_divides_whole_numbers_by_the_floor_of_the_quotient() -> Result<()> {
    let rule = "(assert (?p :dst/i ?r) (?p :src/i ?x) ({:of ?x :by 2} math/quotient ?q) \
                (?q math/floor ?r))";
    assert!(refusals(rule).is_empty(), "{:?}", refusals(rule));
    for (value, floor) in [(7, 3), (-7, -4)] {
        let mut notebook = notebook(&[rule, &format!("(assert (e:1 :src/i {value}))")]).await?;
        let (rows, _) = notebook.submit("(select (?p :dst/i ?v))").await?;
        assert_eq!(rows, [format!("(e:1 :dst/i {floor})")], "{value}");
    }
    Ok(())
}

/// A quotient concluded into a `float` field is kept as the engine makes
/// it, `1 / 3` as `0.3333333333333333`, which a pattern of it finds and one
/// of the number next to it does not.
#[dialog_common::test]
async fn it_keeps_a_quotient_concluded_into_a_float_field() -> Result<()> {
    let mut notebook = notebook(&[
        "(claim :wide/f :the xyz.dst/f2 :as float)",
        "(assert (?p :dst/f2 ?r) (?p :src/n ?x) ({:of ?x :by 3} math/quotient ?r))",
        "(assert (e:1 :src/n 1))",
    ])
    .await?;
    for read in ["(select (?p :dst/f2 ?v))", "(select (?p :wide/f ?v))"] {
        let (rows, _) = notebook.submit(read).await?;
        assert!(
            matches!(rows.as_slice(), [row] if row.ends_with(" 0.3333333333333333)")),
            "{read}: {rows:?}"
        );
    }
    for (number, found) in [("0.3333333333333333", 1), ("0.33333333333333337", 0)] {
        let (rows, _) = notebook
            .submit(&format!("(select (?p :dst/f2 {number}))"))
            .await?;
        assert_eq!(rows.len(), found, "{number}: {rows:?}");
    }
    Ok(())
}

/// A division by a whole zero answers nothing, as it did when a
/// quotient of naturals divided naturals (#1042), and a division by a
/// float zero is the float it was: the other rows answer. A natural by
/// an integer is a mix of number types, refused at the check (the
/// maintainer, 2026-12-16, "Approve narrowing"), so the zero is a
/// natural's.
#[dialog_common::test]
async fn it_answers_nothing_of_a_division_by_an_integer_zero() -> Result<()> {
    let mixed = "(assert (?p :dst/any ?r) (?p :src/n ?x) (?p :src/i ?y) ({:of ?x :by ?y} math/quotient ?r))";
    let refused = refusals(mixed);
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(_)]),
        "{mixed}: {refused:?}"
    );
    let mut notebook = notebook(&[
        "(assert (?p :dst/any ?r) (?p :src/n ?x) (?p :src/e ?d) (?d :src/n ?y) \
         ({:of ?x :by ?y} math/quotient ?r))",
        "(assert (e:1 :src/n 3)) (assert (e:1 :src/e d:1)) (assert (d:1 :src/n 0))",
        "(assert (e:2 :src/n 3)) (assert (e:2 :src/e d:2)) (assert (d:2 :src/n 2))",
    ])
    .await?;
    let (rows, _) = notebook.submit("(select (?p :dst/any ?v))").await?;
    assert_eq!(rows, ["(e:2 :dst/any 1.5)"]);
    Ok(())
}

/// A quotient divides numbers: an operand read as a type that holds no
/// number, text or an entity, or read as a layer's name, `:in ?l`, is
/// `Error::Mistyped` at the check, naming the operand, `float` and what
/// it is read as, and nothing is installed. So no layer's name reaches a
/// quotient, and what a quotient makes is a float, which names no layer:
/// no notation rule passes a layer's name through `math/quotient`, and
/// `dialog_repository`'s reading of where a rule names a layer, which
/// ties no formula's number to its input, sees every one there is.
#[dialog_common::test]
async fn it_refuses_a_quotient_of_a_layer_or_of_what_is_no_number() -> Result<()> {
    for (rule, variable, bound) in [
        (
            "(assert (?p :dst/fs* ?r) (?p :src/m* ?x :in ?l) ({:of ?l :by 2} math/quotient ?r))",
            "?l",
            "entity",
        ),
        (
            "(assert (?p :dst/fs* ?r) (?p :src/m* ?x :in ?l) ({:of 2 :by ?l} math/quotient ?r))",
            "?l",
            "entity",
        ),
        (
            "(assert (?p :dst/f ?r) (?p :src/t ?t) ({:of ?t :by 2} math/quotient ?r))",
            "?t",
            "text",
        ),
        (
            "(assert (?p :dst/f ?r) (?p :src/e ?e) ({:of 2 :by ?e} math/quotient ?r))",
            "?e",
            "entity",
        ),
    ] {
        let refused = refusals(rule);
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                if mistyped.variable == variable && mistyped.declared == "float"
                    && mistyped.bound == bound),
            "{rule}: {refused:?}"
        );
        let mut notebook = notebook(&[
            "(assert (e:1 :src/m* 4)) (assert (e:1 :src/t \"a\")) (assert (e:1 :src/e e:2))",
        ])
        .await?;
        let submitted = notebook.submit(rule).await;
        assert!(
            matches!(
                submitted
                    .as_ref()
                    .map_err(|error| error.downcast_ref::<Error>()),
                Err(Some(Error::Mistyped(_)))
            ),
            "{rule}: {submitted:?}"
        );
        for read in ["(select (?p :dst/fs* ?v))", "(select (?p :dst/f ?v))"] {
            let (rows, _) = notebook.submit(read).await?;
            assert!(rows.is_empty(), "{rule} wrote {rows:?}");
        }
    }
    Ok(())
}
