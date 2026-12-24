//! A row that comes through a cycle and through a rule beside it is
//! answered once where both read as one integer (#1533).

// The commits publish through `CommitTransaction::publish`: one writer, so
// no race to lose.
#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, ensure};
use dialog_notation::Query;
use dialog_notation::live::Live;
use dialog_query::ConceptConclusion;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:x/vi* integer) {:the :xyz.x/v :cardinality :many})
(claim (:x/vf* float) {:the :xyz.x/v :cardinality :many})
(claim (:x/f* float) {:the :xyz.x/f :cardinality :many})
(claim (:y/w* integer) {:the :xyz.y/w :cardinality :many})
(claim (:z/copy* integer) {:the :xyz.z/copy :cardinality :many})
(claim (:z/none text) :xyz.z/none)
(claim (:z/total integer) :xyz.z/total)"#;

/// A cycle of integers, and a rule beside it that concludes a float.
const RULES: [&str; 3] = [
    "(deduce (?p :x/vi* ?v) (?p :y/w* ?v))",
    "(deduce (?p :y/w* ?v) (?p :x/vi* ?v))",
    "(deduce (?p :x/vf* ?v) (?p :x/f* ?v))",
];

const ORDERS: [[usize; 3]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];

/// What reads the relation from outside the cycle: a rule, an `unless` and
/// a count.
const READERS: &str = r#"
(deduce (?p :z/copy* ?v) (?p :x/vi* ?v))
(deduce (?p :z/none "none") (?p :x/f* _) (unless (?p :x/vi* _)))
(deduce (?p :z/total (count ?v)) (?p :x/vi* ?v))"#;

async fn submit(book: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (mut rows, diagnostics) = book.submitted(text).await?;
    ensure!(diagnostics.is_empty(), "{text}: {diagnostics:?}");
    rows.sort();
    Ok(rows)
}

fn said(query: &Query, rows: &[ConceptConclusion]) -> Result<Vec<String>> {
    let mut said = (rows.iter())
        .map(|row| Ok(query.row(row)?.to_string()))
        .collect::<Result<Vec<_>>>()?;
    said.sort();
    Ok(said)
}

/// `value` is stored, taken back and stored again. While it is stored the
/// relation holds it and, where it is another number, the 2 the cycle
/// derives from it: `held` values, one row to a read of integers.
async fn answers_once(value: &str, held: usize) -> Result<()> {
    for order in ORDERS {
        let mut book = Notebook::open().await?;
        submit(&mut book, CLAIMS).await?;
        for at in order {
            submit(&mut book, RULES[at]).await?;
        }
        submit(&mut book, READERS).await?;
        let select = "(select (?p :x/vi* ?v))";
        let query = book.select(select)?;
        let _standing = Live::new(book.branch.clone()).standing(&query)?;
        let mut kept = book.branch.subscribe(query.select.clone());
        kept.poll(&book.operator).await?;

        for write in ["assert", "retract", "assert"] {
            submit(&mut book, &format!("({write} (p:3 :x/f* {value}))")).await?;
            kept.poll(&book.operator).await?;
            let row = |text: String| match write {
                "assert" => vec![text],
                _ => vec![],
            };
            let context = format!("{value}, rules in {order:?}, after {write}");
            let once = row("(p:3 :x/vi* 2)".into());
            assert_eq!(said(&query, kept.results())?, once, "live: {context}");
            for (select, expected) in [
                (select, once),
                ("(select (?p :y/w* ?v))", row("(p:3 :y/w* 2)".into())),
                ("(select (?p :z/copy* ?v))", row("(p:3 :z/copy* 2)".into())),
                ("(select (?p :z/none ?v))", vec![]),
                (
                    "(select (?p :z/total ?n))",
                    row(format!("(p:3 :z/total {held})")),
                ),
            ] {
                assert_eq!(
                    submit(&mut book, select).await?,
                    expected,
                    "{select}: {context}"
                );
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_answers_a_row_of_a_cycle_and_of_a_rule_beside_it_once() -> Result<()> {
    answers_once("2.5", 2).await
}

#[dialog_common::test]
async fn it_answers_once_where_the_number_beside_a_cycle_is_the_same() -> Result<()> {
    answers_once("2.0", 1).await
}
