//! A row that a cycle of rules concludes, and a rule beside the cycle too,
//! from a number the cycle's type reads as another, is answered once (#1533).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::live::Live;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "
    (claim (:x/vi* integer) {:the :xyz.x/v :cardinality :many})
    (claim (:x/vf* float) {:the :xyz.x/v :cardinality :many})
    (claim (:x/f* float) {:the :xyz.x/f :cardinality :many})
    (claim (:y/w* integer) {:the :xyz.y/w :cardinality :many})
    (claim (:z/copy* integer) {:the :xyz.z/copy :cardinality :many})
    (claim (:z/none text) :xyz.z/none)
    (claim (:z/total integer) :xyz.z/total)";

/// The cycle, and the rule beside it that starts it from a float.
const RULES: [&str; 3] = [
    "(concept (?p :x/vi* ?v) (?p :y/w* ?v))",
    "(concept (?p :y/w* ?v) (?p :x/vi* ?v))",
    "(concept (?p :x/vf* ?v) (?p :x/f* ?v))",
];

const READERS: [&str; 3] = [
    "(concept (?p :z/copy* ?v) (?p :x/vi* ?v))",
    "(concept (?p :z/none \"none\") (?p :x/f* _) (unless (?p :x/vi* _)))",
    "(concept (?p :z/total (count ?v)) (?p :x/vi* ?v))",
];

const ORDERS: [[usize; 3]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];

/// Asserts, retracts and asserts again `number` beside the cycle, in every
/// order of the rules. While it is stored each read answers the one row, and
/// the relation holds `total` values; after it, none.
async fn assert_answers_once(number: &str, total: usize) -> Result<()> {
    for order in ORDERS {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        for rule in order.map(|at| RULES[at]).iter().chain(&READERS) {
            notebook.submit(rule).await?;
        }
        let query = notebook.select("(select (?p :x/vi* ?v))")?;
        let _standing = Live::new(notebook.branch.clone()).standing(&query)?;
        let mut kept = notebook.branch.subscribe(query.select.clone());
        kept.poll(&notebook.operator).await?;
        for (step, stored) in [("assert", true), ("retract", false), ("assert", true)] {
            notebook
                .submit(&format!("({step} (p:3 :x/f* {number}))"))
                .await?;
            kept.poll(&notebook.operator).await?;
            let at = format!("{number}, rules {order:?}, after {step}");
            assert_eq!(kept.results().len(), usize::from(stored), "live: {at}");
            let count = format!("(p:3 :z/total {total})");
            for (select, row) in [
                ("(select (?p :x/vi* ?v))", "(p:3 :x/vi* 2)"),
                ("(select (?p :y/w* ?v))", "(p:3 :y/w* 2)"),
                ("(select (?p :z/copy* ?v))", "(p:3 :z/copy* 2)"),
                ("(select (?p :z/total ?v))", count.as_str()),
            ] {
                let rows = notebook.submit(select).await?.0;
                let expected = if stored {
                    vec![row.to_string()]
                } else {
                    vec![]
                };
                assert_eq!(rows, expected, "{select}: {at}");
            }
            let none = notebook.submit("(select (?p :z/none ?v))").await?.0;
            assert_eq!(none, Vec::<String>::new(), "unless: {at}");
        }
    }
    Ok(())
}

/// The relation holds the 2.5 and the 2 the cycle derives from it, and an
/// integer reads both as 2.
#[dialog_common::test]
async fn it_answers_a_row_of_a_cycle_and_of_a_rule_beside_it_once() -> Result<()> {
    assert_answers_once("2.5", 2).await
}

#[dialog_common::test]
async fn it_answers_once_where_the_number_beside_a_cycle_is_the_same() -> Result<()> {
    assert_answers_once("2.0", 1).await
}
