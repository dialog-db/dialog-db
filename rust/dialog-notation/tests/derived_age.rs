//! How new a derived value is: as new as the newest fact that contributed to
//! it, whichever of its rule's premises read it, and a count as new as the
//! newest fact it counted (#1852). Seen where a relation of one value holds a
//! stored value beside the derived one, and the newer is read.
//!
//! A fact taken back contributes to nothing, and leaves nothing a read can
//! see: a value that is derived because of a retraction is no newer for it.
//! `it_does_not_see_a_retraction` pins what is read then.
//!
//! A value derived in several ways has the facts of each behind it (#2040),
//! whether its relation is on a cycle of rules or not, so a rule that derives
//! nothing changes nothing.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::live::Live;
use dialog_repository::{Branch, Download};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}

/// Three items of one shop, and the count of them.
const COUNT: &str = "
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :grocery/total :the demo.grocery/total :as natural)
(assert (item:a :grocery/shop shop:x))
(assert (item:b :grocery/shop shop:x))
(assert (item:c :grocery/shop shop:x))
(deduce {:when #{(_ :grocery/shop ?s) (?i :grocery/shop ?s)} :assert #{(?s :grocery/total (count ?i))}})";

/// The same, of the items that have a tag, whatever it is.
const TAGGED: &str = r#"
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :grocery/tag :the demo.grocery/tag :as text)
(concept :grocery/total :the demo.grocery/total :as natural)
(assert (item:a :grocery/shop shop:x)) (assert (item:a :grocery/tag* "m"))
(assert (item:b :grocery/shop shop:x)) (assert (item:b :grocery/tag* "m"))
(deduce {:when #{(_ :grocery/shop ?s) (?i :grocery/shop ?s) (?i :grocery/tag* _)}
         :assert #{(?s :grocery/total (count ?i))}})"#;

const TOTAL: &str = "(select (shop:x :grocery/total ?t))";

/// The name of a shop's next item is its label, and a label its headline.
const NEXT: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/next :the demo.grocery/next :as entity)
(concept :grocery/label :the demo.grocery/label :as text)
(concept :grocery/headline :the demo.grocery/headline :as text)
(assert (item:milk :grocery/name "Milk"))
(assert (item:eggs :grocery/name "Eggs"))
(assert (shop:x :grocery/next item:milk))
(deduce {:when #{(?s :grocery/next ?i) (?i :grocery/name ?n)} :assert #{(?s :grocery/label ?n)}})
(deduce {:when #{(?s :grocery/label ?l)} :assert #{(?s :grocery/headline ?l)}})"#;

const LABEL: &str = "(select (shop:x :grocery/label ?l))";
const HEADLINE: &str = "(select (shop:x :grocery/headline ?l))";

/// What a thing is in passes its aisle on to it, a relation that reads
/// itself.
const INHERITED: &str = r#"
(concept :grocery/in :the demo.grocery/in :as entity)
(concept :grocery/aisle :the demo.grocery/aisle :as text)
(assert (shelf:1 :grocery/aisle "dairy"))
(assert (shelf:2 :grocery/aisle "bakery"))
(assert (item:milk :grocery/in shelf:1))
(deduce {:when #{(?i :grocery/in ?s) (?s :grocery/aisle ?a)} :assert #{(?i :grocery/aisle ?a)}})"#;

const AISLE: &str = "(select (item:milk :grocery/aisle ?a))";

/// Two rules conclude one label: from the name, and from the nick of what is
/// bought.
const CONTESTED: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/nick :the demo.grocery/nick :as text)
(concept :grocery/bought :the demo.grocery/bought :as boolean)
(concept :grocery/label :the demo.grocery/label :as text)
(assert (item:milk :grocery/nick "Moo"))
(assert (item:milk :grocery/bought false))
(assert (item:milk :grocery/name "Milk"))
(deduce {:when #{(?i :grocery/name ?n)} :assert #{(?i :grocery/label ?n)}})
(deduce {:when #{(?i :grocery/nick ?n) (?i :grocery/bought _)} :assert #{(?i :grocery/label ?n)}})"#;

const MILK: &str = "(select (item:milk :grocery/label ?l))";

/// The greatest bid is the best one.
const BIDS: &str = "
(concept :grocery/bid :the demo.grocery/bid :as natural)
(concept :grocery/best :the demo.grocery/best :as natural)
(assert (item:milk :grocery/bid* 5))
(assert (item:milk :grocery/bid* 9))
(deduce {:when #{(?i :grocery/bid* ?n-each) (?n = (max ?n-each))} :assert #{(?i :grocery/best ?n)}})";

const BEST: &str = "(select (item:milk :grocery/best ?n))";

/// Three rules conclude one price, two of them the same price from facts of
/// their own.
const DERIVED_TWICE: &str = "
(concept :grocery/tag :the demo.grocery/tag :as natural)
(concept :grocery/quote :the demo.grocery/quote :as natural)
(concept :grocery/list :the demo.grocery/list :as natural)
(concept :grocery/open :the demo.grocery/open :as boolean)
(concept :grocery/checked :the demo.grocery/checked :as boolean)
(concept :grocery/price :the demo.grocery/price :as natural)
(deduce {:when #{(?i :grocery/tag ?n) (?i :grocery/open _)} :assert #{(?i :grocery/price ?n)}})
(deduce {:when #{(?i :grocery/list ?n) (?i :grocery/checked _)} :assert #{(?i :grocery/price ?n)}})
(deduce {:when #{(?i :grocery/quote ?n) (?i :grocery/open _)} :assert #{(?i :grocery/price ?n)}})";

/// [`DERIVED_TWICE`], and a rule that puts the price on a cycle of rules and
/// derives nothing, as nothing is like another.
const DERIVED_TWICE_ON_A_CYCLE: &str = "
(concept :grocery/like :the demo.grocery/like :as entity)
(concept :grocery/tag :the demo.grocery/tag :as natural)
(concept :grocery/quote :the demo.grocery/quote :as natural)
(concept :grocery/list :the demo.grocery/list :as natural)
(concept :grocery/open :the demo.grocery/open :as boolean)
(concept :grocery/checked :the demo.grocery/checked :as boolean)
(concept :grocery/price :the demo.grocery/price :as natural)
(deduce {:when #{(?i :grocery/tag ?n) (?i :grocery/open _)} :assert #{(?i :grocery/price ?n)}})
(deduce {:when #{(?i :grocery/list ?n) (?i :grocery/checked _)} :assert #{(?i :grocery/price ?n)}})
(deduce {:when #{(?i :grocery/quote ?n) (?i :grocery/open _)} :assert #{(?i :grocery/price ?n)}})
(deduce {:when #{(?i :grocery/like ?x) (?x :grocery/price ?n)} :assert #{(?i :grocery/price ?n)}})";

const PRICE: &str = "(select (item:milk :grocery/price ?n))";

/// The greatest offer of the shops an item is in, which one rule finds by
/// each of them, or the quote of an item in any.
const OFFERED: &str = "
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :grocery/offer :the demo.grocery/offer :as natural)
(concept :grocery/offered :the demo.grocery/offered :as natural)
(concept :grocery/quote :the demo.grocery/quote :as natural)
(concept :grocery/price :the demo.grocery/price :as natural)
(deduce {:when #{(?i :grocery/shop* ?s) (?s :grocery/offer ?n)} :assert #{(?i :grocery/offered* ?n)}})
(deduce {:when #{(?i :grocery/offered* ?n-each) (?n = (max ?n-each))} :assert #{(?i :grocery/price ?n)}})
(deduce {:when #{(?i :grocery/quote ?n) (?i :grocery/shop* _)} :assert #{(?i :grocery/price ?n)}})";

/// A definition, a select, and writes made one after another, each with what
/// the select answers once it is made.
type Program = (
    &'static str,
    &'static str,
    Vec<(&'static str, &'static str)>,
);

/// Writes after which one price is derived twice, by a newer fact beside it
/// and from a newer fact than another price's: `1` from the tag, older than
/// the quote, beside `:grocery/open`, and from the list, newer than it. The
/// fact beside each is the last written, so the facts the prices come from
/// decide, and the price has both behind it. A fact behind the other price is
/// not behind this one: a newer quote is read.
fn derived_twice() -> Vec<(&'static str, &'static str)> {
    vec![
        ("(assert (item:milk :grocery/open false))", ""),
        ("(assert (item:milk :grocery/tag 1))", "1"),
        ("(assert (item:milk :grocery/quote 2))", "2"),
        ("(assert (item:milk :grocery/list 1))", "2"),
        ("(assert (item:milk :grocery/checked true))", "1"),
        ("(assert (item:milk :grocery/open true))", "1"),
        ("(assert (item:milk :grocery/quote 3))", "3"),
        ("(assert (item:milk :grocery/open false))", "3"),
    ]
}

fn programs() -> Vec<Program> {
    vec![
        (DERIVED_TWICE, PRICE, derived_twice()),
        (DERIVED_TWICE_ON_A_CYCLE, PRICE, derived_twice()),
        // One rule by two shops: the offer is as new as the newest of its
        // facts, and comes from the newest offer that says it.
        (
            OFFERED,
            PRICE,
            vec![
                ("(assert (shop:a :grocery/offer 1))", ""),
                ("(assert (item:milk :grocery/quote 2))", ""),
                ("(assert (shop:b :grocery/offer 1))", ""),
                ("(assert (item:milk :grocery/shop* shop:b))", "1"),
                ("(assert (item:milk :grocery/shop* shop:a))", "1"),
                ("(assert (item:milk :grocery/quote 3))", "3"),
            ],
        ),
        (
            COUNT,
            TOTAL,
            vec![
                ("(assert (shop:x :grocery/total 7))", "7"),
                ("(assert (item:d :grocery/shop shop:x))", "4"),
                ("(assert (item:e :grocery/shop shop:x))", "5"),
                ("(assert (shop:x :grocery/total 9))", "9"),
                ("(assert (item:f :grocery/shop shop:y))", "9"),
            ],
        ),
        // A further tag of a counted item counts nothing more, and the count is
        // as new as it, whether it is read before the other tag or after.
        (
            TAGGED,
            TOTAL,
            vec![
                ("(assert (shop:x :grocery/total 7))", "7"),
                (r#"(assert (item:a :grocery/tag* "z"))"#, "2"),
                ("(assert (shop:x :grocery/total 8))", "8"),
                (r#"(assert (item:b :grocery/tag* "a"))"#, "2"),
            ],
        ),
        (
            NEXT,
            LABEL,
            vec![
                (r#"(assert (shop:x :grocery/label "stored"))"#, "stored"),
                ("(assert (shop:x :grocery/next item:eggs))", "Eggs"),
                (r#"(assert (shop:x :grocery/label "again"))"#, "again"),
                (r#"(assert (item:eggs :grocery/name "Brown"))"#, "Brown"),
            ],
        ),
        (
            NEXT,
            HEADLINE,
            vec![
                (r#"(assert (shop:x :grocery/headline "stored"))"#, "stored"),
                ("(assert (shop:x :grocery/next item:eggs))", "Eggs"),
            ],
        ),
        (
            INHERITED,
            AISLE,
            vec![
                (r#"(assert (item:milk :grocery/aisle "stored"))"#, "stored"),
                ("(assert (item:milk :grocery/in shelf:2))", "bakery"),
                (r#"(assert (item:milk :grocery/aisle "again"))"#, "again"),
                (r#"(assert (shelf:2 :grocery/aisle "bread"))"#, "bread"),
            ],
        ),
        (
            CONTESTED,
            MILK,
            vec![
                (r#"(assert (item:milk :grocery/name "Whole"))"#, "Whole"),
                ("(assert (item:milk :grocery/bought true))", "Moo"),
                (r#"(assert (item:milk :grocery/name "Skimmed"))"#, "Skimmed"),
            ],
        ),
        // The greatest is as new as the bid it is, not as every bid it beat.
        (
            BIDS,
            BEST,
            vec![
                ("(assert (item:milk :grocery/best 8))", "8"),
                ("(assert (item:milk :grocery/bid* 7))", "8"),
                ("(assert (item:milk :grocery/bid* 10))", "10"),
            ],
        ),
    ]
}

/// `rows` is the one row, and its value is `value`, or there is none where
/// `value` says nothing.
fn holds(rows: &[String], value: &str) -> bool {
    if value.is_empty() {
        return rows.is_empty();
    }
    let said = rows.first().and_then(|row| row.strip_suffix(')'));
    let said = said.and_then(|row| row.rsplit(' ').next());
    rows.len() == 1 && said.is_some_and(|said| said.trim_matches('"') == value)
}

/// Each program answers as it says after every write, by a select and by the
/// same select kept standing. `open` gives a fresh notebook.
macro_rules! follow {
    ($programs:expr, $open:expr) => {
        for (definition, select, writes) in $programs {
            let mut notebook = $open;
            notebook.submit(definition).await?;
            let env = notebook.operator.clone();
            let mut standing =
                Live::new(notebook.branch.clone()).standing(notebook.select(select)?)?;
            let mut kept = Vec::new();
            for (write, value) in writes {
                notebook.submit(write).await?;
                let rows = notebook.submit(select).await?.0;
                assert!(
                    holds(&rows, value),
                    "{select} after {write}: {rows:?}, not {value}"
                );
                if let Some(answers) = standing.poll(&env).await? {
                    kept = answers.iter().map(ToString::to_string).collect();
                }
                assert_eq!(kept, rows, "{select} kept standing after {write}");
            }
        }
    };
}

#[dialog_common::test]
async fn it_stands_as_the_newest_fact_behind_it() -> Result<()> {
    follow!(programs(), Notebook::open().await?);
    Ok(())
}

/// A fact of the session stands newer than anything committed, so a value a
/// rule derives from one does too: a stored value, though written later, is
/// not read until the session's fact is gone.
#[dialog_common::test]
async fn it_stands_as_a_fact_of_the_session_it_read() -> Result<()> {
    let label = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/picked :the demo.grocery/picked :as boolean)
(concept :grocery/label :the demo.grocery/label :as text)
(assert (item:milk :grocery/name "Milk"))
(deduce {:when #{(?i :grocery/name ?n) (?i :grocery/picked _ :in _)} :assert #{(?i :grocery/label ?n)}})"#;
    let picked = "(item:milk :grocery/picked true :in :session)";
    let (assert, retract) = (format!("(assert {picked})"), format!("(retract {picked})"));
    let mut notebook = Notebook::open().await?;
    for (write, value) in [
        (label, None),
        (
            r#"(assert (item:milk :grocery/label "stored"))"#,
            Some("stored"),
        ),
        (assert.as_str(), Some("Milk")),
        (
            r#"(assert (item:milk :grocery/label "later"))"#,
            Some("Milk"),
        ),
        (retract.as_str(), Some("later")),
    ] {
        notebook.submit(write).await?;
        let rows = notebook.submit(MILK).await?.0;
        let right = value.map_or(rows.is_empty(), |value| holds(&rows, value));
        assert!(right, "after {write}: {rows:?}, not {value:?}");
    }
    Ok(())
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_stands_as_the_newest_fact_behind_it` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stands_as_the_newest_fact_behind_it_on_the_filesystem() -> Result<()> {
    for program in programs() {
        let root = tempfile::tempdir()?;
        let (session, branch) = support::filesystem::branch(root.path()).await?;
        follow!([program], Notebook::on(session.clone(), branch.clone())?);
    }
    Ok(())
}

/// What is read once a source is taken back, today: the stored value, though
/// the derived one changed after it was written. A retraction leaves nothing
/// in what a read reads. With nothing stored the derived value is right.
#[dialog_common::test]
async fn it_does_not_see_a_retraction() -> Result<()> {
    const MISSING: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/bought :the demo.grocery/bought :as boolean)
(concept :grocery/missing :the demo.grocery/missing :as boolean)
(assert (item:milk :grocery/name "Milk"))
(assert (item:milk :grocery/bought true))
(deduce {:when #{(?i :grocery/name _) (unless (?i :grocery/bought _))} :assert #{(?i :grocery/missing true)}})"#;
    let programs: Vec<Program> = vec![
        (
            COUNT,
            TOTAL,
            vec![
                ("(assert (shop:x :grocery/total 7))", "7"),
                ("(retract (item:c :grocery/shop shop:x))", "7"),
                ("(retract (shop:x :grocery/total 7))", "2"),
            ],
        ),
        (
            BIDS,
            BEST,
            vec![
                ("(assert (item:milk :grocery/best 9))", "9"),
                ("(retract (item:milk :grocery/bid* 9))", "9"),
                ("(retract (item:milk :grocery/best 9))", "5"),
            ],
        ),
        (
            MISSING,
            "(select (item:milk :grocery/missing ?m))",
            vec![
                ("(assert (item:milk :grocery/missing false))", "false"),
                ("(retract (item:milk :grocery/bought true))", "false"),
                ("(retract (item:milk :grocery/missing false))", "true"),
            ],
        ),
    ];
    follow!(programs, Notebook::open().await?);
    Ok(())
}

async fn pull(into: &Notebook, from: &Branch) -> Result<()> {
    into.branch
        .set_upstream(from)
        .perform(&into.operator)
        .await?;
    into.branch
        .pull(Download::MinimalRanges)
        .perform(&into.operator)
        .await?;
    Ok(())
}

/// Two replicas that hold the same read the same: a total one stored gives
/// way to the count of what the other added later.
#[dialog_common::test]
async fn it_stands_as_the_newest_fact_another_replica_wrote() -> Result<()> {
    let (mut alice, mut bob) = Notebook::open_two().await?;
    alice.submit(COUNT).await?;
    bob.submit(COUNT).await?;
    alice.submit("(assert (shop:x :grocery/total 7))").await?;
    pull(&bob, &alice.branch).await?;
    bob.submit("(assert (item:d :grocery/shop shop:x))").await?;
    pull(&alice, &bob.branch).await?;
    for notebook in [&mut alice, &mut bob] {
        let rows = notebook.submit(TOTAL).await?.0;
        assert!(holds(&rows, "4"), "{rows:?}");
    }
    Ok(())
}
