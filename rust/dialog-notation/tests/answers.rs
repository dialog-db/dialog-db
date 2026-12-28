//! What a select of the agreed spelling answers: the facts an author
//! could write back (A5, `design/notation-integration.md`, "How a
//! select's answer is printed").
//!
//! A fact of several relations is answered with each relation and the
//! value that relation matched: the relation itself, never one whose name
//! ends alike, and a pattern, `_` or a list said as the value it matched.
//! An optional relation the match finds absent is said of nothing. Every
//! answer, written back into a branch holding the same claims, answers
//! the same.

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Claims whose relations end alike in several domains, a record with a
/// member of the same name, a list and an optional member.
const CLAIMS: &str = r#"(concept :t/name :the xyz.t/name :as text)
    (concept :u/name :the xyz.u/name :as text)
    (concept :v/name :the abc.v/name :as text)
    (concept :w/name :the xyz.t.inner/name :as text)
    (concept :t/rec :the xyz.t/rec :as {:name text :a integer :c (option text)})
    (concept :t/num :the xyz.t/num :as integer)
    (concept :t/tags :the xyz.t/tags :as any)"#;

/// What the notebooks the tests read hold.
const HELD: [&str; 8] = [
    r#"(assert (x:1 :t/name "T"))"#,
    r#"(assert (x:1 :u/name "U"))"#,
    r#"(assert (x:1 :v/name "V"))"#,
    r#"(assert (x:1 :w/name "I"))"#,
    r#"(assert (x:1 :t/rec {:name "R" :a 1}))"#,
    r#"(assert (x:1 :t/num 7))"#,
    r#"(assert (x:1 :t/tags ["a" "b" "c"]))"#,
    r#"(assert (x:2 :t/rec {:name "S" :a 2 :c "c"}))"#,
];

/// A notebook holding [`CLAIMS`] and `writes`.
async fn holding(writes: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for write in writes {
        notebook.submit(write).await?;
    }
    Ok(notebook)
}

/// Every order of `items`.
fn orders<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut all = Vec::new();
    for at in 0..items.len() {
        let mut rest = items.to_vec();
        let first = rest.remove(at);
        for mut order in orders(&rest) {
            order.insert(0, first.clone());
            all.push(order);
        }
    }
    all
}

/// Three relations whose names end alike, in two domains and a domain
/// under one of them, asked in every order: each is answered with its
/// own value, in the order the select writes them.
#[dialog_common::test]
async fn each_of_three_relations_named_alike_is_answered_with_its_own_value() -> Result<()> {
    let mut notebook = holding(&HELD).await?;
    for set in [
        [
            (":t/name", "?a", "\"T\""),
            (":u/name", "?b", "\"U\""),
            (":v/name", "?c", "\"V\""),
        ],
        [
            (":t/name", "?a", "\"T\""),
            (":w/name", "?b", "\"I\""),
            (":u/name", "?c", "\"U\""),
        ],
    ] {
        for order in orders(&set) {
            let asked: Vec<String> = order
                .iter()
                .map(|(relation, variable, _)| format!("{relation} {variable}"))
                .collect();
            let answered: Vec<String> = order
                .iter()
                .map(|(relation, _, value)| format!("{relation} {value}"))
                .collect();
            let select = format!("(select (?x {}))", asked.join(" "));
            let (rows, _) = notebook.submit(&select).await?;
            assert_eq!(
                rows,
                vec![format!("(x:1 {})", answered.join(" "))],
                "{select}"
            );
        }
    }
    // A record's member named as a relation is the record's: the record
    // is said whole, the relation with its own value.
    let (rows, _) = notebook
        .submit("(select (x:1 :t/rec ?r :t/name ?n))")
        .await?;
    assert_eq!(rows, vec![r#"(x:1 :t/rec {:a 1 :name "R"} :t/name "T")"#]);
    Ok(())
}

/// A relation matched by a pattern is said as the value it matched: a
/// record pattern naming some members, open or with a member that may be
/// missing, `_`, and a list pattern; a relation written with a constant as
/// that constant. A relation read where it may be missing, `(option ?n)`,
/// that the match finds absent is said of nothing: no relation is printed
/// for it.
#[dialog_common::test]
async fn a_pattern_among_several_relations_is_said_as_the_value_it_matched() -> Result<()> {
    let mut notebook = holding(&HELD).await?;
    for (select, expected) in [
        (
            "(select (?x :t/name ?n :t/rec {:a 1}))",
            vec![r#"(x:1 :t/name "T" :t/rec {:a 1 :name "R"})"#],
        ),
        (
            "(select (?x :t/name ?n :t/rec {:a ?a ... ?more}))",
            vec![r#"(x:1 :t/name "T" :t/rec {:a 1 :name "R"})"#],
        ),
        (
            "(select (?x :t/name _ :t/num _))",
            vec![r#"(x:1 :t/name "T" :t/num 7)"#],
        ),
        (
            "(select (?x :t/num 7 :t/tags [_ ...]))",
            vec![r#"(x:1 :t/num 7 :t/tags ["a" "b" "c"])"#],
        ),
        (
            "(select (?x :t/num ?n :t/tags [\"a\" ?second ... ?rest]))",
            vec![r#"(x:1 :t/num 7 :t/tags ["a" "b" "c"])"#],
        ),
        // Items written after the run are the last of the list.
        (
            "(select (?x :t/num 7 :t/tags [\"a\" ... ?between \"c\"]))",
            vec![r#"(x:1 :t/num 7 :t/tags ["a" "b" "c"])"#],
        ),
        ("(select (?x :t/num 7 :t/tags [... _ \"a\"]))", vec![]),
        (
            "(select (?x :t/rec {:name ?n :c (option ?c)} :t/rec _))",
            vec![
                r#"(x:1 :t/rec {:a 1 :name "R"} :t/rec {:a 1 :name "R"})"#,
                r#"(x:2 :t/rec {:a 2 :c "c" :name "S"} :t/rec {:a 2 :c "c" :name "S"})"#,
            ],
        ),
        (
            "(select (?x :t/rec ?r :t/name (option ?n)))",
            vec![
                r#"(x:1 :t/rec {:a 1 :name "R"} :t/name "T")"#,
                r#"(x:2 :t/rec {:a 2 :c "c" :name "S"})"#,
            ],
        ),
    ] {
        let (rows, _) = notebook.submit(select).await?;
        assert_eq!(rows, expected, "{select}");
    }
    Ok(())
}

/// A pattern after `...` in a list is a pattern each item the run
/// takes matches: a list one item of which does not match is not
/// read, and a rule that names a variable in it concludes the list of
/// what the variable took of each item.
#[dialog_common::test]
async fn a_pattern_for_each_item_of_a_list_reads_every_item() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :t/lines :the xyz.t/lines :as any)
               (concept :t/skus :the xyz.t/skus :as any)
               (assert (x:1 :t/lines [{:sku "nut" :n 4} {:sku "bolt" :n 2}]))
               (assert (x:2 :t/lines [{:sku "nut" :n 4} "a note"]))
               (rule (deduce (?x :t/skus [... ?skus])) (?x :t/lines [... {:sku ?skus}]))"#,
        )
        .await?;
    for (select, expected) in [
        (
            "(select (?x :t/lines [... {:sku ?skus :n ?ns}]))",
            vec![r#"(x:1 :t/lines [{:n 4 :sku "nut"} {:n 2 :sku "bolt"}])"#],
        ),
        // Read beside another relation the value is said as it was
        // read, so a pattern that names no variable can stand for each.
        (
            r#"(select (?x :t/skus _ :t/lines [{:sku "nut"} ... {:n 2}]))"#,
            vec![r#"(x:1 :t/skus ["nut" "bolt"] :t/lines [{:n 4 :sku "nut"} {:n 2 :sku "bolt"}])"#],
        ),
        // A pattern that names no variable stands for each item, and
        // one item it does not match leaves the list unread.
        (
            r#"(select (?x :t/lines [?first ... "a note"]))"#,
            vec![r#"(x:2 :t/lines [{:n 4 :sku "nut"} "a note"])"#],
        ),
        ("(select (?x :t/lines [... {:sku ?s :n 4}]))", vec![]),
        (
            "(select (?x :t/skus ?skus))",
            vec![r#"(x:1 :t/skus ["nut" "bolt"])"#],
        ),
    ] {
        let (rows, _) = notebook
            .submit(select)
            .await
            .map_err(|error| anyhow::anyhow!("{select}: {error}"))?;
        assert_eq!(rows, expected, "{select}");
    }
    Ok(())
}

/// Every answer the review's probe documents print, and the ones above,
/// written back into a notebook holding only the claims, answers the
/// same rows: what is printed is a fact an author can write.
#[dialog_common::test]
async fn every_answer_written_back_answers_the_same() -> Result<()> {
    let mut notebook = holding(&HELD).await?;
    for select in [
        "(select (?x :t/name ?a :u/name ?b))",
        "(select (?x :u/name ?b :t/name ?a))",
        "(select (?x :t/name ?a :u/name ?b :v/name ?c))",
        "(select (?x :t/name ?a :t/rec {:a 1 ...}))",
        "(select (?x :t/name ?a :t/num _))",
        "(select (?x :t/num 7 :t/tags [_ ...]))",
        "(select (?x :t/rec ?r :t/name ?n))",
        "(select (?x :t/rec {:name ?n :c (option ?c)} :t/num _))",
        "(select (?x :t/rec ?r :t/name (option ?n)))",
    ] {
        let (answered, _) = notebook.submit(select).await?;
        assert!(!answered.is_empty(), "{select}: answers");
        let mut copy = holding(&[]).await?;
        for row in &answered {
            let (_, said) = copy.submit(&format!("(assert {row})")).await?;
            assert!(said.is_empty(), "{select}: {row} writes back: {said:?}");
        }
        let (again, _) = copy.submit(select).await?;
        assert_eq!(
            again, answered,
            "{select}: written back, it answers the same"
        );
    }
    Ok(())
}
