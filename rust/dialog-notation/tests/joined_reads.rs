//! Reads joined through one value (#1074): what the check accepts runs.
//!
//! - One value read through claims of two types no value is of, by one
//!   variable or by two a `=` ties, is refused at the check, by a variant
//!   of its own, with nothing kept. Dialog-DB's inference refused it
//!   before, named by a variable of its own (`c0`) and the bits of its
//!   types.
//! - A select whose first read takes a record apart, beside any other
//!   premise, reports the record that read holds. It was refused before:
//!   the report built the record again from the pattern, whose entries
//!   not named nothing binds.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};
use dialog_query::{DeductiveRuleDescriptor, Value};
use serde_json::json;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A relation of each type word, `any` among them.
const CLAIMS: &str = r#"
(concept :a/any :the xyz.a/any :as any)
(concept :a/n :the xyz.a/n :as natural)
(concept :a/i :the xyz.a/i :as integer)
(concept :a/f :the xyz.a/f :as float)
(concept :a/t :the xyz.a/t :as text)
(concept :a/b :the xyz.a/b :as boolean)
(concept :a/e :the xyz.a/e :as entity)
(concept :a/s :the xyz.a/s :as symbol)
(concept :a/y :the xyz.a/y :as bytes)
(concept :a/n8 :the xyz.a/n8 :as natural8)
(concept :a/n64 :the xyz.a/n64 :as natural64)
(concept :c/w :the xyz.c/w :as {:v any})
(concept :a/i8 :the xyz.a/i8 :as integer8)
(concept :a/f2 :the xyz.a/f2 :as float)
(concept :a/n16 :the xyz.a/n16 :as natural16)
(concept :a/rec :the xyz.a/rec :as {:k natural :w text})
(concept :a/opt :the xyz.a/opt :as {:k natural :c (option natural)})
(concept :a/k :the xyz.a/k :as keyword)"#;

/// The relations of [`CLAIMS`], each with what its type reads: a base
/// type its own kind of value, a sized number every number, `any`
/// everything.
const READS: [(&str, &[&str]); 14] = [
    (
        ":a/any",
        &[
            "natural", "integer", "float", "text", "boolean", "entity", "symbol", "bytes",
        ],
    ),
    (":a/n", &["natural"]),
    (":a/i", &["integer"]),
    (":a/f", &["float"]),
    (":a/t", &["text"]),
    (":a/b", &["boolean"]),
    (":a/e", &["entity"]),
    (":a/s", &["symbol"]),
    (":a/y", &["bytes"]),
    (":a/n8", &["natural", "integer", "float"]),
    (":a/n64", &["natural", "integer", "float"]),
    (":a/i8", &["natural", "integer", "float"]),
    (":a/f2", &["float"]),
    (":a/n16", &["natural", "integer", "float"]),
];

/// The refusals of `document`, checked whole after [`CLAIMS`]. A refused
/// document keeps nothing.
fn refusals(document: &str) -> Result<Vec<Error>> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{CLAIMS}\n{document}"));
    let refused: Vec<Error> = checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    if !refused.is_empty() {
        assert_eq!(checked.steps().len(), 0, "a refused document keeps nothing");
    }
    Ok(refused)
}

/// A value read as two number types, by one variable, by two a `=` ties
/// in either order, in a fact of several relations, as a record's member
/// that may be missing, or wrapped in its type, is accepted at the check:
/// number types meet as the numbers both hold (#1078). What it answers is
/// pinned in `number_meet.rs`.
#[dialog_common::test]
fn it_accepts_one_value_read_as_two_number_types() -> Result<()> {
    for document in [
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/n ?x) (?q :a/i ?y) (?x = ?y))",
        "(query (deduce (my:row :my/row* {:q ?q :y ?y})) (?q :a/i ?y) (?p :a/n ?x) (?y = ?x))",
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/n ?x) (?q :a/i ?x))",
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/i ?x) (?q :a/f ?x))",
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/n ?x) (?q :a/f ?x))",
        "(rule (deduce (?p :c/w {:v ?x})) (?p :a/n ?x) (?q :a/i ?y) (?x = ?y))",
        "(query (deduce (my:row :my/row* {:p ?p :x ?x :y ?y})) (?p :a/n ?x :a/t ?y) (?q :a/i ?x))",
        "(query (deduce (my:row :my/row* {:p ?p :y ?y :x ?x})) (?p :a/t ?y :a/n ?x) (?q :a/i ?z) (?x = ?z))",
        "(query (deduce (my:row :my/row* {:p ?p :k ?k :c ?c})) (?p :a/opt {:k ?k :c (option ?c)}) (?q :a/i ?c))",
        "(query (deduce (my:row :my/row* {:p ?p :k ?k :c ?c})) (?p :a/opt {:k ?k :c (option ?c)}) (?q :a/i ?y) (?c = ?y))",
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/any (natural ?x)) (?q :a/i ?x))",
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/n ?x) (?q :a/any (integer ?x)))",
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/n8 ?x) (?q :a/n ?x) (?r :a/i ?x))",
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/n ?x :a/i ?x) (?q :a/t ?t))",
    ] {
        let refused = refusals(document)?;
        assert!(refused.is_empty(), "{document}: {refused:?}");
    }
    Ok(())
}

/// A value read three times is refused at the read that contradicts, and
/// the refusal names a read it contradicts: a text read beside a
/// `natural8` and a natural read contradicts both, and the one named does not
/// go by what the subjects are called (#1585).
#[dialog_common::test]
fn it_names_the_read_a_third_read_contradicts() -> Result<()> {
    let refused = refusals(
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/n8 ?x) (?q :a/n ?x) (?r :a/t ?x))",
    )?;
    assert!(
        matches!(
            refused.as_slice(),
            [Error::Refused(why)]
                if why.contains("(?r :a/t ?x) reads ?x as text, and (?q :a/n ?x) reads it as natural:")
                    && why.contains("no value is both")
        ),
        "{refused:?}"
    );
    Ok(())
}

/// A value read as two types of which no value is both, and not both
/// numbers, is refused at the check as reading nothing.
#[dialog_common::test]
fn it_refuses_one_value_read_as_two_types_no_value_is_at_the_check() -> Result<()> {
    for document in [
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/n ?x) (?q :a/t ?x))",
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/t ?x) (?q :a/b ?y) (?x = ?y))",
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/f2 ?x) (?q :a/s ?x))",
        // A value wrapped in its type, a keyword, which is the entity it
        // names, and a fact's subject, which is an entity.
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/any (text ?x)) (?q :a/n ?x))",
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/k ?x) (?q :a/t ?x))",
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/n ?x) (?x :a/t ?t))",
    ] {
        let refused = refusals(document)?;
        assert!(
            matches!(refused.as_slice(), [Error::Refused(why)] if why.contains("no value is both")),
            "{document}: {refused:?}"
        );
    }
    Ok(())
}

/// Two reads of one value in one fact of several relations are each named as a
/// fact of their own: a query's premises, as a rule's, are one relation each by
/// the time they are checked.
#[dialog_common::test]
fn it_names_two_reads_of_one_fact_as_two() -> Result<()> {
    let refused = refusals(
        "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/n ?x :a/t ?x) (?q :a/b ?b))",
    )?;
    assert!(
        matches!(
            refused.as_slice(),
            [Error::Refused(why)] if why.contains("(?p :a/t ?x) reads ?x as text, and (?p :a/n ?x) reads it as natural")
        ),
        "{refused:?}"
    );
    Ok(())
}

/// What some value is of both reads is accepted and answers: a keyword
/// read beside an entity, a record's member that may be missing beside
/// its own type, a value wrapped in a type beside a sized number, and a
/// fact whose whole value may be missing beside a sized number. Beside a
/// read of another number type it is refused (#1078).
#[dialog_common::test]
async fn it_answers_reads_some_value_is_of_both() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(assert (z:1 :a/opt {:k 1 :c 2}))\n(assert (z:2 :a/n 2))\n\
             (assert (z:3 :a/k :z/one))\n(assert (z:4 :a/e :z/one))\n\
             (assert (z:5 :a/n8 2))\n(assert (z:6 :a/any 2))\n\
             (assert (z:7 :a/n 3))\n(assert (z:7 :a/i 3))\n(assert (z:7 :a/n64 3))",
        )
        .await?;
    for (document, expected) in [
        (
            "(query (deduce (my:row :my/row* {:p ?p :k ?k :c ?c})) (?p :a/opt {:k ?k :c (option ?c)}) (?q :a/n ?c))",
            "z:1",
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/k ?x) (?q :a/e ?x))",
            "z:3",
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/any (natural ?x)) (?q :a/n8 ?x))",
            "z:6",
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :x ?x :y ?y})) (?p :a/n ?x :a/n64 (option ?y)) (?x = ?y))",
            "z:7",
        ),
    ] {
        let refused = refusals(document)?;
        assert!(refused.is_empty(), "{document}: {refused:?}");
        let (rows, _) = notebook.submit(document).await?;
        assert!(
            rows.iter().any(|row| row.to_string().contains(expected)),
            "{document}: {rows:?}"
        );
    }
    // A fact whose value may be missing, read as another number type than
    // the value it is tied to, is refused: Dialog-DB would read it through
    // the natural's type (#1078).
    let document = "(query (deduce (my:row :my/row* {:p ?p :x ?x :y ?y})) (?p :a/n ?x :a/i (option ?y)) (?x = ?y))";
    let refused = refusals(document)?;
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(why)] if why.contains("may be missing")),
        "{document}: {refused:?}"
    );
    Ok(())
}

/// A document whose join the check refuses is refused whole: the fact
/// it writes beside the join is not written.
#[dialog_common::test]
async fn it_keeps_nothing_of_a_document_whose_join_it_refuses() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let submitted = notebook
        .submit("(assert (x:9 :a/n 9))\n(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :a/n ?x) (?q :a/t ?y) (?x = ?y))")
        .await;
    assert!(
        matches!(
            submitted
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Refused(_)))
        ),
        "{submitted:?}"
    );
    let (rows, _) = notebook.submit("(x:9 :a/n ?v)").await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}

/// Every pair of types read through one value, by one variable and by
/// two a `=` ties, is refused at the check as `Refused` exactly where no
/// value is of both, two number types meeting at the numbers both hold
/// (#1078); every other pair is accepted and its select answers.
#[dialog_common::test]
async fn it_answers_or_refuses_at_the_check_every_pair_read_through_one_value() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let numbers = ["natural", "integer", "float"];
    let mut wrong = Vec::new();
    for (at, (a, reads_a)) in READS.iter().enumerate() {
        for (b, reads_b) in READS.iter().skip(at + 1) {
            let both_numbers = [reads_a, reads_b]
                .iter()
                .all(|reads| reads.iter().all(|kind| numbers.contains(kind)));
            let disjoint = !both_numbers && !reads_a.iter().any(|kind| reads_b.contains(kind));
            for document in [
                format!("(query (deduce (my:row :my/row* [?p ?x])) (?p {a} ?x) (?q {b} ?x))"),
                format!(
                    "(query (deduce (my:row :my/row* [?p ?x])) (?p {a} ?x) (?q {b} ?y) (?x = ?y))"
                ),
            ] {
                let refused = refusals(&document)?;
                let fits = match (disjoint, refused.as_slice()) {
                    (true, [Error::Refused(why)]) => why.contains("no value is both"),
                    (false, []) => notebook.submit(&document).await.is_ok(),
                    _ => false,
                };
                if !fits {
                    wrong.push(format!("{document}: disjoint {disjoint}, {refused:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A notebook holding [`CLAIMS`], the concepts `:c/u` (its member read
/// from `any`) and `:c/d` (from `float`), and facts written as a peer's
/// arrive, through the engine's own spelling.
async fn records() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(CLAIMS).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let facts = [
        ("xyz.a/any", "x:1", Value::String("a".into())),
        ("xyz.a/any", "x:2", Value::Float(0.1)),
        ("xyz.a/any", "x:3", Value::String("0.1".into())),
        ("xyz.a/any", "x:4", Value::Float(0.5)),
        ("xyz.a/f2", "y:1", Value::Float(0.1)),
        ("xyz.a/f2", "y:2", Value::Float(0.5)),
    ];
    let mut statements = Vec::new();
    for (the, of, is) in facts {
        statements.push(dialog_query::AttributeStatement {
            the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
                the.to_string(),
            )?),
            of: of.parse::<dialog_query::Entity>()?,
            is,
            cardinality: Some(dialog_query::Cardinality::One),
        });
    }
    notebook
        .branch
        .transact(|mut transaction| {
            let statements = statements.clone();
            async move {
                for statement in statements {
                    transaction = transaction.assert(statement);
                }
                Ok::<_, dialog_repository::CommitError>(transaction)
            }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    // Two subjects whose records share `:k` and differ in `:w`.
    let (_, said) = notebook
        .submit("(assert (z:1 :a/rec {:k 1 :w \"one\"}))\n(assert (z:2 :a/rec {:k 1 :w \"two\"}))")
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    for concept in [
        "(concept :c/u :the demo.c/u :as {:v any}) (rule (deduce (?p :c/u {:v ?r})) (?p :a/any ?r))",
        "(concept :c/d :the demo.c/d :as {:v float}) (rule (deduce (?p :c/d {:v ?r})) (?p :a/f2 ?r))",
    ] {
        let (_, said) = notebook.submit(concept).await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    }
    Ok(notebook)
}

/// A select whose first read takes a record apart reports, beside any
/// other premise, the record that read holds, as the read alone does:
/// joined with a `float` read, with an `any` read, with a read it
/// shares nothing with, by a pattern holding a constant or a blank, and
/// with a second read of the same pattern, whose records share the
/// joined value and differ otherwise. The members its pattern does not
/// name are in the record as stored.
#[dialog_common::test]
async fn it_reports_the_record_its_first_read_takes_apart_beside_other_premises() -> Result<()> {
    let mut notebook = records().await?;
    let mut wrong = Vec::new();
    let x = |subjects: &[&str]| -> Vec<String> {
        let values = [
            ("x:1", "\"a\""),
            ("x:2", "0.1"),
            ("x:3", "\"0.1\""),
            ("x:4", "0.5"),
        ];
        subjects
            .iter()
            .map(|subject| {
                let (_, value) = values
                    .iter()
                    .find(|(at, _)| at == subject)
                    .expect("a subject of the facts");
                format!("{{:p {subject} :v {value}}}")
            })
            .collect()
    };
    for (read, expected) in [
        (
            "(query (deduce (my:row :my/row* {:p ?p :v ?v})) (?p :c/u {:v ?v}) (?q :a/f2 ?v))",
            x(&["x:2", "x:4"]),
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :v ?v})) (?p :c/u {:v ?v}) (?p :a/any ?v))",
            x(&["x:1", "x:2", "x:3", "x:4"]),
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :c/u {:v 0.1}) (?q :a/f2 ?w))",
            vec!["{:p x:2}".to_string()],
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :c/u {:v _}) (?p :a/any 0.5))",
            vec!["{:p x:4}".to_string()],
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :v ?v})) (?p :c/u {:v ?v}) (?q :c/u {:v ?v}))",
            x(&["x:1", "x:2", "x:3", "x:4"]),
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :v ?v})) (?p :c/d {:v ?v}) (?q :a/f2 ?v))",
            vec!["{:p y:1 :v 0.1}".to_string(), "{:p y:2 :v 0.5}".to_string()],
        ),
        // Each row is its own subject's record, the member the pattern
        // does not name included, though the joined value is another
        // subject's too.
        (
            "(query (deduce (my:row :my/row* {:p ?p :k ?k})) (?p :a/rec {:k ?k}) (?q :a/rec {:k ?k}))",
            vec!["{:k 1 :p z:1}".to_string(), "{:k 1 :p z:2}".to_string()],
        ),
        // The other order, which answered before.
        (
            "(query (deduce (my:row :my/row* {:q ?q :v ?v})) (?q :a/f2 ?v) (?p :c/u {:v ?v}))",
            vec!["{:q y:1 :v 0.1}".to_string(), "{:q y:2 :v 0.5}".to_string()],
        ),
    ] {
        match notebook.submit(read).await {
            Ok((rows, _)) if rows == expected => {}
            other => wrong.push(format!(
                "{read}: expected {expected:?}, {:?}",
                other
                    .map(|(rows, _)| rows)
                    .map_err(|error| format!("{error:#}"))
            )),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A rule that ties a variable to a number that a read of it, or the relation
/// it is concluded into, does not hold is refused at the check. The first two
/// were taken and concluded `1`, of what holds `1.5` and of what holds `1`
/// (#1758).
#[dialog_common::test]
fn it_refuses_a_number_written_out_that_a_read_does_not_hold() -> Result<()> {
    for document in [
        "(deduce {:when #{(?p :a/any ?x) (?x = 1.5)} :assert #{(?p :a/i ?x)}})",
        "(deduce {:when #{(?p :a/any ?x) (?x = 1.5) (unless (?p :a/t _))} :assert #{(?p :a/i ?x)}})",
        "(deduce {:when #{(?p :a/i8 ?x) (?x = 1.5)} :assert #{(?p :a/i ?x)}})",
    ] {
        let refused = refusals(document)?;
        assert!(
            matches!(
                refused.as_slice(),
                [Error::Refused(why)] if why.contains("hold of nothing") || why.contains("holds of nothing")
            ),
            "{document}: {refused:?}"
        );
    }
    // Where its `unless` cannot hold the number either, that is said first
    // (#1849): what the rule concludes is asked once its premises stand.
    let refused = refusals(
        "(deduce {:when #{(?p :a/any ?x) (?x = 1.5) (unless (?p :a/i8 ?x))} :assert #{(?p :a/i ?x)}})",
    )?;
    assert!(
        matches!(
            refused.as_slice(),
            [Error::Refused(why)] if why.contains("`1.5` is no integer8")
        ),
        "{refused:?}"
    );
    for document in [
        "(deduce {:when #{(?p :a/t ?t) (?x = 1.5)} :assert #{(?p :a/n ?x)}})",
        "(deduce {:when #{(?p :a/t ?t) (?x = -1)} :assert #{(?p :a/n ?x)}})",
    ] {
        let refused = refusals(document)?;
        assert!(
            matches!(
                refused.as_slice(),
                [Error::Refused(why)] if why.contains("is no natural")
            ),
            "{document}: {refused:?}"
        );
    }
    for document in [
        "(deduce {:when #{(?p :a/any ?x) (?x = 1)} :assert #{(?p :a/i ?x)}})",
        "(deduce {:when #{(?p :a/t ?t) (?x = 1)} :assert #{(?p :a/n ?x)}})",
        "(deduce {:when #{(?p :a/t ?t) (?x = 1.5)} :assert #{(?p :a/f ?x)}})",
    ] {
        let refused = refusals(document)?;
        assert!(refused.is_empty(), "{document}: {refused:?}");
    }
    Ok(())
}

/// Every pair of types compared is refused at the check as `Unordered`
/// exactly where no value of one is before or after a value of the other,
/// in a select and in a rule, where it has to hold and under `unless`; every
/// other pair is accepted and answers. `any` may be anything, so only beside a
/// boolean, which is before and after nothing, is it refused.
#[dialog_common::test]
async fn it_answers_or_refuses_at_the_check_every_pair_compared() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let numbers = ["natural", "integer", "float"];
    let words = ["<", "<=", ">", ">="];
    let mut wrong = Vec::new();
    let mut nth = 0;
    for (a, reads_a) in READS {
        for (b, reads_b) in READS {
            let ordered = reads_a.iter().any(|one| {
                reads_b.iter().any(|other| {
                    *one != "boolean"
                        && (one == other || (numbers.contains(one) && numbers.contains(other)))
                })
            });
            nth += 1;
            let compared = format!("(?x {} ?y)", words[nth % words.len()]);
            let read = format!("(?p {a} ?x) (?q {b} ?y)");
            for document in [
                format!("(query (deduce (my:row :my/row* [?p ?q])) {read} {compared})"),
                format!("(query (deduce (my:row :my/row* [?p ?q])) {read} (unless {compared}))"),
                format!("(rule (deduce (?p :c/w* {{:v ?q}})) {read} {compared})"),
                format!("(rule (deduce (?p :c/w* {{:v ?q}})) {read} (unless {compared}))"),
            ] {
                let refused = refusals(&document)?;
                let fits = match (ordered, refused.as_slice()) {
                    (false, [Error::Unordered(form, ..)]) => *form == compared,
                    (true, []) => {
                        document.starts_with("(rule") || notebook.submit(&document).await.is_ok()
                    }
                    _ => false,
                };
                if !fits {
                    wrong.push(format!("{document}: ordered {ordered}, {refused:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// What a comparison is refused by is what each side is, however it came to
/// be: a value written out, one a formula or a count makes, one an `=` ties,
/// a fact's subject and a choice, which is a keyword and compares as one.
#[dialog_common::test]
fn it_says_what_each_side_of_a_comparison_is() -> Result<()> {
    const STATE: &str = "(concept :a/state :the xyz.a/state :as #[:open :done])";
    for (premises, one, other) in [
        (
            "(?p :a/i ?x) (?p :a/e ?y) (?x < ?y)",
            "?x is a number",
            "?y is an entity",
        ),
        (
            "(?p :a/t ?x) (?p :a/n ?y) (?x < ?y)",
            "?x is a text",
            "?y is a number",
        ),
        ("(?p :a/t ?x) (?x < 3)", "?x is a text", "3 is a number"),
        (
            "(?p :a/t ?x) (unless (?x < 3))",
            "?x is a text",
            "3 is a number",
        ),
        (
            "(?p :a/n ?x) (\"a\" > ?x)",
            "\"a\" is a text",
            "?x is a number",
        ),
        (
            "(?p :a/t ?x) (?y = 3) (?x < ?y)",
            "?x is a text",
            "3 is a number",
        ),
        (
            "(?p :a/t ?x) ({:of ?x} text-length ?y) (?x < ?y)",
            "?x is a text",
            "?y is a number",
        ),
        (
            "(?p :a/n ?x) (?p < ?x)",
            "?p is an entity",
            "?x is a number",
        ),
        (
            "(?p :a/state ?x) (?p :a/t ?y) (?x < ?y)",
            "?x is a keyword",
            "?y is a text",
        ),
        (
            "(?p :a/b ?x) (?q :a/b ?y) (?x < ?y)",
            "?x is a boolean",
            "?y is a boolean",
        ),
    ] {
        let document = format!("{STATE} (query (deduce (my:row :my/row* [?p])) {premises})");
        let refused = refusals(&document)?;
        assert!(
            matches!(refused.as_slice(), [Error::Unordered(_, left, right)]
                if left == one && right == other),
            "{document}: {refused:?}"
        );
    }
    for premises in [
        "(?p :a/state ?x) (?x < :done)",
        "(?p :a/state ?x) (?p :a/k ?y) (?x < ?y)",
        "(?p :a/state ?x) (?p :a/e ?y) (?x < ?y)",
        "(?p :a/n _) (?q :a/n _) (?p < ?q)",
        "(?p :a/n ?x) (?p :a/f ?y) (?x < ?y)",
        "(?p :a/n ?x) (?x < 0.5)",
        "(?p :a/any ?x) (?p :a/t ?y) (?x < ?y)",
    ] {
        let document = format!("{STATE} (query (deduce (my:row :my/row* [?p])) {premises})");
        let refused = refusals(&document)?;
        assert!(refused.is_empty(), "{document}: {refused:?}");
    }
    Ok(())
}

/// A rule that 0.5 ran is said again as a text where a space is moved. One with
/// such a comparison is taken, told of, and does what it did: an `unless`
/// leaves nothing out. A person's text that says the same is refused.
#[dialog_common::test]
async fn it_takes_a_rule_that_is_moved_whose_comparison_never_holds() -> Result<()> {
    let rule = "(rule (deduce (?p :a/seen ?t)) (?p :a/t ?t) (?p :a/n ?n) (unless (?t < ?n)))";
    let claims = format!("{CLAIMS} (concept :a/seen :the xyz.a/seen :as text)");
    let refused = refusals(&format!(
        "(concept :a/seen :the xyz.a/seen :as text) {rule}"
    ))?;
    assert!(
        matches!(refused.as_slice(), [Error::Unordered(..)]),
        "{refused:?}"
    );
    let analyzer = Analyzer::new()?
        .with_policies(dialog_html::policies())
        .for_migration();
    let mut notebook = Notebook::open_analyzed(analyzer).await?;
    notebook.submit(&claims).await?;
    notebook.submit("(assert (p:1 :a/t \"a\" :a/n 1))").await?;
    let (_, said) = notebook.submit(rule).await?;
    assert!(
        matches!(said.as_slice(), [said] if said.refusal.is_none()
            && said.message.contains("(?t < ?n)")),
        "{said:?}"
    );
    let (rows, _) = notebook.submit("(?p :a/seen ?t)").await?;
    assert_eq!(rows, ["(p:1 :a/seen \"a\")"]);
    Ok(())
}

/// Only the check refuses such a comparison. A rule stored with one, as an
/// older build or a peer stores it, runs as it did: what has to hold answers
/// nothing, and an `unless` leaves nothing out.
#[dialog_common::test]
async fn it_runs_a_stored_rule_whose_comparison_never_holds() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(concept :o/plain :the xyz.o/plain :as boolean)\n\
             (concept :o/unless :the xyz.o/unless :as boolean)\n\
             (assert (p:1 :a/t \"a\")) (assert (p:1 :a/n 3))",
        )
        .await?;
    let var = |name: &str| json!({ "?": { "name": name } });
    for (name, part) in [("plain", "when"), ("unless", "unless")] {
        let read = |member: &str, the: &str, kind: &str, value: &str| {
            json!({
                "assert": { "with": { member: { "the": the, "as": kind } } },
                "where": { "this": var("this"), member: var(value) }
            })
        };
        let compared = json!({ "assert": "<", "where": { "of": var("x"), "with": var("y") } });
        let mut rule = json!({
            "deduce": { "with": { "it": { "the": format!("xyz.o/{name}"), "as": "boolean:" } } },
            "when": [
                read("t", "xyz.a/t", "text:", "x"),
                read("n", "xyz.a/n", "natural:", "y"),
                { "assert": "==", "where": { "this": var("it"), "is": true } }
            ],
            "unless": []
        });
        rule[part]
            .as_array_mut()
            .expect("the conditions")
            .push(compared);
        let stored: DeductiveRuleDescriptor = serde_json::from_value(rule)?;
        let rule = stored.compile()?;
        notebook
            .branch
            .transact(|transaction| {
                let rule = rule.clone();
                async move { Ok::<_, dialog_repository::CommitError>(transaction.assert(rule)) }
            })
            .perform(&notebook.operator)
            .await?;
    }
    notebook.branch.refresh(&notebook.operator).await?;
    for (name, expected) in [("plain", 0), ("unless", 1)] {
        let (rows, _) = notebook.submit(&format!("(?p :o/{name} ?it)")).await?;
        assert_eq!(rows.len(), expected, "{name}: {rows:?}");
    }
    Ok(())
}

/// A value of no type said, and a member of one, may be of any type: a
/// comparison of it is taken, on either side and under `unless`, and answers
/// of what it can order. The comparison is no fact that says the value is an
/// entity.
#[dialog_common::test]
async fn it_compares_a_value_of_no_type_said() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit("(concept :a/any :the xyz.a/any :as any) (concept :a/card :the xyz.a/card :as any)")
        .await?;
    for (of, value) in [("p:1", "3"), ("p:2", "1"), ("p:3", "\"b\"")] {
        let facts =
            format!("(assert ({of} :a/any {value})) (assert ({of} :a/card {{:v {value}}}))");
        notebook.submit(&facts).await?;
    }
    for read in ["(?p :a/any ?x)", "(?p :a/card {:v ?x})"] {
        for (compared, expected) in [
            ("(?x > 2)", 1),
            ("(2 < ?x)", 1),
            ("(?x > \"a\")", 1),
            ("(unless (?x > 2))", 2),
        ] {
            let asked = format!("(query (deduce (my:row :my/row* [?p ?x])) {read} {compared})");
            let (rows, _) = notebook.submit(&asked).await?;
            assert_eq!(rows.len(), expected, "{read} {compared}: {rows:?}");
        }
    }
    Ok(())
}
