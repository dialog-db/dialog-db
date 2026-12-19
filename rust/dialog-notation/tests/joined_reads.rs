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
use dialog_notation::{Analyzer, Error, check};
use dialog_query::Value;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A relation of each type word, `any` among them.
const CLAIMS: &str = r#"
(claim (:a/any any) :xyz.a/any)
(claim (:a/n natural) :xyz.a/n)
(claim (:a/i integer) :xyz.a/i)
(claim (:a/f float) :xyz.a/f)
(claim (:a/t text) :xyz.a/t)
(claim (:a/b boolean) :xyz.a/b)
(claim (:a/e entity) :xyz.a/e)
(claim (:a/s symbol) :xyz.a/s)
(claim (:a/y bytes) :xyz.a/y)
(claim (:a/n8 natural8) :xyz.a/n8)
(claim (:a/n64 natural64) :xyz.a/n64)
(claim (:a/i8 integer8) :xyz.a/i8)
(claim (:a/f32 float32) :xyz.a/f32)
(claim (:a/f64 float64) :xyz.a/f64)
(claim (:a/rec {:k natural :w text}) :xyz.a/rec)
(claim (:a/opt {:k natural :c (option natural)}) :xyz.a/opt)
(claim (:a/k keyword) :xyz.a/k)"#;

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
    (":a/f32", &["natural", "integer", "float"]),
    (":a/f64", &["natural", "integer", "float"]),
];

/// The refusals of `document`, checked whole after [`CLAIMS`]. A refused
/// document keeps nothing.
fn refusals(document: &str) -> Result<Vec<Error>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{CLAIMS}\n{document}"));
    let refused: Vec<Error> = checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    if !refused.is_empty() {
        assert_eq!(checked.steps().len(), 0, "a refused document keeps nothing");
    }
    Ok(refused)
}

/// A value read as a natural and as an integer, by one variable, by two
/// a `=` ties in either order, or in a concept's rule, is refused at the
/// check as not supported in milestone 1, naming both reads and the
/// milestone that matches them (#1078), never by Dialog-DB's inference
/// after it.
#[dialog_common::test]
fn it_refuses_one_value_read_as_two_number_types_at_the_check() -> Result<()> {
    for (document, variable) in [
        ("(select (?p :a/n ?x) (?q :a/i ?y) (?x = ?y))", "?y"),
        ("(select (?q :a/i ?y) (?p :a/n ?x) (?y = ?x))", "?x"),
        ("(select (?p :a/n ?x) (?q :a/i ?x))", "?x"),
        ("(select (?p :a/i ?x) (?q :a/f ?x))", "?x"),
        (
            "(concept (?p :c/w {:v ?x}) (?p :a/n ?x) (?q :a/i ?y) (?x = ?y))",
            "?x",
        ),
        // Tied by the prefix equality, and read in a fact of several
        // relations, first or later.
        ("(select (?p :a/n ?x) (?q :a/i ?y) (== ?x is: ?y))", "?y"),
        ("(select (?p :a/n ?x :a/t ?y) (?q :a/i ?x))", "?x"),
        ("(select (?p :a/t ?y :a/n ?x) (?q :a/i ?z) (?x = ?z))", "?z"),
        // A record's member that may be missing is read as its type.
        (
            "(select (?p :a/opt {:k ?k :c (option ?c)}) (?q :a/i ?c))",
            "?c",
        ),
        (
            "(select (?p :a/opt {:k ?k :c (option ?c)}) (?q :a/i ?y) (?c = ?y))",
            "?y",
        ),
        // A value wrapped in its type is read as that type.
        ("(select (?p :a/any (natural ?x)) (?q :a/i ?x))", "?x"),
        ("(select (?p :a/n ?x) (?q :a/any (integer ?x)))", "?x"),
    ] {
        let refused = refusals(document)?;
        assert!(
            matches!(
                refused.as_slice(),
                [Error::Unsupported(why)]
                    if why.contains(&format!("reads {variable} as"))
                        && (why.contains("natural") || why.contains("float"))
                        && why.contains("integer")
                        && !why.contains("c0")
            ),
            "{document}: {refused:?}"
        );
    }
    // A float and an integer, and a natural and an integer, are to be
    // matched by their exact value in milestone 1.1 (#1078).
    let refused = refusals("(select (?p :a/i ?x) (?q :a/f ?x))")?;
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(why)] if why.contains("planned for milestone 1.1 (#1078)")),
        "{refused:?}"
    );
    let refused = refusals("(select (?p :a/n ?x) (?q :a/i ?x))")?;
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(why)] if why.contains("planned for milestone 1.1 (#1078)")),
        "{refused:?}"
    );
    Ok(())
}

/// A value read three times is refused at the read that contradicts, and
/// the refusal names a read it contradicts, not the first read of it: a
/// `natural8` read beside a natural one reads naturals, which an integer
/// read contradicts; a `float32` read beside a natural one reads naturals,
/// which a float read contradicts.
#[dialog_common::test]
fn it_names_the_read_a_third_read_contradicts() -> Result<()> {
    let refused = refusals("(select (?p :a/n8 ?x) (?q :a/n ?x) (?r :a/i ?x))")?;
    assert!(
        matches!(
            refused.as_slice(),
            [Error::Unsupported(why)]
                if why.contains("reads ?x as integer, and another premise reads it as natural:")
                    && why.contains("planned for milestone 1.1 (#1078)")
        ),
        "{refused:?}"
    );
    let refused = refusals("(select (?p :a/f32 ?x) (?q :a/n ?x) (?r :a/f ?x))")?;
    assert!(
        matches!(
            refused.as_slice(),
            [Error::Unsupported(why)]
                if why.contains("reads ?x as float, and another premise reads it as natural:")
                    && why.contains("planned for milestone 1.1 (#1078)")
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
        "(select (?p :a/n ?x) (?q :a/t ?x))",
        "(select (?p :a/t ?x) (?q :a/b ?y) (?x = ?y))",
        "(select (?p :a/f32 ?x) (?q :a/s ?x))",
        // A value wrapped in its type, a keyword, which is the entity it
        // names, and a fact's subject, which is an entity.
        "(select (?p :a/any (text ?x)) (?q :a/n ?x))",
        "(select (?p :a/k ?x) (?q :a/t ?x))",
        "(select (?p :a/n ?x) (?x :a/t ?t))",
    ] {
        let refused = refusals(document)?;
        assert!(
            matches!(refused.as_slice(), [Error::Refused(why)] if why.contains("no value is both")),
            "{document}: {refused:?}"
        );
    }
    Ok(())
}

/// Two reads of one value in one fact of several relations are named as
/// that fact's. (A rule's premises are one relation each by the time it
/// is checked, so there each relation is named as its own premise.)
#[dialog_common::test]
fn it_names_two_reads_of_one_fact_as_its_own() -> Result<()> {
    let refused = refusals("(select (?p :a/n ?x :a/i ?x) (?q :a/t ?t))")?;
    assert!(
        matches!(
            refused.as_slice(),
            [Error::Unsupported(why)] if why.contains("reads ?x as integer and as natural:")
        ),
        "{refused:?}"
    );
    Ok(())
}

/// What some value is of both reads is accepted and answers: a keyword
/// read beside an entity, a record's member that may be missing beside
/// its own type, a value wrapped in a type beside a sized number, and a
/// fact whose whole value may be missing beside a sized number. A fact
/// whose whole value may be missing is typed as its claim reads it
/// (#1077), so beside a read of a number type no value of it is, it is
/// refused as any other read is.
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
            "(select (?p :a/opt {:k ?k :c (option ?c)}) (?q :a/n ?c))",
            "z:1",
        ),
        ("(select (?p :a/k ?x) (?q :a/e ?x))", "z:3"),
        ("(select (?p :a/any (natural ?x)) (?q :a/n8 ?x))", "z:6"),
        ("(select (?p :a/n ?x :a/n64 (option ?y)) (?x = ?y))", "z:7"),
    ] {
        let refused = refusals(document)?;
        assert!(refused.is_empty(), "{document}: {refused:?}");
        let (rows, _) = notebook.submit(document).await?;
        assert!(
            rows.iter().any(|row| row.to_string().contains(expected)),
            "{document}: {rows:?}"
        );
    }
    let document = "(select (?p :a/n ?x :a/i (option ?y)) (?x = ?y))";
    let refused = refusals(document)?;
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(_)]),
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
        .submit("(assert (x:9 :a/n 9))\n(select (?p :a/n ?x) (?q :a/i ?y) (?x = ?y))")
        .await;
    assert!(
        matches!(
            submitted
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Unsupported(_)))
        ),
        "{submitted:?}"
    );
    let (rows, _) = notebook.submit("(select (x:9 :a/n ?v))").await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}

/// Every pair of types read through one value, by one variable and by
/// two a `=` ties, is refused at the check exactly where no value is of
/// both, by `Unsupported` for two number types and `Refused` otherwise;
/// every other pair is accepted and its select answers.
#[dialog_common::test]
async fn it_answers_or_refuses_at_the_check_every_pair_read_through_one_value() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let numbers = ["natural", "integer", "float"];
    let mut wrong = Vec::new();
    for (at, (a, reads_a)) in READS.iter().enumerate() {
        for (b, reads_b) in READS.iter().skip(at + 1) {
            let disjoint = !reads_a.iter().any(|kind| reads_b.contains(kind));
            let both_numbers = [reads_a, reads_b]
                .iter()
                .all(|reads| reads.iter().all(|kind| numbers.contains(kind)));
            for document in [
                format!("(select (?p {a} ?x) (?q {b} ?x))"),
                format!("(select (?p {a} ?x) (?q {b} ?y) (?x = ?y))"),
            ] {
                let refused = refusals(&document)?;
                let fits = match (disjoint, both_numbers, refused.as_slice()) {
                    (true, true, [Error::Unsupported(_)]) => true,
                    (true, false, [Error::Refused(why)]) => why.contains("no value is both"),
                    (false, _, []) => notebook.submit(&document).await.is_ok(),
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
/// from `any`) and `:c/d` (from `float32`), and facts written as a peer's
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
        ("xyz.a/f32", "y:1", Value::Float(0.1)),
        ("xyz.a/f32", "y:2", Value::Float(0.5)),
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
        "(concept (?p :c/u {:v ?r}) (?p :a/any ?r))",
        "(concept (?p :c/d {:v ?r}) (?p :a/f32 ?r))",
    ] {
        let (_, said) = notebook.submit(concept).await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    }
    Ok(notebook)
}

/// A select whose first read takes a record apart reports, beside any
/// other premise, the record that read holds, as the read alone does:
/// joined with a `float32` read, with an `any` read, with a read it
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
                format!("({subject} :c/u {{:v {value}}})")
            })
            .collect()
    };
    for (read, expected) in [
        (
            "(select (?p :c/u {:v ?v}) (?q :a/f32 ?v))",
            x(&["x:2", "x:4"]),
        ),
        (
            "(select (?p :c/u {:v ?v}) (?p :a/any ?v))",
            x(&["x:1", "x:2", "x:3", "x:4"]),
        ),
        ("(select (?p :c/u {:v 0.1}) (?q :a/f32 ?w))", x(&["x:2"])),
        ("(select (?p :c/u {:v _}) (?p :a/any 0.5))", x(&["x:4"])),
        (
            "(select (?p :c/u {:v ?v}) (?q :c/u {:v ?v}))",
            x(&["x:1", "x:2", "x:3", "x:4"]),
        ),
        (
            "(select (?p :c/d {:v ?v}) (?q :a/f32 ?v))",
            vec![
                "(y:1 :c/d {:v 0.10000000149011612})".to_string(),
                "(y:2 :c/d {:v 0.5})".to_string(),
            ],
        ),
        // Each row is its own subject's record, the member the pattern
        // does not name included, though the joined value is another
        // subject's too.
        (
            "(select (?p :a/rec {:k ?k}) (?q :a/rec {:k ?k}))",
            vec![
                "(z:1 :a/rec {:k 1 :w \"one\"})".to_string(),
                "(z:2 :a/rec {:k 1 :w \"two\"})".to_string(),
            ],
        ),
        // The other order, which answered before.
        (
            "(select (?q :a/f32 ?v) (?p :c/u {:v ?v}))",
            vec![
                "(y:1 :a/f32 0.10000000149011612)".to_string(),
                "(y:2 :a/f32 0.5)".to_string(),
            ],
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
