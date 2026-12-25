//! The third legacy re-review's probes: the wider-float refusal on each
//! path a declared `float` or `float64` reaches a `float32` field by,
//! floats of a size no type declares still accepted there, a quotient
//! under `unless`, a division by a zero, quotient operands that hold no
//! number, a peer's values at the edges of `float32` read by each form
//! that compares one, and the identity of rules with no float and no
//! division.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Step, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:src/f32 float32) :xyz.src/f32)
(claim (:src/f float) :xyz.src/f)
(claim (:src/g float) :xyz.src/g)
(claim (:src/f64 float64) :xyz.src/f64)
(claim (:src/n natural) :xyz.src/n)
(claim (:src/any any) :xyz.src/any)
(claim (:src/t text) :xyz.src/t)
(claim (:dst/f32 float32) :xyz.dst/f32)
(claim (:dst/any any) :xyz.dst/any)
(claim (:dst/f float) :xyz.dst/f)
(claim (:x/rec {:a float32 :b text}) :xyz.x/rec)
(claim (:x/keyed {text float32}) :xyz.x.keyed)
(claim (:x/r {:a natural :b text}) :xyz.x/r)
(claim (:p/a float32) :xyz.p/a)
(claim (:hit/a natural) :xyz.hit/a)
(claim (:app/title text) :xyz.app/title)
(claim (:app/page {:html any}) :xyz.app/page)
(claim (:app/r {:r float32 :t text}) :xyz.app/r)"#;

/// The refusals of `document` checked after [`CLAIMS`], views drawn by
/// the html policies.
fn refusals(document: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new()
        .expect("an analyzer")
        .with_policies(dialog_html::policies());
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
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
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

/// The subjects of `rows`, sorted.
fn subjects(rows: &[String]) -> Vec<String> {
    let mut subjects: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.trim_start_matches('(')
                .split_whitespace()
                .next()
                .map(str::to_string)
        })
        .collect();
    subjects.sort();
    subjects
}

/// Write `the` of `of` as `is` through the engine's own spelling, as a
/// peer's fact arrives, past the checked claim.
async fn planted(notebook: &Notebook, the: &str, of: &str, is: dialog_query::Value) -> Result<()> {
    let statement = dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            the.to_string(),
        )?),
        of: of.parse::<dialog_query::Entity>()?,
        is,
        cardinality: Some(dialog_query::Cardinality::One),
    };
    notebook
        .branch
        .transact(|transaction| {
            let statement = statement.clone();
            async move { Ok::<_, dialog_repository::CommitError>(transaction.assert(statement)) }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(())
}

/// A value of a declared `float` or `float64` reaching a `float32` field
/// is `Error::Mistyped` at the check naming `float32` and the wider
/// type, on every path: a record member, a keyed entry, a chain of `=`,
/// arithmetic with one declared operand, a quotient of one, a concept's
/// field whose claim says it, a variable also read as `any`, and a handler's send of a
/// command member.
#[dialog_common::test]
async fn it_refuses_a_declared_wider_float_into_float32_on_every_path() -> Result<()> {
    let documents = [
        r#"(concept (?p :x/rec {:a ?x :b "t"}) (?p :src/f ?x))"#,
        r#"(induce {:when   #{(?p :src/f64 ?x)}
                    :assert #{(?p :x/rec {:a ?x :b "t"})}})"#,
        r#"(concept (?p :x/keyed {"k" ?x}) (?p :src/f64 ?x))"#,
        "(concept (?p :dst/f32 ?y) (?p :src/f ?x) (?y = ?x))",
        "(concept (?p :dst/f32 ?y) (?p :src/f ?x) (?z = ?x) (?y = ?z))",
        "(induce {:when   #{(?p :src/f64 ?x)
                            (?x = ?z)
                            (?z = ?y)}
                  :assert #{(?p :dst/f32 ?y)}})",
        "(concept (?p :dst/f32 ?y) (?p :src/f ?x) ({:of ?x :with 1} math/sum ?y))",
        "(concept (?p :dst/f32 ?y) (?p :src/f ?x) ({:of ?x :subtract 1} math/difference ?y))",
        "(concept (?p :dst/f32 ?y) (?p :src/f ?x) ({:of ?x :by 2} math/modulo ?y))",
        "(concept (?p :dst/f32 ?y) (?p :src/f32 ?a) (?p :src/f64 ?x) \
         ({:of ?a :times ?x} math/product ?y))",
        "(concept (?p :dst/f32 ?y) (?p :src/f ?x) ({:of ?x :by 2} math/quotient ?y))",
        "(concept (?p :dst/f32 ?y) (?p :src/n ?n) (?p :src/f ?x) \
         ({:of ?n :by ?x} math/quotient ?y))",
        "(concept (?p :dst/f32 ?y) (?p :src/f ?x) ({:of ?x :by 2} math/quotient ?q) \
         ({:of ?q :with 0.5} math/sum ?y))",
        "(concept (?p :dst/f32 ?y) (?p :src/n ?n) (?p :src/f ?x) \
         ({:of ?n :by 2} math/quotient ?q) ({:of ?q :with ?x} math/sum ?y))",
        "(concept (?p :dst/f32 ?x) (?p :src/any ?x) (?p :src/f ?x))",
        "(claim (:c/v {:f float}) :app.c/v) (concept (?p :c/v {:f ?x}) (?p :src/f ?x)) \
         (concept (?p :dst/f32 ?y) (?p :c/v {:f ?y}))",
        r#"(view/html (?p :app/page [:button {:onclick (:app/r! {:r ?y :t "a"})} "go"])
             (?p :src/f ?x) (?y = ?x))"#,
        r#"(induce {:when   #{(?p :src/f64 ?x)
                              ({:of ?x :by 2} math/quotient ?y)}
                    :assert #{(?p :app/r! {:r ?y :t "a"})}})"#,
    ];
    let mut wrong = Vec::new();
    for document in documents {
        let refused = refusals(document);
        if !matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
            if mistyped.declared == "float32"
                && (mistyped.bound == "float" || mistyped.bound == "float64"))
        {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// The refusal writes nothing: a document whose one form sends a
/// declared `float` through `=` into a `float32` field installs nothing,
/// and the field stays empty.
#[dialog_common::test]
async fn it_writes_nothing_of_a_refused_wider_float_chain() -> Result<()> {
    let mut notebook = notebook(&["(assert (x:1 :src/f 0.1))"]).await?;
    let submitted = notebook
        .submit("(concept (?p :dst/f32 ?y) (?p :src/f ?x) (?z = ?x) (?y = ?z))")
        .await;
    assert!(
        matches!(
            submitted
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Mistyped(_)))
        ),
        "{submitted:?}"
    );
    let (rows, _) = notebook.submit("(select (?p :dst/f32 ?v))").await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}

/// A float of a size no type declares is accepted into a `float32`
/// field and its members: a number written out, `=` to one, through a
/// chain, arithmetic of a `float32` read and a number written out, a
/// quotient of naturals, and a read of `any`; a sum of that quotient and
/// a `float32` read is refused as a mix of number types.
#[dialog_common::test]
async fn it_accepts_an_inferred_float_into_float32() -> Result<()> {
    let documents = [
        "(concept (?p :dst/f32 0.1) (?p :src/n _))",
        "(concept (?p :dst/f32 ?y) (?p :src/n _) (?y = 0.1))",
        "(concept (?p :dst/f32 ?y) (?p :src/n _) (?z = 0.1) (?y = ?z))",
        "(concept (?p :dst/f32 ?y) (?p :src/f32 ?x) ({:of ?x :with 0.1} math/sum ?y))",
        "(concept (?p :dst/f32 ?y) (?p :src/n ?x) ({:of ?x :by 3} math/quotient ?y))",
        r#"(concept (?p :x/rec {:a ?y :b "t"}) (?p :src/n ?x) ({:of ?x :by 3} math/quotient ?y))"#,
        r#"(induce {:when   #{(?p :src/n ?x)
                              ({:of 1 :by ?x} math/quotient ?y)}
                    :assert #{(?p :x/keyed {"k" ?y})}})"#,
        "(concept (?p :dst/f32 ?y) (?p :src/f32 ?a) ({:of ?a :by 3} math/quotient ?y))",
        "(concept (?p :dst/f32 ?x) (?p :src/any ?x))",
    ];
    let mut wrong = Vec::new();
    for document in documents {
        let refused = refusals(document);
        if !refused.is_empty() {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    // A sum of that quotient, a float, and a `float32` read is a mix of
    // number types, refused at the check (the maintainer, 2026-12-16,
    // "Approve narrowing").
    let mixed = "(concept (?p :dst/f32 ?y) (?p :src/f32 ?a) (?p :src/n ?x) \
                 ({:of ?x :by 3} math/quotient ?q) ({:of ?q :with ?a} math/sum ?y))";
    let refused = refusals(mixed);
    if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
        wrong.push(format!("{mixed}: {refused:?}"));
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A quotient under `unless` asks what the same quotient asks outside
/// it: `3 / 2` is `1.5` in both places, so `unless` of it being `1`
/// keeps the row the positive read leaves out.
#[dialog_common::test]
async fn it_divides_under_unless_as_outside_it() -> Result<()> {
    let mut notebook = notebook(&["(assert (x:1 :src/n 3))"]).await?;
    let (positive, _) = notebook
        .submit("(select (?p :src/n ?x) ({:of ?x :by 2} math/quotient 1))")
        .await?;
    assert!(positive.is_empty(), "3 / 2 is no 1: {positive:?}");
    let (negated, _) = notebook
        .submit("(select (?p :src/n ?x) (unless ({:of ?x :by 2} math/quotient 1)))")
        .await?;
    assert_eq!(subjects(&negated), ["x:1"], "unless 3 / 2 = 1: {negated:?}");
    Ok(())
}

/// A division by a float zero read from a `float` field divides as a
/// float does (the CHANGELOG: division by zero is unchanged, a quotient
/// by a whole zero answers nothing): `3.0 / 0.0` and `3.0 / -0.0` are
/// the infinities they were, while a whole zero answers nothing.
#[dialog_common::test]
async fn it_divides_by_a_float_zero_as_before() -> Result<()> {
    let mut notebook = notebook(&[
        "(concept (?p :dst/any ?r) (?p :src/f ?x) (?p :src/g ?y) ({:of ?x :by ?y} math/quotient ?r))",
        "(assert (x:1 :src/f 3.5)) (assert (x:1 :src/g 2.0))",
        "(assert (x:2 :src/f 3.5)) (assert (x:2 :src/g 0.0))",
        "(assert (x:3 :src/f 3.5)) (assert (x:3 :src/g -0.0))",
    ])
    .await?;
    let (rows, _) = notebook.submit("(select (?p :dst/any ?v))").await?;
    assert_eq!(subjects(&rows), ["x:1", "x:2", "x:3"], "{rows:?}");
    Ok(())
}

/// A quotient's operand that holds no number is refused at the check,
/// `Error::Mistyped` naming it: the rule's subject, an entity, and a
/// variable `=` binds to text written out.
#[dialog_common::test]
async fn it_refuses_a_quotient_of_a_subject_or_of_text_written_out() -> Result<()> {
    let mut wrong = Vec::new();
    for (document, variable) in [
        (
            "(concept (?p :dst/f ?r) (?p :src/n _) ({:of ?p :by 2} math/quotient ?r))",
            "?p",
        ),
        (
            // A deduce is closed over its `=` (#1078), so the refusal names
            // what `?t` is tied to (#1147).
            r#"(concept (?p :dst/f ?r) (?p :src/n _) (?t = "a") ({:of ?t :by 2} math/quotient ?r))"#,
            "\"a\"",
        ),
    ] {
        let refused = refusals(document);
        if !matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
            if mistyped.variable == variable && mistyped.declared == "float")
        {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// What a `float32` read makes of a stored 64-bit number: its nearest
/// `float32`, or nothing past `float32`'s range.
fn read32(value: f64) -> Option<f32> {
    (!value.is_finite() || value.abs() <= f64::from(f32::MAX)).then_some(value as f32)
}

/// A peer's values at the edges of `float32`, either side of where they
/// read as a constant `c` and past the type's range, the zeros, the
/// subnormals and the infinities, read through a `float32` claim by a
/// pattern of `c`, `=`, `!=`, `<`, `<=`, `>`, `>=`, a rule's body, and
/// `unless` of a pattern, of `=` and of `<`: each answers the values
/// whose `float32` reading compares with `c`'s nearest `float32` as the
/// form asks, and none panics or loops.
#[dialog_common::test]
async fn it_reads_a_peers_edge_values_under_float32_as_their_nearest() -> Result<()> {
    let max = f64::from(f32::MAX);
    let tiny = f64::from(f32::from_bits(1));
    let mut wrong = Vec::new();
    for (literal, c) in [
        ("0.0", 0.0f32),
        (
            "0.000000000000000000000000000000000000000000001401298464324817",
            f32::from_bits(1),
        ),
        ("-2.5", -2.5f32),
        ("3.4028234663852886e38", f32::MAX),
    ] {
        let mut values: Vec<f64> = vec![
            0.0,
            -0.0,
            tiny,
            -tiny,
            tiny / 2.0,
            f64::from_bits(1),
            max,
            f64::from_bits(max.to_bits() + 1),
            -max,
            1e39,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::from(c),
        ];
        for neighbour in [c.next_up(), c.next_down()] {
            if neighbour.is_finite() {
                let edge = (f64::from(c) + f64::from(neighbour)) / 2.0;
                values.extend([
                    f64::from_bits(edge.to_bits() - 1),
                    edge,
                    f64::from_bits(edge.to_bits() + 1),
                ]);
            }
        }
        let mut seen = std::collections::BTreeSet::new();
        values.retain(|value| seen.insert(value.to_bits()));
        let mut notebook = notebook(&[&format!(
            "(concept (?p :hit/a 1) (?p :p/a ?v) (?v < {literal}))"
        )])
        .await?;
        let mut kept: Vec<(String, f64)> = Vec::new();
        for (at, value) in values.iter().enumerate() {
            let subject = format!("x:{}", at + 1);
            notebook
                .submit(&format!("(assert ({subject} :app/title \"{at}\"))"))
                .await?;
            match planted(
                &notebook,
                "xyz.p/a",
                &subject,
                dialog_query::Value::Float(*value),
            )
            .await
            {
                Ok(()) => kept.push((subject, *value)),
                Err(error) => wrong.push(format!("{literal}: planting {value:e}: {error}")),
            }
        }
        let answer = |test: &dyn Fn(f32) -> bool| -> Vec<String> {
            let mut subjects: Vec<String> = kept
                .iter()
                .filter(|(_, value)| read32(*value).is_some_and(test))
                .map(|(subject, _)| subject.clone())
                .collect();
            subjects.sort();
            subjects
        };
        let all: Vec<String> = {
            let mut all: Vec<String> = kept.iter().map(|(s, _)| s.clone()).collect();
            all.sort();
            all
        };
        let without = |these: Vec<String>| -> Vec<String> {
            all.iter().filter(|s| !these.contains(s)).cloned().collect()
        };
        let forms: Vec<(String, Vec<String>)> = vec![
            (format!("(select (?p :p/a {literal}))"), answer(&|v| v == c)),
            (
                format!("(select (?p :p/a ?v) (?v = {literal}))"),
                answer(&|v| v == c),
            ),
            (
                format!("(select (?p :p/a ?v) (unless (?v = {literal})))"),
                answer(&|v| v != c),
            ),
            (
                format!("(select (?p :p/a ?v) (?v < {literal}))"),
                answer(&|v| v < c),
            ),
            (
                format!("(select (?p :p/a ?v) (?v <= {literal}))"),
                answer(&|v| v <= c),
            ),
            (
                format!("(select (?p :p/a ?v) (?v > {literal}))"),
                answer(&|v| v > c),
            ),
            (
                format!("(select (?p :p/a ?v) (?v >= {literal}))"),
                answer(&|v| v >= c),
            ),
            ("(select (?p :hit/a ?n))".to_string(), answer(&|v| v < c)),
            (
                format!("(select (?p :app/title ?t) (unless (?p :p/a {literal})))"),
                without(answer(&|v| v == c)),
            ),
            (
                format!("(select (?p :p/a ?v) (unless (?v = {literal})))"),
                answer(&|v| v != c),
            ),
            (
                format!("(select (?p :p/a ?v) (unless (?v < {literal})))"),
                answer(&|v| v >= c),
            ),
        ];
        for (read, expected) in forms {
            let (rows, _) = notebook.submit(&read).await?;
            let got = subjects(&rows);
            if got != expected {
                let show = |list: &[String]| -> Vec<String> {
                    list.iter()
                        .map(|s| {
                            let v = kept.iter().find(|(k, _)| k == s).map(|(_, v)| *v);
                            format!("{s}={v:?}")
                        })
                        .collect()
                };
                wrong.push(format!(
                    "{literal}: {read}: got {:?}, expected {:?}",
                    show(&got),
                    show(&expected)
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Reads of a `natural`, a `float` and an `any` claim of a number
/// written out are unchanged by the `float32` pin: `0.1` under `float`
/// answers the 64-bit `0.1` alone, not the `float32` `0.1`; `3` under a
/// natural answers `3` stored as a float `3.0`; and `0.1` under `any`
/// answers the 64-bit `0.1` alone.
#[dialog_common::test]
async fn it_reads_unsized_claims_as_before() -> Result<()> {
    let mut notebook = notebook(&[]).await?;
    let near = f64::from(0.1f32);
    planted(
        &notebook,
        "xyz.src/f",
        "x:1",
        dialog_query::Value::Float(0.1),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/f",
        "x:2",
        dialog_query::Value::Float(near),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/any",
        "x:1",
        dialog_query::Value::Float(0.1),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/any",
        "x:2",
        dialog_query::Value::Float(near),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/n",
        "x:1",
        dialog_query::Value::Float(3.0),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/n",
        "x:2",
        dialog_query::Value::UnsignedInt(4),
    )
    .await?;
    for (read, expected) in [
        ("(select (?p :src/f 0.1))", vec!["x:1"]),
        ("(select (?p :src/f ?v) (?v = 0.1))", vec!["x:1"]),
        ("(select (?p :src/f ?v) (?v > 0.1))", vec!["x:2"]),
        ("(select (?p :src/any 0.1))", vec!["x:1"]),
        ("(select (?p :src/n 3))", vec!["x:1"]),
        ("(select (?p :src/n ?v) (?v < 4))", vec!["x:1"]),
    ] {
        let (rows, _) = notebook.submit(read).await?;
        assert_eq!(subjects(&rows), expected, "{read}: {rows:?}");
    }
    Ok(())
}

/// The identities of rules with no float and no division, as
/// `<rule>\t<entity>` lines, printed for comparing across revisions.
#[dialog_common::test]
async fn it_prints_the_identities_of_rules_with_no_float() -> Result<()> {
    let mut lines = Vec::new();
    for rule in [
        "(concept (?p :hit/a ?n) (?p :src/n ?n))",
        "(concept (?p :hit/a 1) (?p :src/n ?n) (?n > 2))",
        "(concept (?p :hit/a ?m) (?p :src/n ?n) ({:of ?n :with 1} math/sum ?m))",
        r#"(concept (?p :app/title ?t) (?p :src/t ?t) (unless (?p :src/n 3)))"#,
        r#"(induce {:when   #{(?p :src/n ?n)
                              (unless (?n = 4))}
                    :assert #{(?p :app/title "x")}})"#,
        r#"(concept (?p :x/keyed {"k" ?v}) (?p :src/f32 ?v))"#,
        "(concept (?p :dst/f ?v) (?p :src/f ?v) (?v < 0.5))",
    ] {
        let mut analyzer = Analyzer::new()?;
        let landed = check(&analyzer, CLAIMS);
        assert!(landed.refusals().next().is_none());
        analyzer.applied(&landed);
        let checked = check(&analyzer, rule);
        for step in checked.steps() {
            match step {
                Step::Deduce(rule_) => lines.push(format!("{rule}\t{}", rule_.this())),
                Step::Induce(rule_) => lines.push(format!("{rule}\t{}", rule_.this())),
                _ => {}
            }
        }
    }
    println!("IDENTITIES\n{}", lines.join("\n"));
    Ok(())
}

/// `unless` over a record with no float answers as it did before the
/// record under `unless` was compiled inline: a member written out, a
/// member a premise binds, and a member that holds for no record.
#[dialog_common::test]
async fn it_answers_unless_over_a_record_with_no_float_as_before() -> Result<()> {
    let mut notebook = notebook(&[
        r#"(assert (x:1 :app/title "a")) (assert (x:2 :app/title "b")) (assert (x:3 :app/title "c"))"#,
        r#"(assert (x:1 :x/r {:a 1 :b "t"})) (assert (x:2 :x/r {:a 2 :b "t"}))"#,
        "(assert (x:1 :src/n 1)) (assert (x:2 :src/n 5)) (assert (x:3 :src/n 2))",
    ])
    .await?;
    for (read, expected) in [
        (
            "(select (?p :app/title ?t) (unless (?p :x/r {:a 1})))",
            vec!["x:2", "x:3"],
        ),
        (
            "(select (?p :app/title ?t) (unless (?p :x/r {:a 1 :b _})))",
            vec!["x:2", "x:3"],
        ),
        (
            r#"(select (?p :app/title ?t) (unless (?p :x/r {:a 1 :b "u"})))"#,
            vec!["x:1", "x:2", "x:3"],
        ),
        (
            "(select (?p :src/n ?n) (unless (?p :x/r {:a ?n})))",
            vec!["x:2", "x:3"],
        ),
        (
            r#"(select (?p :src/n ?n) (unless (?p :x/r {:b "t"})))"#,
            vec!["x:3"],
        ),
    ] {
        let (rows, _) = notebook.submit(read).await?;
        assert_eq!(subjects(&rows), expected, "{read}: {rows:?}");
    }
    Ok(())
}

/// A quotient by a zero written out, `0`, `0.0` or `-0.0`, is a
/// division by a whole zero and answers nothing (#1042, the CHANGELOG),
/// while the same rule by `2` answers `1.5`.
#[dialog_common::test]
async fn it_answers_nothing_of_a_division_by_a_zero_written_out() -> Result<()> {
    for (divisor, expected) in [
        ("2", vec!["x:1"]),
        ("0", vec![]),
        ("0.0", vec![]),
        ("-0.0", vec![]),
    ] {
        let mut notebook = notebook(&[
            &format!(
                "(concept (?p :dst/any ?r) (?p :src/n ?x) ({{:of ?x :by {divisor}}} math/quotient ?r))"
            ),
            "(assert (x:1 :src/n 3))",
        ])
        .await?;
        let (rows, _) = notebook.submit("(select (?p :dst/any ?v))").await?;
        assert_eq!(subjects(&rows), expected, "/ {divisor}: {rows:?}");
    }
    Ok(())
}

/// A quotient of the rule's subject, accepted at the check, answers
/// what the check accepted it for: it is refused there
/// (`it_refuses_a_quotient_of_a_subject_or_of_text_written_out`), so
/// here it is shown answering nothing, which is the accepted rule
/// failing silently.
#[dialog_common::test]
async fn it_shows_what_a_quotient_of_a_subject_answers() -> Result<()> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(CLAIMS).await?;
    let submitted = notebook
        .submit("(concept (?p :dst/f ?r) (?p :src/n _) ({:of ?p :by 2} math/quotient ?r))")
        .await;
    notebook.submit("(assert (x:1 :src/n 3))").await?;
    let (rows, _) = notebook.submit("(select (?p :dst/f ?v))").await?;
    assert!(
        matches!(
            submitted
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Mistyped(_)))
        ),
        "accepted: {submitted:?}, answering {rows:?}"
    );
    Ok(())
}

/// A number written out reaching a comparison with a `float32` read
/// through a variable `=` ties to it reads as the number's nearest
/// `float32`, as one written in the comparison does: a peer's 64-bit
/// `0.1` and the `float32` `0.1` both equal `?w` of `0.1`, and neither
/// is less than it.
#[dialog_common::test]
async fn it_compares_a_float32_read_with_a_literal_through_a_variable() -> Result<()> {
    let mut notebook = notebook(&[]).await?;
    planted(&notebook, "xyz.p/a", "x:1", dialog_query::Value::Float(0.1)).await?;
    planted(
        &notebook,
        "xyz.p/a",
        "x:2",
        dialog_query::Value::Float(f64::from(0.1f32)),
    )
    .await?;
    planted(&notebook, "xyz.p/a", "x:3", dialog_query::Value::Float(0.5)).await?;
    let mut wrong = Vec::new();
    for (read, expected) in [
        ("(select (?p :p/a ?v) (?v = 0.1))", vec!["x:1", "x:2"]),
        (
            "(select (?p :p/a ?v) (?w = 0.1) (?v = ?w))",
            vec!["x:1", "x:2"],
        ),
        (
            "(select (?p :p/a ?v) (?v = ?w) (?w = 0.1))",
            vec!["x:1", "x:2"],
        ),
        (
            "(select (?p :p/a ?v) (?w = 0.1) (unless (?v = ?w)))",
            vec!["x:3"],
        ),
        ("(select (?p :p/a ?v) (?w = 0.1) (?v < ?w))", vec![]),
        ("(select (?p :p/a ?v) (?w = 0.1) (?v > ?w))", vec!["x:3"]),
    ] {
        let (rows, _) = notebook.submit(read).await?;
        if subjects(&rows) != expected {
            wrong.push(format!("{read}: {rows:?}, expected {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
