//! The third legacy re-review's probes: the refusal of a wider number on
//! each path a declared `natural` reaches a `natural8` field by, floats no
//! claim declares accepted into a `float` field, a quotient
//! under `unless`, a division by a zero, quotient operands that hold no
//! number, a peer's values at the edges of `float` read by each form
//! that compares one, and the identity of rules with no float and no
//! division.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/asking.rs"]
mod asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :src/f2 :the xyz.src/f2 :as float)
(concept :src/f :the xyz.src/f :as float)
(concept :src/g :the xyz.src/g :as float)
(concept :src/f3 :the xyz.src/f3 :as float)
(concept :src/n :the xyz.src/n :as natural)
(concept :src/n8 :the xyz.src/n8 :as natural8)
(concept :dst/n8 :the xyz.dst/n8 :as natural8)
(concept :x/rec8 :the xyz.x/rec8 :as {:a natural8 :b text})
(concept :x/keyed8 :the xyz.x.keyed8 :as {text natural8})
(concept :app/r8 :the xyz.app/r8 :as {:r natural8 :t text})
(concept :src/any :the xyz.src/any :as any)
(concept :src/t :the xyz.src/t :as text)
(concept :dst/f2 :the xyz.dst/f2 :as float)
(concept :dst/any :the xyz.dst/any :as any)
(concept :dst/f :the xyz.dst/f :as float)
(concept :x/rec :the xyz.x/rec :as {:a float :b text})
(concept :x/keyed :the xyz.x.keyed :as {text float})
(concept :x/r :the xyz.x/r :as {:a natural :b text})
(concept :p/a :the xyz.p/a :as float)
(concept :hit/a :the xyz.hit/a :as natural)
(concept :app/title :the xyz.app/title :as text)
(concept :app/page :the xyz.app/page :as {:html any})
(concept :app/r :the xyz.app/r :as {:r float :t text})"#;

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
            row.trim_start_matches(['(', '['])
                .split([' ', ']'])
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

/// A value of a declared `natural` reaching a `natural8` field is
/// `Error::Mistyped` at the check naming `natural8` and the wider type,
/// `natural`, or `integer` of a difference and `float` of a quotient, on
/// every path: a record member, a keyed entry, a chain of `=`, arithmetic
/// with one declared operand, a quotient of one, a concept's field whose
/// claim says it, a variable also read as `any`, and a handler's send of a
/// command member.
#[dialog_common::test]
async fn it_refuses_a_declared_wider_number_into_a_sized_field_on_every_path() -> Result<()> {
    let documents = [
        r#"(rule (deduce (?p :x/rec8 {:a ?x :b "t"})) (?p :src/n ?x))"#,
        r#"(induce {:when   #{(?p :src/n ?x)}
                    :assert #{(?p :x/rec8 {:a ?x :b "t"})}})"#,
        r#"(rule (deduce (?p :x/keyed8 {"k" ?x})) (?p :src/n ?x))"#,
        "(rule (deduce (?p :dst/n8 ?y)) (?p :src/n ?x) (?y = ?x))",
        "(rule (deduce (?p :dst/n8 ?y)) (?p :src/n ?x) (?z = ?x) (?y = ?z))",
        "(induce {:when   #{(?p :src/n ?x)
                            (?x = ?z)
                            (?z = ?y)}
                  :assert #{(?p :dst/n8 ?y)}})",
        "(rule (deduce (?p :dst/n8 ?y)) (?p :src/n ?x) ([?x 1] math-sum ?y))",
        "(rule (deduce (?p :dst/n8 ?y)) (?p :src/n ?x) ([?x 1] math-difference ?y))",
        "(rule (deduce (?p :dst/n8 ?y)) (?p :src/n ?x) ([?x 2] math-modulo ?y))",
        "(rule (deduce (?p :dst/n8 ?y)) (?p :src/n8 ?a) (?p :src/n ?x) \
         ([?a ?x] math-product ?y))",
        "(rule (deduce (?p :dst/n8 ?y)) (?p :src/n ?x) ([?x 2] math-quotient ?y))",
        "(rule (deduce (?p :dst/n8 ?y)) (?p :src/n ?n) (?p :src/n ?x) \
         ([?n ?x] math-quotient ?y))",
        "(rule (deduce (?p :dst/n8 ?y)) (?p :src/n ?x) ([?x 2] math-quotient ?q) \
         ([?q 0.5] math-sum ?y))",
        "(rule (deduce (?p :dst/n8 ?y)) (?p :src/n ?n) (?p :src/f ?x) \
         ([?n 2] math-quotient ?q) ([?q ?x] math-sum ?y))",
        "(rule (deduce (?p :dst/n8 ?x)) (?p :src/any ?x) (?p :src/n ?x))",
        "(concept :c/v :the app.c/v :as {:f natural}) (rule (deduce (?p :c/v {:f ?x})) (?p :src/n ?x)) \
         (rule (deduce (?p :dst/n8 ?y)) (?p :c/v {:f ?y}))",
        r#"(view/html (?p :app/page [:button {:onclick (:app/r8! {:r ?y :t "a"})} "go"])
             (?p :src/n ?x) (?y = ?x))"#,
        r#"(induce {:when   #{(?p :src/n ?x)
                              ([?x 2] math-quotient ?y)}
                    :assert #{(?p :app/r8! {:r ?y :t "a"})}})"#,
    ];
    let mut wrong = Vec::new();
    for document in documents {
        let refused = refusals(document);
        if !matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
            if mistyped.declared == "natural8"
                && ["natural", "integer", "float"].contains(&mistyped.bound.as_str()))
        {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// The refusal writes nothing: a document whose one form sends a
/// declared `natural` through `=` into a `natural8` field installs nothing,
/// and the field stays empty.
#[dialog_common::test]
async fn it_writes_nothing_of_a_refused_wider_number_chain() -> Result<()> {
    let mut notebook = notebook(&["(assert (x:1 :src/n 300))"]).await?;
    let submitted = notebook
        .submit("(rule (deduce (?p :dst/n8 ?y)) (?p :src/n ?x) (?z = ?x) (?y = ?z))")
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
    let (rows, _) = notebook.submit("(?p :dst/n8 ?v)").await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}

/// A float no claim declares is accepted into a `float` field and its
/// members: a number written out, `=` to one, through a chain, arithmetic of
/// a `float` read and a number written out, a quotient of naturals, a sum of
/// one and a `float` read, and a read of `any`.
#[dialog_common::test]
async fn it_accepts_an_inferred_float_into_a_float_field() -> Result<()> {
    let documents = [
        "(rule (deduce (?p :dst/f2 0.1)) (?p :src/n _))",
        "(deduce {:when #{(?p :src/n _) (?y = 0.1)} :assert #{(?p :dst/f2 ?y)}})",
        "(deduce {:when #{(?p :src/n _) (?z = 0.1) (?y = ?z)} :assert #{(?p :dst/f2 ?y)}})",
        "(rule (deduce (?p :dst/f2 ?y)) (?p :src/f2 ?x) ([?x 0.1] math-sum ?y))",
        "(rule (deduce (?p :dst/f2 ?y)) (?p :src/n ?x) ([?x 3] math-quotient ?y))",
        r#"(rule (deduce (?p :x/rec {:a ?y :b "t"})) (?p :src/n ?x) ([?x 3] math-quotient ?y))"#,
        r#"(induce {:when   #{(?p :src/n ?x)
                              ([1 ?x] math-quotient ?y)}
                    :assert #{(?p :x/keyed {"k" ?y})}})"#,
        "(rule (deduce (?p :dst/f2 ?y)) (?p :src/f2 ?a) ([?a 3] math-quotient ?y))",
        "(rule (deduce (?p :dst/f2 ?x)) (?p :src/any ?x))",
        "(rule (deduce (?p :dst/f2 ?y)) (?p :src/f2 ?a) (?p :src/n ?x) \
         ([?x 3] math-quotient ?q) ([?q ?a] math-sum ?y))",
    ];
    let mut wrong = Vec::new();
    for document in documents {
        let refused = refusals(document);
        if !refused.is_empty() {
            wrong.push(format!("{document}: {refused:?}"));
        }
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
        .submit(
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :src/n ?x) ([?x 2] math-quotient 1))",
        )
        .await?;
    assert!(positive.is_empty(), "3 / 2 is no 1: {positive:?}");
    let (negated, _) = notebook
        .submit("(query (deduce (my:row :my/row* [?p ?x])) (?p :src/n ?x) (unless ([?x 2] math-quotient 1)))")
        .await?;
    assert_eq!(subjects(&negated), ["x:1"], "unless 3 / 2 = 1: {negated:?}");
    Ok(())
}

/// A division by a float zero read from a `float` field answers nothing,
/// `0.0` and `-0.0` alike, as one by a whole zero does (#1690).
#[dialog_common::test]
async fn it_divides_nothing_by_a_float_zero() -> Result<()> {
    let mut notebook = notebook(&[
        "(rule (deduce (?p :dst/any ?r)) (?p :src/f ?x) (?p :src/g ?y) ([?x ?y] math-quotient ?r))",
        "(assert (x:1 :src/f 3.5)) (assert (x:1 :src/g 2.0))",
        "(assert (x:2 :src/f 3.5)) (assert (x:2 :src/g 0.0))",
        "(assert (x:3 :src/f 3.5)) (assert (x:3 :src/g -0.0))",
    ])
    .await?;
    let (rows, _) = notebook.submit("(?p :dst/any ?v)").await?;
    assert_eq!(subjects(&rows), ["x:1"], "{rows:?}");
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
            "(rule (deduce (?p :dst/f ?r)) (?p :src/n _) ([?p 2] math-quotient ?r))",
            "?p",
        ),
        (
            // A deduce is closed over its `=` (#1078), so the refusal names
            // what `?t` is tied to (#1147).
            r#"(rule (deduce (?p :dst/f ?r)) (?p :src/n _) (?t = "a") ([?t 2] math-quotient ?r))"#,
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

/// A peer's values either side of a constant `c`, the next `float` and the
/// next a single float holds, the zeros, the subnormals, the largest and the
/// infinities, read through a `float` claim by a pattern of `c`, `=`, `!=`,
/// `<`, `<=`, `>`, `>=`, a rule's body, and `unless` of a pattern, of `=`
/// and of `<`: each answers the values that compare with `c` as the form
/// asks, and none panics or loops.
#[dialog_common::test]
async fn it_compares_a_peers_edge_values_as_they_are_stored() -> Result<()> {
    let mut wrong = Vec::new();
    for (literal, c) in [
        ("0.0", 0.0f64),
        ("5e-324", f64::from_bits(1)),
        ("-2.5", -2.5),
        ("0.1", 0.1),
        ("3.4028234663852886e38", f64::from(f32::MAX)),
        ("1.7976931348623157e308", f64::MAX),
    ] {
        let single = c as f32;
        let mut values: Vec<f64> = vec![
            0.0,
            -0.0,
            f64::from_bits(1),
            -f64::from_bits(1),
            f64::MIN_POSITIVE,
            f64::from(f32::from_bits(1)),
            f64::MAX,
            f64::MIN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            c,
            c.next_up(),
            c.next_down(),
            f64::from(single),
            f64::from(single.next_up()),
            f64::from(single.next_down()),
        ];
        let mut seen = std::collections::BTreeSet::new();
        values.retain(|value| seen.insert(value.to_bits()));
        let mut notebook = notebook(&[&format!(
            "(rule (deduce (?p :hit/a 1)) (?p :p/a ?v) (?v < {literal}))"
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
        let answer = |test: &dyn Fn(f64) -> bool| -> Vec<String> {
            let mut subjects: Vec<String> = kept
                .iter()
                .filter(|(_, value)| test(*value))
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
            (format!("(?p :p/a {literal})"), answer(&|v| v == c)),
            (
                format!("(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (?v = {literal}))"),
                answer(&|v| v == c),
            ),
            (
                format!(
                    "(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (unless (?v = {literal})))"
                ),
                answer(&|v| v != c),
            ),
            (
                format!("(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (?v < {literal}))"),
                answer(&|v| v < c),
            ),
            (
                format!(
                    "(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (?v <= {literal}))"
                ),
                answer(&|v| v <= c),
            ),
            (
                format!("(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (?v > {literal}))"),
                answer(&|v| v > c),
            ),
            (
                format!(
                    "(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (?v >= {literal}))"
                ),
                answer(&|v| v >= c),
            ),
            ("(?p :hit/a ?n)".to_string(), answer(&|v| v < c)),
            (
                format!(
                    "(query (deduce (my:row :my/row* [?p ?t])) (?p :app/title ?t) (unless (?p :p/a {literal})))"
                ),
                without(answer(&|v| v == c)),
            ),
            (
                format!(
                    "(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (unless (?v = {literal})))"
                ),
                answer(&|v| v != c),
            ),
            (
                format!(
                    "(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (unless (?v < {literal})))"
                ),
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
/// written out: `0.1` under `float` answers the 64-bit `0.1` alone, not the
/// `0.1` a single float holds; `3` under a
/// natural answers `3` stored as a float `3.0`; and `0.1` under `any`
/// answers the 64-bit `0.1` alone.
#[dialog_common::test]
async fn it_reads_unsized_claims_as_stored() -> Result<()> {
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
        ("(?p :src/f 0.1)", vec!["x:1"]),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :src/f ?v) (?v = 0.1))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :src/f ?v) (?v > 0.1))",
            vec!["x:2"],
        ),
        ("(?p :src/any 0.1)", vec!["x:1"]),
        ("(?p :src/n 3)", vec!["x:1"]),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :src/n ?v) (?v < 4))",
            vec!["x:1"],
        ),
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
        "(rule (deduce (?p :hit/a ?n)) (?p :src/n ?n))",
        "(rule (deduce (?p :hit/a 1)) (?p :src/n ?n) (?n > 2))",
        "(rule (deduce (?p :hit/a ?m)) (?p :src/n ?n) ([?n 1] math-sum ?m))",
        r#"(rule (deduce (?p :app/title ?t)) (?p :src/t ?t) (unless (?p :src/n 3)))"#,
        r#"(induce {:when   #{(?p :src/n ?n)
                              (unless (?n = 4))}
                    :assert #{(?p :app/title "x")}})"#,
        r#"(rule (deduce (?p :x/keyed {"k" ?v})) (?p :src/f2 ?v))"#,
        "(rule (deduce (?p :dst/f ?v)) (?p :src/f ?v) (?v < 0.5))",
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
            "(query (deduce (my:row :my/row* [?p ?t])) (?p :app/title ?t) (unless (?p :x/r {:a 1})))",
            vec!["x:2", "x:3"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?t])) (?p :app/title ?t) (unless (?p :x/r {:a 1 :b _})))",
            vec!["x:2", "x:3"],
        ),
        (
            r#"(query (deduce (my:row :my/row* [?p ?t])) (?p :app/title ?t) (unless (?p :x/r {:a 1 :b "u"})))"#,
            vec!["x:1", "x:2", "x:3"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?n])) (?p :src/n ?n) (unless (?p :x/r {:a ?n})))",
            vec!["x:2", "x:3"],
        ),
        (
            r#"(query (deduce (my:row :my/row* [?p ?n])) (?p :src/n ?n) (unless (?p :x/r {:b "t"})))"#,
            vec!["x:3"],
        ),
    ] {
        // A rule reads the record, and the `unless` what it concludes.
        let (before, held) = read.split_once("(unless ").unwrap_or((read, ""));
        let held = held.strip_suffix("))").unwrap_or(held);
        let said: &[&str] = match held.contains("?n") {
            true => &["?p", "?n"],
            false => &["?p"],
        };
        let (rule, unless) = asking::unless(held, said);
        notebook.submit(&rule).await?;
        let (rows, _) = notebook.submit(&format!("{before}{unless})")).await?;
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
                "(rule (deduce (?p :dst/any ?r)) (?p :src/n ?x) ([?x {divisor}] math-quotient ?r))"
            ),
            "(assert (x:1 :src/n 3))",
        ])
        .await?;
        let (rows, _) = notebook.submit("(?p :dst/any ?v)").await?;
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
        .submit("(rule (deduce (?p :dst/f ?r)) (?p :src/n _) ([?p 2] math-quotient ?r))")
        .await;
    notebook.submit("(assert (x:1 :src/n 3))").await?;
    let (rows, _) = notebook.submit("(?p :dst/f ?v)").await?;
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

/// A number written out reaching a comparison with a `float` read
/// through a variable `=` ties to it compares as one written in the
/// comparison does: a peer's 64-bit `0.1` equals `?w` of `0.1`, and the
/// `0.1` a single float holds, which is greater, does not.
#[dialog_common::test]
async fn it_compares_a_float_read_with_a_literal_through_a_variable() -> Result<()> {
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
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (?v = 0.1))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (?w = 0.1) (?v = ?w))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (?v = ?w) (?w = 0.1))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (?w = 0.1) (unless (?v = ?w)))",
            vec!["x:2", "x:3"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (?w = 0.1) (?v < ?w))",
            vec![],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :p/a ?v) (?w = 0.1) (?v > ?w))",
            vec!["x:2", "x:3"],
        ),
    ] {
        let (rows, _) = notebook.submit(read).await?;
        if subjects(&rows) != expected {
            wrong.push(format!("{read}: {rows:?}, expected {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
