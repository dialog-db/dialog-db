//! A number in a read is compared by its value, whatever type holds it
//! (R78, #1145): `(?p :a/f 1)` answers the stored `1` and `1.0` and not
//! `1.5`, as `(?p :a/f 1.0)` does, in a select, a `deduce` and a concept
//! alike. Before, a whole number written in a read matched through its
//! own type's lens, which reads `1.5` as `1`, while a rule's identity
//! takes `1` and `1.0` for one body, so one rule answered either way
//! depending on which spelling a process read first. A cardinality-one
//! assertion of a number is a no-op only over that number: asserting `1`
//! over a stored `1.5` writes it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::{Context as _, Result};
use dialog_query::Value;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :a/f :the xyz.a/f :as float)
(concept :d/f :the xyz.d/f :as float)
(concept :a/any :the xyz.a/any :as any)"#;

/// The subjects of `rows`, each once.
fn subjects(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| {
            row.trim_start_matches(['(', '['])
                .split_whitespace()
                .next()
                .map(str::to_string)
        })
        .collect()
}

fn set(subjects: &[&str]) -> BTreeSet<String> {
    subjects.iter().map(|subject| subject.to_string()).collect()
}

/// A notebook holding [`CLAIMS`] and each `(the, of, is)` written through
/// the engine's own spelling, as a peer's facts arrive.
async fn notebook(facts: &[(&str, &str, Value)]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(CLAIMS).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut statements = Vec::new();
    for (the, of, is) in facts {
        statements.push(dialog_query::AttributeStatement {
            the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
                the.to_string(),
            )?),
            of: of.parse::<dialog_query::Entity>()?,
            is: is.clone(),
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
    Ok(notebook)
}

/// The facts: under `:a/f` the float `1.0`, a peer's natural `1`, `1.5`,
/// `-1.0` and `2.0`; under `:a/any` the same entities' numbers, one of
/// them a fraction where `:a/f` holds a whole one.
fn facts() -> Vec<(&'static str, &'static str, Value)> {
    use Value::{Float, SignedInt, UnsignedInt};
    vec![
        ("xyz.a/f", "x:1", Float(1.0)),
        ("xyz.a/any", "x:1", UnsignedInt(1)),
        ("xyz.a/f", "x:2", UnsignedInt(1)),
        ("xyz.a/any", "x:2", Float(1.0)),
        ("xyz.a/f", "x:3", Float(1.5)),
        ("xyz.a/any", "x:3", Float(1.5)),
        ("xyz.a/f", "x:4", Float(-1.0)),
        ("xyz.a/any", "x:4", SignedInt(-1)),
        ("xyz.a/f", "x:5", Float(1.0)),
        ("xyz.a/any", "x:5", Float(1.5)),
        ("xyz.a/f", "x:6", Float(2.0)),
        ("xyz.a/any", "x:6", UnsignedInt(2)),
    ]
}

/// Each read answers the entities holding the number it names, by value.
fn reads() -> Vec<(&'static str, &'static [&'static str])> {
    vec![
        ("(?p :a/f 1)", &["x:1", "x:2", "x:5"]),
        ("(?p :a/f 1.0)", &["x:1", "x:2", "x:5"]),
        ("(?p :a/f ?v) (?v = 1)", &["x:1", "x:2", "x:5"]),
        ("(?p :a/f ?v) (1 = ?v)", &["x:1", "x:2", "x:5"]),
        ("(?p :a/f -1)", &["x:4"]),
        ("(?p :a/any 1)", &["x:1", "x:2"]),
        ("(?p :a/any 1.0)", &["x:1", "x:2"]),
        ("(?p :a/any 1.5)", &["x:3", "x:5"]),
        (
            "(?p :a/any ?v) (?p :a/f ?v)",
            &["x:1", "x:2", "x:3", "x:4", "x:6"],
        ),
    ]
}

/// A number written in a read, or tied to the variable a read reads,
/// answers the entities that hold that number, in every form: a stored
/// `1.5` is no `1`. Before, `(select (?p :a/f 1))` answered `x:3` too, and
/// reported its `1.5` as `1` (#1145).
#[dialog_common::test]
async fn it_reads_a_number_in_a_read_by_its_value_in_every_form() -> Result<()> {
    let mut wrong = Vec::new();
    for (at, (body, expected)) in reads().into_iter().enumerate() {
        let expected = set(expected);
        let mut notebook = notebook(&facts()).await?;
        let (rows, _) = notebook.submit(&asking(body)).await?;
        let selected = subjects(&rows);
        if selected != expected {
            wrong.push(format!("(select {body}): {selected:?}"));
        }
        for (install, read) in [
            (
                format!(
                    "(concept :d{at}/v :the xyz.d{at}/v :as any)\n(rule (deduce (?p :d{at}/v ?p)) {body})"
                ),
                format!("(select (?p :d{at}/v ?q))"),
            ),
            (
                format!(
                    "(concept :c{at}/k :the demo.c{at}/k :as {{:x entity}})
                         (rule (deduce (?p :c{at}/k {{:x ?p}})) {body})"
                ),
                format!("(select (?p :c{at}/k {{:x ?q}}))"),
            ),
        ] {
            match notebook.submit(&install).await {
                Ok((_, said)) if said.iter().all(|said| said.refusal.is_none()) => {}
                other => {
                    wrong.push(format!("{install}: {:?}", other.map(|(_, said)| said)));
                    continue;
                }
            }
            let (rows, _) = notebook.submit(&read).await?;
            let answered = subjects(&rows);
            if answered != expected {
                wrong.push(format!("{install}: {answered:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A rule whose body writes `1` in a float read and the rule writing
/// `1.0` there are one rule, by identity, and answer alike, whichever
/// is installed and in whichever order (#1145).
#[dialog_common::test]
async fn it_answers_one_rule_alike_in_each_spelling_of_its_number() -> Result<()> {
    let rule = |number: &str| {
        format!(
            "(concept :h/v :the xyz.h/v :as any)\n(rule (deduce (?p :h/v ?p)) (?p :a/f {number}))"
        )
    };
    for order in [["1", "1.0"], ["1.0", "1"]] {
        let mut notebook = notebook(&facts()).await?;
        for number in order {
            let (_, said) = notebook.submit(&rule(number)).await?;
            assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
            let (rows, _) = notebook.submit("(select (?p :h/v ?q))").await?;
            assert_eq!(
                subjects(&rows),
                set(&["x:1", "x:2", "x:5"]),
                "{order:?}, after {number}"
            );
        }
    }
    Ok(())
}

/// A number tied to what an `=` takes out of a record, a list or a form
/// is compared by its value in each form of a rule, as one read by a fact is.
#[dialog_common::test]
async fn it_compares_a_number_taken_out_of_a_value_by_its_value() -> Result<()> {
    let held = |number: &str| {
        format!(
            "(assert (x:{0} :a/any {{:n {number}}})) (assert (y:{0} :a/any [{number} \"b\"]))
             (assert (z:{0} :a/any '(app/f {number})))",
            number.replace('.', "-")
        )
    };
    for (pattern, of) in [("{:n ?n}", "x"), ("[?n _]", "y"), ("`(app/f ?n)", "z")] {
        for number in ["1", "1.0"] {
            for premises in [
                format!("(?p :a/any ?r) (?r = {pattern}) (?n = {number})"),
                format!("(?p :a/any {pattern}) (?n = {number})"),
            ] {
                for rule in [
                    format!("(rule (deduce (?p :d/f 7)) {premises})"),
                    format!("(deduce {{:when #{{{premises}}} :assert #{{(?p :d/f 7)}}}})"),
                ] {
                    let mut notebook = notebook(&[]).await?;
                    for number in ["1", "1.0", "1.5"] {
                        notebook.submit(&held(number)).await?;
                    }
                    notebook.submit(&rule).await?;
                    let (rows, _) = notebook.submit("(select (?p :d/f ?v))").await?;
                    let expected = [format!("{of}:1"), format!("{of}:1-0")];
                    let expected = expected.iter().map(String::as_str).collect::<Vec<_>>();
                    assert_eq!(subjects(&rows), set(&expected), "{rule}");
                }
            }
        }
    }
    Ok(())
}

/// What a `coalesce` gives is compared by an `=` whatever type its fallback is
/// of: with a constant of another type in its place the engine refuses it, so
/// the `=` stays.
#[dialog_common::test]
async fn it_compares_what_coalesce_gives_with_any_constant() -> Result<()> {
    let claims =
        "(concept :c/opt :the xyz.c/opt :as (option any)) (concept :c/go :the xyz.c/go :as any) (concept :c/got :the xyz.c/got :as any)
        (concept :c/b :the xyz.c/b :as any)
        (assert (t:1 :c/b 1 :c/opt 3)) (assert (t:2 :c/b 1 :c/opt 'foo/bar)) (assert (t:3 :c/b 1))";
    for (fallback, constant, found) in [
        ("0", "3", "t:1"),
        ("0", "3.0", "t:1"),
        ("0.5", "3", "t:1"),
        ("-1", "3", "t:1"),
        ("0", "0.0", "t:3"),
        ("\"x\"", "'foo/bar", "t:2"),
        ("'foo/baz", "'foo/bar", "t:2"),
        ("0", "'foo/bar", "t:2"),
    ] {
        for body in [
            format!("({{:source ?a :fallback {fallback}}} coalesce ?w) (?w = {constant})"),
            format!(
                "({{:source ?a :fallback ?f}} coalesce ?w) (?f = {fallback}) ({constant} = ?w)"
            ),
        ] {
            let body = format!("(?t :c/b ?b) (?t :c/opt (option ?a)) {body}");
            for (rule, ask) in [
                (
                    format!("(rule (deduce (?t :c/got* true)) {body})"),
                    "(select (?t :c/got* _))",
                ),
                (
                    format!("(deduce {{:when #{{{body}}} :assert #{{(?t :c/got* true)}}}})"),
                    "(select (?t :c/got* _))",
                ),
                (
                    format!(
                        "(induce {{:when #{{{body} (unless (?t :c/got* _))}} :assert #{{(?t :c/got* true)}}}})"
                    ),
                    "(select (?t :c/got* _))",
                ),
                (
                    format!("(rule (_ :c/go! _) {body} (assert (?t :c/got* true)))"),
                    "(select (?t :c/got* _))",
                ),
                (String::new(), &*format!("(select [?t ?b] {body})")),
            ] {
                let mut notebook = notebook(&[]).await?;
                notebook.submit(claims).await?;
                notebook.submit(&rule).await?;
                notebook
                    .submit("(assert (t:1 :c/b 2)) (assert (t:2 :c/b 2)) (assert (t:3 :c/b 2))")
                    .await?;
                notebook.submit("(assert (g:1 :c/go! 1))").await?;
                let (rows, _) = notebook.submit(ask).await?;
                assert_eq!(subjects(&rows), set(&[found]), "{rule} {ask}");
            }
        }
    }
    Ok(())
}

/// Asserting a number into a cardinality-one cell holding that number in
/// another type changes nothing (the integer `1` over a stored `1.0`),
/// and asserting it over another number replaces it (the `1` over a
/// stored `1.5`, which the integer lens read as `1`, and so took for a
/// no-op, before #1145).
#[dialog_common::test]
async fn it_asserts_a_number_over_another_and_not_over_itself() -> Result<()> {
    let mut notebook = notebook(&facts()).await?;
    let (_, said) = notebook
        .submit("(assert (x:1 :a/f 1))\n(assert (x:3 :a/f 1))")
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let (held, _) = notebook.submit("(select (x:1 :a/f ?v))").await?;
    assert_eq!(held, vec!["(x:1 :a/f 1.0)".to_string()]);
    let (replaced, _) = notebook.submit("(select (x:3 :a/f ?v))").await?;
    // The float claim reads the written `1` as `1.0`; before #1145 the
    // cell kept its `1.5`.
    assert_eq!(replaced, vec!["(x:3 :a/f 1.0)".to_string()]);
    Ok(())
}

/// A cell reads the number written to it last and no other (#1463): a whole
/// number written over a fraction above it is written, each of the two is
/// found by its value only while the cell reads it, and what `=` finds and
/// what `unless` leaves out are each other's rest.
#[dialog_common::test]
async fn it_reads_the_number_written_last_and_no_other() -> Result<()> {
    let pairs = [
        ("1", "1.5"),
        ("2", "2.5"),
        ("0", "0.5"),
        ("7", "7.25"),
        ("-1", "-1.5"),
        ("-2", "-2.5"),
        ("3", "2.5"),
    ];
    for claim in ["any", "float"] {
        for (whole, fraction) in pairs {
            for (first, last) in [(whole, fraction), (fraction, whole)] {
                let context = format!("{claim}: {first}, then {last}");
                let mut notebook = Notebook::open().await?;
                for line in [
                    format!("(concept :c/v :the xyz.c/v :as {claim})"),
                    format!("(assert (t:1 :c/v {first}))"),
                    format!("(assert (t:1 :c/v {last}))"),
                ] {
                    let (_, said) = notebook.submit(&line).await?;
                    assert!(said.iter().all(|it| it.refusal.is_none()), "{said:?}");
                }
                let read = match claim == "float" && last == whole {
                    true => format!("{last}.0"),
                    false => last.to_string(),
                };
                let (rows, _) = notebook.submit("(select (?t :c/v ?v))").await?;
                assert_eq!(rows, vec![format!("(t:1 :c/v {read})")], "{context}");
                for number in [first, last] {
                    let found = number == last;
                    for (select, holds) in [
                        (format!("(select (?t :c/v {number}))"), found),
                        (
                            format!("(select [?t ?v] (?t :c/v ?v) (?v = {number}))"),
                            found,
                        ),
                        (
                            format!("(select [?t ?v] (?t :c/v ?v) (unless (?v = {number})))"),
                            !found,
                        ),
                    ] {
                        let (rows, _) = notebook.submit(&select).await?;
                        let expected = if holds { set(&["t:1"]) } else { set(&[]) };
                        assert_eq!(subjects(&rows), expected, "{context}: {select}");
                    }
                }
            }
        }
    }
    Ok(())
}

/// A rule joins two numbers where they are one, not where they share a whole
/// part (#1463).
#[dialog_common::test]
async fn it_joins_no_whole_number_with_a_fraction_above_it() -> Result<()> {
    for (one, other, joins) in [
        ("2", "2.5", false),
        ("0", "0.5", false),
        ("7", "7.25", false),
        ("2", "2.0", true),
        ("2.5", "2.5", true),
    ] {
        for body in [
            "(?s :c/one ?a) (?t :c/two ?a)",
            "(?t :c/two ?a) (?s :c/one ?a)",
        ] {
            let mut notebook = Notebook::open().await?;
            for line in [
                "(concept :c/one :the xyz.c/one :as any)\n(concept :c/two :the xyz.c/two :as any)\n\
                 (concept :out/v :the xyz.out/v :as any)"
                    .to_string(),
                format!("(assert (s:1 :c/one {one}))\n(assert (t:1 :c/two {other}))"),
                format!("(rule (deduce (?t :out/v ?a)) {body})"),
            ] {
                let (_, said) = notebook.submit(&line).await?;
                assert!(said.iter().all(|it| it.refusal.is_none()), "{said:?}");
            }
            let (rows, _) = notebook.submit("(select (?t :out/v ?v))").await?;
            let expected = if joins { set(&["t:1"]) } else { set(&[]) };
            assert_eq!(subjects(&rows), expected, "{one}, {other}: {body}");
        }
    }
    Ok(())
}

/// Each join of a float read, an `any` read, an integer read and a
/// natural read concludes the same pairs whichever premise comes first
/// and whatever its variables are named, in a `deduce` and a `select`
/// alike: what a rule or a select does is a function of its identity,
/// which neither changes. A number written in a read is compared by its
/// value, and a variable another read bound is read through each read's
/// own type, a type reading `2.5` as `2` included, and a float reading
/// the natural 2^53 + 1 as 2^53, so neither read's place in the body
/// changes what the join holds of.
#[dialog_common::test]
async fn it_answers_each_join_alike_in_either_premise_order() -> Result<()> {
    use Value::{Float, SignedInt, UnsignedInt};
    let mut facts = facts();
    facts.extend([
        ("xyz.a/any", "x:7", Float(2.5)),
        // A float reads the natural 2^53 + 1 as the float 2^53.
        ("xyz.a/any", "x:8", UnsignedInt(9_007_199_254_740_993)),
        ("xyz.a/f", "x:8", Float(9_007_199_254_740_992.0)),
        ("xyz.a/any", "x:9", Float(4.3)),
        ("xyz.a/f", "z:9", Float(4.3)),
        // A float reads a decimal as its nearest float.
        ("xyz.a/any", "x:10", Value::Decimal("0.1".parse()?)),
        ("xyz.a/f", "z:10", Float(0.1)),
        (
            "xyz.a/any",
            "x:11",
            Value::Decimal("9007199254740993".parse()?),
        ),
        ("xyz.a/f", "z:11", Float(9_007_199_254_740_992.0)),
        ("xyz.r/i", "y:1", SignedInt(2)),
        ("xyz.r/i", "y:2", SignedInt(1)),
        ("xyz.r/i", "y:3", SignedInt(-1)),
        ("xyz.r/n", "z:1", UnsignedInt(1)),
        ("xyz.r/n", "z:2", UnsignedInt(2)),
    ]);
    let joins = [
        ("(?p :a/any ?v)", "(?q :r/i ?v)"),
        ("(?p :a/f ?v)", "(?q :r/i ?v)"),
        ("(?p :a/any ?v)", "(?q :a/f ?v)"),
        ("(?p :a/f ?v)", "(?q :r/n ?v)"),
        ("(?p :a/any ?v)", "(?q :r/n ?v)"),
        ("(?p :a/f ?v)", "(?q :a/f ?w) (?v = ?w)"),
    ];
    let mut wrong = Vec::new();
    for (at, (first, second)) in joins.into_iter().enumerate() {
        let mut notebook = notebook(&facts).await?;
        let (_, said) = notebook
            .submit(
                "(concept :r/i :the xyz.r/i :as integer)\n(concept :r/n :the xyz.r/n :as natural)",
            )
            .await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        let renamed = |premise: &str| {
            premise
                .replace("?p", "?subject")
                .replace("?q", "?other")
                .replace("?v", "?n")
                .replace("?w", "?m")
        };
        let mut answers = Vec::new();
        let mut selected = Vec::new();
        for (order, body, head) in [
            ("ab", format!("{first} {second}"), "?p :j/v* ?q"),
            ("ba", format!("{second} {first}"), "?p :j/v* ?q"),
            (
                "rab",
                format!("{} {}", renamed(first), renamed(second)),
                "?subject :j/v* ?other",
            ),
            (
                "rba",
                format!("{} {}", renamed(second), renamed(first)),
                "?subject :j/v* ?other",
            ),
        ] {
            let head = head.replace(":j/v*", &format!(":j{at}{order}/v*"));
            let install = format!(
                "(concept :j{at}{order}/v :the xyz.j{at}{order}/v :as any)\n(rule (deduce ({head})) {body})"
            );
            let (_, said) = notebook.submit(&install).await?;
            assert!(
                said.iter().all(|said| said.refusal.is_none()),
                "{install}: {said:?}"
            );
            let (rows, _) = notebook
                .submit(&format!("(select (?p :j{at}{order}/v* ?q))"))
                .await?;
            let mut rows: Vec<String> = rows
                .iter()
                .map(|row| row.replace(&format!(":j{at}{order}/v*"), ":j/v*"))
                .collect();
            rows.sort();
            answers.push(rows);
            // A select answers its first premise's rows: the subjects
            // the join holds of in that premise.
            let (rows, _) = notebook.submit(&asking(&body)).await?;
            selected.push(subjects(&rows));
        }
        // What the rules conclude, the same in every variant when the
        // check below holds: each `?p` and each `?q` the join holds of.
        let pairs = |at: usize| -> BTreeSet<String> {
            answers[0]
                .iter()
                .filter_map(|row| {
                    let row = row
                        .trim_start_matches(['(', '['])
                        .trim_end_matches([')', ']']);
                    let parts: Vec<&str> = row.split_whitespace().collect();
                    match at {
                        0 => parts.first().map(|part| part.to_string()),
                        _ => parts.last().map(|part| part.to_string()),
                    }
                })
                .collect()
        };
        let (left, right) = (pairs(0), pairs(1));
        let expected = [&left, &right, &left, &right];
        if answers.iter().any(|answer| *answer != answers[0]) {
            wrong.push(format!(
                "deduce {first} {second}: as written, reversed, renamed and both: {answers:?}"
            ));
        }
        if selected
            .iter()
            .zip(expected)
            .any(|(selected, expected)| selected != expected)
        {
            wrong.push(format!(
                "select {first} {second}: as written, reversed, renamed and both: {selected:?}, \
                 where the rules hold of {left:?} and {right:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// `coalesce` binds the value it chose, or meets a value another read
/// bound, by its number: a float `1.0` chosen meets the `1` a natural read
/// binds whichever premise runs first. The reversed body answered nothing.
#[dialog_common::test]
async fn it_coalesces_a_number_alike_in_either_premise_order() -> Result<()> {
    let coalesce = "({:source ?o :fallback 0} coalesce ?x)";
    for (chosen, met) in [(Value::Float(1.0), true), (Value::Float(1.5), false)] {
        let mut notebook = notebook(&[
            ("xyz.a/t", "a:1", Value::String("q".into())),
            ("xyz.a/f", "a:1", chosen.clone()),
            ("xyz.a/n", "a:1", Value::UnsignedInt(1)),
        ])
        .await?;
        let claims = "(concept :a/t :the xyz.a/t :as text)\n(concept :a/n :the xyz.a/n :as natural)\n\
                      (concept :h/v :the xyz.h/v :as any)\n(concept :h/w :the xyz.h/w :as any)";
        let read = "(?p :a/t ?t) (?p :a/f (option ?o))";
        for (head, body) in [
            (":h/v*", format!("{read} (?p :a/n ?x) {coalesce}")),
            (":h/w*", format!("{read} {coalesce} (?p :a/n ?x)")),
        ] {
            let rule = format!("{claims}\n(rule (deduce (?p {head} ?p)) {body})");
            let (_, said) = notebook.submit(&rule).await?;
            assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
            let (rows, _) = notebook.submit(&format!("(select (?p {head} ?p))")).await?;
            let expected = match met {
                true => set(&["a:1"]),
                false => BTreeSet::new(),
            };
            assert_eq!(subjects(&rows), expected, "{chosen:?}: {body}");
        }
    }
    Ok(())
}

/// A literal takes its type where it stands: written where a `float`
/// stands, `9007199254740993` is the float 2^53, in a write, a read, under
/// `unless`, for a concept's member and tied to a variable alike, and is
/// then met by what the read gives (#1592): a peer's natural 2^53 + 1 under
/// the claim reads as 2^53 too.
#[dialog_common::test]
async fn it_takes_a_literal_as_the_float_nearest_it_wherever_it_stands() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/f", "y:1", Value::Float(9_007_199_254_740_992.0)),
        ("xyz.a/f", "y:2", Value::UnsignedInt(9_007_199_254_740_993)),
        ("xyz.a/t", "y:1", Value::String("q".into())),
        ("xyz.a/t", "y:2", Value::String("q".into())),
        ("xyz.a/t", "y:3", Value::String("q".into())),
    ])
    .await?;
    let k = "9007199254740993";
    let (_, said) = notebook
        .submit(&format!(
            "(concept :a/t :the xyz.a/t :as text)\n\
             (assert (y:3 :a/f {k}))\n\
             (concept :c/member :the xyz.c/member :as {{:n float}})\n\
             (rule (deduce (?p :c/member {{:n ?n}})) (?p :a/f ?n))\n\
             (concept :c/untyped :the xyz.c/untyped :as {{:n any}})\n\
             (rule (deduce (?p :c/untyped {{:n ?n}})) (?p :a/f ?n))"
        ))
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");

    let every = set(&["y:1", "y:2", "y:3"]);
    let none = set(&[]);
    let mut wrong = Vec::new();
    for (at, (body, expected)) in [
        (format!("(?p :a/f {k})"), &every),
        (format!("(?p :a/t ?t) (unless (?p :a/f {k}))"), &none),
        // A member meets what the concept concluded, and its `float` read
        // concludes 2^53 of each.
        (format!("(?p :c/member {{:n {k}}})"), &every),
        // Under a claim of `any` the member has no type to take the literal as.
        (format!("(?p :c/untyped {{:n {k}}})"), &none),
        ("(?p :c/untyped {:n 9007199254740992})".into(), &every),
        // What a `float` read gives of each is 2^53.
        (format!("(?p :a/f ?v) (?v = {k})"), &every),
    ]
    .into_iter()
    .enumerate()
    {
        let (_, said) = notebook
            .submit(&format!(
                "(concept :d{at}/v :the xyz.d{at}/v :as any)\n(deduce {{:when #{{{body}}} :assert #{{(?p :d{at}/v* ?p)}}}})\n\
                 (concept :c{at}/k :the demo.c{at}/k :as {{:x entity}})
                 (rule (deduce (?p :c{at}/k {{:x ?p}})) {body})"
            ))
            .await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        for (read, expected) in [
            (asking(&body), expected),
            (format!("(select (?p :d{at}/v* ?q))"), expected),
            (format!("(select (?p :c{at}/k {{:x ?q}}))"), expected),
        ] {
            let found = subjects(&notebook.submit(&read).await?.0);
            if found != *expected {
                wrong.push(format!("{body} by {read}: {found:?}, not {expected:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A decimal beside a float it is not, `0.10000000000000000001` and `0.1`: a
/// `float` reads both as `0.1`, so the constant `0.1` finds both, as a join
/// of the two reads does, in every premise order.
#[dialog_common::test]
async fn it_reads_a_decimal_as_the_float_nearest_it_in_every_premise_order() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/f", "z:1", Value::Float(0.1)),
        (
            "xyz.a/f",
            "z:2",
            Value::Decimal("0.10000000000000000001".parse()?),
        ),
        ("xyz.a/t", "z:1", Value::Float(0.1)),
        ("xyz.a/t", "z:2", Value::Float(0.1)),
    ])
    .await?;
    let (_, said) = notebook
        .submit("(concept :a/t :the xyz.a/t :as float)")
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let both = set(&["z:1", "z:2"]);
    for (at, (first, second)) in [
        ("(?p :a/f 0.1)", "(?p :a/t ?v)"),
        ("(?p :a/f ?v)", "(?p :a/t ?v)"),
    ]
    .into_iter()
    .enumerate()
    {
        for (order, body) in [
            ("ab", format!("{first} {second}")),
            ("ba", format!("{second} {first}")),
        ] {
            let name = format!("j{at}{order}");
            let (_, said) = notebook
                .submit(&format!(
                    "(concept :{name}/v :the xyz.{name}/v :as any)\n\
                     (rule (deduce (?p :{name}/v* ?p)) {body})\n\
                     (concept :{name}/k :the xyz.{name}/k :as {{:x entity}})
                     (rule (deduce (?p :{name}/k {{:x ?p}})) {body})"
                ))
                .await?;
            assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
            for read in [
                asking(&body),
                format!("(select (?p :{name}/v* ?q))"),
                format!("(select (?p :{name}/k {{:x ?q}}))"),
            ] {
                let found = subjects(&notebook.submit(&read).await?.0);
                assert_eq!(found, both, "{body} by {read}");
            }
        }
    }
    Ok(())
}

/// A concept that ties a literal to a `float` read concludes the float the
/// read gives, the 2^53 stored, as a `deduce` of its body does (#1281). A
/// `coalesce` that falls back to the literal is not taken so, yet: it gives
/// the number as written, which is not the 2^53 stored.
#[dialog_common::test]
async fn it_concludes_the_float_a_concept_reads_and_a_fallback_as_written() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/f", "y:1", Value::Float(9_007_199_254_740_992.0)),
        ("xyz.a/t", "y:2", Value::String("q".into())),
    ])
    .await?;
    let k = "9007199254740993";
    let (_, said) = notebook
        .submit(&format!(
            "(concept :a/t :the xyz.a/t :as text)\n(concept :h/v :the xyz.h/v :as any)\n\
             (concept :k/d :the xyz.k/d :as {{:x entity :v any}})\n\
             (rule (deduce (?p :k/d {{:x ?p :v ?v}})) (?p :a/f ?v) (?v = {k}))\n\
             (deduce {{:when #{{(?p :a/f ?v) (?v = {k})}} :assert #{{(?p :h/v* ?v)}}}})"
        ))
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let fallback =
        format!("(?p :a/t ?t) (?p :a/f (option ?o)) ({{:source ?o :fallback {k}}} coalesce ?x)");
    let mut wrong = Vec::new();
    for (body, expected) in [
        ("(?p :h/v* 9007199254740992)".to_string(), set(&["y:1"])),
        ("(?p :h/v* ?n) (?q :a/f ?n)".to_string(), set(&["y:1"])),
        (format!("(?p :k/d {{:v {k}}})"), set(&[])),
        ("(?p :k/d {:v 9007199254740992})".to_string(), set(&["y:1"])),
        ("(?p :k/d {:v ?n}) (?q :a/f ?n)".to_string(), set(&["y:1"])),
        (fallback.clone(), set(&["y:2"])),
        (format!("{fallback} (?q :a/f ?x)"), set(&[])),
    ] {
        let (rows, said) = notebook.submit(&asking(&body)).await?;
        let refused: Vec<_> = said
            .iter()
            .filter_map(|said| said.refusal.as_ref())
            .collect();
        let found = subjects(&rows);
        if found != expected || !refused.is_empty() {
            wrong.push(format!("{body}: {rows:?}, not {expected:?}, {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A number written under `float` finds itself alone, not the float next to
/// it, in what is stored and in what a rule concludes of it.
#[dialog_common::test]
async fn it_finds_the_float_written_and_none_beside_it() -> Result<()> {
    let beside = 0.1f64.next_up();
    let mut notebook = notebook(&[
        ("xyz.a/f", "x:1", Value::Float(0.1)),
        ("xyz.a/f", "x:2", Value::Float(beside)),
        ("xyz.a/f", "x:3", Value::Float(0.2)),
    ])
    .await?;
    let copied = "(rule (deduce (?p :d/f ?v)) (?p :a/f ?v))";
    let (_, said) = notebook.submit(copied).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    for relation in [":a/f", ":d/f"] {
        for (number, found) in [(0.1, "x:1"), (beside, "x:2")] {
            let read = format!("(select (?p {relation} {number:?}))");
            let (rows, _) = notebook.submit(&read).await?;
            assert_eq!(subjects(&rows), set(&[found]), "{read}");
        }
    }
    Ok(())
}

/// A `natural` and a `float` meet where the number each reads is one number,
/// whichever premise is written first: 2^53 + 1 is not the 2^53 of a float
/// beside it, and neither number is concluded from the two. (The order the
/// planner runs them in is forced in `written_number_tests`, in the engine.)
#[dialog_common::test]
async fn it_joins_no_natural_with_the_float_nearest_it_through_an_entity() -> Result<()> {
    let premises = ["(c:3 :c/f ?n)", "(c:3 :c/on ?c)", "(?c :c/n ?n)"];
    for (natural, rows) in [
        ("9007199254740993", vec![]),
        ("9007199254740992", vec!["(c:3 :r/k* 9007199254740992)"]),
    ] {
        for [a, b, c] in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let body = format!("{} {} {}", premises[a], premises[b], premises[c]);
            let mut notebook = Notebook::open().await?;
            for line in [
                "(concept :c/n :the mt.c/n :as natural)\n(concept :c/f :the mt.c/f :as float)\n\
                 (concept :c/on :the mt.c/on :as entity)\n(concept :r/k :the mt.r/k :as natural)"
                    .to_string(),
                format!(
                    "(assert (c:3 :c/n {natural}))\n(assert (c:3 :c/f 9007199254740992.0))\n\
                     (assert (c:3 :c/on c:3))"
                ),
                format!("(rule (deduce (?c :r/k* ?n)) {body})"),
            ] {
                let (_, said) = notebook.submit(&line).await?;
                assert!(said.iter().all(|it| it.refusal.is_none()), "{said:?}");
            }
            let (found, _) = notebook.submit("(select (?c :r/k* ?v))").await?;
            assert_eq!(found, rows, "{natural}: {body}");
        }
    }
    Ok(())
}

/// `max` and `min` over a relation of `any` rank a whole number beside a
/// fraction alike whether a rule derives the relation from itself or not, in
/// a rule and a live query of it, and one rule that asks for both answers
/// nothing where they are two numbers. A select that picks of a relation on
/// a cycle is refused such a pair still (#1562).
#[dialog_common::test]
async fn it_ranks_a_whole_number_beside_a_fraction_on_a_cycle_too() -> Result<()> {
    let mut wrong = Vec::new();
    for (low, high) in [
        ("2", "2.5"),
        ("2", "3"),
        ("-1", "2"),
        ("-1", "-0.5"),
        ("-1.5", "-1"),
        ("2.5", "3"),
        ("2.5", "8.5"),
    ] {
        for (first, second) in [(low, high), (high, low)] {
            for cycle in [false, true] {
                for typed in ["any", "float"] {
                    if typed == "float" && [low, high].iter().any(|it| !it.contains('.')) {
                        continue;
                    }
                    let mut notebook = Notebook::open().await?;
                    let mut lines = vec![format!(
                        "(concept :k/r :the mn.k/r :as {typed})\n(concept :c/up :the mn.c/up :as entity)\n\
                         (concept :o/e :the mn.o/e :as any)\n(concept :o/max :the mn.o/max :as any)\n\
                         (concept :o/min :the mn.o/min :as any)"
                    )];
                    if cycle {
                        lines.push(
                            "(rule (deduce (?x :k/r* ?v)) (?x :c/up* ?y) (?y :k/r* ?v))".into(),
                        );
                    }
                    lines.extend([
                        "(rule (deduce (?x :o/e* ?v)) (?x :k/r* ?each) (?v = (max ?each)) (?w = (min ?each)) (?v = ?w))"
                            .into(),
                        "(rule (deduce (?x :o/max* ?v)) (?x :k/r* ?v-each) (?v = (max ?v-each)))".into(),
                        "(rule (deduce (?x :o/min* ?v)) (?x :k/r* ?v-each) (?v = (min ?v-each)))".into(),
                        format!("(assert (p:1 :k/r* {first}))"),
                    ]);
                    for line in lines {
                        let (_, said) = notebook.submit(&line).await.context(line)?;
                        assert!(said.iter().all(|it| it.refusal.is_none()), "{said:?}");
                    }
                    let greatest = notebook.select("(select (?x :o/max* ?v))")?;
                    let mut live = notebook.branch.subscribe(greatest.select.clone());
                    if let Err(error) = live.poll(&notebook.operator).await {
                        wrong.push(format!("cycle: {cycle}: first poll: {error}"));
                    }
                    notebook
                        .submit(&format!("(assert (p:1 :k/r* {second}))"))
                        .await
                        .context("the second")?;
                    let at = format!("{first} and {second}, {typed}, cycle: {cycle}");
                    for (select, row) in [
                        ("(select (?x :o/e* ?v))", None),
                        (
                            "(select (?x :o/max* ?v))",
                            Some(format!("(p:1 :o/max* {high})")),
                        ),
                        (
                            "(select (?x :o/min* ?v))",
                            Some(format!("(p:1 :o/min* {low})")),
                        ),
                        (
                            "(select {:x ?x :v (max ?v)} (?x :k/r* ?v))",
                            Some(format!("{{:x p:1 :v {high}}}")),
                        ),
                        (
                            "(select {:x ?x :v (min ?v)} (?x :k/r* ?v))",
                            Some(format!("{{:x p:1 :v {low}}}")),
                        ),
                    ] {
                        if cycle && select.contains(":k/r* ?v") {
                            continue;
                        }
                        let found = notebook.submitted(select).await.map(|(rows, _)| rows);
                        let expected: Vec<String> = row.into_iter().collect();
                        if !matches!(&found, Ok(found) if *found == expected) {
                            wrong.push(format!("{at}: {select}: {found:?}, not {expected:?}"));
                        }
                    }
                    let polled = live.poll(&notebook.operator).await;
                    if polled.is_err() || live.results().len() != 1 {
                        wrong.push(format!("{at}: live: {} rows", live.results().len()));
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}
