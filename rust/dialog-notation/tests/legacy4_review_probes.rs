//! The fourth legacy re-review's probes: every arithmetic formula under
//! `unless` is the exact complement of the same formula outside it over
//! operands read as each number type and as `any` (a number, text,
//! nothing) and divisors that are a whole zero, a float zero, a `-0.0`, an
//! infinity and text; the edges of the `Unsupported` refusal of
//! a quotient under `unless`; the zeros as one number in every comparison;
//! a variable read by several claims; and arithmetic of what holds no
//! number, written out, read, bound by `=` and lifted from an infix form.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};
use dialog_query::Value;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The number types an operand is read as.
const KINDS: [&str; 4] = ["n", "i", "f", "any"];

const CLAIMS: &str = r#"
(concept :a/n :the xyz.a/n :as natural)
(concept :a/i :the xyz.a/i :as integer)
(concept :a/f :the xyz.a/f :as float)
(concept :a/f2 :the xyz.a/f2 :as float)
(concept :a/any :the xyz.a/any :as any)
(concept :b/n :the xyz.b/n :as natural)
(concept :b/i :the xyz.b/i :as integer)
(concept :b/f :the xyz.b/f :as float)
(concept :b/any :the xyz.b/any :as any)
(concept :r/f :the xyz.r/f :as float)
(concept :r/n :the xyz.r/n :as natural)
(concept :r/any :the xyz.r/any :as any)
(concept :t/t :the xyz.t/t :as text)
(concept :dst/any :the xyz.dst/any :as any)
(concept :dst/f :the xyz.dst/f :as float)
(concept :dst/f2 :the xyz.dst/f2 :as float)
(concept :dst/n :the xyz.dst/n :as natural)
(concept :dst/n8 :the xyz.dst/n8 :as natural8)
(concept :app/page :the xyz.app/page :as {:html any})"#;

/// The refusals of `document` checked after [`CLAIMS`].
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

/// The subjects of `rows`, each once.
fn subjects(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| {
            row.trim_start_matches(['(', '['])
                .split([' ', ']'])
                .next()
                .map(str::to_string)
        })
        .collect()
}

/// Write each `(the, of, is)` through the engine's own spelling in one
/// transaction, as a peer's facts arrive, past the checked claims.
async fn planted(notebook: &Notebook, facts: &[(String, String, Value)]) -> Result<()> {
    let mut statements = Vec::new();
    for (the, of, is) in facts {
        statements.push(dialog_query::AttributeStatement {
            the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
                the.clone(),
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
    Ok(())
}

/// Whether `submitted`, what [`Notebook::submit`] gave back, is the
/// refusal at the check of a form the narrowing of 2026-12-16 refuses
/// (the maintainer: "Approve narrowing"), or the ruling on a quotient
/// under `unless`: `Error::Unsupported`.
fn unsupported<T>(submitted: &Result<T>) -> bool {
    matches!(
        submitted
            .as_ref()
            .err()
            .and_then(|error| error.downcast_ref::<Error>()),
        Some(Error::Unsupported(_))
    )
}

/// The dividends and other first operands planted.
fn firsts() -> Vec<Value> {
    vec![
        Value::UnsignedInt(3),
        Value::UnsignedInt(0),
        Value::SignedInt(-3),
        Value::Float(2.5),
        Value::Float(0.1),
        Value::Float(-1e-50),
        Value::String("a".into()),
    ]
}

/// The divisors and other second operands planted: a whole zero, a float
/// zero, a `-0.0`, a peer's value close to it, an infinity, and numbers
/// that divide.
fn seconds() -> Vec<Value> {
    vec![
        Value::UnsignedInt(0),
        Value::SignedInt(0),
        Value::Float(0.0),
        Value::Float(-0.0),
        Value::Float(-1e-50),
        Value::Float(f64::INFINITY),
        Value::UnsignedInt(2),
        Value::Float(0.5),
        Value::String("b".into()),
    ]
}

/// A notebook holding, for each pair of a first and a second operand, an
/// entity reading the first through every `:a/…` claim and the second
/// through every `:b/…` claim, and `5` through `:r/f`, `:r/n` and
/// `:r/any`.
async fn operands() -> Result<Notebook> {
    let notebook = notebook(&[]).await?;
    let mut facts = Vec::new();
    for (i, first) in firsts().into_iter().enumerate() {
        for (j, second) in seconds().into_iter().enumerate() {
            let of = format!("e:{i}x{j}");
            for kind in KINDS {
                facts.push((format!("xyz.a/{kind}"), of.clone(), first.clone()));
                facts.push((format!("xyz.b/{kind}"), of.clone(), second.clone()));
            }
            for kind in ["f", "n", "any"] {
                facts.push((format!("xyz.r/{kind}"), of.clone(), Value::UnsignedInt(5)));
            }
        }
    }
    planted(&notebook, &facts).await?;
    Ok(notebook)
}

/// Whether `(query (deduce (my:row :my/row* premises)) (unless formula))` is exactly the complement
/// of `(query (deduce (my:row :my/row* premises)) formula)` among `(select premises)`; a mistake
/// is pushed to `wrong`.
async fn complement(
    notebook: &mut Notebook,
    premises: &str,
    formula: &str,
    wrong: &mut Vec<String>,
) -> Result<()> {
    let all = notebook.submit(&asking(premises)).await?;
    let positive = notebook
        .submit(&asking(&format!("{premises} {formula}")))
        .await;
    let negated = notebook
        .submit(&asking(&format!("{premises} (unless {formula})")))
        .await;
    // Refused both ways is no answer to compare; refused one way only is
    // a form `unless` accepts and the read outside it refuses, or back.
    let (positive, negated) = match (positive, negated) {
        (Ok(positive), Ok(negated)) => (positive, negated),
        (Err(_), Err(_)) => return Ok(()),
        (positive, negated) => {
            wrong.push(format!(
                "{premises} {formula}: refused one way: positive {:?}, unless {:?}",
                positive.err().map(|e| format!("{e:#}")),
                negated.err().map(|e| format!("{e:#}"))
            ));
            return Ok(());
        }
    };
    let refused =
        |said: &[dialog_notation::Diagnostic]| said.iter().any(|said| said.refusal.is_some());
    match (refused(&positive.1), refused(&negated.1)) {
        (false, false) => {}
        (true, true) => return Ok(()),
        _ => {
            wrong.push(format!(
                "{premises} {formula}: refused one way: positive {:?}, unless {:?}",
                positive.1, negated.1
            ));
            return Ok(());
        }
    }
    let (all, positive, negated) = (
        subjects(&all.0),
        subjects(&positive.0),
        subjects(&negated.0),
    );
    let both: Vec<_> = positive.intersection(&negated).collect();
    let neither: Vec<_> = all
        .iter()
        .filter(|subject| !positive.contains(*subject) && !negated.contains(*subject))
        .collect();
    if !both.is_empty() || !neither.is_empty() {
        wrong.push(format!(
            "{premises} {formula}: in both {both:?}, in neither {neither:?}"
        ));
    }
    Ok(())
}

/// Each formula of two operands under `unless` is the exact complement of
/// the same formula outside it, its operands read as natural, integer,
/// float and `any`, its divisor a whole zero, a float zero, `-0.0`, a value
/// close to it, an infinity, a number, or text, its result written out or a variable a premise binds.
#[dialog_common::test]
async fn it_negates_every_formula_of_two_operands_as_its_exact_complement() -> Result<()> {
    let mut notebook = operands().await?;
    let mut wrong = Vec::new();
    for (name, second) in [
        ("math-sum", "with"),
        ("math-difference", "subtract"),
        ("math-product", "times"),
        ("math-modulo", "by"),
        ("math-quotient", "by"),
    ] {
        for x in KINDS {
            for y in KINDS {
                let premises = format!("(?p :a/{x} ?x) (?p :b/{y} ?y) (?p :r/any ?r)");
                let mut results = vec!["5", "0", "0.0", "-0.0", "1.5", "3", "6"];
                if name != "math-quotient" {
                    results.push("?r");
                }
                for result in results {
                    let formula = format!("({{:of ?x :{second} ?y}} {name} {result})");
                    complement(&mut notebook, &premises, &formula, &mut wrong).await?;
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

/// Each formula of one operand under `unless` is the exact complement of
/// the same formula outside it, its operand read as each type.
#[dialog_common::test]
async fn it_negates_every_formula_of_one_operand_as_its_exact_complement() -> Result<()> {
    let mut notebook = operands().await?;
    let mut wrong = Vec::new();
    for name in ["math-floor", "math-round", "math-truncate"] {
        for x in KINDS {
            let premises = format!("(?p :a/{x} ?x) (?p :r/any ?r)");
            for result in ["2", "0", "0.0", "-0.0", "3", "-3", "?r"] {
                let formula = format!("({{:of ?x}} {name} {result})");
                complement(&mut notebook, &premises, &formula, &mut wrong).await?;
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

/// A formula under `unless` over a NaN and an infinity a quotient makes
/// is the exact complement of the same formula outside it.
#[dialog_common::test]
async fn it_negates_a_formula_of_a_nan_or_an_infinity_as_its_complement() -> Result<()> {
    let mut notebook = operands().await?;
    let mut wrong = Vec::new();
    for x in ["f", "any", "n"] {
        for y in ["f", "any"] {
            let premises =
                format!("(?p :a/{x} ?x) (?p :b/{y} ?y) ({{:of ?x :by ?y}} math-quotient ?q)");
            // A quotient of operands of two number types, or of an `any`
            // read, is refused at the check.
            if (x, y) != ("f", "f") {
                let refused = notebook.submit(&asking(&premises)).await;
                if !unsupported(&refused) {
                    wrong.push(format!("{premises}: {:?}", refused.map(|(rows, _)| rows)));
                }
                continue;
            }
            for formula in [
                "({:of ?q :with 1} math-sum 2)",
                "({:of ?q :times 0} math-product 0)",
                "({:of ?q :by 2} math-modulo 0)",
                "({:of ?q} math-floor 1)",
                "({:of ?q :by 2} math-quotient 1.5)",
                "({:of ?q :by ?q} math-quotient 1)",
            ] {
                complement(&mut notebook, &premises, formula, &mut wrong).await?;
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

/// `(unless ({:of ?x :by ?y} math-quotient ?r))` is the exact complement of
/// `({:of ?x :by ?y} math-quotient ?r)`, by a divisor written out or a
/// premise binds, whatever it holds.
#[dialog_common::test]
async fn it_negates_an_infix_quotient_by_unequal_as_its_complement() -> Result<()> {
    let mut notebook = operands().await?;
    let mut wrong = Vec::new();
    for x in ["n", "f", "any"] {
        for divisor in ["?y", "2", "0", "0.0"] {
            let premises = format!("(?p :a/{x} ?x) (?p :b/f ?y) (?p :r/f ?r)");
            let equal = notebook
                .submit(&asking(&format!(
                    "{premises} ({{:of ?x :by {divisor}}} math-quotient ?r)"
                )))
                .await;
            let unequal = notebook
                .submit(&asking(&format!(
                    "{premises} (unless ({{:of ?x :by {divisor}}} math-quotient ?r))"
                )))
                .await;
            // A quotient of a natural by a float, or of an `any` read, is
            // a mix of number types, refused at the check both ways; one
            // under `!=` by a divisor a premise binds is refused by the
            // ruling on a quotient under `unless`.
            let narrowed = x == "any" || (x == "n" && divisor == "?y");
            let ruled = divisor == "?y";
            // The `=` of a float quotient by a bound float divisor is
            // accepted and answers the rows whose quotient is `?r`, `5`:
            // only `2.5 / 0.5`.
            if x == "f" && divisor == "?y" {
                let found = equal
                    .as_ref()
                    .ok()
                    .filter(|(_, said)| said.iter().all(|said| said.refusal.is_none()));
                let expected: BTreeSet<String> = ["e:3x7".to_string()].into();
                if found.map(|(rows, _)| subjects(rows)) != Some(expected) {
                    wrong.push(format!(
                        "{premises} ({{:of ?x :by ?y}} math-quotient ?r): {:?}",
                        equal
                            .as_ref()
                            .map(|(rows, _)| rows)
                            .map_err(|e| format!("{e:#}"))
                    ));
                }
            }
            if narrowed || ruled {
                if (narrowed && !unsupported(&equal)) || !unsupported(&unequal) {
                    wrong.push(format!(
                        "{premises} / {divisor}: = {:?}, != {:?}",
                        equal.map(|(rows, _)| rows).map_err(|e| format!("{e:#}")),
                        unequal.map(|(rows, _)| rows).map_err(|e| format!("{e:#}"))
                    ));
                }
                continue;
            }
            let (equal, unequal) = match (equal, unequal) {
                (Ok(equal), Ok(unequal)) => (equal, unequal),
                (equal, unequal) => {
                    wrong.push(format!(
                        "{premises} / {divisor}: = {:?}, != {:?}",
                        equal.err().map(|e| format!("{e:#}")),
                        unequal.err().map(|e| format!("{e:#}"))
                    ));
                    continue;
                }
            };
            let all = subjects(&notebook.submit(&asking(&premises)).await?.0);
            let refused: Vec<_> = equal
                .1
                .iter()
                .chain(unequal.1.iter())
                .filter_map(|said| said.refusal.as_ref())
                .collect();
            if !refused.is_empty() {
                wrong.push(format!("{premises} / {divisor}: refused {refused:?}"));
                continue;
            }
            let (equal, unequal) = (subjects(&equal.0), subjects(&unequal.0));
            let both: Vec<_> = equal.intersection(&unequal).collect();
            let neither: Vec<_> = all
                .iter()
                .filter(|s| !equal.contains(*s) && !unequal.contains(*s))
                .collect();
            if !both.is_empty() || !neither.is_empty() {
                wrong.push(format!(
                    "{premises} / {divisor}: in both {both:?}, in neither {neither:?}"
                ));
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

/// The `Unsupported` refusal of a quotient under `unless` covers exactly
/// a divisor a premise binds of a result that is `_` or a variable, on
/// every path it can be written by, and refuses at the check with
/// nothing installed; every other quotient under `unless` is accepted.
#[dialog_common::test]
async fn it_refuses_exactly_the_quotients_unless_cannot_ask() -> Result<()> {
    let mut wrong = Vec::new();
    for (document, unsupported) in [
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :b/n ?y) (?p :r/n ?r) \
             (unless ({:of ?x :by ?y} math-quotient ?r)))",
            true,
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f ?x) (?p :b/f ?y) (unless ({:of ?x :by ?y} math-quotient _)))",
            true,
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :b/n ?y) (unless ({:of 6 :by ?y} math-quotient ?x)))",
            true,
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :b/n ?y) (?p :r/n ?r) (unless ({:of ?x :by ?y} math-quotient ?r)))",
            true,
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :b/n ?y) (unless ({:of ?x :by ?y} math-quotient 1.5)))",
            false,
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :b/n ?y) (unless ({:of ?x :by ?y} math-quotient -0.0)))",
            false,
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (unless ({:of ?x :by 2} math-quotient _)))",
            false,
        ),
        // A quotient is a float, so one into a natural is a mix of number
        // types, refused at the check (the maintainer, 2026-12-16,
        // "Approve narrowing").
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :r/n ?r) (unless ({:of ?x :by 2} math-quotient ?r)))",
            true,
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :r/n ?r) (unless ({:of ?x :by 0.0} math-quotient ?r)))",
            true,
        ),
    ] {
        let refused = refusals(document);
        let ok = if unsupported {
            matches!(refused.as_slice(), [Error::Unsupported(_)])
        } else {
            refused.is_empty()
        };
        if !ok {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    let mut notebook = notebook(&["(assert (x:1 :a/n 3)) (assert (x:1 :b/n 2))"]).await?;
    let submitted = notebook
        .submit(
            "(deduce {:when #{(?p :a/n ?x) (?p :b/n ?y) \
             (?r = 1.5) (unless ({:of ?x :by ?y} math-quotient ?r))}
                      :assert #{(?p :dst/any ?x)}})",
        )
        .await;
    let (rows, _) = notebook.submit("(?p :dst/any ?v)").await?;
    if !rows.is_empty() {
        wrong.push(format!("installed through `!=`: {submitted:?} {rows:?}"));
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A peer's `-0.0`, and a `-0.0` a formula makes of a `float` read, is the
/// number
/// zero in every comparison: `=` and `!=` of `0` and `0.0`, a pattern's
/// value, a join with a natural `0`, `unless` of a pattern, a rule body
/// and a formula's constant.
#[dialog_common::test]
async fn it_reads_every_negative_zero_as_zero_in_every_comparison() -> Result<()> {
    let mut notebook = notebook(&[]).await?;
    let mut wrong = Vec::new();
    for step in [
        "(rule (deduce (?p :dst/any ?v)) (?p :a/f2 ?v))",
        "(assert (z:1 :a/n 0))",
        "(assert (z:2 :r/f 0.0))",
    ] {
        if let Err(error) = notebook.submitted(step).await {
            wrong.push(format!("{step}: {error:#}"));
        }
    }
    planted(
        &notebook,
        &[
            ("xyz.a/f2".into(), "x:1".into(), Value::Float(-0.0)),
            ("xyz.a/f".into(), "x:1".into(), Value::Float(-0.0)),
            ("xyz.a/any".into(), "x:1".into(), Value::Float(-0.0)),
            ("xyz.a/f2".into(), "x:2".into(), Value::Float(0.5)),
            ("xyz.a/f".into(), "x:2".into(), Value::Float(0.5)),
            ("xyz.a/any".into(), "x:2".into(), Value::Float(0.5)),
        ],
    )
    .await?;
    let zero = |read: &str| (read.to_string(), vec!["x:1".to_string()]);
    let other = |read: &str| (read.to_string(), vec!["x:2".to_string()]);
    let mut cases = vec![
        zero("(?p :a/f2 0.0)"),
        zero("(?p :a/f2 0)"),
        zero("(?p :a/f2 -0.0)"),
        zero("(query (deduce (my:row :my/row* [?p ?v])) (?p :a/f2 ?v) (z:1 :a/n ?v))"),
        other("(query (deduce (my:row :my/row* [?p])) (?p :a/f2 _) (unless (?p :a/f2 0)))"),
        // A natural constant reads `0.5` through its lens as `0`, so the
        // `any` field is compared with `0.0` alone.
        zero("(?p :dst/any 0.0)"),
        zero("(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/any ?v) (?v = 0.0))"),
        other("(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/any ?v) (unless (?v = 0.0)))"),
        zero("(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/any ?v) (z:2 :r/f ?v))"),
        other("(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/any ?v) (unless (z:2 :r/f ?v)))"),
    ];
    // Reads the narrowing of 2026-12-16 refuses at the check (the
    // maintainer, "Approve narrowing"): arithmetic of an `any` read, and a
    // `float` product joined with a read of another number type.
    let mut narrowed: Vec<String> = Vec::new();
    for claim in ["f", "any"] {
        let made = format!("(?p :a/{claim} ?x) ({{:of ?x :times 0.0}} math-product ?z)");
        for (test, zeroes) in [
            ("(?z = 0)", true),
            ("(?z = 0.0)", true),
            ("(?z = -0.0)", true),
            ("(unless (?z = 0.0))", false),
            ("(?w = 0) (?z = ?w)", true),
            ("(z:2 :r/f ?z)", true),
            ("(unless (z:2 :r/f ?z))", false),
            ("({:of ?z :with 0} math-sum 0)", true),
            ("({:of ?z :with 0.0} math-sum 0.0)", true),
            ("(unless ({:of ?z :with 0} math-sum 0))", false),
        ] {
            let read = asking(&format!("{made} {test}"));
            if claim == "any" {
                narrowed.push(read);
                continue;
            }
            // Both rows make a zero of a product by 0.0; only x:1's is -0.0.
            let expected = if zeroes {
                vec!["x:1".to_string(), "x:2".to_string()]
            } else {
                vec![]
            };
            cases.push((read, expected));
        }
    }
    // A natural zero read joins a `-0.0` a formula makes of an `any` or a
    // `float` read, and `unless` of the same join is its complement.
    for claim in ["f", "any"] {
        let made = format!("(?p :a/{claim} ?x) ({{:of ?x :times 0.0}} math-product ?z)");
        narrowed.push(asking(&format!("{made} (z:1 :a/n ?z)")));
        let unless = asking(&format!("{made} (unless (z:1 :a/n ?z))"));
        match claim {
            "any" => narrowed.push(unless),
            _ => cases.push((unless, vec![])),
        }
    }
    for read in narrowed {
        let refused = notebook.submit(&read).await;
        if !unsupported(&refused) {
            wrong.push(format!("{read}: {:?}", refused.map(|(rows, _)| rows)));
        }
    }
    for (read, expected) in cases {
        match notebook.submitted(&read).await {
            Ok((rows, said)) => {
                let found: Vec<String> = subjects(&rows).into_iter().collect();
                if found != expected || said.iter().any(|said| said.refusal.is_some()) {
                    wrong.push(format!(
                        "{read}: {found:?} (expected {expected:?}) {said:?}"
                    ));
                }
            }
            Err(error) => wrong.push(format!("{read}: {error:#}")),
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

/// A float zero read from data divided by a float zero read from data,
/// NaN as IEEE-754 divides it, answers nothing, and every formula of it,
/// and `=` and `!=` of it, under `unless` keeps the row: no row is in
/// both or in neither. A rule concluding of it leaves every other read
/// answering.
#[dialog_common::test]
async fn it_answers_nothing_of_a_nan_and_keeps_the_row_under_unless() -> Result<()> {
    let mut notebook = notebook(&[]).await?;
    planted(
        &notebook,
        &[
            ("xyz.a/f".into(), "x:1".into(), Value::Float(0.0)),
            ("xyz.b/f".into(), "x:1".into(), Value::Float(0.0)),
            ("xyz.a/f".into(), "x:2".into(), Value::Float(1.0)),
            ("xyz.b/f".into(), "x:2".into(), Value::Float(2.0)),
        ],
    )
    .await?;
    let mut wrong = Vec::new();
    let premises = "(?p :a/f ?x) (?p :b/f ?y)";
    for (test, expected) in [
        ("({:of ?x :by ?y} math-quotient ?q)", vec!["x:2"]),
        ("({:of ?x :by ?y} math-quotient 0.5)", vec!["x:2"]),
        ("(unless ({:of ?x :by ?y} math-quotient 0.5))", vec!["x:1"]),
        (
            "(unless ({:of ?x :by ?y} math-quotient 7))",
            vec!["x:1", "x:2"],
        ),
        ("({:of ?x :by ?y} math-quotient ?q) (?q = ?q)", vec!["x:2"]),
        (
            "({:of ?x :by ?y} math-quotient ?q) ({:of ?y :by ?x} math-quotient ?s) (unless (?q = ?s))",
            vec!["x:2"],
        ),
    ] {
        let read = asking(&format!("{premises} {test}"));
        match notebook.submit(&read).await {
            Ok((rows, said)) => {
                let found: Vec<String> = subjects(&rows).into_iter().collect();
                if found != expected || said.iter().any(|said| said.refusal.is_some()) {
                    wrong.push(format!(
                        "{read}: {found:?} (expected {expected:?}) {said:?}"
                    ));
                }
            }
            Err(error) => wrong.push(format!("{read}: {error:#}")),
        }
    }
    let concluded = notebook
        .submit(
            "(rule (deduce (?p :dst/any ?q)) (?p :a/f ?x) (?p :b/f ?y) \
             ({:of ?x :by ?y} math-quotient ?q))",
        )
        .await;
    let read = notebook.submit("(?p :dst/any ?v)").await;
    let unrelated = notebook.submit("(?p :a/f ?v)").await;
    if concluded.is_err()
        || read
            .as_ref()
            .map(|r| subjects(&r.0).into_iter().collect::<Vec<_>>())
            .ok()
            != Some(vec!["x:2".to_string()])
        || unrelated.as_ref().map(|r| r.0.len()).ok() != Some(2)
    {
        wrong.push(format!(
            "a NaN concluded: {concluded:?} read {read:?} unrelated {unrelated:?}"
        ));
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A variable read by several claims holds what every one reads: a
/// peer's `0.1` read as `any` and as `float` joins with itself and with no
/// neighbour, and a literal compared with it answers it; `any` and `text`
/// into a natural field, three claims, and a concept's field are each
/// checked against every type.
#[dialog_common::test]
async fn it_types_a_variable_read_by_several_claims_by_all_of_them() -> Result<()> {
    let mut wrong = Vec::new();
    for (document, bound) in [
        (
            "(rule (deduce (?p :dst/n ?x)) (?p :a/any ?x) (?p :t/t ?x))",
            Some("text"),
        ),
        (
            "(rule (deduce (?p :dst/f2 ?x)) (?p :a/any ?x) (?p :a/f2 ?x) (?p :a/f ?x))",
            None,
        ),
        (
            "(rule (deduce (?p :dst/f2 ?x)) (?p :a/any ?x) (?p :a/f2 ?x))",
            None,
        ),
        (
            "(rule (deduce (?p :dst/any ?x)) (?p :a/n ?x) (?p :a/f2 ?x))",
            None,
        ),
    ] {
        let refused = refusals(document);
        let ok = match bound {
            Some(bound) => matches!(refused.as_slice(), [Error::Mistyped(m)] if m.bound == bound),
            None => refused.is_empty(),
        };
        if !ok {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    // Read as a natural and as an integer, the value is a natural (#1078),
    // which a natural field holds.
    let document = "(rule (deduce (?p :dst/n ?x)) (?p :a/any ?x) (?p :a/n ?x) (?p :a/i ?x))";
    let refused = refusals(document);
    if !refused.is_empty() {
        wrong.push(format!("{document}: {refused:?}"));
    }
    let concept = refusals(
        "(concept :c/v :the app.c/v :as {:x natural}) \
         (rule (deduce (?p :c/v {:x ?x})) (?p :a/any ?x) (?p :a/n ?x)) \
         (rule (deduce (?q :dst/n8 ?v)) (?q :c/v {:x ?v}))",
    );
    if !matches!(concept.as_slice(), [Error::Mistyped(m)] if m.bound == "natural") {
        wrong.push(format!(
            "a concept's field read as any and natural: {concept:?}"
        ));
    }
    let concept = refusals(
        "(concept :c/w :the app.c/w :as {:x natural}) (rule (deduce (?p :c/w {:x ?x})) (?p :a/n ?x)) \
         (rule (deduce (?q :dst/n8 ?v)) (?q :c/w {:x ?v}))",
    );
    if !matches!(concept.as_slice(), [Error::Mistyped(m)] if m.bound == "natural") {
        wrong.push(format!(
            "a concept's field read as natural alone: {concept:?}"
        ));
    }
    let mut notebook = notebook(&[]).await?;
    planted(
        &notebook,
        &[
            ("xyz.a/any".into(), "x:1".into(), Value::Float(0.1)),
            ("xyz.a/f2".into(), "x:1".into(), Value::Float(0.1)),
            (
                "xyz.a/any".into(),
                "x:2".into(),
                Value::Float(f64::from(0.1f32)),
            ),
            ("xyz.a/f2".into(), "x:2".into(), Value::Float(0.1)),
        ],
    )
    .await?;
    for (read, expected) in [
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :a/any ?x))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x) (?x <= 0.1) (?x >= 0.1))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x) (unless (?x = 0.1)))",
            vec![],
        ),
        ("(?p :a/any 0.1)", vec!["x:1"]),
        ("(?p :a/f2 0.1)", vec!["x:1", "x:2"]),
    ] {
        let (rows, said) = notebook.submit(read).await?;
        let found: Vec<String> = subjects(&rows).into_iter().collect();
        if found != expected || said.iter().any(|said| said.refusal.is_some()) {
            wrong.push(format!(
                "{read}: {found:?} (expected {expected:?}) {said:?}"
            ));
        }
    }
    // A number written out tied to a variable read as `any` and as `float`
    // finds the row that holds it in both (#1211).
    for read in [
        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x) (?x = 0.1))",
        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :a/any ?x) (?x = 0.1))",
    ] {
        let (rows, said) = notebook.submit(read).await?;
        let found: Vec<String> = subjects(&rows).into_iter().collect();
        if found != ["x:1"] || said.iter().any(|said| said.refusal.is_some()) {
            wrong.push(format!("{read}: {found:?} {said:?}"));
        }
    }
    // A rule concluding such a variable into an `any` field is accepted
    // and concludes what it reads.
    let concluded = notebook
        .submitted("(rule (deduce (?p :dst/any ?x)) (?p :a/any ?x) (?p :a/f2 ?x))")
        .await
        .map(|(_, said)| {
            said.into_iter()
                .filter_map(|said| said.refusal)
                .collect::<Vec<_>>()
        })
        .map_err(|error| format!("{error:#}"));
    let (rows, _) = notebook.submit("(?p :dst/any ?v)").await?;
    if !matches!(concluded.as_deref(), Ok([])) || rows != ["(x:1 :dst/any 0.1)"] {
        wrong.push(format!(
            "any and float concluded into any: {concluded:?} {rows:?}"
        ));
    }
    for (read, expected) in [
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/any ?v) (?v = 0.1))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/any ?v) (?v = 0.10000000149011612))",
            vec![],
        ),
    ] {
        let (rows, said) = notebook.submit(read).await?;
        let found: Vec<String> = subjects(&rows).into_iter().collect();
        if found != expected || said.iter().any(|said| said.refusal.is_some()) {
            wrong.push(format!(
                "{read}: {found:?} (expected {expected:?}) {said:?}"
            ));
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

/// What a formula could compute before is still accepted: a natural sum,
/// an integer difference, a float product, each written out and bound
/// by `=`. Arithmetic of an `any` read is refused at the check, as no one
/// number type (the maintainer, 2026-12-16, "Approve narrowing").
#[dialog_common::test]
async fn it_accepts_arithmetic_of_every_number() -> Result<()> {
    let mut wrong = Vec::new();
    for (document, unsupported) in [
        (
            "(rule (deduce (?p :dst/any ?r)) (?p :a/n ?x) ({:of ?x :with 2} math-sum ?r))",
            false,
        ),
        (
            "(rule (deduce (?p :dst/any ?r)) (?p :a/i ?x) ({:of ?x :subtract 2} math-difference ?r))",
            false,
        ),
        (
            "(rule (deduce (?p :dst/any ?r)) (?p :a/any ?x) ({:of ?x :times 2} math-product ?r))",
            true,
        ),
        (
            "(rule (deduce (?p :dst/any ?r)) (?p :a/f2 ?x) ({:of ?x :by 2} math-modulo ?r))",
            false,
        ),
        (
            "(deduce {:when #{(?p :a/n _) (?o = 2) ({:of ?o :with 2} math-sum ?r)} :assert #{(?p :dst/any ?r)}})",
            false,
        ),
        (
            "(deduce {:when #{(?p :a/n _) (?o = -2.5) ({:of ?o} math-floor ?r)} :assert #{(?p :dst/any ?r)}})",
            false,
        ),
        (
            "(rule (deduce (?p :dst/any ?r)) (?p :a/any ?o) ({:of ?o} math-round ?r))",
            true,
        ),
        (
            "(rule (deduce (?p :dst/any ?r)) (?p :a/n ?x) (?o = ?x) ({:of 2 :by ?o} math-quotient ?r))",
            false,
        ),
    ] {
        let refused = refusals(document);
        let ok = match unsupported {
            true => matches!(refused.as_slice(), [Error::Unsupported(_)]),
            false => refused.is_empty(),
        };
        if !ok {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// An operand that holds no number is refused for every formula through
/// every path: a text read, an entity read through `=` of a subject, and
/// a record or list written out; the divisor and dividend of a quotient
/// alike; a lifted infix operand.
#[dialog_common::test]
async fn it_refuses_every_operand_that_holds_no_number() -> Result<()> {
    let mut wrong = Vec::new();
    for formula in [
        "({:of ?o :with 2} math-sum ?r)",
        "({:of 2 :with ?o} math-sum ?r)",
        "({:of 2 :subtract ?o} math-difference ?r)",
        "({:of 2 :times ?o} math-product ?r)",
        "({:of 2 :by ?o} math-modulo ?r)",
        "({:of ?o} math-floor ?r)",
        "({:of ?o :by 2} math-quotient ?r)",
        "({:of 2 :by ?o} math-quotient ?r)",
    ] {
        for binding in [
            "(?p :t/t ?o)",
            "(?q = ?p) (?o = ?q)",
            "(?o = {:a 1})",
            "(?o = \"3\")",
        ] {
            let document =
                format!("(rule (deduce (?p :dst/any ?r)) (?p :a/n _) {binding} {formula})");
            let refused = refusals(&document);
            // A deduce is closed over its `=` as a rule is (#1078), so a
            // refusal of `?o` tied by `=` names what it is tied to (#1147).
            if !matches!(refused.as_slice(), [Error::Mistyped(_)]) {
                wrong.push(format!("{document}: {refused:?}"));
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

/// The identities of a sample of rules, as `<rule>\t<entity>` lines,
/// printed for comparing across revisions: only those with a quotient,
/// or a variable read as `any` and `float`, are expected to move.
#[dialog_common::test]
async fn it_prints_the_identities_of_a_sample_of_rules() -> Result<()> {
    let mut lines = Vec::new();
    for rule in [
        "(rule (deduce (?p :dst/n ?n)) (?p :a/n ?n))",
        "(rule (deduce (?p :dst/any ?m)) (?p :a/n ?n) ({:of ?n :with 1} math-sum ?m))",
        "(rule (deduce (?p :dst/any ?m)) (?p :a/i ?n) ({:of ?n :subtract 1} math-difference ?m))",
        "(rule (deduce (?p :dst/f ?m)) (?p :a/f ?n) ({:of ?n :times 2.5} math-product ?m))",
        "(rule (deduce (?p :dst/any ?m)) (?p :a/n ?n) ({:of ?n :by 3} math-modulo ?m))",
        "(rule (deduce (?p :dst/any ?m)) (?p :a/f ?n) ({:of ?n} math-floor ?m))",
        "(rule (deduce (?p :dst/n ?n)) (?p :a/n ?n) (unless ({:of ?n :with 1} math-sum 3)))",
        "(rule (deduce (?p :dst/f ?v)) (?p :a/f ?v) (unless (?v = 0.0)))",
        "(deduce {:when #{(?p :a/f2 ?v) (?v = 0.5)} :assert #{(?p :dst/f2 ?v)}})",
        "(rule (deduce (?p :dst/any ?v)) (?p :a/any ?v) (?p :a/n ?v))",
        "(rule (deduce (?p :dst/any ?v)) (?p :a/any ?v) (?p :t/t ?v))",
        "(rule (deduce (?p :dst/f ?v)) (?p :a/f ?v) (?p :a/any ?v))",
        "(rule (deduce (?p :dst/f2 ?v)) (?p :a/f2 ?v) (?p :a/any ?v))",
        "(rule (deduce (?p :dst/f ?m)) (?p :a/n ?n) ({:of ?n :by 2} math-quotient ?m))",
    ] {
        let mut analyzer = Analyzer::new()?;
        let landed = check(&analyzer, CLAIMS);
        assert!(landed.refusals().next().is_none());
        analyzer.applied(&landed);
        let checked = check(&analyzer, rule);
        for step in checked.steps() {
            match step {
                dialog_notation::Step::Deduce(rule_) => {
                    lines.push(format!("{rule}\t{}", rule_.this()))
                }
                dialog_notation::Step::Induce(rule_) => {
                    lines.push(format!("{rule}\t{}", rule_.this()))
                }
                _ => {}
            }
        }
        for refusal in checked.refusals().filter_map(|said| said.refusal.clone()) {
            lines.push(format!("{rule}\trefused {refusal:?}"));
        }
    }
    println!("IDENTITIES\n{}", lines.join("\n"));
    Ok(())
}
