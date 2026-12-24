//! A rule whose head declares a type its body does not bind, pinned as
//! tests.
//!
//! A head field's type is part of which attribute the rule concludes,
//! so a rule concludes no value of another type under it. Where the body
//! binds the head's variable to a type the field reads none of (a typed
//! field, a constant, a formula's output), the rule is refused when it
//! compiles. Where the body leaves the variable open (a field of no
//! type), the head's type narrows it, and the rule concludes only the
//! values the field reads.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::{AttributeDescriptor, AttributeStatement};
use crate::corpus::Type as ValueType;
use crate::formula::FormulaQuery;
use crate::query::Application as _;
use crate::query::Output as _;
use crate::rule::DeductiveRuleDescriptor;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::the;
use crate::types::Any;
use crate::{
    ConceptDescriptor, ConceptQuery, DeductiveRule, Entity, Match, Parameters, Term, TypeError,
    Value,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

/// A field over `the`, declared `as` (none for no type), read many.
fn field(the: &str, declared: Option<&str>) -> serde_json::Value {
    let mut field = serde_json::Map::new();
    field.insert("the".into(), the.into());
    if let Some(declared) = declared {
        field.insert("as".into(), declared.into());
    }
    field.insert("cardinality".into(), "many".into());
    serde_json::Value::Object(field)
}

/// The rule concluding `head` from `body`, or why it does not compile.
fn rule(
    head: serde_json::Value,
    body: serde_json::Value,
) -> anyhow::Result<Result<DeductiveRule, String>> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "value": head } },
        "when": [{
            "assert": { "with": { "value": body } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "value" } }
            }
        }]
    }))?;
    Ok(descriptor.compile().map_err(|error| error.to_string()))
}

/// Every value a read of `note/body` that declares no type answers.
async fn concluded(source: &TestEnv<'_>) -> anyhow::Result<Vec<Value>> {
    let predicate: ConceptDescriptor = serde_json::from_value(
        serde_json::json!({ "with": { "value": field("note/body", None) } }),
    )?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("who"));
    terms.insert("value".into(), Term::var("value"));
    let rows = ConceptQuery { terms, predicate }
        .evaluate(Match::new().seed(), source)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .map(|row| row.lookup(&Term::<Any>::var("value"))?.content())
        .collect::<Result<Vec<Value>, crate::EvaluationError>>()?)
}

/// A head field over `note/body` declared `declared`, concluded by a
/// body of `when`, compiled.
fn compile(declared: &str, when: serde_json::Value) -> Result<DeductiveRule, TypeError> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "value": field("note/body", Some(declared)) } },
        "when": when
    }))
    .expect("a well-formed rule");
    descriptor.compile()
}

fn var(name: &str) -> serde_json::Value {
    serde_json::json!({ "?": { "name": name } })
}

/// A head declared one type over a body that binds its variable to a
/// type the field reads none of is refused when it compiles, with
/// `TypeError::HeadField` naming the field, its declared type and the
/// type the body binds: a typed body field (text into `integer:`, and
/// each of text, symbol and entity into a head of either other) and a
/// formula's output (a sum into `text:`).
#[dialog_common::test]
fn a_head_of_a_type_the_body_binds_none_of_is_refused() {
    let typed = serde_json::json!([{
        "assert": { "with": { "value": field("source/body", Some("text:")) } },
        "where": { "this": var("this"), "value": var("value") }
    }]);
    let formula = serde_json::json!([
        {
            "assert": { "with": { "n": field("source/n", Some("natural:")) } },
            "where": { "this": var("this"), "n": var("n") }
        },
        { "assert": "math/sum", "where": { "of": var("n"), "with": 1, "is": var("value") } }
    ]);
    let reading = |declared: &str| {
        serde_json::json!([{
            "assert": { "with": { "value": field("source/body", Some(declared)) } },
            "where": { "this": var("this"), "value": var("value") }
        }])
    };
    let mut cases = vec![
        ("a typed field", "integer:", typed, ValueType::String),
        ("a formula", "text:", formula, ValueType::UnsignedInt),
    ];
    for (head, body, bound) in [
        ("text:", "symbol:", ValueType::Symbol),
        ("text:", "entity:", ValueType::Entity),
        ("symbol:", "text:", ValueType::String),
        ("symbol:", "entity:", ValueType::Entity),
        ("entity:", "text:", ValueType::String),
        ("entity:", "symbol:", ValueType::Symbol),
    ] {
        cases.push(("a textual field", head, reading(body), bound));
    }
    for (how, declared, when, bound) in cases {
        let error = compile(declared, when).expect_err(how);
        assert!(
            matches!(
                &error,
                TypeError::HeadField { field, declared: head, inferred, .. }
                    if field == "value"
                        && head.primitive_part().intersect(inferred.primitive_part()).is_none()
                        && inferred.primitive_part().contains(bound)
            ),
            "{how}: {error}"
        );
        let message = error.to_string();
        assert!(
            message.contains("\"value\"") && message.contains(&format!("{bound:?}")),
            "{how}: the error names the field and the type the body binds: {message}"
        );
    }
}

/// A head declared a type over a body whose variable is open, or bound
/// to a type the field reads (a number of another number type, numbers
/// being one stratum), compiles.
#[dialog_common::test]
fn a_head_of_a_type_the_body_may_bind_compiles() {
    let untyped = || {
        serde_json::json!([{
            "assert": { "with": { "value": field("source/body", None) } },
            "where": { "this": var("this"), "value": var("value") }
        }])
    };
    let typed = |declared: &str| {
        serde_json::json!([{
            "assert": { "with": { "value": field("source/body", Some(declared)) } },
            "where": { "this": var("this"), "value": var("value") }
        }])
    };
    for (head, when) in [
        ("text:", untyped()),
        ("integer:", untyped()),
        ("boolean:", untyped()),
        ("float:", typed("natural:")),
        ("integer:", typed("natural:")),
        ("symbol:", typed("symbol:")),
    ] {
        if let Err(error) = compile(head, when.clone()) {
            panic!("{head} over {when}: {error}");
        }
    }
}

/// A head declared `text:` over a body that reads with no type concludes
/// the text it reads and not the number: nothing at compile time says
/// what the body binds, so this one is decided value by value. A head
/// declared a number type over the same body already reads its body
/// through that type and concludes no text.
#[dialog_common::test]
async fn a_head_of_a_type_concludes_only_the_values_of_that_type_an_untyped_body_binds()
-> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for value in [Value::String("hello".into()), Value::UnsignedInt(7)] {
        transaction = transaction.assert(AttributeStatement {
            the: the!("source/body"),
            of: Entity::new()?,
            is: value,
            cardinality: None,
        });
    }
    transaction.commit().publish().perform(&operator).await?;

    for (declared, expected) in [
        ("text:", Value::String("hello".into())),
        ("natural:", Value::UnsignedInt(7)),
    ] {
        let compiled = rule(
            field("note/body", Some(declared)),
            field("source/body", None),
        )?
        .map_err(|error| anyhow::anyhow!("a head of {declared} compiles: {error}"))?;
        let mut registry = RuleRegistry::new();
        registry.register(compiled)?;
        let source = TestEnv::new(&branch, &operator, registry);
        assert_eq!(
            concluded(&source).await?,
            vec![expected],
            "a head of {declared} over an untyped body"
        );
    }
    Ok(())
}

/// A head declared `integer:` whose variable the body sets equal to the
/// text `"hello"`, itself or through a second variable, compiles: a
/// constant narrows a variable the types leave open and conflicts with
/// none, and the head types this one an integer. The rule then concludes
/// nothing, as no integer is `"hello"`.
#[dialog_common::test]
async fn a_head_set_equal_to_a_constant_of_another_type_concludes_nothing() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    branch
        .transaction()
        .assert(the!("source/flag").of(Entity::new()?).is(true))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let tied = |this: &str, is: serde_json::Value| serde_json::json!({ "assert": "==", "where": { "this": var(this), "is": is } });
    for ties in [
        vec![tied("value", "hello".into())],
        vec![tied("value", var("other")), tied("other", "hello".into())],
        vec![tied("other", "hello".into()), tied("other", var("value"))],
    ] {
        let mut when = vec![serde_json::json!({
            "assert": { "with": { "flag": field("source/flag", None) } },
            "where": { "this": var("this"), "flag": var("flag") }
        })];
        when.extend(ties);
        let rule = compile("integer:", when.into())?;
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let source = TestEnv::new(&branch, &operator, registry);
        assert_eq!(concluded(&source).await?, Vec::<Value>::new());
    }
    Ok(())
}

fn decimal_rule(head: &str, formula: serde_json::Value) -> Result<DeductiveRule, TypeError> {
    compile(
        head,
        serde_json::json!([
            {"assert":{"with":{"n":field("source/n", Some("decimal:2"))}},
             "where":{"this":var("this"),"n":var("n")}},
            formula
        ]),
    )
}

#[dialog_common::test]
fn decimal_precision_is_checked_at_the_producer() {
    use serde_json::json;
    let quotient = |by: serde_json::Value| {
        json!({"assert":"decimal/quotient",
        "where":{"of":1,"by":by,"is":var("value")}})
    };
    decimal_rule("decimal:3", quotient(json!(8))).unwrap();
    for divisor in [json!(8), json!(3), var("n")] {
        let mut op = quotient(divisor);
        let error = decimal_rule("decimal:2", op.clone()).unwrap_err();
        assert!(error.to_string().contains("round"), "{error}");
        op["where"]["round"] = json!("nearest");
        decimal_rule("decimal:2", op.clone()).unwrap();
        assert!(decimal_rule("decimal:", op.clone()).is_err());
        op["where"]["places"] = json!(3);
        assert!(decimal_rule("decimal:2", op.clone()).is_err());
        decimal_rule("decimal:", op).unwrap();
    }
    let product = json!({"assert":"decimal/product","where":{"of":var("n"),"times":var("n"),"is":var("value")}});
    decimal_rule("decimal:4", product.clone()).unwrap();
    assert!(decimal_rule("decimal:2", product).is_err());
    assert!(decimal_rule("decimal:", quotient(json!(0))).is_err());
}

#[dialog_common::test]
fn decimal_formulas_compute_exactly_after_a_wire_round_trip() -> anyhow::Result<()> {
    use serde_json::json;
    for (name, args, expected) in [
        (
            "sum",
            json!({"of":{"decimal:":"0.1"},"with":{"decimal:":"0.2"}}),
            "0.3",
        ),
        (
            "difference",
            json!({"of":1,"subtract":{"decimal:":"0.99"}}),
            "0.01",
        ),
        (
            "product",
            json!({"of":{"decimal:":"0.05"},"times":3}),
            "0.15",
        ),
        ("quotient", json!({"of":1,"by":8}), "0.125"),
        (
            "quotient",
            json!({"of":2,"by":3,"round":"nearest","places":2}),
            "0.67",
        ),
        (
            "quotient",
            json!({"of":-1,"by":3,"round":"floor","places":2}),
            "-0.34",
        ),
        (
            "quotient",
            json!({"of":-1,"by":3,"round":"truncate","places":2}),
            "-0.33",
        ),
    ] {
        let mut op = json!({"assert":format!("decimal/{name}"),"where":args});
        op["where"]["is"] = var("result");
        let formula: FormulaQuery = serde_json::from_value(op)?;
        let formula: FormulaQuery = serde_json::from_value(serde_json::to_value(formula)?)?;
        let rows = formula.compute(Match::new())?;
        assert_eq!(rows.len(), 1);
        let value = rows[0].lookup(&Term::<Any>::var("result"))?.content()?;
        assert_eq!(
            value,
            serde_json::from_value::<Value>(json!({"decimal:":expected}))?
        );
    }
    Ok(())
}

/// A decimal formula gives a row no result, rather than failing the
/// query, when an operand bound at run time is a peer's decimal past the
/// place limit, and when the exact arithmetic would pass the work limit (a
/// number at the place limit plus `1e1000`). The same operands as
/// constants are refused when the formula is checked.
#[dialog_common::test]
fn decimal_formulas_give_no_result_for_operands_past_the_limits() -> anyhow::Result<()> {
    use serde_json::json;
    let places = usize::try_from(dialog_number::MAX_DECIMAL_PLACES)?;
    let long = |places: usize| -> anyhow::Result<Value> {
        Ok(Value::Decimal(
            format!("0.4{}1", "0".repeat(places - 2)).parse()?,
        ))
    };
    let (past, at) = (long(places + 5)?, long(places)?);
    for (name, args, x, y) in [
        (
            "sum",
            json!({"of":var("x"),"with":var("y")}),
            past.clone(),
            Value::UnsignedInt(1),
        ),
        (
            "quotient",
            json!({"of":var("x"),"by":var("y"),"round":"floor","places":2}),
            past,
            Value::UnsignedInt(3),
        ),
        (
            "sum",
            json!({"of":var("x"),"with":var("y")}),
            at,
            Value::Decimal("1e1000".parse()?),
        ),
    ] {
        let mut op = json!({"assert":format!("decimal/{name}"),"where":args});
        op["where"]["is"] = var("result");
        let formula: FormulaQuery = serde_json::from_value(op)?;
        let mut seed = Match::new();
        seed.bind(&Term::<Any>::var("x"), x)?;
        seed.bind(&Term::<Any>::var("y"), y)?;
        assert!(formula.compute(seed)?.is_empty(), "{name}");
    }
    Ok(())
}

#[dialog_common::test]
async fn decimal_rules_derive_the_rounded_value_from_stored_data() -> anyhow::Result<()> {
    use serde_json::json;
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut tx = branch.transaction();
    for value in [
        json!({"decimal:":"2.009000000000000000001"}),
        json!("hidden"),
    ] {
        tx = tx.assert(AttributeStatement {
            the: the!("source/n"),
            of: Entity::new()?,
            is: serde_json::from_value(value)?,
            cardinality: None,
        });
    }
    tx.commit().publish().perform(&operator).await?;
    for (mode, result) in [("nearest", "0.67"), ("floor", "0.66")] {
        let rule = decimal_rule(
            "decimal:2",
            json!({"assert":"decimal/quotient",
            "where":{"of":var("n"),"by":3,"round":mode,"is":var("value")}}),
        )?;
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let source = TestEnv::new(&branch, &operator, registry);
        let rows = concluded(&source).await?;
        assert_eq!(rows.len(), 1);
        assert!(rows[0].same_number(&serde_json::from_value(json!({"decimal:":result}))?));
    }
    Ok(())
}

/// A read through `decimal:2` rounds down, toward negative infinity, as
/// a read through `integer:` does: stored `4.369` reads as `4.36` and
/// `-4.369` as `-4.37`, not `-4.36`. Infinity has no decimal, so the read
/// filters it out. (The other number a decimal read omits, one past the
/// place limit, a peer's, is pinned by dialog-repository's
/// `place_limit_tests`.)
#[dialog_common::test]
async fn a_decimal_read_rounds_a_negative_value_down() -> anyhow::Result<()> {
    use serde_json::json;
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut tx = branch.transaction();
    for value in [
        Value::Decimal("4.369".parse()?),
        Value::Decimal("-4.369".parse()?),
        Value::Float(f64::INFINITY),
        Value::Float(f64::NEG_INFINITY),
    ] {
        tx = tx.assert(AttributeStatement {
            the: the!("source/n"),
            of: Entity::new()?,
            is: value,
            cardinality: None,
        });
    }
    tx.commit().publish().perform(&operator).await?;
    let predicate: ConceptDescriptor = serde_json::from_value(
        json!({ "with": { "value": field("source/n", Some("decimal:2")) } }),
    )?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("who"));
    terms.insert("value".into(), Term::var("value"));
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
    let rows = ConceptQuery { terms, predicate }
        .evaluate(Match::new().seed(), &source)
        .try_vec()
        .await?;
    let read = rows
        .iter()
        .map(|row| row.lookup(&Term::<Any>::var("value"))?.content())
        .collect::<Result<Vec<Value>, crate::EvaluationError>>()?;
    assert_eq!(read.len(), 2, "{read:?}");
    for expected in ["4.36", "-4.37"] {
        let expected = Value::Decimal(expected.parse()?);
        assert!(
            read.iter().any(|value| value.same_number(&expected)),
            "{read:?} lacks {expected:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
fn decimal_writes_validate_the_declared_view() -> anyhow::Result<()> {
    let descriptor: AttributeDescriptor =
        serde_json::from_value(serde_json::json!({"the":"price/amount","as":"decimal:2"}))?;
    let original = Value::Decimal("4.369".parse()?);
    assert!(descriptor.resolve(original.clone()).is_err());
    assert!(descriptor.resolve(Value::String("4.36".into())).is_err());
    assert!(descriptor.resolve(Value::Float(f64::INFINITY)).is_err());
    let write = descriptor.resolve(Value::Decimal("4.36".parse()?))?;
    assert!(original.reads_as(&write.is));
    assert!(!original.reads_as(&descriptor.resolve(Value::Decimal("4.37".parse()?))?.is));
    assert!(!original.reads_as(&Value::Decimal("4.36".parse()?)));
    Ok(())
}

#[dialog_common::test]
fn decimal_intermediates_are_checked_in_either_premise_order() {
    use serde_json::json;
    let read = json!({"assert":{"with":{"n":field("source/n",Some("decimal:2"))}},
        "where":{"this":var("this"),"n":var("n")}});
    let sum = json!({"assert":"decimal/sum","where":{"of":var("n"),"with":1,"is":var("total")}});
    let half =
        json!({"assert":"decimal/quotient","where":{"of":var("total"),"by":2,"is":var("value")}});
    for body in [json!([read, sum, half]), json!([half, sum, read])] {
        compile("decimal:3", body.clone()).unwrap();
        assert!(compile("decimal:2", body).is_err());
    }
    assert!(
        decimal_rule(
            "decimal:2",
            json!({"assert":"math/quotient",
        "where":{"of":1,"by":3,"is":var("value")}})
        )
        .is_err()
    );
}

#[dialog_common::test]
fn decimal_aggregate_results_must_fit_the_head() {
    use serde_json::json;
    let reduce = |apply: serde_json::Value, head: &str| {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce":{"with":{"value":field("note/body",Some(head))}},
            "when":[{"assert":{"with":{"n":field("source/n",Some("decimal:2"))}},
                "where":{"this":var("this"),"n":var("n")}}],
            "reduce":{"value":{"apply":apply,"of":var("n")}}
        }))
        .unwrap();
        // An authored open rule cannot reduce. Test the shared analysis
        // used for folds without weakening the separate open-rule check.
        use crate::Premise;
        use crate::rule::{RuleKind, analyzer::analyze_with};
        assert!(matches!(
            descriptor.clone().compile(),
            Err(TypeError::ReduceInOpenRule { .. })
        ));
        analyze_with(
            descriptor.deduce,
            descriptor.when.into_iter().map(Premise::Assert).collect(),
            RuleKind::Deductive,
            descriptor.reduce.into_iter().collect(),
        )
    };
    reduce(json!("sum"), "decimal:2").unwrap();
    assert!(reduce(json!("sum"), "decimal:1").is_err());
    assert!(reduce(json!("avg"), "decimal:2").is_err());
    let avg = json!({"decimal-avg":{"places":2,"round":"nearest"}});
    reduce(avg.clone(), "decimal:2").unwrap();
    assert!(reduce(avg, "decimal:1").is_err());
}
