//! Arithmetic over numbers of different types, pinned as tests. A read of
//! the band yields each number as its narrowest type, so the types a
//! formula's operands arrive in depend on the data.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::{AttributeStatement, Relation};
use crate::corpus::CorpusRelation;
use crate::query::Application as _;
use crate::query::Output as _;
use crate::rule::DeductiveRuleDescriptor;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{Cardinality, ConceptQuery, Entity, Match, Parameters, Term, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::json;

fn var(name: &str) -> serde_json::Value {
    json!({ "?": { "name": name } })
}

fn statement(the: &str, of: &Entity, is: Value) -> anyhow::Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.clone(),
        is,
        cardinality: Some(Cardinality::Many),
    })
}

/// What a rule concludes that applies `formula` to `a` and `b` of one
/// entity, both read through `declared` (`None` for no type).
async fn computed(
    a: Value,
    b: Value,
    declared: Option<&str>,
    formula: &str,
) -> anyhow::Result<Vec<Value>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let who = Entity::new()?;
    branch
        .transaction()
        .assert(statement("mixed/a", &who, a)?)
        .assert(statement("mixed/b", &who, b)?)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let field = |the: &str| {
        let mut field = json!({ "the": the });
        if let Some(declared) = declared {
            field["as"] = declared.into();
        }
        field
    };
    let operand = if formula == "math/product" {
        "times"
    } else {
        "with"
    };
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "out": { "the": "mixed/out", "as": "number:", "cardinality": "many" } } },
        "when": [
            { "assert": { "with": { "a": field("mixed/a"), "b": field("mixed/b") } },
              "where": { "this": var("this"), "a": var("a"), "b": var("b") } },
            { "assert": formula, "where": { "of": var("a"), operand: var("b"), "is": var("out") } }
        ]
    }))?;
    let mut registry = RuleRegistry::new();
    registry.register(rule.compile()?)?;
    let source = TestEnv::new(&branch, &operator, registry);
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::Constant(Value::Entity(who)));
    terms.insert("out".into(), Term::var("out"));
    let rows = ConceptQuery {
        terms,
        predicate: serde_json::from_value(json!({ "with": {
            "out": { "the": "mixed/out", "as": "number:", "cardinality": "many" }
        }}))?,
    }
    .evaluate(Match::new().seed(), &source)
    .try_vec()
    .await?;
    rows.iter()
        .map(|row| Ok(row.lookup(&Term::<Any>::var("out"))?.content()?))
        .collect()
}

/// A rule that sums a whole number and a float read untyped or as
/// `number:` derives the float sum; it derived nothing. A natural and an
/// integer sum as the integer they make, as before.
#[dialog_common::test]
async fn a_formula_over_a_whole_number_and_a_float_computes_as_floats() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for declared in [None, Some("number:")] {
        for (case, a, b, formula, expected) in [
            (
                "3 + 2.5",
                Value::UnsignedInt(3),
                Value::Float(2.5),
                "math/sum",
                Value::Float(5.5),
            ),
            (
                "-5 + 2.5",
                Value::SignedInt(-5),
                Value::Float(2.5),
                "math/sum",
                Value::Float(-2.5),
            ),
            (
                "3 * 2.5",
                Value::UnsignedInt(3),
                Value::Float(2.5),
                "math/product",
                Value::Float(7.5),
            ),
            (
                "3 + -5",
                Value::UnsignedInt(3),
                Value::SignedInt(-5),
                "math/sum",
                Value::SignedInt(-2),
            ),
        ] {
            let got = computed(a, b, declared, formula).await?;
            if got != vec![expected.clone()] {
                wrong.push(format!(
                    "{case} as {declared:?}: expected {expected:?}, got {got:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

#[dialog_common::test]
async fn zz_1992() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let n = |v: f64| if v.fract() == 0.0 && v >= 0.0 { Value::UnsignedInt(v as u128) } else { Value::Float(v) };
    let mut things = Vec::new();
    for (a, b) in [(1.5, 0.5), (2.5, 0.5), (1.5, 2.0), (3.0, 2.0), (4.5, 4.0), (6.0, 1.5)] {
        for o in [1.0, 2.0, 3.0, 3.5, 0.5, 4.5, 5.0, 6.0, 9.0, 18.0, 8.5] {
            let who = Entity::new()?;
            branch.transaction()
                .assert(statement("m/a", &who, n(a))?)
                .assert(statement("m/b", &who, n(b))?)
                .assert(statement("m/o", &who, n(o))?)
                .commit().publish().perform(&operator).await?;
            things.push((who, a, b, o));
        }
    }
    let typed = |name: &str, t: Option<&str>| match t { Some(t) => json!({"?":{"name":name,"type":t}}), None => var(name) };
    let read = |the: &str, name: &str, t: Option<&str>| {
        let mut f = json!({"the": the, "cardinality": "many"});
        if let Some(t) = t { f["as"] = t.into(); }
        json!({"assert": {"with": {"v": f}}, "where": {"this": var("this"), "v": typed(name, None)}})
    };
    let types = [None, Some("number:"), Some("natural:"), Some("integer:"), Some("natural:8"), Some("float:"), Some("decimal:")];
    for formula in ["math/sum", "math/difference", "math/product", "math/quotient"] {
        let by = match formula { "math/product" => "times", "math/sum" => "with", "math/difference" => "subtract", _ => "by" };
        for (operand, other) in [(None, None), (Some("number:"), Some("number:")), (Some("natural:"), None), (None, Some("natural:")), (Some("natural:"), Some("number:"))] {
        for (from, t) in types.iter().map(|t| ("read", *t)).chain(types.iter().map(|t| ("head", *t))) {
          for made in ["is", "of", "by"] {
            // the names the three cells take: the premises read a and b, and o where the result is read
            let (of, with, is) = match made { "is" => ("a", "b", "r"), "of" => ("r", "b", "a"), _ => ("a", "r", "b") };
            let mut when = vec![read("m/a", "a", operand), read("m/b", "b", other)];
            if from == "read" { when.push(read("m/o", "r", t)); }
            when.push(json!({"assert": formula, "where": {"of": var(of), by: var(with), "is": var(is)}}));
            let head = if from == "head" { t } else { None };
            let mut field = json!({"the": "m/out", "cardinality": "many"});
            if let Some(h) = head { field["as"] = h.into(); }
            let said = format!("{formula} makes {made}, operands {operand:?} {other:?}, {from} {t:?}");
            let rule: Result<DeductiveRuleDescriptor, _> = serde_json::from_value(json!({"deduce": {"with": {"r": field}}, "when": when}));
            let rule = match rule.map_err(|e| e.to_string()).and_then(|r| r.compile().map_err(|e| e.to_string())) {
                Ok(rule) => rule,
                Err(e) => { println!("ZZ {said}: REFUSED {}", e.chars().take(110).collect::<String>()); continue; }
            };
            let mut registry = RuleRegistry::new();
            registry.register(rule)?;
            let source = TestEnv::new(&branch, &operator, registry);
            let mut wrong = Vec::new();
            let mut right = 0;
            let mut seen = std::collections::BTreeSet::new();
            for (who, a, b, o) in &things {
                let a = &if operand == Some("natural:") { a.floor() } else { *a };
                let b = &if other == Some("natural:") { b.floor() } else { *b };
                let truth = match (formula, made) {
                    ("math/sum", "is") => a + b, ("math/sum", _) => a - b,
                    ("math/difference", "is") => a - b, ("math/difference", "of") => a + b, ("math/difference", _) => a - b,
                    ("math/product", "is") => a * b, ("math/product", _) => a / b,
                    ("math/quotient", "is") => a / b, ("math/quotient", "of") => a * b, _ => a / b,
                };
                let truth = if made == "by" && formula != "math/difference" && formula != "math/quotient" { if formula == "math/sum" { b - a } else { b / a } } else { truth };
                if from == "head" && !seen.insert(format!("{a}/{b}")) { continue; }
                let mut terms = Parameters::new();
                terms.insert("this".into(), Term::Constant(Value::Entity(who.clone())));
                terms.insert("r".into(), Term::var("r"));
                let rows = ConceptQuery { terms, predicate: serde_json::from_value(json!({"with": {"r": field}}))? }
                    .evaluate(Match::new().seed(), &source).try_vec().await;
                let rows = match rows { Ok(r) => r, Err(e) => { wrong.push(format!("ERR {e}")); break; } };
                let got: Vec<f64> = rows.iter().filter_map(|row| match row.lookup(&Term::<Any>::var("r")).ok()?.content().ok()? {
                    Value::UnsignedInt(n) => Some(n as f64), Value::SignedInt(n) => Some(n as f64), Value::Float(n) => Some(n), _ => Some(f64::NAN) }).collect();
                let whole = matches!(t, Some("natural:" | "integer:" | "natural:8"));
                let o = &if whole && from == "read" { o.floor() } else { *o };
                let truth = if whole && from == "head" { truth.floor() } else { truth };
                let want: Vec<f64> = if from == "head" || truth == *o { vec![truth] } else { vec![] };
                if got == want { right += 1 } else { wrong.push(format!("{a},{b},o {o}: {got:?} not {want:?}")) }
            }
            println!("ZZ {said}: right {right} wrong {} {:?}", wrong.len(), wrong.iter().take(2).collect::<Vec<_>>());
          }
        }
        }
    }
    Ok(())
}
