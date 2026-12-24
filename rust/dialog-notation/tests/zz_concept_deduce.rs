//! Probe for #1526: does one body answer alike as a `concept` and as a
//! `deduce`, its number in place and tied by `=`? Every value is written as
//! a peer's arrives.
use std::collections::BTreeSet;

use anyhow::Result;
use dialog_query::Value;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

fn values() -> Vec<(&'static str, Value)> {
    vec![
        ("int3", Value::SignedInt(3)),
        ("nat3", Value::UnsignedInt(3)),
        ("flt3", Value::Float(3.0)),
        ("flt3p5", Value::Float(3.5)),
        ("flt2p9", Value::Float(2.9)),
        ("intm3", Value::SignedInt(-3)),
        ("fltm3", Value::Float(-3.0)),
        ("flt0p1", Value::Float(0.1)),
        ("flt0p1f32", Value::Float(f64::from(0.1f32))),
        ("nat259", Value::UnsignedInt(259)),
        ("nat2e53p1", Value::UnsignedInt(9007199254740993)),
        ("int2e53p1", Value::SignedInt(9007199254740993)),
        ("flt2e53", Value::Float(9007199254740992.0)),
        ("text3", Value::String("3".into())),
        (
            "dec0p1",
            Value::Decimal("0.10000000000000000001".parse().expect("a decimal")),
        ),
    ]
}

async fn write(notebook: &Notebook, facts: Vec<(&str, String, Value)>) -> Result<()> {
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
    Ok(())
}

async fn submit(notebook: &mut Notebook, text: &str) -> Result<Vec<String>, String> {
    match notebook.submitted(text).await {
        Ok((rows, said)) => match said.iter().find(|said| said.refusal.is_some()) {
            Some(refused) => Err(refused.message.clone()),
            None => Ok(rows),
        },
        Err(error) => Err(format!("{error:#}")),
    }
}

/// One body as a concept and as a deduce, its number `C` in place and tied:
/// the rule, and what is asked of it.
const RULES: &[(&str, &str, &str)] = &[
    (
        "concept, in place",
        "(concept (?x :k/v* {:b ?b}) (?x :r/b ?b) (?x :r/r C))",
        "(select (?x :k/v* {:b ?b}))",
    ),
    (
        "concept, tied",
        "(concept (?x :k/v* {:b ?b}) (?x :r/b ?b) (?x :r/r ?k) (?k = C))",
        "(select (?x :k/v* {:b ?b}))",
    ),
    (
        "deduce, in place",
        "(deduce (?x :out/v ?b) (?x :r/b ?b) (?x :r/r C))",
        "(select (?x :out/v ?b))",
    ),
    (
        "deduce, tied",
        "(deduce (?x :out/v ?b) (?x :r/b ?b) (?x :r/r ?k) (?k = C))",
        "(select (?x :out/v ?b))",
    ),
];

#[tokio::test]
async fn concepts_and_deduces() -> Result<()> {
    for kind in ["integer", "natural", "float", "float32", "any"] {
        for constant in ["3", "3.0", "0.1"] {
            for (name, rule, select) in RULES {
                let mut notebook = Notebook::open().await?;
                let claims = format!(
                    "(claim (:r/b text) :xyz.r/b) (claim (:r/r {kind}) :xyz.r/r) \
                     (claim (:out/v text) :xyz.out/v)"
                );
                submit(&mut notebook, &claims)
                    .await
                    .map_err(|error| anyhow::anyhow!(error))?;
                let rule = rule.replace(" C", &format!(" {constant}"));
                if let Err(refused) = submit(&mut notebook, &rule).await {
                    let refused: String = refused.chars().take(90).collect();
                    println!("{kind} | {constant} | {name} | refused: {refused}");
                    continue;
                }
                let mut facts = Vec::new();
                for (name, value) in values() {
                    facts.push(("xyz.r/r", format!("x:{name}"), value));
                    facts.push(("xyz.r/b", format!("x:{name}"), Value::String("b".into())));
                }
                write(&notebook, facts).await?;
                let rows: BTreeSet<String> = match submit(&mut notebook, select).await {
                    Ok(rows) => rows
                        .iter()
                        .filter_map(|row| row.split("x:").nth(1))
                        .map(|row| row.split([' ', ')']).next().unwrap_or(row).to_string())
                        .collect(),
                    Err(error) => BTreeSet::from([format!("failed: {error}")]),
                };
                let rows: Vec<String> = rows.into_iter().collect();
                println!("{kind} | {constant} | {name} | {}", rows.join(" "));
            }
        }
    }
    Ok(())
}
