//! Probe for #1526: do the two spellings of a rule, a number written in
//! place and a number tied by `=`, answer alike? Every value is written
//! as a peer's arrives, whatever the claim says it holds.
use std::collections::{BTreeMap, BTreeSet};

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

/// A form: its name, the claim of what it concludes, the rule with the
/// number `C` in place and the rule with it tied. `OUT` is the relation
/// concluded, `KIND` the type under test. `(?x :r/s ...)` is read where
/// two types are.
const FORMS: &[(&str, &str, &str, &str)] = &[
    (
        "premise",
        "text",
        "(deduce (?x OUT \"y\") READC)",
        "(deduce (?x OUT \"y\") READK (?k = C))",
    ),
    (
        "unless",
        "text",
        "(deduce (?x OUT \"y\") (?x :r/b _) (unless READC))",
        "(deduce (?x OUT \"y\") (?x :r/b _) (unless READK) (?k = C))",
    ),
    (
        "head",
        "KIND",
        "(deduce (?x OUT C) (?x :r/b _))",
        "(deduce (?x OUT ?k) (?x :r/b _) (?k = C))",
    ),
    (
        "head and premise",
        "KIND",
        "(deduce (?x OUT C) READC)",
        "(deduce (?x OUT ?k) READK (?k = C))",
    ),
    (
        "core premise",
        "text",
        "(deduce {:assert #{(?x OUT \"y\")} :when #{READC}})",
        "(deduce {:assert #{(?x OUT \"y\")} :when #{READK (?k = C)}})",
    ),
    (
        "effect premise",
        "text",
        "(effect (?x :r/b _) :name :app/NAME READC (assert (?x OUT \"y\")))",
        "(effect (?x :r/b _) :name :app/NAME READK (?k = C) (assert (?x OUT \"y\")))",
    ),
    (
        "effect trigger",
        "text",
        "(effect (?x :r/r C) :name :app/NAME (assert (?x OUT \"y\")))",
        "(effect (?x :r/r ?k) :name :app/NAME (?k = C) (assert (?x OUT \"y\")))",
    ),
    (
        "effect assert",
        "KIND",
        "(effect (?x :r/b _) :name :app/NAME (assert (?x OUT C)))",
        "(effect (?x :r/b _) :name :app/NAME (?k = C) (assert (?x OUT ?k)))",
    ),
    (
        "effect assert and premise",
        "KIND",
        "(effect (?x :r/b _) :name :app/NAME READC (assert (?x OUT C)))",
        "(effect (?x :r/b _) :name :app/NAME READK (?k = C) (assert (?x OUT ?k)))",
    ),
];

async fn one(
    kinds: (&str, Option<&str>),
    constant: &str,
    form: &(&str, &str, &str, &str),
) -> Result<[Result<BTreeSet<String>, String>; 2]> {
    let (r, s) = kinds;
    let mut answers = Vec::new();
    for (name, rule) in [("a", form.2), ("b", form.3)] {
        let mut notebook = Notebook::open().await?;
        let mut claims = format!("(claim (:r/b text) :xyz.r/b) (claim (:r/r {r}) :xyz.r/r)\n");
        let (mut in_place, mut tied) = ("(?x :r/r C)".to_string(), "(?x :r/r ?k)".to_string());
        if let Some(s) = s {
            claims.push_str(&format!("(claim (:r/s {s}) :xyz.r/s)\n"));
            in_place.push_str(" (?x :r/s C)");
            tied.push_str(" (?x :r/s ?k)");
        }
        claims.push_str(&format!(
            "(claim (:out/v {}) :xyz.out/v)",
            form.1.replace("KIND", r)
        ));
        submit(&mut notebook, &claims)
            .await
            .map_err(|error| anyhow::anyhow!("{claims}: {error}"))?;
        let rule = rule
            .replace("READC", &in_place)
            .replace("READK", &tied)
            .replace("OUT", ":out/v")
            .replace("NAME", name)
            .replace(" C", &format!(" {constant}"));
        if let Err(refused) = submit(&mut notebook, &rule).await {
            answers.push(Err(format!(
                "refused: {}",
                refused.chars().take(90).collect::<String>()
            )));
            continue;
        }
        let mut facts = Vec::new();
        for (i, first) in values() {
            for (j, second) in values() {
                if s.is_none() && i != j {
                    continue;
                }
                let of = if s.is_some() {
                    format!("{i}:{j}")
                } else {
                    format!("x:{i}")
                };
                facts.push(("xyz.r/r", of.clone(), first.clone()));
                if s.is_some() {
                    facts.push(("xyz.r/s", of.clone(), second.clone()));
                }
                facts.push(("xyz.r/b", of, Value::String("b".into())));
            }
        }
        write(&notebook, facts).await?;
        answers.push(
            submit(&mut notebook, "(select (?x :out/v ?v))")
                .await
                .map(|rows| {
                    rows.into_iter()
                        .map(|row| {
                            row.trim_start_matches('(')
                                .trim_end_matches(')')
                                .replace(":out/v ", "")
                                .replace(" \"y\"", "")
                        })
                        .collect()
                }),
        );
    }
    let b = answers.pop().expect("two");
    Ok([answers.pop().expect("two"), b])
}

#[tokio::test]
async fn answers() -> Result<()> {
    let mut tally: BTreeMap<(String, bool), [usize; 4]> = BTreeMap::new();
    let kinds = [
        ("integer", None),
        ("natural", None),
        ("natural8", None),
        ("float", None),
        ("float32", None),
        ("any", None),
        ("integer", Some("natural")),
        ("integer", Some("float")),
        ("any", Some("integer")),
        ("float", Some("float32")),
    ];
    for kind in kinds {
        for constant in ["3", "3.0", "-3", "3.5", "0.1", "9007199254740993"] {
            // Is the number written exactly one of the claim's type?
            let whole = !constant.contains('.');
            let exact = kind.1.is_none()
                && match kind.0 {
                    "integer" => whole,
                    "natural" => whole && !constant.starts_with('-'),
                    "natural8" => constant == "3",
                    "float" | "float32" => !whole,
                    _ => false,
                };
            for form in FORMS {
                let [a, b] = one(kind, constant, form).await?;
                let label = format!(
                    "{}{}",
                    kind.0,
                    kind.1.map_or(String::new(), |s| format!("+{s}"))
                );
                let slot = tally.entry((label.clone(), exact)).or_default();
                match (&a, &b) {
                    (Ok(x), Ok(y)) if x == y => slot[0] += 1,
                    (Err(_), Err(_)) => slot[1] += 1,
                    (Ok(x), Ok(y)) => {
                        slot[2] += 1;
                        let only = |p: &BTreeSet<String>, q: &BTreeSet<String>| {
                            p.difference(q).cloned().collect::<Vec<_>>().join(", ")
                        };
                        println!(
                            "DIFFER{} | {label} | {constant} | {} | in place only [{}] | tied only [{}] | both {}",
                            if exact { " EXACT" } else { "" },
                            form.0,
                            only(x, y),
                            only(y, x),
                            x.intersection(y).count()
                        );
                    }
                    _ => {
                        slot[3] += 1;
                        let said = |r: &Result<BTreeSet<String>, String>| match r {
                            Ok(rows) => format!("{} rows", rows.len()),
                            Err(refused) => refused.clone(),
                        };
                        println!(
                            "ONE REFUSED{} | {label} | {constant} | {} | in place {} | tied {}",
                            if exact { " EXACT" } else { "" },
                            form.0,
                            said(&a),
                            said(&b)
                        );
                    }
                }
            }
        }
    }
    println!("kind, exact: alike, both refused, differ, one refused");
    for ((kind, exact), slot) in tally {
        println!("{kind} exact={exact}: {slot:?}");
    }
    Ok(())
}
