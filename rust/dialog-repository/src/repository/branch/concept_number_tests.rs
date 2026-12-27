//! A concept a rule derives, asked for a number, answers what the same read
//! gives that number when it asks for none (#1956).

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Value, ValueDataType};
use dialog_peer::helpers::Seed;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptQuery, DeductiveRule, Parameters, Term};
use serde_json::{Value as Json, json};

use super::cold_lookup_tests::{Env, REPLICA, replica_of};
use crate::Branch;
use crate::helpers::Order;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The types a rule's body and its head may give a number.
const TYPES: [Option<&str>; 8] = [
    None,
    Some("natural:"),
    Some("integer:"),
    Some("float:"),
    Some("decimal:"),
    Some("number:"),
    Some("natural:8"),
    Some("integer:8"),
];

fn numbers() -> Vec<Value> {
    let decimal = |text: &str| Value::Decimal(text.parse().expect("a decimal"));
    vec![
        Value::UnsignedInt(4),
        Value::UnsignedInt(300),
        Value::UnsignedInt(0),
        Value::SignedInt(5),
        Value::SignedInt(-4),
        Value::Float(4.0),
        Value::Float(4.3),
        Value::Float(-4.0),
        Value::Float(-0.5),
        Value::Float(0.1),
        Value::Float(4.36),
        decimal("4.3"),
        decimal("4.0"),
        decimal("4.369")
            .viewed_as(ValueDataType::DecimalPlaces(2))
            .expect("a number"),
        decimal("4")
            .viewed_as(ValueDataType::DecimalPlaces(1))
            .expect("a number"),
    ]
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn typed(the: &str, kind: Option<&str>) -> Json {
    match kind {
        Some(kind) => json!({ "the": the, "as": kind }),
        None => json!({ "the": the }),
    }
}

/// Derives `derived/size` of the type `head`, and `derived/name`, from an
/// item whose size is read as `body`; none where the check refuses it.
fn derive(relation: &str, body: Option<&str>, head: Option<&str>) -> Option<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": both(relation, head) },
        "when": [{
            "assert": { "with": {
                "size": typed("item/size", body),
                "name": { "the": "item/name", "as": "text:" }
            } },
            "where": { "this": var("this"), "size": var("size"), "name": var("name") }
        }]
    }))
    .ok()?;
    descriptor.compile().ok()
}

fn both(relation: &str, size: Option<&str>) -> Json {
    json!({
        "size": typed(&format!("{relation}/size"), size),
        "name": { "the": format!("{relation}/name"), "as": "text:" }
    })
}

/// The rows `relation` gives, its size read as `size`, for the size `asked`.
async fn rows(
    branch: &Branch,
    env: &Env,
    (relation, size): (&str, Option<&str>),
    asked: Option<&Value>,
) -> Result<Vec<(String, Value)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    let term = asked.map_or_else(|| Term::var("size"), |value| Term::Constant(value.clone()));
    terms.insert("size".into(), term);
    let predicate = serde_json::from_value(json!({ "with": both(relation, size) }))?;
    let query = branch.select(ConceptQuery { predicate, terms });
    let mut found = Vec::new();
    for row in query.perform(env).try_vec().await? {
        let size = row.view("size").flatten().expect("a size").to_value()?;
        found.push((row.entity().to_string(), size));
    }
    found.sort_by_key(|(this, _)| this.clone());
    Ok(found)
}

/// Whatever type the body, the head and the read give a number, asking for one
/// finds every row the read gives of those the rule concludes it for, and no
/// other: where the
/// rule is all there is, and where a fact is stored beside it.
#[dialog_common::test]
async fn it_finds_a_concept_by_a_number_its_rule_reads_down() -> Result<()> {
    let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let mut facts = Vec::new();
        let mut hold = |the: &str, of: &str, is: Value| -> Result<()> {
            let (the, of) = (the.parse()?, of.parse()?);
            let fact = Fact { the, of, is };
            facts.push(Instruction::Assert(fact, Cardinality::One));
            Ok(())
        };
        for (at, size) in numbers().into_iter().enumerate() {
            hold("item/size", &format!("item:{at}"), size)?;
            hold(
                "item/name",
                &format!("item:{at}"),
                Value::String(format!("{at}")),
            )?;
        }
        let mut held = upstream.transaction();
        for (at, body) in TYPES.into_iter().enumerate() {
            for (to, head) in TYPES.into_iter().enumerate() {
                let alone = format!("alone{at}x{to}");
                let beside = format!("beside{at}x{to}");
                if let (Some(rule), Some(other)) =
                    (derive(&alone, body, head), derive(&beside, body, head))
                {
                    held = held.assert(&rule).assert(&other);
                    hold(&format!("{beside}/size"), "item:stored", Value::Float(4.3))?;
                    hold(
                        &format!("{beside}/name"),
                        "item:stored",
                        Value::String("s".into()),
                    )?;
                }
            }
        }
        held.integrate(facts.into_iter().collect::<Changes>())
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok(())
    })
    .await?;
    let (mut asked, mut wrong) = (0, Vec::new());
    for (at, body) in TYPES.into_iter().enumerate() {
        for (to, head) in TYPES.into_iter().enumerate() {
            if derive("alone", body, head).is_none() {
                continue;
            }
            for (sources, read) in ["alone", "beside"]
                .into_iter()
                .flat_map(|sources| TYPES.map(|read| (sources, read)))
            {
                let relation = format!("{sources}{at}x{to}");
                let every = rows(&branch, &env, (&relation, read), None).await?;
                // A number written out is met by the number concluded, and not
                // by what the type of the read makes of it.
                let concluded = rows(&branch, &env, (&relation, None), None).await?;
                for size in numbers() {
                    asked += 1;
                    let found = rows(&branch, &env, (&relation, read), Some(&size)).await?;
                    let expected: Vec<_> = concluded
                        .iter()
                        .filter(|(_, other)| other.reads_as(&size))
                        .map(|(this, _)| this)
                        .filter(|this| every.iter().any(|(other, _)| other == *this))
                        .collect();
                    let found: Vec<_> = found.iter().map(|(this, _)| this).collect();
                    if found != expected {
                        wrong.push(format!(
                            "{sources}: {body:?} into {head:?} read as {read:?}, {size:?}: \
                             {found:?} for {expected:?}"
                        ));
                    }
                }
            }
        }
    }
    println!("ASKED {asked}, wrong {}", wrong.len());
    assert!(asked > 0 && wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// An entity spread over the tree.
fn spread(at: usize) -> String {
    format!("item:{:08x}", (at as u32).wrapping_mul(2_654_435_761))
}

/// The items of each size.
const EACH: usize = 20;

/// The blocks and the round trips of a first read of the [`EACH`] items of the
/// size `asked`, or of all, beside those of `sizes` others. With `parted`
/// every other item has a fraction more than its size.
async fn first_read(
    sizes: usize,
    (parted, head): (bool, Option<&str>),
    asked: Option<Value>,
) -> Result<(u64, usize)> {
    let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let mut facts = Vec::new();
        for at in 0..sizes * EACH {
            let more = if parted {
                (at / sizes % 2) as f64 / 2.0
            } else {
                0.0
            };
            for (the, is) in [
                ("item/size", Value::Float((at % sizes) as f64 + more)),
                ("item/name", Value::String(format!("{at}"))),
            ] {
                let (the, of) = (the.parse()?, spread(at).parse()?);
                let fact = Fact { the, of, is };
                facts.push(Instruction::Assert(fact, Cardinality::One));
            }
        }
        upstream
            .transaction()
            .assert(&derive("derived", None, head).expect("a rule"))
            .integrate(facts.into_iter().collect::<Changes>())
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok(())
    })
    .await?;
    env.reset();
    let read = rows(&branch, &env, ("derived", head), asked.as_ref());
    let (found, rounds) = env.rounds(Order::Together, read).await;
    let expected = if asked.is_some() { EACH } else { sizes * EACH };
    assert_eq!(found?.len(), expected);
    Ok((env.fetched_blocks().0, rounds.len()))
}

/// A probe, not to land.
#[dialog_common::test]
async fn zz_sizes() -> Result<()> {
    for sizes in [6, 24, 100, 400, 1000] {
        for asked in [3, 4, 5] {
            let asked = Some(Value::UnsignedInt(asked));
            let same = first_read(sizes, (false, None), asked.clone()).await?;
            let same_typed = first_read(sizes, (false, Some("natural:")), asked.clone()).await?;
            let parted = first_read(sizes, (true, Some("natural:")), asked).await?;
            println!("COST {sizes} same {same:?} typed {same_typed:?} parted {parted:?}");
        }
        let whole = first_read(sizes, (true, Some("natural:")), None).await?;
        println!("COST {sizes} whole {whole:?}");
    }
    Ok(())
}
