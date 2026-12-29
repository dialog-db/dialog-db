//! A concept a rule derives, asked for a number, answers what the same read
//! gives that number when it asks for none (#1956).

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Value, ValueDataType};
use dialog_peer::helpers::{Seed, test_session_with_peer};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::{DeduceDescriptor, DeductiveRuleDescriptor};
use dialog_query::type_system::Type as Kind;
use dialog_query::types::Any;
use dialog_query::{ConceptQuery, DeductiveRule, Parameters, Term, Type};
use serde_json::{Value as Json, json};

use super::cold_lookup_tests::{Env, REPLICA, replica_of};
use crate::Branch;
use crate::helpers::{Order, test_repo};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The types a rule's body and its head may give a number.
const TYPES: [Option<&str>; 8] = [
    None,
    Some("number:"),
    Some("natural:"),
    Some("integer:"),
    Some("float:"),
    Some("decimal:"),
    Some("natural:8"),
    Some("decimal:2"),
];

/// The names a rule ties by `==`, from the one its head writes to the one its
/// body reads, for each kind of relation it derives so.
const TIED: [(&str, &[&str]); 2] = [
    ("tied", &["size", "read"]),
    ("chained", &["size", "between", "read"]),
];

fn numbers() -> Vec<Value> {
    let decimal = |text: &str| Value::Decimal(text.parse().expect("a decimal"));
    vec![
        Value::UnsignedInt(4),
        Value::UnsignedInt(300),
        Value::SignedInt(-4),
        Value::Float(4.0),
        Value::Float(4.3),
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
    derive_through(relation, body, head, &["size"])
}

/// [`derive`], where the body reads the size as the last of `names` and `==`
/// ties each of them to the next. The head writes the first, `size`.
fn derive_through(
    relation: &str,
    body: Option<&str>,
    head: Option<&str>,
    names: &[&str],
) -> Option<DeductiveRule> {
    let mut when = vec![json!({
        "assert": { "with": {
            "size": typed("item/size", body),
            "name": { "the": "item/name", "as": "text:" }
        } },
        "where": { "this": var("this"), "size": var(names[names.len() - 1]), "name": var("name") }
    })];
    for pair in names.windows(2) {
        when.push(json!({ "assert": "==", "where": { "this": var(pair[0]), "is": var(pair[1]) } }));
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": both(relation, head) },
        "when": when
    }))
    .ok()?;
    descriptor.compile().ok()
}

/// Derives `relation` from `from`, a relation another rule derives, whose size
/// it reads as `size` and hands on: a number asked for reaches the first rule
/// through this one.
fn hand_on(relation: &str, from: &str, size: Option<&str>) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": both(relation, None) },
        "when": [{
            "assert": { "with": both(from, size) },
            "where": { "this": var("this"), "size": var("size"), "name": var("name") }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

fn both(relation: &str, size: Option<&str>) -> Json {
    json!({
        "size": typed(&format!("{relation}/size"), size),
        "name": { "the": format!("{relation}/name"), "as": "text:" }
    })
}

/// Asks `relation`, its size read as `size`, for the size `asked`, or for any.
fn asking((relation, size): (&str, Option<&str>), asked: Option<&Value>) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    let term = asked.map_or_else(|| Term::var("size"), |value| Term::Constant(value.clone()));
    terms.insert("size".into(), term);
    let predicate = serde_json::from_value(json!({ "with": both(relation, size) }))?;
    Ok(ConceptQuery { predicate, terms })
}

/// The rows `relation` gives, its size read as `size`, for the size `asked`.
async fn rows(
    branch: &Branch,
    env: &Env,
    (relation, size): (&str, Option<&str>),
    asked: Option<&Value>,
) -> Result<Vec<(String, Value)>> {
    let query = branch.select(asking((relation, size), asked)?);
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
/// other: where the rule is all there is, where a fact is stored beside it,
/// through a second rule, and where `==` stands between the body and the head.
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
                    let through = hand_on(&format!("through{at}x{to}"), &alone, head)?;
                    held = held.assert(&rule).assert(&other).assert(&through);
                    for (source, names) in TIED {
                        let relation = format!("{source}{at}x{to}");
                        let tied = derive_through(&relation, body, head, names);
                        held = held.assert(tied.expect("the rule with no tie is taken"));
                    }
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
            for (sources, read) in ["alone", "beside", "through", "tied", "chained"]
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
    assert!(asked > 0 && wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// The number `value` is read as by a field typed `kind`, or none where it
/// reads no such number: said here for each type by itself, not by the types
/// the engine reads with.
fn read_as(kind: Option<&str>, value: f64) -> Option<f64> {
    let down = value.floor();
    match kind {
        None | Some("number:" | "float:") => Some(value),
        Some(_) if value.is_infinite() => None,
        Some("decimal:") => Some(value),
        Some("natural:") => (down >= 0.0).then_some(down),
        Some("integer:") => Some(down),
        Some("natural:8") => (0.0..256.0).contains(&down).then_some(down),
        Some("decimal:2") => Some((value * 100.0 + 1e-9).floor() / 100.0),
        Some(kind) => panic!("{kind} is not said here"),
    }
}

/// [`derive`], its body a read of the size's attribute itself, through a
/// variable of the type `body`.
fn derive_from_attribute(relation: &str, body: &str, head: &str) -> Result<DeductiveRule> {
    let kind: Type = serde_json::from_value(body.into())?;
    let size = Term::<Any>::typed_var("size", Kind::from(kind));
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": both(relation, Some(head)) },
        "when": [
            {
                "assert": { "the": { "symbol:": "item/size" }, "cardinality": "one" },
                "where": { "of": var("this"), "is": serde_json::to_value(size)? }
            },
            {
                "assert": { "with": { "name": { "the": "item/name", "as": "text:" } } },
                "where": { "this": var("this"), "name": var("name") }
            }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// [`derive`], its body a read of the size as another variable, which equals
/// the one the head names: the premises in this order, or in the other.
fn derive_tied(relation: &str, body: &str, head: &str, last: bool) -> Result<DeductiveRule> {
    let mut when = vec![
        json!({ "assert": "==", "where": { "this": var("size"), "is": var("read") } }),
        json!({
            "assert": { "with": {
                "size": typed("item/size", Some(body)),
                "name": { "the": "item/name", "as": "text:" }
            } },
            "where": { "this": var("this"), "size": var("read"), "name": var("name") }
        }),
    ];
    if last {
        when.reverse();
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": both(relation, Some(head)) },
        "when": when
    }))?;
    Ok(descriptor.compile()?)
}

/// Which items a rule concludes, and which number of each. A comparison of a
/// read that asks for a number with one that asks for none cannot see a row
/// that both leave out.
#[dialog_common::test]
async fn it_concludes_every_number_as_its_head_reads_it() -> Result<()> {
    let sizes = [4.0, 300.0, -4.0, 4.3, 3.7, -0.5, 4.369];
    let mut held = Vec::new();
    for size in sizes {
        held.push((size, Value::Float(size)));
        held.push((size, Value::Decimal(size.to_string().parse()?)));
    }
    held.push((4.0, Value::UnsignedInt(4)));
    held.push((-4.0, Value::SignedInt(-4)));
    for size in [f64::INFINITY, f64::NEG_INFINITY] {
        held.push((size, Value::Float(size)));
    }
    let mut rules = Vec::new();
    let mut refused = Vec::new();
    for body in TYPES {
        for head in TYPES {
            let relation = format!("concluded{}", rules.len());
            match derive(&relation, body, head) {
                Some(rule) => rules.push((relation, body, head, rule)),
                None => refused.push((body.unwrap_or("any"), head.unwrap_or("any"))),
            }
        }
    }
    assert_eq!(
        refused,
        [
            ("integer:", "natural:"),
            ("float:", "natural:"),
            ("float:", "integer:"),
            ("float:", "decimal:"),
            ("decimal:", "natural:"),
            ("decimal:", "integer:"),
            ("decimal:", "float:"),
        ]
    );
    for (body, head) in [
        ("number:", "natural:8"),
        ("decimal:", "natural:8"),
        ("number:", "natural:"),
        ("number:", "integer:"),
        ("number:", "decimal:2"),
        ("float:", "decimal:2"),
        ("decimal:", "decimal:2"),
    ] {
        let relation = format!("concluded{}", rules.len());
        let rule = derive_from_attribute(&relation, body, head)?;
        rules.push((relation, Some(body), Some(head), rule));
        for last in [false, true] {
            let relation = format!("concluded{}", rules.len());
            let rule = derive_tied(&relation, body, head, last)?;
            rules.push((relation, Some(body), Some(head), rule));
        }
    }
    let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let mut facts = Vec::new();
        for (at, (_, size)) in held.iter().enumerate() {
            for (the, is) in [
                ("item/size", size.clone()),
                ("item/name", Value::String(format!("{at}"))),
            ] {
                let (the, of) = (the.parse()?, format!("item:{at}").parse()?);
                facts.push(Instruction::Assert(Fact { the, of, is }, Cardinality::One));
            }
        }
        let mut writes = upstream.transaction();
        for (_, _, _, rule) in &rules {
            writes = writes.assert(rule);
        }
        writes
            .integrate(facts.into_iter().collect::<Changes>())
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok(())
    })
    .await?;
    let mut wrong = Vec::new();
    for (relation, body, head, _) in &rules {
        let found = rows(&branch, &env, (relation, *head), None).await?;
        for (at, (size, stored)) in held.iter().enumerate() {
            let expected = read_as(*body, *size).and_then(|read| read_as(*head, read));
            let item = format!("item:{at}");
            let found = found.iter().find(|(this, _)| *this == item);
            let same = match (found, expected) {
                (Some((_, found)), Some(expected)) => found.reads_as(&Value::Float(expected)),
                (None, None) => true,
                _ => false,
            };
            if !same {
                wrong.push(format!(
                    "{relation}, {body:?} into {head:?}, {stored:?}: {found:?} for {expected:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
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
            .assert(derive("derived", None, head).expect("a rule"))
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

/// Asked for a number, the rule's body reads the numbers its type reads as
/// that one, and no others: it costs what the same answer costs where each is
/// that number itself, and less than every size does.
#[dialog_common::test]
async fn it_reads_only_the_numbers_read_as_the_one_asked_for() -> Result<()> {
    const SIZES: usize = 100;
    let three = Some(Value::UnsignedInt(3));
    let itself = first_read(SIZES, (false, None), three.clone()).await?;
    let read_down = first_read(SIZES, (true, Some("natural:")), three).await?;
    let every = first_read(SIZES, (true, Some("natural:")), None).await?;
    assert!(
        read_down.0 <= itself.0 + 1 && read_down.1 <= itself.1,
        "(blocks, trips) read down {read_down:?}, itself {itself:?}"
    );
    assert!(
        read_down.0 < every.0 && read_down.1 <= every.1,
        "(blocks, trips) read down {read_down:?}, every size {every:?}"
    );
    Ok(())
}

/// A decimal written with its places, asked of a rule whose body reads the
/// number as it is or down to the same places: a scan looks for it as it
/// does for any other number, and the relation is not read whole.
#[dialog_common::test]
async fn it_scans_for_a_decimal_its_rule_reads_as_written() -> Result<()> {
    const SIZES: usize = 100;
    let three = Value::UnsignedInt(3);
    let written = three.clone().viewed_as(ValueDataType::DecimalPlaces(2));
    for head in [None, Some("decimal:2")] {
        let itself = first_read(SIZES, (false, None), Some(three.clone())).await?;
        let asked = first_read(SIZES, (false, head), written.clone()).await?;
        assert!(
            asked.0 <= itself.0 + 1 && asked.1 <= itself.1,
            "{head:?}: (blocks, trips) by its places {asked:?}, the number {itself:?}"
        );
    }
    Ok(())
}

/// The same decimal, asked of a rule that has the number from two reads or
/// from a sum: it is asked of what the rule concludes, which every row it
/// concludes for a number that reads as it answers.
#[dialog_common::test]
async fn it_asks_a_rule_that_computes_for_a_decimal_by_its_places() -> Result<()> {
    let of = |the: &str, size: &str| {
        json!({
            "assert": { "with": { "size": { "the": the } } },
            "where": { "this": var("this"), "size": var(size) }
        })
    };
    let sum = json!({
        "assert": "math/sum",
        "where": { "of": var("part"), "with": { "natural:": 1 }, "is": var("size") }
    });
    let name = json!({
        "assert": { "with": { "name": { "the": "item/name", "as": "text:" } } },
        "where": { "this": var("this"), "name": var("name") }
    });
    let bodies = [
        (
            "twice",
            vec![of("item/size", "size"), of("item/other", "size")],
        ),
        ("summed", vec![of("item/part", "part"), sum]),
    ];
    let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let mut held = upstream.transaction();
        for (relation, body) in &bodies {
            let when: Vec<_> = body.iter().chain([&name]).collect();
            let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
                "deduce": { "with": both(relation, None) },
                "when": when
            }))?;
            held = held.assert(&rule.compile()?);
        }
        let mut facts = Vec::new();
        for (at, (size, other, part)) in [
            (4.361, 4.361, 3.361),
            (4.361, 4.362, 3.369),
            (4.36, 4.36, 3.365),
            (4.37, 4.37, 3.375),
        ]
        .into_iter()
        .enumerate()
        {
            for (the, is) in [
                ("item/size", Value::Float(size)),
                ("item/other", Value::Float(other)),
                ("item/part", Value::Float(part)),
                ("item/name", Value::String(format!("{at}"))),
            ] {
                let (the, of) = (the.parse()?, format!("item:{at}").parse()?);
                facts.push(Instruction::Assert(Fact { the, of, is }, Cardinality::One));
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
    let asked = "4.36".parse().map(Value::Decimal)?;
    let asked = asked.viewed_as(ValueDataType::DecimalPlaces(2));
    let asked = asked.expect("a number");
    for (relation, items) in [("twice", vec!["0", "2"]), ("summed", vec!["0", "1", "2"])] {
        let every = rows(&branch, &env, (relation, None), None).await?;
        let expected: Vec<_> = (every.into_iter())
            .filter(|(_, size)| size.reads_as(&asked))
            .collect();
        let found = rows(&branch, &env, (relation, None), Some(&asked)).await?;
        let names = |rows: &[(String, Value)]| -> Vec<String> {
            rows.iter().map(|(this, _)| this.clone()).collect()
        };
        assert_eq!(names(&found), names(&expected), "{relation}");
        let items: Vec<_> = items.iter().map(|at| format!("item:{at}")).collect();
        assert_eq!(names(&found), items, "{relation}");
    }
    Ok(())
}

/// Commits the size of the item `of`, and its name.
async fn hold<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    of: &str,
    size: Value,
) -> Result<()> {
    let mut facts = Vec::new();
    for (the, is) in [
        ("item/size", size),
        ("item/name", Value::String(of.to_string())),
    ] {
        let (the, of) = (the.parse()?, of.parse()?);
        facts.push(Instruction::Assert(Fact { the, of, is }, Cardinality::One));
    }
    branch
        .transaction()
        .integrate(facts.into_iter().collect::<Changes>())
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// A relation of several numbers for one item concludes each as the head reads
/// it, once where it reads two as one; a second rule that reads the conclusion
/// finds it. A subscription is told the same as the numbers come and go.
#[dialog_common::test]
async fn it_concludes_each_of_several_numbers_as_its_head_reads_it() -> Result<()> {
    let sizes = [4.3, 4.0, 3.7, 300.0, -0.5, 4.369];
    let many = |the: &str, kind: &str| json!({ "the": the, "as": kind, "cardinality": "many" });
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    for (at, (body, head)) in [
        ("number:", "natural:"),
        ("number:", "integer:"),
        ("number:", "decimal:2"),
        ("float:", "decimal:2"),
        ("decimal:", "decimal:2"),
        ("number:", "natural:8"),
    ]
    .into_iter()
    .enumerate()
    {
        let branch = repository
            .branch(format!("several{at}").as_str())
            .open()
            .perform(&session)
            .await?;
        let rule = |to: &str, head: &str, from: &str, body: &str| -> Result<DeductiveRule> {
            let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
                "deduce": { "with": { "size": many(to, head) } },
                "when": [{
                    "assert": { "with": { "size": many(from, body) } },
                    "where": { "this": var("this"), "size": var("size") }
                }]
            }))?;
            Ok(descriptor.compile()?)
        };
        branch
            .transaction()
            .assert(&rule("size/read", head, "item/sizes", body)?)
            .assert(&rule("size/again", head, "size/read", head)?)
            .commit()
            .publish()
            .perform(&session)
            .await?;
        let every = |relation: &str| -> Result<ConceptQuery> {
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("size".into(), Term::var("size"));
            let predicate =
                serde_json::from_value(json!({ "with": { "size": many(relation, head) } }))?;
            Ok(ConceptQuery { predicate, terms })
        };
        let mut kept = [
            branch.subscribe(every("size/read")?),
            branch.subscribe(every("size/again")?),
        ];
        let mut held: Vec<f64> = Vec::new();
        for turn in 0..2 * sizes.len() {
            let size = sizes[turn % sizes.len()];
            let the = "item/sizes".parse()?;
            let fact = Fact {
                the,
                of: "item:1".parse()?,
                is: Value::Float(size),
            };
            let change = if turn < sizes.len() {
                held.push(size);
                Instruction::Assert(fact, Cardinality::Many)
            } else {
                held.retain(|other| *other != size);
                Instruction::Retract(fact)
            };
            branch
                .transaction()
                .integrate([change].into_iter().collect::<Changes>())
                .commit()
                .publish()
                .perform(&session)
                .await?;
            let mut expected: Vec<f64> = held
                .iter()
                .filter_map(|size| read_as(Some(body), *size))
                .filter_map(|read| read_as(Some(head), read))
                .collect();
            expected.sort_by(f64::total_cmp);
            expected.dedup();
            for (relation, kept) in ["size/read", "size/again"].into_iter().zip(&mut kept) {
                kept.poll(&session).await?;
                let fresh = branch.select(every(relation)?).perform(&session).try_vec();
                let kept = kept.results().to_vec();
                for (way, rows) in [("kept", kept), ("asked afresh", fresh.await?)] {
                    let mut found = Vec::new();
                    for row in &rows {
                        let size = row.view("size").flatten().expect("a size").to_value()?;
                        found.push(size);
                    }
                    let same = found.len() == expected.len()
                        && expected.iter().all(|size| {
                            found
                                .iter()
                                .any(|other| other.reads_as(&Value::Float(*size)))
                        });
                    assert!(
                        same,
                        "{relation} {way}, {body} into {head}, of {held:?}: \
                         {found:?} for {expected:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A subscription to a number the rule reads down is told of an item whose
/// stored number is another one, when it comes and when it goes. The rule is
/// read through a second one, which hands on the number asked for, and one
/// more holds an `==` between its body and its head. Another writes the number
/// into a second field, of a type that keeps the fraction.
#[dialog_common::test]
async fn it_tells_a_subscription_of_a_number_read_down() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    let branch = repository.branch("main").open().perform(&session).await?;
    let through: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": both("through", None) },
        "when": [{
            "assert": { "with": both("derived", Some("natural:")) },
            "where": { "this": var("this"), "size": var("size"), "name": var("name") }
        }]
    }))?;
    let write = |the: &str, kind: &str, name: &str| json!({ "attribute": typed(the, Some(kind)), "of": var("this"), "is": var(name) });
    let twice: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [
            write("twice/size", "natural:8", "size"),
            write("twice/whole", "decimal:", "size"),
            write("twice/name", "text:", "name")
        ],
        "when": [{
            "assert": { "with": both("item", None) },
            "where": { "this": var("this"), "size": var("size"), "name": var("name") }
        }]
    }))?;
    branch
        .transaction()
        .assert(derive("derived", None, Some("natural:")).expect("a rule"))
        .assert(
            derive_through("tied", Some("decimal:"), Some("natural:8"), TIED[0].1).expect("a rule"),
        )
        .assert(&through.compile()?)
        .assert(&twice.compile()?)
        .commit()
        .publish()
        .perform(&session)
        .await?;
    hold(&branch, &session, "item:1", Value::Float(5.2)).await?;
    for (relation, kind) in [
        ("derived", Some("natural:")),
        ("through", None),
        ("tied", None),
        ("twice", None),
    ] {
        let four = Value::UnsignedInt(4);
        let mut four = branch.subscribe(asking((relation, kind), Some(&four))?);
        let first = four.poll(&session).await?.expect("the first poll");
        assert!(first.asserted.is_empty(), "{relation}");

        hold(&branch, &session, "item:1", Value::Float(4.3)).await?;
        let came = four.poll(&session).await?.expect("a size read as 4");
        assert_eq!(came.asserted.len(), 1, "{relation}");
        assert_eq!(came.asserted[0].entity().to_string(), "item:1");

        hold(&branch, &session, "item:1", Value::Float(5.2)).await?;
        let gone = four.poll(&session).await?.expect("a size read as 5");
        assert_eq!((gone.asserted.len(), gone.retracted.len()), (0, 1));
    }
    Ok(())
}

/// A rule that sums two numbers of any type into a natural concludes what a
/// natural reads their sum as, and makes neither of them one first (#1992,
/// #2297); a subscription is told as the numbers change, and a fresh read
/// answers the same.
#[dialog_common::test]
async fn it_follows_a_sum_of_numbers_its_head_does_not_convert() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    let branch = repository.branch("main").open().perform(&session).await?;
    let read = |the: &str, by: &str| {
        json!({
            "assert": { "with": { "n": { "the": the } } },
            "where": { "this": var("this"), "n": var(by) }
        })
    };
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "sum": typed("pair/sum", Some("natural:")) } },
        "when": [
            read("pair/first", "first"),
            { "assert": "math/sum",
              "where": { "of": var("first"), "with": var("second"), "is": var("sum") } },
            read("pair/second", "second")
        ]
    }))?;
    branch
        .transaction()
        .assert(&descriptor.compile()?)
        .commit()
        .publish()
        .perform(&session)
        .await?;
    let asking = || -> Result<ConceptQuery> {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("sum".into(), Term::var("sum"));
        let predicate = serde_json::from_value(
            json!({ "with": { "sum": typed("pair/sum", Some("natural:")) } }),
        )?;
        Ok(ConceptQuery { predicate, terms })
    };
    let mut kept = branch.subscribe(asking()?);
    for (first, second, expected) in [
        (1.5, 0.5, Some(2)),
        (1.0, 2.0, Some(3)),
        (1.0, 0.5, Some(1)),
        (-1.5, 0.5, None),
        (2.5, 2.25, Some(4)),
    ] {
        let mut facts = Vec::new();
        for (the, is) in [("pair/first", first), ("pair/second", second)] {
            let (the, of, is) = (the.parse()?, "pair:1".parse()?, Value::Float(is));
            facts.push(Instruction::Assert(Fact { the, of, is }, Cardinality::One));
        }
        branch
            .transaction()
            .integrate(facts.into_iter().collect::<Changes>())
            .commit()
            .publish()
            .perform(&session)
            .await?;
        kept.poll(&session).await?;
        let fresh = branch.select(asking()?).perform(&session).try_vec().await?;
        let expected: Vec<_> = expected.into_iter().map(Value::UnsignedInt).collect();
        for rows in [kept.results().to_vec(), fresh] {
            let mut found = Vec::new();
            for row in &rows {
                found.push(row.view("sum").flatten().expect("a sum").to_value()?);
            }
            assert_eq!(found, expected, "{first} + {second}");
    }
    Ok(())
}

/// A rule that writes a number into fields of two types is read in the round
/// trips and from the blocks of the same rule over one type, though it reads
/// its body for each: the two bodies read the same facts.
#[dialog_common::test]
async fn it_reads_two_fields_of_a_number_together() -> Result<()> {
    let shown = |asked: Option<u128>, whom: Option<&str>| -> Result<ConceptQuery> {
        let mut terms = Parameters::new();
        let this = match whom {
            Some(whom) => Term::Constant(Value::Entity(whom.parse()?)),
            None => Term::var("this"),
        };
        let first = asked.map(|asked| Term::Constant(Value::UnsignedInt(asked)));
        terms.insert("this".into(), this);
        terms.insert("a".into(), first.unwrap_or_else(|| Term::var("a")));
        terms.insert("b".into(), Term::var("b"));
        let predicate = serde_json::from_value(json!({ "with": {
            "a": typed("derived/a", None), "b": typed("derived/b", None)
        } }))?;
        Ok(ConceptQuery { predicate, terms })
    };
    for count in [1usize, 200, 4000] {
        for (asked, whom) in [(None, None), (Some(4), None), (None, Some(0))] {
            let mut costs = Vec::new();
            for heads in [["decimal:", "decimal:"], ["natural:8", "decimal:"]] {
                let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
                    let write = |the: &str, kind: &str| {
                        let of = var("this");
                        json!({ "attribute": typed(the, Some(kind)), "of": of, "is": var("n") })
                    };
                    let rule: DeduceDescriptor = serde_json::from_value(json!({
                        "deduce": [write("derived/a", heads[0]), write("derived/b", heads[1])],
                        "when": [{
                            "assert": { "with": { "v": typed("item/size", None) } },
                            "where": { "this": var("this"), "v": var("n") }
                        }]
                    }))?;
                    let mut facts = Vec::new();
                    for at in 0..count {
                        let is = Value::UnsignedInt((at % 200 + 4) as u128);
                        let (the, of) = ("item/size".parse()?, spread(at).parse()?);
                        facts.push(Instruction::Assert(Fact { the, of, is }, Cardinality::One));
                    }
                    upstream
                        .transaction()
                        .assert(&rule.compile()?)
                        .integrate(facts.into_iter().collect::<Changes>())
                        .commit()
                        .publish()
                        .perform(operator)
                        .await?;
                    Ok(())
                })
                .await?;
                env.reset();
                let whom = whom.map(spread);
                let query = shown(asked, whom.as_deref())?;
                let read = async { branch.select(query).perform(&env).try_vec().await };
                let (found, rounds) = env.rounds(Order::Together, read).await;
                costs.push((found?.len(), rounds.len(), env.fetched_blocks().0));
            }
            let (one, two) = (costs[0], costs[1]);
            assert!(one.0 > 0, "{count} {asked:?} {whom:?}");
            assert!(
                two.1 <= one.1 && two.2 <= one.2,
                "{count} items, {asked:?} of {whom:?}: {two:?} rather than {one:?}"
            );
        }
    }
    Ok(())
}
