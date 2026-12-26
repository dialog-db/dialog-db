//! A read of a type, of a relation derived on a cycle of rules, answers
//! what the read of no type answers that is of the type (#1329): it filters
//! what the cycle derives, and takes nothing from what the cycle derives it
//! from. Asked anew and by a subscription, as facts come and go, the rules
//! committed in every order. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Result, ensure};
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, Subscription};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn typed(name: &str, kind: &str) -> Json {
    json!({ "?": { "name": name, "type": { "type": { kind: {} } } } })
}

fn blank() -> Json {
    json!({ "?": {} })
}

fn read(the: &str, of: &str, is: Json) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var(of), "is": is }
    })
}

/// `the` of `?e` is `?v`, `when`.
fn rule(the: &str, when: Vec<Json>) -> Result<DeductiveRule> {
    let rule = json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": "many" },
            "of": var("e"),
            "is": var("v")
        }],
        "when": when
    });
    Ok(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?)
}

/// Rules deriving `d/p` on a cycle, by what the cycle reads of it.
fn programs() -> Result<Vec<(&'static str, Vec<DeductiveRule>)>> {
    Ok(vec![
        (
            "a value passed on where the next has one of any type",
            vec![rule(
                "d/p",
                vec![
                    read("b/g", "e", typed("v", "entity")),
                    read("d/p", "v", var("x")),
                ],
            )?],
        ),
        (
            "the same, the value it reads unnamed",
            vec![rule(
                "d/p",
                vec![
                    read("b/g", "e", typed("v", "entity")),
                    read("d/p", "v", blank()),
                ],
            )?],
        ),
        (
            "a number where the next has one of any type",
            vec![rule(
                "d/p",
                vec![
                    read("b/k", "e", var("v")),
                    read("b/g", "e", typed("y", "entity")),
                    read("d/p", "y", var("x")),
                ],
            )?],
        ),
        (
            "a cycle that reads texts alone beside a value of another type",
            vec![
                rule("d/p", vec![read("b/g", "e", var("v"))])?,
                rule(
                    "d/p",
                    vec![
                        read("b/g", "e", typed("y", "entity")),
                        read("d/p", "y", typed("v", "text")),
                    ],
                )?,
            ],
        ),
        (
            "two relations, one read as texts and as any",
            vec![
                rule("c/q", vec![read("d/p", "e", typed("v", "text"))])?,
                rule(
                    "c/q",
                    vec![read("b/k", "e", blank()), read("d/p", "e", var("v"))],
                )?,
                rule(
                    "d/p",
                    vec![
                        read("b/g", "e", typed("y", "entity")),
                        read("c/q", "y", var("v")),
                    ],
                )?,
            ],
        ),
    ])
}

fn orders<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.is_empty() {
        return vec![Vec::new()];
    }
    (0..items.len())
        .flat_map(|first| {
            let mut rest = items.to_vec();
            let first = rest.remove(first);
            orders(&rest).into_iter().map(move |mut order| {
                order.insert(0, first.clone());
                order
            })
        })
        .collect()
}

fn fact(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse::<Entity>()?,
        is,
        cardinality: Some(Cardinality::Many),
    })
}

/// One commit of the run: what it asserts and what it retracts.
type Step = (Vec<AttributeStatement>, Vec<AttributeStatement>);

/// `t:a` leads to `t:b` to `t:c` to `t:d`, whose `d/p` comes and goes, of
/// one type after another.
fn steps() -> Result<Vec<Step>> {
    let to = |of: &str, to: &str| fact("b/g", of, Value::Entity(to.parse()?));
    let held = |is: Value| fact("d/p", "t:d", is);
    let text = |text: &str| Value::String(text.into());
    Ok(vec![
        (
            vec![
                to("t:a", "t:b")?,
                to("t:c", "t:d")?,
                fact("b/k", "t:a", Value::UnsignedInt(7))?,
                fact("b/k", "t:b", text("k"))?,
                fact("b/k", "t:c", Value::SignedInt(-7))?,
            ],
            vec![],
        ),
        (vec![held(Value::Boolean(true))?], vec![]),
        (vec![to("t:b", "t:c")?], vec![]),
        (vec![held(text("s"))?], vec![]),
        (vec![], vec![held(Value::Boolean(true))?]),
        (vec![held(Value::SignedInt(-3))?], vec![held(text("s"))?]),
        (vec![fact("b/g", "t:b", text("g"))?], vec![]),
        (vec![], vec![to("t:b", "t:c")?]),
        (vec![to("t:b", "t:c")?], vec![held(Value::SignedInt(-3))?]),
        (vec![held(Value::Entity("t:e".parse()?))?], vec![]),
    ])
}

/// How a value is named: a number by the number it is, whichever type it is
/// read as.
fn named(value: Option<&Value>) -> String {
    match value {
        Some(Value::UnsignedInt(number)) => format!("number {number}"),
        Some(Value::SignedInt(number)) => format!("number {number}"),
        value => format!("{value:?}"),
    }
}

fn spelled(rows: &[PremiseRow]) -> BTreeSet<String> {
    rows.iter()
        .map(|row| format!("{:?} {}", row.get("e"), named(row.get("v"))))
        .collect()
}

/// `the` read as `kind` declares: a type, and none for `None`.
fn declared(the: &str, kind: Option<&str>) -> Result<Vec<Premise>> {
    let mut field = json!({ "the": the, "cardinality": "many" });
    if let Some(kind) = kind {
        field["as"] = json!(kind);
    }
    Ok(vec![Premise::Assert(
        serde_json::from_value::<Proposition>(json!({
            "assert": { "with": { "v": field } },
            "where": { "this": var("e"), "v": var("v") }
        }))?,
    )])
}

/// A type: how a field declares it, how a variable is written of it, and
/// whether a value is of it.
type Kind = (&'static str, Option<&'static str>, fn(&Value) -> bool);

const KINDS: [Kind; 5] = [
    ("entity:", Some("entity"), |value| {
        matches!(value, Value::Entity(_))
    }),
    ("text:", Some("text"), |value| {
        matches!(value, Value::String(_))
    }),
    ("boolean:", None, |value| matches!(value, Value::Boolean(_))),
    ("integer:", Some("int"), |value| {
        matches!(value, Value::SignedInt(_) | Value::UnsignedInt(_))
    }),
    ("natural:", None, |value| match value {
        Value::UnsignedInt(_) => true,
        Value::SignedInt(number) => *number >= 0,
        _ => false,
    }),
];

struct Asked {
    query: PremiseQuery,
    live: Subscription<PremiseQuery>,
    held: BTreeSet<String>,
}

impl Asked {
    fn new(branch: &Branch, premises: Vec<Premise>) -> Result<Self> {
        let query = PremiseQuery::new(premises, ["e", "v"])?;
        Ok(Self {
            live: branch.subscribe(query.clone()),
            query,
            held: BTreeSet::new(),
        })
    }

    /// The rows anew, which the subscription holds as well.
    async fn rows<S: PeerSpace>(
        &mut self,
        branch: &Branch,
        session: &Peer<S, Session>,
    ) -> Result<Vec<PremiseRow>> {
        let rows = branch
            .query()
            .select(self.query.clone())
            .perform(session)
            .try_vec()
            .await?;
        let fresh = spelled(&rows);
        if let Some(change) = self.live.poll(session).await? {
            for gone in spelled(&change.retracted) {
                self.held.remove(&gone);
            }
            self.held.extend(spelled(&change.asserted));
        }
        ensure!(self.held == fresh, "live {:?}, anew {fresh:?}", self.held);
        Ok(rows)
    }
}

async fn a_type_filters_a_cycle<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let mut wrong = Vec::new();
    // How many rows of each type were read, so that none is held to
    // nothing alone.
    let mut met: BTreeMap<&str, usize> = BTreeMap::new();
    for (program, rules) in programs()? {
        for (order, rules) in orders(&rules).into_iter().enumerate() {
            let repo = test_repo(session, peer).await;
            let branch = repo.branch("main").open().perform(session).await?;
            for rule in &rules {
                let transaction = branch.transaction().assert(rule);
                transaction.commit().publish().perform(session).await?;
            }
            for the in ["d/p", "c/q"] {
                let mut any = Asked::new(&branch, declared(the, None)?)?;
                let mut asked = Vec::new();
                for (field, variable, of) in KINDS {
                    asked.push((field, of, Asked::new(&branch, declared(the, Some(field))?)?));
                    if let Some(variable) = variable {
                        let premise = serde_json::from_value::<Proposition>(read(
                            the,
                            "e",
                            typed("v", variable),
                        ))?;
                        let premises = vec![Premise::Assert(premise)];
                        asked.push((variable, of, Asked::new(&branch, premises)?));
                    }
                }
                for (step, (asserted, retracted)) in steps()?.into_iter().enumerate() {
                    let mut transaction = branch.transaction();
                    for gone in &retracted {
                        transaction = transaction.retract(gone.clone());
                    }
                    for new in &asserted {
                        transaction = transaction.assert(new.clone());
                    }
                    transaction.commit().publish().perform(session).await?;
                    let at = format!("{program}, order {order}, {the} at step {step}");
                    let every = any.rows(&branch, session).await?;
                    for (kind, of, asked) in &mut asked {
                        let expected: Vec<PremiseRow> = every
                            .iter()
                            .filter(|row| row.get("v").is_some_and(|value| of(value)))
                            .cloned()
                            .collect();
                        let expected = spelled(&expected);
                        *met.entry(kind).or_default() += expected.len();
                        match asked.rows(&branch, session).await {
                            Ok(rows) if spelled(&rows) == expected => {}
                            Ok(rows) => wrong.push(format!(
                                "{at} as {kind}: {:?}, not {expected:?}",
                                spelled(&rows)
                            )),
                            Err(error) => wrong.push(format!("{at} as {kind}: {error}")),
                        }
                    }
                }
                // The next relation is read as the facts come again.
                let mut transaction = branch.transaction();
                for (asserted, _) in steps()? {
                    for held in asserted {
                        transaction = transaction.retract(held);
                    }
                }
                transaction.commit().publish().perform(session).await?;
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    for (field, _, _) in KINDS {
        assert!(met[field] > 0, "no row is read as {field}");
    }
    Ok(())
}

/// [`a_type_filters_a_cycle`] on the volatile provider, on every target.
#[dialog_common::test]
async fn it_filters_a_cycle_by_a_type_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    a_type_filters_a_cycle(&session, &peer).await
}

/// [`a_type_filters_a_cycle`] on the filesystem provider. A wasm build has
/// no filesystem: there `it_filters_a_cycle_by_a_type_on_a_volatile_branch`
/// runs the same scenario on the volatile one.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_filters_a_cycle_by_a_type_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    a_type_filters_a_cycle(&session, &peer).await
}

/// Prints what the programs of #1824 answer.
#[dialog_common::test]
async fn probe_cycle_type_1824() -> Result<()> {
    let (session, peer) = &test_session_with_peer().await;
    let one = |the: &str, of: &str, is: Json| {
        json!({ "assert": { "the": { "symbol:": the }, "cardinality": "one" },
                "where": { "of": var(of), "is": is } })
    };
    let single = |the: &str, when: Vec<Json>| -> Result<DeductiveRule> {
        let rule = json!({ "deduce": [{ "attribute": { "the": the, "cardinality": "one" },
            "of": var("e"), "is": var("v") }], "when": when });
        Ok(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?)
    };
    let stored = |of: &str, is: Value| -> Result<AttributeStatement> {
        let mut fact = fact("k/e", of, is)?;
        fact.cardinality = None;
        Ok(fact)
    };
    let up = fact("k/up", "t:2", Value::Entity("t:1".parse()?))?;
    let text = Value::String("x".into());
    let number = Value::UnsignedInt(1);
    for (name, typed_as, first, second) in [
        (
            "1: rule reads natural",
            Some("uint"),
            number.clone(),
            text.clone(),
        ),
        (
            "1b: rule reads text",
            Some("text"),
            text.clone(),
            number.clone(),
        ),
        ("2: rule reads any", None, number.clone(), text.clone()),
    ] {
        for head in ["k/e", "k/z"] {
            let repo = test_repo(session, peer).await;
            let branch = repo.branch("main").open().perform(session).await?;
            let is = match typed_as {
                Some(kind) => typed("v", kind),
                None => var("v"),
            };
            let made = single(
                head,
                vec![one("k/up", "e", typed("y", "entity")), one("k/e", "y", is)],
            );
            let rule = match made {
                Ok(rule) => rule,
                Err(error) => {
                    println!("P {name} {head}: {error}");
                    continue;
                }
            };
            branch
                .transaction()
                .assert(&rule)
                .commit()
                .publish()
                .perform(session)
                .await?;
            branch
                .transaction()
                .assert(up.clone())
                .assert(stored("t:1", first.clone())?)
                .commit()
                .publish()
                .perform(session)
                .await?;
            branch
                .transaction()
                .assert(stored("t:1", second.clone())?)
                .commit()
                .publish()
                .perform(session)
                .await?;
            for kind in [None, Some("natural:"), Some("text:")] {
                let mut field = json!({ "the": head, "cardinality": "one" });
                if let Some(kind) = kind {
                    field["as"] = json!(kind);
                }
                let premise = Premise::Assert(serde_json::from_value::<Proposition>(json!({
                    "assert": { "with": { "v": field } }, "where": { "this": var("e"), "v": var("v") } }))?);
                let rows = branch
                    .query()
                    .select(PremiseQuery::new(vec![premise], ["e", "v"])?)
                    .perform(session)
                    .try_vec()
                    .await;
                println!(
                    "P {name}, into {head}, asked as {kind:?}: {:?}",
                    rows.map(|rows| spelled(&rows))
                        .map_err(|error| error.to_string())
                );
            }
        }
    }
    for (first, second) in [(10u32, 12u32), (12, 10)] {
        for with in [false, true] {
            for swapped in [false, true] {
                let repo = test_repo(session, peer).await;
                let branch = repo.branch("main").open().perform(session).await?;
                let (many, single) = if swapped { ("b", "a") } else { ("a", "b") };
                let concept = json!({ "with": {
                    many: { "the": "r/d", "cardinality": "many" },
                    single: { "the": "r/d", "cardinality": "one" } } });
                if with {
                    let rule = rule(
                        "r/d",
                        vec![json!({ "assert": concept,
                        "where": { "this": var("e"), many: var("v"), single: var("w") } })],
                    )?;
                    branch
                        .transaction()
                        .assert(&rule)
                        .commit()
                        .publish()
                        .perform(session)
                        .await?;
                }
                for number in [first, second] {
                    branch
                        .transaction()
                        .assert(fact("r/d", "t:p", Value::UnsignedInt(number.into()))?)
                        .commit()
                        .publish()
                        .perform(session)
                        .await?;
                }
                let premise = Premise::Assert(serde_json::from_value::<Proposition>(json!({
                    "assert": concept, "where": { "this": var("e"), many: var("m"), single: var("o") } }))?);
                let rows = branch
                    .query()
                    .select(PremiseQuery::new(vec![premise], ["m", "o"])?)
                    .perform(session)
                    .try_vec()
                    .await?;
                let rows: BTreeSet<String> = rows
                    .iter()
                    .map(|row| format!("{}/{}", named(row.get("m")), named(row.get("o"))))
                    .collect();
                println!("P table {first} then {second}, rule {with}, swapped {swapped}: {rows:?}");
            }
        }
    }
    Ok(())
}
