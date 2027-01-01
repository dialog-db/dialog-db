#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::AttributeStatement;
use crate::query::{Application as _, Output as _};
use crate::rule::{DeductiveRule, DeductiveRuleDescriptor};
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::{Cardinality, ConceptQuery, Entity, Parameters, Relation, Term, Value};
use anyhow::Result;
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, BTreeSet};

const NATURAL: &str = "natural:";
const ENTITY: &str = "entity:";

/// What each thing holds.
type Held = BTreeMap<String, BTreeSet<u64>>;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn field(the: &str, kind: &str, cardinality: Cardinality) -> Json {
    json!({ "with": { "v": { "the": the, "as": kind, "cardinality": cardinality.name() } } })
}

fn one(the: &str, kind: &str, of: &str, is: &str) -> Json {
    let read = field(the, kind, Cardinality::One);
    json!({ "assert": read, "where": { "this": var(of), "v": var(is) } })
}

fn many(the: &str, of: &str, is: &str) -> Json {
    let read = field(the, NATURAL, Cardinality::Many);
    json!({ "assert": read, "where": { "this": var(of), "v": var(is) } })
}

fn rule(head: Json, when: Vec<Json>) -> Result<DeductiveRule> {
    let rule = json!({ "deduce": head, "when": when });
    let rule: DeductiveRuleDescriptor = serde_json::from_value(rule)?;
    Ok(rule.compile()?)
}

fn depth(when: Vec<Json>) -> Result<DeductiveRule> {
    rule(field("t/depth", NATURAL, Cardinality::One), when)
}

/// A thing is one deeper than what it is under, and than what it is under
/// also.
fn counted() -> Result<Vec<DeductiveRule>> {
    let deeper = |link: &str| {
        let one_more = json!({ "of": var("p"), "with": 1, "is": var("v") });
        depth(vec![
            one(link, ENTITY, "this", "u"),
            one("t/depth", NATURAL, "u", "p"),
            json!({ "assert": "math/sum", "where": one_more }),
        ])
    };
    Ok(vec![
        depth(vec![one("t/from", NATURAL, "this", "v")])?,
        deeper("t/up")?,
        deeper("t/also")?,
    ])
}

/// A thing is as deep as either, by way of a relation of many values.
fn handed_on() -> Result<Vec<DeductiveRule>> {
    let alike = |link: &str| {
        depth(vec![
            one(link, ENTITY, "this", "u"),
            many("t/seen", "u", "v"),
        ])
    };
    let seen = field("t/seen", NATURAL, Cardinality::Many);
    Ok(vec![
        depth(vec![one("t/from", NATURAL, "this", "v")])?,
        rule(seen, vec![one("t/depth", NATURAL, "this", "v")])?,
        alike("t/up")?,
        alike("t/also")?,
    ])
}

fn thing(name: &str) -> Result<Entity> {
    Ok(format!("thing:{name}").parse()?)
}

/// A fact, and which commit it is in.
type Fact = (usize, &'static str, &'static str, Is);

#[derive(Clone, Copy, Debug)]
enum Is {
    Number(u64),
    Thing(&'static str),
}

/// What each of `the` answers of `facts` by `rules`.
async fn read<const N: usize>(
    rules: Vec<DeductiveRule>,
    facts: &[Fact],
    the: [(&str, Cardinality); N],
) -> Result<[Held; N]> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let commits: BTreeSet<usize> = facts.iter().map(|fact| fact.0).collect();
    for commit in commits {
        let mut transaction = branch.transaction();
        for (_, of, the, is) in facts.iter().filter(|fact| fact.0 == commit) {
            transaction = transaction.assert(AttributeStatement {
                the: the.parse::<Relation>()?,
                of: thing(of)?,
                is: match is {
                    Is::Number(number) => Value::UnsignedInt(u128::from(*number)),
                    Is::Thing(name) => Value::Entity(thing(name)?),
                },
                cardinality: Some(Cardinality::One),
            });
        }
        transaction.commit().publish().perform(&operator).await?;
    }
    let mut registry = RuleRegistry::new();
    for rule in rules {
        registry.register(rule)?;
    }
    let source = TestEnv::new(&branch, &operator, registry);
    let mut answers = [(); N].map(|()| Held::new());
    for (answer, (the, cardinality)) in answers.iter_mut().zip(the) {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("v".into(), Term::var("v"));
        let query = ConceptQuery {
            predicate: serde_json::from_value(field(the, NATURAL, cardinality))?,
            terms,
        };
        for row in query.perform(&source).try_vec().await? {
            let number = match row.source().value_of("v") {
                Some(Value::UnsignedInt(number)) => u64::try_from(*number)?,
                other => anyhow::bail!("a natural number, not {other:?}"),
            };
            let held = answer.entry(row.entity().to_string()).or_default();
            held.insert(number);
        }
    }
    Ok(answers)
}

const DEPTH: (&str, Cardinality) = ("t/depth", Cardinality::One);
const SEEN: (&str, Cardinality) = ("t/seen", Cardinality::Many);

/// `c` is under `p` and under `q` also, and `d` is under `c`; the link that
/// `last` names is the newer.
fn contested(last: &str) -> Vec<Fact> {
    let newer = |link: &str| usize::from(link == last);
    vec![
        (0, "p", "t/from", Is::Number(1)),
        (0, "q", "t/from", Is::Number(5)),
        (newer("t/up"), "c", "t/up", Is::Thing("p")),
        (newer("t/also"), "c", "t/also", Is::Thing("q")),
        (2, "d", "t/up", Is::Thing("c")),
    ]
}

fn held(of: &[(&str, u64)]) -> Result<Held> {
    let of = of.iter();
    of.map(|(name, number)| Ok((thing(name)?.to_string(), BTreeSet::from([*number]))))
        .collect()
}

/// A count goes on from the value that is read, whichever that is, and not
/// from the other.
#[dialog_common::test]
async fn it_counts_on_from_the_value_that_is_read() -> Result<()> {
    for (last, c) in [("t/up", 2), ("t/also", 6)] {
        let [depth] = read(counted()?, &contested(last), [DEPTH]).await?;
        let expected = held(&[("p", 1), ("q", 5), ("c", c), ("d", c + 1)])?;
        assert_eq!(depth, expected, "{last} last");
    }
    Ok(())
}

/// A relation of many values holds of the one that is read, and what comes of
/// it is of that one.
#[dialog_common::test]
async fn it_hands_on_the_value_that_is_read_alone() -> Result<()> {
    for (last, c) in [("t/up", 1), ("t/also", 5)] {
        let [depth, seen] = read(handed_on()?, &contested(last), [DEPTH, SEEN]).await?;
        let expected = held(&[("p", 1), ("q", 5), ("c", c), ("d", c)])?;
        assert_eq!(depth, expected, "{last} last");
        assert_eq!(seen, expected, "{last} last");
    }
    Ok(())
}

/// What reads one thing of a ring waits for all of it: another may still make
/// the value it read stand newer.
#[dialog_common::test]
async fn it_waits_for_a_whole_ring() -> Result<()> {
    // The ring of `a` and `c` makes the 5 of `a` stand as the last of these,
    // which is newer than the 8 of `b`.
    let facts = [
        (0, "c", "t/from", Is::Number(6)),
        (1, "a", "t/from", Is::Number(5)),
        (2, "d", "t/also", Is::Thing("b")),
        (3, "a", "t/up", Is::Thing("c")),
        (4, "b", "t/from", Is::Number(8)),
        (4, "b", "t/also", Is::Thing("a")),
        (5, "c", "t/also", Is::Thing("a")),
    ];
    let [depth, seen] = read(handed_on()?, &facts, [DEPTH, SEEN]).await?;
    assert_eq!(depth, seen);
    let of = |name: &str| Ok::<_, anyhow::Error>(depth[&thing(name)?.to_string()].clone());
    assert_eq!(of("d")?, of("b")?, "{depth:?}");
    Ok(())
}

/// A rule may read its own relation by way of a concept of several fields.
/// What it concludes from a newer fact stands, and no row of the concept that
/// holds the value it replaces.
#[dialog_common::test]
async fn it_keeps_what_a_rule_concludes_from_a_concept_that_holds_it() -> Result<()> {
    let mut pair = field("t/from", NATURAL, Cardinality::One);
    pair["with"]["depth"] = field("t/depth", NATURAL, Cardinality::One)["with"]["v"].clone();
    let both = |from: &str, held: &str| {
        let terms = json!({ "this": var("this"), "v": var(from), "depth": var(held) });
        json!({ "assert": pair, "where": terms })
    };
    let rules = || {
        Ok::<_, anyhow::Error>(vec![
            depth(vec![both("v", "before")])?,
            rule(
                field("t/seen", NATURAL, Cardinality::Many),
                vec![both("from", "v")],
            )?,
            depth(vec![
                one("t/up", ENTITY, "this", "u"),
                many("t/seen", "u", "v"),
            ])?,
        ])
    };
    for (stored, given, c) in [(0, 1, 20), (1, 0, 21)] {
        let facts = [
            (stored, "c", "t/depth", Is::Number(21)),
            (given, "c", "t/from", Is::Number(20)),
            (2, "d", "t/up", Is::Thing("c")),
        ];
        let [depth, seen] = read(rules()?, &facts, [DEPTH, SEEN]).await?;
        assert_eq!(depth, held(&[("c", c), ("d", c)])?, "the rule's in {given}");
        assert_eq!(seen, held(&[("c", c)])?, "the rule's in {given}");
    }
    Ok(())
}

/// Two relations may take their value from one another by way of a concept
/// that holds both. They come to the newest, and not to one each.
#[dialog_common::test]
async fn it_brings_two_that_read_each_other_to_the_newest() -> Result<()> {
    const LEVEL: (&str, Cardinality) = ("t/level", Cardinality::One);
    let single = |the: &str| field(the, NATURAL, Cardinality::One)["with"]["v"].clone();
    let both = json!({ "with": { "depth": single("t/depth"), "level": single("t/level") } });
    let read_of = |taken: &str, left: &str| {
        let mut terms = json!({ "this": var("this") });
        terms[taken] = var("v");
        terms[left] = var("before");
        json!({ "assert": both, "where": terms })
    };
    let level = |when| rule(field("t/level", NATURAL, Cardinality::One), when);
    let rules = vec![
        depth(vec![one("t/from", NATURAL, "this", "v")])?,
        level(vec![read_of("depth", "level")])?,
        depth(vec![read_of("level", "depth")])?,
    ];
    let facts = [
        (0, "c", "t/level", Is::Number(2)),
        (1, "c", "t/from", Is::Number(7)),
    ];
    let [depth, level] = read(rules, &facts, [DEPTH, LEVEL]).await?;
    assert_eq!(depth, held(&[("c", 7)])?);
    assert_eq!(level, depth);
    Ok(())
}
