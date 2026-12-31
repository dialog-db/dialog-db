#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::AttributeStatement;
use crate::concept::query::growth::Limits;
use crate::query::{Application as _, Output as _};
use crate::recall::evaluations;
use crate::rule::{DeduceDescriptor, DeductiveRule};
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::{Cardinality, ConceptQuery, Entity, Parameters, Relation, Term, Value};
use anyhow::Result;
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;

/// More rounds than any recursion found to have no end takes here, and far
/// fewer than the limits take to stop one.
const FEW: usize = 100;

/// The type of the numbers counted.
const KINDS: [&str; 3] = ["natural:", "integer:", "float:"];

type Rows = BTreeSet<(String, String)>;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn field(the: &str, kind: &str) -> Json {
    json!({ "with": { "is": { "the": the, "as": kind, "cardinality": "many" } } })
}

fn read(the: &str, kind: &str, of: &str, is: &str) -> Json {
    json!({ "assert": field(the, kind), "where": { "this": var(of), "is": var(is) } })
}

/// `?is` is `?of` with `with`.
fn sum(of: &str, with: Json, is: &str) -> Json {
    json!({ "assert": "math/sum", "where": { "of": var(of), "with": with, "is": var(is) } })
}

fn less(of: &str, than: Json) -> Json {
    json!({ "assert": "<", "where": { "of": var(of), "with": than } })
}

fn rule(head: &str, kind: &str, when: Vec<Json>) -> Result<DeductiveRule> {
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": head, "as": kind, "cardinality": "many" },
            "of": var("a"),
            "is": var("n")
        }],
        "when": when
    }))?;
    Ok(rule.compile()?)
}

/// A count of `kind` that starts where `n/start` says, and goes on from `?b`
/// to `?a` over each `n/next` where `then` makes `?n` of `?m`.
fn counting(kind: &str, then: Vec<Json>) -> Result<Vec<DeductiveRule>> {
    let mut when = vec![
        read("n/count", kind, "b", "m"),
        read("n/next", "entity:", "b", "a"),
    ];
    when.extend(then);
    Ok(vec![
        rule("n/count", kind, vec![read("n/start", kind, "a", "n")])?,
        rule("n/count", kind, when)?,
    ])
}

fn thing(at: usize) -> Entity {
    format!("thing:{at}").parse().expect("an entity")
}

/// `the` of a thing.
type Fact = (&'static str, usize, Value);

/// Each of `size` things leads to the next, and the last to the first.
fn round(size: usize) -> Vec<Fact> {
    (0..size)
        .map(|at| ("n/next", at, Value::Entity(thing((at + 1) % size))))
        .collect()
}

/// Each of `size` things leads to the next.
fn chain(size: usize) -> Vec<Fact> {
    let mut facts = round(size);
    facts.pop();
    facts
}

/// The counts `rules` make of `facts`, and in how many rounds.
async fn counted(kind: &str, rules: Vec<DeductiveRule>, facts: Vec<Fact>) -> Result<(Rows, usize)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for (the, of, is) in facts {
        transaction = transaction.assert(AttributeStatement {
            the: the.parse::<Relation>()?,
            of: thing(of),
            is,
            cardinality: Some(Cardinality::Many),
        });
    }
    transaction.commit().publish().perform(&operator).await?;
    let mut registry = RuleRegistry::new();
    for rule in rules {
        registry.register(rule)?;
    }
    let source = TestEnv::new(&branch, &operator, registry);
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("is".into(), Term::var("is"));
    let query = ConceptQuery {
        predicate: serde_json::from_value(field("n/count", kind))?,
        terms,
    };
    evaluations::take_rounds();
    let found = query.perform(&source).try_vec().await?;
    let rounds = evaluations::take_rounds();
    let rows = found.iter().map(|row| {
        let number = row.source().value_of("is");
        (row.entity().to_string(), format!("{number:?}"))
    });
    Ok((rows.collect(), rounds))
}

/// A number of `kind`.
fn number(kind: &str, is: i32) -> Value {
    match kind {
        "natural:" => Value::UnsignedInt(is.unsigned_abs().into()),
        "integer:" => Value::SignedInt(is.into()),
        _ => Value::Float(is.into()),
    }
}

/// `rules` have no end over `facts`: that is found in a few rounds, and only
/// what `n/start` says is answered.
async fn assert_endless(kind: &str, rules: Vec<DeductiveRule>, mut facts: Vec<Fact>) -> Result<()> {
    facts.push(("n/start", 0, number(kind, 3)));
    let (rows, rounds) = counted(kind, rules, facts).await?;
    let start = format!("{:?}", Some(number(kind, 3)));
    assert_eq!(rows, Rows::from([(thing(0).to_string(), start)]), "{kind}");
    assert!(rounds < FEW, "{kind}: {rounds} rounds");
    Ok(())
}

/// One more for every link round a loop has no end, however long the loop is
/// and of whatever type the number.
#[dialog_common::test]
async fn it_finds_a_count_round_a_loop_in_a_few_rounds() -> Result<()> {
    for kind in KINDS {
        for size in [1, 2, 7, 30] {
            let one = json!({ kind: 1 });
            let rules = counting(kind, vec![sum("m", one, "n")])?;
            assert_endless(kind, rules, round(size)).await?;
        }
    }
    Ok(())
}

/// Nor has one less.
#[dialog_common::test]
async fn it_finds_a_count_down_round_a_loop() -> Result<()> {
    let less = json!({
        "assert": "math/difference",
        "where": { "of": var("m"), "subtract": { "integer:": 1 }, "is": var("n") }
    });
    assert_endless("integer:", counting("integer:", vec![less])?, round(3)).await
}

/// What a link adds may be read from a fact. Round a loop whose links add and
/// take away it is what they come to that tells.
#[dialog_common::test]
async fn it_goes_by_what_the_links_of_a_loop_come_to() -> Result<()> {
    let kind = "integer:";
    let gains = |gains: [i32; 3]| {
        let gains = gains.into_iter().enumerate();
        let mut facts = round(3);
        facts.extend(gains.map(|(at, gain)| ("n/gain", at, number(kind, gain))));
        facts
    };
    let rules = || {
        let gain = read("n/gain", kind, "b", "g");
        counting(kind, vec![gain, sum("m", var("g"), "n")])
    };
    for endless in [[1, 2, 3], [5, -2, -2], [0, 0, 1], [-1, 0, 0], [2, -7, 4]] {
        assert_endless(kind, rules()?, gains(endless)).await?;
    }
    for (ends, counts) in [([0, 0, 0], [3, 3, 3]), ([5, -2, -3], [3, 8, 6])] {
        let mut facts = gains(ends);
        facts.push(("n/start", 0, number(kind, 3)));
        let (rows, _) = counted(kind, rules()?, facts).await?;
        let expected = counts.into_iter().enumerate().map(|(at, count)| {
            let count = format!("{:?}", Some(number(kind, count)));
            (thing(at).to_string(), count)
        });
        assert_eq!(rows, expected.collect(), "{ends:?}");
    }
    Ok(())
}

/// Of two loops at one thing one adds as much as the other takes away: each
/// comes to something, though both come to nothing together.
#[dialog_common::test]
async fn it_finds_a_loop_beside_one_that_takes_away_as_much() -> Result<()> {
    let kind = "integer:";
    let by = |link: &str, with: i32| {
        rule(
            "n/count",
            kind,
            vec![
                read("n/count", kind, "b", "m"),
                read(link, "entity:", "b", "a"),
                sum("m", json!({ kind: with }), "n"),
            ],
        )
    };
    let start = rule("n/count", kind, vec![read("n/start", kind, "a", "n")])?;
    let facts = vec![
        ("n/start", 0, number(kind, 3)),
        ("n/up", 0, Value::Entity(thing(0))),
        ("n/down", 0, Value::Entity(thing(0))),
    ];
    let rules = vec![start, by("n/up", 1)?, by("n/down", -1)?];
    let (rows, rounds) = counted(kind, rules, facts).await?;
    let start = format!("{:?}", Some(number(kind, 3)));
    assert_eq!(rows, Rows::from([(thing(0).to_string(), start)]));
    assert!(rounds < 3 * FEW, "{rounds} rounds");
    Ok(())
}

/// A count over links that never lead round ends, however long, and so does
/// one that is compared with a number it comes to: each is answered whole.
#[dialog_common::test]
async fn it_leaves_a_count_that_ends_whole() -> Result<()> {
    let kind = "natural:";
    let one = || sum("m", json!({ kind: 1 }), "n");
    let mut facts = chain(200);
    facts.push(("n/start", 0, number(kind, 3)));
    let (rows, _) = counted(kind, counting(kind, vec![one()])?, facts).await?;
    assert_eq!(rows.len(), 200);

    for (then, counts) in [
        (vec![less("m", json!({ kind: 500 })), one()], 498),
        (vec![one(), less("n", json!({ kind: 500 }))], 497),
    ] {
        let mut facts = round(3);
        facts.push(("n/start", 0, number(kind, 3)));
        let (rows, _) = counted(kind, counting(kind, then)?, facts).await?;
        assert_eq!(rows.len(), counts);
    }
    Ok(())
}

/// Compared with a number it comes to only after the limits stopped it, a
/// count is as good as one without end. One it comes to just before them
/// ends.
#[dialog_common::test]
async fn it_asks_a_comparison_of_the_numbers_the_limits_stop_at() -> Result<()> {
    let _few = Limits {
        of_one: 400,
        ..Limits::RELEASED
    }
    .set();
    let kind = "natural:";
    let rules = |than: u32| {
        let than = less("m", json!({ kind: than }));
        counting(kind, vec![than, sum("m", json!({ kind: 1 }), "n")])
    };
    assert_endless(kind, rules(1_000_000)?, round(3)).await?;
    let mut facts = round(1);
    facts.push(("n/start", 0, number(kind, 3)));
    let (rows, _) = counted(kind, rules(390)?, facts).await?;
    assert_eq!(rows.len(), 388);
    Ok(())
}

/// The number may be compared with one each thing holds: it has no end only
/// where every thing of the loop lets it through.
#[dialog_common::test]
async fn it_asks_every_link_whether_it_lets_the_number_through() -> Result<()> {
    let kind = "natural:";
    let rules = || {
        let cap = read("n/cap", kind, "b", "cap");
        let one = sum("m", json!({ kind: 1 }), "n");
        counting(kind, vec![cap, less("m", var("cap")), one])
    };
    let caps = |caps: [i32; 3]| {
        let caps = caps.into_iter().enumerate();
        let mut facts = round(3);
        facts.extend(caps.map(|(at, cap)| ("n/cap", at, number(kind, cap))));
        facts
    };
    assert_endless(kind, rules()?, caps([1_000_000; 3])).await?;
    // From 3 on, up to the first number from 300 that comes to the thing.
    for (at, counts) in [(0, 298), (1, 299), (2, 300)] {
        let mut held = [1_000_000; 3];
        held[at] = 300;
        let mut facts = caps(held);
        facts.push(("n/start", 0, number(kind, 3)));
        let (rows, _) = counted(kind, rules()?, facts).await?;
        assert_eq!(rows.len(), counts, "{at}");
    }
    Ok(())
}

/// Between two numbers read for it a count may be let through at first and far
/// on, and not between: there it ends.
#[dialog_common::test]
async fn it_does_not_call_a_gap_between_two_ranges_a_loop() -> Result<()> {
    let kind = "natural:";
    let rule = counting(
        kind,
        vec![
            read("n/range", "entity:", "b", "r"),
            read("n/low", kind, "r", "low"),
            read("n/high", kind, "r", "high"),
            less("low", var("m")),
            less("m", var("high")),
            sum("m", json!({ kind: 1 }), "n"),
        ],
    )?;
    let mut facts = round(1);
    facts.push(("n/start", 0, number(kind, 3)));
    for (range, low, high) in [(1, 0, 50), (2, 1000, 1_000_000)] {
        facts.push(("n/range", 0, Value::Entity(thing(range))));
        facts.push(("n/low", range, number(kind, low)));
        facts.push(("n/high", range, number(kind, high)));
    }
    let (rows, _) = counted(kind, rule, facts).await?;
    assert_eq!(rows.len(), 48);
    Ok(())
}

/// A number made otherwise than by adding to it is left to the limits, which
/// stop it as they did.
#[dialog_common::test]
async fn it_leaves_what_it_cannot_tell_to_the_limits() -> Result<()> {
    let _few = Limits {
        of_one: 400,
        ..Limits::RELEASED
    }
    .set();
    let kind = "natural:";
    let same = json!({
        "assert": "math/product",
        "where": { "of": var("m"), "times": { kind: 1 }, "is": var("same") }
    });
    let then = vec![same, sum("same", json!({ kind: 1 }), "n")];
    let mut facts = round(1);
    facts.push(("n/start", 0, number(kind, 3)));
    let (rows, rounds) = counted(kind, counting(kind, then)?, facts).await?;
    assert_eq!(rows.len(), 1);
    assert!(rounds >= 400, "{rounds} rounds");
    Ok(())
}

/// A count is left out by the laps where the limits leave it out, and nowhere
/// else: whatever number it is compared with, about the one it reaches when
/// they stop it, the answer is that of the same rule in a form that only the
/// limits tell.
#[dialog_common::test]
async fn it_leaves_out_what_the_limits_do_about_the_number_they_stop_at() -> Result<()> {
    let _few = Limits {
        of_one: 60,
        ..Limits::RELEASED
    }
    .set();
    let kind = "natural:";
    let mut answered = BTreeSet::new();
    for size in [1, 2] {
        for than in (55..75).chain(115..135) {
            let than = || less("m", json!({ kind: than }));
            let same = json!({
                "assert": "math/product",
                "where": { "of": var("m"), "times": { kind: 1 }, "is": var("same") }
            });
            let mut answers = Vec::new();
            for then in [
                vec![than(), sum("m", json!({ kind: 1 }), "n")],
                vec![than(), same, sum("same", json!({ kind: 1 }), "n")],
            ] {
                let mut facts = round(size);
                facts.push(("n/start", 0, number(kind, 3)));
                answers.push(counted(kind, counting(kind, then)?, facts).await?.0);
            }
            assert_eq!(answers[0], answers[1], "{size} things, {:?}", than());
            answered.insert(answers[0].len() == 1);
        }
    }
    assert_eq!(answered.len(), 2, "some end and some do not");
    Ok(())
}

/// What it takes to tell stays in step with the rows there are, though the
/// rule joins others of the recursion that only a value finds.
#[dialog_common::test]
async fn it_tries_few_steps_for_the_rows_there_are() -> Result<()> {
    let kind = "natural:";
    let seen: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "n/seen", "as": "text:", "cardinality": "many" },
            "of": var("a"),
            "is": var("t")
        }],
        "when": [read("n/count", kind, "a", "m"), read("n/tag", "text:", "a", "t")]
    }))?;
    let seen = seen.compile()?;
    // Loops of four things each, by whether the count over them ends.
    for (loops, cap, ends) in [(10, 40, true), (40, 40, true), (40, 1_000_000, false)] {
        let mut rules = counting(
            kind,
            vec![
                read("n/cap", kind, "b", "cap"),
                less("m", var("cap")),
                sum("m", json!({ kind: 1 }), "n"),
                read("n/tag", "text:", "b", "t"),
                read("n/seen", "text:", "x", "t"),
            ],
        )?;
        rules.push(seen.clone());
        let mut facts = Vec::new();
        for first in (0..loops).map(|at| at * 4) {
            facts.push(("n/start", first, number(kind, 3)));
            for at in 0..4 {
                let next = Value::Entity(thing(first + (at + 1) % 4));
                facts.push(("n/next", first + at, next));
                facts.push(("n/cap", first + at, number(kind, cap)));
                facts.push((
                    "n/tag",
                    first + at,
                    Value::String(format!("t{}", first + at)),
                ));
            }
        }
        evaluations::take_trials();
        let (rows, _) = counted(kind, rules, facts).await?;
        let tried = evaluations::take_trials();
        let expected = if ends { loops * 38 } else { loops };
        assert_eq!(rows.len(), expected, "{loops} loops");
        // A loop that ends takes one trial each time they are looked for, as
        // the rows double. One that does not takes one of each thing besides.
        let most = if ends { loops * 3 } else { loops * 5 };
        assert!((1..=most).contains(&tried), "{loops} loops: {tried} trials");
    }
    Ok(())
}
