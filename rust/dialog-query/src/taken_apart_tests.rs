//! An equality with a pattern is equal to the same values whatever else is
//! read: where the value is read and the pattern's variable is not, the other
//! way round, and where both are, in every order of the premises. So a true
//! condition beside others never loses a row, and `unless` keeps exactly the
//! rows the same equality does not.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::{AttributeStatement, Relation};
use crate::constraint::{Constraint, Equality};
use crate::corpus::Composite;
use crate::formula::math;
use crate::formula::query::FormulaQuery;
use crate::pattern::{ListPattern, MapPattern, Pattern, SetPart};
use crate::query::Output as _;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{
    AttributeQuery, Cardinality, Entity, Environment, Match, Negation, Planner, Premise,
    Proposition, Query, Term, Value, the,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;
use std::collections::BTreeSet;

fn text(text: &str) -> Value {
    Value::String(text.into())
}

fn tuple(items: impl IntoIterator<Item = Value>) -> Value {
    Value::from(Composite::tuple(items).expect("a tuple"))
}

fn list(items: impl IntoIterator<Item = Value>) -> Value {
    Value::from(Composite::list(items).expect("a list"))
}

fn set(items: impl IntoIterator<Item = Value>) -> Value {
    Value::from(Composite::set(items).expect("a set"))
}

fn record(entries: &[(&str, Value)]) -> Value {
    let entries = entries.iter().map(|(key, held)| (text(key), held.clone()));
    Value::from(Composite::map(entries).expect("a record"))
}

fn nine() -> Value {
    Value::UnsignedInt(9)
}

fn part() -> Term<Any> {
    Term::var("part")
}

/// `#{9 ... ?part}`.
fn set_pattern() -> Pattern {
    let parts = [
        SetPart::one(Pattern::from(nine())),
        SetPart::run(Pattern::from(part())),
    ];
    Pattern::set(parts).expect("a set pattern")
}

/// The items of `part`, where it is a collection of one of `kinds`.
fn items(part: &Value, kinds: &[fn(&Composite) -> bool]) -> Option<Vec<Value>> {
    match part {
        Value::Composite(held) if kinds.iter().any(|is| is(held)) => Some(held.items().collect()),
        _ => None,
    }
}

/// What `#{9 ... ?part}` is.
fn set_of(part: &Value) -> Option<Value> {
    let is_list = |held: &Composite| !held.is_map();
    Some(set(items(part, &[is_list])?.into_iter().chain([nine()])))
}

/// What `[9 ... ?part]` is.
fn tuple_of(part: &Value) -> Option<Value> {
    let held = items(part, &[Composite::is_tuple, Composite::is_set])?;
    Some(tuple([nine()].into_iter().chain(held)))
}

/// A pattern of `?part`, and what it is of a value of it.
struct Case {
    name: &'static str,
    pattern: Pattern,
    made: fn(&Value) -> Option<Value>,
    /// Whether the pattern is a value once `?part` is.
    builds: bool,
}

fn cases() -> Vec<Case> {
    let case = |name, pattern, made| Case {
        name,
        pattern,
        made,
        builds: true,
    };
    vec![
        case("?part", Pattern::from(part()), |part| Some(part.clone())),
        case("#{9 ... ?part}", set_pattern(), set_of),
        case(
            "[9 ... ?part]",
            ListPattern::tuple([nine().into()]).with_run(part()).into(),
            tuple_of,
        ),
        case(
            "'(9 ... ?part)",
            ListPattern::new([nine().into()]).with_run(part()).into(),
            |part| {
                let is_list = |held: &Composite| held.is_list();
                let held = items(part, &[is_list])?;
                Some(list([nine()].into_iter().chain(held)))
            },
        ),
        case(
            "[1 ?part]",
            Pattern::tuple([Pattern::from(Value::UnsignedInt(1)), part().into()]),
            |part| Some(tuple([Value::UnsignedInt(1), part.clone()])),
        ),
        case(
            "{:in #{9 ... ?part}}",
            Pattern::map([(text("in"), set_pattern())]).expect("a pattern"),
            |part| Some(record(&[("in", set_of(part)?)])),
        ),
        case(
            "[?part #{9 ... ?part}]",
            Pattern::tuple([part().into(), set_pattern()]),
            |part| Some(tuple([part.clone(), set_of(part)?])),
        ),
        Case {
            name: "{:in #{9 ... ?part} ... _}",
            pattern: MapPattern::new([(text("in"), set_pattern())])
                .expect("a pattern")
                .with_rest(Term::blank())
                .into(),
            made: |part| Some(record(&[("in", set_of(part)?), ("more", nine())])),
            builds: false,
        },
        Case {
            name: "[?other #{9 ... ?part}]",
            pattern: Pattern::tuple([Term::<Any>::var("other").into(), set_pattern()]),
            made: |part| Some(tuple([text("other"), set_of(part)?])),
            builds: false,
        },
    ]
}

/// The values read as `?part`: sets and tuples with the same items, in
/// another order and twice, one that holds the `9` too, lists, numbers of one
/// value and of none, and what is no collection.
fn parts() -> Vec<Value> {
    let (a, b) = (|| text("a"), || text("b"));
    vec![
        set([a(), b()]),
        tuple([a(), b()]),
        tuple([b(), a(), b()]),
        list([b(), a()]),
        set([a(), nine()]),
        tuple([nine(), a()]),
        set([a()]),
        set([]),
        tuple([]),
        list([]),
        set([Value::UnsignedInt(3)]),
        tuple([Value::UnsignedInt(3)]),
        tuple([Value::Float(4.3)]),
        Value::UnsignedInt(3),
        Value::SignedInt(-3),
        Value::Float(4.3),
        a(),
        record(&[("a", b())]),
    ]
}

/// Stores `alls` and `parts`, each of an entity of its own, which it gives.
async fn store(
    branch: &Branch,
    operator: &Peer<VolatileSpace, Session>,
    [alls, parts]: [&[Value]; 2],
) -> anyhow::Result<[Vec<Value>; 2]> {
    let mut of: [Vec<Value>; 2] = Default::default();
    let mut transaction = branch.transaction();
    for (at, (the, values)) in [(the!("all/is"), alls), (the!("part/is"), parts)]
        .into_iter()
        .enumerate()
    {
        for is in values {
            let entity = Entity::new()?;
            of[at].push(Value::Entity(entity.clone()));
            transaction = transaction.assert(AttributeStatement {
                the: the.clone(),
                of: entity,
                is: is.clone(),
                cardinality: Some(Cardinality::Many),
            });
        }
    }
    transaction.commit().publish().perform(operator).await?;
    Ok(of)
}

/// A read of every value of `the` as `is`.
fn read(the: &str, is: &str) -> Premise {
    let the: Relation = the.parse().expect("a relation");
    Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
        Term::from(the),
        Term::<Entity>::var(format!("{is}-of")),
        Term::<Any>::var(is),
        Term::blank(),
        Some(Cardinality::Many),
    ))))
}

/// Every order of `premises`.
fn orders(premises: &[Premise]) -> Vec<Vec<Premise>> {
    if premises.len() < 2 {
        return vec![premises.to_vec()];
    }
    let mut orders = Vec::new();
    for at in 0..premises.len() {
        let mut others = premises.to_vec();
        let first = others.remove(at);
        for mut order in self::orders(&others) {
            order.insert(0, first.clone());
            orders.push(order);
        }
    }
    orders
}

/// What `premises` find of `names`.
async fn found(
    source: &TestEnv<'_>,
    premises: Vec<Premise>,
    names: &[&str],
) -> anyhow::Result<BTreeSet<String>> {
    let rows = Planner::from(premises)
        .plan(&Environment::new())?
        .evaluate(Match::new().seed(), source)
        .try_vec()
        .await?;
    rows.iter()
        .map(|row| {
            let held = names.iter().map(|name| row.value_of(name));
            Ok(format!("{:?}", held.collect::<Vec<_>>()))
        })
        .collect()
}

fn row(held: &[&Value]) -> String {
    format!("{:?}", held.iter().copied().map(Some).collect::<Vec<_>>())
}

/// `?all = PATTERN` of `?part`, with `?all` read, `?part` read and both, in
/// every order, finds the values `PATTERN` is, and `unless` the others.
#[dialog_common::test]
async fn it_holds_of_the_same_values_whatever_else_is_read() -> anyhow::Result<()> {
    for case in cases() {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let parts = parts();
        // What the pattern is of some of the parts, and of the others nothing.
        let mut alls: Vec<Value> = Vec::new();
        let some = parts.iter().enumerate().filter(|(at, _)| at % 3 != 1);
        for made in some.filter_map(|(_, part)| (case.made)(part)) {
            if !alls.contains(&made) {
                alls.push(made);
            }
        }
        alls.extend([set([text("a")]), tuple([text("a")]), record(&[])]);
        store(&branch, &operator, [&alls, &parts]).await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let equality = Equality::between(Term::<Any>::var("all"), case.pattern.clone());
        let equality = Proposition::Constraint(Constraint::Equality(equality));
        let holds = Premise::Assert(equality.clone());
        let (all, part) = (read("all/is", "all"), read("part/is", "part"));

        let (mut equal, mut other) = (BTreeSet::new(), BTreeSet::new());
        for all in &alls {
            for part in &parts {
                let is = (case.made)(part).as_ref() == Some(all);
                let rows = if is { &mut equal } else { &mut other };
                rows.insert(row(&[all, part]));
            }
        }
        assert!(!equal.is_empty(), "{}", case.name);
        for order in orders(&[all.clone(), part.clone(), holds.clone()]) {
            let rows = found(&source, order, &["all", "part"]).await?;
            assert_eq!(rows, equal, "{} of both", case.name);
        }

        if case.builds {
            let made = parts.iter().filter_map(|part| {
                let made = (case.made)(part)?;
                Some(row(&[&made, part]))
            });
            let made: BTreeSet<String> = made.collect();
            for order in orders(&[part.clone(), holds.clone()]) {
                let rows = found(&source, order, &["all", "part"]).await?;
                assert_eq!(rows, made, "{} of ?part", case.name);
            }
        }

        // With `?part` not read, every value the pattern is of some `?part` is
        // found.
        let met: BTreeSet<String> = alls
            .iter()
            .filter(|all| {
                parts
                    .iter()
                    .any(|part| (case.made)(part).as_ref() == Some(all))
            })
            .map(|all| row(&[all]))
            .collect();
        for order in orders(&[all.clone(), holds.clone()]) {
            let rows = found(&source, order, &["all"]).await?;
            assert!(rows.is_superset(&met), "{} of ?all: {rows:?}", case.name);
        }

        if !case.pattern.variables().contains(&"other") {
            let fails = Premise::Unless(Negation(equality));
            for order in orders(&[all, part, fails]) {
                let rows = found(&source, order, &["all", "part"]).await?;
                assert_eq!(rows, other, "unless {}", case.name);
            }
        }
    }
    Ok(())
}

/// The number `value` is, whatever type it was written as.
fn number(value: &Value) -> f64 {
    match value {
        Value::UnsignedInt(number) => *number as f64,
        Value::SignedInt(number) => *number as f64,
        Value::Float(number) => *number,
        other => panic!("{other:?} is no number"),
    }
}

/// A number is met by its value whatever type it was written as, alone, within
/// a pattern and as what a formula gives: of the same values in every order of
/// the premises.
#[dialog_common::test]
async fn it_meets_a_number_by_its_value_in_every_order() -> anyhow::Result<()> {
    let one = || Value::UnsignedInt(1);
    let ends = |end: Pattern| Pattern::tuple([one().into(), end]);
    let equal = |pattern: Pattern| {
        let equality = Equality::between(Term::<Any>::var("all"), pattern);
        Proposition::Constraint(Constraint::Equality(equality))
    };
    let run = || SetPart::run(Pattern::from(part()));
    type Made = fn(Value) -> Value;
    let cases: Vec<(&str, Proposition, f64, Made)> = vec![
        ("?part", equal(part().into()), 0.0, |number| number),
        ("[1 ?part]", equal(ends(part().into())), 0.0, |number| {
            tuple([Value::UnsignedInt(1), number])
        }),
        (
            "{:in ?part}",
            equal(Pattern::map([(text("in"), part())]).expect("a pattern")),
            0.0,
            |number| record(&[("in", number)]),
        ),
        (
            "#{... [1 ?part]}",
            equal(Pattern::set_of([SetPart::one(ends(part().into()))])),
            0.0,
            |number| set([tuple([Value::UnsignedInt(1), number])]),
        ),
        (
            "(+ ?part 1)",
            Proposition::Formula(FormulaQuery::Sum(Query::<math::Sum> {
                of: Term::var("part"),
                with: Term::Constant(one()),
                is: Term::var("all"),
            })),
            1.0,
            |number| number,
        ),
    ];
    let numbers = vec![
        Value::UnsignedInt(3),
        Value::SignedInt(3),
        Value::Float(3.0),
        Value::UnsignedInt(4),
        Value::Float(4.0),
        Value::Float(4.3),
        Value::SignedInt(-3),
        Value::UnsignedInt(0),
        Value::Float(-0.0),
    ];
    for (name, holds, more, made) in cases {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alls: Vec<Value> = numbers.iter().cloned().map(made).collect();
        let [all_of, part_of] = store(&branch, &operator, [&alls, &numbers]).await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let mut equal = BTreeSet::new();
        for (all, all_of) in numbers.iter().zip(&all_of) {
            for (part, part_of) in numbers.iter().zip(&part_of) {
                if number(all) == number(part) + more {
                    equal.insert(row(&[all_of, part_of]));
                }
            }
        }
        let premises = [
            read("all/is", "all"),
            read("part/is", "part"),
            Premise::Assert(holds),
        ];
        for order in orders(&premises) {
            let rows = found(&source, order, &["all-of", "part-of"]).await?;
            assert_eq!(rows, equal, "{name}");
        }
    }
    // A set gathered from a tuple of a number of another type.
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alls: Vec<Value> = numbers.iter().map(|it| set([it.clone()])).collect();
    let parts: Vec<Value> = numbers.iter().map(|it| tuple([it.clone()])).collect();
    let [all_of, part_of] = store(&branch, &operator, [&alls, &parts]).await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
    let mut met = BTreeSet::new();
    for (all, all_of) in numbers.iter().zip(&all_of) {
        for (part, part_of) in numbers.iter().zip(&part_of) {
            if number(all) == number(part) {
                met.insert(row(&[all_of, part_of]));
            }
        }
    }
    let gathered = equal(Pattern::set([run()]).expect("a set pattern"));
    let premises = [
        read("all/is", "all"),
        read("part/is", "part"),
        Premise::Assert(gathered),
    ];
    for order in orders(&premises) {
        let rows = found(&source, order, &["all-of", "part-of"]).await?;
        assert_eq!(rows, met, "#{{... ?part}}");
    }
    Ok(())
}

/// `#{constants ... ?rest}`.
fn rest_of(constants: &[Value]) -> Pattern {
    let ones = constants.iter().cloned().map(Pattern::from);
    let run = SetPart::run(Pattern::from(Term::<Any>::var("rest")));
    Pattern::set(ones.map(SetPart::one).chain([run])).expect("a set pattern")
}

/// Sets that share what they take after `...`, which nothing else reads: every
/// pair for which there is such a set is found, one that holds the constant of
/// the other among them, in every order, in two values, in three and in one.
#[dialog_common::test]
async fn it_finds_every_set_that_shares_its_rest_with_another() -> anyhow::Result<()> {
    let eight = || Value::UnsignedInt(8);
    let universe = [nine(), eight(), text("a")];
    let every: Vec<Vec<Value>> = (0..8usize)
        .map(|bits| {
            let held = universe.iter().enumerate();
            let held = held.filter(|(at, _)| bits & (1 << at) != 0);
            held.map(|(_, value)| value.clone()).collect()
        })
        .collect();
    let sets: Vec<Value> = every.iter().cloned().map(set).collect();
    let with = |constants: &[Value], rest: &[Value]| set([constants, rest].concat());
    let equal = |is: &str, pattern: Pattern| {
        let equality = Equality::between(Term::<Any>::var(is), pattern);
        Premise::Assert(Proposition::Constraint(Constraint::Equality(equality)))
    };

    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let many: Vec<Value> = [nine()]
        .into_iter()
        .chain((20..25).map(Value::UnsignedInt))
        .collect();
    let larger: Vec<Value> = every.iter().map(|rest| with(&many, rest)).collect();
    let both: Vec<Value> = sets
        .iter()
        .chain(&larger)
        .flat_map(|one| sets.iter().map(|other| tuple([one.clone(), other.clone()])))
        .collect();
    // What is no pair stands beside the pairs, where no pattern of a pair meets
    // it.
    let beside: Vec<Value> = both.iter().chain(&larger).cloned().collect();
    store(&branch, &operator, [&sets, &beside]).await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    for (first, second) in [
        (vec![nine()], vec![eight()]),
        (vec![nine()], vec![nine()]),
        (vec![nine()], vec![]),
        (vec![nine(), eight()], vec![eight(), text("a")]),
        // So many that the rest is not given with and without each.
        (many.clone(), vec![eight()]),
    ] {
        let case = format!("{first:?} {second:?}");
        let (mut pairs, mut whole) = (BTreeSet::new(), BTreeSet::new());
        for rest in &every {
            let (one, other) = (with(&first, rest), with(&second, rest));
            pairs.insert(row(&[&one, &other]));
            whole.insert(row(&[&tuple([one, other])]));
        }
        let of = match first.len() > 2 {
            true => "part/is",
            false => "all/is",
        };
        let premises = [
            read(of, "one"),
            read("all/is", "other"),
            equal("one", rest_of(&first)),
            equal("other", rest_of(&second)),
        ];
        for order in orders(&premises) {
            let rows = found(&source, order, &["one", "other"]).await?;
            assert_eq!(rows, pairs, "{case}");
        }
        // In one value.
        let premises = [
            read("part/is", "pair"),
            equal("pair", Pattern::tuple([rest_of(&first), rest_of(&second)])),
        ];
        for order in orders(&premises) {
            let rows = found(&source, order, &["pair"]).await?;
            assert_eq!(rows, whole, "{case} in one");
        }
        // With one of them read, the other is made of what it leaves.
        let of = match first.len() > 2 {
            true => "part/is",
            false => "all/is",
        };
        let premises = [
            read(of, "one"),
            equal("one", rest_of(&first)),
            equal("other", rest_of(&second)),
        ];
        let made: BTreeSet<String> = every
            .iter()
            .filter(|rest| !rest.iter().any(|held| first.contains(held)))
            .map(|rest| row(&[&with(&first, rest), &with(&second, rest)]))
            .collect();
        for order in orders(&premises) {
            let rows = found(&source, order, &["one", "other"]).await?;
            assert_eq!(rows, made, "{case} of one");
        }
    }

    // Three of them.
    let premises = [
        read("all/is", "one"),
        read("all/is", "other"),
        read("all/is", "third"),
        equal("one", rest_of(&[text("a"), nine()])),
        equal("other", rest_of(&[nine()])),
        equal("third", rest_of(&[eight(), nine()])),
    ];
    let of = |constants: &[Value], rest: &Vec<Value>| with(constants, rest);
    let threes: BTreeSet<String> = every
        .iter()
        .map(|rest| {
            let one = of(&[text("a"), nine()], rest);
            let third = of(&[eight(), nine()], rest);
            row(&[&one, &of(&[nine()], rest), &third])
        })
        .collect();
    for order in orders(&premises) {
        let rows = found(&source, order, &["one", "other", "third"]).await?;
        assert_eq!(rows, threes, "three");
    }
    // Two of them in one value, and a third.
    let premises = [
        read("all/is", "one"),
        read("part/is", "pair"),
        equal("one", rest_of(&[text("a")])),
        equal(
            "pair",
            Pattern::tuple([rest_of(&[nine()]), rest_of(&[eight()])]),
        ),
    ];
    let threes: BTreeSet<String> = every
        .iter()
        .map(|rest| {
            let pair = tuple([with(&[nine()], rest), with(&[eight()], rest)]);
            row(&[&with(&[text("a")], rest), &pair])
        })
        .collect();
    for order in orders(&premises) {
        let rows = found(&source, order, &["one", "pair"]).await?;
        assert_eq!(rows, threes, "three");
    }
    Ok(())
}
