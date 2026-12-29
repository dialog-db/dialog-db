//! Which way a range is read, and that every way answers the same.

use super::{FEW, Rows, Way, choose};
use crate::attribute::query::AttributeQuery;
use crate::planner::Planner;
use crate::selection::{Match, Selection};
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{Cardinality, Entity, Environment, Premise, Proposition, Term, Value, the};
use dialog_capability::Provider;
use dialog_corpus::{Measure, Measuring, Selector};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use futures_util::stream;
use std::collections::BTreeSet;
use std::slice;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// More rows than the few leaves a relation is read whole for.
const SIZE: u64 = 5_000;

/// A second claim of a cell adds this to the first one's number.
const APART: u64 = 100_000;

fn number(value: u64) -> Value {
    Value::UnsignedInt(value.into())
}

/// The rows of a range of a one-valued relation are the winners that lie in
/// it, whether it is read by the range with all at hand, or, with nothing at
/// hand, by the range or by the whole relation. Fifty cells hold two claims,
/// one in some of the ranges and one outside, and which of them wins differs
/// from cell to cell.
#[dialog_common::test]
async fn it_answers_a_range_alike_whichever_way_it_is_read() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let entities: Vec<Entity> = (0..SIZE)
        .map(|at| format!("item:{}", at * 7_919 % SIZE).parse())
        .collect::<Result<_, _>>()?;
    let size = the!("item/size");
    // Both claims of a cell in one commit stand equal, so the election is
    // decided by their hashes.
    let mut claims = branch.transaction();
    for (entity, at) in entities.iter().zip(0..) {
        claims = claims.assert(size.clone().of(entity.clone()).is(at));
        if at % 100 == 0 {
            claims = claims.assert(size.clone().of(entity.clone()).is(at + APART));
        }
    }
    claims.commit().publish().perform(&operator).await?;

    let held = TestEnv::new(&branch, &operator, RuleRegistry::new());
    let cold = TestEnv::new(&branch, &operator, RuleRegistry::new()).holding_nothing();
    let read = async |env: &TestEnv<'_>, bounds: Option<(u64, u64)>, pinned: Option<u64>| {
        let mut premises = vec![Premise::Assert(Proposition::Attribute(Box::new(
            AttributeQuery::new(
                Term::from(size.clone()),
                Term::<Entity>::var("item"),
                Term::<Any>::var("size"),
                Term::blank(),
                Some(Cardinality::One),
            ),
        )))];
        if let Some((from, to)) = bounds {
            let var = || Term::<Any>::var("size");
            premises.push(var().at_least(Term::<Any>::Constant(number(from))));
            premises.push(var().less_than(Term::<Any>::Constant(number(to))));
        }
        let mut given = Match::new();
        let mut scope = Environment::new();
        if let Some(value) = pinned {
            given.bind(&Term::<Any>::var("size"), number(value))?;
            scope.add("size");
        }
        let plan = Planner::from(premises).plan(&scope)?;
        let found = Selection::try_vec(plan.evaluate(given.seed(), env)).await?;
        let mut rows = Vec::new();
        for row in &found {
            let item = row.lookup(&Term::<Any>::var("item"))?.content()?;
            let size = row.lookup(&Term::<Any>::var("size"))?.content()?;
            let (Value::Entity(item), Value::UnsignedInt(size)) = (item, size) else {
                anyhow::bail!("an item has a number");
            };
            rows.push((item.to_string(), size as u64));
        }
        let distinct: BTreeSet<_> = rows.iter().cloned().collect();
        anyhow::ensure!(distinct.len() == rows.len(), "a cell answers once");
        Ok::<_, anyhow::Error>(distinct)
    };

    let winners = read(&held, None, None).await?;
    assert_eq!(winners.len() as u64, SIZE);
    let second = winners.iter().filter(|(_, size)| *size >= APART).count();
    assert!((5..45).contains(&second), "each claim wins some: {second}");

    let whole = Selector::new().the(size.clone().into());
    let ranged = |from, to| {
        let range = whole.clone();
        range.is_at_least(number(from)).is_less_than(number(to))
    };
    // The cell of a row that binds its item.
    let cell = |row: &Match| {
        let item = row.lookup(&Term::<Any>::var("item")).ok()?.content().ok()?;
        Some(whole.clone().of(Entity::try_from(item).ok()?))
    };
    let beside = |rows| Way::Range {
        rows: Some(rows),
        beside: true,
        rest: false,
    };
    // A key range ends with its bound, so the bound itself is counted too.
    for (from, to, way) in [
        (0, SIZE, Way::Whole { rest: true }),
        (1, SIZE - 1, Way::Whole { rest: true }),
        (2_500, 2_503, beside(4)),
        (2_490, 2_530, beside(41)),
        (APART, 2 * APART, beside(50)),
        (SIZE, APART, beside(1)),
    ] {
        let expected: BTreeSet<_> = winners
            .iter()
            .filter(|(_, size)| (from..to).contains(size))
            .cloned()
            .collect();
        let mut items = Vec::new();
        for (item, _) in &expected {
            let mut row = Match::new();
            row.bind(&Term::<Any>::var("item"), Value::Entity(item.parse()?))?;
            items.push(row);
        }
        let rows = || -> Rows<'_> { Box::pin(stream::iter(items.clone().into_iter().map(Ok))) };
        let (range, whole) = (ranged(from, to), whole.clone());
        let (chosen, found) = choose(&held, range.clone(), Some(whole.clone()), rows, cell).await;
        assert!(
            matches!(
                chosen,
                Way::Range {
                    rows: None,
                    rest: false,
                    ..
                }
            ),
            "{from}..{to}, at hand: {chosen:?}"
        );
        let found = found.expect("the rows of a range at hand are read to tell");
        assert_eq!(Selection::try_vec(found).await?, items, "handed on whole");
        let waiting = || -> Rows<'_> { Box::pin(stream::pending()) };
        let (chosen, _) = choose(&cold, range.clone(), Some(whole), waiting, cell).await;
        assert_eq!(chosen, way, "{from}..{to}, to fetch");
        let (followed, _) = choose(&cold, range, None, waiting, cell).await;
        assert!(
            matches!(
                followed,
                Way::Range {
                    rows: Some(_),
                    beside: false,
                    ..
                }
            ),
            "{from}..{to}, its entities read on: {followed:?}"
        );

        let measured = held.measured();
        for (env, said) in [(&held, "at hand"), (&cold, "to fetch")] {
            let rows = read(env, Some((from, to)), None).await?;
            assert_eq!(rows, expected, "{from}..{to}, {said}");
        }
        // Where nothing can be fetched, nothing is chosen, and no range is
        // measured to choose.
        assert_eq!(held.measured(), measured, "{from}..{to}");
    }
    // Of a range in several leaves whose first rows are at hand, those are
    // handed on with no wait for the others, which the index counts.
    let mut to = 2_500;
    let (range, leaves, entries) = loop {
        to += 50;
        let selector = ranged(2_500, to);
        let measuring = Measuring {
            selector: selector.clone(),
            nodes: 0,
        };
        let extent = Provider::<Measure>::execute(&cold, measuring).await?;
        let extent = extent.expect("the index is there to measure by");
        if extent.leaves > 1 {
            break (selector, extent.leaves, extent.entries);
        }
    };
    assert!(leaves <= FEW, "fifty rows more are in few leaves: {leaves}");
    let mut row = Match::new();
    row.bind(&Term::<Any>::var("item"), Value::Entity("item:0".parse()?))?;
    let begun = [row.clone(), row];
    let rows = || -> Rows<'_> { Box::pin(stream::iter(begun.clone().map(Ok))) };
    let (chosen, found) = choose(&cold, range, None, rows, cell).await;
    let counted = Way::Range {
        rows: Some(entries as usize),
        beside: false,
        rest: false,
    };
    assert_eq!(chosen, counted, "counted by the index over its leaves");
    let found = found.expect("the rows it has begun");
    assert_eq!(Selection::try_vec(found).await?, begun, "handed on whole");
    // One value, in cells it wins and cells it loses.
    for value in [0, 100, 200, 300, 301, APART, APART + 100, APART + 200] {
        let expected: BTreeSet<_> = winners
            .iter()
            .filter(|(_, size)| *size == value)
            .cloned()
            .collect();
        for env in [&held, &cold] {
            assert_eq!(read(env, None, Some(value)).await?, expected, "{value}");
        }
    }
    Ok(())
}

/// A small relation is read whole for a few of its rows by who holds nothing.
/// The leaves of those rows are asked for beside it, so that the next read of
/// them, or of one of them, is by those and not by the whole relation again.
#[dialog_common::test]
async fn it_asks_for_the_leaves_of_few_rows_beside_the_whole_relation() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let size = the!("item/size");
    let mut claims = branch.transaction();
    for at in 0..1_000u64 {
        let entity: Entity = format!("item:{}", at * 7_919 % 1_000).parse()?;
        claims = claims.assert(size.clone().of(entity).is(at));
    }
    claims.commit().publish().perform(&operator).await?;

    let whole = Selector::new().the(size.into());
    for (from, to) in [(500, 501), (500, 510)] {
        let cold = TestEnv::new(&branch, &operator, RuleRegistry::new()).holding_nothing();
        let range = whole.clone();
        let range = range.is_at_least(number(from)).is_less_than(number(to));
        let rows = || -> Rows<'_> { Box::pin(stream::pending()) };
        let (way, _) = choose(&cold, range.clone(), Some(whole.clone()), rows, |_| None).await;
        assert_eq!(way, Way::Whole { rest: false }, "{from}..{to}");
        assert_eq!(cold.asked(), [range, whole.clone()], "{from}..{to}");
    }
    Ok(())
}

/// Rows that are there once the index over the relation is, fewer than the
/// relation has leaves, are read by their own cells, and the relation is not
/// asked for. Where there is no row, as of a value nothing holds, that ends
/// the read. As many rows as leaves are no reason to leave the relation.
#[dialog_common::test]
async fn it_leaves_the_relation_where_few_rows_came_with_its_index() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let size = the!("item/size");
    let mut claims = branch.transaction();
    for at in 0..1_000u64 {
        let entity: Entity = format!("item:{}", at * 7_919 % 1_000).parse()?;
        claims = claims.assert(size.clone().of(entity).is(at));
    }
    claims.commit().publish().perform(&operator).await?;

    let whole = Selector::new().the(size.into());
    let range = whole.clone().is_at_least(number(500));
    let range = range.is_less_than(number(510));
    let measuring = Measuring {
        selector: whole.clone(),
        nodes: 8,
    };
    let env = TestEnv::new(&branch, &operator, RuleRegistry::new()).holding_nothing();
    let extent = Provider::<Measure>::execute(&env, measuring).await?;
    let leaves = extent.expect("the index is there to measure by").leaves as usize;
    assert!((2..=FEW as usize).contains(&leaves), "{leaves}");
    for held in [0, 1, leaves - 1, leaves] {
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new()).holding_nothing();
        let mut row = Match::new();
        row.bind(&Term::<Any>::var("item"), Value::Entity("item:0".parse()?))?;
        let ready = vec![row; held];
        let rows = || -> Rows<'_> { Box::pin(stream::iter(ready.clone().into_iter().map(Ok))) };
        let chosen = choose(&env, range.clone(), Some(whole.clone()), rows, |_| None).await;
        let (way, found) = chosen;
        if held == leaves {
            assert_eq!(way, Way::Whole { rest: false });
            assert_eq!(env.asked(), [range.clone(), whole.clone()]);
            continue;
        }
        let few = Way::Range {
            rows: Some(held),
            beside: true,
            rest: false,
        };
        assert_eq!(way, few);
        let found = found.expect("the rows that were read to tell");
        assert_eq!(Selection::try_vec(found).await?, ready, "handed on whole");
        assert_eq!(env.asked(), slice::from_ref(&range), "{held} rows");
    }
    Ok(())
}
