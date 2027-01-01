//! A live query that a change touches in many entities derives them again by
//! a query for many at once (#2792), and answers, reports and fetches as it
//! did by one for each.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{
    Cardinality, Changes, Composite, Entity, MAX_DEPTH, Statement as _, Update as _, Value,
};
use dialog_peer::helpers::{Seed, test_session_with_peer};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::Output as _;
use dialog_query::query::{PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{DeductiveRule, Negation, Premise, Proposition};
use serde_json::{Value as Json, json};

use super::cold_lookup_tests::{REPLICA, entity, replica_of};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Order, arrive, test_repo};

/// How many tasks the live query answers.
const TASKS: usize = 600;

/// How many people a task may be given to: enough for a tree of some levels.
const PEOPLE: usize = 3_000;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `the` of `?of` is `?is`.
fn read(the: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var(of), "is": var(is) }
    })
}

/// A rule concluding `is` under `the` of `?of` where `when` holds.
fn deducing(the: &str, of: &str, is: Json, when: Vec<Json>) -> Result<DeductiveRule> {
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": "many" },
            "of": var(of),
            "is": is
        }],
        "when": when
    }))?;
    Ok(rule.compile()?)
}

/// The query about `?task` of the rows where `holds` and nothing of `unless`,
/// selecting `select`.
fn about_tasks(holds: Vec<Json>, unless: Vec<Json>, select: &[&str]) -> Result<PremiseQuery> {
    let mut premises = Vec::new();
    for held in holds {
        premises.push(Premise::Assert(serde_json::from_value::<Proposition>(
            held,
        )?));
    }
    for barred in unless {
        premises.push(Premise::Unless(Negation(serde_json::from_value(barred)?)));
    }
    Ok(PremiseQuery::new(premises, select.iter().copied())?.this("task")?)
}

fn put(changes: &mut Changes, the: &str, of: &str, is: Value) -> Result<()> {
    changes.associate(the.parse()?, of.parse()?, is, Cardinality::Many);
    Ok(())
}

fn take(changes: &mut Changes, the: &str, of: &str, is: Value) -> Result<()> {
    changes.dissociate(the.parse()?, of.parse()?, is);
    Ok(())
}

fn text(text: impl Into<String>) -> Value {
    Value::String(text.into())
}

fn person(at: usize) -> Result<Value> {
    Ok(Value::Entity(entity(at).parse::<Entity>()?))
}

/// A small generator, so that every run changes the same.
struct Random(u64);

impl Random {
    fn below(&mut self, most: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % most as u64) as usize
    }
}

/// Changes of any number of tasks and people, from none to most of them, leave
/// a live query with the rows of a fresh one, never evaluated whole again,
/// whatever the query reads: two entities joined, a value a rule derives, or
/// what isn't there.
async fn keeps_the_rows_of_a_fresh_read<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    const FEW: usize = 60;
    let queries = [
        about_tasks(
            vec![
                read("task/owner", "task", "who"),
                read("person/name", "who", "name"),
            ],
            vec![],
            &["who", "name"],
        )?,
        about_tasks(vec![read("task/known", "task", "name")], vec![], &["name"])?,
        about_tasks(
            vec![
                read("task/title", "task", "title"),
                read("task/owner", "task", "who"),
            ],
            vec![read("person/away", "who", "title")],
            &["title", "who"],
        )?,
    ];
    let known = deducing(
        "task/known",
        "task",
        var("name"),
        vec![
            read("task/owner", "task", "who"),
            read("person/name", "who", "name"),
        ],
    )?;
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut first = Changes::new();
    known.assert(&mut first);
    for at in 0..FEW {
        put(
            &mut first,
            "task/title",
            &format!("task:{at}"),
            text(format!("title {}", at % 7)),
        )?;
        put(
            &mut first,
            "task/owner",
            &format!("task:{at}"),
            person(at % 9)?,
        )?;
        put(
            &mut first,
            "person/name",
            &entity(at % 9),
            text(format!("name {}", at % 9)),
        )?;
    }
    arrive(&main, session, first).await?;
    let mut live = Vec::new();
    for query in &queries {
        for window in [1, 3, 16] {
            let mut kept = main.subscribe(query.clone()).with_window(window);
            kept.poll(session).await?;
            live.push((query, window, kept));
        }
    }

    let mut random = Random(0x9e37_79b9);
    for round in 0..12 {
        let mut changes = Changes::new();
        for _ in 0..random.below([3, FEW, 4 * FEW][round % 3]) + 1 {
            let task = format!("task:{}", random.below(FEW));
            let who = random.below(9);
            match random.below(6) {
                0 => put(&mut changes, "task/owner", &task, person(who)?)?,
                1 | 2 => take(&mut changes, "task/owner", &task, person(who)?)?,
                3 => put(
                    &mut changes,
                    "task/title",
                    &task,
                    text(format!("title {who}")),
                )?,
                4 => put(
                    &mut changes,
                    "person/away",
                    &entity(who),
                    text(format!("title {who}")),
                )?,
                _ => put(
                    &mut changes,
                    "person/name",
                    &entity(who),
                    text(format!("name {round}")),
                )?,
            }
        }
        arrive(&main, session, changes).await?;
        for (at, (query, window, kept)) in live.iter_mut().enumerate() {
            kept.poll(session).await?;
            let fresh: Vec<PremiseRow> = main
                .select((*query).clone())
                .perform(session)
                .try_vec()
                .await?;
            let sorted = |rows: &[PremiseRow]| {
                let mut rows: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
                rows.sort();
                rows
            };
            assert!(!fresh.is_empty());
            assert_eq!(
                sorted(kept.results()),
                sorted(&fresh),
                "round {round}, query {}, {window} at once",
                at / 3
            );
            assert_eq!(kept.recomputes(), 1, "{window} at once");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_rows_of_a_fresh_read_however_many_entities_change() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    keeps_the_rows_of_a_fresh_read(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser the
/// web run of
/// `it_keeps_the_rows_of_a_fresh_read_however_many_entities_change` pins the
/// same changes.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_rows_of_a_fresh_read_however_many_entities_change_on_the_filesystem()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    keeps_the_rows_of_a_fresh_read(&session, &peer).await
}

/// Where a rule leaves out the rows of some of many entities that change
/// together, the others answer, and the report says it until the last of them
/// is mended, as it does for one that changes alone.
#[dialog_common::test]
async fn it_says_what_is_left_out_of_some_of_many() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let listing = json!({ "match": { "list": [var("n")] } });
    let rule = deducing(
        "s/listed",
        "task",
        listing,
        vec![read("s/holds", "task", "n")],
    )?;
    let mut rules = Changes::new();
    rule.clone().assert(&mut rules);
    arrive(&main, session, rules).await?;
    let query = about_tasks(vec![read("s/listed", "task", "n")], vec![], &["n"])?;
    let mut live = main.subscribe(query.clone());
    live.poll(session).await?;

    let mut deep = text("core");
    for _ in 0..MAX_DEPTH {
        deep = Value::Composite(Composite::list([deep])?);
    }
    let holds = |at: usize| match at % 20 {
        3 => deep.clone(),
        _ => text(format!("flat {at}")),
    };
    let mut many = Changes::new();
    for at in 0..40 {
        put(&mut many, "s/holds", &format!("t:{at}"), holds(at))?;
    }
    arrive(&main, session, many).await?;
    for (mended, rows) in [(None, 38), (Some(3), 39), (Some(23), 40)] {
        if let Some(at) = mended {
            let mut changes = Changes::new();
            take(&mut changes, "s/holds", &format!("t:{at}"), deep.clone())?;
            // The rest change beside it, so that many are derived again.
            for other in 0..40 {
                put(
                    &mut changes,
                    "s/holds",
                    &format!("t:{other}"),
                    text(format!("mended {at}")),
                )?;
            }
            arrive(&main, session, changes).await?;
        }
        live.poll(session).await?;
        let source = main.query();
        let read = source.select(query.clone()).perform(session);
        let (fresh, report) = read.try_report().await?;
        assert_eq!(live.results().len(), fresh.len(), "{mended:?}");
        assert_eq!(live.report().entries(), report.entries(), "{mended:?}");
        let left = live.report().entries();
        assert_eq!(left.is_empty(), rows == 40, "{mended:?}: {left:?}");
    }
    assert_eq!(live.recomputes(), 1);
    Ok(())
}

/// The round trips and the blocks a live query waits for once `given` tasks
/// were given to people it hasn't read, on a replica that holds the tasks.
async fn trips(derived: bool, given: usize, order: Order) -> Result<(usize, usize)> {
    let owned = || {
        vec![
            read("task/owner", "task", "who"),
            read("person/name", "who", "name"),
        ]
    };
    let known = deducing("task/known", "task", var("name"), owned())?;
    let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let mut changes = Changes::new();
        known.assert(&mut changes);
        for at in 0..PEOPLE {
            put(
                &mut changes,
                "person/name",
                &entity(at),
                text(format!("{at:0>200}")),
            )?;
        }
        for at in 0..TASKS {
            put(
                &mut changes,
                "task/owner",
                &format!("task:{at}"),
                person(0)?,
            )?;
        }
        let commit = upstream.transaction().integrate(changes).commit();
        commit.publish().perform(operator).await?;
        Ok(())
    })
    .await?;
    let query = match derived {
        true => about_tasks(vec![read("task/known", "task", "name")], vec![], &["name"])?,
        false => about_tasks(owned(), vec![], &["name"])?,
    };
    let mut live = branch.subscribe(query);
    live.poll(&env).await?;
    let mut changes = Changes::new();
    for at in 0..given {
        put(
            &mut changes,
            "task/owner",
            &format!("task:{at}"),
            person(1 + at * 5)?,
        )?;
    }
    let commit = branch.transaction().integrate(changes).commit();
    commit.publish().perform(&env).await?;
    env.reset();
    let (polled, rounds) = env.rounds(order, live.poll(&env)).await;
    let moved = polled?.expect("the change is covered");
    assert_eq!(moved.asserted.len(), given);
    assert_eq!(
        (live.results().len(), live.recomputes()),
        (TASKS + given, 1)
    );
    Ok((rounds.len(), rounds.iter().sum()))
}

/// One query for each entity, sixteen at a time, took 2, 3 and 7 trips over
/// these changes, with the rule and without, and fetched the same blocks. One
/// for many never waits longer, and for 500 it waits less: it asks for what
/// they all point at together.
#[dialog_common::test]
async fn it_waits_no_longer_for_many_than_a_query_for_each_did() -> Result<()> {
    let given = [1, 40, 500];
    let blocks = [2, 14, 18];
    for (derived, most) in [(false, [2, 2, 2]), (true, [2, 3, 4])] {
        for order in Order::ALL {
            for ((given, blocks), most) in given.into_iter().zip(blocks).zip(most) {
                let (rounds, fetched) = trips(derived, given, order).await?;
                assert!(
                    rounds <= most && fetched <= blocks,
                    "{given} given, by a rule: {derived}, {order:?}: \
                     {rounds} trips for {fetched} blocks, not {most} for {blocks}"
                );
            }
        }
    }
    Ok(())
}
