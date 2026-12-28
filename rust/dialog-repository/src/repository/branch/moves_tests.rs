//! Many live queries over one branch answer as each alone does, whatever
//! changed and whichever of them asked first, fetch no block that none of
//! them reads, and find out that nothing they read changed at a cost that
//! does not grow with how many are open.

use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use dialog_corpus::{
    ATTRIBUTE_KEY_TAG, Cardinality, Changes, ENTITY_KEY_TAG, Entity, Key, Statement as _,
    Update as _, Value,
};
use dialog_peer::helpers::{Seed, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::concept::descriptor::ConceptConclusion;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{Conclusion as _, Parameters, Term};
use dialog_search_tree::KeyRanges;
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Value as Json, json};

use super::cold_lookup_tests::{Env, REPLICA, replica_of};
use super::{Branch, Index};
use crate::Subscription;
use crate::helpers::{Interposing, arrive, test_repo};
use crate::repository::archive::erased;
use crate::repository::branch::moves::Moves;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// How many lists there are, each of its own attribute, and one live query
/// for each.
const LISTS: usize = 24;

fn list(at: usize) -> String {
    format!("list-{at}/item")
}

fn many(the: &str) -> Json {
    json!({ "the": the, "as": "text:", "cardinality": "many" })
}

fn every(the: &str) -> Result<ConceptQuery> {
    let predicate = serde_json::from_value(json!({ "with": { "v": many(the) } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("v".into(), Term::var("v"));
    Ok(ConceptQuery { predicate, terms })
}

/// `the` of a thing is what `from` is of it.
fn copied(the: &str, from: &str) -> Result<DeduceDescriptor> {
    let var = |name: &str| json!({ "?": { "name": name } });
    Ok(serde_json::from_value(json!({
        "deduce": [{ "attribute": many(the), "of": var("a"), "is": var("z") }],
        "when": [{
            "assert": { "with": { "v": many(from) } },
            "where": { "this": var("a"), "v": var("z") }
        }]
    }))?)
}

fn put(changes: &mut Changes, the: &str, of: usize, is: String) -> Result<()> {
    let of: Entity = format!("it:{of}").parse()?;
    changes.associate(the.parse()?, of, Value::String(is), Cardinality::Many);
    Ok(())
}

fn rows(rows: &[ConceptConclusion]) -> Result<BTreeSet<(Entity, String)>> {
    let row = |row: &ConceptConclusion| Ok((row.this().clone(), row.get::<String>("v")?));
    rows.iter().map(row).collect()
}

/// Each list with `held` rows, and one thing more that no list reads.
fn filled(held: usize) -> Result<Changes> {
    let mut changes = Changes::new();
    for at in 0..LISTS {
        for of in 0..held {
            put(&mut changes, &list(at), of, format!("{at} {of}"))?;
        }
    }
    Ok(changes)
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound as u64) as usize
    }
}

/// Queries over random writes: small and large, to what is stored, to what a
/// rule derives, of rules, to the branch and to its session, of a text too
/// long to be held in the tree. Some are not polled for a while, some close
/// and open again. What each says has changed adds up to what it answers
/// afresh.
#[dialog_common::test]
async fn it_answers_each_of_many_as_afresh() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let main = repo.branch("main").open().perform(&session).await?;
    arrive(&main, &session, filled(4)?).await?;
    let queries: Vec<ConceptQuery> = (0..LISTS)
        .map(list)
        .chain((0..LISTS).map(|at| format!("copy-{at}/item")))
        .map(|the| every(&the))
        .collect::<Result<_>>()?;
    let open = |query: &ConceptQuery| (main.subscribe(query.clone()), BTreeSet::new());
    let mut live: Vec<_> = queries.iter().map(open).collect();
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let (mut changed, mut unchanged) = (0, 0);
    for step in 0..60 {
        let mut changes = Changes::new();
        let writes = [1, 1, 1, 3, 40, 1500][rng.below(6)];
        for _ in 0..writes {
            let (at, of) = (rng.below(LISTS), rng.below(200));
            let long = rng.below(20) == 0;
            let text = format!("{at} {of}").repeat(if long { 2000 } else { 1 });
            let the = match rng.below(3) {
                0 => "note/beside".into(),
                _ => list(at),
            };
            match rng.below(3) {
                0 => {
                    let of: Entity = format!("it:{of}").parse()?;
                    changes.dissociate(the.parse()?, of, Value::String(text));
                }
                _ => put(&mut changes, &the, of, text)?,
            }
        }
        if step % 7 == 3 {
            let at = rng.below(LISTS);
            copied(&format!("copy-{at}/item"), &list(at))?
                .compile()?
                .assert(&mut changes);
        }
        match rng.below(4) {
            0 => {
                main.overlay().assert(changes)?;
            }
            _ => {
                let commit = main.transaction().assert(changes).commit();
                commit.publish().perform(&session).await?;
            }
        }
        for (query, held) in queries.iter().zip(&mut live) {
            match rng.below(12) {
                0 => continue,
                1 => *held = open(query),
                _ => {}
            }
            let (live, held): &mut (Subscription<ConceptQuery>, _) = held;
            match live.poll(&session).await? {
                None => unchanged += 1,
                Some(delta) => {
                    changed += 1;
                    for row in rows(&delta.retracted)? {
                        held.remove(&row);
                    }
                    held.extend(rows(&delta.asserted)?);
                }
            }
            let source = main.query();
            let afresh = source.select(query.clone()).perform(&session);
            assert_eq!(*held, rows(&afresh.try_vec().await?)?, "step {step}");
        }
    }
    assert!(changed > 100 && unchanged > 100, "{changed}, {unchanged}");
    Ok(())
}

/// The queries of two handles of a branch share what they find, and it goes
/// with the last of them.
#[dialog_common::test]
async fn it_goes_with_the_last_query() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let main = repo.branch("main").open().perform(&session).await?;
    let again = repo.branch("main").open().perform(&session).await?;
    let first = main.subscribe(every("list-0/item")?);
    let second = again.stack().perform(&session).await?;
    let second = second.subscription(every("list-1/item")?);
    let shared = Arc::downgrade(&main.moves());
    let held = shared.upgrade().context("held by the queries")?;
    assert!(Arc::ptr_eq(&held, &again.moves()));
    drop((held, first));
    assert!(shared.upgrade().is_some());
    drop(second);
    assert!(shared.upgrade().is_none());
    Ok(())
}

/// The first query to ask after a commit walks its own cover and the second
/// the whole difference. No other reads a node to find that the commit changed
/// nothing it reads.
#[dialog_common::test]
async fn it_reads_nothing_for_a_third_query() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let main = repo.branch("main").open().perform(&session).await?;
    arrive(&main, &session, filled(200)?).await?;
    let mut live = Vec::new();
    for at in 0..LISTS {
        let mut held = main.subscribe(every(&list(at))?);
        held.poll(&session).await?;
        live.push(held);
    }
    let mut change = Changes::new();
    put(&mut change, "note/beside", 0, "more".into())?;
    let commit = main.transaction().assert(change).commit();
    commit.publish().perform(&session).await?;
    let env = Interposing::new(session);
    let mut read = Vec::new();
    for live in &mut live {
        let before = env.reads();
        assert!(live.poll(&env).await?.is_none());
        read.push(env.reads() - before);
    }
    assert!(read[0] > 0 && read[1] > 0, "{read:?}");
    assert_eq!(read[2..], [0; LISTS - 2]);
    Ok(())
}

/// A replica that holds what its queries read, and has pulled a change of two
/// of the lists and of what none reads; and its queries.
async fn pulled() -> Result<(Env, Vec<Subscription<ConceptQuery>>)> {
    let mut origin: Option<(Branch, Peer<VolatileSpace, Session>)> = None;
    let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        arrive(upstream, operator, filled(300)?).await?;
        origin = Some((upstream.clone(), operator.clone()));
        Ok(())
    })
    .await?;
    let (upstream, operator) = origin.context("the upstream")?;
    let mut live = Vec::new();
    for at in 0..LISTS {
        let mut held = branch.subscribe(every(&list(at))?);
        held.poll(&env).await?;
        live.push(held);
    }
    let mut changes = Changes::new();
    put(&mut changes, &list(3), 1000, "3 more".into())?;
    put(&mut changes, &list(9), 1000, "9 more".into())?;
    for of in 0..300 {
        put(&mut changes, "note/beside", of, "beside".into())?;
    }
    arrive(&upstream, &operator, changes).await?;
    upstream.push().perform(&operator).await?.context("push")?;
    let pull = branch.pull(crate::Download::MinimalRanges);
    pull.perform(&env).await?.context("pull")?;
    env.reset();
    Ok((env, live))
}

/// Polled one after another, each of many queries waits for no more round
/// trips than it does alone, and together they fetch only what each does
/// alone.
#[dialog_common::test]
async fn it_fetches_nothing_that_no_query_reads() -> Result<()> {
    let (env, mut together) = pulled().await?;
    let mut trips = Vec::new();
    for live in &mut together {
        let before = env.fetch_chain();
        live.poll(&env).await?;
        trips.push(env.fetch_chain() - before);
    }
    let fetched: BTreeSet<Arc<Vec<u8>>> = env.fetched().into_iter().collect();
    let mut alone = BTreeSet::new();
    for (at, trips) in trips.into_iter().enumerate() {
        let (env, mut live) = pulled().await?;
        live[at].poll(&env).await?;
        assert!(trips <= env.fetch_chain(), "query {at}: {trips}");
        alone.extend(env.fetched());
    }
    assert!(fetched.is_subset(&alone));
    Ok(())
}

/// The walk goes over what the queries read whose answers stand. One that reads
/// beside it walks its own cover.
#[dialog_common::test]
async fn it_walks_what_the_open_queries_read() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let main = repo.branch("main").open().perform(&session).await?;
    let mut heads = Vec::new();
    for step in 0..3 {
        let mut changes = Changes::new();
        put(&mut changes, "note/text", step, "text".into())?;
        arrive(&main, &session, changes).await?;
        heads.push(*main.revision().context("a revision")?.tree.hash());
    }
    let index = |hash: [u8; 32]| Index::at(main.subject(), hash.into());
    let moves = Arc::new(Moves::default());
    let _open = [moves.clone(), moves.clone(), moves.clone()];
    let reading = |tag: u8| {
        let mut cover = KeyRanges::new();
        cover.insert(Key::from(vec![tag])..=Key::from(vec![tag, u8::MAX]));
        cover
    };
    let ask = async |from: usize, tag: u8| {
        let (previous, next) = (heads[from], heads[from + 1]);
        let cover = reading(tag);
        let pair = (Some(previous), Some(next));
        let (previous, next) = (index(previous), index(next));
        moves
            .between(pair, &cover, previous, next, erased(&session))
            .await
    };
    let tags = |keys: &[Key]| keys.iter().map(Key::tag).collect::<BTreeSet<_>>();
    let (entities, attributes) = (ENTITY_KEY_TAG, ATTRIBUTE_KEY_TAG);
    moves.read(&reading(attributes));
    assert!(ask(0, attributes).await.is_none(), "the first");
    let walked = ask(0, attributes).await.context("walked")?;
    assert_eq!(tags(&walked), [attributes].into());
    assert!(ask(0, entities).await.is_none(), "not walked");
    assert!(ask(0, attributes).await.is_some());
    moves.read(&reading(entities));
    assert!(ask(1, entities).await.is_none(), "the first");
    let walked = ask(1, entities).await.context("walked")?;
    assert_eq!(tags(&walked), [entities, attributes].into());
    Ok(())
}

/// The keys of a small change are kept once two queries asked, where four are
/// open. Those of a large one are not, nor of one this replica does not hold.
#[dialog_common::test]
async fn it_keeps_the_keys_of_a_small_change_alone() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let main = repo.branch("main").open().perform(&session).await?;
    let mut heads = Vec::new();
    for many in [5000, 1, 5000] {
        let mut changes = Changes::new();
        for of in 0..many {
            let is = format!("{} {of}", heads.len());
            put(&mut changes, "note/text", of, is)?;
        }
        arrive(&main, &session, changes).await?;
        heads.push(*main.revision().context("a revision")?.tree.hash());
    }
    let index = |hash: [u8; 32]| Index::at(main.subject(), hash.into());
    let moves = Arc::new(Moves::default());
    let mut whole = KeyRanges::new();
    whole.insert(Key::min()..=Key::max());
    moves.read(&whole);
    let ask = async |from: usize, to: [u8; 32]| {
        let pair = (Some(heads[from]), Some(to));
        let (previous, next) = (index(heads[from]), index(to));
        moves
            .between(pair, &whole, previous, next, erased(&session))
            .await
    };
    let mut open = vec![moves.clone(), moves.clone()];
    for _ in 0..3 {
        assert!(ask(0, heads[1]).await.is_none(), "three are open");
    }
    open.push(moves.clone());
    assert!(ask(0, heads[1]).await.is_none(), "the first walks its own");
    for _ in 0..2 {
        assert!(!ask(0, heads[1]).await.context("a small change")?.is_empty());
        assert!(ask(1, heads[2]).await.is_none(), "a large change");
        assert!(ask(0, [7; 32]).await.is_none(), "a tree not held");
    }
    drop(open);
    Ok(())
}
