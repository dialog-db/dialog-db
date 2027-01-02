//! The first poll of a live query after the first pull of its branch (#2203).
//!
//! The first query polled walks what the pull brought, which fetches the tree
//! in a few wide rounds. Those polled after it are asked anew.

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_corpus::{Changes, FetchBudget, Speculation, Value};
use dialog_peer::helpers::{Seed, test_session_with_peer};
use dialog_query::{
    ConceptConclusion, ConceptDescriptor, ConceptQuery, Output as _, Parameters, Term,
};
use futures_util::future::join_all;
use serde_json::{Map, json};

use super::cold_lookup_tests::{Env, REPLICA, entity, fact, tracking};
use crate::helpers::{Order, test_repo};
use crate::{Branch, Download, Subscription};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The live queries of a test, in the order they are polled.
type Live = Vec<Subscription<ConceptQuery>>;

/// How many entities the first pull brings, each with a fact of one list and
/// a width.
const ENTITIES: usize = 3000;

/// How many lists there are.
const LISTS: usize = 100;

/// How many entities hold a text too large for the tree.
const PAGES: usize = 3;

/// The round trips that fetch the whole tree, a level of it in each.
const TREE: usize = 3;

/// A query for the entities that hold a text of each of `relations`.
fn holding(relations: &[&str]) -> Result<ConceptQuery> {
    let mut fields = Map::new();
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    for (at, relation) in relations.iter().enumerate() {
        let name = format!("f{at}");
        let field = json!({ "the": relation, "as": "text:", "cardinality": "many" });
        fields.insert(name.clone(), field);
        terms.insert(name.clone(), Term::var(name));
    }
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": fields }))?;
    Ok(ConceptQuery { predicate, terms })
}

fn list(at: usize) -> String {
    format!("list-{at:02}/item")
}

/// What a query reads: nothing the pull brings, one list, or one list and the
/// width of each entity in it.
#[derive(Clone, Copy, Debug)]
enum Reads {
    Nothing,
    List,
    Joined,
}

impl Reads {
    const ALL: [Self; 3] = [Self::Nothing, Self::List, Self::Joined];

    fn query(self, at: usize) -> Result<ConceptQuery> {
        match self {
            Self::Nothing => holding(&[&format!("none-{at:02}/item")]),
            Self::List => holding(&[&list(at)]),
            Self::Joined => holding(&[&list(at), "item/width"]),
        }
    }

    /// How many rows `open` queries hold together.
    fn rows(self, open: usize) -> usize {
        match self {
            Self::Nothing => 0,
            Self::List | Self::Joined => open * ENTITIES / LISTS,
        }
    }
}

/// `open` live queries polled on a branch that holds nothing, which has then
/// pulled for the first time. The replica fetches nothing on a guess, or
/// `ahead`, what a read may want next.
async fn pulled(reads: Reads, open: usize, ahead: bool) -> Result<(Env, Branch, Live)> {
    let (env, branch, live) = opened(reads, open, ahead).await?;
    pull(&branch, &env).await?;
    Ok((env, branch, live))
}

/// As [`pulled`], before the pull.
async fn opened(reads: Reads, open: usize, ahead: bool) -> Result<(Env, Branch, Live)> {
    let (env, branch) = tracking(&Seed::new(REPLICA), async |_, upstream, operator| {
        let mut facts = Vec::new();
        for at in 0..ENTITIES {
            let text = Value::String(format!("{at:0>60}"));
            facts.push(fact(&list(at % LISTS), &entity(at), text.clone())?);
            facts.push(fact("item/width", &entity(at), text)?);
        }
        for at in 0..PAGES {
            let text = Value::String(format!("{at}").repeat(20_000));
            facts.push(fact("page/text", &entity(at), text)?);
        }
        upstream
            .transaction()
            .integrate(facts.into_iter().collect::<Changes>())
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok(())
    })
    .await?;
    if ahead {
        let queue = Provider::<Speculation>::execute(&env, ()).await;
        queue.set_budget(FetchBudget::default());
    }
    let mut live = Vec::new();
    for at in 0..open {
        let mut one = branch.subscribe(reads.query(at)?);
        one.poll(&env).await?;
        live.push(one);
    }
    Ok((env, branch, live))
}

async fn pull(branch: &Branch, env: &Env) -> Result<()> {
    let pulled = branch.pull(Download::MinimalRanges).perform(env).await?;
    pulled.context("the replica adopts the head")?;
    env.reset();
    Ok(())
}

/// Poll each of `live`, all `together` or one after another, and answer how
/// many rows came, and how many went.
async fn poll(
    live: &mut [Subscription<ConceptQuery>],
    together: bool,
    env: &Env,
) -> Result<(usize, usize)> {
    let mut deltas = Vec::new();
    if together {
        for delta in join_all(live.iter_mut().map(|one| one.poll(env))).await {
            deltas.extend(delta?);
        }
    } else {
        for one in live {
            deltas.extend(one.poll(env).await?);
        }
    }
    let came = deltas.iter().map(|delta| delta.asserted.len()).sum();
    let went = deltas.iter().map(|delta| delta.retracted.len()).sum();
    Ok((came, went))
}

/// A replica that holds none of the blocks fetches the tree in the trips it
/// has levels, however many queries are open, and however they are polled.
/// Asked anew instead, the joined ones took up to a trip for each leaf.
#[dialog_common::test]
async fn it_takes_no_trip_more_for_a_first_pull_it_does_not_hold() -> Result<()> {
    let ways = [(2, true), (2, false), (10, true), (10, false)];
    let ways = ways.into_iter().flat_map(|way| [(way, false), (way, true)]);
    for ((open, together), ahead) in ways {
        for reads in Reads::ALL {
            let (env, _, mut live) = pulled(reads, open, ahead).await?;
            let polls = poll(&mut live, together, &env);
            let (moved, rounds) = env.rounds(Order::Together, polls).await;
            assert_eq!(moved?, (reads.rows(open), 0), "{reads:?}, {open} open");
            assert_eq!(
                rounds.len(),
                TREE,
                "{reads:?}, {open} open, together: {together}, ahead: {ahead}: {rounds:?}"
            );
        }
    }
    Ok(())
}

/// One query walks what a pull brought, however many are open, and those polled
/// after it are asked anew. Polled at once, none is after another, and each
/// walks.
#[dialog_common::test]
async fn it_walks_once_for_a_first_pull() -> Result<()> {
    for reads in Reads::ALL {
        for (together, walks) in [(false, 1), (true, 10)] {
            let (env, _, mut live) = pulled(reads, 10, false).await?;
            let moved = poll(&mut live, together, &env).await?;
            assert_eq!(moved, (reads.rows(10), 0), "{reads:?}");
            // The poll before the pull evaluated each query once.
            let walked = live.iter().filter(|one| one.recomputes() == 1);
            assert_eq!(walked.count(), walks, "{reads:?}, together: {together}");
        }
        // As a page polls: `Stack::settle` polls one after another.
        let (env, branch, _) = opened(reads, 0, false).await?;
        let stack = branch.stack().perform(&env).await?;
        let mut readers = Vec::new();
        for at in 0..10 {
            readers.push(stack.subscribe(reads.query(at)?));
        }
        stack.settle(&env).await?;
        pull(&branch, &env).await?;
        stack.schedule_poll();
        stack.settle(&env).await?;
        let rows: usize = readers.iter().map(|one| one.results().len()).sum();
        assert_eq!(rows, reads.rows(10), "{reads:?}, settled");
        let walked = readers.iter().filter(|one| one.recomputes() == 1);
        assert_eq!(walked.count(), 1, "{reads:?}, settled");
    }
    Ok(())
}

/// A page that reads a list once, and then has a live query over it, saves
/// with no network.
///
/// The save finds its blocks here only since the live query walked what the
/// pull brought, and with it fetched the whole tree. Asked anew, the query
/// finds all it reads here and fetches nothing, and the save is refused. That a
/// page with no live query is refused is #2322, which is to have the pull bring
/// what a save needs. Until then this walk is what carries it.
#[dialog_common::test]
async fn it_saves_offline_once_a_live_query_was_polled() -> Result<()> {
    for download in [Download::MinimalRanges, Download::QueriedRanges] {
        for reads in Reads::ALL {
            let (env, branch, mut live) = opened(reads, 2, false).await?;
            branch.pull(download.clone()).perform(&env).await?;
            let once = branch.query();
            let once = once.select(reads.query(0)?).perform(&env);
            let _: Vec<ConceptConclusion> = once.try_vec().await?;
            poll(&mut live, false, &env).await?;

            // Every block the save reads is here, so it needs no network.
            env.reset();
            for of in [entity(0), entity(1), "id:new".to_string()] {
                let mine = fact(&list(0), &of, Value::String("mine".into()))?;
                let mine = [mine].into_iter().collect::<Changes>();
                let commit = branch.transaction().integrate(mine).commit();
                commit.publish().perform(&env).await?;
                branch.refresh(&env).await?;
                let case = format!("{download:?}, {reads:?}, {of}");
                assert_eq!(env.fetched_blocks().0, 0, "{case}");
            }
        }
    }
    Ok(())
}

/// The walk brings the tree and not the values too large for it, but those of
/// what its own query reads. A query polled after it that reads one is not asked
/// anew: it walks, and the rows it had found by then count for nothing.
#[dialog_common::test]
async fn it_walks_where_a_value_it_reads_is_not_here() -> Result<()> {
    for order in Order::ALL {
        let (env, branch, _) = opened(Reads::Nothing, 0, false).await?;
        let mut live = vec![
            branch.subscribe(Reads::List.query(0)?),
            branch.subscribe(holding(&["page/text"])?),
        ];
        poll(&mut live, false, &env).await?;
        pull(&branch, &env).await?;
        poll(&mut live[..1], false, &env).await?;
        env.reset();
        let (moved, rounds) = env.rounds(order, poll(&mut live[1..], false, &env)).await;
        assert_eq!(moved?, (PAGES, 0), "{order:?}");
        assert_ne!(rounds.len(), 0, "{order:?}: the values were not here");
        assert_eq!(live[1].recomputes(), 1, "{order:?}: not asked anew");
        assert!(live[1].poll(&env).await?.is_none(), "nothing more moved");
        assert_eq!(live[1].results().len(), PAGES);
    }
    Ok(())
}

/// A query that holds rows of the session keeps them over the first commit:
/// what is written is maintained beside them, not everything read again.
#[dialog_common::test]
async fn it_maintains_the_rows_it_holds_over_a_first_commit() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let said = |of: &str| fact("note/body", of, Value::String(of.to_string()));
    branch
        .overlay()
        .assert([said("id:session")?].into_iter().collect::<Changes>())?;
    let mut live = branch.subscribe(holding(&["note/body"])?);
    let first = live.poll(&session).await?.context("the first poll")?;
    assert_eq!(first.asserted.len(), 1);

    branch
        .transaction()
        .integrate([said("id:stored")?].into_iter().collect::<Changes>())
        .commit()
        .publish()
        .perform(&session)
        .await?;
    let delta = live.poll(&session).await?.context("a row arrived")?;
    assert_eq!((delta.asserted.len(), delta.retracted.len()), (1, 0));
    assert_eq!((live.recomputes(), live.maintenances()), (1, 1));
    assert_eq!(live.results().len(), 2);
    Ok(())
}
