//! The first poll of a live query after the first pull of its branch (#2203).
//!
//! The query is asked anew where the replica holds all of what it reads, and
//! walks what the pull brought where it does not: asked anew there, a query
//! waits for each block it comes by, and so does each one polled after it.

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_corpus::{Changes, FetchBudget, Speculation, Value};
use dialog_peer::helpers::{Seed, test_session_with_peer};
use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Term};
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
    let (env, branch) = tracking(&Seed::new(REPLICA), async |_, upstream, operator| {
        let mut facts = Vec::new();
        for at in 0..ENTITIES {
            let text = Value::String(format!("{at:0>60}"));
            facts.push(fact(&list(at % LISTS), &entity(at), text.clone())?);
            facts.push(fact("item/width", &entity(at), text)?);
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
    pull(&branch, &env).await?;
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

/// Where all of it is here, each query that has something to read is asked
/// anew, and one that finds nothing too.
#[dialog_common::test]
async fn it_asks_anew_for_a_first_pull_it_holds() -> Result<()> {
    for reads in Reads::ALL {
        // The first replica's poll fetches the tree, for the one after it.
        let (env, _, mut live) = pulled(reads, 2, false).await?;
        let first = poll(&mut live[..1], false, &env).await?;
        env.reset();
        let second = poll(&mut live[1..], false, &env).await?;
        assert_eq!((first, second), ((reads.rows(1), 0), (reads.rows(1), 0)));
        assert_eq!(env.fetched_blocks().0, 0, "{reads:?}: all of it is here");
        let counts = |at: usize| (live[at].recomputes(), live[at].maintenances());
        assert_eq!(counts(1), (2, 0), "{reads:?}: asked anew");
        assert_eq!(counts(0).0, 1, "{reads:?}: the first walked");
    }
    Ok(())
}

/// A replica that holds the list a query reads and not the widths it joins it
/// with comes to the first one missing half way. The rows it had by then
/// count for nothing: each comes once.
#[dialog_common::test]
async fn it_goes_the_old_way_from_a_block_missing_half_way() -> Result<()> {
    let orders = Order::ALL.into_iter();
    for (order, ahead) in orders.flat_map(|order| [(order, false), (order, true)]) {
        let (env, branch, mut live) = pulled(Reads::Joined, 1, ahead).await?;
        // Another reader of the branch fetched the list alone.
        let mut beside = branch.subscribe(Reads::List.query(0)?);
        beside.poll(&env).await?;
        assert_ne!(env.fetched_blocks().0, 0, "the list is fetched");
        env.reset();
        let (moved, rounds) = env.rounds(order, poll(&mut live, false, &env)).await;
        assert_eq!(
            moved?,
            (Reads::Joined.rows(1), 0),
            "{order:?}, ahead: {ahead}"
        );
        assert!(
            rounds.len() <= TREE,
            "{order:?}, ahead: {ahead}: {rounds:?}"
        );
        assert_eq!(
            live[0].recomputes(),
            1,
            "{order:?}, ahead: {ahead}: not asked anew"
        );
        assert!(live[0].poll(&env).await?.is_none(), "nothing more moved");
        assert_eq!(live[0].results().len(), Reads::Joined.rows(1));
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
