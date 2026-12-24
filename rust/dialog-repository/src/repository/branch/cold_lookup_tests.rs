//! A replica that holds none of the tree and fetches nothing ahead looks up
//! the rows a read already holds together, not one after another. A lookup
//! asked for so belongs to the read that holds the row: what a reader that
//! stops early leaves is made by nobody.

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Fact, FetchBudget, Instruction, Relation as CorpusRelation, Speculation,
    Value,
};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::rule::InduceDescriptor;
use dialog_query::{
    AttributeStatement, ConceptDescriptor, ConceptQuery, InductiveRule, Parameters, Relation, Term,
};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use futures_util::{StreamExt as _, TryStreamExt as _};
use serde_json::json;

use crate::helpers::{Counting, connect};
use crate::{Branch, Download, RepositoryExt as _, SiteAddress};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// How many entities upstream holds.
const ENTITIES: usize = 1000;

/// How many of them hold the text the reads ask for: few enough that their
/// other field is looked up entity by entity, and spread over the leaves.
const HELD: usize = 40;

/// The most round trips a read of the entities that hold the text may take.
/// Looked up one after another, their leaves alone take 20 and more; together
/// they take up to 13, as chance has the lookups overlap.
const TRIPS: u64 = 16;

type Env = Counting<Peer<VolatileSpace, Session>>;

fn fact(the: &str, of: &str, is: Value) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: the.parse()?,
            of: of.parse()?,
            is,
        },
        Cardinality::Many,
    ))
}

/// On a command, writes the width of every entity that holds the text.
fn effect() -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, value: serde_json::Value| {
        json!({
            "assert": { "with": { "value": {
                "the": the, "as": "text:", "cardinality": "many"
            } } },
            "where": { "this": var("held"), "value": value }
        })
    };
    let descriptor: InduceDescriptor = serde_json::from_value(json!({
        "when": [
            {
                "assert": { "with": { "target": {
                    "the": "cell.copy/target", "as": "entity:", "in": "channel:"
                } } },
                "where": { "this": { "?": {} }, "target": var("target") }
            },
            read("cell/state", json!("held")),
            read("cell/width", var("width")),
        ],
        "induce": { "assert": [{
            "attribute": { "the": "log/width", "as": "text:", "cardinality": "many" },
            "of": var("target"),
            "is": var("width")
        }] }
    }))?;
    Ok(descriptor.compile()?)
}

/// `cell/width` of every entity whose `cell/state` is the text asked for.
fn query(cardinality: &str) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        "state": { "the": "cell/state", "as": "text:", "cardinality": cardinality },
        "width": { "the": "cell/width", "as": "text:", "cardinality": cardinality },
    } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("state".into(), Term::Constant(Value::String("held".into())));
    terms.insert("width".into(), Term::var("width"));
    Ok(ConceptQuery { predicate, terms })
}

/// A replica at upstream's head that holds none of its blocks, each block it
/// fetches counted, and that fetches nothing on a guess.
async fn cold_replica() -> Result<(Env, Branch)> {
    let seed = Seed::new(1396);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold-lookup"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold-lookup"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(Credential::Signer(repository.credential().clone()))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let mut facts = Vec::new();
    for at in 0..ENTITIES {
        let of = format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761));
        let state = match at < HELD {
            true => "held".to_string(),
            false => format!("state {at:0>6}"),
        };
        facts.push(fact("cell/state", &of, Value::String(state))?);
        facts.push(fact(
            "cell/width",
            &of,
            Value::String(format!("{at:0>60}")),
        )?);
    }
    upstream
        .transaction()
        .assert(&effect()?)
        .integrate(facts.into_iter().collect::<Changes>())
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let (session, peer) = test_session_with_peer().await;
    Provider::<Speculation>::execute(&session, ())
        .await
        .set_budget(FetchBudget::ZERO);
    peer.access()
        .save(
            repository
                .access()
                .claim(&repository)
                .delegate(peer.did())
                .perform(&operator)
                .await?,
        )
        .perform(&session)
        .await?;
    let replica = peer
        .space(unique_name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let env = Counting::new(session);
    branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the replica adopts the head")?;
    env.reset();
    Ok((env, branch))
}

#[dialog_common::test]
async fn it_looks_up_the_rows_a_read_holds_together() -> Result<()> {
    for cardinality in ["many", "one"] {
        let (env, branch) = cold_replica().await?;
        let rows: Vec<_> = branch
            .query()
            .select(query(cardinality)?)
            .perform(&env)
            .try_collect()
            .await?;
        assert_eq!(rows.len(), HELD);
        let trips = env.round_trips();
        assert!(
            (1..=TRIPS).contains(&trips),
            "{cardinality}: {trips} trips of {TRIPS}"
        );
    }
    Ok(())
}

/// Read again, with every block at hand, the same query fetches nothing, and
/// the env counts a fetch only where it asked a remote: a read of its own
/// store is none, however long it takes.
#[dialog_common::test]
async fn it_fetches_nothing_for_a_read_that_has_its_blocks() -> Result<()> {
    let (env, branch) = cold_replica().await?;
    for fetches in [true, false] {
        env.reset();
        let before = Provider::<Speculation>::execute(&env, ()).await.fetched();
        let rows: Vec<_> = branch
            .query()
            .select(query("many")?)
            .perform(&env)
            .try_collect()
            .await?;
        assert_eq!(rows.len(), HELD);
        assert_eq!(env.round_trips() > 0, fetches);
        let counted = Provider::<Speculation>::execute(&env, ()).await.fetched();
        assert_eq!(counted > before, fetches);
    }
    Ok(())
}

/// A subscription's first poll reads as a query does.
#[dialog_common::test]
async fn it_looks_up_the_rows_a_subscription_holds_together() -> Result<()> {
    let (env, branch) = cold_replica().await?;
    let delta = branch
        .subscribe(query("many")?)
        .poll(&env)
        .await?
        .context("the first poll evaluates")?;
    assert_eq!(delta.asserted.len(), HELD);
    let trips = env.round_trips();
    assert!((1..=TRIPS).contains(&trips), "{trips} trips of {TRIPS}");
    Ok(())
}

/// The reads an effect's rule makes as it commits are lookups of rows in
/// hand as well, and nothing else drives them.
#[dialog_common::test]
async fn it_looks_up_the_rows_an_effect_holds_together() -> Result<()> {
    let (env, branch) = cold_replica().await?;
    branch
        .transaction()
        .dispatch(AttributeStatement {
            the: Relation::from("cell.copy/target".parse::<CorpusRelation>()?),
            of: "id:command".parse()?,
            is: Value::Entity("id:log".parse()?),
            cardinality: Some(dialog_query::Cardinality::Many),
        })
        .commit()
        .publish()
        .perform(&env)
        .await?;
    let trips = env.round_trips();
    assert!((1..=TRIPS).contains(&trips), "{trips} trips of {TRIPS}");
    let logged: Vec<_> = branch
        .claims()
        .select(
            dialog_corpus::Selector::new()
                .the("log/width".parse()?)
                .of("id:log".parse()?),
        )
        .to_owned()
        .perform(&env)
        .await?
        .try_collect()
        .await?;
    assert_eq!(logged.len(), HELD, "the effect wrote each width it read");
    Ok(())
}

/// A reader that takes one row has that row's lookups made and no other's,
/// and one that stops after a few leaves nothing for the next read, whoever
/// makes it: the lookups were of rows that reader held.
#[dialog_common::test]
async fn it_leaves_no_lookup_to_another_read_when_a_reader_stops() -> Result<()> {
    let mut fetched = Vec::new();
    for taken in [1, 5] {
        let (env, branch) = cold_replica().await?;
        let rows: Vec<_> = branch
            .query()
            .select(query("many")?)
            .perform(&env)
            .take(taken)
            .try_collect()
            .await?;
        assert_eq!(rows.len(), taken);
        fetched.push(env.count("hydrate::Hydrate"));
        if taken == 1 {
            assert_eq!(
                fetched[0],
                env.round_trips(),
                "one row is read a block at a time: nothing is fetched beside it"
            );
        }
        let queue = Provider::<Speculation>::execute(&env, ()).await;
        assert_eq!(queue.pending(), 0, "after {taken} rows");
    }
    assert!(
        fetched[1] < fetched[0] + HELD as u64 / 2,
        "five rows: {} blocks, one: {}",
        fetched[1],
        fetched[0]
    );
    Ok(())
}
