//! What a retraction costs a replica that holds none of the tree. Under
//! cardinality one it takes the value a read of the cell returns, and no
//! other, so the commit reads the cell first. The blocks that read asks for
//! are the ones the retraction then writes over, so it waits for the round trips
//! a retraction of a fact by its value alone does, whether the replica held the
//! cell or not.

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Selector, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::InductiveRule;
use dialog_query::rule::InduceDescriptor;
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use futures_util::TryStreamExt as _;
use serde_json::json;

use crate::helpers::{Counting, Order, connect};
use crate::{Branch, Download, RepositoryExt as _, SiteAddress};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// How many entities upstream holds, each with an older tag and a newer.
const ENTITIES: usize = 3_000;

/// The one written about.
const ITEM: &str = "id:1500";

/// A tag, of a length that takes the tree to a few levels.
fn tag(name: &str, at: usize) -> Value {
    Value::String(format!("{name} {at:0>200}"))
}

/// What a commit does to the item's tag.
#[derive(Debug, Clone, Copy)]
enum Write {
    /// Asserts a tag in the place of the one a read returns.
    Replace,
    /// Retracts a tag, the newer or the older, whichever a read returns.
    Exact(&'static str),
    /// Retracts a tag where it is the one a read returns.
    Last(&'static str),
}

impl Write {
    fn changes(self) -> Result<Changes> {
        let the: Relation = "item/tag".parse()?;
        let of: Entity = ITEM.parse()?;
        let mut changes = Changes::new();
        match self {
            Write::Replace => changes.associate(the, of, tag("third", 0), Cardinality::One),
            Write::Exact(name) => changes.dissociate(the, of, tag(name, 1500)),
            Write::Last(name) => {
                changes.dissociate_through(the, of, tag(name, 1500), Cardinality::One, None)
            }
        }
        Ok(changes)
    }
}

/// A branch on a replica that held none of its tree when it pulled it, and
/// the env the pull was counted in. The branch holds `effect`, if any.
async fn cold(
    effect: Option<InductiveRule>,
) -> Result<(Branch, Counting<Peer<VolatileSpace, Session>>)> {
    let (session, peer) = test_session_with_peer().await;
    let seed = Seed::new(1955);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("retracted"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("retracted"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    for name in ["older", "newer"] {
        let mut tags = Changes::new();
        for at in 0..ENTITIES {
            tags.associate(
                "item/tag".parse()?,
                format!("id:{at}").parse()?,
                tag(name, at),
                Cardinality::Many,
            );
        }
        upstream
            .transaction()
            .integrate(tags)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
    }
    if let Some(effect) = effect {
        let commit = upstream.transaction().assert(effect).commit();
        commit.publish().perform(&operator).await?;
    }
    upstream.push().perform(&operator).await?.context("push")?;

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
    Ok((branch, env))
}

/// The tags `of` holds, as the first word of each.
async fn tags(
    branch: &Branch,
    env: &Counting<Peer<VolatileSpace, Session>>,
    of: &str,
) -> Result<Vec<String>> {
    let facts: Vec<_> = branch
        .claims()
        .select(Selector::new().the("item/tag".parse()?).of(of.parse()?))
        .to_owned()
        .perform(env)
        .await?
        .try_collect()
        .await?;
    let mut tags: Vec<String> = facts
        .into_iter()
        .filter_map(|fact| match fact.is {
            Value::String(text) => text.split(' ').next().map(str::to_string),
            _ => None,
        })
        .collect();
    tags.sort();
    Ok(tags)
}

/// The round trips `write` waits for on a cold replica, and on one that has
/// read the item's tags, in the order blocks are answered in, with the
/// blocks it fetches cold and the tags it leaves.
async fn cost(write: Write, order: Order) -> Result<([usize; 2], u64, Vec<String>)> {
    let mut waits = [0; 2];
    let mut fetched = 0;
    let mut left = Vec::new();
    for (at, wait) in waits.iter_mut().enumerate() {
        let (branch, env) = cold(None).await?;
        if at == 1 {
            tags(&branch, &env, ITEM).await?;
        }
        env.reset();
        let commit = branch
            .transaction()
            .integrate(write.changes()?)
            .commit()
            .publish();
        let (done, rounds) = env.rounds(order, commit.perform(&env)).await;
        done?;
        *wait = rounds.len();
        if at == 0 {
            fetched = env.count("Hydrate");
        }
        left = tags(&branch, &env, ITEM).await?;
    }
    Ok((waits, fetched, left))
}

/// The value a read returns is retracted in the trips and blocks its fact
/// alone is, four trips at most. One that a read does not return is left, once
/// the cell is read: nothing is written.
#[dialog_common::test]
async fn it_retracts_the_last_value_in_the_trips_its_fact_takes() -> Result<()> {
    for order in Order::ALL {
        let ([cold, warm], blocks, left) = cost(Write::Exact("newer"), order).await?;
        assert_eq!(left, ["older"], "{order:?}");
        let last = cost(Write::Last("newer"), order).await?;
        assert_eq!(last, ([cold, warm], blocks, left), "{order:?}");
        assert!(cold <= 4, "{order:?}: {cold}");
        // A replacement reads ahead of what it waits for, which a retraction
        // does not, and takes no more trips.
        let ([replaced, _], ..) = cost(Write::Replace, order).await?;
        assert!(replaced <= cold, "{order:?}: {replaced} and {cold}");

        // An older value goes by its fact, and stays by the read.
        let (.., left) = cost(Write::Exact("older"), order).await?;
        assert_eq!(left, ["newer"], "{order:?}");
        for name in ["older", "neither"] {
            let ([unread, read], _, left) = cost(Write::Last(name), order).await?;
            assert_eq!(left, ["newer", "older"], "{order:?}: {name}");
            assert!(
                unread <= cold && read <= warm,
                "{order:?}: {name} in {unread} trips cold and {read} warm, {cold} and {warm} where it is the last"
            );
        }
    }
    Ok(())
}

/// On a command that names an item and a tag, retracts the tag from the item,
/// a tag being of `cardinality`.
fn drop_tag(cardinality: &str) -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let descriptor: InduceDescriptor = serde_json::from_value(json!({
        "when": [{
            "assert": { "with": {
                "item": { "the": "cmd.drop/item", "as": "entity:" },
                "tag": { "the": "cmd.drop/tag", "as": "text:" }
            } },
            "where": { "this": { "?": {} }, "item": var("item"), "tag": var("tag") }
        }],
        "induce": { "retract": [{
            "attribute": { "the": "item/tag", "as": "text:", "cardinality": cardinality },
            "of": var("item"),
            "is": var("tag")
        }] }
    }))?;
    Ok(descriptor.compile()?)
}

/// An effect that retracts the last value of each of three items waits for no
/// more round trips than one that retracts each by its fact, on a replica that
/// held none of them.
#[dialog_common::test]
async fn an_effect_retracts_the_last_value_in_the_trips_its_fact_takes() -> Result<()> {
    const ITEMS: [usize; 3] = [40, 1500, 2900];
    for order in Order::ALL {
        let mut waits = Vec::new();
        for cardinality in ["many", "one"] {
            let (branch, env) = cold(Some(drop_tag(cardinality)?)).await?;
            let mut commands = Changes::new();
            for at in ITEMS {
                let command: Entity = format!("cmd:{at}").parse()?;
                let item: Entity = format!("id:{at}").parse()?;
                for (the, is) in [
                    ("cmd.drop/item", Value::Entity(item)),
                    ("cmd.drop/tag", tag("newer", at)),
                ] {
                    commands.associate(the.parse()?, command.clone(), is, Cardinality::One);
                }
            }
            env.reset();
            let commit = branch.transaction().integrate(commands).commit().publish();
            let (done, rounds) = env.rounds(order, commit.perform(&env)).await;
            done?;
            waits.push(rounds.len());
            for at in ITEMS {
                let left = tags(&branch, &env, &format!("id:{at}")).await?;
                assert_eq!(left, ["older"], "{order:?}: {cardinality} {at}");
            }
        }
        assert!(waits[1] <= waits[0], "{order:?}: {waits:?}");
    }
    Ok(())
}
