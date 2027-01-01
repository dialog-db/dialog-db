//! What a retraction costs a replica that holds none of the tree. A commit
//! asks for all it is going to need together, so a retraction of a fact by its
//! value waits for two round trips. Under cardinality one a retraction takes
//! the value a read of the cell returns, and no other, so the commit reads the
//! cell first: one round trip more where the replica holds none of it, and none
//! where it does. The blocks that read asks for are the ones the retraction then
//! writes over, so it fetches no more of them.

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, Relation, Selector, Statement as _, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};
use dialog_query::{ConceptQuery, InductiveRule, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use futures_util::TryStreamExt as _;
use serde_json::json;

use crate::helpers::{Counting, Order, connect};
use crate::{Branch, Download, RepositoryExt as _, Retractions, SiteAddress};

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
/// the env the pull was counted in. The branch holds `rules`.
async fn cold(rules: Changes) -> Result<(Branch, Counting<Peer<VolatileSpace, Session>>)> {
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
    if !rules.is_empty() {
        let commit = upstream.transaction().assert(rules).commit();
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
/// blocks it fetches on each and the tags it leaves.
async fn cost(write: Write, order: Order) -> Result<([usize; 2], [usize; 2], Vec<String>)> {
    let mut waits = [0; 2];
    let mut fetched = [0; 2];
    let mut left = Vec::new();
    for at in 0..2 {
        let (branch, env) = cold(Changes::new()).await?;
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
        waits[at] = rounds.len();
        fetched[at] = rounds.iter().sum();
        left = tags(&branch, &env, ITEM).await?;
    }
    Ok((waits, fetched, left))
}

/// On a cold replica a value is retracted by its fact in two trips and four
/// blocks, and as the one a read returns in a trip more and the same blocks. A
/// replica that read the cell waits for one trip for either. A replacement
/// takes two trips, and one block more. A value that a read does not return is
/// left, and so is one the cell does not hold: nothing is written. What a new
/// revision reads of its parent is asked for before that is known, so the
/// latter fetches a block for nothing, and waits for no trip for it.
#[dialog_common::test]
async fn it_retracts_a_value_in_few_trips_and_no_more_blocks() -> Result<()> {
    for order in Order::ALL {
        for (write, waits, blocks, left) in [
            (Write::Exact("newer"), [2, 1], [4, 2], vec!["older"]),
            (Write::Exact("older"), [2, 1], [4, 2], vec!["newer"]),
            (Write::Last("newer"), [3, 1], [4, 2], vec!["older"]),
            (Write::Last("older"), [2, 0], [2, 0], vec!["newer", "older"]),
            (
                Write::Last("neither"),
                [3, 1],
                [4, 2],
                vec!["newer", "older"],
            ),
            (
                Write::Exact("neither"),
                [2, 1],
                [4, 2],
                vec!["newer", "older"],
            ),
            (Write::Replace, [2, 1], [5, 3], vec!["older", "third"]),
        ] {
            let left = left.into_iter().map(str::to_string).collect();
            let took = cost(write, order).await?;
            assert_eq!(took, (waits, blocks, left), "{order:?}: {write:?}");
        }
    }
    Ok(())
}

/// A commit asked what its writes replace tells it for no trip and no block
/// more, for one write as for five hundred, whether a rule concludes the
/// relation or not.
#[dialog_common::test]
async fn it_tells_what_it_replaced_for_no_trip_and_no_block() -> Result<()> {
    for (ruled, written) in [(false, 1), (false, 500), (true, 500)] {
        for order in Order::ALL {
            let mut costs = Vec::new();
            for asked in [false, true] {
                let mut rules = Changes::new();
                if ruled {
                    concludes("item/tag", "item/label", &mut rules)?;
                }
                let (branch, env) = cold(rules).await?;
                let mut changes = Changes::new();
                for at in 0..written {
                    changes.associate(
                        "item/tag".parse()?,
                        format!("id:{}", at * (ENTITIES / 500) + 1).parse()?,
                        tag("third", at),
                        Cardinality::One,
                    );
                }
                env.reset();
                let retractions = Retractions::new();
                let mut transaction = branch.transaction().integrate(changes);
                if asked {
                    transaction = transaction.tell(&retractions);
                }
                let commit = transaction.commit().publish();
                let (done, rounds) = env.rounds(order, commit.perform(&env)).await;
                done?;
                costs.push(rounds);
                let told = retractions.take_replaced();
                assert_eq!(told.len(), if asked { written } else { 0 });
                for replaced in told {
                    let at = replaced.fact.of.to_string();
                    let at = at.trim_start_matches("id:").parse()?;
                    assert_eq!(replaced.fact.is, tag("newer", at), "the newer is replaced");
                }
            }
            let [silent, asked] = [&costs[0], &costs[1]];
            assert_eq!(
                (silent.len(), silent.iter().sum::<usize>()),
                (asked.len(), asked.iter().sum::<usize>()),
                "{order:?}: {written} written, a rule: {ruled}, told or not"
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
            let mut rules = Changes::new();
            drop_tag(cardinality)?.assert(&mut rules);
            let (branch, env) = cold(rules).await?;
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

/// The rule that concludes `head` of an entity from its `body`, both of one
/// text.
fn concludes(head: &str, body: &str, into: &mut Changes) -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": head, "cardinality": "one" },
            "of": var("this"),
            "is": var("text")
        }],
        "when": [{
            "assert": { "the": { "symbol:": body }, "cardinality": "one" },
            "where": { "of": var("this"), "is": var("text") }
        }]
    }))?;
    descriptor.compile()?.assert(into);
    Ok(())
}

/// The tag a read of `of` answers under cardinality one, and by the rules.
async fn last_tag(
    branch: &Branch,
    env: &Counting<Peer<VolatileSpace, Session>>,
    of: &str,
) -> Result<Vec<Value>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::from(of.parse::<Entity>()?).into());
    terms.insert("tag".into(), Term::var("tag"));
    let predicate = serde_json::from_value(json!({
        "with": { "tag": { "the": "item/tag", "as": "text:", "cardinality": "one" } }
    }))?;
    let query = ConceptQuery { predicate, terms };
    let rows = branch.query().select(query).perform(env).try_vec().await?;
    rows.iter()
        .map(|row| Ok(Value::String(row.get::<String>("tag")?)))
        .collect()
}

/// 20 rules that conclude `item/tag`, and a thousand that have nothing to do
/// with it.
fn many_rules() -> Result<Changes> {
    let mut rules = Changes::new();
    for at in 0..1_000 {
        concludes(
            &format!("other.of{at}/name"),
            &format!("other.of{at}/label"),
            &mut rules,
        )?;
    }
    for at in 0..20 {
        concludes("item/tag", &format!("item/label{at}"), &mut rules)?;
    }
    Ok(rules)
}

/// A save of the value an attribute has, by the store and by the 20 rules that
/// conclude it, learns that it changes nothing from the cell. The replica holds
/// those rules, as it read another item, and not the index of what a thousand
/// others watch, two levels deep: the save asks for that beside the cell, and
/// waits for the cell alone. It writes no revision.
#[dialog_common::test]
async fn it_waits_for_the_cell_alone_to_save_what_is_there() -> Result<()> {
    let rules = many_rules()?;
    for order in Order::ALL {
        let (branch, env) = cold(rules.clone()).await?;
        let env = env.on_demand().await;
        assert_eq!(
            last_tag(&branch, &env, "id:2900").await?,
            [tag("newer", 2900)]
        );
        let head = branch.revision();
        let mut saved = Changes::new();
        saved.associate(
            "item/tag".parse()?,
            ITEM.parse()?,
            tag("newer", 1500),
            Cardinality::One,
        );
        env.reset();
        let commit = branch.transaction().integrate(saved).commit().publish();
        let (done, rounds) = env.rounds(order, commit.perform(&env)).await;
        done?;
        assert_eq!(rounds.len(), 1, "{order:?}: {rounds:?}");
        assert_eq!(branch.revision(), head, "{order:?}: nothing was written");
        assert_eq!(last_tag(&branch, &env, ITEM).await?, [tag("newer", 1500)]);
    }
    Ok(())
}

/// A save of another value than the one stored asks for no rule: what a rule
/// concludes does not decide whether it is a change. So the rules that conclude
/// the attribute are still to be fetched after it, all but the two blocks of
/// the index that says a rule concludes it. A save of the stored value needs the
/// rules, and a read after it has them.
#[dialog_common::test]
async fn it_fetches_the_rules_only_to_save_what_is_stored() -> Result<()> {
    let rules = many_rules()?;
    for order in Order::ALL {
        let mut fetched = Vec::new();
        for saved in [None, Some(tag("third", 0)), Some(tag("newer", 1500))] {
            let (branch, env) = cold(rules.clone()).await?;
            let env = env.on_demand().await;
            tags(&branch, &env, ITEM).await?;
            if let Some(value) = saved {
                let mut changes = Changes::new();
                changes.associate("item/tag".parse()?, ITEM.parse()?, value, Cardinality::One);
                let commit = branch.transaction().integrate(changes).commit().publish();
                commit.perform(&env).await?;
            }
            env.reset();
            let (read, rounds) = env.rounds(order, last_tag(&branch, &env, ITEM)).await;
            read?;
            fetched.push(rounds.iter().sum::<usize>());
        }
        let [nothing, another, stored] = fetched[..] else {
            panic!("three replicas are counted");
        };
        assert!(another + 2 >= nothing, "{order:?}: {fetched:?}");
        assert_eq!(stored, 0, "{order:?}: {fetched:?}");
    }
    Ok(())
}
