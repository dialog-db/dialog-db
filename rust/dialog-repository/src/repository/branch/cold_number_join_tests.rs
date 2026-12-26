//! A replica that holds none of the tree reads a concept of several fields
//! by a number in about as many round trips as one field of it alone, and
//! finds every row, however the number is spelled and read.

use std::collections::HashMap;
use std::future::Future;

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Fact, FetchBudget, Instruction, Selector, Speculation, Value,
};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Order, connect};
use crate::{Download, RepositoryExt as _, SiteAddress};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// How many entities upstream holds: enough that looking each one up reads
/// a leaf after another.
const ENTITIES: usize = 1000;

/// The most round trips a read of cardinality one may take: each number is
/// checked against its cell, a leaf of the entity index after another where
/// nothing is fetched ahead. Such a read takes up to 19.
const ONE: u64 = 24;

/// The most a read of cardinality many may take. The scans of its fields are
/// merged, in up to 8; looking each entity up instead takes 15 and more.
const MANY: u64 = 10;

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

/// What upstream holds: a number that a whole type reads as the one asked for
/// of every entity, and which a third of them store so, one a quarter do, and a text to each. The entities are spread,
/// so those of one number stand among the others'.
fn held() -> Result<Changes> {
    let mut facts = Vec::new();
    for at in 0..ENTITIES {
        let of = entity(at);
        let third = [Value::UnsignedInt(1), Value::Float(1.25), Value::Float(1.5)][at % 3].clone();
        let quarter = Value::UnsignedInt((at % 4) as u128);
        facts.push(fact("cell/third", &of, third)?);
        facts.push(fact("cell/quarter", &of, quarter)?);
        facts.push(fact("cell/text", &of, Value::String(format!("{at:0>60}")))?);
    }
    Ok(facts.into_iter().collect())
}

fn entity(at: usize) -> String {
    format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761))
}

/// Of every eight entities that hold the number an eighth holds, how many a
/// replica has read before: none, one, half, all but one and all. The plan
/// goes by what is held, and no share of it may cost a row or a round trip.
const HELD: [usize; 5] = [0, 1, 4, 7, 8];

/// A read of `the` under `declared`: how many rows it finds, and the most
/// round trips it may take under cardinality one and under many.
type Case = (&'static str, &'static str, usize, u64, u64);

const SHARED: [Case; 4] = [
    ("cell/third", "decimal:0", ENTITIES, ONE, MANY),
    ("cell/third", "integer:", ENTITIES, ONE, MANY),
    ("cell/third", "natural:", ENTITIES, ONE, MANY),
    ("cell/quarter", "integer:", ENTITIES / 4, ONE, MANY),
];

/// What another upstream holds: a number an eighth of the entities share,
/// one no two do, and a text to each.
fn held_by_few() -> Result<Changes> {
    let mut facts = Vec::new();
    for at in 0..ENTITIES {
        let of = entity(at);
        let number = |number: usize| Value::UnsignedInt(number as u128);
        facts.push(fact("cell/eighth", &of, number(at % 8))?);
        facts.push(fact("cell/each", &of, number(at))?);
        facts.push(fact("cell/text", &of, Value::String(format!("{at:0>60}")))?);
    }
    Ok(facts.into_iter().collect())
}

/// The number an eighth holds takes 5 trips under cardinality many, where
/// looking each entity up one after another takes 13. Under cardinality one
/// each number is checked against its cell and the reads of a leaf overlap
/// as chance has it: up to 14.
const FEW: [Case; 2] = [
    ("cell/eighth", "natural:", ENTITIES / 8, 16, 8),
    ("cell/each", "natural:", 1, 6, 6),
];

/// `the` under `declared`, asked for `1`, beside a text where `fields` is 2.
fn query(the: &str, declared: &str, cardinality: &str, fields: usize) -> Result<ConceptQuery> {
    let mut with = serde_json::json!({
        "value": { "the": the, "as": declared, "cardinality": cardinality }
    });
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::Constant(Value::UnsignedInt(1)));
    if fields == 2 {
        with["text"] = serde_json::json!({
            "the": "cell/text", "as": "text:", "cardinality": cardinality
        });
        terms.insert("text".into(), Term::var("text"));
    }
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": with }))?;
    Ok(ConceptQuery { predicate, terms })
}

async fn assert_reads_a_number_in_few_trips<S, Make, Made>(
    peers: Make,
    held: Changes,
    cases: &[Case],
) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    let seed = Seed::new(1120);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold-number-join"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold-number-join"));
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
    upstream
        .transaction()
        .integrate(held)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let mut wrong = Vec::new();
    // What each read took on a replica that held nothing.
    let mut nothing_held = HashMap::new();
    // A store that answers some reads late is asked no later for others.
    let stores = HELD.map(|share| (share, false)).into_iter();
    let stores = stores.chain([(0, true), (1, true)]);
    let shares = stores.flat_map(|store| cases.iter().map(move |case| (store, *case)));
    for ((share, late), (the, declared, rows, one, many)) in shares {
        for (cardinality, fields, ahead) in [
            ("one", 1, false),
            ("one", 1, true),
            ("one", 2, false),
            ("one", 2, true),
            ("many", 1, false),
            ("many", 1, true),
            ("many", 2, false),
            ("many", 2, true),
        ] {
            let (session, peer) = peers().await?;
            if !ahead {
                Provider::<Speculation>::execute(&session, ())
                    .await
                    .set_budget(FetchBudget::ZERO);
            }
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
            let origin = connect("origin", address.clone(), repository.did(), &session).await?;
            let branch = replica.branch("main").open().perform(&session).await?;
            let tracked = origin.branch("main").open().perform(&session).await?;
            branch.set_upstream(tracked).perform(&session).await?;
            let env = Counting::new(session);
            let env = if late { env.late() } else { env };
            branch
                .pull(Download::MinimalRanges)
                .perform(&env)
                .await?
                .context("the replica adopts the head")?;

            for at in (0..ENTITIES).filter(|at| at % 8 == 1 && at / 8 % 8 < share) {
                branch
                    .claims()
                    .select(Selector::new().of(entity(at).parse()?))
                    .perform(&env)
                    .await?
                    .try_collect::<Vec<_>>()
                    .await?;
            }

            env.reset();
            let source = branch.query();
            let read = source
                .select(query(the, declared, cardinality, fields)?)
                .perform(&env);
            // Counted by what waits for what, so that chance, which may
            // answer one of two reads first, adds no trip.
            let (found, rounds) = env
                .rounds(Order::Together, read.try_collect::<Vec<_>>())
                .await;
            let (found, took) = (found?, rounds.len() as u64);
            let trips = if cardinality == "one" { one } else { many };
            let fetched = env.count("hydrate::Hydrate");
            // The same read again finds what the first one read, whichever
            // plan either takes.
            env.reset();
            let again: Vec<_> = branch
                .query()
                .select(query(the, declared, cardinality, fields)?)
                .perform(&env)
                .try_collect()
                .await?;
            if again.len() != rows || env.count("hydrate::Hydrate") != 0 {
                wrong.push(format!(
                    "{the} {declared} {cardinality}, {fields} fields, ahead {ahead}: \
                     {} of {rows} rows again, for {} blocks more than {fetched}",
                    again.len(),
                    env.count("hydrate::Hydrate")
                ));
            }
            let case = (the, declared, cardinality, fields, ahead);
            let trips = trips.min(*nothing_held.entry(case).or_insert(took));
            if found.len() != rows || took > trips || (share == 0 && took == 0) {
                wrong.push(format!(
                    "{the} {declared} {cardinality}, {fields} fields, ahead {ahead}, \
                     {share} of 8 held, late {late}: {} of {rows} rows in {took} of {trips} trips",
                    found.len()
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// #1320, and the merge that a range of numbers is sorted for.
#[dialog_common::test]
async fn it_reads_a_number_in_few_trips_on_a_volatile_replica() -> Result<()> {
    let peers = || async { Ok(test_session_with_peer().await) };
    assert_reads_a_number_in_few_trips(peers, held()?, &SHARED).await
}

/// A number that an eighth of the entities hold, and one that a single one
/// holds.
#[dialog_common::test]
async fn it_reads_a_number_few_hold_in_few_trips_on_a_volatile_replica() -> Result<()> {
    let peers = || async { Ok(test_session_with_peer().await) };
    assert_reads_a_number_in_few_trips(peers, held_by_few()?, &FEW).await
}

/// Native only: the filesystem provider is the native one. In the browser a
/// replica is kept in IndexedDB and OPFS, and the web run of
/// `it_reads_a_number_in_few_trips_on_a_volatile_replica` pins the same
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_number_in_few_trips_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    let peers = || filesystem_session_with_peer(root.path());
    assert_reads_a_number_in_few_trips(peers, held()?, &SHARED).await
}

/// Native only, as the test above is: the web run of
/// `it_reads_a_number_few_hold_in_few_trips_on_a_volatile_replica` pins the
/// same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_number_few_hold_in_few_trips_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    let peers = || filesystem_session_with_peer(root.path());
    assert_reads_a_number_in_few_trips(peers, held_by_few()?, &FEW).await
}
