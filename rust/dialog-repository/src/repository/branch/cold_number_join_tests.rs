//! A replica that holds none of the tree reads a concept of several fields
//! by a number in about as many round trips as one field of it alone, and
//! finds every row, however the number is spelled and read.

use std::future::Future;

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, FetchBudget, Instruction, Speculation, Value};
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
use crate::helpers::{Counting, connect};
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

/// What upstream holds: a number a third of the entities share with the one
/// asked for, one a quarter do, and a text to each. The entities are spread,
/// so those of one number stand among the others'.
fn held() -> Result<Changes> {
    let mut facts = Vec::new();
    for at in 0..ENTITIES {
        let of = format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761));
        let third = [Value::UnsignedInt(1), Value::Float(1.25), Value::Float(1.5)][at % 3].clone();
        let quarter = Value::UnsignedInt((at % 4) as u128);
        facts.push(fact("cell/third", &of, third)?);
        facts.push(fact("cell/quarter", &of, quarter)?);
        facts.push(fact("cell/text", &of, Value::String(format!("{at:0>60}")))?);
    }
    Ok(facts.into_iter().collect())
}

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

async fn assert_reads_a_number_in_few_trips<S, Make, Made>(peers: Make) -> Result<()>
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
        .integrate(held()?)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let mut wrong = Vec::new();
    for (the, declared, rows) in [
        ("cell/third", "decimal:0", ENTITIES),
        ("cell/third", "integer:", ENTITIES.div_ceil(3)),
        ("cell/third", "natural:", ENTITIES.div_ceil(3)),
        ("cell/quarter", "integer:", ENTITIES / 4),
    ] {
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
            branch
                .pull(Download::MinimalRanges)
                .perform(&env)
                .await?
                .context("the replica adopts the head")?;

            env.reset();
            let found: Vec<_> = branch
                .query()
                .select(query(the, declared, cardinality, fields)?)
                .perform(&env)
                .try_collect()
                .await?;
            let took = env.round_trips();
            let trips = if cardinality == "one" { ONE } else { MANY };
            if found.len() != rows || !(1..=trips).contains(&took) {
                wrong.push(format!(
                    "{the} {declared} {cardinality}, {fields} fields, ahead {ahead}: \
                     {} of {rows} rows in {took} of {trips} trips",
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
    assert_reads_a_number_in_few_trips(|| async { Ok(test_session_with_peer().await) }).await
}

/// Native only: the filesystem provider is the native one. In the browser a
/// replica is kept in IndexedDB and OPFS, and the web run of
/// `it_reads_a_number_in_few_trips_on_a_volatile_replica` pins the same
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_number_in_few_trips_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    assert_reads_a_number_in_few_trips(|| filesystem_session_with_peer(root.path())).await
}
