//! A number written for a decimal with places, in a concept of several
//! fields, finds every row over a cold remote in no more round trips than a
//! merge of the fields' scans takes.
//!
//! Native only, as the whole harness is: the requests are counted under
//! tokio's paused clock.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, FetchBudget, Instruction, Speculation, Value};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Term};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{Download, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;
use futures_util::TryStreamExt as _;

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

/// `cell/value` under `decimal:0`, asked for `1`, beside a text.
fn query() -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({
        "with": {
            "value": { "the": "cell/value", "as": "decimal:0", "cardinality": "many" },
            "width": { "the": "cell/width", "as": "text:", "cardinality": "many" }
        }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::Constant(Value::UnsignedInt(1)));
    terms.insert("width".into(), Term::var("width"));
    Ok(ConceptQuery { predicate, terms })
}

/// How many entities the space holds, each a number read as the one asked
/// for.
const ENTITIES: usize = 1000;

/// The most round trips the read may take. Merging the two scans takes 7;
/// looking the text up entity by entity takes 16.
const TRIPS: u64 = 7;

/// The scan of a number read through places is in value order, and a merge
/// joins on the entity: the scan is sorted for it. Unsorted, the merge lost
/// two rows of three (#1320).
#[tokio::test(start_paused = true)]
async fn it_merges_a_scan_of_a_number_read_through_its_places() -> Result<()> {
    let root = std::env::temp_dir().join(unique_name("ranged-number-join"));
    std::fs::create_dir_all(&root)?;
    simulation::configure(None);
    let seed = Seed::new(1320);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let server = profile
        .space(seed.name("server"))
        .create()
        .with_credential(seed.signer("server").await?)
        .perform(&operator)
        .await?;
    let chain = server
        .access()
        .claim(&server)
        .delegate(profile.did())
        .perform(&operator)
        .await?;
    profile
        .access()
        .save(chain.clone())
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::At(root.to_string_lossy().into_owned()), "space");
    let site = FileSystem::open(&location).await?;
    server
        .did()
        .credential()
        .key("self")
        .save(Credential::Signer(server.credential().clone()))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let vault = seed.signer("vault").await?.did();
    contact(&vault)
        .add_address(address.clone())
        .name("origin")
        .perform(&operator)
        .await?;
    let origin = contact("origin")
        .connect()
        .repository(server.did())
        .open()
        .perform(&operator)
        .await?;
    let branch = server.branch("main").open().perform(&operator).await?;
    let upstream = origin.branch("main").open().perform(&operator).await?;
    branch.set_upstream(upstream).perform(&operator).await?;

    let held = [Value::UnsignedInt(1), Value::Float(1.25), Value::Float(1.5)];
    let mut facts = Vec::new();
    for at in 0..ENTITIES {
        // Spread, so the entities of one number stand among the others'.
        let of = format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761));
        facts.push(fact("cell/value", &of, held[at % held.len()].clone())?);
        facts.push(fact(
            "cell/width",
            &of,
            Value::String(format!("{at:0>60}")),
        )?);
    }
    branch
        .transaction()
        .integrate(facts.into_iter().collect::<Changes>())
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.push().perform(&operator).await?.context("push")?;

    // A client with an operator of its own shares no cache with the server.
    let (operator, profile) = seed.session_with_peer().await;
    profile.access().save(chain).perform(&operator).await?;
    Provider::<Speculation>::execute(&operator, ())
        .await
        .set_budget(FetchBudget::ZERO);
    let name = seed.name("client");
    let replica = profile
        .space(name.clone())
        .create()
        .with_credential(seed.signer(&name).await?)
        .perform(&operator)
        .await?;
    contact(&vault)
        .add_address(address)
        .name("origin")
        .perform(&operator)
        .await?;
    let origin = contact("origin")
        .connect()
        .repository(server.did())
        .open()
        .perform(&operator)
        .await?;
    let client = replica.branch("main").open().perform(&operator).await?;
    let upstream = origin.branch("main").open().perform(&operator).await?;
    client.set_upstream(upstream).perform(&operator).await?;
    client
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;

    simulation::lockstep(true);
    let before = simulation::longest_chain();
    let rows: Vec<_> = client
        .query()
        .select(query()?)
        .perform(&operator)
        .try_collect()
        .await?;
    let trips = simulation::longest_chain() - before;
    simulation::lockstep(false);
    std::fs::remove_dir_all(&root)?;

    assert_eq!(
        rows.len(),
        ENTITIES,
        "every number reads as the one asked for"
    );
    assert!(
        (1..=TRIPS).contains(&trips),
        "the read took {trips} round trips, more than the {TRIPS} of a merge"
    );
    Ok(())
}
