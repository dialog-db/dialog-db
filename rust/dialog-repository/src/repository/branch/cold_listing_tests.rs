//! A read typed by a listing of entities chooses among them as a read of a
//! type does: over a replica that holds none of the tree it fetches what
//! the read without the listing fetches, in as many round trips.

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::type_system::Type;
use dialog_query::types::Type as ValueType;
use dialog_query::{Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use serde_json::json;

use crate::helpers::{Counting, Order, connect};
use crate::{Download, RepositoryExt as _, SiteAddress};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The cards upstream holds, each in one of three states.
const CARDS: usize = 2_000;

/// The most blocks the cold read of every card fetches.
const BLOCKS: usize = 6;

/// The most round trips it takes.
const TRIPS: usize = 4;

/// How many rows a read of every card's state answers, and how many blocks
/// each of its round trips fetches where the fetches are answered in
/// `order`, over a replica that adopted a head of [`CARDS`] cards and holds
/// none of its tree. `states` is the listing the read is typed by, none for
/// a bare read.
///
/// A block that several reads wait for at once is one fetch, and how many
/// wait for it is a matter of timing, so the readers are not counted.
async fn cold_read(states: Option<&[&str]>, order: Order) -> Result<(usize, Vec<usize>)> {
    let (session, peer) = test_session_with_peer().await;
    // One seed for every read, so that each is over a tree of one shape.
    let seed = Seed::new(1311);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold-listing"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold-listing"));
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
    let held = (0..CARDS)
        .map(|at| {
            Ok(Instruction::Assert(
                Fact {
                    the: "card/state".parse()?,
                    of: format!("id:{at}").parse()?,
                    is: Value::Entity(["todo:", "doing:", "done:"][at % 3].parse()?),
                },
                Cardinality::One,
            ))
        })
        .collect::<Result<Changes>>()?;
    upstream
        .transaction()
        .integrate(held)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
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

    let state = match states {
        None => Term::var("state"),
        Some(states) => {
            let states = states
                .iter()
                .map(|state| Ok(state.parse::<Entity>()?))
                .collect::<Result<Vec<_>>>()?;
            let listed = Type::from(ValueType::Entity)
                .with_among(states)
                .context("a listing of entities")?;
            Term::typed_var("state".to_string(), listed)
        }
    };
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("state".into(), state);
    env.reset();
    let query = branch.query();
    let read = query
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": {
                "state": { "the": "card/state", "as": "entity:" }
            }}))?,
            terms,
        })
        .perform(&env)
        .try_vec();
    let (rows, rounds) = env.rounds(order, read).await;
    Ok((rows?.len(), rounds))
}

#[dialog_common::test]
async fn it_fetches_for_a_listing_what_a_bare_read_fetches() -> Result<()> {
    for order in Order::ALL {
        let (rows, rounds) = cold_read(None, order).await?;
        assert_eq!(rows, CARDS);
        assert!(rounds.len() > 1, "the read is cold: {rounds:?}");
        assert!(
            rounds.len() <= TRIPS && rounds.iter().sum::<usize>() <= BLOCKS,
            "answered {order:?}: {rounds:?}, at most {BLOCKS} blocks in {TRIPS} round trips"
        );
        for (states, expected) in [
            (&["todo:"][..], CARDS.div_ceil(3)),
            (&["todo:", "doing:", "done:"][..], CARDS),
            (&["gone:"][..], 0),
        ] {
            assert_eq!(
                cold_read(Some(states), order).await?,
                (expected, rounds.clone()),
                "{states:?}, answered {order:?}: rows, blocks fetched by round trip"
            );
        }
    }
    Ok(())
}
