//! A read typed by a listing of entities chooses among them as a read of a
//! type does: over a replica that holds none of the tree it fetches what
//! the read without the listing fetches, in as many round trips, on demand
//! and fetching ahead. A rule that writes into a listing reads by its cases,
//! so this is what that costs it.

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, FetchBudget, Instruction, Speculation, Statement as _,
    Value,
};
use dialog_credentials::SignerCredential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::type_system::Type;
use dialog_query::types::Type as ValueType;
use dialog_query::{Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::{FileSystem, storage::VolatileSpace};
use dialog_storage::resource::Resource as _;
use serde_json::json;

use crate::helpers::{Counting, Order, connect};
use crate::{
    Branch, Download, LayerDeclaration, LayerType, Repository, RepositoryExt as _, SiteAddress,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The cards upstream holds, each in one of three states.
const CARDS: usize = 2_000;

/// What a replica is served by: a repository's `main` on a remote, a
/// directory, each replica of it a new one that holds none of the tree.
pub(super) struct Upstream {
    repository: Repository<SignerCredential>,
    operator: Peer<VolatileSpace, Session>,
    address: SiteAddress,
}

impl Upstream {
    /// An upstream of `held`, a commit each. The commits after the first are
    /// of `layers`, one each, where it names any.
    pub(super) async fn new(held: Vec<Changes>, layers: &[Entity]) -> Result<Self> {
        // One seed for every upstream, so that each is a tree of one shape.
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
        let mut held = held.into_iter();
        if !layers.is_empty() {
            let mut declared = upstream.transaction();
            for layer in layers {
                declared = declared.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
            }
            declared.commit().publish().perform(&operator).await?;
            let stack = upstream.stack().perform(&operator).await?;
            let mut written = stack.assert(held.next().context("a commit of the primary")?);
            for (layer, held) in layers.iter().zip(&mut held) {
                written = written.assert(held.at(layer.clone()));
            }
            written.perform(&operator).await?;
        }
        for held in held {
            upstream
                .transaction()
                .integrate(held)
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        upstream.push().perform(&operator).await?.context("push")?;
        Ok(Self {
            repository,
            operator,
            address,
        })
    }

    /// A replica that adopted the head and holds none of its tree, with the
    /// environment that counts what a read of it fetches. `ahead` is whether
    /// it fetches what it is hinted.
    pub(super) async fn replica(
        &self,
        ahead: bool,
    ) -> Result<(Branch, Counting<Peer<VolatileSpace, Session>>)> {
        let (session, peer) = test_session_with_peer().await;
        if !ahead {
            Provider::<Speculation>::execute(&session, ())
                .await
                .set_budget(FetchBudget::ZERO);
        }
        let access = self.repository.access();
        peer.access()
            .save(
                access
                    .claim(&self.repository)
                    .delegate(peer.did())
                    .perform(&self.operator)
                    .await?,
            )
            .perform(&session)
            .await?;
        let replica = peer
            .space(unique_name("replica"))
            .open()
            .perform(&session)
            .await?;
        let served = self.repository.did();
        let origin = connect("origin", self.address.clone(), served, &session).await?;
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
}

/// How many rows a read of every card's state answers, how many blocks it
/// fetches and in how many round trips, over a replica that adopted a head of
/// [`CARDS`] cards and holds none of its tree. `states` is the listing the
/// read is typed by, none for a bare read, and `ahead` whether it fetches
/// what it is hinted.
async fn cold_read(states: Option<&[String]>, ahead: bool) -> Result<(usize, u64, usize)> {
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
    let (branch, env) = Upstream::new(vec![held], &[])
        .await?
        .replica(ahead)
        .await?;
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
    let session = branch.query();
    let query = session.select(ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": {
            "state": { "the": "card/state", "as": "entity:" }
        }}))?,
        terms,
    });
    let (rows, rounds) = env
        .rounds(Order::Together, async {
            query.perform(&env).try_vec().await
        })
        .await;
    Ok((rows?.len(), env.count("Hydrate"), rounds.len()))
}

#[dialog_common::test]
async fn it_fetches_for_a_listing_what_a_bare_read_fetches() -> Result<()> {
    let listed = |states: &[&str]| states.iter().map(|state| state.to_string()).collect();
    let many: Vec<String> = (0..300)
        .map(|at| format!("state{at}:"))
        .chain(listed(&["todo:", "doing:", "done:"]))
        .collect();
    for ahead in [false, true] {
        let (rows, fetched, trips) = cold_read(None, ahead).await?;
        assert_eq!(rows, CARDS);
        assert!(fetched > 1, "the read is cold: {fetched} blocks");
        for (states, expected) in [
            (listed(&["todo:"]), CARDS.div_ceil(3)),
            (listed(&["todo:", "doing:", "done:"]), CARDS),
            (many.clone(), CARDS),
            (listed(&["gone:"]), 0),
        ] {
            assert_eq!(
                cold_read(Some(&states), ahead).await?,
                (expected, fetched, trips),
                "{} cases, ahead {ahead}: rows, blocks fetched, round trips",
                states.len()
            );
        }
    }
    Ok(())
}
