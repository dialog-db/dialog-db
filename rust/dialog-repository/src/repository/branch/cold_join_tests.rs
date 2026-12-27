//! A replica that holds none of the tree joins stored relations in the round
//! trips their ranges take: what decides how they are joined is asked beside
//! the ranges fetched ahead, and not before them (#1432).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::future::Future;
#[cfg(not(target_arch = "wasm32"))]
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Value};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::DeductiveRule;
use dialog_query::attribute::Relation;
use dialog_query::optional::OptionalAttributeQuery;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{AttributeQuery, Entity, Premise, Proposition, Term, the};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Order, connect};
use crate::{Download, RepositoryExt as _, SiteAddress};

/// Entities enough that a relation of theirs takes several leaves.
const ENTITIES: u32 = 1_500;

/// What lists every entity.
const LIST: &str = "id:list";

fn held() -> Result<Changes> {
    let mut facts = Vec::new();
    for at in 0..ENTITIES {
        let of: Entity = format!("id:{:08x}", at.wrapping_mul(2_654_435_761)).parse()?;
        for the in ["join/a", "join/b", "join/c"] {
            let is = Value::String(format!("{the} {at:0>40}"));
            let (the, of) = (the.parse()?, of.clone());
            facts.push(Instruction::Assert(Fact { the, of, is }, Cardinality::Many));
        }
        let (the, is) = ("join/listed".parse()?, Value::Entity(of));
        let of = LIST.parse()?;
        facts.push(Instruction::Assert(Fact { the, of, is }, Cardinality::Many));
    }
    Ok(facts.into_iter().collect())
}

/// A rule, so that to ask whether one derives a relation takes reads of the
/// tree.
fn derived() -> Result<DeductiveRule> {
    let of = json!({ "?": { "name": "of" } });
    let is = json!({ "?": { "name": "is" } });
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{ "attribute": { "the": "join/derived", "cardinality": "many" }, "of": of, "is": is }],
        "when": [{
            "assert": { "the": { "symbol:": "join/c" }, "cardinality": "many" },
            "where": { "of": of, "is": is }
        }]
    }))?;
    Ok(rule.compile()?)
}

/// `(?this the ?name)`.
fn stored(the: Relation, name: &str) -> AttributeQuery {
    AttributeQuery::new(
        Term::from(the),
        Term::<Entity>::var("this"),
        Term::var(name),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    )
}

fn required(the: Relation, name: &str) -> Premise {
    Premise::Assert(Proposition::Attribute(Box::new(stored(the, name))))
}

/// One relation read alone, first, and the joins: of two relations, of three,
/// of one with the values of one entity, and of one with an optional other,
/// whose range is not fetched ahead. With each, how many round trips more than
/// the one read alone it may take, with its ranges fetched ahead and without.
fn reads() -> Result<Vec<(&'static str, [usize; 2], PremiseQuery)>> {
    let optional = OptionalAttributeQuery::new(
        Term::from(the!("join/b")),
        Term::<Entity>::var("this"),
        Term::var("b"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    let listed = AttributeQuery::new(
        Term::from(the!("join/listed")),
        Term::from(LIST.parse::<Entity>()?),
        Term::var("this"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    let listed = || Premise::Assert(Proposition::Attribute(Box::new(listed.clone())));
    let (a, b, c) = (
        || required(the!("join/a"), "a"),
        || required(the!("join/b"), "b"),
        || required(the!("join/c"), "c"),
    );
    Ok(vec![
        ("one", [0, 0], PremiseQuery::new(vec![a()], ["this", "a"])?),
        (
            "two",
            [0, 2],
            PremiseQuery::new(vec![a(), b()], ["this", "a", "b"])?,
        ),
        (
            "three",
            [0, 3],
            PremiseQuery::new(vec![a(), b(), c()], ["this", "a", "b", "c"])?,
        ),
        (
            "listed",
            [0, 2],
            PremiseQuery::new(vec![listed(), b()], ["this", "b"])?,
        ),
        (
            "optional",
            [2, 3],
            PremiseQuery::new(vec![a(), optional.into()], ["this", "a", "b"])?,
        ),
        (
            "derived",
            [0, 0],
            PremiseQuery::new(
                vec![a(), required(the!("join/derived"), "d")],
                ["this", "a", "d"],
            )?,
        ),
        (
            "listed derived",
            [0, 0],
            PremiseQuery::new(
                vec![listed(), required(the!("join/derived"), "d")],
                ["this", "d"],
            )?,
        ),
    ])
}

/// Every read, made whole by a fresh replica with its ranges fetched ahead and
/// by another with nothing. A join of relations in order fetches them together,
/// so it takes the trips of one of them alone, and on demand those to find
/// where the others begin. It took one more where it asked whether a rule
/// derives a relation before it fetched any. All read one tree, written by
/// fixed keys: where a tree is cut follows them, and with it the trips.
async fn assert_asks_beside_what_it_fetches<S, Make, Made>(peers: Make) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    let seed = Seed::new(1432);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold-join"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold-join"));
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
        .assert(derived()?)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let mut wrong = Vec::new();
    let mut alone: Option<Vec<usize>> = None;
    for (name, more, query) in reads()? {
        let mut trips = Vec::new();
        for ahead in [true, false] {
            let (session, peer) = peers().await?;
            let grant = repository
                .access()
                .claim(&repository)
                .delegate(peer.did())
                .perform(&operator)
                .await?;
            peer.access().save(grant).perform(&session).await?;
            let replica = peer
                .space(unique_name("replica"))
                .open()
                .perform(&session)
                .await?;
            let origin = connect("origin", address.clone(), repository.did(), &session).await?;
            let branch = replica.branch("main").open().perform(&session).await?;
            let tracked = origin.branch("main").open().perform(&session).await?;
            branch.set_upstream(tracked).perform(&session).await?;
            branch
                .pull(Download::MinimalRanges)
                .perform(&session)
                .await?
                .context("the replica adopts the head")?;
            let counting = Counting::new(session);
            let env = match ahead {
                true => counting,
                false => counting.on_demand(),
            };
            let source = branch.query();
            let read = source.select(query.clone()).perform(&env);
            // Counted by what waits for what: a count that polls until the
            // others of a round are answered never lets a browser answer them.
            let (rows, rounds) = env.rounds(Order::Together, read.try_vec()).await;
            let rows: Vec<PremiseRow> = rows?;
            assert_eq!(rows.len(), ENTITIES as usize, "{name}, ahead {ahead}");
            trips.push(rounds.len());
        }
        let alone = alone.get_or_insert_with(|| trips.clone());
        let bound = [alone[0] + more[0], alone[1] + more[1]];
        if trips[0] == 0 || trips[0] > bound[0] || trips[1] > bound[1] {
            wrong.push(format!(
                "{name}: {trips:?} trips ahead and on demand, where {bound:?} do"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_joins_in_the_trips_its_ranges_take_on_a_volatile_replica() -> Result<()> {
    assert_asks_beside_what_it_fetches(|| async { Ok(test_session_with_peer().await) }).await
}

/// Native only: the filesystem provider is the native one. In the browser a
/// replica is kept in IndexedDB, and the web run of
/// `it_joins_in_the_trips_its_ranges_take_on_a_volatile_replica` pins the
/// same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_joins_in_the_trips_its_ranges_take_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    let made = AtomicUsize::new(0);
    assert_asks_beside_what_it_fetches(|| {
        let at = made.fetch_add(1, Ordering::Relaxed);
        let root = root.path().join(at.to_string());
        async move { filesystem_session_with_peer(&root).await }
    })
    .await
}
