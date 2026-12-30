//! What a negated fact costs a replica that holds none of the tree. A fact
//! of several relations under `unless` leaves out what holds every one of
//! them, and none waits for another: it takes no more round trips than a
//! negation of each relation does.

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Statement as _, Value};
use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::{Negation, Premise, Proposition};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use serde_json::{Map, Value as Json, json};

use super::cold_lookup_tests::Env;
use crate::helpers::{Counting, Order, connect};
use crate::{
    Branch, Download, LayerDeclaration, LayerType, Repository, RepositoryExt as _, SiteAddress,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The entities upstream holds: more than twice what a read of one relation
/// may take beside the look-ups of the fewest asked, so that both ways of
/// asking end first in some of the cases.

/// How many entities are asked for: below 16 a negation looks each up, from
/// there on it reads the relation at once where that is not much larger.
const ASKED: [usize; 7] = [10, 16, 24, 40, 100, 200, 300];
fn cards() -> usize {
    std::env::var("CARDS").unwrap().parse().unwrap()
}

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
        let seed = Seed::new(1516);
        let _entropy: entropy::Seeded = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile
            .space(seed.name("cold-unless"))
            .create()
            .with_credential(seed.signer("space").await?)
            .perform(&operator)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("cold-unless"));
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
    /// environment that counts what a read of it fetches, `ahead` or not.
    pub(super) async fn replica(&self, ahead: bool) -> Result<(Branch, Env)> {
        let (session, peer) = test_session_with_peer().await;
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
        let env = match ahead {
            true => Counting::new(session),
            false => Counting::new(session).on_demand().await,
        };
        branch
            .pull(Download::MinimalRanges)
            .perform(&env)
            .await?
            .context("the replica adopts the head")?;
        Ok((branch, env))
    }
}

/// What `card/a` and `card/c` hold of the entity `at`.
fn held(at: usize) -> (u8, u8) {
    let c = match at {
        at if at.is_multiple_of(500) => 9,
        at if at.is_multiple_of(3) => 3,
        _ => 4,
    };
    (5 + (at % 2) as u8, c)
}

/// Whether `at` is one of the handful that `aside/few` holds of, the first
/// of the entities asked among them.
fn is_few(at: usize) -> bool {
    at.is_multiple_of(cards() / 4)
}

/// Whether `at` is one of `asked` entities, which lie apart and are of both
/// values of `card/a`.
fn is_asked(at: usize, asked: usize) -> bool {
    let step = cards() / asked - 1;
    at.is_multiple_of(step) && at / step < asked
}

/// The premise reading `fields` of one entity: the attribute premise of one
/// relation, a concept of several.
fn read(fields: &[(&str, Json)]) -> Result<Proposition> {
    let this = json!({ "?": { "name": "this" } });
    let read = match fields {
        [(the, is)] => json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": this, "is": is }
        }),
        _ => {
            let mut with = Map::new();
            let mut terms = Map::from_iter([("this".to_string(), this)]);
            for (the, is) in fields {
                with.insert(
                    the.to_string(),
                    json!({ "the": the, "cardinality": "many" }),
                );
                terms.insert(the.to_string(), is.clone());
            }
            json!({ "assert": { "with": with }, "where": terms })
        }
    };
    Ok(serde_json::from_value(read)?)
}

/// An upstream of the cards: one commit, or a commit of the primary and one
/// of each of two durable layers.
async fn upstream(layers: &[Entity]) -> Result<Upstream> {
    let mut written: Vec<Vec<Instruction>> = vec![Vec::new(); layers.len() + 1];
    for at in 0..cards() {
        let (a, c) = held(at);
        let mut facts = vec![("card/a".to_string(), a), ("card/c".to_string(), c)];
        if is_few(at) {
            facts.push(("aside/few".to_string(), 1));
        }
        for asked in ASKED {
            if is_asked(at, asked) {
                facts.push((format!("card/go{asked}"), 1));
            }
        }
        let commit = at % written.len();
        for (the, is) in facts {
            written[commit].push(Instruction::Assert(
                Fact {
                    the: the.parse()?,
                    of: format!("id:{at}").parse()?,
                    is: Value::UnsignedInt(is.into()),
                },
                Cardinality::Many,
            ));
        }
    }
    Upstream::new(
        written.into_iter().map(Changes::from_iter).collect(),
        layers,
    )
    .await
}

/// How many of `asked` entities pass `unless`, and the round trips that
/// takes a new replica of `upstream`, fetching `ahead` or not.
async fn cold(
    upstream: &Upstream,
    layered: bool,
    asked: usize,
    ahead: bool,
    unless: &[Proposition],
) -> Result<(usize, u64, usize)> {
    let (branch, env) = upstream.replica(ahead).await?;
    let go = format!("card/go{asked}");
    let mut premises = vec![Premise::Assert(read(&[(&go, json!(1))])?)];
    premises.extend(unless.iter().cloned().map(Negation).map(Premise::Unless));
    let query = PremiseQuery::new(premises, ["this"])?;
    let (rows, rounds) = if layered {
        let stack = branch.stack().perform(&env).await?;
        let session = stack.query();
        let rows = session.select(query).perform(&env).try_vec();
        env.rounds(Order::Together, rows).await
    } else {
        let session = branch.query();
        let rows = session.select(query).perform(&env).try_vec();
        env.rounds(Order::Together, rows).await
    };
    Ok((rows?.len(), rounds.len() as u64, rounds.iter().sum()))
}

/// What the two relations of the fact are asked for.
#[derive(Clone, Copy, Debug)]
enum Asked {
    /// A value many entities hold, of each.
    Given,
    /// Any value of the second.
    Any,
    /// A value of the second few entities hold.
    Rare,
    /// A relation that holds of a handful, before one that holds of all.
    Few,
}

#[dialog_common::test]
async fn table() -> Result<()> {
    let layers: Vec<Entity> = match std::env::var("LAYERS").unwrap().as_str() {
        "1" => vec![],
        _ => vec!["memory:one".parse()?, "memory:two".parse()?],
    };
    let upstream = upstream(&layers).await?;
    for asked in ASKED {
        if std::env::var("ONLYASKED").is_ok_and(|only| only != asked.to_string()) { continue; }
        for ahead in [false, true] {
            for kind in [Asked::Given, Asked::Any, Asked::Rare, Asked::Few] {
                let any = || json!({ "?": {} });
                let (a, c) = match kind {
                    Asked::Given => (("card/a", json!(5)), ("card/c", json!(3))),
                    Asked::Any => (("card/a", json!(5)), ("card/c", any())),
                    Asked::Rare => (("card/a", json!(5)), ("card/c", json!(9))),
                    Asked::Few => (("aside/few", json!(1)), ("card/c", any())),
                };
                let together = [read(&[a.clone(), c.clone()])?];
                let apart = [read(&[a])?, read(&[c])?];
                for (what, unless) in [("one", &together[..]), ("two", &apart[..])] {
                    if std::env::var("TRACE").is_ok() { eprintln!("TR == {asked} {ahead} {kind:?} {what}"); }
                    let (rows, trips, blocks) =
                        cold(&upstream, !layers.is_empty(), asked, ahead, unless).await?;
                    println!(
                        "ROW {} {} {asked} {ahead} {kind:?} {what} {rows} {trips} {blocks}",
                        cards(),
                        layers.len()
                    );
                }
            }
        }
    }
    Ok(())
}
