//! A replica fetches on demand, and a branch may hold thousands of rules
//! no operation here reaches. None of them is fetched, loaded or decoded
//! by an operation that does not use it, whether the operation asks for it
//! or a hint to fetch ahead does.
//!
//! Every held rule's body carries a marker of its own, and the replica's
//! env keeps the blocks it fetched, so a failure names the operation and
//! the rules whose bodies it brought.

use std::collections::BTreeSet;
use std::future::Future;
use std::iter::once;
use std::mem::take;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use anyhow::{Context as _, Result};
use dialog_capability::{Provider, Subject};
use dialog_common::helpers::entropy;
use dialog_common::{Blake3Hash, Holds as _};
use dialog_corpus::{
    AttributeKey, Cardinality, Changes, Datum, Entity, EntityKey, Extent, Fact, FetchBudget,
    Instruction, Key, Selector, Speculation, State, Statement as _, Update as _, Value, ValueKey,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, open_peer, test_owned, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptQuery, DeductiveRule, InductiveRule, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_search_tree::Manifest;
use dialog_storage::provider::FileSystem;
#[cfg(not(target_arch = "wasm32"))]
use dialog_storage::provider::storage::NativeSpace;
#[cfg(target_arch = "wasm32")]
use dialog_storage::provider::storage::WebSpace;
use dialog_storage::provider::storage::{Storage, VolatileSpace};
use dialog_storage::resource::Resource as _;
use futures_util::{TryStreamExt as _, stream};
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Failing, arrive, connect, reachable_blocks};
use crate::placement::{
    branch_revision_attr, branch_tree_attr, revision_entity, session_layer, tree_value,
};
use crate::repository::branch::session::FORETOLD;
use crate::repository::branch::transaction::ahead::ALONE;
use crate::rules::{derives_attr, reads_attr, source_attr};
use crate::{
    Branch, Download, Entry, LayerDeclaration, LayerType, RepositoryExt as _, Routes, RuleError,
    SiteAddress,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The rules held that nothing here reaches: half of them deductive, half
/// inductive.
const HELD: usize = 200;

/// The rules of the chain `link-1/name` to `link-3/name`, each a copy of
/// the one before and the first of `stuff/name`.
const CHAIN: usize = 3;

/// The seed every identity here is derived from, so the tree, and which
/// leaf holds what, is the same in every run.
const SEED: u64 = 1305;

/// How large the bodies of the held rules are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Bodies {
    /// Past the format's inline limit, so each body is a block of its own
    /// and fetching one is fetching that rule and nothing else.
    Spilled,
    /// Under it, so bodies lie beside each other in the tree's nodes, and
    /// a node fetched for one of its entries brings its neighbours.
    Inline,
    /// As short as a rule can be, so that many of them can be held.
    Short,
}

impl Bodies {
    /// The marker the body of the held rule `index` carries, padded to the
    /// size wanted.
    fn marker(self, index: usize) -> String {
        let length = match self {
            Bodies::Spilled => 5000,
            Bodies::Inline => 1000,
            Bodies::Short => 0,
        };
        format!("{:.<length$}", marked(index))
    }
}

/// How the marker of the held rule `index` begins.
fn marked(index: usize) -> String {
    format!("held-rule-{index:04}")
}

fn variable(name: &str) -> serde_json::Value {
    json!({ "?": { "name": name } })
}

fn concept(the: &str) -> serde_json::Value {
    json!({ "with": { "name": { "the": the, "as": "text:" } } })
}

/// A read of `from`, bound to the rule's `this` and `name`.
fn reading(from: &str) -> serde_json::Value {
    json!({
        "assert": concept(from),
        "where": { "this": variable("this"), "name": variable("name") }
    })
}

fn deduce(to: &str, when: serde_json::Value) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor =
        serde_json::from_value(json!({ "deduce": concept(to), "when": when }))?;
    Ok(descriptor.compile()?)
}

fn induce(to: &str, when: serde_json::Value) -> Result<InductiveRule> {
    Ok(serde_json::from_value(
        json!({ "assert!": concept(to), "when": when }),
    )?)
}

/// `to` is `from`.
fn copy(from: &str, to: &str) -> Result<DeductiveRule> {
    deduce(to, json!([reading(from)]))
}

fn link(index: usize) -> String {
    match index {
        0 => "stuff/name".into(),
        index => format!("link-{index}/name"),
    }
}

/// A rule held that nothing here reaches.
struct Held {
    entity: Entity,
    body: Vec<u8>,
    marker: String,
}

/// The body premises of the held rule `index`: `source-<index>/name`, of an
/// entity whose note is the rule's marker.
fn premises(index: usize, bodies: Bodies) -> serde_json::Value {
    json!([
        reading(&format!("source-{index}/name")),
        {
            "assert": concept(&format!("source-{index}/note")),
            "where": { "this": variable("this"), "name": bodies.marker(index) }
        }
    ])
}

fn text(the: &str, of: &str, is: &str) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: the.parse()?,
            of: of.parse()?,
            is: Value::String(is.into()),
        },
        Cardinality::One,
    ))
}

fn query(the: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(concept(the))?,
        terms,
    })
}

/// An origin that pushed facts, the rules the operations use and
/// [`HELD`] rules they do not to a directory a remote serves.
struct Origin {
    operator: Peer<VolatileSpace, Session>,
    repository: crate::Repository<dialog_credentials::SignerCredential>,
    branch: Branch,
    address: SiteAddress,
    held: Vec<Held>,
    _entropy: entropy::Seeded,
}

type Replica<S> = Counting<Peer<S, Session>>;

impl Origin {
    /// A branch with an upstream, and nothing in it yet.
    async fn create() -> Result<Self> {
        let seed = Seed::new(SEED);
        let entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile
            .space(seed.name("unused-rules"))
            .create()
            .with_credential(seed.signer("space").await?)
            .perform(&operator)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("unused-rules"));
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
        let branch = repository.branch("main").open().perform(&operator).await?;
        let upstream = remote.branch("main").open().perform(&operator).await?;
        branch.set_upstream(upstream).perform(&operator).await?;
        Ok(Self {
            operator,
            repository,
            branch,
            address,
            held: Vec::new(),
            _entropy: entropy,
        })
    }

    async fn publish(bodies: Bodies) -> Result<Self> {
        Self::holding(HELD, bodies).await
    }

    /// The same, of a branch that holds `unused` rules nothing here
    /// reaches.
    async fn holding(unused: usize, bodies: Bodies) -> Result<Self> {
        let mut origin = Self::create().await?;
        let (operator, branch) = (&origin.operator, &origin.branch);

        let mut changes = Vec::new();
        for index in 0..40 {
            for the in ["plain/name", "stuff/name", "signal/name"] {
                changes.push(text(the, &format!("id:{index}"), &format!("{index}"))?);
            }
        }
        let mut transaction = branch
            .transaction()
            .integrate(changes.into_iter().collect::<Changes>());
        for index in 1..=CHAIN {
            transaction = transaction.assert(copy(&link(index - 1), &link(index))?);
        }
        transaction
            .assert(induce("heard/name", json!([reading("signal/name")]))?)
            .commit()
            .publish()
            .perform(operator)
            .await?;

        let mut held = Vec::new();
        let mut transaction = branch.transaction();
        for index in 0..unused {
            let when = premises(index, bodies);
            let to = format!("unrelated-{index}/name");
            let (entity, body);
            if index % 2 == 0 {
                let rule = deduce(&to, when)?;
                (entity, body) = (rule.this(), rule.encode());
                transaction = transaction.assert(rule);
            } else {
                let rule = induce(&to, when)?;
                (entity, body) = (rule.this(), rule.encode());
                transaction = transaction.assert(rule);
            }
            held.push(Held {
                entity,
                body,
                marker: marked(index),
            });
        }
        transaction.commit().publish().perform(operator).await?;
        branch
            .push()
            .perform(operator)
            .await?
            .context("the push ships the branch")?;
        origin.held = held;
        Ok(origin)
    }

    /// Commit `changes` and ship them, as another member of the space does
    /// after the replica adopted the head.
    async fn moves_on(&self, transaction: crate::Transaction<&Branch>) -> Result<()> {
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        self.branch
            .push()
            .perform(&self.operator)
            .await?
            .context("the push ships the commit")?;
        Ok(())
    }

    /// A replica on `session`, which adopted the head by reference and
    /// holds none of the tree, fetching ahead or on demand only.
    async fn replica<S: PeerSpace>(
        &self,
        peers: (Peer<S, Session>, Peer<S>),
        ahead: bool,
    ) -> Result<(
        Replica<S>,
        crate::Repository<dialog_credentials::Credential>,
        Branch,
    )> {
        let (env, repository, branch) = self.connected(peers, ahead).await?;
        branch
            .pull(Download::MinimalRanges)
            .perform(&env)
            .await?
            .context("the replica adopts the head")?;
        Ok((env, repository, branch))
    }

    /// A replica on `session` that has not pulled yet: its first pull is
    /// the one that adopts the head.
    async fn connected<S: PeerSpace>(
        &self,
        peers: (Peer<S, Session>, Peer<S>),
        ahead: bool,
    ) -> Result<(
        Replica<S>,
        crate::Repository<dialog_credentials::Credential>,
        Branch,
    )> {
        let name = unique_name("replica");
        self.connected_as(&name, peers, ahead).await
    }

    /// The same, of a replica kept under `name`.
    async fn connected_as<S: PeerSpace>(
        &self,
        name: &str,
        (session, peer): (Peer<S, Session>, Peer<S>),
        ahead: bool,
    ) -> Result<(
        Replica<S>,
        crate::Repository<dialog_credentials::Credential>,
        Branch,
    )> {
        peer.access()
            .save(
                self.repository
                    .access()
                    .claim(&self.repository)
                    .delegate(peer.did())
                    .perform(&self.operator)
                    .await?,
            )
            .perform(&session)
            .await?;
        let repository = peer
            .space(name.to_string())
            .open()
            .perform(&session)
            .await?;
        let origin = connect(
            "origin",
            self.address.clone(),
            self.repository.did(),
            &session,
        )
        .await?;
        let branch = repository.branch("main").open().perform(&session).await?;
        let upstream = origin.branch("main").open().perform(&session).await?;
        branch.set_upstream(upstream).perform(&session).await?;
        if !ahead {
            Provider::<Speculation>::execute(&session, ())
                .await
                .set_budget(FetchBudget::ZERO);
        }
        Ok((Counting::new(session), repository, branch))
    }
}

/// What a replica does once, cold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Operation {
    ReadStored,
    ReadDerived,
    PollStored,
    PollDerived,
    CommitFact,
    CommitFactRulesRead,
    CommitFactWakingARule,
    CommitRuleReadingStored,
    CommitRuleReadingDerived,
    CommitRuleOnAChain,
    Open,
    PullAFact,
    PullARule,
    Merge,
}

impl Operation {
    /// Every operation, those that move the origin on last.
    const ALL: [Self; 14] = [
        Self::ReadStored,
        Self::ReadDerived,
        Self::PollStored,
        Self::PollDerived,
        Self::CommitFact,
        Self::CommitFactRulesRead,
        Self::CommitFactWakingARule,
        Self::CommitRuleReadingStored,
        Self::CommitRuleReadingDerived,
        Self::CommitRuleOnAChain,
        Self::Open,
        Self::PullAFact,
        Self::PullARule,
        Self::Merge,
    ];

    /// What the replica does before the operation, and is not its cost:
    /// for a merge, a commit of its own.
    async fn prepare<S: PeerSpace>(self, env: &Replica<S>, branch: &Branch) -> Result<()> {
        if self == Self::Merge {
            branch
                .transaction()
                .integrate(changes(text("plain/name", "id:ours", "ours")?))
                .commit()
                .publish()
                .perform(env)
                .await?;
        }
        Ok(())
    }

    /// What another member commits before the operation, which pulls it.
    async fn moves(self, origin: &Origin) -> Result<()> {
        let theirs = origin.branch.transaction();
        match self {
            Self::PullAFact => {
                let fact = text("plain/name", "id:pulled", "pulled")?;
                origin.moves_on(theirs.integrate(changes(fact))).await
            }
            Self::PullARule => {
                origin
                    .moves_on(theirs.assert(copy("stuff/name", "arrived/name")?))
                    .await
            }
            Self::Merge => {
                let fact = text("plain/name", "id:theirs", "theirs")?;
                origin.moves_on(theirs.integrate(changes(fact))).await
            }
            _ => Ok(()),
        }
    }

    async fn perform<S: PeerSpace>(
        self,
        env: &Replica<S>,
        repository: &crate::Repository<dialog_credentials::Credential>,
        branch: &Branch,
    ) -> Result<()> {
        match self {
            Self::ReadStored => read(env, branch, "plain/name").await,
            Self::ReadDerived => read(env, branch, &link(CHAIN)).await,
            Self::PollStored => poll(env, branch, "plain/name").await,
            Self::PollDerived => poll(env, branch, &link(CHAIN)).await,
            Self::CommitFact => write(env, branch, "plain/name").await,
            Self::CommitFactRulesRead => write(env, branch, "stuff/name").await,
            Self::CommitFactWakingARule => write(env, branch, "signal/name").await,
            Self::CommitRuleReadingStored => install(env, branch, "plain/name").await,
            Self::CommitRuleReadingDerived => install(env, branch, &link(1)).await,
            Self::CommitRuleOnAChain => install(env, branch, &link(CHAIN)).await,
            Self::Open => {
                let opened = repository.branch("main").open().perform(env).await?;
                opened.revision().context("the branch has a head")?;
                Ok(())
            }
            Self::PullAFact | Self::PullARule | Self::Merge => {
                branch
                    .pull(Download::MinimalRanges)
                    .perform(env)
                    .await?
                    .context("the pull brings something")?;
                Ok(())
            }
        }
    }
}

fn changes(instruction: Instruction) -> Changes {
    [instruction].into_iter().collect()
}

async fn read<S: PeerSpace>(env: &Replica<S>, branch: &Branch, the: &str) -> Result<()> {
    let rows = branch.select(query(the)?).perform(env).try_vec().await?;
    assert!(rows.len() >= 40, "fixture: {the} answers a row an entity");
    Ok(())
}

async fn poll<S: PeerSpace>(env: &Replica<S>, branch: &Branch, the: &str) -> Result<()> {
    let mut standing = branch.subscribe(query(the)?);
    let delta = standing
        .poll(env)
        .await?
        .context("the first poll answers")?;
    assert!(delta.asserted.len() >= 40, "fixture: {the} answers");
    Ok(())
}

async fn write<S: PeerSpace>(env: &Replica<S>, branch: &Branch, the: &str) -> Result<()> {
    branch
        .transaction()
        .integrate(changes(text(the, "id:new", "new")?))
        .commit()
        .publish()
        .perform(env)
        .await?;
    Ok(())
}

async fn install<S: PeerSpace>(env: &Replica<S>, branch: &Branch, from: &str) -> Result<()> {
    // This crate's tests judge a rule by every rule held as well, which no
    // commit outside of them does.
    branch
        .rule_cache()
        .uncompared
        .store(true, Ordering::Relaxed);
    branch
        .transaction()
        .assert(copy(from, "fresh/name")?)
        .commit()
        .publish()
        .perform(env)
        .await?;
    Ok(())
}

/// Whether `bytes` holds `marker`.
fn holds(bytes: &[u8], marker: &str) -> bool {
    let marker = marker.as_bytes();
    bytes.windows(marker.len()).any(|window| window == marker)
}

impl Origin {
    /// The held rules among `self.held` whose bodies `block` carries.
    fn bodies_in(&self, block: &[u8]) -> Vec<&str> {
        if !holds(block, "held-rule-") {
            return Vec::new();
        }
        self.held
            .iter()
            .filter(|held| holds(block, &held.marker))
            .map(|held| held.marker.as_str())
            .collect()
    }
}

/// How the rules `markers` name read in a failure: all of a few, the
/// first of many.
fn named(markers: &BTreeSet<&str>) -> String {
    let first: Vec<&str> = markers.iter().take(3).copied().collect();
    match markers.len() {
        count if count > first.len() => format!("{count} rules, {} among them", first.join(", ")),
        _ => first.join(", "),
    }
}

/// What one operation on one cold replica brought of the held rules.
struct Brought<'a> {
    /// Those whose bodies a fetched block carries.
    fetched: BTreeSet<&'a str>,
    /// Those whose bodies were decoded.
    decoded: BTreeSet<&'a str>,
    /// The rule attributes it left a hint to fetch the whole of, for the
    /// next read to act on: a hint naming neither the rule nor the value
    /// names every rule.
    hinted: Vec<String>,
}

async fn brought<'a, S: PeerSpace>(
    origin: &'a Origin,
    env: &Replica<S>,
    branch: &Branch,
) -> Brought<'a> {
    let cache = branch.rule_cache();
    let queue = Provider::<Speculation>::execute(env, ()).await;
    let mut hinted = Vec::new();
    while let Some(request) = queue.next(true, true) {
        let hint = request.selector;
        if let Some(attribute) = hint.attribute()
            && attribute.to_string().starts_with("dialog.rule/")
            && hint.entity().is_none()
            && hint.value().is_none()
        {
            hinted.push(attribute.to_string());
        }
    }
    Brought {
        fetched: env
            .fetched()
            .iter()
            .flat_map(|block| origin.bodies_in(block))
            .collect(),
        decoded: origin
            .held
            .iter()
            .filter(|held| cache.decoded(&held.entity, &held.body))
            .map(|held| held.marker.as_str())
            .collect(),
        hinted,
    }
}

/// Perform every operation, each on two cold replicas `peers` makes, one
/// fetching on demand only and one fetching ahead, and assert that neither
/// brought or decoded a rule the operation does not use. Every breach is
/// reported, not the first alone, and says which of the two it is.
///
/// A body in a block of its own ([`Bodies::Spilled`]) is not fetched at
/// all. One that shares a node with others ([`Bodies::Inline`]) comes with
/// what the operation asked for in that node, which nothing can fetch
/// without it: there the bodies fetching ahead brings are the ones
/// fetching on demand brings.
async fn assert_unused_rules_stay<S, Make, Made>(bodies: Bodies, peers: Make) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    let origin = Origin::publish(bodies).await?;
    let mut breaches: Vec<String> = Vec::new();
    for operation in Operation::ALL {
        let mut replicas = Vec::new();
        for ahead in [false, true] {
            let replica = origin.replica(peers().await?, ahead).await?;
            operation.prepare(&replica.0, &replica.2).await?;
            replicas.push((ahead, replica));
        }
        operation.moves(&origin).await?;

        let mut on_demand = BTreeSet::new();
        for (ahead, (env, repository, branch)) in &replicas {
            let how = match ahead {
                false => "on demand only",
                true => "fetching ahead",
            };
            env.reset();
            operation
                .perform(env, repository, branch)
                .await
                .with_context(|| format!("{operation:?}, {how}"))?;
            let Brought {
                mut fetched,
                decoded,
                hinted,
            } = brought(&origin, env, branch).await;
            if bodies == Bodies::Inline {
                match ahead {
                    false => on_demand = take(&mut fetched),
                    true => fetched.retain(|marker| !on_demand.contains(marker)),
                }
            }
            if !fetched.is_empty() {
                breaches.push(format!("{operation:?}, {how}: fetched {}", named(&fetched)));
            }
            if !decoded.is_empty() {
                breaches.push(format!("{operation:?}, {how}: decoded {}", named(&decoded)));
            }
            for attribute in hinted {
                breaches.push(format!(
                    "{operation:?}, {how}: left a hint for the whole of {attribute}"
                ));
            }
        }
    }
    assert!(
        breaches.is_empty(),
        "of {HELD} rules held that nothing here uses:\n{}",
        breaches.join("\n")
    );
    Ok(())
}

/// Bodies in blocks of their own: none is fetched, by anything.
#[dialog_common::test]
async fn it_fetches_no_unused_rule_body_to_a_volatile_replica() -> Result<()> {
    assert_unused_rules_stay(Bodies::Spilled, || async {
        Ok(test_session_with_peer().await)
    })
    .await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a replica is kept in IndexedDB and OPFS, and the web run of
/// `it_fetches_no_unused_rule_body_to_a_volatile_replica` pins the same
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fetches_no_unused_rule_body_to_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    assert_unused_rules_stay(Bodies::Spilled, || {
        filesystem_session_with_peer(root.path())
    })
    .await
}

/// Bodies that share the tree's nodes: fetching ahead brings none that
/// fetching on demand does not. The two replicas are one seed's, so what
/// they write of themselves lies in the same nodes.
#[dialog_common::test]
async fn it_fetches_no_unused_rule_ahead_that_demand_does_not() -> Result<()> {
    assert_unused_rules_stay(Bodies::Inline, || async {
        Ok(Seed::new(SEED + 1).session_with_peer().await)
    })
    .await
}

/// The durable layers of the stack below, each with rules of its own.
const LAYERS: [&str; 3] = ["memory:one", "memory:two", "memory:three"];

/// The rules each layer holds that nothing reads: enough that a layer's
/// tree is more than its root.
const A_LAYER: usize = 300;

impl Origin {
    /// An origin whose branch has each of `layers` as a durable layer,
    /// holding [`A_LAYER`] rules nothing reads. The primary holds the
    /// facts, and the first layer the chain of rules over them.
    async fn layered(layers: &[&str]) -> Result<Self> {
        let origin = Self::create().await?;
        let (operator, branch) = (&origin.operator, &origin.branch);
        let mut transaction = branch.transaction();
        for layer in layers {
            transaction =
                transaction.assert(LayerDeclaration::new(layer.parse()?, LayerType::Branch));
        }
        transaction.commit().publish().perform(operator).await?;

        let mut facts = Vec::new();
        for index in 0..40 {
            for the in ["plain/name", "stuff/name"] {
                facts.push(text(the, &format!("id:{index}"), &format!("{index}"))?);
            }
        }
        let mut written: Changes = facts.into_iter().collect();
        for (at, layer) in layers.iter().enumerate() {
            let layer: Entity = layer.parse()?;
            for index in 0..A_LAYER {
                let name = format!("{at}-{index}/name");
                copy(&format!("source-{name}"), &format!("unrelated-{name}"))?
                    .at(layer.clone())
                    .assert(&mut written);
            }
            if at == 0 {
                for index in 1..=CHAIN {
                    copy(&link(index - 1), &link(index))?
                        .at(layer.clone())
                        .assert(&mut written);
                }
            }
        }
        let stack = branch.stack().perform(operator).await?;
        stack
            .transaction()
            .integrate(written)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        branch
            .push()
            .perform(operator)
            .await?
            .context("the push ships the branch and its layers")?;
        Ok(origin)
    }
}

/// A cold read of a stack looks rules up in its durable layers together,
/// and reads the first facts of each together: over three layers it takes
/// the round trips it takes over one.
///
/// On demand it takes two for a stored relation, and two for each rule on
/// the way to one. Fetching ahead it asks for the facts beside the rules,
/// and not once it knows that none derives them, and for a chain of rules
/// by what each is filed as reading.
#[dialog_common::test]
async fn it_reads_every_layer_at_once() -> Result<()> {
    let one = Origin::layered(&LAYERS[..1]).await?;
    let three = Origin::layered(&LAYERS).await?;
    for (the, on_demand, foretold) in [
        ("plain/name".to_string(), 2, 1),
        (link(1), 4, 3),
        (link(CHAIN), 6, 3),
    ] {
        for (ahead, expected) in [(false, on_demand), (true, foretold)] {
            let mut rounds = Vec::new();
            for origin in [&one, &three] {
                let peers = test_session_with_peer().await;
                let (env, _, branch) = origin.replica(peers, ahead).await?;
                let env = env.in_rounds();
                let stack = branch.stack().perform(&env).await?;
                env.reset();
                let rows = stack
                    .query()
                    .select(query(&the)?)
                    .perform(&env)
                    .try_vec()
                    .await?;
                assert_eq!(rows.len(), 40, "fixture: {the} answers a row an entity");
                rounds.push(env.round_trips());
            }
            assert_eq!(
                rounds,
                [expected, expected],
                "the rounds of a cold read of {the} over one layer and over three, \
                 fetching ahead: {ahead}"
            );
        }
    }
    Ok(())
}

/// Where the rules of two layers do not read, the read fails with the
/// first layer's error, though the second layer's arrives before it: the
/// error is the one a read of the layers in turn meets.
#[dialog_common::test]
async fn it_fails_with_the_first_layers_error_whichever_arrives_first() -> Result<()> {
    let origin = Origin::layered(&LAYERS).await?;
    let env = Failing::new(origin.operator.clone());
    let answer = async || -> Result<String> {
        // A handle of its own for each read, so nothing one read found is
        // answered to the next, opened where every block reads.
        let whole = &origin.operator;
        let branch = origin
            .repository
            .branch("main")
            .open()
            .perform(whole)
            .await?;
        let stack = branch.stack().perform(whole).await?;
        let read = stack
            .query()
            .select(query(&link(1))?)
            .perform(&env)
            .try_vec()
            .await;
        Ok(match read {
            Ok(rows) => format!("{} rows", rows.len()),
            Err(error) => error.to_string(),
        })
    };
    assert_eq!(answer().await?, "40 rows", "fixture: the read answers");

    // The block of each layer under which the read fails as `how` says.
    let asked = env.asked();
    let stack = origin.branch.stack().perform(&origin.operator).await?;
    let block = async |layer: &str, how: &str| -> Result<(Blake3Hash, String)> {
        let tree = stack
            .pointed(&layer.parse()?)
            .context("the layer has a tree")?
            .tree;
        let root = Blake3Hash::from(*tree.hash());
        let held =
            reachable_blocks(&origin.operator, origin.branch.of(), once(root.clone())).await?;
        for block in held {
            if block == root || !asked.contains(&block) {
                continue;
            }
            env.fail(block.clone());
            let failure = answer().await?;
            env.heal();
            if failure.contains(how) {
                return Ok((block, failure));
            }
        }
        anyhow::bail!("no block of {layer} fails with {how}")
    };
    // The first layer fails when the body of the rule it found is read,
    // the second before that, when it looks for a rule.
    let (body, late) = block(LAYERS[0], "rule source lookup").await?;
    let (index, early) = block(LAYERS[1], "rule index lookup").await?;
    assert_ne!(late, early, "fixture: the two are told apart");

    // On a cold replica the first layer's rule takes a fetch to find, and
    // the second layer's failure takes none.
    let (cold, _, branch) = origin
        .replica(test_session_with_peer().await, false)
        .await?;
    let stack = branch.stack().perform(&cold).await?;
    let cold = Failing::new(cold.in_rounds());
    cold.fail(body);
    cold.fail(index);
    let read = stack
        .query()
        .select(query(&link(1))?)
        .perform(&cold)
        .try_vec()
        .await;
    assert_eq!(read.map(|rows| rows.len()).unwrap_err().to_string(), late);
    Ok(())
}

/// Bodies that are no rule, one a layer, each under the index of
/// `plain/name`: what a peer can write that no commit here takes. The first
/// layer holds [`A_LAYER`] rules beside its own, so on a cold replica it
/// answers after the second, and its body's name sorts after the second's.
async fn with_a_broken_rule_a_layer(broken: &[(&str, Entity)]) -> Result<Origin> {
    let origin = Origin::create().await?;
    let (operator, branch) = (&origin.operator, &origin.branch);
    let mut transaction = branch.transaction();
    for (layer, _) in broken {
        transaction = transaction.assert(LayerDeclaration::new(layer.parse()?, LayerType::Branch));
    }
    transaction
        .integrate([text("plain/name", "id:0", "0")?].into_iter().collect())
        .commit()
        .publish()
        .perform(operator)
        .await?;

    let mut pointers = Changes::new();
    for (at, (layer, rule)) in broken.iter().enumerate() {
        let donor = origin
            .repository
            .branch(format!("donor-{at}"))
            .open()
            .perform(operator)
            .await?;
        let mut written = Changes::new();
        if at == 0 {
            for index in 0..A_LAYER {
                let name = format!("{at}-{index}/name");
                copy(&format!("source-{name}"), &format!("unrelated-{name}"))?.assert(&mut written);
            }
        }
        written.associate(
            source_attr(),
            rule.clone(),
            Value::Bytes(vec![1, 2, 3]),
            Cardinality::One,
        );
        written.associate(
            derives_attr(),
            rule.clone(),
            Value::Entity("on:plain/name".parse()?),
            Cardinality::Many,
        );
        arrive(&donor, operator, written).await?;
        donor.refresh(operator).await?;
        let minted = donor.revision().context("the donor has a revision")?;
        pointers.associate(
            branch_revision_attr(),
            layer.parse()?,
            revision_entity(&minted),
            Cardinality::One,
        );
        pointers.associate(
            branch_tree_attr(),
            layer.parse()?,
            tree_value(&minted.tree),
            Cardinality::One,
        );
    }
    arrive(branch, operator, pointers).await?;
    branch.refresh(operator).await?;
    branch
        .push()
        .perform(operator)
        .await?
        .context("the push ships the branch and its layers")?;
    Ok(origin)
}

/// The rules a read leaves out are reported in the order of the layers that
/// hold them, whichever layer answers first.
#[dialog_common::test]
async fn it_reports_the_rules_left_out_in_the_order_of_their_layers() -> Result<()> {
    let broken = [
        (LAYERS[0], "rule:z".parse::<Entity>()?),
        (LAYERS[1], "rule:a".parse::<Entity>()?),
    ];
    let origin = with_a_broken_rule_a_layer(&broken).await?;
    for ahead in [false, true] {
        let (env, _, branch) = origin
            .replica(test_session_with_peer().await, ahead)
            .await?;
        let env = env.in_rounds();
        let stack = branch.stack().perform(&env).await?;
        let layer = stack.query();
        let answer = layer.select(query("plain/name")?).perform(&env);
        let report = answer.report();
        assert_eq!(answer.try_vec().await?.len(), 1, "the stored fact answers");
        let left_out: Vec<Entity> = report
            .entries()
            .into_iter()
            .filter_map(|entry| match entry {
                Entry::RuleSkipped {
                    rule,
                    reason: RuleError::Undecodable { .. },
                    ..
                } => Some(rule),
                _ => None,
            })
            .collect();
        assert_eq!(
            left_out,
            broken.each_ref().map(|(_, rule)| rule.clone()),
            "fetching ahead: {ahead}"
        );
    }
    Ok(())
}

/// Rules nothing here reaches, few enough that the bodies of all the rules
/// lie in one block, and enough that the tree is more than its root.
const FEW: usize = 20;

/// More rules than the bodies of can lie in a guess.
const MANY: usize = 1000;

/// How many round trips and blocks a cold read of `the` takes on a branch
/// with no layer, which holds `held` rules it does not use, on a fresh
/// replica fetching ahead or not.
async fn cost(origin: &Origin, the: &str, ahead: bool) -> Result<(u64, usize)> {
    let (env, _, branch) = origin
        .replica(test_session_with_peer().await, ahead)
        .await?;
    let env = env.in_rounds();
    env.reset();
    read(&env, &branch, the).await?;
    Ok((env.round_trips(), env.fetched().len()))
}

/// A cold read on a branch with no layer asks at once for what it is known
/// to need: the facts beside the rules, and the bodies of all the rules
/// beside the lookup that tells which are wanted, where they lie in
/// [`Extent::TOGETHER`] blocks or fewer.
/// Beside that it follows its rules by the relations each is filed as
/// reading, which many rules share a block of, and has the bodies of a
/// chain asked for before the first of them is read.
///
/// The bodies are a guess, and a read that no rule derives does not use
/// them. What the rules are filed as reading is a block or two more, for the
/// rules the read reaches and not for those held.
#[dialog_common::test]
async fn it_reads_ahead_what_a_read_is_known_to_need() -> Result<()> {
    let relations = ["plain/name".to_string(), link(1), link(CHAIN)];
    // For each relation, the round trips and the blocks on demand, and then
    // fetching ahead.
    for (unused, bodies, expected) in [
        (0, Bodies::Inline, [[(2, 2), (2, 2)]; 3]),
        (
            FEW,
            Bodies::Inline,
            [[(2, 2), (2, 3)], [(3, 3), (2, 3)], [(3, 3), (2, 3)]],
        ),
        (
            HELD,
            Bodies::Inline,
            [[(3, 3), (2, 3)], [(5, 5), (4, 6)], [(6, 6), (4, 8)]],
        ),
        (
            HELD,
            Bodies::Spilled,
            [[(3, 3), (2, 3)], [(5, 5), (3, 5)], [(6, 6), (3, 6)]],
        ),
        (
            MANY,
            Bodies::Inline,
            [[(3, 3), (2, 3)], [(6, 6), (4, 7)], [(8, 8), (4, 10)]],
        ),
    ] {
        let origin = Origin::holding(unused, bodies).await?;
        let mut costs = Vec::new();
        for the in &relations {
            let on_demand = cost(&origin, the, false).await?;
            costs.push([on_demand, cost(&origin, the, true).await?]);
        }
        assert_eq!(
            costs, expected,
            "cold reads of {relations:?} beside {unused} unused rules, {bodies:?}"
        );
    }
    Ok(())
}

/// The round trips and the blocks a commit into `the` takes on a fresh
/// replica fetching ahead, after a read of `first` if there is one.
async fn commit_cost(origin: &Origin, first: Option<&str>, the: &str) -> Result<(u64, usize)> {
    let (env, _, branch) = origin.replica(test_session_with_peer().await, true).await?;
    let env = env.in_rounds();
    if let Some(first) = first {
        read(&env, &branch, first).await?;
    }
    env.reset();
    write(&env, &branch, the).await?;
    Ok((env.round_trips(), env.fetched().len()))
}

/// A commit asks at once for what it is known to need: whether a rule
/// derives what it writes and which rules read it, the cell it writes, the
/// record of the revision it builds on and what that one holds of its
/// origin. So a first commit takes a round trip for the root, where no read
/// brought it, and one for each level of the tree under it, and then one
/// for each level of the rules that read what it writes.
#[dialog_common::test]
async fn it_commits_in_the_round_trips_its_rules_take() -> Result<()> {
    // For each relation, the round trips and the blocks of a commit that is
    // the first thing done, and then of one after a read. Several rules
    // lead from `stuff/name`, each found through the one before.
    for (unused, bodies, expected) in [
        (0, Bodies::Inline, [[(2, 3), (1, 1)]; 3]),
        (FEW, Bodies::Inline, [[(2, 4), (1, 1)]; 3]),
        (
            HELD,
            Bodies::Inline,
            [[(2, 5), (1, 3)], [(5, 8), (3, 6)], [(2, 5), (1, 3)]],
        ),
        (
            HELD,
            Bodies::Spilled,
            [[(2, 5), (1, 3)], [(4, 7), (2, 5)], [(2, 5), (1, 3)]],
        ),
    ] {
        let origin = Origin::holding(unused, bodies).await?;
        let relations = ["plain/name", "stuff/name", "signal/name"];
        for (the, [cold, after]) in relations.into_iter().zip(expected) {
            let commit = format!("a commit into {the} beside {unused} unused rules, {bodies:?}");
            assert_eq!(commit_cost(&origin, None, the).await?, cold, "{commit}");
            let first = Some("plain/name");
            assert_eq!(
                commit_cost(&origin, first, the).await?,
                after,
                "{commit}, after a read"
            );
        }
    }
    Ok(())
}

/// A cold commit through a stack looks up the rules of its durable layers
/// together: over three layers it takes the round trips it takes over one.
#[dialog_common::test]
async fn it_commits_through_every_layer_at_once() -> Result<()> {
    let one = Origin::layered(&LAYERS[..1]).await?;
    let three = Origin::layered(&LAYERS).await?;
    for (the, expected) in [("plain/name", 1), ("stuff/name", 5)] {
        let mut rounds = Vec::new();
        for origin in [&one, &three] {
            let (env, _, branch) = origin.replica(test_session_with_peer().await, true).await?;
            let env = env.in_rounds();
            let stack = branch.stack().perform(&env).await?;
            env.reset();
            stack
                .transaction()
                .integrate(changes(text(the, "id:new", "new")?))
                .commit()
                .publish()
                .perform(&env)
                .await?;
            rounds.push(env.round_trips());
        }
        assert_eq!(
            rounds,
            [expected, expected],
            "the rounds of a cold commit into {the} over one layer and over three"
        );
    }
    Ok(())
}

/// The members of a cycle: `ring-0/name` is a copy of `stuff/name` and of the
/// last, and each other one of the one before it.
const RING: usize = 6;

/// Rules whose relations are filed in one block are followed at once. The
/// block that names the rules of the relation asked for tells what they
/// read, and what the rules of that read, so a program that goes round six
/// rules is asked for with its first rule, where on demand each body names
/// the next.
#[dialog_common::test]
async fn it_follows_the_rules_one_block_names_at_once() -> Result<()> {
    let origin = Origin::holding(HELD, Bodies::Spilled).await?;
    let ring = |index: usize| format!("ring-{index}/name");
    let mut program = origin.branch.transaction();
    program = program.assert(copy("stuff/name", &ring(0))?);
    for index in 0..RING {
        program = program.assert(copy(&ring(index), &ring((index + 1) % RING))?);
    }
    origin.moves_on(program).await?;
    // The trips and the blocks on demand, and then fetching ahead.
    let on_demand = cost(&origin, &ring(3), false).await?;
    let ahead = cost(&origin, &ring(3), true).await?;
    assert_eq!([on_demand, ahead], [(6, 7), (3, 8)]);
    Ok(())
}

/// What a guess at the rule bodies brings never passes
/// [`Extent::TOGETHER`] blocks, however
/// many rules are held: a read of a relation that no rule derives uses none
/// of them, so all it fetches ahead and not on demand is the guess.
///
/// Up to 10,000 rules. In a browser up to 3,000, as writing 10,000 there
/// takes most of a minute; what is read ahead is decided by the same code.
#[dialog_common::test]
async fn it_guesses_at_a_fixed_number_of_blocks_whatever_is_held() -> Result<()> {
    let mut guessed = Vec::new();
    let most_held = if cfg!(target_arch = "wasm32") {
        3_000
    } else {
        10_000
    };
    for unused in [10, 60, 130, 1_000, most_held] {
        let origin = Origin::holding(unused, Bodies::Short).await?;
        let mut fetched = Vec::new();
        for ahead in [false, true] {
            let (env, _, branch) = origin
                .replica(test_session_with_peer().await, ahead)
                .await?;
            let env = env.in_rounds();
            env.reset();
            read(&env, &branch, "plain/name").await?;
            fetched.push(env.fetched());
        }
        let extra = fetched[1]
            .iter()
            .filter(|block| !fetched[0].contains(block));
        guessed.push((unused, extra.count()));
    }
    let most = Extent::TOGETHER;
    assert!(
        guessed.iter().all(|&(_, extra)| extra <= most)
            && guessed.iter().any(|&(_, extra)| extra == most),
        "at most {most} blocks, and that many somewhere: rules held, blocks guessed {guessed:?}"
    );
    Ok(())
}

/// The relation `the` under a name that has nothing to do with it, so that
/// the relations of one program lie apart in the index.
fn scattered(the: &str) -> String {
    let hash = Blake3Hash::hash(the.as_bytes());
    let [first, second, third, ..] = hash.as_bytes();
    format!("h{first:02x}{second:02x}{third:02x}-{the}")
}

impl Origin {
    /// A branch of several programs whose relations are [`scattered`]: a
    /// ring of six rules, a chain of twenty, a relation that 45 rules derive
    /// and one that two do, beside `unused` rules nothing reaches.
    async fn of_scattered_programs(unused: usize) -> Result<Self> {
        let origin = Self::create().await?;
        let mut facts = Vec::new();
        for index in 0..40 {
            let of = format!("id:{index}");
            let source = format!("src-{index}/name");
            for the in ["stuff/name", "doc/body", &source] {
                facts.push(text(&scattered(the), &of, &format!("text {index}"))?);
            }
        }
        let mut rules = vec![("stuff/name".to_string(), "ring-0/name".to_string())];
        let mut rule = |from: String, to: String| rules.push((from, to));
        for at in 0..RING {
            rule(
                format!("ring-{at}/name"),
                format!("ring-{}/name", (at + 1) % RING),
            );
        }
        rule("stuff/name".into(), "tail-1/name".into());
        for at in 2..=20 {
            rule(format!("tail-{}/name", at - 1), format!("tail-{at}/name"));
        }
        for at in 0..45 {
            rule(format!("src-{at}/name"), "many/name".into());
        }
        for from in ["stuff/name", "doc/body"] {
            rule(from.into(), "few/name".into());
        }
        for at in 0..unused {
            rule(format!("source-{at}/name"), format!("unrelated-{at}/name"));
        }
        let mut program = origin
            .branch
            .transaction()
            .integrate(facts.into_iter().collect::<Changes>());
        for (from, to) in rules {
            program = program.assert(copy(&scattered(&from), &scattered(&to))?);
        }
        origin.moves_on(program).await?;
        Ok(origin)
    }
}

/// Where the relations of a program lie apart, the block that names its
/// first rule tells nothing of the next, and only the guess at the bodies
/// saves the trip. Fetching the bodies of all rules, as a cold read once
/// did, these took two, three and four round trips; with a guess of two
/// blocks each took one more.
#[dialog_common::test]
async fn it_waits_no_longer_for_rules_whose_relations_lie_apart() -> Result<()> {
    let mut trips = Vec::new();
    for (unused, the) in [
        (100, "tail-1/name"),
        (200, "tail-1/name"),
        (200, "tail-10/name"),
    ] {
        let origin = Origin::of_scattered_programs(unused).await?;
        trips.push(cost(&origin, &scattered(the), true).await?.0);
    }
    assert_eq!(trips, [2, 3, 3]);
    Ok(())
}

/// The round trips, the blocks and the bytes `replica` fetched.
fn spent<S: PeerSpace>(replica: &Replica<S>) -> (u64, usize, usize) {
    let fetched = replica.fetched();
    let bytes = fetched.iter().map(|block| block.len()).sum();
    (replica.round_trips(), fetched.len(), bytes)
}

/// How many more blocks an operation may fetch with ten times the rules, and
/// how many more round trips it may take: what a deeper tree adds. The few places an operation looks into share
/// blocks in a small tree, and come apart in a larger one.
const DEEPER: usize = 3;

/// What an operation fetches does not follow how many rules the branch
/// holds that it does not concern ("What a replica fetches" of
/// specification 002): with ten times the rules it fetches [`DEEPER`] blocks
/// more at most, in as many more round trips at most, and nowhere near ten
/// times the bytes. The first pull, which
/// adopts the head, fetches nothing of the tree at either size.
///
/// Every replica fetches ahead, which `it_fetches_no_unused_rule_ahead_that_demand_does_not`
/// compares with one that does not.
///
/// The bytes grow somewhat, because a block that lists the blocks under it
/// lists more of them until the tree gains a level.
#[dialog_common::test]
async fn it_fetches_no_more_for_more_rules_an_operation_does_not_concern() -> Result<()> {
    for bodies in [Bodies::Inline, Bodies::Spilled] {
        let few = Origin::holding(300, bodies).await?;
        let many = Origin::holding(3000, bodies).await?;
        for origin in [&few, &many] {
            let (env, _, branch) = origin
                .connected(test_session_with_peer().await, true)
                .await?;
            let env = env.in_rounds();
            branch
                .pull(Download::MinimalRanges)
                .perform(&env)
                .await?
                .context("the replica adopts the head")?;
            assert_eq!(spent(&env), (0, 0, 0), "{bodies:?}: adopting a head");
        }
        for operation in Operation::ALL {
            let mut costs = Vec::new();
            for origin in [&few, &many] {
                let (env, repository, branch) =
                    origin.replica(test_session_with_peer().await, true).await?;
                let env = env.in_rounds();
                operation.prepare(&env, &branch).await?;
                operation.moves(origin).await?;
                env.reset();
                operation.perform(&env, &repository, &branch).await?;
                costs.push(spent(&env));
            }
            let [
                (rounds, blocks, bytes),
                (more_rounds, more_blocks, more_bytes),
            ] = costs[..]
            else {
                unreachable!("two origins");
            };
            assert!(
                more_rounds <= rounds + DEEPER as u64
                    && more_blocks <= blocks + DEEPER
                    && more_bytes <= bytes * 3,
                "{bodies:?}, {operation:?}: {rounds} round trips for {blocks} blocks and \
                 {bytes} bytes with 300 rules, {more_rounds} for {more_blocks} and \
                 {more_bytes} with 3,000"
            );
        }
    }
    Ok(())
}

/// What a peer, or an older release, did to the facts that file which
/// relations each rule reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Filed {
    /// Nothing: they are as this release writes them.
    AsWritten,
    /// None is there.
    Not,
    /// Every rule of the chain is filed as reading a thousand relations it
    /// does not read, and a rule that is not there as deriving the last.
    Falsely,
}

/// A read follows its rules ahead by the relations each is filed as
/// reading, and answers by their bodies. So where those facts are missing,
/// as a release that did not write them leaves a branch, or are a peer's
/// forgery, the read answers the same: it is no slower than one on demand,
/// and a forgery costs it the fetches of [`FORETOLD`] relations at most.
#[dialog_common::test]
async fn it_answers_the_same_whatever_a_rule_is_filed_as_reading() -> Result<()> {
    let the = link(CHAIN);
    let mut answers = Vec::new();
    let mut spent = Vec::new();
    for filed in [Filed::AsWritten, Filed::Not, Filed::Falsely] {
        let origin = Origin::holding(HELD, Bodies::Inline).await?;
        let (operator, branch) = (&origin.operator, &origin.branch);
        let fact = |the, of: Entity, is: Entity| Fact {
            the,
            of,
            is: Value::Entity(is),
        };
        let written: Vec<Fact> = branch
            .claims()
            .select(Selector::new().the(reads_attr()))
            .to_owned()
            .perform(operator)
            .await?
            .try_collect()
            .await?;
        assert!(written.len() >= HELD, "fixture: every rule files its reads");
        let mut entries = Vec::new();
        match filed {
            Filed::AsWritten => {}
            Filed::Not => {
                for fact in &written {
                    entries.extend(entries_of(fact, State::Removed));
                }
            }
            Filed::Falsely => {
                for index in 1..=CHAIN {
                    let rule = copy(&link(index - 1), &link(index))?.this();
                    for other in 0..1000 {
                        let on = format!("on:forged-{other}/name").parse()?;
                        let forged = fact(reads_attr(), rule.clone(), on);
                        entries.extend(entries_of(&forged, State::Added(Datum::for_fact(&forged))));
                    }
                }
                let on = format!("on:{the}").parse()?;
                let forged = fact(derives_attr(), "rule:forged".parse()?, on);
                entries.extend(entries_of(&forged, State::Added(Datum::for_fact(&forged))));
            }
        }
        if !entries.is_empty() {
            let nothing = stream::iter(Vec::<Instruction>::new());
            branch
                .commit(nothing)
                .with_entries(entries)
                .perform(operator)
                .await?;
            branch.refresh(operator).await?;
            branch
                .push()
                .perform(operator)
                .await?
                .context("the push ships what was filed")?;
        }
        for ahead in [false, true] {
            let (env, _, branch) = origin
                .replica(test_session_with_peer().await, ahead)
                .await?;
            let env = env.in_rounds();
            env.reset();
            let rows = branch.select(query(&the)?).perform(&env).try_vec().await?;
            let mut rows: Vec<_> = rows
                .iter()
                .map(|row| {
                    let name = row.source().value_of("name").cloned();
                    (row.entity().clone(), name)
                })
                .collect();
            rows.sort_by(|(left, _), (right, _)| left.cmp(right));
            answers.push(rows);
            spent.push((filed, ahead, env.round_trips(), env.fetched().len()));
        }
    }
    assert_eq!(answers[0].len(), 40, "fixture: a row an entity");
    assert!(
        answers.iter().all(|rows| rows == &answers[0]),
        "the answers differ: {spent:?}"
    );
    for pair in spent.chunks(2) {
        let [(filed, _, on_demand, wanted), (_, _, ahead, fetched)] = pair else {
            unreachable!("two replicas of each");
        };
        assert!(
            ahead <= on_demand && *fetched <= wanted + 2 * FORETOLD,
            "{filed:?}: {spent:?}"
        );
    }
    Ok(())
}

/// The raw index entries of `fact`, as a peer's data brings them.
fn entries_of(fact: &Fact, state: State<Datum>) -> [(Key, State<Datum>); 3] {
    let manifest = Manifest::default();
    [
        EntityKey::from_fact(fact, &manifest).into_key(),
        AttributeKey::from_fact(fact, &manifest).into_key(),
        ValueKey::from_fact(fact, &manifest).into_key(),
    ]
    .map(|key| (key, state.clone()))
}

/// What a commit reads ahead is what it reads itself: beside the same
/// commit with nothing read ahead it brings the same blocks, whatever it
/// writes, and takes no more round trips.
#[dialog_common::test]
async fn it_reads_ahead_of_a_commit_what_the_commit_reads() -> Result<()> {
    let origin = Origin::holding(HELD, Bodies::Inline).await?;
    // The record of a small commit lies in a buffer near the root, where the
    // next one finds it without the leaf it is on its way to.
    let small = text("plain/name", "id:theirs", "theirs")?;
    let theirs = origin.branch.transaction();
    origin.moves_on(theirs.integrate(changes(small))).await?;
    let retraction = || -> Result<Instruction> {
        let Instruction::Assert(fact, _) = text("plain/name", "id:7", "7")? else {
            unreachable!("an assertion");
        };
        Ok(Instruction::Retract(fact))
    };
    let many = || -> Result<Instruction> {
        let Instruction::Assert(fact, _) = text("plain/name", "id:7", "more")? else {
            unreachable!("an assertion");
        };
        Ok(Instruction::Assert(fact, Cardinality::Many))
    };
    for (what, writes) in [
        (
            "a fact of one value",
            vec![text("plain/name", "id:7", "new")?],
        ),
        ("a new entity", vec![text("plain/name", "id:ours", "ours")?]),
        ("a fact of many", vec![many()?]),
        ("a retraction", vec![retraction()?]),
        (
            "a fact rules read",
            vec![text("stuff/name", "id:7", "new")?],
        ),
        (
            "all of them",
            vec![text("stuff/name", "id:3", "new")?, many()?, retraction()?],
        ),
        // The session alone is written, below.
        ("nothing here", Vec::new()),
    ] {
        let mut costs = Vec::new();
        for alone in [true, false] {
            let peers = Seed::new(SEED + 1).session_with_peer().await;
            let (env, _, branch) = origin.replica(peers, true).await?;
            let env = env.in_rounds();
            if alone {
                env.hold(ALONE.into(), Arc::new(()));
            }
            env.reset();
            branch
                .transaction()
                .integrate(match writes.is_empty() {
                    true => {
                        changes(text("stuff/name", "id:7", "mine")?).into_layer(session_layer())
                    }
                    false => writes.clone().into_iter().collect(),
                })
                .commit()
                .publish()
                .perform(&env)
                .await?;
            let blocks: BTreeSet<_> = env
                .fetched()
                .iter()
                .map(|block| Blake3Hash::hash(block))
                .collect();
            costs.push((env.round_trips(), blocks));
        }
        let [(rounds, needed), (ahead, brought)] = &costs[..] else {
            unreachable!("with and without");
        };
        assert!(ahead <= rounds, "{what}: {ahead} round trips, not {rounds}");
        assert_eq!(brought.len(), needed.len(), "{what}");
        assert_eq!(brought, needed, "{what}");
    }
    Ok(())
}

/// A replica that holds all a commit reads reads each block once, however
/// slowly its own store answers: with a remote set, a commit on a branch
/// opened again reads and writes what the same commit does with nothing
/// read ahead. On the platform's durable storage: the filesystem natively,
/// and IndexedDB in the browser.
#[dialog_common::test]
async fn it_reads_nothing_twice_on_a_replica_that_holds_it_all() -> Result<()> {
    #[cfg(not(target_arch = "wasm32"))]
    let root = tempfile::tempdir()?;
    #[cfg(not(target_arch = "wasm32"))]
    let directory = Directory::At(root.path().to_string_lossy().into_owned());
    #[cfg(target_arch = "wasm32")]
    let directory = Directory::Temp;
    let origin = Origin::holding(HELD, Bodies::Inline).await?;
    let mut tallies = Vec::new();
    for alone in [true, false] {
        let location = Location::new(directory.clone(), unique_name("whole"));
        let name = unique_name("replica");
        let (env, _, branch) = origin
            .connected_as(&name, durable_session(&location).await?, true)
            .await?;
        branch
            .pull(Download::Everything)
            .perform(&env)
            .await?
            .context("the replica adopts the head")?;

        // Another process: nothing of the branch is in memory.
        let (session, peer) = durable_session(&location).await?;
        let repository = peer.space(name).open().perform(&session).await?;
        let branch = repository.branch("main").open().perform(&session).await?;
        assert!(
            Routes::of(&session).fetches(branch.of()),
            "fixture: a remote is set"
        );
        let env = Counting::new(session);
        if alone {
            env.hold(ALONE.into(), Arc::new(()));
        }
        write(&env, &branch, "stuff/name").await?;
        assert!(env.block_reads() > 0, "fixture: the commit reads the store");
        tallies.push(env.snapshot());
    }
    assert_eq!(tallies[1], tallies[0], "beside nothing read ahead");
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
type Durable = NativeSpace;
#[cfg(target_arch = "wasm32")]
type Durable = WebSpace;

/// A session of the peer kept at `location` on durable storage, opened anew.
async fn durable_session(location: &Location) -> Result<(Peer<Durable, Session>, Peer<Durable>)> {
    let storage = test_owned(Storage::<Durable>::default()).await;
    let peer = open_peer(storage, location.clone()).await?;
    let session = peer
        .session(b"test")
        .space(peer.state())
        .allow(Subject::any())
        .await?;
    Ok((session, peer))
}
