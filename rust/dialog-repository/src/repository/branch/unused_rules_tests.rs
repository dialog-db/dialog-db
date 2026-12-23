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

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, FetchBudget, Instruction, Speculation, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptQuery, DeductiveRule, InductiveRule, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, connect};
use crate::{Branch, Download, RepositoryExt as _, SiteAddress};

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
    /// Under it, so bodies lie beside each other in the tree's leaves, and
    /// a leaf fetched for one of its entries brings its neighbours.
    Inline,
}

impl Bodies {
    /// The marker the body of the held rule `index` carries, padded to the
    /// size wanted.
    fn marker(self, index: usize) -> String {
        let length = match self {
            Bodies::Spilled => 5000,
            Bodies::Inline => 1000,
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
    async fn publish(bodies: Bodies) -> Result<Self> {
        let seed = Seed::new(SEED);
        let entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile
            .space(seed.name("unused-rules"))
            .create()
            .with_credential(seed.signer("space").await?)
            .perform(&operator)
            .await?;
        let location = Location::new(
            Directory::Temp,
            dialog_peer::helpers::unique_name("unused-rules"),
        );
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
            .perform(&operator)
            .await?;

        let mut held = Vec::new();
        let mut transaction = branch.transaction();
        for index in 0..HELD {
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
        transaction.commit().publish().perform(&operator).await?;
        branch
            .push()
            .perform(&operator)
            .await?
            .context("the push ships the branch")?;
        Ok(Self {
            operator,
            repository,
            branch,
            address,
            held,
            _entropy: entropy,
        })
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
            .space(dialog_peer::helpers::unique_name("replica"))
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
        let env = Counting::new(session);
        branch
            .pull(Download::MinimalRanges)
            .perform(&env)
            .await?
            .context("the replica adopts the head")?;
        Ok((env, repository, branch))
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

    /// What happens before the operation, and is not its cost: another
    /// member's commit it pulls, and for a merge one of the replica's own.
    async fn prepare<S: PeerSpace>(
        self,
        origin: &Origin,
        env: &Replica<S>,
        branch: &Branch,
        ahead: bool,
    ) -> Result<()> {
        let theirs = origin.branch.transaction();
        match self {
            Self::PullAFact => {
                let fact = text("plain/name", &format!("id:pulled-{ahead}"), "pulled")?;
                origin.moves_on(theirs.integrate(changes(fact))).await
            }
            Self::PullARule => {
                let rule = copy("stuff/name", &format!("arrived-{ahead}/name"))?;
                origin.moves_on(theirs.assert(rule)).await
            }
            Self::Merge => {
                branch
                    .transaction()
                    .integrate(changes(text("plain/name", "id:ours", "ours")?))
                    .commit()
                    .publish()
                    .perform(env)
                    .await?;
                let fact = text("plain/name", &format!("id:theirs-{ahead}"), "theirs")?;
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
    assert_eq!(rows.len(), 40, "fixture: {the} answers a row an entity");
    Ok(())
}

async fn poll<S: PeerSpace>(env: &Replica<S>, branch: &Branch, the: &str) -> Result<()> {
    let mut standing = branch.subscribe(query(the)?);
    let delta = standing
        .poll(env)
        .await?
        .context("the first poll answers")?;
    assert_eq!(delta.asserted.len(), 40, "fixture: {the} answers");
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

/// The most fetched blocks that may carry an unrelated rule's inline body
/// beside what the operation asked for.
///
/// A leaf holds many small bodies, so the leaf of a rule the operation
/// reads or writes brings that rule's neighbours, and nothing can fetch
/// one without the others. That is a leaf or two in each index the
/// operation reads, however many rules are held, where fetching every
/// body is every leaf of them.
const SHARED_LEAVES: usize = 4;

/// How the rules `markers` name read in a failure: all of a few, the
/// first of many.
fn named(markers: &BTreeSet<&str>) -> String {
    let first: Vec<&str> = markers.iter().take(3).copied().collect();
    match markers.len() {
        count if count > first.len() => format!("{count} rules, {} among them", first.join(", ")),
        _ => first.join(", "),
    }
}

/// Perform every operation, each on a cold replica of its own that
/// `peers` makes, on demand only and fetching ahead, and assert that none
/// brought or decoded a rule it does not use. Every breach is reported,
/// not the first alone.
async fn assert_unused_rules_stay<S, Make, Made>(bodies: Bodies, peers: Make) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    let origin = Origin::publish(bodies).await?;
    let mut breaches: Vec<String> = Vec::new();
    for ahead in [false, true] {
        let how = match ahead {
            false => "on demand only",
            true => "fetching ahead",
        };
        for operation in Operation::ALL {
            let (env, repository, branch) = origin.replica(peers().await?, ahead).await?;
            operation.prepare(&origin, &env, &branch, ahead).await?;
            env.reset();
            operation
                .perform(&env, &repository, &branch)
                .await
                .with_context(|| format!("{operation:?}, {how}"))?;

            let fetched = env.fetched();
            let carrying: Vec<Vec<&str>> = fetched
                .iter()
                .map(|block| origin.bodies_in(block))
                .filter(|markers| !markers.is_empty())
                .collect();
            let allowed = match bodies {
                Bodies::Spilled => 0,
                Bodies::Inline => SHARED_LEAVES,
            };
            println!(
                "{bodies:?} {how} {operation:?}: {} fetched, {} carrying {:?}",
                fetched.len(),
                carrying.len(),
                carrying.iter().map(Vec::len).collect::<Vec<_>>()
            );
            if carrying.len() > allowed {
                let markers = carrying.iter().flatten().copied().collect();
                breaches.push(format!(
                    "{operation:?}, {how}: {} of {} fetched blocks carry bodies it does not use, of {}",
                    carrying.len(),
                    fetched.len(),
                    named(&markers)
                ));
            }

            let cache = branch.rule_cache();
            let decoded: BTreeSet<&str> = origin
                .held
                .iter()
                .filter(|held| cache.decoded(&held.entity, &held.body))
                .map(|held| held.marker.as_str())
                .collect();
            if !decoded.is_empty() {
                breaches.push(format!("{operation:?}, {how}: decoded {}", named(&decoded)));
            }

            // What it left for the next read to fetch ahead is its doing
            // as well: a hint for a rule attribute with neither the rule
            // nor the value names every rule.
            let queue = Provider::<Speculation>::execute(&env, ()).await;
            while let Some((hinted, _)) = queue.next(true, true) {
                if let Some(attribute) = hinted.attribute()
                    && attribute.to_string().starts_with("dialog.rule/")
                    && hinted.entity().is_none()
                    && hinted.value().is_none()
                {
                    breaches.push(format!(
                        "{operation:?}, {how}: left a hint for the whole of {attribute}"
                    ));
                }
            }
        }
    }
    assert!(
        breaches.is_empty(),
        "{HELD} rules held that nothing here uses:\n{}",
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

/// Bodies that share the tree's leaves: only the neighbours of what an
/// operation reads or writes come with it.
#[dialog_common::test]
async fn it_fetches_no_range_of_unused_rules_to_a_volatile_replica() -> Result<()> {
    assert_unused_rules_stay(Bodies::Inline, || async {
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

/// Native only, as the test above: the web run of
/// `it_fetches_no_range_of_unused_rules_to_a_volatile_replica` pins the
/// same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fetches_no_range_of_unused_rules_to_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    assert_unused_rules_stay(Bodies::Inline, || filesystem_session_with_peer(root.path())).await
}
