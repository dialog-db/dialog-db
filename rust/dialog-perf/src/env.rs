//! The environment a scenario runs in: a session on a volatile peer whose
//! archive traffic is tallied, with one open branch, and the
//! deterministic facts, rules and queries the scenarios are built from.
//!
//! Everything a scenario writes is a function of its size: entities are
//! named by index, the profile and space by fixed names (the storage is
//! volatile and the process runs one scenario, so nothing collides), and
//! the signer is the fixed-seed test system. Two runs of one scenario
//! move the same blocks.
// Measures the one-shot `.commit().publish().perform(..)` the gates were
// recorded with; moving it to `Branch::transact` is the maintainer's call.
#![allow(deprecated)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use dialog_capability::Subject;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Relation, Value};
use dialog_credentials::{Ed25519Signer, SignerCredential};
use dialog_effects::storage::Location;
use dialog_peer::helpers::{Meter, Metered, Tally, open_peer_as, test_storage};
use dialog_peer::{Peer, Session};
use dialog_query::{
    ConceptDescriptor, ConceptQuery, DeductiveRule, DeductiveRuleDescriptor, Parameters, Term,
};
use dialog_repository::{Branch, Repository, RepositoryExt as _};
use dialog_storage::provider::storage::VolatileSpace;

/// The operator every scenario commits and reads through: a session on
/// a volatile peer, its archive traffic tallied beneath every cache.
pub type Operator = Metered<Peer<VolatileSpace, Session>, Probe>;

/// The meter on the operator: a tally, and, with `DIALOG_PERF_BLOCKS`
/// naming a file, a line per block moved (`put`/`get`, its length and
/// its hash) for telling two runs apart block by block.
#[derive(Clone, Default)]
pub struct Probe {
    tally: Tally,
    log: Option<std::sync::Arc<std::sync::Mutex<std::fs::File>>>,
    /// The length of the first block read since the last mark: the root,
    /// for a phase that starts by faulting a tree in.
    first_read: std::sync::Arc<std::sync::Mutex<Option<usize>>>,
    /// While a research scenario watches ([`Env::capture`]), every block
    /// moved, as it moved.
    captured: std::sync::Arc<std::sync::Mutex<Option<Vec<Moved>>>>,
}

/// One block a watched phase moved ([`Env::capture`]).
#[derive(Clone, Debug)]
pub struct Moved {
    /// Whether the block was written (rather than read).
    pub written: bool,
    /// The block's hash, as its address names it.
    pub hash: [u8; 32],
    /// The block's bytes.
    pub bytes: Vec<u8>,
}

impl Probe {
    fn open() -> Self {
        let log = std::env::var("DIALOG_PERF_BLOCKS").ok().map(|path| {
            std::sync::Arc::new(std::sync::Mutex::new(
                std::fs::File::create(path).expect("the block log opens"),
            ))
        });
        Self {
            tally: Tally::default(),
            log,
            first_read: Default::default(),
            captured: Default::default(),
        }
    }

    fn capture(&self, written: bool, block: &[u8]) {
        if let Some(moved) = self.captured.lock().expect("the capture").as_mut() {
            moved.push(Moved {
                written,
                hash: *blake3::hash(block).as_bytes(),
                bytes: block.to_vec(),
            });
        }
    }

    fn record(&self, kind: &str, block: &[u8]) {
        use std::io::Write as _;
        if let Some(log) = &self.log {
            let _ = writeln!(
                log.lock().expect("the block log"),
                "{kind} {} {}",
                block.len(),
                blake3::hash(block).to_hex()
            );
        }
    }
}

impl Env {
    /// Note `label` in the block log, so the blocks before and after a
    /// phase can be told apart, and start watching for the phase's first
    /// read.
    pub fn mark(&self, label: &str) {
        let probe = self.operator.meter();
        probe.record("mark", label.as_bytes());
        *probe.first_read.lock().expect("the first read") = None;
    }

    /// The length of the first block read since the last mark, if any
    /// was: the root frame, for a phase that begins by faulting a tree in.
    pub fn first_read(&self) -> Option<usize> {
        *self
            .operator
            .meter()
            .first_read
            .lock()
            .expect("the first read")
    }

    /// Add `value` under `name` to the phase's counters, for a measure the
    /// tally does not take (gated like any counter: bytes within the byte
    /// allowance when the name ends in `.bytes`).
    pub fn count(&self, name: &str, value: u64) {
        *self
            .extra
            .lock()
            .expect("the extra counters")
            .entry(name.to_string())
            .or_insert(0) += value;
    }

    /// Start keeping every block moved through the operator, for a
    /// research scenario that asks which nodes a phase read or wrote.
    pub fn capture(&self) {
        *self.operator.meter().captured.lock().expect("the capture") = Some(Vec::new());
    }

    /// Stop keeping blocks, and take the ones kept since
    /// [`capture`](Self::capture).
    pub fn captured(&self) -> Vec<Moved> {
        self.operator
            .meter()
            .captured
            .lock()
            .expect("the capture")
            .take()
            .unwrap_or_default()
    }

    /// The counters scenarios added with [`count`](Self::count).
    pub fn extra(&self) -> BTreeMap<String, u64> {
        self.extra.lock().expect("the extra counters").clone()
    }
}

impl Meter for Probe {
    fn wrote(&self, block: &[u8]) {
        self.tally.wrote(block);
        self.record("put", block);
        self.capture(true, block);
    }

    fn read(&self, block: &[u8]) {
        self.tally.read(block);
        self.record("get", block);
        self.capture(false, block);
        self.first_read
            .lock()
            .expect("the first read")
            .get_or_insert(block.len());
    }
}

/// A replica that adopted a branch by root and remembers nothing, from
/// [`Env::adopter`]: a device of its own on the same storage.
pub struct Adopter {
    /// The operator of the replica's own session.
    pub reader: Operator,
    /// The replica's branch.
    pub branch: Branch,
    /// The branch it adopted, opened in its session, to pull from again.
    pub upstream: Branch,
}

/// The branch every scenario works on. Not `main`: opening the space
/// records its access there (a fresh account key, its encrypted secret
/// and a delegation, random by design), and a scenario's commits must
/// land in the same tree on every run for its block counts to repeat.
pub const SCENARIO_BRANCH: &str = "scenario";

/// A repository with its scenario branch open, and the operator it is
/// driven through.
pub struct Env {
    /// The operator commits and reads run as.
    pub operator: Operator,
    /// The branch every scenario works on.
    pub branch: Branch,
    repository: Repository,
    /// The peer the operator is a session of, for opening another
    /// session on the same storage.
    profile: Peer<VolatileSpace>,
    /// Counters scenarios add beside the tally's.
    extra: Arc<Mutex<BTreeMap<String, u64>>>,
}

impl Env {
    /// Open a fresh volatile repository and its `main` branch.
    pub async fn open() -> Result<Self> {
        let storage = test_storage().await;
        let credential = SignerCredential::from(Ed25519Signer::import(&[0x5f; 32]).await?);
        let profile = open_peer_as(storage, Location::profile("perf"), credential).await?;
        let session = profile
            .session(b"perf")
            .space(profile.state())
            .allow(Subject::any())
            .await?;
        let operator = Metered::new(session, Probe::open());
        let repository = profile.space("perf").open().perform(&operator).await?;
        let branch = repository
            .branch(SCENARIO_BRANCH)
            .open()
            .perform(&operator)
            .await?;
        Ok(Self {
            operator,
            branch,
            repository,
            profile,
            extra: Default::default(),
        })
    }

    /// Open another branch of the repository, `name`, through the
    /// operator: a writer of its own in a history of many.
    pub async fn branch(&self, name: &str) -> Result<Branch> {
        Ok(self
            .repository
            .branch(name)
            .open()
            .perform(&self.operator)
            .await?)
    }

    /// A replica that adopted `upstream` by root and remembers nothing: a
    /// fresh session on the same storage, metered by the same probe, with
    /// branch `name` opened in it and pulled from `upstream`, and the
    /// repository's caches let go of once it has. A session reads through
    /// the caches its peer holds, so without the release the nodes the
    /// setup wrote would answer its reads; after it, its first read
    /// faults the tree in from the root, as a device that holds nothing
    /// of the tree does.
    pub async fn adopter(&self, name: &str, upstream: &str) -> Result<Adopter> {
        let session = self
            .profile
            .session(name.as_bytes())
            .space(self.profile.state())
            .allow(Subject::any())
            .await?;
        let reader = Metered::new(session, self.operator.meter().clone());
        let repository = self.profile.space("perf").open().perform(&reader).await?;
        let upstream = repository.branch(upstream).open().perform(&reader).await?;
        let branch = repository.branch(name).open().perform(&reader).await?;
        branch
            .pull(dialog_repository::Download::MinimalRanges)
            .from(&upstream)
            .perform(&reader)
            .await?;
        self.forget();
        Ok(Adopter {
            reader,
            branch,
            upstream,
        })
    }

    /// Let go of every cache the peer holds for the repository, so the
    /// next read of anything faults it in from storage. Sessions of one
    /// peer share the caches, so this reaches an adopter's too: a scenario
    /// that wants a device's own tree warm and a commit it has not pulled
    /// cold forgets after the commit and reads its tree once more.
    pub fn forget(&self) {
        self.profile.caches().release(&self.repository.did());
    }

    /// The branch's head, for telling whether two runs minted the same
    /// revision.
    pub fn head(&self) -> String {
        format!("{:?}", self.branch.revision())
    }

    /// The tally of archive blocks moved through the operator so far.
    pub fn tally(&self) -> &Tally {
        &self.operator.meter().tally
    }

    /// Reopen the branch at its current head, as an application that
    /// commits and then reads through a fresh handle does.
    pub async fn reopen(&mut self) -> Result<()> {
        self.branch = self
            .repository
            .branch(SCENARIO_BRANCH)
            .open()
            .perform(&self.operator)
            .await?;
        Ok(())
    }

    /// Commit `changes` to the branch, flushing every write buffer into
    /// the canonical tree its facts determine, and publish the head.
    pub async fn commit_canonical(&self, changes: Changes) -> Result<()> {
        self.branch
            .transaction()
            .integrate(changes)
            .commit()
            .canonicalize()
            .publish()
            .perform(&self.operator)
            .await?;
        Ok(())
    }

    /// Publish a commit that changes nothing but flushes every write
    /// buffer, leaving the head on the canonical tree its facts determine.
    pub async fn canonicalize(&self) -> Result<()> {
        self.branch
            .transaction()
            .commit()
            .allow_empty()
            .canonicalize()
            .publish()
            .perform(&self.operator)
            .await?;
        Ok(())
    }

    /// Commit `changes` to the branch and publish the head.
    pub async fn commit(&self, changes: Changes) -> Result<()> {
        self.branch
            .transaction()
            .integrate(changes)
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        Ok(())
    }

    /// Commit `rules` to the branch in one transaction.
    pub async fn install(&self, rules: &[DeductiveRule]) -> Result<()> {
        let mut transaction = self.branch.transaction();
        for rule in rules {
            transaction = transaction.assert(rule);
        }
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        Ok(())
    }
}

/// The `index`th entity of the `tag` population: `id:<tag>-<index>`.
pub fn entity(tag: &str, index: usize) -> Entity {
    format!("id:{tag}-{index}")
        .parse()
        .expect("a tag and an index spell an entity")
}

/// The attribute `name` spells.
pub fn attribute(name: &str) -> Relation {
    name.parse().expect("a scenario's attribute names parse")
}

/// A text value.
pub fn text(value: impl Into<String>) -> Value {
    Value::String(value.into())
}

/// The fact `of` `the` `is`.
pub fn fact(of: &Entity, the: &str, is: Value) -> Fact {
    Fact {
        the: attribute(the),
        of: of.clone(),
        is,
        cause: None,
    }
}

/// `facts` asserted under `policy`, as one batch.
pub fn assert_all(facts: impl IntoIterator<Item = Fact>, policy: Cardinality) -> Changes {
    facts
        .into_iter()
        .map(|fact| Instruction::Assert(fact, policy))
        .collect()
}

/// The concept `json` describes.
pub fn concept(json: serde_json::Value) -> ConceptDescriptor {
    serde_json::from_value(json).expect("a scenario's concept descriptor parses")
}

/// The rule `json` describes, compiled.
pub fn rule(json: serde_json::Value) -> DeductiveRule {
    let descriptor: DeductiveRuleDescriptor =
        serde_json::from_value(json).expect("a scenario's rule descriptor parses");
    descriptor.compile().expect("a scenario's rule compiles")
}

/// A query over `descriptor` with every field in `free` a variable of
/// its own name, and `this` bound to `of` when given.
pub fn query(descriptor: &ConceptDescriptor, free: &[&str], of: Option<&Entity>) -> ConceptQuery {
    let mut terms = Parameters::new();
    match of {
        Some(of) => terms.insert("this".into(), Term::constant(of.clone())),
        None => terms.insert("this".into(), Term::var("this")),
    }
    for field in free {
        terms.insert((*field).into(), Term::var(*field));
    }
    ConceptQuery {
        predicate: descriptor.clone(),
        terms,
    }
}

/// A variable reference in a descriptor's `where`.
pub fn var(name: &str) -> serde_json::Value {
    serde_json::json!({ "?": { "name": name } })
}
