//! Deep adversarial multi-replica data-loss fuzzers:
//! 1. Elected-value checks for rules that write (including variable-writing rules,
//!    cross-layer rules, rules stored in durable layers, owed effects after offline
//!    commits, and concurrent trigger vs human edit/deletion).
//! 2. Multi-leaf cold partial replicas (160+ entities, spilled blobs, multiple
//!    durable layers, all Download modes, offline, reopen, retractions/replacements).
//! 3. Multi-remote topology (2 remotes, 3 replicas) + concurrent durable layer
//!    declarations + concurrent sync/commit races on separate filesystem stores.
//!
//! Run:
//!   cargo test -p dialog-notation --test data_loss_deep -- --nocapture --test-threads=1

#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::create_dir_all;
use std::future::pending;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use anyhow::{Context as _, Result, bail, ensure};
use dialog_capability::{Capability, Command, Fork, Provider, Resume, Subject};
use dialog_common::{ConditionalSend, ConditionalSync, Held, Holds};
use dialog_corpus::history::Version;
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update as _, Value};
use dialog_credentials::Credential;
use dialog_effects::archive::{ArchiveError, Get, Put};
use dialog_effects::blob::{
    BlobError, BlobReader, BlobWriter, Import as BlobImport, Load as BlobLoad, Read as BlobRead,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::memory::{Edition, MemoryError, Publish, Resolve};
use dialog_effects::storage::{Directory, Location};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, apply, stage};
use dialog_peer::helpers::{Seed, onboard, test_grant, test_state, test_system};
use dialog_peer::{Peer, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, ConceptQuery, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_repository::{
    ConnectedReplica, Download, LayerDeclaration, LayerType, RemoteSite, RepositoryExt as _,
    SiteAddress, Stack, contact,
};
use dialog_search_tree::nodes;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use serde_json::json;
use tempfile::TempDir;
use tokio::sync::Notify;

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x9e37_79b9_7f4a_7c15)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopKind {
    NodeRead,
    NodeWrite,
    BlobLoad,
    CellWrite,
    CellTaken,
    RemoteOp,
}

type StopHook = Arc<std::sync::Mutex<Option<(StopKind, u64, Arc<Notify>)>>>;

#[derive(Clone)]
struct FaultyEnv<P> {
    inner: P,
    offline: Arc<AtomicBool>,
    counts: Arc<std::sync::Mutex<[u64; 6]>>,
    stop: StopHook,
}

impl<P> FaultyEnv<P> {
    fn new(inner: P, offline: Arc<AtomicBool>) -> Self {
        Self {
            inner,
            offline,
            counts: Arc::new(std::sync::Mutex::new([0; 6])),
            stop: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    #[allow(dead_code)]
    fn arm_stop(&self, kind: StopKind, at: u64) -> Arc<Notify> {
        *self.counts.lock().unwrap() = [0; 6];
        let notify = Arc::new(Notify::new());
        *self.stop.lock().unwrap() = Some((kind, at, notify.clone()));
        notify
    }

    fn disarm(&self) {
        *self.stop.lock().unwrap() = None;
    }

    fn kind_index(kind: StopKind) -> usize {
        match kind {
            StopKind::NodeRead => 0,
            StopKind::NodeWrite => 1,
            StopKind::BlobLoad => 2,
            StopKind::CellWrite | StopKind::CellTaken => 3,
            StopKind::RemoteOp => 4,
        }
    }

    fn hit_stop(&self, observed: StopKind) -> Option<(StopKind, Arc<Notify>)> {
        let mut counts = self.counts.lock().unwrap();
        let idx = Self::kind_index(observed);
        counts[idx] += 1;
        let current = counts[idx];
        let mut guard = self.stop.lock().unwrap();
        let (armed_kind, at, _) = guard.as_ref()?;
        if Self::kind_index(*armed_kind) == idx && *at == current {
            let (kind, _, notify) = guard.take()?;
            Some((kind, notify))
        } else {
            None
        }
    }
}

impl<P: Holds> Holds for FaultyEnv<P> {
    fn held(&self, key: &str) -> Option<Held> {
        self.inner.held(key)
    }

    fn hold(&self, key: String, handle: Held) {
        self.inner.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> Held) -> Held {
        self.inner.held_or(key, make)
    }
}

fn is_remote_command(input: &dyn Any) -> bool {
    input.is::<Fork<RemoteSite, Get>>()
        || input.is::<Fork<RemoteSite, Put>>()
        || input.is::<Fork<RemoteSite, Resolve>>()
        || input.is::<Fork<RemoteSite, Publish>>()
        || input.is::<Fork<RemoteSite, BlobRead>>()
        || input.is::<Fork<RemoteSite, BlobImport>>()
}

fn offline_error_for<O: 'static>(input: &dyn Any) -> Option<O> {
    let msg = "replica is offline".to_string();
    let boxed: Box<dyn Any> = if input.is::<Fork<RemoteSite, Get>>() {
        Box::new(Err::<Option<Vec<u8>>, ArchiveError>(ArchiveError::Storage(
            msg,
        )))
    } else if input.is::<Fork<RemoteSite, Put>>() {
        Box::new(Err::<(), ArchiveError>(ArchiveError::Storage(msg)))
    } else if input.is::<Fork<RemoteSite, Resolve>>() {
        Box::new(Err::<Option<Edition<Vec<u8>>>, MemoryError>(
            MemoryError::Storage(msg),
        ))
    } else if input.is::<Fork<RemoteSite, Publish>>() {
        Box::new(Err::<Version, MemoryError>(MemoryError::Storage(msg)))
    } else if input.is::<Fork<RemoteSite, BlobRead>>() {
        Box::new(Err::<BlobReader, BlobError>(BlobError::Storage(msg)))
    } else if input.is::<Fork<RemoteSite, BlobImport>>() {
        Box::new(Err::<BlobWriter, BlobError>(BlobError::Storage(msg)))
    } else {
        return None;
    };
    boxed.downcast::<O>().ok().map(|b| *b)
}

impl<C, P> Provider<C> for FaultyEnv<P>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    P: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        let input_any = &input as &dyn Any;
        if self.offline.load(Ordering::SeqCst)
            && let Some(err) = offline_error_for::<C::Output>(input_any)
        {
            return Resume::now(err);
        }

        let observed = if is_remote_command(input_any) {
            Some(StopKind::RemoteOp)
        } else if input_any.is::<nodes::Read<CorpusNode>>() {
            Some(StopKind::NodeRead)
        } else if input_any.is::<nodes::Write<CorpusNode>>() {
            Some(StopKind::NodeWrite)
        } else if input_any.is::<BlobLoad>() {
            Some(StopKind::BlobLoad)
        } else if input_any.is::<Capability<Publish>>() {
            Some(StopKind::CellWrite)
        } else {
            None
        };

        if let Some((kind, notify)) = observed.and_then(|k| self.hit_stop(k)) {
            return Resume::later(async move {
                if kind == StopKind::CellTaken {
                    let answer = self.inner.execute(input).await;
                    notify.notify_one();
                    pending::<()>().await;
                    return answer;
                }
                notify.notify_one();
                pending::<()>().await;
                unreachable!()
            });
        }

        self.inner.execute(input)
    }
}

async fn open_fs_peer(
    seed: &Seed,
    home: &Path,
) -> Result<(Peer<NativeSpace, Session>, Peer<NativeSpace>)> {
    create_dir_all(home)?;
    let base = Directory::At(home.to_string_lossy().into_owned());
    let storage = Storage::<NativeSpace>::default().owned_by(test_system().await.did());
    let name = seed.name("peer");
    let credential = dialog_peer::OpenCredential::open(name.clone())
        .at(base.clone())
        .perform(&CredentialStore::<NativeSpace>::default())
        .await?;
    let peer = Peer::new(credential.clone())
        .at(Location::new(base.clone(), name))
        .with(storage)
        .space(test_state(&credential.did()))
        .grant(test_grant().await)
        .base(base)
        .await?;
    onboard(&peer).await?;
    let session = peer
        .session(b"test")
        .space(peer.state())
        .allow(Subject::any())
        .await?;
    Ok((session, peer))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DlMode {
    Minimal,
    Queried,
    Operational,
    Everything,
}

impl DlMode {
    fn to_download(self) -> Download {
        match self {
            DlMode::Minimal => Download::MinimalRanges,
            DlMode::Queried => Download::QueriedRanges,
            DlMode::Operational => Download::Operational,
            DlMode::Everything => Download::Everything,
        }
    }

    fn from_idx(i: usize) -> Self {
        match i % 4 {
            0 => DlMode::Minimal,
            1 => DlMode::Queried,
            2 => DlMode::Operational,
            _ => DlMode::Everything,
        }
    }
}

const LAYERS: [&str; 2] = ["memory:l0", "memory:l1"];

fn layer_entity(layer: usize) -> Option<Entity> {
    match layer {
        0 => None,
        1 => Some(LAYERS[0].parse().unwrap()),
        _ => Some(LAYERS[1].parse().unwrap()),
    }
}

struct Node {
    seed_val: u64,
    home: PathBuf,
    space_name: String,
    offline: Arc<AtomicBool>,
    env: FaultyEnv<Peer<NativeSpace, Session>>,
    stack: Stack,
    _origins: Vec<ConnectedReplica>,
}

struct Cluster {
    _root: TempDir,
    _remote_dir: TempDir,
    source_did: Did,
    replicas: Vec<Node>,
}

impl Cluster {
    async fn new(seed_val: u64, count: usize, declare_layers: bool) -> Result<Self> {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let run_id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let root = tempfile::tempdir()?;
        let remote_dir = tempfile::tempdir()?;
        let remote_location = Location::new(
            Directory::At(remote_dir.path().to_string_lossy().into_owned()),
            format!("remote-{seed_val}-{run_id}"),
        );
        let remote_address = SiteAddress::Fs(FsAddress::new(remote_location.clone()));
        let remote_did: Did = "did:web:origin.test".parse()?;

        let mut peer_seeds = Vec::new();
        let mut homes = Vec::new();
        let mut opened = Vec::new();
        for idx in 0..count {
            let own_val = seed_val.wrapping_mul(137).wrapping_add(idx as u64 + 1);
            let own = Seed::new(own_val);
            let home = root.path().join(format!("r{idx}"));
            opened.push(open_fs_peer(&own, &home).await?);
            peer_seeds.push(own_val);
            homes.push(home);
        }

        let (owner_session, owner_profile) = &opened[0];
        let source = owner_profile
            .space(format!("src-{seed_val}-{run_id}"))
            .create()
            .perform(owner_session)
            .await?;
        let source_did = source.did();

        let site = FileSystem::open(&remote_location).await?;
        source_did
            .clone()
            .credential()
            .key("self")
            .save(Credential::Signer(source.credential().clone()))
            .perform(&site)
            .await?;

        let mut grants = Vec::new();
        for (_, profile) in &opened {
            grants.push(
                source
                    .access()
                    .claim(&source)
                    .delegate(profile.did())
                    .perform(owner_session)
                    .await?,
            );
        }

        let mut replicas = Vec::new();
        for (idx, (((session, profile), grant), (own_seed, home))) in opened
            .into_iter()
            .zip(grants)
            .zip(peer_seeds.into_iter().zip(homes))
            .enumerate()
        {
            let offline = Arc::new(AtomicBool::new(false));
            let env = FaultyEnv::new(session, offline.clone());
            profile.access().save(grant).perform(&env).await?;
            contact(&remote_did)
                .add_address(remote_address.clone())
                .name("origin")
                .perform(&env)
                .await?;
            let origin = contact("origin")
                .connect()
                .repository(source_did.clone())
                .open()
                .perform(&env)
                .await?;
            let space_name = format!("sp-{seed_val}-{run_id}-{idx}");
            let repository = profile
                .space(space_name.clone())
                .open()
                .perform(&env)
                .await?;
            let branch = repository.branch("main").open().perform(&env).await?;
            let tracked = origin.branch("main").open().perform(&env).await?;
            branch.set_upstream(tracked).perform(&env).await?;

            if idx == 0 {
                if declare_layers {
                    let mut tx = branch.transaction();
                    for layer in LAYERS {
                        tx = tx.assert(LayerDeclaration::new(layer.parse()?, LayerType::Branch));
                    }
                    tx.commit().publish().perform(&env).await?;
                } else {
                    branch
                        .transaction()
                        .assert(
                            dialog_query::the!("init/boot")
                                .of("init:0".parse::<Entity>()?)
                                .is("ok".to_string()),
                        )
                        .commit()
                        .publish()
                        .perform(&env)
                        .await?;
                }
                branch.push().perform(&env).await?;
            } else {
                branch
                    .pull(Download::MinimalRanges)
                    .perform(&env)
                    .await?
                    .context("adopt head")?;
            }
            branch.refresh(&env).await?;
            let stack = branch.stack().perform(&env).await?;
            replicas.push(Node {
                seed_val: own_seed,
                home,
                space_name,
                offline,
                env,
                stack,
                _origins: vec![origin],
            });
        }

        Ok(Self {
            _root: root,
            _remote_dir: remote_dir,
            source_did,
            replicas,
        })
    }

    async fn reopen(&mut self, idx: usize) -> Result<()> {
        let old = &self.replicas[idx];
        let seed_val = old.seed_val;
        let seed = Seed::new(seed_val);
        let home = old.home.clone();
        let space_name = old.space_name.clone();
        let was_offline = old.offline.load(Ordering::SeqCst);
        let offline = Arc::new(AtomicBool::new(false));
        let (session, profile) = open_fs_peer(&seed, &home).await?;
        let env = FaultyEnv::new(session, offline.clone());
        let origin = contact("origin")
            .connect()
            .repository(self.source_did.clone())
            .open()
            .perform(&env)
            .await?;
        let repository = profile
            .space(space_name.clone())
            .open()
            .perform(&env)
            .await?;
        let branch = repository.branch("main").open().perform(&env).await?;
        let stack = branch.stack().perform(&env).await?;
        offline.store(was_offline, Ordering::SeqCst);
        self.replicas[idx] = Node {
            seed_val,
            home,
            space_name,
            offline,
            env,
            stack,
            _origins: vec![origin],
        };
        Ok(())
    }

    async fn converge(&mut self) -> Result<()> {
        for r in &self.replicas {
            r.offline.store(false, Ordering::SeqCst);
            r.env.disarm();
        }
        for _ in 0..4 {
            for idx in 0..self.replicas.len() {
                let r = &self.replicas[idx];
                r.stack
                    .sync(Download::Everything)
                    .perform(&r.env)
                    .await
                    .with_context(|| format!("converge sync r{idx}"))?;
            }
        }
        Ok(())
    }
}

// Deep Test 1: Elected values for rules that write, variable-writing rules,
// concurrent trigger vs human edit, and owed effects after offline pull+commit.

const DEEP_CLAIMS: &str = r#"
(concept :g/name :the app.g/name :as text)
(concept :g/status :the app.g/status :as text)
(concept :g/note :the app.g/note :as text)
(concept :g/other :the app.g/other :as text)
"#;

#[derive(Debug, Clone, Copy)]
enum DeepRuleKind {
    /// Variable-writing rule with `:on :g/name`, no `unless`: copies name into status.
    CopyNameToStatus,
    /// Constant-writing rule with `:on :g/name`, no `unless`: sets status="auto".
    SetStatusAuto,
    /// Cross-layer variable-writing rule: copies primary name into memory:l0 note.
    CopyPrimaryToLayer,
    /// Cross-layer reverse: copies memory:l0 note into primary status.
    CopyLayerToPrimary,
    /// Rule with `unless` that triggers ONLY on `:g/name`, copying `?n` into status.
    DefaultCopyOnName,
    /// Rule reading `:in _` (all layers) and writing to primary status.
    AnyLayerToPrimary,
}

impl DeepRuleKind {
    fn all() -> [DeepRuleKind; 6] {
        [
            DeepRuleKind::CopyNameToStatus,
            DeepRuleKind::SetStatusAuto,
            DeepRuleKind::CopyPrimaryToLayer,
            DeepRuleKind::CopyLayerToPrimary,
            DeepRuleKind::DefaultCopyOnName,
            DeepRuleKind::AnyLayerToPrimary,
        ]
    }

    fn rule_text(self) -> &'static str {
        match self {
            DeepRuleKind::CopyNameToStatus => {
                r#"(induce {:on :g/name :when #{(?i :g/name ?n)} :assert #{(?i :g/status ?n)}})"#
            }
            DeepRuleKind::SetStatusAuto => {
                r#"(induce {:on :g/name :when #{(?i :g/name _)} :assert #{(?i :g/status "auto")}})"#
            }
            DeepRuleKind::CopyPrimaryToLayer => {
                r#"(induce {:on :g/name :when #{(?i :g/name ?n)} :assert #{(?i :g/note ?n :in memory:l0)}})"#
            }
            DeepRuleKind::CopyLayerToPrimary => {
                r#"(induce {:on :g/note :when #{(?i :g/note ?n :in memory:l0)} :assert #{(?i :g/status ?n)}})"#
            }
            DeepRuleKind::DefaultCopyOnName => {
                r#"(induce {:on :g/name :when #{(?i :g/name ?n) (unless (?i :g/status _))} :assert #{(?i :g/status ?n)}})"#
            }
            DeepRuleKind::AnyLayerToPrimary => {
                r#"(induce {:on :g/note :when #{(?i :g/note ?n :in _) (unless (?i :g/status _))} :assert #{(?i :g/status ?n)}})"#
            }
        }
    }

    fn target(self) -> (usize, &'static str) {
        match self {
            DeepRuleKind::CopyPrimaryToLayer => (1, "app.g/note"),
            _ => (0, "app.g/status"),
        }
    }
}

async fn apply_doc(
    stack: &Stack,
    env: &FaultyEnv<Peer<NativeSpace, Session>>,
    text: &str,
) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let claims = check(&analyzer, DEEP_CLAIMS);
    analyzer.applied(&claims);
    let checked = check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        bail!("notation refused `{text}`: {refused:?}");
    }
    let (tx, _) = stage(stack.transaction(), &analyzer, &checked, env).await?;
    tx.commit().publish().perform(env).await?;
    stack.primary().refresh(env).await?;
    Ok(())
}

/// Read the SINGLE elected value for `attr` on `entity` in `layer` (as a user query does!).
async fn read_elected(
    stack: &Stack,
    env: &FaultyEnv<Peer<NativeSpace, Session>>,
    layer: usize,
    attr: &str,
    entity: usize,
) -> Result<Option<String>> {
    let mut terms = Parameters::new();
    terms.insert(
        "this".into(),
        Term::Constant(Value::Entity(format!("doc:{entity}").parse()?)),
    );
    terms.insert("v".into(), Term::var("v"));
    let layer_ent = layer_entity(layer).unwrap_or_else(dialog_corpus::memory_layer);
    let predicate = serde_json::from_value(json!({
        "with": {
            "v": {
                "the": attr,
                "as": "text:",
                "cardinality": "one",
                "in": layer_ent.to_string()
            }
        }
    }))?;
    let query = ConceptQuery { predicate, terms };
    let rows = stack.query().select(query).perform(env).try_vec().await?;
    if rows.is_empty() {
        return Ok(None);
    }
    for row in rows {
        if let Ok(s) = row.get::<String>("v") {
            return Ok(Some(s));
        }
    }
    Ok(None)
}

async fn read_raw(
    stack: &Stack,
    env: &FaultyEnv<Peer<NativeSpace, Session>>,
    layer: usize,
    attr: &str,
    entity: usize,
) -> Result<BTreeSet<String>> {
    let the = Term::<QueryRelation>::from(QueryRelation::from(attr.parse::<Relation>()?));
    let layer_ent = layer_entity(layer).unwrap_or_else(dialog_corpus::memory_layer);
    let query = AttributeQuery::from(
        the.of(Term::<Entity>::Constant(Value::Entity(
            format!("doc:{entity}").parse()?,
        )))
        .is(Term::<String>::var("v")),
    )
    .with_layer(Term::Constant(Value::Entity(layer_ent)));
    let claims = stack.query().select(query).perform(env).try_vec().await?;
    Ok(claims
        .into_iter()
        .filter_map(|c| match c.is {
            Value::String(s) => Some(s),
            _ => None,
        })
        .collect())
}

#[derive(Debug, Clone)]
enum DeepRuleStep {
    Trigger {
        replica: usize,
        entity: usize,
        tag: usize,
    },
    HumanEdit {
        replica: usize,
        entity: usize,
        tag: usize,
    },
    HumanDelete {
        replica: usize,
        entity: usize,
    },
    Unrelated {
        replica: usize,
        entity: usize,
        tag: usize,
    },
    /// Commit directly through `Branch` via `dialog_notation::apply` (not `Stack`).
    BranchApplyOther {
        replica: usize,
        entity: usize,
        tag: usize,
    },
    Sync {
        replica: usize,
        dl: DlMode,
    },
    PlainPull {
        replica: usize,
        dl: DlMode,
    },
    ToggleOffline {
        replica: usize,
    },
    Reopen {
        replica: usize,
    },
}

async fn run_deep_rule(
    seed: u64,
    kind: DeepRuleKind,
    n_replicas: usize,
    steps: &[DeepRuleStep],
) -> Result<()> {
    let entities = 2;
    let mut cluster = Cluster::new(seed, n_replicas, true).await?;

    let install = format!("{DEEP_CLAIMS}\n{}", kind.rule_text());
    apply_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        &install,
    )
    .await?;
    cluster.replicas[0]
        .stack
        .sync(Download::Everything)
        .perform(&cluster.replicas[0].env)
        .await?;
    for idx in 1..n_replicas {
        cluster.replicas[idx]
            .stack
            .sync(Download::MinimalRanges)
            .perform(&cluster.replicas[idx].env)
            .await?;
    }

    let (target_layer, target_attr) = kind.target();

    let mut seq = 0usize;
    let mut trig_seen = vec![vec![BTreeSet::<usize>::new(); entities]; n_replicas];
    let mut remote_trig_seen = vec![BTreeSet::<usize>::new(); entities];
    let mut all_trigs = vec![BTreeSet::<usize>::new(); entities];

    // Track human edits/deletes causally too so concurrent human edits on different
    // replicas are recognized as valid concurrent winners (not falsely flagged as undone).
    let mut edit_seen = vec![vec![BTreeSet::<usize>::new(); entities]; n_replicas];
    let mut remote_edit_seen = vec![BTreeSet::<usize>::new(); entities];
    let mut all_edits = vec![BTreeSet::<usize>::new(); entities];

    // If a human edit happened after all triggers AND all prior human edits/deletes:
    let mut sole_human_edit: Vec<Option<String>> = vec![None; entities];
    // Set of human edits that happened after all triggers (so at least one MUST win, NEVER auto/trig!).
    let mut post_trigger_human_edits: Vec<BTreeSet<String>> = vec![BTreeSet::new(); entities];
    // If a human deleted all target values after all triggers AND all prior edits, and local delete left empty:
    let mut sole_human_delete: Vec<bool> = vec![false; entities];
    let mut expected_other: Vec<BTreeSet<String>> = vec![BTreeSet::new(); entities];

    for step in steps {
        seq += 1;
        match *step {
            DeepRuleStep::Trigger {
                replica,
                entity,
                tag,
            } => {
                let val = format!("trig-{tag}-{seq}");
                let doc = match kind {
                    DeepRuleKind::CopyLayerToPrimary | DeepRuleKind::AnyLayerToPrimary => {
                        format!(r#"(assert (doc:{entity} :g/note "{val}" :in memory:l0))"#)
                    }
                    _ => format!(r#"(assert (doc:{entity} :g/name "{val}"))"#),
                };
                let r = &cluster.replicas[replica];
                if apply_doc(&r.stack, &r.env, &doc).await.is_ok() {
                    trig_seen[replica][entity].insert(seq);
                    all_trigs[entity].insert(seq);
                    sole_human_edit[entity] = None;
                    post_trigger_human_edits[entity].clear();
                    sole_human_delete[entity] = false;
                }
            }
            DeepRuleStep::HumanEdit {
                replica,
                entity,
                tag,
            } => {
                let hval = format!("human-{tag}-{seq}");
                let doc = match target_layer {
                    1 => format!(r#"(assert (doc:{entity} :g/note "{hval}" :in memory:l0))"#),
                    _ => format!(r#"(assert (doc:{entity} :g/status "{hval}"))"#),
                };
                let r = &cluster.replicas[replica];
                if apply_doc(&r.stack, &r.env, &doc).await.is_ok() {
                    let elected = read_elected(&r.stack, &r.env, target_layer, target_attr, entity)
                        .await
                        .ok()
                        .flatten();
                    let saw_all_trigs = trig_seen[replica][entity] == all_trigs[entity];
                    let saw_all_edits = edit_seen[replica][entity] == all_edits[entity];
                    edit_seen[replica][entity].insert(seq);
                    all_edits[entity].insert(seq);
                    if elected.as_deref() == Some(hval.as_str()) {
                        if saw_all_trigs {
                            if saw_all_edits {
                                sole_human_edit[entity] = Some(hval.clone());
                                post_trigger_human_edits[entity].clear();
                            } else {
                                sole_human_edit[entity] = None;
                            }
                            post_trigger_human_edits[entity].insert(hval);
                        } else {
                            sole_human_edit[entity] = None;
                            post_trigger_human_edits[entity].clear();
                        }
                        sole_human_delete[entity] = false;
                    }
                }
            }
            DeepRuleStep::HumanDelete { replica, entity } => {
                let r = &cluster.replicas[replica];
                let raw = read_raw(&r.stack, &r.env, target_layer, target_attr, entity)
                    .await
                    .unwrap_or_default();
                if raw.is_empty() {
                    continue;
                }
                let mut doc = String::new();
                for v in &raw {
                    let line = match target_layer {
                        1 => format!(r#"(retract (doc:{entity} :g/note "{v}" :in memory:l0))"#),
                        _ => format!(r#"(retract (doc:{entity} :g/status "{v}"))"#),
                    };
                    doc.push_str(&line);
                    doc.push('\n');
                }
                if apply_doc(&r.stack, &r.env, &doc).await.is_ok() {
                    let after = read_raw(&r.stack, &r.env, target_layer, target_attr, entity)
                        .await
                        .unwrap_or_default();
                    let saw_all_trigs = trig_seen[replica][entity] == all_trigs[entity];
                    let saw_all_edits = edit_seen[replica][entity] == all_edits[entity];
                    edit_seen[replica][entity].insert(seq);
                    all_edits[entity].insert(seq);
                    sole_human_edit[entity] = None;
                    if saw_all_edits {
                        post_trigger_human_edits[entity].clear();
                    }
                    sole_human_delete[entity] = after.is_empty() && saw_all_trigs && saw_all_edits;
                }
            }
            DeepRuleStep::Unrelated {
                replica,
                entity,
                tag,
            } => {
                let oval = format!("other-{tag}-{seq}");
                let doc = format!(r#"(assert (doc:{entity} :g/other* "{oval}"))"#);
                let r = &cluster.replicas[replica];
                if apply_doc(&r.stack, &r.env, &doc).await.is_ok() {
                    expected_other[entity].insert(oval);
                }
            }
            DeepRuleStep::BranchApplyOther {
                replica,
                entity,
                tag,
            } => {
                let oval = format!("bother-{tag}-{seq}");
                let doc = format!(r#"(assert (doc:{entity} :g/other* "{oval}"))"#);
                let r = &cluster.replicas[replica];
                let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
                let claims = check(&analyzer, DEEP_CLAIMS);
                analyzer.applied(&claims);
                let checked = check(&analyzer, &doc);
                if apply(&mut analyzer, r.stack.primary(), &checked, &r.env)
                    .await
                    .is_ok()
                {
                    expected_other[entity].insert(oval);
                }
            }
            DeepRuleStep::Sync { replica, dl } => {
                let r = &cluster.replicas[replica];
                if r.stack.sync(dl.to_download()).perform(&r.env).await.is_ok() {
                    for e in 0..entities {
                        let m_t: BTreeSet<usize> = trig_seen[replica][e]
                            .union(&remote_trig_seen[e])
                            .copied()
                            .collect();
                        trig_seen[replica][e] = m_t.clone();
                        remote_trig_seen[e] = m_t;
                        let m_e: BTreeSet<usize> = edit_seen[replica][e]
                            .union(&remote_edit_seen[e])
                            .copied()
                            .collect();
                        edit_seen[replica][e] = m_e.clone();
                        remote_edit_seen[e] = m_e;
                    }
                }
            }
            DeepRuleStep::PlainPull { replica, dl } => {
                let r = &cluster.replicas[replica];
                if r.stack
                    .primary()
                    .pull(dl.to_download())
                    .perform(&r.env)
                    .await
                    .is_ok()
                {
                    let _ = r.stack.primary().refresh(&r.env).await;
                    for e in 0..entities {
                        trig_seen[replica][e].extend(&remote_trig_seen[e]);
                        edit_seen[replica][e].extend(&remote_edit_seen[e]);
                    }
                }
            }
            DeepRuleStep::ToggleOffline { replica } => {
                let cur = cluster.replicas[replica].offline.load(Ordering::SeqCst);
                cluster.replicas[replica]
                    .offline
                    .store(!cur, Ordering::SeqCst);
            }
            DeepRuleStep::Reopen { replica } => {
                cluster.reopen(replica).await?;
            }
        }
    }

    cluster.converge().await?;
    // Wake induction on EVERY replica with an unrelated commit, then converge again!
    for idx in 0..n_replicas {
        let oval = format!("wake-{idx}");
        let doc = format!(r#"(assert (doc:0 :g/other* "{oval}"))"#);
        apply_doc(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            &doc,
        )
        .await?;
        expected_other[0].insert(oval);
    }
    cluster.converge().await?;
    for idx in 0..n_replicas {
        cluster.reopen(idx).await?;
    }

    let mut elected_all = Vec::new();
    let mut raw_all = Vec::new();
    for idx in 0..n_replicas {
        let r = &cluster.replicas[idx];
        let mut r_elected = Vec::new();
        let mut r_raw = Vec::new();
        for e in 0..entities {
            let elected = read_elected(&r.stack, &r.env, target_layer, target_attr, e).await?;
            let raw = read_raw(&r.stack, &r.env, target_layer, target_attr, e).await?;
            let others = read_raw(&r.stack, &r.env, 0, "app.g/other", e).await?;

            for want in &expected_other[e] {
                ensure!(
                    others.contains(want),
                    "[{kind:?}] r{idx} doc:{e} LOST unrelated fact {want:?} (holds {others:?})"
                );
            }
            if let Some(ref hval) = sole_human_edit[e] {
                ensure!(
                    elected.as_deref() == Some(hval.as_str()),
                    "[{kind:?}] r{idx} doc:{e} SOLE HUMAN EDIT {hval:?} WAS UNDONE! elected={elected:?} raw={raw:?}"
                );
            } else if !post_trigger_human_edits[e].is_empty()
                && let Some(ref v) = elected
            {
                ensure!(
                    v.starts_with("human-"),
                    "[{kind:?}] r{idx} doc:{e} HUMAN EDITS {:?} WERE OVERWRITTEN BY RULE! elected={elected:?} raw={raw:?}",
                    post_trigger_human_edits[e]
                );
            }
            if sole_human_delete[e] {
                ensure!(
                    elected.is_none() && raw.is_empty(),
                    "[{kind:?}] r{idx} doc:{e} HUMAN DELETION WAS UNDONE! elected={elected:?} raw={raw:?}"
                );
            }
            r_elected.push(elected);
            r_raw.push(raw);
        }
        elected_all.push(r_elected);
        raw_all.push(r_raw);
    }

    for idx in 1..n_replicas {
        ensure!(
            elected_all[idx] == elected_all[0],
            "[{kind:?}] ELECTED DIVERGENCE r0={:?} vs r{idx}={:?}",
            elected_all[0],
            elected_all[idx]
        );
        ensure!(
            raw_all[idx] == raw_all[0],
            "[{kind:?}] RAW DIVERGENCE r0={:?} vs r{idx}={:?}",
            raw_all[0],
            raw_all[idx]
        );
    }

    Ok(())
}

fn gen_deep_rule_steps(rng: &mut Rng, n_replicas: usize, len: usize) -> Vec<DeepRuleStep> {
    (0..len)
        .map(|_| {
            let replica = rng.below(n_replicas);
            let entity = rng.below(2);
            let tag = rng.below(5);
            let dl = DlMode::from_idx(rng.below(4));
            match rng.below(18) {
                0..=2 => DeepRuleStep::Trigger {
                    replica,
                    entity,
                    tag,
                },
                3..=5 => DeepRuleStep::HumanEdit {
                    replica,
                    entity,
                    tag,
                },
                6..=7 => DeepRuleStep::HumanDelete { replica, entity },
                8..=9 => DeepRuleStep::Unrelated {
                    replica,
                    entity,
                    tag,
                },
                10 => DeepRuleStep::BranchApplyOther {
                    replica,
                    entity,
                    tag,
                },
                11..=13 => DeepRuleStep::Sync { replica, dl },
                14 => DeepRuleStep::PlainPull { replica, dl },
                15 => DeepRuleStep::ToggleOffline { replica },
                _ => DeepRuleStep::Reopen { replica },
            }
        })
        .collect()
}

#[tokio::test]
async fn fuzz_elected_rules_and_owed_effects() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 4000);
    let runs = env_u64("FUZZ_RUNS", 10);
    let mut failures = Vec::new();

    for kind in DeepRuleKind::all() {
        for n_replicas in [2usize, 3] {
            for i in 0..runs {
                let seed = base_seed + i * 29 + n_replicas as u64;
                let mut rng = Rng::new(seed);
                let steps = gen_deep_rule_steps(&mut rng, n_replicas, 16);
                if let Err(err) = run_deep_rule(seed, kind, n_replicas, &steps).await {
                    eprintln!("FAIL [deep-rules/{kind:?}] n={n_replicas} seed={seed}: {err}");
                    let (mut minimal, mut min_err) = (steps, err);
                    'shrink: loop {
                        for at in 0..minimal.len() {
                            let mut fewer = minimal.clone();
                            fewer.remove(at);
                            if let Err(e) = run_deep_rule(seed, kind, n_replicas, &fewer).await {
                                minimal = fewer;
                                min_err = e;
                                continue 'shrink;
                            }
                        }
                        break;
                    }
                    eprintln!(
                        "SHRUNK [deep-rules/{kind:?}] n={n_replicas} seed={seed} ({} steps): {min_err}\n  steps: {minimal:#?}",
                        minimal.len()
                    );
                    failures.push(format!("{kind:?} n={n_replicas} seed={seed}: {min_err}"));
                    break;
                }
            }
        }
    }

    eprintln!(
        "SUMMARY [fuzz_elected_rules_and_owed_effects]: base_seed={base_seed} runs={runs} failures={}",
        failures.len()
    );
    ensure!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    Ok(())
}

// Deep Test 2: Multi-leaf trees (160 background entities across primary + durable layers)
// with cold partial replicas, retractions, replacements, spilled blobs, offline & reopen.

#[tokio::test]
async fn fuzz_multileaf_cold_replicas() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 5000);
    let runs = env_u64("FUZZ_RUNS", 6);
    let mut failures = Vec::new();

    for i in 0..runs {
        let seed = base_seed + i * 37;
        let mut rng = Rng::new(seed);
        let n_replicas = 3;
        let mut cluster = Cluster::new(seed, n_replicas, true).await?;

        // Seed 160 entities across primary + memory:l0 + memory:l1 so trees split into many leaves!
        let mut bg = Changes::new();
        for e in 0..160usize {
            let ent: Entity = format!("bg:{e:04}").parse()?;
            let pad = format!("pad-{e:04}-{}", "a".repeat(220));
            bg.associate(
                "doc/title".parse()?,
                ent.clone(),
                Value::String(pad.clone()),
                Cardinality::One,
            );
            bg.associate_in(
                LAYERS[0].parse()?,
                "doc/title".parse()?,
                ent.clone(),
                Value::String(pad.clone()),
                Cardinality::One,
            );
            bg.associate_in(
                LAYERS[1].parse()?,
                "doc/tag".parse()?,
                ent,
                Value::String(pad),
                Cardinality::Many,
            );
        }
        cluster.replicas[0]
            .stack
            .transaction()
            .integrate(bg)
            .commit()
            .publish()
            .perform(&cluster.replicas[0].env)
            .await?;
        cluster.replicas[0]
            .stack
            .sync(Download::Everything)
            .perform(&cluster.replicas[0].env)
            .await?;

        // Replicas 1 and 2 adopt with MinimalRanges (so they are genuinely COLD over 160 entities!).
        for idx in 1..n_replicas {
            cluster.replicas[idx]
                .stack
                .sync(Download::MinimalRanges)
                .perform(&cluster.replicas[idx].env)
                .await?;
        }

        // Track 8 target entities scattered across the keyspace (bg:0005, bg:0025, ..., bg:0145)
        let targets: Vec<usize> = (0..8).map(|k| k * 20 + 5).collect();
        let mut expected_tags: BTreeMap<(usize, usize), BTreeSet<String>> = BTreeMap::new();
        let mut retracted_tags: BTreeMap<(usize, usize), BTreeSet<String>> = BTreeMap::new();
        let mut trace = Vec::new();

        for step in 0..24usize {
            let r_idx = rng.below(n_replicas);
            let layer = rng.below(3);
            let t_idx = rng.below(targets.len());
            let ent_num = targets[t_idx];
            let ent: Entity = format!("bg:{ent_num:04}").parse()?;
            let dl = DlMode::from_idx(rng.below(4));

            match rng.below(10) {
                0..=2 => {
                    // Add unique Many tag (sometimes a spilled 5KB blob!)
                    let val_str = if rng.below(4) == 0 {
                        format!("blob-r{r_idx}-s{step}-{}", "q".repeat(4800))
                    } else {
                        format!("tag-r{r_idx}-s{step}")
                    };
                    let mut ch = Changes::new();
                    match layer_entity(layer) {
                        Some(l) => ch.associate_in(
                            l,
                            "doc/tag".parse()?,
                            ent,
                            Value::String(val_str.clone()),
                            Cardinality::Many,
                        ),
                        None => ch.associate(
                            "doc/tag".parse()?,
                            ent,
                            Value::String(val_str.clone()),
                            Cardinality::Many,
                        ),
                    }
                    let r = &cluster.replicas[r_idx];
                    if r.stack
                        .transaction()
                        .integrate(ch)
                        .commit()
                        .publish()
                        .perform(&r.env)
                        .await
                        .is_ok()
                    {
                        expected_tags
                            .entry((layer, ent_num))
                            .or_default()
                            .insert(val_str);
                        trace.push(format!("r{r_idx} add l{layer} bg:{ent_num:04} s{step}"));
                    }
                }
                3..=4 => {
                    // Replace One title on a background entity (forces leaf edits across split leaves!)
                    let val_str = format!("title-r{r_idx}-s{step}");
                    let mut ch = Changes::new();
                    match layer_entity(layer) {
                        Some(l) => ch.associate_in(
                            l,
                            "doc/title".parse()?,
                            ent,
                            Value::String(val_str),
                            Cardinality::One,
                        ),
                        None => ch.associate(
                            "doc/title".parse()?,
                            ent,
                            Value::String(val_str),
                            Cardinality::One,
                        ),
                    }
                    let r = &cluster.replicas[r_idx];
                    let _ = r
                        .stack
                        .transaction()
                        .integrate(ch)
                        .commit()
                        .publish()
                        .perform(&r.env)
                        .await;
                    trace.push(format!("r{r_idx} replace l{layer} bg:{ent_num:04} s{step}"));
                }
                5 => {
                    // Retract one existing tag visible on this replica
                    let r = &cluster.replicas[r_idx];
                    let the = Term::<QueryRelation>::from(QueryRelation::from(
                        "doc/tag".parse::<Relation>()?,
                    ));
                    let layer_ent = layer_entity(layer).unwrap_or_else(dialog_corpus::memory_layer);
                    let query = AttributeQuery::from(
                        the.of(Term::<Entity>::Constant(Value::Entity(ent.clone())))
                            .is(Term::<String>::var("v")),
                    )
                    .with_layer(Term::Constant(Value::Entity(layer_ent)));
                    if let Ok(claims) = r
                        .stack
                        .query()
                        .select(query)
                        .perform(&r.env)
                        .try_vec()
                        .await
                        && let Some(first) = claims.into_iter().find_map(|c| match c.is {
                            Value::String(s) if s.starts_with("tag-") || s.starts_with("blob-") => {
                                Some(s)
                            }
                            _ => None,
                        })
                    {
                        let mut ch = Changes::new();
                        match layer_entity(layer) {
                            Some(l) => ch.dissociate_in(
                                l,
                                "doc/tag".parse()?,
                                ent,
                                Value::String(first.clone()),
                            ),
                            None => {
                                ch.dissociate("doc/tag".parse()?, ent, Value::String(first.clone()))
                            }
                        }
                        if r.stack
                            .transaction()
                            .integrate(ch)
                            .commit()
                            .publish()
                            .perform(&r.env)
                            .await
                            .is_ok()
                        {
                            expected_tags
                                .entry((layer, ent_num))
                                .or_default()
                                .remove(&first);
                            retracted_tags
                                .entry((layer, ent_num))
                                .or_default()
                                .insert(first);
                            trace
                                .push(format!("r{r_idx} retract l{layer} bg:{ent_num:04} s{step}"));
                        }
                    }
                }
                6..=7 => {
                    let r = &cluster.replicas[r_idx];
                    let ok = r.stack.sync(dl.to_download()).perform(&r.env).await.is_ok();
                    trace.push(format!("r{r_idx} sync({dl:?})={ok}"));
                }
                8 => {
                    let cur = cluster.replicas[r_idx].offline.load(Ordering::SeqCst);
                    cluster.replicas[r_idx]
                        .offline
                        .store(!cur, Ordering::SeqCst);
                    trace.push(format!("r{r_idx} offline={}", !cur));
                }
                _ => {
                    cluster.reopen(r_idx).await?;
                    trace.push(format!("r{r_idx} reopen"));
                }
            }
        }

        cluster.converge().await?;
        for idx in 0..n_replicas {
            cluster.reopen(idx).await?;
        }

        // Check every target entity across all 3 layers on all 3 replicas!
        let mut all_snaps = Vec::new();
        for idx in 0..n_replicas {
            let r = &cluster.replicas[idx];
            let mut snap = BTreeMap::new();
            for layer in 0..3 {
                let layer_ent = layer_entity(layer).unwrap_or_else(dialog_corpus::memory_layer);
                for &ent_num in &targets {
                    let ent: Entity = format!("bg:{ent_num:04}").parse()?;
                    let the = Term::<QueryRelation>::from(QueryRelation::from(
                        "doc/tag".parse::<Relation>()?,
                    ));
                    let query = AttributeQuery::from(
                        the.of(Term::<Entity>::Constant(Value::Entity(ent)))
                            .is(Term::<String>::var("v")),
                    )
                    .with_layer(Term::Constant(Value::Entity(layer_ent.clone())));
                    let claims = r
                        .stack
                        .query()
                        .select(query)
                        .perform(&r.env)
                        .try_vec()
                        .await?;
                    let vals: BTreeSet<String> = claims
                        .into_iter()
                        .filter_map(|c| match c.is {
                            Value::String(s) => Some(s),
                            _ => None,
                        })
                        .collect();
                    if let Some(wants) = expected_tags.get(&(layer, ent_num)) {
                        for w in wants {
                            if !vals.contains(w) {
                                failures.push(format!(
                                    "seed={seed} r{idx} l{layer} bg:{ent_num:04} LOST tag {}.. trace={trace:?}",
                                    &w[..w.len().min(20)]
                                ));
                            }
                        }
                    }
                    if let Some(gone) = retracted_tags.get(&(layer, ent_num)) {
                        for g in gone {
                            if vals.contains(g) {
                                failures.push(format!(
                                    "seed={seed} r{idx} l{layer} bg:{ent_num:04} RESURRECTED tag {}.. trace={trace:?}",
                                    &g[..g.len().min(20)]
                                ));
                            }
                        }
                    }
                    snap.insert((layer, ent_num), vals);
                }
            }
            all_snaps.push(snap);
        }
        for idx in 1..n_replicas {
            if all_snaps[idx] != all_snaps[0] {
                failures.push(format!(
                    "seed={seed} MULTILEAF DIVERGENCE between r0 and r{idx} trace={trace:?}"
                ));
            }
        }
    }

    eprintln!(
        "SUMMARY [fuzz_multileaf_cold_replicas]: base_seed={base_seed} runs={runs} failures={}",
        failures.len()
    );
    ensure!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    Ok(())
}

// Deep Test 3: Two remotes (3 replicas bridged across 2 remotes) + concurrent dynamic layer declarations.

#[tokio::test]
async fn fuzz_two_remotes_and_dynamic_layers() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 6000);
    let runs = env_u64("FUZZ_RUNS", 8);
    let mut failures = Vec::new();

    for i in 0..runs {
        let seed = base_seed + i * 41;
        let mut rng = Rng::new(seed);
        let root = tempfile::tempdir()?;
        let remote_dir = tempfile::tempdir()?;

        let mut peer_seeds = Vec::new();
        let mut homes = Vec::new();
        let mut opened = Vec::new();
        for idx in 0..3usize {
            let own_val = seed.wrapping_mul(193).wrapping_add(idx as u64 + 1);
            let own = Seed::new(own_val);
            let home = root.path().join(format!("r{idx}"));
            opened.push(open_fs_peer(&own, &home).await?);
            peer_seeds.push(own_val);
            homes.push(home);
        }

        let (owner_session, owner_profile) = &opened[0];
        let source = owner_profile
            .space(format!("two-rem-{seed}-{i}"))
            .create()
            .perform(owner_session)
            .await?;
        let source_did = source.did();

        // Create TWO distinct remotes serving the same repository!
        let mut addresses = Vec::new();
        let remote_dids: [Did; 2] = [
            "did:web:remote0.test".parse()?,
            "did:web:remote1.test".parse()?,
        ];
        for rem in 0..2 {
            let loc = Location::new(
                Directory::At(remote_dir.path().to_string_lossy().into_owned()),
                format!("rem-{seed}-{i}-{rem}"),
            );
            let site = FileSystem::open(&loc).await?;
            source_did
                .clone()
                .credential()
                .key("self")
                .save(Credential::Signer(source.credential().clone()))
                .perform(&site)
                .await?;
            addresses.push(SiteAddress::Fs(FsAddress::new(loc)));
        }

        let mut grants = Vec::new();
        for (_, profile) in &opened {
            grants.push(
                source
                    .access()
                    .claim(&source)
                    .delegate(profile.did())
                    .perform(owner_session)
                    .await?,
            );
        }

        // Topology: r0 tracks remote0; r1 tracks BOTH remote0 & remote1; r2 tracks remote1.
        let mut replicas = Vec::new();
        for (idx, (((session, profile), grant), (own_seed, home))) in opened
            .into_iter()
            .zip(grants)
            .zip(peer_seeds.into_iter().zip(homes))
            .enumerate()
        {
            let offline = Arc::new(AtomicBool::new(false));
            let env = FaultyEnv::new(session, offline.clone());
            profile.access().save(grant).perform(&env).await?;
            let mut origins = Vec::new();
            for rem in 0..2 {
                let cname = format!("remote{rem}");
                contact(&remote_dids[rem])
                    .add_address(addresses[rem].clone())
                    .name(&cname)
                    .perform(&env)
                    .await?;
                origins.push(
                    contact(cname.as_str())
                        .connect()
                        .repository(source_did.clone())
                        .open()
                        .perform(&env)
                        .await?,
                );
            }
            let space_name = format!("sp2-{seed}-{i}-{idx}");
            let repo = profile
                .space(space_name.clone())
                .open()
                .perform(&env)
                .await?;
            let branch = repo.branch("main").open().perform(&env).await?;
            match idx {
                0 => {
                    let t0 = origins[0].branch("main").open().perform(&env).await?;
                    branch.set_upstream(t0).perform(&env).await?;
                }
                1 => {
                    let t0 = origins[0].branch("main").open().perform(&env).await?;
                    let t1 = origins[1].branch("main").open().perform(&env).await?;
                    branch.set_upstream(t0).perform(&env).await?;
                    branch.set_upstream(t1).perform(&env).await?;
                }
                _ => {
                    let t1 = origins[1].branch("main").open().perform(&env).await?;
                    branch.set_upstream(t1).perform(&env).await?;
                }
            }
            // Every replica declares `memory:dyn0` CONCURRENTLY on its own before syncing!
            branch
                .transaction()
                .assert(LayerDeclaration::new(
                    "memory:dyn0".parse()?,
                    LayerType::Branch,
                ))
                .commit()
                .publish()
                .perform(&env)
                .await?;
            branch.refresh(&env).await?;
            let stack = branch.stack().perform(&env).await?;
            replicas.push(Node {
                seed_val: own_seed,
                home,
                space_name,
                offline,
                env,
                stack,
                _origins: origins,
            });
        }

        let dyn_layer: Entity = "memory:dyn0".parse()?;
        let mut expected = BTreeSet::new();
        let mut trace = Vec::new();

        for step in 0..16usize {
            let r_idx = rng.below(3);
            let dl = DlMode::from_idx(rng.below(4));
            match rng.below(7) {
                0..=2 => {
                    let note = format!("m-r{r_idx}-s{step}");
                    let mut ch = Changes::new();
                    ch.associate_in(
                        dyn_layer.clone(),
                        "doc/tag".parse()?,
                        "doc:0".parse()?,
                        Value::String(note.clone()),
                        Cardinality::Many,
                    );
                    let r = &replicas[r_idx];
                    if r.stack
                        .transaction()
                        .integrate(ch)
                        .commit()
                        .publish()
                        .perform(&r.env)
                        .await
                        .is_ok()
                    {
                        expected.insert(note);
                        trace.push(format!("r{r_idx} write s{step}"));
                    }
                }
                3..=5 => {
                    let r = &replicas[r_idx];
                    let ok = r.stack.sync(dl.to_download()).perform(&r.env).await.is_ok();
                    trace.push(format!("r{r_idx} sync({dl:?})={ok}"));
                }
                _ => {
                    let cur = replicas[r_idx].offline.load(Ordering::SeqCst);
                    replicas[r_idx].offline.store(!cur, Ordering::SeqCst);
                    trace.push(format!("r{r_idx} offline={}", !cur));
                }
            }
        }

        for r in &replicas {
            r.offline.store(false, Ordering::SeqCst);
        }
        // Converge across the bridge r0 <-> rem0 <-> r1 <-> rem1 <-> r2
        for _ in 0..6 {
            for r_idx in [0, 1, 2, 1, 0] {
                let r = &replicas[r_idx];
                r.stack
                    .sync(Download::Everything)
                    .perform(&r.env)
                    .await
                    .with_context(|| format!("two-remotes converge seed={seed} r{r_idx}"))?;
            }
        }

        for (r_idx, r) in replicas.iter().enumerate() {
            let the =
                Term::<QueryRelation>::from(QueryRelation::from("doc/tag".parse::<Relation>()?));
            let query = AttributeQuery::from(
                the.of(Term::<Entity>::Constant(Value::Entity("doc:0".parse()?)))
                    .is(Term::<String>::var("v")),
            )
            .with_layer(Term::Constant(Value::Entity(dyn_layer.clone())));
            let claims = r
                .stack
                .query()
                .select(query)
                .perform(&r.env)
                .try_vec()
                .await?;
            let held: BTreeSet<String> = claims
                .into_iter()
                .filter_map(|c| match c.is {
                    Value::String(s) => Some(s),
                    _ => None,
                })
                .collect();
            for want in &expected {
                if !held.contains(want) {
                    failures.push(format!(
                        "seed={seed} r{r_idx} LOST {want:?} in memory:dyn0 (held={held:?}) trace={trace:?}"
                    ));
                }
            }
        }
    }

    eprintln!(
        "SUMMARY [fuzz_two_remotes_and_dynamic_layers]: base_seed={base_seed} runs={runs} failures={}",
        failures.len()
    );
    ensure!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    Ok(())
}
