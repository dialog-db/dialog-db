//! Randomized multi-replica data-loss fuzzers against a causal model.
//!
//! Run all fuzzers (printing seeds):
//!   cargo test -p dialog-notation --test data_loss_fuzz -- --nocapture
//!
//! Override seed / program count via environment variables:
//!   FUZZ_SEED=42 FUZZ_RUNS=50 cargo test -p dialog-notation --test data_loss_fuzz -- --nocapture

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
use dialog_notation::{Analyzer, stage};
use dialog_peer::helpers::{Seed, onboard, test_grant, test_state, test_system};
use dialog_peer::{Peer, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, Term};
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
use futures_util::future::{Either, select};
use tempfile::TempDir;
use tokio::sync::Notify;

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x517cc1b727220a95)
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

struct ReplicaNode {
    seed_val: u64,
    home: PathBuf,
    space_name: String,
    offline: Arc<AtomicBool>,
    env: FaultyEnv<Peer<NativeSpace, Session>>,
    stack: Stack,
    _origin: ConnectedReplica,
}

struct FsCluster {
    _root: TempDir,
    _remote_dir: TempDir,
    remote_address: SiteAddress,
    remote_did: Did,
    source_did: Did,
    replicas: Vec<ReplicaNode>,
}

const DURABLE_LAYERS: [&str; 2] = ["memory:l0", "memory:l1"];

impl FsCluster {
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
            let own_val = seed_val.wrapping_mul(131).wrapping_add(idx as u64 + 1);
            let own = Seed::new(own_val);
            let home = root.path().join(format!("r{idx}"));
            opened.push(open_fs_peer(&own, &home).await?);
            peer_seeds.push(own_val);
            homes.push(home);
        }

        let (owner_session, owner_profile) = &opened[0];
        let source = owner_profile
            .space(format!("source-{seed_val}-{run_id}"))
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
            let grant = source
                .access()
                .claim(&source)
                .delegate(profile.did())
                .perform(owner_session)
                .await?;
            grants.push(grant);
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
            let space_name = format!("space-{seed_val}-{run_id}-{idx}");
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
                    for layer in DURABLE_LAYERS {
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
                    .context("replica adopts initial head")?;
            }
            branch.refresh(&env).await?;
            let stack = branch.stack().perform(&env).await?;
            replicas.push(ReplicaNode {
                seed_val: own_seed,
                home,
                space_name,
                offline,
                env,
                stack,
                _origin: origin,
            });
        }

        Ok(Self {
            _root: root,
            _remote_dir: remote_dir,
            remote_address,
            remote_did,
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

        // Open a completely fresh Peer + NativeSpace from the same directory on disk.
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

        self.replicas[idx] = ReplicaNode {
            seed_val,
            home,
            space_name,
            offline,
            env,
            stack,
            _origin: origin,
        };
        let _ = (&self.remote_address, &self.remote_did);
        Ok(())
    }

    fn set_offline(&self, idx: usize, offline: bool) {
        self.replicas[idx].offline.store(offline, Ordering::SeqCst);
    }

    async fn bring_all_online_and_converge(&mut self) -> Result<()> {
        for r in &self.replicas {
            r.offline.store(false, Ordering::SeqCst);
            r.env.disarm();
        }
        for _round in 0..4 {
            for idx in 0..self.replicas.len() {
                let r = &self.replicas[idx];
                r.stack
                    .sync(Download::Everything)
                    .perform(&r.env)
                    .await
                    .with_context(|| format!("final sync of replica {idx}"))?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DlMode {
    Minimal,
    Queried,
    Operational,
    Ranges,
    Everything,
}

impl DlMode {
    fn to_download(self) -> Download {
        match self {
            DlMode::Minimal => Download::MinimalRanges,
            DlMode::Queried => Download::QueriedRanges,
            DlMode::Operational => Download::Operational,
            DlMode::Ranges => Download::Ranges(vec![vec![0x00]..=vec![0x7f]]),
            DlMode::Everything => Download::Everything,
        }
    }

    fn from_idx(i: usize) -> Self {
        match i % 5 {
            0 => DlMode::Minimal,
            1 => DlMode::Queried,
            2 => DlMode::Operational,
            3 => DlMode::Ranges,
            _ => DlMode::Everything,
        }
    }
}

fn layer_entity(layer: usize) -> Option<Entity> {
    match layer {
        0 => None,
        1 => Some(DURABLE_LAYERS[0].parse().unwrap()),
        _ => Some(DURABLE_LAYERS[1].parse().unwrap()),
    }
}

fn make_value(v: usize) -> Value {
    match v % 6 {
        0 => Value::String("alpha".into()),
        1 => Value::String("beta".into()),
        2 => Value::String("gamma".into()),
        3 => Value::String("delta".into()),
        4 => Value::String(format!("spilled-A-{}", "x".repeat(5000))),
        _ => Value::String(format!("spilled-B-{}", "y".repeat(5000))),
    }
}

fn value_label(val: &Value) -> String {
    match val {
        Value::String(s) if s.len() > 20 => format!("{}..({})", &s[..10], s.len()),
        other => format!("{other:?}"),
    }
}

fn make_entity(e: usize) -> Entity {
    format!("doc:{e}").parse().unwrap()
}

#[derive(Debug, Clone)]
enum LayerStep {
    WriteMany {
        replica: usize,
        layer: usize,
        entity: usize,
        val: usize,
    },
    WriteOne {
        replica: usize,
        layer: usize,
        entity: usize,
        val: usize,
    },
    Retract {
        replica: usize,
        layer: usize,
        entity: usize,
        is_one: bool,
        val: usize,
    },
    MultiLayerWrite {
        replica: usize,
        entity: usize,
        val: usize,
    },
    Sync {
        replica: usize,
        dl: DlMode,
    },
    PlainPull {
        replica: usize,
        dl: DlMode,
    },
    PlainPush {
        replica: usize,
    },
    ToggleOffline {
        replica: usize,
    },
    Reopen {
        replica: usize,
    },
    StopSync {
        replica: usize,
        dl: DlMode,
        kind: StopKind,
        at: u64,
    },
    StopSave {
        replica: usize,
        layer: usize,
        entity: usize,
        val: usize,
        kind: StopKind,
        at: u64,
    },
}

/// Exact causal model for one (layer, entity, attr) cell.
#[derive(Clone, Default, Debug)]
struct CellModel {
    /// Active writes: (val_index, write_id)
    puts: BTreeSet<(usize, usize)>,
    /// Write IDs covered (overwritten or retracted) by a commit that observed them.
    covered: BTreeSet<usize>,
    /// Write IDs that might have been no-ops (e.g. replacing with same value already held).
    maybe: BTreeSet<usize>,
}

impl CellModel {
    fn merge_from(&mut self, other: &CellModel) {
        self.puts.extend(&other.puts);
        self.covered.extend(&other.covered);
        self.maybe.extend(&other.maybe);
    }

    fn live_values(&self, include_maybe: bool) -> BTreeSet<String> {
        self.puts
            .iter()
            .filter(|(_, id)| {
                !self.covered.contains(id) && (include_maybe || !self.maybe.contains(id))
            })
            .map(|(v, _)| value_label(&make_value(*v)))
            .collect()
    }

    fn check_many(&self, observed: &BTreeSet<String>) -> Result<()> {
        let must = self.live_values(false);
        let may = self.live_values(true);
        for v in &must {
            ensure!(
                observed.contains(v),
                "LOST Many value {v}: observed {observed:?}, must hold {must:?}"
            );
        }
        for v in observed {
            ensure!(
                may.contains(v),
                "UNEXPECTED/RESURRECTED Many value {v}: observed {observed:?}, allowed {may:?}"
            );
        }
        Ok(())
    }

    fn check_one(&self, observed: &BTreeSet<String>) -> Result<()> {
        let must = self.live_values(false);
        let may = self.live_values(true);
        if must.is_empty() {
            for v in observed {
                ensure!(
                    may.contains(v),
                    "RESURRECTED One value {v}: observed {observed:?}, allowed {may:?}"
                );
            }
        } else if must.len() == 1 && may.len() == 1 {
            let expected = must.iter().next().unwrap();
            ensure!(
                observed.len() == 1 && observed.contains(expected),
                "WRONG One value: observed {observed:?}, expected sole winner {expected}"
            );
        } else {
            ensure!(
                !observed.is_empty(),
                "LOST One value: observed empty, must elect one of {must:?}"
            );
            for v in observed {
                ensure!(
                    may.contains(v),
                    "STALE/UNEXPECTED One value {v}: observed {observed:?}, allowed {may:?}"
                );
            }
        }
        Ok(())
    }
}

type Key3 = (usize, usize, bool); // (layer, entity, is_one)

#[derive(Clone, Default)]
struct ReplicaModel {
    cells: BTreeMap<Key3, CellModel>,
}

impl ReplicaModel {
    fn cell_mut(&mut self, k: Key3) -> &mut CellModel {
        self.cells.entry(k).or_default()
    }

    fn merge_from(&mut self, other: &ReplicaModel) {
        for (k, c) in &other.cells {
            self.cells.entry(*k).or_default().merge_from(c);
        }
    }
}

async fn read_layer_cell(
    stack: &Stack,
    env: &FaultyEnv<Peer<NativeSpace, Session>>,
    layer: usize,
    entity: usize,
    is_one: bool,
) -> Result<BTreeSet<String>> {
    let attr = if is_one { "doc/title" } else { "doc/tag" };
    let the = Term::<QueryRelation>::from(QueryRelation::from(attr.parse::<Relation>()?));
    let mut query = AttributeQuery::from(
        the.of(Term::<Entity>::Constant(Value::Entity(make_entity(entity))))
            .is(Term::<String>::var("v")),
    );
    if let Some(layer_ent) = layer_entity(layer) {
        query = query.with_layer(Term::Constant(Value::Entity(layer_ent)));
    } else {
        query = query.with_layer(Term::Constant(Value::Entity(dialog_corpus::memory_layer())));
    }
    let claims = stack.query().select(query).perform(env).try_vec().await?;
    let mut out = BTreeSet::new();
    for claim in claims {
        out.insert(value_label(&claim.is));
    }
    Ok(out)
}

async fn read_all_cells(
    stack: &Stack,
    env: &FaultyEnv<Peer<NativeSpace, Session>>,
    entities: usize,
) -> Result<BTreeMap<Key3, BTreeSet<String>>> {
    let mut map = BTreeMap::new();
    for layer in 0..3 {
        for entity in 0..entities {
            for is_one in [false, true] {
                let vals = read_layer_cell(stack, env, layer, entity, is_one).await?;
                if !vals.is_empty() {
                    map.insert((layer, entity, is_one), vals);
                }
            }
        }
    }
    Ok(map)
}

async fn run_layered_program(seed: u64, n_replicas: usize, steps: &[LayerStep]) -> Result<()> {
    let entities = 4;
    let mut cluster = FsCluster::new(seed, n_replicas, true).await?;
    let mut models = vec![ReplicaModel::default(); n_replicas];
    let mut remote_model = ReplicaModel::default();
    let mut next_write_id = 1usize;

    for (step_idx, step) in steps.iter().enumerate() {
        match *step {
            LayerStep::WriteMany {
                replica,
                layer,
                entity,
                val,
            } => {
                let mut changes = Changes::new();
                let (the, of, is) = ("doc/tag".parse()?, make_entity(entity), make_value(val));
                match layer_entity(layer) {
                    Some(l) => changes.associate_in(l, the, of, is, Cardinality::Many),
                    None => changes.associate(the, of, is, Cardinality::Many),
                }
                let r = &cluster.replicas[replica];
                let res = r
                    .stack
                    .transaction()
                    .integrate(changes)
                    .commit()
                    .publish()
                    .perform(&r.env)
                    .await;
                if res.is_ok() {
                    let cell = models[replica].cell_mut((layer, entity, false));
                    cell.puts.insert((val, next_write_id));
                    next_write_id += 1;
                }
            }
            LayerStep::WriteOne {
                replica,
                layer,
                entity,
                val,
            } => {
                let mut changes = Changes::new();
                let (the, of, is) = ("doc/title".parse()?, make_entity(entity), make_value(val));
                match layer_entity(layer) {
                    Some(l) => changes.associate_in(l, the, of, is, Cardinality::One),
                    None => changes.associate(the, of, is, Cardinality::One),
                }
                let r = &cluster.replicas[replica];
                let before = read_layer_cell(&r.stack, &r.env, layer, entity, true)
                    .await
                    .ok();
                let res = r
                    .stack
                    .transaction()
                    .integrate(changes)
                    .commit()
                    .publish()
                    .perform(&r.env)
                    .await;
                if res.is_ok() {
                    let cell = models[replica].cell_mut((layer, entity, true));
                    let all_known: Vec<usize> = cell.puts.iter().map(|(_, id)| *id).collect();
                    let label = value_label(&make_value(val));
                    let already_held = before.as_ref().is_some_and(|b| b.contains(&label));
                    if !already_held {
                        cell.covered.extend(all_known);
                    } else {
                        // Replacement with already-elected value may be a no-op or cover others.
                        for (v, id) in cell.puts.clone() {
                            if value_label(&make_value(v)) != label {
                                cell.covered.insert(id);
                            }
                        }
                        cell.maybe.insert(next_write_id);
                    }
                    cell.puts.insert((val, next_write_id));
                    next_write_id += 1;
                }
            }
            LayerStep::Retract {
                replica,
                layer,
                entity,
                is_one,
                val,
            } => {
                let mut changes = Changes::new();
                let attr = if is_one { "doc/title" } else { "doc/tag" };
                let (the, of, is) = (attr.parse()?, make_entity(entity), make_value(val));
                match layer_entity(layer) {
                    Some(l) => changes.dissociate_in(l, the, of, is),
                    None => changes.dissociate(the, of, is),
                }
                let r = &cluster.replicas[replica];
                let res = r
                    .stack
                    .transaction()
                    .integrate(changes)
                    .commit()
                    .publish()
                    .perform(&r.env)
                    .await;
                if res.is_ok() {
                    let cell = models[replica].cell_mut((layer, entity, is_one));
                    let target = value_label(&make_value(val));
                    let gone: Vec<usize> = cell
                        .puts
                        .iter()
                        .filter(|(v, _)| value_label(&make_value(*v)) == target)
                        .map(|(_, id)| *id)
                        .collect();
                    cell.covered.extend(gone);
                }
            }
            LayerStep::MultiLayerWrite {
                replica,
                entity,
                val,
            } => {
                let mut changes = Changes::new();
                let of = make_entity(entity);
                changes.associate(
                    "doc/tag".parse()?,
                    of.clone(),
                    make_value(val),
                    Cardinality::Many,
                );
                changes.associate_in(
                    DURABLE_LAYERS[0].parse()?,
                    "doc/tag".parse()?,
                    of.clone(),
                    make_value(val),
                    Cardinality::Many,
                );
                changes.associate_in(
                    DURABLE_LAYERS[1].parse()?,
                    "doc/tag".parse()?,
                    of,
                    make_value(val),
                    Cardinality::Many,
                );
                let r = &cluster.replicas[replica];
                let res = r
                    .stack
                    .transaction()
                    .integrate(changes)
                    .commit()
                    .publish()
                    .perform(&r.env)
                    .await;
                if res.is_ok() {
                    for layer in 0..3 {
                        let cell = models[replica].cell_mut((layer, entity, false));
                        cell.puts.insert((val, next_write_id));
                        next_write_id += 1;
                    }
                }
            }
            LayerStep::Sync { replica, dl } => {
                let r = &cluster.replicas[replica];
                if r.stack.sync(dl.to_download()).perform(&r.env).await.is_ok() {
                    models[replica].merge_from(&remote_model);
                    remote_model.merge_from(&models[replica]);
                } else {
                    // A sync that pulled before failing its push might have pulled remote state
                    // or pushed some layers; conservatively track only on success for push,
                    // wait: if pull succeeded and push failed, replica might now know remote's writes!
                    // Actually a failed sync cannot retract things replica didn't retract,
                    // and after final convergence all models merge anyway!
                }
            }
            LayerStep::PlainPull { replica, dl } => {
                let r = &cluster.replicas[replica];
                if r.stack
                    .primary()
                    .pull(dl.to_download())
                    .perform(&r.env)
                    .await
                    .is_ok()
                {
                    let _ = r.stack.primary().refresh(&r.env).await;
                    models[replica].merge_from(&remote_model);
                }
            }
            LayerStep::PlainPush { replica } => {
                let r = &cluster.replicas[replica];
                if r.stack.primary().push().perform(&r.env).await.is_ok() {
                    remote_model.merge_from(&models[replica]);
                }
            }
            LayerStep::ToggleOffline { replica } => {
                let cur = cluster.replicas[replica].offline.load(Ordering::SeqCst);
                cluster.set_offline(replica, !cur);
            }
            LayerStep::Reopen { replica } => {
                cluster
                    .reopen(replica)
                    .await
                    .with_context(|| format!("step {step_idx}: reopen replica {replica}"))?;
            }
            LayerStep::StopSync {
                replica,
                dl,
                kind,
                at,
            } => {
                let completed_ok = {
                    let r = &cluster.replicas[replica];
                    let notify = r.env.arm_stop(kind, at);
                    let fut = Box::pin(r.stack.sync(dl.to_download()).perform(&r.env));
                    let ok = matches!(
                        select(fut, Box::pin(notify.notified())).await,
                        Either::Left((Ok(()), _))
                    );
                    r.env.disarm();
                    ok
                };
                if completed_ok {
                    models[replica].merge_from(&remote_model);
                    remote_model.merge_from(&models[replica]);
                } else {
                    cluster.reopen(replica).await.with_context(|| {
                        format!("step {step_idx}: reopen after StopSync on replica {replica}")
                    })?;
                }
            }
            LayerStep::StopSave {
                replica,
                layer,
                entity,
                val,
                kind,
                at,
            } => {
                let mut changes = Changes::new();
                let (the, of, is) = ("doc/tag".parse()?, make_entity(entity), make_value(val));
                match layer_entity(layer) {
                    Some(l) => changes.associate_in(l, the, of, is, Cardinality::Many),
                    None => changes.associate(the, of, is, Cardinality::Many),
                }
                let r = &cluster.replicas[replica];
                let notify = r.env.arm_stop(kind, at);
                let fut = Box::pin(
                    r.stack
                        .transaction()
                        .integrate(changes)
                        .commit()
                        .publish()
                        .perform(&r.env),
                );
                let outcome = match select(fut, Box::pin(notify.notified())).await {
                    Either::Left((res, _)) => Some(res.is_ok()),
                    Either::Right(_) => None,
                };
                r.env.disarm();
                cluster.reopen(replica).await.with_context(|| {
                    format!("step {step_idx}: reopen after StopSave on replica {replica}")
                })?;
                match outcome {
                    Some(true) => {
                        let cell = models[replica].cell_mut((layer, entity, false));
                        cell.puts.insert((val, next_write_id));
                        next_write_id += 1;
                    }
                    None => {
                        // Dropped mid-flight: if it actually landed, allow it (maybe).
                        let cell = models[replica].cell_mut((layer, entity, false));
                        cell.maybe.insert(next_write_id);
                        cell.puts.insert((val, next_write_id));
                        next_write_id += 1;
                    }
                    Some(false) => {}
                }
            }
        }
    }

    // Bring all replicas online and sync to quiescence.
    cluster.bring_all_online_and_converge().await?;

    // Also reopen every replica fresh from disk after convergence!
    for idx in 0..n_replicas {
        cluster.reopen(idx).await?;
    }

    // Build unified model across all replicas.
    let mut final_model = remote_model;
    for m in &models {
        final_model.merge_from(m);
    }

    let mut snapshots = Vec::new();
    for idx in 0..n_replicas {
        let r = &cluster.replicas[idx];
        let snap = read_all_cells(&r.stack, &r.env, entities).await?;
        for layer in 0..3 {
            for entity in 0..entities {
                for is_one in [false, true] {
                    let key = (layer, entity, is_one);
                    let observed = snap.get(&key).cloned().unwrap_or_default();
                    let cell = final_model.cells.get(&key).cloned().unwrap_or_default();
                    let check = if is_one {
                        cell.check_one(&observed)
                    } else {
                        cell.check_many(&observed)
                    };
                    if let Err(err) = check {
                        bail!(
                            "replica {idx} layer {layer} entity doc:{entity} is_one={is_one}: {err}"
                        );
                    }
                }
            }
        }
        snapshots.push(snap);
    }

    // All replicas must agree completely!
    for idx in 1..n_replicas {
        ensure!(
            snapshots[idx] == snapshots[0],
            "DIVERGENCE between replica 0 and replica {idx}:\n  r0: {:?}\n  r{idx}: {:?}",
            snapshots[0],
            snapshots[idx]
        );
    }

    Ok(())
}

fn gen_layered_steps(rng: &mut Rng, n_replicas: usize, len: usize) -> Vec<LayerStep> {
    let mut steps = Vec::with_capacity(len);
    for _ in 0..len {
        let replica = rng.below(n_replicas);
        let layer = rng.below(3);
        let entity = rng.below(4);
        let val = rng.below(6);
        let dl = DlMode::from_idx(rng.below(5));
        let step = match rng.below(20) {
            0..=3 => LayerStep::WriteMany {
                replica,
                layer,
                entity,
                val,
            },
            4..=7 => LayerStep::WriteOne {
                replica,
                layer,
                entity,
                val,
            },
            8..=10 => LayerStep::Retract {
                replica,
                layer,
                entity,
                is_one: rng.below(2) == 0,
                val,
            },
            11 => LayerStep::MultiLayerWrite {
                replica,
                entity,
                val,
            },
            12..=14 => LayerStep::Sync { replica, dl },
            15 => LayerStep::PlainPull { replica, dl },
            16 => LayerStep::PlainPush { replica },
            17 => LayerStep::ToggleOffline { replica },
            18 => LayerStep::Reopen { replica },
            _ => {
                let kind = match rng.below(6) {
                    0 => StopKind::CellWrite,
                    1 => StopKind::CellTaken,
                    2 => StopKind::NodeRead,
                    3 => StopKind::NodeWrite,
                    4 => StopKind::BlobLoad,
                    _ => StopKind::RemoteOp,
                };
                let at = 1 + rng.below(8) as u64;
                if rng.below(2) == 0 {
                    LayerStep::StopSync {
                        replica,
                        dl,
                        kind,
                        at,
                    }
                } else {
                    LayerStep::StopSave {
                        replica,
                        layer,
                        entity,
                        val,
                        kind,
                        at,
                    }
                }
            }
        };
        steps.push(step);
    }
    steps
}

#[tokio::test]
async fn fuzz_layered_replicas_model() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 1000);
    let runs = env_u64("FUZZ_RUNS", 12);
    let mut failures = Vec::new();

    for n_replicas in [2usize, 3, 4] {
        for i in 0..runs {
            let seed = base_seed + i * 17 + n_replicas as u64;
            let mut rng = Rng::new(seed);
            let steps = gen_layered_steps(&mut rng, n_replicas, 18);
            if let Err(err) = run_layered_program(seed, n_replicas, &steps).await {
                eprintln!("FAIL [layered] n={n_replicas} seed={seed}: {err}");
                // Auto-shrink
                let (mut minimal, mut min_err) = (steps, err);
                'shrink: loop {
                    for at in 0..minimal.len() {
                        let mut fewer = minimal.clone();
                        fewer.remove(at);
                        if let Err(e) = run_layered_program(seed, n_replicas, &fewer).await {
                            minimal = fewer;
                            min_err = e;
                            continue 'shrink;
                        }
                    }
                    break;
                }
                eprintln!(
                    "SHRUNK [layered] n={n_replicas} seed={seed} ({} steps): {min_err}\n  steps: {minimal:#?}",
                    minimal.len()
                );
                failures.push(format!("n={n_replicas} seed={seed}: {min_err}"));
                if failures.len() >= 3 {
                    break;
                }
            }
        }
        if failures.len() >= 3 {
            break;
        }
    }

    eprintln!(
        "SUMMARY [fuzz_layered_replicas_model]: base_seed={base_seed} runs_per_n={runs} failures={}",
        failures.len()
    );
    ensure!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    Ok(())
}

// Fuzzer 2: Rules that write (effects) vs human edits and deletions.

const RULE_CLAIMS: &str = r#"
(concept :g/name :the app.g/name :as text)
(concept :g/status :the app.g/status :as text)
(concept :g/note :the app.g/note :as text)
(concept :g/tag :the app.g/tag :as text)
(concept :g/derived :the app.g/derived :as text)
(concept :g/flag :the app.g/flag :as text)
(concept :g/other :the app.g/other :as text)
"#;

#[derive(Debug, Clone, Copy)]
enum RuleFamily {
    /// Default filler with `unless` (triggers on all premises): name -> status="draft".
    DefaultFiller,
    /// Explicit `:on :g/name` with `unless`: human deletion of status must stay deleted!
    OnTriggerDefaultFiller,
    /// Explicit `:on :g/name` without `unless`: human edit or deletion of status must stay!
    OnTriggerNoUnless,
    /// Derived relation triggers effect: name -> deduce derived -> assert status.
    DerivedTrigger,
    /// Cross-layer effect: primary name -> durable layer memory:l0 note (with unless).
    PrimaryToDurable,
    /// Cross-layer effect `:on :g/name`: primary name -> durable layer memory:l0 note (no unless).
    PrimaryToDurableOnTrigger,
    /// Cross-layer effect: durable layer memory:l0 note -> primary status.
    DurableToPrimary,
    /// Multi-valued effect: name -> assert tag* "auto".
    ManyEffect,
    /// Retracting effect: flag="clear" -> retract status="draft".
    RetractEffect,
    /// Chained effects: name -> status="step1" -> note="step2" in memory:l0.
    ChainedCrossLayer,
}

impl RuleFamily {
    fn all() -> [RuleFamily; 10] {
        [
            RuleFamily::DefaultFiller,
            RuleFamily::OnTriggerDefaultFiller,
            RuleFamily::OnTriggerNoUnless,
            RuleFamily::DerivedTrigger,
            RuleFamily::PrimaryToDurable,
            RuleFamily::PrimaryToDurableOnTrigger,
            RuleFamily::DurableToPrimary,
            RuleFamily::ManyEffect,
            RuleFamily::RetractEffect,
            RuleFamily::ChainedCrossLayer,
        ]
    }

    fn rule_text(self) -> &'static str {
        match self {
            RuleFamily::DefaultFiller => {
                r#"(rule (?i :g/name _) (unless (?i :g/status _)) (assert (?i :g/status "draft")))"#
            }
            RuleFamily::OnTriggerDefaultFiller => {
                r#"(induce {:on :g/name :when #{(?i :g/name _) (unless (?i :g/status _))} :assert #{(?i :g/status "draft")}})"#
            }
            RuleFamily::OnTriggerNoUnless => {
                r#"(induce {:on :g/name :when #{(?i :g/name _)} :assert #{(?i :g/status "draft")}})"#
            }
            RuleFamily::DerivedTrigger => {
                r#"(rule (deduce (?i :g/derived ?n)) (?i :g/name ?n))
                   (rule (?i :g/derived _) (unless (?i :g/status _)) (assert (?i :g/status "draft")))"#
            }
            RuleFamily::PrimaryToDurable => {
                r#"(rule (?i :g/name _) (unless (?i :g/note _ :in memory:l0)) (assert (?i :g/note "auto-note" :in memory:l0)))"#
            }
            RuleFamily::PrimaryToDurableOnTrigger => {
                r#"(induce {:on :g/name :when #{(?i :g/name _)} :assert #{(?i :g/note "auto-note" :in memory:l0)}})"#
            }
            RuleFamily::DurableToPrimary => {
                r#"(rule (?i :g/note _ :in memory:l0) (unless (?i :g/status _)) (assert (?i :g/status "from-layer")))"#
            }
            RuleFamily::ManyEffect => r#"(rule (?i :g/name _) (assert (?i :g/tag* "auto")))"#,
            RuleFamily::RetractEffect => {
                r#"(rule (?i :g/name _) (unless (?i :g/status _)) (assert (?i :g/status "draft")))
                   (rule (?i :g/flag "clear") (retract (?i :g/status "draft")))"#
            }
            RuleFamily::ChainedCrossLayer => {
                r#"(induce {:on :g/name :when #{(?i :g/name _)} :assert #{(?i :g/status "step1")}})
                   (induce {:on :g/status :when #{(?i :g/status "step1")} :assert #{(?i :g/note "step2" :in memory:l0)}})"#
            }
        }
    }

    /// Which (layer, attr, is_one) is the target that the rule writes/retracts.
    fn target(self) -> (usize, &'static str, bool) {
        match self {
            RuleFamily::DefaultFiller
            | RuleFamily::OnTriggerDefaultFiller
            | RuleFamily::OnTriggerNoUnless
            | RuleFamily::DerivedTrigger
            | RuleFamily::DurableToPrimary
            | RuleFamily::RetractEffect => (0, "app.g/status", true),
            RuleFamily::PrimaryToDurable
            | RuleFamily::PrimaryToDurableOnTrigger
            | RuleFamily::ChainedCrossLayer => (1, "app.g/note", true),
            RuleFamily::ManyEffect => (0, "app.g/tag", false),
        }
    }

    fn auto_value(self) -> &'static str {
        match self {
            RuleFamily::DefaultFiller
            | RuleFamily::OnTriggerDefaultFiller
            | RuleFamily::OnTriggerNoUnless
            | RuleFamily::DerivedTrigger
            | RuleFamily::RetractEffect => "draft",
            RuleFamily::PrimaryToDurable | RuleFamily::PrimaryToDurableOnTrigger => "auto-note",
            RuleFamily::DurableToPrimary => "from-layer",
            RuleFamily::ManyEffect => "auto",
            RuleFamily::ChainedCrossLayer => "step2",
        }
    }
}

#[derive(Debug, Clone)]
enum RuleStep {
    /// Human triggers the rule's premise on `entity`.
    Trigger {
        replica: usize,
        entity: usize,
        val: usize,
    },
    /// Human sets the target attribute to a human value ("human-N").
    HumanEdit {
        replica: usize,
        entity: usize,
        val: usize,
    },
    /// Human deletes (retracts) the currently visible target value(s).
    HumanDeleteTarget { replica: usize, entity: usize },
    /// Human sets flag="clear" (for RetractEffect) or retracts it.
    SetFlag {
        replica: usize,
        entity: usize,
        set: bool,
    },
    /// Human writes an unrelated attribute (forces commit + effect catch-up on that replica).
    UnrelatedWrite {
        replica: usize,
        entity: usize,
        val: usize,
    },
    /// Sync with a download mode.
    Sync { replica: usize, dl: DlMode },
    /// Plain pull of primary.
    PlainPull { replica: usize, dl: DlMode },
    /// Toggle offline.
    ToggleOffline { replica: usize },
    /// Close and reopen replica from disk.
    Reopen { replica: usize },
    /// Stop a sync mid-flight and reopen.
    StopSync {
        replica: usize,
        dl: DlMode,
        kind: StopKind,
        at: u64,
    },
}

async fn apply_notation(
    stack: &Stack,
    env: &FaultyEnv<Peer<NativeSpace, Session>>,
    text: &str,
) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let claims_checked = check(&analyzer, RULE_CLAIMS);
    analyzer.applied(&claims_checked);
    let checked = check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        bail!("notation refused `{text}`: {refused:?}");
    }
    let (tx, _) = stage(stack.transaction(), &analyzer, &checked, env).await?;
    tx.commit().publish().perform(env).await?;
    stack.primary().refresh(env).await?;
    Ok(())
}

async fn read_attr(
    stack: &Stack,
    env: &FaultyEnv<Peer<NativeSpace, Session>>,
    layer: usize,
    attr: &str,
    entity: usize,
) -> Result<BTreeSet<String>> {
    let the = Term::<QueryRelation>::from(QueryRelation::from(attr.parse::<Relation>()?));
    let layer_ent = layer_entity(layer).unwrap_or_else(dialog_corpus::memory_layer);
    let query = AttributeQuery::from(
        the.of(Term::<Entity>::Constant(Value::Entity(make_entity(entity))))
            .is(Term::<String>::var("v")),
    )
    .with_layer(Term::Constant(Value::Entity(layer_ent)));
    let claims = stack.query().select(query).perform(env).try_vec().await?;
    let mut out = BTreeSet::new();
    for claim in claims {
        if let Value::String(s) = claim.is {
            out.insert(s);
        }
    }
    Ok(out)
}

async fn run_rule_program(
    seed: u64,
    family: RuleFamily,
    n_replicas: usize,
    steps: &[RuleStep],
) -> Result<()> {
    let entities = 3;
    let mut cluster = FsCluster::new(seed, n_replicas, true).await?;

    let install_doc = format!("{RULE_CLAIMS}\n{}", family.rule_text());
    apply_notation(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        &install_doc,
    )
    .await?;
    cluster.replicas[0]
        .stack
        .sync(Download::Everything)
        .perform(&cluster.replicas[0].env)
        .await?;
    if seed.is_multiple_of(2) {
        for idx in 1..n_replicas {
            cluster.replicas[idx]
                .stack
                .sync(Download::Everything)
                .perform(&cluster.replicas[idx].env)
                .await?;
        }
    }

    let (target_layer, target_attr, _is_one) = family.target();
    let auto_val = family.auto_value();

    let mut seq = 0usize;
    let mut last_trigger_seq = vec![0usize; entities];
    let mut human_edit_after_trigger: Vec<Option<(usize, String)>> = vec![None; entities];
    let mut human_deleted_auto_after_trigger: Vec<Option<usize>> = vec![None; entities];
    let mut expected_other: Vec<BTreeSet<String>> = vec![BTreeSet::new(); entities];

    for (step_idx, step) in steps.iter().enumerate() {
        seq += 1;
        match *step {
            RuleStep::Trigger {
                replica,
                entity,
                val,
            } => {
                let doc = match family {
                    RuleFamily::DurableToPrimary => {
                        format!(
                            r#"(assert (doc:{entity} :g/note "trig-{val}-{seq}" :in memory:l0))"#
                        )
                    }
                    _ => format!(r#"(assert (doc:{entity} :g/name "trig-{val}-{seq}"))"#),
                };
                let r = &cluster.replicas[replica];
                if apply_notation(&r.stack, &r.env, &doc).await.is_ok() {
                    last_trigger_seq[entity] = seq;
                    human_deleted_auto_after_trigger[entity] = None;
                }
            }
            RuleStep::HumanEdit {
                replica,
                entity,
                val,
            } => {
                let hval = format!("human-{val}-{seq}");
                let doc = match (family, target_layer) {
                    (
                        RuleFamily::PrimaryToDurable
                        | RuleFamily::PrimaryToDurableOnTrigger
                        | RuleFamily::ChainedCrossLayer,
                        1,
                    ) => {
                        format!(r#"(assert (doc:{entity} :g/note "{hval}" :in memory:l0))"#)
                    }
                    (RuleFamily::ManyEffect, _) => {
                        format!(r#"(assert (doc:{entity} :g/tag* "{hval}"))"#)
                    }
                    _ => format!(r#"(assert (doc:{entity} :g/status "{hval}"))"#),
                };
                let r = &cluster.replicas[replica];
                if apply_notation(&r.stack, &r.env, &doc).await.is_ok() {
                    let after = read_attr(&r.stack, &r.env, target_layer, target_attr, entity)
                        .await
                        .unwrap_or_default();
                    if after.contains(&hval) {
                        human_edit_after_trigger[entity] = Some((seq, hval));
                        human_deleted_auto_after_trigger[entity] = None;
                    }
                }
            }
            RuleStep::HumanDeleteTarget { replica, entity } => {
                let r = &cluster.replicas[replica];
                let current = read_attr(&r.stack, &r.env, target_layer, target_attr, entity)
                    .await
                    .unwrap_or_default();
                if current.is_empty() {
                    continue;
                }
                let mut retracts = String::new();
                for v in &current {
                    let line = match (family, target_layer) {
                        (
                            RuleFamily::PrimaryToDurable
                            | RuleFamily::PrimaryToDurableOnTrigger
                            | RuleFamily::ChainedCrossLayer,
                            1,
                        ) => {
                            format!(r#"(retract (doc:{entity} :g/note "{v}" :in memory:l0))"#)
                        }
                        (RuleFamily::ManyEffect, _) => {
                            format!(r#"(retract (doc:{entity} :g/tag* "{v}"))"#)
                        }
                        _ => format!(r#"(retract (doc:{entity} :g/status "{v}"))"#),
                    };
                    retracts.push_str(&line);
                    retracts.push('\n');
                }
                if apply_notation(&r.stack, &r.env, &retracts).await.is_ok() {
                    let after = read_attr(&r.stack, &r.env, target_layer, target_attr, entity)
                        .await
                        .unwrap_or_default();
                    // Only flag resurrection if the deletion actually took effect locally!
                    // (An `unless` rule that watches the target attribute intentionally re-asserts
                    // immediately in the same commit.)
                    if current.contains(auto_val) && !after.contains(auto_val) {
                        human_deleted_auto_after_trigger[entity] = Some(seq);
                    }
                    human_edit_after_trigger[entity] = None;
                }
            }
            RuleStep::SetFlag {
                replica,
                entity,
                set,
            } => {
                let doc = if set {
                    format!(r#"(assert (doc:{entity} :g/flag "clear"))"#)
                } else {
                    format!(r#"(retract (doc:{entity} :g/flag "clear"))"#)
                };
                let r = &cluster.replicas[replica];
                let _ = apply_notation(&r.stack, &r.env, &doc).await;
            }
            RuleStep::UnrelatedWrite {
                replica,
                entity,
                val,
            } => {
                let oval = format!("other-{val}-{seq}");
                let doc = format!(r#"(assert (doc:{entity} :g/other* "{oval}"))"#);
                let r = &cluster.replicas[replica];
                if apply_notation(&r.stack, &r.env, &doc).await.is_ok() {
                    expected_other[entity].insert(oval);
                }
            }
            RuleStep::Sync { replica, dl } => {
                let r = &cluster.replicas[replica];
                let _ = r.stack.sync(dl.to_download()).perform(&r.env).await;
            }
            RuleStep::PlainPull { replica, dl } => {
                let r = &cluster.replicas[replica];
                if r.stack
                    .primary()
                    .pull(dl.to_download())
                    .perform(&r.env)
                    .await
                    .is_ok()
                {
                    let _ = r.stack.primary().refresh(&r.env).await;
                }
            }
            RuleStep::ToggleOffline { replica } => {
                let cur = cluster.replicas[replica].offline.load(Ordering::SeqCst);
                cluster.set_offline(replica, !cur);
            }
            RuleStep::Reopen { replica } => {
                cluster
                    .reopen(replica)
                    .await
                    .with_context(|| format!("step {step_idx}: reopen replica {replica}"))?;
            }
            RuleStep::StopSync {
                replica,
                dl,
                kind,
                at,
            } => {
                let r = &cluster.replicas[replica];
                let notify = r.env.arm_stop(kind, at);
                let fut = Box::pin(r.stack.sync(dl.to_download()).perform(&r.env));
                let _ = select(fut, Box::pin(notify.notified())).await;
                r.env.disarm();
                cluster.reopen(replica).await?;
            }
        }
    }

    // Bring all online, converge, and do one unrelated write on EVERY replica to wake any latent effect catch-up!
    cluster.bring_all_online_and_converge().await?;
    for idx in 0..n_replicas {
        let oval = format!("wake-{idx}");
        let doc = format!(r#"(assert (doc:0 :g/other* "{oval}"))"#);
        apply_notation(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            &doc,
        )
        .await?;
        expected_other[0].insert(oval);
    }
    cluster.bring_all_online_and_converge().await?;
    for idx in 0..n_replicas {
        cluster.reopen(idx).await?;
    }

    // Check invariants on every replica!
    let mut all_targets: Vec<Vec<BTreeSet<String>>> = Vec::new();
    let mut all_others: Vec<Vec<BTreeSet<String>>> = Vec::new();

    for idx in 0..n_replicas {
        let r = &cluster.replicas[idx];
        let mut r_targets = Vec::new();
        let mut r_others = Vec::new();
        for entity in 0..entities {
            let target_vals =
                read_attr(&r.stack, &r.env, target_layer, target_attr, entity).await?;
            let other_vals = read_attr(&r.stack, &r.env, 0, "app.g/other", entity).await?;

            // 1. No saved unrelated fact may be lost.
            for expected in &expected_other[entity] {
                ensure!(
                    other_vals.contains(expected),
                    "[{family:?}] replica {idx} doc:{entity} LOST unrelated saved value {expected:?} (holds {other_vals:?})"
                );
            }

            // 2. If a human edited target and NO subsequent edit/delete happened, the rule must NOT
            //    have overwritten the human's value back to `auto_val`!
            if let Some((edit_seq, ref hval)) = human_edit_after_trigger[entity]
                && edit_seq > last_trigger_seq[entity]
            {
                if matches!(family, RuleFamily::ManyEffect) {
                    ensure!(
                        target_vals.contains(hval),
                        "[{family:?}] replica {idx} doc:{entity} LOST human tag {hval:?} (holds {target_vals:?})"
                    );
                } else {
                    ensure!(
                        target_vals.contains(hval),
                        "[{family:?}] replica {idx} doc:{entity} HUMAN EDIT {hval:?} WAS UNDONE! holds {target_vals:?}"
                    );
                }
            }

            // 3. If a human deleted `auto_val` AFTER the last trigger, the rule must NOT resurrect `auto_val`!
            if let Some(del_seq) = human_deleted_auto_after_trigger[entity]
                && del_seq > last_trigger_seq[entity]
            {
                ensure!(
                    !target_vals.contains(auto_val),
                    "[{family:?}] replica {idx} doc:{entity} HUMAN DELETION OF {auto_val:?} WAS UNDONE BY RULE/SYNC! holds {target_vals:?}"
                );
            }

            r_targets.push(target_vals);
            r_others.push(other_vals);
        }
        all_targets.push(r_targets);
        all_others.push(r_others);
    }

    // 4. All replicas must converge to identical target & other values.
    for idx in 1..n_replicas {
        ensure!(
            all_targets[idx] == all_targets[0],
            "[{family:?}] TARGET DIVERGENCE r0={:?} vs r{idx}={:?}",
            all_targets[0],
            all_targets[idx]
        );
        ensure!(
            all_others[idx] == all_others[0],
            "[{family:?}] OTHER DIVERGENCE r0={:?} vs r{idx}={:?}",
            all_others[0],
            all_others[idx]
        );
    }

    Ok(())
}

fn gen_rule_steps(rng: &mut Rng, n_replicas: usize, len: usize) -> Vec<RuleStep> {
    let mut steps = Vec::with_capacity(len);
    for _ in 0..len {
        let replica = rng.below(n_replicas);
        let entity = rng.below(3);
        let val = rng.below(5);
        let dl = DlMode::from_idx(rng.below(5));
        let step = match rng.below(18) {
            0..=3 => RuleStep::Trigger {
                replica,
                entity,
                val,
            },
            4..=6 => RuleStep::HumanEdit {
                replica,
                entity,
                val,
            },
            7..=8 => RuleStep::HumanDeleteTarget { replica, entity },
            9 => RuleStep::SetFlag {
                replica,
                entity,
                set: rng.below(2) == 0,
            },
            10..=11 => RuleStep::UnrelatedWrite {
                replica,
                entity,
                val,
            },
            12..=14 => RuleStep::Sync { replica, dl },
            15 => RuleStep::PlainPull { replica, dl },
            16 => RuleStep::ToggleOffline { replica },
            _ => {
                if rng.below(2) == 0 {
                    RuleStep::Reopen { replica }
                } else {
                    let kind = match rng.below(3) {
                        0 => StopKind::CellWrite,
                        1 => StopKind::CellTaken,
                        _ => StopKind::RemoteOp,
                    };
                    RuleStep::StopSync {
                        replica,
                        dl,
                        kind,
                        at: 1 + rng.below(6) as u64,
                    }
                }
            }
        };
        steps.push(step);
    }
    steps
}

#[tokio::test]
async fn fuzz_rules_and_human_edits() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 2000);
    let runs = env_u64("FUZZ_RUNS", 6);
    let mut failures = Vec::new();

    for family in RuleFamily::all() {
        for n_replicas in [2usize, 3] {
            for i in 0..runs {
                let seed = base_seed + i * 31 + n_replicas as u64;
                let mut rng = Rng::new(seed);
                let steps = gen_rule_steps(&mut rng, n_replicas, 16);
                if let Err(err) = run_rule_program(seed, family, n_replicas, &steps).await {
                    eprintln!("FAIL [rules/{family:?}] n={n_replicas} seed={seed}: {err}");
                    let (mut minimal, mut min_err) = (steps, err);
                    'shrink: loop {
                        for at in 0..minimal.len() {
                            let mut fewer = minimal.clone();
                            fewer.remove(at);
                            if let Err(e) = run_rule_program(seed, family, n_replicas, &fewer).await
                            {
                                minimal = fewer;
                                min_err = e;
                                continue 'shrink;
                            }
                        }
                        break;
                    }
                    eprintln!(
                        "SHRUNK [rules/{family:?}] n={n_replicas} seed={seed} ({} steps): {min_err}\n  steps: {minimal:#?}",
                        minimal.len()
                    );
                    failures.push(format!("{family:?} n={n_replicas} seed={seed}: {min_err}"));
                    break;
                }
            }
        }
    }

    eprintln!(
        "SUMMARY [fuzz_rules_and_human_edits]: base_seed={base_seed} runs={runs} failures={}",
        failures.len()
    );
    ensure!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    Ok(())
}

// Fuzzer 3: Systematic interruption of saves and syncs across all Download modes and StopKinds.

#[tokio::test]
async fn fuzz_stopped_saves_and_syncs() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 3000);
    let mut failures = Vec::new();
    let mut total_stops = 0usize;

    for dl in [
        DlMode::Minimal,
        DlMode::Queried,
        DlMode::Operational,
        DlMode::Ranges,
        DlMode::Everything,
    ] {
        for kind in [
            StopKind::CellWrite,
            StopKind::CellTaken,
            StopKind::NodeWrite,
            StopKind::RemoteOp,
        ] {
            for at in [1u64, 2, 3, 5] {
                let seed = base_seed
                    .wrapping_add((dl as u64) * 100)
                    .wrapping_add((kind as u64) * 10)
                    .wrapping_add(at);
                let mut cluster = FsCluster::new(seed, 3, true).await?;

                // Establish confirmed baseline writes on all 3 replicas across primary + durable layers,
                // including spilled values and replacements.
                for idx in 0..3 {
                    let mut ch = Changes::new();
                    let of = make_entity(idx);
                    ch.associate(
                        "doc/tag".parse()?,
                        of.clone(),
                        Value::String(format!("base-p-{idx}-{}", "z".repeat(4500))),
                        Cardinality::Many,
                    );
                    ch.associate_in(
                        DURABLE_LAYERS[0].parse()?,
                        "doc/tag".parse()?,
                        of.clone(),
                        Value::String(format!("base-l0-{idx}")),
                        Cardinality::Many,
                    );
                    ch.associate_in(
                        DURABLE_LAYERS[1].parse()?,
                        "doc/title".parse()?,
                        of,
                        Value::String(format!("title-l1-{idx}")),
                        Cardinality::One,
                    );
                    let r = &cluster.replicas[idx];
                    r.stack
                        .transaction()
                        .integrate(ch)
                        .commit()
                        .publish()
                        .perform(&r.env)
                        .await?;
                }
                // Replica 0 pushes so remote has conflicting state when replica 1 syncs.
                cluster.replicas[0]
                    .stack
                    .sync(dl.to_download())
                    .perform(&cluster.replicas[0].env)
                    .await?;

                // Interrupt replica 1's sync at (kind, at).
                let stopped_sync = {
                    let r = &cluster.replicas[1];
                    let notify = r.env.arm_stop(kind, at);
                    let fut = Box::pin(r.stack.sync(dl.to_download()).perform(&r.env));
                    let stopped = matches!(
                        select(fut, Box::pin(notify.notified())).await,
                        Either::Right(_)
                    );
                    r.env.disarm();
                    stopped
                };
                if stopped_sync {
                    total_stops += 1;
                }
                cluster.reopen(1).await?;

                // Interrupt replica 2's save at (kind, at).
                let stopped_save = {
                    let mut ch = Changes::new();
                    ch.associate(
                        "doc/tag".parse()?,
                        make_entity(2),
                        Value::String(format!("maybe-save-{at}")),
                        Cardinality::Many,
                    );
                    ch.associate_in(
                        DURABLE_LAYERS[0].parse()?,
                        "doc/tag".parse()?,
                        make_entity(2),
                        Value::String(format!("maybe-l0-{at}")),
                        Cardinality::Many,
                    );
                    let r = &cluster.replicas[2];
                    let notify = r.env.arm_stop(kind, at);
                    let fut = Box::pin(
                        r.stack
                            .transaction()
                            .integrate(ch)
                            .commit()
                            .publish()
                            .perform(&r.env),
                    );
                    let stopped = matches!(
                        select(fut, Box::pin(notify.notified())).await,
                        Either::Right(_)
                    );
                    r.env.disarm();
                    stopped
                };
                if stopped_save {
                    total_stops += 1;
                }
                cluster.reopen(2).await?;

                // Write one more confirmed note on each replica after reopening.
                for idx in 0..3 {
                    let mut ch = Changes::new();
                    ch.associate_in(
                        DURABLE_LAYERS[0].parse()?,
                        "doc/tag".parse()?,
                        make_entity(idx),
                        Value::String(format!("after-l0-{idx}")),
                        Cardinality::Many,
                    );
                    let r = &cluster.replicas[idx];
                    r.stack
                        .transaction()
                        .integrate(ch)
                        .commit()
                        .publish()
                        .perform(&r.env)
                        .await?;
                }

                // Converge and reopen all from disk.
                cluster.bring_all_online_and_converge().await?;
                for idx in 0..3 {
                    cluster.reopen(idx).await?;
                }

                // Verify every confirmed baseline + after write exists on ALL 3 replicas!
                let mut snaps = Vec::new();
                for idx in 0..3 {
                    let r = &cluster.replicas[idx];
                    let snap = read_all_cells(&r.stack, &r.env, 3).await?;
                    for owner in 0..3 {
                        let p_vals = snap.get(&(0, owner, false)).cloned().unwrap_or_default();
                        let expected_p = value_label(&Value::String(format!(
                            "base-p-{owner}-{}",
                            "z".repeat(4500)
                        )));
                        if !p_vals.contains(&expected_p) {
                            failures.push(format!(
                                "dl={dl:?} kind={kind:?} at={at} r{idx} LOST base-p-{owner}: {p_vals:?}"
                            ));
                        }
                        let l0_vals = snap.get(&(1, owner, false)).cloned().unwrap_or_default();
                        for want in [
                            format!("String(\"base-l0-{owner}\")"),
                            format!("String(\"after-l0-{owner}\")"),
                        ] {
                            if !l0_vals.contains(&want) {
                                failures.push(format!(
                                    "dl={dl:?} kind={kind:?} at={at} r{idx} LOST {want} in l0: {l0_vals:?}"
                                ));
                            }
                        }
                        let l1_vals = snap.get(&(2, owner, true)).cloned().unwrap_or_default();
                        let want_l1 = format!("String(\"title-l1-{owner}\")");
                        if !l1_vals.contains(&want_l1) {
                            failures.push(format!(
                                "dl={dl:?} kind={kind:?} at={at} r{idx} LOST {want_l1} in l1: {l1_vals:?}"
                            ));
                        }
                    }
                    snaps.push(snap);
                }
                if snaps[0] != snaps[1] || snaps[0] != snaps[2] {
                    failures.push(format!(
                        "dl={dl:?} kind={kind:?} at={at} DIVERGED: r0={:?} r1={:?} r2={:?}",
                        snaps[0], snaps[1], snaps[2]
                    ));
                }
            }
        }
    }

    eprintln!(
        "SUMMARY [fuzz_stopped_saves_and_syncs]: total_stops={total_stops} failures={}",
        failures.len()
    );
    ensure!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    Ok(())
}
