//! Targeted + randomized data-loss probes for edge cases:
//! - Probe 1: Owed effect while offline vs peer human edit/delete (Case 1B)
//! - Probe 2: Concurrent human edit vs arrived trigger firing (Case 1C)
//! - Probe 3: Effect stored inside a durable layer `memory:l0` (Case 1D)
//! - Probe 4: Retracting effect vs human re-assertion (Case 1F)
//! - Probe 5: Plain `Branch::pull` + effect writing into contested durable layer (Case 1G)
//! - Probe 6: Dense single-cell Add/Replace/Retract (multi-write commits, inline + spilled)
//!   across 3 separate FS replicas on primary + durable layer + 80 bg entities (Case 1L)
//! - Probe 7: Record / tuple / collection concurrent edits & retractions across 3 FS replicas (Case 1I)
//! - Probe 8: `dialog_notation::apply` (Branch commit) interleaved with Stack durable layer writes (Case 1J)
//! - Probe 9: `Stack::assert` (Replace + Retract + Effect) racing `Stack::sync` under Interposing (Case 1H)
//!
//! Run:
//!   cargo test -p dialog-notation --test data_loss_probes -- --nocapture --test-threads=1

#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::any::Any;
use std::collections::BTreeSet;
use std::fs::create_dir_all;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use anyhow::{Context as _, Result, bail, ensure};
use dialog_capability::{Command, Fork, Provider, Resume, Subject};
use dialog_common::{ConditionalSend, ConditionalSync, Held, Holds};
use dialog_corpus::history::Version;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update as _, Value};
use dialog_credentials::Credential;
use dialog_effects::archive::{ArchiveError, Get, Put};
use dialog_effects::blob::{
    BlobError, BlobReader, BlobWriter, Import as BlobImport, Read as BlobRead,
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
use dialog_query::{Any as QueryAny, AttributeQuery, ConceptQuery, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_repository::helpers::{Interposing, Under};
use dialog_repository::{
    ConnectedReplica, Download, LayerDeclaration, LayerType, RemoteSite, RepositoryExt as _,
    SiteAddress, Stack, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use serde_json::json;
use tempfile::TempDir;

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

#[derive(Clone)]
struct CuttableEnv<P> {
    inner: P,
    offline: Arc<AtomicBool>,
}

impl<P> CuttableEnv<P> {
    fn new(inner: P, offline: Arc<AtomicBool>) -> Self {
        Self { inner, offline }
    }
}

impl<P: Holds> Holds for CuttableEnv<P> {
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

impl<C, P> Provider<C> for CuttableEnv<P>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    P: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        if self.offline.load(Ordering::SeqCst)
            && let Some(err) = offline_error_for::<C::Output>(&input as &dyn Any)
        {
            return Resume::now(err);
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

struct Node {
    seed_val: u64,
    home: PathBuf,
    space_name: String,
    offline: Arc<AtomicBool>,
    env: CuttableEnv<Peer<NativeSpace, Session>>,
    stack: Stack,
    _origin: ConnectedReplica,
}

struct Cluster {
    _root: TempDir,
    _remote_dir: TempDir,
    source_did: Did,
    replicas: Vec<Node>,
}

const LAYER0: &str = "memory:l0";
const LAYER1: &str = "memory:l1";

impl Cluster {
    async fn new(seed_val: u64, count: usize) -> Result<Self> {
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
            let own_val = seed_val.wrapping_mul(149).wrapping_add(idx as u64 + 1);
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
            let env = CuttableEnv::new(session, offline.clone());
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
                branch
                    .transaction()
                    .assert(LayerDeclaration::new(LAYER0.parse()?, LayerType::Branch))
                    .assert(LayerDeclaration::new(LAYER1.parse()?, LayerType::Branch))
                    .commit()
                    .publish()
                    .perform(&env)
                    .await?;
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
                _origin: origin,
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
        let env = CuttableEnv::new(session, offline.clone());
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
            _origin: origin,
        };
        Ok(())
    }

    async fn converge(&mut self) -> Result<()> {
        for r in &self.replicas {
            r.offline.store(false, Ordering::SeqCst);
        }
        for _ in 0..4 {
            for idx in 0..self.replicas.len() {
                let r = &self.replicas[idx];
                r.stack
                    .sync(Download::Everything)
                    .perform(&r.env)
                    .await
                    .with_context(|| format!("converge r{idx}"))?;
            }
        }
        Ok(())
    }
}

const CLAIMS: &str = r#"
(concept :g/name :the app.g/name :as text)
(concept :g/status :the app.g/status :as text)
(concept :g/note :the app.g/note :as text)
(concept :g/flag :the app.g/flag :as text)
(concept :g/other :the app.g/other :as text)
(concept :g/rec :the app.g/rec :as {:k text :v integer})
"#;

async fn run_doc(
    stack: &Stack,
    env: &CuttableEnv<Peer<NativeSpace, Session>>,
    text: &str,
) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let claims = check(&analyzer, CLAIMS);
    analyzer.applied(&claims);
    let checked = check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        bail!("refused `{text}`: {refused:?}");
    }
    let (tx, _) = stage(stack.transaction(), &analyzer, &checked, env).await?;
    tx.commit().publish().perform(env).await?;
    stack.primary().refresh(env).await?;
    Ok(())
}

async fn read_one(
    stack: &Stack,
    env: &CuttableEnv<Peer<NativeSpace, Session>>,
    layer: Option<&str>,
    attr: &str,
    entity: &str,
) -> Result<Option<String>> {
    let mut terms = Parameters::new();
    terms.insert(
        "this".into(),
        Term::Constant(Value::Entity(entity.parse()?)),
    );
    terms.insert("v".into(), Term::var("v"));
    let layer_str = layer.unwrap_or("memory:");
    let predicate = serde_json::from_value(json!({
        "with": { "v": { "the": attr, "as": "text:", "cardinality": "one", "in": layer_str } }
    }))?;
    let rows = stack
        .query()
        .select(ConceptQuery { predicate, terms })
        .perform(env)
        .try_vec()
        .await?;
    Ok(rows.into_iter().find_map(|r| r.get::<String>("v").ok()))
}

async fn read_all(
    stack: &Stack,
    env: &CuttableEnv<Peer<NativeSpace, Session>>,
    layer: Option<&str>,
    attr: &str,
    entity: &str,
) -> Result<BTreeSet<String>> {
    let the = Term::<QueryRelation>::from(QueryRelation::from(attr.parse::<Relation>()?));
    let layer_ent: Entity = match layer {
        Some(l) => l.parse()?,
        None => dialog_corpus::memory_layer(),
    };
    let query = AttributeQuery::from(
        the.of(Term::<Entity>::Constant(Value::Entity(entity.parse()?)))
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

// Probe 6: Dense single-cell Add/Replace/Retract (multi-write commits, inline + spilled)
// across 3 separate FS replicas on primary + durable layer + 120 background entities!
#[derive(Clone, Debug)]
enum CellWrite {
    Add(usize),
    Replace(usize),
    Retract(usize),
}

#[derive(Clone, Debug)]
enum DenseStep {
    Commit(usize, bool, Vec<CellWrite>), // replica, in_layer0, writes
    Sync(usize, usize),                  // replica, dl_mode
    Reopen(usize),
}

#[derive(Clone, Default, Debug)]
struct DenseCellModel {
    puts: BTreeSet<(usize, usize)>,
    covered: BTreeSet<usize>,
    maybe: BTreeSet<usize>,
}

impl DenseCellModel {
    fn merge_from(&mut self, other: &Self) {
        self.puts.extend(&other.puts);
        self.covered.extend(&other.covered);
        self.maybe.extend(&other.maybe);
    }

    fn live(&self, include_maybe: bool) -> BTreeSet<String> {
        self.puts
            .iter()
            .filter(|(_, id)| {
                !self.covered.contains(id) && (include_maybe || !self.maybe.contains(id))
            })
            .map(|(v, _)| dense_label(*v))
            .collect()
    }

    fn check(&self, held: &BTreeSet<String>) -> Result<()> {
        let must = self.live(false);
        let may = self.live(true);
        for v in &must {
            ensure!(held.contains(v), "LOST {v}: held={held:?}, must={must:?}");
        }
        for v in held {
            ensure!(
                may.contains(v),
                "UNEXPECTED {v}: held={held:?}, may={may:?}"
            );
        }
        Ok(())
    }
}

fn dense_val(v: usize) -> Value {
    match v % 5 {
        0 => Value::String("red".into()),
        1 => Value::String("blue".into()),
        2 => Value::UnsignedInt(4),
        3 => Value::Float(4.5),
        _ => Value::String("long".repeat(1200)),
    }
}

fn dense_label(v: usize) -> String {
    let val = dense_val(v);
    match val {
        Value::String(s) if s.len() > 20 => format!("spilled({})", s.len()),
        other => format!("{other:?}"),
    }
}

fn fmt_val(val: &Value) -> String {
    match val {
        Value::String(s) if s.len() > 20 => format!("spilled({})", s.len()),
        other => format!("{other:?}"),
    }
}

async fn read_dense_cell(
    stack: &Stack,
    env: &CuttableEnv<Peer<NativeSpace, Session>>,
    in_layer0: bool,
) -> Result<BTreeSet<String>> {
    let the = Term::<QueryRelation>::from(QueryRelation::from("x/tag".parse::<Relation>()?));
    let layer_ent: Entity = if in_layer0 {
        LAYER0.parse()?
    } else {
        dialog_corpus::memory_layer()
    };
    let query = AttributeQuery::new(
        the,
        Term::<Entity>::Constant(Value::Entity("id:cell".parse()?)),
        Term::<QueryAny>::var("v"),
        Term::blank(),
        None,
    )
    .with_layer(Term::Constant(Value::Entity(layer_ent)));
    let claims = stack.query().select(query).perform(env).try_vec().await?;
    Ok(claims.into_iter().map(|c| fmt_val(&c.is)).collect())
}

async fn run_dense_program(seed: u64, steps: &[DenseStep]) -> Result<()> {
    let n = 3usize;
    let mut cluster = Cluster::new(seed, n).await?;
    // Seed 80 background entities across primary + memory:l0 so trees have multiple leaves!
    let mut bg = Changes::new();
    for e in 0..80usize {
        let ent: Entity = format!("bg:{e:04}").parse()?;
        let pad = format!("p-{e:04}-{}", "b".repeat(220));
        bg.associate(
            "x/pad".parse()?,
            ent.clone(),
            Value::String(pad.clone()),
            Cardinality::One,
        );
        bg.associate_in(
            LAYER0.parse()?,
            "x/pad".parse()?,
            ent,
            Value::String(pad),
            Cardinality::One,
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
    for idx in 1..n {
        cluster.replicas[idx]
            .stack
            .sync(Download::MinimalRanges)
            .perform(&cluster.replicas[idx].env)
            .await?;
    }

    let mut models = vec![[DenseCellModel::default(), DenseCellModel::default()]; n];
    let mut remote_model = [DenseCellModel::default(), DenseCellModel::default()];
    let mut next_id = 1usize;

    for step in steps {
        match step {
            DenseStep::Commit(r_idx, in_l0, writes) => {
                let l_idx = usize::from(*in_l0);
                let r = &cluster.replicas[*r_idx];
                let before = read_dense_cell(&r.stack, &r.env, *in_l0).await?;
                let mut ch = Changes::new();
                for w in writes {
                    let the: Relation = "x/tag".parse()?;
                    let of: Entity = "id:cell".parse()?;
                    match *w {
                        CellWrite::Add(v) => {
                            if *in_l0 {
                                ch.associate_in(
                                    LAYER0.parse()?,
                                    the,
                                    of,
                                    dense_val(v),
                                    Cardinality::Many,
                                );
                            } else {
                                ch.associate(the, of, dense_val(v), Cardinality::Many);
                            }
                        }
                        CellWrite::Replace(v) => {
                            if *in_l0 {
                                ch.associate_in(
                                    LAYER0.parse()?,
                                    the,
                                    of,
                                    dense_val(v),
                                    Cardinality::One,
                                );
                            } else {
                                ch.associate(the, of, dense_val(v), Cardinality::One);
                            }
                        }
                        CellWrite::Retract(v) => {
                            if *in_l0 {
                                ch.dissociate_in(LAYER0.parse()?, the, of, dense_val(v));
                            } else {
                                ch.dissociate(the, of, dense_val(v));
                            }
                        }
                    }
                }
                r.stack
                    .transaction()
                    .integrate(ch)
                    .commit()
                    .publish()
                    .perform(&r.env)
                    .await?;
                let after = read_dense_cell(&r.stack, &r.env, *in_l0).await?;
                let model = &mut models[*r_idx][l_idx];
                let gone: Vec<usize> = model
                    .puts
                    .iter()
                    .filter(|(v, _)| !after.contains(&dense_label(*v)))
                    .map(|(_, id)| *id)
                    .collect();
                model.covered.extend(gone);
                for (at, w) in writes.iter().enumerate() {
                    if let CellWrite::Replace(v) = w
                        && before.contains(&dense_label(*v))
                        && !writes[..at]
                            .iter()
                            .any(|p| matches!(p, CellWrite::Retract(r) if r == v))
                    {
                        model.maybe.insert(next_id);
                    }
                    if let CellWrite::Add(v) | CellWrite::Replace(v) = w
                        && after.contains(&dense_label(*v))
                    {
                        model.puts.insert((*v, next_id));
                        next_id += 1;
                    }
                }
                model
                    .check(&after)
                    .with_context(|| format!("local commit r{r_idx} l{l_idx}"))?;
            }
            DenseStep::Sync(r_idx, dl_idx) => {
                let dl = match dl_idx % 4 {
                    0 => Download::MinimalRanges,
                    1 => Download::QueriedRanges,
                    2 => Download::Operational,
                    _ => Download::Everything,
                };
                let r = &cluster.replicas[*r_idx];
                r.stack.sync(dl).perform(&r.env).await?;
                for l in 0..2 {
                    models[*r_idx][l].merge_from(&remote_model[l]);
                    remote_model[l].merge_from(&models[*r_idx][l]);
                }
            }
            DenseStep::Reopen(r_idx) => {
                cluster.reopen(*r_idx).await?;
            }
        }
    }

    cluster.converge().await?;
    for (l, remote_layer) in remote_model.iter_mut().enumerate() {
        for replica_models in models.iter().take(n) {
            remote_layer.merge_from(&replica_models[l]);
        }
    }
    for r_idx in 0..n {
        cluster.reopen(r_idx).await?;
        let r = &cluster.replicas[r_idx];
        for (l, remote_layer) in remote_model.iter().enumerate() {
            let held = read_dense_cell(&r.stack, &r.env, l == 1).await?;
            remote_layer
                .check(&held)
                .with_context(|| format!("final r{r_idx} layer={l}"))?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn probe_6_dense_cell_multilayer_separate_stores() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 7600);
    let runs = env_u64("FUZZ_RUNS", 12);
    let mut failures = Vec::new();
    for i in 0..runs {
        let seed = base_seed + i * 23;
        let mut rng = Rng::new(seed);
        let steps: Vec<DenseStep> = (0..14)
            .map(|_| {
                let r = rng.below(3);
                match rng.below(5) {
                    0..=2 => {
                        let in_l0 = rng.below(2) == 1;
                        let writes = (0..1 + rng.below(3))
                            .map(|_| {
                                let v = rng.below(5);
                                match rng.below(4) {
                                    0 | 1 => CellWrite::Add(v),
                                    2 => CellWrite::Replace(v),
                                    _ => CellWrite::Retract(v),
                                }
                            })
                            .collect();
                        DenseStep::Commit(r, in_l0, writes)
                    }
                    3 => DenseStep::Sync(r, rng.below(4)),
                    _ => DenseStep::Reopen(r),
                }
            })
            .collect();
        if let Err(err) = run_dense_program(seed, &steps).await {
            eprintln!("FAIL [probe_6] seed={seed}: {err}");
            let (mut minimal, mut min_err) = (steps, err);
            'shrink: loop {
                for at in 0..minimal.len() {
                    let mut fewer = minimal.clone();
                    fewer.remove(at);
                    if let Err(e) = run_dense_program(seed, &fewer).await {
                        minimal = fewer;
                        min_err = e;
                        continue 'shrink;
                    }
                }
                break;
            }
            eprintln!(
                "SHRUNK [probe_6] seed={seed} ({} steps): {min_err}\n  {minimal:#?}",
                minimal.len()
            );
            failures.push(format!("seed={seed}: {min_err}"));
            if failures.len() >= 3 {
                break;
            }
        }
    }
    eprintln!("SUMMARY [probe_6]: runs={runs} failures={}", failures.len());
    ensure!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    Ok(())
}

// Probe 8 (Case 1J): `dialog_notation::apply` (Branch commit) interleaved with Stack durable layer writes!
#[tokio::test]
async fn probe_8_branch_apply_interleaved_with_stack_layers() -> Result<()> {
    let mut cluster = Cluster::new(7800, 3).await?;
    run_doc(&cluster.replicas[0].stack, &cluster.replicas[0].env, CLAIMS).await?;
    cluster.converge().await?;

    // r0 writes to durable layer memory:l0 via Stack, then commits to primary via dialog_notation::apply (Branch alone).
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:0 :g/note "from-r0" :in memory:l0))"#,
    )
    .await?;
    {
        let r = &cluster.replicas[0];
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let c = check(&analyzer, CLAIMS);
        analyzer.applied(&c);
        let checked = check(&analyzer, r#"(assert (doc:0 :g/name "branch-apply-r0"))"#);
        apply(&mut analyzer, r.stack.primary(), &checked, &r.env).await?;
    }
    // Concurrently, r1 writes to memory:l0 via Stack and commits via apply!
    run_doc(
        &cluster.replicas[1].stack,
        &cluster.replicas[1].env,
        r#"(assert (doc:1 :g/note "from-r1" :in memory:l0))"#,
    )
    .await?;
    {
        let r = &cluster.replicas[1];
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let c = check(&analyzer, CLAIMS);
        analyzer.applied(&c);
        let checked = check(&analyzer, r#"(assert (doc:1 :g/name "branch-apply-r1"))"#);
        apply(&mut analyzer, r.stack.primary(), &checked, &r.env).await?;
    }
    cluster.converge().await?;
    for idx in 0..3 {
        cluster.reopen(idx).await?;
        let n0 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            Some(LAYER0),
            "app.g/note",
            "doc:0",
        )
        .await?;
        let n1 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            Some(LAYER0),
            "app.g/note",
            "doc:1",
        )
        .await?;
        let p0 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            None,
            "app.g/name",
            "doc:0",
        )
        .await?;
        let p1 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            None,
            "app.g/name",
            "doc:1",
        )
        .await?;
        ensure!(
            n0.as_deref() == Some("from-r0"),
            "PROBE 8 FAIL r{idx} n0={n0:?}"
        );
        ensure!(
            n1.as_deref() == Some("from-r1"),
            "PROBE 8 FAIL r{idx} n1={n1:?}"
        );
        ensure!(
            p0.as_deref() == Some("branch-apply-r0"),
            "PROBE 8 FAIL r{idx} p0={p0:?}"
        );
        ensure!(
            p1.as_deref() == Some("branch-apply-r1"),
            "PROBE 8 FAIL r{idx} p1={p1:?}"
        );
    }
    eprintln!("PASS probe_8_branch_apply_interleaved_with_stack_layers");
    Ok(())
}

// Probe 9 (Case 1H): Stack::assert (Replace + Retract) overtaking Stack::sync under Interposing on separate FS stores!
#[tokio::test]
async fn probe_9_replace_and_retract_overtaking_sync() -> Result<()> {
    let mut failures = Vec::new();
    for dl in [
        Download::MinimalRanges,
        Download::QueriedRanges,
        Download::Everything,
    ] {
        for at in [1u64, 3, 7, 15, 30] {
            let mut cluster = Cluster::new(7900 + at, 2).await?;
            // Both write initial value into memory:l0
            let mut init = Changes::new();
            init.associate_in(
                LAYER0.parse()?,
                "doc/title".parse()?,
                "doc:0".parse()?,
                Value::String("v0".into()),
                Cardinality::One,
            );
            init.associate_in(
                LAYER0.parse()?,
                "doc/tag".parse()?,
                "doc:0".parse()?,
                Value::String("t0".into()),
                Cardinality::Many,
            );
            cluster.replicas[0]
                .stack
                .transaction()
                .integrate(init)
                .commit()
                .publish()
                .perform(&cluster.replicas[0].env)
                .await?;
            cluster.converge().await?;

            // r0 updates doc:1 in memory:l0 and pushes.
            let mut r0_ch = Changes::new();
            r0_ch.associate_in(
                LAYER0.parse()?,
                "doc/title".parse()?,
                "doc:1".parse()?,
                Value::String("r0-v1".into()),
                Cardinality::One,
            );
            cluster.replicas[0]
                .stack
                .transaction()
                .integrate(r0_ch)
                .commit()
                .publish()
                .perform(&cluster.replicas[0].env)
                .await?;
            cluster.replicas[0]
                .stack
                .sync(Download::Everything)
                .perform(&cluster.replicas[0].env)
                .await?;

            // r1 writes doc:0 title="r1-v1" and retracts tag="t0" WHILE its sync is running (under NodeRead `at`)!
            let interposing = Interposing::new(cluster.replicas[1].env.clone());
            let stack_clone = cluster.replicas[1].stack.clone();
            let landed = Arc::new(AtomicBool::new(false));
            let landed_c = landed.clone();
            interposing.under(Under::NodeRead, at, move |env| {
                Box::pin(async move {
                    let mut ch = Changes::new();
                    ch.associate_in(
                        LAYER0.parse().unwrap(),
                        "doc/title".parse().unwrap(),
                        "doc:0".parse().unwrap(),
                        Value::String("r1-v1".into()),
                        Cardinality::One,
                    );
                    ch.dissociate_in(
                        LAYER0.parse().unwrap(),
                        "doc/tag".parse().unwrap(),
                        "doc:0".parse().unwrap(),
                        Value::String("t0".into()),
                    );
                    if stack_clone.assert(ch).perform(env).await.is_ok() {
                        landed_c.store(true, Ordering::SeqCst);
                    }
                })
            });
            let _ = cluster.replicas[1]
                .stack
                .sync(dl.clone())
                .perform(&interposing)
                .await;
            interposing.disarm();

            cluster.converge().await?;
            if landed.load(Ordering::SeqCst) {
                for idx in 0..2 {
                    cluster.reopen(idx).await?;
                    let t0 = read_one(
                        &cluster.replicas[idx].stack,
                        &cluster.replicas[idx].env,
                        Some(LAYER0),
                        "doc/title",
                        "doc:0",
                    )
                    .await?;
                    let t1 = read_one(
                        &cluster.replicas[idx].stack,
                        &cluster.replicas[idx].env,
                        Some(LAYER0),
                        "doc/title",
                        "doc:1",
                    )
                    .await?;
                    let tags = read_all(
                        &cluster.replicas[idx].stack,
                        &cluster.replicas[idx].env,
                        Some(LAYER0),
                        "doc/tag",
                        "doc:0",
                    )
                    .await?;
                    if t0.as_deref() != Some("r1-v1")
                        || t1.as_deref() != Some("r0-v1")
                        || tags.contains("t0")
                    {
                        failures.push(format!(
                            "dl={dl:?} at={at} r{idx}: t0={t0:?} t1={t1:?} tags={tags:?}"
                        ));
                    }
                }
            }
        }
    }
    eprintln!("SUMMARY [probe_9]: failures={}", failures.len());
    ensure!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    Ok(())
}
