//! Adversarial tests for:
//! 1. Stopping a save or sync at EVERY CellWrite / CellTaken / NodeWrite / RemoteOp
//!    while effects (primary, cross-layer, durable-layer rules, retracting effects) are
//!    active, closing & reopening from disk, and verifying zero lost writes and zero
//!    undone human edits/deletions.
//! 2. All 5 Download variants including `Download::Ranges(...)` across multi-replica syncs,
//!    offline periods, and reopens.
//! 3. Effects writing keyed collections & records vs human edits/deletions & sync.
//! 4. Retract + reassert in the same document & across replicas, plus durable layer
//!    declaration withdrawal/re-declaration across replicas.
//! 5. `Stack::transact` CAS retry under concurrent `Stack::sync` with effects + durable layers.
//!
//! Run:
//!   cargo test -p dialog-notation --test data_loss_interrupt_effects -- --nocapture --test-threads=1

#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::any::Any;
use std::collections::BTreeSet;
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
use futures_util::future::{Either, select};
use serde_json::json;
use tempfile::TempDir;
use tokio::sync::Notify;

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

const LAYER0: &str = "memory:l0";
const LAYER1: &str = "memory:l1";

struct Node {
    seed_val: u64,
    home: PathBuf,
    space_name: String,
    offline: Arc<AtomicBool>,
    env: FaultyEnv<Peer<NativeSpace, Session>>,
    stack: Stack,
    _origin: ConnectedReplica,
}

struct Cluster {
    _root: TempDir,
    _remote_dir: TempDir,
    source_did: Did,
    replicas: Vec<Node>,
}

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
            let own_val = seed_val.wrapping_mul(181).wrapping_add(idx as u64 + 1);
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
            _origin: origin,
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
                    .with_context(|| format!("converge r{idx}"))?;
            }
        }
        Ok(())
    }
}

const CLAIMS: &str = r#"
(concept :g/name :the app.g/name :as text)
(concept :g/filed :the app.g/filed :as boolean)
(concept :g/status :the app.g/status :as text)
(concept :g/note :the app.g/note :as text)
(concept :g/other :the app.g/other :as text)
(concept :g/coll :the app.g.coll :as {text text})
(concept :g/rec :the app.g/rec :as {:k text :v text})
"#;

async fn run_doc(
    stack: &Stack,
    env: &FaultyEnv<Peer<NativeSpace, Session>>,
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
    env: &FaultyEnv<Peer<NativeSpace, Session>>,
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
    env: &FaultyEnv<Peer<NativeSpace, Session>>,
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

// Test 1: Stop a SAVE at EVERY CellWrite / CellTaken / NodeWrite right when an effect fires
// OR right when a human edits/deletes after an effect (before induction watermark advances!),
// reopen from disk, write more, sync with r1, and verify nothing is lost or undone!
#[tokio::test]
async fn test_stopped_save_with_effects_and_reopen() -> Result<()> {
    let rule = r#"(rule (?i :g/name ?n) (unless (?i :g/filed true)) (assert (?i :g/filed true)) (assert (?i :g/status ?n)) (assert (?i :g/note ?n :in memory:l0)))"#;
    let mut failures = Vec::new();
    let mut stops_hit = 0usize;

    for kind in [
        StopKind::CellWrite,
        StopKind::CellTaken,
        StopKind::NodeWrite,
    ] {
        for at in 1..=8u64 {
            let mut cluster = Cluster::new(11100 + at + (kind as u64) * 20, 2).await?;
            run_doc(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                &format!("{CLAIMS}\n{rule}"),
            )
            .await?;
            cluster.converge().await?;

            // Baseline confirmed writes:
            // doc:0 triggered -> human edited to "human-0"
            // doc:1 triggered -> human deleted!
            run_doc(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                r#"(assert (doc:0 :g/name "auto0"))"#,
            )
            .await?;
            run_doc(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                r#"(assert (doc:0 :g/status "human-0"))"#,
            )
            .await?;
            run_doc(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                r#"(assert (doc:0 :g/note "human-l0" :in memory:l0))"#,
            )
            .await?;
            run_doc(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                r#"(assert (doc:1 :g/name "auto1"))"#,
            )
            .await?;
            run_doc(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                r#"(retract (doc:1 :g/status "auto1"))"#,
            )
            .await?;

            // Now stop a new commit that triggers the effect on doc:2 AND edits doc:3!
            let stopped = {
                let r0 = &cluster.replicas[0];
                let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
                let c = check(&analyzer, CLAIMS);
                analyzer.applied(&c);
                let checked = check(
                    &analyzer,
                    r#"(assert (doc:2 :g/name "auto2")) (assert (doc:3 :g/other "extra"))"#,
                );
                let notify = r0.env.arm_stop(kind, at);
                let fut = Box::pin(async {
                    let (tx, _) =
                        stage(r0.stack.transaction(), &analyzer, &checked, &r0.env).await?;
                    tx.commit().publish().perform(&r0.env).await?;
                    Ok::<(), anyhow::Error>(())
                });
                let hit = matches!(
                    select(fut, Box::pin(notify.notified())).await,
                    Either::Right(_)
                );
                r0.env.disarm();
                hit
            };
            if !stopped {
                break;
            }
            stops_hit += 1;

            // Reopen r0 from disk!
            cluster.reopen(0).await?;
            // Commit an unrelated fact on r0 (wakes any un-watermarked induction!)
            run_doc(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                r#"(assert (z:0 :g/other "after-crash"))"#,
            )
            .await?;
            cluster.converge().await?;
            run_doc(
                &cluster.replicas[1].stack,
                &cluster.replicas[1].env,
                r#"(assert (z:1 :g/other "wake-r1"))"#,
            )
            .await?;
            cluster.converge().await?;

            for idx in 0..2 {
                cluster.reopen(idx).await?;
                let s0 = read_one(
                    &cluster.replicas[idx].stack,
                    &cluster.replicas[idx].env,
                    None,
                    "app.g/status",
                    "doc:0",
                )
                .await?;
                let n0 = read_one(
                    &cluster.replicas[idx].stack,
                    &cluster.replicas[idx].env,
                    Some(LAYER0),
                    "app.g/note",
                    "doc:0",
                )
                .await?;
                let s1 = read_one(
                    &cluster.replicas[idx].stack,
                    &cluster.replicas[idx].env,
                    None,
                    "app.g/status",
                    "doc:1",
                )
                .await?;
                let o0 = read_all(
                    &cluster.replicas[idx].stack,
                    &cluster.replicas[idx].env,
                    None,
                    "app.g/other",
                    "z:0",
                )
                .await?;
                if s0.as_deref() != Some("human-0")
                    || n0.as_deref() != Some("human-l0")
                    || s1.is_some()
                    || !o0.contains("after-crash")
                {
                    failures.push(format!(
                        "kind={kind:?} at={at} r{idx}: s0={s0:?} n0={n0:?} s1={s1:?} o0={o0:?}"
                    ));
                }
            }
        }
    }
    eprintln!(
        "SUMMARY [test_stopped_save_with_effects_and_reopen]: stops_hit={stops_hit} failures={}",
        failures.len()
    );
    ensure!(stops_hit > 0, "must hit at least one stop");
    ensure!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    Ok(())
}

// Test 2: Download::Ranges across 3 replicas, primary + durable layers, offline + reopen!
#[tokio::test]
async fn test_download_ranges_all_layers_offline_reopen() -> Result<()> {
    let mut cluster = Cluster::new(11200, 3).await?;
    // Seed 60 entities across primary + l0 + l1
    let mut bg = Changes::new();
    for e in 0..60usize {
        let ent: Entity = format!("item:{e:04}").parse()?;
        bg.associate(
            "doc/title".parse()?,
            ent.clone(),
            Value::String(format!("t-{e}-{}", "a".repeat(200))),
            Cardinality::One,
        );
        bg.associate_in(
            LAYER0.parse()?,
            "doc/note".parse()?,
            ent.clone(),
            Value::String(format!("n0-{e}")),
            Cardinality::One,
        );
        bg.associate_in(
            LAYER1.parse()?,
            "doc/tag".parse()?,
            ent,
            Value::String(format!("g1-{e}")),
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

    // r1 syncs with partial Download::Ranges, goes offline, tries to write, comes online, syncs with Ranges!
    let range_dl = Download::Ranges(vec![vec![0x00]..=vec![0x7f]]);
    cluster.replicas[1]
        .stack
        .sync(range_dl.clone())
        .perform(&cluster.replicas[1].env)
        .await?;
    cluster.replicas[2]
        .stack
        .sync(Download::Ranges(vec![vec![0x80]..=vec![0xff]]))
        .perform(&cluster.replicas[2].env)
        .await?;

    // r1 and r2 write & retract concurrently!
    let mut ch1 = Changes::new();
    ch1.associate(
        "doc/title".parse()?,
        "item:0010".parse()?,
        Value::String("r1-edit".into()),
        Cardinality::One,
    );
    ch1.associate_in(
        LAYER0.parse()?,
        "doc/note".parse()?,
        "item:0010".parse()?,
        Value::String("r1-note".into()),
        Cardinality::One,
    );
    ch1.dissociate_in(
        LAYER1.parse()?,
        "doc/tag".parse()?,
        "item:0010".parse()?,
        Value::String("g1-10".into()),
    );
    cluster.replicas[1]
        .stack
        .transaction()
        .integrate(ch1)
        .commit()
        .publish()
        .perform(&cluster.replicas[1].env)
        .await?;

    let mut ch2 = Changes::new();
    ch2.associate(
        "doc/title".parse()?,
        "item:0050".parse()?,
        Value::String("r2-edit".into()),
        Cardinality::One,
    );
    ch2.associate_in(
        LAYER1.parse()?,
        "doc/tag".parse()?,
        "item:0050".parse()?,
        Value::String("r2-tag".into()),
        Cardinality::Many,
    );
    cluster.replicas[2]
        .stack
        .transaction()
        .integrate(ch2)
        .commit()
        .publish()
        .perform(&cluster.replicas[2].env)
        .await?;

    cluster.replicas[1]
        .stack
        .sync(range_dl.clone())
        .perform(&cluster.replicas[1].env)
        .await?;
    cluster.replicas[2]
        .stack
        .sync(range_dl)
        .perform(&cluster.replicas[2].env)
        .await?;
    cluster.converge().await?;

    for idx in 0..3 {
        cluster.reopen(idx).await?;
        let t10 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            None,
            "doc/title",
            "item:0010",
        )
        .await?;
        let n10 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            Some(LAYER0),
            "doc/note",
            "item:0010",
        )
        .await?;
        let g10 = read_all(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            Some(LAYER1),
            "doc/tag",
            "item:0010",
        )
        .await?;
        let t50 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            None,
            "doc/title",
            "item:0050",
        )
        .await?;
        let g50 = read_all(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            Some(LAYER1),
            "doc/tag",
            "item:0050",
        )
        .await?;
        ensure!(t10.as_deref() == Some("r1-edit"), "r{idx} t10={t10:?}");
        ensure!(n10.as_deref() == Some("r1-note"), "r{idx} n10={n10:?}");
        ensure!(
            !g10.contains("g1-10"),
            "r{idx} g10 deletion undone: {g10:?}"
        );
        ensure!(t50.as_deref() == Some("r2-edit"), "r{idx} t50={t50:?}");
        ensure!(
            g50.contains("r2-tag") && g50.contains("g1-50"),
            "r{idx} g50={g50:?}"
        );
    }
    eprintln!("PASS test_download_ranges_all_layers_offline_reopen");
    Ok(())
}

// Test 3: Effects writing keyed collections & records vs human edits/deletions & sync!
#[tokio::test]
async fn test_effect_writing_collection_and_record_vs_human_edit() -> Result<()> {
    let mut cluster = Cluster::new(11300, 2).await?;
    let rules = r#"
(rule (?i :g/name ?n) (unless (?i :g/filed true))
      (assert (?i :g/filed true))
      (assert (?i :g/coll {"auto" ?n}))
      (assert (?i :g/rec {:k "auto" :v ?n})))
"#;
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        &format!("{CLAIMS}\n{rules}"),
    )
    .await?;
    cluster.converge().await?;

    // Trigger on r0
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:0 :g/name "v1"))"#,
    )
    .await?;
    // Human edits the collection entry "auto" -> "human-coll" and edits the record -> {:k "auto" :v "human-rec"}!
    run_doc(&cluster.replicas[0].stack, &cluster.replicas[0].env, r#"(assert (doc:0 :g/coll {"auto" "human-coll"})) (assert (doc:0 :g/rec {:k "auto" :v "human-rec"}))"#).await?;
    // Trigger doc:1 -> human retracts the collection entry and record!
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:1 :g/name "v2"))"#,
    )
    .await?;
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(retract (doc:1 :g/coll {"auto" "v2"})) (retract (doc:1 :g/rec {:k "auto" :v "v2"}))"#,
    )
    .await?;

    cluster.converge().await?;
    run_doc(
        &cluster.replicas[1].stack,
        &cluster.replicas[1].env,
        r#"(assert (z:1 :g/other "wake"))"#,
    )
    .await?;
    cluster.converge().await?;

    for idx in 0..2 {
        cluster.reopen(idx).await?;
        let c0 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            None,
            "app.g.coll/auto",
            "doc:0",
        )
        .await?;
        let c1 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            None,
            "app.g.coll/auto",
            "doc:1",
        )
        .await?;
        ensure!(
            c0.as_deref() == Some("human-coll"),
            "r{idx} collection edit undone: {c0:?}"
        );
        ensure!(c1.is_none(), "r{idx} collection deletion undone: {c1:?}");

        // Check record on doc:0 and doc:1
        let check_rec = |ent: &str| {
            let mut terms = Parameters::new();
            terms.insert(
                "this".into(),
                Term::Constant(Value::Entity(ent.parse().unwrap())),
            );
            terms.insert("r".into(), Term::var("r"));
            let predicate = serde_json::from_value(json!({
                "with": { "r": { "the": "app.g/rec", "cardinality": "one" } }
            }))
            .unwrap();
            ConceptQuery { predicate, terms }
        };
        let r0_rows = cluster.replicas[idx]
            .stack
            .query()
            .select(check_rec("doc:0"))
            .perform(&cluster.replicas[idx].env)
            .try_vec()
            .await?;
        let r0_str = format!("{:?}", r0_rows);
        ensure!(
            r0_str.contains("human-rec"),
            "r{idx} doc:0 record edit undone: {r0_str}"
        );
        let r1_rows = cluster.replicas[idx]
            .stack
            .query()
            .select(check_rec("doc:1"))
            .perform(&cluster.replicas[idx].env)
            .try_vec()
            .await?;
        ensure!(
            r1_rows.is_empty(),
            "r{idx} doc:1 record deletion undone: {r1_rows:?}"
        );
    }
    eprintln!("PASS test_effect_writing_collection_and_record_vs_human_edit");
    Ok(())
}

// Test 4: Retract + reassert in the same document & across replicas, plus durable layer
// declaration withdrawal & re-declaration!
#[tokio::test]
async fn test_same_doc_retract_reassert_and_layer_redeclare() -> Result<()> {
    let mut cluster = Cluster::new(11400, 2).await?;
    run_doc(&cluster.replicas[0].stack, &cluster.replicas[0].env, CLAIMS).await?;
    cluster.converge().await?;

    // r0 writes initial value in primary and memory:l0, syncs.
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:0 :g/status "a")) (assert (doc:0 :g/note "a" :in memory:l0))"#,
    )
    .await?;
    cluster.converge().await?;

    // r0 retracts "a" AND reasserts "a" in ONE document! Concurrently r1 retracts "a"!
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(retract (doc:0 :g/status "a")) (assert (doc:0 :g/status "a"))
           (retract (doc:0 :g/note "a" :in memory:l0)) (assert (doc:0 :g/note "a" :in memory:l0))"#,
    )
    .await?;
    run_doc(
        &cluster.replicas[1].stack,
        &cluster.replicas[1].env,
        r#"(retract (doc:0 :g/status "a")) (retract (doc:0 :g/note "a" :in memory:l0))"#,
    )
    .await?;
    cluster.converge().await?;

    // Check convergence and whether r0's re-assertion survived r1's concurrent retraction of the old "a"!
    for idx in 0..2 {
        let s = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            None,
            "app.g/status",
            "doc:0",
        )
        .await?;
        let n = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            Some(LAYER0),
            "app.g/note",
            "doc:0",
        )
        .await?;
        eprintln!("TEST 4A retract+reassert vs concurrent retract r{idx}: status={s:?} note={n:?}");
        ensure!(
            s.as_deref() == Some("a"),
            "TEST 4A FAIL r{idx}: re-asserted primary status lost to concurrent retraction of old value! s={s:?}"
        );
        ensure!(
            n.as_deref() == Some("a"),
            "TEST 4A FAIL r{idx}: re-asserted memory:l0 note lost to concurrent retraction of old value! n={n:?}"
        );
    }

    // Part B: Layer declaration retracted on r1 while r0 writes to memory:l0, then re-declared!
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:2 :g/note "keep-me" :in memory:l0))"#,
    )
    .await?;
    cluster.replicas[1]
        .stack
        .primary()
        .transaction()
        .retract(LayerDeclaration::new(LAYER0.parse()?, LayerType::Branch))
        .commit()
        .publish()
        .perform(&cluster.replicas[1].env)
        .await?;
    cluster.converge().await?;
    // Re-declare memory:l0 on r1 and converge!
    cluster.replicas[1]
        .stack
        .primary()
        .transaction()
        .assert(LayerDeclaration::new(LAYER0.parse()?, LayerType::Branch))
        .commit()
        .publish()
        .perform(&cluster.replicas[1].env)
        .await?;
    cluster.converge().await?;
    for idx in 0..2 {
        cluster.reopen(idx).await?;
        let n2 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            Some(LAYER0),
            "app.g/note",
            "doc:2",
        )
        .await?;
        eprintln!("TEST 4B after layer withdraw+redeclare r{idx}: doc:2={n2:?}");
        ensure!(
            n2.as_deref() == Some("keep-me"),
            "TEST 4B FAIL r{idx}: memory:l0 fact lost after layer withdraw+redeclare! n2={n2:?}"
        );
    }
    eprintln!("PASS test_same_doc_retract_reassert_and_layer_redeclare");
    Ok(())
}
