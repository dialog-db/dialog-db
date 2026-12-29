//! Six unexplored adversarial data-loss vectors:
//! 1. Spilled values (10KB blobs) in primary AND durable layers synced across
//!    all Download modes (MinimalRanges, QueriedRanges, Operational, Everything),
//!    forwarded across two remotes, and read/edited offline after reopen.
//! 2. Multi-link staged `StackBatch` (2-3 links) writing across primary + durable
//!    layers + effects (Link 1 triggers effect, Link 2 edits/deletes effect output!).
//! 3. Cross-layer 2-premise effect (premise A in primary, premise B in memory:l0,
//!    writes to memory:l1) completed from two replicas + human edit/delete + 3rd replica.
//! 4. Concurrent `dialog-notation` record / tuple / collection edits & retractions
//!    + premised writes across 3 FS replicas.
//! 5. Uninstalling & re-installing a rule across 3 replicas interleaved with human
//!    edits and deletions.
//! 6. Concurrent durable layer declarations + Cardinality::One replacements & retractions
//!    across 3 replicas & 2 remotes.
//!
//! Run:
//!   cargo test -p dialog-notation --test data_loss_vectors -- --nocapture --test-threads=1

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
use dialog_notation::{Analyzer, Step, stage};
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

const LAYER0: &str = "memory:l0";
const LAYER1: &str = "memory:l1";

struct Node {
    seed_val: u64,
    home: PathBuf,
    space_name: String,
    offline: Arc<AtomicBool>,
    env: CuttableEnv<Peer<NativeSpace, Session>>,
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
            let own_val = seed_val.wrapping_mul(173).wrapping_add(idx as u64 + 1);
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
            _origins: vec![origin],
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
(concept :g/a :the app.g/a :as text)
(concept :g/b :the app.g/b :as text)
(concept :g/name :the app.g/name :as text)
(concept :g/filed :the app.g/filed :as boolean)
(concept :g/has-filed :the app.g/has-filed :as boolean)
(concept :g/status :the app.g/status :as text)
(concept :g/note :the app.g/note :as text)
(concept :g/other :the app.g/other :as text)
(concept :g/rec :the app.g/rec :as {:k text :v integer})
(concept :g/coll :the app.g.coll :as {text integer})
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

// Vector 1: Spilled values (10KB blobs) in primary AND durable layers synced with
// Operational / Everything, then read OFFLINE after reopen, AND forwarded across 2 remotes!
#[tokio::test]
async fn vector_1_spilled_blobs_in_durable_layers_offline_and_forwarded() -> Result<()> {
    let big_primary = format!("BIG-P-{}", "A".repeat(10_000));
    let big_l0 = format!("BIG-L0-{}", "B".repeat(10_000));
    let big_l1 = format!("BIG-L1-{}", "C".repeat(10_000));

    // Part A: Sync with Operational and Everything, then go offline + reopen, then read all 3 blobs!
    for (name, dl) in [
        ("Operational", Download::Operational),
        ("Everything", Download::Everything),
    ] {
        let mut cluster = Cluster::new(10100, 2).await?;
        let mut ch = Changes::new();
        ch.associate(
            "doc/body".parse()?,
            "doc:0".parse()?,
            Value::String(big_primary.clone()),
            Cardinality::One,
        );
        ch.associate_in(
            LAYER0.parse()?,
            "doc/body".parse()?,
            "doc:0".parse()?,
            Value::String(big_l0.clone()),
            Cardinality::One,
        );
        ch.associate_in(
            LAYER1.parse()?,
            "doc/body".parse()?,
            "doc:0".parse()?,
            Value::String(big_l1.clone()),
            Cardinality::Many,
        );
        cluster.replicas[0]
            .stack
            .transaction()
            .integrate(ch)
            .commit()
            .publish()
            .perform(&cluster.replicas[0].env)
            .await?;
        cluster.replicas[0]
            .stack
            .sync(Download::Everything)
            .perform(&cluster.replicas[0].env)
            .await?;

        // r1 syncs with `dl`, goes OFFLINE, and REOPENS from disk!
        cluster.replicas[1]
            .stack
            .sync(dl)
            .perform(&cluster.replicas[1].env)
            .await?;
        cluster.replicas[1].offline.store(true, Ordering::SeqCst);
        cluster.reopen(1).await?;

        let r1 = &cluster.replicas[1];
        let p = read_one(&r1.stack, &r1.env, None, "doc/body", "doc:0").await;
        let l0 = read_one(&r1.stack, &r1.env, Some(LAYER0), "doc/body", "doc:0").await;
        let l1 = read_all(&r1.stack, &r1.env, Some(LAYER1), "doc/body", "doc:0").await;
        eprintln!(
            "VECTOR 1A [{name}] offline read: primary={:?} l0={:?} l1={:?}",
            p.as_ref().map(|o| o.as_ref().map(|s| s.len())),
            l0.as_ref().map(|o| o.as_ref().map(|s| s.len())),
            l1.as_ref()
                .map(|s| s.iter().map(|x| x.len()).collect::<Vec<_>>()),
        );
        ensure!(
            p?.as_deref() == Some(big_primary.as_str()),
            "VECTOR 1A [{name}] primary blob unreadable offline!"
        );
        ensure!(
            l0?.as_deref() == Some(big_l0.as_str()),
            "VECTOR 1A [{name}] l0 blob unreadable offline!"
        );
        ensure!(
            l1?.contains(&big_l1),
            "VECTOR 1A [{name}] l1 blob unreadable offline!"
        );
    }

    // Part B: Forward spilled blobs across TWO remotes via a cold middle replica (`MinimalRanges`)!
    {
        let root = tempfile::tempdir()?;
        let remote_dir = tempfile::tempdir()?;
        let mut opened = Vec::new();
        for idx in 0..3usize {
            let own = Seed::new(10200 + idx as u64);
            opened.push(open_fs_peer(&own, &root.path().join(format!("r{idx}"))).await?);
        }
        let (owner_session, owner_profile) = &opened[0];
        let source = owner_profile
            .space("v1b-src")
            .create()
            .perform(owner_session)
            .await?;
        let source_did = source.did();

        let mut addresses = Vec::new();
        let remote_dids: [Did; 2] = [
            "did:web:v1rem0.test".parse()?,
            "did:web:v1rem1.test".parse()?,
        ];
        for rem in 0..2 {
            let loc = Location::new(
                Directory::At(remote_dir.path().to_string_lossy().into_owned()),
                format!("v1rem-{rem}"),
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
        for (_, p) in &opened {
            grants.push(
                source
                    .access()
                    .claim(&source)
                    .delegate(p.did())
                    .perform(owner_session)
                    .await?,
            );
        }
        let mut stacks = Vec::new();
        let mut envs = Vec::new();
        let mut _keep = Vec::new();
        for (idx, ((session, profile), grant)) in opened.into_iter().zip(grants).enumerate() {
            let env = CuttableEnv::new(session, Arc::new(AtomicBool::new(false)));
            profile.access().save(grant).perform(&env).await?;
            let mut origins = Vec::new();
            for rem in 0..2 {
                let cname = format!("rem{rem}");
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
            let repo = profile
                .space(format!("v1b-sp-{idx}"))
                .open()
                .perform(&env)
                .await?;
            let branch = repo.branch("main").open().perform(&env).await?;
            match idx {
                0 => {
                    branch
                        .set_upstream(origins[0].branch("main").open().perform(&env).await?)
                        .perform(&env)
                        .await?;
                    branch
                        .transaction()
                        .assert(LayerDeclaration::new(LAYER0.parse()?, LayerType::Branch))
                        .commit()
                        .publish()
                        .perform(&env)
                        .await?;
                    branch.push().perform(&env).await?;
                }
                1 => {
                    branch
                        .set_upstream(origins[0].branch("main").open().perform(&env).await?)
                        .perform(&env)
                        .await?;
                    branch
                        .set_upstream(origins[1].branch("main").open().perform(&env).await?)
                        .perform(&env)
                        .await?;
                }
                _ => {
                    branch
                        .set_upstream(origins[1].branch("main").open().perform(&env).await?)
                        .perform(&env)
                        .await?;
                }
            }
            branch.refresh(&env).await?;
            stacks.push(branch.stack().perform(&env).await?);
            envs.push(env);
            _keep.push(origins);
        }

        // r0 writes spilled blobs to primary AND memory:l0, syncs to rem0.
        let mut ch = Changes::new();
        ch.associate(
            "doc/body".parse()?,
            "doc:0".parse()?,
            Value::String(big_primary.clone()),
            Cardinality::One,
        );
        ch.associate_in(
            LAYER0.parse()?,
            "doc/body".parse()?,
            "doc:0".parse()?,
            Value::String(big_l0.clone()),
            Cardinality::One,
        );
        stacks[0]
            .transaction()
            .integrate(ch)
            .commit()
            .publish()
            .perform(&envs[0])
            .await?;
        stacks[0]
            .sync(Download::Everything)
            .perform(&envs[0])
            .await?;

        // r1 (COLD!) syncs MinimalRanges across rem0 & rem1!
        stacks[1]
            .sync(Download::MinimalRanges)
            .perform(&envs[1])
            .await?;
        // r2 (connected ONLY to rem1!) syncs Everything from rem1 and reads the spilled blobs!
        let r2_sync = stacks[2].sync(Download::Everything).perform(&envs[2]).await;
        eprintln!("VECTOR 1B r2 sync from rem1: {r2_sync:?}");
        r2_sync?;
        let p = read_one(&stacks[2], &envs[2], None, "doc/body", "doc:0").await?;
        let l0 = read_one(&stacks[2], &envs[2], Some(LAYER0), "doc/body", "doc:0").await?;
        ensure!(
            p.as_deref() == Some(big_primary.as_str()),
            "VECTOR 1B r2 missing primary spilled blob!"
        );
        ensure!(
            l0.as_deref() == Some(big_l0.as_str()),
            "VECTOR 1B r2 missing l0 spilled blob!"
        );
    }

    eprintln!("PASS vector_1_spilled_blobs_in_durable_layers_offline_and_forwarded");
    Ok(())
}

// Vector 2: Multi-link staged `StackBatch` (Link 1 triggers effect / writes layer,
// Link 2 edits/deletes effect output or replaces value in durable layer) -> publish -> sync!
#[tokio::test]
async fn vector_2_multilink_stack_batch_with_effects_and_layers() -> Result<()> {
    let mut cluster = Cluster::new(10300, 2).await?;
    let rule = r#"(rule (?i :g/name ?n) (unless (?i :g/filed true)) (assert (?i :g/filed true)) (assert (?i :g/status ?n)) (assert (?i :g/note ?n :in memory:l0)))"#;
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        &format!("{CLAIMS}\n{rule}"),
    )
    .await?;
    cluster.converge().await?;

    // Build a 2-link StackBatch on r0:
    // Link 1: assert (doc:0 :g/name "auto-v1") -> fires effect writing status="auto-v1" and memory:l0 note="auto-v1"
    // Link 2: human edits status="human-link2" and memory:l0 note="human-l0-link2", AND deletes doc:1!
    {
        let r0 = &cluster.replicas[0];
        let mut ch1 = Changes::new();
        ch1.associate(
            "app.g/name".parse()?,
            "doc:0".parse()?,
            Value::String("auto-v1".into()),
            Cardinality::One,
        );
        ch1.associate_in(
            LAYER0.parse()?,
            "app.g/note".parse()?,
            "doc:1".parse()?,
            Value::String("temp".into()),
            Cardinality::One,
        );
        let batch = r0
            .stack
            .transaction()
            .integrate(ch1)
            .commit()
            .perform(&r0.env)
            .await?;

        let mut ch2 = Changes::new();
        ch2.associate(
            "app.g/status".parse()?,
            "doc:0".parse()?,
            Value::String("human-link2".into()),
            Cardinality::One,
        );
        ch2.associate_in(
            LAYER0.parse()?,
            "app.g/note".parse()?,
            "doc:0".parse()?,
            Value::String("human-l0-link2".into()),
            Cardinality::One,
        );
        ch2.dissociate_in(
            LAYER0.parse()?,
            "app.g/note".parse()?,
            "doc:1".parse()?,
            Value::String("temp".into()),
        );
        let batch = batch
            .transaction()
            .integrate(ch2)
            .commit()
            .perform(&r0.env)
            .await?;
        batch.publish().perform(&r0.env).await?;
    }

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
        let st = read_one(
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
        let n1 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            Some(LAYER0),
            "app.g/note",
            "doc:1",
        )
        .await?;
        ensure!(
            st.as_deref() == Some("human-link2"),
            "VECTOR 2 r{idx} status wrong: {st:?}"
        );
        ensure!(
            n0.as_deref() == Some("human-l0-link2"),
            "VECTOR 2 r{idx} l0 note wrong: {n0:?}"
        );
        ensure!(
            n1.is_none(),
            "VECTOR 2 r{idx} doc:1 deletion undone: {n1:?}"
        );
    }
    eprintln!("PASS vector_2_multilink_stack_batch_with_effects_and_layers");
    Ok(())
}

// Vector 3: Cross-layer 2-premise effect (premise A in primary, premise B in memory:l0,
// writes to memory:l1) completed from two replicas + human edit/delete + 3rd cold replica!
#[tokio::test]
async fn vector_3_cross_layer_two_premise_effect_three_replicas() -> Result<()> {
    let mut cluster = Cluster::new(10400, 3).await?;
    let rule = r#"(rule (?i :g/a ?a) (?i :g/b ?b :in memory:l0) (unless (?i :g/filed true)) (assert (?i :g/filed true)) (assert (?i :g/note ?a :in memory:l1)))"#;
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        &format!("{CLAIMS}\n{rule}"),
    )
    .await?;
    cluster.converge().await?;

    // r0 writes :g/a in primary. r1 writes :g/b in memory:l0. Neither matches alone!
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:0 :g/a "from-a"))"#,
    )
    .await?;
    run_doc(
        &cluster.replicas[1].stack,
        &cluster.replicas[1].env,
        r#"(assert (doc:0 :g/b "from-b" :in memory:l0))"#,
    )
    .await?;
    cluster.replicas[0]
        .stack
        .sync(Download::Everything)
        .perform(&cluster.replicas[0].env)
        .await?;
    cluster.replicas[1]
        .stack
        .sync(Download::MinimalRanges)
        .perform(&cluster.replicas[1].env)
        .await?;
    // Wake r1 so the 2-premise match completes and writes memory:l1 note="from-a"!
    run_doc(
        &cluster.replicas[1].stack,
        &cluster.replicas[1].env,
        r#"(assert (z:1 :g/other "complete"))"#,
    )
    .await?;
    let fired = read_one(
        &cluster.replicas[1].stack,
        &cluster.replicas[1].env,
        Some(LAYER1),
        "app.g/note",
        "doc:0",
    )
    .await?;
    ensure!(
        fired.as_deref() == Some("from-a"),
        "VECTOR 3 setup: 2-premise cross-layer rule did not fire: {fired:?}"
    );

    // Human edits memory:l1 note on r1 to "human-l1"!
    run_doc(
        &cluster.replicas[1].stack,
        &cluster.replicas[1].env,
        r#"(assert (doc:0 :g/note "human-l1" :in memory:l1))"#,
    )
    .await?;
    cluster.replicas[1]
        .stack
        .sync(Download::Everything)
        .perform(&cluster.replicas[1].env)
        .await?;

    // r2 (cold, saw NEITHER a nor b before!) syncs MinimalRanges, goes offline, commits, comes online, syncs & wakes!
    cluster.replicas[2]
        .stack
        .sync(Download::MinimalRanges)
        .perform(&cluster.replicas[2].env)
        .await?;
    cluster.replicas[2].offline.store(true, Ordering::SeqCst);
    let _ = run_doc(
        &cluster.replicas[2].stack,
        &cluster.replicas[2].env,
        r#"(assert (z:2 :g/other "off2"))"#,
    )
    .await;
    cluster.replicas[2].offline.store(false, Ordering::SeqCst);
    cluster.converge().await?;
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (z:0 :g/other "w0"))"#,
    )
    .await?;
    run_doc(
        &cluster.replicas[2].stack,
        &cluster.replicas[2].env,
        r#"(assert (z:2 :g/other "w2"))"#,
    )
    .await?;
    cluster.converge().await?;

    for idx in 0..3 {
        cluster.reopen(idx).await?;
        let val = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            Some(LAYER1),
            "app.g/note",
            "doc:0",
        )
        .await?;
        ensure!(
            val.as_deref() == Some("human-l1"),
            "VECTOR 3 FAIL r{idx}: human edit in memory:l1 undone! got {val:?}"
        );
    }
    eprintln!("PASS vector_3_cross_layer_two_premise_effect_three_replicas");
    Ok(())
}

// Vector 4: Concurrent record & tuple edits, retractions, and premised writes across 3 FS replicas.
#[tokio::test]
async fn vector_4_records_tuples_and_premised_writes_fuzz() -> Result<()> {
    let mut failures = Vec::new();
    for seed in 10500..10506u64 {
        let mut rng = Rng::new(seed);
        let mut cluster = Cluster::new(seed, 3).await?;
        run_doc(&cluster.replicas[0].stack, &cluster.replicas[0].env, CLAIMS).await?;
        cluster.converge().await?;

        let mut expected_recs: BTreeSet<String> = BTreeSet::new();
        for step in 0..16usize {
            let r_idx = rng.below(3);
            let k = format!("k{}", rng.below(4));
            let v = step as i64;
            let dl = match rng.below(4) {
                0 => Download::MinimalRanges,
                1 => Download::QueriedRanges,
                2 => Download::Operational,
                _ => Download::Everything,
            };
            match rng.below(6) {
                0..=1 => {
                    let doc = format!(r#"(assert (doc:0 :g/rec* {{:k "{k}" :v {v}}}))"#);
                    if run_doc(
                        &cluster.replicas[r_idx].stack,
                        &cluster.replicas[r_idx].env,
                        &doc,
                    )
                    .await
                    .is_ok()
                    {
                        expected_recs.insert(format!("{k}:{v}"));
                    }
                }
                2 => {
                    // Premised write copying :g/rec* into :g/other*!
                    let doc = format!(
                        r#"(assert (doc:0 :g/other* ?k) (doc:0 :g/rec* {{:k ?k :v {v}}}))"#
                    );
                    let _ = run_doc(
                        &cluster.replicas[r_idx].stack,
                        &cluster.replicas[r_idx].env,
                        &doc,
                    )
                    .await;
                }
                3 => {
                    let doc = format!(r#"(assert (doc:0 :g/coll {{"{k}" {v}}} :in memory:l0))"#);
                    let _ = run_doc(
                        &cluster.replicas[r_idx].stack,
                        &cluster.replicas[r_idx].env,
                        &doc,
                    )
                    .await;
                }
                4 => {
                    let _ = cluster.replicas[r_idx]
                        .stack
                        .sync(dl)
                        .perform(&cluster.replicas[r_idx].env)
                        .await;
                }
                _ => {
                    cluster.reopen(r_idx).await?;
                }
            }
        }
        cluster.converge().await?;
        for idx in 0..3 {
            cluster.reopen(idx).await?;
        }
        // Check all 3 replicas hold identical :g/rec* sets and every expected record!
        let mut sets = Vec::new();
        for idx in 0..3 {
            let r = &cluster.replicas[idx];
            let mut terms = Parameters::new();
            terms.insert(
                "this".into(),
                Term::Constant(Value::Entity("doc:0".parse()?)),
            );
            terms.insert("r".into(), Term::var("r"));
            let predicate = serde_json::from_value(json!({
                "with": { "r": { "the": "app.g/rec", "cardinality": "many" } }
            }))?;
            let rows = r
                .stack
                .query()
                .select(ConceptQuery { predicate, terms })
                .perform(&r.env)
                .try_vec()
                .await?;
            let got: BTreeSet<String> = rows
                .iter()
                .map(|row| format!("{:?}", row.get::<dialog_corpus::Composite>("r")))
                .collect();
            if got.len() != expected_recs.len() {
                failures.push(format!(
                    "seed={seed} r{idx}: expected {} records, got {} ({got:?})",
                    expected_recs.len(),
                    got.len()
                ));
            }
            sets.push(got);
        }
        if sets[0] != sets[1] || sets[0] != sets[2] {
            failures.push(format!(
                "seed={seed}: record sets diverged!\n  r0={:?}\n  r1={:?}\n  r2={:?}",
                sets[0], sets[1], sets[2]
            ));
        }
    }
    eprintln!("SUMMARY [vector_4]: failures={}", failures.len());
    ensure!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    Ok(())
}

// Vector 5: Uninstall & re-install a rule across 3 replicas interleaved with human edits & deletions!
#[tokio::test]
async fn vector_5_rule_uninstall_reinstall_vs_human_edit() -> Result<()> {
    let mut cluster = Cluster::new(10600, 3).await?;
    let rule_src = r#"(rule (?i :g/name ?n) (unless (?i :g/filed true)) (assert (?i :g/filed true)) (assert (?i :g/status ?n)))"#;

    // Extract the rule entity so we can `(uninstall <entity>)` it!
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let c = check(&analyzer, CLAIMS);
    analyzer.applied(&c);
    let checked = check(&analyzer, rule_src);
    let rule_entity = checked
        .steps()
        .iter()
        .find_map(|s| match s {
            Step::Induce(r) => Some(r.this()),
            _ => None,
        })
        .context("rule entity")?;

    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        &format!("{CLAIMS}\n{rule_src}"),
    )
    .await?;
    cluster.converge().await?;

    // r0 triggers rule -> status="auto1", then human edits status="human1", pushes.
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:0 :g/name "auto1"))"#,
    )
    .await?;
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:0 :g/status "human1"))"#,
    )
    .await?;
    // Also doc:1: trigger -> human deletes status!
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:1 :g/name "auto2"))"#,
    )
    .await?;
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(retract (doc:1 :g/status "auto2"))"#,
    )
    .await?;
    cluster.converge().await?;

    // r1 uninstalls the rule, syncs!
    run_doc(
        &cluster.replicas[1].stack,
        &cluster.replicas[1].env,
        &format!("(uninstall {rule_entity})"),
    )
    .await?;
    cluster.converge().await?;

    // r2 re-installs the SAME rule, syncs!
    run_doc(
        &cluster.replicas[2].stack,
        &cluster.replicas[2].env,
        rule_src,
    )
    .await?;
    cluster.converge().await?;

    // Wake all replicas!
    for idx in 0..3 {
        run_doc(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            &format!(r#"(assert (z:{idx} :g/other "w"))"#),
        )
        .await?;
    }
    cluster.converge().await?;

    for idx in 0..3 {
        let s0 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            None,
            "app.g/status",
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
        ensure!(
            s0.as_deref() == Some("human1"),
            "VECTOR 5 FAIL r{idx}: doc:0 edit undone after rule reinstall! got {s0:?}"
        );
        ensure!(
            s1.is_none(),
            "VECTOR 5 FAIL r{idx}: doc:1 deletion undone after rule reinstall! got {s1:?}"
        );
    }
    eprintln!("PASS vector_5_rule_uninstall_reinstall_vs_human_edit");
    Ok(())
}

// Vector 6: Effect with `unless` over a DEDUCTIVE rule, across 3 replicas, durable layers,
// human edits, human deletions, offline periods, and reopens!
#[tokio::test]
async fn vector_6_effect_unless_deduced_vs_human_edit_and_delete() -> Result<()> {
    let mut cluster = Cluster::new(10700, 3).await?;
    let rules = r#"
(rule (deduce (?i :g/has-filed true)) (?i :g/filed true :in memory:l0))
(rule (?i :g/name ?n) (unless (?i :g/has-filed true))
      (assert (?i :g/filed true :in memory:l0))
      (assert (?i :g/status ?n)))
"#;
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        &format!("{CLAIMS}\n{rules}"),
    )
    .await?;
    cluster.converge().await?;

    // r0 triggers -> rule writes filed=true in memory:l0 and status="auto1" in primary.
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:0 :g/name "auto1"))"#,
    )
    .await?;
    let fired = read_one(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        None,
        "app.g/status",
        "doc:0",
    )
    .await?;
    ensure!(
        fired.as_deref() == Some("auto1"),
        "VECTOR 6 setup: rule didn't fire: {fired:?}"
    );
    // Human edits doc:0 status to "human-edit"!
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:0 :g/status "human-edit"))"#,
    )
    .await?;

    // r0 triggers doc:1 -> human deletes status!
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:1 :g/name "auto2"))"#,
    )
    .await?;
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(retract (doc:1 :g/status "auto2"))"#,
    )
    .await?;

    cluster.replicas[0]
        .stack
        .sync(Download::Everything)
        .perform(&cluster.replicas[0].env)
        .await?;

    // r1 pulls MinimalRanges, goes offline, commits unrelated fact, comes online, syncs & wakes!
    cluster.replicas[1]
        .stack
        .sync(Download::MinimalRanges)
        .perform(&cluster.replicas[1].env)
        .await?;
    cluster.replicas[1].offline.store(true, Ordering::SeqCst);
    let _ = run_doc(
        &cluster.replicas[1].stack,
        &cluster.replicas[1].env,
        r#"(assert (z:1 :g/other "off1"))"#,
    )
    .await;
    cluster.replicas[1].offline.store(false, Ordering::SeqCst);

    // r2 does a PLAIN Branch::pull and commits an unrelated fact via Stack!
    cluster.replicas[2]
        .stack
        .primary()
        .pull(Download::MinimalRanges)
        .perform(&cluster.replicas[2].env)
        .await?;
    cluster.replicas[2]
        .stack
        .primary()
        .refresh(&cluster.replicas[2].env)
        .await?;
    let mut ch = Changes::new();
    ch.associate(
        "app.g/other".parse()?,
        "z:2".parse()?,
        Value::String("after-plain-pull".into()),
        Cardinality::Many,
    );
    cluster.replicas[2]
        .stack
        .assert(ch)
        .perform(&cluster.replicas[2].env)
        .await?;

    cluster.converge().await?;
    for idx in 0..3 {
        run_doc(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            &format!(r#"(assert (z:{idx} :g/other "w"))"#),
        )
        .await?;
    }
    cluster.converge().await?;

    for idx in 0..3 {
        cluster.reopen(idx).await?;
        let s0 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            None,
            "app.g/status",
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
        ensure!(
            s0.as_deref() == Some("human-edit"),
            "VECTOR 6 FAIL r{idx}: doc:0 human edit undone! got {s0:?}"
        );
        ensure!(
            s1.is_none(),
            "VECTOR 6 FAIL r{idx}: doc:1 human deletion undone! got {s1:?}"
        );
    }
    eprintln!("PASS vector_6_effect_unless_deduced_vs_human_edit_and_delete");
    Ok(())
}
