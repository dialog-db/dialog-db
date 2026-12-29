//! Fuzzers and probes for valid (match-ending) 0.6 effects vs human edits & deletions:
//! 1. Marker-guarded effects (`(unless (?i :g/filed true))` + `(assert (?i :g/filed true))`)
//!    across primary, primary->durable, durable->primary (marker in durable layer!),
//!    rule stored inside durable layer, and derived premises.
//! 2. Self-consuming effects (`(?i :g/inbox ?n)` -> retract inbox, assert status/note)
//!    and retracting self-consuming effects vs human re-assertion!
//! 3. Plain `Branch::pull` leaving durable layer contested, then `Stack::assert` firing an
//!    effect into that contested durable layer!
//! 4. Owed effects while offline (with 120 bg entities so leaves are cold) vs peer human
//!    edits and deletions, for ALL valid effect families!
//!
//! Run:
//!   cargo test -p dialog-notation --test data_loss_effects_fuzz -- --nocapture --test-threads=1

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
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Statement as _, Update as _, Value};
use dialog_credentials::Credential;
use dialog_effects::archive::{ArchiveError, Get, Put};
use dialog_effects::blob::{
    BlobError, BlobReader, BlobWriter, Import as BlobImport, Read as BlobRead,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::memory::{Edition, MemoryError, Publish, Resolve};
use dialog_effects::storage::{Directory, Location};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step, apply, stage};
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

const LAYER0: &str = "memory:l0";
const LAYER1: &str = "memory:l1";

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
            let own_val = seed_val.wrapping_mul(163).wrapping_add(idx as u64 + 1);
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
(concept :g/inbox :the app.g/inbox :as text)
(concept :g/filed :the app.g/filed :as boolean)
(concept :g/status :the app.g/status :as text)
(concept :g/note :the app.g/note :as text)
(concept :g/tag :the app.g/tag :as text)
(concept :g/clear :the app.g/clear :as text)
(concept :g/other :the app.g/other :as text)
(concept :g/derived :the app.g/derived :as text)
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

// Test 1: Marker-guarded effects (`unless :g/filed true`) AND self-consuming effects
// across primary, cross-layer (marker in memory:l0 -> target in primary!), rule stored in memory:l0,
// owed offline commits, and concurrent human edits/deletions!
#[derive(Debug, Clone, Copy)]
enum ValidEffect {
    /// Marker in primary, target in primary: (name ?n, unless filed) -> (filed true, status ?n)
    MarkerPrimary,
    /// Marker in primary, target in memory:l0
    MarkerPrimaryToL0,
    /// Marker in memory:l0, target in primary!
    MarkerL0ToPrimary,
    /// Rule itself stored inside memory:l0!
    MarkerRuleInL0,
    /// Self-consuming inbox in primary -> status in primary
    InboxPrimary,
    /// Self-consuming inbox in primary -> note in memory:l0
    InboxPrimaryToL0,
    /// Self-consuming inbox in memory:l0 -> status in primary
    InboxL0ToPrimary,
    /// Derived premise -> marker-guarded effect
    DerivedMarker,
    /// Marker-guarded effect writing a starred (`Cardinality::Many`) tag!
    MarkerManyTag,
}

impl ValidEffect {
    fn all() -> [ValidEffect; 9] {
        [
            ValidEffect::MarkerPrimary,
            ValidEffect::MarkerPrimaryToL0,
            ValidEffect::MarkerL0ToPrimary,
            ValidEffect::MarkerRuleInL0,
            ValidEffect::InboxPrimary,
            ValidEffect::InboxPrimaryToL0,
            ValidEffect::InboxL0ToPrimary,
            ValidEffect::DerivedMarker,
            ValidEffect::MarkerManyTag,
        ]
    }

    fn rule_text(self) -> &'static str {
        match self {
            ValidEffect::MarkerPrimary | ValidEffect::MarkerRuleInL0 => {
                r#"(rule (?i :g/name ?n) (unless (?i :g/filed true)) (assert (?i :g/filed true)) (assert (?i :g/status ?n)))"#
            }
            ValidEffect::MarkerPrimaryToL0 => {
                r#"(rule (?i :g/name ?n) (unless (?i :g/filed true)) (assert (?i :g/filed true)) (assert (?i :g/note ?n :in memory:l0)))"#
            }
            ValidEffect::MarkerL0ToPrimary => {
                r#"(rule (?i :g/name ?n) (unless (?i :g/filed true :in memory:l0)) (assert (?i :g/filed true :in memory:l0)) (assert (?i :g/status ?n)))"#
            }
            ValidEffect::InboxPrimary => {
                r#"(rule (?i :g/inbox ?n) (retract (?i :g/inbox ?n)) (assert (?i :g/status ?n)))"#
            }
            ValidEffect::InboxPrimaryToL0 => {
                r#"(rule (?i :g/inbox ?n) (retract (?i :g/inbox ?n)) (assert (?i :g/note ?n :in memory:l0)))"#
            }
            ValidEffect::InboxL0ToPrimary => {
                r#"(rule (?i :g/inbox ?n :in memory:l0) (retract (?i :g/inbox ?n :in memory:l0)) (assert (?i :g/status ?n)))"#
            }
            ValidEffect::DerivedMarker => {
                r#"(rule (deduce (?i :g/derived ?n)) (?i :g/name ?n))
                   (rule (?i :g/derived ?n) (unless (?i :g/filed true)) (assert (?i :g/filed true)) (assert (?i :g/status ?n)))"#
            }
            ValidEffect::MarkerManyTag => {
                r#"(rule (?i :g/name ?n) (unless (?i :g/filed true)) (assert (?i :g/filed true)) (assert (?i :g/tag* ?n)))"#
            }
        }
    }

    fn trigger_doc(self, entity: &str, val: &str) -> String {
        match self {
            ValidEffect::InboxPrimary | ValidEffect::InboxPrimaryToL0 => {
                format!(r#"(assert ({entity} :g/inbox "{val}"))"#)
            }
            ValidEffect::InboxL0ToPrimary => {
                format!(r#"(assert ({entity} :g/inbox "{val}" :in memory:l0))"#)
            }
            _ => format!(r#"(assert ({entity} :g/name "{val}"))"#),
        }
    }

    fn target(self) -> (Option<&'static str>, &'static str) {
        match self {
            ValidEffect::MarkerPrimaryToL0 | ValidEffect::InboxPrimaryToL0 => {
                (Some(LAYER0), "app.g/note")
            }
            ValidEffect::MarkerManyTag => (None, "app.g/tag"),
            _ => (None, "app.g/status"),
        }
    }

    fn edit_doc(self, entity: &str, val: &str) -> String {
        match (self, self.target().0) {
            (ValidEffect::MarkerManyTag, _) => format!(r#"(assert ({entity} :g/tag* "{val}"))"#),
            (_, Some(l)) => format!(r#"(assert ({entity} :g/note "{val}" :in {l}))"#),
            (_, None) => format!(r#"(assert ({entity} :g/status "{val}"))"#),
        }
    }

    fn retract_doc(self, entity: &str, val: &str) -> String {
        match (self, self.target().0) {
            (ValidEffect::MarkerManyTag, _) => format!(r#"(retract ({entity} :g/tag* "{val}"))"#),
            (_, Some(l)) => format!(r#"(retract ({entity} :g/note "{val}" :in {l}))"#),
            (_, None) => format!(r#"(retract ({entity} :g/status "{val}"))"#),
        }
    }

    async fn install(
        self,
        stack: &Stack,
        env: &CuttableEnv<Peer<NativeSpace, Session>>,
    ) -> Result<()> {
        if matches!(self, ValidEffect::MarkerRuleInL0) {
            run_doc(stack, env, CLAIMS).await?;
            let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
            let c = check(&analyzer, CLAIMS);
            analyzer.applied(&c);
            let checked = check(&analyzer, self.rule_text());
            let rule = checked
                .steps()
                .iter()
                .find_map(|s| match s {
                    Step::Induce(r) => Some((**r).clone()),
                    _ => None,
                })
                .context("compiled inductive rule")?;
            let mut ch = Changes::new();
            rule.at(LAYER0.parse()?).assert(&mut ch);
            stack
                .transaction()
                .integrate(ch)
                .commit()
                .publish()
                .perform(env)
                .await?;
            stack.primary().refresh(env).await?;
        } else {
            run_doc(stack, env, &format!("{CLAIMS}\n{}", self.rule_text())).await?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn test_valid_effects_human_edit_delete_offline_and_concurrent() -> Result<()> {
    let mut failures = Vec::new();
    for eff in ValidEffect::all() {
        let (target_layer, target_attr) = eff.target();

        // Subtest A: Trigger on r0 -> verify rule ACTUALLY fired -> human edit OR delete ->
        // r1 cold offline commit -> r1 online sync + wake -> verify edit/delete NOT undone!
        for mode in ["edit", "delete", "branch_apply_wake"] {
            let mut cluster = Cluster::new(8100 + eff as u64, 2).await?;
            // Seed 100 bg facts so leaves are separate from root.
            let mut bg = Changes::new();
            for e in 1..100usize {
                let ent: Entity = format!("bg:{e:04}").parse()?;
                bg.associate(
                    "doc/pad".parse()?,
                    ent.clone(),
                    Value::String("p".repeat(220)),
                    Cardinality::One,
                );
                bg.associate_in(
                    LAYER0.parse()?,
                    "doc/pad".parse()?,
                    ent,
                    Value::String("p".repeat(220)),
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
            eff.install(&cluster.replicas[0].stack, &cluster.replicas[0].env)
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

            // Trigger on r0 and VERIFY the effect actually ran!
            run_doc(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                &eff.trigger_doc("doc:0", "auto1"),
            )
            .await?;
            let fired = read_one(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                target_layer,
                target_attr,
                "doc:0",
            )
            .await?;
            ensure!(
                fired.as_deref() == Some("auto1"),
                "[{eff:?}/{mode}] setup bug: effect did NOT fire locally! got {fired:?}"
            );
            cluster.replicas[0]
                .stack
                .sync(Download::Everything)
                .perform(&cluster.replicas[0].env)
                .await?;

            // r1 pulls MinimalRanges, goes OFFLINE, commits an unrelated fact!
            cluster.replicas[1]
                .stack
                .sync(Download::MinimalRanges)
                .perform(&cluster.replicas[1].env)
                .await?;
            cluster.replicas[1].offline.store(true, Ordering::SeqCst);
            let _ = run_doc(
                &cluster.replicas[1].stack,
                &cluster.replicas[1].env,
                r#"(assert (z:9 :g/other "off1"))"#,
            )
            .await;

            // r0 performs human edit or deletion!
            let human_doc = match mode {
                "delete" => eff.retract_doc("doc:0", "auto1"),
                _ => eff.edit_doc("doc:0", "human-win"),
            };
            run_doc(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                &human_doc,
            )
            .await?;
            let after_local = read_one(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                target_layer,
                target_attr,
                "doc:0",
            )
            .await?;
            if mode == "delete" {
                ensure!(
                    after_local.is_none(),
                    "[{eff:?}/{mode}] local delete didn't clear: {after_local:?}"
                );
            } else if matches!(eff, ValidEffect::MarkerManyTag) {
                let raw_local = read_all(
                    &cluster.replicas[0].stack,
                    &cluster.replicas[0].env,
                    target_layer,
                    target_attr,
                    "doc:0",
                )
                .await?;
                ensure!(
                    raw_local.contains("human-win"),
                    "[{eff:?}/{mode}] local many tag didn't stick: {raw_local:?}"
                );
            } else {
                ensure!(
                    after_local.as_deref() == Some("human-win"),
                    "[{eff:?}/{mode}] local edit didn't stick: {after_local:?}"
                );
            }
            cluster.replicas[0]
                .stack
                .sync(Download::Everything)
                .perform(&cluster.replicas[0].env)
                .await?;

            // r1 comes online, syncs, and wakes induction (either via Stack or via plain Branch apply!)
            cluster.replicas[1].offline.store(false, Ordering::SeqCst);
            cluster.replicas[1]
                .stack
                .sync(Download::Everything)
                .perform(&cluster.replicas[1].env)
                .await?;
            if mode == "branch_apply_wake" {
                let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
                let c = check(&analyzer, CLAIMS);
                analyzer.applied(&c);
                let checked = check(&analyzer, r#"(assert (z:9 :g/other "branch-wake"))"#);
                apply(
                    &mut analyzer,
                    cluster.replicas[1].stack.primary(),
                    &checked,
                    &cluster.replicas[1].env,
                )
                .await?;
            } else {
                run_doc(
                    &cluster.replicas[1].stack,
                    &cluster.replicas[1].env,
                    r#"(assert (z:9 :g/other "wake"))"#,
                )
                .await?;
            }
            cluster.converge().await?;
            for idx in 0..2 {
                cluster.reopen(idx).await?;
                let elected = read_one(
                    &cluster.replicas[idx].stack,
                    &cluster.replicas[idx].env,
                    target_layer,
                    target_attr,
                    "doc:0",
                )
                .await?;
                let raw = read_all(
                    &cluster.replicas[idx].stack,
                    &cluster.replicas[idx].env,
                    target_layer,
                    target_attr,
                    "doc:0",
                )
                .await?;
                if mode == "delete" {
                    if elected.is_some() || !raw.is_empty() {
                        failures.push(format!("FAIL [A/{eff:?}/{mode}] r{idx}: DELETION UNDONE! elected={elected:?} raw={raw:?}"));
                    }
                } else if matches!(eff, ValidEffect::MarkerManyTag) {
                    if !raw.contains("human-win") {
                        failures.push(format!(
                            "FAIL [A/{eff:?}/{mode}] r{idx}: MANY TAG LOST! raw={raw:?}"
                        ));
                    }
                } else if elected.as_deref() != Some("human-win") {
                    failures.push(format!("FAIL [A/{eff:?}/{mode}] r{idx}: EDIT UNDONE! elected={elected:?} raw={raw:?}"));
                }
            }
        }

        // Subtest B: CONCURRENT human edit on r1 while r0 fires the effect!
        // Human edit on r1 MUST NOT be wiped out from raw by r1's catch-up firing!
        {
            let mut cluster = Cluster::new(8200 + eff as u64, 2).await?;
            eff.install(&cluster.replicas[0].stack, &cluster.replicas[0].env)
                .await?;
            cluster.converge().await?;

            run_doc(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                &eff.trigger_doc("doc:0", "auto1"),
            )
            .await?;
            run_doc(
                &cluster.replicas[1].stack,
                &cluster.replicas[1].env,
                &eff.edit_doc("doc:0", "human-concurrent"),
            )
            .await?;

            cluster.converge().await?;
            run_doc(
                &cluster.replicas[1].stack,
                &cluster.replicas[1].env,
                r#"(assert (z:1 :g/other "w1"))"#,
            )
            .await?;
            run_doc(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                r#"(assert (z:0 :g/other "w0"))"#,
            )
            .await?;
            cluster.converge().await?;

            for idx in 0..2 {
                let raw = read_all(
                    &cluster.replicas[idx].stack,
                    &cluster.replicas[idx].env,
                    target_layer,
                    target_attr,
                    "doc:0",
                )
                .await?;
                let elected = read_one(
                    &cluster.replicas[idx].stack,
                    &cluster.replicas[idx].env,
                    target_layer,
                    target_attr,
                    "doc:0",
                )
                .await?;
                if !raw.contains("human-concurrent") {
                    failures.push(format!(
                        "FAIL [B/{eff:?}] r{idx}: CONCURRENT HUMAN EDIT WIPED OUT! elected={elected:?} raw={raw:?}"
                    ));
                }
            }
        }

        // Subtest C: r1 writes trigger BEFORE syncing the rule from r0, and ALSO edits/deletes,
        // then syncs with r0 (which HAS the rule)!
        {
            let mut cluster = Cluster::new(8300 + eff as u64, 2).await?;
            // r0 installs rule (and does NOT push yet, or r1 doesn't pull yet!)
            eff.install(&cluster.replicas[0].stack, &cluster.replicas[0].env)
                .await?;
            // r1 writes trigger + human edit (without the rule installed yet on r1!)
            run_doc(
                &cluster.replicas[1].stack,
                &cluster.replicas[1].env,
                &eff.trigger_doc("doc:0", "auto1"),
            )
            .await?;
            run_doc(
                &cluster.replicas[1].stack,
                &cluster.replicas[1].env,
                &eff.edit_doc("doc:0", "human-before-rule"),
            )
            .await?;
            cluster.converge().await?;
            run_doc(
                &cluster.replicas[0].stack,
                &cluster.replicas[0].env,
                r#"(assert (z:0 :g/other "w0"))"#,
            )
            .await?;
            run_doc(
                &cluster.replicas[1].stack,
                &cluster.replicas[1].env,
                r#"(assert (z:1 :g/other "w1"))"#,
            )
            .await?;
            cluster.converge().await?;

            for idx in 0..2 {
                let elected = read_one(
                    &cluster.replicas[idx].stack,
                    &cluster.replicas[idx].env,
                    target_layer,
                    target_attr,
                    "doc:0",
                )
                .await?;
                let raw = read_all(
                    &cluster.replicas[idx].stack,
                    &cluster.replicas[idx].env,
                    target_layer,
                    target_attr,
                    "doc:0",
                )
                .await?;
                eprintln!("INFO [C/{eff:?}] r{idx}: elected={elected:?} raw={raw:?}");
            }
        }
    }

    eprintln!("SUMMARY [test_valid_effects]: failures={}", failures.len());
    for f in &failures {
        eprintln!("  {f}");
    }
    ensure!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    Ok(())
}

// Test 2: Self-consuming RETRACT effect vs human re-assertion!
#[tokio::test]
async fn test_valid_retract_effect_vs_human_reassert() -> Result<()> {
    let mut cluster = Cluster::new(8400, 2).await?;
    let rule = r#"(rule (?i :g/clear "yes") (?i :g/status ?s) (retract (?i :g/clear "yes")) (retract (?i :g/status ?s)))"#;
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        &format!("{CLAIMS}\n{rule}"),
    )
    .await?;
    cluster.converge().await?;

    // r0 writes status="draft", then triggers clear="yes" -> effect consumes clear and retracts status!
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:0 :g/status "draft"))"#,
    )
    .await?;
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:0 :g/clear "yes"))"#,
    )
    .await?;
    let after_clear = read_one(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        None,
        "app.g/status",
        "doc:0",
    )
    .await?;
    ensure!(
        after_clear.is_none(),
        "setup bug: retract effect did not retract status: {after_clear:?}"
    );

    // Human re-asserts status="draft"!
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:0 :g/status "draft"))"#,
    )
    .await?;
    let after_re = read_one(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        None,
        "app.g/status",
        "doc:0",
    )
    .await?;
    ensure!(
        after_re.as_deref() == Some("draft"),
        "local reassert failed: {after_re:?}"
    );

    // Sync to r1 and wake r1!
    cluster.converge().await?;
    run_doc(
        &cluster.replicas[1].stack,
        &cluster.replicas[1].env,
        r#"(assert (z:1 :g/other "wake"))"#,
    )
    .await?;
    cluster.converge().await?;

    for idx in 0..2 {
        let elected = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            None,
            "app.g/status",
            "doc:0",
        )
        .await?;
        ensure!(
            elected.as_deref() == Some("draft"),
            "FAIL retract effect undid human reassert on r{idx}: elected={elected:?}"
        );
    }
    eprintln!("PASS test_valid_retract_effect_vs_human_reassert");
    Ok(())
}

// Test 3: Plain `Branch::pull` leaves durable layer contested -> `Stack::assert` fires effect into that layer!
#[tokio::test]
async fn test_plain_pull_then_stack_assert_effect_into_contested_layer() -> Result<()> {
    let mut cluster = Cluster::new(8500, 2).await?;
    let rule = r#"(rule (?i :g/inbox ?n) (retract (?i :g/inbox ?n)) (assert (?i :g/note ?n :in memory:l0)))"#;
    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        &format!("{CLAIMS}\n{rule}"),
    )
    .await?;
    cluster.converge().await?;

    run_doc(
        &cluster.replicas[0].stack,
        &cluster.replicas[0].env,
        r#"(assert (doc:1 :g/note "from-r0" :in memory:l0))"#,
    )
    .await?;
    cluster.replicas[0]
        .stack
        .sync(Download::Everything)
        .perform(&cluster.replicas[0].env)
        .await?;
    run_doc(
        &cluster.replicas[1].stack,
        &cluster.replicas[1].env,
        r#"(assert (doc:2 :g/note "from-r1" :in memory:l0))"#,
    )
    .await?;

    // r1 does a PLAIN Branch::pull (leaving memory:l0 contested!).
    cluster.replicas[1]
        .stack
        .primary()
        .pull(Download::MinimalRanges)
        .perform(&cluster.replicas[1].env)
        .await?;
    cluster.replicas[1]
        .stack
        .primary()
        .refresh(&cluster.replicas[1].env)
        .await?;

    // Now r1 commits into PRIMARY via Stack::assert (which handles head move & triggers effect into contested memory:l0!).
    let mut ch = Changes::new();
    ch.associate(
        "app.g/inbox".parse()?,
        "doc:3".parse()?,
        Value::String("via-effect".into()),
        Cardinality::One,
    );
    cluster.replicas[1]
        .stack
        .assert(ch)
        .perform(&cluster.replicas[1].env)
        .await?;

    cluster.converge().await?;
    for idx in 0..2 {
        cluster.reopen(idx).await?;
        let n1 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            Some(LAYER0),
            "app.g/note",
            "doc:1",
        )
        .await?;
        let n2 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            Some(LAYER0),
            "app.g/note",
            "doc:2",
        )
        .await?;
        let n3 = read_one(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            Some(LAYER0),
            "app.g/note",
            "doc:3",
        )
        .await?;
        ensure!(
            n1.as_deref() == Some("from-r0"),
            "FAIL r{idx} LOST doc:1: {n1:?}"
        );
        ensure!(
            n2.as_deref() == Some("from-r1"),
            "FAIL r{idx} LOST doc:2: {n2:?}"
        );
        ensure!(
            n3.as_deref() == Some("via-effect"),
            "FAIL r{idx} LOST doc:3: {n3:?}"
        );
    }
    eprintln!("PASS test_plain_pull_then_stack_assert_effect_into_contested_layer");
    Ok(())
}

// Test 4: Randomized fuzz over all 8 valid effect families across 2-3 replicas!
#[derive(Debug, Clone)]
enum EffStep {
    Trigger(usize, usize, usize),
    HumanEdit(usize, usize, usize),
    HumanDelete(usize, usize),
    Unrelated(usize, usize, usize),
    BranchApply(usize, usize, usize),
    Sync(usize, usize),
    PlainPull(usize, usize),
    ToggleOffline(usize),
    Reopen(usize),
}

async fn run_valid_eff_fuzz(
    seed: u64,
    eff: ValidEffect,
    n: usize,
    steps: &[EffStep],
) -> Result<()> {
    let entities = 2;
    let mut cluster = Cluster::new(seed, n).await?;
    eff.install(&cluster.replicas[0].stack, &cluster.replicas[0].env)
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

    let (target_layer, target_attr) = eff.target();
    let mut seq = 0usize;
    let mut trig_seen = vec![vec![BTreeSet::<usize>::new(); entities]; n];
    let mut remote_trig_seen = vec![BTreeSet::<usize>::new(); entities];
    let mut all_trigs = vec![BTreeSet::<usize>::new(); entities];

    let mut edit_seen = vec![vec![BTreeSet::<usize>::new(); entities]; n];
    let mut remote_edit_seen = vec![BTreeSet::<usize>::new(); entities];
    let mut all_edits = vec![BTreeSet::<usize>::new(); entities];

    let mut sole_human_edit: Vec<Option<String>> = vec![None; entities];
    let mut post_trigger_human_edits: Vec<BTreeSet<String>> = vec![BTreeSet::new(); entities];
    let mut sole_human_delete: Vec<bool> = vec![false; entities];
    let mut expected_other: Vec<BTreeSet<String>> = vec![BTreeSet::new(); entities];

    for step in steps {
        seq += 1;
        match *step {
            EffStep::Trigger(r_idx, e, tag) => {
                let doc = eff.trigger_doc(&format!("doc:{e}"), &format!("auto-{tag}-{seq}"));
                let r = &cluster.replicas[r_idx];
                if run_doc(&r.stack, &r.env, &doc).await.is_ok() {
                    trig_seen[r_idx][e].insert(seq);
                    all_trigs[e].insert(seq);
                    sole_human_edit[e] = None;
                    post_trigger_human_edits[e].clear();
                    sole_human_delete[e] = false;
                }
            }
            EffStep::HumanEdit(r_idx, e, tag) => {
                let hval = format!("human-{tag}-{seq}");
                let doc = eff.edit_doc(&format!("doc:{e}"), &hval);
                let r = &cluster.replicas[r_idx];
                if run_doc(&r.stack, &r.env, &doc).await.is_ok() {
                    let elected = read_one(
                        &r.stack,
                        &r.env,
                        target_layer,
                        target_attr,
                        &format!("doc:{e}"),
                    )
                    .await
                    .ok()
                    .flatten();
                    let saw_t = trig_seen[r_idx][e] == all_trigs[e];
                    let saw_e = edit_seen[r_idx][e] == all_edits[e];
                    edit_seen[r_idx][e].insert(seq);
                    all_edits[e].insert(seq);
                    if elected.as_deref() == Some(hval.as_str()) {
                        if saw_t {
                            if saw_e {
                                sole_human_edit[e] = Some(hval.clone());
                                post_trigger_human_edits[e].clear();
                            } else {
                                sole_human_edit[e] = None;
                            }
                            post_trigger_human_edits[e].insert(hval);
                        } else {
                            sole_human_edit[e] = None;
                            post_trigger_human_edits[e].clear();
                        }
                        sole_human_delete[e] = false;
                    }
                }
            }
            EffStep::HumanDelete(r_idx, e) => {
                let r = &cluster.replicas[r_idx];
                let raw = read_all(
                    &r.stack,
                    &r.env,
                    target_layer,
                    target_attr,
                    &format!("doc:{e}"),
                )
                .await
                .unwrap_or_default();
                if raw.is_empty() {
                    continue;
                }
                let mut doc = String::new();
                for v in &raw {
                    doc.push_str(&eff.retract_doc(&format!("doc:{e}"), v));
                    doc.push('\n');
                }
                if run_doc(&r.stack, &r.env, &doc).await.is_ok() {
                    let after = read_all(
                        &r.stack,
                        &r.env,
                        target_layer,
                        target_attr,
                        &format!("doc:{e}"),
                    )
                    .await
                    .unwrap_or_default();
                    let saw_t = trig_seen[r_idx][e] == all_trigs[e];
                    let saw_e = edit_seen[r_idx][e] == all_edits[e];
                    edit_seen[r_idx][e].insert(seq);
                    all_edits[e].insert(seq);
                    sole_human_edit[e] = None;
                    for v in &raw {
                        post_trigger_human_edits[e].remove(v);
                    }
                    if saw_e {
                        post_trigger_human_edits[e].clear();
                    }
                    sole_human_delete[e] = after.is_empty() && saw_t && saw_e;
                }
            }
            EffStep::Unrelated(r_idx, e, tag) => {
                let oval = format!("o-{tag}-{seq}");
                let doc = format!(r#"(assert (doc:{e} :g/other* "{oval}"))"#);
                let r = &cluster.replicas[r_idx];
                if run_doc(&r.stack, &r.env, &doc).await.is_ok() {
                    expected_other[e].insert(oval);
                }
            }
            EffStep::BranchApply(r_idx, e, tag) => {
                let oval = format!("b-{tag}-{seq}");
                let doc = format!(r#"(assert (doc:{e} :g/other* "{oval}"))"#);
                let r = &cluster.replicas[r_idx];
                let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
                let c = check(&analyzer, CLAIMS);
                analyzer.applied(&c);
                let checked = check(&analyzer, &doc);
                if apply(&mut analyzer, r.stack.primary(), &checked, &r.env)
                    .await
                    .is_ok()
                {
                    expected_other[e].insert(oval);
                }
            }
            EffStep::Sync(r_idx, dl_idx) => {
                let dl = match dl_idx % 4 {
                    0 => Download::MinimalRanges,
                    1 => Download::QueriedRanges,
                    2 => Download::Operational,
                    _ => Download::Everything,
                };
                let r = &cluster.replicas[r_idx];
                if r.stack.sync(dl).perform(&r.env).await.is_ok() {
                    for e in 0..entities {
                        let mt: BTreeSet<usize> = trig_seen[r_idx][e]
                            .union(&remote_trig_seen[e])
                            .copied()
                            .collect();
                        trig_seen[r_idx][e] = mt.clone();
                        remote_trig_seen[e] = mt;
                        let me: BTreeSet<usize> = edit_seen[r_idx][e]
                            .union(&remote_edit_seen[e])
                            .copied()
                            .collect();
                        edit_seen[r_idx][e] = me.clone();
                        remote_edit_seen[e] = me;
                    }
                }
            }
            EffStep::PlainPull(r_idx, dl_idx) => {
                let dl = match dl_idx % 4 {
                    0 => Download::MinimalRanges,
                    1 => Download::QueriedRanges,
                    2 => Download::Operational,
                    _ => Download::Everything,
                };
                let r = &cluster.replicas[r_idx];
                if r.stack.primary().pull(dl).perform(&r.env).await.is_ok() {
                    let _ = r.stack.primary().refresh(&r.env).await;
                    for e in 0..entities {
                        trig_seen[r_idx][e].extend(&remote_trig_seen[e]);
                        edit_seen[r_idx][e].extend(&remote_edit_seen[e]);
                    }
                }
            }
            EffStep::ToggleOffline(r_idx) => {
                let cur = cluster.replicas[r_idx].offline.load(Ordering::SeqCst);
                cluster.replicas[r_idx]
                    .offline
                    .store(!cur, Ordering::SeqCst);
            }
            EffStep::Reopen(r_idx) => {
                cluster.reopen(r_idx).await?;
            }
        }
    }

    cluster.converge().await?;
    for idx in 0..n {
        let oval = format!("wake-{idx}");
        let doc = format!(r#"(assert (doc:0 :g/other* "{oval}"))"#);
        run_doc(
            &cluster.replicas[idx].stack,
            &cluster.replicas[idx].env,
            &doc,
        )
        .await?;
        expected_other[0].insert(oval);
    }
    cluster.converge().await?;
    for idx in 0..n {
        cluster.reopen(idx).await?;
    }

    let mut all_elected = Vec::new();
    let mut all_raw = Vec::new();
    for idx in 0..n {
        let r = &cluster.replicas[idx];
        let mut re = Vec::new();
        let mut rr = Vec::new();
        for e in 0..entities {
            let elected = read_one(
                &r.stack,
                &r.env,
                target_layer,
                target_attr,
                &format!("doc:{e}"),
            )
            .await?;
            let raw = read_all(
                &r.stack,
                &r.env,
                target_layer,
                target_attr,
                &format!("doc:{e}"),
            )
            .await?;
            let others =
                read_all(&r.stack, &r.env, None, "app.g/other", &format!("doc:{e}")).await?;
            for want in &expected_other[e] {
                ensure!(
                    others.contains(want),
                    "[{eff:?}] r{idx} doc:{e} LOST unrelated {want:?}"
                );
            }
            if let Some(ref hval) = sole_human_edit[e] {
                if matches!(eff, ValidEffect::MarkerManyTag) {
                    ensure!(
                        raw.contains(hval),
                        "[{eff:?}] r{idx} doc:{e} MANY TAG {hval:?} LOST! raw={raw:?}"
                    );
                } else {
                    ensure!(
                        elected.as_deref() == Some(hval.as_str()),
                        "[{eff:?}] r{idx} doc:{e} SOLE HUMAN EDIT {hval:?} UNDONE! elected={elected:?} raw={raw:?}"
                    );
                }
            } else if !post_trigger_human_edits[e].is_empty()
                && !matches!(eff, ValidEffect::MarkerManyTag)
            {
                // Only assert no rule-generated value (`auto-*`) beat the human edits;
                // an earlier concurrent human edit (`human-*`) may legitimately win if a
                // later concurrent human edit was deleted on its own replica.
                if let Some(ref v) = elected {
                    ensure!(
                        v.starts_with("human-"),
                        "[{eff:?}] r{idx} doc:{e} HUMAN EDITS {:?} OVERWRITTEN BY RULE VALUE {v:?}! raw={raw:?}",
                        post_trigger_human_edits[e]
                    );
                }
            }
            if sole_human_delete[e] {
                ensure!(
                    elected.is_none() && raw.is_empty(),
                    "[{eff:?}] r{idx} doc:{e} HUMAN DELETION UNDONE! elected={elected:?} raw={raw:?}"
                );
            }
            re.push(elected);
            rr.push(raw);
        }
        all_elected.push(re);
        all_raw.push(rr);
    }
    for idx in 1..n {
        ensure!(
            all_elected[idx] == all_elected[0],
            "[{eff:?}] ELECTED DIVERGED: r0={:?} r{idx}={:?}",
            all_elected[0],
            all_elected[idx]
        );
        ensure!(
            all_raw[idx] == all_raw[0],
            "[{eff:?}] RAW DIVERGED: r0={:?} r{idx}={:?}",
            all_raw[0],
            all_raw[idx]
        );
    }
    Ok(())
}

#[tokio::test]
async fn fuzz_all_valid_effects() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 9000);
    let runs = env_u64("FUZZ_RUNS", 10);
    let mut failures = Vec::new();
    for eff in ValidEffect::all() {
        for n in [2usize, 3] {
            for i in 0..runs {
                let seed = base_seed + i * 37 + n as u64 + (eff as u64) * 1000;
                let mut rng = Rng::new(seed);
                let steps: Vec<EffStep> = (0..18)
                    .map(|_| {
                        let r = rng.below(n);
                        let e = rng.below(2);
                        let tag = rng.below(5);
                        match rng.below(18) {
                            0..=2 => EffStep::Trigger(r, e, tag),
                            3..=5 => EffStep::HumanEdit(r, e, tag),
                            6..=7 => EffStep::HumanDelete(r, e),
                            8..=9 => EffStep::Unrelated(r, e, tag),
                            10 => EffStep::BranchApply(r, e, tag),
                            11..=13 => EffStep::Sync(r, rng.below(4)),
                            14 => EffStep::PlainPull(r, rng.below(4)),
                            15 => EffStep::ToggleOffline(r),
                            _ => EffStep::Reopen(r),
                        }
                    })
                    .collect();
                if let Err(err) = run_valid_eff_fuzz(seed, eff, n, &steps).await {
                    eprintln!("FAIL [valid-eff/{eff:?}] n={n} seed={seed}: {err}");
                    let (mut minimal, mut min_err) = (steps, err);
                    'shrink: loop {
                        for at in 0..minimal.len() {
                            let mut fewer = minimal.clone();
                            fewer.remove(at);
                            if let Err(e) = run_valid_eff_fuzz(seed, eff, n, &fewer).await {
                                minimal = fewer;
                                min_err = e;
                                continue 'shrink;
                            }
                        }
                        break;
                    }
                    eprintln!(
                        "SHRUNK [valid-eff/{eff:?}] n={n} seed={seed} ({} steps): {min_err}\n  {minimal:#?}",
                        minimal.len()
                    );
                    failures.push(format!("{eff:?} n={n} seed={seed}: {min_err}"));
                    break;
                }
            }
        }
    }
    eprintln!(
        "SUMMARY [fuzz_all_valid_effects]: runs={runs} failures={}",
        failures.len()
    );
    ensure!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    Ok(())
}
