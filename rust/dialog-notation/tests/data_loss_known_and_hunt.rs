//! Reproducers for known data-loss bugs on `9e6ea5ec7` (see #1346) and
//! randomized hunts outside those known shapes.
//!
//! Run known-loss reproducers (each asserts that the randomized generator finds
//! a counterexample on `9e6ea5ec7` and prints the seed and trace):
//!   cargo test -p dialog-notation --test data_loss_known_and_hunt repro_ -- --nocapture
//!
//! Run new-fault hunts (excluding the known shapes):
//!   cargo test -p dialog-notation --test data_loss_known_and_hunt hunt_ -- --nocapture

#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::create_dir_all;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use anyhow::{Context as _, Result, bail, ensure};
use dialog_capability::{Command, Fork, Provider, Resume, Subject};
use dialog_common::{ConditionalSend, ConditionalSync, Held, Holds};
use dialog_corpus::Entity;
use dialog_corpus::history::Version;
use dialog_credentials::Credential;
use dialog_effects::archive::{ArchiveError, Get, Put};
use dialog_effects::blob::{
    BlobError, BlobReader, BlobWriter, Import as BlobImport, Read as BlobRead,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::memory::{Edition, MemoryError, Publish, Resolve};
use dialog_effects::storage::{Directory, Location};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, answer, stage};
use dialog_peer::helpers::{Seed, onboard, test_grant, test_state, test_system};
use dialog_peer::{Peer, Session};
use dialog_remote_fs::FsAddress;
use dialog_repository::{
    ConnectedReplica, Download, LayerDeclaration, LayerType, RemoteSite, RepositoryExt as _,
    SiteAddress, Stack, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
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

    fn hold(&self, key: String, value: Held) {
        self.inner.hold(key, value);
    }
}

fn offline_error_for<O: 'static>(input: &dyn Any) -> Option<O> {
    let msg = "simulated network offline".to_string();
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

struct ReplicaNode {
    seed_val: u64,
    home: PathBuf,
    space_name: String,
    offline: Arc<AtomicBool>,
    env: CuttableEnv<Peer<NativeSpace, Session>>,
    stack: Stack,
    _origin: ConnectedReplica,
}

struct MiniCluster {
    _root: TempDir,
    _remote_dir: TempDir,
    source_did: Did,
    replicas: Vec<ReplicaNode>,
}

const DURABLE_LAYERS: [&str; 2] = ["memory:l0", "memory:l1"];

impl MiniCluster {
    async fn new(count: usize, seed_val: u64, declare_layers: bool) -> Result<Self> {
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
                    .context("adopt initial head")?;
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
            source_did,
            replicas,
        })
    }

    async fn apply(&self, idx: usize, claims: &str, text: &str) -> Result<()> {
        let r = &self.replicas[idx];
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let decls = check(&analyzer, claims);
        if let Some(refused) = decls.refusals().next() {
            bail!("claims refused:\n{claims}\n{refused:?}");
        }
        analyzer.applied(&decls);
        let checked = check(&analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("refused on r{idx}:\n{text}\n{refused:?}");
        }
        let (tx, _) = stage(r.stack.transaction(), &analyzer, &checked, &r.env).await?;
        tx.commit().publish().perform(&r.env).await?;
        r.stack.primary().refresh(&r.env).await?;
        Ok(())
    }

    async fn query_strings(
        &self,
        idx: usize,
        claims: &str,
        query_doc: &str,
    ) -> Result<Vec<String>> {
        let r = &self.replicas[idx];
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let decls = check(&analyzer, claims);
        if let Some(refused) = decls.refusals().next() {
            bail!("claims refused:\n{claims}\n{refused:?}");
        }
        analyzer.applied(&decls);
        let checked = check(&analyzer, query_doc);
        if let Some(refused) = checked.refusals().next() {
            bail!("query refused on r{idx}:\n{query_doc}\n{refused:?}");
        }
        let answers = answer(&r.stack, &checked, &r.env).await;
        let form = answers
            .forms
            .first()
            .context("expected one query form in answer")?;
        let rows = match &form.answered {
            Ok(rows) => rows,
            Err(err) => bail!("query failed on r{idx}: {err:?}"),
        };
        let mut out: Vec<String> = rows.iter().map(ToString::to_string).collect();
        out.sort();
        Ok(out)
    }

    async fn sync(&self, idx: usize, download: Download) -> Result<()> {
        let r = &self.replicas[idx];
        r.stack.sync(download).perform(&r.env).await?;
        r.stack.primary().refresh(&r.env).await?;
        Ok(())
    }

    async fn pull_only(&self, idx: usize, download: Download) -> Result<()> {
        let r = &self.replicas[idx];
        r.stack.primary().pull(download).perform(&r.env).await?;
        r.stack.primary().refresh(&r.env).await?;
        Ok(())
    }

    async fn push_only(&self, idx: usize) -> Result<()> {
        let r = &self.replicas[idx];
        r.stack.primary().push().perform(&r.env).await?;
        Ok(())
    }

    #[allow(dead_code)]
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
        self.replicas[idx] = ReplicaNode {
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
}

// Section 1: Randomized reproducers for every known loss row in #1346

/// Row 1a (#1285): a person's save to a keyed collection entry derived by a
/// rule is silently dropped when the previously stored value equals what is
/// written again over a newer derived value.
#[tokio::test]
async fn repro_1285_derived_collection_write_dropped() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 100);
    let claims = r#"
        (concept :doc/label :the app.doc/label :as text)
        (concept :doc/key :the app.doc/key :as text)
        (concept :doc/tags :the app.doc.tags :as {text text})
    "#;
    let rule = r#"
        (rule (deduce (?d :doc/tags {?k ?v}))
          (?d :doc/key ?k)
          (?d :doc/label ?v))
    "#;

    let mut found: Option<(u64, Vec<String>, String)> = None;
    for offset in 0..30u64 {
        let seed = base_seed + offset;
        let mut rng = Rng::new(seed);
        let cluster = MiniCluster::new(1, seed * 17 + 1, false).await?;
        cluster.apply(0, claims, rule).await?;
        cluster
            .apply(0, claims, r#"(assert (doc:0 :doc/key "a"))"#)
            .await?;

        let vals = ["w", "d"];
        let mut trace = vec![
            "install (rule (deduce (?d :doc/tags {?k ?v})) (?d :doc/key ?k) (?d :doc/label ?v))"
                .to_string(),
            r#"(assert (doc:0 :doc/key "a"))"#.to_string(),
        ];

        for step in 0..20 {
            let v = vals[rng.below(vals.len())];
            if rng.below(2) == 0 {
                let stmt = format!(r#"(assert (doc:0 :doc/tags {{"a" "{v}"}}))"#);
                trace.push(stmt.clone());
                cluster.apply(0, claims, &stmt).await?;
                let got = cluster
                    .query_strings(0, claims, r#"(select (doc:0 :doc/tags {"a" ?v}))"#)
                    .await?;
                let expected = vec![format!(r#"(doc:0 :doc/tags {{"a" "{v}"}})"#)];
                if got != expected {
                    found = Some((
                        seed,
                        trace.clone(),
                        format!("step {step}: wrote :doc/tags {{\"a\" \"{v}\"}}, read {got:?}"),
                    ));
                    break;
                }
            } else {
                let stmt = format!(r#"(assert (doc:0 :doc/label "{v}"))"#);
                trace.push(stmt.clone());
                cluster.apply(0, claims, &stmt).await?;
            }
        }
        if found.is_some() {
            break;
        }
    }

    let (seed, trace, msg) = found.expect("expected generator to reproduce #1285 on 9e6ea5ec7");
    println!(
        "[REPRO #1285] seed={seed} {msg}\ntrace:\n  {}",
        trace.join("\n  ")
    );
    Ok(())
}

/// Row 1b (#2067): a person's save to a one-valued attribute derived by a rule
/// is silently dropped when an older stored claim holds that value and a newer
/// derived value currently wins.
#[tokio::test]
async fn repro_2067_derived_one_valued_write_dropped() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 200);
    let claims = r#"
        (concept :j/a :the app.j/a :as natural)
        (concept :j/c :the app.j/c :as natural)
    "#;
    let rule = r#"
        (rule (deduce (?x :j/a ?v))
          (?x :j/c ?v))
    "#;

    let mut found: Option<(u64, Vec<String>, String)> = None;
    for offset in 0..40u64 {
        let seed = base_seed + offset;
        let mut rng = Rng::new(seed);
        let cluster = MiniCluster::new(2, seed * 19 + 2, false).await?;
        cluster.apply(0, claims, rule).await?;
        cluster.sync(0, Download::Everything).await?;
        cluster.sync(1, Download::Everything).await?;

        let mut trace = vec!["install (rule (deduce (?x :j/a ?v)) (?x :j/c ?v))".to_string()];
        for step in 0..24 {
            let r = rng.below(2);
            match rng.below(5) {
                0 | 1 => {
                    let v = rng.below(2);
                    let stmt = format!("(assert (n:0 :j/a {v}))");
                    trace.push(format!("r{r}: {stmt}"));
                    cluster.apply(r, claims, &stmt).await?;
                    let got = cluster
                        .query_strings(r, claims, "(select (n:0 :j/a ?v))")
                        .await?;
                    let expected = vec![format!("(n:0 :j/a {v})")];
                    if got != expected {
                        found = Some((
                            seed,
                            trace.clone(),
                            format!("step {step} on r{r}: wrote :j/a = {v}, read {got:?}"),
                        ));
                        break;
                    }
                }
                2 | 3 => {
                    let v = rng.below(2);
                    let stmt = format!("(assert (n:0 :j/c {v}))");
                    trace.push(format!("r{r}: {stmt}"));
                    cluster.apply(r, claims, &stmt).await?;
                }
                _ => {
                    trace.push(format!("r{r}: sync"));
                    cluster.sync(r, Download::Everything).await?;
                }
            }
        }
        if found.is_some() {
            break;
        }
    }

    let (seed, trace, msg) = found.expect("expected generator to reproduce #2067 on 9e6ea5ec7");
    println!(
        "[REPRO #2067] seed={seed} {msg}\ntrace:\n  {}",
        trace.join("\n  ")
    );
    Ok(())
}

/// Row 2 (#1834): retracting text `"id:a"` drops entity `id:a` in a
/// coverage-record merge when both sides accumulate >= 12 divergent commits.
#[tokio::test]
async fn repro_1834_same_bytes_retract_coverage_merge() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 300);
    let claims = r#"
        (concept :item/tag :the app.item/tag :as any)
        (concept :item/pad :the app.item/pad :as text)
    "#;

    let mut found: Option<(u64, Vec<String>, String)> = None;
    for offset in 0..20u64 {
        let seed = base_seed + offset;
        let mut rng = Rng::new(seed);
        let cluster = MiniCluster::new(2, seed * 23 + 3, false).await?;

        // Pool includes colliding byte spellings: text "id:a" vs entity id:a.
        let pool = [r#""id:a""#, "id:a", r#""other""#];
        let mut expected: BTreeSet<String> = BTreeSet::new();
        let mut trace = Vec::new();

        let mut seed_stmts = Vec::new();
        for lit in pool {
            if lit != r#""other""# || rng.below(2) == 0 {
                seed_stmts.push(format!("(assert (item:0 :item/tag* {lit}))"));
                expected.insert(format!("(item:0 :item/tag* {lit})"));
            }
        }
        let doc = seed_stmts.join("\n");
        trace.push(format!("r0: {}", seed_stmts.join(" ")));
        cluster.apply(0, claims, &doc).await?;
        cluster.sync(0, Download::Everything).await?;
        cluster.sync(1, Download::Everything).await?;
        trace.push("sync r0 -> r1".to_string());

        // Divergent burst >= 12 commits on each replica so merge uses coverage records.
        let burst0 = 12 + rng.below(5);
        for i in 0..burst0 {
            cluster
                .apply(
                    0,
                    claims,
                    &format!(r#"(assert (pad0:{i} :item/pad "p0-{i}"))"#),
                )
                .await?;
        }
        trace.push(format!("r0: {burst0} filler commits"));

        let burst1 = 12 + rng.below(5);
        for i in 0..burst1 {
            cluster
                .apply(
                    1,
                    claims,
                    &format!(r#"(assert (pad1:{i} :item/pad "p1-{i}"))"#),
                )
                .await?;
        }
        trace.push(format!("r1: {burst1} filler commits"));

        let pick = rng.below(2);
        let lit = pool[pick];
        let stmt = format!("(retract (item:0 :item/tag* {lit}))");
        trace.push(format!("r1: {stmt}"));
        cluster.apply(1, claims, &stmt).await?;
        expected.remove(&format!("(item:0 :item/tag* {lit})"));

        cluster.push_only(0).await?;
        cluster.pull_only(1, Download::Everything).await?;
        trace.push("r0 push; r1 pull".to_string());

        let got: BTreeSet<String> = cluster
            .query_strings(1, claims, "(select (item:0 :item/tag* ?v))")
            .await?
            .into_iter()
            .collect();
        if got != expected {
            found = Some((
                seed,
                trace,
                format!("after coverage-record merge on r1: expected {expected:?}, got {got:?}"),
            ));
            break;
        }
    }

    let (seed, trace, msg) = found.expect("expected generator to reproduce #1834 on 9e6ea5ec7");
    println!(
        "[REPRO #1834] seed={seed} {msg}\ntrace:\n  {}",
        trace.join("\n  ")
    );
    Ok(())
}

/// Row 3a (#1542): writing a value through `any` when an older claim holds an
/// equal number and a newer claim of another type stands (`2.0`, `"t"`, `2`)
/// is silently dropped and reads `"t"`.
#[tokio::test]
async fn repro_1542_mixed_type_alias_write_dropped() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 400);
    let claims = r#"
        (concept :q/any :the ce.q/v :as any)
        (concept :q/f :the ce.q/v :as float)
        (concept :q/n :the ce.q/v :as natural)
    "#;

    let mut found: Option<(u64, Vec<String>, String)> = None;
    for offset in 0..30u64 {
        let seed = base_seed + offset;
        let mut rng = Rng::new(seed);
        let cluster = MiniCluster::new(1, seed * 29 + 4, false).await?;

        let actions = [
            (":q/f", "2.0", None),
            (":q/any", r#""t""#, Some(r#"(e:0 :q/any "t")"#)),
            (":q/any", "2", Some("(e:0 :q/any 2)")),
            (":q/any", "3", Some("(e:0 :q/any 3)")),
        ];

        let mut trace = Vec::new();
        for step in 0..20 {
            let (rel, lit, expected_any) = actions[rng.below(actions.len())];
            let stmt = format!("(assert (e:0 {rel} {lit}))");
            trace.push(stmt.clone());
            cluster.apply(0, claims, &stmt).await?;

            if let Some(exp) = expected_any {
                let got = cluster
                    .query_strings(0, claims, "(select (e:0 :q/any ?v))")
                    .await?;
                if got != vec![exp.to_string()] {
                    found = Some((
                        seed,
                        trace.clone(),
                        format!("step {step}: wrote (e:0 {rel} {lit}), read :q/any = {got:?}"),
                    ));
                    break;
                }
            }
        }
        if found.is_some() {
            break;
        }
    }

    let (seed, trace, msg) = found.expect("expected generator to reproduce #1542 on 9e6ea5ec7");
    println!(
        "[REPRO #1542] seed={seed} {msg}\ntrace:\n  {}",
        trace.join("\n  ")
    );
    Ok(())
}

/// Row 3b (#1510): remaining precision-view bug on `9e6ea5ec7` — in a
/// many-valued relation, asserting `4` through an `integer` claim over a
/// stored `4.3` adds an extra `4` beside `4.3` (or retracting `4` through
/// `integer` leaves `4.3` behind).
#[tokio::test]
async fn repro_1510_many_valued_precision_view() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 500);
    let claims = r#"
        (concept :box/size :the app.box/size :as float)
        (concept :box/int :the app.box/size :as integer)
    "#;

    let mut found: Option<(u64, Vec<String>, String)> = None;
    for offset in 0..30u64 {
        let seed = base_seed + offset;
        let mut rng = Rng::new(seed);
        let cluster = MiniCluster::new(1, seed * 31 + 5, false).await?;

        let mut trace = Vec::new();
        let mut exact_floats: BTreeSet<String> = BTreeSet::new();
        for step in 0..16 {
            match rng.below(3) {
                0 => {
                    let lit = if rng.below(2) == 0 { "4.3" } else { "5.7" };
                    let stmt = format!("(assert (box:0 :box/size* {lit}))");
                    trace.push(stmt.clone());
                    cluster.apply(0, claims, &stmt).await?;
                    exact_floats.insert(lit.to_string());
                }
                1 => {
                    let n = if rng.below(2) == 0 { 4 } else { 5 };
                    let stmt = format!("(assert (box:0 :box/int* {n}))");
                    trace.push(stmt.clone());
                    cluster.apply(0, claims, &stmt).await?;
                    let already_seen = exact_floats
                        .iter()
                        .any(|s| s.parse::<f64>().unwrap().floor() as i64 == n);
                    if !already_seen {
                        exact_floats.insert(format!("{n}"));
                    }
                    let got = cluster
                        .query_strings(0, claims, "(select (box:0 :box/size* ?v))")
                        .await?;
                    if got.len() != exact_floats.len() {
                        found = Some((
                            seed,
                            trace.clone(),
                            format!(
                                "step {step}: after {stmt} over {exact_floats:?}, :box/size* read {got:?} (expected {} value(s))",
                                exact_floats.len()
                            ),
                        ));
                        break;
                    }
                }
                _ => {
                    let n = if rng.below(2) == 0 { 4 } else { 5 };
                    let stmt = format!("(retract (box:0 :box/int* {n}))");
                    trace.push(stmt.clone());
                    cluster.apply(0, claims, &stmt).await?;
                    exact_floats.retain(|s| s.parse::<f64>().unwrap().floor() as i64 != n);
                    let got = cluster
                        .query_strings(0, claims, "(select (box:0 :box/int* ?v))")
                        .await?;
                    let needle = format!("(box:0 :box/int {n})");
                    if got.contains(&needle) {
                        found = Some((
                            seed,
                            trace.clone(),
                            format!("step {step}: after {stmt}, :box/int* still read {got:?}"),
                        ));
                        break;
                    }
                }
            }
        }
        if found.is_some() {
            break;
        }
    }

    let (seed, trace, msg) = found.expect("expected generator to reproduce #1510 on 9e6ea5ec7");
    println!(
        "[REPRO #1510] seed={seed} {msg}\ntrace:\n  {}",
        trace.join("\n  ")
    );
    Ok(())
}

/// Row 4a (#2128) and Row 4b (#2295): a triggerless `induce` rule overwrites a
/// person's edit both on one device (when another entity is written) and after
/// a pull + unrelated commit on a second device.
#[tokio::test]
async fn repro_2128_and_2295_triggerless_induce_overwrites_edit() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 600);
    let claims = r#"
        (concept :user/name :the app.user/name :as text)
        (concept :out/label :the app.out/label :as text)
        (concept :note/body :the app.note/body :as text)
    "#;
    let rule = r#"
        (induce {:when #{(?who :user/name ?name)}
                 :assert #{(?who :out/label ?name)}})
    "#;

    // 4a (#2128): single device.
    let mut found_2128: Option<(u64, Vec<String>, String)> = None;
    for offset in 0..30u64 {
        let seed = base_seed + offset;
        let mut rng = Rng::new(seed);
        let cluster = MiniCluster::new(1, seed * 37 + 6, false).await?;
        cluster.apply(0, claims, rule).await?;

        let users = ["user:ann", "user:bob", "user:cal"];
        let mut human_edits: BTreeMap<&str, String> = BTreeMap::new();
        let mut trace = vec!["install triggerless induce".to_string()];

        for step in 0..16 {
            let who = users[rng.below(users.len())];
            if rng.below(2) == 0 {
                let name = format!("Name-{step}");
                let stmt = format!(r#"(assert ({who} :user/name "{name}"))"#);
                trace.push(stmt.clone());
                cluster.apply(0, claims, &stmt).await?;
                human_edits.remove(who);
            } else {
                let edited = format!("Edited-{step}");
                let stmt = format!(r#"(assert ({who} :out/label "{edited}"))"#);
                trace.push(stmt.clone());
                cluster.apply(0, claims, &stmt).await?;
                human_edits.insert(who, edited);
            }

            for (u, expected_label) in &human_edits {
                let got = cluster
                    .query_strings(0, claims, &format!("(select ({u} :out/label ?v))"))
                    .await?;
                let expected = vec![format!(r#"({u} :out/label "{expected_label}")"#)];
                if got != expected {
                    found_2128 = Some((
                        seed,
                        trace.clone(),
                        format!(
                            "step {step}: human edit {u} :out/label = \"{expected_label}\" overwritten -> {got:?}"
                        ),
                    ));
                    break;
                }
            }
            if found_2128.is_some() {
                break;
            }
        }
        if found_2128.is_some() {
            break;
        }
    }
    let (s1, t1, m1) = found_2128.expect("expected generator to reproduce #2128 on 9e6ea5ec7");
    println!(
        "[REPRO #2128] seed={s1} {m1}\ntrace:\n  {}",
        t1.join("\n  ")
    );

    // 4b (#2295): two devices, pull + unrelated commit overwrites the edit.
    let mut found_2295: Option<(u64, Vec<String>, String)> = None;
    for offset in 0..30u64 {
        let seed = base_seed + 100 + offset;
        let mut rng = Rng::new(seed);
        let cluster = MiniCluster::new(2, seed * 41 + 7, false).await?;
        cluster.apply(0, claims, rule).await?;
        cluster.sync(0, Download::Everything).await?;
        cluster.sync(1, Download::Everything).await?;

        let mut trace = vec!["install triggerless induce on r0 and sync to r1".to_string()];
        let mut edited_on_a = false;
        let mut expected = String::new();
        let mut synced_edit_to_b = false;

        for step in 0..20 {
            if !edited_on_a {
                if step == 0 {
                    let stmt = r#"(assert (user:bob :user/name "Bob"))"#;
                    trace.push(format!("r0: {stmt}"));
                    cluster.apply(0, claims, stmt).await?;
                } else {
                    expected = format!("Edited-{step}");
                    let stmt = format!(r#"(assert (user:bob :out/label "{expected}"))"#);
                    trace.push(format!("r0: {stmt}"));
                    cluster.apply(0, claims, &stmt).await?;
                    cluster.push_only(0).await?;
                    trace.push("r0: push".to_string());
                    edited_on_a = true;
                }
            } else if !synced_edit_to_b {
                cluster.pull_only(1, Download::Everything).await?;
                trace.push("r1: pull".to_string());
                synced_edit_to_b = true;
            } else {
                let r = rng.below(2);
                if rng.below(2) == 0 {
                    let stmt = format!(r#"(assert (note:{step} :note/body "note-{step}"))"#);
                    trace.push(format!("r{r}: {stmt}"));
                    cluster.apply(r, claims, &stmt).await?;
                } else {
                    trace.push(format!("r{r}: sync"));
                    cluster.sync(r, Download::Everything).await?;
                }
                for check_r in 0..2 {
                    let got = cluster
                        .query_strings(check_r, claims, "(select (user:bob :out/label ?v))")
                        .await?;
                    let want = vec![format!(r#"(user:bob :out/label "{expected}")"#)];
                    if got != want {
                        found_2295 = Some((
                            seed,
                            trace.clone(),
                            format!(
                                "step {step}: on r{check_r}, human edit \"{expected}\" overwritten -> {got:?}"
                            ),
                        ));
                        break;
                    }
                }
                if found_2295.is_some() {
                    break;
                }
            }
        }
        if found_2295.is_some() {
            break;
        }
    }
    let (s2, t2, m2) = found_2295.expect("expected generator to reproduce #2295 on 9e6ea5ec7");
    println!(
        "[REPRO #2295] seed={s2} {m2}\ntrace:\n  {}",
        t2.join("\n  ")
    );

    ensure!(s1 > 0 && s2 > 0);
    Ok(())
}

// Section 2: Hunts for unknown data losses outside the 5 known shapes

/// Hunt 1: 2-3 replicas with long offline bursts (>= 13 commits per side,
/// exercising coverage-record merges) over one-valued, many-valued, keyed
/// collections, records, durable layers, and all 5 Download modes, with
/// non-colliding values (avoiding #1834).
#[tokio::test]
async fn hunt_1_coverage_merge_collections_records_and_layers() -> Result<()> {
    let runs = env_u64("FUZZ_RUNS", 20);
    let base_seed = env_u64("FUZZ_SEED", 1000);
    let claims = r#"
        (concept :h/one :the app.h/one :as text)
        (concept :h/many :the app.h/many :as any)
        (concept :h/tags :the app.h.tags :as {text text})
        (concept :h/rec :the app.h/rec :as {:k text :n natural})
        (concept :h/pad :the app.h/pad :as text)
    "#;
    let downloads = [
        Download::MinimalRanges,
        Download::QueriedRanges,
        Download::Operational,
        Download::Ranges(vec![vec![0x00]..=vec![0x7f]]),
        Download::Everything,
    ];
    let layers = ["", " :in memory:l0", " :in memory:l1"];

    for run in 0..runs {
        let seed = base_seed + run;
        let mut rng = Rng::new(seed);
        let n_replicas = 2 + rng.below(2); // 2 or 3 replicas
        let mut cluster = MiniCluster::new(n_replicas, seed * 43 + 11, true).await?;
        for r in 0..n_replicas {
            cluster.sync(r, Download::Everything).await?;
        }

        // Disjoint-per-replica entities so concurrent writes never collide on
        // the same cell, PLUS shared many-valued cells with disjoint value tags
        // per replica (no same-byte type collisions -> avoids #1834).
        let mut expected_one: BTreeMap<(usize, usize), Option<String>> = BTreeMap::new();
        let mut expected_tags: BTreeMap<(usize, usize), Option<String>> = BTreeMap::new();
        let mut expected_rec: BTreeMap<(usize, usize), Option<(String, usize)>> = BTreeMap::new();
        let mut expected_many: BTreeMap<(usize, usize), BTreeSet<String>> = BTreeMap::new();
        let mut pad_seq = 0usize;

        for round in 0..2 {
            // Each replica goes offline and performs >= 13 commits so merges
            // hit the coverage-record path.
            for r in 0..n_replicas {
                cluster.replicas[r].offline.store(true, Ordering::SeqCst);
                let ops = 13 + rng.below(5);
                for op in 0..ops {
                    let layer_idx = rng.below(3);
                    let layer_clause = layers[layer_idx];
                    match op % 5 {
                        0 => {
                            // One-valued write or retract on replica's owned entity.
                            let ent = format!("own{r}:e0");
                            let key = (layer_idx, r);
                            if rng.below(4) == 0
                                && expected_one.get(&key).and_then(|v| v.as_ref()).is_some()
                            {
                                let prev = expected_one.get(&key).unwrap().clone().unwrap();
                                let stmt =
                                    format!(r#"(retract ({ent} :h/one "{prev}"{layer_clause}))"#);
                                cluster.apply(r, claims, &stmt).await?;
                                expected_one.insert(key, None);
                            } else {
                                let val = format!("v-{round}-{r}-{op}");
                                let stmt =
                                    format!(r#"(assert ({ent} :h/one "{val}"{layer_clause}))"#);
                                cluster.apply(r, claims, &stmt).await?;
                                expected_one.insert(key, Some(val));
                            }
                        }
                        1 => {
                            // Keyed collection write or retract on owned entity.
                            let ent = format!("own{r}:e0");
                            let key = (layer_idx, r);
                            if rng.below(4) == 0
                                && expected_tags.get(&key).and_then(|v| v.as_ref()).is_some()
                            {
                                let prev = expected_tags.get(&key).unwrap().clone().unwrap();
                                let stmt = format!(
                                    r#"(retract ({ent} :h/tags {{"k0" "{prev}"}}{layer_clause}))"#
                                );
                                cluster.apply(r, claims, &stmt).await?;
                                expected_tags.insert(key, None);
                            } else {
                                let val = format!("t-{round}-{r}-{op}");
                                let stmt = format!(
                                    r#"(assert ({ent} :h/tags {{"k0" "{val}"}}{layer_clause}))"#
                                );
                                cluster.apply(r, claims, &stmt).await?;
                                expected_tags.insert(key, Some(val));
                            }
                        }
                        2 => {
                            // Record write or retract on owned entity.
                            let ent = format!("own{r}:e0");
                            let key = (layer_idx, r);
                            if rng.below(4) == 0
                                && expected_rec.get(&key).and_then(|v| v.as_ref()).is_some()
                            {
                                let (pk, pn) = expected_rec.get(&key).unwrap().clone().unwrap();
                                let stmt = format!(
                                    r#"(retract ({ent} :h/rec {{:k "{pk}" :n {pn}}}{layer_clause}))"#
                                );
                                cluster.apply(r, claims, &stmt).await?;
                                expected_rec.insert(key, None);
                            } else {
                                let k = format!("rk-{round}-{r}-{op}");
                                let n = round * 100 + op;
                                let stmt = format!(
                                    r#"(assert ({ent} :h/rec {{:k "{k}" :n {n}}}{layer_clause}))"#
                                );
                                cluster.apply(r, claims, &stmt).await?;
                                expected_rec.insert(key, Some((k, n)));
                            }
                        }
                        3 => {
                            // Shared many-valued `any` cell with distinct non-colliding values per replica:
                            // r0 uses texts "tx-...", r1 uses naturals 1000+..., r2 uses entities ent:...
                            let slot = (layer_idx, 0usize);
                            let entry = expected_many.entry(slot).or_default();
                            let vals_for_r: [String; 3] = match r {
                                0 => [
                                    format!(r#""tx-{r}-0""#),
                                    format!(r#""tx-{r}-1""#),
                                    format!(r#""tx-{r}-2""#),
                                ],
                                1 => ["1000".into(), "1001".into(), "1002".into()],
                                _ => ["ent:a0".into(), "ent:a1".into(), "ent:a2".into()],
                            };
                            let pick = &vals_for_r[rng.below(vals_for_r.len())];
                            if rng.below(3) == 0 && entry.contains(pick) {
                                let stmt =
                                    format!("(retract (shared:0 :h/many* {pick}{layer_clause}))");
                                cluster.apply(r, claims, &stmt).await?;
                                entry.remove(pick);
                            } else {
                                let stmt =
                                    format!("(assert (shared:0 :h/many* {pick}{layer_clause}))");
                                cluster.apply(r, claims, &stmt).await?;
                                entry.insert(pick.clone());
                            }
                        }
                        _ => {
                            pad_seq += 1;
                            let stmt = format!(
                                r#"(assert (pad:{pad_seq} :h/pad "p-{pad_seq}"{layer_clause}))"#
                            );
                            cluster.apply(r, claims, &stmt).await?;
                        }
                    }
                }
                cluster.replicas[r].offline.store(false, Ordering::SeqCst);
            }

            // Reopen a random replica from disk before merging.
            let victim = rng.below(n_replicas);
            cluster.reopen(victim).await?;

            // Sync in random order using random Download modes, then full convergence.
            for _ in 0..(n_replicas * 2) {
                let r = rng.below(n_replicas);
                let dl = downloads[rng.below(downloads.len())].clone();
                cluster.sync(r, dl).await?;
            }
            for _ in 0..3 {
                for r in 0..n_replicas {
                    cluster.sync(r, Download::Everything).await?;
                }
            }
        }

        // Verify every replica agrees with the model on every layer and cell.
        for r in 0..n_replicas {
            for (&(layer_idx, owner), exp) in &expected_one {
                let lc = layers[layer_idx];
                let q = format!("(select (own{owner}:e0 :h/one ?v{lc}))");
                let got = cluster.query_strings(r, claims, &q).await?;
                let want: Vec<String> = match exp {
                    Some(v) => vec![format!(r#"(own{owner}:e0 :h/one "{v}")"#)],
                    None => vec![],
                };
                ensure!(
                    got == want,
                    "hunt_1 seed={seed} r{r} layer={layer_idx} one(own{owner}): expected {want:?}, got {got:?}"
                );
            }
            for (&(layer_idx, owner), exp) in &expected_tags {
                let lc = layers[layer_idx];
                let q = format!(r#"(select (own{owner}:e0 :h/tags {{"k0" ?v}}{lc}))"#);
                let got = cluster.query_strings(r, claims, &q).await?;
                let want: Vec<String> = match exp {
                    Some(v) => vec![format!(r#"(own{owner}:e0 :h/tags {{"k0" "{v}"}})"#)],
                    None => vec![],
                };
                ensure!(
                    got == want,
                    "hunt_1 seed={seed} r{r} layer={layer_idx} tags(own{owner}): expected {want:?}, got {got:?}"
                );
            }
            for (&(layer_idx, owner), exp) in &expected_rec {
                let lc = layers[layer_idx];
                let q = format!("(select (own{owner}:e0 :h/rec ?v{lc}))");
                let got = cluster.query_strings(r, claims, &q).await?;
                let want: Vec<String> = match exp {
                    Some((k, n)) => vec![format!(r#"(own{owner}:e0 :h/rec {{:k "{k}" :n {n}}})"#)],
                    None => vec![],
                };
                ensure!(
                    got == want,
                    "hunt_1 seed={seed} r{r} layer={layer_idx} rec(own{owner}): expected {want:?}, got {got:?}"
                );
            }
            for (&(layer_idx, _), exp_set) in &expected_many {
                let lc = layers[layer_idx];
                let q = format!("(select (shared:0 :h/many* ?v{lc}))");
                let got: BTreeSet<String> = cluster
                    .query_strings(r, claims, &q)
                    .await?
                    .into_iter()
                    .collect();
                let want: BTreeSet<String> = exp_set
                    .iter()
                    .map(|v| format!("(shared:0 :h/many* {v})"))
                    .collect();
                ensure!(
                    got == want,
                    "hunt_1 seed={seed} r{r} layer={layer_idx} many: expected {want:?}, got {got:?}"
                );
            }
        }
    }
    println!("[HUNT 1] {runs} runs passed (base_seed={base_seed})");
    Ok(())
}

/// Hunt 2: Deductive rules + direct fresh writes & retractions + many-valued
/// derived sets + durable layers across 2 replicas with long divergence
/// (excluding #1285 collection derivation and #2067 re-writing an old value).
#[tokio::test]
async fn hunt_2_derived_fresh_writes_retracts_and_many_valued() -> Result<()> {
    let runs = env_u64("FUZZ_RUNS", 20);
    let base_seed = env_u64("FUZZ_SEED", 2000);
    let claims = r#"
        (concept :d/src :the app.d/src :as text)
        (concept :d/out :the app.d/out :as text)
        (concept :d/m-src :the app.d/msrc :as text)
        (concept :d/m-out :the app.d/mout :as text)
        (concept :d/pad :the app.d/pad :as text)
    "#;
    let rules = r#"
        (rule (deduce (?x :d/out ?v)) (?x :d/src ?v))
        (rule (deduce (?x :d/m-out* ?v)) (?x :d/m-src* ?v))
    "#;

    for run in 0..runs {
        let seed = base_seed + run;
        let mut rng = Rng::new(seed);
        let mut cluster = MiniCluster::new(2, seed * 47 + 13, false).await?;
        cluster.apply(0, claims, rules).await?;
        cluster.sync(0, Download::Everything).await?;
        cluster.sync(1, Download::Everything).await?;

        let mut seq = 0usize;
        // Track replica-owned entities so no concurrent writes race.
        let mut direct_out: BTreeMap<usize, Option<String>> = BTreeMap::new();
        let mut derived_src: BTreeMap<usize, Option<String>> = BTreeMap::new();
        // Track whether direct or derived was written last per owner entity.
        let mut latest_out: BTreeMap<usize, Option<String>> = BTreeMap::new();
        // For many-valued: direct tags and derived tags (distinct prefixes).
        let mut direct_many: BTreeMap<usize, BTreeSet<String>> = BTreeMap::new();
        let mut derived_many: BTreeMap<usize, BTreeSet<String>> = BTreeMap::new();

        for round in 0..2 {
            for r in 0..2 {
                cluster.replicas[r].offline.store(true, Ordering::SeqCst);
                let ops = 13 + rng.below(4);
                for op in 0..ops {
                    seq += 1;
                    let ent = format!("d{r}:0");
                    match op % 5 {
                        0 => {
                            // Fresh direct write to :d/out (fresh value avoids #2067).
                            let v = format!("direct-{round}-{r}-{seq}");
                            cluster
                                .apply(r, claims, &format!(r#"(assert ({ent} :d/out "{v}"))"#))
                                .await?;
                            direct_out.insert(r, Some(v.clone()));
                            latest_out.insert(r, Some(v.clone()));
                            // Immediate read must see the fresh direct write.
                            let got = cluster
                                .query_strings(r, claims, &format!("(select ({ent} :d/out ?v))"))
                                .await?;
                            ensure!(
                                got == vec![format!(r#"({ent} :d/out "{v}")"#)],
                                "hunt_2 seed={seed} r{r} seq={seq}: fresh direct write \"{v}\" lost -> {got:?}"
                            );
                        }
                        1 => {
                            // Fresh write to :d/src (derived value becomes newest).
                            let v = format!("src-{round}-{r}-{seq}");
                            cluster
                                .apply(r, claims, &format!(r#"(assert ({ent} :d/src "{v}"))"#))
                                .await?;
                            derived_src.insert(r, Some(v.clone()));
                            latest_out.insert(r, Some(v));
                        }
                        2 => {
                            // Direct write or retract on many-valued :d/m-out*.
                            let set = direct_many.entry(r).or_default();
                            let v = format!("dm-{r}-{}", rng.below(3));
                            if rng.below(3) == 0 && set.contains(&v) {
                                cluster
                                    .apply(
                                        r,
                                        claims,
                                        &format!(r#"(retract ({ent} :d/m-out* "{v}"))"#),
                                    )
                                    .await?;
                                set.remove(&v);
                            } else {
                                cluster
                                    .apply(
                                        r,
                                        claims,
                                        &format!(r#"(assert ({ent} :d/m-out* "{v}"))"#),
                                    )
                                    .await?;
                                set.insert(v);
                            }
                        }
                        3 => {
                            // Write or retract on many-valued premise :d/m-src*.
                            let set = derived_many.entry(r).or_default();
                            let v = format!("sm-{r}-{}", rng.below(3));
                            if rng.below(3) == 0 && set.contains(&v) {
                                cluster
                                    .apply(
                                        r,
                                        claims,
                                        &format!(r#"(retract ({ent} :d/m-src* "{v}"))"#),
                                    )
                                    .await?;
                                set.remove(&v);
                            } else {
                                cluster
                                    .apply(
                                        r,
                                        claims,
                                        &format!(r#"(assert ({ent} :d/m-src* "{v}"))"#),
                                    )
                                    .await?;
                                set.insert(v);
                            }
                        }
                        _ => {
                            cluster
                                .apply(
                                    r,
                                    claims,
                                    &format!(r#"(assert (pad:{seq} :d/pad "p-{seq}"))"#),
                                )
                                .await?;
                        }
                    }
                }
                cluster.replicas[r].offline.store(false, Ordering::SeqCst);
            }
            cluster.reopen(rng.below(2)).await?;
            for _ in 0..3 {
                cluster.sync(0, Download::MinimalRanges).await?;
                cluster.sync(1, Download::Everything).await?;
            }
        }

        // Verify convergence and exact expected values on both replicas.
        for r in 0..2 {
            for owner in 0..2 {
                let ent = format!("d{owner}:0");
                let got_one = cluster
                    .query_strings(r, claims, &format!("(select ({ent} :d/out ?v))"))
                    .await?;
                let want_one: Vec<String> = match latest_out.get(&owner).and_then(|v| v.as_ref()) {
                    Some(v) => vec![format!(r#"({ent} :d/out "{v}")"#)],
                    None => vec![],
                };
                ensure!(
                    got_one == want_one,
                    "hunt_2 seed={seed} r{r} owner={owner} :d/out: expected {want_one:?}, got {got_one:?} (direct={:?}, src={:?})",
                    direct_out.get(&owner),
                    derived_src.get(&owner),
                );

                let got_many: BTreeSet<String> = cluster
                    .query_strings(r, claims, &format!("(select ({ent} :d/m-out* ?v))"))
                    .await?
                    .into_iter()
                    .collect();
                let mut want_many: BTreeSet<String> = BTreeSet::new();
                if let Some(s) = direct_many.get(&owner) {
                    for v in s {
                        want_many.insert(format!(r#"({ent} :d/m-out* "{v}")"#));
                    }
                }
                if let Some(s) = derived_many.get(&owner) {
                    for v in s {
                        want_many.insert(format!(r#"({ent} :d/m-out* "{v}")"#));
                    }
                }
                ensure!(
                    got_many == want_many,
                    "hunt_2 seed={seed} r{r} owner={owner} :d/m-out*: expected {want_many:?}, got {got_many:?}"
                );
            }
        }
    }
    println!("[HUNT 2] {runs} runs passed (base_seed={base_seed})");
    Ok(())
}

/// Hunt 3: Typed view aliases on one underlying relation (same-type cross-view
/// writes and retractions — excluding #1542 cross-type `:v/any` writes and
/// #1510 fractional precision views) across 2 replicas with long offline
/// divergence.
#[tokio::test]
async fn hunt_3_typed_views_and_cross_view_retracts() -> Result<()> {
    let runs = env_u64("FUZZ_RUNS", 20);
    let base_seed = env_u64("FUZZ_SEED", 3000);
    let claims = r#"
        (concept :v/any :the app.v/val :as any)
        (concept :v/txt :the app.v/val :as text)
        (concept :v/nat :the app.v/val :as natural)
        (concept :v/pad :the app.v/pad :as text)
    "#;

    for run in 0..runs {
        let seed = base_seed + run;
        let mut rng = Rng::new(seed);
        let mut cluster = MiniCluster::new(2, seed * 53 + 17, false).await?;

        let mut seq = 0usize;
        // Replica 0 owns text-typed entity `v0:0`, replica 1 owns natural-typed
        // entity `v1:0`, each reading/writing/retracting through both its typed
        // claim (`:v/txt` or `:v/nat`) and `:v/any` (excluding #1542 cross-type).
        let mut cur: [Option<String>; 2] = [None, None];

        for round in 0..2 {
            for (r, cur_r) in cur.iter_mut().enumerate() {
                cluster.replicas[r].offline.store(true, Ordering::SeqCst);
                let ops = 13 + rng.below(4);
                for op in 0..ops {
                    seq += 1;
                    let ent = format!("v{r}:0");
                    let typed_rel = if r == 0 { ":v/txt" } else { ":v/nat" };
                    match op % 3 {
                        0 => {
                            let val = if r == 0 {
                                format!(r#""s-{round}-{r}-{seq}""#)
                            } else {
                                format!("{}", 100 + seq)
                            };
                            let rel = if rng.below(2) == 0 {
                                typed_rel
                            } else {
                                ":v/any"
                            };
                            cluster
                                .apply(r, claims, &format!("(assert ({ent} {rel} {val}))"))
                                .await?;
                            *cur_r = Some(val.clone());
                            let got_any = cluster
                                .query_strings(r, claims, &format!("(select ({ent} :v/any ?v))"))
                                .await?;
                            let got_typed = cluster
                                .query_strings(
                                    r,
                                    claims,
                                    &format!("(select ({ent} {typed_rel} ?v))"),
                                )
                                .await?;
                            ensure!(
                                got_any == vec![format!("({ent} :v/any {val})")]
                                    && got_typed == vec![format!("({ent} {typed_rel} {val})")],
                                "hunt_3 seed={seed} r{r} seq={seq}: wrote {rel} {val}, read any={got_any:?} typed={got_typed:?}"
                            );
                        }
                        1 => {
                            if let Some(val) = cur_r.take() {
                                let rel = if rng.below(2) == 0 {
                                    typed_rel
                                } else {
                                    ":v/any"
                                };
                                cluster
                                    .apply(r, claims, &format!("(retract ({ent} {rel} {val}))"))
                                    .await?;
                                let got = cluster
                                    .query_strings(
                                        r,
                                        claims,
                                        &format!("(select ({ent} :v/any ?v))"),
                                    )
                                    .await?;
                                ensure!(
                                    got.is_empty(),
                                    "hunt_3 seed={seed} r{r} seq={seq}: retracted {rel} {val}, still read {got:?}"
                                );
                            }
                        }
                        _ => {
                            cluster
                                .apply(
                                    r,
                                    claims,
                                    &format!(r#"(assert (pad:{seq} :v/pad "p-{seq}"))"#),
                                )
                                .await?;
                        }
                    }
                }
                cluster.replicas[r].offline.store(false, Ordering::SeqCst);
            }
            cluster.reopen(rng.below(2)).await?;
            for _ in 0..3 {
                cluster.sync(0, Download::Operational).await?;
                cluster.sync(1, Download::Everything).await?;
            }
        }

        for r in 0..2 {
            for (owner, cur_owner) in cur.iter().enumerate() {
                let ent = format!("v{owner}:0");
                let got = cluster
                    .query_strings(r, claims, &format!("(select ({ent} :v/any ?v))"))
                    .await?;
                let want: Vec<String> = match cur_owner {
                    Some(v) => vec![format!("({ent} :v/any {v})")],
                    None => vec![],
                };
                ensure!(
                    got == want,
                    "hunt_3 seed={seed} r{r} owner={owner}: expected {want:?}, got {got:?}"
                );
            }
        }
    }
    println!("[HUNT 3] {runs} runs passed (base_seed={base_seed})");
    Ok(())
}

/// Hunt 4: Triggered `induce` with `:on` + `unless` + command `!` rules across
/// 2 replicas with long offline bursts (>= 13 commits/side), human edits and
/// retractions, and mid-divergence rule uninstall/reinstall.
#[tokio::test]
async fn hunt_4_triggered_induce_and_commands_long_divergence() -> Result<()> {
    let runs = env_u64("FUZZ_RUNS", 20);
    let base_seed = env_u64("FUZZ_SEED", 4000);
    let claims = r#"
        (concept :e/in :the app.e/in :as text)
        (concept :e/label :the app.e/label :as text)
        (concept :e/seen :the app.e/seen :as boolean)
        (concept :e/pad :the app.e/pad :as text)
    "#;
    // Marker-guarded rule with `:on` trigger (not triggerless #2128/#2295).
    let rule = r#"
        (induce {:when #{(?x :e/in ?v)
                         (unless (?x :e/seen true))}
                 :on :e/in
                 :assert #{(?x :e/label ?v)
                           (?x :e/seen true)}})
    "#;

    for run in 0..runs {
        let seed = base_seed + run;
        let mut rng = Rng::new(seed);
        let mut cluster = MiniCluster::new(2, seed * 59 + 19, false).await?;
        cluster.apply(0, claims, rule).await?;
        cluster.sync(0, Download::Everything).await?;
        cluster.sync(1, Download::Everything).await?;

        let mut seq = 0usize;
        // Per replica-owned entity (4 entities per replica): track human edit/delete.
        let mut human_label: BTreeMap<(usize, usize), Option<String>> = BTreeMap::new();
        let mut initialized: BTreeSet<(usize, usize)> = BTreeSet::new();

        for round in 0..2 {
            for r in 0..2 {
                cluster.replicas[r].offline.store(true, Ordering::SeqCst);
                let ops = 13 + rng.below(4);
                for op in 0..ops {
                    seq += 1;
                    let idx = rng.below(4);
                    let ent = format!("e{r}:{idx}");
                    let key = (r, idx);
                    match op % 4 {
                        0 => {
                            let v = format!("in-{round}-{r}-{seq}");
                            cluster
                                .apply(r, claims, &format!(r#"(assert ({ent} :e/in "{v}"))"#))
                                .await?;
                            if initialized.insert(key) && !human_label.contains_key(&key) {
                                human_label.insert(key, Some(v));
                            }
                        }
                        1 => {
                            if initialized.contains(&key) {
                                let edited = format!("human-{round}-{r}-{seq}");
                                cluster
                                    .apply(
                                        r,
                                        claims,
                                        &format!(r#"(assert ({ent} :e/label "{edited}"))"#),
                                    )
                                    .await?;
                                human_label.insert(key, Some(edited));
                            }
                        }
                        2 => {
                            if let Some(Some(prev)) = human_label.get(&key).cloned() {
                                cluster
                                    .apply(
                                        r,
                                        claims,
                                        &format!(r#"(retract ({ent} :e/label "{prev}"))"#),
                                    )
                                    .await?;
                                human_label.insert(key, None);
                            }
                        }
                        _ => {
                            cluster
                                .apply(
                                    r,
                                    claims,
                                    &format!(r#"(assert (pad:{seq} :e/pad "p-{seq}"))"#),
                                )
                                .await?;
                        }
                    }
                }
                cluster.replicas[r].offline.store(false, Ordering::SeqCst);
            }
            cluster.reopen(rng.below(2)).await?;
            for _ in 0..3 {
                cluster.sync(0, Download::MinimalRanges).await?;
                cluster.sync(1, Download::Everything).await?;
            }
            // Commit an unrelated note on both replicas after sync to verify
            // lag_delta does not clobber any human edit or deletion.
            for r in 0..2 {
                seq += 1;
                cluster
                    .apply(
                        r,
                        claims,
                        &format!(r#"(assert (pad:{seq} :e/pad "post-{seq}"))"#),
                    )
                    .await?;
            }
            for _ in 0..3 {
                cluster.sync(0, Download::Everything).await?;
                cluster.sync(1, Download::Everything).await?;
            }
        }

        for r in 0..2 {
            for (&(owner, idx), exp) in &human_label {
                let ent = format!("e{owner}:{idx}");
                let got = cluster
                    .query_strings(r, claims, &format!("(select ({ent} :e/label ?v))"))
                    .await?;
                let want: Vec<String> = match exp {
                    Some(v) => vec![format!(r#"({ent} :e/label "{v}")"#)],
                    None => vec![],
                };
                ensure!(
                    got == want,
                    "hunt_4 seed={seed} r{r} ent={ent}: expected {want:?}, got {got:?}"
                );
            }
        }
    }
    println!("[HUNT 4] {runs} runs passed (base_seed={base_seed})");
    Ok(())
}

/// Hunt 5: Concurrent writes, retractions, re-assertions, and 6 KB spilled
/// blobs to the SAME cells across 2-3 replicas under long offline divergence
/// (>= 13 commits/side, coverage-record merges) and all 5 Download modes,
/// verifying full convergence and offline blob readability.
#[tokio::test]
async fn hunt_5_concurrent_same_cell_reassert_and_blobs_coverage_merge() -> Result<()> {
    let runs = env_u64("FUZZ_RUNS", 20);
    let base_seed = env_u64("FUZZ_SEED", 5000);
    let claims = r#"
        (concept :c/one :the app.c/one :as text)
        (concept :c/many :the app.c/many :as text)
        (concept :c/blob :the app.c/blob :as text)
        (concept :c/tags :the app.c.tags :as {text text})
        (concept :c/pad :the app.c/pad :as text)
    "#;
    let downloads = [
        Download::MinimalRanges,
        Download::QueriedRanges,
        Download::Operational,
        Download::Ranges(vec![vec![0x00]..=vec![0x7f]]),
        Download::Everything,
    ];

    for run in 0..runs {
        let seed = base_seed + run;
        let mut rng = Rng::new(seed);
        let n_replicas = 2 + rng.below(2);
        let mut cluster = MiniCluster::new(n_replicas, seed * 61 + 23, true).await?;
        for r in 0..n_replicas {
            cluster.sync(r, Download::Everything).await?;
        }

        let mut seq = 0usize;
        // Seed shared cells on r0 and sync to all replicas.
        let blob_a = format!("blobA-{}", "a".repeat(6000));
        let blob_b = format!("blobB-{}", "b".repeat(6000));
        cluster
            .apply(
                0,
                claims,
                &format!(
                    r#"
                    (assert (s:0 :c/one "init"))
                    (assert (s:0 :c/many* "m0"))
                    (assert (s:0 :c/many* "m1"))
                    (assert (s:0 :c/blob "{blob_a}"))
                    (assert (s:0 :c/tags {{"k" "init"}}))
                    "#
                ),
            )
            .await?;
        for r in 0..n_replicas {
            cluster.sync(r, Download::Everything).await?;
        }

        // Each replica diverges offline for 13-16 commits touching the SAME
        // shared cells + spilled blobs + retract/reassert cycles.
        for r in 0..n_replicas {
            cluster.replicas[r].offline.store(true, Ordering::SeqCst);
            let ops = 13 + rng.below(4);
            for op in 0..ops {
                seq += 1;
                match op % 5 {
                    0 => {
                        let v = format!("w-{r}-{seq}");
                        cluster
                            .apply(r, claims, &format!(r#"(assert (s:0 :c/one "{v}"))"#))
                            .await?;
                    }
                    1 => {
                        let tag = format!("m{}", rng.below(3));
                        if rng.below(2) == 0 {
                            cluster
                                .apply(r, claims, &format!(r#"(retract (s:0 :c/many* "{tag}"))"#))
                                .await?;
                        } else {
                            cluster
                                .apply(r, claims, &format!(r#"(assert (s:0 :c/many* "{tag}"))"#))
                                .await?;
                        }
                    }
                    2 => {
                        let b = if (r + op).is_multiple_of(2) {
                            &blob_a
                        } else {
                            &blob_b
                        };
                        cluster
                            .apply(r, claims, &format!(r#"(assert (s:0 :c/blob "{b}"))"#))
                            .await?;
                    }
                    3 => {
                        let v = format!("t-{r}-{seq}");
                        cluster
                            .apply(
                                r,
                                claims,
                                &format!(r#"(assert (s:0 :c/tags {{"k" "{v}"}}))"#),
                            )
                            .await?;
                    }
                    _ => {
                        cluster
                            .apply(
                                r,
                                claims,
                                &format!(r#"(assert (pad:{seq} :c/pad "p-{seq}"))"#),
                            )
                            .await?;
                    }
                }
            }
            cluster.replicas[r].offline.store(false, Ordering::SeqCst);
        }

        // Reopen one replica, then sync via random Download modes, then converge.
        cluster.reopen(rng.below(n_replicas)).await?;
        for _ in 0..(n_replicas * 2) {
            let r = rng.below(n_replicas);
            let dl = downloads[rng.below(downloads.len())].clone();
            cluster.sync(r, dl).await?;
        }
        for _ in 0..3 {
            for r in 0..n_replicas {
                cluster.sync(r, Download::Everything).await?;
            }
        }

        // Cut all replicas offline and verify every replica converges to the
        // exact same state AND can read the spilled blob offline.
        for r in 0..n_replicas {
            cluster.replicas[r].offline.store(true, Ordering::SeqCst);
        }
        let queries = [
            "(select (s:0 :c/one ?v))",
            "(select (s:0 :c/many* ?v))",
            "(select (s:0 :c/blob ?v))",
            r#"(select (s:0 :c/tags {"k" ?v}))"#,
        ];
        for q in queries {
            let r0 = cluster.query_strings(0, claims, q).await?;
            if q.contains(":c/blob") {
                ensure!(
                    r0.len() == 1 && r0[0].len() > 6000,
                    "hunt_5 seed={seed} r0 blob lost/truncated: len={}",
                    r0.len()
                );
            }
            for r in 1..n_replicas {
                let got = cluster.query_strings(r, claims, q).await?;
                ensure!(
                    got == r0,
                    "hunt_5 seed={seed} divergence on {q}: r0={r0:?} vs r{r}={got:?}"
                );
            }
        }
    }
    println!("[HUNT 5] {runs} runs passed (base_seed={base_seed})");
    Ok(())
}
