//! Two-replica data-loss fuzzer and calibration tests for tonk's converted
//! library (`origin/wip/port-2085`, unmodified `.clj` files) on #2473.
//!
//! Run calibration + randomized fuzzer:
//!   cargo test -p dialog-notation --test tonk_library_fuzz -- --nocapture --test-threads=1
//!
//! Control seed and run count:
//!   FUZZ_SEED=1 FUZZ_RUNS=20 cargo test -p dialog-notation --test tonk_library_fuzz fuzz_ -- --nocapture --test-threads=1

#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs::create_dir_all;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context as _, Result, bail, ensure};
use dialog_capability::Subject;
use dialog_corpus::{Changes, Statement as _, Value};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_html::Html;
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::policy::{Policies, UI};
use dialog_notation::{Analyzer, Step, answer, stage};
use dialog_peer::helpers::{Seed, onboard, test_grant, test_state, test_system};
use dialog_peer::{Peer, Session};
use dialog_query::{
    AttributeDescriptor, AttributeStatement, Cardinality, ConceptDescriptor, Entity, the,
};
use dialog_remote_fs::FsAddress;
use dialog_repository::{
    ConnectedReplica, Download, Failure, Provider, RepositoryExt as _, SiteAddress, Stack,
    channel_layer, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use tempfile::TempDir;

const LISTED_ATTRS: &str = include_str!("fixtures/tonk-port-2085/listed.txt");
const CORE_CLJ: &str = include_str!("fixtures/tonk-port-2085/core.clj");
const ISSUE_CLJ: &str = include_str!("fixtures/tonk-port-2085/issue.clj");
const TASKS_CLJ: &str = include_str!("fixtures/tonk-port-2085/tasks.clj");
const NOTEBOOK_CLJ: &str = include_str!("fixtures/tonk-port-2085/notebook.clj");
const TABLE_CLJ: &str = include_str!("fixtures/tonk-port-2085/table.clj");
const TREE_INSPECTOR_CLJ: &str = include_str!("fixtures/tonk-port-2085/tree-inspector.clj");
const VERSION_CONTROL_CLJ: &str = include_str!("fixtures/tonk-port-2085/version-control.clj");
const PROSE_EDITOR_CLJ: &str = include_str!("fixtures/tonk-port-2085/prose-editor.clj");
const META_CLJ: &str = include_str!("fixtures/tonk-port-2085/meta.clj");
const CODE_EDITOR_CLJ: &str = include_str!("fixtures/tonk-port-2085/code-editor.clj");
const PROFILE_CLJ: &str = include_str!("fixtures/tonk-port-2085/profile.clj");

fn tonk_policies() -> Result<Policies> {
    let mut html = Html::default();
    for line in LISTED_ATTRS.lines() {
        let mut words = line.split_whitespace();
        if let Some(element) = words.next() {
            html = html.listing(element, words)?;
        }
    }
    Ok(Policies::new().with(UI, html))
}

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

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }

    fn shuffle<T>(&mut self, slice: &mut [T]) {
        for i in (1..slice.len()).rev() {
            let j = self.below(i + 1);
            slice.swap(i, j);
        }
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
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
    env: Peer<NativeSpace, Session>,
    stack: Stack,
    analyzer: Analyzer,
    _origin: ConnectedReplica,
}

struct TonkCluster {
    _root: TempDir,
    _remote_dir: TempDir,
    source_did: Did,
    replicas: Vec<ReplicaNode>,
}

impl TonkCluster {
    async fn open_with_docs(seed_val: u64, docs: &[(&str, &str)]) -> Result<Self> {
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
        for idx in 0..2 {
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
        let mut shared_analyzer = Analyzer::new()?.with_policies(tonk_policies()?);

        for (idx, (((session, profile), grant), (own_seed, home))) in opened
            .into_iter()
            .zip(grants)
            .zip(peer_seeds.into_iter().zip(homes))
            .enumerate()
        {
            profile.access().save(grant).perform(&session).await?;
            contact(&remote_did)
                .add_address(remote_address.clone())
                .name("origin")
                .perform(&session)
                .await?;
            let origin = contact("origin")
                .connect()
                .repository(source_did.clone())
                .open()
                .perform(&session)
                .await?;
            let space_name = format!("space-{seed_val}-{run_id}-{idx}");
            let repository = profile
                .space(space_name.clone())
                .open()
                .perform(&session)
                .await?;
            let branch = repository.branch("main").open().perform(&session).await?;
            let tracked = origin.branch("main").open().perform(&session).await?;
            branch.set_upstream(tracked).perform(&session).await?;

            if idx == 0 {
                let stack = branch.stack().perform(&session).await?;
                for (name, src) in docs {
                    let checked = check(&shared_analyzer, src);
                    if let Some(refused) = checked.refusals().next() {
                        bail!("library doc `{name}` refused: {refused:?}");
                    }
                    let (tx, _) = stage(stack.transaction(), &shared_analyzer, &checked, &session)
                        .await
                        .with_context(|| format!("stage library doc `{name}`"))?;
                    tx.commit()
                        .publish()
                        .perform(&session)
                        .await
                        .with_context(|| format!("commit library doc `{name}`"))?;
                    shared_analyzer.applied(&checked);
                    branch.refresh(&session).await?;
                }
                branch.push().perform(&session).await?;
            } else {
                branch
                    .pull(Download::MinimalRanges)
                    .perform(&session)
                    .await?
                    .context("replica 1 initial pull of library")?;
            }
            branch.refresh(&session).await?;
            let stack = branch.stack().perform(&session).await?;
            replicas.push(ReplicaNode {
                seed_val: own_seed,
                home,
                space_name,
                env: session,
                stack,
                analyzer: shared_analyzer.clone(),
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

    async fn open_workspace(seed_val: u64) -> Result<Self> {
        let base_doc = format!("{CORE_CLJ}\n{ISSUE_CLJ}\n{TASKS_CLJ}");
        Self::open_with_docs(
            seed_val,
            &[
                ("core+issue+tasks", &base_doc),
                ("notebook.clj", NOTEBOOK_CLJ),
                ("table.clj", TABLE_CLJ),
                ("tree-inspector.clj", TREE_INSPECTOR_CLJ),
                ("version-control.clj", VERSION_CONTROL_CLJ),
                ("prose-editor.clj", PROSE_EDITOR_CLJ),
                ("meta.clj", META_CLJ),
                ("code-editor.clj", CODE_EDITOR_CLJ),
            ],
        )
        .await
    }

    async fn open_profile(seed_val: u64) -> Result<Self> {
        Self::open_with_docs(seed_val, &[("profile.clj", PROFILE_CLJ)]).await
    }

    async fn apply(&mut self, idx: usize, doc: &str) -> Result<()> {
        let r = &mut self.replicas[idx];
        let checked = check(&r.analyzer, doc);
        if let Some(refused) = checked.refusals().next() {
            bail!("doc refused on r{idx}:\n{doc}\n{refused:?}");
        }
        let (tx, _) = stage(r.stack.transaction(), &r.analyzer, &checked, &r.env)
            .await
            .with_context(|| format!("stage failed on r{idx}:\n{doc}"))?;
        tx.commit()
            .publish()
            .perform(&r.env)
            .await
            .with_context(|| format!("commit failed on r{idx}:\n{doc}"))?;
        r.analyzer.applied(&checked);
        r.stack.primary().refresh(&r.env).await?;
        Ok(())
    }

    async fn query(&self, idx: usize, select_doc: &str) -> Result<Vec<String>> {
        let r = &self.replicas[idx];
        let checked = check(&r.analyzer, select_doc);
        if let Some(refused) = checked.refusals().next() {
            bail!("query refused on r{idx}:\n{select_doc}\n{refused:?}");
        }
        let answers = answer(&r.stack, &checked, &r.env).await;
        let form = answers
            .forms
            .first()
            .context("expected one query form in answer")?;
        let rows = match &form.answered {
            Ok(rows) => rows,
            Err(err) => bail!("query failed on r{idx} for `{select_doc}`: {err:?}"),
        };
        let mut out: Vec<String> = rows.iter().map(ToString::to_string).collect();
        out.sort();
        Ok(out)
    }

    async fn apply_channel_raw(
        &self,
        idx: usize,
        statements: Vec<AttributeStatement>,
    ) -> Result<()> {
        let r = &self.replicas[idx];
        let mut tx = r.stack.transaction();
        for stmt in statements {
            tx = tx.dispatch(stmt);
        }
        tx.commit().publish().perform(&r.env).await?;
        r.stack.primary().refresh(&r.env).await?;
        Ok(())
    }

    /// Push primary to upstream. Returns `Ok(true)` if pushed, `Ok(false)` if
    /// rejected as non-fast-forward (which is normal before pulling remote).
    async fn try_push(&self, idx: usize) -> Result<bool> {
        let r = &self.replicas[idx];
        match r.stack.primary().push().perform(&r.env).await {
            Ok(_) => Ok(true),
            Err(err) if err.to_string().contains("Non-fast-forward") => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    async fn pull(&self, idx: usize, download: Download) -> Result<()> {
        let r = &self.replicas[idx];
        r.stack.primary().pull(download).perform(&r.env).await?;
        r.stack.primary().refresh(&r.env).await?;
        Ok(())
    }

    async fn sync(&self, idx: usize, download: Download) -> Result<()> {
        let r = &self.replicas[idx];
        r.stack.sync(download).perform(&r.env).await?;
        r.stack.primary().refresh(&r.env).await?;
        Ok(())
    }

    async fn converge(&self, download: Download) -> Result<()> {
        self.sync(0, download.clone()).await?;
        self.sync(1, download.clone()).await?;
        self.sync(0, download).await?;
        Ok(())
    }

    async fn reopen(&mut self, idx: usize) -> Result<()> {
        let old = &self.replicas[idx];
        let seed_val = old.seed_val;
        let seed = Seed::new(seed_val);
        let home = old.home.clone();
        let space_name = old.space_name.clone();
        let analyzer = old.analyzer.clone();
        let (session, profile) = open_fs_peer(&seed, &home).await?;
        let origin = contact("origin")
            .connect()
            .repository(self.source_did.clone())
            .open()
            .perform(&session)
            .await?;
        let repository = profile
            .space(space_name.clone())
            .open()
            .perform(&session)
            .await?;
        let branch = repository.branch("main").open().perform(&session).await?;
        let stack = branch.stack().perform(&session).await?;
        self.replicas[idx] = ReplicaNode {
            seed_val,
            home,
            space_name,
            env: session,
            stack,
            analyzer,
            _origin: origin,
        };
        Ok(())
    }
}

/// Extract `(entity, value)` pairs from rows formatted like `(?e :attr val)`
/// or `(ent:1 :attr "foo")` produced by `dialog_notation::answer`.
fn parse_binary_rows(rows: &[String]) -> BTreeMap<String, Vec<String>> {
    let mut map: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in rows {
        let trimmed = row.trim();
        let inner = trimmed
            .strip_prefix('(')
            .and_then(|s| s.strip_suffix(')'))
            .unwrap_or(trimmed);
        // Format: `<entity> :<attr> <value...>`
        let mut parts = inner.splitn(3, ' ');
        if let (Some(entity), Some(_attr), Some(val)) = (parts.next(), parts.next(), parts.next()) {
            map.entry(entity.to_string())
                .or_default()
                .push(val.to_string());
        }
    }
    map
}

// Calibration tests: verify library loads as-is and test #1382 with tonk's
// own unmodified rules and commands.

#[tokio::test]
async fn calibration_load_tonk_library() -> Result<()> {
    let mut ws = TonkCluster::open_workspace(1).await?;
    ws.apply(
        0,
        r#"(assert (cmd:1 :tonk/rename-repository! {:subject repo:0 :name "My Tonk"}))"#,
    )
    .await?;
    let rows0 = ws.query(0, "(select (?e :repo/name ?v))").await?;
    ensure!(
        rows0
            .iter()
            .any(|r| r.contains("repo:0") && r.contains("\"My Tonk\"")),
        "expected repo:0 name on r0, got {rows0:?}"
    );
    ws.converge(Download::MinimalRanges).await?;
    let rows1 = ws.query(1, "(select (?e :repo/name ?v))").await?;
    ensure!(
        rows0 == rows1,
        "replicas disagree after converge: r0={rows0:?} r1={rows1:?}"
    );

    let mut prof = TonkCluster::open_profile(2).await?;
    prof.apply(
        0,
        r#"(assert (state:0 :state/reported "online" :in :channel))"#,
    )
    .await?;
    let st0 = prof
        .query(0, "(select (?e :state/status ?v :in :session))")
        .await?;
    ensure!(
        st0.iter()
            .any(|r| r.contains("state:0") && r.contains("\"online\"")),
        "expected session state on r0, got {st0:?}"
    );
    prof.converge(Download::MinimalRanges).await?;
    let st1 = prof
        .query(1, "(select (?e :state/status ?v :in _))")
        .await?;
    ensure!(st1.is_empty(), "r0 session state leaked to r1: {st1:?}");
    Ok(())
}

/// Minimal reproducer for #1382 using tonk's unmodified `tree-inspector.clj`
/// rule `(rule (deduce (?root :tree-inspector/root true)) (?root :tree-inspector/started _ :in :session))`
/// and `:tree-inspector/explore!` command.
///
/// Lost: `(node:1 :tree-inspector/root false)` saved into `:session` at step 3
/// is silently dropped (`Ephemeral::apply` sees `false` already stored in
/// `:session` and skips writing), so `(select (node:1 :tree-inspector/root ?v))`
/// and `(select (node:1 :tree-inspector/root ?v :in _))` continue to answer
/// `true` (derived from step 2's `:tree-inspector/explore!`).
#[tokio::test]
async fn repro_1382_tonk_tree_inspector_root_session_write_lost() -> Result<()> {
    let mut ws = TonkCluster::open_workspace(13821).await?;

    // Step 1: save `false` into `:session`.
    ws.apply(
        0,
        "(assert (node:1 :tree-inspector/root false :in :session))",
    )
    .await?;
    let s1_any = ws
        .query(0, "(select (node:1 :tree-inspector/root ?v :in _))")
        .await?;

    // Step 2: run tonk's `:tree-inspector/explore!` command, which writes
    // `(node:1 :tree-inspector/started 1.0 :in :session)` and causes tonk's
    // deductive rule to conclude `(node:1 :tree-inspector/root true)`.
    ws.apply(
        0,
        "(assert (cmd:explore1 :tree-inspector/explore! {:root node:1 :time 1.0}))",
    )
    .await?;
    let s2_any = ws
        .query(0, "(select (node:1 :tree-inspector/root ?v :in _))")
        .await?;

    // Step 3: save `false` into `:session` again.
    ws.apply(
        0,
        "(assert (node:1 :tree-inspector/root false :in :session))",
    )
    .await?;
    let s3_sess = ws
        .query(0, "(select (node:1 :tree-inspector/root ?v :in :session))")
        .await?;
    let s3_any = ws
        .query(0, "(select (node:1 :tree-inspector/root ?v :in _))")
        .await?;
    let s3_default = ws
        .query(0, "(select (node:1 :tree-inspector/root ?v))")
        .await?;

    println!(
        "[repro_1382 tree-inspector/root]\n  step1 :in _ = {s1_any:?}\n  step2 :in _ = {s2_any:?}\n  step3 :in :session = {s3_sess:?}, :in _ = {s3_any:?}, default = {s3_default:?}"
    );

    ensure!(
        s3_any.iter().any(|r| r.contains("false")),
        "LOST after step 3: `(node:1 :tree-inspector/root false :in :session)` was dropped; :in _ still answers {s3_any:?} (default={s3_default:?})"
    );
    Ok(())
}

/// Minimal reproducer for #1382 using tonk's unmodified `notebook.clj` rule
/// deriving `:retitle/subject` from `:session` (`:intent/*`, `:expression/*`,
/// `:site/*`).
///
/// Lost: `(int:1 :retitle/subject nb:1)` saved into `:session` at step 3 is
/// silently dropped; `(select (int:1 :retitle/subject ?v :in _))` continues to
/// answer `nb:2` (derived from step 2's `:session` facts).
#[tokio::test]
async fn repro_1382_tonk_notebook_retitle_subject_session_write_lost() -> Result<()> {
    let mut ws = TonkCluster::open_workspace(13822).await?;

    // Step 1: save `nb:1` into `:session`.
    ws.apply(0, "(assert (int:1 :retitle/subject nb:1 :in :session))")
        .await?;
    let s1_any = ws
        .query(0, "(select (int:1 :retitle/subject ?v :in _))")
        .await?;

    // Step 2: write `:session` intent/expression/site so notebook.clj derives `nb:2`.
    ws.apply(
        0,
        r#"(assert (int:1 :intent/command :xyz.tonk.notebook/retitle :in :session))
           (assert (int:1 :intent/expression expr:1 :in :session))
           (assert (expr:1 :expression/site site:1 :in :session))
           (assert (site:1 :site/concept :xyz.tonk.notebook/route :in :session))
           (assert (site:1 :site/entity nb:2 :in :session))"#,
    )
    .await?;
    let s2_any = ws
        .query(0, "(select (int:1 :retitle/subject ?v :in _))")
        .await?;

    // Step 3: save `nb:1` into `:session` again.
    ws.apply(0, "(assert (int:1 :retitle/subject nb:1 :in :session))")
        .await?;
    let s3_sess = ws
        .query(0, "(select (int:1 :retitle/subject ?v :in :session))")
        .await?;
    let s3_any = ws
        .query(0, "(select (int:1 :retitle/subject ?v :in _))")
        .await?;

    println!(
        "[repro_1382 notebook/retitle-subject]\n  step1 :in _ = {s1_any:?}\n  step2 :in _ = {s2_any:?}\n  step3 :in :session = {s3_sess:?}, :in _ = {s3_any:?}"
    );

    ensure!(
        s3_any.iter().any(|r| r.contains("nb:1")),
        "LOST after step 3: `(int:1 :retitle/subject nb:1 :in :session)` was dropped; :in _ still answers {s3_any:?}"
    );
    Ok(())
}

/// Simple LWW model for a single-valued primary cell across two replicas with
/// causal Lamport-like tracking: each replica tracks its own local value and
/// the set of causal commits it has seen, so after sync we know the exact set
/// of valid LWW winners (or the single exact winner if writes are causally ordered).
#[derive(Clone, Debug, Default)]
struct CellModel {
    /// Replica-local committed value (None = absent/retracted) and its causal
    /// version token `(replica, seq)`.
    local: [Option<(Option<String>, u64)>; 2],
    /// History of writes `(token, value, causal_deps)` so we know which tokens
    /// are maximal (concurrent frontier) on each replica.
    writes: Vec<(u64, Option<String>, BTreeSet<u64>)>,
    /// Which write tokens each replica has observed.
    seen: [BTreeSet<u64>; 2],
    /// Which write tokens have been pushed to remote.
    remote_seen: BTreeSet<u64>,
}

impl CellModel {
    fn record_write(&mut self, replica: usize, token: u64, val: Option<String>) {
        let deps = self.seen[replica].clone();
        self.writes.push((token, val.clone(), deps));
        self.seen[replica].insert(token);
        self.local[replica] = Some((val, token));
    }

    fn push(&mut self, replica: usize) {
        for &tok in &self.seen[replica] {
            self.remote_seen.insert(tok);
        }
    }

    fn pull(&mut self, replica: usize) {
        for &tok in &self.remote_seen {
            self.seen[replica].insert(tok);
        }
    }

    /// The maximal (un-superseded) write values visible on `replica`.
    fn valid_winners(&self, replica: usize) -> Option<BTreeSet<Option<String>>> {
        let visible = &self.seen[replica];
        if visible.is_empty() {
            return None;
        }
        // A token `t` is superseded if there exists another visible token `u`
        // whose causal deps contain `t`.
        let mut superseded = BTreeSet::new();
        for (tok, _, deps) in &self.writes {
            if visible.contains(tok) {
                for &d in deps {
                    if visible.contains(&d) {
                        superseded.insert(d);
                    }
                }
            }
        }
        let mut winners = BTreeSet::new();
        for (tok, val, _) in &self.writes {
            if visible.contains(tok) && !superseded.contains(tok) {
                winners.insert(val.clone());
            }
        }
        Some(winners)
    }
}

/// Per-replica local `:session` model (cleared on reopen, never synced).
#[derive(Clone, Debug, Default)]
struct SessionModel {
    /// Single-valued `:session` facts: `(attr, entity) -> expected formatted value`.
    scalars: BTreeMap<(&'static str, String), String>,
    /// Multi-valued `:session` facts: `(attr, entity) -> set of expected formatted values`.
    sets: BTreeMap<(&'static str, String), BTreeSet<String>>,
}

#[derive(Clone, Copy, Debug)]
enum Op {
    RenameRepo,
    SeedName,
    SeedRoute,
    CommandInvokedChannel,
    CommandStatusChannel,
    StateReportedChannel,
    SessionDirectWrite,
    AgentHandoffSession,
    IssueSave,
    NotebookRetitle,
    BlockInsert,
    BlockEdit,
    BlockPlace,
    BlockMove,
    BlockRemove,
    TableCreateSheet,
    TableRenameSheet,
    TableCreateCell,
    TableEditCell,
    TableClearCell,
    TableCreateColumn,
    TableResizeColumn,
    TableCreateRow,
    TableResizeRow,
    TreeExplore,
    TreeOpen,
    TreeClose,
    TreeProbedFetchedChannel,
    VcCommentOn,
    VcUncomment,
    ProseEdit,
    Push,
    PullMin,
    PullFull,
    SyncMin,
    Reopen,
}

const ALL_COMMAND_OPS: &[Op] = &[
    Op::RenameRepo,
    Op::SeedName,
    Op::SeedRoute,
    Op::CommandInvokedChannel,
    Op::CommandStatusChannel,
    Op::StateReportedChannel,
    Op::SessionDirectWrite,
    Op::AgentHandoffSession,
    Op::IssueSave,
    Op::NotebookRetitle,
    Op::BlockInsert,
    Op::BlockEdit,
    Op::BlockPlace,
    Op::BlockMove,
    Op::BlockRemove,
    Op::TableCreateSheet,
    Op::TableRenameSheet,
    Op::TableCreateCell,
    Op::TableEditCell,
    Op::TableClearCell,
    Op::TableCreateColumn,
    Op::TableResizeColumn,
    Op::TableCreateRow,
    Op::TableResizeRow,
    Op::TreeExplore,
    Op::TreeOpen,
    Op::TreeClose,
    Op::TreeProbedFetchedChannel,
    Op::VcCommentOn,
    Op::VcUncomment,
    Op::ProseEdit,
];

const SYNC_AND_LIFECYCLE_OPS: &[Op] =
    &[Op::Push, Op::PullMin, Op::PullFull, Op::SyncMin, Op::Reopen];

struct WorkspaceFuzzState {
    next_token: u64,
    next_cmd: u64,
    /// Primary single-valued cells tracked by `(attr, entity)`.
    primary_cells: BTreeMap<(&'static str, String), CellModel>,
    /// Per-replica `:session` model.
    sessions: [SessionModel; 2],
    /// Track which notebook blocks currently have a position on each replica
    /// (for realistic `block/insert!` prev/next, `block/move!`, `block/remove!`).
    seeded_blocks: BTreeSet<String>,
    /// Track seeded sheets, cells, columns, rows, comments.
    seeded_sheets: Vec<String>,
    seeded_cells: Vec<String>,
    seeded_cols: Vec<String>,
    seeded_rows: Vec<String>,
    seeded_comments: Vec<(String, String)>, // (comment_entity, author_entity)
    seeded_explorations: Vec<String>,
    seeded_invocations: [Vec<String>; 2],
    trace: Vec<String>,
}

impl WorkspaceFuzzState {
    fn new() -> Self {
        Self {
            next_token: 1,
            next_cmd: 1,
            primary_cells: BTreeMap::new(),
            sessions: [SessionModel::default(), SessionModel::default()],
            seeded_blocks: BTreeSet::new(),
            seeded_sheets: Vec::new(),
            seeded_cells: Vec::new(),
            seeded_cols: Vec::new(),
            seeded_rows: Vec::new(),
            seeded_comments: Vec::new(),
            seeded_explorations: Vec::new(),
            seeded_invocations: [Vec::new(), Vec::new()],
            trace: Vec::new(),
        }
    }

    fn alloc_token(&mut self) -> u64 {
        let t = self.next_token;
        self.next_token += 1;
        t
    }

    fn alloc_cmd(&mut self) -> String {
        let c = self.next_cmd;
        self.next_cmd += 1;
        format!("cmd:op{c}")
    }

    fn set_primary(
        &mut self,
        replica: usize,
        attr: &'static str,
        entity: &str,
        val: Option<String>,
    ) {
        let tok = self.alloc_token();
        self.primary_cells
            .entry((attr, entity.to_string()))
            .or_default()
            .record_write(replica, tok, val);
    }

    fn push_all(&mut self, replica: usize) {
        for cell in self.primary_cells.values_mut() {
            cell.push(replica);
        }
    }

    fn pull_all(&mut self, replica: usize) {
        for cell in self.primary_cells.values_mut() {
            cell.pull(replica);
        }
    }
}

fn format_text(s: &str) -> String {
    format!("\"{s}\"")
}

/// Format float as dialog-notation formats it when printing query rows.
fn format_float_row(n: u64) -> String {
    format!("{n}.0")
}

async fn check_invariants(
    cluster: &TonkCluster,
    state: &WorkspaceFuzzState,
    step_label: &str,
    converged: bool,
) -> Result<()> {
    // 1. Check all tracked primary single-valued cells on both replicas.
    let mut attrs_to_check: BTreeSet<&'static str> = BTreeSet::new();
    for &(attr, _) in state.primary_cells.keys() {
        attrs_to_check.insert(attr);
    }

    let mut primary_snapshots: [BTreeMap<&'static str, Vec<String>>; 2] =
        [BTreeMap::new(), BTreeMap::new()];

    for &attr in &attrs_to_check {
        let q = format!("(select (?e {attr} ?v))");
        for (r, snapshot) in primary_snapshots.iter_mut().enumerate() {
            let rows = cluster.query(r, &q).await?;
            let parsed = parse_binary_rows(&rows);
            for ((a, ent), cell) in &state.primary_cells {
                if *a != attr {
                    continue;
                }
                if let Some(winners) = cell.valid_winners(r) {
                    let actual: Option<String> = parsed.get(ent).and_then(|vs| vs.first()).cloned();
                    // Check exact match when unambiguous, or membership in concurrent frontier.
                    // Note: float formatting can vary slightly ("1.0" vs "1"), handle gracefully.
                    let ok = winners.iter().any(|w| match (w, &actual) {
                        (None, None) => true,
                        (Some(expected), Some(got)) => {
                            expected == got
                                || expected.trim_end_matches(".0") == got.trim_end_matches(".0")
                        }
                        _ => false,
                    });
                    ensure!(
                        ok,
                        "PRIMARY DATA LOSS after `{step_label}` on r{r}: ({ent} {attr}) actual={actual:?} expected_one_of={winners:?}\nall rows={rows:?}\ntrace:\n{}",
                        state.trace.join("\n")
                    );
                }
            }
            snapshot.insert(attr, rows);
        }
    }

    // 2. Check all per-replica `:session` invariants (MUST read back in `:session`!).
    let session_scalar_attrs: &[&str] = &[
        ":site/repo",
        ":site/branch",
        ":site/path",
        ":agent-handoff/status",
        ":agent-handoff/link",
        ":agent-handoff/account",
        ":state/status",
        ":invocation/invoked",
        ":invocation/of",
        ":invocation/answered",
        ":invocation/failed",
        ":invocation/state",
        ":invocation/unhandled",
        ":tree-inspector/started",
        ":tree-inspector/held",
    ];
    for &attr in session_scalar_attrs {
        let q_sess = format!("(select (?e {attr} ?v :in :session))");
        let q_any = format!("(select (?e {attr} ?v :in _))");
        for r in 0..2 {
            let rows_sess = cluster.query(r, &q_sess).await?;
            let rows_any = cluster.query(r, &q_any).await?;
            let parsed_sess = parse_binary_rows(&rows_sess);
            let parsed_any = parse_binary_rows(&rows_any);

            // Every expected session scalar for replica `r` MUST read back in `:session`!
            for ((a, ent), expected) in &state.sessions[r].scalars {
                if *a != attr {
                    continue;
                }
                let got_sess = parsed_sess.get(ent).and_then(|v| v.first());
                let matched = got_sess.is_some_and(|g| {
                    g == expected || g.trim_end_matches(".0") == expected.trim_end_matches(".0")
                });
                ensure!(
                    matched,
                    "SESSION DATA LOSS after `{step_label}` on r{r}: ({ent} {attr} :in :session) expected={expected} actual={got_sess:?}\nsess_rows={rows_sess:?}\ntrace:\n{}",
                    state.trace.join("\n")
                );
            }

            // Isolation check: NO entity exclusively tagged for the OTHER replica may appear!
            let other = 1 - r;
            let other_tag = format!(":r{other}_");
            for (ent, vals) in &parsed_any {
                ensure!(
                    !ent.contains(&other_tag)
                        && !vals.iter().any(|v| v.contains(&format!("r{other}-sess-"))),
                    "SESSION LEAK after `{step_label}`: r{other} data appeared on r{r} for {attr}: ent={ent} vals={vals:?}\ntrace:\n{}",
                    state.trace.join("\n")
                );
            }
        }
    }

    // Check multi-valued `:session` attr `:tree-inspector/open-node*`.
    {
        let q_sess = "(select (?e :tree-inspector/open-node* ?v :in :session))";
        let q_any = "(select (?e :tree-inspector/open-node* ?v :in _))";
        for r in 0..2 {
            let rows_sess = cluster.query(r, q_sess).await?;
            let rows_any = cluster.query(r, q_any).await?;
            let parsed_sess = parse_binary_rows(&rows_sess);
            for ((a, ent), expected_set) in &state.sessions[r].sets {
                if *a != ":tree-inspector/open-node*" {
                    continue;
                }
                let got_set: BTreeSet<String> = parsed_sess
                    .get(ent)
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .collect();
                ensure!(
                    &got_set == expected_set,
                    "SESSION SET DATA LOSS after `{step_label}` on r{r}: ({ent} :tree-inspector/open-node* :in :session) expected={expected_set:?} actual={got_set:?}\ntrace:\n{}",
                    state.trace.join("\n")
                );
            }
            let other = 1 - r;
            let other_tag = format!(":r{other}_");
            for row in &rows_any {
                ensure!(
                    !row.contains(&other_tag),
                    "SESSION LEAK after `{step_label}`: r{other} open-node appeared on r{r}: {row}\ntrace:\n{}",
                    state.trace.join("\n")
                );
            }
        }
    }

    // Check `:channel` isolation: nothing from r0's channel may ever appear on r1 or vice versa.
    for attr in [":state/reported", ":command/invoked-at", ":command/concept"] {
        let q = format!("(select (?e {attr} ?v :in _))");
        for r in 0..2 {
            let rows = cluster.query(r, &q).await?;
            let other = 1 - r;
            let other_tag = format!(":r{other}_");
            for row in &rows {
                ensure!(
                    !row.contains(&other_tag),
                    "CHANNEL LEAK after `{step_label}`: r{other} {attr} appeared on r{r}: {row}\ntrace:\n{}",
                    state.trace.join("\n")
                );
            }
        }
    }

    // 3. When converged, both replicas MUST agree on EVERY primary relation & deduced concept!
    if converged {
        let convergence_queries = [
            "(select (?e :repo/name ?v))",
            "(select (?e :tonk/repository ?v))",
            "(select (?e :name/referent ?v))",
            "(select (?e :tonk/route ?v))",
            "(select (?e :issue/item ?v))",
            "(select (?e :notebook/title ?v))",
            "(select (?e :notebook/block ?v))",
            "(select (?e :notebook/at* {?k ?v}))",
            "(select (?e :block/at* ?v))",
            "(select (?e :table/sheet ?v))",
            "(select (?e :table/cell ?v))",
            "(select (?e :table/column ?v))",
            "(select (?e :table/row ?v))",
            "(select (?e :version-control/comment ?v))",
            "(select (?e :prose/content ?v))",
        ];
        for q in convergence_queries {
            let r0 = cluster.query(0, q).await?;
            let r1 = cluster.query(1, q).await?;
            ensure!(
                r0 == r1,
                "CONVERGENCE DISAGREEMENT after `{step_label}` for `{q}`:\n  r0={r0:?}\n  r1={r1:?}\ntrace:\n{}",
                state.trace.join("\n")
            );
        }
    }

    Ok(())
}

async fn run_one_workspace_seed(seed: u64) -> Result<()> {
    let mut rng = Rng::new(seed);
    let mut cluster = TonkCluster::open_workspace(seed).await?;
    let mut state = WorkspaceFuzzState::new();

    // Read each replica's real Dialog-DB `:session/profile` DID (populated automatically).
    let mut replica_profiles = [String::new(), String::new()];
    for (r, slot) in replica_profiles.iter_mut().enumerate() {
        let rows = cluster
            .query(r, "(select (?e :session/profile ?p :in :session))")
            .await?;
        let parsed = parse_binary_rows(&rows);
        if let Some(p) = parsed.values().flat_map(|v| v.iter()).next() {
            *slot = p.clone();
        }
    }
    // Open standing (Live) queries on replica 1 (which isn't reopened in step 0;
    // recreated on reopen!) to verify live queries never drop rows vs fresh select.
    let make_live =
        |cluster: &TonkCluster, idx: usize, q: &str| -> Result<dialog_notation::live::Standing> {
            let query = check(&cluster.replicas[idx].analyzer, q)
                .steps()
                .iter()
                .find_map(|step| match step {
                    Step::Query(q) => Some((**q).clone()),
                    _ => None,
                })
                .with_context(|| format!("standing query for {q}"))?;
            Ok(Live::over(cluster.replicas[idx].stack.clone()).standing(query)?)
        };
    let live_primary_q = "(select (?e :notebook/title ?v))";
    let live_session_q = "(select (?e :state/status ?v :in :session))";
    let mut live_primary = [
        make_live(&cluster, 0, live_primary_q)?,
        make_live(&cluster, 1, live_primary_q)?,
    ];
    let mut live_session = [
        make_live(&cluster, 0, live_session_q)?,
        make_live(&cluster, 1, live_session_q)?,
    ];
    let mut held_primary: [Vec<String>; 2] = [Vec::new(), Vec::new()];
    let mut held_session: [Vec<String>; 2] = [Vec::new(), Vec::new()];

    // Build an operation schedule that runs EVERY command op at least once,
    // plus extra random command ops and sync/reopen ops, in random order.
    let mut schedule: Vec<Op> = Vec::new();
    schedule.extend_from_slice(ALL_COMMAND_OPS);
    for _ in 0..25 {
        schedule.push(*rng.pick(ALL_COMMAND_OPS));
    }
    for _ in 0..14 {
        schedule.push(*rng.pick(SYNC_AND_LIFECYCLE_OPS));
    }
    rng.shuffle(&mut schedule);

    let names = ["Alpha", "Beta", "Gamma", "Delta"];
    let statuses = ["idle", "syncing", "ready", "idle"];
    let pos_keys = ["N1", "N3", "N5", "N7", "N9"];

    for (step_idx, op) in schedule.into_iter().enumerate() {
        let r = rng.below(2);
        let label = format!("seed={seed} step={step_idx} r{r} {op:?}");

        match op {
            Op::RenameRepo => {
                let cmd = state.alloc_cmd();
                let name = *rng.pick(&names);
                let doc = format!(
                    r#"(assert ({cmd} :tonk/rename-repository! {{:subject repo:0 :name "{name}"}}))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":repo/name", "repo:0", Some(format_text(name)));
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::SeedName => {
                // Only seeds when referent absent (`unless`), so use a fresh name entity once
                // and also test a second seed on an existing one (must NOT overwrite!).
                let target = format!("ent:target{}", rng.below(3));
                let ent = format!("name:n{}", rng.below(3));
                let cmd = state.alloc_cmd();
                let doc = format!("(assert ({ent} :seed/name! {{:entity {target}}}))");
                let already_present = state
                    .primary_cells
                    .get(&(":name/referent", ent.clone()))
                    .and_then(|c| c.valid_winners(r))
                    .is_some_and(|w| w.iter().any(|v| v.is_some()));
                let _ = cmd;
                cluster.apply(r, &doc).await?;
                if !already_present {
                    state.set_primary(r, ":name/referent", &ent, Some(target));
                }
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::SeedRoute => {
                let idx = rng.below(3);
                let ent = format!("route:r{idx}");
                let path = format!("/p{idx}");
                let concept = format!("concept:c{idx}");
                let already = state
                    .primary_cells
                    .get(&(":route/path", ent.clone()))
                    .and_then(|c| c.valid_winners(r))
                    .is_some_and(|w| w.iter().any(|v| v.is_some()));
                let doc = format!(
                    r#"(assert ({ent} :seed/route! {{:path "{path}" :concept {concept}}}))"#
                );
                cluster.apply(r, &doc).await?;
                if !already {
                    state.set_primary(r, ":route/path", &ent, Some(format_text(&path)));
                    state.set_primary(r, ":route/concept", &ent, Some(concept));
                }
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::CommandInvokedChannel => {
                // Reuse same invocation entity across steps sometimes to test A->B->A in :session!
                let inv_ent = format!("inv:r{r}_{}", rng.below(2));
                let at = (rng.below(3) + 1) as u64;
                let concept = format!("concept:cmd{}", rng.below(3));
                let doc = format!(
                    "(assert ({inv_ent} :command/invoked-at {at}.0 :in :channel))
                     (assert ({inv_ent} :command/concept {concept} :in :channel))"
                );
                cluster.apply(r, &doc).await?;
                state.sessions[r].scalars.insert(
                    (":invocation/invoked", inv_ent.clone()),
                    format_float_row(at),
                );
                state.sessions[r]
                    .scalars
                    .insert((":invocation/of", inv_ent.clone()), concept);
                state.seeded_invocations[r].push(inv_ent);
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::CommandStatusChannel => {
                let inv_ent = format!("inv:r{r}_0");
                // Ensure the invocation exists in `:session` first so the channel->session rule fires.
                if !state.sessions[r]
                    .scalars
                    .contains_key(&(":invocation/invoked", inv_ent.clone()))
                {
                    let doc = format!(
                        "(assert ({inv_ent} :command/invoked-at 1.0 :in :channel))
                         (assert ({inv_ent} :command/concept concept:cmd0 :in :channel))"
                    );
                    cluster.apply(r, &doc).await?;
                    state.sessions[r]
                        .scalars
                        .insert((":invocation/invoked", inv_ent.clone()), "1.0".to_string());
                    state.sessions[r].scalars.insert(
                        (":invocation/of", inv_ent.clone()),
                        "concept:cmd0".to_string(),
                    );
                }
                let prog_state = format!("state:r{r}_p{}", rng.below(2));
                let unhandled = rng.below(2) == 0;
                let answered = format!("ans:r{r}_{}", rng.below(2));
                let failed = format!("r{r}-sess-err-{}", rng.below(2));
                let stmt_progress = AttributeStatement {
                    the: dialog_query::attribute::Relation::from(
                        dialog_corpus::Relation::try_from("dialog.command/progress".to_string())?,
                    ),
                    of: inv_ent.parse::<Entity>()?,
                    is: Value::Entity(prog_state.parse::<Entity>()?),
                    cardinality: Some(Cardinality::One),
                };
                let stmt_unhandled = AttributeStatement {
                    the: dialog_query::attribute::Relation::from(
                        dialog_corpus::Relation::try_from("dialog.command/unhandled".to_string())?,
                    ),
                    of: inv_ent.parse::<Entity>()?,
                    is: Value::Boolean(unhandled),
                    cardinality: Some(Cardinality::One),
                };
                let stmt_answered = AttributeStatement {
                    the: dialog_query::attribute::Relation::from(
                        dialog_corpus::Relation::try_from("dialog.command/answered".to_string())?,
                    ),
                    of: inv_ent.parse::<Entity>()?,
                    is: Value::Entity(answered.parse::<Entity>()?),
                    cardinality: Some(Cardinality::Many),
                };
                let stmt_failed = AttributeStatement {
                    the: dialog_query::attribute::Relation::from(
                        dialog_corpus::Relation::try_from("dialog.command/failed".to_string())?,
                    ),
                    of: inv_ent.parse::<Entity>()?,
                    is: Value::String(failed.clone()),
                    cardinality: Some(Cardinality::Many),
                };
                cluster
                    .apply_channel_raw(
                        r,
                        vec![stmt_progress, stmt_unhandled, stmt_answered, stmt_failed],
                    )
                    .await?;
                state.sessions[r]
                    .scalars
                    .insert((":invocation/state", inv_ent.clone()), prog_state);
                state.sessions[r].scalars.insert(
                    (":invocation/unhandled", inv_ent.clone()),
                    unhandled.to_string(),
                );
                state.sessions[r]
                    .scalars
                    .insert((":invocation/answered", inv_ent.clone()), answered);
                state.sessions[r]
                    .scalars
                    .insert((":invocation/failed", inv_ent), format_text(&failed));
                state.trace.push(format!(
                    "{label}: raw channel progress/unhandled/answered/failed"
                ));
            }
            Op::StateReportedChannel => {
                let st_ent = format!("state:r{r}_{}", rng.below(2));
                let val = format!("r{r}-sess-{}", rng.pick(&statuses));
                let doc = format!(r#"(assert ({st_ent} :state/reported "{val}" :in :channel))"#);
                cluster.apply(r, &doc).await?;
                state.sessions[r]
                    .scalars
                    .insert((":state/status", st_ent), format_text(&val));
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::SessionDirectWrite => {
                let site = format!("site:r{r}_0");
                let repo = format!("r{r}-sess-repo-{}", rng.below(3));
                let branch = format!("r{r}-sess-branch-{}", rng.below(3));
                let path = format!("/r{r}-sess-path-{}", rng.below(3));
                let doc = format!(
                    r#"(assert ({site} :site/repo "{repo}" :in :session))
                       (assert ({site} :site/branch "{branch}" :in :session))
                       (assert ({site} :site/path "{path}" :in :session))"#
                );
                cluster.apply(r, &doc).await?;
                state.sessions[r]
                    .scalars
                    .insert((":site/repo", site.clone()), format_text(&repo));
                state.sessions[r]
                    .scalars
                    .insert((":site/branch", site.clone()), format_text(&branch));
                state.sessions[r]
                    .scalars
                    .insert((":site/path", site), format_text(&path));
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::AgentHandoffSession => {
                // Exercises core.clj's cross-layer `:tonk/agent-invite` rule joining
                // primary `:repo/name` with `:session` `:agent-handoff/*`.
                let status = if rng.below(2) == 0 {
                    "ready"
                } else {
                    "pending"
                };
                let link = format!("https://tonk.test/r{r}-sess-invite-{}", rng.below(2));
                let acct = format!("acct:r{r}_{}", rng.below(2));
                let doc = format!(
                    r#"(assert (repo:0 :agent-handoff/status "{status}" :in :session))
                       (assert (repo:0 :agent-handoff/link "{link}" :in :session))
                       (assert (repo:0 :agent-handoff/account {acct} :in :session))"#
                );
                cluster.apply(r, &doc).await?;
                state.sessions[r].scalars.insert(
                    (":agent-handoff/status", "repo:0".to_string()),
                    format_text(status),
                );
                state.sessions[r].scalars.insert(
                    (":agent-handoff/link", "repo:0".to_string()),
                    format_text(&link),
                );
                state.sessions[r]
                    .scalars
                    .insert((":agent-handoff/account", "repo:0".to_string()), acct);
                // If repo:0 has a primary `:repo/name` on `r` and status == "ready",
                // `:tonk/agent-invite` MUST read back on `r` and MUST NOT appear on `1 - r`!
                let has_name = !cluster
                    .query(r, "(select (repo:0 :repo/name ?n))")
                    .await?
                    .is_empty();
                if has_name && status == "ready" {
                    let invites = cluster
                        .query(r, "(select (repo:0 :tonk/agent-invite ?v))")
                        .await?;
                    ensure!(
                        invites.iter().any(|row| row.contains(&link)),
                        "CROSS-LAYER AGENT-INVITE LOST after `{label}`: expected link `{link}`, got {invites:?}\ntrace:\n{}",
                        state.trace.join("\n")
                    );
                }
                let other_invites = cluster
                    .query(1 - r, "(select (repo:0 :tonk/agent-invite ?v))")
                    .await?;
                ensure!(
                    !other_invites
                        .iter()
                        .any(|row| row.contains(&format!("r{r}-sess-invite-"))),
                    "CROSS-LAYER SESSION LEAK after `{label}`: r{r} agent-invite appeared on r{}: {other_invites:?}",
                    1 - r
                );
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::IssueSave => {
                let iss = format!("iss:{}", rng.below(2));
                let title = *rng.pick(&names);
                let desc = format!("Desc {title}");
                let doc = format!(
                    r#"(assert ({iss} :issue/title "{title}" :issue/description "{desc}" :issue/type :bug :issue/priority :high :issue/status :open))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":issue/title", &iss, Some(format_text(title)));
                state.set_primary(r, ":issue/description", &iss, Some(format_text(&desc)));
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::NotebookRetitle => {
                let nb = format!("nb:{}", rng.below(2));
                let title = *rng.pick(&names);
                let cmd = format!("cmd:r{r}_retitle_{}", rng.below(2));
                let at = (rng.below(3) + 1) as u64;
                // Write command invocation stamps into `:channel` as core.clj specifies.
                let doc = format!(
                    r#"(assert ({cmd} :notebook/retitle! {{:subject {nb} :title "{title}"}}))
                       (assert ({cmd} :command/invoked-at {at}.0 :in :channel))
                       (assert ({cmd} :command/concept :xyz.tonk.notebook/retitle :in :channel))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":notebook/title", &nb, Some(format_text(title)));
                state.sessions[r]
                    .scalars
                    .insert((":invocation/invoked", cmd.clone()), format_float_row(at));
                state.sessions[r].scalars.insert(
                    (":invocation/of", cmd),
                    ":xyz.tonk.notebook/retitle".to_string(),
                );
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::BlockInsert => {
                let nb = "nb:0";
                let blk = format!("blk:{}", rng.below(3));
                let src = format!("code-{}", rng.pick(&names));
                // If another block is already positioned in nb:0 on `r`, pass it as `:prev`
                // so notebook.clj's recursive `position` deductive rules run!
                let existing = cluster.query(r, "(select (?b :block/at* ?k))").await?;
                let prev = parse_binary_rows(&existing)
                    .keys()
                    .find(|b| b.as_str() != blk.as_str())
                    .cloned()
                    .unwrap_or_else(|| "case:none".to_string());
                let doc = format!(
                    r#"(assert ({blk} :block/insert! {{:notebook {nb} :source "{src}" :next case:none :prev {prev}}}))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":block/notebook", &blk, Some(nb.to_string()));
                state.set_primary(r, ":block/source", &blk, Some(format_text(&src)));
                if prev != "case:none" {
                    let placed = cluster
                        .query(r, &format!("(select ({nb} :notebook/at* {{?k {blk}}}))"))
                        .await?;
                    ensure!(
                        !placed.is_empty(),
                        "BLOCK INSERT POSITION LOST after `{label}`: prev={prev} did not place {blk} in :notebook/at*\ntrace:\n{}",
                        state.trace.join("\n")
                    );
                }
                state.seeded_blocks.insert(blk);
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::BlockEdit => {
                let blk = format!("blk:{}", rng.below(3));
                let cmd = state.alloc_cmd();
                let src = format!("edited-{}", rng.pick(&names));
                let doc = format!(
                    r#"(assert ({cmd} :block/edit! {{:subject {blk} :notebook nb:0 :source "{src}"}}))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":block/notebook", &blk, Some("nb:0".to_string()));
                state.set_primary(r, ":block/source", &blk, Some(format_text(&src)));
                state.seeded_blocks.insert(blk);
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::BlockPlace => {
                let blk = format!("blk:{}", rng.below(3));
                let key = *rng.pick(&pos_keys);
                let cmd = state.alloc_cmd();
                let doc = format!(
                    r#"(assert ({cmd} :block/place! {{:subject {blk} :notebook nb:0 :key "{key}"}}))"#
                );
                cluster.apply(r, &doc).await?;
                // Verify directly right away that `{key blk}` is in `:notebook/at*` on replica `r`!
                let rows = cluster
                    .query(r, "(select (nb:0 :notebook/at* {?k ?b}))")
                    .await?;
                ensure!(
                    rows.iter()
                        .any(|row| row.contains(&format!("\"{key}\"")) && row.contains(&blk)),
                    "BLOCK PLACE LOST after `{label}`: expected `{blk}` at key `{key}`, got {rows:?}\ntrace:\n{}",
                    state.trace.join("\n")
                );
                state.seeded_blocks.insert(blk);
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::BlockMove => {
                let blk = format!("blk:{}", rng.below(3));
                let key = *rng.pick(&pos_keys);
                let cmd = state.alloc_cmd();
                let doc = format!(
                    r#"(assert ({cmd} :block/move! {{:subject {blk} :notebook nb:0 :from "N1" :key "{key}"}}))"#
                );
                cluster.apply(r, &doc).await?;
                let rows = cluster
                    .query(r, "(select (nb:0 :notebook/at* {?k ?b}))")
                    .await?;
                ensure!(
                    rows.iter()
                        .any(|row| row.contains(&format!("\"{key}\"")) && row.contains(&blk)),
                    "BLOCK MOVE LOST after `{label}`: expected `{blk}` at key `{key}`, got {rows:?}\ntrace:\n{}",
                    state.trace.join("\n")
                );
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::BlockRemove => {
                let blk = format!("blk:{}", rng.below(3));
                let cmd = state.alloc_cmd();
                let doc = format!(
                    r#"(assert ({cmd} :block/remove! {{:subject {blk} :notebook nb:0 :key "N1"}}))"#
                );
                // Check whether the block currently exists on replica r before removing.
                let had_src = !cluster
                    .query(r, &format!("(select ({blk} :block/source ?s))"))
                    .await?
                    .is_empty();
                cluster.apply(r, &doc).await?;
                if had_src {
                    state.set_primary(r, ":block/notebook", &blk, None);
                    state.set_primary(r, ":block/source", &blk, None);
                }
                let after = cluster
                    .query(r, &format!("(select (nb:0 :notebook/at* {{?k {blk}}}))"))
                    .await?;
                ensure!(
                    after.is_empty(),
                    "BLOCK REMOVE LOST after `{label}`: `{blk}` still in :notebook/at*: {after:?}\ntrace:\n{}",
                    state.trace.join("\n")
                );
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::TableCreateSheet => {
                let sh = format!("sh:{}", rng.below(2));
                let name = *rng.pick(&names);
                let order = format!("o{}", rng.below(3));
                let doc = format!(
                    r#"(assert ({sh} :table/create-sheet! {{:table tbl:0 :name "{name}" :order "{order}" :time 1}}))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":sheet/table", &sh, Some("tbl:0".to_string()));
                state.set_primary(r, ":sheet/name", &sh, Some(format_text(name)));
                state.set_primary(r, ":sheet/order", &sh, Some(format_text(&order)));
                state.seeded_sheets.push(sh);
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::TableRenameSheet => {
                let sh = format!("sh:{}", rng.below(2));
                let cmd = state.alloc_cmd();
                let name = *rng.pick(&names);
                let doc = format!(
                    r#"(assert ({cmd} :table/rename-sheet! {{:sheet {sh} :name "{name}"}}))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":sheet/name", &sh, Some(format_text(name)));
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::TableCreateCell => {
                let cell = format!("cell:{}", rng.below(2));
                let at = format!("A{}", rng.below(3) + 1);
                let content = *rng.pick(&names);
                let doc = format!(
                    r#"(assert ({cell} :table/create-cell! {{:sheet sh:0 :at "{at}" :content "{content}" :time 1}}))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":cell/sheet", &cell, Some("sh:0".to_string()));
                state.set_primary(r, ":cell/at", &cell, Some(format_text(&at)));
                state.set_primary(r, ":cell/content", &cell, Some(format_text(content)));
                state.seeded_cells.push(cell);
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::TableEditCell => {
                let cell = format!("cell:{}", rng.below(2));
                let cmd = state.alloc_cmd();
                let content = *rng.pick(&names);
                let doc = format!(
                    r#"(assert ({cmd} :table/edit-cell! {{:cell {cell} :content "{content}"}}))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":cell/content", &cell, Some(format_text(content)));
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::TableClearCell => {
                let cell = format!("cell:{}", rng.below(2));
                let cmd = state.alloc_cmd();
                let doc = format!("(assert ({cmd} :table/clear-cell! {{:cell {cell}}}))");
                let had_content = !cluster
                    .query(r, &format!("(select ({cell} :cell/content ?c))"))
                    .await?
                    .is_empty();
                cluster.apply(r, &doc).await?;
                if had_content {
                    state.set_primary(r, ":cell/content", &cell, None);
                }
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::TableCreateColumn => {
                let col = format!("col:{}", rng.below(2));
                let width = format!("{}px", 100 + rng.below(3) * 20);
                let doc = format!(
                    r#"(assert ({col} :table/create-column! {{:sheet sh:0 :at "A" :width "{width}" :time 1}}))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":column/sheet", &col, Some("sh:0".to_string()));
                state.set_primary(r, ":column/width", &col, Some(format_text(&width)));
                state.seeded_cols.push(col);
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::TableResizeColumn => {
                let col = format!("col:{}", rng.below(2));
                let cmd = state.alloc_cmd();
                let width = format!("{}px", 100 + rng.below(3) * 20);
                let doc = format!(
                    r#"(assert ({cmd} :table/resize-column! {{:column {col} :width "{width}"}}))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":column/width", &col, Some(format_text(&width)));
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::TableCreateRow => {
                let row = format!("row:{}", rng.below(2));
                let height = format!("{}px", 24 + rng.below(3) * 8);
                let doc = format!(
                    r#"(assert ({row} :table/create-row! {{:sheet sh:0 :at "1" :height "{height}" :time 1}}))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":row/sheet", &row, Some("sh:0".to_string()));
                state.set_primary(r, ":row/height", &row, Some(format_text(&height)));
                state.seeded_rows.push(row);
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::TableResizeRow => {
                let row = format!("row:{}", rng.below(2));
                let cmd = state.alloc_cmd();
                let height = format!("{}px", 24 + rng.below(3) * 8);
                let doc = format!(
                    r#"(assert ({cmd} :table/resize-row! {{:row {row} :height "{height}"}}))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":row/height", &row, Some(format_text(&height)));
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::TreeExplore => {
                let root = format!("node:r{r}_{}", rng.below(2));
                let time = (rng.below(3) + 1) as u64;
                let cmd = state.alloc_cmd();
                let doc = format!(
                    "(assert ({cmd} :tree-inspector/explore! {{:root {root} :time {time}.0}}))"
                );
                cluster.apply(r, &doc).await?;
                state.sessions[r].scalars.insert(
                    (":tree-inspector/started", root.clone()),
                    format_float_row(time),
                );
                state.sessions[r]
                    .sets
                    .entry((":tree-inspector/open-node*", root.clone()))
                    .or_default()
                    .insert(root.clone());
                // Check tonk's deduced session concepts `:tree-inspector/root` and `:tree-inspector/names*`.
                let is_root = cluster
                    .query(r, &format!("(select ({root} :tree-inspector/root ?v))"))
                    .await?;
                ensure!(
                    is_root.iter().any(|row| row.contains("true")),
                    "TREE-INSPECTOR ROOT LOST after `{label}`: got {is_root:?}"
                );
                let other_root = cluster
                    .query(1 - r, &format!("(select ({root} :tree-inspector/root ?v))"))
                    .await?;
                ensure!(
                    other_root.is_empty(),
                    "TREE-INSPECTOR ROOT LEAKED to r{}: {other_root:?}",
                    1 - r
                );
                state.seeded_explorations.push(root);
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::TreeOpen => {
                let root = format!("node:r{r}_0");
                let child = format!("child:r{r}_{}", rng.below(3));
                let cmd = state.alloc_cmd();
                let doc = format!(
                    "(assert ({cmd} :tree-inspector/open! {{:exploration {root} :node {child} :time 2.0}}))"
                );
                cluster.apply(r, &doc).await?;
                state.sessions[r]
                    .sets
                    .entry((":tree-inspector/open-node*", root))
                    .or_default()
                    .insert(child);
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::TreeClose => {
                let root = format!("node:r{r}_0");
                let child = format!("child:r{r}_{}", rng.below(3));
                let cmd = state.alloc_cmd();
                let doc = format!(
                    "(assert ({cmd} :tree-inspector/close! {{:exploration {root} :node {child} :time 3.0}}))"
                );
                cluster.apply(r, &doc).await?;
                if let Some(set) = state.sessions[r]
                    .sets
                    .get_mut(&(":tree-inspector/open-node*", root))
                {
                    set.remove(&child);
                }
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::TreeProbedFetchedChannel => {
                let node = format!("node:r{r}_{}", rng.below(2));
                let local = rng.below(2) == 0;
                let ans = format!("ans:r{r}_{}", state.alloc_token());
                let is_probe = rng.below(2) == 0;
                let (rel_node, rel_local) = if is_probe {
                    ("dialog.node.probed/node", "dialog.node.probed/local")
                } else {
                    ("dialog.node.fetched/node", "dialog.node.fetched/local")
                };
                let stmts = vec![
                    AttributeStatement {
                        the: dialog_query::attribute::Relation::from(
                            dialog_corpus::Relation::try_from(rel_node.to_string())?,
                        ),
                        of: ans.parse::<Entity>()?,
                        is: Value::Entity(node.parse::<Entity>()?),
                        cardinality: Some(Cardinality::One),
                    },
                    AttributeStatement {
                        the: dialog_query::attribute::Relation::from(
                            dialog_corpus::Relation::try_from(rel_local.to_string())?,
                        ),
                        of: ans.parse::<Entity>()?,
                        is: Value::Boolean(local),
                        cardinality: Some(Cardinality::One),
                    },
                ];
                cluster.apply_channel_raw(r, stmts).await?;
                state.sessions[r]
                    .scalars
                    .insert((":tree-inspector/held", node), local.to_string());
                state
                    .trace
                    .push(format!("{label}: raw {rel_node} local={local}"));
            }
            Op::VcCommentOn => {
                let author = replica_profiles[r].clone();
                let comment = format!("cmt:r{r}_{}", rng.below(2));
                let body = *rng.pick(&names);
                let doc = format!(
                    r#"(assert ({comment} :version-control/comment-on! {{:revision rev:0 :body "{body}" :time 1.0}}))"#
                );
                cluster.apply(r, &doc).await?;
                if !author.is_empty() {
                    state.set_primary(r, ":comment/revision", &comment, Some("rev:0".to_string()));
                    state.set_primary(r, ":comment/body", &comment, Some(format_text(body)));
                    state.set_primary(r, ":comment/author", &comment, Some(author.clone()));
                    state.seeded_comments.push((comment, author));
                }
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::VcUncomment => {
                let comment = format!("cmt:r{r}_{}", rng.below(2));
                let cmd = state.alloc_cmd();
                let doc =
                    format!("(assert ({cmd} :version-control/uncomment! {{:comment {comment}}}))");
                let cur_author = &replica_profiles[r];
                let cur_cmt_author = cluster
                    .query(r, &format!("(select ({comment} :comment/author ?a))"))
                    .await?;
                let matches_author = !cur_author.is_empty()
                    && cur_cmt_author
                        .iter()
                        .any(|row| row.contains(cur_author.as_str()));
                cluster.apply(r, &doc).await?;
                if matches_author {
                    state.set_primary(r, ":comment/revision", &comment, None);
                    state.set_primary(r, ":comment/body", &comment, None);
                    state.set_primary(r, ":comment/author", &comment, None);
                }
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::ProseEdit => {
                let subj = format!("prose:{}", rng.below(2));
                let cmd = state.alloc_cmd();
                let content = format!("Prose {}", rng.pick(&names));
                let doc = format!(
                    r#"(assert ({cmd} :prose/edit! {{:subject {subj} :content "{content}"}}))"#
                );
                cluster.apply(r, &doc).await?;
                state.set_primary(r, ":prose/content", &subj, Some(format_text(&content)));
                state.trace.push(format!("{label}: {doc}"));
            }
            Op::Push => {
                let pushed = cluster.try_push(r).await?;
                if pushed {
                    state.push_all(r);
                }
                state.trace.push(format!("{label}: push(ok={pushed})"));
            }
            Op::PullMin => {
                cluster.pull(r, Download::MinimalRanges).await?;
                state.pull_all(r);
                state.trace.push(format!("{label}: pull(MinimalRanges)"));
            }
            Op::PullFull => {
                cluster.pull(r, Download::QueriedRanges).await?;
                state.pull_all(r);
                state.trace.push(format!("{label}: pull(QueriedRanges)"));
            }
            Op::SyncMin => {
                cluster.sync(r, Download::MinimalRanges).await?;
                state.pull_all(r);
                state.push_all(r);
                state.trace.push(format!("{label}: sync(MinimalRanges)"));
            }
            Op::Reopen => {
                cluster.reopen(r).await?;
                // Ephemeral `:session` clears on reopen; durable primary MUST survive!
                state.sessions[r] = SessionModel::default();
                live_primary[r] = make_live(&cluster, r, live_primary_q)?;
                live_session[r] = make_live(&cluster, r, live_session_q)?;
                held_primary[r].clear();
                held_session[r].clear();
                state.trace.push(format!("{label}: reopen"));
            }
        }

        // Poll standing queries and assert they match fresh `select`.
        for idx in 0..2 {
            if let Some(rows) = live_primary[idx].poll(&cluster.replicas[idx].env).await? {
                held_primary[idx] = rows.iter().map(ToString::to_string).collect();
                held_primary[idx].sort();
            }
            if let Some(rows) = live_session[idx].poll(&cluster.replicas[idx].env).await? {
                held_session[idx] = rows.iter().map(ToString::to_string).collect();
                held_session[idx].sort();
            }
            let fresh_p = cluster.query(idx, live_primary_q).await?;
            ensure!(
                held_primary[idx] == fresh_p,
                "LIVE PRIMARY QUERY DRIFT after `{label}` on r{idx}: live={:?} fresh={fresh_p:?}\ntrace:\n{}",
                held_primary[idx],
                state.trace.join("\n")
            );
            let fresh_s = cluster.query(idx, live_session_q).await?;
            ensure!(
                held_session[idx] == fresh_s,
                "LIVE SESSION QUERY DRIFT after `{label}` on r{idx}: live={:?} fresh={fresh_s:?}\ntrace:\n{}",
                held_session[idx],
                state.trace.join("\n")
            );
        }

        check_invariants(&cluster, &state, &label, false).await?;
    }

    // Converge both replicas completely and re-check ALL invariants + agreement!
    cluster.converge(Download::MinimalRanges).await?;
    state.pull_all(0);
    state.push_all(0);
    state.pull_all(1);
    state.push_all(1);
    state.pull_all(0);
    check_invariants(
        &cluster,
        &state,
        &format!("seed={seed} final-converge"),
        true,
    )
    .await?;

    Ok(())
}

#[tokio::test]
async fn fuzz_tonk_workspace_commands() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 1);
    let runs = env_u64("FUZZ_RUNS", 5);
    for i in 0..runs {
        let seed = base_seed + i;
        println!("[fuzz_tonk_workspace_commands] running seed={seed}");
        run_one_workspace_seed(seed).await?;
    }
    Ok(())
}

/// Randomized two-replica fuzz over `profile.clj` (spaces, accounts, sync
/// status, presence, command invocations, state reports, `:session`, reopen).
#[tokio::test]
async fn fuzz_tonk_profile_commands() -> Result<()> {
    let base_seed = env_u64("FUZZ_SEED", 101);
    let runs = env_u64("FUZZ_RUNS", 5);
    for i in 0..runs {
        let seed = base_seed + i;
        println!("[fuzz_tonk_profile_commands] running seed={seed}");
        let mut rng = Rng::new(seed);
        let mut cluster = TonkCluster::open_profile(seed).await?;
        let mut primary_cells: BTreeMap<(&'static str, String), CellModel> = BTreeMap::new();
        let mut sessions: [SessionModel; 2] = [SessionModel::default(), SessionModel::default()];
        let mut next_tok = 1u64;
        let mut trace = Vec::new();
        let names = ["Home", "Work", "Notes", "Archive"];
        let statuses = ["ok", "busy", "idle", "ok"];

        for step in 0..35 {
            let r = rng.below(2);
            let choice = rng.below(9);
            let label = format!("profile seed={seed} step={step} r{r} choice={choice}");
            match choice {
                0 => {
                    let sp = format!("sp:{}", rng.below(2));
                    let name = *rng.pick(&names);
                    let doc = format!(
                        r#"(assert ({sp} :space/subject sub:0 :space/name "{name}" :repo/kind case:agent))"#
                    );
                    cluster.apply(r, &doc).await?;
                    let tok = next_tok;
                    next_tok += 1;
                    primary_cells
                        .entry((":space/name", sp))
                        .or_default()
                        .record_write(r, tok, Some(format_text(name)));
                    trace.push(format!("{label}: {doc}"));
                }
                1 => {
                    let sp = format!("sp:{}", rng.below(2));
                    let addr = format!("https://remote.test/sp/{}", rng.below(3));
                    let doc = format!(r#"(assert ({sp} :space/home-address "{addr}"))"#);
                    cluster.apply(r, &doc).await?;
                    let tok = next_tok;
                    next_tok += 1;
                    primary_cells
                        .entry((":space/home-address", sp))
                        .or_default()
                        .record_write(r, tok, Some(format_text(&addr)));
                    trace.push(format!("{label}: {doc}"));
                }
                2 => {
                    let st = format!("state:r{r}_{}", rng.below(2));
                    let status = format!("r{r}-sess-{}", rng.pick(&statuses));
                    let doc = format!(r#"(assert ({st} :state/reported "{status}" :in :channel))"#);
                    cluster.apply(r, &doc).await?;
                    sessions[r]
                        .scalars
                        .insert((":state/status", st), format_text(&status));
                    trace.push(format!("{label}: {doc}"));
                }
                3 => {
                    let inv = format!("inv:r{r}_{}", rng.below(2));
                    let at = (rng.below(3) + 1) as u64;
                    let concept = format!("concept:p{}", rng.below(3));
                    let doc = format!(
                        "(assert ({inv} :command/invoked-at {at}.0 :in :channel))
                         (assert ({inv} :command/concept {concept} :in :channel))"
                    );
                    cluster.apply(r, &doc).await?;
                    sessions[r]
                        .scalars
                        .insert((":invocation/invoked", inv.clone()), format_float_row(at));
                    sessions[r].scalars.insert((":invocation/of", inv), concept);
                    trace.push(format!("{label}: {doc}"));
                }
                4 => {
                    let rep = format!("rep:r{r}_{}", rng.below(2));
                    let enabled = if rng.below(2) == 0 { "true" } else { "false" };
                    let doc = format!("(assert ({rep} :sync/enabled {enabled} :in :session))");
                    cluster.apply(r, &doc).await?;
                    sessions[r]
                        .scalars
                        .insert((":sync/enabled", rep), enabled.to_string());
                    trace.push(format!("{label}: {doc}"));
                }
                5 => {
                    let pushed = cluster.try_push(r).await?;
                    if pushed {
                        for c in primary_cells.values_mut() {
                            c.push(r);
                        }
                    }
                    trace.push(format!("{label}: push(ok={pushed})"));
                }
                6 => {
                    let mode = if rng.below(2) == 0 {
                        Download::MinimalRanges
                    } else {
                        Download::QueriedRanges
                    };
                    cluster.pull(r, mode.clone()).await?;
                    for c in primary_cells.values_mut() {
                        c.pull(r);
                    }
                    trace.push(format!("{label}: pull({mode:?})"));
                }
                7 => {
                    cluster.sync(r, Download::MinimalRanges).await?;
                    for c in primary_cells.values_mut() {
                        c.pull(r);
                        c.push(r);
                    }
                    trace.push(format!("{label}: sync"));
                }
                _ => {
                    cluster.reopen(r).await?;
                    sessions[r] = SessionModel::default();
                    trace.push(format!("{label}: reopen"));
                }
            }

            // Check session scalars & isolation on both replicas after every step.
            for &attr in &[
                ":state/status",
                ":invocation/invoked",
                ":invocation/of",
                ":sync/enabled",
            ] {
                let q_sess = format!("(select (?e {attr} ?v :in :session))");
                let q_any = format!("(select (?e {attr} ?v :in _))");
                for (rep_idx, session) in sessions.iter().enumerate() {
                    let rows_sess = cluster.query(rep_idx, &q_sess).await?;
                    let rows_any = cluster.query(rep_idx, &q_any).await?;
                    let parsed = parse_binary_rows(&rows_sess);
                    for ((a, ent), expected) in &session.scalars {
                        if *a != attr {
                            continue;
                        }
                        let got = parsed.get(ent).and_then(|v| v.first());
                        let ok = got.is_some_and(|g| {
                            g == expected
                                || g.trim_end_matches(".0") == expected.trim_end_matches(".0")
                        });
                        ensure!(
                            ok,
                            "PROFILE SESSION LOSS after `{label}` on r{rep_idx}: ({ent} {attr}) expected={expected} got={got:?}\nrows={rows_sess:?}\ntrace:\n{}",
                            trace.join("\n")
                        );
                    }
                    let other = 1 - rep_idx;
                    let other_tag = format!(":r{other}_");
                    for row in &rows_any {
                        ensure!(
                            !row.contains(&other_tag),
                            "PROFILE SESSION LEAK after `{label}`: r{other} {attr} on r{rep_idx}: {row}\ntrace:\n{}",
                            trace.join("\n")
                        );
                    }
                }
            }
        }

        cluster.converge(Download::MinimalRanges).await?;
        for q in [
            "(select (?e :space/name ?v))",
            "(select (?e :space/home-address ?v))",
            "(select (?e :agent/name ?v))",
        ] {
            let r0 = cluster.query(0, q).await?;
            let r1 = cluster.query(1, q).await?;
            ensure!(
                r0 == r1,
                "PROFILE CONVERGENCE DISAGREEMENT for `{q}`:\n  r0={r0:?}\n  r1={r1:?}\ntrace:\n{}",
                trace.join("\n")
            );
        }
    }
    Ok(())
}

/// Targeted edge-case stress over tonk's converted library:
/// - `notebook.clj`: move `N1 -> N5 -> N1` across replicas, remove + re-place
///   at same key, concurrent two-block placement at the same position key,
///   chained multi-block insert in one commit;
/// - `tree-inspector.clj`: explore -> close root -> re-open root -> close ->
///   re-open in `:session`, probed/fetched `true -> false -> true` flip-flop;
/// - `core.clj`: single-commit `:channel` invocation + progress/answered/failed
///   -> `:session`, `:state/reported` `A -> B -> A` across syncs;
/// - `table.clj`: create -> sync -> clear on R1 -> sync -> re-assert same
///   value on R0 -> sync;
/// - `version-control.clj`: comment on R0 -> sync -> uncomment attempt on R1
///   (must NOT delete!) -> uncomment on R0 -> sync -> re-comment same body;
/// - `profile.clj`: `:space/sync` (`local -> synced -> paused` via `:session`)
///   and `:agent/name` (`coalesce` fallback).
#[tokio::test]
async fn fuzz_tonk_edge_cases() -> Result<()> {
    let mut ws = TonkCluster::open_workspace(9001).await?;

    // 1. notebook.clj: place N1 -> sync -> move N5 on R1 -> sync -> move back N1 on R0 -> sync
    ws.apply(
        0,
        r#"(assert (cmd:e1 :block/place! {:subject blk:a :notebook nb:e :key "N1"}))"#,
    )
    .await?;
    ws.converge(Download::MinimalRanges).await?;
    ws.apply(
        1,
        r#"(assert (cmd:e2 :block/move! {:subject blk:a :notebook nb:e :from "N1" :key "N5"}))"#,
    )
    .await?;
    ws.converge(Download::MinimalRanges).await?;
    ws.apply(
        0,
        r#"(assert (cmd:e3 :block/move! {:subject blk:a :notebook nb:e :from "N5" :key "N1"}))"#,
    )
    .await?;
    ws.converge(Download::MinimalRanges).await?;
    for r in 0..2 {
        let rows = ws.query(r, "(select (nb:e :notebook/at* {?k ?b}))").await?;
        ensure!(
            rows.len() == 1 && rows[0].contains("\"N1\"") && rows[0].contains("blk:a"),
            "NOTEBOOK MOVE-BACK LOST on r{r}: expected only (N1, blk:a), got {rows:?}"
        );
    }

    // 2. notebook.clj: remove on R1 -> sync -> re-place at same key N1 on R0 -> sync
    ws.apply(
        1,
        r#"(assert (cmd:e4 :block/remove! {:subject blk:a :notebook nb:e :key "N1"}))"#,
    )
    .await?;
    ws.converge(Download::MinimalRanges).await?;
    for r in 0..2 {
        let rows = ws.query(r, "(select (nb:e :notebook/at* {?k ?b}))").await?;
        ensure!(rows.is_empty(), "NOTEBOOK REMOVE LOST on r{r}: {rows:?}");
    }
    ws.apply(
        0,
        r#"(assert (cmd:e5 :block/place! {:subject blk:a :notebook nb:e :key "N1"}))"#,
    )
    .await?;
    ws.converge(Download::MinimalRanges).await?;
    for r in 0..2 {
        let rows = ws.query(r, "(select (nb:e :notebook/at* {?k ?b}))").await?;
        ensure!(
            rows.len() == 1 && rows[0].contains("\"N1\"") && rows[0].contains("blk:a"),
            "NOTEBOOK RE-PLACE AFTER REMOVE LOST on r{r}: {rows:?}"
        );
    }

    // 3. notebook.clj: concurrent placement of two distinct blocks at the SAME key "N3"
    ws.apply(
        0,
        r#"(assert (cmd:e6 :block/place! {:subject blk:c0 :notebook nb:e :key "N3"}))"#,
    )
    .await?;
    ws.apply(
        1,
        r#"(assert (cmd:e7 :block/place! {:subject blk:c1 :notebook nb:e :key "N3"}))"#,
    )
    .await?;
    ws.converge(Download::MinimalRanges).await?;
    for r in 0..2 {
        let rows = ws.query(r, "(select (nb:e :notebook/at* {?k ?b}))").await?;
        ensure!(
            rows.iter().any(|x| x.contains("blk:c0")) && rows.iter().any(|x| x.contains("blk:c1")),
            "NOTEBOOK CONCURRENT SAME-KEY PLACE LOST on r{r}: {rows:?}"
        );
    }

    // 4. notebook.clj: chained multi-block insert in ONE commit (recursive `:block/inserted-at*`)
    ws.apply(
        0,
        r#"(assert (blk:ch1 :block/insert! {:notebook nb:e :source "first" :next case:none :prev blk:a}))
           (assert (blk:ch2 :block/insert! {:notebook nb:e :source "second" :next case:none :prev blk:ch1}))"#,
    )
    .await?;
    ws.converge(Download::QueriedRanges).await?;
    for r in 0..2 {
        let rows = ws.query(r, "(select (nb:e :notebook/at* {?k ?b}))").await?;
        ensure!(
            rows.iter().any(|x| x.contains("blk:ch1"))
                && rows.iter().any(|x| x.contains("blk:ch2")),
            "NOTEBOOK CHAINED INSERT LOST on r{r}: {rows:?}"
        );
    }

    // 5. tree-inspector.clj: explore -> close root -> re-open root -> close -> re-open in `:session`
    ws.apply(
        0,
        "(assert (cmd:t1 :tree-inspector/explore! {:root root:r0_e :time 1.0}))",
    )
    .await?;
    for cycle in 0..3 {
        ws.apply(
            0,
            &format!(
                "(assert (cmd:tc{cycle} :tree-inspector/close! {{:exploration root:r0_e :node root:r0_e :time 2.0}}))"
            ),
        )
        .await?;
        let closed = ws
            .query(
                0,
                "(select (root:r0_e :tree-inspector/open-node* ?n :in :session))",
            )
            .await?;
        ensure!(
            closed.is_empty(),
            "TREE CLOSE IN SESSION FAILED cycle={cycle}: {closed:?}"
        );
        ws.apply(
            0,
            &format!(
                "(assert (cmd:to{cycle} :tree-inspector/open! {{:exploration root:r0_e :node root:r0_e :time 3.0}}))"
            ),
        )
        .await?;
        let opened = ws
            .query(
                0,
                "(select (root:r0_e :tree-inspector/open-node* ?n :in :session))",
            )
            .await?;
        ensure!(
            opened.iter().any(|x| x.contains("root:r0_e")),
            "TREE RE-OPEN IN SESSION LOST cycle={cycle}: {opened:?}"
        );
    }

    // 6. tree-inspector.clj: probed/fetched `true -> false -> true -> false` in `:session`
    for (idx, val) in [true, false, true, false].into_iter().enumerate() {
        let ans = format!("ans:r0_flip{idx}");
        let (rn, rl) = if idx % 2 == 0 {
            ("dialog.node.probed/node", "dialog.node.probed/local")
        } else {
            ("dialog.node.fetched/node", "dialog.node.fetched/local")
        };
        ws.apply_channel_raw(
            0,
            vec![
                AttributeStatement {
                    the: dialog_query::attribute::Relation::from(
                        dialog_corpus::Relation::try_from(rn.to_string())?,
                    ),
                    of: ans.parse::<Entity>()?,
                    is: Value::Entity("node:r0_flip".parse::<Entity>()?),
                    cardinality: Some(Cardinality::One),
                },
                AttributeStatement {
                    the: dialog_query::attribute::Relation::from(
                        dialog_corpus::Relation::try_from(rl.to_string())?,
                    ),
                    of: ans.parse::<Entity>()?,
                    is: Value::Boolean(val),
                    cardinality: Some(Cardinality::One),
                },
            ],
        )
        .await?;
        ws.converge(Download::MinimalRanges).await?;
        let held0 = ws
            .query(
                0,
                "(select (node:r0_flip :tree-inspector/held ?v :in :session))",
            )
            .await?;
        ensure!(
            held0.iter().any(|x| x.contains(&val.to_string())),
            "TREE HELD FLIP-FLOP LOST in :session at idx={idx} val={val}: got {held0:?}"
        );
        let held1 = ws
            .query(1, "(select (node:r0_flip :tree-inspector/held ?v :in _))")
            .await?;
        ensure!(
            held1.is_empty(),
            "TREE HELD LEAKED to r1 at idx={idx}: {held1:?}"
        );
    }

    // 7. core.clj: real Provider + `stack.invoke` + `command.progress` + `Live` standing query
    //    (exercising tonk's full command-log pipeline into `:session` + live query consistency)
    {
        let good_concept = ConceptDescriptor::try_from([(
            "go",
            AttributeDescriptor::new(the!("cmd.good/go"), "", Cardinality::One, None),
        )])?;
        let env0 = ws.replicas[0].env.clone();
        ws.replicas[0]
            .stack
            .provide(Provider::new(&good_concept, move |command| {
                let env = env0.clone();
                async move {
                    let state: Entity = "status:r0_creating"
                        .parse()
                        .map_err(|_| Failure::new("entity"))?;
                    command
                        .progress(Value::Entity(state.clone()))
                        .perform(&env)
                        .await
                        .map_err(|e| Failure::new(e.to_string()))?;
                    let mut answer = Changes::new();
                    the!("xyz.tonk.state/reported")
                        .of(state)
                        .is("Creating the space".to_string())
                        .at(channel_layer())
                        .assert(&mut answer);
                    Ok(answer)
                }
            }))?;

        let live_query = check(
            &ws.replicas[0].analyzer,
            "(select (?t :invocation/state ?r :in :session))",
        )
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(q) => Some((**q).clone()),
            _ => None,
        })
        .context("standing query")?;
        let mut standing = Live::over(ws.replicas[0].stack.clone()).standing(live_query)?;

        let of: Entity = "cmd:r0_good".parse()?;
        let report = ws.replicas[0]
            .stack
            .invoke(the!("cmd.good/go").of(of.clone()).is(true))
            .invoke(
                the!("xyz.tonk.command/invoked-at")
                    .of(of.clone())
                    .is(5.5f64),
            )
            .invoke(
                the!("xyz.tonk.command/concept")
                    .of(of.clone())
                    .is("xyz.tonk:x".parse::<Entity>()?),
            )
            .perform(&ws.replicas[0].env)
            .await?;
        let mut effect = report.effect().perform(&ws.replicas[0].env).await?;
        while effect.remaining() {
            effect = effect.effect().perform(&ws.replicas[0].env).await?;
        }
        ws.replicas[0]
            .stack
            .primary()
            .refresh(&ws.replicas[0].env)
            .await?;

        let mut live_rows: Vec<String> = standing
            .poll(&ws.replicas[0].env)
            .await?
            .unwrap_or_default()
            .iter()
            .map(ToString::to_string)
            .collect();
        live_rows.sort();
        let fresh_rows = ws
            .query(0, "(select (?t :invocation/state ?r :in :session))")
            .await?;
        ensure!(
            fresh_rows.iter().any(|x| x.contains("status:r0_creating")),
            "PROVIDER PROGRESS->SESSION LOST: fresh={fresh_rows:?}"
        );
        ensure!(
            live_rows == fresh_rows,
            "LIVE QUERY DISAGREED WITH FRESH SELECT FOR :session: live={live_rows:?} fresh={fresh_rows:?}"
        );
        let state_rows = ws
            .query(
                0,
                "(select (status:r0_creating :state/status ?v :in :session))",
            )
            .await?;
        ensure!(
            state_rows.iter().any(|x| x.contains("Creating the space")),
            "PROVIDER ANSWER STATE->SESSION LOST: {state_rows:?}"
        );
        ws.converge(Download::MinimalRanges).await?;
        let leaked = ws
            .query(1, "(select (cmd:r0_good :invocation/state ?v :in _))")
            .await?;
        ensure!(
            leaked.is_empty(),
            "PROVIDER SESSION STATE LEAKED TO R1: {leaked:?}"
        );
    }

    // 8. core.clj: `:state/reported` A -> B -> A in `:channel` -> `:session` across sync
    for val in ["sA", "sB", "sA", "sB"] {
        ws.apply(
            0,
            &format!(r#"(assert (st:r0_flip :state/reported "{val}" :in :channel))"#),
        )
        .await?;
        ws.converge(Download::MinimalRanges).await?;
        let st0 = ws
            .query(0, "(select (st:r0_flip :state/status ?v :in :session))")
            .await?;
        ensure!(
            st0.iter().any(|x| x.contains(&format!("\"{val}\""))),
            "STATE REPORTED FLIP-FLOP LOST in :session for `{val}`: {st0:?}"
        );
    }

    // 9. table.clj: create "v1" -> sync -> clear on R1 -> sync -> re-edit "v1" on R0 -> sync
    ws.apply(
        0,
        r#"(assert (cell:e1 :table/create-cell! {:sheet sh:e :at "A1" :content "v1" :time 1}))"#,
    )
    .await?;
    ws.converge(Download::MinimalRanges).await?;
    ws.apply(1, "(assert (cmd:tc :table/clear-cell! {:cell cell:e1}))")
        .await?;
    ws.converge(Download::MinimalRanges).await?;
    for r in 0..2 {
        let rows = ws.query(r, "(select (cell:e1 :cell/content ?v))").await?;
        ensure!(rows.is_empty(), "TABLE CLEAR CELL LOST on r{r}: {rows:?}");
    }
    ws.apply(
        0,
        r#"(assert (cmd:te :table/edit-cell! {:cell cell:e1 :content "v1"}))"#,
    )
    .await?;
    ws.converge(Download::MinimalRanges).await?;
    for r in 0..2 {
        let rows = ws.query(r, "(select (cell:e1 :cell/content ?v))").await?;
        ensure!(
            rows.iter().any(|x| x.contains("\"v1\"")),
            "TABLE RE-EDIT SAME VALUE AFTER CLEAR LOST on r{r}: {rows:?}"
        );
    }

    // 10. version-control.clj: R0 comments -> sync -> R1 tries uncomment (must NOT delete) -> R0 uncomments -> sync -> R0 re-comments
    ws.apply(
        0,
        r#"(assert (cmt:e1 :version-control/comment-on! {:revision rev:e :body "looks good" :time 1.0}))"#,
    )
    .await?;
    ws.converge(Download::MinimalRanges).await?;
    ws.apply(
        1,
        "(assert (cmd:u1 :version-control/uncomment! {:comment cmt:e1}))",
    )
    .await?;
    ws.converge(Download::MinimalRanges).await?;
    for r in 0..2 {
        let rows = ws.query(r, "(select (cmt:e1 :comment/body ?v))").await?;
        ensure!(
            rows.iter().any(|x| x.contains("\"looks good\"")),
            "VC COMMENT WRONGLY DELETED BY DIFFERENT PROFILE on r{r}: {rows:?}"
        );
    }
    ws.apply(
        0,
        "(assert (cmd:u2 :version-control/uncomment! {:comment cmt:e1}))",
    )
    .await?;
    ws.converge(Download::MinimalRanges).await?;
    for r in 0..2 {
        let rows = ws.query(r, "(select (cmt:e1 :comment/body ?v))").await?;
        ensure!(rows.is_empty(), "VC UNCOMMENT LOST on r{r}: {rows:?}");
    }
    ws.apply(
        0,
        r#"(assert (cmt:e1 :version-control/comment-on! {:revision rev:e :body "looks good" :time 1.0}))"#,
    )
    .await?;
    ws.converge(Download::MinimalRanges).await?;
    for r in 0..2 {
        let rows = ws.query(r, "(select (cmt:e1 :comment/body ?v))").await?;
        ensure!(
            rows.iter().any(|x| x.contains("\"looks good\"")),
            "VC RE-COMMENT SAME BODY AFTER UNCOMMENT LOST on r{r}: {rows:?}"
        );
    }

    // 11. reopen durability with unpushed local primary commits + fresh session after reopen
    ws.apply(
        0,
        r#"(assert (cmd:reopen1 :prose/edit! {:subject prose:local :content "unpushed-survives"}))"#,
    )
    .await?;
    ws.reopen(0).await?;
    let after_reopen = ws
        .query(0, "(select (prose:local :prose/content ?v))")
        .await?;
    ensure!(
        after_reopen
            .iter()
            .any(|x| x.contains("\"unpushed-survives\"")),
        "UNPUSHED PRIMARY COMMIT LOST ON REOPEN: {after_reopen:?}"
    );
    // Old session facts must be gone after reopen, and new session writes must work!
    let old_sess = ws
        .query(0, "(select (st:r0_flip :state/status ?v :in :session))")
        .await?;
    ensure!(
        old_sess.is_empty(),
        "EPHEMERAL SESSION SURVIVED REOPEN unexpectedly: {old_sess:?}"
    );
    ws.apply(
        0,
        r#"(assert (st:r0_after :state/reported "fresh" :in :channel))"#,
    )
    .await?;
    let new_sess = ws
        .query(0, "(select (st:r0_after :state/status ?v :in :session))")
        .await?;
    ensure!(
        new_sess.iter().any(|x| x.contains("\"fresh\"")),
        "SESSION WRITE AFTER REOPEN LOST: {new_sess:?}"
    );
    ws.converge(Download::MinimalRanges).await?;
    let synced_prose = ws
        .query(1, "(select (prose:local :prose/content ?v))")
        .await?;
    ensure!(
        synced_prose
            .iter()
            .any(|x| x.contains("\"unpushed-survives\"")),
        "UNPUSHED COMMIT DID NOT SYNC AFTER REOPEN: {synced_prose:?}"
    );

    Ok(())
}
