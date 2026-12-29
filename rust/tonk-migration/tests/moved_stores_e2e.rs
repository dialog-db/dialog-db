//! End-to-end two-device migration tests for #2503: move tonk's stored 0.5
//! spaces to 0.6 on two devices at different times with edits before, between,
//! and after, convert with `tonk_migration::migrate`, verify every edit,
//! deletion, view, and command, and run randomized converted-library commands.
//!
//! Run calibration (proves the checker catches a planted loss):
//!   CARGO_TARGET_DIR="$PWD/target" cargo test --manifest-path rust/tonk-migration/Cargo.toml --test moved_stores_e2e calibration_planted_fault_caught -- --nocapture --test-threads=1
//!
//! Run binary 0.5 stores (`garden.json.zst`, `stores-0.6.17/written.tar.xz`):
//!   CARGO_TARGET_DIR="$PWD/target" cargo test --manifest-path rust/tonk-migration/Cargo.toml --test moved_stores_e2e test_binary_stores -- --nocapture --test-threads=1
//!
//! Run all 39 view stores + base stores (`core`, `library`, `profile`, `0.6.17`):
//!   CARGO_TARGET_DIR="$PWD/target" cargo test --manifest-path rust/tonk-migration/Cargo.toml --test moved_stores_e2e test_all_39_view_stores -- --nocapture --test-threads=1

#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, create_dir_all};
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context as _, Result, bail, ensure};
use dialog_capability::Subject;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Relation, Selector, Update as _, Value};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_html::{Html, HtmlMount, StringHost};
use dialog_notation::live::Live;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::view::policy::{Policies, UI};
use dialog_notation::{Analyzer, Step, answer, check, check_on, stage};
use dialog_peer::helpers::{Seed, onboard, test_grant, test_state, test_system};
use dialog_peer::{OpenCredential, Peer, Session};
use dialog_remote_fs::FsAddress;
use dialog_repository::helpers::arrive;
use dialog_repository::{
    Branch, CommitError, ConnectedReplica, Download, RepositoryExt as _, SiteAddress, Stack,
    contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use futures_util::TryStreamExt as _;
use tempfile::TempDir;
use tonk_migration::{Entry, Origin, Report, Space, convert, migrate, space};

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
const GARDEN_ZST: &[u8] = include_bytes!("stores/garden.json.zst");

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

fn workspace_library_docs() -> Vec<String> {
    vec![
        format!("{CORE_CLJ}\n{ISSUE_CLJ}\n{TASKS_CLJ}"),
        NOTEBOOK_CLJ.to_string(),
        TABLE_CLJ.to_string(),
        TREE_INSPECTOR_CLJ.to_string(),
        VERSION_CONTROL_CLJ.to_string(),
        PROSE_EDITOR_CLJ.to_string(),
        META_CLJ.to_string(),
        CODE_EDITOR_CLJ.to_string(),
    ]
}

fn profile_library_docs() -> Vec<String> {
    vec![PROFILE_CLJ.to_string()]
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

/// Minimal RFC 4180 CSV parser (handles multiline quoted fields and `""` escapes).
fn parse_csv_rows(input: &str) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    let mut row = Vec::new();
    let mut field = String::new();
    let mut chars = input.chars().peekable();
    let mut in_quotes = false;

    while let Some(ch) = chars.next() {
        if in_quotes {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    field.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                field.push(ch);
            }
        } else {
            match ch {
                '"' if field.is_empty() => in_quotes = true,
                ',' => {
                    row.push(std::mem::take(&mut field));
                }
                '\r' => {
                    if chars.peek() == Some(&'\n') {
                        chars.next();
                    }
                    row.push(std::mem::take(&mut field));
                    if !(row.len() == 1 && row[0].is_empty()) {
                        rows.push(std::mem::take(&mut row));
                    } else {
                        row.clear();
                    }
                }
                '\n' => {
                    row.push(std::mem::take(&mut field));
                    if !(row.len() == 1 && row[0].is_empty()) {
                        rows.push(std::mem::take(&mut row));
                    } else {
                        row.clear();
                    }
                }
                other => field.push(other),
            }
        }
    }
    if !field.is_empty() || !row.is_empty() {
        row.push(field);
        if !(row.len() == 1 && row[0].is_empty()) {
            rows.push(row);
        }
    }
    rows
}

#[derive(Clone, Debug)]
struct CsvFact {
    the: Relation,
    of: Entity,
    is: Value,
}

/// Arbitrary-length Bitcoin-alphabet base58 decoder (dialog's `base58` 0.2
/// crate caps input length at 128 bytes, which is too short for rule bodies).
fn decode_base58(input: &str) -> Result<Vec<u8>> {
    const ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
    let mut table = [255u8; 128];
    for (i, &b) in ALPHABET.iter().enumerate() {
        table[b as usize] = i as u8;
    }
    let mut bytes: Vec<u8> = Vec::new();
    for ch in input.bytes() {
        let val = if (ch as usize) < 128 {
            table[ch as usize]
        } else {
            255
        };
        if val == 255 {
            bail!("invalid base58 character `{}`", ch as char);
        }
        let mut carry = val as u32;
        for byte in bytes.iter_mut().rev() {
            carry += (*byte as u32) * 58;
            *byte = (carry & 0xff) as u8;
            carry >>= 8;
        }
        while carry > 0 {
            bytes.insert(0, (carry & 0xff) as u8);
            carry >>= 8;
        }
    }
    let leading_zeros = input.bytes().take_while(|&b| b == b'1').count();
    let mut out = vec![0u8; leading_zeros];
    out.extend_from_slice(&bytes);
    Ok(out)
}

fn run_async<F>(fut: F) -> Result<()>
where
    F: std::future::Future<Output = Result<()>> + Send + 'static,
{
    let handle = std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(fut)
        })?;
    handle
        .join()
        .map_err(|_| anyhow::anyhow!("test thread panicked"))?
}

fn parse_store_csv(csv_text: &str) -> Result<Vec<CsvFact>> {
    let rows = parse_csv_rows(csv_text);
    let mut out = Vec::new();
    for (idx, row) in rows.into_iter().enumerate() {
        if idx == 0 && row.first().is_some_and(|h| h == "the") {
            continue;
        }
        if row.len() < 4 {
            continue;
        }
        let (the_s, of_s, as_s, is_s) = (&row[0], &row[1], &row[2], &row[3]);
        if the_s == "dialog.db/revision" {
            continue;
        }
        let the: Relation = the_s
            .parse()
            .with_context(|| format!("row {idx}: bad relation `{the_s}`"))?;
        let of: Entity = of_s
            .parse()
            .with_context(|| format!("row {idx}: bad entity `{of_s}`"))?;
        let is = match as_s.as_str() {
            "boolean" => Value::Boolean(is_s.parse()?),
            "bytes" => Value::Bytes(
                decode_base58(is_s).with_context(|| format!("row {idx}: bad base58 bytes"))?,
            ),
            "record" => Value::Record(
                decode_base58(is_s).with_context(|| format!("row {idx}: bad base58 record"))?,
            ),
            "entity" => Value::Entity(
                is_s.parse()
                    .with_context(|| format!("row {idx}: bad entity value `{is_s}`"))?,
            ),
            "float" => Value::Float(is_s.parse()?),
            "natural" => Value::UnsignedInt(is_s.parse()?),
            "integer" => Value::SignedInt(is_s.parse()?),
            "text" => Value::String(is_s.clone()),
            other => bail!("row {idx}: unexpected value type `{other}`"),
        };
        out.push(CsvFact { the, of, is });
    }
    Ok(out)
}

/// Cardinality heuristic when replaying exported 0.5 CSV facts into a branch:
/// relations that hold multiple values for the same `(the, of)` in the CSV use
/// `Cardinality::Many`; all others use `Cardinality::One`.
fn changes_from_csv_facts(facts: &[CsvFact]) -> Changes {
    let mut counts: BTreeMap<(&Relation, &Entity), usize> = BTreeMap::new();
    for f in facts {
        *counts.entry((&f.the, &f.of)).or_default() += 1;
    }
    let mut changes = Changes::new();
    for f in facts {
        let card = if counts.get(&(&f.the, &f.of)).copied().unwrap_or(0) > 1
            || f.the.domain() == "dialog.rule" && f.the.name() == "on"
            || f.the.domain() == "xyz.tonk.notebook"
        {
            Cardinality::Many
        } else {
            Cardinality::One
        };
        changes.associate(f.the.clone(), f.of.clone(), f.is.clone(), card);
    }
    changes
}

fn is_user_fact(f: &CsvFact) -> bool {
    let d = f.the.domain().to_string();
    !d.starts_with("db.")
        && !d.starts_with("dialog.")
        && !d.starts_with("xyz.tonk.view")
        && !d.starts_with("xyz.tonk.event")
        && !d.starts_with("xyz.tonk.element")
        && !d.starts_with("xyz.tonk.route")
        && !d.starts_with("xyz.tonk.action")
        && !d.starts_with("xyz.tonk.attribute")
        && !d.starts_with("xyz.tonk.component")
        && !d.starts_with("xyz.tonk.library")
        && !d.starts_with("xyz.tonk.command")
        && !d.starts_with("xyz.tonk.code-editor")
        && !d.starts_with("xyz.tonk.migration")
}

/// Compare two `Value`s allowing Dialog 0.6's canonical `NUMBER_BAND`
/// equivalence (e.g. `Float(4.0)` stored by 0.5 becoming `UnsignedInt(4)`).
fn ledger_value_eq(actual: &Value, expected: &Value) -> bool {
    if actual == expected {
        return true;
    }
    match (actual, expected) {
        (Value::UnsignedInt(u), Value::Float(f)) | (Value::Float(f), Value::UnsignedInt(u)) => {
            f.is_finite() && f.fract() == 0.0 && *f >= 0.0 && (*u as f64) == *f
        }
        (Value::SignedInt(i), Value::Float(f)) | (Value::Float(f), Value::SignedInt(i)) => {
            f.is_finite() && f.fract() == 0.0 && (*i as f64) == *f
        }
        _ => false,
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
    let credential = OpenCredential::open(name.clone())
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

fn copy_dir_recursive(from: &Path, to: &Path) -> io::Result<()> {
    fs::create_dir_all(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let dst = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir_recursive(&entry.path(), &dst)?;
        } else {
            fs::copy(entry.path(), dst)?;
        }
    }
    Ok(())
}

/// Expected person edits (must be present once on both devices) and deletions
/// (must remain absent on both devices).
#[derive(Clone, Debug, Default)]
struct ExpectedLedger {
    /// Single-valued facts that MUST exist with exact count 1 and exact value.
    present_one: Vec<(Relation, Entity, Value, String)>,
    /// Multi-valued facts `(the, of, value)` that MUST be present (count >= 1).
    present_many: Vec<(Relation, Entity, Value, String)>,
    /// Facts `(the, of)` that were deleted/retracted and MUST be absent (count == 0).
    deleted: Vec<(Relation, Entity, String)>,
}

impl ExpectedLedger {
    fn expect_one(&mut self, the: &str, of: &str, is: Value, label: &str) -> Result<()> {
        self.present_one
            .push((the.parse()?, of.parse()?, is, label.to_string()));
        Ok(())
    }

    fn expect_many(&mut self, the: &str, of: &str, is: Value, label: &str) -> Result<()> {
        self.present_many
            .push((the.parse()?, of.parse()?, is, label.to_string()));
        Ok(())
    }

    fn expect_deleted(&mut self, the: &str, of: &str, label: &str) -> Result<()> {
        self.deleted
            .push((the.parse()?, of.parse()?, label.to_string()));
        Ok(())
    }
}

/// Pre-move synced + Device A unsynced + Device B offline 0.5 edits representing
/// a title, a task/block moved, a note's block, a table's cell, an issue closed,
/// and two deletions (one by A, one by B).
fn build_pre_move_edits(is_profile: bool) -> Result<(Changes, Changes, Changes, ExpectedLedger)> {
    let mut synced = Changes::new();
    let mut a_unsynced = Changes::new();
    let mut b_offline = Changes::new();
    let mut ledger = ExpectedLedger::default();

    let assoc =
        |ch: &mut Changes, the: &str, of: &str, is: Value, card: Cardinality| -> Result<()> {
            ch.associate(the.parse()?, of.parse()?, is, card);
            Ok(())
        };
    let dissoc = |ch: &mut Changes, the: &str, of: &str, is: Value| -> Result<()> {
        ch.dissociate(the.parse()?, of.parse()?, is);
        Ok(())
    };

    if is_profile {
        // Profile-space realistic edits (space names, synced/unsynced, deletions)
        assoc(
            &mut synced,
            "xyz.tonk.space/name",
            "sp:shared",
            Value::String("Initial Space".into()),
            Cardinality::One,
        )?;
        assoc(
            &mut synced,
            "xyz.tonk.space/name",
            "sp:del_a",
            Value::String("Remove On A".into()),
            Cardinality::One,
        )?;
        assoc(
            &mut synced,
            "xyz.tonk.space/name",
            "sp:del_b",
            Value::String("Remove On B".into()),
            Cardinality::One,
        )?;

        // Device A unsynced edit + deletion
        assoc(
            &mut a_unsynced,
            "xyz.tonk.space/name",
            "sp:shared",
            Value::String("Renamed On A".into()),
            Cardinality::One,
        )?;
        assoc(
            &mut a_unsynced,
            "xyz.tonk.space/name",
            "sp:only_a",
            Value::String("Created On A".into()),
            Cardinality::One,
        )?;
        dissoc(
            &mut a_unsynced,
            "xyz.tonk.space/name",
            "sp:del_a",
            Value::String("Remove On A".into()),
        )?;

        // Device B offline edit + deletion
        assoc(
            &mut b_offline,
            "xyz.tonk.space/name",
            "sp:only_b",
            Value::String("Created Offline On B".into()),
            Cardinality::One,
        )?;
        assoc(
            &mut b_offline,
            "xyz.tonk.space/home-address",
            "sp:only_b",
            Value::String("https://offline-b.tonk.test/space".into()),
            Cardinality::One,
        )?;
        dissoc(
            &mut b_offline,
            "xyz.tonk.space/name",
            "sp:del_b",
            Value::String("Remove On B".into()),
        )?;

        ledger.expect_one(
            "xyz.tonk.space/name",
            "sp:shared",
            Value::String("Renamed On A".into()),
            "A renamed sp:shared",
        )?;
        ledger.expect_one(
            "xyz.tonk.space/name",
            "sp:only_a",
            Value::String("Created On A".into()),
            "A created sp:only_a",
        )?;
        ledger.expect_one(
            "xyz.tonk.space/name",
            "sp:only_b",
            Value::String("Created Offline On B".into()),
            "B offline created sp:only_b",
        )?;
        ledger.expect_one(
            "xyz.tonk.space/home-address",
            "sp:only_b",
            Value::String("https://offline-b.tonk.test/space".into()),
            "B offline set home-address",
        )?;
        ledger.expect_deleted("xyz.tonk.space/name", "sp:del_a", "A deleted sp:del_a")?;
        ledger.expect_deleted("xyz.tonk.space/name", "sp:del_b", "B deleted sp:del_b")?;
        return Ok((synced, a_unsynced, b_offline, ledger));
    }

    // Workspace-space realistic edits:
    // Synced before divergence:
    // - repo title, notebook title, notebook block at N2, table cell, two issues, two items to delete
    assoc(
        &mut synced,
        "xyz.tonk.repo/name",
        "repo:m0",
        Value::String("Original Space".into()),
        Cardinality::One,
    )?;
    assoc(
        &mut synced,
        "xyz.tonk.notebook/title",
        "nb:m0",
        Value::String("Field Notes".into()),
        Cardinality::One,
    )?;
    assoc(
        &mut synced,
        "xyz.tonk.notebook.block/notebook",
        "blk:moved",
        Value::Entity("nb:m0".parse()?),
        Cardinality::One,
    )?;
    assoc(
        &mut synced,
        "xyz.tonk.notebook.block/source",
        "blk:moved",
        Value::String("Initial task block".into()),
        Cardinality::One,
    )?;
    assoc(
        &mut synced,
        "xyz.tonk.notebook/N2",
        "nb:m0",
        Value::Entity("blk:moved".parse()?),
        Cardinality::Many,
    )?;
    assoc(
        &mut synced,
        "xyz.tonk.table.cell/sheet",
        "cell:m0",
        Value::Entity("sh:m0".parse()?),
        Cardinality::One,
    )?;
    assoc(
        &mut synced,
        "xyz.tonk.table.cell/content",
        "cell:m0",
        Value::String("100".into()),
        Cardinality::One,
    )?;
    assoc(
        &mut synced,
        "io.gozala.issue/title",
        "iss:m0",
        Value::String("Close me".into()),
        Cardinality::One,
    )?;
    assoc(
        &mut synced,
        "io.gozala.issue/status",
        "iss:m0",
        Value::Entity("status:open".parse()?),
        Cardinality::One,
    )?;
    assoc(
        &mut synced,
        "io.gozala.issue/title",
        "iss:del_a",
        Value::String("Delete on A".into()),
        Cardinality::One,
    )?;
    assoc(
        &mut synced,
        "xyz.tonk.table.cell/content",
        "cell:del_b",
        Value::String("Clear on B".into()),
        Cardinality::One,
    )?;

    // Device A unsynced 0.5 edits:
    // - retitle notebook, edit note's block `blk:a_note`, close issue `iss:m0`, delete `iss:del_a`
    assoc(
        &mut a_unsynced,
        "xyz.tonk.notebook/title",
        "nb:m0",
        Value::String("Field Notes (A)".into()),
        Cardinality::One,
    )?;
    assoc(
        &mut a_unsynced,
        "xyz.tonk.notebook.block/notebook",
        "blk:a_note",
        Value::Entity("nb:m0".parse()?),
        Cardinality::One,
    )?;
    assoc(
        &mut a_unsynced,
        "xyz.tonk.notebook.block/source",
        "blk:a_note",
        Value::String("Paragraph written on A before move".into()),
        Cardinality::One,
    )?;
    assoc(
        &mut a_unsynced,
        "xyz.tonk.notebook/N1",
        "nb:m0",
        Value::Entity("blk:a_note".parse()?),
        Cardinality::Many,
    )?;
    assoc(
        &mut a_unsynced,
        "io.gozala.issue/status",
        "iss:m0",
        Value::Entity("status:fixed".parse()?),
        Cardinality::One,
    )?;
    dissoc(
        &mut a_unsynced,
        "io.gozala.issue/title",
        "iss:del_a",
        Value::String("Delete on A".into()),
    )?;

    // Device B offline 0.5 edits:
    // - rename repo, move `blk:moved` from N2 -> N6, edit table cell `cell:m0` -> "250",
    //   add offline issue `iss:b_off`, clear `cell:del_b`
    assoc(
        &mut b_offline,
        "xyz.tonk.repo/name",
        "repo:m0",
        Value::String("Offline B Space".into()),
        Cardinality::One,
    )?;
    dissoc(
        &mut b_offline,
        "xyz.tonk.notebook/N2",
        "nb:m0",
        Value::Entity("blk:moved".parse()?),
    )?;
    assoc(
        &mut b_offline,
        "xyz.tonk.notebook/N6",
        "nb:m0",
        Value::Entity("blk:moved".parse()?),
        Cardinality::Many,
    )?;
    assoc(
        &mut b_offline,
        "xyz.tonk.notebook.block/source",
        "blk:moved",
        Value::String("Moved task block on B".into()),
        Cardinality::One,
    )?;
    assoc(
        &mut b_offline,
        "xyz.tonk.table.cell/content",
        "cell:m0",
        Value::String("250".into()),
        Cardinality::One,
    )?;
    assoc(
        &mut b_offline,
        "io.gozala.issue/title",
        "iss:b_off",
        Value::String("Filed offline on B".into()),
        Cardinality::One,
    )?;
    dissoc(
        &mut b_offline,
        "xyz.tonk.table.cell/content",
        "cell:del_b",
        Value::String("Clear on B".into()),
    )?;

    // Record every expected edit and deletion in the ledger!
    ledger.expect_one(
        "xyz.tonk.repo/name",
        "repo:m0",
        Value::String("Offline B Space".into()),
        "B offline repo rename",
    )?;
    ledger.expect_one(
        "xyz.tonk.notebook/title",
        "nb:m0",
        Value::String("Field Notes (A)".into()),
        "A unsynced notebook retitle",
    )?;
    ledger.expect_one(
        "xyz.tonk.notebook.block/source",
        "blk:a_note",
        Value::String("Paragraph written on A before move".into()),
        "A unsynced note block",
    )?;
    ledger.expect_many(
        "xyz.tonk.notebook/N1",
        "nb:m0",
        Value::Entity("blk:a_note".parse()?),
        "A unsynced block placement N1",
    )?;
    ledger.expect_one(
        "xyz.tonk.notebook.block/source",
        "blk:moved",
        Value::String("Moved task block on B".into()),
        "B offline moved block text",
    )?;
    ledger.expect_many(
        "xyz.tonk.notebook/N6",
        "nb:m0",
        Value::Entity("blk:moved".parse()?),
        "B offline block moved to N6",
    )?;
    ledger.expect_deleted("xyz.tonk.notebook/N2", "nb:m0", "B moved block off N2")?;
    ledger.expect_one(
        "xyz.tonk.table.cell/content",
        "cell:m0",
        Value::String("250".into()),
        "B offline table cell edit",
    )?;
    ledger.expect_one(
        "io.gozala.issue/status",
        "iss:m0",
        Value::Entity("status:fixed".parse()?),
        "A unsynced issue closed",
    )?;
    ledger.expect_one(
        "io.gozala.issue/title",
        "iss:b_off",
        Value::String("Filed offline on B".into()),
        "B offline issue created",
    )?;
    ledger.expect_deleted("io.gozala.issue/title", "iss:del_a", "A deleted iss:del_a")?;
    ledger.expect_deleted(
        "xyz.tonk.table.cell/content",
        "cell:del_b",
        "B cleared cell:del_b",
    )?;

    Ok((synced, a_unsynced, b_offline, ledger))
}

struct Device {
    seed_val: u64,
    home: PathBuf,
    space_name: String,
    env: Peer<NativeSpace, Session>,
    branch: Branch,
    stack: Stack,
    _origin: ConnectedReplica,
}

struct TwoDeviceCluster {
    _root: TempDir,
    _remote_dir: TempDir,
    source_did: Did,
    devices: [Device; 2],
}

impl TwoDeviceCluster {
    /// Build a two-device + shared-remote 0.5 cluster from raw CSV facts plus
    /// synced base edits, Device A unsynced 0.5 edits, and Device B offline 0.5
    /// edits. Both devices start at `value_encoding == 0` (`needs_migration == true`).
    async fn from_csv_facts(
        seed_val: u64,
        base_facts: &[CsvFact],
        synced_edits: Changes,
        a_edits: Changes,
        b_edits: Changes,
    ) -> Result<Self> {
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

        // Seeder peer builds base + forked A/B 0.5 branches (value_encoding = 0).
        let seeder_seed = Seed::new(seed_val.wrapping_mul(997).wrapping_add(7));
        let seeder_home = root.path().join("seeder");
        let (seeder_env, seeder_peer) = open_fs_peer(&seeder_seed, &seeder_home).await?;

        let source = seeder_peer
            .space(format!("source-{seed_val}-{run_id}"))
            .create()
            .perform(&seeder_env)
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

        // Open 2 real devices (separate homes, separate credentials).
        let mut dev_opened = Vec::new();
        let mut dev_seeds = Vec::new();
        let mut dev_homes = Vec::new();
        for idx in 0..2u64 {
            let s = seed_val.wrapping_mul(131).wrapping_add(idx + 1);
            let h = root.path().join(format!("dev{idx}"));
            dev_opened.push(open_fs_peer(&Seed::new(s), &h).await?);
            dev_seeds.push(s);
            dev_homes.push(h);
        }

        // Delegate access to seeder + both devices.
        let seeder_grant = source
            .access()
            .claim(&source)
            .delegate(seeder_peer.did())
            .perform(&seeder_env)
            .await?;
        seeder_peer
            .access()
            .save(seeder_grant)
            .perform(&seeder_env)
            .await?;

        let mut dev_grants = Vec::new();
        for (_, peer) in &dev_opened {
            let grant = source
                .access()
                .claim(&source)
                .delegate(peer.did())
                .perform(&seeder_env)
                .await?;
            dev_grants.push(grant);
        }

        contact(&remote_did)
            .add_address(remote_address.clone())
            .name("origin")
            .perform(&seeder_env)
            .await?;
        let seeder_origin = contact("origin")
            .connect()
            .repository(source_did.clone())
            .open()
            .perform(&seeder_env)
            .await?;
        let seed_space_name = format!("seed-space-{seed_val}-{run_id}");
        let seed_repo = seeder_peer
            .space(seed_space_name.clone())
            .open()
            .perform(&seeder_env)
            .await?;

        // 1. Write base 0.5 store facts (including format-3 rules), then synced pre-move edits
        //    via `helpers::arrive` (raw corpus commit without 0.6 rule compilation).
        let base_branch = seed_repo.branch("base").open().perform(&seeder_env).await?;
        let base_changes = changes_from_csv_facts(base_facts);
        arrive(&base_branch, &seeder_env, base_changes).await?;
        base_branch.refresh(&seeder_env).await?;
        arrive(&base_branch, &seeder_env, synced_edits).await?;
        base_branch.refresh(&seeder_env).await?;
        let base_rev = base_branch.revision().context("base revision")?;

        // 2. Fork `pre_a` and `pre_b` from `base_rev`, apply their unsynced/offline 0.5 edits
        //    via `arrive`, then rekey both to `value_encoding = 0` (authentic 0.5 layout)!
        let pre_a = seed_repo
            .branch("pre_a")
            .open()
            .perform(&seeder_env)
            .await?;
        pre_a.reset(base_rev.clone()).perform(&seeder_env).await?;
        pre_a.refresh(&seeder_env).await?;
        arrive(&pre_a, &seeder_env, a_edits).await?;
        pre_a.refresh(&seeder_env).await?;
        pre_a.rekey_storage(0).perform(&seeder_env).await?;
        pre_a.refresh(&seeder_env).await?;
        let rev_a_pre = pre_a.revision().context("pre_a revision")?;

        let pre_b = seed_repo
            .branch("pre_b")
            .open()
            .perform(&seeder_env)
            .await?;
        pre_b.reset(base_rev).perform(&seeder_env).await?;
        pre_b.refresh(&seeder_env).await?;
        arrive(&pre_b, &seeder_env, b_edits).await?;
        pre_b.refresh(&seeder_env).await?;
        pre_b.rekey_storage(0).perform(&seeder_env).await?;
        pre_b.refresh(&seeder_env).await?;
        let rev_b_pre = pre_b.revision().context("pre_b revision")?;

        // Drop seeder handles before copying the on-disk space directory to each device!
        let seed_space_dir = seeder_home.join(&seed_space_name);
        drop((
            pre_a,
            pre_b,
            base_branch,
            seed_repo,
            seeder_origin,
            seeder_peer,
            seeder_env,
        ));

        // Open Device A and Device B: each gets its own on-disk copy of the 0.5 space
        // holding the shared 0.5 ancestor + its own forked 0.5 head (`rev_a_pre` / `rev_b_pre`),
        // and both point their upstream at the same shared `origin/main` FileSystem remote.
        let mut devices = Vec::new();
        for (idx, (((session, peer), grant), (own_seed, home))) in dev_opened
            .into_iter()
            .zip(dev_grants)
            .zip(dev_seeds.into_iter().zip(dev_homes))
            .enumerate()
        {
            let space_name = format!("space-{seed_val}-{run_id}-{idx}");
            copy_dir_recursive(&seed_space_dir, &home.join(&space_name))?;

            peer.access().save(grant).perform(&session).await?;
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
            let repo = peer
                .space(space_name.clone())
                .open()
                .perform(&session)
                .await?;
            let branch = repo.branch("main").open().perform(&session).await?;
            let target_rev = if idx == 0 {
                rev_a_pre.clone()
            } else {
                rev_b_pre.clone()
            };
            branch.reset(target_rev).perform(&session).await?;
            let tracked = origin.branch("main").open().perform(&session).await?;
            branch.set_upstream(tracked).perform(&session).await?;
            branch.refresh(&session).await?;
            let stack = branch.stack().perform(&session).await?;
            devices.push(Device {
                seed_val: own_seed,
                home,
                space_name,
                env: session,
                branch,
                stack,
                _origin: origin,
            });
        }

        let [a, b]: [Device; 2] = devices
            .try_into()
            .map_err(|_| anyhow::anyhow!("expected 2 devices"))?;
        Ok(Self {
            _root: root,
            _remote_dir: remote_dir,
            source_did,
            devices: [a, b],
        })
    }

    async fn reopen(&mut self, idx: usize) -> Result<()> {
        let old = &self.devices[idx];
        let seed_val = old.seed_val;
        let home = old.home.clone();
        let space_name = old.space_name.clone();
        let (session, peer) = open_fs_peer(&Seed::new(seed_val), &home).await?;
        let origin = contact("origin")
            .connect()
            .repository(self.source_did.clone())
            .open()
            .perform(&session)
            .await?;
        let repo = peer
            .space(space_name.clone())
            .open()
            .perform(&session)
            .await?;
        let branch = repo.branch("main").open().perform(&session).await?;
        let stack = branch.stack().perform(&session).await?;
        self.devices[idx] = Device {
            seed_val,
            home,
            space_name,
            env: session,
            branch,
            stack,
            _origin: origin,
        };
        Ok(())
    }

    async fn refresh(&self, idx: usize) -> Result<()> {
        let d = &self.devices[idx];
        d.branch.refresh(&d.env).await?;
        d.stack.primary().refresh(&d.env).await?;
        Ok(())
    }

    async fn push(&self, idx: usize) -> Result<bool> {
        let d = &self.devices[idx];
        match d.branch.push().perform(&d.env).await {
            Ok(_) => Ok(true),
            Err(err) if err.to_string().contains("Non-fast-forward") => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    async fn pull(&self, idx: usize, download: Download) -> Result<()> {
        let d = &self.devices[idx];
        d.branch.pull(download).perform(&d.env).await?;
        self.refresh(idx).await?;
        Ok(())
    }

    async fn converge(&self, download: Download) -> Result<()> {
        // Pull+push in both directions until both devices hold the same merged head.
        self.pull(0, download.clone()).await?;
        self.push(0).await?;
        self.pull(1, download.clone()).await?;
        self.push(1).await?;
        self.pull(0, download).await?;
        Ok(())
    }
}

/// Inspect all facts of `(the, of)` directly from a branch.
async fn read_cell_facts(
    branch: &Branch,
    env: &Peer<NativeSpace, Session>,
    the: &Relation,
    of: &Entity,
) -> Result<Vec<Fact>> {
    let sel = Selector::new().the(the.clone()).of(of.clone());
    let stream = branch.claims().select(sel).to_owned().perform(env).await?;
    Ok(stream.try_collect().await?)
}

/// Read all facts of a relation sorted as strings for cross-device agreement checks.
async fn read_relation_sorted(
    branch: &Branch,
    env: &Peer<NativeSpace, Session>,
    the: &str,
) -> Result<Vec<String>> {
    let sel = Selector::new().the(the.parse()?);
    let stream = branch.claims().select(sel).to_owned().perform(env).await?;
    let facts: Vec<Fact> = stream.try_collect().await?;
    let mut out: Vec<String> = facts
        .into_iter()
        .map(|f| format!("{} {:?}", f.of, f.is))
        .collect();
    out.sort();
    Ok(out)
}

/// Verify the ledger (every edit present once, nothing deleted back) and
/// cross-device agreement on a two-device cluster.
async fn verify_ledger_and_agreement(
    cluster: &TwoDeviceCluster,
    ledger: &ExpectedLedger,
    extra_relations: &[String],
    step: &str,
) -> Result<()> {
    for idx in 0..2 {
        let d = &cluster.devices[idx];
        for (the, of, expected, label) in &ledger.present_one {
            let facts = read_cell_facts(&d.branch, &d.env, the, of).await?;
            ensure!(
                facts.len() == 1 && ledger_value_eq(&facts[0].is, expected),
                "EDIT LOSS/DUPLICATE at `{step}` on dev{idx} ({label}): ({of} {the}) expected exactly [{expected:?}], got {:?}",
                facts.iter().map(|f| &f.is).collect::<Vec<_>>()
            );
        }
        for (the, of, expected, label) in &ledger.present_many {
            let facts = read_cell_facts(&d.branch, &d.env, the, of).await?;
            ensure!(
                facts.iter().any(|f| ledger_value_eq(&f.is, expected)),
                "MULTI-VALUE EDIT LOST at `{step}` on dev{idx} ({label}): ({of} {the}) missing {expected:?}, got {:?}",
                facts.iter().map(|f| &f.is).collect::<Vec<_>>()
            );
        }
        for (the, of, label) in &ledger.deleted {
            let facts = read_cell_facts(&d.branch, &d.env, the, of).await?;
            ensure!(
                facts.is_empty(),
                "DELETED FACT RESURRECTED at `{step}` on dev{idx} ({label}): ({of} {the}) came back as {:?}",
                facts.iter().map(|f| &f.is).collect::<Vec<_>>()
            );
        }
    }

    // Cross-device agreement on migration metadata, rules, and every tracked relation.
    let mut agree_rels: BTreeSet<String> = [
        "dialog.rule/source",
        "dialog.rule/derives",
        "xyz.tonk.migration/kept",
        "xyz.tonk.migration/converted",
        "xyz.tonk.migration/named",
        "xyz.tonk.notebook.block/source",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    for (the, _, _, _) in &ledger.present_one {
        agree_rels.insert(the.to_string());
    }
    for (the, _, _, _) in &ledger.present_many {
        agree_rels.insert(the.to_string());
    }
    for (the, _, _) in &ledger.deleted {
        agree_rels.insert(the.to_string());
    }
    for rel in extra_relations {
        agree_rels.insert(rel.clone());
    }

    for rel in agree_rels {
        let a =
            read_relation_sorted(&cluster.devices[0].branch, &cluster.devices[0].env, &rel).await?;
        let b =
            read_relation_sorted(&cluster.devices[1].branch, &cluster.devices[1].env, &rel).await?;
        ensure!(
            a == b,
            "DEVICES DISAGREE at `{step}` for `{rel}`:\n  dev0={a:?}\n  dev1={b:?}"
        );
    }

    Ok(())
}

/// Extract `(view_short_name, subject)` from a converted view's notation text,
/// e.g. `(view/html (?this :plant-view/all ...))` or `(view/html (tonk:pets/plant :plant-view/directory ...))`.
fn extract_view_call(converted_text: &str) -> Option<(String, String)> {
    for line in converted_text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("(view/html (") {
            let mut parts = rest.split_whitespace();
            let subj = parts.next()?.to_string();
            let short = parts.next()?.to_string();
            return Some((short, subj));
        }
    }
    None
}

#[derive(Clone, Debug, Default)]
struct ViewCheckSummary {
    drawn: Vec<String>,
    kept: Vec<String>,
    draw_errors: Vec<String>,
}

/// Check that every view of `pre_space` either draws cleanly (and identically on
/// both devices) or is reported by name in `report.entries` AND recorded in
/// `xyz.tonk.migration/kept` on both devices.
async fn verify_all_views(
    cluster: &TwoDeviceCluster,
    pre_space: &Space,
    report: &Report,
    library_texts: &[&str],
    policies: &Policies,
) -> Result<ViewCheckSummary> {
    let mut summary = ViewCheckSummary::default();
    let outcomes = convert(pre_space);

    // Map `Origin::View(addr, facet)` -> converted text (if convert succeeded).
    let mut text_by_view: BTreeMap<(String, String), String> = BTreeMap::new();
    for outcome in &outcomes {
        if let (Origin::View(addr, facet), Ok(conv)) = (&outcome.of, &outcome.result) {
            text_by_view.insert((addr.clone(), facet.clone()), conv.text.clone());
        }
    }

    // Build an analyzer that knows the library + converted definitions on dev0/dev1.
    let mut base_analyzer = Analyzer::new()?.with_policies(policies.clone());
    for text in library_texts {
        let checked = check(
            &base_analyzer,
            &cluster.devices[0].branch,
            text,
            &cluster.devices[0].env,
        )
        .await?;
        base_analyzer.applied(&checked);
    }

    let kept_on_a = read_relation_sorted(
        &cluster.devices[0].branch,
        &cluster.devices[0].env,
        "xyz.tonk.migration/kept",
    )
    .await?;
    let kept_on_b = read_relation_sorted(
        &cluster.devices[1].branch,
        &cluster.devices[1].env,
        "xyz.tonk.migration/kept",
    )
    .await?;
    ensure!(
        kept_on_a == kept_on_b,
        "xyz.tonk.migration/kept disagrees between dev0 and dev1"
    );

    for Entry { of, became } in &report.entries {
        let Origin::View(addr, facet) = of else {
            continue;
        };
        let label = format!("{addr}/{facet}");
        match became {
            Err(kept) => {
                // Must be reported in xyz.tonk.migration/kept on BOTH devices!
                let recorded = kept_on_a
                    .iter()
                    .any(|row| row.starts_with(addr) && row.contains(facet));
                if !recorded {
                    summary.draw_errors.push(format!(
                        "{label}: kept ({kept}) but missing from xyz.tonk.migration/kept"
                    ));
                } else {
                    summary.kept.push(format!("{label} ({kept})"));
                }
            }
            Ok(_) => {
                let Some(text) = text_by_view.get(&(addr.clone(), facet.clone())) else {
                    summary
                        .draw_errors
                        .push(format!("{label}: converted Ok but missing text"));
                    continue;
                };
                let Some((short, subj)) = extract_view_call(text) else {
                    summary
                        .draw_errors
                        .push(format!("{label}: no (view/html ...) in converted text"));
                    continue;
                };
                // Pick a concrete subject entity if the view takes `?this`, or use its pinned entity.
                let query_subj = if subj.starts_with('?') {
                    "view-probe:0".to_string()
                } else {
                    subj
                };
                let select_doc = format!("(select ({query_subj} {short} {{:html ?h}}))");

                let mut htmls = Vec::new();
                let mut err_msg = None;
                for idx in 0..2 {
                    let d = &cluster.devices[idx];
                    let checked = check_on(&base_analyzer, &d.branch, &select_doc, &d.env).await;
                    let checked = match checked {
                        Ok(c) => c,
                        Err(e) => {
                            err_msg = Some(format!("dev{idx} check_on error: {e}"));
                            break;
                        }
                    };
                    if let Some(refused) = checked.refusals().next() {
                        err_msg = Some(format!(
                            "dev{idx} refused `{select_doc}`: {}",
                            refused.message
                        ));
                        break;
                    }
                    let sub = checked.steps().iter().find_map(|s| match s {
                        Step::Subscribed(sub) => Some((**sub).clone()),
                        _ => None,
                    });
                    let Some(subscription) = sub else {
                        let stored_views =
                            read_relation_sorted(&d.branch, &d.env, "dialog.rule/derives")
                                .await
                                .unwrap_or_default();
                        let matching: Vec<_> = stored_views
                            .into_iter()
                            .filter(|s| s.contains("settings-route"))
                            .collect();
                        err_msg = Some(format!(
                            "dev{idx} `{select_doc}` produced no subscription (matching derives={matching:?}, diagnostics={:?})",
                            checked
                                .diagnostics()
                                .iter()
                                .map(|w| w.message.clone())
                                .collect::<Vec<_>>(),
                        ));
                        break;
                    };
                    let draw_res: Result<String> = async {
                        let mut leveled = Live::new(d.branch.clone()).watch(&subscription)?;
                        let mut mount = Mount::new(leveled.chains().to_vec())?;
                        let places = Places::shaped(&subscription.shaped, policies)?;
                        let mut page = HtmlMount::new(StringHost::default(), places)?;
                        d.branch.refresh(&d.env).await?;
                        page.apply(&mount.apply(leveled.poll(&d.env).await?)?)?;
                        Ok(page.host().html())
                    }
                    .await;
                    match draw_res {
                        Ok(html) => htmls.push(html),
                        Err(e) => {
                            err_msg = Some(format!("dev{idx} draw failed: {e}"));
                            break;
                        }
                    }
                }
                if let Some(msg) = err_msg {
                    summary
                        .draw_errors
                        .push(format!("{label} ({short}): {msg}"));
                } else if htmls.len() == 2 && htmls[0] != htmls[1] {
                    summary.draw_errors.push(format!(
                        "{label} ({short}): dev0 html != dev1 html ({:?} vs {:?})",
                        htmls[0], htmls[1]
                    ));
                } else {
                    summary.drawn.push(format!("{label} ({short})"));
                }
            }
        }
    }

    Ok(summary)
}

/// Run randomized converted-library commands (as in #2473) on BOTH migrated
/// devices, interleaved with push/pull/sync and `:session` / `:channel` checks.
async fn run_post_migration_library_commands(
    cluster: &mut TwoDeviceCluster,
    is_profile: bool,
    library_texts: &[&str],
    policies: &Policies,
    seed: u64,
    steps: usize,
) -> Result<()> {
    let mut rng = Rng::new(seed);
    let mut analyzers = [
        Analyzer::new()?.with_policies(policies.clone()),
        Analyzer::new()?.with_policies(policies.clone()),
    ];
    for (idx, analyzer) in analyzers.iter_mut().enumerate() {
        let d = &cluster.devices[idx];
        for text in library_texts {
            let checked = check(analyzer, &d.branch, text, &d.env).await?;
            analyzer.applied(&checked);
        }
    }

    let mut session_expected: [BTreeMap<(&'static str, String), String>; 2] =
        [BTreeMap::new(), BTreeMap::new()];
    let mut post_primary_expected: BTreeMap<(&'static str, String), String> = BTreeMap::new();
    let mut post_deleted: Vec<(&'static str, String)> = Vec::new();
    let mut cmd_id = 1u64;

    if is_profile {
        for step in 0..steps {
            let r = rng.below(2);
            let choice = rng.below(5);
            match choice {
                0 => {
                    let sp = format!("sp:post_{}", rng.below(2));
                    let name = format!("PostName-{seed}-{step}");
                    let doc = format!(
                        r#"(assert ({sp} :space/subject sub:post :space/name "{name}" :repo/kind case:agent))"#
                    );
                    let d = &cluster.devices[r];
                    let checked = check_on(&analyzers[r], &d.branch, &doc, &d.env).await?;
                    ensure!(checked.refusals().next().is_none(), "refused {doc}");
                    let (tx, _) =
                        stage(d.stack.transaction(), &analyzers[r], &checked, &d.env).await?;
                    tx.commit().publish().perform(&d.env).await?;
                    analyzers[r].applied(&checked);
                    cluster.refresh(r).await?;
                    cluster.converge(Download::MinimalRanges).await?;
                    post_primary_expected.insert(("xyz.tonk.space/name", sp), name);
                }
                1 => {
                    let st = format!("st:r{r}_post");
                    let status = format!("r{r}-sess-st-{step}");
                    let doc = format!(r#"(assert ({st} :state/reported "{status}" :in :channel))"#);
                    let d = &cluster.devices[r];
                    let checked = check_on(&analyzers[r], &d.branch, &doc, &d.env).await?;
                    ensure!(checked.refusals().next().is_none(), "refused {doc}");
                    let (tx, _) =
                        stage(d.stack.transaction(), &analyzers[r], &checked, &d.env).await?;
                    tx.commit().publish().perform(&d.env).await?;
                    analyzers[r].applied(&checked);
                    cluster.refresh(r).await?;
                    session_expected[r].insert((":state/status", st), format!("\"{status}\""));
                }
                2 => {
                    let rep = format!("rep:r{r}_post");
                    let en = if step % 2 == 0 { "true" } else { "false" };
                    let doc = format!("(assert ({rep} :sync/enabled {en} :in :session))");
                    let d = &cluster.devices[r];
                    let checked = check_on(&analyzers[r], &d.branch, &doc, &d.env).await?;
                    ensure!(checked.refusals().next().is_none(), "refused {doc}");
                    let (tx, _) =
                        stage(d.stack.transaction(), &analyzers[r], &checked, &d.env).await?;
                    tx.commit().publish().perform(&d.env).await?;
                    analyzers[r].applied(&checked);
                    cluster.refresh(r).await?;
                    session_expected[r].insert((":sync/enabled", rep), en.to_string());
                }
                3 => {
                    cluster.converge(Download::MinimalRanges).await?;
                }
                _ => {
                    cluster.reopen(r).await?;
                    session_expected[r].clear();
                }
            }
        }
        cluster.converge(Download::MinimalRanges).await?;
        for ((rel, ent), want) in &post_primary_expected {
            for idx in 0..2 {
                let facts = read_cell_facts(
                    &cluster.devices[idx].branch,
                    &cluster.devices[idx].env,
                    &rel.parse()?,
                    &ent.parse()?,
                )
                .await?;
                ensure!(
                    facts.len() == 1 && facts[0].is == Value::String(want.clone()),
                    "POST-MIGRATION PROFILE LOSS on dev{idx}: ({ent} {rel}) want={want} got={facts:?}"
                );
            }
        }
        return Ok(());
    }

    // Workspace post-migration randomized commands (converging after conflicting
    // single-writer mutations so we have exact deterministic expectations, plus
    // concurrent disjoint mutations!).
    let mut ops: Vec<usize> = (0..12).collect();
    while ops.len() < steps {
        ops.push(rng.below(12));
    }
    rng.shuffle(&mut ops);

    for (step, op) in ops.into_iter().enumerate() {
        let r = rng.below(2);
        cmd_id += 1;
        let doc = match op {
            0 => {
                // rename-repository!
                let name = format!("Renamed-{seed}-{step}");
                post_primary_expected
                    .insert(("xyz.tonk.repo/name", "repo:post0".into()), name.clone());
                format!(
                    r#"(assert (cmd:p{cmd_id} :tonk/rename-repository! {{:subject repo:post0 :name "{name}"}}))"#
                )
            }
            1 => {
                // notebook/retitle!
                let title = format!("NB-{seed}-{step}");
                post_primary_expected.insert(
                    ("xyz.tonk.notebook/title", "nb:post0".into()),
                    title.clone(),
                );
                format!(
                    r#"(assert (cmd:p{cmd_id} :notebook/retitle! {{:subject nb:post0 :title "{title}"}}))"#
                )
            }
            2 => {
                // block/edit! + block/place!
                let src = format!("BlockSrc-{seed}-{step}");
                post_primary_expected.insert(
                    ("xyz.tonk.notebook.block/source", "blk:post0".into()),
                    src.clone(),
                );
                format!(
                    r#"(assert (cmd:p{cmd_id}a :block/edit! {{:subject blk:post0 :notebook nb:post0 :source "{src}"}}))
                       (assert (cmd:p{cmd_id}b :block/place! {{:subject blk:post0 :notebook nb:post0 :key "N4"}}))"#
                )
            }
            3 => {
                // table/create-sheet! + table/rename-sheet!
                let sname = format!("Sheet-{seed}-{step}");
                post_primary_expected.insert(
                    ("xyz.tonk.table.sheet/name", "sh:post0".into()),
                    sname.clone(),
                );
                format!(
                    r#"(assert (cmd:p{cmd_id} :table/rename-sheet! {{:sheet sh:post0 :name "{sname}"}}))"#
                )
            }
            4 => {
                // table/create-cell! + edit-cell!
                let content = format!("Cell-{seed}-{step}");
                post_primary_expected.insert(
                    ("xyz.tonk.table.cell/content", "cell:post0".into()),
                    content.clone(),
                );
                format!(
                    r#"(assert (cmd:p{cmd_id} :table/edit-cell! {{:cell cell:post0 :content "{content}"}}))"#
                )
            }
            5 => {
                // table/clear-cell! on a dedicated ephemeral cell that we then verify stays deleted!
                let cell = format!("cell:post_del_{step}");
                let setup_doc = format!(
                    r#"(assert ({cell} :table/create-cell! {{:sheet sh:post0 :at "B1" :content "bye" :time 1}}))"#
                );
                let d = &cluster.devices[r];
                let c0 = check_on(&analyzers[r], &d.branch, &setup_doc, &d.env).await?;
                ensure!(c0.refusals().next().is_none(), "refused {setup_doc}");
                let (tx, _) = stage(d.stack.transaction(), &analyzers[r], &c0, &d.env).await?;
                tx.commit().publish().perform(&d.env).await?;
                analyzers[r].applied(&c0);
                cluster.refresh(r).await?;
                post_deleted.push(("xyz.tonk.table.cell/content", cell.clone()));
                format!("(assert (cmd:p{cmd_id} :table/clear-cell! {{:cell {cell}}}))")
            }
            6 => {
                // table/resize-column! + resize-row!
                let w = format!("{}px", 100 + (step % 4) * 20);
                post_primary_expected.insert(
                    ("xyz.tonk.table.column/width", "col:post0".into()),
                    w.clone(),
                );
                format!(
                    r#"(assert (cmd:p{cmd_id} :table/resize-column! {{:column col:post0 :width "{w}"}}))"#
                )
            }
            7 => {
                // prose/edit!
                let txt = format!("Prose-{seed}-{step}");
                post_primary_expected.insert(
                    ("io.gozala.prose/content", "prose:post0".into()),
                    txt.clone(),
                );
                format!(
                    r#"(assert (cmd:p{cmd_id} :prose/edit! {{:subject prose:post0 :content "{txt}"}}))"#
                )
            }
            8 => {
                // tree-inspector/explore! + open! + close! in `:session`
                let root = format!("node:r{r}_post");
                session_expected[r].insert((":tree-inspector/started", root.clone()), "7.0".into());
                format!(
                    "(assert (cmd:p{cmd_id}a :tree-inspector/explore! {{:root {root} :time 7.0}}))
                     (assert (cmd:p{cmd_id}b :tree-inspector/open! {{:exploration {root} :node child:r{r}_1 :time 8.0}}))
                     (assert (cmd:p{cmd_id}c :tree-inspector/close! {{:exploration {root} :node child:r{r}_1 :time 9.0}}))"
                )
            }
            9 => {
                // version-control/comment-on! (reads real `:session/profile`)
                let body = format!("Comment-{seed}-{step}");
                let cmt = format!("cmt:post_r{r}");
                post_primary_expected.insert(
                    ("xyz.tonk.version-control.comment/body", cmt.clone()),
                    body.clone(),
                );
                format!(
                    r#"(assert ({cmt} :version-control/comment-on! {{:revision rev:post0 :body "{body}" :time 1.0}}))"#
                )
            }
            10 => {
                // :state/reported :in :channel -> :state/status :in :session
                let st = format!("st:r{r}_post");
                let val = format!("r{r}-sess-{step}");
                session_expected[r].insert((":state/status", st.clone()), format!("\"{val}\""));
                format!(r#"(assert ({st} :state/reported "{val}" :in :channel))"#)
            }
            _ => {
                // reopen one device from disk (durable primary survives, session resets)
                cluster.reopen(r).await?;
                session_expected[r].clear();
                continue;
            }
        };

        let d = &cluster.devices[r];
        let checked = check_on(&analyzers[r], &d.branch, &doc, &d.env).await?;
        if let Some(refused) = checked.refusals().next() {
            bail!(
                "post-migration command refused on dev{r}:\n{doc}\n{}",
                refused.message
            );
        }
        let (tx, _) = stage(d.stack.transaction(), &analyzers[r], &checked, &d.env).await?;
        tx.commit().publish().perform(&d.env).await?;
        analyzers[r].applied(&checked);
        cluster.refresh(r).await?;

        // Sync after primary single-writer mutations so expectations stay causally ordered.
        if matches!(op, 0..=7 | 9) {
            cluster.converge(Download::MinimalRanges).await?;
        }

        // Verify `:session` reads back locally and NEVER leaks to the other device!
        for idx in 0..2 {
            let dev = &cluster.devices[idx];
            let other = 1 - idx;
            let other_tag = format!("r{other}-sess-");
            for &attr in &[":state/status", ":tree-inspector/started"] {
                let q_sess = format!("(select (?e {attr} ?v :in :session))");
                let cs = check_on(&analyzers[idx], &dev.branch, &q_sess, &dev.env).await?;
                let rows_s: Vec<String> = answer(&dev.stack, &cs, &dev.env)
                    .await
                    .forms
                    .into_iter()
                    .next()
                    .context("form")?
                    .answered?
                    .iter()
                    .map(ToString::to_string)
                    .collect();
                for ((a, ent), want) in &session_expected[idx] {
                    if *a != attr {
                        continue;
                    }
                    ensure!(
                        rows_s.iter().any(|row| row.contains(ent)
                            && (row.contains(want) || row.contains(want.trim_end_matches(".0")))),
                        "POST-MIGRATION SESSION LOSS on dev{idx} step={step}: ({ent} {attr}) want={want} got={rows_s:?}"
                    );
                }
                let q_any = format!("(select (?e {attr} ?v :in _))");
                let ca = check_on(&analyzers[idx], &dev.branch, &q_any, &dev.env).await?;
                let rows_a: Vec<String> = answer(&dev.stack, &ca, &dev.env)
                    .await
                    .forms
                    .into_iter()
                    .next()
                    .context("form")?
                    .answered?
                    .iter()
                    .map(ToString::to_string)
                    .collect();
                for row in &rows_a {
                    ensure!(
                        !row.contains(&other_tag) && !row.contains(&format!(":r{other}_post")),
                        "POST-MIGRATION SESSION LEAK on dev{idx} step={step}: {row}"
                    );
                }
            }
        }
    }

    cluster.converge(Download::MinimalRanges).await?;

    // Check every post-migration primary edit & deletion on BOTH devices.
    for ((rel, ent), want) in &post_primary_expected {
        for idx in 0..2 {
            let facts = read_cell_facts(
                &cluster.devices[idx].branch,
                &cluster.devices[idx].env,
                &rel.parse()?,
                &ent.parse()?,
            )
            .await?;
            ensure!(
                facts.len() == 1 && facts[0].is == Value::String(want.clone()),
                "POST-MIGRATION PRIMARY LOSS on dev{idx}: ({ent} {rel}) want={want:?} got={facts:?}"
            );
        }
    }
    for (rel, ent) in &post_deleted {
        for idx in 0..2 {
            let facts = read_cell_facts(
                &cluster.devices[idx].branch,
                &cluster.devices[idx].env,
                &rel.parse()?,
                &ent.parse()?,
            )
            .await?;
            ensure!(
                facts.is_empty(),
                "POST-MIGRATION DELETION RESURRECTED on dev{idx}: ({ent} {rel}) got={facts:?}"
            );
        }
    }

    Ok(())
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug)]
enum Topology {
    /// Device A moves+converts & pushes; Device B (with offline 0.5 edits)
    /// moves+converts; both sync.
    OfflineBThenConvertThenSync,
    /// Device A moves+converts & pushes; Device B pulls first, then moves+converts;
    /// both sync.
    BPullsFirstThenMoves,
    /// Device A and Device B both move+convert apart, then sync after.
    BothMoveApartThenSync,
    /// Device A runs `migrate_storage` (storage move), closes & reopens from disk,
    /// then runs `tonk_migration::migrate`, pushes; B moves+converts & syncs.
    AClosedBetweenStorageMoveAndConvert,
    /// Device A runs `branch.migrate()` (Dialog rule+storage move), closes &
    /// reopens from disk, then runs `tonk_migration::migrate`.
    AClosedBetweenDialogMigrateAndConvert,
}

async fn run_csv_store_topology(
    store_name: &str,
    base_facts: &[CsvFact],
    is_profile: bool,
    topology: Topology,
    seed: u64,
    run_post_cmds: bool,
) -> Result<(ViewCheckSummary, Option<String>)> {
    let policies = tonk_policies()?;
    let lib_docs = if is_profile {
        profile_library_docs()
    } else {
        workspace_library_docs()
    };
    let lib_refs: Vec<&str> = lib_docs.iter().map(String::as_str).collect();
    let analyzer = Analyzer::new()?.with_policies(policies.clone());

    let (synced_edits, a_edits, b_edits, mut ledger) = build_pre_move_edits(is_profile)?;
    // Also add every original user fact from the store to the ledger so zero
    // pre-existing user data can be silently dropped!
    let mut user_counts: BTreeMap<(&Relation, &Entity), usize> = BTreeMap::new();
    for f in base_facts {
        if is_user_fact(f) {
            *user_counts.entry((&f.the, &f.of)).or_default() += 1;
        }
    }
    let mut extra_rels = Vec::new();
    for f in base_facts {
        if !is_user_fact(f) {
            continue;
        }
        extra_rels.push(f.the.to_string());
        if user_counts.get(&(&f.the, &f.of)).copied().unwrap_or(0) == 1 {
            ledger.present_one.push((
                f.the.clone(),
                f.of.clone(),
                f.is.clone(),
                format!("orig {store_name} {} {}", f.of, f.the),
            ));
        } else {
            ledger.present_many.push((
                f.the.clone(),
                f.of.clone(),
                f.is.clone(),
                format!("orig-many {store_name} {} {}", f.of, f.the),
            ));
        }
    }

    let mut cluster =
        TwoDeviceCluster::from_csv_facts(seed, base_facts, synced_edits, a_edits, b_edits).await?;

    // Both devices MUST require migration before any 0.6 write!
    for idx in 0..2 {
        let needs = cluster.devices[idx]
            .branch
            .needs_migration(&cluster.devices[idx].env)
            .await?;
        ensure!(
            needs,
            "{store_name} {topology:?}: dev{idx} should need migration"
        );
        // Confirm a 0.6 commit is refused with NeedsMigration before moving.
        let mut probe = Changes::new();
        probe.associate(
            "xyz.probe/check".parse()?,
            "probe:0".parse()?,
            Value::String("blocked".into()),
            Cardinality::One,
        );
        let refused = cluster.devices[idx]
            .branch
            .transaction()
            .assert(probe)
            .commit()
            .publish()
            .perform(&cluster.devices[idx].env)
            .await;
        ensure!(
            matches!(refused, Err(CommitError::NeedsMigration(_))),
            "{store_name} {topology:?}: dev{idx} allowed write before migration: {refused:?}"
        );
    }

    let pre_space_a = space(&cluster.devices[0].branch, &cluster.devices[0].env)
        .await
        .map_err(|e| anyhow::anyhow!("space(dev0): {e}"))?;

    let mut note: Option<String> = None;
    let report_a: Report = match topology {
        Topology::OfflineBThenConvertThenSync => {
            let rep_a = migrate(
                &cluster.devices[0].branch,
                &lib_refs,
                &analyzer,
                &cluster.devices[0].env,
            )
            .await?
            .context("dev0 expected migration report")?;
            cluster.refresh(0).await?;
            // Second run writes nothing.
            let head_a = cluster.devices[0].branch.revision();
            let again_a = migrate(
                &cluster.devices[0].branch,
                &lib_refs,
                &analyzer,
                &cluster.devices[0].env,
            )
            .await?;
            ensure!(
                again_a.is_none() && cluster.devices[0].branch.revision() == head_a,
                "second migrate moved head on dev0"
            );
            cluster.push(0).await?;

            // Device B converts its offline-edited 0.5 branch, then both sync.
            let _rep_b = migrate(
                &cluster.devices[1].branch,
                &lib_refs,
                &analyzer,
                &cluster.devices[1].env,
            )
            .await?
            .context("dev1 expected migration report")?;
            cluster.refresh(1).await?;
            cluster.converge(Download::MinimalRanges).await?;
            // Check if either needs migration again after merging two migrated heads.
            for idx in 0..2 {
                if cluster.devices[idx]
                    .branch
                    .needs_migration(&cluster.devices[idx].env)
                    .await?
                {
                    let _ = migrate(
                        &cluster.devices[idx].branch,
                        &lib_refs,
                        &analyzer,
                        &cluster.devices[idx].env,
                    )
                    .await?;
                    cluster.refresh(idx).await?;
                }
            }
            cluster.converge(Download::MinimalRanges).await?;
            rep_a
        }
        Topology::BPullsFirstThenMoves => {
            let rep_a = migrate(
                &cluster.devices[0].branch,
                &lib_refs,
                &analyzer,
                &cluster.devices[0].env,
            )
            .await?
            .context("dev0 expected migration report")?;
            cluster.refresh(0).await?;
            cluster.push(0).await?;

            // Device B (still 0.5 with offline edits!) pulls A's migrated head FIRST,
            // then migrates if needed.
            cluster.pull(1, Download::MinimalRanges).await?;
            let b_needs = cluster.devices[1]
                .branch
                .needs_migration(&cluster.devices[1].env)
                .await?;
            if b_needs {
                let _ = migrate(
                    &cluster.devices[1].branch,
                    &lib_refs,
                    &analyzer,
                    &cluster.devices[1].env,
                )
                .await?;
                cluster.refresh(1).await?;
            }
            cluster.converge(Download::MinimalRanges).await?;
            rep_a
        }
        Topology::BothMoveApartThenSync => {
            let rep_a = migrate(
                &cluster.devices[0].branch,
                &lib_refs,
                &analyzer,
                &cluster.devices[0].env,
            )
            .await?
            .context("dev0 expected migration report")?;
            cluster.refresh(0).await?;
            let _rep_b = migrate(
                &cluster.devices[1].branch,
                &lib_refs,
                &analyzer,
                &cluster.devices[1].env,
            )
            .await?
            .context("dev1 expected migration report")?;
            cluster.refresh(1).await?;
            cluster.converge(Download::MinimalRanges).await?;
            for idx in 0..2 {
                ensure!(
                    migrate(
                        &cluster.devices[idx].branch,
                        &lib_refs,
                        &analyzer,
                        &cluster.devices[idx].env
                    )
                    .await?
                    .is_none(),
                    "second migrate after converge was not None on dev{idx}"
                );
            }
            rep_a
        }
        Topology::AClosedBetweenStorageMoveAndConvert => {
            // Device A moves storage encoding (`migrate_storage`), closes & reopens from disk,
            // THEN runs `tonk_migration::migrate`.
            let moved = cluster.devices[0]
                .branch
                .migrate_storage()
                .perform(&cluster.devices[0].env)
                .await?;
            ensure!(moved.is_some(), "migrate_storage did nothing on dev0");
            cluster.refresh(0).await?;
            cluster.reopen(0).await?;
            ensure!(
                cluster.devices[0]
                    .branch
                    .needs_migration(&cluster.devices[0].env)
                    .await?,
                "dev0 after migrate_storage+reopen must still need rule/tonk migration"
            );
            let rep_a = migrate(
                &cluster.devices[0].branch,
                &lib_refs,
                &analyzer,
                &cluster.devices[0].env,
            )
            .await?
            .context("dev0 expected migration report after migrate_storage+reopen")?;
            cluster.refresh(0).await?;
            cluster.push(0).await?;
            let _ = migrate(
                &cluster.devices[1].branch,
                &lib_refs,
                &analyzer,
                &cluster.devices[1].env,
            )
            .await?;
            cluster.refresh(1).await?;
            cluster.converge(Download::MinimalRanges).await?;
            rep_a
        }
        Topology::AClosedBetweenDialogMigrateAndConvert => {
            // Device A runs Dialog's full `branch.migrate()`, closes & reopens from disk,
            // THEN calls `tonk_migration::migrate`.
            let _migrated = cluster.devices[0]
                .branch
                .migrate()
                .perform(&cluster.devices[0].env)
                .await?;
            cluster.refresh(0).await?;
            cluster.reopen(0).await?;
            let maybe_rep = migrate(
                &cluster.devices[0].branch,
                &lib_refs,
                &analyzer,
                &cluster.devices[0].env,
            )
            .await?;
            match maybe_rep {
                None => {
                    // Record clearly that `tonk_migration::migrate` returned `Ok(None)`
                    // after `branch.migrate()` + reopen, leaving tonk conversion unrun!
                    note = Some(
                        "after branch.migrate() + reopen, needs_migration()=false so tonk_migration::migrate() returned Ok(None) without converting views/concepts/library".to_string(),
                    );
                    // Still sync with B (which also runs branch.migrate) and verify NO user data was lost!
                    cluster.push(0).await?;
                    let _ = cluster.devices[1]
                        .branch
                        .migrate()
                        .perform(&cluster.devices[1].env)
                        .await?;
                    cluster.refresh(1).await?;
                    cluster.converge(Download::MinimalRanges).await?;
                    verify_ledger_and_agreement(
                        &cluster,
                        &ledger,
                        &extra_rels,
                        &format!("{store_name} {topology:?}"),
                    )
                    .await?;
                    return Ok((ViewCheckSummary::default(), note));
                }
                Some(rep_a) => {
                    cluster.refresh(0).await?;
                    cluster.push(0).await?;
                    let _ = migrate(
                        &cluster.devices[1].branch,
                        &lib_refs,
                        &analyzer,
                        &cluster.devices[1].env,
                    )
                    .await?;
                    cluster.refresh(1).await?;
                    cluster.converge(Download::MinimalRanges).await?;
                    rep_a
                }
            }
        }
    };

    verify_ledger_and_agreement(
        &cluster,
        &ledger,
        &extra_rels,
        &format!("{store_name} {topology:?}"),
    )
    .await?;

    let view_summary =
        verify_all_views(&cluster, &pre_space_a, &report_a, &lib_refs, &policies).await?;
    ensure!(
        view_summary.draw_errors.is_empty(),
        "{store_name} {topology:?}: view draw errors: {:?}",
        view_summary.draw_errors
    );

    if run_post_cmds {
        run_post_migration_library_commands(
            &mut cluster,
            is_profile,
            &lib_refs,
            &policies,
            seed,
            14,
        )
        .await?;
        // Re-verify original pre-move edits & deletions still hold AFTER randomized post-migration commands!
        verify_ledger_and_agreement(
            &cluster,
            &ledger,
            &extra_rels,
            &format!("{store_name} {topology:?} after-post-cmds"),
        )
        .await?;
    }

    Ok((view_summary, note))
}

/// Calibration: prove our verifier catches BOTH a planted missing edit AND a
/// planted resurrected deletion before trusting any clean result.
#[test]
fn calibration_planted_fault_caught() -> Result<()> {
    run_async(calibration_planted_fault_caught_inner())
}

async fn calibration_planted_fault_caught_inner() -> Result<()> {
    let core_facts = parse_store_csv(include_str!("fixtures/stores-0.5.0/core.csv"))?;
    let mut facts = core_facts;
    facts.extend(parse_store_csv(include_str!(
        "fixtures/stores-0.5.0/views/002.csv"
    ))?);

    // 1. Planted missing edit: omit B's offline `cell:m0` edit from `b_edits`,
    //    while keeping it in the expected ledger -> verifier MUST FAIL!
    {
        let (synced, a_edits, _b_edits, ledger) = build_pre_move_edits(false)?;
        // Leave out B's offline edits on purpose (planted loss!).
        let planted_empty_b = Changes::new();
        let cluster =
            TwoDeviceCluster::from_csv_facts(777, &facts, synced, a_edits, planted_empty_b).await?;
        let policies = tonk_policies()?;
        let lib_docs = workspace_library_docs();
        let lib_refs: Vec<&str> = lib_docs.iter().map(String::as_str).collect();
        let analyzer = Analyzer::new()?.with_policies(policies);
        migrate(
            &cluster.devices[0].branch,
            &lib_refs,
            &analyzer,
            &cluster.devices[0].env,
        )
        .await?;
        cluster.refresh(0).await?;
        cluster.push(0).await?;
        migrate(
            &cluster.devices[1].branch,
            &lib_refs,
            &analyzer,
            &cluster.devices[1].env,
        )
        .await?;
        cluster.refresh(1).await?;
        cluster.converge(Download::MinimalRanges).await?;

        let err = verify_ledger_and_agreement(&cluster, &ledger, &[], "planted-missing-edit")
            .await
            .expect_err("checker MUST fail when a person's edit is omitted!");
        println!("[calibration] planted missing edit caught: {err}");
        ensure!(
            err.to_string().contains("EDIT LOSS/DUPLICATE"),
            "unexpected error for planted missing edit: {err}"
        );
    }

    // 2. Planted resurrected deletion: after clean migration, re-assert `iss:del_a`
    //    on device 0 and converge -> verifier MUST FAIL!
    {
        let (synced, a_edits, b_edits, ledger) = build_pre_move_edits(false)?;
        let cluster =
            TwoDeviceCluster::from_csv_facts(778, &facts, synced, a_edits, b_edits).await?;
        let policies = tonk_policies()?;
        let lib_docs = workspace_library_docs();
        let lib_refs: Vec<&str> = lib_docs.iter().map(String::as_str).collect();
        let analyzer = Analyzer::new()?.with_policies(policies);
        migrate(
            &cluster.devices[0].branch,
            &lib_refs,
            &analyzer,
            &cluster.devices[0].env,
        )
        .await?;
        cluster.refresh(0).await?;
        cluster.push(0).await?;
        migrate(
            &cluster.devices[1].branch,
            &lib_refs,
            &analyzer,
            &cluster.devices[1].env,
        )
        .await?;
        cluster.refresh(1).await?;
        cluster.converge(Download::MinimalRanges).await?;

        // Sanity: clean state passes.
        verify_ledger_and_agreement(&cluster, &ledger, &[], "clean-before-plant").await?;

        // Plant a resurrected deleted fact!
        let mut resurrect = Changes::new();
        resurrect.associate(
            "io.gozala.issue/title".parse()?,
            "iss:del_a".parse()?,
            Value::String("Delete on A".into()),
            Cardinality::One,
        );
        cluster.devices[0]
            .branch
            .transaction()
            .assert(resurrect)
            .commit()
            .publish()
            .perform(&cluster.devices[0].env)
            .await?;
        cluster.refresh(0).await?;
        cluster.converge(Download::MinimalRanges).await?;

        let err = verify_ledger_and_agreement(&cluster, &ledger, &[], "planted-resurrection")
            .await
            .expect_err("checker MUST fail when a deleted fact comes back!");
        println!("[calibration] planted resurrected deletion caught: {err}");
        ensure!(
            err.to_string().contains("DELETED FACT RESURRECTED"),
            "unexpected error for planted resurrection: {err}"
        );
    }

    Ok(())
}

/// Real binary 0.5 disk stores:
/// 1. `tests/stores/garden.json.zst` (real tonk 0.9.5 / dialog 0.5.0 store with
///    `before` and `main` branches; `main` has tonk 0.9.5's real late 0.5 edit `p:3`).
/// 2. `tests/fixtures/stores-0.6.17/written.tar.xz` (real tonk v0.6.17 store with
///    pre-0.9.5 rule format).
#[test]
fn test_binary_stores_four_topologies() -> Result<()> {
    run_async(test_binary_stores_four_topologies_inner())
}

async fn test_binary_stores_four_topologies_inner() -> Result<()> {
    let policies = tonk_policies()?;
    let lib_docs = workspace_library_docs();
    let lib_refs: Vec<&str> = lib_docs.iter().map(String::as_str).collect();
    let analyzer = Analyzer::new()?.with_policies(policies.clone());

    // Part 1: Real tonk 0.9.5 binary store (`garden.json.zst`) across two devices
    // (`dev_a` starts from `before`, `dev_b` starts from `main` with late 0.5 edit `p:3`!).
    for scenario in [
        "offline_b_then_sync",
        "b_pulls_first",
        "both_apart",
        "a_reopen_after_rekey",
        "a_reopen_after_dialog_migrate",
    ] {
        let root = tempfile::tempdir()?;
        let mut unpacked = Vec::new();
        let mut packed = ruzstd::decoding::StreamingDecoder::new(GARDEN_ZST)?;
        io::copy(&mut packed, &mut unpacked)?;
        let files: BTreeMap<String, String> = serde_json::from_slice(&unpacked)?;
        for (path, held) in files {
            let bytes: Vec<u8> = (0..held.len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&held[at..at + 2], 16))
                .collect::<Result<_, _>>()?;
            let dst = root.path().join(path);
            fs::create_dir_all(dst.parent().context("parent")?)?;
            fs::write(dst, bytes)?;
        }
        let open_garden = |path: &Path| {
            let base = Directory::At(path.to_string_lossy().into_owned());
            async move {
                let cred = OpenCredential::open("peer")
                    .at(base.clone())
                    .perform(&CredentialStore::<NativeSpace>::default())
                    .await?;
                let peer = Peer::new(cred.clone())
                    .at(Location::new(base.clone(), "peer"))
                    .with(Storage::<NativeSpace>::default().owned_by(test_system().await.did()))
                    .space(test_state(&cred.did()))
                    .grant(test_grant().await)
                    .base(base)
                    .await?;
                let env = peer
                    .session(b"test")
                    .space(peer.state())
                    .allow(Subject::any())
                    .await?;
                let repo = peer.space("moved").open().perform(&env).await?;
                Ok::<_, anyhow::Error>((repo, env))
            }
        };

        let (repo, env) = open_garden(root.path()).await?;
        let before = repo
            .branch("restore-4-37cac9046cc325e3")
            .open()
            .perform(&env)
            .await?;
        let late = repo.branch("main").open().perform(&env).await?;
        let dev_a = repo.branch("dev_a").open().perform(&env).await?;
        dev_a
            .reset(before.revision().context("before rev")?)
            .perform(&env)
            .await?;
        dev_a.refresh(&env).await?;
        let dev_b = repo.branch("dev_b").open().perform(&env).await?;
        dev_b
            .reset(late.revision().context("late rev")?)
            .perform(&env)
            .await?;
        dev_b.refresh(&env).await?;

        let mut note = String::new();
        match scenario {
            "offline_b_then_sync" => {
                migrate(&dev_a, &lib_refs, &analyzer, &env)
                    .await?
                    .context("a rep")?;
                dev_a.refresh(&env).await?;
                migrate(&dev_b, &lib_refs, &analyzer, &env)
                    .await?
                    .context("b rep")?;
                dev_b.refresh(&env).await?;
                dev_a
                    .pull(Download::MinimalRanges)
                    .from(&dev_b)
                    .perform(&env)
                    .await?;
                dev_a.refresh(&env).await?;
                dev_b
                    .pull(Download::MinimalRanges)
                    .from(&dev_a)
                    .perform(&env)
                    .await?;
                dev_b.refresh(&env).await?;
            }
            "b_pulls_first" => {
                migrate(&dev_a, &lib_refs, &analyzer, &env)
                    .await?
                    .context("a rep")?;
                dev_a.refresh(&env).await?;
                dev_b
                    .pull(Download::MinimalRanges)
                    .from(&dev_a)
                    .perform(&env)
                    .await?;
                dev_b.refresh(&env).await?;
                if dev_b.needs_migration(&env).await? {
                    migrate(&dev_b, &lib_refs, &analyzer, &env).await?;
                    dev_b.refresh(&env).await?;
                }
                dev_a
                    .pull(Download::MinimalRanges)
                    .from(&dev_b)
                    .perform(&env)
                    .await?;
                dev_a.refresh(&env).await?;
            }
            "both_apart" => {
                migrate(&dev_a, &lib_refs, &analyzer, &env)
                    .await?
                    .context("a rep")?;
                migrate(&dev_b, &lib_refs, &analyzer, &env)
                    .await?
                    .context("b rep")?;
                dev_a.refresh(&env).await?;
                dev_b.refresh(&env).await?;
                dev_a
                    .pull(Download::MinimalRanges)
                    .from(&dev_b)
                    .perform(&env)
                    .await?;
                dev_b
                    .pull(Download::MinimalRanges)
                    .from(&dev_a)
                    .perform(&env)
                    .await?;
                dev_a.refresh(&env).await?;
                dev_b.refresh(&env).await?;
            }
            "a_reopen_after_rekey" => {
                dev_a.migrate_storage().perform(&env).await?;
                dev_a.refresh(&env).await?;
                drop((dev_a, dev_b, before, late, repo, env));
                let (repo, env) = open_garden(root.path()).await?;
                let dev_a = repo.branch("dev_a").open().perform(&env).await?;
                let dev_b = repo.branch("dev_b").open().perform(&env).await?;
                ensure!(
                    dev_a.needs_migration(&env).await?,
                    "garden dev_a should still need migration after migrate_storage+reopen"
                );
                migrate(&dev_a, &lib_refs, &analyzer, &env)
                    .await?
                    .context("a rep after reopen")?;
                migrate(&dev_b, &lib_refs, &analyzer, &env)
                    .await?
                    .context("b rep")?;
                dev_a.refresh(&env).await?;
                dev_b.refresh(&env).await?;
                dev_a
                    .pull(Download::MinimalRanges)
                    .from(&dev_b)
                    .perform(&env)
                    .await?;
                dev_b
                    .pull(Download::MinimalRanges)
                    .from(&dev_a)
                    .perform(&env)
                    .await?;
                dev_a.refresh(&env).await?;
                dev_b.refresh(&env).await?;
                let pets_a = read_relation_sorted(&dev_a, &env, "xyz.pets.pet/name").await?;
                let pets_b = read_relation_sorted(&dev_b, &env, "xyz.pets.pet/name").await?;
                ensure!(
                    pets_a == pets_b && pets_a.len() == 3,
                    "garden {scenario}: pets_a={pets_a:?} pets_b={pets_b:?}"
                );
                println!("[garden.json.zst] {scenario}: OK (pets={pets_a:?})");
                continue;
            }
            "a_reopen_after_dialog_migrate" => {
                dev_a.migrate().perform(&env).await?;
                dev_a.refresh(&env).await?;
                drop((dev_a, dev_b, before, late, repo, env));
                let (repo, env) = open_garden(root.path()).await?;
                let dev_a = repo.branch("dev_a").open().perform(&env).await?;
                let rep = migrate(&dev_a, &lib_refs, &analyzer, &env).await?;
                note = format!(
                    "tonk_migration::migrate after branch.migrate()+reopen returned is_some={}",
                    rep.is_some()
                );
                let pets_a = read_relation_sorted(&dev_a, &env, "xyz.pets.pet/name").await?;
                println!("[garden.json.zst] {scenario}: {note} (pets={pets_a:?})");
                continue;
            }
            _ => unreachable!(),
        }

        // Verify all 3 pets (including late 0.5 edit `p:3` Cat!), bowls, mood rule, and `:pets/feed!` command!
        let pets_a = read_relation_sorted(&dev_a, &env, "xyz.pets.pet/name").await?;
        let pets_b = read_relation_sorted(&dev_b, &env, "xyz.pets.pet/name").await?;
        ensure!(
            pets_a == pets_b && pets_a.len() == 3,
            "garden {scenario}: expected 3 pets on both, a={pets_a:?} b={pets_b:?}"
        );
        // Run `:pets/feed!` on dev_a, pull to dev_b, check both see updated meals & mood!
        let mut an = analyzer.clone();
        for text in &lib_refs {
            let c = check(&an, &dev_a, text, &env).await?;
            an.applied(&c);
        }
        let feed = check_on(
            &an,
            &dev_a,
            r#"(:pets/feed! {:bowl b:2 :food "fish"})"#,
            &env,
        )
        .await?;
        ensure!(
            feed.refusals().next().is_none(),
            "garden {scenario}: :pets/feed! refused: {:?}",
            feed.refusals().collect::<Vec<_>>()
        );
        let stack_a = dev_a.stack().perform(&env).await?;
        let (tx, _) = stage(stack_a.transaction(), &an, &feed, &env).await?;
        tx.commit().publish().perform(&env).await?;
        dev_a.refresh(&env).await?;
        dev_b
            .pull(Download::MinimalRanges)
            .from(&dev_a)
            .perform(&env)
            .await?;
        dev_b.refresh(&env).await?;

        let meals_a = read_relation_sorted(&dev_a, &env, "xyz.pets.bowl/meals").await?;
        let meals_b = read_relation_sorted(&dev_b, &env, "xyz.pets.bowl/meals").await?;
        ensure!(
            meals_a == meals_b && meals_a.iter().any(|r| r.contains("b:2") && r.contains("6")),
            "garden {scenario}: :pets/feed! did not update b:2 meals to 6: a={meals_a:?} b={meals_b:?}"
        );
        println!("[garden.json.zst] {scenario}: OK (pets=3, :pets/feed! worked, agreed) {note}");
    }

    // Part 2: Real tonk v0.6.17 binary disk store (`fixtures/stores-0.6.17/written.tar.xz`)
    // across ALL 5 two-device topologies!
    {
        let tar_path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/stores-0.6.17/written.tar.xz");
        let unpacked_root = tempfile::tempdir()?;
        let status = Command::new("tar")
            .args([
                "-xJf",
                &tar_path.to_string_lossy(),
                "-C",
                &unpacked_root.path().to_string_lossy(),
            ])
            .status()
            .context("run tar -xJf on written.tar.xz")?;
        ensure!(status.success(), "tar failed on written.tar.xz");

        for scenario in [
            "offline_b_then_sync",
            "b_pulls_first",
            "both_apart",
            "a_reopen_after_rekey",
            "a_reopen_after_dialog_migrate",
        ] {
            let root = tempfile::tempdir()?;
            let remote_dir = tempfile::tempdir()?;
            let remote_location = Location::new(
                Directory::At(remote_dir.path().to_string_lossy().into_owned()),
                format!("remote-v0617-{scenario}"),
            );
            let remote_address = SiteAddress::Fs(FsAddress::new(remote_location.clone()));
            let remote_did: Did = "did:web:origin.test".parse()?;

            let home_a = root.path().join("dev_a");
            let home_b = root.path().join("dev_b");
            let (env_a, peer_a) = open_fs_peer(&Seed::new(6170), &home_a).await?;
            let (env_b, peer_b) = open_fs_peer(&Seed::new(6171), &home_b).await?;

            let source = peer_a
                .space(format!("src-617-{scenario}"))
                .create()
                .perform(&env_a)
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

            for (env, peer) in [(&env_a, &peer_a), (&env_b, &peer_b)] {
                let grant = source
                    .access()
                    .claim(&source)
                    .delegate(peer.did())
                    .perform(&env_a)
                    .await?;
                peer.access().save(grant).perform(env).await?;
                contact(&remote_did)
                    .add_address(remote_address.clone())
                    .name("origin")
                    .perform(env)
                    .await?;
            }

            copy_dir_recursive(&unpacked_root.path().join("main"), &home_a.join("moved"))?;
            copy_dir_recursive(&unpacked_root.path().join("main"), &home_b.join("moved"))?;

            let origin_a = contact("origin")
                .connect()
                .repository(source_did.clone())
                .open()
                .perform(&env_a)
                .await?;
            let origin_b = contact("origin")
                .connect()
                .repository(source_did.clone())
                .open()
                .perform(&env_b)
                .await?;
            let repo_a = peer_a.space("moved").open().perform(&env_a).await?;
            let repo_b = peer_b.space("moved").open().perform(&env_b).await?;
            let branch_a = repo_a.branch("main").open().perform(&env_a).await?;
            let branch_b = repo_b.branch("main").open().perform(&env_b).await?;
            branch_a
                .set_upstream(origin_a.branch("main").open().perform(&env_a).await?)
                .perform(&env_a)
                .await?;
            branch_b
                .set_upstream(origin_b.branch("main").open().perform(&env_b).await?)
                .perform(&env_b)
                .await?;

            let pre_titles = read_relation_sorted(&branch_a, &env_a, "my.item/title").await?;
            ensure!(pre_titles.len() == 3, "v0.6.17 expected 3 my.item/title");

            match scenario {
                "offline_b_then_sync" => {
                    migrate(&branch_a, &lib_refs, &analyzer, &env_a)
                        .await?
                        .context("v0617 a rep")?;
                    branch_a.refresh(&env_a).await?;
                    branch_a.push().perform(&env_a).await?;
                    migrate(&branch_b, &lib_refs, &analyzer, &env_b)
                        .await?
                        .context("v0617 b rep")?;
                    branch_b.refresh(&env_b).await?;
                    branch_b
                        .pull(Download::MinimalRanges)
                        .perform(&env_b)
                        .await?;
                    branch_b.refresh(&env_b).await?;
                    branch_b.push().perform(&env_b).await?;
                    branch_a
                        .pull(Download::MinimalRanges)
                        .perform(&env_a)
                        .await?;
                    branch_a.refresh(&env_a).await?;
                }
                "b_pulls_first" => {
                    migrate(&branch_a, &lib_refs, &analyzer, &env_a)
                        .await?
                        .context("v0617 a rep")?;
                    branch_a.refresh(&env_a).await?;
                    branch_a.push().perform(&env_a).await?;
                    branch_b
                        .pull(Download::MinimalRanges)
                        .perform(&env_b)
                        .await?;
                    branch_b.refresh(&env_b).await?;
                    if branch_b.needs_migration(&env_b).await? {
                        migrate(&branch_b, &lib_refs, &analyzer, &env_b).await?;
                        branch_b.refresh(&env_b).await?;
                    }
                    let _ = branch_b.push().perform(&env_b).await;
                    branch_a
                        .pull(Download::MinimalRanges)
                        .perform(&env_a)
                        .await?;
                    branch_a.refresh(&env_a).await?;
                }
                "both_apart" => {
                    migrate(&branch_a, &lib_refs, &analyzer, &env_a)
                        .await?
                        .context("v0617 a rep")?;
                    migrate(&branch_b, &lib_refs, &analyzer, &env_b)
                        .await?
                        .context("v0617 b rep")?;
                    branch_a.refresh(&env_a).await?;
                    branch_b.refresh(&env_b).await?;
                    branch_a.push().perform(&env_a).await?;
                    branch_b
                        .pull(Download::MinimalRanges)
                        .perform(&env_b)
                        .await?;
                    branch_b.refresh(&env_b).await?;
                    branch_b.push().perform(&env_b).await?;
                    branch_a
                        .pull(Download::MinimalRanges)
                        .perform(&env_a)
                        .await?;
                    branch_a.refresh(&env_a).await?;
                }
                "a_reopen_after_rekey" => {
                    branch_a.migrate_storage().perform(&env_a).await?;
                    branch_a.refresh(&env_a).await?;
                    drop((branch_a, repo_a, origin_a, peer_a, env_a));
                    let (env_a, peer_a) = open_fs_peer(&Seed::new(6170), &home_a).await?;
                    let _origin_a = contact("origin")
                        .connect()
                        .repository(source_did.clone())
                        .open()
                        .perform(&env_a)
                        .await?;
                    let repo_a = peer_a.space("moved").open().perform(&env_a).await?;
                    let branch_a = repo_a.branch("main").open().perform(&env_a).await?;
                    ensure!(
                        branch_a.needs_migration(&env_a).await?,
                        "v0.6.17 dev_a should still need rule/tonk migration after migrate_storage+reopen"
                    );
                    migrate(&branch_a, &lib_refs, &analyzer, &env_a)
                        .await?
                        .context("v0617 a rep after rekey+reopen")?;
                    branch_a.refresh(&env_a).await?;
                    let post_a = read_relation_sorted(&branch_a, &env_a, "my.item/title").await?;
                    ensure!(
                        post_a == pre_titles,
                        "v0.6.17 {scenario}: lost titles {post_a:?}"
                    );
                    println!(
                        "[stores-0.6.17/written.tar.xz] {scenario}: OK (titles=3 preserved, needs_migration stayed true after rekey+reopen)"
                    );
                    continue;
                }
                "a_reopen_after_dialog_migrate" => {
                    branch_a.migrate().perform(&env_a).await?;
                    branch_a.refresh(&env_a).await?;
                    drop((branch_a, repo_a, origin_a, peer_a, env_a));
                    let (env_a, peer_a) = open_fs_peer(&Seed::new(6170), &home_a).await?;
                    let repo_a = peer_a.space("moved").open().perform(&env_a).await?;
                    let branch_a = repo_a.branch("main").open().perform(&env_a).await?;
                    let rep = migrate(&branch_a, &lib_refs, &analyzer, &env_a).await?;
                    let post_a = read_relation_sorted(&branch_a, &env_a, "my.item/title").await?;
                    ensure!(
                        post_a == pre_titles,
                        "v0.6.17 {scenario}: lost titles {post_a:?}"
                    );
                    println!(
                        "[stores-0.6.17/written.tar.xz] {scenario}: tonk_migration::migrate after branch.migrate()+reopen returned is_some={} (titles=3 preserved)",
                        rep.is_some()
                    );
                    continue;
                }
                _ => unreachable!(),
            }

            let post_a = read_relation_sorted(&branch_a, &env_a, "my.item/title").await?;
            let post_b = read_relation_sorted(&branch_b, &env_b, "my.item/title").await?;
            ensure!(
                post_a == pre_titles && post_a == post_b,
                "v0.6.17 {scenario}: titles mismatch pre={pre_titles:?} a={post_a:?} b={post_b:?}"
            );
            let rules_a = read_relation_sorted(&branch_a, &env_a, "dialog.rule/source").await?;
            let rules_b = read_relation_sorted(&branch_b, &env_b, "dialog.rule/source").await?;
            ensure!(rules_a == rules_b, "v0.6.17 {scenario}: rules disagree");
            println!("[stores-0.6.17/written.tar.xz] {scenario}: OK (titles=3, rules agreed)");
        }
    }

    Ok(())
}

/// Run ALL 39 view stores from `stores-0.5.0/views/*.csv` plus `core.csv`,
/// `library.csv`, `profile.csv`, `stores-0.6.17/written.csv`, and
/// `stores-0.6.17/opened-by-0.9.5.csv` across all migration topologies,
/// collecting a complete per-store report table before failing on any loss.
#[test]
fn test_all_39_view_stores_and_base_stores() -> Result<()> {
    run_async(test_all_39_view_stores_and_base_stores_inner())
}

async fn test_all_39_view_stores_and_base_stores_inner() -> Result<()> {
    let base_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let core_facts = parse_store_csv(&fs::read_to_string(base_dir.join("stores-0.5.0/core.csv"))?)?;

    // Collect every store to test: (name, facts, is_profile).
    let mut stores: Vec<(String, Vec<CsvFact>, bool)> = vec![
        ("stores-0.5.0/core.csv".into(), core_facts.clone(), false),
        (
            "stores-0.5.0/library.csv".into(),
            parse_store_csv(&fs::read_to_string(
                base_dir.join("stores-0.5.0/library.csv"),
            )?)?,
            false,
        ),
        (
            "stores-0.5.0/profile.csv".into(),
            parse_store_csv(&fs::read_to_string(
                base_dir.join("stores-0.5.0/profile.csv"),
            )?)?,
            true,
        ),
        (
            "stores-0.6.17/written.csv".into(),
            parse_store_csv(&fs::read_to_string(
                base_dir.join("stores-0.6.17/written.csv"),
            )?)?,
            false,
        ),
        (
            "stores-0.6.17/opened-by-0.9.5.csv".into(),
            parse_store_csv(&fs::read_to_string(
                base_dir.join("stores-0.6.17/opened-by-0.9.5.csv"),
            )?)?,
            false,
        ),
    ];

    let mut view_paths: Vec<PathBuf> = fs::read_dir(base_dir.join("stores-0.5.0/views"))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|e| e == "csv"))
        .collect();
    view_paths.sort();
    ensure!(
        view_paths.len() == 39,
        "expected 39 view stores, found {}",
        view_paths.len()
    );
    for path in view_paths {
        let fname = path.file_name().unwrap().to_string_lossy().into_owned();
        let mut combined = core_facts.clone();
        combined.extend(parse_store_csv(&fs::read_to_string(&path)?)?);
        stores.push((format!("views/{fname}"), combined, false));
    }

    let filter = std::env::var("STORE_FILTER").ok();
    let base_seed = env_u64("FUZZ_SEED", 2503);

    println!(
        "\n| Store | T1 (offline B + post-cmds) | T2 (B pulls 1st) | T3 (apart) | T4b (migrate+reopen) | Views drawn | Views kept | Notes |"
    );
    println!("|---|---|---|---|---|---|---|---|");

    let mut hard_failures: Vec<String> = Vec::new();
    let mut t4b_notes: Vec<String> = Vec::new();

    for (idx, (name, facts, is_profile)) in stores.iter().enumerate() {
        if let Some(f) = &filter
            && !name.contains(f.as_str())
        {
            continue;
        }
        let seed = base_seed + (idx as u64) * 10;

        let t1 = run_csv_store_topology(
            name,
            facts,
            *is_profile,
            Topology::OfflineBThenConvertThenSync,
            seed + 1,
            true,
        )
        .await;
        let t2 = run_csv_store_topology(
            name,
            facts,
            *is_profile,
            Topology::BPullsFirstThenMoves,
            seed + 2,
            false,
        )
        .await;
        let t3 = run_csv_store_topology(
            name,
            facts,
            *is_profile,
            Topology::BothMoveApartThenSync,
            seed + 3,
            false,
        )
        .await;
        let t4b = run_csv_store_topology(
            name,
            facts,
            *is_profile,
            Topology::AClosedBetweenDialogMigrateAndConvert,
            seed + 5,
            false,
        )
        .await;

        let fmt_res = |r: &Result<(ViewCheckSummary, Option<String>)>| match r {
            Ok(_) => "PASS".to_string(),
            Err(e) => format!("FAIL: {}", e.to_string().lines().next().unwrap_or("")),
        };

        let (drawn_str, kept_str) = match &t1 {
            Ok((vs, _)) => (
                format!("{} ({})", vs.drawn.len(), vs.drawn.join(", ")),
                format!("{} ({})", vs.kept.len(), vs.kept.join(", ")),
            ),
            Err(_) => ("-".into(), "-".into()),
        };

        let mut row_notes = Vec::new();
        for (tag, res) in [("T1", &t1), ("T2", &t2), ("T3", &t3), ("T4b", &t4b)] {
            match res {
                Ok((_, Some(n))) => {
                    row_notes.push(format!("{tag}: {n}"));
                    if tag == "T4b" {
                        t4b_notes.push(format!("{name}: {n}"));
                    }
                }
                Ok((_, None)) => {}
                Err(e) => {
                    hard_failures.push(format!("{name} {tag}: {e}"));
                }
            }
        }

        println!(
            "| `{name}` | {} | {} | {} | {} | {drawn_str} | {kept_str} | {} |",
            fmt_res(&t1),
            fmt_res(&t2),
            fmt_res(&t3),
            fmt_res(&t4b),
            row_notes.join("; ")
        );
    }

    println!(
        "\nSummary: {} hard failures, {} T4b skipped-conversion notes.",
        hard_failures.len(),
        t4b_notes.len()
    );
    if !hard_failures.is_empty() {
        println!("\n--- HARD FAILURES ---");
        for f in &hard_failures {
            println!("* {f}");
        }
        bail!("{} store/topology runs failed", hard_failures.len());
    }

    Ok(())
}

/// Minimal reproducer for the `views/067.csv` (`tonk:settings/ui`) view-draw
/// failure: a `view/html` containing an SVG mixed-case attribute (`:viewBox`)
/// is accepted and committed without error, then on a fresh `Analyzer` (after
/// reopen or on another device) `check_on` refuses to subscribe/draw it with:
/// `"viewBox" as an attribute of [:svg …]: an attribute's name is a keyword`.
#[test]
fn repro_svg_viewbox_stored_view_not_drawn() -> Result<()> {
    run_async(async {
        let root = tempfile::tempdir()?;
        let (env, peer) = open_fs_peer(&Seed::new(25031), root.path()).await?;
        let repo = peer.space("svg-repro").open().perform(&env).await?;
        let branch = repo.branch("main").open().perform(&env).await?;
        let policies = tonk_policies()?;

        // Step 1: define and commit a valid `view/html` with `:svg {:viewBox ...}`.
        let mut writer = Analyzer::new()?.with_policies(policies.clone());
        let doc = r#"
            (concept :app/page :the xyz.app/page :as text)
            (concept :app-view/ui :the xyz.app.view/ui :as {:html any})
            (view/html (?this :app-view/ui ?markup)
              (?this :app/page _)
              (?markup = [:div [:svg {:viewBox "0 0 100 100"} [:path {:d "M0 0"}]]]))
        "#;
        let checked = check(&writer, &branch, doc, &env).await?;
        ensure!(
            checked.refusals().next().is_none(),
            "write refused: {:?}",
            checked.refusals().collect::<Vec<_>>()
        );
        let stack = branch.stack().perform(&env).await?;
        let (tx, _) = stage(stack.transaction(), &writer, &checked, &env).await?;
        tx.commit().publish().perform(&env).await?;
        writer.applied(&checked);
        branch.refresh(&env).await?;

        // Step 2: on a fresh Analyzer (simulating reopen or a second device),
        // ask to draw the stored view.
        let reader = Analyzer::new()?.with_policies(policies);
        let asked = check_on(
            &reader,
            &branch,
            "(select (p:1 :app-view/ui {:html ?h}))",
            &env,
        )
        .await?;
        let subscribed = asked
            .steps()
            .iter()
            .any(|step| matches!(step, Step::Subscribed(_)));
        let diags: Vec<String> = asked
            .diagnostics()
            .iter()
            .map(|d| d.message.clone())
            .collect();
        println!("[repro_svg_viewbox] subscribed={subscribed}, diagnostics={diags:?}");
        ensure!(
            subscribed,
            "SVG view with :viewBox failed to subscribe on reload: diagnostics={diags:?}"
        );
        Ok(())
    })
}

/// Minimal reproducer for closing Device A between Dialog's `branch.migrate()`
/// and `tonk_migration::migrate`: once `branch.migrate()` commits and the
/// device reopens, `branch.needs_migration()` is `false` so
/// `tonk_migration::migrate()` returns `Ok(None)` without converting tonk's
/// views, concepts, commands, or replacing tonk's 0.5 library.
#[test]
fn repro_reopen_after_dialog_migrate_skips_tonk_conversion() -> Result<()> {
    run_async(async {
        let root = tempfile::tempdir()?;
        let mut unpacked = Vec::new();
        let mut packed = ruzstd::decoding::StreamingDecoder::new(GARDEN_ZST)?;
        io::copy(&mut packed, &mut unpacked)?;
        let files: BTreeMap<String, String> = serde_json::from_slice(&unpacked)?;
        for (path, held) in files {
            let bytes: Vec<u8> = (0..held.len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&held[at..at + 2], 16))
                .collect::<Result<_, _>>()?;
            let dst = root.path().join(path);
            fs::create_dir_all(dst.parent().context("parent")?)?;
            fs::write(dst, bytes)?;
        }

        let open_main = |path: &Path| {
            let base = Directory::At(path.to_string_lossy().into_owned());
            async move {
                let cred = OpenCredential::open("peer")
                    .at(base.clone())
                    .perform(&CredentialStore::<NativeSpace>::default())
                    .await?;
                let peer = Peer::new(cred.clone())
                    .at(Location::new(base.clone(), "peer"))
                    .with(Storage::<NativeSpace>::default().owned_by(test_system().await.did()))
                    .space(test_state(&cred.did()))
                    .grant(test_grant().await)
                    .base(base)
                    .await?;
                let env = peer
                    .session(b"test")
                    .space(peer.state())
                    .allow(Subject::any())
                    .await?;
                let repo = peer.space("moved").open().perform(&env).await?;
                let branch = repo.branch("main").open().perform(&env).await?;
                Ok::<_, anyhow::Error>((branch, env))
            }
        };

        // Step 1: Dialog moves the branch (`branch.migrate()`).
        let (branch, env) = open_main(root.path()).await?;
        branch.migrate().perform(&env).await?;
        branch.refresh(&env).await?;
        drop((branch, env));

        // Step 2: Reopen from disk and call `tonk_migration::migrate`.
        let (branch, env) = open_main(root.path()).await?;
        let policies = tonk_policies()?;
        let lib_docs = workspace_library_docs();
        let lib_refs: Vec<&str> = lib_docs.iter().map(String::as_str).collect();
        let analyzer = Analyzer::new()?.with_policies(policies);
        let report = migrate(&branch, &lib_refs, &analyzer, &env).await?;
        let converted = read_relation_sorted(&branch, &env, "xyz.tonk.migration/converted").await?;
        println!(
            "[repro_reopen_after_dialog_migrate] report.is_some()={}, converted_count={}",
            report.is_some(),
            converted.len()
        );
        ensure!(
            report.is_some() && !converted.is_empty(),
            "tonk_migration::migrate returned None after branch.migrate()+reopen, leaving tonk concepts/views/library unconverted"
        );
        Ok(())
    })
}
