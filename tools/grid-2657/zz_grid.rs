//! A grid of small spaces (#2657): 0.5.1 writes them, this release moves them.
//! `write` makes the spaces, `run` moves and syncs them and prints what each
//! device reads. What it should read is worked out in `grid.py`, not here.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{BufRead as _, BufReader, Write as _};
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, bail};
use dialog_capability::Subject;
use dialog_corpus::{Changes, Entity, Fact, Relation, Selector, Update as _, Value};
use dialog_credentials::key::{ExtractableKey as _, KeyExport};
use dialog_credentials::{Credential, Ed25519Signer, Extractable, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{onboard, test_grant, test_owned, test_state};
use dialog_peer::{Peer, Session};
use dialog_query::query::Output as _;
use dialog_query::{Any, ConceptQuery, DeductiveRule, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_repository::{
    Branch, ConnectedBranch, Download, Repository, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{NativeSpace, Storage};
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

#[path = "zz_ver/mod.rs"]
mod ver;

const REF: &str = "view/over";
// 0.5.1 lets nobody write `dialog.meta/`, so what a rule is called there is a
// fact an application writes of it.
const NAME: &str = "app.rule/name";
const COMMENT: &str = "app.rule/comment";
const DEVICES: [&str; 3] = ["A", "B", "C"];

fn root() -> PathBuf {
    PathBuf::from(std::env::var("GRID_AT").expect("GRID_AT"))
}

async fn key(seed: u8) -> Result<SignerCredential> {
    Ok(SignerCredential::from(Ed25519Signer::import(&[seed; 32]).await?))
}

fn text(is: &str) -> Value {
    Value::String(is.into())
}

fn entity(is: &str) -> Result<Value> {
    Ok(Value::Entity(is.parse()?))
}

fn say(value: &Value) -> String {
    match value {
        Value::Entity(is) => is.to_string(),
        Value::String(is) => is.clone(),
        other => format!("{other:?}"),
    }
}

/// `out` of whoever is named, under `the`.
fn rule(the: &str) -> Result<DeductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let one = |the: &str| json!({ "with": { "out": { "the": the, "as": "text:" } } });
    Ok(serde_json::from_value(json!({
        "deduce": one(the),
        "when": [{
            "assert": one("app.user/name"),
            "where": { "this": var("this"), "out": var("out") }
        }]
    }))?)
}

/// Whether the space also holds what a person stored over a rule's value (#2669).
fn over() -> bool {
    std::env::var("GRID_OVER").is_ok()
}

/// `meet/label` of a thing from its nick and its model, which names a concept,
/// and `meet/tag` from its nick alone.
fn over_rules() -> Result<[DeductiveRule; 2]> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let one = |field: &str, the: &str, kind: &str| json!({ "with": { field: { "the": the, "as": kind } } });
    let nick = json!({
        "assert": one("out", "meet/nick", "text:"),
        "where": { "this": var("this"), "out": var("out") }
    });
    let model = json!({
        "assert": one("model", "meet/model", "entity:"),
        "where": { "this": var("this"), "model": var("model") }
    });
    let label = json!({ "deduce": one("out", "meet/label", "text:"), "when": [nick.clone(), model] });
    let tag = json!({ "deduce": one("out", "meet/tag", "text:"), "when": [nick] });
    Ok([serde_json::from_value(label)?, serde_json::from_value(tag)?])
}

fn concept(the: &str, kind: &str) -> Result<ConceptQuery> {
    let field = json!({ "the": the, "as": kind });
    query(json!({ "with": { "out": field } }), &["this", "out"])
}

fn query(predicate: Json, names: &[&str]) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    for name in names {
        terms.insert(name.to_string(), Term::<Any>::var(*name));
    }
    let predicate = serde_json::from_value(predicate)?;
    Ok(ConceptQuery { predicate, terms })
}

struct Device {
    who: &'static str,
    env: Peer<NativeSpace, Session>,
    space: Repository<Credential>,
}

impl Device {
    async fn open(who: &'static str, create: bool) -> Result<Self> {
        let at = root().join(who);
        fs::create_dir_all(&at)?;
        let seed = 20 + DEVICES.iter().position(|is| *is == who).context("a device")? as u8;
        let me = key(seed).await?;
        let peer = Peer::new(me.clone())
            .at(Location::new(
                Directory::At(at.to_string_lossy().into_owned()),
                "home",
            ))
            .space(test_state(&me.did()))
            .with(test_owned(Storage::<NativeSpace>::new()).await)
            .grant(test_grant().await)
            .build()
            .await?;
        let env = peer
            .session(b"grid")
            .space(peer.state())
            .allow(Subject::any())
            .await?;
        if create {
            onboard(&peer).await?;
            let signer = Ed25519Signer::import(&[7; 32]).await?;
            let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
            let chain = owned.access().claim(&owned).delegate(peer.did());
            peer.access().save(chain.perform(&env).await?).perform(&env).await?;
            let seed = KeyExport::Extractable(vec![7; 32]);
            let seed = Ed25519Signer::<Extractable>::import(seed).await?;
            let space = peer.space("shared").create().with_credential(seed);
            let space = space.perform(&env).await?;
            let host = Ed25519Signer::import(&[9; 32]).await?;
            let vault = Location::at(root().join("vault").to_string_lossy().to_string());
            let site = SiteAddress::Fs(FsAddress::new(vault));
            contact(&host.did()).add_address(site).name("origin").perform(&env).await?;
            let there = contact("origin").connect().repository(space.did());
            let origin = there.open().perform(&env).await?;
            let branch = space.branch("main").open().perform(&env).await?;
            let there = origin.branch("main").open().perform(&env).await?;
            branch.set_upstream(there).perform(&env).await?;
        }
        let space = peer.space("shared").open().perform(&env).await?;
        Ok(Self { who, env, space })
    }

    async fn branch(&self) -> Result<Branch> {
        Ok(self.space.branch("main").open().perform(&self.env).await?)
    }

    async fn facts(&self, selector: Selector<dialog_corpus::selector::Constrained>) -> Result<Vec<Fact>> {
        let branch = self.branch().await?;
        let facts = branch.claims().select(selector).to_owned();
        Ok(facts.perform(&self.env).await?.try_collect().await?)
    }

    async fn cell(&self, the: &str, of: &str) -> Result<Vec<Value>> {
        let cell = Selector::new().of(of.parse()?).the(the.parse()?);
        Ok(self.facts(cell).await?.into_iter().map(|fact| fact.is).collect())
    }

    /// Whether the rule is stored.
    async fn has(&self, of: &Entity) -> Result<bool> {
        Ok(!self.cell("dialog.rule/source", &of.to_string()).await?.is_empty())
    }

    /// One edit, as a person makes it here. False where there is nothing it
    /// could be made of.
    async fn edit(&self, edit: &str) -> Result<bool> {
        let who = self.who;
        let main = rule("app.user/alias")?;
        let (shown, of_rule) = (ver::concept_of(&main).to_string(), main.this().to_string());
        let mine = format!("other:{who}");
        let mut changes = Changes::new();
        let mut set = |the: &str, of: &str, is: Value| -> Result<()> {
            ver::set(&mut changes, the.parse()?, of.parse()?, is);
            Ok(())
        };
        let mut clear: Vec<(&str, String)> = Vec::new();
        let mut added = None;
        let mut gone = false;
        if edit.starts_with("rule.") && edit != "rule.add" && !self.has(&main.this()).await? {
            return Ok(false);
        }
        match edit {
            "ref.change" => set(REF, "id:view", entity(&mine)?)?,
            "ref.remove" => clear.push((REF, "id:view".into())),
            "ref.add" => set(REF, &format!("id:view-{who}"), entity(&shown)?)?,
            "list.change" => set("app.list/N1", "id:list", entity(&mine)?)?,
            "list.remove" => clear.push(("app.list/N1", "id:list".into())),
            "list.add" => {
                let at = DEVICES.iter().position(|is| *is == who).context("a device")? + 3;
                set(&format!("app.list/N{at}"), "id:list", entity(&shown)?)?
            }
            "rule.name" => set(NAME, &of_rule, text(&format!("name-{who}")))?,
            "rule.comment" => set(COMMENT, &of_rule, text(&format!("comment-{who}")))?,
            "rule.uncomment" => clear.push((COMMENT, of_rule.clone())),
            "rule.remove" => {
                clear.push((NAME, of_rule.clone()));
                clear.push((COMMENT, of_rule.clone()));
                gone = true;
            }
            "rule.add" => {
                let rule = rule(&format!("app.user/nick-{}", who.to_lowercase()))?;
                set(NAME, &rule.this().to_string(), text(&format!("added-{who}")))?;
                added = Some(rule);
            }
            "text.change" => set("plain/text", "id:text", text(&format!("text-{who}")))?,
            "text.remove" => clear.push(("plain/text", "id:text".into())),
            "label.change" => set("meet/label", "id:item", text(&format!("label-{who}")))?,
            "label.remove" => clear.push(("meet/label", "id:item".into())),
            "tag.change" => set("meet/tag", "id:item", text(&format!("tag-{who}")))?,
            "tag.remove" => clear.push(("meet/tag", "id:item".into())),
            "text.add" => set("plain/text", &format!("id:text-{who}"), text("added"))?,
            other => bail!("no edit {other}"),
        }
        for (the, of) in clear {
            for is in self.cell(the, &of).await? {
                changes.dissociate(the.parse()?, of.parse()?, is);
            }
        }
        self.commit(changes, added, gone.then_some(main)).await?;
        Ok(true)
    }

    async fn commit(
        &self,
        changes: Changes,
        added: Option<DeductiveRule>,
        gone: Option<DeductiveRule>,
    ) -> Result<()> {
        let branch = self.branch().await?;
        let mut transaction = branch.transaction().assert(changes);
        if let Some(rule) = added {
            transaction = transaction.assert(rule);
        }
        if let Some(rule) = gone {
            transaction = transaction.retract(rule);
        }
        transaction.commit().publish().perform(&self.env).await?;
        Ok(())
    }

    async fn pull(&self) -> Result<()> {
        let branch = self.branch().await?;
        branch.pull(Download::MinimalRanges).perform(&self.env).await?;
        Ok(())
    }

    async fn push(&self) -> Result<()> {
        self.branch().await?.push().perform(&self.env).await?;
        Ok(())
    }

    async fn head(&self) -> Result<String> {
        Ok(format!("{:?}", self.branch().await?.revision()))
    }

    /// What a read of one value gives for each thing.
    async fn one(&self, the: &str, kind: &str) -> Result<BTreeMap<String, Vec<String>>> {
        let branch = self.branch().await?;
        let rows = branch.select(concept(the, kind)?).perform(&self.env);
        let mut said: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for row in rows.try_vec().await? {
            let is = match kind {
                "entity:" => row.get::<Entity>("out")?.to_string(),
                _ => row.get::<String>("out")?,
            };
            said.entry(row.get::<Entity>("this")?.to_string()).or_default().push(is);
        }
        said.values_mut().for_each(|is| is.sort());
        Ok(said)
    }

    async fn reads(&self) -> Result<Json> {
        let mut raw = BTreeMap::new();
        for the in [REF, NAME, COMMENT, "plain/text", "app.list/N1"] {
            for fact in self.facts(Selector::new().the(the.parse()?)).await? {
                let cell: &mut BTreeSet<String> =
                    raw.entry(format!("{the} {}", fact.of)).or_default();
                cell.insert(say(&fact.is));
            }
        }
        let list = json!({ "with": { "out": {
            "the": { "domain": "app.list", "keyed": "sequence" }, "as": "entity:"
        } } });
        let branch = self.branch().await?;
        let rows = branch.select(query(list, &["this", "out", "out/key"])?);
        let mut list: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for row in rows.perform(&self.env).try_vec().await? {
            let at = ver::key(&row)?;
            list.entry(at).or_default().push(row.get::<Entity>("out")?.to_string());
        }
        let bodies = self.facts(Selector::new().the("dialog.rule/source".parse()?)).await?;
        let rules: BTreeSet<String> = bodies.iter().map(|fact| fact.of.to_string()).collect();
        let mut derived = BTreeMap::new();
        for the in ["alias", "nick-a", "nick-b", "nick-c"] {
            let rows = self.one(&format!("app.user/{the}"), "text:").await?;
            derived.insert(the, rows.len());
        }
        let mut over_it = BTreeMap::new();
        if over() {
            for the in ["label", "tag"] {
                over_it.insert(the, self.one(&format!("meet/{the}"), "text:").await?);
            }
        }
        Ok(json!({
            "over": over_it,
            "ref": self.one(REF, "entity:").await?,
            "text": self.one("plain/text", "text:").await?,
            "name": self.one(NAME, "text:").await?,
            "comment": self.one(COMMENT, "text:").await?,
            "list": list,
            "rules": rules,
            "derived": derived,
            "raw": raw,
        }))
    }

    /// Everything the space holds before anyone edits it.
    async fn begin(&self) -> Result<()> {
        let main = rule("app.user/alias")?;
        let of_rule = main.this().to_string();
        let mut changes = Changes::new();
        ver::set(&mut changes, "app.user/name".parse()?, "user:ann".parse()?, text("Ann"));
        ver::set(&mut changes, "plain/text".parse()?, "id:text".parse()?, text("old text"));
        self.commit(changes, None, None).await?;
        let mut changes = Changes::new();
        ver::set(&mut changes, NAME.parse()?, of_rule.parse()?, text("old name"));
        ver::set(&mut changes, COMMENT.parse()?, of_rule.parse()?, text("old comment"));
        let shown = ver::concept_of(&main);
        self.commit(changes, Some(main), None).await?;
        let mut changes = Changes::new();
        ver::set(&mut changes, REF.parse()?, "id:view".parse()?, Value::Entity(shown.clone()));
        let list: [(&str, Value); 2] = [("N1", Value::Entity(shown)), ("N2", entity("note:two")?)];
        for (at, is) in list {
            let the: Relation = format!("app.list/{at}").parse()?;
            ver::set(&mut changes, the, "id:list".parse()?, is);
        }
        self.commit(changes, None, None).await?;
        if over() {
            let (item, model) = ("id:item", ver::concept_of(&rule("app.user/alias")?));
            let mut changes = Changes::new();
            ver::set(&mut changes, "meet/nick".parse()?, item.parse()?, text("the rule's"));
            ver::set(&mut changes, "meet/model".parse()?, item.parse()?, Value::Entity(model));
            self.commit(changes, None, None).await?;
            for rule in over_rules()? {
                self.commit(Changes::new(), Some(rule), None).await?;
            }
            let mut changes = Changes::new();
            for the in ["meet/label", "meet/tag"] {
                ver::set(&mut changes, the.parse()?, item.parse()?, text("by hand"));
            }
            self.commit(changes, None, None).await?;
        }
        Ok(())
    }
}

fn names() -> Result<Json> {
    let mut names = BTreeMap::new();
    for the in ["alias", "nick-a", "nick-b", "nick-c"] {
        let rule = rule(&format!("app.user/{the}"))?;
        names.insert(format!("rule {the}"), rule.this().to_string());
        names.insert(format!("concept {the}"), ver::concept_of(&rule).to_string());
    }
    Ok(json!(names))
}

type Files = BTreeMap<String, Vec<u8>>;

fn files(at: &Path, under: &Path, into: &mut Files) -> Result<()> {
    for entry in fs::read_dir(at)? {
        let path = entry?.path();
        if path.is_dir() {
            files(&path, under, into)?;
        } else {
            let name = path.strip_prefix(under)?.to_string_lossy().into_owned();
            into.insert(name, fs::read(&path)?);
        }
    }
    Ok(())
}

fn clear() -> Result<()> {
    for entry in fs::read_dir(root())? {
        let path = entry?.path();
        match path.is_dir() {
            true => fs::remove_dir_all(path)?,
            false => fs::remove_file(path)?,
        }
    }
    Ok(())
}

fn lay(held: &Files) -> Result<()> {
    for (name, bytes) in held {
        let path = root().join(name);
        fs::create_dir_all(path.parent().context("a directory")?)?;
        fs::write(path, bytes)?;
    }
    Ok(())
}

/// Each file as its name, its length and its bytes; a length of none is one
/// that went.
fn pack(files: &Files, base: &Files, into: &Path) -> Result<()> {
    let mut out = Vec::new();
    let mut put = |name: &str, bytes: Option<&[u8]>| {
        out.extend((name.len() as u32).to_le_bytes());
        out.extend(name.as_bytes());
        out.extend(bytes.map_or(u32::MAX, |is| is.len() as u32).to_le_bytes());
        out.extend(bytes.unwrap_or_default());
    };
    for (name, bytes) in files {
        if base.get(name) != Some(bytes) {
            put(name, Some(bytes));
        }
    }
    for name in base.keys().filter(|name| !files.contains_key(*name)) {
        put(name, None);
    }
    Ok(fs::write(into, out)?)
}

fn unpack(from: &Path, over: &Files) -> Result<Files> {
    let bytes = fs::read(from)?;
    let mut held = over.clone();
    let mut at = 0;
    let mut take = |many: usize| {
        at += many;
        &bytes[at - many..at]
    };
    let total = bytes.len();
    let mut read = 0;
    while read < total {
        let name = u32::from_le_bytes(take(4).try_into()?) as usize;
        let name = String::from_utf8(take(name).to_vec())?;
        let many = u32::from_le_bytes(take(4).try_into()?);
        read += 8 + name.len();
        if many == u32::MAX {
            held.remove(&name);
            continue;
        }
        read += many as usize;
        held.insert(name, take(many as usize).to_vec());
    }
    Ok(held)
}

fn lines() -> Result<Vec<String>> {
    let lines = BufReader::new(fs::File::open(std::env::var("GRID_LINES")?)?).lines();
    Ok(lines.collect::<Result<_, _>>()?)
}

fn who(name: &str) -> Result<usize> {
    DEVICES.iter().position(|is| *is == name).context("a device")
}

/// 0.5.1 makes the first space, then one for each line: `<file>\t<step> ...`.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn write() -> Result<()> {
    let to = PathBuf::from(std::env::var("GRID_TO")?);
    let base = to.join("base");
    if std::env::var("GRID_BASE").is_ok() {
        clear()?;
        let vault = Location::at(root().join("vault").to_string_lossy().to_string());
        let vault = FileSystem::open(&vault).await?;
        let owner = key(7).await?;
        let kept = Credential::Signer(owner.clone());
        owner.did().credential().key("self").save(kept).perform(&vault).await?;
        let mut devices = Vec::new();
        for who in DEVICES {
            devices.push(Device::open(who, true).await?);
        }
        devices[0].begin().await?;
        devices[0].push().await?;
        for device in &devices[1..] {
            device.pull().await?;
        }
        println!("GRIDBASE {}", devices[2].reads().await?);
        drop(devices);
        let mut held = Files::new();
        files(&root(), &root(), &mut held)?;
        pack(&held, &Files::new(), &base)?;
        fs::write(to.join("names-old.json"), names()?.to_string())?;
        return Ok(());
    }
    let base = unpack(&base, &Files::new())?;
    for line in lines()? {
        let (file, steps) = line.split_once('\t').context("a line")?;
        clear()?;
        lay(&base)?;
        let mut devices = Vec::new();
        for who in DEVICES {
            devices.push(Device::open(who, false).await?);
        }
        for step in steps.split_whitespace() {
            let step: Vec<&str> = step.split(':').collect();
            let device = &devices[who(step[0])?];
            match step[1] {
                "e" => {
                    if !device.edit(step[2]).await? {
                        println!("GRIDVOID {file} {}", step.join(":"));
                    }
                }
                "s" => {
                    device.pull().await?;
                    device.push().await?;
                }
                other => bail!("no step {other}"),
            }
        }
        drop(devices);
        let mut held = Files::new();
        files(&root(), &root(), &mut held)?;
        pack(&held, &base, &to.join(file))?;
    }
    println!("GRIDDONE");
    Ok(())
}

/// This release goes on from a space: `<id>\t<file>\t<devices>\t<step> ...`.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn run() -> Result<()> {
    let from = PathBuf::from(std::env::var("GRID_TO")?);
    let base = unpack(&from.join("base"), &Files::new())?;
    println!("GRIDNAMES {}", names()?);
    let mut out = fs::File::options()
        .create(true)
        .append(true)
        .open(std::env::var("GRID_OUT")?)?;
    for line in lines()? {
        let mut parts = line.split('\t');
        let mut part = || parts.next().context("a part");
        let (id, file, devices, steps) = (part()?, part()?, part()?, part()?);
        let said = match case(&unpack(&from.join(file), &base)?, devices, steps).await {
            Ok(said) => said,
            Err(error) => json!({ "error": format!("{error:#}") }),
        };
        writeln!(out, "{id}\t{said}")?;
    }
    println!("GRIDDONE");
    Ok(())
}

async fn case(held: &Files, those: &str, steps: &str) -> Result<Json> {
    clear()?;
    lay(held)?;
    let mut devices = Vec::new();
    for who in &DEVICES[..those.parse()?] {
        devices.push(Device::open(who, false).await?);
    }
    let mut notes: Vec<String> = Vec::new();
    let throws = std::env::var("GRID_BACK").is_ok();
    let aside = std::env::var("GRID_SIDE").is_ok();
    let mut sides: Vec<Side> = devices
        .iter()
        .map(|_| Side { branch: None, waits: Vec::new(), names: 0 })
        .collect();
    let mut back: Vec<Before> = devices.iter().map(|_| None).collect();
    for step in steps.split_whitespace() {
        let said = step;
        let step: Vec<&str> = step.split(':').collect();
        let at = who(step[0])?;
        if matches!(step[1], "s" | "l") {
            notes.extend(settle(&mut devices, &mut back, at).await.context(said.to_string())?);
        }
        let device = &devices[at];
        if aside && step[1] != "f" {
            let side = &mut sides[at];
            match step[1] {
                "m" => side.begin(device).await.context(said.to_string())?,
                "s" => side.sync(device, &mut notes).await.context(said.to_string())?,
                // An edit where the move is not pushed yet, or a pull just
                // brought what has to be moved: refused on main, and waits.
                "e" | "l" => {
                    if step[1] == "l" {
                        side.end(device, &mut notes).await.context(said.to_string())?;
                        device.pull().await.context(said.to_string())?;
                    }
                    let due = ver::due(device).await?;
                    match device.edit(step[2]).await {
                        Ok(true) => notes.push(format!("saved due={due}")),
                        Ok(false) if !due => notes.push(format!("void {said}")),
                        other => {
                            let why = other.err().map(|error| format!("{error:#}"));
                            notes.push(format!("refused due={due} {why:?}"));
                            side.waits.push(step[2].to_string());
                        }
                    }
                    if step[1] == "l" {
                        side.sync(device, &mut notes).await.context(said.to_string())?;
                    }
                }
                other => bail!("no step {other}"),
            }
            continue;
        }
        match step[1] {
            "e" => {
                if !device.edit(step[2]).await.context(said.to_string())? {
                    notes.push(format!("void {said}"));
                }
            }
            "m" => {
                let mut held = Files::new();
                if throws {
                    files(&root().join(device.who), &root(), &mut held)?;
                }
                ver::migrate(device).await.context(said.to_string())?;
                if throws {
                    back[at] = Some((held, device.head().await?));
                }
            }
            "s" => sync(device).await.context(said.to_string())?,
            // A save between a pull and the move that is due then.
            "l" => {
                device.pull().await.context(said.to_string())?;
                let due = ver::due(device).await?;
                match device.edit(step[2]).await {
                    Ok(true) => notes.push(format!("saved due={due}")),
                    // Not moved yet, the rule isn't there by its name of now.
                    Ok(false) if !due => notes.push(format!("void {said}")),
                    other => {
                        let why = other.err().map(|error| format!("{error:#}"));
                        notes.push(format!("refused due={due} {why:?}"));
                        ver::migrate(device).await?;
                        if !device.edit(step[2]).await.context(said.to_string())? {
                            notes.push(format!("void {said}"));
                        }
                    }
                }
                sync(device).await.context(said.to_string())?;
            }
            "r" => notes.push(format!("read {}", device.reads().await?)),
            // The order the rounds go in, until one changes nothing.
            "f" => {
                let mut rounds = 0;
                let mut quiet = false;
                loop {
                    let mut before = Vec::new();
                    for device in &devices {
                        before.push(device.head().await?);
                    }
                    for at in step[2].chars() {
                        let at = who(&at.to_string())?;
                        notes.extend(settle(&mut devices, &mut back, at).await?);
                        let device = &devices[at];
                        if aside {
                            let synced = sides[at].sync(device, &mut notes).await;
                            synced.context(format!("round {rounds}"))?;
                            continue;
                        }
                        sync(device).await.context(format!("round {rounds}"))?;
                    }
                    let mut after = Vec::new();
                    for device in &devices {
                        after.push(device.head().await?);
                    }
                    // A push moves no head here, so a round that moved none can
                    // still have brought what a device before it has to pull.
                    let same = after.iter().all(|head| *head == after[0]);
                    if before == after && (same || quiet) {
                        break;
                    }
                    quiet = before == after;
                    if quiet {
                        continue;
                    }
                    rounds += 1;
                    if rounds == 12 {
                        notes.push("endless".into());
                        break;
                    }
                }
                notes.push(format!("rounds {rounds}"));
            }
            other => bail!("no step {other}"),
        }
    }
    let mut reads = Vec::new();
    for device in &devices {
        let mut read = device.reads().await?;
        read["due"] = json!(ver::due(device).await?);
        reads.push(read);
    }
    // What every device reads is said once.
    if reads.iter().all(|read| *read == reads[0]) {
        reads.truncate(1);
    }
    Ok(json!({ "notes": notes, "reads": reads }))
}

/// What a device held before it moved the space, and its head after the move.
type Before = Option<(Files, String)>;

/// `GRID_BACK`: a move that loses the race is thrown away. A device that wrote
/// nothing since its move pushes it first. Where that is refused, for the
/// remote's head moved, its files are what they were before the move, and it
/// is opened again. A branch goes back in no other way: `Branch::reset` only
/// moves it forward.
async fn settle(devices: &mut [Device], back: &mut [Before], at: usize) -> Result<Option<String>> {
    let Some((held, moved)) = back[at].take() else {
        return Ok(None);
    };
    if devices[at].head().await? != moved {
        return Ok(None);
    }
    let Err(refused) = devices[at].push().await else {
        return Ok(Some("the move is pushed".into()));
    };
    let who = devices[at].who;
    fs::remove_dir_all(root().join(who))?;
    lay(&held)?;
    devices[at] = Device::open(who, false).await?;
    Ok(Some(format!("the move is thrown away: {refused:#}")))
}

/// `GRID_SIDE`: the move is made on a branch of its own, with a name never used
/// before, which is pushed to the remote's `main`. The space's `main` goes
/// forward to it once the push is accepted, and is not touched until then.
struct Side {
    /// The branch that holds the move, not pushed yet.
    branch: Option<Branch>,
    /// What a person wrote meanwhile, refused on `main`: it waits.
    waits: Vec<String>,
    names: usize,
}

impl Side {
    /// The remote's `main`.
    async fn there(&self, device: &Device) -> Result<ConnectedBranch> {
        let origin = contact("origin").connect().repository(device.space.did());
        let origin = origin.open().perform(&device.env).await?;
        Ok(origin.branch("main").open().perform(&device.env).await?)
    }

    /// Make the move on a branch of its own.
    async fn begin(&mut self, device: &Device) -> Result<()> {
        self.names += 1;
        let name = format!("move-{}", self.names);
        let side = device.space.branch(name.as_str()).open().perform(&device.env).await?;
        let head = device.branch().await?.revision().context("a head")?;
        side.reset(head).perform(&device.env).await.context("reset the side")?;
        // A push of a branch that never synced with the remote's is refused, and
        // a block this device doesn't hold is fetched from an upstream.
        let how = std::env::var("GRID_SIDE")?;
        let there = self.there(device).await?;
        if how == "upstream" {
            side.set_upstream(there.clone()).perform(&device.env).await?;
        }
        if how != "bare" {
            let pull = side.pull(Download::MinimalRanges).from(there);
            pull.perform(&device.env).await.context("pull to the side")?;
        }
        if side.needs_migration(&device.env).await? {
            side.migrate().perform(&device.env).await.context("move the side")?;
        }
        self.branch = Some(side);
        Ok(())
    }

    /// Push the move, and take `main` to it; where the push is refused the
    /// move is dropped.
    async fn end(&mut self, device: &Device, notes: &mut Vec<String>) -> Result<()> {
        let Some(side) = self.branch.take() else {
            return Ok(());
        };
        let there = self.there(device).await?;
        if let Err(refused) = side.push().to(there).perform(&device.env).await {
            notes.push(format!("the side is dropped: {refused:#}"));
            return Ok(());
        }
        let head = side.revision().context("a head")?;
        let main = device.branch().await?;
        main.reset(head).perform(&device.env).await.context("take main forward")?;
        // `reset` leaves what `main` knows of the remote too: until it pulled
        // again its push is refused.
        device.pull().await.context("pull to main")?;
        if ver::due(device).await? {
            // `main` goes by its own note of where its rules last ran, which
            // `reset` leaves: a move there finds nothing, and writes the note.
            let before = device.head().await?;
            ver::migrate(device).await.context("move main")?;
            let now = device.branch().await?.revision().context("a head")?;
            let same = side.revision().is_some_and(|side| side.tree == now.tree);
            let wrote = (device.head().await? != before, same);
            let due = ver::due(device).await?;
            notes.push(format!("main is due after the reset, (wrote, same tree)={wrote:?}, due then={due}"));
        }
        notes.push("the side is main".into());
        Ok(())
    }

    /// The sync of an application that moves this way.
    async fn sync(&mut self, device: &Device, notes: &mut Vec<String>) -> Result<()> {
        self.end(device, notes).await?;
        // Where a move is due already the pull is made on the side too.
        if !ver::due(device).await? {
            device.pull().await.context("pull")?;
        }
        if ver::due(device).await? {
            self.begin(device).await?;
            self.end(device, notes).await?;
        }
        for edit in std::mem::take(&mut self.waits) {
            if !device.edit(&edit).await.context("what waited")? {
                notes.push(format!("void {edit}"));
            }
        }
        device.push().await.context("push")
    }
}

/// What an application does: pull, move where it is due, push.
async fn sync(device: &Device) -> Result<()> {
    device.pull().await.context("pull")?;
    if ver::due(device).await? {
        ver::migrate(device).await.context("move")?;
    }
    device.push().await.context("push")
}
