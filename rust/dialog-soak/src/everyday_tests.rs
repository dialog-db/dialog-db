//! The everyday steps of an app, counted.
#![allow(deprecated, missing_docs)]
use anyhow::{Context as _, Result, ensure};
use dialog_corpus::{Changes, Entity, Update as _, Value};
use dialog_peer::helpers::Seed;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptQuery, DeductiveRule, InductiveRule, Output as _, Parameters, Statement as _, Term};
use dialog_remote_fs::simulation;
use dialog_repository::{Download, LayerDeclaration, LayerType, Stack};
use serde_json::{Value as Json, json};
use crate::report::PhaseReport;
use crate::scenario::{DEFAULT_SEED, Kind, Operator, Scenario, Site, measured};
use crate::everyday_shim::*;

const LAYERS: [&str; 3] = ["memory:one", "memory:two", "memory:three"];

#[derive(Debug, Clone, Copy, PartialEq)]
enum App { Plain, Rules, Effect, Layers(usize) }

fn var(name: &str) -> Json { json!({ "?": { "name": name } }) }
fn read(the: &str, of: &str, is: &str) -> Json {
    json!({ "assert": { "with": { "value": { "the": the, "as": "text:" } } }, "where": { "this": var(of), "value": var(is) } })
}
fn copy(from: &str, to: &str) -> Result<DeductiveRule> {
    let d: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "value": { "the": to, "as": "text:" } } }, "when": [read(from, "this", "value")] }))?;
    d.compile().map_err(|e| anyhow::anyhow!("{e}"))
}
fn effect() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": "log/seen", "as": "text:" } } },
        "when": [read("doc/title", "this", "seen")],
        "unless": [read("log/seen", "this", "seen")] }))?)
}
fn dl() -> Download { match std::env::var("DL").as_deref() { Ok("queried") => Download::QueriedRanges, Ok("operational") => Download::Operational, Ok("everything") => Download::Everything, _ => Download::MinimalRanges } }
fn docs() -> usize { std::env::var("DOCS").map(|v| v.parse().unwrap()).unwrap_or(2000) }
fn doc(at: usize) -> Result<Entity> { Ok(format!("doc:{:05}", at % docs()).parse()?) }
fn text(at: usize, what: &str) -> String { format!("{:0>60}", format!("{what} {at}")) }

fn set(c: &mut Changes, app: App, the: &str, at: usize, is: &str, layer: usize) -> Result<()> {
    if let (App::Layers(n), "doc/title") = (app, the) {
        c.associate_in(LAYERS[layer % n].parse()?, the.parse()?, doc(at)?, Value::String(is.into()), ONE);
    } else {
        c.associate(the.parse()?, doc(at)?, Value::String(is.into()), ONE);
    }
    Ok(())
}
async fn commit(stack: &Stack, op: &Operator, c: Changes) -> Result<()> {
    stack.transaction().integrate(c).commit().publish().perform(op).await?;
    Ok(())
}
async fn sync(stack: &Stack, op: &Operator) -> Result<()> {
    stack.sync(dl()).perform(op).await?;
    Ok(())
}
async fn select(stack: &Stack, op: &Operator, fields: &[&str], at: Option<usize>) -> Result<Vec<String>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), match at { Some(at) => Term::Constant(Value::Entity(doc(at)?)), None => Term::var("this") });
    let mut with = serde_json::Map::new();
    for f in fields {
        let n = f.split('/').next_back().unwrap();
        with.insert(n.into(), json!({ "the": f, "as": "text:" }));
        terms.insert(n.into(), Term::var(n));
    }
    let predicate = serde_json::from_value(json!({ "with": with }))?;
    let rows = stack.query().select(ConceptQuery { predicate, terms }).perform(op).try_vec().await?;
    Ok(rows.iter().map(|r| format!("{r:?}")).collect())
}

async fn fill(site: &Site, app: App) -> Result<()> {
    let (op, branch) = (&site.operator, &site.branch);
    if let App::Layers(n) = app {
        let mut t = branch.transaction();
        for l in &LAYERS[..n] { t = t.assert(LayerDeclaration::new(l.parse()?, LayerType::Branch)); }
        t.commit().publish().perform(op).await?;
    }
    let mut c = Changes::new();
    for at in 0..docs() {
        set(&mut c, app, "doc/title", at, &text(at, "first"), at)?;
        set(&mut c, app, "doc/kind", at, "kind", 0)?;
        set(&mut c, app, "doc/note", at, &text(at, "note"), 0)?;
        if app != App::Plain && at % 2 == 0 { set(&mut c, app, "doc/label", at, "said", 0)?; }
        if app == App::Effect { set(&mut c, app, "log/seen", at, &text(at, "first"), 0)?; }
    }
    if app != App::Plain {
        for n in 0..std::env::var("RULES").map(|v| v.parse().unwrap()).unwrap_or(200) { copy(&format!("source-{n}/name"), &format!("unused-{n}/name"))?.assert(&mut c); }
        copy("doc/kind", "doc/label")?.assert(&mut c);
        if app == App::Effect { effect()?.assert(&mut c); }
    }
    let stack = branch.stack().perform(op).await?;
    commit(&stack, op, c).await?;
    // The trees a stack's own layers stand at go up with a sync of the stack.
    if let App::Layers(_) = app { sync(&stack, op).await?; } else { branch.push().perform(op).await?.context("pushed")?; }
    Ok(())
}

async fn steps(site: &Site, app: App, ahead: bool, turn: &mut usize) -> Result<Vec<PhaseReport>> {
    let mut out = Vec::new();
    // A space with layers of its own is opened as its app does: the layers
    // declared on the empty replica, then a sync of the stack, in both releases.
    macro_rules! open { ($replica:expr, $op:expr) => {{
        if let App::Layers(n) = app {
            let mut stack = $replica.stack();
            for l in &LAYERS[..n] { stack = stack.declare(LayerDeclaration::new(l.parse()?, LayerType::Branch)); }
            let stack = stack.perform(&$op).await?;
            stack.sync(dl()).perform(&$op).await?;
            stack
        } else {
            $replica.pull(dl()).perform(&$op).await?.context("adopts")?;
            $replica.stack().perform(&$op).await?
        }
    }}; }
    macro_rules! fresh { ($name:expr) => {{
        let (replica, op) = site.mount($name).await?;
        let stack = open!(replica, op);
        (replica, op, stack)
    }}; }
    let _ = ahead;
    // First load.
    let (replica, op) = site.mount("load").await?;
    let mut stack = None;
    measured("1 open: pull, open the stack", &mut out, async {
        stack = Some(open!(replica, op));
        Ok(())
    }).await?;
    let stack = stack.unwrap();
    let mut n = 0;
    measured("1 then the list of all", &mut out, async { n = select(&stack, &op, &["doc/title", "doc/kind"], None).await?.len(); Ok(()) }).await?;
    ensure!(n >= docs(), "list {n}");
    measured("1 the list again", &mut out, async { select(&stack, &op, &["doc/title", "doc/kind"], None).await?; Ok(()) }).await?;
    // One document.
    let (_r, op, stack) = fresh!("read");
    measured("2 read one document, cold", &mut out, async { n = select(&stack, &op, &["doc/title", "doc/kind"], Some(700)).await?.len(); Ok(()) }).await?;
    ensure!(n == 1, "one {n}");
    measured("2 read another", &mut out, async { select(&stack, &op, &["doc/title", "doc/kind"], Some(1301)).await?; Ok(()) }).await?;
    if app != App::Plain {
        let (_r, op, stack) = fresh!("label");
        measured("2 read a derived field, cold", &mut out, async { n = select(&stack, &op, &["doc/label"], Some(700)).await?.len(); Ok(()) }).await?;
        ensure!(n == 1, "label {n}");
    }
    // Saves.
    let one = |the: &str, at: usize, is: &str| -> Result<Changes> { let mut c = Changes::new(); set(&mut c, app, the, at, is, at)?; Ok(c) };
    let (_r, op, stack) = fresh!("save-cold");
    measured("3 save a title, cold", &mut out, commit(&stack, &op, one("doc/title", 701, "mine")?)).await?;
    measured("3 save another title", &mut out, commit(&stack, &op, one("doc/title", 1501, "mine")?)).await?;
    let (_r, op, stack) = fresh!("save-warm");
    select(&stack, &op, &["doc/title", "doc/kind"], Some(701)).await?;
    measured("3 save a title just read", &mut out, commit(&stack, &op, one("doc/title", 701, "mine")?)).await?;
    let after = format!("{:?}", select(&stack, &op, &["doc/title"], Some(701)).await?);
    ensure!(after.contains("mine") || after.contains("109, 105, 110, 101"), "saved, read {after}");
    // The same value again.
    let (_r, op, stack) = fresh!("same-cold");
    measured("4 save the same title, cold", &mut out, commit(&stack, &op, one("doc/title", 701, &text(701, "first"))?)).await?;
    let (_r, op, stack) = fresh!("same-warm");
    select(&stack, &op, &["doc/title", "doc/kind"], Some(701)).await?;
    measured("4 save the same title just read", &mut out, commit(&stack, &op, one("doc/title", 701, &text(701, "first"))?)).await?;
    if app != App::Plain {
        let (_r, op, stack) = fresh!("same-derived");
        measured("4 save the same derived field, cold", &mut out, commit(&stack, &op, one("doc/label", 700, "said")?)).await?;
        let (_r, op, stack) = fresh!("same-derived-warm");
        select(&stack, &op, &["doc/label"], Some(700)).await?;
        measured("4 save the same derived field just read", &mut out, commit(&stack, &op, one("doc/label", 700, "said")?)).await?;
    }
    // Syncs.
    let upstream = site.branch.stack().perform(&site.operator).await?;
    let (_r, op, stack) = fresh!("syncs");
    select(&stack, &op, &["doc/title", "doc/kind"], Some(700)).await?;
    for round in 1..=3 {
        sync(&upstream, &site.operator).await?;
        *turn += 1;
        commit(&upstream, &site.operator, one("doc/title", 503 + *turn * 912, &format!("theirs {turn}"))?).await?;
        sync(&upstream, &site.operator).await?;
        commit(&stack, &op, one("doc/title", 1 + *turn * 702, &format!("ours {turn}"))?).await?;
        measured(&format!("5 sync, one note a side, {round}"), &mut out, sync(&stack, &op)).await?;
    }
    // Upstream takes it all in, then writes; a pull, then a save.
    let (_r, op, stack) = fresh!("after-pull");
    select(&stack, &op, &["doc/title", "doc/kind"], Some(700)).await?;
    sync(&upstream, &site.operator).await?;
    *turn += 1;
    commit(&upstream, &site.operator, one("doc/title", 503 + *turn * 912, &format!("theirs {turn}"))?).await?;
    sync(&upstream, &site.operator).await?;
    measured("6 a sync that only brings", &mut out, sync(&stack, &op)).await?;
    measured("6 first save after it", &mut out, commit(&stack, &op, one("doc/title", 1 + *turn * 702, &format!("ours {turn}"))?)).await?;
    measured("6 a sync that only sends", &mut out, sync(&stack, &op)).await?;
    // A day of it: twenty saves in a row, then twenty small syncs, each counted.
    if std::env::var("DAY").is_ok() {
        for at in 0..20 {
            measured(&format!("7 save {at:02} of a row"), &mut out, commit(&stack, &op, one("doc/title", 1 + at * 97, &format!("day {turn} {at}"))?)).await?;
        }
        sync(&stack, &op).await?;
        for at in 0..20 {
            sync(&upstream, &site.operator).await?;
            commit(&upstream, &site.operator, one("doc/title", 503 + at * 89, &format!("theirs {turn} {at}"))?).await?;
            sync(&upstream, &site.operator).await?;
            commit(&stack, &op, one("doc/title", 2 + at * 71, &format!("ours {turn} {at}"))?).await?;
            measured(&format!("8 sync {at:02} of a row"), &mut out, sync(&stack, &op)).await?;
        }
    }
    Ok(out)
}

#[tokio::test(start_paused = true)]
async fn everyday() -> Result<()> {
    let only = std::env::var("APP").unwrap_or_default();
    for (name, app) in [("plain", App::Plain), ("rules", App::Rules), ("effect", App::Effect), ("layer1", App::Layers(1)), ("layer3", App::Layers(3))] {
        if !only.is_empty() && !only.split(',').any(|o| o == name) { continue; }
        for ahead in [false, true] {
            let mut trees: Vec<Vec<PhaseReport>> = Vec::new();
            for tree in 0..std::env::var("TREES").map(|v| v.parse().unwrap()).unwrap_or(4u64) {
                let scenario = Scenario { kind: Kind::Join, entities: 0, commits: 1, members: 1, network: None, network_label: "none".into(),
                    vault_dir: std::env::temp_dir().join(format!("everyday-{}", std::process::id())), seed: DEFAULT_SEED + tree };
                simulation::configure(None);
                simulation::lockstep(false);
                let _entropy = dialog_common::helpers::entropy::seed(scenario.seed);
                let mut site = Site::seed(&scenario).await?;
                site.unshaped = !ahead;
                let run = async {
                    fill(&site, app).await.context("fill")?;
                    simulation::lockstep(true);
                    let mut turn = 0;
                    steps(&site, app, ahead, &mut turn).await
                }.await;
                simulation::lockstep(false);
                let _ = std::fs::remove_dir_all(&site.run_dir);
                trees.push(run?);
            }
            for at in 0..trees[0].len() {
                let trips: Vec<String> = trees.iter().map(|t| t[at].round_trips.unwrap().to_string()).collect();
                let requests: u64 = trees.iter().map(|t| t[at].traffic.requests).sum();
                let bytes: u64 = trees.iter().map(|t| t[at].traffic.bytes).sum();
                println!("%%\t{name}\t{}\t{}\t{}\t{:.1}\t{}", if ahead { "ahead" } else { "demand" }, trees[0][at].name, trips.join(","), requests as f64 / trees.len() as f64, bytes / 1024 / trees.len() as u64);
            }
        }
    }
    Ok(())
}
#[allow(dead_code)]
fn _seed(_: Seed) {}
