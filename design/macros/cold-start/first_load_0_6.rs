//! Spike: the first load of a page on a cold replica.
#![allow(deprecated)]
use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptConclusion, ConceptQuery, DeductiveRule, Output as _, Parameters, Term, Query};
use dialog_remote_fs::simulation::{self, NetworkShape};
use dialog_repository::Download;
use serde_json::json;
use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

fn other(at: usize) -> Result<DeductiveRule> {
    let d: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "title": { "the": format!("app.t{at}/title"), "as": "text:" }, "rank": { "the": format!("app.t{at}/rank"), "as": "text:" } } },
        "when": [{ "assert": { "with": { "title": { "the": format!("raw.t{at}/title"), "as": "text:" }, "rank": { "the": format!("raw.t{at}/rank"), "as": "text:" }, "status": { "the": format!("raw.t{at}/status"), "as": "text:" } } },
          "where": { "this": { "?": { "name": "this" } }, "title": { "?": { "name": "title" } }, "rank": { "?": { "name": "rank" } }, "status": "open" } }]
    }))?;
    Ok(d.compile()?)
}

#[tokio::test(start_paused = true)]
async fn first_load() -> Result<()> {
    let list = |n: &str, d: &str| -> Vec<usize> { std::env::var(n).unwrap_or(d.into()).split(',').map(|v| v.parse().unwrap()).collect() };
    for entities in list("ENTITIES", "1000,8000") { for others in list("RULES", "135,1500") { for macros in list("MACROS", MACROS) {
    for net in ["none", "broadband", "mobile"] {
        let network: Option<NetworkShape> = match net { "none" => None, name => shape(name) };
        let scenario = Scenario { kind: Kind::Join, entities, commits: 8, members: 5, network, network_label: net.into(),
            vault_dir: std::env::temp_dir().join("first-load"), seed: DEFAULT_SEED };
        let _entropy = entropy::seed(scenario.seed);
        let site = Site::seed(&scenario).await?;
        let mut t = site.branch.transaction().assert(other(0)?);
        for at in 1..others { t = t.assert(other(at)?); }
        t.commit().publish().perform(&site.operator).await?;
        seed_macros(&site, macros).await?;
        site.branch.push().perform(&site.operator).await?.context("pushed")?;
        simulation::configure(network);
        simulation::lockstep(network.is_none());
        simulation::reset_tally();
        let mut phases = Vec::new();
        for way in WAYS {
            let (client, operator) = site.mount(&way.replace('+', "-")).await?;
            client.pull(Download::MinimalRanges).perform(&operator).await?;
            measured(way, &mut phases, async {
                before(way, &client, &operator).await?;
                if way.contains("cards") {
                    let cards: Vec<crate::join::Card> = client.query().select(Query::<crate::join::Card> { this: Term::var("this"), title: Term::var("title"), status: Term::var("status"), rank: Term::var("rank"), reporter: Term::var("reporter"), created: Term::var("created") }).perform(&operator).try_vec().await?;
                    anyhow::ensure!(cards.len() == entities);
                }
                if way.contains("open") {
                    let mut terms = Parameters::new();
                    for n in ["this", "title", "rank"] { terms.insert(n.into(), Term::var(n)); }
                    let query = ConceptQuery { predicate: crate::join::open_card_descriptor()?, terms };
                    let rows: Vec<ConceptConclusion> = client.query().select(query).perform(&operator).try_vec().await?;
                    anyhow::ensure!(!rows.is_empty());
                }
                Ok(())
            }).await?;
        }
        simulation::configure(None);
        simulation::lockstep(false);
        let _ = std::fs::remove_dir_all(&site.run_dir);
        println!("%% refused {}", REFUSED.swap(0, std::sync::atomic::Ordering::Relaxed));
        for p in phases {
            println!("%% e{entities} r{others} m{macros} {net:9} {:22} trips {:3} blocks {:4} kB {:6} ms {:6}", p.name, p.round_trips.unwrap(), p.unique_blocks, p.traffic.bytes / 1024, p.virtual_ms);
        }
    } } } }
    Ok(())
}
fn shape(name: &str) -> Option<NetworkShape> {
    Some(NetworkShape::parse(match name { "broadband" => "latency=30ms,auth=50ms,bandwidth=100mbps", _ => "latency=80ms,auth=120ms,bandwidth=20mbps" }).unwrap())
}
const MACROS: &str = "0,30,300";
const WAYS: [&str; 8] = ["cards", "open", "check", "check+cards", "check+open", "check.deep+open", "check.nest+cards", "check.nest+open"];
type Operator = dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>;
fn macros_text(at: usize) -> Vec<String> {
    let ns = format!("app{}/w{at}", at % 5);
    vec![format!("(deduce {{:when #{{(?f :syntax/form `({ns} {{:title ?t :rank ?r}}))}} :assert #{{(?f :syntax/expansion* `(claim (:open/title{at} text) :demo.open/t{at}))}}}})")]
}
async fn seed_macros(site: &Site, count: usize) -> Result<()> {
    use dialog_notation::syntax_rules::stored;
    let tree = |t: &str| -> Result<dialog_notation::Syntax> { Ok(dialog_notation::Syntax::try_from(&dialog_notation::read(t)?[0])?) };
    let mut t = site.branch.transaction();
    let mut rules = Vec::new();
    if count > 0 {
        let claims = [tree("(claim (:deep/part* any) :app.deep/part)")?];
        rules.push(stored(&tree("(deduce {:when #{(?f :syntax/form `(app/deep ?t))} :assert #{(?f :deep/part* ?t)}})")?, &claims)?);
        rules.push(stored(&tree("(deduce {:when #{(?f :syntax/form `(app/deep ?t)) (?f :deep/part* ?p)} :assert #{(?f :syntax/expansion* `(claim (:open/x text) :demo.open/x))}})")?, &claims)?);
    }
    if count > 0 {
        for at in 0..4 {
            let to = if at == 3 { "`(claim (:open/y text) :demo.open/y)".to_string() } else { format!("`(nest{}/w ?t)", at + 1) };
            rules.push(stored(&tree(&format!("(deduce {{:when #{{(?f :syntax/form `(nest{at}/w ?t))}} :assert #{{(?f :syntax/expansion* {to})}}}})"))?, &[])?);
        }
    }
    for at in 0..count { for text in macros_text(at) { rules.push(stored(&tree(&text)?, &[])?); } }
    let mut bytes = 0;
    for rule in rules { bytes += format!("{:?}", rule.value()).len(); t = t.assert(rule); }
    println!("%% {count} macros, {bytes} bytes as debug text");
    t.commit().publish().perform(&site.operator).await?;
    Ok(())
}
static REFUSED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
async fn before(way: &str, branch: &dialog_repository::Branch, operator: &Operator) -> Result<()> {
    if way.contains("check") {
        let text = if way.contains("nest") { "(nest0/w \"a\")" } else if way.contains("deep") { "(app/deep \"a\")" } else { "(app2/w7 {:title \"a\" :rank \"b\"})" };
        let analyzer = dialog_notation::Analyzer::new()?;
        dialog_notation::syntax_rules::check(&analyzer, branch, text, operator).await?.refusals().for_each(|said| { REFUSED.fetch_add(1, std::sync::atomic::Ordering::Relaxed); if std::env::var("SAY").is_ok() { println!("%% refused {way}: {said:?}"); } });
    }
    Ok(())
}
