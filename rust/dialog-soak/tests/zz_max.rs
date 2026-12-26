//! Trips, blocks and rows of joins read by a replica that holds none of the tree.
#[cfg(not(target_arch = "wasm32"))]
#[allow(deprecated, unused)]

use std::ops::Range;

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, FetchBudget, Instruction, Speculation, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::rule::canonical::Label;
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_remote_fs::FsAddress;
use dialog_remote_fs::simulation;
use dialog_repository::{
    Branch, ConnectedReplica, Download, LayerDeclaration, LayerType, Repository,
    RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use serde_json::json;

type Operator = Peer<VolatileSpace, Session>;

fn fact(the: &str, of: &str, is: &str) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: the.parse()?,
            of: of.parse()?,
            is: Value::String(is.into()),
        },
        Cardinality::One,
    ))
}

/// The replica of `subject` served at `address`, as `operator` reaches it
/// through a contact, the peer `vault`.
async fn connect(
    address: SiteAddress,
    vault: &Did,
    subject: Did,
    operator: &Operator,
) -> Result<ConnectedReplica> {
    contact(vault)
        .add_address(address)
        .name("origin")
        .perform(operator)
        .await?;
    Ok(contact("origin")
        .connect()
        .repository(subject)
        .open()
        .perform(operator)
        .await?)
}

use dialog_notation::{Analyzer, Step, check, live::Live};
use dialog_query::Environment;
fn put(c: &mut Changes, the: &str, of: &str, is: Value) { c.associate(the.parse().unwrap(), of.parse().unwrap(), is, Cardinality::Many) }
#[tokio::test(flavor = "current_thread")]
async fn zz_numbers() -> Result<()> {
    tokio::time::pause();
    let docs: usize = std::env::var("DOCS").ok().and_then(|m| m.parse().ok()).unwrap_or(1500);
    let texts = [
        ("old: greatest = natural", "(select (?c :c/m* (max ?n)) (?c :c/n ?n))"),
        ("max, by a fact", "(select (?c :c/n ?k) (?c :c/m* (max ?n)))"),
        ("two facts", "(select (?c :c/n ?k) (?c :c/x ?w))"),
        ("many beside a fact", "(select (?c :c/n ?k) (?c :c/m* ?n))"),
        ("elected record", "(select (?c :c/top {:top ?n}))"),
        ("concept of the max", "(select (?c :c/best ?n))"),
        ("concept of two", "(select (?c :c/two ?n))"),
    ];
    const CLAIMS: &str = "(claim (:c/n natural) :fm.c/n) (claim (:c/i integer) :fm.c/i) (claim (:c/f float) :fm.c/f) (claim (:c/k natural) :fm.c/k) (claim (:c/x text) :fm.c/x) (claim (:c/s* text) :fm.c/s) (claim (:c/m* natural) :fm.c/m)";
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    for said in claims.refusals() { panic!("{}", said.message); }
    analyzer.applied(&claims);
    let mut rules: Vec<&str> = vec![CLAIMS];
    for text in ["(concept (?c :c/best ?n) (?c :c/m* (max ?n)))", "(concept (?c :c/worst ?n) (?c :c/m* (min ?n)))", "(concept (?c :c/top {:top (max ?n)}) (?c :c/m* ?n))", "(concept (?c :c/two ?n) (?c :c/n ?n) (?c :c/x _))"] {
        let checked = check(&analyzer, text);
        if let Some(said) = checked.refusals().next() { println!("TRIPS refused | {text} | {:.200}", said.message); continue; }
        analyzer.applied(&checked); rules.push(text);
    }
    let reads: Vec<(String, dialog_notation::Query)> = texts.iter().flat_map(|(name, text)| [(format!("{name}, all"), text.to_string()), (format!("{name}, one"), text.replace("?c", "c:00300"))]).filter_map(|(name, text)| {
        let checked = check(&analyzer, &text);
        if let Some(said) = checked.refusals().next() { println!("TRIPS refused | {name} | {:.220}", said.message); return None; }
        checked.steps().iter().find_map(|step| match step { Step::Query(query) => Some((name.clone(), (**query).clone())), _ => None })
    }).collect();
    for ahead in [true, false] { for (name, query) in &reads {
        let seed = Seed::new(7); let _entropy: entropy::Seeded = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile.space(seed.name("rec")).create().with_credential(seed.signer("space").await?).perform(&operator).await?;
        let location = Location::new(Directory::Temp, unique_name("rec"));
        let files = FileSystem::open(&location).await?;
        repository.did().credential().key("self").save(dialog_credentials::Credential::Signer(repository.credential().clone())).perform(&files).await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let vault = seed.signer("vault").await?.did();
        let remote = connect(address.clone(), &vault, repository.did(), &operator).await?;
        let upstream = repository.branch("main").open().perform(&operator).await?;
        let served = remote.branch("main").open().perform(&operator).await?;
        upstream.set_upstream(served).perform(&operator).await?;

        let mut c = Changes::new();
        for at in 0..docs { let of = format!("c:{at:05}");
            let length = 1 + at % 7; let n = 1 + (at / 7) % 7;
            put(&mut c, "fm.c/n", &of, Value::UnsignedInt(n as u128));
            put(&mut c, "fm.c/k", &of, Value::UnsignedInt(1 + n as u128));
            put(&mut c, "fm.c/i", &of, Value::SignedInt(n as i128));
            put(&mut c, "fm.c/f", &of, Value::Float(n as f64));
            put(&mut c, "fm.c/x", &of, Value::String("w".repeat(length)));
            for s in 0..length { put(&mut c, "fm.c/s", &of, Value::String(format!("s{s}"))); put(&mut c, "fm.c/m", &of, Value::UnsignedInt(1 + s as u128)); }
            put(&mut c, "fm.c/other", &of, Value::String(format!("{at:0>200}"))); }
        let t = upstream.transaction().integrate(c);
        t.commit().publish().perform(&operator).await?;
        let mut told = Analyzer::new()?;
        for text in &rules { let checked = check(&told, text); dialog_notation::apply(&mut told, &upstream, &checked, &operator).await?; }
        upstream.push().perform(&operator).await?.context("push")?;
        let joiner = Seed::new(9);
        let (session, peer) = joiner.session_with_peer().await;
        if !ahead { Provider::<Speculation>::execute(&session, ()).await.set_budget(FetchBudget::ZERO); }
        peer.access().save(repository.access().claim(&repository).delegate(peer.did()).perform(&operator).await?).perform(&session).await?;
        let replica = peer.space(joiner.name("replica")).open().perform(&session).await?;
        let origin = connect(address, &vault, repository.did(), &session).await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = origin.branch("main").open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        branch.pull(Download::MinimalRanges).perform(&session).await?.context("adopts")?;

        simulation::lockstep(true);
        let (trips, gets) = (simulation::longest_chain(), simulation::get_ledger());
        let rows = Live::new(branch.clone()).select(query.clone(), &session).await?;
        let (t, b) = (simulation::longest_chain() - trips, simulation::get_ledger().since(&gets).unique_blocks());
        simulation::lockstep(false);
        println!("TRIPS {} | {name:<28} | trips {t:>3} blocks {b:>4} rows {}", if ahead { "ahead" } else { "ondem" }, rows.len());
    } }
    Ok(())
}

struct Rng(u64);
impl Rng { fn below(&mut self, n: usize) -> usize { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; ((self.0 >> 11) % n as u64) as usize }
    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str { of[self.below(of.len())] } }
/// Debug text whose maps come in no order: its words sorted.
fn words(of: &impl std::fmt::Debug) -> String { let text = format!("{of:?}"); let mut words: Vec<&str> = text.split(|c: char| !(c.is_alphanumeric() || "-_./?:*#".contains(c))).filter(|w| !w.is_empty()).collect(); words.sort(); words.join(" ") }
fn told(rng: &mut Rng, made: bool) -> String {
    let vars = ["?a", "?b", "?c", "?d"]; let ents = ["?e", "?e", "?e", "?o"];
    let rels = ["n", "i", "f", "g", "j", "a", "x", "b", "u", "n", "i", "x"];
    let mut out = vec![format!("(?e :c/{} {})", rng.pick(&rels), rng.pick(&vars))];
    for _ in 0..1 + rng.below(4) {
        let (e, v, w) = (rng.pick(&ents), rng.pick(&vars), rng.pick(&vars));
        out.push(match rng.below(if made { 15 } else { 12 }) {
            0..=4 => format!("({e} :c/{} {v})", rng.pick(&rels)),
            5 => format!("({v} = {w})"),
            6 => format!("({v} {} {w})", rng.pick(&["<", "<=", ">", ">="])),
            7 => format!("({v} {} {})", rng.pick(&["<", "=", ">="]), rng.pick(&["3", "3.0", "-2", "2.5", "\"m\""])),
            8 => format!("(unless (?e :c/{} {}))", rng.pick(&rels), rng.pick(&["_", "?a", "?b"])),
            9 => format!("(?e :c/{} (option {v}))", rng.pick(&rels)),
            10 => format!("({v} {} {w})", rng.pick(&["text/upper-case", "text/reverse"])),
            11 => format!("(?e :c/s* {v})"),
            12 => format!("({v} text/length {w})"),
            13 => format!("({{:of {v} :with 1}} math/sum {w})"),
            _ => format!("(?e :c/{} ({} {v}))", rng.pick(&["s*", "m*"]), rng.pick(&["count", "max"])),
        });
    }
    out.join(" ")
}
#[test]
fn zz_plans() -> Result<()> {
    use std::fmt::Write as _;
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, "(claim (:c/n natural) :fm.c/n) (claim (:c/i integer) :fm.c/i) (claim (:c/f float) :fm.c/f) (claim (:c/g float32) :fm.c/g) (claim (:c/j integer8) :fm.c/j) (claim (:c/a any) :fm.c/a) (claim (:c/x text) :fm.c/x) (claim (:c/b boolean) :fm.c/b) (claim (:c/u entity) :fm.c/u) (claim (:c/s* text) :fm.c/s) (claim (:c/m* natural) :fm.c/m) (claim (:out/r any) :fm.out/r)");
    for said in claims.refusals() { panic!("{}", said.message); }
    analyzer.applied(&claims);
    let count: usize = std::env::var("CASES").ok().and_then(|m| m.parse().ok()).unwrap_or(1000);
    for made in [false, true] { let mut rng = Rng(0x9E37_79B9_7F4A_7C15); for at in 0..count {
        let premises = told(&mut rng, made);
        for (place, text) in [("select", format!("(select {premises})")), ("deduce", format!("(deduce (?e :out/r ?a) {premises})"))] {
            let checked = check(&analyzer, &text);
            let mut say = String::new();
            for said in checked.refusals() { write!(say, "refused {} ;; ", said.message.replace('\n', " "))?; }
            if say.is_empty() { for step in checked.steps() {
                let rules: Vec<DeductiveRule> = match step { Step::Query(q) => q.rule.iter().chain(&q.laid).cloned().collect(), Step::Deduce(rule) => vec![(**rule).clone()], _ => vec![] };
                if let Step::Query(q) = step { write!(say, "ask {} ;; ", words(&q.select))?; }
                for rule in rules { let plan = rule.plan(&Environment::new());
                    write!(say, "plan cost {} placed {} checks {} ;; ", plan.cost, plan.placed, words(&plan.checks))?;
                    for one in &plan.steps { write!(say, "| {} ", words(one))?; } }
            } }
            println!("PLAN\t{made}\t{at}\t{place}\t{text}\t{say}");
        }
    } }
    Ok(())
}
