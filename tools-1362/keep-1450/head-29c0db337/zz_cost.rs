//! What a view costs a cold replica, and each poll after one write; and the time of polls at size.
use super::*;
use crate::key_range_trips::{Cost, SiteK as Site, site_of};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{FetchBudget, Speculation};
use dialog_peer::helpers::Seed;
use dialog_remote_fs::simulation;
use dialog_repository::{Download, RepositoryExt as _, contact};
use dialog_varsig::Principal as _;
const DOC: &str = r#"(claim (:z/title text) {:the :x.z/title :cardinality :one}) (claim (:z/by entity) {:the :x.z/by :cardinality :one}) (claim (:z/name text) {:the :x.z/name :cardinality :one})
(claim (:z/note text) {:the :x.z/note :cardinality :one}) (claim (:z/has* entity) :x.z/has) (claim (:z/to* entity) :x.z/to) (claim (:z/tag* text) :x.z/tag) (claim (:z/log {text entity}) {:the :x.z.log :cardinality :one}) (claim (:z/view {:html any}) {:the :x.z/view})"#;
const VIEWS: [(&str, &str); 13] = [
 ("sections, messages, author", "(?p :z/title ?h) (?p :z/has* ?s) (?s :z/has* ?m) (?m :z/by ?w) (?w :z/name ?n) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?s] [:ul ... #{[:li {:of ?m} [:b ?n]]}]]}]])"),
 ("two lists beside", "(?p :z/title ?h) (?p :z/has* ?s) (?s :z/has* ?m) (?s :z/tag* ?t) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?s] [:ul ... #{[:li [:b ?m]]}] [:ul ... #{[:li [:b ?t]]}]]}]])"),
 ("one list twice", "(?p :z/title ?h) (?p :z/has* ?s) (?s :z/has* ?m) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?s] [:ul ... #{[:li [:b ?m]]}] [:ol [:li [:ul ... #{[:li [:b ?m]]}]]]]}]])"),
 ("one page list twice", "(?p :z/title ?h) (?p :z/has* ?s) (?s :z/has* ?m) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?s] [:ul ... #{[:li [:b ?m]]}]]}] [:div [:ul ... #{[:li [:b ?s]]}]]])"),
 ("one value, two lists", "(?p :z/title ?h) (?p :z/has* ?s) (?s :z/by ?w) (?w :z/tag* ?t) (?w :z/name ?n) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?s] [:ul ... #{[:li [:b ?n]]}] [:ul ... #{[:li [:b ?t] [:i ?n]]}]]}]])"),
 ("row by two ways", "(?p :z/title ?h) (?p :z/has* ?s) (?s :z/has* ?m) (?p :z/to* ?m) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?m] [:ul ... #{[:li [:b ?s]]}]]}]])"),
 ("log and list", "(?p :z/title ?h) (?p :z/log {?k ?m}) (?m :z/tag* ?t) (?view = [:main [:b ?h] [:ol ... {?k [:li [:b ?m] [:ul ... #{[:li [:b ?t]]}]]}]])"),
 ("three deep", "(?p :z/title ?h) (?p :z/has* ?s) (?s :z/has* ?m) (?m :z/tag* ?t) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?s] [:ul ... #{[:li [:b ?m] [:ul ... #{[:li [:b ?t]]}]]}]]}]])"),
 ("two lists, two ways", "(?p :z/title ?h) (?p :z/has* ?s) (?s :z/has* ?m) (?p :z/to* ?m) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?m]]}] [:ul ... #{[:li [:b ?s]]}]])"),
 ("one author, lists beside", "(?p :z/title ?h) (?p :z/has* ?s) (?s :z/by ?w) (?s :z/has* ?m) (?m :z/by ?w) (?w :z/tag* ?t) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?s] [:ul ... #{[:li [:b ?m] [:i ?w]]}] [:ul ... #{[:li [:b ?t] [:i ?w]]}]]}]])"),
 ("shared above, list twice", "(?p :z/title ?h) (?p :z/by ?w) (?p :z/tag* ?t) (?w :z/tag* ?t) (?p :z/has* ?s) (?s :z/by ?w) (?s :z/has* ?m) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?s] [:i ?w]]}] [:ul ... #{[:li [:b ?m] [:i ?w]]}]])"),
 ("entries by author", "(?p :z/title ?h) (?p :z/log {?k ?m}) (?m :z/by ?w) (?w :z/name ?n) (?w :z/tag* ?t) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?n] [:ul ... #{[:li [:b ?k]]}] [:ul ... #{[:li [:b ?t]]}]]}]])"),
 ("ring", "(?p :z/title ?h) (?p :z/has* ?s) (?s :z/has* ?m) (?m :z/by ?w) (?s :z/by ?w) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?s] [:ul ... #{[:li [:b ?m]]}]]}]])"),
];
const ASK: &str = "(select (page:1 :z/view {:html ?view}))";
fn view(at: usize) -> String { format!("(view/html (?p :z/view ?view) {})", VIEWS[at].1) }
fn facts(sections: usize, each: usize) -> String {
    let mut t = String::from("(assert (page:1 :z/title \"T\")) (assert (page:1 :z/by w:3 :z/tag* \"t3\"))\n"); let m = sections * each;
    for w in 0..20 { t += &format!("(assert (w:{w} :z/name \"N{w}\" :z/tag* \"t{w}\"))\n"); }
    for s in 0..sections { t += &format!("(assert (page:1 :z/has* s:{s})) (assert (s:{s} :z/by w:{} :z/tag* \"a{s}\" :z/tag* \"b{s}\"))\n", s % 20);
        for e in 0..each { let i = s * each + e; t += &format!("(assert (s:{s} :z/has* m:{i})) (assert (m:{i} :z/by w:{} :z/tag* \"x{}\"))\n", i % 20, i % 7); if i % 3 == 0 { t += &format!("(assert (page:1 :z/to* m:{i}))\n"); } if i * 5 < m { t += &format!("(assert (page:1 :z/log {{\"k{i:05}\" m:{i}}}))\n"); } } }
    t
}
async fn cold(site: &Site, at: usize, ahead: bool) -> Result<Vec<Cost>> {
    let joiner = Seed::new(9_380); let _e: entropy::Seeded = joiner.entropy(); let (session, peer) = joiner.session_with_peer().await;
    if !ahead { Provider::<Speculation>::execute(&session, ()).await.set_budget(FetchBudget::ZERO); }
    peer.access().save(site.repository.access().claim(&site.repository).delegate(peer.did()).perform(&site.operator).await?).perform(&session).await?;
    let replica = peer.space(joiner.name("replica")).open().perform(&session).await?;
    let origin = contact(site.vault.clone()); origin.clone().add_address(site.address.clone()).name("origin").perform(&session).await?;
    let remote = origin.connect().repository(site.repository.did()).open().perform(&session).await?;
    let branch = replica.branch("main").open().perform(&session).await?; let tracked = remote.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?; branch.pull(Download::MinimalRanges).perform(&session).await?;
    let v = view(at); let sub = subscription_of(&[DOC, &v], ASK)?; let mut lv = Live::new(branch.clone()).watch(&sub)?; let mut out = Vec::new();
    for _ in 0..2 {
        simulation::lockstep(true); simulation::reset_tally(); let (c, t, g) = (simulation::longest_chain(), simulation::tally(), simulation::get_ledger());
        let r = lv.poll(&session).await; out.push(Cost { trips: simulation::longest_chain() - c, requests: simulation::tally().since(&t).total().0, blocks: simulation::get_ledger().since(&g).unique_blocks() });
        simulation::lockstep(false); r?;
    }
    for (i, text) in [format!("(assert (s:3 :z/has* m:n{at}{ahead})) (assert (page:1 :z/to* m:n{at}{ahead})) (assert (page:1 :z/log {{\"y{at}{ahead}\" m:n{at}{ahead}}})) (assert (m:n{at}{ahead} :z/by w:3 :z/tag* \"q\"))"), format!("(retract (s:3 :z/has* m:n{at}{ahead})) (assert (m:n{at}{ahead} :z/by w:9))")].into_iter().enumerate() {
        let up = site.repository.branch("main").open().perform(&site.operator).await?; let mut a = Analyzer::new()?; let told = check(&a, DOC); a.applied(&told); let c = check(&a, &text); assert_eq!(c.refusals().next().map(|r| r.message.clone()), None, "{i}");
        dialog_notation::apply(&mut a, &up, &c, &site.operator).await?; up.refresh(&site.operator).await?; let stack = up.stack().perform(&site.operator).await?; stack.sync(Download::MinimalRanges).perform(&site.operator).await?;
        branch.pull(Download::MinimalRanges).perform(&session).await?; branch.refresh(&session).await?;
        simulation::lockstep(true); simulation::reset_tally(); let (c, t, g) = (simulation::longest_chain(), simulation::tally(), simulation::get_ledger());
        let r = lv.poll(&session).await; out.push(Cost { trips: simulation::longest_chain() - c, requests: simulation::tally().since(&t).total().0, blocks: simulation::get_ledger().since(&g).unique_blocks() });
        simulation::lockstep(false); if r?.is_empty() { println!("  {at} write {i}: no answers"); }
    }
    Ok(out)
}
#[tokio::test(start_paused = true)]
async fn zz_trips() -> Result<()> {
    let site = site_of(&format!("{DOC}\n{}", facts(30, 40))).await?;
    for (at, (name, _)) in VIEWS.iter().enumerate() {
        if !refusals_of(&view(at)).is_empty() { println!("COST {name}: refused {:?}", refusals_of(&view(at)).first().map(|m| m[..m.len().min(120)].to_string())); continue; }
        for ahead in [false, true] { match cold(&site, at, ahead).await { Ok(c) => println!("COST {name} ahead={ahead}: {}", c.iter().map(|c| format!("{}/{}/{}", c.trips, c.requests, c.blocks)).collect::<Vec<_>>().join("  ")), Err(e) => println!("COST {name}: ERR {e:#}") } }
    }
    Ok(())
}
fn refusals_of(v: &str) -> Vec<String> { check(&analyzer().unwrap(), &format!("{DOC}\n{v}")).refusals().map(|r| r.message.clone()).collect() }
#[tokio::test(flavor = "multi_thread")]
async fn zz_time() -> Result<()> {
    let mut nb = Notebook::open().await?; write(&mut nb, DOC).await?; write(&mut nb, &facts(30, 40)).await?;
    for (at, (name, _)) in VIEWS.iter().enumerate() {
        if !refusals_of(&view(at)).is_empty() { continue; }
        let v = view(at); let sub = subscription_of(&[DOC, &v], ASK)?; let mut lv = Live::new(nb.branch.clone()).watch(&sub)?; let mut mount = Mount::new(lv.chains().to_vec())?;
        let a = std::time::Instant::now(); mount.apply(lv.poll(&nb.operator).await?)?; let first = a.elapsed(); let (mut change, mut other, mut edits) = (vec![], vec![], 0);
        for i in 0..20 {
            write(&mut nb, &if i % 2 == 0 { format!("(assert (s:{i} :z/has* m:9{i}{at})) (assert (page:1 :z/to* m:9{i}{at})) (assert (page:1 :z/log {{\"z{i}{at}\" m:9{i}{at}}})) (assert (m:9{i}{at} :z/by w:{i} :z/tag* \"q\"))") } else { format!("(retract (s:{} :z/has* m:9{}{at}))", i - 1, i - 1) }).await?;
            nb.branch.refresh(&nb.operator).await?; let a = std::time::Instant::now(); edits += mount.apply(lv.poll(&nb.operator).await?)?.len(); change.push(a.elapsed().as_micros());
            write(&mut nb, &format!("(assert (other:{i} :z/note \"n\"))")).await?; nb.branch.refresh(&nb.operator).await?; let a = std::time::Instant::now(); mount.apply(lv.poll(&nb.operator).await?)?; other.push(a.elapsed().as_micros());
        }
        change.sort(); other.sort(); println!("TIME {name}: first {:.1} ms, change {:.1} ms, unrelated {:.2} ms (median of 20), {edits} edits", first.as_secs_f64() * 1e3, change[10] as f64 / 1e3, other[10] as f64 / 1e3);
    }
    Ok(())
}

/// env VS: views a line; N: sections of 40 messages, a list
#[tokio::test(flavor = "multi_thread")]
async fn zz_grow() -> Result<()> {
    for n in std::env::var("N")?.split(',').map(|n| n.parse::<usize>().unwrap()) {
        let mut nb = Notebook::open().await?; write(&mut nb, DOC).await?; write(&mut nb, &facts(n, 40)).await?;
        for (at, line) in std::fs::read_to_string(std::env::var("VS")?)?.lines().filter(|l| !l.is_empty()).enumerate() {
            let v = format!("(view/html (?p :z/view ?view) {line})"); if let Some(w) = refusals_of(&v).first() { println!("GROW {at} {n}: refused {}", &w[..w.len().min(90)]); continue; }
            let sub = subscription_of(&[DOC, &v], ASK)?; let mut lv = Live::new(nb.branch.clone()).watch(&sub)?; let mut mount = Mount::new(lv.chains().to_vec())?; let mut html = HtmlMount::new(StringHost::default(), Places::shaped(&sub.shaped, &dialog_html::policies())?)?;
            let a = std::time::Instant::now(); html.apply(&mount.apply(lv.poll(&nb.operator).await?)?)?; let first = a.elapsed(); let mut change = vec![]; let len = html.host().html().len();
            for i in 0..6 { write(&mut nb, &if i % 2 == 0 { format!("(assert (s:{i} :z/has* m:9{i}{at})) (assert (page:1 :z/has* m:9{i}{at})) (assert (page:1 :z/to* m:9{i}{at})) (assert (page:1 :z/log {{\"z{i}{at}\" m:9{i}{at}}})) (assert (m:9{i}{at} :z/by w:{i} :z/tag* \"q\"))") } else { format!("(retract (s:{} :z/has* m:9{}{at})) (retract (page:1 :z/log {{\"z{}{at}\" m:9{}{at}}}))", i - 1, i - 1, i - 1, i - 1) }).await?;
                nb.branch.refresh(&nb.operator).await?; let a = std::time::Instant::now(); mount.apply(lv.poll(&nb.operator).await?)?; change.push(a.elapsed().as_micros()); }
            change.sort(); println!("GROW {at} {n}: first {:.1} ms, change {:.1} ms, page {len} bytes", first.as_secs_f64() * 1e3, change[3] as f64 / 1e3);
        }
    }
    Ok(())
}

/// env VS, N: for each view, what a change of one entry costs each level: whole evaluations, and the rows.
#[tokio::test(flavor = "multi_thread")]
async fn zz_ev() -> Result<()> {
    let n: usize = std::env::var("N")?.parse()?; let mut nb = Notebook::open().await?; write(&mut nb, DOC).await?; write(&mut nb, &facts(n, 40)).await?;
    for (at, line) in std::fs::read_to_string(std::env::var("VS")?)?.lines().filter(|l| !l.is_empty()).enumerate() {
        let v = format!("(view/html (?p :z/view ?view) {line})"); if !refusals_of(&v).is_empty() { println!("EV {at} refused"); continue; }
        let sub = subscription_of(&[DOC, &v], ASK)?; if std::env::var("DBG").is_ok() { println!("SHAPE {at} {:#?}", sub.shaped); }
        let mut p = Page::new(&nb, &[DOC, &v], ASK)?; p.step(&nb).await?;
        for (i, w) in [format!("(assert (page:1 :z/log {{\"z{at}\" m:n{at}}}))"), format!("(assert (m:n{at} :z/by w:1))"), format!("(assert (m:n{at} :z/tag* \"q\"))"), format!("(retract (page:1 :z/log {{\"z{at}\" m:n{at}}}))"), format!("(assert (other:{at} :z/note \"n\"))")].iter().enumerate() {
            write(&mut nb, w).await?; nb.branch.refresh(&nb.operator).await?; let a = std::time::Instant::now(); p.leveled.poll(&nb.operator).await.map(|f| p.mount.apply(f))??; println!("EV {at} write {i}: {:.1} ms, whole {:?}", a.elapsed().as_secs_f64() * 1e3, p.leveled.counts());
        }
    }
    Ok(())
}
