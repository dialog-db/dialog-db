use super::*;
use std::collections::{BTreeMap, BTreeSet};
use dialog_html::{Datum, Fired, wire::WireHost};
use dialog_notation::view::mount::Edit;
const DOC: &str = r#"
(claim (:z/title text) {:the :x.z/title :cardinality :one})
(claim (:z/name text) {:the :x.z/name :cardinality :one})
(claim (:z/inside entity) {:the :x.z/inside :cardinality :one})
(claim (:z/has* entity) :x.z/has)
(claim (:z/to* entity) :x.z/to)
(claim (:z/block* entity) :x.z/block)
(claim (:z/log {text entity}) {:the :x.z.log :cardinality :one})
(claim (:z/open {:item entity :list entity :why text}) :x.z/open)
(claim (:z/done {:item entity :list entity :why text}) :x.z/done)
(claim (:z/view {:html any}) {:the :x.z/view})"#;
const ASK: &str = "(select (page:1 :z/view {:html ?view}))";
struct R(u64);
impl R { fn n(&mut self, n: usize) -> usize { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; ((self.0 >> 11) % n as u64) as usize }
 fn p(&mut self, pct: usize) -> bool { self.n(100) < pct } }
/// A page as a browser keeps it: a tree made only of the ops it was sent.
struct Client { leveled: Leveled, mount: Mount, html: HtmlMount<WireHost>, nodes: BTreeMap<u32, HtmlNode>, kids: BTreeMap<Option<u32>, Vec<u32>>, up: BTreeMap<u32, Option<u32>> }
#[derive(Default)] struct Did { across: usize, within: usize, same: usize, insert: usize }
impl Client {
    fn new(nb: &Notebook, docs: &[&str]) -> Result<Client> {
        let s = subscription_of(docs, ASK)?; let leveled = Live::new(nb.branch.clone()).watch(&s)?; let mount = Mount::new(leveled.chains().to_vec())?;
        Ok(Client { html: HtmlMount::new(WireHost::new(), Places::shaped(&s.shaped, &dialog_html::policies())?)?, leveled, mount, nodes: BTreeMap::new(), kids: BTreeMap::new(), up: BTreeMap::new() })
    }
    async fn step(&mut self, nb: &Notebook, d: &mut Did) -> Result<()> {
        nb.branch.refresh(&nb.operator).await?;
        let edits = self.mount.apply(self.leveled.poll(&nb.operator).await?)?;
        for e in &edits { match e { Edit::Move { from, to, .. } => { let c = |p: &[dialog_notation::view::mount::Step]| p.iter().map(|s| s.chain).collect::<Vec<_>>(); if from == to { d.same += 1 } else if c(from) == c(to) { d.within += 1 } else { d.across += 1 } } Edit::Insert { .. } => d.insert += 1, _ => {} } }
        if std::env::var("EDITS").is_ok() { let n = |p: &[dialog_notation::view::mount::Step]| p.iter().skip(1).map(|s| format!("{}:{}", s.chain, s.key.values().iter().map(|v| format!("{:?}", v.1).replace("Some(Entity(", "").replace("))", "")).collect::<Vec<_>>().join("+"))).collect::<Vec<_>>().join("/"); for e in &edits { println!("  EDIT {}", match e { Edit::Move { from, to, .. } => format!("move {} -> {}", n(from), n(to)), Edit::Insert { path, .. } => format!("insert {}", n(path)), Edit::Remove { path } => format!("remove {}", n(path)), Edit::Set { path, .. } => format!("set {}", n(path)) }); } println!("  --"); }
        self.html.apply(&edits)?;
        for op in self.html.host_mut().take() { match op {
            WireOp::Begin { .. } => { self.nodes.clear(); self.kids.clear(); self.up.clear(); }
            WireOp::Create { id, node } => { self.nodes.insert(id, node); }
            WireOp::Set { id, node } => { let was = self.nodes.get(&id).ok_or_else(|| anyhow::anyhow!("set of a node that is gone"))?;
                if let (HtmlNode::Element { tag: a, .. }, HtmlNode::Element { tag: b, .. }) = (was, &node) && a != b { anyhow::bail!("a set changes the tag {a} to {b}"); }
                // a set removes only what it lists
                if let (HtmlNode::Element { attributes: a, .. }, HtmlNode::Element { attributes: b, .. }) = (was, &node) { for (n, v) in a { if v.is_some() && !b.iter().any(|x| x.0 == *n) { anyhow::bail!("a set leaves the attribute {n}"); } } }
                self.nodes.insert(id, node); }
            WireOp::Place { id, parent, before } => { self.out(id); let k = self.kids.entry(parent).or_default(); let at = match before { None => k.len(), Some(b) => k.iter().position(|x| *x == b).ok_or_else(|| anyhow::anyhow!("placed before a node that is not there"))? }; k.insert(at, id); self.up.insert(id, parent); }
            WireOp::Remove { id, dropped } => { self.out(id); for x in dropped { self.nodes.remove(&x); self.kids.remove(&Some(x)); self.up.remove(&x); } }
        } }
        Ok(())
    }
    fn out(&mut self, id: u32) { if let Some(p) = self.up.remove(&id) && let Some(k) = self.kids.get_mut(&p) { k.retain(|x| *x != id); } }
    fn draw(&self, at: Option<u32>) -> String {
        self.kids.get(&at).into_iter().flatten().map(|id| match &self.nodes[id] {
            HtmlNode::Text(t) => t.clone(),
            HtmlNode::Element { tag, attributes, events, .. } => {
                let a: String = attributes.iter().filter_map(|(n, v)| v.as_ref().map(|v| format!(" {n}=\"{v}\""))).collect();
                let e: String = events.iter().map(|b| format!(" on{}={{{}}}", b.kind, if b.posts { match self.html.fired(&Fired { binding: b.binding, data: b.reads.iter().map(|_| Datum::Absent).collect() }) { Ok(c) => c.text().unwrap_or_else(|e| format!("{e}")), Err(e) => format!("REFUSED {e}") } } else { "-".into() })).collect();
                format!("<{tag}{a}{e}>{}</{tag}>", self.draw(Some(*id))) }
        }).collect()
    }
}
fn repeat(r: &mut R, id: &mut usize, from: &str, outer: &[String], depth: usize, deep: usize, b: &mut Vec<String>) -> String {
    *id += 1; let i = *id; let m = format!("?m{i}"); let rel = if std::env::var("NEST").is_ok() && r.p(85) { [["has", "has", "log"], ["to", "to", "log"], ["log", "inside", "to"]][(depth - 1).min(2)][r.n(3)] } else { ["has", "to", "log", "log", "inside", "has", "to"][r.n(7)] };
    b.push(match rel { "log" => format!("({from} :z/log {{?k{i} {m}}})"), "inside" => format!("({m} :z/inside {from})"), _ => format!("({from} :z/{rel}* {m})") });
    if r.p(10) { b.push(format!("(unless (?p :z/block* {m}))")); }
    let tag = ["li", "li", "li", "li", "p"][r.n(5)];
    let anc = outer[r.n(outer.len())].clone(); let mut at = String::new();
    if r.p(60) { at += &format!(" :of {m}"); }
    if r.p(35) { at += &format!(" :class \"{}\"", ["open", "done"][r.n(2)]); }
    if r.p(25) { at += &format!(" :title {anc}"); }
    let event = |r: &mut R| format!(":onclick (:z/{}! {{:item {m} :list {} :why \"{}\"}})", ["open", "done"][r.n(2)], outer[r.n(outer.len())], ["a", "b"][r.n(2)]);
    if r.p(35) { at += &format!(" {}", event(r)); }
    let mut row = format!("[:{tag}"); if !at.is_empty() { row += &format!(" {{{}}}", at.trim()); }
    if r.p(35) { row += [" \"open\"", " \"done\""][r.n(2)]; }
    if r.p(40) { b.push(format!("({m} :z/name ?n{i})")); row += &if r.p(50) { format!(" [:b ?n{i}]") } else { format!(" ?n{i}") }; }
    if r.p(25) { row += &format!(" [:button {{{}}} \"x\"]", event(r)); }
    if rel == "log" && r.p(40) { row += &format!(" [:s ?k{i}]"); }
    if depth < deep { let mut o = outer.to_vec(); o.push(m.clone()); for _ in 0..(if std::env::var("NEST").is_ok() { [1, 1, 1, 2, 2] } else { [0, 0, 1, 1, 2] })[r.n(5)] { row += &format!(" [:ul {}]", repeat(r, id, &m, &o, depth + 1, deep, b)); } }
    if !row.contains(&m) && !row.contains(&format!("?n{i}")) { row = row.replacen(&format!("[:{tag}"), &format!("[:{tag} [:i {{:of {m}}}]"), 1); if row.contains("] {") { row = row.replacen(&format!(" [:i {{:of {m}}}]"), "", 1); let at = row.find('}').unwrap(); row.insert_str(at, &format!(" :of {m}")); } }
    row += "]"; if rel == "log" && r.p(75) { format!("... {{?k{i} {row}}}") } else { format!("... #{{{row}}}") }
}
type W = BTreeSet<(String, &'static str, String, String)>; // of, rel, key, is
fn form(x: &(String, &'static str, String, String)) -> String { let (of, rel, k, is) = x; match *rel { "log" => format!("({of} :z/log {{\"{k}\" {is}}})"), "name" => format!("({of} :z/name \"{is}\")"), "inside" => format!("({is} :z/inside {of})"), _ => format!("({of} :z/{rel}* {is})") } }
fn put(f: &mut W, x: (String, &'static str, String, String)) -> String { match x.1 { "log" => f.retain(|y| !(y.0 == x.0 && y.1 == "log" && y.2 == x.2)), "name" => f.retain(|y| !(y.0 == x.0 && y.1 == "name")), "inside" => f.retain(|y| !(y.1 == "inside" && y.3 == x.3)), _ => {} } let s = format!("(assert {}) ", form(&x)); f.insert(x); s }
fn fact(r: &mut R, is: Option<String>) -> (String, &'static str, String, String) { let of = if r.p(40) { "page:1".to_string() } else { format!("e:{}", r.n(5)) }; let rel = ["has", "to", "log", "log", "inside"][r.n(5)]; (of, rel, if rel == "log" { ["a", "b", "c", "d"][r.n(4)].into() } else { String::new() }, is.unwrap_or_else(|| format!("e:{}", r.n(5)))) }
/// One document: items taken from where they are and put elsewhere, and now and then something else beside it.
fn commit(r: &mut R, f: &mut W) -> String {
    let mut s = String::new();
    if std::env::var("NEST").is_ok() && r.p(80) { // items between the rows of one list, two changing places, and the row above moved or put elsewhere with them
        for _ in 0..[1, 1, 2, 3][r.n(4)] {
            let rel = ["to", "to", "log", "inside", "has"][r.n(5)]; let l: Vec<_> = f.iter().filter(|x| x.1 == rel).cloned().collect(); if l.is_empty() { continue; }
            let x = l[r.n(l.len())].clone(); let to = if rel == "has" && r.p(50) { "page:1".to_string() } else { format!("e:{}", r.n(6)) }; if to == x.0 || to == x.3 { continue; }
            let back: Vec<_> = l.iter().filter(|y| y.0 == to && y.2 == x.2).cloned().collect();
            let mut mv = |x: &(String, &'static str, String, String), to: &str| { if f.remove(x) { s += &format!("(retract {}) ", form(x)); } let mut y = x.clone(); y.0 = to.to_string(); s += &put(f, y); };
            if let Some(y) = back.first() && r.p(50) && y.3 != x.0 { mv(&x, "e:5"); mv(y, &x.0); let z = (String::from("e:5"), x.1, x.2.clone(), x.3.clone()); mv(&z, &to); } else { mv(&x, &to); }
        }
        if !s.is_empty() { return s; }
    }
    for _ in 0..[1, 1, 1, 2, 3][r.n(5)] {
        let held: Vec<_> = f.iter().filter(|x| x.1 != "name").cloned().collect(); if held.is_empty() { break; }
        let x = held[r.n(held.len())].clone(); let to = { let mut y = fact(r, Some(x.3.clone())); if x.1 == "inside" && r.p(30) { y.1 = "inside"; y.2 = String::new(); } if r.p(40) { y.0 = x.0.clone(); } else if r.p(50) { y.1 = x.1; y.2 = x.2.clone(); if y.1 == "log" && y.2.is_empty() { y.2 = "a".into(); } } y };
        if to == x { continue; }
        if f.remove(&x) { s += &format!("(retract {}) ", form(&x)); }
        s += &put(f, to);
    }
    if r.p(25) { let x = (format!("e:{}", r.n(5)), "name", String::new(), ["x", "y", "z"][r.n(3)].to_string()); s += &put(f, x); }
    if r.p(25) { let x = fact(r, None); s += &put(f, x); }
    if r.p(10) { s += &format!("({} (page:1 :z/block* e:{})) ", ["assert", "retract"][r.n(2)], r.n(5)); }
    if s.is_empty() { let x = fact(r, None); s += &put(f, x); }
    s
}
#[tokio::test(flavor = "multi_thread")]
async fn zz_moves() -> Result<()> {
    let v = |n: &str, d: u64| std::env::var(n).ok().and_then(|x| x.parse::<u64>().ok()).unwrap_or(d);
    let (mut same, mut wrong, mut err, mut refused, mut views, mut badviews) = (0, 0, 0, 0, 0, 0); let mut d = Did::default(); let mut kinds: BTreeMap<String, usize> = BTreeMap::new();
    for seed in v("FROM", 1)..v("TO", 10) {
        let mut r = R(0x9E37_79B9_7F4A_7C15 ^ seed.wrapping_mul(0xD1B5_4A32_D192_ED03)); for _ in 0..9 { r.n(2); }
        let mut nb = Notebook::open().await?; write(&mut nb, DOC).await?; let mut f = W::new(); let mut start = "(assert (page:1 :z/title \"T\")) ".to_string();
        if std::env::var("NEST").is_ok() { for i in 0..3 { start += &put(&mut f, ("page:1".into(), "has", String::new(), format!("e:{i}"))); for (rel, k) in [("to", ""), ("log", "a")] { start += &put(&mut f, (format!("e:{i}"), rel, k.into(), format!("e:{}", 3 + (i + k.len()) % 3))); } } }
        for i in 0..5 { if i != 4 { start += &put(&mut f, (format!("e:{i}"), "name", String::new(), ["x", "y"][r.n(2)].into())); } }
        let mut docs = vec![start]; for _ in 0..12 { let x = fact(&mut r, None); docs.push(put(&mut f, x)); }
        for t in &docs { write(&mut nb, t).await?; }
        let mut kept = Vec::new();
        for nth in 0..v("VIEWS", 10) {
            let (mut id, mut b) = (0, vec!["(?p :z/title _)".to_string()]); let o = vec!["?p".to_string()]; let mut view = "[:main".to_string();
            for _ in 0..2 + r.n(2) { view += &format!(" [:ul {}]", repeat(&mut r, &mut id, "?p", &o, 1, v("DEEP", 2) as usize, &mut b)); }
            b.push(format!("(?view = {view}])")); let body = b.join(" "); let text = format!("(view/html (?p :z/view ?view) {body})");
            let mut an = analyzer()?; let ck = check(&mut an, &format!("{DOC}\n{text}")); if let Some(w) = ck.refusals().next() { refused += 1; if v("REFS", 0) > 0 { println!("REF {} {body}", w.message); } continue; }
            let mut c = Client::new(&nb, &[DOC, &text])?; c.step(&nb, &mut Did::default()).await?; views += 1; kept.push((nth, body, text, c, false));
        }
        let mut done: Vec<String> = Vec::new();
        for _ in 0..v("STEPS", 12) {
            let t = commit(&mut r, &mut f); write(&mut nb, &t).await?; done.push(t.clone());
            for (nth, body, text, c, bad) in &mut kept { if *bad { continue; }
                let held = c.step(&nb, &mut d).await.map(|()| c.draw(None)); let mut one = Client::new(&nb, &[DOC, text])?; one.step(&nb, &mut Did::default()).await?; let fresh = one.draw(None);
                let said = match held { Ok(h) if h == fresh => { same += 1; continue; } Ok(h) => { wrong += 1; format!("HELD {h}\n  FRESH {fresh}") } Err(e) => { err += 1; format!("ERR {e:#}") } };
                *bad = true; badviews += 1; *kinds.entry(if said.starts_with("ERR") { said.chars().take(60).collect() } else { "differs".into() }).or_default() += 1;
                if let Ok(dir) = std::env::var("DUMP") { std::fs::write(format!("{dir}/{seed}-{nth}.txt"), format!("{body}\n{}\n{}\n", docs.concat(), done.join("\n")))?; }
                println!("LIVE {seed}/{nth} after {t}\n  {body}\n  {said}");
            } }
    }
    println!("TOTAL views {views} refused {refused} bad views {badviews}; polls same {same} differ {wrong} error {err}; moves across repeats {} within one {} reordered {} inserts {} {kinds:?}", d.across, d.within, d.same, d.insert);
    Ok(())
}
/// Files of a view, its facts, then a document a line.
#[tokio::test(flavor = "multi_thread")]
async fn zz_live() -> Result<()> {
    for file in std::env::var("FILES")?.split(',') {
        let text = std::fs::read_to_string(file)?; let mut l = text.lines(); let view = format!("(view/html (?p :z/view ?view) {})", l.next().unwrap());
        let mut nb = Notebook::open().await?; write(&mut nb, DOC).await?; write(&mut nb, l.next().unwrap()).await?;
        let mut an = analyzer()?; let ck = check(&mut an, &format!("{DOC}\n{view}")); if let Some(w) = ck.refusals().next() { println!("LIVE {file} REFUSED {}", w.message); continue; }
        let show = std::env::var("SHOW").is_ok(); let mut c = Client::new(&nb, &[DOC, &view])?; let mut said = match c.step(&nb, &mut Did::default()).await { Ok(()) => String::new(), Err(e) => format!("at first: {e:#}") }; if show { println!("  first {}", c.draw(None)); }
        for t in l { if !said.is_empty() { break; } write(&mut nb, t).await?; let mut d = Did::default(); let held = c.step(&nb, &mut d).await.map(|()| c.draw(None));
            let mut one = Client::new(&nb, &[DOC, &view])?; one.step(&nb, &mut Did::default()).await?; let fresh = one.draw(None);
            if show { println!("  {t} moves across {} within {} same {} inserts {}: {held:?}", d.across, d.within, d.same, d.insert); }
            match held { Ok(h) if h == fresh => {} Ok(h) => said = format!("HELD {h} FRESH {fresh}"), Err(e) => said = format!("ERR {e:#}") } }
        println!("LIVE {file} {}", if said.is_empty() { "SAME".into() } else { format!("DIFFERS {said}") });
    }
    Ok(())
}
