use super::*;
use std::collections::{BTreeMap, BTreeSet};
const DOC: &str = r#"
(claim (:z/title text) {:the :x.z/title :cardinality :one})
(claim (:z/one entity) {:the :x.z/one :cardinality :one})
(claim (:z/by entity) {:the :x.z/by :cardinality :one})
(claim (:z/inside entity) {:the :x.z/inside :cardinality :one})
(claim (:z/name text) {:the :x.z/name :cardinality :one})
(claim (:z/note text) {:the :x.z/note :cardinality :one})
(claim (:z/hide text) {:the :x.z/hide :cardinality :one})
(claim (:z/has* entity) :x.z/has)
(claim (:z/to* entity) :x.z/to)
(claim (:z/block* entity) :x.z/block)
(claim (:z/tag* text) :x.z/tag)
(claim (:z/log {text entity}) {:the :x.z.log :cardinality :one})
(claim (:z/near* entity) :x.z/near)
(claim (:z/boss entity) {:the :x.z/boss :cardinality :one})
(claim (:z/view {:html any}) {:the :x.z/view})"#;
const RULES: &str = "(deduce (?e :z/near* ?x) (?e :z/has* ?h) (?h :z/to* ?x)) (deduce (?e :z/boss ?x) (?e :z/by ?h) (?h :z/by ?x))";
const ASK: &str = "(select (page:1 :z/view {:html ?view}))";
static DUP: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0); static ROWS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
struct R(u64);
impl R { fn n(&mut self, n: usize) -> usize { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; ((self.0 >> 11) % n as u64) as usize }
 fn p(&mut self, pct: usize) -> bool { self.n(100) < pct } }
type F = BTreeMap<&'static str, BTreeSet<(String, String, String)>>; // rel -> (of,key,is)
fn get(f: &F, r: &str, of: &str) -> Vec<(String, String)> { f.get(r).into_iter().flatten().filter(|x| x.0 == of).map(|x| (x.1.clone(), x.2.clone())).collect() }
fn one(f: &F, r: &str, of: &str) -> Option<String> { get(f, r, of).pop().map(|x| x.1) }
#[derive(Clone, Copy, PartialEq, Debug)]
enum L { Has, To, Inside, Log, Keyed, Near, ViaBy, ViaBoss, ViaMany, ViaLog, Tag, HopTag, Note }
#[derive(Clone, Debug)]
struct N { id: usize, m: String, from: String, l: L, ent: bool, name: bool, key: bool, note: bool, hide: bool, block: Option<String>, pnote: bool, hop: u8, kids: Vec<N>, tail: bool }
#[derive(Clone, Copy)] struct Cfg { shared: bool, cond: bool, derived: bool, keyonly: bool, tags: bool, deep: usize }
fn node(r: &mut R, id: &mut usize, c: Cfg, anc: &[String], depth: usize, sib: Option<&N>) -> N {
    *id += 1; let me = *id;
    let mut ls = vec![L::Has, L::Has, L::To, L::Inside, L::Log, L::Keyed, L::Keyed];
    if c.derived { ls.extend([L::Near, L::ViaBoss]); }
    if c.shared { ls.extend([L::ViaBy, L::ViaMany, L::ViaLog]); }
    if c.tags { ls.extend([L::Tag, L::HopTag, L::Note]); }
    let mut l = ls[r.n(ls.len())];
    let mut from = if r.p(75) { anc.last().unwrap().clone() } else { anc[r.n(anc.len())].clone() };
    if let Some(s) = sib && c.shared && r.p(60) && matches!(s.l, L::ViaBy | L::ViaMany | L::ViaLog) { l = [L::ViaBy, L::ViaMany, L::ViaLog][r.n(3)]; from = s.from.clone(); }
    let m = format!("?m{me}");
    let text = matches!(l, L::Tag | L::HopTag | L::Note);
    let logged = matches!(l, L::Log | L::Keyed);
    let s = 1 + r.n(3);
    let key = logged && r.p(40);
    let keyonly = logged && c.keyonly && r.p(40);
    let (ent, name) = if text { (true, false) } else if keyonly { (false, false) } else { (s & 1 > 0, s & 2 > 0) };
    let mut anc2 = anc.to_vec(); if !text { anc2.push(m.clone()); }
    let mut kids = Vec::new();
    if !text && depth < c.deep { let k = [0, 1, 1, 2][r.n(4)]; for _ in 0..k { let n = node(r, id, c, &anc2, depth + 1, kids.last()); kids.push(n); } }
    N { id: me, m, l, ent, name, key: key || keyonly, note: !text && c.cond && r.p(25), hide: !text && c.cond && r.p(25),
        block: (!text && c.cond && r.p(25)).then(|| anc[r.n(anc.len())].clone()), pnote: c.cond && r.p(12), hop: if text || logged || !c.shared { 0 } else { [0, 0, 0, 1, 2][r.n(5)] }, kids, tail: r.p(30), from }
}
impl N {
    fn put(&self, b: &mut Vec<String>) -> String {
        let (f, i) = (&self.from, self.id); let m = if self.hop > 0 { format!("?j{i}") } else { self.m.clone() };
        let t = f.trim_start_matches('?');
        let ps: Vec<String> = match self.l {
            L::Has => vec![format!("({f} :z/has* {m})")], L::To => vec![format!("({f} :z/to* {m})")], L::Inside => vec![format!("({m} :z/inside {f})")],
            L::Log | L::Keyed => vec![format!("({f} :z/log {{?k{i} {m}}})")], L::Near => vec![format!("({f} :z/near* {m})")],
            L::ViaBy => vec![format!("({f} :z/by ?o{t})"), format!("(?o{t} :z/has* {m})")], L::ViaBoss => vec![format!("({f} :z/boss ?q{t})"), format!("(?q{t} :z/has* {m})")],
            L::ViaMany => vec![format!("({f} :z/has* ?s{t})"), format!("(?s{t} :z/to* {m})")], L::ViaLog => vec![format!("({f} :z/has* ?s{t})"), format!("({m} :z/inside ?s{t})")],
            L::Tag => vec![format!("({f} :z/tag* {m})")], L::Note => vec![format!("({f} :z/note {m})")], L::HopTag => vec![format!("({f} :z/to* ?u{i})"), format!("(?u{i} :z/tag* {m})")] };
        for p in ps { if !b.contains(&p) { b.push(p) } }
        if self.hop == 1 { b.push(format!("(?j{i} :z/by {})", self.m)); } if self.hop == 2 { b.push(format!("(?j{i} :z/to* {})", self.m)); }
        let m = &self.m;
        if self.name { b.push(format!("({m} :z/name ?n{i})")); }
        if self.note { b.push(format!("({m} :z/note (option ?z{i}))")); }
        if self.pnote { b.push(format!("({f} :z/note (option ?y{i}))")); }
        if self.hide { b.push(format!("(unless ({m} :z/hide _))")); }
        if let Some(a) = &self.block { b.push(format!("(unless ({a} :z/block* {m}))")); }
        let mut row = "[:li".to_string();
        if self.ent && !matches!(self.l, L::Tag | L::HopTag | L::Note) { row += &format!(" {{:of {m}}}"); }
        if matches!(self.l, L::Tag | L::HopTag | L::Note) { row += &format!(" [:u {m}]"); }
        if self.key { row += &format!(" [:s ?k{i}]"); } if self.name { row += &format!(" [:b ?n{i}]"); }
        
        for k in &self.kids { let w = if k.l == L::Keyed { "ol" } else { "ul" }; row += &format!(" [:{w} {}]", k.put(b)); }
        row += "]";
        if self.l == L::Keyed { format!("... {{?k{i} {row}}}") } else { format!("... #{{{row}}}") }
    }
    fn draw(&self, f: &F, env: &BTreeMap<String, String>) -> String {
        let from = &env[&self.from];
        let via = |r: &str, q: &str| get(f, r, from).into_iter().flat_map(|(_, h)| get(f, q, &h).into_iter().map(move |x| (h.clone(), x.1))).collect::<Vec<_>>();
        let inside = |of: &str| f["inside"].iter().filter(|x| x.2 == of).map(|x| (String::new(), x.0.clone())).collect::<Vec<_>>();
        let raw: Vec<(String, String)> = match self.l {
            L::Has => get(f, "has", from), L::To => get(f, "to", from), L::Inside => inside(from), L::Log | L::Keyed => get(f, "log", from),
            L::Near => via("has", "to"), L::ViaBy => via("by", "has"), L::ViaMany => via("has", "to"),
            L::ViaBoss => one(f, "by", from).and_then(|x| one(f, "by", &x)).map(|x| get(f, "has", &x)).unwrap_or_default(),
            L::ViaLog => get(f, "has", from).into_iter().flat_map(|(_, h)| inside(&h)).collect(), L::Tag => get(f, "tag", from), L::Note => get(f, "note", from), L::HopTag => via("to", "tag") };
        let raw: Vec<_> = raw.into_iter().flat_map(|(k, x)| match self.hop { 0 => vec![(k, x)], 1 => get(f, "by", &x), _ => get(f, "to", &x) }).collect();
        // what tells rows apart: the entry, or the holder of a text, or the item alone
        let rows: BTreeSet<(String, String)> = raw.into_iter().map(|(k, x)| match self.l { L::Log | L::Keyed | L::HopTag => (k, x), _ => (String::new(), x) }).collect();
        let mut out = Vec::new(); let mut seen = BTreeSet::new();
        for (k, m) in rows {
            if matches!(self.l, L::Log | L::Keyed) && !seen.insert(m.clone()) { DUP.fetch_add(1, std::sync::atomic::Ordering::SeqCst); continue; }
            ROWS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.hide && one(f, "hide", &m).is_some() { continue; }
            if let Some(a) = &self.block && get(f, "block", &env[a]).iter().any(|x| x.1 == m) { continue; }
            let mut row = "<li".to_string(); let text = matches!(self.l, L::Tag | L::HopTag | L::Note);
            if self.ent && !text { row += &format!(" of=\"{m}\""); } row += ">"; if text { row += &format!("<u>{m}</u>"); }
            if self.key { row += &format!("<s>{k}</s>"); }
            if self.name { match one(f, "name", &m) { Some(n) => row += &format!("<b>{n}</b>"), None => continue } }
            let mut e = env.clone(); e.insert(self.m.clone(), m);
            for c in &self.kids { let w = if c.l == L::Keyed { "ol" } else { "ul" }; row += &format!("<{w}>{}</{w}>", c.draw(f, &e)); }
            out.push(row + "</li>");
        }
        if self.l != L::Keyed { out.sort(); }
        out.concat()
    }
}
fn canon(h: &str) -> String {
    fn go(h: &str, at: &mut usize) -> String {
        let end = *at + h[*at..].find('>').unwrap(); let open = h[*at..=end].to_string(); *at = end + 1;
        let name: String = open[1..].chars().take_while(|c| c.is_alphanumeric()).collect(); let mut kids = Vec::new();
        loop { let rest = &h[*at..]; if rest.starts_with("</") { *at += rest.find('>').unwrap() + 1; break; }
            if rest.starts_with("<!--") { *at += rest.find("-->").unwrap() + 3; continue; }
            if rest.starts_with('<') { kids.push(go(h, at)) } else { let n = rest.find('<').unwrap(); kids.push(rest[..n].to_string()); *at += n; } }
        if name == "ul" { kids.sort(); }
        format!("{open}{}</{name}>", kids.concat()) }
    let mut at = 0; let mut o = String::new(); while at < h.len() { o += &go(h, &mut at); } o
}
fn say(f: &F) -> String { let mut o = String::new(); for (rel, s) in f { for (of, k, is) in s { let star = if matches!(*rel, "has" | "to" | "block" | "tag") { "*" } else { "" }; let v = if matches!(*rel, "name" | "note" | "hide" | "tag") { format!("\"{is}\"") } else { is.to_string() }; o += &if *rel == "log" { format!("(assert ({of} :z/log {{\"{k}\" {v}}})) ") } else { format!("(assert ({of} :z/{rel}{star} {v})) ") }; } } o }
fn op(r: &mut R, f: &mut F) -> String {
    let e = |r: &mut R| format!("e:{}", r.n(6)); let h = |r: &mut R| if r.p(25) { "page:1".to_string() } else { format!("e:{}", r.n(6)) };
    let rels = ["has", "has", "to", "to", "log", "log", "block", "tag", "name", "note", "hide", "by", "inside", "one"];
    let rel = rels[r.n(rels.len())];
    let off = r.p(40) && !matches!(rel, "by" | "one") && !f.entry(rel).or_default().is_empty();
    let star = if matches!(rel, "has" | "to" | "block" | "tag") { "*" } else { "" };
    let form = |of: &str, k: &str, is: &str| { let v = if matches!(rel, "name" | "note" | "hide" | "tag") { format!("\"{is}\"") } else { is.to_string() }; if rel == "log" { format!("({of} :z/log {{\"{k}\" {v}}})") } else { format!("({of} :z/{rel}{star} {v})") } };
    if off { let s = f.get_mut(rel).unwrap(); let x = s.iter().nth(r.n(s.len())).unwrap().clone(); s.remove(&x); return format!("(retract {})", form(&x.0, &x.1, &x.2)); }
    let of = if rel == "one" { "page:1".into() } else if matches!(rel, "inside" | "name") { e(r) } else { h(r) };
    let k = if rel == "log" { ["a", "b", "c"][r.n(3)] } else { "" }.to_string();
    let is = match rel { "name" | "note" | "hide" | "tag" => ["x", "y", "z"][r.n(3)].to_string(), "inside" => h(r), _ => e(r) };
    let s = f.entry(rel).or_default();
    if star.is_empty() { s.retain(|x| !(x.0 == of && x.1 == k)); }
    s.insert((of.clone(), k.clone(), is.clone()));
    format!("(assert {})", form(&of, &k, &is))
}
#[tokio::test(flavor = "multi_thread")]
async fn zz_own() -> Result<()> {
    let v = |n: &str, d: u64| std::env::var(n).ok().and_then(|x| x.parse::<u64>().ok()).unwrap_or(d);
    let on = std::env::var("ON").unwrap_or_default();
    let c = Cfg { shared: on.contains('s'), cond: on.contains('c'), derived: on.contains('d'), keyonly: on.contains('k'), tags: on.contains('t'), deep: v("DEEP", 3) as usize };
    let (mut right, mut wrong, mut refused, mut live) = (0, 0, 0, 0);
    for seed in v("FROM", 1)..v("TO", 20) {
        let mut r = R(0x9E37_79B9_7F4A_7C15 ^ seed.wrapping_mul(0xD1B5_4A32_D192_ED03)); for _ in 0..9 { r.n(2); }
        let mut nb = Notebook::open().await?; write(&mut nb, DOC).await?; write(&mut nb, RULES).await?;
        let mut f = F::new(); for k in ["has", "to", "log", "block", "tag", "name", "note", "hide", "by", "inside", "one"] { f.insert(k, BTreeSet::new()); }
        let mut t = "(assert (page:1 :z/title \"T\")) (assert (page:1 :z/one e:0)) (assert (page:1 :z/by e:1))".to_string();
        f.get_mut("one").unwrap().insert(("page:1".into(), String::new(), "e:0".into())); f.get_mut("by").unwrap().insert(("page:1".into(), String::new(), "e:1".into()));
        for i in 0..6 { let b = format!("e:{}", r.n(6)); t += &format!("(assert (e:{i} :z/by {b}))"); f.get_mut("by").unwrap().insert((format!("e:{i}"), String::new(), b)); if i != 4 { let n = ["x", "y"][r.n(2)]; t += &format!("(assert (e:{i} :z/name \"{n}\"))"); f.get_mut("name").unwrap().insert((format!("e:{i}"), String::new(), n.into())); } }
        write(&mut nb, &t).await?; let start = t.clone(); let mut hist: Vec<String> = Vec::new(); let mut t = String::new(); for i in 0..v("FACTS_N", 110) { t += &op(&mut r, &mut f); if i % 1 == 0 { write(&mut nb, &t).await?; hist.push(t.clone()); t.clear(); } }
        let mut kept = Vec::new();
        for nth in 0..v("VIEWS", 8) {
            let mut id = 0; let mut b = vec!["(?p :z/title ?h)".to_string(), "(?p :z/one ?c)".to_string()]; let show = r.p(50);
            let mut kids: Vec<N> = Vec::new(); for _ in 0..1 + r.n(2) { let n = node(&mut r, &mut id, c, &["?p".into(), "?c".into()], 1, kids.last()); kids.push(n); }
            let mut view = format!("[:main{} [:h1 ?h]", if show { " {:of ?c}" } else { "" });
            for k in &kids { let w = if k.l == L::Keyed { "ol" } else { "ul" }; view += &format!(" [:{w} {}]", k.put(&mut b)); }
            b.push(format!("(?view = {view}])"));
            let want = |f: &F| { let o = one(f, "one", "page:1").unwrap(); let env = BTreeMap::from([("?p".to_string(), "page:1".to_string()), ("?c".to_string(), o.clone())]);
                let mut s = format!("<main{}><h1>T</h1>", if show { format!(" of=\"{o}\"") } else { String::new() }); for k in &kids { let w = if k.l == L::Keyed { "ol" } else { "ul" }; s += &format!("<{w}>{}</{w}>", k.draw(f, &env)); } s + "</main>" };
            let mut first = None;
            for order in 0..v("ORDERS", 3) {
                let mut x = b.clone(); if order > 0 { for a in (1..x.len()).rev() { x.swap(a, r.n(a + 1)); } }
                let text = format!("(view/html (?p :z/view ?view) {})", x.join(" "));
                let mut an = analyzer()?; let ck = check(&mut an, &format!("{DOC}\n{RULES}\n{text}"));
                let got = match ck.refusals().next() { Some(w) => format!("REFUSED {}", w.message), None => { let mut p = Page::new(&nb, &[DOC, RULES, &text], ASK)?; match p.step(&nb).await { Ok(_) => { let h = canon(&p.html()); if order == 0 && h == want(&f) { kept.push((nth, b.clone(), p, kids.clone(), show)); } h } Err(e) => format!("ERR {e:#}") } } };
                if order == 0 { first = Some(got.clone()); } else if first.as_ref() != Some(&got) { println!("ORDER {seed}/{nth} differs\n  {text}\n  {}\n  {got}", first.as_ref().unwrap()); }
                if got.starts_with("REFUSED") { refused += 1; if order == 0 { println!("REF {seed}/{nth} {}\n  {text}", &got[8..]); } }
                else if got == want(&f) { right += 1; } else { wrong += 1; if order == 0 { println!("WRONG {seed}/{nth} n{} {text}\n  got  {got}\n  want {}", id, want(&f)); } }
            }
        }
        let _ = say(&f); let mut ops: Vec<String> = Vec::new(); let mut bad = BTreeSet::new();
        for _ in 0..v("STEPS", 10) { let t = op(&mut r, &mut f); write(&mut nb, &t).await?; ops.push(t.clone());
            for (nth, b, p, kids, show) in &mut kept { if bad.contains(nth) { continue; } let stepped = p.step(&nb).await; let o = one(&f, "one", "page:1").unwrap(); let env = BTreeMap::from([("?p".to_string(), "page:1".to_string()), ("?c".to_string(), o.clone())]);
                let mut s = format!("<main{}><h1>T</h1>", if *show { format!(" of=\"{o}\"") } else { String::new() }); for k in kids.iter() { let w = if k.l == L::Keyed { "ol" } else { "ul" }; s += &format!("<{w}>{}</{w}>", k.draw(&f, &env)); } s += "</main>";
                let g = match stepped { Ok(_) => canon(&p.html()), Err(e) => format!("{e:#}") }; if g == s { live += 1; } else { wrong += 1; bad.insert(*nth); if let Ok(d) = std::env::var("DUMP") { std::fs::write(format!("{d}/{seed}-{nth}.txt"), format!("{}\n{start}\n{}\n{}\n", b.join(" "), hist.join("\n"), ops.join("\n")))?; } println!("LIVE {seed}/{nth} after {t} {}\n  got  {g}\n  want {s}", b.join(" ")); } } }
    }
    println!("TOTAL on={on} right {right} wrong {wrong} refused {refused} live right {live} rows {} dup {}", ROWS.load(std::sync::atomic::Ordering::SeqCst), DUP.load(std::sync::atomic::Ordering::SeqCst));
    Ok(())
}
#[tokio::test(flavor = "multi_thread")]
async fn zz_case() -> Result<()> {
    let mut nb = Notebook::open().await?; write(&mut nb, DOC).await?; write(&mut nb, RULES).await?;
    write(&mut nb, &std::fs::read_to_string(std::env::var("FACTS")?)?).await?;
    for line in std::fs::read_to_string(std::env::var("CASES")?)?.lines().filter(|l| !l.is_empty()) {
        let text = format!("(view/html (?p :z/view ?view) {line})");
        let mut an = analyzer()?; let ck = check(&mut an, &format!("{DOC}\n{RULES}\n{text}"));
        let got = match ck.refusals().next() { Some(w) => format!("REFUSED {}", w.message), None => { let mut p = Page::new(&nb, &[DOC, RULES, &text], ASK)?; match p.step(&nb).await { Ok(_) => canon(&p.html()), Err(e) => format!("ERR {e:#}") } } };
        println!("CASE {line}\n   => {got}");
    }
    Ok(())
}

/// Files of a view, its facts, then a document a line: where the page held is not the page drawn afresh.
#[tokio::test(flavor = "multi_thread")]
async fn zz_live() -> Result<()> {
    for file in std::env::var("FILES")?.split(',') {
        let text = std::fs::read_to_string(file)?; let mut l = text.lines();
        let view = format!("(view/html (?p :z/view ?view) {})", l.next().unwrap());
        let mut nb = Notebook::open().await?; write(&mut nb, DOC).await?; write(&mut nb, RULES).await?; write(&mut nb, l.next().unwrap()).await?;
        let mut an = analyzer()?; let ck = check(&mut an, &format!("{DOC}\n{RULES}\n{view}")); if let Some(w) = ck.refusals().next() { println!("LIVE {file} REFUSED {}", w.message); continue; }
        let mut p = Page::new(&nb, &[DOC, RULES, &view], ASK)?; let mut said = match p.step(&nb).await { Ok(_) => String::new(), Err(e) => format!("at first: {e:#}") };
        if std::env::var("SHOW").is_ok() { println!("  0 {}", p.html()); }
        for d in l { if !said.is_empty() { break; } write(&mut nb, d).await?; if let Err(e) = p.step(&nb).await { said = format!("after {d}: {e:#}"); } if std::env::var("SHOW").is_ok() { println!("  {d} {}", p.html()); } }
        if let Ok(want) = std::env::var("HAS") { if said.is_empty() && !p.html().contains(&want) { said = format!("lacks {want}: {}", p.html()); } } println!("LIVE {file} {}", if said.is_empty() { "SAME".into() } else { format!("DIFFERS {said}") });
    }
    Ok(())
}
