#![allow(deprecated, unused)]
use anyhow::Result;
use dialog_html::StringHost;
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::ConceptConclusion;
use dialog_repository::{LayerDeclaration, LayerType, Stack, Branch};

struct R(u64);
impl R { fn n(&mut self, n: u64) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; (self.0 >> 11) % n } }

const CLAIMS: &str = r#"
(claim :i/key :the x.i/key :as natural)
(claim :i/body :the x.i/body :as text)
(claim :i/note :the x.i/note :as text)
(claim :i/hide :the x.i/hide :as text)
(claim :i/tag* :the x.i/tag :as text)
(claim :i/list :the x.i/list :as entity)
(claim :i/a :the x.i/a :as natural)
(claim :i/b :the x.i/b :as natural)
(claim :i/v :the x.i/v :as text)
(claim :i/c :the x.i/bb :as natural)
(claim :i/v2 :the x.i/v :as any)
(claim :w/lo :the x.w/lo :as natural)
(claim :w/hi :the x.w/hi :as natural)
(claim :w/pre :the x.w/pre :as text)
(claim :w/alt* :the x.w/alt :as text)
(claim :w/list :the x.w/list :as entity)
(claim :w/next :the x.w/next :as entity)
(claim :l/item* :the x.l.item :as {text entity})
(claim :w/from :the x.w/from :as text)
(claim :w/to :the x.w/to :as text)
(claim :o/shown :the x.o/shown :as text)
(claim :o/many* :the x.o/many :as text)
(claim :o/fix* :the x.o/fix :as entity)
(claim :o/fixn* :the x.o/fixn :as text)
(claim :o/top :the x.o/top :as natural)
(claim :l/rank :the x.l/rank :as natural)
(claim :v/page :the x.v/page :as {:html any})
"#;

const WIN: &str = "(w:1 :w/lo ?lo) (w:1 :w/hi ?hi) (?i :i/key ?k) (?lo <= ?k) (?k < ?hi)";
/// The shapes, each with a claim of the record its rule concludes.
fn shapes() -> Vec<(&'static str, String, String)> {
    shaped().into_iter().map(|(name, rules, select)| {
        let Some(at) = rules.find(":o/row* {") else { return (name, rules, select) };
        let head = &rules[at + 9..];
        let head = head[..head.find('}').unwrap()].replace("(count ?i)", "?count").replace("(distinct ?b)", "?all").replace("(max ?k)", "?k").replace("(min ?k)", "?k");
        let words: Vec<&str> = head.split(' ').collect();
        let members: Vec<String> = words.chunks(2).map(|pair| {
            let kind = match (pair[0], pair[1]) {
                (":k", _) if name == "keyed" => "text",
                (_, "?all") => "any",
                (":k", _) | (_, "?count") => "natural",
                (":w", _) => "entity",
                (":n", _) if name == "outer2" => "natural",
                (":n", "?n") => "(option text)",
                _ => "text",
            };
            format!("{} {kind}", pair[0])
        }).collect();
        (name, format!("(claim :o/row* :the x.o/row :as {{{}}}) {rules}", members.join(" ")), select)
    }).collect()
}
fn shaped() -> Vec<(&'static str, String, String)> {
    let w = WIN;
    let c = |body: &str| format!("(assert (?i :o/row* {{:k ?k :b ?b}}) {body})");
    let sel = "(select (?i :o/row* {:k ?k :b ?b}))".to_string();
    vec![
        ("win", c(&format!("{w} (?i :i/body ?b)")), sel.clone()),
        ("winvar", format!("(assert (?i :o/row* {{:w ?w :k ?k :b ?b}}) (?w :w/lo ?lo) (?w :w/hi ?hi) (?i :i/key ?k) (?lo <= ?k) (?k < ?hi) (?i :i/body ?b))"), "(select (?i :o/row* {:w w:1 :k ?k :b ?b}))".into()),
        ("keyed", "(assert (?i :o/row* {:k ?k :b ?b}) (w:1 :w/list ?l) (w:1 :w/from ?lo) (w:1 :w/to ?hi) (?l :l/item* {?k ?i}) (?lo <= ?k) (?k < ?hi) (?i :i/body ?b))".into(), sel.clone()),
        ("opt", format!("(assert (?i :o/row* {{:k ?k :b ?b :n ?n}}) {w} (?i :i/body ?b) (?i :i/note (option ?n)))"), "(select (?i :o/row* ?v))".into()),
        ("optcell", "(assert (?i :o/row* {:k ?k :b ?b :n ?n}) (?i :i/key ?k) (?i :i/body ?b) (w:1 :w/pre (option ?n)))".into(), "(select (?i :o/row* ?v))".into()),
        ("unless", c(&format!("{w} (?i :i/body ?b) (unless (?i :i/hide _))")), sel.clone()),
        ("unlesscell", c("(?i :i/key ?k) (?i :i/body ?b) (w:1 :w/pre ?p) (unless (w:1 :w/pre ?b))"), sel.clone()),
        ("onlyunless", c("(?i :i/key ?k) (?i :i/body ?b) (unless (w:1 :w/pre \"dark\"))"), sel.clone()),
        ("many", format!("(assert (?i :o/row* {{:k ?k :b ?b}}) {w} (?i :i/tag* ?b))"), sel.clone()),
        ("manycell", c("(?i :i/key ?k) (?i :i/body ?b) (w:1 :w/alt* ?b)"), sel.clone()),
        ("const", c("(?i :i/key ?k) (?i :i/body ?b) (w:1 :w/pre \"dark\")"), sel.clone()),
        ("cellval", c("(?i :i/key ?k) (?i :i/body ?b) (w:1 :w/pre ?b)"), sel.clone()),
        ("join", format!("(assert (?i :o/row* {{:k ?k :b ?b :l ?c}}) {w} (?i :i/body ?b) (?i :i/list ?l) (?l :i/body ?c))"), "(select (?i :o/row* ?v))".into()),
        ("chain", format!("(assert (?i :o/shown ?b) {w} (?i :i/body ?b)) {}", c("(?i :o/shown ?b) (?i :i/key ?k)")), sel.clone()),
        ("tworules", format!("(assert (?i :o/shown ?b) {w} (?i :i/body ?b)) (assert (?i :o/shown ?b) (?i :i/note ?b)) {}", c("(?i :o/shown ?b) (?i :i/key ?k)")), sel.clone()),
        ("twowhole", format!("(assert (?i :o/many* ?b) {w} (?i :i/body ?b)) (assert (?i :o/many* ?p) (?i :i/key _) (w:1 :w/pre ?p))"), "(select (?i :o/many* ?b))".into()),
        ("max", format!("(assert (?l :o/row* {{:k (max ?k) :b ?b}}) {w} (?i :i/body ?b) (?i :i/list ?l))"), sel.clone()),
        ("min", format!("(assert (?l :o/row* {{:k (min ?k) :b ?b}}) {w} (?i :i/body ?b) (?i :i/list ?l))"), sel.clone()),
        ("count", format!("(assert (?l :o/row* {{:n (count ?i)}}) (?l :i/body _) {w} (?i :i/list ?l))"), "(select (?l :o/row* ?v))".into()),
        ("distinct", format!("(assert (?l :o/row* {{:n (distinct ?b)}}) (?l :i/body _) {w} (?i :i/body ?b) (?i :i/list ?l))"), "(select (?l :o/row* ?v))".into()),
        ("fixed", format!("(assert (p:1 :o/fix* ?i) {w} (?i :i/body _))"), "(select (?p :o/fix* ?i))".into()),
        ("fixsum", "(assert (p:1 :o/fix* ?i) (?i :i/a ?a) (?i :i/b ?b) ({:of ?a :with ?b} math/sum ?s) (w:1 :w/lo ?lo) (?s < ?lo))".into(), "(select (?p :o/fix* ?i))".into()),
        ("fixeq", format!("(assert (?p :o/fixn* ?b) (?q = p:1) (?p = ?q) {w} (?i :i/body ?b) (unless (?i :i/hide _)))"), "(select (?p :o/fixn* ?b))".into()),
        ("fixopt", format!("(assert (p:1 :o/row* {{:b ?b :n ?n}}) {w} (?i :i/body ?b) (?i :i/note (option ?n)))"), "(select (?p :o/row* ?v))".into()),
        ("fixtwo", format!("(assert (p:1 :o/fixn* ?b) {w} (?i :i/body ?b)) (assert (p:2 :o/fixn* ?b) {w} (?i :i/note ?b)) (assert (?i :o/fixn* ?b) (?i :i/key ?k) (w:1 :w/pre ?b))"), "(select (?p :o/fixn* ?b))".into()),
        ("fixchain", format!("(assert (p:1 :o/fixn* ?b) {w} (?i :i/body ?b)) (assert (?i :o/row* {{:k ?k :b ?b}}) (?i :i/key ?k) (?i :i/body ?b) (unless (p:1 :o/fixn* ?b)))"), sel.clone()),
        ("fixchain2", format!("(assert (p:1 :o/fixn* ?b) {w} (?i :i/body ?b)) (assert (?i :o/row* {{:k ?k :b ?b}}) (?i :i/key ?k) (?i :i/note ?b) (p:1 :o/fixn* ?b))"), sel.clone()),
        ("derivedcell", format!("(assert (w:2 :o/top ?t) (w:1 :w/lo ?a) ({{:of ?a :with 3}} math/sum ?t)) {}", c("(w:2 :o/top ?t) (?i :i/key ?k) (?t <= ?k) (?i :i/body ?b)")), sel.clone()),
        ("cursor", c("(w:1 :w/next ?i) (?i :i/key ?k) (?i :i/body ?b)"), sel.clone()),
        ("twowindows", format!("(assert (?i :o/row* {{:w ?w :k ?k :b ?b}}) (w:1 :w/pre ?p) (?w :w/lo ?lo) (?w :w/hi ?hi) (?i :i/key ?k) (?lo <= ?k) (?k < ?hi) (?i :i/body ?b))"), "(select (?i :o/row* ?v))".into()),
        ("twoover", "(assert (?i :i/v ?b) (w:1 :w/pre ?b) (?i :i/hide _)) (assert (?i :i/v2 ?b) (?i :i/key ?k) (?i :i/body ?b)) (assert (?i :o/row* {:k ?k :b ?b}) (?i :i/key ?k) (?i :i/v2 ?b))".into(), sel.clone()),
        ("twoover2", "(assert (?i :i/v ?b) (w:1 :w/pre ?b) (?i :i/hide _)) (assert (?i :i/v2 ?b) (?i :i/key ?k) (?i :i/body ?b)) (assert (?i :o/row* {:k ?k :b ?b}) (?i :i/key ?k) (?i :i/v ?b))".into(), sel.clone()),
        ("storedbeside", format!("(assert (?i :o/shown ?b) {w} (?i :i/body ?b))"), "(select (?i :o/shown ?b))".into()),
        ("record", c(&format!("{w} (?i :i/body ?b) (w:1 :w/pre ?p) (unless (?p = ?b))")), sel.clone()),
        ("pin1", c("(w:1 :w/lo 1) (?i :i/key ?k) (?i :i/body ?b)"), sel.clone()),
        ("free1", c("(w:1 :w/lo ?k) (?i :i/key ?k) (?i :i/body ?b)"), sel.clone()),
        ("tagpage", "(assert (p:1 :o/fix* ?i) (?i :i/key ?k) (?i :i/tag* \"t9\"))".into(), "(select (?p :o/fix* ?i))".into()),
        ("board", "(assert (p:1 :o/fixn* ?b) (l:1 :i/list ?l) (?i :i/list ?l) (?i :i/body ?b)) (assert (?i :o/row* {:k ?k :b ?b}) (?i :i/key ?k) (?i :i/body ?b) (unless (p:1 :o/fixn* ?b)))".into(), sel.clone()),
        ("outer", "(assert (?l :o/shown ?t) (w:1 :w/lo ?lo) (w:1 :w/hi ?hi) (?l :l/rank ?r) (?lo <= ?r) (?r < ?hi) (?l :i/body ?t)) (assert (?i :o/row* {:k ?k :b ?t}) (?i :i/key ?k) (?i :i/list ?l) (?l :o/shown ?t))".into(), sel.clone()),
        ("outer2", "(assert (?l :o/shown ?t) (w:1 :w/lo ?lo) (w:1 :w/hi ?hi) (?l :l/rank ?r) (?lo <= ?r) (?r < ?hi) (?l :i/body ?t)) (assert (?i :o/row* {:k ?k :b ?t :n ?n}) (?i :i/body ?t2) (?i :i/key ?k) (?i :i/a ?n) (?i :i/list ?l) (?l :o/shown ?t))".into(), "(select (?i :o/row* ?v))".into()),
        ("listwin", "(assert (?i :o/row* {:k ?k :b ?t}) (w:1 :w/lo ?lo) (w:1 :w/hi ?hi) (?l :l/rank ?r) (?lo <= ?r) (?r < ?hi) (?l :i/body ?t) (?i :i/list ?l) (?i :i/key ?k))".into(), sel.clone()),
        ("curlist", "(assert (?i :o/row* {:k ?k :b ?b}) (w:1 :w/list ?l) (?i :i/list ?l) (?i :i/key ?k) (?i :i/body ?b))".into(), sel.clone()),
        ("curflag", "(assert (?i :o/row* {:k ?k :b ?b}) (?i :i/v \"on\") (w:1 :w/pre ?p) (?i :i/key ?k) (?i :i/body ?b))".into(), sel.clone()),
        ("selflag", "(assert (?i :o/row* {:k ?k :b ?b}) (w:1 :w/pre ?p) (?i :i/key ?k) (?i :i/body ?b))".into(), "(select (?i :o/row* {:k ?k :b ?b}) (?i :i/v \"on\"))".into()),
        ("selunless", "(assert (?i :o/row* {:k ?k :b ?b}) (w:1 :w/pre ?p) (?i :i/v \"on\") (?i :i/key ?k) (?i :i/body ?b))".into(), "(select (?i :i/key ?k) (?i :i/a ?a) (?i :o/row* {:k ?k :b ?b}))".into()),
        ("neverwhole", "(assert (?i :o/shown ?p) (?i :i/v \"on\") (w:1 :w/pre ?p)) (assert (?i :o/row* {:k ?k :b ?b}) (?i :i/key ?k) (?i :i/body ?b) (?i :o/shown ?p))".into(), sel.clone()),
        ("count1", "(assert (?l :o/row* {:n (count ?i)}) (?l :l/rank ?r) (w:1 :w/lo ?lo) (?r = ?lo) (?i :i/list ?l))".into(), "(select (?l :o/row* {:n ?n}))".into()),
        ("premcount", c(&format!("(w:1 :w/pre ?b) (?i :i/tag* (count ?k)) (?i :i/key _)")), sel.clone()),
    ]
}
fn views() -> Vec<(&'static str, String)> {
    vec![
        ("vflat", "(view/html (?i :v/page ?h) (w:1 :w/lo ?lo) (w:1 :w/hi ?hi) (?i :i/key ?k) (?lo <= ?k) (?k < ?hi) (?i :i/body ?b) (?h = [:p ?b]))".into()),
        ("vlist", "(view/html (?w :v/page ?h) (?w :w/list _) (?w :w/list ?l) (?w :w/from ?lo) (?w :w/to ?hi) (?l :l/item* {?k ?i}) (?lo <= ?k) (?k < ?hi) (?i :i/body ?b) (?h = [:ol ... {?k [:li ?b]}]))".into()),
        ("vset", "(view/html (?l :v/page ?h) (?l :i/body ?lb) (?i :i/list ?l) (?i :i/key ?k) (w:1 :w/lo ?lo) (?lo <= ?k) (?i :i/body ?b) (?h = [:ul {:title ?lb} ... #{[:li ?b]}]))".into()),
        ("vcount", "(view/html (?l :v/page ?h) (?l :i/body ?lb) (?i :i/list ?l) (?i :i/key ?k) (w:1 :w/lo ?lo) (?lo <= ?k) (?h = [:p ?lb (count ?i)]))".into()),
        ("vtags", "(view/html (?l :v/page ?h) (?l :i/body ?lb) (?i :i/list ?l) (?i :i/body ?b) (w:1 :w/pre ?p) (?i :i/tag* ?t) (?h = [:ul {:title ?p} ... #{[:li ?b ... #{[:b ?t]}]}]))".into()),
    ]
}

async fn put<E: Writer>(an: &mut Analyzer, br: &Branch, st: &Stack, op: &E, text: &str) -> Result<()> {
    let checked = check(an, text);
    if let Some(r) = checked.refusals().next() { anyhow::bail!("{text}\n   refused: {}", r.message); }
    let (t, _) = stage(st.transaction(), an, &checked, op).await?;
    t.commit().publish().perform(op).await?;
    an.applied(&checked);
    br.refresh(op).await?;
    Ok(())
}
fn listed(q: &dialog_notation::Query, rows: &[ConceptConclusion]) -> Vec<String> {
    rows.iter().map(|r| match q.row(r) { Ok(v) => v.to_string(), Err(e) => format!("!{e:?}") }).collect()
}
fn h(x: &[String]) -> u64 { use std::hash::*; let mut d = std::collections::hash_map::DefaultHasher::new(); for s in x { s.hash(&mut d); } d.finish() % 100000 }
fn key(k: u64) -> String { format!("k{k:04}") }

struct Gen { held: std::collections::HashMap<(String, String, String), String>, r: R, size: u64, lo: u64, layers: u64, step: u64 }
impl Gen {
    /// One fact a form, each in its layer; a `?x` is the value last written there.
    fn norm(&mut self) -> String {
        let text = self.op();
        let mut out = Vec::new();
        let toks: Vec<String> = { // tokens, a quoted text one token, braces one token
            let mut v = Vec::new(); let mut cur = String::new(); let mut depth = 0;
            for ch in text.chars() { match ch { '{' => { depth += 1; cur.push(ch) } '}' => { depth -= 1; cur.push(ch) } '(' | ')' if depth == 0 => { if !cur.is_empty() { v.push(std::mem::take(&mut cur)); } v.push(ch.to_string()); } ' ' if depth == 0 => if !cur.is_empty() { v.push(std::mem::take(&mut cur)); }, _ => cur.push(ch) } }
            v };
        let mut at = 0;
        while at < toks.len() {
            let verb = toks[at + 1].clone(); let e = toks[at + 3].clone(); at += 4;
            let mut facts = Vec::new(); let mut layer = String::new();
            while toks[at] != ")" { if toks[at] == ":in" { layer = format!(" :in {}", toks[at + 1]); } else { facts.push((toks[at].clone(), toks[at + 1].clone())); } at += 2; }
            at += 2;
            for (k, v) in facts {
                let slot = (layer.clone(), e.clone(), k.clone());
                let v = if v == "?x" { match self.held.remove(&slot) { Some(v) => v, None => continue } } else { if verb == "assert" { self.held.insert(slot, v.clone()); } v };
                out.push(format!("({verb} ({e} {k} {v}{layer}))"));
            }
        }
        out.join(" ")
    }
    fn at(&mut self) -> String {
        match self.r.n(3).min(self.layers) * u64::from(self.layers > 0) {
            0 => String::new(),
            1 => " :in :session".into(),
            _ => format!(" :in memory:{}", ["a", "b"][self.r.n(2) as usize]),
        }
    }
    fn item(&mut self) -> u64 { if self.r.n(3) > 0 { self.lo + self.r.n(6) } else { self.r.n(self.size.max(1)) } }
    fn mv(&mut self) -> String {
        let n = self.size;
        self.lo = match self.r.n(6) { 0 => 0, 1 => n + 5, 2 => self.lo.saturating_sub(self.r.n(8)), 3 => self.lo + 1, 4 => self.r.n(n), _ => self.lo + self.r.n(5) };
        let wd = [6, 6, 6, 0, 1, 15][self.r.n(6) as usize];
        let (a, lo, hi) = (self.at(), self.lo, self.lo + wd);
        match self.r.n(5) {
            0 => format!("(assert (w:1 :w/lo {lo} :w/from \"{}\"{a}))", key(lo)),
            1 => format!("(assert (w:1 :w/hi {hi} :w/to \"{}\"{a}))", key(hi)),
            _ => format!("(assert (w:1 :w/lo {lo} :w/hi {hi} :w/from \"{}\" :w/to \"{}\"{a}))", key(lo), key(hi)),
        }
    }
    fn op(&mut self) -> String {
        let s = self.step; let a = self.at(); let i = self.item();
        match self.r.n(26) {
            0..=5 => self.mv(),
            6 | 7 => format!("(assert (i:{i} :i/body \"e{s}\"{a}))"),
            8 => format!("(assert (i:{i} :i/body \"b{}\"{a}))", self.r.n(4)),
            9 => format!("(retract (i:{i} :i/body ?x{a}))"),
            10 => { let n = self.size; self.size += 1; format!("(assert (i:{n} :i/key {n} :i/body \"n{s}\" :i/list l:{} :i/tag* \"t1\" :i/a {} :i/b 3{a})) (assert (l:1 :l/item* {{\"{}\" i:{n}}}{a}))", n % 3, n % 9, key(n)) }
            11 => format!("(retract (i:{i} :i/key ?x{a}))"),
            12 => { let k = self.r.n(self.size); format!("(assert (i:{i} :i/key {k}{a}))") }
            13 => format!("(assert (i:{i} :i/hide \"h{}\"{a}))", self.r.n(3)),
            14 => format!("(retract (i:{i} :i/hide ?x{a}))"),
            15 => format!("(assert (i:{i} :i/note \"b{}\"{a}))", self.r.n(4)),
            16 => format!("(retract (i:{i} :i/note ?x{a}))"),
            17 => format!("(assert (i:{i} :i/tag* \"t{}\"{a}))", self.r.n(4)),
            18 => format!("(retract (i:{i} :i/tag* \"t{}\"{a}))", self.r.n(4)),
            19 => format!("(assert (w:1 :w/pre \"{}\"{a}))", ["dark", "light", "b1", "b2"][self.r.n(4) as usize]),
            20 => { let f = ["pre", "lo", "hi", "list", "next"][self.r.n(5) as usize]; format!("(retract (w:1 :w/{f} ?x{a}))") },
            21 => format!("(assert (w:1 :w/list l:{} :w/next i:{i}{a}))", 1 + self.r.n(2)),
            22 => format!("(assert (w:1 :w/alt* \"b{}\"{a}))", self.r.n(4)),
            23 => format!("(retract (w:1 :w/alt* \"b{}\"{a}))", self.r.n(4)),
            24 => format!("(assert (i:{i} :i/list l:{} :i/a {}{a}))", self.r.n(3), self.r.n(12)),
            _ => match self.r.n(4) {
                0 => format!("(assert (i:{i} :o/shown \"s{s}\"{a}))"),
                1 => format!("(retract (i:{i} :o/shown ?x{a}))"),
                2 => format!("(assert (w:2 :w/lo {} :w/hi {}{a}))", self.lo + 2, self.lo + 5),
                _ => format!("(assert (l:1 :i/body \"L{s}\"{a}))"),
            },
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn zz_walk() -> Result<()> {
    let seeds: u64 = std::env::var("SEEDS").ok().and_then(|x| x.parse().ok()).unwrap_or(1);
    let steps: u64 = std::env::var("STEPS").ok().and_then(|x| x.parse().ok()).unwrap_or(40);
    let size: u64 = std::env::var("SIZE").ok().and_then(|x| x.parse().ok()).unwrap_or(30);
    let only = std::env::var("ONLY").unwrap_or_default();
    let mut all: Vec<(String, String, Option<String>)> = shapes().into_iter().map(|(n, d, s)| (n.to_string(), d, Some(s))).collect();
    all.extend(views().into_iter().map(|(n, d)| (n.to_string(), d, None)));
    let (mut wrong, mut n) = (0, 0);
    for layers in [0u64, 1, 2] {
        if std::env::var("LAYERS").is_ok_and(|l| !l.contains(&layers.to_string())) { continue; }
        for (name, doc, sel) in &all {
            if !only.is_empty() && !only.split(',').any(|o| o == name) { continue; }
            for seed in 1..=seeds {
                match walk(name, doc, sel.as_deref(), layers, seed, steps, size).await {
                    Ok((w, k)) => { wrong += w; n += k; }
                    Err(e) => println!("ERR {name} {layers} {seed}: {}", format!("{e:#}").chars().take(400).collect::<String>()),
                }
            }
        }
    }
    println!("TOTAL steps {n} wrong {wrong}");
    Ok(())
}

async fn walk(name: &str, doc: &str, sel: Option<&str>, layers: u64, seed: u64, steps: u64, size: u64) -> Result<(usize, usize)> {
    let (op, profile) = test_session_with_peer().await;
    let repo = test_repo(&op, &profile).await;
    let br = repo.branch("main").open().perform(&op).await?;
    let mut an = Analyzer::new()?.with_policies(dialog_html::policies());
    if layers == 2 {
        br.transaction()
            .assert(LayerDeclaration::new("memory:a".parse()?, LayerType::Branch))
            .assert(LayerDeclaration::new("memory:b".parse()?, LayerType::Branch))
            .commit().publish().perform(&op).await?;
        br.refresh(&op).await?;
    }
    let st = br.stack().perform(&op).await?;
    let lists: u64 = std::env::var("LISTS").ok().and_then(|x| x.parse().ok()).unwrap_or(3);
    let mut seedtext = String::from(CLAIMS);
    for i in 0..size {
        seedtext += &format!("(assert (i:{i} :i/key {i} :i/body \"b{}\" :i/list l:{} :i/tag* \"t{}\" :i/a {} :i/b {}))\n(assert (l:1 :l/item* {{\"{}\" i:{i}}}))\n", i % 7, i % lists, i % 4, i % 9, i % 5, key(i));
        if i % 4 == 0 { seedtext += &format!("(assert (i:{i} :i/note \"b{}\"))", i % 5); }
        if i % 5 == 0 { seedtext += &format!("(assert (i:{i} :i/hide \"h\"))"); }
        if i % 2 == 0 { seedtext += &format!("(assert (l:2 :l/item* {{\"{}\" i:{i}}}))", key(i)); }
    }
    for l in 0..lists { seedtext += &format!("(assert (l:{l} :i/body \"list{l}\" :l/rank {l}))"); }
    for i in [3u64, 8] { seedtext += &format!("(assert (i:{i} :i/v \"on\"))"); }
    seedtext += "(assert (w:1 :w/lo 5 :w/hi 11 :w/pre \"dark\" :w/alt* \"b1\" :w/list l:1 :w/next i:3 :w/from \"k0005\" :w/to \"k0011\"))";
    put(&mut an, &br, &st, &op, &seedtext).await?;
    put(&mut an, &br, &st, &op, doc).await?;
    let mut g = Gen { held: Default::default(), r: R(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1), size, lo: 5, layers, step: 0 };
    for i in 0..size { for (k, v) in [("key", i.to_string()), ("body", format!("\"b{}\"", i % 7)), ("list", format!("l:{}", i % lists))] { g.held.insert((String::new(), format!("i:{i}"), format!(":i/{k}")), v); }
        if i % 4 == 0 { g.held.insert((String::new(), format!("i:{i}"), ":i/note".into()), format!("\"b{}\"", i % 5)); }
        if i % 5 == 0 { g.held.insert((String::new(), format!("i:{i}"), ":i/hide".into()), "\"h\"".into()); } }
    for (k, v) in [("lo", "5"), ("hi", "11"), ("pre", "\"dark\""), ("list", "l:1"), ("next", "i:3")] { g.held.insert((String::new(), "w:1".into(), format!(":w/{k}")), v.into()); }
    let live = Live::over(st.clone());
    let (mut wrong, mut n) = (0, 0);
    if let Some(sel) = sel {
        let checked = check(&mut an.clone(), sel);
        if let Some(r) = checked.refusals().next() { anyhow::bail!("select refused {}", r.message); }
        let q = checked.steps().iter().find_map(|s| match s { Step::Query(q) => Some((**q).clone()), _ => None }).ok_or_else(|| anyhow::anyhow!("no query"))?;
        let _held = live.standing(&q)?;
        let mut kept = st.subscription(q.select.clone()).counting();
        let first = kept.poll(&op).await?.map(|d| d.asserted.len());
        println!("INIT {name} {layers} {seed} rows {:?} read {:?}", first, kept.rows_read());
        // A receiver of the deltas alone.
        let mut told = listed(&q, kept.results()); told.sort();
        let script: Vec<String> = std::env::var("SCRIPT").ok().map(|s| s.split('|').map(str::to_string).collect()).unwrap_or_default();
        let steps = if script.is_empty() { steps } else { script.len() as u64 };
        for step in 0..steps {
            g.step = step;
            let two = g.r.n(4) == 0;
            let mut text = g.norm();
            if two { text += " "; text += &g.norm(); }
            if let Some(s) = script.get(step as usize) { text = s.clone(); }
            if text.trim().is_empty() { continue; }
            if let Err(e) = put(&mut an, &br, &st, &op, &text).await { println!("SKIP {name} {layers} {seed} {step}: {}", format!("{e:#}").replace('\n', " ").chars().take(200).collect::<String>()); continue; }
            let was = kept.rows_read().unwrap_or(0); let rc = kept.recomputes();
            let d = kept.poll(&op).await?;
            let read = kept.rows_read().unwrap_or(0) - was;
            if let Some(d) = d {
                for x in listed(&q, &d.retracted) { match told.iter().position(|y| *y == x) { Some(p) => { told.remove(p); } None => { wrong += 1; println!("WRONG {name} {layers} {seed} {step} retracts what it did not say {x}"); } } }
                told.extend(listed(&q, &d.asserted)); told.sort();
            }
            let mut fresh = st.subscription(q.select.clone()).counting();
            fresh.poll(&op).await?;
            let (a, b) = (listed(&q, kept.results()), listed(&q, fresh.results()));
            let (mut sa, mut sb) = (a.clone(), b.clone()); sa.sort(); sb.sort();
            n += 1;
            if sa != sb || told != sa { wrong += 1; println!("WRONG {name} {layers} {seed} {step} {text}\n  kept {sa:?}\n  fresh {sb:?}\n told==kept {}", told == sa); }
            if std::env::var("ORD").is_ok() { println!("O {step} {a:?}"); }
            println!("S {name} {layers} {seed} {step} n{} full{} set{} ord{} ford{} same{} read{read} fread{} | {text}", a.len(), kept.recomputes() - rc, h(&sa), h(&a), h(&b), u8::from(a == b), fresh.rows_read().unwrap_or(0));
        }
    } else {
        let sel = "(select (?t :v/page {:html ?h}))";
        let checked = check(&mut an.clone(), sel);
        if let Some(r) = checked.refusals().next() { anyhow::bail!("select refused {}", r.message); }
        let sub = checked.steps().iter().find_map(|s| match s { Step::Subscribed(q) => Some((**q).clone()), _ => None }).ok_or_else(|| anyhow::anyhow!("no view"))?;
        let mk = || -> Result<_> {
            let l = live.watch(&sub)?;
            let m = Mount::new(l.chains().to_vec())?;
            let p = dialog_html::HtmlMount::new(StringHost::default(), Places::shaped(&sub.shaped, &dialog_html::policies())?)?;
            Ok((l, m, p))
        };
        let mut k = mk()?;
        let e = k.1.apply(k.0.poll(&op).await?)?; k.2.apply(&e)?;
        println!("INIT {name} {layers} {seed} {}", k.2.host().html().len());
        let script: Vec<String> = std::env::var("SCRIPT").ok().map(|s| s.split('|').map(str::to_string).collect()).unwrap_or_default();
        let steps = if script.is_empty() { steps } else { script.len() as u64 };
        for step in 0..steps {
            g.step = step;
            let two = g.r.n(4) == 0;
            let mut text = g.norm();
            if two { text += " "; text += &g.norm(); }
            if let Some(s) = script.get(step as usize) { text = s.clone(); }
            if text.trim().is_empty() { continue; }
            if let Err(e) = put(&mut an, &br, &st, &op, &text).await { println!("SKIP {name} {layers} {seed} {step}: {}", format!("{e:#}").replace('\n', " ").chars().take(200).collect::<String>()); continue; }
            let e = k.1.apply(k.0.poll(&op).await?)?; k.2.apply(&e)?;
            let mut f = mk()?;
            let e2 = f.1.apply(f.0.poll(&op).await?)?; f.2.apply(&e2)?;
            let (a, b) = (k.2.host().html(), f.2.host().html());
            n += 1;
            if a != b { wrong += 1; println!("WRONG {name} {layers} {seed} {step} {text}\n  kept {a}\n  fresh {b}"); }
            println!("S {name} {layers} {seed} {step} len{} edits{} set{} | {text}", b.len(), e.len(), h(&[a]));
        }
    }
    Ok((wrong, n))
}

use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{FetchBudget, Speculation};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::FsAddress;
use dialog_repository::helpers::{Counting, connect, DELAY_MS};
use dialog_repository::{Download, RepositoryExt as _, SiteAddress};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use std::sync::atomic::Ordering::SeqCst;
use anyhow::Context as _;

/// `L: text` written here, `P: text` written by the origin, pushed and pulled.
#[tokio::test(start_paused = true)]
async fn zz_cold() -> Result<()> {
    let size: u64 = std::env::var("SIZE").ok().and_then(|x| x.parse().ok()).unwrap_or(2000);
    let only = std::env::var("ONLY").unwrap_or_default();
    let mv = |lo: u64| format!("(assert (w:1 :w/lo {lo})) (assert (w:1 :w/hi {})) (assert (w:1 :w/from \"{}\")) (assert (w:1 :w/to \"{}\"))", lo + 6, key(lo), key(lo + 6));
    let plan: Vec<(&str, String)> = vec![("near", mv(6)), ("far", mv(size / 2)), ("back", mv(5)), ("end", mv(size - 3)), ("past", mv(size + 9)), ("mid", mv(size / 3)),
        ("cell", "(assert (w:1 :w/pre \"b2\"))".into()), ("list", "(assert (w:1 :w/list l:2)) (assert (w:1 :w/next i:77))".into()), ("edit", format!("(assert (i:{} :i/body \"new\"))", size / 3 + 1)), ("out", format!("(assert (i:{} :i/key 3))", size / 5))];
    for (name, doc, sel) in shapes() {
        if !only.is_empty() && !only.split(',').any(|o| o == name) { continue; }
        let seed = Seed::new(1313);
        let _entropy: entropy::Seeded = seed.entropy();
        let (op, profile) = seed.session_with_peer().await;
        let repo = profile.space(seed.name("zz")).create().with_credential(seed.signer("space").await?).perform(&op).await?;
        let location = Location::new(Directory::Temp, unique_name("zz"));
        let site = FileSystem::open(&location).await?;
        repo.did().credential().key("self").save(dialog_credentials::Credential::Signer(repo.credential().clone())).perform(&site).await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repo.did(), &op).await?;
        let up = repo.branch("main").open().perform(&op).await?;
        let served = remote.branch("main").open().perform(&op).await?;
        up.set_upstream(served).perform(&op).await?;
        let mut an = Analyzer::new()?.with_policies(dialog_html::policies());
        let ust = up.stack().perform(&op).await?;
        let mut text = String::from(CLAIMS);
        for i in 0..size {
            text += &format!("(assert (i:{i} :i/key {i} :i/body \"b{} {:.<80}\" :i/list l:{} :i/tag* \"t{}\" :i/a {} :i/b {}))\n(assert (l:1 :l/item* {{\"{}\" i:{i}}}))\n", i % 7, "", i % (size / 4), i % 4, i % 9, i % 5, key(i));
            if i % 5 == 0 { text += &format!("(assert (i:{i} :i/hide \"h\" :i/note \"b1\"))"); }
        }
        for l in 0..size / 4 { text += &format!("(assert (l:{l} :i/body \"list{l}\" :l/rank {l}))"); }
        text += "(assert (i:3 :i/v \"on\")) (assert (i:8 :i/v \"on\")) (assert (w:1 :w/lo 5 :w/hi 11 :w/pre \"dark\" :w/alt* \"b1\" :w/list l:1 :w/next i:3 :w/from \"k0005\" :w/to \"k0011\"))";
        put(&mut an, &up, &ust, &op, &text).await?;
        if let Err(e) = put(&mut an, &up, &ust, &op, &doc).await { println!("ERR {name} {e:#}"); continue; }
        up.push().perform(&op).await?.context("push")?;
        let checked = check(&mut an.clone(), &sel);
        let Some(q) = checked.steps().iter().find_map(|s| match s { Step::Query(q) => Some((**q).clone()), _ => None }) else { continue };
        for whose in ["L", "P"] { for ahead in [false, true] {
            if whose == "P" { // a fresh origin state each time is not needed: moves are absolute
                put(&mut an, &up, &ust, &op, &mv(5)).await?; put(&mut an, &up, &ust, &op, "(assert (w:1 :w/pre \"dark\")) (assert (w:1 :w/list l:1)) (assert (w:1 :w/next i:3))").await?;
                up.push().perform(&op).await?;
            }
            let (session, peer) = Seed::new(77).session_with_peer().await;
            peer.access().save(repo.access().claim(&repo).delegate(peer.did()).perform(&op).await?).perform(&session).await?;
            let replica = peer.space(unique_name("replica")).open().perform(&session).await?;
            let origin = connect("origin", address.clone(), repo.did(), &session).await?;
            let br = replica.branch("main").open().perform(&session).await?;
            let tracked = origin.branch("main").open().perform(&session).await?;
            br.set_upstream(tracked).perform(&session).await?;
            Provider::<Speculation>::execute(&session, ()).await.set_budget(if ahead { FetchBudget::default() } else { FetchBudget::ZERO });
            let env = Counting::new(session);
            br.pull(Download::MinimalRanges).perform(&env).await?;
            let st = br.stack().perform(&env).await?;
            let _held = Live::over(st.clone()).standing(&q)?;
            let mut kept = st.subscription(q.select.clone()).counting();
            let clock = |env: &Counting<_>| { env.reset(); DELAY_MS.store(1000, SeqCst); tokio::time::Instant::now() };
            let stop = |env: &Counting<_>, at: tokio::time::Instant| { DELAY_MS.store(0, SeqCst); format!("{}/{}", (at.elapsed().as_millis() + 500) / 1000, env.count("Hydrate")) };
            let at = clock(&env); kept.poll(&env).await?;
            let mut line = format!("first {}", stop(&env, at));
            for (step, text) in &plan {
                if whose == "L" { let at = clock(&env); put(&mut an, &br, &st, &env, text).await?; line += &format!(" | {step} w{}", stop(&env, at)); }
                else { put(&mut an, &up, &ust, &op, text).await?; up.push().perform(&op).await?; let at = clock(&env); br.pull(Download::MinimalRanges).perform(&env).await?; br.refresh(&env).await?; line += &format!(" | {step} w{}", stop(&env, at)); }
                let was = kept.rows_read().unwrap_or(0);
                let at = clock(&env); kept.poll(&env).await?;
                line += &format!(" p{} r{} n{}", stop(&env, at), kept.rows_read().unwrap_or(0) - was, kept.results().len());
            }
            let mut fresh = st.subscription(q.select.clone()); fresh.poll(&env).await?;
            let (mut a, mut b) = (listed(&q, kept.results()), listed(&q, fresh.results())); a.sort(); b.sort();
            println!("C {name} {whose} {} | {line} | {}", if ahead { "ahead" } else { "demand" }, if a == b { "SAME" } else { "WRONG" });
        } }
    }
    Ok(())
}

/// `L: text` written here, `P: text` written by the origin, pushed and pulled.
#[tokio::test(start_paused = true)]
async fn zz_try() -> Result<()> {
    let size: u64 = std::env::var("SIZE").ok().and_then(|x| x.parse().ok()).unwrap_or(2000);
    let only = std::env::var("ONLY").unwrap_or_default();
    let mv = |lo: u64| format!("(assert (w:1 :w/lo {lo})) (assert (w:1 :w/hi {})) (assert (w:1 :w/from \"{}\")) (assert (w:1 :w/to \"{}\"))", lo + 6, key(lo), key(lo + 6));
    let plan: Vec<(&str, String)> = vec![("near", mv(6)), ("far", mv(size / 2)), ("back", mv(5)), ("end", mv(size - 3)), ("past", mv(size + 9)), ("mid", mv(size / 3)),
        ("cell", "(assert (w:1 :w/pre \"b2\"))".into()), ("list", "(assert (w:1 :w/list l:2)) (assert (w:1 :w/next i:77))".into()), ("edit", format!("(assert (i:{} :i/body \"new\"))", size / 3 + 1)), ("out", format!("(assert (i:{} :i/key 3))", size / 5))];
    for (name, doc, sel) in shapes() {
        if !only.is_empty() && !only.split(',').any(|o| o == name) { continue; }
        let seed = Seed::new(1313);
        let _entropy: entropy::Seeded = seed.entropy();
        let (op, profile) = seed.session_with_peer().await;
        let repo = profile.space(seed.name("zz")).create().with_credential(seed.signer("space").await?).perform(&op).await?;
        let location = Location::new(Directory::Temp, unique_name("zz"));
        let site = FileSystem::open(&location).await?;
        repo.did().credential().key("self").save(dialog_credentials::Credential::Signer(repo.credential().clone())).perform(&site).await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repo.did(), &op).await?;
        let up = repo.branch("main").open().perform(&op).await?;
        let served = remote.branch("main").open().perform(&op).await?;
        up.set_upstream(served).perform(&op).await?;
        let mut an = Analyzer::new()?.with_policies(dialog_html::policies());
        let ust = up.stack().perform(&op).await?;
        let mut text = String::from(CLAIMS);
        for i in 0..size {
            text += &format!("(assert (i:{i} :i/key {i} :i/body \"b{} {:.<80}\" :i/list l:{} :i/tag* \"t{}\" :i/a {} :i/b {}))\n(assert (l:1 :l/item* {{\"{}\" i:{i}}}))\n", i % 7, "", i % (size / 4), i % 4, i % 9, i % 5, key(i));
            if i % 5 == 0 { text += &format!("(assert (i:{i} :i/hide \"h\" :i/note \"b1\"))"); }
        }
        for l in 0..size / 4 { text += &format!("(assert (l:{l} :i/body \"list{l}\" :l/rank {l}))"); }
        text += "(assert (i:3 :i/v \"on\")) (assert (i:8 :i/v \"on\")) (assert (w:1 :w/lo 5 :w/hi 11 :w/pre \"dark\" :w/alt* \"b1\" :w/list l:1 :w/next i:3 :w/from \"k0005\" :w/to \"k0011\"))";
        put(&mut an, &up, &ust, &op, &text).await?;
        if let Err(e) = put(&mut an, &up, &ust, &op, &doc).await { println!("ERR {name} {e:#}"); continue; }
        up.push().perform(&op).await?.context("push")?;
        let checked = check(&mut an.clone(), &sel);
        let Some(q) = checked.steps().iter().find_map(|s| match s { Step::Query(q) => Some((**q).clone()), _ => None }) else { continue };
        for whose in ["P"] { for ahead in [false, true] {
            let n: u64 = std::env::var("ROUNDS").ok().and_then(|x| x.parse().ok()).unwrap_or(40);
            let (session, peer) = Seed::new(77).session_with_peer().await;
            peer.access().save(repo.access().claim(&repo).delegate(peer.did()).perform(&op).await?).perform(&session).await?;
            let replica = peer.space(unique_name("replica")).open().perform(&session).await?;
            let origin = connect("origin", address.clone(), repo.did(), &session).await?;
            let br = replica.branch("main").open().perform(&session).await?;
            let tracked = origin.branch("main").open().perform(&session).await?;
            br.set_upstream(tracked).perform(&session).await?;
            Provider::<Speculation>::execute(&session, ()).await.set_budget(if ahead { match std::env::var("BUDGET").ok().and_then(|x| x.parse().ok()) { Some(n) => FetchBudget { likely: n, maybe: n.min(16) }, None => FetchBudget::default() } } else { FetchBudget::ZERO });
            let env = Counting::new(session);
            br.pull(Download::MinimalRanges).perform(&env).await?;
            let st = br.stack().perform(&env).await?;
            let _held = Live::over(st.clone()).standing(&q)?;
            let mut kept = st.subscription(q.select.clone()).counting();
            let clock = |env: &Counting<_>| { env.reset(); DELAY_MS.store(1000, SeqCst); tokio::time::Instant::now() };
            let stop = |env: &Counting<_>, at: tokio::time::Instant| { DELAY_MS.store(0, SeqCst); format!("{}/{}", (at.elapsed().as_millis() + 500) / 1000, env.count("Hydrate")) };
            let at = clock(&env); kept.poll(&env).await?;
            let mut line = format!("first {} r{}", stop(&env, at), kept.rows_read().unwrap_or(0));
            println!("T {name} {} {line}", if ahead { "ahead" } else { "demand" });
            for round in 0..n {
                let every: u64 = std::env::var("EVERY").ok().and_then(|x| x.parse().ok()).unwrap_or(1);
                let mut text = String::new();
                if every > 0 { for i in (0..size).step_by(every as usize) { text += &format!("(assert (i:{i} :i/c {}))", round * 2 + u64::from(ahead)); }
                put(&mut an, &up, &ust, &op, &text).await?; }
                let each = round * 2 + u64::from(ahead);
                let how = std::env::var("SET").unwrap_or_default();
                let set = if how == "edit" { format!("(assert (i:8 :i/body \"e{each}\"))") }
                else if how == "new" { let n = size + each; format!("(assert (i:{n} :i/key 8 :i/body \"n{each}\" :i/list l:1)) (assert (l:1 :l/item* {{\"k0008-{each:03}\" i:{n}}}))") }
                else if let Ok(how) = std::env::var("SET") { mv(match how.as_str() { "walk" => 5 + round * 3, "back" => 5 + (round % 2) * 100, "tri" => 5 + (round % 3) * 100, "stray" => match round % 3 { 0 => 5, 1 => 105, _ => 205 + round * 3 }, "rand" => 5 + (round * 7919) % (size - 20), _ => 5 + round % 2 }) } else { format!("(assert (w:1 :w/pre \"p{}\"))", round * 2 + u64::from(ahead)) };
                put(&mut an, &up, &ust, &op, &set).await?; up.push().perform(&op).await?;
                br.pull(Download::MinimalRanges).perform(&env).await?; br.refresh(&env).await?;
                let was = kept.rows_read().unwrap_or(0); let full = kept.recomputes();
                let at = clock(&env); kept.poll(&env).await?;
                println!("T {name} {} round {round} trips/blocks {} rows {} full {} n{}", if ahead { "ahead" } else { "demand" }, stop(&env, at), kept.rows_read().unwrap_or(0) - was, kept.recomputes() - full, kept.results().len());
            }
        } }
    }
    Ok(())
}
