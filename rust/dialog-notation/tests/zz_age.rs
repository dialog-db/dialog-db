//! Scratch, review of #1885: random programs against a model of ages, asked anew and kept live.
use anyhow::Result;
use dialog_notation::live::Live;
use std::collections::{BTreeMap, BTreeSet};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
struct Age {
    newest: u64,
    drawn: u64,
}
impl Age {
    fn at(t: u64) -> Self {
        Age {
            newest: t,
            drawn: t,
        }
    }
    fn raise(self, o: Age) -> Age {
        Age {
            newest: self.newest.max(o.newest),
            drawn: self.drawn.max(o.drawn),
        }
    }
}
/// (entity, value) -> age; values of links are entities by number.
type Rel = BTreeMap<(u64, u64), Age>;

struct Rng(u64);
impl Rng {
    fn n(&mut self, below: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % below
    }
}

const BASE: &str = "
(claim (:z/p natural) :z.d/p)
(claim (:z/q natural) :z.d/q)
(claim (:z/g natural) :z.d/g)
(claim (:z/f* natural) :z.d/f)
(claim (:z/n entity) :z.d/n)
(claim (:z/l* entity) :z.d/l)
(claim (:z/r* entity) :z.d/r)
(claim (:z/m natural) :z.d/m)
(claim (:z/k* natural) :z.d/k)
(claim (:z/v natural) :z.d/v)
";
const CLOSURE: &str = "
(deduce {:when #{(?e :z/l* ?x)} :assert #{(?e :z/r* ?x)}})
(deduce {:when #{(?e :z/r* ?y) (?y :z/l* ?x)} :assert #{(?e :z/r* ?x)}})
";

fn body(kind: u64) -> (&'static str, &'static str) {
    match kind {
        0 => ("(?e :z/p ?v)", "?v"),
        1 => ("(?e :z/p ?v) (?e :z/f* _)", "?v"),
        2 => ("(?e :z/n ?x) (?x :z/p ?v)", "?v"),
        3 => ("(?e :z/f* (max ?v))", "?v"),
        4 => ("(?e :z/f* ?v)", "(count ?v)"),
        5 => ("(?e :z/p ?v) (?e :z/q (option ?w))", "?v"),
        6 => ("(?e :z/p ?v) (unless (?e :z/g _))", "?v"),
        7 => ("(?e :z/r* ?x) (?x :z/p ?v)", "?v"),
        8 => ("(?e :z/r* ?x)", "(count ?x)"),
        9 => ("(?e :z/q ?v) (?e :z/f* ?v)", "?v"),
        10 => ("(?e :z/n ?x) (?x :z/f* (min ?v))", "?v"),
        11 => ("(?e :z/n ?x) (?x :z/f* ?v)", "(count ?v)"),
        12 => ("(?e :z/f* ?v) (?e :z/g ?w)", "?v"),
        13 => ("(?e :z/l* ?x) (?x :z/q ?v)", "(max ?v)"),
        // over what the relations below conclude
        14 => ("(?e :z/m ?v)", "?v"),
        15 => ("(?e :z/n ?x) (?x :z/m ?v)", "?v"),
        16 => ("(?e :z/k* (max ?v))", "?v"),
        17 => ("(?e :z/k* ?v) (?e :z/g ?w)", "?v"),
        18 => ("(?e :z/k* ?v)", "(count ?v)"),
        _ => ("(?e :z/m ?v) (?e :z/k* _)", "?v"),
    }
}
fn layered() -> bool {
    std::env::var("ZZ_LAYERS").is_ok()
}
fn rule(kind: u64, head: &str) -> String {
    let (when, out) = body(kind);
    let mut when = when.to_string();
    if layered() {
        for name in ["p", "q", "g", "n"] {
            for value in ["?v", "?x", "?w", "_", "(option ?w)"] {
                when = when.replace(
                    &format!(":z/{name} {value})"),
                    &format!(":z/{name} {value} :in _)"),
                );
            }
        }
    }
    format!("(deduce {{:when #{{{when}}} :assert #{{(?e {head} {out})}}}})\n")
}

#[derive(Default, Clone)]
struct Facts(BTreeMap<&'static str, BTreeMap<(u64, u64), u64>>);
impl Facts {
    fn rel(&self, name: &str) -> Rel {
        let of = |name: &str| {
            self.0
                .get(name)
                .into_iter()
                .flatten()
                .map(|(k, t)| (*k, Age::at(*t)))
                .collect::<Rel>()
        };
        let mut held = of(name);
        // One value is elected over the layers: the session's is the newer.
        for ((e, v), a) in of(&format!("{name}@")) {
            held.retain(|k, _| k.0 != e);
            held.insert((e, v), a);
        }
        held
    }
}

/// One rule's candidates: rows of (e, v, own age, newest of the row).
fn rows(kind: u64, w: &BTreeMap<&str, Rel>) -> Vec<(u64, u64, Age)> {
    let of = |name: &str| w.get(name).cloned().unwrap_or_default();
    let derived = |own: Age, others: &[Age]| {
        let newest = others.iter().map(|a| a.newest).fold(own.newest, u64::max);
        Age {
            newest,
            drawn: own.drawn,
        }
    };
    let single = |name: &str| {
        of(name)
            .into_iter()
            .map(|((e, v), a)| (e, v, a))
            .collect::<Vec<_>>()
    };
    let mut out = Vec::new();
    let beside = |name: &str, with: &str, out: &mut Vec<_>| {
        for (e, v, a) in single(name) {
            for ((e2, _), b) in of(with) {
                if e2 == e {
                    out.push((e, v, derived(a, &[b])));
                }
            }
        }
    };
    let via = |link: &str, name: &str, out: &mut Vec<(u64, u64, Age)>| {
        for ((e, x), l) in of(link) {
            for ((x2, v), a) in of(name) {
                if x2 == x {
                    out.push((e, v, derived(a, &[l])));
                }
            }
        }
    };
    #[derive(Clone, Copy)]
    enum F {
        Max,
        Min,
        Count,
    }
    let fold = |rows: Vec<(u64, u64, Age, Age)>, f: F, out: &mut Vec<(u64, u64, Age)>| {
        // (e, v, own, row)
        let mut groups: BTreeMap<u64, Vec<(u64, Age, Age)>> = BTreeMap::new();
        for (e, v, own, row) in rows {
            groups.entry(e).or_default().push((v, own, row));
        }
        for (e, g) in groups {
            let newest = g.iter().map(|r| r.2.newest).max().unwrap();
            let computed = |v: u64| {
                (
                    e,
                    v,
                    Age {
                        newest,
                        drawn: u64::MAX,
                    },
                )
            };
            match f {
                F::Count => out.push(computed(g.len() as u64)),
                F::Max => {
                    let b = g.iter().max_by_key(|r| (r.0, r.1, r.2)).unwrap();
                    out.push((e, b.0, b.2));
                }
                F::Min => {
                    let b = g.iter().max_by_key(|r| (u64::MAX - r.0, r.1, r.2)).unwrap();
                    out.push((e, b.0, b.2));
                }
            }
        }
    };
    let plain = |name: &str| {
        single(name)
            .into_iter()
            .map(|(e, v, a)| (e, v, a, a))
            .collect::<Vec<_>>()
    };
    let linked = |link: &str, name: &str| {
        let mut r = Vec::new();
        for ((e, x), l) in of(link) {
            for ((x2, v), a) in of(name) {
                if x2 == x {
                    r.push((e, v, a, derived(a, &[l])));
                }
            }
        }
        r
    };
    match kind {
        0 | 5 => out = single("p"),
        1 => beside("p", "f", &mut out),
        2 => via("n", "p", &mut out),
        3 => fold(plain("f"), F::Max, &mut out),
        4 => fold(plain("f"), F::Count, &mut out),
        6 => {
            let g = of("g");
            out = single("p")
                .into_iter()
                .filter(|(e, ..)| !g.keys().any(|k| k.0 == *e))
                .collect();
        }
        7 => via("r", "p", &mut out),
        8 => fold(plain("r"), F::Count, &mut out),
        9 => {
            let f = of("f");
            for (e, v, a) in single("q") {
                if let Some(b) = f.get(&(e, v)) {
                    out.push((e, v, a.raise(*b)));
                }
            }
        }
        10 => fold(linked("n", "f"), F::Min, &mut out),
        11 => fold(linked("n", "f"), F::Count, &mut out),
        12 => beside("f", "g", &mut out),
        13 => fold(linked("l", "q"), F::Max, &mut out),
        14 => out = single("m"),
        15 => via("n", "m", &mut out),
        16 => fold(plain("k"), F::Max, &mut out),
        17 => beside("k", "g", &mut out),
        18 => fold(plain("k"), F::Count, &mut out),
        _ => beside("m", "k", &mut out),
    }
    if kind == 5 {
        let q = of("q");
        for (e, _, a) in &mut out {
            if let Some((_, b)) = q.iter().find(|(k, _)| k.0 == *e) {
                a.newest = a.newest.max(b.newest);
            }
        }
    }
    // A computed value is drawn from no fact of its own.
    for (.., a) in &mut out {
        if a.drawn == u64::MAX {
            a.drawn = a.newest;
        }
    }
    out
}

/// What a relation reads as; `None` where the model leaves a tie to the hash.
fn elect(stored: Rel, kinds: &[u64], w: &BTreeMap<&str, Rel>, one: bool) -> Option<Rel> {
    let mut all: Vec<(u64, u64, Age)> = stored.into_iter().map(|((e, v), a)| (e, v, a)).collect();
    for kind in kinds {
        all.extend(rows(*kind, w));
    }
    let mut each: Rel = BTreeMap::new();
    for (e, v, a) in all {
        let held = each.entry((e, v)).or_insert(a);
        *held = (*held).max(a);
    }
    if !one {
        return Some(each);
    }
    let mut best = Rel::new();
    for e in 0..4 {
        let mut c: Vec<_> = each
            .iter()
            .filter(|(k, _)| k.0 == e)
            .map(|(k, a)| (*a, k.1))
            .collect();
        c.sort();
        if c.len() > 1 && c[c.len() - 1].0 == c[c.len() - 2].0 {
            return None;
        }
        if let Some((a, v)) = c.pop() {
            best.insert((e, v), a);
        }
    }
    Some(best)
}

fn closure(l: &Rel) -> Rel {
    let mut r = l.clone();
    loop {
        let mut next = r.clone();
        for ((e, y), a) in &r {
            for ((y2, x), b) in l {
                if y2 == y {
                    let new = Age {
                        newest: a.newest.max(b.newest),
                        drawn: b.drawn,
                    };
                    let held = next.entry((*e, *x)).or_insert(new);
                    *held = held.raise(new);
                }
            }
        }
        if next == r {
            return r;
        }
        r = next;
    }
}

fn said(rel: &Rel, name: &str, entity: bool) -> BTreeSet<String> {
    rel.keys()
        .map(|(e, v)| match entity {
            true => format!("(e:{e} {name} e:{v})"),
            false => format!("(e:{e} {name} {v})"),
        })
        .collect()
}

#[dialog_common::test]
async fn zz_ages() -> Result<()> {
    let from: u64 = std::env::var("ZZ_FROM")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let programs: u64 = std::env::var("ZZ_N")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(100);
    let (mut reads, mut ties, mut wrong, mut stale) = (0, 0, 0, 0);
    for seed in from..from + programs {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        for _ in 0..5 {
            rng.n(2);
        }
        let mut pick = |lo: u64, hi: u64, most: u64| {
            let mut kinds = BTreeSet::new();
            for _ in 0..1 + rng.n(most) {
                kinds.insert(lo + rng.n(hi - lo));
            }
            kinds.into_iter().collect::<Vec<_>>()
        };
        let m: Vec<u64> = pick(0, 14, 3)
            .into_iter()
            .filter(|k| !matches!(k, 7 | 12 | 13))
            .collect();
        let k: Vec<u64> = pick(0, 14, 2)
            .into_iter()
            .filter(|k| !matches!(k, 3 | 4 | 8 | 10 | 11 | 13))
            .collect();
        let v: Vec<u64> = pick(0, 20, 4)
            .into_iter()
            .filter(|k| !matches!(k, 7 | 12 | 13 | 17))
            .collect();
        let mut program = format!("{BASE}{CLOSURE}");
        for kind in &m {
            program += &rule(*kind, ":z/m");
        }
        for kind in &k {
            program += &rule(*kind, ":z/k*");
        }
        for kind in &v {
            program += &rule(*kind, ":z/v");
        }
        let mut book = Notebook::open().await?;
        if let Err(error) = book.submit(&program).await {
            println!("ZZ seed {seed} program refused m{m:?} k{k:?} v{v:?}: {error:#}");
            continue;
        }
        let env = book.operator.clone();
        let asks = [
            ("m", ":z/m", "(select (?e :z/m ?v))"),
            ("k", ":z/k*", "(select (?e :z/k* ?v))"),
            ("v", ":z/v", "(select (?e :z/v ?v))"),
        ];
        let mut live = Vec::new();
        for (.., ask) in asks {
            live.push((
                Live::new(book.branch.clone()).standing(book.select(ask)?)?,
                Vec::<String>::new(),
            ));
        }
        let mut facts = Facts::default();
        let mut log = Vec::new();
        for t in 1..=14u64 {
            let (name, says, many, entity) = [
                ("p", ":z/p", false, false),
                ("q", ":z/q", false, false),
                ("g", ":z/g", false, false),
                ("f", ":z/f*", true, false),
                ("n", ":z/n", false, true),
                ("l", ":z/l*", true, true),
                ("v", ":z/v", false, false),
                ("m", ":z/m", false, false),
                ("k", ":z/k*", true, false),
                ("p", ":z/p", false, false),
                ("f", ":z/f*", true, false),
                ("l", ":z/l*", true, true),
            ][rng.n(12) as usize];
            let (e, x) = (rng.n(3), if entity { rng.n(3) } else { rng.n(4) });
            let here = layered() && matches!(name, "p" | "q" | "g" | "n") && rng.n(2) == 0;
            let place = if here { " :in :session" } else { "" };
            let stamp = if here { 1000 + t } else { t };
            let name = match (here, name) {
                (true, "p") => "p@",
                (true, "q") => "q@",
                (true, "g") => "g@",
                (true, "n") => "n@",
                _ => name,
            };
            let rel = facts.0.entry(name).or_default();
            let value = if entity {
                format!("e:{x}")
            } else {
                x.to_string()
            };
            let write = match rel.contains_key(&(e, x)) {
                true => {
                    rel.remove(&(e, x));
                    format!("(retract (e:{e} {says} {value}{place}))")
                }
                false => {
                    if !many {
                        rel.retain(|k, _| k.0 != e);
                    }
                    rel.insert((e, x), stamp);
                    format!("(assert (e:{e} {says} {value}{place}))")
                }
            };
            log.push(write.clone());
            if let Err(error) = book.submit(&write).await {
                println!("ZZ seed {seed} refused {write}: {error:#}");
                break;
            }
            let mut w: BTreeMap<&str, Rel> = ["p", "q", "g", "f", "n", "l"]
                .into_iter()
                .map(|n| (n, facts.rel(n)))
                .collect();
            w.insert("r", closure(&w["l"]));
            let mut known = true;
            for (name, kinds, one) in [("m", &m, true), ("k", &k, false), ("v", &v, true)] {
                match elect(facts.rel(name), kinds, &w, one) {
                    Some(rel) if known => {
                        w.insert(name, rel);
                    }
                    _ => {
                        known = false;
                    }
                }
            }
            for (at, (name, says, ask)) in asks.into_iter().enumerate() {
                let mut anew = book.submit(ask).await?.0;
                anew.sort();
                if let Some(rows) = live[at].0.poll(&env).await? {
                    live[at].1 = rows.iter().map(ToString::to_string).collect();
                    live[at].1.sort();
                }
                reads += 1;
                if live[at].1 != anew {
                    stale += 1;
                    if stale < 6 {
                        println!(
                            "ZZ LIVE seed {seed} t{t} {says} m{m:?} k{k:?} v{v:?}\n  live {:?}\n  anew {anew:?}\n  {log:?}",
                            live[at].1
                        );
                    }
                }
                match w.get(name) {
                    None => ties += 1,
                    Some(rel) => {
                        let model = said(rel, says, false);
                        let got: BTreeSet<String> = anew.iter().cloned().collect();
                        if model != got {
                            wrong += 1;
                            if wrong < 6 {
                                println!(
                                    "ZZ MODEL seed {seed} t{t} {says} m{m:?} k{k:?} v{v:?}\n  model {model:?}\n  engine {got:?}\n  {log:?}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }
    println!(
        "ZZ {programs} programs from {from}: {reads} reads, {ties} left to ties, {wrong} not the model's, {stale} live differ"
    );
    Ok(())
}

/// The same facts and rules, with and without a rule that puts the relation on a cycle but gives nothing.
#[dialog_common::test]
async fn zz_cycle_or_not() -> Result<()> {
    for cycle in [false, true] {
        let mut book = Notebook::open().await?;
        let mut text = String::from("
(claim (:y/a natural) :y.d/a) (claim (:y/b natural) :y.d/b) (claim (:y/c natural) :y.d/c)
(claim (:y/f boolean) :y.d/f) (claim (:y/g boolean) :y.d/g) (claim (:y/up entity) :y.d/up) (claim (:y/v natural) :y.d/v)
(deduce {:when #{(?e :y/a ?v) (?e :y/f _)} :assert #{(?e :y/v ?v)}})
(deduce {:when #{(?e :y/c ?v) (?e :y/g _)} :assert #{(?e :y/v ?v)}})
(deduce {:when #{(?e :y/b ?v) (?e :y/f _)} :assert #{(?e :y/v ?v)}})\n");
        if cycle {
            text += "(deduce {:when #{(?e :y/up ?x) (?x :y/v ?v)} :assert #{(?e :y/v ?v)}})";
        }
        book.submit(&text).await?;
        for write in [
            "(assert (e:1 :y/a 1))",
            "(assert (e:1 :y/b 2))",
            "(assert (e:1 :y/c 1))",
            "(assert (e:1 :y/g true))",
            "(assert (e:1 :y/f true))",
        ] {
            book.submit(write).await?;
        }
        println!(
            "ZZ cycle {cycle}: {:?}",
            book.submit("(select (e:1 :y/v ?v))").await?.0
        );
    }
    Ok(())
}
