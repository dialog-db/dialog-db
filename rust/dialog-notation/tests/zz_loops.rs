//! Random programs over the entries of one keyed collection, against a
//! bottom-up evaluation written apart from the engine, and against the same
//! program over relations of their own.

use anyhow::Result;
use std::collections::{BTreeMap, BTreeSet};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const KEYS: [&str; 5] = ["a", "b", "c", "d", "e"];
const VALS: [&str; 3] = ["open", "shut", "yes"];
const WHO: usize = 4;

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % n
    }
    fn one(&mut self, of: usize) -> bool {
        self.below(of) == 0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum K {
    Named(usize),
    Bound,
}
#[derive(Clone, Copy, Debug)]
enum V {
    Var,
    Is(usize),
}
/// Whether the subject is `?p` or `?u`.
type Up = bool;
#[derive(Clone, Copy, Debug)]
enum Atom {
    Up,
    From(Up),
    Key(Up),
    Entry(Up, K, V),
    Unless(Up, K, V),
}
#[derive(Clone, Debug)]
struct Rule {
    head: (K, V),
    body: Vec<Atom>,
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Fact {
    Up(usize, usize),
    From(usize, usize),
    Key(usize, usize),
    Entry(usize, usize, usize),
}
type Rows = BTreeSet<(usize, usize, usize)>;

fn subject(up: Up) -> &'static str {
    if up { "?u" } else { "?p" }
}

/// How the entries are written: of one collection, or a relation each.
fn entry(entries: bool, star: &str, who: &str, k: K, v: &str) -> String {
    match (entries, k) {
        (true, K::Named(k)) => format!("({who} :k/s{star} {{\"{}\" {v}}})", KEYS[k]),
        (true, K::Bound) => format!("({who} :k/s{star} {{?k {v}}})"),
        (false, K::Named(k)) => format!("({who} :n/{}{star} {v})", KEYS[k]),
        (false, K::Bound) => unreachable!("expanded"),
    }
}
fn val(v: V) -> String {
    match v {
        V::Var => "?t".into(),
        V::Is(v) => format!("\"{}\"", VALS[v]),
    }
}

impl Rule {
    fn random(rng: &mut Rng, absence: bool) -> Self {
        loop {
            let key = |rng: &mut Rng| match rng.one(4) {
                true => K::Bound,
                false => K::Named(rng.below(5)),
            };
            let value = |rng: &mut Rng| match rng.one(3) {
                true => V::Is(rng.below(3)),
                false => V::Var,
            };
            let mut body = Vec::new();
            let up = !rng.one(3);
            if up {
                body.push(Atom::Up);
            }
            for _ in 0..1 + rng.below(2) {
                let at = up && !rng.one(3);
                body.push(match rng.below(6) {
                    0 => Atom::From(at),
                    1 => Atom::Key(at),
                    _ => Atom::Entry(at, key(rng), value(rng)),
                });
            }
            if absence && rng.one(3) {
                body.push(Atom::Unless(false, key(rng), value(rng)));
            }
            let rule = Rule {
                head: (key(rng), value(rng)),
                body,
            };
            if rule.safe() {
                return rule;
            }
        }
    }
    /// Every variable the head and an absence use is bound by a premise.
    fn safe(&self) -> bool {
        let (mut p, mut t, mut k) = (false, false, false);
        for atom in &self.body {
            match atom {
                Atom::Up => p = true,
                Atom::From(up) => {
                    p |= !up;
                    t = true;
                }
                Atom::Key(up) => {
                    p |= !up;
                    k = true;
                }
                Atom::Entry(up, key, v) => {
                    p |= !up;
                    k |= matches!(key, K::Bound);
                    t |= matches!(v, V::Var);
                }
                Atom::Unless(..) => {}
            }
        }
        let uses = |key: K, v: V| (k || key != K::Bound) && (t || !matches!(v, V::Var));
        let absent = self.body.iter().all(|atom| match atom {
            Atom::Unless(_, key, v) => uses(*key, *v),
            _ => true,
        });
        p && uses(self.head.0, self.head.1) && absent
    }
    fn binds_key(&self) -> bool {
        self.head.0 == K::Bound
            || self.body.iter().any(|atom| {
                matches!(
                    atom,
                    Atom::Key(_) | Atom::Entry(_, K::Bound, _) | Atom::Unless(_, K::Bound, _)
                )
            })
    }
    /// The rule for each key `?k` may be, with the key it is.
    fn grounded(&self) -> Vec<(Rule, Option<usize>)> {
        if !self.binds_key() {
            return vec![(self.clone(), None)];
        }
        let each = (0..5).map(|at| {
            let of = |k: K| match k {
                K::Bound => K::Named(at),
                named => named,
            };
            let body = self.body.iter().map(|atom| match *atom {
                Atom::Entry(up, k, v) => Atom::Entry(up, of(k), v),
                Atom::Unless(up, k, v) => Atom::Unless(up, of(k), v),
                other => other,
            });
            let rule = Rule {
                head: (of(self.head.0), self.head.1),
                body: body.collect(),
            };
            (rule, Some(at))
        });
        each.collect()
    }
    fn text(&self, entries: bool, star: &str, key: Option<usize>) -> String {
        let body: Vec<String> = (self.body.iter())
            .map(|atom| match *atom {
                Atom::Up => "(?p :r/up ?u)".to_string(),
                Atom::From(up) => format!("({} :r/from ?t)", subject(up)),
                Atom::Key(up) => match key {
                    Some(key) => format!("({} :r/key* \"{}\")", subject(up), KEYS[key]),
                    None => format!("({} :r/key* ?k)", subject(up)),
                },
                Atom::Entry(up, k, v) => entry(entries, star, subject(up), k, &val(v)),
                Atom::Unless(up, k, v) => {
                    format!("(unless {})", entry(entries, star, subject(up), k, &val(v)))
                }
            })
            .collect();
        let head = entry(entries, star, "?p", self.head.0, &val(self.head.1));
        format!("(rule (deduce {head}) {})", body.join(" "))
    }
    /// As it is submitted: a variable used once is written `_`.
    fn written(&self, entries: bool, star: &str, key: Option<usize>) -> String {
        let mut text = self.text(entries, star, key);
        for name in ["?k", "?t", "?u"] {
            if text.matches(name).count() == 1 {
                text = text.replace(name, "_");
            }
        }
        text
    }
    fn spelled(&self, entries: bool, star: &str) -> Vec<String> {
        match entries {
            true => vec![self.written(true, star, None)],
            false => (self.grounded().iter())
                .map(|(rule, key)| rule.written(false, star, *key))
                .collect(),
        }
    }
}

impl Fact {
    fn text(&self, entries: bool, star: &str) -> String {
        match self {
            Fact::Up(p, u) => format!("(p:{p} :r/up p:{u})"),
            Fact::From(p, t) => format!("(p:{p} :r/from \"{}\")", VALS[*t]),
            Fact::Key(p, k) => format!("(p:{p} :r/key* \"{}\")", KEYS[*k]),
            Fact::Entry(p, k, v) => {
                let v = format!("\"{}\"", VALS[*v]);
                entry(entries, star, &format!("p:{p}"), K::Named(*k), &v)
            }
        }
    }
}

/// What the rules conclude over `facts`, of a collection of many values:
/// bottom-up, a component of keys after the ones it reads. `None` where one
/// reads itself through an absence.
fn reference(rules: &[Rule], facts: &BTreeSet<Fact>) -> Option<Rows> {
    let rules: Vec<(Rule, Option<usize>)> = rules.iter().flat_map(Rule::grounded).collect();
    let mut reach = [[false; 5]; 5];
    for (rule, _) in &rules {
        let K::Named(head) = rule.head.0 else {
            continue;
        };
        for atom in &rule.body {
            if let Atom::Entry(_, K::Named(k), _) | Atom::Unless(_, K::Named(k), _) = atom {
                reach[head][*k] = true;
            }
        }
    }
    for via in 0..5 {
        for a in 0..5 {
            for b in 0..5 {
                reach[a][b] |= reach[a][via] && reach[via][b];
            }
        }
    }
    for (rule, _) in &rules {
        let K::Named(head) = rule.head.0 else {
            continue;
        };
        for atom in &rule.body {
            if let Atom::Unless(_, K::Named(k), _) = atom
                && reach[*k][head]
            {
                return None;
            }
        }
    }
    let mut held: Rows = BTreeSet::new();
    for fact in facts {
        if let Fact::Entry(p, k, v) = fact {
            held.insert((*p, *k, *v));
        }
    }
    // A key is settled after every key it reaches that does not reach it.
    let mut order: Vec<usize> = (0..5).collect();
    order.sort_by_key(|k| (0..5).filter(|to| reach[*k][*to]).count());
    let mut done = BTreeSet::new();
    for &first in &order {
        if done.contains(&first) {
            continue;
        }
        let part: BTreeSet<usize> = (0..5)
            .filter(|k| *k == first || reach[first][*k] && reach[*k][first])
            .collect();
        loop {
            let before = held.len();
            for (rule, key) in &rules {
                let K::Named(head) = rule.head.0 else {
                    continue;
                };
                if part.contains(&head) {
                    for p in 0..WHO {
                        for u in 0..WHO {
                            for t in 0..3 {
                                let holds = rule.body.iter().all(|atom| {
                                    let who = |up: &Up| if *up { u } else { p };
                                    let is = |v: &V| match v {
                                        V::Var => t,
                                        V::Is(v) => *v,
                                    };
                                    let named = |k: &K| match k {
                                        K::Named(k) => *k,
                                        K::Bound => unreachable!(),
                                    };
                                    match atom {
                                        Atom::Up => facts.contains(&Fact::Up(p, u)),
                                        Atom::From(up) => facts.contains(&Fact::From(who(up), t)),
                                        Atom::Key(up) => {
                                            facts.contains(&Fact::Key(who(up), key.unwrap()))
                                        }
                                        Atom::Entry(up, k, v) => {
                                            held.contains(&(who(up), named(k), is(v)))
                                        }
                                        Atom::Unless(up, k, v) => {
                                            !held.contains(&(who(up), named(k), is(v)))
                                        }
                                    }
                                });
                                if holds {
                                    let v = match rule.head.1 {
                                        V::Var => t,
                                        V::Is(v) => v,
                                    };
                                    held.insert((p, head, v));
                                }
                            }
                        }
                    }
                }
            }
            if held.len() == before {
                break;
            }
        }
        done.extend(part);
    }
    Some(held)
}

const SHARED: &str = "(concept :r/up :the app.r/up :as entity) (concept :r/from :the app.r/from :as text)
 (concept :r/key :the app.r/key :as text) (concept :rule/quarantined :the dialog.rule/quarantined :as entity)
 (concept :rule/error :the dialog.rule/error :as text)";

async fn opened(entries: bool) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let own = match entries {
        true => "(concept :k/s :the app.ks :as {text text})".to_string(),
        false => KEYS
            .map(|key| format!("(concept :n/{key} :the app.n/{key} :as text)"))
            .join(" "),
    };
    notebook.submit(&format!("{own} {SHARED}")).await?;
    Ok(notebook)
}

/// A row as a subject, a key and a value; `key` where the row says none.
fn parsed(row: &str, key: Option<usize>, value: Option<usize>) -> (usize, usize, usize) {
    let at = row.find("p:").expect("a subject") + 2;
    let who = row[at..at + 1].parse().expect("a digit");
    let texts: Vec<&str> = row.split('"').skip(1).step_by(2).collect();
    let k = key.unwrap_or_else(|| {
        (KEYS.iter().position(|k| texts.contains(k))).unwrap_or_else(|| panic!("no key: {row}"))
    });
    let v = value.unwrap_or_else(|| {
        (VALS.iter().position(|v| texts.contains(v))).unwrap_or_else(|| panic!("no value: {row}"))
    });
    (who, k, v)
}

/// What each way to ask answers, by its name.
async fn asked(
    notebook: &mut Notebook,
    entries: bool,
    star: &str,
) -> Result<BTreeMap<&'static str, Rows>> {
    let mut found: BTreeMap<&'static str, Rows> = BTreeMap::new();
    for k in 0..5 {
        let select = format!("(select {})", entry(entries, star, "?p", K::Named(k), "?t"));
        let rows = notebook.submit(&select).await?.0;
        let named = found.entry("named").or_default();
        named.extend(rows.iter().map(|row| parsed(row, Some(k), None)));
    }
    if entries {
        let select = format!("(select {})", entry(true, star, "?p", K::Bound, "?t"));
        let rows = notebook.submit(&select).await?.0;
        let whole = rows.iter().map(|row| parsed(row, None, None)).collect();
        found.insert("whole", whole);
        for p in 0..WHO {
            let select = format!(
                "(select {})",
                entry(true, star, &format!("p:{p}"), K::Bound, "?t")
            );
            let rows = notebook.submit(&select).await?.0;
            let of = found.entry("whole of one").or_default();
            of.extend(rows.iter().map(|row| parsed(row, None, None)));
        }
        for v in 0..3 {
            let text = format!("\"{}\"", VALS[v]);
            let select = format!("(select {})", entry(true, star, "?p", K::Bound, &text));
            let rows = notebook.submit(&select).await?.0;
            let of = found.entry("whole by value").or_default();
            of.extend(rows.iter().map(|row| parsed(row, None, Some(v))));
        }
        for v in 0..3 {
            for k in 0..5 {
                let text = format!("\"{}\"", VALS[v]);
                let select = format!("(select {})", entry(true, star, "?p", K::Named(k), &text));
                let rows = notebook.submit(&select).await?.0;
                let of = found.entry("named by value").or_default();
                of.extend(rows.iter().map(|row| parsed(row, Some(k), Some(v))));
            }
        }
    }
    Ok(found)
}

async fn aside(notebook: &mut Notebook) -> Result<usize> {
    let rows = notebook
        .submit("(select (?r :rule/quarantined* ?c))")
        .await?;
    Ok(rows.0.len())
}

#[tokio::test(flavor = "multi_thread")]
async fn zz_loops_of_entries() -> Result<()> {
    let env = |name: &str, or: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(or)
    };
    let (from, to) = (env("ZZ_FROM", 1), env("ZZ_TO", 200));
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut count = |what: String| *counts.entry(what).or_default() += 1;
    for seed in from..=to {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        for _ in 0..5 {
            rng.below(2);
        }
        let star = if seed % 2 == 0 { "*" } else { "" };
        let absence = seed % 3 == 0;
        let rules: Vec<Rule> = (0..2 + rng.below(4))
            .map(|_| Rule::random(&mut rng, absence))
            .collect();
        let mut facts: BTreeSet<Fact> = BTreeSet::new();
        // One parent and one origin each, as those relations hold one value.
        for p in 0..WHO {
            if !rng.one(4) {
                facts.insert(Fact::Up(p, rng.below(WHO)));
            }
            if rng.one(2) {
                facts.insert(Fact::From(p, rng.below(3)));
            }
            if rng.one(2) {
                facts.insert(Fact::Key(p, rng.below(5)));
            }
        }
        for _ in 0..2 + rng.below(4) {
            let (p, k) = (rng.below(WHO), rng.below(5));
            // One stored value an entry, so that which stands is not a matter
            // of the order of writes.
            if !facts
                .iter()
                .any(|f| matches!(f, Fact::Entry(a, b, _) if (*a, *b) == (p, k)))
            {
                facts.insert(Fact::Entry(p, k, rng.below(3)));
            }
        }
        let mut entries = opened(true).await?;
        let mut turned = opened(true).await?;
        let mut relations = opened(false).await?;
        let said = |rules: &[Rule]| {
            let text: Vec<String> = rules
                .iter()
                .map(|rule| rule.written(true, star, None))
                .collect();
            text.join("\n   ")
        };
        for fact in &facts {
            for (book, own) in [
                (&mut entries, true),
                (&mut turned, true),
                (&mut relations, false),
            ] {
                book.submit(&format!("(assert {})", fact.text(own, star)))
                    .await?;
            }
        }
        let mut queries = Vec::new();
        for k in [K::Bound, K::Named(0), K::Named(1), K::Named(2)] {
            let select = format!("(select {})", entry(true, star, "?p", k, "?t"));
            queries.push(entries.select(&select)?);
        }
        let mut kept = Vec::new();
        for query in &queries {
            let mut subscription = entries.branch.subscribe(query.select.clone());
            subscription.poll(&entries.operator).await?;
            kept.push(subscription);
        }
        let mut refused = false;
        for at in 0..rules.len() {
            for (book, own, rule) in [
                (&mut entries, true, &rules[at]),
                (&mut turned, true, &rules[rules.len() - 1 - at]),
                (&mut relations, false, &rules[at]),
            ] {
                for text in rule.spelled(own, star) {
                    if let Err(error) = book.submit(&text).await {
                        refused = true;
                        if own {
                            println!("ZZ REFUSED seed {seed} {text}: {error:#}");
                        }
                    }
                }
            }
        }
        if refused {
            count("refused".into());
            continue;
        }
        let changes: Vec<Option<(bool, Fact)>> = {
            let gone = facts.iter().nth(rng.below(facts.len())).cloned();
            let free = (0..WHO * 5)
                .map(|at| (at % WHO, at / WHO))
                .filter(|(p, k)| {
                    !(facts.iter()).any(|f| matches!(f, Fact::Entry(a, b, _) if a == p && b == k))
                })
                .nth(rng.below(8));
            let new = free.map(|(p, k)| (true, Fact::Entry(p, k, rng.below(3))));
            vec![None, gone.map(|fact| (false, fact)), new]
        };
        let mut wrong = false;
        for change in changes {
            if let Some((adds, fact)) = &change {
                let word = if *adds { "assert" } else { "retract" };
                for (book, own) in [
                    (&mut entries, true),
                    (&mut turned, true),
                    (&mut relations, false),
                ] {
                    book.submit(&format!("({word} {})", fact.text(own, star)))
                        .await?;
                }
                match adds {
                    true => facts.insert(fact.clone()),
                    false => facts.remove(fact),
                };
            }
            let found = asked(&mut entries, true, star).await?;
            let other = asked(&mut turned, true, star).await?;
            let own = asked(&mut relations, false, star).await?;
            let (left, others, owns) = (
                aside(&mut entries).await?,
                aside(&mut turned).await?,
                aside(&mut relations).await?,
            );
            let expected = match star {
                "*" => reference(&rules, &facts),
                _ => None,
            };
            let named = &found["named"];
            let mut say = |what: &str, a: &Rows, b: &Rows| {
                if a != b {
                    wrong = true;
                    println!(
                        "ZZ WRONG {what} seed {seed} change {change:?} aside {left}/{others}/{owns}\n   \
                         {}\n   facts {facts:?}\n   more {:?}\n   less {:?}",
                        said(&rules),
                        a.difference(b).collect::<Vec<_>>(),
                        b.difference(a).collect::<Vec<_>>()
                    );
                }
            };
            for (way, rows) in &found {
                say(way, rows, named);
            }
            if left == others && left == 0 {
                say("turned", &other["named"], named);
            }
            if left == 0 && owns == 0 {
                say("relations", named, &own["named"]);
                if let Some(expected) = &expected {
                    say("reference", named, expected);
                }
            }
            for (at, (query, kept)) in queries.iter().zip(&mut kept).enumerate() {
                kept.poll(&entries.operator).await?;
                let mut afresh = entries.branch.subscribe(query.select.clone());
                afresh.poll(&entries.operator).await?;
                // What a row says, and not how what it stands on is held.
                let rows = |rows: Vec<String>| {
                    let said = |row: String| match row.find("claims:") {
                        Some(at) => row[..at].to_string(),
                        None => row,
                    };
                    rows.into_iter().map(said).collect::<BTreeSet<_>>()
                };
                let live = rows(
                    kept.results()
                        .iter()
                        .map(|row| format!("{row:?}"))
                        .collect(),
                );
                let new = rows(
                    afresh
                        .results()
                        .iter()
                        .map(|row| format!("{row:?}"))
                        .collect(),
                );
                if live != new {
                    wrong = true;
                    println!(
                        "ZZ LIVE query {at} seed {seed} change {change:?}\n   {}\n   facts {facts:?}\n   live {live:?}\n   new {new:?}",
                        said(&rules)
                    );
                }
            }
            count("checks".into());
            if left != others {
                count("aside by order".into());
                println!("ZZ ORDER seed {seed} {left} {others}\n   {}", said(&rules));
            }
            if left == 0 && owns == 0 {
                count("both whole".into());
                count(format!("against reference {}", expected.is_some()));
            } else {
                count(format!("aside entries {} relations {}", left > 0, owns > 0));
            }
            if left > 0 && owns == 0 {
                println!(
                    "ZZ COARSER seed {seed} change {change:?} {left}\n   {}\n   facts {facts:?}\n   why {:?}\n   same rows {}",
                    said(&rules),
                    entries.submit("(select (?r :rule/error* ?c))").await?.0,
                    named == &own["named"]
                );
            }
            if left > 0 && expected.is_some() {
                count("aside though stratified by key".into());
            }
            if left == 0 && star == "*" && expected.is_none() {
                println!(
                    "ZZ LOOSE seed {seed}: nothing aside, though unstratified\n   {}",
                    said(&rules)
                );
                count("nothing aside though unstratified".into());
            }
            if named.len()
                > facts
                    .iter()
                    .filter(|f| matches!(f, Fact::Entry(..)))
                    .count()
            {
                count("derives".into());
            }
        }
        if wrong {
            count("wrong programs".into());
        }
    }
    println!("ZZ SUM {counts:?}");
    Ok(())
}

/// One rule that turns a value into another at whatever key, of a relation
/// of one value: what each way to ask answers, before any other did.
#[tokio::test(flavor = "multi_thread")]
async fn zz_turns_its_own_value() -> Result<()> {
    let asks = [
        "(select (?p :k/s {?k ?t}))",
        "(select (p:1 :k/s {?k ?t}))",
        "(select (?p :k/s {?k \"yes\"}))",
        "(select (?p :k/s {?k \"open\"}))",
        "(select (?p :k/s {\"c\" ?t}))",
        "(select (?p :k/s {\"c\" \"yes\"}))",
        "(select (?p :k/s {\"c\" \"open\"}))",
    ];
    for (name, rule) in [
        ("any", "(rule (deduce (?p :k/s {?k \"yes\"})) (?p :k/s {?k \"open\"}))"),
        ("named", "(rule (deduce (?p :k/s {\"c\" \"yes\"})) (?p :k/s {\"c\" \"open\"}))"),
        ("relation", "(rule (deduce (?p :n/c \"yes\")) (?p :n/c \"open\"))"),
    ] {
        for fact_last in [false, true] {
            for first in 0..asks.len() {
                let own = name != "relation";
                let mut book = opened(own).await?;
                let fact = match own {
                    true => "(assert (p:1 :k/s {\"c\" \"open\"}))",
                    false => "(assert (p:1 :n/c \"open\"))",
                };
                match fact_last {
                    true => {
                        book.submit(rule).await?;
                        book.submit(fact).await?;
                    }
                    false => {
                        book.submit(fact).await?;
                        book.submit(rule).await?;
                    }
                }
                if !own {
                    if first == 0 {
                        let rows = book.submit("(select (?p :n/c ?t))").await?;
                        println!("ZZ TURN {name} fact last {fact_last}: {rows:?} aside {}", aside(&mut book).await?);
                    }
                    continue;
                }
                let one = book.submit(asks[first]).await?;
                let after = aside(&mut book).await?;
                let two = book.submit(asks[first]).await?.0;
                println!("ZZ TURN {name} fact last {fact_last} {}: {:?} said {} aside {after} again {two:?}", asks[first], one.0, one.1.len());
            }
        }
    }
    Ok(())
}
