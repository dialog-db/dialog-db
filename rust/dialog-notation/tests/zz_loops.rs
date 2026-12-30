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
        (
            "any",
            "(rule (deduce (?p :k/s {?k \"yes\"})) (?p :k/s {?k \"open\"}))",
        ),
        (
            "named",
            "(rule (deduce (?p :k/s {\"c\" \"yes\"})) (?p :k/s {\"c\" \"open\"}))",
        ),
        (
            "relation",
            "(rule (deduce (?p :n/c \"yes\")) (?p :n/c \"open\"))",
        ),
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
                        println!(
                            "ZZ TURN {name} fact last {fact_last}: {rows:?} aside {}",
                            aside(&mut book).await?
                        );
                    }
                    continue;
                }
                let one = book.submit(asks[first]).await?;
                let after = aside(&mut book).await?;
                let two = book.submit(asks[first]).await?.0;
                println!(
                    "ZZ TURN {name} fact last {fact_last} {}: {:?} said {} aside {after} again {two:?}",
                    asks[first],
                    one.0,
                    one.1.len()
                );
            }
        }
    }
    Ok(())
}

/// The candidates of each entry, `over` being those that may hold: an entry
/// read by one of one value stands where nothing in `over` competes with it,
/// and an absence holds where nothing in `over` could stand.
fn least(rules: &[(Rule, Option<usize>)], facts: &BTreeSet<Fact>, over: &Rows, one: bool) -> Rows {
    let stored = |p: usize, k: usize| {
        facts.iter().find_map(|fact| match fact {
            Fact::Entry(a, b, v) if (*a, *b) == (p, k) => Some(*v),
            _ => None,
        })
    };
    let stands = |held: &Rows, beside: &Rows, p: usize, k: usize, v: usize| {
        held.contains(&(p, k, v))
            && (!one
                || match stored(p, k) {
                    Some(own) => own == v,
                    None => (0..3).all(|w| w == v || !beside.contains(&(p, k, w))),
                })
    };
    let mut held: Rows = BTreeSet::new();
    for fact in facts {
        if let Fact::Entry(p, k, v) = fact {
            held.insert((*p, *k, *v));
        }
    }
    loop {
        let before = held.len();
        for (rule, key) in rules {
            let K::Named(head) = rule.head.0 else {
                continue;
            };
            for p in 0..WHO {
                for u in 0..WHO {
                    for t in 0..3 {
                        let holds = rule.body.iter().all(|atom| {
                            let who = |up: &Up| if *up { u } else { p };
                            let is = |v: &V| if let V::Is(v) = v { *v } else { t };
                            let named = |k: &K| match k {
                                K::Named(k) => *k,
                                K::Bound => unreachable!(),
                            };
                            match atom {
                                Atom::Up => facts.contains(&Fact::Up(p, u)),
                                Atom::From(up) => facts.contains(&Fact::From(who(up), t)),
                                Atom::Key(up) => facts.contains(&Fact::Key(who(up), key.unwrap())),
                                Atom::Entry(up, k, v) => {
                                    stands(&held, over, who(up), named(k), is(v))
                                }
                                // Nothing that may hold may stand there either.
                                Atom::Unless(up, k, v) => {
                                    !stands(over, &BTreeSet::new(), who(up), named(k), is(v))
                                }
                            }
                        });
                        if holds {
                            let v = if let V::Is(v) = rule.head.1 { v } else { t };
                            held.insert((p, head, v));
                        }
                    }
                }
            }
        }
        if held.len() == before {
            return held;
        }
    }
}

/// The rows that hold whatever order rules are run in, those that may, and
/// whether two rules conclude different values of one entry (well-founded).
fn founded(rules: &[Rule], facts: &BTreeSet<Fact>, one: bool) -> (Rows, Rows, bool) {
    let rules: Vec<(Rule, Option<usize>)> = rules.iter().flat_map(Rule::grounded).collect();
    let mut lower: Rows = BTreeSet::new();
    let mut upper;
    loop {
        upper = least(&rules, facts, &lower, one);
        let next = least(&rules, facts, &upper, one);
        if next == lower {
            break;
        }
        lower = next;
    }
    let stored: BTreeMap<(usize, usize), usize> = (facts.iter())
        .filter_map(|fact| match fact {
            Fact::Entry(p, k, v) => Some(((*p, *k), *v)),
            _ => None,
        })
        .collect();
    if !one {
        return (lower, upper, false);
    }
    let of = |rows: &Rows, p: usize, k: usize| {
        rows.iter().filter(|(a, b, _)| (*a, *b) == (p, k)).count()
    };
    let tie = lower
        .iter()
        .any(|(p, k, _)| !stored.contains_key(&(*p, *k)) && of(&lower, *p, *k) > 1);
    let shown = |rows: &Rows, beside: &Rows| -> Rows {
        rows.iter()
            .filter(|(p, k, v)| match stored.get(&(*p, *k)) {
                Some(own) => own == v,
                None => of(beside, *p, *k) == 1,
            })
            .copied()
            .collect()
    };
    let sure = shown(&lower, &upper);
    let may = upper
        .iter()
        .filter(|(p, k, v)| stored.get(&(*p, *k)).is_none_or(|own| own == v))
        .copied()
        .collect();
    (sure, may, tie)
}

/// The program `seed` of [`zz_kept_answers`]: rules of three keys, and facts.
fn few_keys(seed: u64) -> (&'static str, Vec<Rule>, BTreeSet<Fact>) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    for _ in 0..5 {
        rng.below(2);
    }
    let star = if seed % 3 == 0 { "*" } else { "" };
    let few = |k: K| match k {
        K::Named(k) => K::Named(k % 3),
        k => k,
    };
    let rules: Vec<Rule> = (0..2 + rng.below(3))
        .map(|_| Rule::random(&mut rng, true))
        .map(|rule| Rule {
            head: (few(rule.head.0), rule.head.1),
            body: (rule.body.iter())
                .map(|atom| match *atom {
                    Atom::Entry(up, k, v) => Atom::Entry(up, few(k), v),
                    Atom::Unless(up, k, v) => Atom::Unless(up, few(k), v),
                    other => other,
                })
                .collect(),
        })
        .collect();
    let mut facts: BTreeSet<Fact> = BTreeSet::new();
    for p in 0..WHO {
        if p > 0 && !rng.one(4) {
            facts.insert(Fact::Up(p, rng.below(p)));
        }
        if rng.one(2) {
            facts.insert(Fact::From(p, rng.below(3)));
        }
        if rng.one(2) {
            facts.insert(Fact::Key(p, rng.below(3)));
        }
    }
    let mut taken = BTreeSet::new();
    for _ in 0..2 + rng.below(4) {
        let (p, k, v) = (rng.below(WHO), rng.below(3), rng.below(3));
        if taken.insert((p, k)) {
            facts.insert(Fact::Entry(p, k, v));
        }
    }
    (star, rules, facts)
}

/// What entries answer beside what holds in any order: a line a program and
/// change, to compare two versions by.
#[tokio::test(flavor = "multi_thread")]
async fn zz_kept_answers() -> Result<()> {
    let Ok(list) = std::env::var("ZZ_LIST") else {
        return Ok(());
    };
    let env = |name: &str, or: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(or)
    };
    let mut out = String::new();
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for seed in env("ZZ_FROM", 1)..=env("ZZ_TO", 200) {
        let (star, rules, facts) = few_keys(seed);
        let mut book = opened(true).await?;
        for fact in &facts {
            book.submit(&format!("(assert {})", fact.text(true, star)))
                .await?;
        }
        let texts: Vec<String> = rules
            .iter()
            .map(|rule| rule.written(true, star, None))
            .collect();
        let mut held = Vec::new();
        let mut said = "all".to_string();
        for (rule, text) in rules.iter().zip(&texts) {
            match book.submit(text).await {
                Ok(_) => held.push(rule.clone()),
                Err(_) => said = "refused".into(),
            }
        }
        let mut rows: Rows = BTreeSet::new();
        for k in 0..5 {
            let select = format!("(select {})", entry(true, star, "?p", K::Named(k), "?t"));
            let found = book.submit(&select).await?.0;
            rows.extend(found.iter().map(|row| parsed(row, Some(k), None)));
        }
        let left = aside(&mut book).await?;
        let (sure, may, tie) = founded(&held, &facts, star.is_empty());
        let lost: Vec<_> = sure.difference(&rows).collect();
        let wrong: Vec<_> = rows.difference(&may).collect();
        *counts
            .entry(if tie { "tie" } else { "judged" })
            .or_default() += 1;
        if !tie {
            for (name, is) in [
                ("aside", left > 0),
                ("lost", !lost.is_empty()),
                ("wrong", !wrong.is_empty()),
                ("lost, none aside", !lost.is_empty() && left == 0),
            ] {
                *counts.entry(name).or_default() += usize::from(is);
            }
        }
        out += &format!(
            "{seed}\t{said}\t{tie}\t{left}\t{lost:?}\t{wrong:?}\t{rows:?}\t{sure:?}\t{}\t{facts:?}\n",
            texts.join(" ")
        );
    }
    std::fs::write(list, out)?;
    println!("ZZ KEPT {counts:?}");
    Ok(())
}

/// Loops of two entries of which one is decided by a value of the other, as
/// entries and as relations: what each entry answers, and how many rules are
/// set aside.
#[tokio::test(flavor = "multi_thread")]
async fn zz_decides() -> Result<()> {
    let programs: &[(&str, &[&str], &[&str])] = &[
        (
            "theirs",
            &["(p:1 @a \"open\")", "(p:1 @c \"shut\")"],
            &[
                "(rule (deduce (?p @a ?t)) (?p @b ?t))",
                "(rule (deduce (?p @b \"yes\")) (?p @a \"open\"))",
            ],
        ),
        (
            "theirs, turned",
            &["(p:1 @a \"open\")", "(p:1 @c \"shut\")"],
            &[
                "(rule (deduce (?p @b \"yes\")) (?p @a \"open\"))",
                "(rule (deduce (?p @a ?t)) (?p @b ?t))",
            ],
        ),
        (
            "nothing stored",
            &["(p:1 @c \"open\")"],
            &[
                "(rule (deduce (?p @a ?t)) (?p @c ?t))",
                "(rule (deduce (?p @b \"yes\")) (?p @a \"open\"))",
                "(rule (deduce (?p @a ?t)) (?p @b ?t))",
            ],
        ),
        (
            "of the parent",
            &["(p:1 @a \"open\")", "(p:2 :r/up p:1)", "(p:3 :r/up p:2)"],
            &[
                "(rule (deduce (?p @b \"yes\")) (?p :r/up ?u) (?u @a \"open\"))",
                "(rule (deduce (?p @a \"open\")) (?p @b \"yes\"))",
            ],
        ),
        (
            "both named",
            &["(p:1 @a \"open\")", "(p:2 @b \"yes\")"],
            &[
                "(rule (deduce (?p @b \"yes\")) (?p @a \"open\"))",
                "(rule (deduce (?p @a \"open\")) (?p @b \"yes\"))",
            ],
        ),
        (
            "a value handed on",
            &["(p:1 @a \"open\")", "(p:2 @b \"yes\")"],
            &[
                "(rule (deduce (?p @b ?t)) (?p @a ?t))",
                "(rule (deduce (?p @a ?t)) (?p @b ?t))",
            ],
        ),
        (
            "unless",
            &["(p:1 @a \"open\")", "(p:2 @c \"open\")"],
            &[
                "(rule (deduce (?p @b \"yes\")) (?p @c ?t) (unless (?p @a ?t)))",
                "(rule (deduce (?p @c ?t)) (?p @b ?t))",
            ],
        ),
        (
            "status of a task",
            &["(p:1 @a \"open\")", "(p:2 @a \"shut\")", "(p:3 :r/up p:1)"],
            &[
                "(rule (deduce (?p @b \"shut\")) (?p @a \"open\"))",
                "(rule (deduce (?p @a \"shut\")) (?p :r/up ?u) (?u @b \"shut\"))",
            ],
        ),
    ];
    for (name, facts, rules) in programs {
        for star in ["", "*"] {
            for entries in [true, false] {
                let spelled = |form: &str| {
                    KEYS.iter().fold(form.to_string(), |form, key| {
                        let mut out = String::new();
                        let mut rest = form.as_str();
                        let mark = format!("@{key} ");
                        while let Some(at) = rest.find(&mark) {
                            out += &rest[..at];
                            rest = &rest[at + mark.len()..];
                            let end = rest.find(')').expect("closed");
                            out += &match entries {
                                true => format!(":k/s{star} {{\"{key}\" {}}}", &rest[..end]),
                                false => format!(":n/{key}{star} {}", &rest[..end]),
                            };
                            rest = &rest[end..];
                        }
                        out + rest
                    })
                };
                let mut book = opened(entries).await?;
                for fact in *facts {
                    book.submit(&spelled(&format!("(assert {fact})"))).await?;
                }
                let mut refused = 0;
                for rule in *rules {
                    refused += usize::from(book.submit(&spelled(rule)).await.is_err());
                }
                let mut rows = Vec::new();
                for (k, key) in KEYS.iter().enumerate() {
                    let select =
                        format!("(select {})", entry(entries, star, "?p", K::Named(k), "?t"));
                    let found = book.submit(&select).await?.0;
                    rows.extend(found.iter().map(|row| {
                        let (p, _, v) = parsed(row, Some(k), None);
                        format!("p{p} {key} {}", VALS[v])
                    }));
                }
                rows.sort();
                println!(
                    "ZZ DEC {name}{star} entries {entries}: refused {refused} aside {} {rows:?}",
                    aside(&mut book).await?
                );
            }
        }
    }
    Ok(())
}

/// The programs `ZZ_SEEDS` of [`zz_kept_answers`] as entries and as a relation
/// for each: what they answer, and why a rule is set aside.
#[tokio::test(flavor = "multi_thread")]
async fn zz_beside_relations() -> Result<()> {
    let Ok(list) = std::env::var("ZZ_PROGRAMS") else {
        return Ok(());
    };
    for line in std::fs::read_to_string(list)?.lines() {
        let seed: u64 = line.trim().parse()?;
        let (star, rules, facts) = few_keys(seed);
        for entries in [true, false] {
            let mut book = opened(entries).await?;
            for fact in &facts {
                book.submit(&format!("(assert {})", fact.text(entries, star)))
                    .await?;
            }
            for rule in &rules {
                for text in rule.spelled(entries, star) {
                    if book.submit(&text).await.is_err() {
                        println!("ZZ REL {seed} refused {text}");
                    }
                }
            }
            let mut rows: Rows = BTreeSet::new();
            for k in 0..5 {
                let select = format!("(select {})", entry(entries, star, "?p", K::Named(k), "?t"));
                let found = book.submit(&select).await?.0;
                rows.extend(found.iter().map(|row| parsed(row, Some(k), None)));
            }
            println!(
                "ZZ REL {seed} entries {entries} aside {} {rows:?}",
                aside(&mut book).await?
            );
        }
    }
    Ok(())
}

/// A rule that decides on a one-valued read of its own relation: what it is
/// reported as, and what the same answers with another spelling.
#[tokio::test(flavor = "multi_thread")]
async fn zz_decides_reason() -> Result<()> {
    for (name, rules) in [
        ("one value", vec!["(rule (deduce (?p :x/ok \"yes\")) (?p :x/up ?u) (?u :x/ok \"yes\"))"]),
        ("every value", vec!["(rule (deduce (?p :x/ok \"yes\")) (?p :x/up ?u) (?u :x/ok* \"yes\"))"]),
        ("another relation", vec!["(rule (deduce (?p :x/given ?v)) (?p :x/ok ?v))", "(rule (deduce (?p :x/given \"yes\")) (?p :x/up ?u) (?u :x/given* \"yes\"))"]),
        ("effect", vec!["(rule (induce (?p :x/ok \"yes\")) (?p :x/up ?u) (?u :x/ok \"yes\"))"]),
        ("passed along", vec!["(rule (deduce (?p :x/ok ?v)) (?p :x/up ?u) (?u :x/ok ?v))"]),
    ] {
        let mut book = opened(false).await?;
        book.submit("(concept :x/up :the app.x/up :as entity) (concept :x/ok :the app.x/ok :as text) (concept :x/given :the app.x/given :as text) (concept :rule/quarantined :the dialog.rule/quarantined :as entity) (concept :rule/invalid :the dialog.rule/invalid :as any)").await?;
        for fact in ["(assert (p:1 :x/up p:0))", "(assert (p:2 :x/up p:1))", "(assert (p:0 :x/ok \"yes\"))"] {
            book.submit(fact).await?;
        }
        for rule in rules {
            println!("ZZW {name}: {rule} {:?}", book.submit(rule).await.map(|_| "saved").map_err(|e| e.to_string()));
        }
        for select in ["(select (?p :x/ok ?v))", "(select (?p :x/given ?v))", "(select (?r :rule/quarantined* ?e))", "(select (?r :rule/invalid ?e))"] {
            println!("ZZW   {select} {:?}", book.submit(select).await.map(|found| found.0).map_err(|e| e.to_string()));
        }
    }
    Ok(())
}
