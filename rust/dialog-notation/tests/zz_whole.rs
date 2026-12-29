use anyhow::{Context, Result};
#[path = "support/session.rs"]
mod session;
use session::Notebook;
use std::collections::BTreeMap;

struct R(u64);
impl R {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % n as u64) as usize
    }
}
const KINDS: [&str; 9] = [
    "any", "text", "natural", "integer", "float", "keyword", "[:a :b]", "entity", "boolean",
];
const VALUES: [&str; 12] = [
    "1", "2.0", "2.5", "-3", "-4.0", "\"t\"", ":a", ":z", "true", "{:n 1}", "[1 2]", "#{1}",
];

fn value(r: &mut R) -> String {
    match r.below(12) {
        0 => VALUES[r.below(12)].into(),
        1 => "{}".into(),
        _ => {
            let mut said = String::from("{");
            if r.below(8) > 0 {
                said += &format!(":x {} ", VALUES[r.below(12)]);
            }
            if r.below(3) > 0 {
                said += &format!(":y {} ", VALUES[r.below(12)]);
            }
            if r.below(4) == 0 {
                said += ":zz 9 ";
            }
            said + "}"
        }
    }
}

async fn ask(n: &mut Notebook, q: &str) -> Result<Vec<String>> {
    let (rows, refused) = n.submitted(q).await.with_context(|| q.to_string())?;
    anyhow::ensure!(refused.is_empty(), "{q}: {refused:?}");
    Ok(rows)
}
fn subjects(rows: &[String]) -> Vec<String> {
    let mut found: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            let at = row.find("s:")?;
            Some(row[at..].split([' ', ')']).next()?.to_string())
        })
        .collect();
    found.sort();
    found
}
fn uniq(mut rows: Vec<String>) -> Vec<String> {
    rows.dedup();
    rows
}

#[tokio::test]
async fn zz_whole() -> Result<()> {
    let seeds: u64 = std::env::var("SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(20);
    let from: u64 = std::env::var("FROM")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let mut differ: BTreeMap<String, (usize, String)> = BTreeMap::new();
    let mut total = 0usize;
    for seed in from..from + seeds {
        for many in [true, false] {
            let mut r = R(seed * 7919 + 11);
            let (kx, ky) = (KINDS[r.below(9)], KINDS[r.below(9)]);
            let opt = r.below(2) == 0;
            let kind = if opt {
                format!("{{:x {kx} :y (option {ky})}}")
            } else {
                format!("{{:x {kx} :y {ky}}}")
            };
            let pat = if opt {
                "{:x ?x :y (option ?y)}"
            } else {
                "{:x ?x :y ?y}"
            };
            let blank = if opt {
                "{:x _ :y (option _)}"
            } else {
                "{:x _ :y _}"
            };
            let star = if many { "*" } else { "" };
            let mut n = Notebook::open().await?;
            let claims = format!("(concept :g/t :the x.g/t :as {kind}) (concept :g/any :the x.g/t :as any)
                (concept :g/s :the x.g/s :as natural)
                (concept :o/w :the x.o/w :as any) (concept :o/m :the x.o/m :as any) (concept :o/o :the x.o/o :as any)
                (concept :o/e :the x.o/e :as any) (concept :o/f :the x.o/f :as any)
                (concept :o/n :the x.o/n :as {kind}) (concept :o/na :the x.o/n :as any)
                (concept :o/u :the x.o/u :as natural) (concept :o/v :the x.o/v :as natural)");
            ask(&mut n, &claims).await?;
            let rules = [
                format!("(rule (deduce (?s :o/w* ?v)) (?s :g/t{star} ?v))"),
                format!("(rule (deduce (?s :o/m* 1)) (?s :g/t{star} {pat}))"),
                format!("(rule (deduce (?s :o/u 1)) (?s :g/s _) (unless (?s :g/t _)))"),
                format!("(rule (deduce (?s :o/v 1)) (?s :g/s _) (unless (?s :g/t {blank})))"),
                format!(
                    "(rule (?s :g/t{star} ?v) @name :app.z/e (unless (?s :o/e* ?v)) (assert (?s :o/e* ?v)))"
                ),
                format!(
                    "(rule (?s :g/t{star} {pat}) @name :app.z/f (unless (?s :o/f* 1)) (assert (?s :o/f* 1)))"
                ),
                format!("(rule (deduce (?s :o/n* ?v)) (?s :g/any{star} ?v))"),
            ];
            let mut on = vec![];
            for (at, rule) in rules.iter().enumerate() {
                if at == 3 && opt {
                    on.push(false);
                    continue;
                }
                match ask(&mut n, rule).await {
                    Ok(_) => on.push(true),
                    Err(e) => {
                        on.push(false);
                        let e = differ
                            .entry(format!(
                                "refused {}",
                                rule.split(")) ").next().unwrap_or("")
                            ))
                            .or_insert((0, format!("{kind} {rule}: {e:#}")));
                        e.0 += 1;
                    }
                }
            }
            let mut stored: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for s in 0..30 {
                for _ in 0..=r.below(3) {
                    let v = value(&mut r);
                    ask(
                        &mut n,
                        &format!("(assert (s:{s} :g/any* {v})) (assert (s:{s} :g/s {s}))"),
                    )
                    .await?;
                    stored.entry(format!("s:{s}")).or_default().push(v);
                }
            }
            let whole = ask(&mut n, &format!("(select (?s :g/t{star} ?v))")).await?;
            let mut views: Vec<(&str, Vec<String>)> = vec![];
            views.push(("whole", uniq(subjects(&whole))));
            views.push((
                "members",
                uniq(subjects(
                    &ask(&mut n, &format!("(select (?s :g/t{star} {pat}))")).await?,
                )),
            ));
            views.push((
                "blank",
                uniq(subjects(
                    &ask(&mut n, &format!("(select (?s :g/t{star} _))")).await?,
                )),
            ));
            if on[0] {
                views.push((
                    "rule whole",
                    uniq(subjects(&ask(&mut n, "(select (?s :o/w* ?v))").await?)),
                ));
            }
            if on[1] {
                views.push((
                    "rule members",
                    uniq(subjects(&ask(&mut n, "(select (?s :o/m* ?v))").await?)),
                ));
            }
            if on[4] {
                views.push((
                    "effect whole",
                    uniq(subjects(&ask(&mut n, "(select (?s :o/e* ?v))").await?)),
                ));
            }
            if on[5] && many {
                views.push((
                    "effect members",
                    uniq(subjects(&ask(&mut n, "(select (?s :o/f* ?v))").await?)),
                ));
            }
            let all: Vec<String> = stored.keys().cloned().collect::<Vec<_>>();
            let not = |held: Vec<String>| {
                let mut k: Vec<String> =
                    all.iter().filter(|s| !held.contains(s)).cloned().collect();
                k.sort();
                k
            };
            views.push((
                "unless blank",
                not(uniq(subjects(
                    &ask(&mut n, "(select (?s :g/s _) (unless (?s :g/t _)))").await?,
                ))),
            ));
            if !opt {
                views.push((
                    "unless members",
                    not(uniq(subjects(
                        &ask(
                            &mut n,
                            &format!("(select (?s :g/s _) (unless (?s :g/t {blank})))"),
                        )
                        .await?,
                    ))),
                ));
            }
            if on[2] {
                views.push((
                    "rule unless blank",
                    not(uniq(subjects(&ask(&mut n, "(select (?s :o/u _))").await?))),
                ));
            }
            if on[3] {
                views.push((
                    "rule unless members",
                    not(uniq(subjects(&ask(&mut n, "(select (?s :o/v _))").await?))),
                ));
            }
            let mut each = vec![];
            for s in &all {
                if !ask(&mut n, &format!("(select ({s} :g/t{star} ?v))"))
                    .await?
                    .is_empty()
                {
                    each.push(s.clone());
                }
            }
            each.sort();
            views.push(("one subject", each));
            let base = views[0].1.clone();
            for (name, held) in &views {
                if *name == "effect whole" && !many {
                    continue;
                }
                total += 1;
                if *held != base {
                    let odd = held
                        .iter()
                        .find(|s| !base.contains(s))
                        .or(base.iter().find(|s| !held.contains(s)))
                        .cloned()
                        .unwrap_or_default();
                    let e = differ
                        .entry(format!("{} {name}", if many { "many" } else { "one" }))
                        .or_insert((
                            0,
                            format!(
                                "seed {seed} {kind}: {odd} {:?}; whole {} here {}",
                                stored.get(&odd),
                                base.contains(&odd),
                                held.contains(&odd)
                            ),
                        ));
                    e.0 += 1;
                }
            }
            if many {
                let strip = |rows: Vec<String>| {
                    let mut k: Vec<String> = rows
                        .iter()
                        .map(|r| {
                            let mut p = r.splitn(3, ' ');
                            format!("{} {}", p.next().unwrap_or(""), p.nth(1).unwrap_or(""))
                        })
                        .collect();
                    k.sort();
                    k
                };
                let first = strip(whole.clone());
                for (name, q, ok) in [
                    ("rule rows", "(select (?s :o/w* ?v))", on[0]),
                    ("narrowed write rows", "(select (?s :o/na* ?v))", on[6]),
                    ("effect rows", "(select (?s :o/e* ?v))", on[4]),
                ] {
                    if !ok {
                        continue;
                    }
                    total += 1;
                    let rows = strip(ask(&mut n, q).await?);
                    if rows != first {
                        let odd: Vec<_> =
                            rows.iter().filter(|r| !first.contains(r)).take(2).collect();
                        let gone: Vec<_> =
                            first.iter().filter(|r| !rows.contains(r)).take(2).collect();
                        let e = differ.entry(name.into()).or_insert((
                            0,
                            format!("seed {seed} {kind}: more {odd:?} gone {gone:?}"),
                        ));
                        e.0 += 1;
                    }
                }
            }
            // The value a whole read gives beside what it is by the members.
            let by = ask(&mut n, &format!("(select (?s :g/t{star} ?v) (?v = {pat}))")).await;
            match by {
                Ok(rows) => {
                    if uniq(subjects(&rows))
                        != uniq(subjects(
                            &whole
                                .iter()
                                .filter(|row| !row.contains(":zz"))
                                .cloned()
                                .collect::<Vec<_>>(),
                        ))
                    {
                        let e = differ
                            .entry(format!(
                                "{} whole = members",
                                if many { "many" } else { "one" }
                            ))
                            .or_insert((
                                0,
                                format!("seed {seed} {kind} {} {}", rows.len(), base.len()),
                            ));
                        e.0 += 1;
                    }
                }
                Err(e) => {
                    let x = differ
                        .entry("whole = members refused".into())
                        .or_insert((0, format!("{kind}: {e:#}")));
                    x.0 += 1;
                }
            }
            if seed < 3 {
                println!(
                    "{kind} {star}: {} of {}: {:?}",
                    base.len(),
                    all.len(),
                    whole.iter().take(4).collect::<Vec<_>>()
                );
            }
        }
    }
    println!("TOTAL {total}");
    for (what, (times, first)) in differ {
        println!("DIFF {what}: {times}, first {first}");
    }
    Ok(())
}

fn permuted(items: &[String]) -> Vec<Vec<String>> {
    if items.len() < 2 {
        return vec![items.to_vec()];
    }
    let mut all = vec![];
    for at in 0..items.len() {
        let mut rest = items.to_vec();
        let one = rest.remove(at);
        for mut tail in permuted(&rest) {
            tail.insert(0, one.clone());
            all.push(tail);
        }
    }
    all
}

/// A rule is the same rule whatever order its premises and writes stand in.
#[test]
fn zz_order() -> Result<()> {
    use dialog_notation::{Analyzer, Step, compiler::check};
    const C: &str = "(concept :g/any :the x.g/t :as any) (concept :g/r :the x.g/r :as {:a any :b any})
        (concept :g/t :the x.g/t :as {:a text}) (concept :g/l :the x.g/l :as {:a [:p :q] :b (option natural)})
        (concept :o/t :the x.o/t :as {:a text}) (concept :o/b :the x.o/b :as {:b natural})
        (concept :o/l :the x.o/l :as {:a [:p :q]}) (concept :o/m :the x.o/m :as {:a [:q :z] :b integer})
        (concept :o/any :the x.o/any :as any) (concept :g/n :the x.g/n :as natural)";
    let reads = [
        "(?s :g/any ?v)",
        "(?s :g/r ?v)",
        "(?s :g/any ?w)",
        "(?v = ?w)",
        "(?w = {:a ?a :b ?b})",
        "(?v = {:a ?a})",
        "(?s :g/r {:a ?a :b ?b})",
        "({:source ?w :fallback ?u} coalesce ?v)",
        "(?s :g/any (option ?w))",
        "(?s :g/t ?u)",
        "(?s :g/n ?n)",
        "(?s :g/l ?v)",
        "(?u = {:a \"x\"})",
        "(unless (?s :g/t ?v))",
    ];
    let writes = [
        "(?s :o/t* ?v)",
        "(?s :o/b* ?v)",
        "(?s :o/l* ?v)",
        "(?s :o/m* ?v)",
        "(?s :o/any* ?v)",
    ];
    let mut r = R(77);
    let (mut taken, mut refused, mut bad) = (0, 0, BTreeMap::<String, usize>::new());
    let times: usize = std::env::var("SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(400);
    for _ in 0..times {
        let mut premises: Vec<String> = vec![];
        for _ in 0..2 + r.below(3) {
            let one = reads[r.below(reads.len())].to_string();
            if !premises.contains(&one) {
                premises.push(one);
            }
        }
        let mut write: Vec<String> = vec![];
        for _ in 0..1 + r.below(2) {
            let one = writes[r.below(writes.len())].to_string();
            if !write.contains(&one) {
                write.push(one);
            }
        }
        let mut said: BTreeMap<String, String> = BTreeMap::new();
        for order in permuted(&premises) {
            for heads in permuted(&write) {
                let text = format!(
                    "{C} (induce {{:when #{{{}}} :assert #{{{}}}}} @name :app.s/i)",
                    order.join(" "),
                    heads.join(" ")
                );
                let checked = check(&Analyzer::new()?, &text);
                let what = match checked.refusals().next() {
                    Some(_) => "refused".to_string(),
                    None => checked
                        .steps()
                        .iter()
                        .find_map(|s| match s {
                            Step::Induce(rule) => Some(rule.this().to_string()),
                            _ => None,
                        })
                        .unwrap_or("none".into()),
                };
                said.entry(what).or_insert(text[C.len()..].to_string());
            }
        }
        if said.len() > 1 {
            *bad.entry(format!("{said:?}")).or_default() += 1;
        }
        if said.contains_key("refused") {
            refused += 1
        } else {
            taken += 1
        }
    }
    println!(
        "ORDER taken {taken} refused {refused} differing {}",
        bad.len()
    );
    for (what, _) in bad.iter().take(6) {
        println!("ORDER {what}");
    }
    Ok(())
}
