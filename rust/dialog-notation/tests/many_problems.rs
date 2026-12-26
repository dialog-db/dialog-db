//! Forms with one, two and three problems, in every order (up to 24 or so
//! of them) and under two namings: how each is refused, where, and whether
//! it is said the same. It asserts nothing: read what it prints.
//!
//! `Z1 <form> <problem> variants <n>`: what one problem alone is refused for.
//! `Z2 <form> <problems> order=<n>`: how many different sets of refusals the
//! orders give (1 is right), in how many the form is `accepted`, whether a
//! part is said `twice`, and what is `missing` or `extra` beside what each
//! problem alone says. `Y <form> variants <n>`: forms written by hand.
use dialog_notation::{Analyzer, check};
use std::collections::{BTreeMap, BTreeSet};
#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

const CLAIMS: &str = r#"
    (claim (:c/n integer) :xyz.c/n)
    (claim (:c/m integer) :xyz.c/m)
    (claim (:c/f float32) :xyz.c/f)
    (claim (:c/g float64) :xyz.c/g)
    (claim (:c/t text) :xyz.c/t)
    (claim (:c/tag entity) :xyz.c/tag)
    (claim (:c/any any) :xyz.c/any)
    (claim (:c/score* integer) :xyz.c/score)
    (claim (:c/s [:a :b]) :xyz.c/s)
    (claim (:list/item* entity) :xyz.list/item)
    (claim (:out/n integer) :xyz.out/n)
    (claim (:out/t text) :xyz.out/t)
    (claim (:out/s [:a :b]) :xyz.out/s)"#;

fn said(document: &str) -> Vec<(String, String)> {
    let mut analyzer = Analyzer::new().unwrap();
    let claims = check(&analyzer, CLAIMS);
    let bad: Vec<_> = claims.refusals().collect();
    assert!(bad.is_empty(), "{bad:?}");
    analyzer.applied(&claims);
    let checked = check(&analyzer, document);
    let mut all: Vec<(String, String)> = checked
        .refusals()
        .map(|d| {
            let error = d.refusal.clone().unwrap();
            let kind = format!("{error:?}")
                .split(|c: char| !c.is_alphanumeric())
                .next()
                .unwrap()
                .to_string();
            let part = match d.span {
                Some(s) if s.start.line == s.end.line => document
                    .lines()
                    .nth(s.start.line as usize)
                    .unwrap_or_default()
                    .get(s.start.column as usize..s.end.column as usize)
                    .unwrap_or("??")
                    .to_string(),
                _ => "NOSPAN".into(),
            };
            let part = if part == document {
                "WHOLE".into()
            } else {
                part
            };
            (kind, format!("{part} -- {error}"))
        })
        .collect();
    all.sort();
    all
}

#[test]
fn it_says_generated_problems() {
    // Each a problem by itself, over variables of its own.
    let problems: Vec<(&str, Vec<&str>)> = vec![
        ("undeclared", vec!["(?c :no/a ?ua)"]),
        ("undeclared2", vec!["(?c :no/b ?ub)"]),
        ("badop", vec!["(?n != 3)"]),
        ("unknown", vec!["(frob ?c)"]),
        ("disjoint1", vec!["(?c :c/t ?p)", "(?c :c/m ?p)"]),
        ("disjoint2", vec!["(?c :c/tag ?q)", "(?c :c/n ?q)"]),
        (
            "mixed1",
            vec![
                "(?c :c/f ?f)",
                "(?c :c/n ?i)",
                "({:of ?f :with ?i} math/sum ?r)",
            ],
        ),
        (
            "mixed2",
            vec![
                "(?c :c/g ?g)",
                "(?c :c/m ?j)",
                "({:of ?g :with ?j} math/product ?k)",
            ],
        ),
        ("tie", vec!["(?c :c/n ?v)", "(?c :c/f ?w)", "(?v = ?w)"]),
        ("unbound", vec!["(?z1 > 3)"]),
        ("unbound2", vec!["(?z2 < 4)"]),
        ("wrongconst", vec!["(?c :c/t 7)"]),
        ("wrongconst2", vec!["(?c :c/n \"x\")"]),
        ("case", vec!["(?c :c/s :zzz)"]),
        ("unlessund", vec!["(unless (?c :no/d ?x))"]),
        ("unlessempty", vec!["(unless)"]),
        ("contra", vec!["(?y1 = 1)", "(?y1 = 2)"]),
        ("contra2", vec!["(?y2 = \"a\")", "(?y2 = \"b\")"]),
        ("several", vec!["(?c :no/x ?a1 :no/y ?a2)"]),
        ("missingin", vec!["({:of ?n} math/sum ?r2)"]),
        ("count", vec!["(?cc count ?n)"]),
    ];
    let heads = [
        ("select", "(select (?c :c/n ?n) %)"),
        ("deduce", "(deduce (?c :out/n ?n) (?c :c/n ?n) %)"),
        ("concept", "(concept (?c :it/is {:n ?n}) (?c :c/n ?n) %)"),
        (
            "induce",
            "(induce {:when #{(?c :c/n ?n) %} :assert #{(?c :out/n ?n)}})",
        ),
        ("badwrite", "(deduce (?c :out/t ?n) (?c :c/n ?n) %)"),
        ("badhead", "(deduce (?c :no/e ?n) (?c :c/n ?n) %)"),
    ];
    for (head, form) in heads {
        let ask = |ps: &[&str]| -> Vec<Vec<(String, String)>> {
            let mut all = orders(ps);
            if all.len() > 24 {
                let step = all.len() / 24;
                all = all.into_iter().step_by(step).collect();
            }
            all.iter()
                .map(|o| said(&form.replace('%', &o.join(" "))))
                .collect()
        };
        let base: BTreeSet<_> = said(&form.replace('%', "")).into_iter().collect();
        println!("Z1 {head} none {base:?}");
        let mut single: BTreeMap<&str, BTreeSet<(String, String)>> = BTreeMap::new();
        for (name, ps) in &problems {
            let got: BTreeSet<Vec<_>> = ask(ps).into_iter().collect();
            println!("Z1 {head} {name} variants {} {:?}", got.len(), got);
            single.insert(name, got.into_iter().flatten().collect());
        }
        let mut check = |names: Vec<usize>| {
            let ps: Vec<&str> = names
                .iter()
                .flat_map(|n| problems[*n].1.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let label: Vec<&str> = names.iter().map(|n| problems[*n].0).collect();
            let got: BTreeSet<Vec<_>> = ask(&ps).into_iter().collect();
            let any: BTreeSet<_> = got.iter().flatten().cloned().collect();
            let want: BTreeSet<_> = names
                .iter()
                .flat_map(|n| single[problems[*n].0].clone())
                .chain(base.clone())
                .collect();
            let part = |s: &(String, String)| s.1.split(" -- ").next().unwrap().to_string();
            let missing: Vec<_> = want.iter().filter(|w| !any.contains(*w)).collect();
            let extra: Vec<_> = any.iter().filter(|w| !want.contains(*w)).collect();
            let twice = got
                .iter()
                .any(|g| g.iter().map(part).collect::<BTreeSet<_>>().len() < g.len());
            println!(
                "Z2 {head} {} order={} accepted={} twice={twice} missing={missing:?} extra={extra:?}",
                label.join("+"),
                got.len(),
                got.iter().filter(|g| g.is_empty()).count()
            );
        };
        for a in 0..problems.len() {
            for b in a + 1..problems.len() {
                check(vec![a, b]);
                for c in b + 1..problems.len() {
                    if (a * 7 + b * 3 + c) % 9 == 0 {
                        check(vec![a, b, c]);
                    }
                }
            }
        }
    }
}

fn rename(text: &str, turn: usize) -> (String, BTreeMap<String, String>) {
    let mut names: Vec<String> = Vec::new();
    let mut parts = text.split('?');
    parts.next();
    for p in parts {
        let n: String = p.chars().take_while(|c| c.is_alphanumeric()).collect();
        if !names.contains(&n) {
            names.push(n);
        }
    }
    names.sort();
    let k = names.len();
    let map: BTreeMap<String, String> = names
        .iter()
        .enumerate()
        .map(|(i, n)| {
            (
                n.clone(),
                format!("v{:02}", if turn == 0 { i } else { k - 1 - i }),
            )
        })
        .collect();
    (spellings::renamed(text, &map), map)
}

#[test]
fn it_says_written_problems() {
    let forms: Vec<(&str, &str, Vec<&str>)> = vec![
        (
            "fold",
            "(select (?l :c/n ?n) %)",
            vec![
                "(?l :list/item* (count ?k))",
                "(?l :no/a ?x)",
                "(?l :no/b ?y)",
            ],
        ),
        (
            "fold2",
            "(select (?l :list/item* (count ?k)) %)",
            vec!["(?l :c/n ?n)", "(?l :no/a ?x)", "(?n != 3)"],
        ),
        (
            "fold3",
            "(select (?l :c/n ?n) %)",
            vec!["(?l :c/score* (max ?k))", "(?l :c/t 7)", "(?l :no/b ?y)"],
        ),
        (
            "foldrule",
            "(deduce (?l :out/n ?k) %)",
            vec![
                "(?l :list/item* (count ?k))",
                "(?l :no/a ?x)",
                "(?l :c/t 7)",
            ],
        ),
        (
            "tiesel",
            "(select (?c :c/n ?n) %)",
            vec!["(?n = 3)", "(?c :no/a ?x)", "(?c :c/t 7)"],
        ),
        (
            "tiesel2",
            "(select (?c :c/n ?n) %)",
            vec!["(?m = ?n)", "(?c :c/m ?m)", "(?c :no/a ?x)"],
        ),
        (
            "tierule",
            "(deduce (?c :out/n ?n) %)",
            vec!["(?m = ?n)", "(?c :c/m ?m)", "(?c :no/a ?x)", "(?c :c/t 7)"],
        ),
        (
            "tieinduce",
            "(induce {:when #{%} :assert #{(?c :out/n ?n)}})",
            vec!["(?m = ?n)", "(?c :c/m ?m)", "(?c :no/a ?x)", "(?c :c/t 7)"],
        ),
        (
            "tieconcept",
            "(concept (?c :it/is {:n ?n}) %)",
            vec!["(?m = ?n)", "(?c :c/m ?m)", "(?c :no/a ?x)", "(?c :c/t 7)"],
        ),
        (
            "tieafter",
            "(select (?c :c/n ?n) %)",
            vec![
                "(?m = ?n)",
                "(?c :c/m ?m)",
                "(?c :c/t ?p)",
                "(?c :c/tag ?p)",
            ],
        ),
        (
            "twice",
            "(select (?c :c/n ?n) %)",
            vec!["(?c :no/a ?x)", "(?c :no/a ?x)", "(?c :no/a ?y)"],
        ),
        (
            "twicerule",
            "(deduce (?c :out/n ?n) (?c :c/n ?n) %)",
            vec!["(?c :no/a ?x)", "(?c :no/a ?x)", "(?c :no/a ?y)"],
        ),
        (
            "onefact",
            "(select (?c :c/n ?n) %)",
            vec!["(?c :no/a ?x :no/a ?y :c/t 7)", "(?c :c/m ?m)"],
        ),
        (
            "writes",
            "(induce {:when #{(?c :c/n ?n) (?c :c/t ?t)} :assert #{%}})",
            vec![
                "(?c :out/t ?n)",
                "(?c :out/n ?t)",
                "(?c :no/a ?n)",
                "(?c :out/s :zzz)",
            ],
        ),
        (
            "writesret",
            "(induce {:when #{(?c :c/n ?n) (?c :c/t ?t)} :assert #{(?c :out/t ?n)} :retract #{%}})",
            vec!["(?c :out/n ?t)", "(?c :no/a ?n)"],
        ),
        (
            "writemany",
            "(induce {:when #{(?c :c/n ?n) (?c :c/t ?t)} :assert #{%}})",
            vec!["(?c :out/t ?n :out/n ?t)", "(?c :no/a ?n)"],
        ),
        (
            "unlessmany",
            "(deduce (?c :out/n ?n) (?c :c/n ?n) %)",
            vec![
                "(unless (?c :no/a ?x :no/b ?y))",
                "(unless (?c :c/t 7))",
                "(?c :c/t \"a\")",
            ],
        ),
        (
            "disj3",
            "(select (?c :c/n ?n) %)",
            vec!["(?c :c/t ?p)", "(?c :c/m ?p)", "(?c :c/tag ?p)"],
        ),
        (
            "disj3rule",
            "(deduce (?c :out/n ?n) (?c :c/n ?n) %)",
            vec!["(?c :c/t ?p)", "(?c :c/m ?p)", "(?c :c/tag ?p)"],
        ),
        (
            "disjhead",
            "(select (?c :c/n ?p) %)",
            vec!["(?c :c/t ?p)", "(?c :no/a ?x)"],
        ),
        (
            "cause",
            "(select (?c :c/n ?n) %)",
            vec![
                "(?c :no/a ?f)",
                "({:of ?f :with ?n} math/sum ?r)",
                "(?c :c/t ?r)",
            ],
        ),
        (
            "causerule",
            "(deduce (?c :out/n ?r) %)",
            vec![
                "(?c :no/a ?f)",
                "({:of ?f :with 1} math/sum ?r)",
                "(?c :c/t ?z)",
            ],
        ),
        (
            "causeunbound",
            "(deduce (?c :out/n ?r) %)",
            vec!["(?c :c/t 7)", "(?c :no/a ?r)"],
        ),
        (
            "blank",
            "(select ((entity ?c) :c/n (text ?n)) %)",
            vec!["(?c :no/a ?x)", "(?c :c/t 7)"],
        ),
        (
            "TT sel",
            "(select (?c :c/n ?n) %)",
            vec![
                "(?c :c/t ?p)",
                "(?c :c/m ?p)",
                "(?c :c/tag ?q)",
                "(?c :c/any* ?z)",
                "(?c :c/n ?q)",
            ]
            .into_iter()
            .filter(|p| !p.contains("any*"))
            .collect(),
        ),
        (
            "TT same",
            "(select (?c :c/n ?n) %)",
            vec![
                "(?c :c/t ?p)",
                "(?c :c/m ?p)",
                "(?c :c/t ?q)",
                "(?c :c/m ?q)",
            ],
        ),
        (
            "TT mixed",
            "(deduce (?c :out/n ?n) (?c :c/n ?n) (?c :c/f ?f) (?c :c/f ?g) %)",
            vec![
                "({:of ?f :with ?n} math/sum ?r)",
                "({:of ?g :with ?n} math/sum ?s)",
                "(?c :c/m ?m)",
            ],
        ),
        (
            "CC sel",
            "(select (?c :c/n ?n) %)",
            vec!["(?a = 1)", "(?a = 2)", "(?b = 3)", "(?b = 4)"],
        ),
        (
            "CC rule",
            "(deduce (?c :out/n ?n) (?c :c/n ?n) %)",
            vec!["(?a = 1)", "(?a = 2)", "(?b = 3)", "(?b = 4)"],
        ),
        (
            "tie+1",
            "(select (?c :c/n ?n) %)",
            vec![
                "(?m = ?n)",
                "(?c :c/m ?m)",
                "(unless (?c :no/a ?x))",
                "(?c :c/any (frob 1))",
            ],
        ),
        (
            "tieref",
            "(select ?t %)",
            vec![
                "(?c :c/t ?t)",
                "(?u = ?t)",
                "(?c :c/tag ?w :no/a ?x)",
                "(?c :c/n \"x\")",
            ],
        ),
        (
            "ok",
            "(deduce (?c :out/n ?n) %)",
            vec![
                "(?c :c/n ?n)",
                "(?c :c/t ?t)",
                "(unless (?c :c/s :a))",
                "(?n > 3)",
            ],
        ),
    ];
    for (name, form, ps) in forms {
        let mut seen: BTreeMap<Vec<(String, String)>, String> = BTreeMap::new();
        for o in orders(&ps) {
            for turn in 0..2 {
                let text = form.replace('%', &o.join(" "));
                let (text, map) = rename(&text, turn);
                let back: BTreeMap<String, String> =
                    map.iter().map(|(a, b)| (b.clone(), a.clone())).collect();
                let mut got: Vec<_> = said(&text)
                    .into_iter()
                    .map(|(k, s)| {
                        (
                            k,
                            spellings::renamed(&s, &back)
                                .chars()
                                .take(190)
                                .collect::<String>(),
                        )
                    })
                    .collect();
                got.sort();
                seen.entry(got).or_insert(spellings::renamed(&text, &back));
            }
        }
        println!("\nY {name} variants {}", seen.len());
        for (s, t) in seen.iter().take(7) {
            println!("Y   {t}");
            for (k, x) in s {
                println!("Y      {k}: {x}");
            }
        }
    }
}
