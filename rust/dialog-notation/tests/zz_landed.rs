//! Programs that look for faults of `landed` (#1385), kept for the next
//! head and not meant to land. Native only.
//!
//! Run one with
//!
//! SEED=5 SECS=300 cargo test -p dialog-notation --test zz_landed -- --nocapture zz_shrink
//!
//! - `zz_shrink`: random branches of several authors, each document read as
//!   its author read it and as `landed` reads the branch; every kind of
//!   difference is counted and shrunk. `AUTHORS` (2), `KINDS` of forms (17),
//!   `NAMES` (6), `DOCS` a branch (8), `PULL`, `KEEP` examples of a kind (6).
//!   It ends by the clock, so compare rates and not counts.
//! - `zz_authors`: the same without shrinking, `ROUNDS` branches.
//! - `zz_one_author`, `zz_cases`, `zz_two`, `zz_three`, `zz_small`,
//!   `zz_hostile`, `zz_cost`: small cases, each printing what it gives.
//!
//! The suite's `it_names_every_file` fails while this file is here.
#![allow(clippy::all)]
use anyhow::{Result, bail};
use dialog_notation::{Analyzer, Checked, Step, answer, apply, check, landed, live::Reader};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;
use std::collections::BTreeMap;

fn new() -> Analyzer {
    Analyzer::new()
        .unwrap()
        .with_policies(dialog_html::policies())
}
fn said(c: &Checked) -> Vec<String> {
    c.refusals().map(|r| r.message.clone()).collect()
}
async fn ask<E: Reader>(a: &Analyzer, b: &Branch, s: &str, env: &E) -> String {
    let c = check(a, s);
    if c.refusals().next().is_some() {
        return format!(
            "REFUSED {}",
            said(&c).join(" | ").chars().take(260).collect::<String>()
        );
    }
    let mut rows = vec![];
    for f in answer(b, &c, env).await.forms {
        match f.answered {
            Ok(r) => rows.extend(r.iter().map(ToString::to_string)),
            Err(e) => rows.push(format!("ERR {e:?}").chars().take(200).collect()),
        }
    }
    rows.sort();
    rows.join(" ")
}
fn rules(c: &Checked) -> Vec<String> {
    c.steps()
        .iter()
        .filter_map(|s| match s {
            Step::Deduce(r) => Some(r.this().to_string()),
            _ => None,
        })
        .collect()
}

const NAMES: [&str; 6] = ["a/x", "a/y", "b/x", "b/y*", "b/z", "c/w*"];
fn form(rng: &mut impl FnMut(usize) -> usize, kinds: usize) -> String {
    let few = std::env::var("NAMES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(6usize);
    let n = NAMES[rng(few)];
    let mut o = NAMES[rng(few)];
    let p = NAMES[rng(few)];
    if std::env::var("NOSELF").is_ok() {
        while o == n {
            o = NAMES[rng(few)];
        }
    }
    let t = ["text", "integer", "any"][rng(3)];
    let u = ["one", "two"][rng(2)];
    let bare = n.replace(['/', '*'], "");
    match rng(kinds) {
        0..=2 => format!("(claim (:{n} {t}) :app.{u}/{bare})"),
        3 | 4 => format!("(concept (?t :{n} ?n) (?t :{o} ?n))"),
        5 => format!("(concept (?t :{n} {{:left ?n}}) (?t :{o} ?n))"),
        6 => format!("(deduce (?t :{n} ?n) (?t :{o} ?n))"),
        7 => format!("(concept (?t :{n} {{:left ?n :right ?m}}) (?t :{o} ?n) (?t :{p} ?m))"),
        8 => format!("(assert (t:1 :{n} \"s\"))"),
        9 => format!("(assert (t:1 :{n} 7))"),
        10 => format!("(concept (?t :{n} ?n) (?t :{o} ?n) (unless (?t :{p} _)))"),
        11 => format!("(select (?t :{n} (count ?n)))"),
        12 => format!("(effect (?t :{n} _) :name :app.e/{bare} (assert (?t :{o} \"e\")))"),
        13 => format!(
            "(claim (:v/{bare} {{:html any}}) :app.v/{bare})\n(view/html (?t :v/{bare} [:p ?n]) (?t :{n} ?n))"
        ),
        14 => format!("(concept (?t :{n} {{:sum (count ?n)}}) (?t :{o} ?n))"),
        15 => format!("(deduce (?t :{n} ?n) (?t :{o} (max ?n)))"),
        _ => format!("(concept (?t :{n} ?n) (?t :{o} {{:left ?n}}))"),
    }
}
fn probes() -> Vec<String> {
    let mut v = vec![];
    for n in NAMES {
        v.push(format!("(select (?t :{n} ?n))"));
        v.push(format!("(select (?t :{n} {{:left ?n}}))"));
        v.push(format!("(concept (?t :z/z ?n) (?t :{n} ?n))"));
        v.push(format!("(claim (:{n} text) :app.other/k)"));
        v.push(format!("(concept (?t :{n} ?n) (?t :a/x ?n))"));
        v.push(format!("(assert (t:2 :{n} \"s\"))"));
        let b = n.replace(['/', '*'], "");
        v.push(format!("(select (?t :v/{b} ?n))"));
    }
    v
}

/// One author: whatever they landed, a host opening again knows the same.
#[tokio::test]
async fn zz_one_author() -> Result<()> {
    let mut st: u64 = std::env::var("SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x9E37_79B9_7F4A_7C15);
    let mut rng = |b: usize| {
        st ^= st << 13;
        st ^= st >> 7;
        st ^= st << 17;
        ((st >> 11) % b as u64) as usize
    };
    let rounds: usize = std::env::var("ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200);
    let retract = std::env::var("RETRACT").is_ok();
    let kinds: usize = std::env::var("KINDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(17);
    let mut tally: BTreeMap<String, (usize, String)> = BTreeMap::new();
    let mut hit = 0;
    let mut slow = std::time::Duration::ZERO;
    for _ in 0..rounds {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut open = new();
        let mut texts: Vec<String> = vec![];
        let mut ids: Vec<String> = vec![];
        for _ in 0..14 {
            let t = if retract && !ids.is_empty() && rng(5) == 0 {
                format!("(retract {})", ids[rng(ids.len())])
            } else {
                (0..1 + rng(2))
                    .map(|_| form(&mut rng, kinds))
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            let c = check(&open, &t);
            if c.refusals().next().is_some() {
                continue;
            }
            let r = rules(&c);
            if apply(&mut open, &branch, &c, &env).await.is_err() {
                continue;
            }
            ids.extend(r);
            texts.push(t);
        }
        let borrowed: Vec<&str> = texts.iter().map(String::as_str).collect();
        let mut fresh = new();
        let at = std::time::Instant::now();
        let docs = landed(&mut fresh, &branch, &borrowed, &env).await?;
        slow = slow.max(at.elapsed());
        let program = texts.join("\n--\n");
        let mut note = |k: String, d: String| {
            let e = tally.entry(k).or_insert((0, format!("{program}\n=> {d}")));
            e.0 += 1;
            let s = format!("{program}\n=> {d}");
            if s.len() < e.1.len() {
                e.1 = s;
            }
        };
        let mut refused = false;
        for (t, d) in texts.iter().zip(&docs) {
            for r in d.refusals() {
                refused = true;
                let k = format!("{:?}", r.refusal);
                note(
                    format!("aside {}", k.split(['(', ' ']).nth(1).unwrap_or("")),
                    format!("{t}: {}", r.message),
                );
            }
        }
        if refused {
            hit += 1;
        }
        for p in probes() {
            let (a, b) = (
                ask(&open, &branch, &p, &env).await,
                ask(&fresh, &branch, &p, &env).await,
            );
            if a != b {
                let k = |s: &str| {
                    if s.starts_with("REFUSED") {
                        "refused"
                    } else if s.is_empty() {
                        "empty"
                    } else {
                        "rows"
                    }
                };
                note(
                    format!(
                        "probe differs aside={refused} {} {}->{}",
                        p.split(' ').next().unwrap(),
                        k(&a),
                        k(&b)
                    ),
                    format!("{p}\n   open:  {a}\n   fresh: {b}"),
                );
            }
        }
    }
    for (k, (n, d)) in tally {
        println!("##### {k}: {n}\n{d}\n");
    }
    println!("slowest landed {slow:?}; {hit} of {rounds} branches with a form set aside");
    Ok(())
}

async fn sees(label: &str, lands: &[&[&str]], told: &[&[&str]], asks: &[&str]) -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    println!("=== {label}");
    for who in lands {
        let mut a = new();
        for t in *who {
            let c = check(&a, t);
            if c.refusals().next().is_some() {
                bail!("author refused {t}: {:?}", said(&c));
            }
            apply(&mut a, &branch, &c, &env).await?;
        }
    }
    let mut a = new();
    for t in told {
        for (t, d) in t.iter().zip(landed(&mut a, &branch, t, &env).await?) {
            println!("  {:?} <- {t}", said(&d));
        }
    }
    for q in asks {
        println!("  {q} => {}", ask(&a, &branch, q, &env).await);
    }
    Ok(())
}

#[tokio::test]
async fn zz_cases() -> Result<()> {
    let k = "(claim (:k/n text) :app.k/n)";
    let use_k = "(concept (?t :k/u ?n) (?t :k/n ?n))";
    let q = "(select (?t :k/u ?n))";
    let qn = "(select (?t :k/n ?n))";
    sees(
        "the same claim twice",
        &[&[k, use_k], &[k]],
        &[&[k, k, use_k]],
        &[q, qn],
    )
    .await?;
    sees(
        "told twice",
        &[&[k, use_k]],
        &[&[k, use_k], &[k, use_k]],
        &[q, qn, "(claim (:k/n text) :app.k/n)"],
    )
    .await?;
    sees(
        "one name, one attribute, two types",
        &[&[k], &["(claim (:k/n integer) :app.k/n)"]],
        &[&[k, "(claim (:k/n integer) :app.k/n)", use_k]],
        &[q, qn],
    )
    .await?;
    sees(
        "one is any",
        &[&[k, use_k], &["(claim (:k/n any) :app.k/n)"]],
        &[&[k, "(claim (:k/n any) :app.k/n)", use_k]],
        &[q, qn],
    )
    .await?;
    sees(
        "star and not",
        &[&[k, use_k], &["(claim (:k/n* text) :app.k/n)"]],
        &[&[k, "(claim (:k/n* text) :app.k/n)", use_k]],
        &[q, qn, "(select (?t :k/n* ?n))"],
    )
    .await?;
    sees(
        "empty and broken texts",
        &[&[k]],
        &[&["", "((((", "(claim", ")", k, "(nonsense 1)", "\u{0}", "; c"]],
        &[qn],
    )
    .await?;
    sees("name of the prelude", &[&[k]], &[&[k, "(claim (:db/doc text) :app.x/doc)", "(claim (:todo/x text) :db/doc)", "(deduce {:when #{(expand (concept ?a))} :assert #{(syntax (claim (:q/q text) :app.q/q))} :name :app/both})"]], &[qn, "(concept (?t :k/v ?n) (?t :k/n ?n))"]).await?;
    Ok(())
}

#[tokio::test]
async fn zz_cost() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let m = std::env::var("CHAIN")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(80usize);
    for n in [m / 4, m / 2, m] {
        // Refusal `Unheld` is what an empty branch gives; so claims with
        // rules landed first.
        let mut a = new();
        let mut chain = vec!["(claim (:x/c0 text) :app.x/c0)".to_string()];
        for i in 1..n {
            chain.push(format!("(concept (?t :x/c{i} ?n) (?t :x/c{} ?n))", i - 1));
        }
        for t in &chain {
            let c = check(&a, t);
            if c.refusals().next().is_some() {
                bail!("{:?}", said(&c));
            }
            apply(&mut a, &branch, &c, &env).await?;
        }
        for back in [false, true] {
            if back {
                chain.reverse();
            }
            let t: Vec<&str> = chain.iter().map(String::as_str).collect();
            let at = std::time::Instant::now();
            let d = landed(&mut new(), &branch, &t, &env).await?;
            println!(
                "chain {n} back={back}: {:?} aside {}",
                at.elapsed(),
                d.iter().filter(|d| d.refusals().next().is_some()).count()
            );
        }
        // n pairs of clashing claims, each with a user apart; none held apart from the rules.
        let mut t = vec![];
        for i in 0..n / 2 {
            t.push(format!("(claim (:y/n{i} text) :app.one/n{i})"));
            t.push(format!("(claim (:y/n{i} text) :app.two/n{i})"));
            t.push(format!("(concept (?t :y/u{i} ?n) (?t :y/n{i} ?n))"));
        }
        let b: Vec<&str> = t.iter().map(String::as_str).collect();
        let at = std::time::Instant::now();
        landed(&mut new(), &branch, &b, &env).await?;
        println!("{} clashes: {:?}", n / 2, at.elapsed());
        // one text of n forms
        let one = chain.join("\n");
        let at = std::time::Instant::now();
        landed(&mut new(), &branch, &[&one], &env).await?;
        println!("one text of {n}, last first: {:?}", at.elapsed());
        // a chain where each link is refused by a clash: a concept each document claims otherwise too
        let mut t = vec!["(claim (:w/c0 text) :app.w/c0)".to_string()];
        for i in 1..n {
            t.push(format!("(concept (?t :w/c{i} ?n) (?t :w/c{} ?n))", i - 1));
            t.push(format!(
                "(concept (?t :w/c{i} {{:l ?n}}) (?t :w/c{} ?n))",
                i - 1
            ));
        }
        let b: Vec<&str> = t.iter().map(String::as_str).collect();
        let at = std::time::Instant::now();
        let d = landed(&mut new(), &branch, &b, &env).await?;
        println!(
            "two of each link {n}: {:?} aside {}",
            at.elapsed(),
            d.iter().filter(|d| d.refusals().next().is_some()).count()
        );
    }
    Ok(())
}

/// One author's documents, each accepted: what the host that stayed open,
/// one that checks them in order, and one that calls `landed` say.
async fn three(label: &str, texts: &[&str], asks: &[&str]) -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    println!("=== {label}");
    let mut open = new();
    for t in texts {
        let c = check(&open, t);
        if c.refusals().next().is_some() {
            bail!("author refused {t}: {:?}", said(&c));
        }
        apply(&mut open, &branch, &c, &env).await?;
    }
    let mut order = new();
    let mut n = 0;
    for t in texts {
        let c = check(&order, t);
        n += c.refusals().count();
        order.applied(&c);
    }
    println!("  read in order: {n} refused");
    let mut fresh = new();
    for (t, d) in texts
        .iter()
        .zip(landed(&mut fresh, &branch, texts, &env).await?)
    {
        for m in said(&d) {
            println!("  landed sets aside {t}: {m}");
        }
    }
    for q in asks {
        println!(
            "  {q}\n     open     {}\n     in order {}\n     landed   {}",
            ask(&open, &branch, q, &env).await,
            ask(&order, &branch, q, &env).await,
            ask(&fresh, &branch, q, &env).await
        );
    }
    Ok(())
}

#[tokio::test]
async fn zz_three() -> Result<()> {
    three(
        "a second type of one relation",
        &[
            "(claim (:k/n integer) :app.k/n)",
            "(concept (?t :k/u ?n) (?t :k/n ?n))",
            "(claim (:k/n text) :app.k/n)",
            "(assert (t:1 :k/n 1))",
        ],
        &[
            "(select (?t :k/u ?n))",
            "(claim (:k/u text) :app.other/u)",
            "(assert (t:2 :k/u 5))",
        ],
    )
    .await?;
    three(
        "a claim written after the concept of its name",
        &[
            "(claim (:k/s text) :app.k/s)",
            "(concept (?t :k/n {:left ?n}) (?t :k/s ?n))",
            "(concept (?t :k/u ?n) (?t :k/n {:left ?n}))",
            "(claim (:k/n text) :app.k/n)",
            "(assert (t:1 :k/s \"a\"))",
        ],
        &["(select (?t :k/n {:left ?n}))", "(select (?t :k/u ?n))"],
    )
    .await?;
    three(
        "facts, then a concept of the name",
        &[
            "(claim (:k/s text) :app.k/s)\n(claim (:k/n text) :app.k/n)",
            "(assert (t:1 :k/n \"a\"))",
            "(concept (?t :k/n ?n) (?t :k/s ?n))",
        ],
        &["(select (?t :k/n ?n))"],
    )
    .await?;
    three(
        "a concept written again",
        &[
            "(claim (:k/s text) :app.k/s)",
            "(concept (?t :k/n {:left ?n}) (?t :k/s ?n))",
            "(concept (?t :k/n ?n) (?t :k/s ?n))",
            "(assert (t:1 :k/s \"a\"))",
        ],
        &[
            "(select (?t :k/n ?n))",
            "(select (?t :k/n {:left ?n}))",
            "(claim (:k/n text) :app.other/n)",
            "(concept (?t :k/z ?n) (?t :k/n (text ?n)))",
        ],
    )
    .await?;
    three("every kind of rule", &["(claim (:k/s* text) :app.k/s)\n(claim (:k/n* text) :app.k/n)\n(claim (:k/p {:html any}) :app.k/p)", "(effect (?t :k/s* _) :name :app.e/a (assert (?t :k/n* \"e\")))", "(induce {:when #{(?t :k/s* ?n)} :assert #{(?t :k/n* ?n)}})", "(deduce (?t :k/n* ?n) (?t :k/s* ?n))", "(view/html (?t :k/p [:p ?n]) (?t :k/s* (max ?n)))", "(concept (?t :k/c {:n (max ?n)}) (?t :k/s* ?n))", "(assert (t:1 :k/s* \"a\"))"], &["(select (?t :k/c ?n))", "(select (?t :k/p ?n))"]).await?;
    // Which claim was meant: the rule the branch holds says it.
    let (first, second, user) = (
        "(claim (:k/n text) :app.first/n)",
        "(claim (:k/n text) :app.second/n)",
        "(concept (?t :k/u ?n) (?t :k/n ?n))",
    );
    let mut ids = vec![];
    for c in [first, second] {
        let mut a = new();
        a.applied(&check(&a, c));
        ids.push(rules(&check(&a, user)));
    }
    println!(
        "=== the form by either claim: {ids:?}, apart: {}",
        ids[0] != ids[1]
    );
    let mut ids = vec![];
    for c in [
        "(claim (:k/n text) :app.first/n)",
        "(claim (:k/n integer) :app.first/n)",
    ] {
        let mut a = new();
        a.applied(&check(&a, c));
        ids.push(rules(&check(&a, user)));
    }
    println!(
        "=== by either type of one attribute: {ids:?}, apart: {}",
        ids[0] != ids[1]
    );
    Ok(())
}

/// Authors who write apart and now and then pull: whatever `landed` puts in
/// force is the rule its author wrote, and every order comes to one state.
#[tokio::test]
async fn zz_authors() -> Result<()> {
    let mut st: u64 = std::env::var("SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x9E37_79B9_7F4A_7C15);
    let mut rng = |b: usize| {
        st ^= st << 13;
        st ^= st >> 7;
        st ^= st << 17;
        ((st >> 11) % b as u64) as usize
    };
    let get = |k: &str, d: usize| {
        std::env::var(k)
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(d)
    };
    let (rounds, kinds, authors, pull, each) = (
        get("ROUNDS", 200),
        get("KINDS", 17),
        get("AUTHORS", 2),
        get("PULL", 0),
        get("DOCS", 10),
    );
    let limit = std::time::Duration::from_secs(get("SECS", 400) as u64);
    let mut tally: BTreeMap<String, (usize, String)> = BTreeMap::new();
    let (mut hit, mut forms, mut lost, mut ran) = (0, 0, 0, 0);
    let mut slow = std::time::Duration::ZERO;
    let begun = std::time::Instant::now();
    for _ in 0..rounds {
        if begun.elapsed() > limit {
            break;
        }
        ran += 1;
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut open: Vec<Analyzer> = (0..authors).map(|_| new()).collect();
        let mut texts: Vec<(String, usize, Vec<String>)> = vec![];
        for _ in 0..each * 12 {
            if texts.len() >= each {
                break;
            }
            let who = rng(authors);
            if pull > 0 && rng(pull) == 0 {
                let all: Vec<&str> = texts.iter().map(|t| t.0.as_str()).collect();
                let mut a = new();
                landed(&mut a, &branch, &all, &env).await?;
                open[who] = a;
            }
            let t = (0..1 + rng(2))
                .map(|_| form(&mut rng, kinds))
                .collect::<Vec<_>>()
                .join("\n");
            let c = check(&open[who], &t);
            if c.refusals().next().is_some() {
                continue;
            }
            let mut r = rules(&c);
            r.sort();
            if apply(&mut open[who], &branch, &c, &env).await.is_err() {
                continue;
            }
            texts.push((t, who, r));
        }
        let program = texts
            .iter()
            .map(|(t, w, _)| format!("[{w}] {}", t.replace('\n', "\n    ")))
            .collect::<Vec<_>>()
            .join("\n");
        let mut note = |k: String, d: String| {
            let s = format!("{program}\n=> {d}");
            let e = tally.entry(k).or_insert((0, s.clone()));
            e.0 += 1;
            if s.len() < e.1.len() {
                e.1 = s;
            }
        };
        let mut first: Option<(Vec<Vec<String>>, Vec<String>)> = None;
        let mut any = false;
        for turn in 0..3 {
            let mut order: Vec<usize> = (0..texts.len()).collect();
            if turn == 1 {
                order.reverse();
            }
            if turn == 2 {
                for i in (1..order.len()).rev() {
                    order.swap(i, rng(i + 1));
                }
            }
            // The later of two views stands, so views keep their order.
            let views: Vec<usize> = (0..texts.len())
                .filter(|i| texts[*i].0.contains("view/html"))
                .collect();
            let mut v = views.iter();
            for o in order.iter_mut() {
                if views.contains(o) {
                    *o = *v.next().unwrap();
                }
            }
            let told: Vec<&str> = order.iter().map(|i| texts[*i].0.as_str()).collect();
            let mut fresh = new();
            let at = std::time::Instant::now();
            let docs = landed(&mut fresh, &branch, &told, &env).await?;
            slow = slow.max(at.elapsed());
            let mut verdicts = vec![vec![]; texts.len()];
            for (i, d) in order.iter().zip(&docs) {
                let mut v: Vec<String> = d
                    .refusals()
                    .map(|r| {
                        let k = format!("{:?}", r.refusal);
                        format!("{:?} {}", r.path, k.split(['(', ' ']).nth(1).unwrap_or(""))
                    })
                    .collect();
                v.sort();
                let mut r = rules(d);
                r.sort();
                if turn == 0 {
                    forms += texts[*i].2.len();
                    lost += texts[*i].2.iter().filter(|x| !r.contains(x)).count();
                    for m in d.refusals() {
                        any = true;
                        let k = format!("{:?}", m.refusal);
                        note(
                            format!("aside {}", k.split(['(', ' ']).nth(1).unwrap_or("")),
                            format!("{}: {}", texts[*i].0, m.message),
                        );
                    }
                }
                // A rule in force its author did not write.
                if r.iter().any(|x| !texts[*i].2.contains(x)) {
                    note(
                        "MISREAD".into(),
                        format!("{}\n author {:?}\n landed {r:?}", texts[*i].0, texts[*i].2),
                    );
                }
                if v.is_empty() && r != texts[*i].2 {
                    note(
                        "SILENT".into(),
                        format!("{}\n author {:?}\n landed {r:?}", texts[*i].0, texts[*i].2),
                    );
                }
                v.extend(r);
                verdicts[*i] = v;
            }
            let mut asked = vec![];
            for p in probes() {
                let c = check(&fresh, &p);
                let mut m: Vec<String> = c
                    .refusals()
                    .map(|r| {
                        format!("{:?}", r.refusal)
                            .split(['(', ' '])
                            .nth(1)
                            .unwrap_or("")
                            .to_string()
                    })
                    .collect();
                m.extend(c.analyzed().iter().map(ToString::to_string));
                asked.push(format!("{p}: {m:?}"));
            }
            match &first {
                None => first = Some((verdicts, asked)),
                Some((a, b)) => {
                    if *a != verdicts {
                        note(
                            "ORDER verdicts".into(),
                            format!("{order:?}\n{a:?}\n{verdicts:?}"),
                        );
                    }
                    if *b != asked {
                        let d: Vec<_> = b.iter().zip(&asked).filter(|(x, y)| x != y).collect();
                        note("ORDER asked".into(), format!("{order:?}\n{:#?}", d[0]));
                    }
                }
            }
        }
        if any {
            hit += 1;
        }
    }
    for (k, (n, d)) in tally {
        println!("##### {k}: {n}\n{d}\n");
    }
    println!(
        "authors {authors} kinds {kinds} pull {pull}: {ran} branches, {hit} with a form set aside, {lost} of {forms} rules lost, slowest {slow:?}"
    );
    Ok(())
}

/// What a hostile peer may make a host that opens the branch pay.
#[tokio::test]
async fn zz_hostile() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mine = [
        "(claim (:k/n text) :app.k/n)",
        "(concept (?t :k/u ?n) (?t :k/n ?n))",
    ];
    let mut a = new();
    for t in mine {
        let c = check(&a, t);
        apply(&mut a, &branch, &c, &env).await?;
    }
    let nest = |n: usize| format!("{}{}", "(".repeat(n), ")".repeat(n));
    let mut cases: Vec<(String, Vec<String>)> = vec![];
    for n in [1000, 20000, 200000] {
        cases.push((format!("nested {n}"), vec![nest(n)]));
        cases.push((format!("unclosed {n}"), vec!["(concept ".repeat(n)]));
    }
    for n in [50, 200, 800] {
        cases.push((
            format!("{n} claims of my name, one text"),
            vec![
                (0..n)
                    .map(|i| format!("(claim (:k/n text) :app.x{i}/n)"))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ],
        ));
    }
    for n in [50, 200] {
        cases.push((
            format!("{n} claims of my name, a text each"),
            (0..n)
                .map(|i| format!("(claim (:k/n text) :app.x{i}/n)"))
                .collect(),
        ));
    }
    for n in [20, 80, 320] {
        // each user form reads three names claimed thrice
        let mut t = vec![];
        for i in 0..3 {
            for j in 0..3 {
                t.push(format!("(claim (:h/n{i} text) :app.h{j}/n{i})"));
            }
        }
        for i in 0..n {
            t.push(format!(
                "(concept (?t :h/u{i} ?a) (?t :h/n0 ?a) (?t :h/n1 ?b) (?t :h/n2 ?c))"
            ));
        }
        cases.push((format!("{n} forms of 27 readings, a text each"), t.clone()));
        let (c, f) = t.split_at(9);
        cases.push((
            format!("{n} forms of 27 readings, one text"),
            vec![c.join("\n"), f.join("\n")],
        ));
    }
    for n in [20, 40, 80] {
        let mut t = vec!["(claim (:w/c0 text) :app.w/c0)".to_string()];
        for i in 1..n {
            t.push(format!("(concept (?t :w/c{i} ?n) (?t :w/c{} ?n))", i - 1));
            t.push(format!(
                "(concept (?t :w/c{i} {{:l ?n}}) (?t :w/c{} ?n))",
                i - 1
            ));
        }
        cases.push((format!("chain of {n}, each link twice"), t.clone()));
        cases.push((
            format!("chain of {n}, each link twice, one text"),
            vec![t.join("\n")],
        ));
    }
    cases.push(("words of the prelude".into(), vec!["(deduce {:when #{(expand (concept ?a))} :assert #{(syntax (claim (:q/q text) :app.q/q))} :name :app/both})".into(), "(deduce {:when #{(expand (app/loop ?a))} :assert #{(syntax (app/loop ?a))} :name :app/loop})\n(app/loop 1)".into(), "(deduce {:when #{(expand (app/two ?a))} :assert #{(syntax (app/two (app/two ?a)))} :name :app/two})\n(app/two 1)".into()]));
    cases.push(("a macro that doubles".into(), { let mut t = vec![]; for i in 0..24 { t.push(format!("(deduce {{:when #{{(expand (app/m{i} ?a))}} :assert #{{(syntax (app/m{} [?a ?a]))}} :name :app/m{i}}})", i + 1)); } t.push("(app/m0 1)".into()); t }));
    let only = std::env::var("ONLY").unwrap_or_default();
    for (label, theirs) in cases {
        if !label.contains(&only) {
            continue;
        }
        let t: Vec<&str> = theirs.iter().map(String::as_str).chain(mine).collect();
        let at = std::time::Instant::now();
        let mut a = new();
        use std::io::Write as _;
        print!("{label}: ");
        std::io::stdout().flush().unwrap();
        let d = landed(&mut a, &branch, &t, &env).await;
        match d {
            Err(e) => println!("ERR {e:?} {:?}", at.elapsed()),
            Ok(d) => {
                let n = d.len();
                println!(
                    "{:?}; mine set aside: {:?}; asked: {}",
                    at.elapsed(),
                    d[n - 2..]
                        .iter()
                        .flat_map(said)
                        .map(|s| s.chars().take(140).collect::<String>())
                        .collect::<Vec<_>>(),
                    ask(&a, &branch, "(select (?t :k/u ?n))", &env)
                        .await
                        .chars()
                        .take(120)
                        .collect::<String>()
                );
            }
        }
    }
    Ok(())
}

/// Two authors, each their documents in order, on one branch; then what a
/// host opening it is told, and what each author's own host answers.
async fn two(label: &str, who: &[&[&str]], facts: &str, asks: &[&str]) -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    println!("=== {label}");
    let mut open = vec![];
    for docs in who {
        let mut a = new();
        for t in *docs {
            let c = check(&a, t);
            if c.refusals().next().is_some() {
                bail!("author refused {t}: {:?}", said(&c));
            }
            println!("  wrote {t} {:?}", rules(&c));
            apply(&mut a, &branch, &c, &env).await?;
        }
        open.push(a);
    }
    for (a, f) in open.iter_mut().zip(facts.split('|')) {
        let c = check(a, f);
        if c.refusals().next().is_some() {
            bail!("facts {:?}", said(&c));
        }
        apply(a, &branch, &c, &env).await?;
    }
    let texts: Vec<&str> = who.iter().flat_map(|d| d.iter().copied()).collect();
    for back in [false, true] {
        let mut t = texts.clone();
        if back {
            t.reverse();
        }
        let mut a = new();
        println!("  told back={back}");
        for (t, d) in t.iter().zip(landed(&mut a, &branch, &t, &env).await?) {
            println!("    {t} => {:?} {:?}", rules(&d), said(&d));
        }
        for q in asks {
            println!(
                "    {q} => {}",
                ask(&a, &branch, q, &env)
                    .await
                    .chars()
                    .take(400)
                    .collect::<String>()
            );
        }
    }
    for (i, a) in open.iter().enumerate() {
        for q in asks {
            println!(
                "  author {i}: {q} => {}",
                ask(a, &branch, q, &env)
                    .await
                    .chars()
                    .take(400)
                    .collect::<String>()
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn zz_two() -> Result<()> {
    let u = "(concept (?t :k/u ?n) (?t :k/n ?n))";
    let q = [
        "(select (?t :k/u ?n))",
        "(select (?t :k/n ?n))",
        "(concept (?t :k/w ?n) (?t :k/u ?n))",
    ];
    two(
        "text and any of one attribute",
        &[
            &["(claim (:k/n text) :app.k/n)", u],
            &["(claim (:k/n any) :app.k/n)", u],
        ],
        "(assert (t:1 :k/n \"a\"))|(assert (t:2 :k/n 5))",
        &q,
    )
    .await?;
    two(
        "text and any of two attributes",
        &[
            &["(claim (:k/n text) :app.one/n)", u],
            &["(claim (:k/n any) :app.two/n)", u],
        ],
        "(assert (t:1 :k/n \"a\"))|(assert (t:2 :k/n 5))",
        &q,
    )
    .await?;
    two(
        "text and integer of two attributes, one user form",
        &[
            &["(claim (:k/n text) :app.one/n)", u],
            &["(claim (:k/n integer) :app.two/n)", u],
        ],
        "(assert (t:1 :k/n \"a\"))|(assert (t:2 :k/n 5))",
        &q,
    )
    .await?;
    two(
        "a concept and a claim of one name",
        &[
            &[
                "(claim (:k/m text) :app.k/m)",
                "(concept (?t :k/n ?n) (?t :k/m ?n))",
                u,
            ],
            &["(claim (:k/n text) :app.two/n)", u],
        ],
        "(assert (t:1 :k/m \"a\"))|(assert (t:2 :k/n \"b\"))",
        &q,
    )
    .await?;
    two(
        "two concepts of one name",
        &[
            &[
                "(claim (:k/m text) :app.k/m)",
                "(concept (?t :k/n ?n) (?t :k/m ?n))",
                u,
            ],
            &[
                "(claim (:k/z integer) :app.k/z)",
                "(concept (?t :k/n ?n) (?t :k/z ?n))",
                u,
            ],
        ],
        "(assert (t:1 :k/m \"a\"))|(assert (t:2 :k/z 4))",
        &q,
    )
    .await?;
    two(
        "a deduction into the other's claim",
        &[
            &[
                "(claim (:k/m text) :app.k/m)",
                "(claim (:k/n text) :app.one/n)",
                "(deduce (?t :k/n ?n) (?t :k/m ?n))",
            ],
            &[
                "(claim (:k/m text) :app.k/m)",
                "(claim (:k/n text) :app.two/n)",
                "(deduce (?t :k/n ?n) (?t :k/m ?n))",
            ],
        ],
        "(assert (t:1 :k/m \"a\"))|(assert (t:2 :k/m \"b\"))",
        &["(select (?t :k/n ?n))", "(select (?t :app.one/n ?n))"],
    )
    .await?;
    Ok(())
}

type Prog = Vec<(usize, Vec<String>)>; // no lines: that author pulls
/// Run it, every document accepted by its author, or none.
async fn kinds_of(prog: &Prog, authors: usize) -> Result<Option<BTreeMap<String, String>>> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut open: Vec<Analyzer> = (0..authors).map(|_| new()).collect();
    let mut texts: Vec<(String, Vec<String>)> = vec![];
    for (who, lines) in prog {
        if lines.is_empty() {
            let all: Vec<&str> = texts.iter().map(|t| t.0.as_str()).collect();
            let mut a = new();
            landed(&mut a, &branch, &all, &env).await?;
            open[*who] = a;
            continue;
        }
        let t = lines.join("\n");
        let c = check(&open[*who], &t);
        if c.refusals().next().is_some() {
            return Ok(None);
        }
        let mut r = rules(&c);
        r.sort();
        if apply(&mut open[*who], &branch, &c, &env).await.is_err() {
            return Ok(None);
        }
        texts.push((t, r));
    }
    let told: Vec<&str> = texts.iter().map(|t| t.0.as_str()).collect();
    let mut found = BTreeMap::new();
    let mut fresh = new();
    for ((t, wrote), d) in texts
        .iter()
        .zip(landed(&mut fresh, &branch, &told, &env).await?)
    {
        for m in d.refusals() {
            let k = format!("{:?}", m.refusal);
            found.insert(
                format!("aside {}", k.split(['(', ' ']).nth(1).unwrap_or("")),
                format!("{t}: {}", m.message),
            );
        }
        let mut r = rules(&d);
        r.sort();
        if !t.contains("(select") && r.iter().any(|x| !wrote.contains(x)) {
            found.insert(
                "MISREAD".into(),
                format!("{t}\n  author {wrote:?}\n  landed {r:?}"),
            );
        }
    }
    if authors == 1 {
        for p in probes() {
            let v = |a: &Analyzer| {
                let c = check(a, &p);
                let mut m: Vec<String> = c
                    .refusals()
                    .map(|r| {
                        format!("{:?}", r.refusal)
                            .split(['(', ' '])
                            .nth(1)
                            .unwrap_or("")
                            .to_string()
                    })
                    .collect();
                m.extend(c.analyzed().iter().map(ToString::to_string));
                m
            };
            if found.is_empty() && v(&open[0]) != v(&fresh) {
                found.insert(
                    "VERDICT".into(),
                    format!("{p}\n  open  {:?}\n  fresh {:?}", v(&open[0]), v(&fresh)),
                );
            }
        }
    }
    Ok(Some(found))
}
async fn shrink(mut prog: Prog, kind: &str, authors: usize) -> Result<(Prog, String)> {
    let mut why = String::new();
    'again: loop {
        for i in 0..prog.len() {
            for j in 0..prog[i].1.len().max(1) {
                let mut p = prog.clone();
                if p[i].1.len() <= 1 {
                    p.remove(i);
                } else {
                    p[i].1.remove(j);
                }
                if let Some(f) = kinds_of(&p, authors).await?
                    && let Some(w) = f.get(kind)
                {
                    why = w.clone();
                    prog = p;
                    continue 'again;
                }
            }
        }
        return Ok((prog, why));
    }
}
#[tokio::test]
async fn zz_shrink() -> Result<()> {
    let mut st: u64 = std::env::var("SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x9E37_79B9_7F4A_7C15);
    let mut rng = |b: usize| {
        st ^= st << 13;
        st ^= st >> 7;
        st ^= st << 17;
        ((st >> 11) % b as u64) as usize
    };
    let get = |k: &str, d: usize| {
        std::env::var(k)
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(d)
    };
    let (kinds, authors, pull, each) = (
        get("KINDS", 17),
        get("AUTHORS", 2),
        get("PULL", 0),
        get("DOCS", 8),
    );
    let limit = std::time::Duration::from_secs(get("SECS", 400) as u64);
    let begun = std::time::Instant::now();
    let mut seen: BTreeMap<String, (usize, Vec<String>)> = BTreeMap::new();
    let mut ran = 0;
    while begun.elapsed() < limit {
        ran += 1;
        // Grow a program its authors were never refused.
        let mut prog: Prog = vec![];
        let mut open: Vec<Analyzer> = (0..authors).map(|_| new()).collect();
        {
            let (env, peer) = test_session_with_peer().await;
            let repo = test_repo(&env, &peer).await;
            let branch = repo.branch("main").open().perform(&env).await?;
            let mut texts: Vec<String> = vec![];
            for _ in 0..each * 12 {
                if texts.len() >= each {
                    break;
                }
                let who = rng(authors);
                if pull > 0 && rng(pull) == 0 {
                    let all: Vec<&str> = texts.iter().map(String::as_str).collect();
                    let mut a = new();
                    landed(&mut a, &branch, &all, &env).await?;
                    open[who] = a;
                    prog.push((who, vec![]));
                }
                let lines: Vec<String> = (0..1 + rng(2))
                    .flat_map(|_| {
                        form(&mut rng, kinds)
                            .split('\n')
                            .map(String::from)
                            .collect::<Vec<_>>()
                    })
                    .collect();
                let t = lines.join("\n");
                let c = check(&open[who], &t);
                if c.refusals().next().is_some() {
                    continue;
                }
                if apply(&mut open[who], &branch, &c, &env).await.is_err() {
                    continue;
                }
                texts.push(t);
                prog.push((who, lines));
            }
        }
        for (kind, _) in kinds_of(&prog, authors).await?.unwrap_or_default() {
            if authors > 1 && kind == "aside Several" {
                continue;
            }
            let e = seen.entry(kind.clone()).or_default();
            e.0 += 1;
            if e.1.len() >= get("KEEP", 6) {
                continue;
            }
            let (p, why) = shrink(prog.clone(), &kind, authors).await?;
            let s = format!(
                "{}\n  => {why}",
                p.iter()
                    .map(|(w, l)| format!(
                        "  [{w}] {}",
                        if l.is_empty() {
                            "PULL".into()
                        } else {
                            l.join("\n      ")
                        }
                    ))
                    .collect::<Vec<_>>()
                    .join("\n")
            );
            let e = seen.get_mut(&kind).unwrap();
            e.1.push(s);
        }
    }
    for (k, (n, l)) in seen {
        println!("##### {k}: {n} of {ran}");
        let mut l = l;
        l.sort_by_key(String::len);
        l.dedup();
        for s in l.iter().take(5) {
            println!("{s}\n");
        }
    }
    Ok(())
}

#[tokio::test]
async fn zz_small() -> Result<()> {
    let q = ["(select (?t :k/u ?n))", "(claim (:k/u text) :app.other/u)"];
    three(
        "A: a schema in one text, then another type of a name",
        &[
            "(claim (:k/n text) :app.k/n)\n(concept (?t :k/u ?n) (?t :k/n ?n))",
            "(assert (t:1 :k/n \"a\"))",
            "(claim (:k/n any) :app.k/n)",
        ],
        &q,
    )
    .await?;
    two(
        "B: the same, the second claim another author's",
        &[
            &["(claim (:k/n text) :app.k/n)\n(concept (?t :k/u ?n) (?t :k/n ?n))"],
            &["(claim (:k/n integer) :app.other/n)"],
        ],
        "(assert (t:1 :k/n \"a\"))",
        &q,
    )
    .await?;
    three(
        "C: the concept written twice, then a claim",
        &[
            "(claim (:k/n text) :app.k/n)",
            "(concept (?t :k/u {:left ?n}) (?t :k/n ?n))",
            "(concept (?t :k/u {:left ?n}) (?t :k/n ?n))",
            "(claim (:k/u text) :app.k/u)",
            "(assert (t:1 :k/n \"a\"))",
        ],
        &["(select (?t :k/u {:left ?n}))"],
    )
    .await?;
    three(
        "D: an effect that writes what became a concept",
        &[
            "(claim (:k/n text) :app.k/n)\n(claim (:k/m text) :app.k/m)",
            "(effect (?t :k/n _) :name :app.e/a (assert (?t :k/m \"e\")))",
            "(concept (?t :k/m ?n) (?t :k/n ?n))",
            "(assert (t:1 :k/n \"a\"))",
        ],
        &["(select (?t :k/m ?n))"],
    )
    .await?;
    three(
        "E: a deduction read by a shape its concept lost",
        &[
            "(claim (:k/n text) :app.k/n)",
            "(concept (?t :k/u {:left ?n}) (?t :k/n ?n))",
            "(claim (:k/z* any) :app.k/z)\n(deduce (?t :k/z* ?n) (?t :k/u ?n))",
            "(concept (?t :k/u ?n) (?t :k/n ?n))",
            "(assert (t:1 :k/n \"a\"))",
        ],
        &["(select (?t :k/z* ?n))"],
    )
    .await?;
    Ok(())
}
