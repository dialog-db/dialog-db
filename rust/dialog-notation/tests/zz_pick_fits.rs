//! Review of #2235: each pick against what the same rule picks into a claim of
//! any value, and against what a rule with no pick concludes into the claim.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::live::Live;

#[path = "support/session.rs"]
#[allow(dead_code)]
mod session;
use session::Notebook;

struct Random(u64);

impl Random {
    fn below(&mut self, many: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % many as u64) as usize
    }
    fn shuffled<T: Clone>(&mut self, of: &[T]) -> Vec<T> {
        let mut left = of.to_vec();
        let mut out = Vec::new();
        while !left.is_empty() {
            let at = self.below(left.len());
            out.push(left.remove(at));
        }
        out
    }
}

const TYPES: [&str; 8] = [
    "[:low :mid]",
    "[:low]",
    "entity",
    "text",
    "natural8",
    "natural",
    "integer",
    "float",
];
const VALUES: [&str; 11] = [
    ":low", ":mid", ":zzz", ":aaa", "\"b\"", "3", "300", "-1", "3.5", "0.1", "true",
];

async fn rows(book: &mut Notebook, relation: &str) -> Result<Vec<String>> {
    let (rows, _) = book.submit(&format!("(select (?t {relation} ?x))")).await?;
    let mut rows: Vec<String> = rows
        .iter()
        .map(|row| row.replacen(relation, ":R", 1))
        .collect();
    rows.sort();
    Ok(rows)
}

fn head(shape: usize, apply: &str) -> String {
    match shape {
        0 => format!("({apply} ?p :by ?r)"),
        1 => format!("{{:v ?p :r ({apply} ?r)}}"),
        2 => format!("({apply} {{:v ?p :r ?r}} :by ?r)"),
        _ => format!("{{:v ?p :r ({apply} ?r) :n ?p}}"),
    }
}

fn plain(shape: usize) -> &'static str {
    match shape {
        0 => "?p",
        1 | 2 => "{:v ?p :r ?r}",
        _ => "{:v ?p :r ?r :n ?p}",
    }
}

fn claim(shape: usize, kind: &str, option: bool) -> String {
    let held = if option {
        format!("(option {kind})")
    } else {
        kind.to_string()
    };
    match shape {
        0 => kind.to_string(),
        1 | 2 => format!("{{:v {held} :r natural}}"),
        _ => format!("{{:v {held} :r natural :n any}}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn zz_picks_against_two_references() -> Result<()> {
    let (mut checks, mut shown, mut empty, mut wrong, mut refused) = (0, 0, 0, 0, 0);
    for seed in 1..=240u64 {
        let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let kind = TYPES[random.below(TYPES.len())];
        let shape = random.below(4);
        let option = shape != 0 && random.below(3) == 0;
        let apply = ["max", "min"][random.below(2)];
        let cycle = random.below(3) == 0;
        let mut premises = vec!["(?u :s/m* {:p ?p :r ?r})", "(?t :s/edge* ?u)"];
        if random.below(2) == 0 {
            premises.reverse();
        }
        let premises = premises.join(" ");
        let claims = format!(
            "(claim :s/m* :the zz.s/m :as {{:p any :r natural}})
             (claim :s/edge* :the zz.s/edge :as entity)
             (claim (:c/go {{:of entity}}) :zz.c/go)
             (claim :log/x* :the zz.log/x :as any)
             (claim :o/x :the zz.o/x :as {})
             (claim :r/x :the zz.r/x :as {})
             (claim :q/x* :the zz.q/x :as {})",
            claim(shape, kind, option),
            claim(shape, "any", option),
            claim(shape, kind, option),
        );
        let mut rules = vec![
            format!("(assert (?t :o/x {}) {premises})", head(shape, apply)),
            format!("(assert (?t :r/x {}) {premises})", head(shape, apply)),
            format!("(assert (?t :q/x* {}) {premises})", plain(shape)),
        ];
        if cycle {
            rules.push(
                "(assert (?t :s/m* {:p ?p :r ?r}) (?t :s/edge* ?u) (?u :s/m* {:p ?p :r ?r}))"
                    .into(),
            );
        }
        let case = format!(
            "seed {seed} {kind} shape {shape} option {option} {apply} cycle {cycle} {premises}"
        );
        let mut here = Notebook::open().await?;
        let mut there = Notebook::open().await?;
        here.submit(&claims).await?;
        there.submit(&claims).await?;
        let mut stop = false;
        for rule in random.shuffled(&rules) {
            if let Err(error) = here.submit(&rule).await {
                println!(
                    "ZZ REFUSED {case}: {rule}: {}",
                    format!("{error:?}")
                        .replace('\n', " ")
                        .chars()
                        .take(260)
                        .collect::<String>()
                );
                stop = true;
            }
        }
        if stop {
            refused += 1;
            continue;
        }
        let query = here.select("(select (?t :o/x ?x))")?;
        let mut live = Live::new(here.branch.clone()).standing(&query)?;
        live.poll(&here.operator).await?;
        let mut held: Vec<String> = Vec::new();
        // A tie goes to the newer fact, so an order is told only without one.
        let ties = seed % 3 == 0;
        let mut ranks = random.shuffled(&(0..12).collect::<Vec<usize>>());
        for fact in ["(t:1 :s/edge* t:2)", "(t:2 :s/edge* t:1)"] {
            here.submit(&format!("(assert {fact})")).await?;
            held.push(fact.into());
        }
        for step in 0..7 {
            if step > 2 && random.below(3) == 0 && held.len() > 2 {
                let at = 2 + random.below(held.len() - 2);
                let fact = held.remove(at);
                here.submit(&format!("(retract {fact})")).await?;
            } else {
                let fact = format!(
                    "(t:{} :s/m* {{:p {} :r {}}})",
                    1 + random.below(2),
                    VALUES[random.below(VALUES.len())],
                    if ties { random.below(4) } else { ranks.pop().unwrap() }
                );
                here.submit(&format!("(assert {fact})")).await?;
                if !held.contains(&fact) {
                    held.push(fact);
                }
            }
            let got = rows(&mut here, ":o/x").await?;
            let any = rows(&mut here, ":r/x").await?;
            let fits = rows(&mut here, ":q/x*").await?;
            let expected: Vec<String> = any
                .iter()
                .filter(|row| fits.contains(row))
                .cloned()
                .collect();
            let kept = live.poll(&here.operator).await?;
            checks += 1;
            if expected.is_empty() {
                empty += 1
            } else {
                shown += 1
            }
            // A number is read through the claim's number type: said apart.
            let number = any.iter().any(|row| {
                row.split([' ', '{', '}', '(', ')', ','])
                    .any(|word| ["3", "300", "-1", "3.5", "0.1"].contains(&word))
            });
            if got != expected && number && shape == 0 {
                println!("ZZ NUMBER {case} got {got:?} any {any:?} plain {fits:?}");
            } else if got != expected {
                wrong += 1;
                println!(
                    "ZZ WRONG {case} step {step} facts {held:?}\n   got {got:?}\n   expected {expected:?}\n   any {any:?}\n   fits {fits:?}"
                );
            }
            if let Some(kept) = kept
                && kept.len() != got.len()
            {
                wrong += 1;
                println!("ZZ LIVE {case} step {step}: kept {kept:?} fresh {got:?}");
            }
        }
        // The same end, by facts first and rules after, in another order.
        for fact in random.shuffled(&held) {
            there.submit(&format!("(assert {fact})")).await?;
        }
        for rule in random.shuffled(&rules) {
            there.submit(&rule).await?;
        }
        let (a, b) = (
            rows(&mut here, ":o/x").await?,
            rows(&mut there, ":o/x").await?,
        );
        if a != b && !ties {
            wrong += 1;
            println!("ZZ ORDER {case} facts {held:?}: {a:?} and {b:?}");
        }
        // By a commit: an effect reads what is picked.
        there
            .submit(
                "(effect (_ :c/go! {:of ?t}) @name :app/e (?t :o/x ?x) (assert (?t :log/x* ?x)))",
            )
            .await
            .map_err(|error| {
                println!("ZZ EFFECT {case} {error:?}");
            })
            .ok();
        there.submit("(:c/go! {:of t:1})").await?;
        there.submit("(:c/go! {:of t:2})").await?;
        let logged = rows(&mut there, ":log/x*").await?;
        if logged != b {
            wrong += 1;
            println!("ZZ COMMIT {case} facts {held:?}: logged {logged:?} and selected {b:?}");
        }
    }
    println!("ZZ SUM checks {checks} shown {shown} empty {empty} wrong {wrong} refused {refused}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn zz_edges() -> Result<()> {
    const CLAIMS: &str = "
        (claim :s/m* :the zz.s/m :as {:p any :r natural})
        (claim :o/case :the zz.o/case :as [:low :mid])
        (claim :o/text :the zz.o/text :as text)
        (claim :o/int :the zz.o/int :as integer)
        (claim :o/any :the zz.o/any :as any)
        (claim :o/both :the zz.o/both :as {:a natural8 :b [:low :mid]})
        (claim :o/keyed :the zz.o.keyed :as {keyword [:low :mid]})
        (claim :o/also* :the zz.o/also :as any)";
    for (name, rule, reads) in [
        (
            "half into integer",
            "(assert (?t :o/int (max ?p :by ?r)) (?t :s/m* {:p ?p :r ?r}))",
            ":o/int",
        ),
        (
            "author says as, any",
            "(assert (?t :o/any (max ?p :by ?r :as (text _))) (?t :s/m* {:p ?p :r ?r}))",
            ":o/any",
        ),
        (
            "author says as, text",
            "(assert (?t :o/text (max ?p :by ?r :as (text _))) (?t :s/m* {:p ?p :r ?r}))",
            ":o/text",
        ),
        (
            "author says as, wider",
            "(assert (?t :o/case (max ?p :by ?r :as (entity _))) (?t :s/m* {:p ?p :r ?r}))",
            ":o/case",
        ),
        (
            "author says as a variable",
            "(assert (?t :o/any (max ?p :by ?r :as ?q)) (?t :s/m* {:p ?p :r ?r}))",
            ":o/any",
        ),
        (
            "two picks in a record",
            "(assert (?t :o/both {:a (max ?r) :b (max ?p :by ?r)}) (?t :s/m* {:p ?p :r ?r}))",
            ":o/both",
        ),
        (
            "keyed",
            "(assert (?t :o/keyed.k1 (max ?p :by ?r)) (?t :s/m* {:p ?p :r ?r}))",
            ":o/keyed.k1",
        ),
        (
            "a set of heads",
            "(deduce {:when #{(?t :s/m* {:p ?p :r ?r})} :assert #{(?t :o/case (max ?p :by ?r)) (?t :o/also* ?p)}})",
            ":o/also*",
        ),
        (
            "a set of heads, the pick",
            "(deduce {:when #{(?t :s/m* {:p ?p :r ?r})} :assert #{(?t :o/case (max ?p :by ?r)) (?t :o/also* ?p)}})",
            ":o/case",
        ),
        (
            "an effect that picks",
            "(effect (_ :c/go! {:of ?t}) @name :app/x (?t :s/m* {:p ?p :r ?r}) (assert (?t :o/case (max ?p :by ?r))))",
            ":o/case",
        ),
    ] {
        for facts in [
            ["(t:1 :s/m* {:p :mid :r 2})", "(t:1 :s/m* {:p :zzz :r 9})"],
            ["(t:1 :s/m* {:p :mid :r 9})", "(t:1 :s/m* {:p :zzz :r 9})"],
            ["(t:1 :s/m* {:p :mid :r 9})", "(t:1 :s/m* {:p :aaa :r 9})"],
        ] {
            let mut book = Notebook::open().await?;
            book.submit(CLAIMS).await?;
            match book.submit(rule).await {
                Err(error) => {
                    println!(
                        "ZZ EDGE {name}: REFUSED {}",
                        format!("{error:?}").replace('\n', " ")
                    );
                    break;
                }
                Ok(_) => {
                    for fact in facts {
                        book.submit(&format!("(assert {fact})")).await?;
                    }
                    let (rows, _) = book.submit(&format!("(select (t:1 {reads} ?x))")).await?;
                    println!("ZZ EDGE {name}, {facts:?}: {rows:?}");
                }
            }
        }
    }
    Ok(())
}

/// A number into each number type: from a fact's own value and from a member,
/// concluded as it is and picked.
#[tokio::test(flavor = "multi_thread")]
async fn zz_numbers() -> Result<()> {
    for kind in ["integer", "natural", "natural8", "float"] {
        for value in ["0.1", "-3.5", "5", "-1", "300"] {
            let mut said = Vec::new();
            for (from, premises) in [
                ("whole", "(?t :s/v ?p) (?t :s/r ?r)"),
                ("member", "(?t :s/m* {:p ?p :r ?r})"),
            ] {
                for (how, head) in [
                    ("plain", ":o/x* ?p"),
                    ("pick", ":o/one (max ?p :by ?r)"),
                    ("record", ":o/rec {:v ?p :r (max ?r)}"),
                    ("plainrec", ":o/recs* {:v ?p :r ?r}"),
                ] {
                    let mut book = Notebook::open().await?;
                    book.submit(&format!(
                        "(claim :s/m* :the zz.s/m :as {{:p any :r natural}})
                         (claim :s/v :the zz.s/v :as any) (claim :s/r :the zz.s/r :as natural)
                         (claim :o/x* :the zz.o/x :as {kind}) (claim :o/one :the zz.o/one :as {kind})
                         (claim :o/rec :the zz.o/rec :as {{:v {kind} :r natural}})
                         (claim :o/recs* :the zz.o/recs :as {{:v {kind} :r natural}})"
                    )).await?;
                    book.submit(&format!(
                        "(assert (t:1 :s/v {value})) (assert (t:1 :s/r 1)) (assert (t:1 :s/m* {{:p {value} :r 1}}))"
                    ))
                    .await?;
                    if let Err(error) = book
                        .submit(&format!("(assert (?t {head}) {premises})"))
                        .await
                    {
                        said.push(
                            format!("{from} {how}: refused {error:?}")
                                .chars()
                                .take(200)
                                .collect(),
                        );
                        continue;
                    }
                    let relation = head.split(' ').next().unwrap_or_default();
                    let (rows, _) = book.submit(&format!("(select (?t {relation} ?x))")).await?;
                    said.push(format!(
                        "{from} {how}: {}",
                        rows.join(" ").replace(relation, "").replace("t:1", "")
                    ));
                }
            }
            println!("ZZ NUM {value} as {kind}: {}", said.join(" | "));
        }
    }
    Ok(())
}
