//! What a loop of rules concludes from a relation of one value follows the
//! value a read of that relation gives, and no other candidate for it (#2769).

use anyhow::{Context as _, Result};
use dialog_notation::live::{Live, Standing};
use dialog_repository::Download;
use std::collections::{BTreeMap, BTreeSet};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "(concept :t/from :the app.t/from :as natural)
    (concept :t/up :the app.t/up :as entity)
    (concept :t/also :the app.t/also :as entity)
    (concept :t/depth :the app.t/depth :as natural)";

const START: &str = "(rule (deduce (?t :t/depth ?v)) (?t :t/from ?v))";

/// A thing is as deep as what it is under, and as what it is under also.
const PLAIN: [&str; 3] = [
    START,
    "(rule (deduce (?t :t/depth ?v)) (?t :t/up ?u) (?u :t/depth ?v))",
    "(rule (deduce (?t :t/depth ?v)) (?t :t/also ?u) (?u :t/depth ?v))",
];

const DEPTHS: &str = "(select (?t :t/depth ?v))";

/// `c` is under `p`, and under `q` also; `d` is under `c`.
const FACTS: [&str; 5] = [
    "t:p :t/from 1",
    "t:q :t/from 5",
    "t:c :t/up t:p",
    "t:c :t/also t:q",
    "t:d :t/up t:c",
];

async fn write(notebook: &mut Notebook, forms: &[&str]) -> Result<()> {
    for form in forms {
        notebook.submit(form).await?;
    }
    Ok(())
}

/// The number each thing holds in the relation `name`.
fn numbers(name: &str, rows: &[String]) -> Result<BTreeMap<String, BTreeSet<u64>>> {
    let mut held: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
    for row in rows {
        let (thing, number) = row
            .trim_matches(['(', ')'])
            .split_once(name)
            .with_context(|| format!("{row} is of {name}"))?;
        let number = number.trim_start_matches('*').trim().parse()?;
        held.entry(thing.trim().to_string())
            .or_default()
            .insert(number);
    }
    Ok(held)
}

/// How deep each thing is read to be.
async fn depths(notebook: &mut Notebook) -> Result<BTreeMap<String, u64>> {
    let rows = notebook.submit(DEPTHS).await?.0;
    let one = |(thing, depths): (String, BTreeSet<u64>)| {
        assert_eq!(depths.len(), 1, "{thing}: {depths:?}");
        depths.into_iter().next().map(|depth| (thing, depth))
    };
    Ok(numbers(" :t/depth", &rows)?
        .into_iter()
        .filter_map(one)
        .collect())
}

/// The orders of five facts, `every` one of them.
fn orders(every: usize) -> Vec<Vec<usize>> {
    let mut orders = vec![vec![]];
    for at in 0..FACTS.len() {
        let longer = orders.iter().flat_map(|order: &Vec<usize>| {
            (0..=order.len()).map(move |place| {
                let mut longer = order.clone();
                longer.insert(place, at);
                longer
            })
        });
        orders = longer.collect();
    }
    orders.into_iter().step_by(every).collect()
}

/// However the facts and the rules came, `d` is as deep as `c` is read to be.
#[dialog_common::test]
async fn it_concludes_from_the_value_that_is_read() -> Result<()> {
    for backwards in [false, true] {
        for order in orders(11) {
            for at_once in [false, true] {
                let mut notebook = Notebook::open().await?;
                write(&mut notebook, &[CLAIMS]).await?;
                let mut rules = PLAIN;
                if backwards {
                    rules.reverse();
                }
                write(&mut notebook, &rules).await?;
                let facts = order.iter().map(|at| format!("(assert ({}))", FACTS[*at]));
                let facts: Vec<String> = match at_once {
                    true => vec![facts.collect::<Vec<_>>().join(" ")],
                    false => facts.collect(),
                };
                for fact in &facts {
                    notebook.submit(fact).await?;
                }
                let held = depths(&mut notebook).await?;
                assert_eq!(
                    held.get("t:d").copied(),
                    held.get("t:c").copied(),
                    "{held:?} of {facts:?}, backwards {backwards}"
                );
            }
        }
    }
    Ok(())
}

/// Two devices, each with some of the facts, come to the same.
#[dialog_common::test]
async fn it_concludes_alike_on_each_device() -> Result<()> {
    for order in orders(7) {
        let (mut one, mut other) = Notebook::open_two().await?;
        for notebook in [&mut one, &mut other] {
            write(notebook, &[CLAIMS]).await?;
        }
        write(&mut one, &PLAIN).await?;
        write(&mut other, &[PLAIN[2], PLAIN[0], PLAIN[1]]).await?;
        for (turn, at) in order.iter().enumerate() {
            let notebook = match turn % 2 {
                0 => &mut one,
                _ => &mut other,
            };
            notebook
                .submit(&format!("(assert ({}))", FACTS[*at]))
                .await?;
        }
        for (into, from) in [(&one, &other), (&other, &one)] {
            into.branch
                .set_upstream(&from.branch)
                .perform(&into.operator)
                .await?;
            into.branch
                .pull(Download::MinimalRanges)
                .perform(&into.operator)
                .await?;
        }
        let here = depths(&mut one).await?;
        assert_eq!(here, depths(&mut other).await?, "{order:?}");
        assert_eq!(here["t:d"], here["t:c"], "{order:?}");
    }
    Ok(())
}

/// A small source of numbers, the same in every run.
struct Numbers(u64);

impl Numbers {
    fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % end
    }
}

/// What each thing is read to be may come from `:t/from`, or is what
/// something it is under is read to be.
async fn assert_founded(notebook: &mut Notebook, said: &str) -> Result<BTreeMap<String, u64>> {
    let held = depths(notebook).await?;
    let rows = notebook.submit("(select (?t :t/from ?v))").await?.0;
    let mut may = numbers(" :t/from", &rows)?;
    for name in [" :t/up ", " :t/also "] {
        let rows = notebook.submit(&format!("(select (?t{name}?v))")).await?.0;
        for row in rows {
            let link = row.trim_matches(['(', ')']).split_once(name);
            let (thing, under) = link.context("a link")?;
            if let Some(depth) = held.get(under) {
                may.entry(thing.to_string()).or_default().insert(*depth);
            }
        }
    }
    for (thing, depth) in &held {
        let may = may.get(thing);
        assert!(
            may.is_some_and(|may| may.contains(depth)),
            "{thing} is {depth}, of {may:?}: {held:?} after {said}"
        );
    }
    let missing: Vec<&String> = may.keys().filter(|it| !held.contains_key(*it)).collect();
    assert!(missing.is_empty(), "{missing:?} hold nothing after {said}");
    Ok(held)
}

async fn assert_follows(seed: u64) -> Result<()> {
    let mut numbers = Numbers(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &[CLAIMS]).await?;
    write(&mut notebook, &PLAIN).await?;
    let stack = notebook.branch.stack().perform(&notebook.operator).await?;
    let query = notebook.select(DEPTHS)?;
    let mut kept: Standing = Live::over(stack).standing(query)?;
    let mut live: Vec<String> = Vec::new();
    let mut facts: Vec<String> = Vec::new();
    for _ in 0..12 {
        let said = match facts.len() {
            held @ 4.. if numbers.below(4) == 0 => {
                let fact = facts.remove(numbers.below(held as u64) as usize);
                format!("(retract ({fact}))")
            }
            _ => {
                let (thing, under) = (numbers.below(5), numbers.below(5));
                let fact = match numbers.below(3) {
                    0 => format!("t:{thing} :t/from {}", numbers.below(9)),
                    1 => format!("t:{thing} :t/up t:{under}"),
                    _ => format!("t:{thing} :t/also t:{under}"),
                };
                facts.push(fact.clone());
                format!("(assert ({fact}))")
            }
        };
        notebook.submit(&said).await?;
        assert_founded(&mut notebook, &format!("{said}, {seed}")).await?;
        if let Some(rows) = kept.poll(&notebook.operator).await? {
            live = rows.iter().map(ToString::to_string).collect();
            live.sort();
        }
        let mut fresh = notebook.submit(DEPTHS).await?.0;
        fresh.sort();
        assert_eq!(live, fresh, "after {said}, {seed}");
    }
    Ok(())
}

/// Things that are under each other in a ring come to one answer, each
/// founded on a fact, and a standing read holds what the same read asked anew
/// does, after every fact added and taken back.
#[dialog_common::test]
async fn it_follows_every_change_round_a_ring() -> Result<()> {
    for seed in [1, 2, 3, 81, 263] {
        assert_follows(seed).await?;
    }
    Ok(())
}

/// The facts of a ring written at once, in whatever order, come to the same.
#[dialog_common::test]
async fn it_settles_a_ring_alike_whatever_order_its_facts_are_in() -> Result<()> {
    let facts = [
        "t:a :t/up t:b",
        "t:b :t/up t:c",
        "t:c :t/up t:a",
        "t:a :t/from 1",
        "t:b :t/from 2",
        "t:c :t/from 3",
        "t:d :t/up t:a",
        "t:d :t/also t:b",
    ];
    let mut known = None;
    for turn in 0..facts.len() {
        let mut notebook = Notebook::open().await?;
        let rules = PLAIN.join(" ");
        let mut facts = facts;
        facts.rotate_left(turn);
        let facts = facts.map(|fact| format!("(assert ({fact}))")).join(" ");
        write(&mut notebook, &[CLAIMS, &rules, &facts]).await?;
        let held = assert_founded(&mut notebook, &facts).await?;
        assert_eq!(held.len(), 4, "{held:?}");
        assert_eq!(known.get_or_insert_with(|| held.clone()), &held, "{facts}");
    }
    Ok(())
}

/// A read through a type the rules of the ring do not read the relation
/// through still finds what is there of it.
#[dialog_common::test]
async fn it_leaves_a_value_of_another_type_to_its_own_read() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let texts = "(concept :t/name :the app.t/name :as text)
        (concept :t/said :the app.t/depth :as text)";
    write(&mut notebook, &[CLAIMS, texts]).await?;
    write(&mut notebook, &PLAIN).await?;
    let named = "(rule (deduce (?t :t/said ?x)) (?t :t/name ?x))";
    let facts = "(assert (t:a :t/up t:b)) (assert (t:b :t/up t:a)) (assert (t:a :t/from 1))
        (assert (t:b :t/from 2)) (assert (t:a :t/name \"deep\"))";
    write(&mut notebook, &[named, facts]).await?;
    assert_founded(&mut notebook, facts).await?;
    let said = notebook.submit("(select (?t :t/said ?x))").await?.0;
    assert_eq!(said, ["(t:a :t/said \"deep\")"]);
    Ok(())
}

/// Nor does the relation that was given a value lose it to a read through its
/// type, where the ring reads another. What only copies it holds what it is
/// read to be, as it does off a ring.
#[dialog_common::test]
async fn it_finds_the_value_a_relation_was_given_through_its_type() -> Result<()> {
    let copies =
        "(rule (deduce (?t :k/x ?v)) (?t :k/a ?v)) (rule (deduce (?t :k/x ?v)) (?t :k/b ?v))
        (rule (deduce (?t :k/e ?v)) (?t :k/x ?v))";
    let back = "(rule (deduce (?t :k/x ?v)) (?t :k/e ?v))";
    for rules in [copies.to_string(), format!("{copies} {back}")] {
        let mut notebook = Notebook::open().await?;
        let claims = ["a", "b", "x", "e"]
            .map(|name| format!("(concept :k/{name} :the app.k/{name} :as any)"));
        write(&mut notebook, &[&claims.join(" "), &rules]).await?;
        let facts = ["(assert (t:1 :k/a \"old\"))", "(assert (t:1 :k/b 4))"];
        write(&mut notebook, &facts).await?;
        for (read, rows) in [
            ("(?t :k/x ?v)", vec!["(t:1 :k/x 4)"]),
            ("(?t :k/e ?v)", vec!["(t:1 :k/e 4)"]),
            ("(?t :k/x (text ?v))", vec!["(t:1 :k/x \"old\")"]),
            ("(?t :k/e (text ?v))", vec![]),
        ] {
            let found = notebook.submit(&format!("(select {read})")).await?.0;
            assert_eq!(found, rows, "{read} by {rules}");
        }
    }
    Ok(())
}
