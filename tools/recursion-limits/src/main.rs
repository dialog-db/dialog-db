use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{ConceptQuery, Parameters, Term};
use dialog_repository::helpers::arrive;
use serde_json::{Value as Json, json};
use std::time::Instant;
fn var(n: &str) -> Json {
    json!({"?":{"name":n}})
}
fn read(the: &str, of: &str, is: &str) -> Json {
    json!({"assert":{"the":{"symbol:":the},"cardinality":"many"},"where":{"of":var(of),"is":var(is)}})
}
fn rule(when: Vec<Json>, c: &mut Changes) -> Result<()> {
    serde_json::from_value::<DeduceDescriptor>(json!({"deduce":[{"attribute":{"the":"n/count","cardinality":"many"},"of":var("a"),"is":var("n")}],"when":when}))?.compile()?.assert(c);
    Ok(())
}
fn more() -> Json {
    json!({"assert":"math/sum","where":{"of":var("m"),"with":{"natural:":1},"is":var("n")}})
}
fn at(i: usize) -> Entity {
    format!("a:{i}").parse().unwrap()
}
fn link(c: &mut Changes, i: usize) -> Result<()> {
    c.associate(
        "n/next".parse()?,
        at(i),
        Value::Entity(at(i + 1)),
        Cardinality::Many,
    );
    Ok(())
}
fn asking() -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("x".into(), Term::var("x"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(
            json!({"with":{"x":{"the":"n/count","cardinality":"many"}}}),
        )?,
        terms,
    })
}
fn peak() -> String {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find(|l| l.starts_with("VmHWM"))
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .to_string()
}
#[tokio::main(flavor = "current_thread")]
#[allow(deprecated)]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let n: usize = args[2].parse()?;
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    if args[1] == "edge" {
        return edge(session, &branch, n as u64, &args[3], &args[4..]).await;
    }
    let mut c = Changes::new();
    rule(vec![read("n/start", "a", "n")], &mut c)?;
    c.associate(
        "n/start".parse()?,
        at(0),
        Value::UnsignedInt(0),
        Cardinality::Many,
    );
    if args[1] == "path" {
        rule(
            vec![read("n/count", "b", "m"), read("n/next", "b", "a"), more()],
            &mut c,
        )?;
        for i in 0..n {
            link(&mut c, i)?;
        }
    } else if args[1] == "join" {
        // The reviewer's self-join: a list built of a row of the recursion
        // joined with another, and taken apart again.
        let list = |z: &str, k: &str| json!({"assert":"==","where":{"this":var(z),"is":{"match":{"list":[var(k)]}}}});
        c = Changes::new();
        rule(vec![read("n/start", "a", "n")], &mut c)?;
        rule(
            vec![
                read("n/next", "y", "a"),
                read("n/count", "a", "o"),
                read("n/count", "y", "k"),
                list("n", "k"),
            ],
            &mut c,
        )?;
        rule(
            vec![
                read("n/next", "y", "a"),
                read("n/count", "y", "k"),
                list("z", "k"),
                list("z", "n"),
            ],
            &mut c,
        )?;
        for (i, v) in [(1, 1), (2, 3)] {
            c.associate(
                "n/start".parse()?,
                at(i),
                Value::UnsignedInt(v),
                Cardinality::Many,
            );
        }
        for (from, to) in [(1, 2), (2, 3), (2, 1)] {
            c.associate(
                "n/next".parse()?,
                at(from),
                Value::Entity(at(to)),
                Cardinality::Many,
            );
        }
    } else if args[1] == "self" || args[1] == "both" {
        // a(x,n) from a(x,o), a(x,k), one more each time, under a bound that
        // is a fact where args[3] gives one. "both" is sound: two relations of
        // the recursion joined at the same week, for n things.
        c = Changes::new();
        rule(vec![read("n/start", "a", "n")], &mut c)?;
        let bound = args.get(3).map(|b| b.parse::<u128>()).transpose()?;
        let mut body = vec![read("n/count", "a", "o"), read("n/count", "a", "m"), more()];
        if args[1] == "both" {
            body = vec![read("n/count", "a", "m"), read("n/count", "a", "m"), more()];
        }
        if bound.is_some() {
            body.push(read("n/most", "a", "most"));
            body.push(json!({"assert":"<","where":{"of":var("m"),"with":var("most")}}));
        }
        rule(body, &mut c)?;
        for i in 0..n {
            c.associate(
                "n/start".parse()?,
                at(i),
                Value::UnsignedInt(0),
                Cardinality::Many,
            );
            if let Some(b) = bound {
                c.associate(
                    "n/most".parse()?,
                    at(i),
                    Value::UnsignedInt(b),
                    Cardinality::Many,
                );
            }
        }
    } else if args[1] == "days" {
        // n things, each counted to args[3].
        c = Changes::new();
        rule(vec![read("n/start", "a", "n")], &mut c)?;
        rule(
            vec![
                read("n/count", "a", "m"),
                read("n/most", "a", "most"),
                json!({"assert":"<","where":{"of":var("m"),"with":var("most")}}),
                more(),
            ],
            &mut c,
        )?;
        for i in 0..n {
            c.associate(
                "n/start".parse()?,
                at(i),
                Value::UnsignedInt(0),
                Cardinality::Many,
            );
            c.associate(
                "n/most".parse()?,
                at(i),
                Value::UnsignedInt(args[3].parse()?),
                Cardinality::Many,
            );
        }
    } else if args[1] == "tree" || args[1] == "size" {
        // How deep each of n nodes of a tree of args[3] children lies; or the
        // size of each in a binary tree, put together from its two halves.
        let k: usize = args[3].parse()?;
        c = Changes::new();
        rule(vec![read("n/start", "a", "n")], &mut c)?;
        if args[1] == "tree" {
            rule(
                vec![read("n/count", "b", "m"), read("n/next", "b", "a"), more()],
                &mut c,
            )?;
            c.associate(
                "n/start".parse()?,
                at(0),
                Value::UnsignedInt(0),
                Cardinality::Many,
            );
            for i in 1..n {
                c.associate(
                    "n/next".parse()?,
                    at((i - 1) / k),
                    Value::Entity(at(i)),
                    Cardinality::Many,
                );
            }
        } else {
            rule(
                vec![
                    read("n/left", "a", "l"),
                    read("n/right", "a", "r"),
                    read("n/count", "l", "m"),
                    read("n/count", "r", "o"),
                    json!({"assert":"math/sum","where":{"of":var("m"),"with":var("o"),"is":var("n")}}),
                ],
                &mut c,
            )?;
            for i in 0..n {
                if 2 * i + 2 < n {
                    c.associate(
                        "n/left".parse()?,
                        at(i),
                        Value::Entity(at(2 * i + 1)),
                        Cardinality::Many,
                    );
                    c.associate(
                        "n/right".parse()?,
                        at(i),
                        Value::Entity(at(2 * i + 2)),
                        Cardinality::Many,
                    );
                } else {
                    c.associate(
                        "n/start".parse()?,
                        at(i),
                        Value::UnsignedInt(1),
                        Cardinality::Many,
                    );
                }
            }
        }
    } else if args[1] == "layers" {
        // Path lengths in a graph where each of n things leads to the next 1 to
        // args[3] of them: a thing has a length for each number of steps.
        let k: usize = args[3].parse()?;
        c = Changes::new();
        rule(vec![read("n/start", "a", "n")], &mut c)?;
        rule(
            vec![read("n/count", "b", "m"), read("n/next", "b", "a"), more()],
            &mut c,
        )?;
        c.associate(
            "n/start".parse()?,
            at(0),
            Value::UnsignedInt(0),
            Cardinality::Many,
        );
        for i in 0..n {
            for d in 1..=k {
                if i + d < n {
                    c.associate(
                        "n/next".parse()?,
                        at(i),
                        Value::Entity(at(i + d)),
                        Cardinality::Many,
                    );
                }
            }
        }
    } else if args[1] == "ring" {
        // Path lengths up to args[3] round a ring of n things.
        c = Changes::new();
        rule(vec![read("n/start", "a", "n")], &mut c)?;
        let bound: u128 = args[3].parse()?;
        let below = json!({"assert":"<","where":{"of":var("m"),"with":{"natural:":bound}}});
        let next = read("n/next", "b", "a");
        rule(vec![read("n/count", "b", "m"), next, below, more()], &mut c)?;
        for (i, to) in (0..n).map(|i| (i, (i + 1) % n)) {
            let (next, zero) = (Value::Entity(at(to)), Value::UnsignedInt(0));
            c.associate("n/next".parse()?, at(i), next, Cardinality::Many);
            c.associate("n/start".parse()?, at(i), zero, Cardinality::Many);
        }
    } else if args[1] == "mixed" {
        // n things, args[3] endless rules installed one after another, and
        // one that counts to args[5], installed after args[4] of them.
        c = Changes::new();
        rule(vec![read("n/start", "a", "n")], &mut c)?;
        for i in 0..n {
            let (zero, most) = (Value::UnsignedInt(0), Value::UnsignedInt(args[5].parse()?));
            c.associate("n/start".parse()?, at(i), zero, Cardinality::Many);
            c.associate("n/most".parse()?, at(i), most, Cardinality::Many);
        }
        arrive(&branch, session, c).await?;
        let (endless, place): (usize, usize) = (args[3].parse()?, args[4].parse()?);
        for i in 0..=endless {
            let mut c = Changes::new();
            if i == place {
                let below = json!({"assert":"<","where":{"of":var("m"),"with":var("most")}});
                let most = read("n/most", "a", "most");
                rule(vec![read("n/count", "a", "m"), most, below, more()], &mut c)?;
            } else {
                let step = json!({"assert":"math/sum","where":{"of":var("m"),"with":{"natural:":i+2},"is":var("n")}});
                rule(vec![read("n/count", "a", "m"), step], &mut c)?;
            }
            arrive(&branch, session, c).await?;
        }
        c = Changes::new();
    } else if args[1] == "pairs" {
        // Every pair of a chain of n links, one reachable from the other.
        c = Changes::new();
        rule(vec![read("n/next", "a", "n")], &mut c)?;
        rule(
            vec![read("n/count", "a", "m"), read("n/next", "m", "n")],
            &mut c,
        )?;
        for i in 0..n {
            link(&mut c, i)?;
        }
    } else if args[1] == "live" {
        let mut body = vec![read("n/count", "a", "m"), more()];
        if args.len() > 3 {
            body.push(read("n/count", "a", "o"));
        }
        rule(body, &mut c)?;
        for i in 1..n {
            c.associate(
                "n/start".parse()?,
                at(i),
                Value::UnsignedInt(0),
                Cardinality::Many,
            );
        }
    } else if args[1] == "typed" || args[1] == "gaps" {
        rule(vec![read("n/count", "a", "m"), more()], &mut c)?;
        for i in 1..n {
            c.associate(
                "n/start".parse()?,
                at(i),
                Value::UnsignedInt(0),
                Cardinality::Many,
            );
        }
    } else if args[1] == "wide" {
        // `rules` endless rules, each its own, over n starting things.
        let rules: usize = args[3].parse()?;
        for r in 0..rules {
            let step = json!({"assert":"math/sum","where":{"of":var("m"),"with":{"natural:":r+1},"is":var("n")}});
            rule(vec![read("n/count", "a", "m"), step], &mut c)?;
        }
        for i in 1..n {
            c.associate(
                "n/start".parse()?,
                at(i),
                Value::UnsignedInt(0),
                Cardinality::Many,
            );
        }
    } else {
        rule(vec![read("n/count", "a", "m"), more()], &mut c)?;
    }
    if args[1] == "bound" {
        // A count whose bound is a fact, moved around n: live beside afresh.
        c = Changes::new();
        rule(vec![read("n/start", "a", "n")], &mut c)?;
        rule(
            vec![
                read("n/count", "a", "m"),
                read("n/most", "a", "most"),
                json!({"assert":"<","where":{"of":var("m"),"with":var("most")}}),
                more(),
            ],
            &mut c,
        )?;
        c.associate(
            "n/start".parse()?,
            at(0),
            Value::UnsignedInt(0),
            Cardinality::Many,
        );
        let most = |b: usize| -> Result<Changes> {
            let mut c = Changes::new();
            c.associate(
                "n/most".parse()?,
                at(0),
                Value::UnsignedInt(b as u128),
                Cardinality::Many,
            );
            Ok(c)
        };
        arrive(&branch, session, c).await?;
        arrive(&branch, session, most(n - 3)?).await?;
        branch.refresh(session).await?;
        let mut s = branch.subscribe(asking()?);
        let mut held = s.poll(session).await?.unwrap().asserted.len() as i64;
        if args.get(3).is_some_and(|how| how == "add") {
            // Higher bounds are added one by one, the lower ones kept, then taken back.
            let ups: Vec<(usize, bool)> = (n - 2..=n + 3)
                .map(|b| (b, true))
                .chain((n - 2..=n + 3).rev().map(|b| (b, false)))
                .collect();
            for (b, add) in ups {
                let t = branch.transaction();
                let t = if add {
                    t.assert(most(b)?)
                } else {
                    t.retract(most(b)?)
                };
                t.commit().publish().perform(session).await?;
                let live = match s.poll(session).await {
                    Ok(p) => {
                        if let Some(p) = p {
                            held += p.asserted.len() as i64 - p.retracted.len() as i64;
                        }
                        format!("{held}")
                    }
                    Err(_) => "refused".into(),
                };
                let fresh = match branch
                    .query()
                    .select(asking()?)
                    .perform(session)
                    .try_vec()
                    .await
                {
                    Ok(r) => r.len().to_string(),
                    Err(_) => "refused".into(),
                };
                println!(
                    "{} bound {b}: live {live}, afresh {fresh}{} (evaluated {})",
                    if add { "add" } else { "drop" },
                    if live == fresh { "" } else { "  DIFFERS" },
                    s.recomputes()
                );
            }
            return Ok(());
        }
        let steps: Vec<usize> = (n - 2..=n + 3)
            .chain((n - 3..n + 3).rev())
            .chain([n + 50, n - 3])
            .collect();
        let mut before = n - 3;
        for b in steps {
            branch
                .transaction()
                .retract(most(before)?)
                .assert(most(b)?)
                .commit()
                .publish()
                .perform(session)
                .await?;
            before = b;
            let live = match s.poll(session).await {
                Ok(p) => {
                    if let Some(p) = p {
                        held += p.asserted.len() as i64 - p.retracted.len() as i64;
                    }
                    format!("{held}")
                }
                Err(_) => "refused".into(),
            };
            let fresh = match branch
                .query()
                .select(asking()?)
                .perform(session)
                .try_vec()
                .await
            {
                Ok(r) => r.len().to_string(),
                Err(_) => "refused".into(),
            };
            println!(
                "bound {b}: live {live}, afresh {fresh}{} (evaluated {})",
                if live == fresh { "" } else { "  DIFFERS" },
                s.recomputes()
            );
        }
        return Ok(());
    }
    arrive(&branch, session, c).await?;
    branch.refresh(session).await?;
    let base = peak();
    if args[1] == "gaps" {
        // How long a read holds the thread at a time.
        let mut read = Box::pin(async {
            let query = branch.query();
            let rows = query.select(asking()?).perform(session).try_vec().await?;
            Ok::<_, anyhow::Error>(rows.len())
        });
        let mut held = vec![];
        let begun = Instant::now();
        std::future::poll_fn(|context| {
            let start = Instant::now();
            let ended = read.as_mut().poll(context);
            held.push(start.elapsed());
            ended
        })
        .await?;
        let took = begun.elapsed();
        let start = Instant::now();
        drop(read);
        held.push(start.elapsed());
        let last = held.len() - 2;
        let mut by: Vec<_> = held.iter().copied().enumerate().collect();
        by.sort_by_key(|(_, held)| std::cmp::Reverse(*held));
        println!("gaps {:?}: {took:?}, {last} turns, longest {:?}", &args[2..], &by[..12]);
        return Ok(());
    }
    if args[1] == "typed" {
        // An endless rule over n things: a read after each of nine commits of
        // args[3]: a fact it does not read, one more that it does, or one that
        // it does in place of another; by a subscription or by a query.
        let live = args[4] == "live";
        let mut s = branch.subscribe(asking()?);
        let t = Instant::now();
        if live {
            s.poll(session).await?.unwrap();
        } else {
            let query = branch.query();
            query.select(asking()?).perform(session).try_vec().await?;
        }
        let first = t.elapsed();
        let (mut took, mut wrote) = (vec![], vec![]);
        for i in 0..9u128 {
            let fact = |the: &str, i: u128| -> Result<Changes> {
                let mut c = Changes::new();
                let value = Value::UnsignedInt(i);
                c.associate(the.parse()?, at(1), value, Cardinality::Many);
                Ok(c)
            };
            let t = branch.transaction();
            let t = match args[3].as_str() {
                "other" => t.assert(fact("o/other", i)?),
                "add" => t.assert(fact("n/start", i + 1)?),
                _ => t.retract(fact("n/start", i)?).assert(fact("n/start", i + 1)?),
            };
            let start = Instant::now();
            t.commit().publish().perform(session).await?;
            wrote.push(start.elapsed());
            let start = Instant::now();
            if live {
                s.poll(session).await?;
            } else {
                let query = branch.query();
                let rows = query.select(asking()?).perform(session).try_vec().await?;
                assert!(rows.len() >= n - 1);
            }
            took.push(start.elapsed());
        }
        took.sort();
        wrote.sort();
        println!(
            "typed {:?}: first {first:?}, then median {:?} (most {:?}), commit {:?}",
            &args[2..],
            took[4],
            took[8],
            wrote[4]
        );
        return Ok(());
    }
    if args[1] == "live" {
        // An endless rule over n things: a live read at a change that touches
        // it and at one that does not.
        let mut s = branch.subscribe(asking()?);
        let t = Instant::now();
        let f = s.poll(session).await?.unwrap();
        println!(
            "live {n}: first {:?} ({} rows)",
            t.elapsed(),
            f.asserted.len()
        );
        for (what, the) in [("other", "o/other"), ("touching", "n/start")] {
            for i in 0..3 {
                let mut c = Changes::new();
                c.associate(
                    the.parse()?,
                    at(n + 10 + i),
                    Value::UnsignedInt(0),
                    Cardinality::Many,
                );
                branch
                    .transaction()
                    .assert(c)
                    .commit()
                    .publish()
                    .perform(session)
                    .await?;
                let t = Instant::now();
                let p = s.poll(session).await?;
                println!(
                    "  {what}: {:?} ({:?} new) evaluated {} peak {} KiB",
                    t.elapsed(),
                    p.map(|p| p.asserted.len()),
                    s.recomputes(),
                    peak()
                );
            }
        }
        return Ok(());
    }
    if args[1] != "path" {
        for _ in 0..3 {
            let t = Instant::now();
            let got = branch
                .query()
                .select(asking()?)
                .perform(session)
                .try_vec()
                .await;
            println!(
                "{} {:?}: {:?} {} peak {} KiB (before {base})",
                args[1],
                &args[2..],
                t.elapsed(),
                got.map(|r| format!("{} rows", r.len()))
                    .unwrap_or_else(|e| e.to_string()),
                peak()
            );
        }
        return Ok(());
    }
    let mut s = branch.subscribe(asking()?);
    let t = Instant::now();
    let first = s.poll(session).await?.unwrap();
    println!(
        "path {n}: first {:?} ({} rows)",
        t.elapsed(),
        first.asserted.len()
    );
    let (mut add, mut del) = (vec![], vec![]);
    for _ in 0..9 {
        let mut c = Changes::new();
        link(&mut c, n)?;
        branch
            .transaction()
            .assert(c)
            .commit()
            .publish()
            .perform(session)
            .await?;
        let t = Instant::now();
        let p = s.poll(session).await?.unwrap();
        add.push(t.elapsed());
        assert_eq!(p.asserted.len(), 1);
        let mut c = Changes::new();
        link(&mut c, n)?;
        branch
            .transaction()
            .retract(c)
            .commit()
            .publish()
            .perform(session)
            .await?;
        let t = Instant::now();
        let p = s.poll(session).await?.unwrap();
        del.push(t.elapsed());
        assert_eq!(p.retracted.len(), 1);
    }
    add.sort();
    del.sort();
    println!(
        "  one link added: {:?}, one retracted: {:?} (medians of 9); full evaluations {}",
        add[4],
        del[4],
        s.recomputes()
    );
    Ok(())
}

/// The facts of a shape in an order shuffled by `seed`, in eight commits, a
/// subscription polled after each: live beside afresh. The rules come before,
/// in between and after, by the seed, in one order of installs.
async fn edge<S: dialog_peer::PeerSpace>(
    session: &dialog_peer::Peer<S, dialog_peer::Session>,
    branch: &dialog_repository::Branch,
    mut seed: u64,
    shape: &str,
    args: &[String],
) -> Result<()> {
    let at = |i: usize| -> Entity { format!("a:{i}").parse().unwrap() };
    let (n, most): (usize, u128) = (args[0].parse()?, args[1].parse()?);
    let below = json!({"assert":"<","where":{"of":var("m"),"with":var("most")}});
    let up = |by: usize| json!({"assert":"math/sum","where":{"of":var("m"),"with":{"natural:":by},"is":var("n")}});
    let bounded = vec![read("n/count", "a", "m"), read("n/most", "a", "most"), below.clone(), more()];
    let rules = match shape {
        "days" => vec![bounded],
        "self" => {
            let mut body = bounded;
            body.push(read("n/count", "a", "o"));
            vec![body]
        }
        "ring" => vec![vec![
            read("n/count", "b", "m"), read("n/next", "b", "a"), read("n/most", "a", "most"), below, more(),
        ]],
        "beside" => vec![
            vec![read("n/count", "a", "m"), up(2)],
            vec![read("n/count", "a", "m"), up(3)],
            vec![read("n/count", "a", "m"), up(4)],
            bounded,
        ],
        _ => anyhow::bail!("a shape"),
    };
    let mut facts = Vec::new();
    for i in 0..n {
        facts.push(("n/start", i, Value::UnsignedInt(0)));
        facts.push(("n/most", i, Value::UnsignedInt(most)));
        if shape == "ring" {
            facts.push(("n/next", i, Value::Entity(at((i + 1) % n))));
        }
    }
    let mut next = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (seed >> 33) as usize
    };
    for i in (1..facts.len()).rev() {
        facts.swap(i, next() % (i + 1));
    }
    let mut when: Vec<usize> = rules.iter().map(|_| next() % 9).collect();
    when.sort();
    let mut first = Changes::new();
    rule(vec![read("n/start", "a", "n")], &mut first)?;
    arrive(branch, session, first).await?;
    let mut s = branch.subscribe(asking()?);
    let mut live = 0i64;
    let mut rules = rules.into_iter().zip(when).peekable();
    let size = facts.len().div_ceil(8);
    for step in 0..9 {
        while let Some((body, _)) = rules.next_if(|(_, when)| *when == step) {
            let mut c = Changes::new();
            rule(body, &mut c)?;
            arrive(branch, session, c).await?;
        }
        if let Some(part) = facts.chunks(size).nth(step) {
            let mut c = Changes::new();
            for (the, i, is) in part {
                c.associate(the.parse()?, at(*i), is.clone(), Cardinality::Many);
            }
            arrive(branch, session, c).await?;
        }
        if let Some(p) = s.poll(session).await? {
            live += p.asserted.len() as i64 - p.retracted.len() as i64;
        }
    }
    let fresh = branch.query().select(asking()?).perform(session).try_vec().await?.len() as i64;
    println!("{shape} {args:?}: live {live}, afresh {fresh}{}", if live == fresh { "" } else { " DIFFERS" });
    Ok(())
}
