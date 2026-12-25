#![allow(deprecated, dead_code)]
use anyhow::{Result, bail};
use dialog_notation::apply::Writer;
use dialog_notation::{Analyzer, Step, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;
use dialog_repository::helpers::arrive;

#[path = "support/filesystem.rs"]
mod filesystem;

struct Replica<E> {
    operator: E,
    branch: Branch,
    analyzer: Analyzer,
}

impl<E: Writer> Replica<E> {
    fn new(operator: E, branch: Branch) -> Result<Self> {
        Ok(Replica {
            operator,
            branch,
            analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
        })
    }
    async fn write(&mut self, text: &str) -> Result<Vec<String>> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("REFUSED {text}: {}", refused.message);
        }
        let applied = apply(&mut self.analyzer, &self.branch, &checked, &self.operator).await?;
        let mut rows = Vec::new();
        for form in applied.answers.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }
    async fn say(&mut self, text: &str) {
        match self.write(text).await {
            Ok(rows) => println!("  {text}\n    => {rows:?}"),
            Err(error) => println!("  {text}\n    => ERR {error}"),
        }
    }
}

macro_rules! open {
    ($name:ident) => {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        #[allow(unused_mut)]
        let mut $name = Replica::new(operator, branch)?;
    };
}

/// Two branches write one cell apart, are merged, and the cell is written.
#[tokio::test]
async fn t759() -> Result<()> {
    for (first, second, third) in [(5, 7, 3), (7, 5, 3)] {
        println!("#759 {first} {second} then {third}");
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let claims = "(claim (:c/n integer) :app.c/n)
            (concept (?c :c/top {:n (max ?n)}) (?c :c/n ?n))";
        let a = repo.branch("a").open().perform(&operator).await?;
        let b = repo.branch("b").open().perform(&operator).await?;
        let mut a = Replica::new(operator.clone(), a)?;
        let mut b = Replica::new(operator.clone(), b)?;
        a.write(claims).await?;
        b.write(claims).await?;
        a.write(&format!("(assert (c:1 :c/n {first}))")).await?;
        b.write(&format!("(assert (c:1 :c/n {second}))")).await?;
        a.branch.set_upstream(&b.branch).perform(&operator).await?;
        a.branch
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        for write in [
            String::new(),
            format!("(assert (c:1 :c/n {third}))"),
            format!("(retract (c:1 :c/n {third}))"),
        ] {
            if !write.is_empty() {
                a.say(&write).await;
            }
            for read in [
                "(select (?c :c/n ?n))",
                "(select (?c :c/n (max ?n)))",
                "(select (?c :c/top {:n ?n}))",
            ] {
                a.say(read).await;
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn t804() -> Result<()> {
    for star in ["", "*"] {
        for (label, premises) in [
            ("both", "(?e :evt/user ?u) (?e :evt/kindS ?k)"),
            ("kind alone", "(?e :evt/kindS ?k)"),
            ("unnamed", "(_ :evt/kindS ?k) (?e :evt/kindS ?k)"),
        ] {
            println!("#804 {label} kind{star}");
            open!(space);
            let on = |text: &str| text.replace("kindS", &format!("kind{star}"));
            space.write(&on("(claim (:evt/user text) :app.evt/user) (claim (:evt/kindS text) :app.evt/kind) (claim (:mirror/from entity) :app.mirror/from) (claim (:log/seen* text) :app.log/seen) (claim (:rule/error* text) :dialog.rule/error)")).await?;
            space.write(&on(r#"(assert (evt:1 :evt/user "alice")) (assert (evt:1 :evt/kindS "click")) (assert (evt:2 :evt/user "bob")) (assert (evt:2 :evt/kindS "view")) (assert (evt:9 :evt/user "carol")) (assert (evt:9 :mirror/from evt:1))"#)).await?;
            space
                .say(&on(
                    "(deduce (?e :evt/kindS ?k) (?e :mirror/from ?o) (?o :evt/kindS ?k))",
                ))
                .await;
            space.say(&on("(select (?e :evt/kindS ?k))")).await;
            space
                .say(&on(&format!(
                    "(induce {{:when #{{{premises}}} :assert #{{(?e :log/seen* ?k)}}}})"
                )))
                .await;
            space
                .say(&on(r#"(assert (evt:1 :evt/kindS "scroll"))"#))
                .await;
            space.say(&on("(select (?e :evt/kindS ?k))")).await;
            space.say("(select (?e :log/seen* ?k))").await;
            space.say("(select (?r :rule/error* ?v))").await;
        }
    }
    Ok(())
}

#[tokio::test]
async fn t941() -> Result<()> {
    println!("#941");
    open!(space);
    space
        .say("(claim (:doc/block* {position text}) :app.doc.block)")
        .await;
    for name in ["N", "N00000", "N1", "note"] {
        space
            .say(&format!("(claim (:raw/{name} text) :app.doc.block/{name})"))
            .await;
        space
            .say(&format!("(assert (doc:1 :raw/{name} \"{name}\"))"))
            .await;
        space
            .say(&format!(
                "(assert (doc:1 :doc/block* {{\"{name}\" \"member {name}\"}}))"
            ))
            .await;
    }
    space.say("(select (doc:1 :doc/block* {?at ?t}))").await;
    space.say("(select (doc:1 :raw/N00000 ?t))").await;
    space.say(r#"(claim (:p/put {:at text :t text}) :app.p/put) (induce {:when #{(_ :p/put! {:at ?at :t ?t})} :assert #{(doc:2 :doc/block* {?at ?t})}})"#).await;
    space
        .say(r#"(:p/put! {:at "N00000" :t "through a rule"})"#)
        .await;
    space
        .say(r#"(:p/put! {:at "N" :t "through a rule"})"#)
        .await;
    space.say("(select (doc:2 :doc/block* {?at ?t}))").await;
    space.say("(claim (:rule/aside* text) {:the :dialog.rule/set-aside}) (select (?r :rule/aside* ?v :in :session))").await;
    Ok(())
}

#[tokio::test]
async fn t689() -> Result<()> {
    println!("#689");
    open!(space);
    space
        .say("(claim (:x/n integer) :app.x/n) (assert (x:1 :x/n 1))")
        .await;
    space.say("(assert (x:1 :x/n 2))").await;
    for kind in ["natural", "natural:64", "integer", "number", "any", "text"] {
        let name = kind.replace(':', "");
        space
            .say(&format!(
                "(claim (:rev/{name} {kind}) :dialog.revision/edition)"
            ))
            .await;
        space.say(&format!("(select (?r :rev/{name} ?e))")).await;
    }
    space
        .say("(claim (:rev/issuer entity) :dialog.revision/issuer) (select (?r :rev/issuer ?e))")
        .await;
    Ok(())
}

/// One poll, and one read, while another handle commits.
#[tokio::test]
async fn t678() -> Result<()> {
    for heads in ["poll", "fresh select"] {
        let root = tempfile::tempdir()?;
        let (operator, branch) = filesystem::branch(root.path()).await?;
        let mut space = Replica::new(operator.clone(), branch.clone())?;
        let all = |n: usize| -> String {
            (0..24)
                .map(|at| format!("(assert (p:{at} :p/n {n} :p/m {n}))"))
                .collect()
        };
        space.write("(claim (:p/n integer) :app.p/n) (claim (:p/m integer) :app.p/m) (concept (?p :p/both {:n ?n :m ?m}) (?p :p/n ?n) (?p :p/m ?m))").await?;
        space.write(&all(0)).await?;
        let checked = check(
            &space.analyzer.clone(),
            "(select (?p :p/both {:n ?n :m ?m}))",
        );
        let Some(Step::Query(query)) = checked.steps().iter().find(|s| matches!(s, Step::Query(_)))
        else {
            bail!("no query");
        };
        let mut live = branch.subscribe(query.select.clone());
        live.poll(&operator).await?;
        let done = std::cell::Cell::new(false);
        let commits = async {
            for n in 1..=40 {
                space.write(&all(n)).await?;
            }
            done.set(true);
            Ok::<_, anyhow::Error>(())
        };
        let polls = async {
            let (mut mixed, mut polled, mut example) = (0, 0, None);
            loop {
                let last = done.get();
                if heads == "fresh select" {
                    live = branch.subscribe(query.select.clone());
                }
                live.poll(&operator).await?;
                polled += 1;
                let mut rows = live
                    .results()
                    .iter()
                    .map(|row| Ok(query.row(row)?.to_string()))
                    .collect::<Result<Vec<_>>>()?;
                rows.sort();
                let kinds: std::collections::BTreeSet<_> = rows
                    .iter()
                    .map(|row| row.split_once('{').map(|x| x.1.to_string()))
                    .collect();
                if kinds.len() != 1 || rows.len() != 24 {
                    mixed += 1;
                    example.get_or_insert((rows.len(), kinds));
                }
                if last {
                    break;
                }
                tokio::task::yield_now().await;
            }
            println!(
                "#678 {heads}: {polled} polls, {mixed} mixed heads, {} maintained, {} recomputed, {example:?}",
                live.maintenances(),
                live.recomputes()
            );
            Ok::<_, anyhow::Error>(())
        };
        let (a, b) = futures_util::join!(commits, polls);
        a?;
        b?;
    }
    Ok(())
}

/// A rule a peer wrote that is no rule here derives what an inductive
/// rule reads: what does the commit say?
#[tokio::test]
async fn t919() -> Result<()> {
    use dialog_corpus::{Cardinality, Changes, Update as _, Value};
    println!("#919");
    open!(space);
    space.say(r#"(claim (:d/title text) :app.d/title) (claim (:d/label* text) :app.d/label) (claim (:d/copy* text) :app.d/copy) (deduce (?d :d/label* ?t) (?d :d/title ?t)) (induce {:when #{(?d :d/label* ?l)} :assert #{(?d :d/copy* ?l)}})"#).await;
    let mut foreign = Changes::new();
    for (the, is) in [
        (
            "dialog.rule/derives",
            Value::Entity("on:app.d/label".parse()?),
        ),
        ("dialog.rule/source", Value::Bytes(vec![0xff, 0])),
    ] {
        foreign.associate(the.parse()?, "rule:broken".parse()?, is, Cardinality::Many);
    }
    for (the, is) in [
        ("dialog.rule/on", Value::Entity("on:app.d/title".parse()?)),
        ("dialog.rule/source", Value::Bytes(vec![0xff, 1])),
    ] {
        foreign.associate(
            the.parse()?,
            "rule:deafinduce".parse()?,
            is,
            Cardinality::Many,
        );
    }
    arrive(&space.branch, &space.operator, foreign).await?;
    space.branch.refresh(&space.operator).await?;
    let checked = check(&space.analyzer, r#"(assert (d:1 :d/title "T"))"#);
    let applied = apply(&mut space.analyzer, &space.branch, &checked, &space.operator).await?;
    println!(
        "  commit: diagnostics {:?} report {:?}",
        applied.diagnostics, applied.report
    );
    space.say("(select (?d :d/copy* ?t))").await;
    space.say("(claim (:rule/aside* text) {:the :dialog.rule/set-aside}) (select (?r :rule/aside* ?v :in :session))").await;
    space
        .say("(claim (:rule/error* text) :dialog.rule/error) (select (?r :rule/error* ?v))")
        .await;
    space
        .say("(claim (:rule/invalid* any) :dialog.rule/invalid) (select (?r :rule/invalid* ?v))")
        .await;
    Ok(())
}

/// Commits from another thread while this one polls.
#[tokio::test]
async fn t678_threads() -> Result<()> {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    const N: usize = 300;
    for kind in ["maintained", "first poll", "maintained, no rule"] {
        let root = tempfile::tempdir()?;
        let (operator, branch) = filesystem::branch(root.path()).await?;
        let mut space = Replica::new(operator.clone(), branch.clone())?;
        let all = |n: usize| -> String {
            (0..N)
                .map(|at| format!("(assert (p:{at} :p/n {n} :p/m {n}))"))
                .collect()
        };
        space.write("(claim (:p/n integer) :app.p/n) (claim (:p/m integer) :app.p/m) (concept (?p :p/both {:n ?n :m ?m}) (?p :p/n ?n) (?p :p/m ?m))").await?;
        space.write(&all(0)).await?;
        let select = if kind.ends_with("rule") {
            "(select (?p {:p/n ?n :p/m ?m}))"
        } else {
            "(select (?p :p/both {:n ?n :m ?m}))"
        };
        let checked = check(&space.analyzer.clone(), select);
        let Some(Step::Query(query)) = checked.steps().iter().find(|s| matches!(s, Step::Query(_)))
        else {
            println!(
                "#678 {kind}: {:?}",
                checked.refusals().next().map(|r| r.message.clone())
            );
            continue;
        };
        let done = Arc::new(AtomicBool::new(false));
        let finished = done.clone();
        let writer = std::thread::spawn(move || -> Result<()> {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            let result = runtime.block_on(async {
                for n in 1..=120 {
                    space
                        .write(
                            &(0..N)
                                .map(|at| format!("(assert (p:{at} :p/n {n} :p/m {n}))"))
                                .collect::<String>(),
                        )
                        .await?;
                }
                Ok(())
            });
            finished.store(true, Ordering::SeqCst);
            result
        });
        let mut live = branch.subscribe(query.select.clone());
        live.poll(&operator).await?;
        let (mut polled, mut during, mut mixed, mut torn, mut example) = (0, 0, 0, 0, None);
        loop {
            let last = done.load(Ordering::SeqCst);
            if kind == "first poll" {
                live = branch.subscribe(query.select.clone());
            }
            let before = branch.revision();
            live.poll(&operator).await?;
            polled += 1;
            if branch.revision() != before {
                during += 1;
            }
            let mut heads = std::collections::BTreeMap::new();
            for row in live.results() {
                let row = query.row(row)?.to_string();
                let said = row.split_once('{').map(|x| x.1.to_string()).unwrap_or(row);
                *heads.entry(said).or_insert(0) += 1;
            }
            if heads.keys().any(|k| {
                let n: Vec<&str> = k
                    .split(|c: char| !c.is_ascii_digit())
                    .filter(|x| !x.is_empty())
                    .collect();
                n.len() == 2 && n[0] != n[1]
            }) {
                torn += 1;
            }
            if heads.len() != 1 {
                mixed += 1;
                example.get_or_insert(heads.clone());
            }
            if last {
                println!(
                    "#678 {kind}: {polled} polls, head moved during {during}, {mixed} gave rows of two heads, {torn} a row of two heads; e.g. {example:?}; at the end {heads:?}; maintained {}",
                    live.maintenances()
                );
                break;
            }
        }
        writer.join().expect("the writer")?;
    }
    Ok(())
}

/// Every head holds p:0 and p:99 equal. A write of all 300 is followed at
/// once by writes of the two.
#[tokio::test]
async fn t678_pair() -> Result<()> {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    const N: usize = 300;
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    let mut space = Replica::new(operator.clone(), branch.clone())?;
    space.write("(claim (:p/n integer) :app.p/n) (claim (:p/m integer) :app.p/m) (concept (?p :p/both {:n ?n :m ?m}) (?p :p/n ?n) (?p :p/m ?m))").await?;
    let all = |n: usize| -> String {
        (0..N)
            .map(|at| format!("(assert (p:{at} :p/n {n} :p/m {n}))"))
            .collect()
    };
    space.write(&all(0)).await?;
    let checked = check(
        &space.analyzer.clone(),
        "(select (?p :p/both {:n ?n :m ?m}))",
    );
    let Some(Step::Query(query)) = checked.steps().iter().find(|s| matches!(s, Step::Query(_)))
    else {
        bail!("no query");
    };
    let done = Arc::new(AtomicBool::new(false));
    let finished = done.clone();
    let writer = std::thread::spawn(move || -> Result<()> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let result = runtime.block_on(async {
            let mut n = 0;
            for _ in 0..60 {
                n += 1;
                space
                    .write(
                        &(0..N)
                            .map(|at| format!("(assert (p:{at} :p/n {n} :p/m {n}))"))
                            .collect::<String>(),
                    )
                    .await?;
                for _ in 0..12 {
                    n += 1;
                    space
                        .write(&format!(
                            "(assert (p:0 :p/n {n} :p/m {n})) (assert (p:99 :p/n {n} :p/m {n}))"
                        ))
                        .await?;
                }
            }
            Ok(())
        });
        finished.store(true, Ordering::SeqCst);
        result
    });
    let mut live = branch.subscribe(query.select.clone());
    live.poll(&operator).await?;
    let (mut polled, mut during, mut mixed, mut example, mut again) = (0, 0, 0, None, 0);
    let mut was = false;
    loop {
        let last = done.load(Ordering::SeqCst);
        let before = branch.revision();
        live.poll(&operator).await?;
        polled += 1;
        during += usize::from(branch.revision() != before);
        let mut pair = Vec::new();
        for row in live.results() {
            let row = query.row(row)?.to_string();
            if row.starts_with("(p:0 ") || row.starts_with("(p:99 ") {
                pair.push(row);
            }
        }
        let ends: std::collections::BTreeSet<_> = pair
            .iter()
            .map(|row| row.split_once('{').map(|x| x.1.to_string()))
            .collect();
        let bad = ends.len() != 1;
        if bad {
            mixed += 1;
            example.get_or_insert(pair.clone());
        }
        again += usize::from(bad && was);
        was = bad;
        if last {
            println!(
                "#678 pair: {polled} polls, head moved during {during}, {mixed} said two unequal ({again} twice running), e.g. {example:?}; at the end {pair:?}; maintained {}",
                live.maintenances()
            );
            break;
        }
    }
    writer.join().expect("the writer")?;
    Ok(())
}

#[tokio::test]
async fn t941_engine() -> Result<()> {
    use dialog_corpus::{Cardinality, Changes, Update as _, Value};
    println!("#941 engine");
    open!(space);
    space.write("(claim (:doc/block* {position text}) :app.doc.block) (claim (:rule/aside* text) {:the :dialog.rule/set-aside}) (claim (:doc/any* {text text}) :app.doc.block)").await.map_err(|e| println!("{e}")).ok();
    space
        .write("(claim (:doc/block* {position text}) :app.doc.block)")
        .await?;
    for name in ["N", "N00000"] {
        let mut changes = Changes::new();
        changes.associate(
            format!("app.doc.block/{name}").parse()?,
            "doc:1".parse()?,
            Value::String(name.into()),
            Cardinality::Many,
        );
        let landed = space
            .branch
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(&space.operator)
            .await;
        println!(
            "  {name}: {:?}",
            landed.map(|_| "landed").map_err(|e| e.to_string())
        );
    }
    space.say("(select (doc:1 :doc/block* {?at ?t}))").await;
    Ok(())
}
