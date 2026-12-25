//! What stack a rule of many premises, or a chain of rules, takes to be
//! read, subscribed to and committed beside: `ZZ_KIND`, `ZZ_N` (how many)
//! and `ZZ_STACK` (KiB). Everything is written on a large stack, as a peer
//! would have done; only the reading is on the small one. An overflow ends
//! the process, so run one case a process.

use crate::helpers::test_repo;
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::Output as _;
use dialog_query::rule::{DeductiveRuleDescriptor, InductiveRuleDescriptor};
use dialog_query::{ConceptQuery, Parameters, Term};
use serde_json::{Value as Json, json};
use std::time::Instant;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn concept(the: &str) -> Json {
    json!({ "with": { "v": { "the": the, "as": "text:", "cardinality": "many" } } })
}

fn read(the: &str, is: Json) -> Json {
    json!({ "assert": concept(the), "where": { "this": var("this"), "v": is } })
}

fn asking(the: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("v".into(), Term::var("v"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(concept(the))?,
        terms,
    })
}

fn rules(kind: &str, n: usize) -> (Vec<Json>, bool) {
    let body = |when: Vec<Json>, unless: Vec<Json>| {
        let mut all = vec![read("p/a", var("v"))];
        all.extend(when);
        json!({ "deduce": concept("log/x"), "when": all, "unless": unless })
    };
    let each = |premise: &dyn Fn(usize) -> Json| (0..n).map(premise).collect::<Vec<_>>();
    match kind {
        "unless" => (vec![body(vec![], each(&|at| read("p/a", json!(format!("t{at}")))))], true),
        "unequal" => (
            vec![body(vec![], each(&|at| {
                json!({ "assert": "==", "where": { "this": var("v"), "is": format!("t{at}") } })
            }))],
            true,
        ),
        "reads" => (vec![body(each(&|_| read("p/a", json!("yes"))), vec![])], true),
        "binding" => (vec![body(each(&|at| read("p/a", var(&format!("y{at}")))), vec![])], true),
        "chain" => (
            (0..n)
                .map(|at| {
                    let of = if at == 0 { "log/x".into() } else { format!("chain/r{at}") };
                    let from = if at + 1 == n { "p/a".into() } else { format!("chain/r{}", at + 1) };
                    json!({ "deduce": concept(&of), "when": [read(&from, var("v"))] })
                })
                .collect(),
            false,
        ),
        other => panic!("no kind {other}"),
    }
}

fn knob(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime")
}

#[test]
fn zz_stack() -> Result<()> {
    let Some(kind) = knob("ZZ_KIND") else {
        return Ok(());
    };
    let n: usize = knob("ZZ_N").unwrap_or("1".into()).parse()?;
    let stack: usize = knob("ZZ_STACK").unwrap_or("2048".into()).parse()?;
    let (rules, induces) = rules(&kind, n);
    let (session, repo) = std::thread::Builder::new()
        .stack_size(1 << 30)
        .spawn(move || {
            runtime().block_on(async {
                let (session, peer) = test_session_with_peer().await;
                let repo = test_repo(&session, &peer).await;
                let branch = repo.branch("main").open().perform(&session).await?;
                let mut write = branch.transaction();
                for rule in &rules {
                    let made = serde_json::from_value::<DeductiveRuleDescriptor>(rule.clone())?;
                    write = write.assert(&made.compile()?);
                    if induces {
                        let mut rule = rule.clone();
                        rule.as_object_mut().expect("a map").remove("deduce");
                        rule["assert!"] = concept("log/i");
                        let made = serde_json::from_value::<InductiveRuleDescriptor>(rule)?;
                        write = write.assert(&made.compile()?);
                    }
                }
                let mut facts = Changes::new();
                facts.associate("p/a".parse()?, "x:1".parse()?, Value::String("yes".into()), Cardinality::Many);
                write.assert(facts).commit().publish().perform(&session).await?;
                anyhow::Ok((session, repo))
            })
        })?
        .join()
        .expect("written")?;
    println!("ZZ {kind} {n}: written");
    std::thread::Builder::new()
        .stack_size(stack << 10)
        .spawn(move || {
            runtime().block_on(async {
                let start = Instant::now();
                let branch = repo.branch("main").load().perform(&session).await?;
                let rows = branch.query().select(asking("log/x")?).perform(&session).try_vec().await?;
                println!("ZZ {kind} {n}: selected {} in {:?}", rows.len(), start.elapsed());
                let mut live = branch.subscribe(asking("log/x")?);
                live.poll(&session).await?;
                println!("ZZ {kind} {n}: polled");
                let mut facts = Changes::new();
                facts.associate("p/a".parse()?, "x:2".parse()?, Value::String("yes".into()), Cardinality::Many);
                branch.transaction().assert(facts).commit().publish().perform(&session).await?;
                println!("ZZ {kind} {n}: committed");
                live.poll(&session).await?;
                println!("ZZ {kind} {n}: DONE {:?}", start.elapsed());
                anyhow::Ok(())
            })
        })?
        .join()
        .expect("read")
}
