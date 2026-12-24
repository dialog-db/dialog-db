use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::attribute::Relation;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{AttributeStatement, Cardinality};
use serde_json::{Value as Json, json};
use crate::HeldCaches;
use crate::helpers::{Counting, test_repo};

fn var(name: &str) -> Json { json!({ "?": { "name": name } }) }
fn one(the: &str, is: &str) -> Result<Changes> { of("doc:1", the, is) }
fn of(of: &str, the: &str, is: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    AttributeStatement {
        the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
        of: of.parse::<Entity>()?,
        is: Value::String(is.into()),
        cardinality: Some(Cardinality::One),
    }.assert(&mut changes);
    Ok(changes)
}
fn rule(head: Json, when: Vec<Json>, into: &mut Changes) -> Result<()> {
    let rule: DeduceDescriptor = serde_json::from_value(json!({ "deduce": [head], "when": when }))?;
    rule.compile()?.assert(into);
    Ok(())
}
fn read(the: &str, is: &str) -> Json {
    json!({ "assert": { "the": { "symbol:": the }, "cardinality": "one" }, "where": { "of": var("this"), "is": var(is) } })
}

fn number(of: &str, the: &str, is: u128) -> Result<Changes> {
    let mut changes = Changes::new();
    AttributeStatement {
        the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
        of: of.parse::<Entity>()?,
        is: Value::UnsignedInt(is),
        cardinality: Some(Cardinality::One),
    }.assert(&mut changes);
    Ok(changes)
}
#[dialog_common::test]
async fn times() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    for the in ["doc/tag", "doc.tags/a"] {
        for kind in ["none", "settles", "never"] {
            for held in [1usize, 100, 300] {
                for (what, writes, is) in [("again", 1usize, 1u128), ("again", 50, 1), ("other", 1, 2)] {
                    if writes > held { continue; }
                    let repo = test_repo(&peers.0, &peers.1).await;
                    let branch = repo.branch("main").open().perform(env).await?;
                    let mut data = Changes::new();
                    for n in 0..held {
                        data.merge(number(&format!("held:{n}"), the, 1)?);
                        data.merge(one_of(&format!("held:{n}"), "doc/key", "a")?);
                    }
                    let keyed = the == "doc.tags/a";
                    let name = match keyed { true => json!({ "domain": "doc.tags", "keyed": "dictionary" }), false => json!(the) };
                    let mut head = json!({ "attribute": { "the": name, "cardinality": "many" }, "of": var("this"), "is": var("next") });
                    if keyed { head["key"] = var("key"); }
                    let mut rules = Changes::new();
                    match kind {
                        "none" => {}
                        "settles" => {
                            let mut when = vec![read("doc/seed", "next")];
                            if keyed { when.push(read("doc/key", "key")); }
                            rule(head, when, &mut rules)?;
                        }
                        _ => {
                            let symbol = match keyed { true => name.clone(), false => json!({ "symbol:": the }) };
                            let mut of = json!({ "of": var("this"), "is": var("n") });
                            if keyed { of["key"] = var("key"); }
                            rule(head, vec![
                                json!({ "assert": { "the": symbol, "cardinality": "many" }, "where": of }),
                                json!({ "assert": "math/sum", "where": { "of": var("n"), "with": 1, "is": var("next") } }),
                            ], &mut rules)?;
                        }
                    }
                    for changes in [data, rules] {
                        branch.transaction().assert(changes).commit().publish().perform(env).await?;
                        branch.refresh(env).await?;
                    }
                    let mut written = Changes::new();
                    for n in 0..writes { written.merge(number(&format!("held:{n}"), the, is)?); }
                    let at = std::time::Instant::now();
                    let done = branch.transaction().assert(written).commit().publish().perform(env).await;
                    println!("REWRITE {the} rule={kind} held={held} {what}x{writes}: {:.1} ms{}", at.elapsed().as_secs_f64() * 1e3, match done { Ok(_) => String::new(), Err(error) => format!(" REFUSED {}", &error.to_string().chars().take(90).collect::<String>()) });
                }
            }
        }
    }
    Ok(())
}
fn one_of(entity: &str, the: &str, is: &str) -> Result<Changes> { of(entity, the, is) }

#[dialog_common::test]
async fn trips() -> Result<()> {
    for count in [1000usize, 3000] {
        let peers = test_session_with_peer().await;
        let env = &peers.0;
        let repo = test_repo(&peers.0, &peers.1).await;
        let branch = repo.branch("main").open().perform(env).await?;
        let mut rules = Changes::new();
        for n in 0..count {
            rule(json!({ "attribute": { "the": format!("other.of{n}/name"), "cardinality": "one" }, "of": var("this"), "is": var("label") }), vec![read(&format!("other.of{n}/label"), "label")], &mut rules)?;
        }
        rule(json!({ "attribute": { "the": "doc/tag", "cardinality": "one" }, "of": var("this"), "is": var("label") }), vec![read("doc/label", "label")], &mut rules)?;
        rule(json!({ "attribute": { "the": { "domain": "doc.tags", "keyed": "dictionary" }, "cardinality": "one" }, "of": var("this"), "key": var("key"), "is": var("label") }), vec![read("doc/label", "label"), read("doc/key", "key")], &mut rules)?;
        for changes in [rules, one("doc/label", "d")?, one("doc/key", "a")?, one("doc.tags/a", "x")?, one("doc/tag", "x")?] {
            branch.transaction().assert(changes).commit().publish().perform(env).await?;
            branch.refresh(env).await?;
        }
        for raising in [false, true] {
            let branch = repo.branch("main").load().perform(env).await?;
            if raising {
                let mut counts = Changes::new();
                {
                    let the = json!("doc/tag");
                    rule(json!({ "attribute": { "the": the, "cardinality": "many" }, "of": var("this"), "is": var("next") }), vec![
                        json!({ "assert": { "the": { "symbol:": the }, "cardinality": "many" }, "where": { "of": var("this"), "is": var("n") } }),
                        json!({ "assert": "math/sum", "where": { "of": var("n"), "with": 1, "is": var("next") } }),
                    ], &mut counts)?;
                    let the = json!({ "domain": "doc.tags", "keyed": "dictionary" });
                    rule(json!({ "attribute": { "the": the, "cardinality": "many" }, "of": var("this"), "key": var("key"), "is": var("next") }), vec![
                        json!({ "assert": { "the": the, "cardinality": "many" }, "where": { "of": var("this"), "key": var("key"), "is": var("n") } }),
                        json!({ "assert": "math/sum", "where": { "of": var("n"), "with": 1, "is": var("next") } }),
                    ], &mut counts)?;
                }
                branch.transaction().assert(counts).commit().publish().perform(env).await?;
                branch.refresh(env).await?;
                for the in ["doc/tag", "doc.tags/a"] {
                    let mut n = Changes::new();
                    AttributeStatement { the: Relation::from(the.parse::<dialog_corpus::Relation>()?), of: "doc:1".parse::<Entity>()?, is: Value::UnsignedInt(1), cardinality: Some(Cardinality::Many) }.assert(&mut n);
                    branch.transaction().assert(n).commit().publish().perform(env).await.ok();
                    branch.refresh(env).await?;
                }
            }
            for the in ["doc/other", "doc/tag", "doc.tags/a", "doc.free/a"] {
                let mut told = Vec::new();
                // cold; after another relation; after another entity of the
                // same relation; after the same cell.
                for (n, before) in [None, Some(("doc:1", "zoo/first")), Some(("doc:2", the))].into_iter().enumerate() {
                    let same = format!("again{raising}{n}");
                    {
                        let branch = repo.branch("main").load().perform(env).await?;
                        branch.transaction().assert(one(the, &same)?).commit().publish().perform(env).await.ok();
                        branch.refresh(env).await?;
                    }
                    HeldCaches::of(env).release(&repo.did());
                    let branch = repo.branch("main").load().perform(env).await?;
                    if let Some((entity, relation)) = before {
                        branch.transaction().assert(of(entity, relation, &format!("{the}{raising}{n}"))?).commit().publish().perform(env).await.ok();
                        branch.refresh(env).await?;
                    }
                    let cold = Counting::new(env.clone());
                    let (done, rounds) = cold.in_rounds(branch.transaction().assert(one(the, &same)?).commit().publish().perform(&cold)).await;
                    told.push(format!("{}/{}{}", rounds.len(), cold.block_reads(), if done.is_err() { "!" } else { "" }));
                }
                println!("AGAINTRIPS {count} raising={raising} {the}: {}", told.join("  "));
            }
        }
    }
    Ok(())
}
