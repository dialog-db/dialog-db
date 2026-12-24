
mod maint_probe {
    use super::*;

    fn up(step: u64) -> Result<DeductiveRule> {
        let the = Cell::Entry.concludes();
        let rule: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{ "attribute": { "the": the, "cardinality": "many" }, "of": var("this"), "key": var("key"), "is": var("next") }],
            "when": [
                { "assert": { "the": the, "cardinality": "many" }, "where": { "of": var("this"), "key": var("key"), "is": var("n") } },
                { "assert": "math/sum", "where": { "of": var("n"), "with": step, "is": var("next") } }
            ]
        }))?;
        Ok(rule.compile()?)
    }
    fn put(the: &str, of: &str, is: Value) -> Result<Changes> {
        let mut changes = Changes::new();
        AttributeStatement { the: Relation::from(the.parse::<dialog_corpus::Relation>()?), of: entity(of), is, cardinality: Some(Cardinality::One) }.assert(&mut changes);
        Ok(changes)
    }

    #[dialog_common::test]
    async fn times() -> Result<()> {
        let peers = test_session_with_peer().await;
        let env = &peers.0;
        for rules in [0u64, 1, 2] {
            for held in [1usize, 100, 300] {
                for writes in [1usize, 50, 300] {
                    for (kind, is) in [("number", Value::UnsignedInt(7)), ("text", Value::String("w".into()))] {
                        let repo = test_repo(&peers.0, &peers.1).await;
                        let branch = repo.branch("main").open().perform(env).await?;
                        let line = Line::Branch(Box::new(branch.clone()));
                        let mut data = Changes::new();
                        for n in 0..held { data.merge(put("doc.tags/a", &format!("held:{n}"), Value::UnsignedInt(1))?); }
                        line.commit(env, data).await?;
                        if rules > 0 {
                            let mut installs = Changes::new();
                            for step in 1..=rules { up(step)?.assert(&mut installs); }
                            line.commit(env, installs).await?;
                        }
                        let mut written = Changes::new();
                        for n in 0..writes { written.merge(put("doc.tags/a", &format!("new:{n}"), is.clone())?); }
                        let at = std::time::Instant::now();
                        let done = line.commit(env, written).await;
                        println!("TIME rules={rules} held={held} writes={writes} {kind}: {:.1} ms{}", at.elapsed().as_secs_f64() * 1e3, if done.is_err() { " REFUSED" } else { "" });
                    }
                }
            }
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn again() -> Result<()> {
        let peers = test_session_with_peer().await;
        let env = &peers.0;
        for rules in [0u64, 1, 2] {
            for held in [1usize, 100, 300] {
                // The value written again: the one the store holds as the newest.
                for writes in [1usize, 50] {
                    if writes > held { continue; }
                    let repo = test_repo(&peers.0, &peers.1).await;
                    let branch = repo.branch("main").open().perform(env).await?;
                    let line = Line::Branch(Box::new(branch.clone()));
                    let mut data = Changes::new();
                    for n in 0..held { data.merge(put("doc.tags/a", &format!("held:{n}"), Value::UnsignedInt(1))?); }
                    line.commit(env, data).await?;
                    if rules > 0 {
                        let mut installs = Changes::new();
                        for step in 1..=rules { up(step)?.assert(&mut installs); }
                        line.commit(env, installs).await?;
                    }
                    let mut written = Changes::new();
                    for n in 0..writes { written.merge(put("doc.tags/a", &format!("held:{n}"), Value::UnsignedInt(1))?); }
                    let at = std::time::Instant::now();
                    let done = line.commit(env, written).await;
                    println!("AGAIN rules={rules} held={held} writes={writes}: {:.1} ms{}", at.elapsed().as_secs_f64() * 1e3, if done.is_err() { " REFUSED" } else { "" });
                }
            }
        }
        Ok(())
    }

    fn effect(verb: &str, layer: &str) -> Result<InductiveRule> {
        let command = format!("cmd.{}{}", if verb == "assert!" { "put" } else { "take" }, layer.replace(':', ""));
        Ok(serde_json::from_value(json!({
            verb: { "with": { "n": { "the": "n/q", "as": "natural:", "cardinality": "one", "in": layer } } },
            "when": [{ "assert": { "with": {
                "target": { "the": format!("{command}/target"), "as": "Entity", "in": "channel:" },
                "n": { "the": format!("{command}/n"), "as": "natural:", "in": "channel:" }
            } }, "where": { "this": var("c"), "target": var("this"), "n": var("n") } }]
        }))?)
    }
    async fn held<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>) -> Result<String> {
        let rows = branch.claims().select(Selector::new().the("n/q".parse()?).of(entity("doc:1"))).perform(env).await?;
        let rows: Vec<_> = rows.try_collect().await?;
        let mut held = Vec::new();
        for row in rows { held.push(format!("{:?}", row.to_owned()?.is)); }
        held.sort();
        Ok(format!("{{{}}}", held.join(" ")))
    }

    #[dialog_common::test]
    async fn no_rule() -> Result<()> {
        use dialog_corpus::Update as _;
        let peers = test_session_with_peer().await;
        let env = &peers.0;
        for by_effect in [false, true] {
            for other in [None, Some("session:a"), Some("memory:a")] {
                let repo = test_repo(&peers.0, &peers.1).await;
                let branch = repo.branch("main").open().perform(env).await?;
                let stack = branch.stack().perform(env).await?;
                let mut setup = Changes::new();
                LayerDeclaration::new(entity("memory:a"), LayerType::Branch).assert(&mut setup);
                for layer in ["memory:", "session:a", "memory:a"] {
                    effect("assert!", layer)?.assert(&mut setup);
                    effect("retract!", layer)?.assert(&mut setup);
                }
                stack.assert(setup).perform(env).await?;
                let mut told = Vec::new();
                for (verb, n, layer) in [("put", 1u128, Some("memory:")), ("put", 0, other), ("put", 2, Some("memory:")), ("take", 2, Some("memory:"))] {
                    let Some(layer) = layer else { continue };
                    let mut changes = Changes::new();
                    if by_effect {
                        let command = format!("cmd.{verb}{}", layer.replace(':', ""));
                        changes.merge(put(&format!("{command}/target"), "cmd:1", Value::Entity(entity("doc:1")))?);
                        changes.merge(put(&format!("{command}/n"), "cmd:1", Value::UnsignedInt(n))?);
                        stack.invoke(changes).perform(env).await?;
                    } else {
                        let (the, of, is) = ("n/q".parse()?, entity("doc:1"), Value::UnsignedInt(n));
                        match (verb, layer) {
                            ("put", "memory:") => changes.associate(the, of, is, dialog_corpus::Cardinality::One),
                            ("put", layer) => changes.associate_in(entity(layer), the, of, is, dialog_corpus::Cardinality::One),
                            _ => changes.dissociate(the, of, is),
                        }
                        stack.assert(changes).perform(env).await?;
                    }
                    told.push(format!("{verb} {n} {layer} -> {}", held(stack.primary(), env).await?));
                }
                let theirs = repo.branch("theirs").open().perform(env).await?;
                branch.refresh(env).await?;
                theirs.set_upstream(&branch).perform(env).await?;
                theirs.pull(Download::MinimalRanges).perform(env).await?;
                println!("NORULE effect={by_effect} other={other:?}: {}; pulled {}", told.join("; "), held(&theirs, env).await?);
            }
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn elected_across() -> Result<()> {
        use dialog_corpus::Update as _;
        let peers = test_session_with_peer().await;
        let env = &peers.0;
        for ruled in [false, true] {
            for k in 0..=4 {
                let mut told = std::collections::BTreeMap::<String, usize>::new();
                for _ in 0..12 {
                    let repo = test_repo(&peers.0, &peers.1).await;
                    let branch = repo.branch("main").open().perform(env).await?;
                    let stack = branch.stack().perform(env).await?;
                    let mut setup = Changes::new();
                    LayerDeclaration::new(entity("memory:a"), LayerType::Branch).assert(&mut setup);
                    if ruled {
                        let rule: DeduceDescriptor = serde_json::from_value(json!({
                            "deduce": [{ "attribute": { "the": "n/q", "cardinality": "one" }, "of": var("this"), "is": var("x") }],
                            "when": [
                                { "assert": { "the": { "symbol:": "n/s" }, "cardinality": "many" }, "where": { "of": var("this"), "is": var("x") } },
                                { "assert": { "the": { "symbol:": "n/f" }, "cardinality": "one" }, "where": { "of": var("this"), "is": var("x") } }
                            ]
                        }))?;
                        rule.compile()?.assert(&mut setup);
                    }
                    stack.assert(setup).perform(env).await?;
                    stack.assert(put("n/q", "doc:1", Value::UnsignedInt(2))?).perform(env).await?;
                    let within = |the: &str, of: &str, n: u128| -> Result<Changes> {
                        let mut changes = Changes::new();
                        changes.associate_in(entity("memory:a"), the.parse()?, entity(of), Value::UnsignedInt(n), dialog_corpus::Cardinality::One);
                        Ok(changes)
                    };
                    for n in 0..k { stack.assert(within("n/p", &format!("doc:p{n}"), 0)?).perform(env).await?; }
                    stack.assert(within("n/q", "doc:1", 0)?).perform(env).await?;
                    stack.assert(put("n/q", "doc:1", Value::UnsignedInt(1))?).perform(env).await?;
                    *told.entry(held(stack.primary(), env).await?).or_default() += 1;
                }
                println!("NORULE across ruled={ruled} k={k}: {told:?}");
            }
        }
        Ok(())
    }
}
