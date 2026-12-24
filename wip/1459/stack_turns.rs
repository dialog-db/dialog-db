
fn zs_sub(the: &str, value: Json, layer: Option<Json>) -> Json {
    let mut field = json!({ "the": the, "as": "text:" });
    if let Some(layer) = layer { field["in"] = layer; }
    json!({ "assert": { "with": { "v": field } }, "where": { "this": var("this"), "v": value } })
}
fn zs_copy(done: Option<Json>, v: Option<Json>) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "v": { "the": "derived/out", "as": "text:" } } },
        "when": [zs_sub("doc/done", var("k"), done), zs_sub("doc/v", var("v"), v)]
    }))?)
}
fn zs_fact(layer: Option<&str>, the: &str, of: &str, is: &str) -> Changes {
    let mut c = Changes::new();
    match layer {
        Some(layer) => c.associate_in(entity(layer), relation(the), entity(of), text(is), Pick::Last),
        None => write(&mut c, the, of, text(is)),
    }
    c
}
async fn zs_put(b: &Branch, env: &Operator, c: Changes) -> Result<()> {
    b.refresh(env).await?;
    b.stack().perform(env).await?.assert(c).perform(env).await?;
    b.refresh(env).await?;
    Ok(())
}
async fn zs_group(world: &World, rule: InductiveRule, count: usize) -> Result<Vec<Branch>> {
    let env = &world.operator;
    let hub = &world.branch;
    let layer = crate::LayerDeclaration::new(entity("memory:a"), crate::LayerType::Branch);
    hub.transaction().assert(layer).assert(rule).assert(zs_fact(None, "doc/v", "doc:1", "v")).commit().publish().perform(env).await?;
    zs_put(hub, env, zs_fact(Some("memory:a"), "doc/note", "doc:0", "base")).await?;
    let mut at = Vec::new();
    for i in 0..count {
        let b = world._repository.branch(format!("r{i}")).open().perform(env).await?;
        b.set_upstream(hub).perform(env).await?;
        b.stack().perform(env).await?.sync(crate::Download::MinimalRanges).perform(env).await?;
        b.refresh(env).await?;
        at.push(b);
    }
    Ok(at)
}
#[dialog_common::test]
async fn zs_stack_turns() -> Result<()> {
    for (count, cross) in [(2, false), (2, true), (3, false), (3, true)] {
        for layer in [None, Some("memory:a")] {
            for (name, all) in [("effect", true), ("effect", false), ("no effect", true), ("no effect", false)] {
                let world = world().await?;
                let env = &world.operator;
                // With no effect wanted, one no fact wakes.
                let rule = match name {
                    "effect" => zs_copy(layer.map(|l| json!(l)), None)?,
                    _ => serde_json::from_value(json!({ "assert!": { "with": { "v": { "the": "derived/out", "as": "text:" } } }, "when": [zs_sub("never/v", var("v"), None)] }))?,
                };
                let at = zs_group(&world, rule, count).await?;
                let mut mirrors = Vec::new();
                if cross {
                    for (i, b) in at.iter().enumerate() {
                        let m = world._repository.branch(format!("m{i}")).open().perform(env).await?;
                        m.pull_from(b).perform(env).await?;
                        mirrors.push(m);
                    }
                    for (i, b) in at.iter().enumerate() {
                        b.unset_upstream(&world.branch).perform(env).await?;
                        b.pull_from(&mirrors[(i + 1) % count]).perform(env).await?;
                    }
                }
                for (i, b) in at.iter().enumerate() {
                    if i == 0 || all { zs_put(b, env, zs_fact(layer, "doc/done", "doc:1", "d")).await?; }
                }
                let out = zs_values(&at[0], env, "doc:1").await?;
                let mut last = 0;
                for round in 1..=12 {
                    for m in &mirrors {
                        m.refresh(env).await?;
                        m.pull(crate::Download::MinimalRanges).perform(env).await?;
                        m.refresh(env).await?;
                    }
                    for b in &at {
                        b.refresh(env).await?;
                        let before = b.revision().map(|r| r.tree.to_string());
                        b.stack().perform(env).await?.sync(crate::Download::MinimalRanges).perform(env).await?;
                        b.refresh(env).await?;
                        if before != b.revision().map(|r| r.tree.to_string()) { last = round; }
                    }
                }
                let trees: std::collections::BTreeSet<_> = at.iter().map(|b| b.revision().map(|r| r.tree.to_string())).collect();
                println!("ZZ stack {count} replicas, {}, {}, {name}, {}: fired {out:?}, last move in round {last}, {} tree(s)", if cross { "crossing" } else { "in turn" }, layer.unwrap_or("primary"), if all { "all wrote" } else { "one wrote" }, trees.len());
            }
        }
    }
    Ok(())
}
#[dialog_common::test]
async fn zs_case_four() -> Result<()> {
    for (ours, theirs) in [(1, 4), (4, 1)] {
        for merged in [false, true] {
            let world = world().await?;
            let env = &world.operator;
            let any = |n: &str| Some(json!({ "?": { "name": n } }));
            let at = zs_group(&world, zs_copy(any("l1"), any("l2"))?, 2).await?;
            // The primary's own `doc/v` is of doc:1, so the case is doc:3.
            for i in 0..ours { zs_put(&at[1], env, zs_fact(Some("memory:a"), "doc/note", "doc:7", &i.to_string())).await?; }
            for i in 1..theirs { zs_put(&at[0], env, zs_fact(Some("memory:a"), "doc/note", "doc:6", &i.to_string())).await?; }
            zs_put(&at[0], env, zs_fact(Some("memory:a"), "doc/v", "doc:3", "theirs")).await?;
            at[1].unset_upstream(&world.branch).perform(env).await?;
            at[1].pull_from(&at[0]).perform(env).await?;
            if merged {
                at[1].stack().perform(env).await?.sync(crate::Download::MinimalRanges).perform(env).await?;
            } else {
                at[1].pull(crate::Download::MinimalRanges).perform(env).await?;
            }
            zs_put(&at[1], env, zs_fact(None, "doc/note", "doc:8", "i")).await?;
            zs_put(&at[1], env, zs_fact(None, "doc/done", "doc:3", "go")).await?;
            println!("ZZ stack case 4, {ours} here {theirs} there, {}: {:?}", if merged { "synced (control)" } else { "pulled" }, zs_values(&at[1], env, "doc:3").await?);
        }
    }
    Ok(())
}

async fn zs_values(b: &Branch, env: &Operator, of: &str) -> Result<Vec<Value>> {
    let stream = b.claims().select(Selector::new().the(relation("derived/out")).of(entity(of))).perform(env).await?;
    let facts: Vec<_> = stream.collect().await;
    Ok(facts.into_iter().map(|item| item.and_then(|view| view.to_owned()).map(|fact| fact.is)).collect::<Result<Vec<_>, _>>()?)
}
