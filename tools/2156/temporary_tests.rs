
#[tokio::test]
async fn zz_trips() -> Result<()> {
    for packed in std::env::var("ZZ")?.split(',') {
        let bytes = std::fs::read(packed)?;
        for order in Order::ALL {
            let device = Joined::open(&bytes).await?;
            let migrate = device.branch.migrate().perform(&device.env);
            let (migrated, waits) = device.env.rounds(order, migrate).await;
            eprintln!("ZZ {packed} rules={} {order:?} waits={}", migrated?.rules.reinstalled.len(), waits.len());
        }
    }
    Ok(())
}

#[tokio::test]
async fn zz_pulls() -> Result<()> {
    use dialog_peer::helpers::test_session_with_peer;
    let (operator, peer) = test_session_with_peer().await;
    let repo = crate::helpers::test_repo(&operator, &peer).await;
    let field = |the: &str| json!({ "with": { "it": { "the": the, "as": "text:" } } });
    let read = |the: &str, is: Json| json!({ "assert": field(the), "where": { "this": var("this"), "it": is } });
    let head = |the: &str| json!({ "with": { "it": { "the": the, "as": "text:", "cardinality": "one" } } });
    let plain = json!({ "assert!": head("out/label"), "when": [read("user/name", var("it"))] });
    let mut absent = plain.clone();
    absent["unless"] = json!([read("out/label", json!({ "?": {} }))]);
    let mut same = plain.clone();
    same["unless"] = json!([read("out/label", var("it"))]);
    for (rule, body, on) in [
        ("a: no trigger", &plain, None),
        ("a: no trigger, unless any", &absent, None),
        ("b: trigger, no end", &plain, Some("user/name")),
        ("b: trigger, unless any", &absent, Some("user/name")),
        ("b: trigger, unless the same", &same, Some("user/name")),
    ] {
        for case in ["edited", "taken back"] {
            let outcome: Result<Vec<String>> = async {
                let name = format!("{rule}-{case}").replace([' ', ':', ','], "-");
                let a = repo.branch(format!("{name}-a")).open().perform(&operator).await?;
                let b = repo.branch(format!("{name}-b")).open().perform(&operator).await?;
                let mut effect: InductiveRule = serde_json::from_value(body.clone())?;
                if let Some(on) = on {
                    effect = effect.labeled(Label { trigger: Some(on.into()) })?;
                }
                let write = |the: &str, of: &str, is: &str| -> Result<Changes> {
                    let mut changes = Changes::new();
                    changes.associate(the.parse()?, of.parse()?, text(is), Cardinality::One);
                    Ok(changes)
                };
                let label = async |branch: &Branch| -> Result<String> {
                    branch.refresh(&operator).await?;
                    let of = Selector::new().the("out/label".parse()?);
                    let facts = branch.claims().select(of).to_owned().perform(&operator).await?;
                    let facts: Vec<Fact> = facts.try_collect().await?;
                    Ok(format!("{:?}", facts.into_iter().map(|fact| fact.is).collect::<Vec<_>>()))
                };
                a.transaction().assert(effect).commit().publish().perform(&operator).await?;
                a.refresh(&operator).await?;
                b.pull(Download::MinimalRanges).from(&a).perform(&operator).await?;
                b.refresh(&operator).await?;
                let commit = async |branch: &Branch, changes: Changes| -> Result<()> {
                    branch.transaction().integrate(changes).commit().publish().perform(&operator).await?;
                    branch.refresh(&operator).await?;
                    Ok(())
                };
                commit(&b, write("plain/note", "id:b", "one")?).await?;
                commit(&a, write("user/name", "user:bob", "Bob")?).await?;
                let mut said = vec![format!("A ran {}", label(&a).await?)];
                let mut person = Changes::new();
                match case {
                    "edited" => person = write("out/label", "user:bob", "Edited")?,
                    _ => person.dissociate("out/label".parse()?, "user:bob".parse()?, text("Bob")),
                }
                commit(&a, person).await?;
                commit(&a, write("plain/note", "id:a", "one")?).await?;
                said.push(format!("person {}", label(&a).await?));
                b.pull(Download::MinimalRanges).from(&a).perform(&operator).await?;
                said.push(format!("B pulled {}", label(&b).await?));
                commit(&b, write("plain/note", "id:b", "two")?).await?;
                said.push(format!("B committed {}", label(&b).await?));
                a.pull(Download::MinimalRanges).from(&b).perform(&operator).await?;
                commit(&a, write("plain/note", "id:a", "two")?).await?;
                said.push(format!("A synced {}", label(&a).await?));
                Ok(said)
            }
            .await;
            eprintln!("ZZ {rule} / {case}: {outcome:?}");
        }
    }
    Ok(())
}
