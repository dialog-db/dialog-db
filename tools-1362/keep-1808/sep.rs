
fn zz_query(the: &str, layer: bool) -> AttributeQuery {
    let query = AttributeQuery::from(Term::<QueryRelation>::from(QueryRelation::from(the.parse::<Relation>().unwrap())).of(Term::<Entity>::var("e")).is(Term::<String>::var("v")));
    if layer { query.with_layer(Term::Constant(Value::Entity(notes()))) } else { query }
}
/// Requests to the remote and the local archive while a layer does not read, `a` offline or the remote without the tree.
async fn zz_asks<S: PeerSpace>(replicas: Vec<Apart<S>>, away: &str) -> Result<()> {
    let (mut a, b) = pair(replicas);
    b.write("b1").await?;
    if away == "not uploaded" { b.bare_push().await?; } else { b.sync(Download::QueriedRanges).await?; }
    if away != "held" { a.pull_unfetched().await?; } else { a.sync(Download::QueriedRanges).await?; }
    if away == "offline" { a.offline().await?; } else { a.reopen().await?; }
    let env = crate::helpers::Counting::new(a.operator.clone()).on_demand();
    let mut sub = a.stack.subscription(zz_query("dialog.rule/error", false));
    for turn in 0..3 { for what in ["report", "layer", "poll"] { env.reset();
        let said = match what { "layer" => format!("{:?}", a.stack.query().select(zz_query("doc/note", true)).perform(&env).try_vec().await.map(|r| r.len()).map_err(|_| "ERR")),
            "poll" => format!("{:?}", sub.poll(&env).await.map(|_| 0).map_err(|_| "ERR")),
            _ => format!("{:?}", a.stack.query().select(zz_query("dialog.rule/error", false)).perform(&env).try_vec().await.map(|r| r.len()).map_err(|_| "ERR")) };
        println!("{away} {turn} {what} {said}: {:?}", env.snapshot().iter().map(|(k, v)| (k.rsplit("::").next().unwrap_or(k).to_string(), *v)).collect::<Vec<_>>()); } }
    Ok(())
}
#[tokio::test(flavor = "multi_thread")]
async fn zz_asked() -> Result<()> { for (k, away) in ["held", "offline", "not uploaded"].into_iter().enumerate() { let seed = Seed::new(900 + k as u64); let _entropy = seed.entropy(); zz_asks(apart(&seed, volatile_peers(&seed, 2).await).await?, away).await?; } Ok(()) }
