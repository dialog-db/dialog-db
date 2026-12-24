import sys
p=sys.argv[1]+'/rust/dialog-soak/src/join.rs'; s=open(p).read()
s=s.replace('''    facts
        .into_iter()
        .map(|(the, is)| {''','''    let mut facts: Vec<(String, Value)> = facts.into_iter().map(|(the, is)| (the.to_string(), is)).collect();
    for at in 0..8 { for value in ["one", "two"] {
        facts.push((format!("blank/b{at}"), Value::String(format!("{value} of the blanks of {index}"))));
    } }
    facts
        .into_iter()
        .map(|(the, is)| {''',1)
s=s.replace('''/// The joiner's claim: the membership''','''fn blank_rules() -> Result<Vec<DeductiveRule>> {
    ["all", "third", "single"].into_iter().map(|kind| {
        let var = |name: &str| serde_json::json!({ "?": { "name": name } });
        let this = if kind == "single" { serde_json::json!({"/": "bug:7"}) } else { var("this") };
        let _ = &this;
        let mut when = vec![serde_json::json!({ "assert": { "with": { "title": { "the": "bug/title", "as": "text:" } } }, "where": { "this": var("this"), "title": var("title") } })];
        if kind == "third" { when.push(serde_json::json!({ "assert": { "with": { "status": { "the": "bug/status", "as": "text:" } } }, "where": { "this": var("this"), "status": "closed" } })); }
        if kind == "single" { when.push(serde_json::json!({ "assert": { "with": { "rank": { "the": "bug/rank", "as": "text:" } } }, "where": { "this": var("this"), "rank": "rank-0007" } })); }
        for at in 0..8 { when.push(serde_json::json!({ "assert": { "with": { "b": { "the": format!("blank/b{at}"), "as": "text:", "cardinality": "many" } } }, "where": { "this": var("this"), "b": { "?": {} } } })); }
        let d: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({ "deduce": { "with": { "title": { "the": format!("full.{kind}/title"), "as": "text:" } } }, "when": when }))?;
        d.compile().map_err(|e| anyhow::anyhow!("{e}"))
    }).collect()
}

/// The joiner's claim: the membership''',1)
i=s.index("    let (client, client_operator) = site.mount(\"soak-client\")")
s=s[:i]+'''    for kind in ["all", "third", "single"] {
        let (client, operator) = site.mount(&format!("soak-{kind}")).await?;
        client.pull(dialog_repository::Download::MinimalRanges).perform(&operator).await?;
        for rule in blank_rules()? {
            client.transaction().assert(rule).commit().publish().perform(&operator).await?;
        }
        client.refresh(&operator).await?;
        measured(kind, phases, async {
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("title".into(), Term::var("title"));
            let query = ConceptQuery { predicate: serde_json::from_value(serde_json::json!({ "with": { "title": { "the": format!("full.{kind}/title"), "as": "text:" } } }))?, terms };
            let layer = client.query();
            let rows: Vec<ConceptConclusion> = layer.select(query).perform(&operator).try_vec().await?;
            let expected = scenario.entities;
            let expected = match kind { "all" => expected, "third" => (0..expected).filter(|i| i % 3 == 2).count(), _ => expected.div_ceil(500) };
            eprintln!("ROWS {kind} {} of {expected}", rows.len());
            Ok(())
        }).await?;
    }
    if scenario.members < 1000 { return Ok(()); }
'''+s[i:]
open(p,'w').write(s)
