import sys
p=sys.argv[1]+'/rust/dialog-soak/src/join.rs'; s=open(p).read()
s=s.replace('''/// The joiner's claim: the membership''','''fn shared_rules() -> Result<Vec<DeductiveRule>> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let mut rules = vec![serde_json::json!({ "deduce": { "with": { "status": { "the": "def.any/status", "as": "text:" } } }, "when": [
        { "assert": { "with": { "status": { "the": "bug/status", "as": "text:", "in": { "?": {} } } } }, "where": { "this": var("this"), "status": var("status") } }
    ] })];
    for (kind, relation, asked) in [("facts", "bug/status", "bug/none"), ("factsall", "bug/status", "bug/rank"), ("open", "def.any/status", "bug/none"), ("openall", "def.any/status", "bug/rank")] {
        rules.push(serde_json::json!({ "deduce": { "with": { "title": { "the": format!("full.{kind}/title"), "as": "text:" } } }, "when": [
            { "assert": { "with": { "title": { "the": "bug/title", "as": "text:", "in": var("l") } } }, "where": { "this": var("this"), "title": var("title"), "l": var("l") } },
            { "assert": { "with": { "status": { "the": relation, "as": "text:", "in": var("l") } } }, "where": { "this": var("this"), "status": var("status"), "l": var("l") } }
        ], "unless": [
            { "assert": { "with": { "none": { "the": asked, "as": "text:", "in": var("l") } } }, "where": { "this": var("this"), "none": { "?": {} }, "l": var("l") } }
        ] }));
    }
    rules.into_iter().map(|rule| {
        let d: DeductiveRuleDescriptor = serde_json::from_value(rule)?;
        d.compile().map_err(|e| anyhow::anyhow!("{e}"))
    }).collect()
}

/// The joiner's claim: the membership''',1)
i=s.index("    let (client, client_operator) = site.mount(\"soak-client\")")
s=s[:i]+'''    for kind in ["facts", "factsall", "open", "openall"] {
        let (client, operator) = site.mount(&format!("soak-{kind}")).await?;
        client.pull(dialog_repository::Download::MinimalRanges).perform(&operator).await?;
        for rule in shared_rules()? {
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
            eprintln!("ROWS {kind} {}", rows.len());
            Ok(())
        }).await?;
    }
'''+s[i:]
s=s.replace("use dialog_query","use dialog_query",1)
open(p,'w').write(s)
