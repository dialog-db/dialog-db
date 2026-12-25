//! Appended to a copy of tests/syntax_rules_synced.rs, whose helpers these use.
fn shown(checked: &Checked) -> Vec<String> {
    checked.diagnostics().iter().map(|d| format!("{:?} {}", d.severity(), d.message.replace('\n', " "))).collect()
}

/// An approval written before a sync, in the ways one may be written.
#[tokio::test]
async fn zz_approvals() -> Result<()> {
    let wave = GREET.replace(":app/greeting ?what", ":app/name ?what");
    let third = GREET.replace("(?who :app/greeting ?what)", "(?who :app/name \"third\")");
    let respelled = "(deduce (?form :syntax/expansion* `(assert (?a :app/name ?b))) :name :my/wave (?form :syntax/form `(app/greet ?a ?b)))";
    let id = |r: &str| -> Result<Entity> { Ok(stored(&tree(r)?, &[])?.entity().clone()) };
    let (a, b, c) = (id(GREET)?, id(&wave)?, id(&third)?);
    println!("%% respelled same entity {}", id(respelled)? == b);
    let ok = |x: &Entity, y: &Entity| format!("(assert ({x} :syntax/approved-with* {y}))");
    let no = |x: &Entity, y: &Entity| format!("(retract ({x} :syntax/approved-with* {y}))");
    let alias = "(claim (:my/fine* entity) :dialog.syntax/approved-with)";
    let cases: Vec<(&str, Vec<String>)> = vec![
        ("none", vec![format!("{GREET}{wave}")]),
        ("after", vec![format!("{GREET}{wave}"), ok(&a, &b)]),
        ("turned", vec![format!("{GREET}{wave}"), ok(&b, &a)]),
        ("before the rules", vec![ok(&a, &b), format!("{GREET}{wave}")]),
        ("before, one rule at a time", vec![ok(&a, &b), GREET.to_string(), wave.clone()]),
        ("one text", vec![format!("{GREET}{wave}{}", ok(&a, &b))]),
        ("by an alias", vec![format!("{GREET}{wave}"), format!("{alias}(assert ({a} :my/fine* {b}))")]),
        ("rule written again, respelled and named", vec![format!("{GREET}{wave}"), ok(&a, &b), respelled.to_string()]),
        ("respelled first", vec![format!("{GREET}{respelled}"), ok(&a, &b)]),
        ("retracted", vec![format!("{GREET}{wave}"), ok(&a, &b), no(&a, &b)]),
        ("retracted and given again", vec![format!("{GREET}{wave}"), ok(&a, &b), no(&a, &b), ok(&a, &b)]),
        ("three, two pairs", vec![format!("{GREET}{wave}{third}"), format!("{}{}", ok(&a, &b), ok(&b, &c))]),
        ("three, all pairs", vec![format!("{GREET}{wave}{third}"), format!("{}{}{}", ok(&a, &b), ok(&b, &c), ok(&c, &a))]),
        ("with itself", vec![format!("{GREET}{wave}"), ok(&a, &a)]),
        ("in the session", vec![format!("{GREET}{wave}"), format!("(assert ({a} :syntax/approved-with* {b} :in :session))")]),
    ];
    for (name, texts) in cases {
        let origin = Origin::new().await?;
        let mut author = Analyzer::new()?;
        for (at, text) in texts.iter().enumerate() {
            let text = if at == 0 { format!("{NAMES}\n{text}") } else { text.clone() };
            let checked = check_on(&author, &origin.branch, &text, &origin.writer).await?;
            if !checked.diagnostics().is_empty() { println!("%% {name}: writing {at} said {:?}", shown(&checked)); }
            if checked.refusals().next().is_none() { apply(&mut author, &origin.branch, &checked, &origin.writer).await?; }
        }
        let uses = format!("{NAMES}\n{}", FORMS[0]);
        let here = check_on(&Analyzer::new()?, &origin.branch, &uses, &origin.writer).await?;
        let (reader, branch) = origin.replica().await?;
        let there = check_on(&Analyzer::new()?, &branch, &uses, &reader).await?;
        let written = format!("{NAMES}\n{}\n{}", texts.join("\n"), FORMS[0]);
        let alone = syntax_rules::check(&Analyzer::new()?, &written, &reader).await?;
        println!("%% {name}: warnings here {} there {} as one text {} | same {} {}", here.diagnostics().len(), there.diagnostics().len(), alone.diagnostics().len(), shown(&here) == shown(&there), shown(&here) == shown(&alone));
        if shown(&here) != shown(&alone) { println!("%%    here {:?}\n%%    text {:?}", shown(&here), shown(&alone)); }
    }
    Ok(())
}

/// A rule accepted by one document that another document's rule makes unfit.
#[tokio::test]
async fn zz_apart() -> Result<()> {
    let own = "(claim (:my/part* any) :my.form/part)(claim (:out/x text) :demo.out/x)";
    let part = "(deduce (?f :my/part* ?p) (?f :syntax/form `(app/a ?p)))";
    let member = "(deduce (?f :my/part* ?p) (?f :syntax/form `(app/a [... ?ps])) (?ps collection/member ?p))";
    for passes in [part, member] {
        for test in ["(?x = 1)", "(unless (?x = 1))", "(?x > 1)", "(?x collection/member 1)", "(?x = `(foo 1))"] {
            for pattern in ["(app/a ... _)", "(app/a _)"] {
                let reads = format!("(deduce (?f :syntax/expansion* `(assert (t:1 :out/x \"y\"))) (?f :syntax/form `{pattern}) (?f :my/part* ?x) {test})");
                let uses = "(app/a 1)";
                let together = check_on(&Analyzer::new()?, &Origin::new().await?.branch, &format!("{own}{passes}{reads}"), &test_session_with_peer().await.0).await;
                let together = together.map(|c| c.refusals().count()).map_err(|e| e.to_string());
                for (order, first, second) in [("passes first", passes, reads.as_str()), ("reads first", reads.as_str(), passes)] {
                    for beside in ["", uses] {
                        let origin = Origin::new().await?;
                        let mut author = Analyzer::new()?;
                        let mut said = vec![];
                        for text in [first, second] {
                            let checked = check_on(&author, &origin.branch, &format!("{own}{text}{beside}"), &origin.writer).await?;
                            said.push(format!("{:?}", checked.refusals().map(|d| d.message.chars().take(200).collect::<String>()).collect::<Vec<_>>()));
                            if checked.refusals().next().is_none() { apply(&mut author, &origin.branch, &checked, &origin.writer).await?; }
                        }
                        let used = check_on(&Analyzer::new()?, &origin.branch, &format!("{own}{uses}"), &origin.writer).await?;
                        println!("%% {test} {pattern} {} {order} use {:?}: one text refuses {together:?}; first {} second {}; then {:?}", if passes == part { "part" } else { "member" }, !beside.is_empty(), said[0], said[1], shown(&used).iter().map(|s| s.chars().take(330).collect::<String>()).collect::<Vec<_>>());
                    }
                }
            }
        }
    }
    Ok(())
}
