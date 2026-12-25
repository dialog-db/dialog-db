//! Appended to `tests/syntax_rules_synced.rs`, whose helpers it uses.
/// Two older rules that do not go together, and a new one with no part in it.
#[tokio::test]
async fn zz_an_unrelated_rule_beside_two_that_clash() -> Result<()> {
    let w = "(deduce (?f :app.do/part* ?w) (?f :syntax/form `(app/ask ?w)))";
    let t = "(deduce (?f :syntax/expansion* `(app/one)) (?f :syntax/form `(app/ask _)) (?f :app.do/part* ?x) (?x = 1))";
    let u = "(deduce (?f :syntax/warning* \"unrelated\") (?f :syntax/form `(app/ask _)))";
    let e = "(deduce (?f :syntax/expansion* `(assert (t:1 :c/v* 1))) (?f :syntax/form `(app/ask _)))";
    let s = |x: &str| -> Result<SyntaxRule> { Ok(stored(&tree(x)?, &trees(&[CLAIM])?)?) };
    for (name, held, new) in [("wt then u", vec![w, t], u), ("tw then u", vec![t, w], u), ("wt then e", vec![w, t], e), ("w u t", vec![w, u, t], ""), ("w t u stored", vec![w, t, u], ""), ("t w e stored", vec![t, w, e], ""), ("e w t stored", vec![e, w, t], ""), ("w t twice", vec![w, t, u, e], "")] {
        for r in &held { println!("%% {name}: {} = {}", s(r)?.entity(), r.chars().take(60).collect::<String>()); }
        let (reader, branch) = replica(held.iter().map(|r| s(r)).collect::<Result<_>>()?).await?;
        if !new.is_empty() {
            let c = check(&Analyzer::new()?, &branch, new, &reader).await?;
            println!("%% {name}: DEFINE NEW {:?}", c.diagnostics().iter().map(|d| (d.refusal.is_some(), d.message.clone())).collect::<Vec<_>>());
        }
        let c = check(&Analyzer::new()?, &branch, "(app/ask 5)", &reader).await?;
        println!("%% {name}: USE {:?}", c.diagnostics().iter().map(|d| (d.refusal.is_some(), d.message.clone())).collect::<Vec<_>>());
    }
    Ok(())
}

/// Every place of a stored rule's tests that takes a term, made blank.
#[tokio::test]
async fn zz_blanks_by_a_peer() -> Result<()> {
    fn blank(shape: &mut Shape) { *shape = Shape::Term(Term::Blank { kind: None }); }
    for asked in ["(keyword ?x)", "(integer ?x)", "(?x = 1)", "(?x < 1)", "(1 < ?x)", "(?x = ?x)", "(?x = [1])", "(?x starts-with \"a\")", "(?z = (+ ?x 1))", "(?x collection/member ?z)"] {
        for how in 0..3 { for un in [false, true] {
            let text = testing(&if un { format!("(unless {asked})") } else { asked.into() });
            let Ok(rule) = stored(&tree(&text)?, &[]) else { println!("%% {asked} {un} not stored"); continue };
            let mut d = rule.definition().clone();
            let Definition::Deduce(body) = &mut d else { unreachable!() };
            for m in &mut body.when {
                let p = match m { Member::Holds(p) | Member::Unless(p) => p };
                match p {
                    Premise::Node { of, .. } => *of = Term::Blank { kind: None },
                    Premise::Typed(Term::Variable { kind, .. }) => *p = Premise::Typed(Term::Blank { kind: kind.clone() }),
                    Premise::Constraint(c) => { if how != 1 { blank(&mut c.left) } if how != 0 { blank(&mut c.right) } }
                    Premise::Formula(c) => { if how != 1 { blank(&mut c.input) } if how != 0 { blank(&mut c.output) } }
                    _ => {}
                }
            }
            match SyntaxRule::new(&d) {
                Err(e) => println!("%% {asked} {how} {un} | no rule: {}", e.to_string().chars().take(100).collect::<String>()),
                Ok(odd) => {
                    let (reader, branch) = replica(vec![odd, stored(&tree(&testing("(?x = 1)"))?, &[])?]).await?;
                    match check(&Analyzer::new()?, &branch, "(app/test 1)", &reader).await {
                        Err(e) => println!("%% ERRPEER {asked} {how} {un} | {e}"),
                        Ok(c) => println!("%% {asked} {how} {un} | {:?}", c.diagnostics().iter().map(|d| (d.refusal.is_some(), d.message.chars().take(150).collect::<String>())).collect::<Vec<_>>()),
                    }
                }
            }
        } }
    }
    Ok(())
}

/// Every rule newer than two that clash, and the one a text writes and uses.
#[tokio::test]
async fn zy_how_many_go() -> Result<()> {
    let w = "(deduce (?f :app.do/part* ?w) (?f :syntax/form `(app/ask ?w)))";
    let t = "(deduce (?f :syntax/expansion* `(app/one)) (?f :syntax/form `(app/ask _)) (?f :app.do/part* ?x) (?x = 1))";
    let s = |x: &str| -> Result<SyntaxRule> { Ok(stored(&tree(x)?, &trees(&[CLAIM])?)?) };
    let e = "(deduce (?f :syntax/expansion* `(assert (t:1 :c/v* 1))) (?f :syntax/form `(app/ask _)))";
    let n: Vec<String> = (0..5).map(|i| format!("(deduce (?f :syntax/warning* \"unrelated {i}\") (?f :syntax/form `(app/ask _)))")).collect();
    for (name, held, text) in [
        ("five after", { let mut h = vec![w.to_string(), t.into()]; h.extend(n.clone()); h.push(e.into()); h }, "(app/ask 5)".to_string()),
        ("five before", { let mut h = n.clone(); h.push(e.into()); h.push(w.to_string()); h.push(t.into()); h }, "(app/ask 5)".into()),
        ("written and used", vec![w.to_string(), t.into()], format!("{e} (app/ask 5)")),
        ("control, no clash", vec![w.to_string()], format!("{e} (app/ask 5)")),
        ("another operator", vec![w.to_string(), t.into()], "(deduce (?f :syntax/expansion* `(app/ask 5)) (?f :syntax/form `(app/other _))) (app/other 1)".into()),
    ] {
        let (reader, branch) = replica(held.iter().map(|r| s(r)).collect::<Result<_>>()?).await?;
        let c = check(&Analyzer::new()?, &branch, &format!("(claim (:c/v* integer) :demo.c/v) {text}"), &reader).await?;
        println!("%% {name}: set aside {} steps {}", c.diagnostics().iter().filter(|d| d.message.contains("takes no part")).count(), c.steps().len());
        for d in c.diagnostics() { println!("%%    {} {}", d.refusal.is_some(), d.message.chars().take(260).collect::<String>()); }
    }
    Ok(())
}
