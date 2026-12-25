//! Appended to `tests/syntax_rules_synced.rs`, whose helpers it uses.
/// Random sets of rules of one form, in random order of age: those set aside
/// against those left out by taking the rules one at a time, the oldest first.
#[tokio::test]
async fn zx_as_one_at_a_time() -> Result<()> {
    let f = "(?f :syntax/form `(app/ask ?w))";
    let claims = trees(&[CLAIM, "(claim (:app.loop/a* any) :app.loop/a)", "(claim (:app.loop/b* any) :app.loop/b)"])?;
    let pool: Vec<String> = [
        "(deduce (?f :app.do/part* ?w) F)", "(deduce (?f :app.do/part* 1) F)", "(deduce (?f :app.do/part* [?w]) F)",
        "(deduce (?f :syntax/expansion* `(app/one)) F (?f :app.do/part* ?x) (?x = 1))",
        "(deduce (?f :syntax/expansion* `(app/two)) F (?f :app.do/part* ?x) (unless (?x = 1)))",
        "(deduce (?f :syntax/warning* \"less\") F (?f :app.do/part* ?x) (?x < 1))",
        "(deduce (?f :syntax/expansion* `(app/three)) F (?f :app.do/part* ?x))",
        "(deduce (?f :syntax/warning* \"none\") F (unless (?f :app.do/part* _)))",
        "(deduce (?f :syntax/warning* \"many\") F (?f :app.do/part* (count ?n)) (?n > 1))",
        "(deduce (?f :app.loop/a* \"text\") F (?f :app.loop/a* ?x))", "(deduce (?f :app.loop/a* true) F (?f :app.loop/a* ?x))",
        "(deduce (?f :app.loop/a* 1) F (unless (?f :app.loop/b* _)))", "(deduce (?f :app.loop/b* 1) F (unless (?f :app.loop/a* _)))",
        "(deduce (?f :app.loop/b* ?n) F (?f :app.loop/a* (count ?n)))", "(deduce (?f :app.loop/a* ?x) F (?f :app.loop/b* ?x))",
        "(deduce (?f :syntax/warning* \"one\") F)", "(deduce (?f :syntax/warning* \"two\") F (?w = 5))", "(deduce (?f :syntax/expansion* `(app/four ?w)) F)",
        "(deduce (?f :syntax/warning* \"bad\") F (unless (?z = ?w)))", "(deduce (?f :syntax/error* {:part ?w :why \"no\"}) F (?f :app.loop/a* ?x) (?x = 1))",
    ].iter().map(|r| r.replace(" F", &format!(" {f}"))).collect();
    let mut rules = vec![];
    for r in &pool { match stored(&tree(r)?, &claims) { Ok(s) => rules.push((r.clone(), s)), Err(e) => println!("%% unstored {r} {}", e.to_string().chars().take(200).collect::<String>()) } }
    let mut seed: u64 = 7;
    let mut next = |n: usize| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; (seed % n as u64) as usize };
    let good = |set: &[&SyntaxRule]| -> Result<bool> { Ok(Rules::of(&told(set.iter().copied())?).is_ok()) };
    let (mut same, mut differ, mut clashes, mut wrong, mut back, mut nonmono, mut unheld) = (0, 0, 0, 0, 0, 0, 0);
    let (op, peer) = test_session_with_peer().await;
    for round in 0..400 {
        let mut left: Vec<usize> = (0..rules.len()).collect();
        let picks: Vec<usize> = (0..3 + next(7)).map(|_| { let i = next(left.len()); left.remove(i) }).collect();
        let repo = peer.space(unique_name("greedy")).open().perform(&op).await?;
        let branch = repo.branch("main").open().perform(&op).await?;
        let mut held = vec![];
        for i in picks {
            #[allow(deprecated)]
            if (branch.transaction().assert(rules[i].1.clone()).commit().publish()).perform(&op).await.is_ok() { held.push(i) } else { unheld += 1 }
        }
        let picks = held;
        let mut kept: Vec<&SyntaxRule> = vec![]; let mut out = BTreeSet::new();
        for i in &picks {
            let r = &rules[*i].1; kept.push(r);
            if !good(&kept)? { kept.pop(); out.insert(r.entity().clone()); }
        }
        let mut was_bad = false;
        for n in 1..=picks.len() { let p: Vec<&SyntaxRule> = picks[..n].iter().map(|i| &rules[*i].1).filter(|r| good(&[*r]).unwrap_or(false)).collect(); let b = !good(&p)?; if was_bad && !b { nonmono += 1; } was_bad = b; }
        let compiled = expand_stored(&trees(&["(app/ask 5)"])?, &mut branch.syntax_rules(), &Approvals::of(&branch), &op).await?;
        let got: BTreeSet<Entity> = compiled.unread.keys().cloned().collect();
        if !out.is_empty() { clashes += 1; }
        if got == out { same += 1 } else {
            differ += 1;
            if differ < 12 { println!("%% round {round} order {:?}", picks); for i in &picks { let e = rules[*i].1.entity(); println!("%%    {} greedy {} got {} | {}", i, if out.contains(e) {"OUT"} else {"in"}, if got.contains(e) {"OUT"} else {"in"}, rules[*i].0.replace(f, "F")); } }
        }
        // What is kept must be accepted, and nothing set aside could be kept.
        let taken: Vec<&SyntaxRule> = picks.iter().map(|i| &rules[*i].1).filter(|r| !got.contains(r.entity())).collect();
        if !good(&taken)? { wrong += 1; }
        for i in &picks { let r = &rules[*i].1; if got.contains(r.entity()) { let with: Vec<&SyntaxRule> = picks.iter().map(|j| &rules[*j].1).filter(|x| !got.contains(x.entity()) || x.entity() == r.entity()).collect(); if good(&with)? { back += 1; println!("%% could stay in round {round}: {}", rules[*i].0.replace(f, "F")); } } }
        // What is said "beside" a rule names one that is there and not itself.
        for (e, why) in &compiled.unread { if let Some(o) = why.strip_prefix("beside ") { let o = o.split(", ").next().unwrap().split(": ").next().unwrap(); if o == e.to_string() || !picks.iter().any(|i| rules[*i].1.entity().to_string() == o.trim()) { println!("%% QUOTE {why}"); } } }
    }
    println!("%% rounds 400 with some out {clashes} same {same} differ {differ} kept refused {wrong} could stay {back} not monotone {nonmono} refused at the commit {unheld}");
    Ok(())
}
