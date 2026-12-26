
    /// As `verdicts`, the rules handed over in the order `turn`, each with the install `when` gives it; the rules set aside, sorted.
    fn zz_aside(rules: &[DeductiveRule], when: &[Installed], turn: &[usize]) -> Option<Vec<String>> {
        let heads: Vec<_> = rules.iter().map(|rule| rule.heads().expect("its heads").remove(0)).collect();
        let on = |field: &ConceptFieldDescriptor| Reach::of(field.the()).on_entity().expect("a relation");
        let derived: HashSet<Entity> = heads.iter().map(|head| on(&head.field)).collect();
        let reads = |the: &The| Reach::of(the).on_entity().is_some_and(|on| derived.contains(&on));
        let mut bundles: BTreeMap<Entity, ConceptRules> = BTreeMap::new();
        for at in turn { let (rule, head) = (&rules[*at], &heads[*at]);
            let read = head.rule.reading_derived(&reads).ok()?;
            let bundle = bundles.entry(on(&head.field)).or_insert_with(|| ConceptRules::new(head.rule.conclusion()));
            bundle.install_head(read.unwrap_or_else(|| head.rule.clone()), when[*at].clone(), rule); }
        let analysis = ProgramAnalysis::analyze_with(&bundles, derived);
        let aside = analysis.quarantined();
        let mut out: Vec<String> = rules.iter().enumerate().filter(|(_, rule)| { let id = rule.this(); aside.iter().any(|it| it.held.contains(&id) || it.rule == id) }).map(|(at, _)| at.to_string()).collect();
        out.sort(); Some(out) }
    #[test]
    fn zz_orders() {
        let programs: usize = std::env::var("PROGRAMS").ok().and_then(|n| n.parse().ok()).unwrap_or(3000);
        for typed in [false, true] { for shared in [false, true] {
            let mut seed = 77001u64 + typed as u64; let mut draw = |below: usize| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; (seed % below as u64) as usize };
            let (mut some, mut by_order, mut unsettled, mut shifted, mut total, mut longer) = (0, 0, 0, 0, 0, 0); let mut shown = 0;
            for program in 0..programs { let mut rules: Vec<DeductiveRule> = Vec::new();
                for _ in 0..3 + draw(5) { let rule = if typed { drawn_typed(&mut draw) } else { drawn(&mut draw) }; if rules.iter().any(|held| held.this() == rule.this()) { continue } rules.push(rule); if verdicts(&rules).is_none() { rules.pop(); } }
                // `shared`: some rules at one install, as rules of one commit are.
                let mut n = 0u64; let when: Vec<Installed> = rules.iter().map(|_| { if !shared || draw(2) == 0 { n += 1; } Installed::Registered(n) }).collect();
                let ids: Vec<usize> = (0..rules.len()).collect(); let Some(first) = zz_aside(&rules, &when, &ids) else { continue }; total += 1; some += usize::from(!first.is_empty());
                let mut differ = false; for _ in 0..6 { let mut turn = ids.clone(); for i in (1..turn.len()).rev() { let j = draw(i + 1); turn.swap(i, j); } differ |= zz_aside(&rules, &when, &turn).as_ref() != Some(&first); } by_order += usize::from(differ);
                // the rules kept stand by themselves
                let kept: Vec<usize> = ids.iter().copied().filter(|at| !first.contains(&at.to_string())).collect(); let alone = zz_aside(&rules, &when, &kept); unsettled += usize::from(alone.as_ref().is_some_and(|it| it.iter().any(|at| kept.contains(&at.parse().unwrap())))) ;
                // each rule set aside does not stand with the kept rules before it
                for at in &first { let at: usize = at.parse().unwrap(); let turn: Vec<usize> = kept.iter().copied().filter(|k| when[*k] < when[at]).chain([at]).collect(); let sub: Vec<DeductiveRule> = turn.iter().map(|k| rules[*k].clone()).collect(); let w: Vec<Installed> = turn.iter().map(|k| when[*k].clone()).collect(); let ids: Vec<usize> = (0..sub.len()).collect();
                    if zz_aside(&sub, &w, &ids).is_some_and(|it| it.is_empty()) { longer += 1; if shown < 3 && !shared { shown += 1; println!("ZZ needless: program {program} rule {at} of {} aside {first:?}", rules.len()); for r in &rules { println!("ZZ    {r}"); } } } }
                let mut before: Vec<String> = vec![]; if !shared { for upto in 1..=rules.len() { let now = zz_aside(&rules[..upto], &when[..upto], &ids[..upto]).unwrap_or_default(); if now.iter().filter(|at| at.parse::<usize>().unwrap() + 1 < upto).cloned().collect::<Vec<_>>() != before { shifted += 1; break } before = now; } } }
            println!("ZZ typed {typed} shared {shared}: programs {total}, with one set aside {some}, differs by order handed over {by_order}, kept ones do not stand {unsettled}, an older verdict changes {shifted}, set aside though it stands with the kept ones before it {longer}"); } } }
    /// Time as rules that each close the cycle of one collection grow, and rules beside them.
    #[test]
    fn zz_cost() {
        for (bad, sound) in [(0, 0), (1, 0), (1, 100), (1, 400), (4, 100), (16, 100), (16, 400), (64, 100), (64, 400), (128, 100)] { for typed in [false, true] {
            let mut rules = vec![]; 
            let list = |kind: &str| serde_json::json!({ "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many", "as": kind });
            let made = |json: serde_json::Value| serde_json::from_value::<DeduceDescriptor>(json).expect("a rule").compile().expect("compiles");
            for n in 0..sound { rules.push(concluding(text(&format!("s{n}")), vec![fact(&format!("base/s{n}"), "list", var("item"))])); }
            if typed { rules.push(made(serde_json::json!({ "deduce": [{ "attribute": (list("natural:")), "of": (var("list")), "is": (var("item")), "key": (text("x")) }], "when": [{ "assert": { "with": { "v": (list("natural:")) } }, "where": { "this": (var("list")), "v": (var("item")), "v/key": (var("any")) } }] })));
                for n in 0..bad { rules.push(made(serde_json::json!({ "deduce": [{ "attribute": (list("float:")), "of": (var("list")), "is": (var("item")), "key": (text(&format!("b{n}"))) }], "when": [{ "assert": { "with": { "v": (list("float:")) } }, "where": { "this": (var("list")), "v": (var("item")), "v/key": (var("any")) } }] }))); } }
            else { for n in 0..bad { rules.push(concluding(text(&format!("b{n}")), vec![entry(var("any")), deduced("app.list/x")])); } }
            let when: Vec<Installed> = (0..rules.len()).map(|at| Installed::Registered(at as u64)).collect(); let ids: Vec<usize> = (0..rules.len()).collect(); if rules.is_empty() { continue }
            let mut best = f64::MAX; let mut aside = 0; for _ in 0..3 { let at = std::time::Instant::now(); aside = zz_aside(&rules, &when, &ids).map_or(9999, |it| it.len()); best = best.min(at.elapsed().as_secs_f64()); if best > 5.0 { break } }
            println!("ZZ cost typed {typed} bad {bad} sound {sound}: set aside {aside}, {:.1} ms", best * 1e3); } } }
