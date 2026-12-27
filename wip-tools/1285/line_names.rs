#[cfg(test)]
mod zz_names {
    use super::*;
    use std::collections::BTreeMap;

    const VALUES: [&str; 2] = ["A", "B"];
    /// The operations a line may take, `undo` taking back 1 or 2 instants.
    const OPS: [&str; 16] = [
        "many A", "many B", "many AB", "one A", "one B", "retract A", "retract B", "retract AB",
        "clear", "undo 1", "undo 2", "same A", "same B", "replay AB", "replay BA", "drop entity",
    ];

    fn fact(value: &str) -> Fact {
        Fact {
            the: "person/name".parse().unwrap(),
            of: "id:a".parse().unwrap(),
            is: Value::String(value.into()),
        }
    }
    fn many(values: &str, cardinality: Cardinality) -> Changes {
        let mut changes = Changes::new();
        for value in values.chars() {
            let fact = fact(&value.to_string());
            changes.associate(fact.the, fact.of, fact.is, cardinality);
        }
        changes
    }
    fn retract(values: &str) -> Changes {
        let mut changes = Changes::new();
        for value in values.chars() {
            let fact = fact(&value.to_string());
            changes.dissociate(fact.the, fact.of, fact.is);
        }
        changes
    }
    fn copy(line: &Ephemeral) -> Ephemeral {
        let state = line.state.read();
        let state = State { now: state.now.clone(), log: state.log.clone() };
        Ephemeral { state: Arc::new(RwLock::new(state)), guarded: false }
    }
    /// The line after `op`, or `None` where it does not apply.
    fn after(line: &Ephemeral, op: &str) -> Option<Ephemeral> {
        let (verb, what) = op.split_once(' ').unwrap_or((op, ""));
        let next = copy(line);
        match verb {
            "many" => { next.apply(many(what, Cardinality::Many)).unwrap(); }
            "one" => { next.apply(many(what, Cardinality::One)).unwrap(); }
            "retract" => { next.apply(retract(what)).unwrap(); }
            "clear" => { next.clear(); }
            "drop" => { next.retain_entities(|_| false); }
            "replay" => { next.replay(many(what, Cardinality::Many), Moment::next()).unwrap(); }
            "same" => {
                let at = line.frozen().facts.rows().map(|r| r.written).max()?;
                next.apply_at(many(what, Cardinality::Many), at).unwrap();
            }
            "undo" => {
                let count: usize = what.parse().unwrap();
                let instants = { let state = line.state.read(); state.log.iter().cloned().collect::<Vec<_>>() };
                let from = instants.len().checked_sub(count)?;
                return Some(line.rewound(&instants[from..]));
            }
            _ => unreachable!(),
        }
        Some(next)
    }
    /// What a read tells of lines: each fact held with its place among all
    /// moments, and what is hidden.
    fn reads(lines: &[&Ephemeral]) -> String {
        let frozen: Vec<_> = lines.iter().map(|line| line.frozen()).collect();
        let mut moments: Vec<Moment> = frozen.iter().flat_map(|f| f.facts.rows().map(|r| r.written).collect::<Vec<_>>()).collect();
        moments.sort();
        moments.dedup();
        frozen.iter().map(|f| {
            let mut held: Vec<String> = f.facts.rows().map(|r| format!("{:?}@{}", r.fact.is, moments.binary_search(&r.written).unwrap())).collect();
            held.sort();
            let mut hidden: Vec<String> = f.shadowed.values().map(|f| format!("-{:?}", f.is)).collect();
            hidden.sort();
            format!("{held:?}{hidden:?}")
        }).collect::<Vec<_>>().join(" | ")
    }
    type Named = HashMap<String, BTreeMap<String, String>>;
    fn tell(named: &Named, what: &str) {
        let mut clashes: Vec<_> = named.values().filter(|states| states.len() > 1).collect();
        clashes.sort_by_key(|s| s.values().map(String::len).sum::<usize>());
        println!("ZN {what}: {} names, {} of them for states that read apart", named.len(), clashes.len());
        let mut kinds: BTreeMap<String, usize> = BTreeMap::new();
        for c in &clashes {
            let verbs = ["same", "replay", "undo", "clear", "drop"].iter().filter(|v| c.values().any(|p| p.contains(**v))).copied().collect::<Vec<_>>().join("+");
            *kinds.entry(verbs).or_default() += 1;
        }
        println!("ZN   by what they use: {kinds:?}");
        let mut shown: HashSet<String> = HashSet::new();
        for c in clashes {
            let verbs: String = ["same", "replay", "undo", "clear", "drop"].iter().filter(|v| c.values().any(|p| p.contains(**v))).copied().collect();
            if shown.insert(verbs) { println!("ZN   shortest: {c:?}"); }
        }
    }
    fn note(named: &mut Named, name: String, state: String, path: &str) {
        let held = named.entry(name).or_default().entry(state).or_insert_with(|| path.into());
        if path.len() < held.len() { *held = path.into(); }
    }

    #[test]
    fn zz_every_program_of_one_line() {
        let depth: usize = std::env::var("DEPTH").ok().and_then(|d| d.parse().ok()).unwrap_or(5);
        let (mut named, mut settled, mut wrong, mut count) = (Named::new(), Named::new(), 0usize, 0usize);
        // Each with how it read before each of its instants.
        let mut stack = vec![(Ephemeral::new(), String::new(), 0usize, Vec::<String>::new())];
        while let Some((line, path, at, history)) = stack.pop() {
            count += 1;
            let state = reads(&[&line]);
            note(&mut named, format!("{:?}", line.revision()), state.clone(), &path);
            note(&mut settled, format!("{:?}", line.settled()), state.clone(), &path);
            if at == depth { continue; }
            for op in OPS {
 if op.starts_with("undo") && line.state.read().log.is_empty() { continue; }
                let Some(next) = after(&line, op) else { continue };
                let path = format!("{path}{op}; ");
                let mut history = history.clone();
                match op.split_once(' ') {
                    Some(("undo", n)) => {
                        let n: usize = n.parse().unwrap();
                        if history.len() >= n && history[history.len() - n] != reads(&[&next]) {
                            wrong += 1;
                            if wrong < 4 { println!("ZN undo wrong: {path} {} is {}", history[history.len() - n], reads(&[&next])); }
                        }
                        history.clear();
                    }
                    
                    _ if next.revision() != line.revision() => history.push(state.clone()),
                    _ => if state != reads(&[&next]) { println!("ZN moved unnamed: {path} {state} -> {}", reads(&[&next])); },
                }
                stack.push((next, path, at + 1, history));
            }
        }
        println!("ZN {count} programs, undone wrongly {wrong}");
        tell(&named, "one line, revision");
        let _ = VALUES;
    }

    #[test]
    fn zz_every_program_of_two_lines() {
        let depth: usize = std::env::var("DEPTH2").ok().and_then(|d| d.parse().ok()).unwrap_or(4);
        let mut named = Named::new();
        let mut stack = vec![([Ephemeral::new(), Ephemeral::new()], String::new(), 0usize)];
        while let Some((lines, path, at)) = stack.pop() {
            let name = format!("{:?} {:?}", lines[0].revision(), lines[1].revision());
            note(&mut named, name, reads(&[&lines[0], &lines[1]]), &path);
            if at == depth { continue; }
            for (i, op) in [0, 1].into_iter().flat_map(|i| ["many A", "many B", "one A", "retract A", "clear", "undo 1"].map(|op| (i, op))) {
                let Some(next) = after(&lines[i], op) else { continue };
                let mut lines = lines.clone();
                lines[i] = next;
                stack.push((lines, format!("{path}{i}:{op}; "), at + 1));
            }
        }
        tell(&named, "two lines, both revisions");
    }

    /// The same writes give one name.
    #[test]
    fn zz_same_writes() {
        for (what, ops) in [("clear", vec!["retract AB", "clear"]), ("drop", vec!["retract AB", "drop entity"]), ("undo", vec!["retract AB", "undo 1"]), ("replay", vec!["replay AB"])] {
            let names: HashSet<_> = (0..64).map(|_| {
                let mut line = Ephemeral::new();
                for op in &ops { line = after(&line, op).unwrap(); }
                line.revision()
            }).collect();
            println!("ZN {what}: 64 times the same writes, {} names", names.len());
        }
    }

    /// Of the states one name stands for, whether any differ in the facts held
    /// or hidden, and not only in which of them is the newer.
    #[test]
    fn zz_clashes_of_facts() {
        let mut named = Named::new();
        let mut stack = vec![(Ephemeral::new(), String::new(), 0usize)];
        while let Some((line, path, at)) = stack.pop() {
            let state = reads(&[&line]);
            let facts: String = state.split('@').enumerate().map(|(i, s)| if i == 0 { s } else { &s[1..] }).collect();
            note(&mut named, format!("{:?}", line.revision()), facts, &path);
            if at == 5 { continue; }
            for op in OPS {
                if op.starts_with("undo") && line.state.read().log.is_empty() { continue; }
                if let Some(next) = after(&line, op) { stack.push((next, format!("{path}{op}; "), at + 1)); }
            }
        }
        tell(&named, "facts alone, no order");
    }

    /// Two lines of one name, and what the same write does to each.
    #[test]
    fn zz_one_name_two_reads() {
        for (first, second) in [("A", "B"), ("B", "A")] {
            for (what, one, other) in [("two steps of one commit", format!("many {first}; same {second}"), format!("many {first}; many {second}")),
                                       ("a restore", "many AB".to_string(), format!("replay {first}{second}"))] {
                let line = |path: &str| path.split("; ").fold(Ephemeral::new(), |line, op| after(&line, op).unwrap());
                let (one, other) = (line(&one), line(&other));
                for value in ["A", "B"] {
                    let wrote = |line: &Ephemeral| copy(line).apply(many(value, Cardinality::One)).unwrap().is_some();
                    println!("ZN {what}, {first} then {second}: one name {}, a write of {value} changes it: {} and {}", one.revision() == other.revision(), wrote(&one), wrote(&other));
                }
            }
        }
    }
}
