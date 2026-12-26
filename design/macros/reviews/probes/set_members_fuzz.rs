
/// Each member against what its parts mean: it is in every part it fits that no
/// other part it fits holds strictly fewer maps than, taken over every map of
/// three keys and two values.
#[dialog_common::test]
fn zz_members_go_where_the_parts_mean() {
    let mut seed: u64 = 11;
    let mut next = |n: u64| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; seed % n };
    let keys = ["a", "b", "c"];
    let universe: Vec<[u64; 3]> = (0..27).map(|n| [n % 3, n / 3 % 3, n / 9]).collect();
    // What a part says of a key: nothing, a variable, one that may be absent, 1, or the shared variable.
    let fits = |part: &[u64; 3], m: &[u64; 3]| {
        let mut shared = None;
        part.iter().zip(m).all(|(says, held)| match says {
            0 | 2 => true, 1 => *held != 0, 3 => *held == 1,
            _ => *held != 0 && *shared.get_or_insert(*held) == *held,
        })
    };
    let (mut refused, mut twice, mut nomatch, mut checked, mut wrong_refusal) = (0, 0, 0, 0, 0);
    let mut left_out = 0; let (mut by_order, mut wrong_shared, mut right_shared) = (0, 0, 0);
    for _ in 0..6000 {
        let count = 2 + next(3) as usize;
        let specs: Vec<[u64; 3]> = (0..count).map(|_| [next(5), next(5), next(5)]).collect();
        let rest = next(3) == 0;
        let sets: Vec<Vec<bool>> = specs.iter().map(|p| universe.iter().map(|m| fits(p, m)).collect()).collect();
        let below = |p: usize, q: usize| sets[p] != sets[q] && sets[p].iter().zip(&sets[q]).all(|(x, y)| !x || *y);
        let equal = (0..count).any(|i| (0..i).any(|j| sets[i] == sets[j]));
        let build = |at: usize| SetPart::run(open_map(&(0..3).filter(|k| specs[at][*k] != 0).map(|k| (keys[k], match specs[at][k] {
            1 => var(&format!("v{at}{}", keys[k])), 2 => optional(&format!("v{at}{}", keys[k])), 3 => constant(1u64), _ => var(&format!("s{at}")) })).collect::<Vec<_>>()));
        let mut parts: Vec<SetPart> = (0..count).map(build).collect();
        if rest { parts.push(SetPart::run(var("rest"))); }
        let everything = sets.iter().any(|s| s.iter().all(|x| *x));
        let made = SetPattern::new(parts.clone());
        let Ok(made) = made else { refused += 1; if !equal && !(rest && everything) { wrong_refusal += 1; if wrong_refusal < 8 { println!("%% refused, not alike: {specs:?} {:?}", SetPattern::new(parts).err()); } } continue };
        if equal { println!("%% accepted though two hold the same: {specs:?}"); }
        let mut turned = parts.clone(); turned.reverse();
        match SetPattern::new(turned) {
            Ok(other) if other == made => {}
            other => { by_order += 1; if !specs.iter().any(|p| p.contains(&4)) { println!("%% by order {specs:?} {:?}", other.is_ok()); } continue }
        }
        let shares = specs.iter().any(|p| p.iter().filter(|x| **x == 4).count() > 1);
        if shares { let ok = universe.iter().all(|m| { let fit: Vec<usize> = (0..count).filter(|p| fits(&specs[*p], m)).collect(); let hold: Vec<usize> = fit.iter().copied().filter(|p| !fit.iter().any(|q| below(*q, *p))).collect();
            let entries: Vec<(&str, u64)> = (0..3).filter(|k| m[*k] != 0).map(|k| (keys[k], m[k])).collect();
            let row = unify(&Pattern::Set(made.clone()), &maps_of(&[&entries]));
            let nothing = hold.iter().any(|p| (0..3).any(|k| specs[*p][k] == 2 && m[k] == 0));
            if nothing { return row.is_none() }
            let Some(row) = row else { return hold.is_empty() && !rest };
            (0..count).all(|p| (0..3).all(|k| { let name = match specs[p][k] { 1 | 2 => format!("v{p}{}", keys[k]), 4 => format!("s{p}"), _ => return true };
              let expected: Vec<u64> = if hold.contains(&p) && m[k] != 0 { vec![m[k]] } else { vec![] }; took(&row, &name) == expected })) });
          if !ok { wrong_shared += 1; if wrong_shared < 6 { println!("%% shared, not by meaning {specs:?}"); } } else { right_shared += 1 } continue }
        let pattern = Pattern::Set(made);
        for m in &universe {
            let entries: Vec<(&str, u64)> = (0..3).filter(|k| m[*k] != 0).map(|k| (keys[k], m[k])).collect();
            let row = unify(&pattern, &maps_of(&[&entries]));
            let fit: Vec<usize> = (0..count).filter(|p| fits(&specs[*p], m)).collect();
            let hold: Vec<usize> = fit.iter().copied().filter(|p| !fit.iter().any(|q| below(*q, *p))).collect();
            checked += 1;
            // A variable of a run that takes nothing of a member it holds: the set is not matched (`Pattern::every`).
            let nothing = hold.iter().any(|p| (0..3).any(|k| specs[*p][k] == 2 && m[k] == 0));
            if nothing { assert!(row.is_none(), "{specs:?} {m:?}"); left_out += 1; continue }
            let Some(row) = row else { nomatch += 1; assert!(hold.is_empty() && !rest, "{specs:?} {m:?} did not match, held by {hold:?}"); continue };
            assert!(!hold.is_empty() || rest, "{specs:?} {m:?} matched");
            if hold.len() > 1 { twice += 1 }
            for p in 0..count { for k in 0..3 {
                let name = match specs[p][k] { 1 | 2 => format!("v{p}{}", keys[k]), 4 => format!("s{p}"), _ => continue };
                let expected: Vec<u64> = if hold.contains(&p) && m[k] != 0 { vec![m[k]] } else { vec![] };
                assert_eq!(took(&row, &name), expected, "{specs:?} {m:?} part {p} {name} held by {hold:?}");
            } }
        }
    }
    println!("%% refused {refused} (not alike {wrong_refusal}) members checked {checked} in two or more {twice} no match {nomatch} a variable takes nothing {left_out} by order {by_order} shared right {right_shared} wrong {wrong_shared}");
}

#[dialog_common::test]
fn zz_one_case() {
    let m = maps_of(&[&[("b", 1)]]);
    let opt = SetPart::run(open_map(&[("a", optional("a")), ("b", constant(1u64))]));
    let two = SetPart::run(open_map(&[("b", var("s"))]));
    for (name, parts) in [("alone", vec![opt.clone()]), ("no optional", vec![SetPart::run(open_map(&[("b", constant(1u64))]))]), ("optional and var", vec![SetPart::run(open_map(&[("a", optional("a")), ("b", var("b"))]))]), ("only optional", vec![SetPart::run(open_map(&[("a", optional("a"))]))]), ("both", vec![opt, two])] {
        println!("%% {name} {:?}", unify(&Pattern::Set(SetPattern::new(parts).expect("made")), &m).is_some());
    }
    println!("%% values {:?} {:?}", constant(1u64), m);
}
