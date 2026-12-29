//! The labelling a rule's canonical spelling is made by, given atoms of
//! a caller's own: anything that names variables apart from their
//! spelling, as the notation's stored definitions do, gets the names a
//! rule of the same structure would.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;
use std::convert::Infallible;

use dialog_query::TypeError;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::rule::canonical::{Atom, labelling};

/// An atom of `shape` naming `slots`, each a key and the variable
/// under it.
fn atom(shape: &str, slots: &[(&str, &str)]) -> Atom {
    let mut slots: Vec<(String, String)> = slots
        .iter()
        .map(|(key, name)| (key.to_string(), name.to_string()))
        .collect();
    slots.sort();
    Atom {
        shape: shape.as_bytes().to_vec(),
        slots,
    }
}

/// The variables `atoms` name, each once, in name order.
fn locals(atoms: &[Atom]) -> Vec<String> {
    let mut locals: Vec<String> = atoms
        .iter()
        .flat_map(|atom| atom.slots.iter().map(|(_, name)| name.clone()))
        .collect();
    locals.sort();
    locals.dedup();
    locals
}

/// Names in class order: `v0`, `v1`, ...
fn named(classes: &[Vec<String>]) -> Result<BTreeMap<String, String>, Infallible> {
    Ok(classes
        .iter()
        .flatten()
        .enumerate()
        .map(|(index, local)| (local.clone(), format!("v{index}")))
        .collect())
}

/// `atoms` under `names`, each atom its shape and its renamed slots in
/// order, the atoms sorted, so the order they were given in says nothing.
fn spelled(atoms: &[Atom], names: &BTreeMap<String, String>) -> Vec<String> {
    let mut spelled: Vec<String> = atoms
        .iter()
        .map(|atom| {
            // Sorted renamed: slots under one key are in no order.
            let mut slots: Vec<String> = atom
                .slots
                .iter()
                .map(|(key, name)| format!("{key}={}", names.get(name).unwrap_or(name)))
                .collect();
            slots.sort();
            format!(
                "{}({})",
                String::from_utf8_lossy(&atom.shape),
                slots.join(",")
            )
        })
        .collect();
    spelled.sort();
    spelled
}

/// The canonical spelling of `atoms`: labelled, then spelled.
fn canonical(atoms: &[Atom]) -> Vec<String> {
    let names = labelled(atoms).0.expect("a labelling within the bound");
    spelled(atoms, &names)
}

/// The labelling of `atoms`, none when the search would pass its bound,
/// and how many spellings it asked for.
fn labelled(atoms: &[Atom]) -> (Option<BTreeMap<String, String>>, usize) {
    let locals = locals(atoms);
    let mut spellings = 0;
    let names = labelling(&locals, atoms, named, |names| {
        spellings += 1;
        Ok::<_, Infallible>(spelled(atoms, names).join(";").into_bytes())
    })
    .unwrap_or_else(|never: Infallible| match never {});
    (names, spellings)
}

/// Two spellings of one structure, its variables named apart and its
/// atoms in another order, are spelled alike.
#[dialog_common::test]
fn it_names_variables_apart_from_their_spelling() {
    let one = [
        atom("person", &[("this", "p"), ("name", "n")]),
        atom("manages", &[("this", "p"), ("of", "q")]),
        atom("person", &[("this", "q"), ("name", "m")]),
    ];
    let other = [
        atom("person", &[("this", "boss"), ("name", "x")]),
        atom("person", &[("this", "worker"), ("name", "y")]),
        atom("manages", &[("this", "boss"), ("of", "worker")]),
    ];
    assert_eq!(canonical(&one), canonical(&other));
}

/// Structures that connect their variables differently are spelled
/// apart.
#[dialog_common::test]
fn it_tells_apart_structures_that_connect_their_variables_differently() {
    let chain = [
        atom("edge", &[("from", "a"), ("to", "b")]),
        atom("edge", &[("from", "b"), ("to", "c")]),
    ];
    let fork = [
        atom("edge", &[("from", "a"), ("to", "b")]),
        atom("edge", &[("from", "a"), ("to", "c")]),
    ];
    assert_ne!(canonical(&chain), canonical(&fork));
}

/// A symmetric structure, whose variables refinement cannot tell apart,
/// is spelled the same whichever names it was written with.
#[dialog_common::test]
fn it_breaks_symmetric_ties_the_same_way_for_every_spelling() {
    let spellings = [["a", "b", "c"], ["c", "a", "b"], ["b", "c", "a"]];
    let spelled: Vec<Vec<String>> = spellings
        .iter()
        .map(|[x, y, z]| {
            canonical(&[
                atom("edge", &[("from", x), ("to", y)]),
                atom("edge", &[("from", y), ("to", z)]),
                atom("edge", &[("from", z), ("to", x)]),
            ])
        })
        .collect();
    assert!(
        spelled.windows(2).all(|pair| pair[0] == pair[1]),
        "every spelling of a cycle is spelled alike: {spelled:?}"
    );
}

/// With no variable, nothing is renamed and the caller's functions are
/// not asked.
#[dialog_common::test]
fn it_renames_nothing_where_there_is_no_variable() {
    let names = labelling(
        &[],
        &[atom("ground", &[])],
        |_| -> Result<BTreeMap<String, String>, &'static str> { Err("not asked") },
        |_| -> Result<Vec<u8>, &'static str> { Err("not asked") },
    );
    assert_eq!(names, Ok(Some(BTreeMap::new())));
}

/// An error the caller's spelling gives ends the labelling with that
/// error. The spelling is asked only to compare two candidate namings,
/// so the variables here are interchangeable.
#[dialog_common::test]
fn it_ends_with_the_error_its_spelling_gives() {
    let atoms = [
        atom("edge", &[("from", "a")]),
        atom("edge", &[("from", "b")]),
    ];
    let result = labelling(
        &locals(&atoms),
        &atoms,
        |classes| named(classes).map_err(|never| match never {}),
        |_| -> Result<Vec<u8>, &'static str> { Err("cannot spell") },
    );
    assert_eq!(result, Err("cannot spell"));
}

/// An error the caller's naming gives ends the labelling with that
/// error.
#[dialog_common::test]
fn it_ends_with_the_error_its_naming_gives() {
    let atoms = [atom("edge", &[("from", "a"), ("to", "b")])];
    let result = labelling(
        &locals(&atoms),
        &atoms,
        |_| -> Result<BTreeMap<String, String>, &'static str> { Err("cannot name") },
        |_| -> Result<Vec<u8>, &'static str> { Ok(Vec::new()) },
    );
    assert_eq!(result, Err("cannot name"));
}

/// A name an atom holds that is not among the locals is fixed: it is
/// not renamed, and it tells apart the locals that sit beside it, as
/// `this` does in a rule.
#[dialog_common::test]
fn it_keeps_a_name_not_among_the_locals_fixed() {
    let atoms = [
        atom("person", &[("this", "this"), ("name", "n")]),
        atom("person", &[("this", "q"), ("name", "m")]),
    ];
    let locals: Vec<String> = ["m", "n", "q"]
        .iter()
        .map(|name| name.to_string())
        .collect();
    let names = labelling(&locals, &atoms, named, |names| {
        Ok::<_, Infallible>(spelled(&atoms, names).join(";").into_bytes())
    })
    .unwrap_or_else(|never: Infallible| match never {})
    .expect("a labelling within the bound");
    assert!(!names.contains_key("this"), "a fixed name is not renamed");
    assert_ne!(
        names.get("n"),
        names.get("m"),
        "the name beside the fixed one is told apart from the other"
    );
}

/// Two slots of one atom under one key, as a caller gives for places
/// that say nothing apart (the entries of a set), are told apart by
/// what sits beside them, not by how they are spelled: two spellings of
/// one structure are spelled alike.
#[dialog_common::test]
fn it_names_variables_under_one_key_apart_from_their_spelling() {
    let one = [
        atom("head", &[("this", "n"), ("field", "k"), ("field", "b")]),
        atom("line", &[("key", "k"), ("of", "n"), ("is", "b")]),
    ];
    let other = [
        atom(
            "head",
            &[("this", "book"), ("field", "item"), ("field", "at")],
        ),
        atom("line", &[("key", "at"), ("of", "book"), ("is", "item")]),
    ];
    assert_eq!(canonical(&one), canonical(&other));
}

/// Sixteen variables nothing tells apart, each in one place of a set
/// and each in an atom of its own, swap pairwise without changing the
/// spelling: the search tries one of each class and skips the rest, so
/// it asks for a few hundred spellings, not the sixteen factorial its
/// leaves number, and every spelling of the structure is spelled alike.
#[dialog_common::test]
fn it_tries_one_of_members_that_swap() {
    let symmetric = |names: &[String]| -> Vec<Atom> {
        let set: Vec<(&str, &str)> = names.iter().map(|name| ("in", name.as_str())).collect();
        let mut atoms = vec![atom("set", &set)];
        atoms.extend(names.iter().map(|name| atom("member", &[("is", name)])));
        atoms
    };
    let forward: Vec<String> = (0..16).map(|at| format!("x{at:02}")).collect();
    let backward: Vec<String> = (0..16).map(|at| format!("y{:02}", 15 - at)).collect();
    let (names, spellings) = labelled(&symmetric(&forward));
    assert!(names.is_some(), "a labelling within the bound");
    assert!(spellings <= 200, "{spellings} spellings asked for");
    assert_eq!(
        canonical(&symmetric(&forward)),
        canonical(&symmetric(&backward))
    );
}

/// Four directed three-cycles nothing tells apart take 12 * 9 * 6 * 3 =
/// 1944 leaves to tell apart, but the cycles swap with each other and
/// turn in place: the search finds those symmetries in the leaves it
/// visits and visits a few dozen, and every spelling of the cycles is
/// spelled alike.
#[dialog_common::test]
fn it_tries_one_of_branches_that_swap() {
    let cycles = |order: &dyn Fn(usize) -> usize| -> Vec<Atom> {
        let names: Vec<String> = (0..12).map(|at| format!("v{:02}", order(at))).collect();
        (0..12)
            .map(|at| {
                let next = at / 3 * 3 + (at + 1) % 3;
                atom("edge", &[("from", &names[at]), ("to", &names[next])])
            })
            .collect()
    };
    let given = cycles(&|at| at);
    let (names, spellings) = labelled(&given);
    assert!(names.is_some(), "a labelling within the bound");
    assert!(spellings <= 100, "{spellings} spellings asked for");
    for order in [|at: usize| 11 - at, |at: usize| (at * 5 + 7) % 12] {
        assert_eq!(canonical(&given), canonical(&cycles(&order)));
    }
}

/// Branches nothing tells apart, each two variables joined by an atom, are
/// shown to swap by two spellings of the whole however many they are, not by
/// one for each: a rule of a thousand quotients is a thousand such branches
/// (#2249).
#[dialog_common::test]
fn it_asks_for_no_more_spellings_of_more_branches_that_swap() {
    let spellings = |branches: usize| {
        let names: Vec<(String, String)> = (0..branches)
            .map(|at| (format!("x{at}"), format!("y{at}")))
            .collect();
        let read = |(x, y): &(String, String)| atom("read", &[("of", x), ("is", y)]);
        let atoms: Vec<Atom> = names.iter().map(read).collect();
        let (names, spellings) = labelled(&atoms);
        assert!(names.is_some(), "a labelling within the bound");
        spellings
    };
    assert_eq!(spellings(8), spellings(64));
}

/// A Steiner triple system on `points`: triples of them, every two in
/// exactly one, found by Stinson's hill climb from `seed`.
fn steiner(points: usize, mut seed: u64) -> Vec<[usize; 3]> {
    let mut random = move |bound: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % bound as u64) as usize
    };
    // The third point of the triple each pair is in.
    let mut third = vec![vec![None; points]; points];
    let mut triples = 0;
    let wanted = points * (points - 1) / 6;
    while triples < wanted {
        let uncovered = |third: &Vec<Vec<Option<usize>>>, x: usize| -> Vec<usize> {
            (0..points)
                .filter(|&y| y != x && third[x][y].is_none())
                .collect()
        };
        let live: Vec<usize> = (0..points)
            .filter(|&x| !uncovered(&third, x).is_empty())
            .collect();
        let x = live[random(live.len())];
        let open = uncovered(&third, x);
        let y = open[random(open.len())];
        let z = loop {
            let z = open[random(open.len())];
            if z != y || open.len() == 1 {
                break z;
            }
        };
        if z == y {
            continue;
        }
        if let Some(w) = third[y][z] {
            for (a, b) in [(y, z), (y, w), (z, w)] {
                third[a][b] = None;
                third[b][a] = None;
            }
            triples -= 1;
        }
        for (a, b, c) in [(x, y, z), (y, z, x), (x, z, y)] {
            third[a][b] = Some(c);
            third[b][a] = Some(c);
        }
        triples += 1;
    }
    let mut found = Vec::with_capacity(wanted);
    for (a, row) in third.iter().enumerate() {
        for (b, c) in row.iter().enumerate().skip(a + 1) {
            if let Some(c) = *c
                && c > b
            {
                found.push([a, b, c]);
            }
        }
    }
    found
}

/// The triples of `system` as atoms, each its points as places of a set,
/// the points named after `order`.
fn triples(system: &[[usize; 3]], order: &dyn Fn(usize) -> usize) -> Vec<Atom> {
    system
        .iter()
        .map(|points| {
            let names: Vec<String> = points
                .iter()
                .map(|point| format!("p{:02}", order(*point)))
                .collect();
            atom(
                "triple",
                &[("in", &names[0]), ("in", &names[1]), ("in", &names[2])],
            )
        })
        .collect()
}

/// A Steiner triple system on fifteen points: refinement tells no
/// point apart from another until three are fixed, and few permutations
/// of the points keep it, so its leaves spell more ways than the bound. There is no labelling, and the search finds that out
/// whatever the points are named: each spelling of the leaves is found
/// whichever leaves the search skips, so every naming finds as many.
#[dialog_common::test]
fn it_gives_no_labelling_past_its_bound() {
    let system = steiner(15, 0x5eed);
    assert_eq!(system.len(), 35);
    for order in [
        |at: usize| at,
        |at: usize| 14 - at,
        |at: usize| (at * 7 + 3) % 15,
    ] {
        let (names, spellings) = labelled(&triples(&system, &order));
        assert_eq!(names, None);
        assert!(spellings > 1024, "{spellings} spellings asked for");
    }
}

/// The triple system as a rule: each triple a premise of three fields
/// alike, the points its variables, beside a premise binding the head.
/// Refinement tells the fields of a premise apart only by the points
/// they hold, so the rule is the triple system, and it is refused as it
/// compiles, whatever its points are named and its premises ordered: 35
/// premises over 15 variables. (The triple systems on 7, 9 and 13 points
/// compile.) It is not the smallest rule refused: see
/// `it_refuses_a_rule_of_alike_parts_each_spelled_many_ways`.
#[dialog_common::test]
fn it_refuses_a_rule_whose_leaves_spell_past_its_bound() {
    let system = steiner(15, 0x5eed);
    let rule = |order: &dyn Fn(usize) -> usize, reversed: bool| {
        let var = |name: String| serde_json::json!({ "?": { "name": name } });
        let field = serde_json::json!({ "the": "p/c", "as": "entity:" });
        let mut when: Vec<serde_json::Value> = system
            .iter()
            .map(|points| {
                serde_json::json!({
                    "assert": { "with": { "a": field, "b": field, "c": field } },
                    "where": {
                        "this": { "?": {} },
                        "a": var(format!("p{:02}", order(points[0]))),
                        "b": var(format!("p{:02}", order(points[1]))),
                        "c": var(format!("p{:02}", order(points[2])))
                    }
                })
            })
            .collect();
        if reversed {
            when.reverse();
        }
        when.push(serde_json::json!({
            "assert": { "with": { "k": { "the": "p/k", "as": "entity:" } } },
            "where": { "this": var("this".into()), "k": var("x".into()) }
        }));
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "x": { "the": "log/x", "as": "entity:" } } },
            "when": when
        }))
        .expect("descriptor parses");
        descriptor.compile()
    };
    for refused in [
        rule(&|at| at, false),
        rule(&|at| 14 - at, true),
        rule(&|at| (at * 7 + 3) % 15, false),
    ] {
        assert!(
            matches!(refused, Err(TypeError::Unlabellable { bound: 1024 })),
            "{refused:?}"
        );
    }
}

/// `copies` disjoint rings of six variables, each joined by two
/// attributes, `p/a` taking each to the next and `p/b` permuting them,
/// beside a premise binding the head; each premise is a concept of one
/// field. Refinement tells no variable of a ring apart from another, and
/// once one is fixed every other is, so each ring spells six ways, all
/// different: no permutation of a ring but the identity keeps it. A
/// search must try each of the six in every ring, and the rings are
/// alike, so `copies` of them spell `6^copies` ways: what bounds a rule is
/// not its size but the product of the ways its alike, rigid parts can
/// each be spelled. Four rings, 24 variables and 49 premises, spell 1296
/// ways, past the bound of 1024, and the rule is refused whatever its
/// variables are named and its premises ordered; three rings, 216 ways,
/// compile.
#[dialog_common::test]
fn it_refuses_a_rule_of_alike_parts_each_spelled_many_ways() {
    const NEXT: [usize; 6] = [1, 2, 3, 4, 5, 0];
    const PERMUTED: [usize; 6] = [2, 0, 4, 5, 1, 3];
    let rule = |copies: usize, order: &dyn Fn(usize) -> usize, reversed: bool| {
        let var = |name: String| serde_json::json!({ "?": { "name": name } });
        let step = |the: &str, from: usize, to: usize| {
            serde_json::json!({
                "assert": { "with": { "to": { "the": the, "as": "entity:" } } },
                "where": {
                    "this": var(format!("v{:02}", order(from))),
                    "to": var(format!("v{:02}", order(to)))
                }
            })
        };
        let mut when: Vec<serde_json::Value> = Vec::new();
        for copy in 0..copies {
            for at in 0..6 {
                when.push(step("p/a", copy * 6 + at, copy * 6 + NEXT[at]));
                when.push(step("p/b", copy * 6 + at, copy * 6 + PERMUTED[at]));
            }
        }
        if reversed {
            when.reverse();
        }
        when.push(serde_json::json!({
            "assert": { "with": { "k": { "the": "p/k", "as": "entity:" } } },
            "where": { "this": var("this".into()), "k": var("x".into()) }
        }));
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "x": { "the": "log/x", "as": "entity:" } } },
            "when": when
        }))
        .expect("descriptor parses");
        descriptor.compile()
    };
    let three = rule(3, &|at| at, false).expect("three rings compile");
    let respelled = rule(3, &|at| 17 - at, true).expect("three rings compile");
    assert_eq!(three.this(), respelled.this());
    for refused in [
        rule(4, &|at| at, false),
        rule(4, &|at| 23 - at, true),
        rule(4, &|at| (at * 5 + 7) % 24, false),
    ] {
        assert!(
            matches!(refused, Err(TypeError::Unlabellable { bound: 1024 })),
            "{refused:?}"
        );
    }
}
