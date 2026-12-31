//! The labelling a rule's canonical spelling is made by, given atoms of
//! a caller's own: anything that names variables apart from their
//! spelling, as the notation's stored definitions do, gets the names a
//! rule of the same structure would.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;

use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::rule::canonical::{Atom, SEARCH_BOUND, labelling};
use dialog_query::{DeductiveRule, TypeError};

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

/// The names `atoms` are numbered by, `v0`, `v1`, ...; none past the bound.
fn labelled(atoms: &[Atom]) -> Option<BTreeMap<String, String>> {
    let numbered = labelling(&locals(atoms), atoms)?.into_iter().enumerate();
    Some(
        numbered
            .map(|(at, name)| (name, format!("v{at}")))
            .collect(),
    )
}

/// The canonical spelling of `atoms`: labelled, then spelled.
fn canonical(atoms: &[Atom]) -> Vec<String> {
    spelled(
        atoms,
        &labelled(atoms).expect("a labelling within the bound"),
    )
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

/// With no variable, there is nothing to number.
#[dialog_common::test]
fn it_numbers_nothing_where_there_is_no_variable() {
    assert_eq!(labelling(&[], &[atom("ground", &[])]), Some(Vec::new()));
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
    let mut order = labelling(&locals, &atoms).expect("a labelling within the bound");
    let renamed = [("this", "this"), ("name", "a")];
    let other = [
        atom("person", &[("this", "z"), ("name", "b")]),
        atom("person", &renamed),
    ];
    let other = labelling(&["a", "b", "z"].map(String::from), &other).expect("a labelling");
    let at = |order: &[String], name: &str| order.iter().position(|held| held == name);
    assert_eq!(
        at(&order, "n"),
        at(&other, "a"),
        "the name beside the fixed one is told apart from the other"
    );
    order.sort();
    assert_eq!(order, locals, "a fixed name is not numbered");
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
/// spelling: one of each class is tried and the rest skipped, not each of
/// the sixteen factorial orders, and every spelling of the structure is
/// spelled alike.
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
    assert_eq!(
        canonical(&symmetric(&forward)),
        canonical(&symmetric(&backward))
    );
}

/// Four directed three-cycles nothing tells apart take 12 * 9 * 6 * 3 =
/// 1944 orders to tell apart as one; each is a part of its own, and every
/// spelling of the cycles is spelled alike.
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
    for order in [|at: usize| 11 - at, |at: usize| (at * 5 + 7) % 12] {
        assert_eq!(canonical(&given), canonical(&cycles(&order)));
    }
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

/// A Steiner triple system on 27 points: refinement tells no point apart from
/// another until several are fixed, and few permutations of the points keep
/// it, so telling them apart takes more steps than the bound. There is no
/// labelling, whatever the points are named.
#[dialog_common::test]
fn it_gives_no_labelling_past_its_bound() {
    let system = steiner(27, 0x5eed);
    assert_eq!(system.len(), 117);
    for order in [|at: usize| at, |at: usize| (at * 7 + 3) % 27] {
        assert_eq!(labelled(&triples(&system, &order)), None);
    }
}

/// The triple system as a rule: each triple a premise of three fields
/// alike, the points its variables, beside a premise binding the head.
/// Refinement tells the fields of a premise apart only by the points
/// they hold, so the rule is the triple system, and it is refused as it
/// compiles, whatever its points are named and its premises ordered: 117
/// premises over 27 variables. (The triple system on 9 points
/// compiles, see `it_compiles_a_triple_system_to_one_identity`.)
#[dialog_common::test]
fn it_refuses_a_rule_too_symmetric_to_search() {
    let system = steiner(27, 0x5eed);
    for refused in [
        paired_once(&system, &|at| at, false),
        paired_once(&system, &|at| (at * 7 + 3) % 27, true),
    ] {
        assert!(
            matches!(
                refused,
                Err(TypeError::Unlabellable {
                    bound: SEARCH_BOUND
                })
            ),
            "{refused:?}"
        );
    }
}

/// The triple system on 9 points, 12 premises, compiles, to one identity
/// however it is written. There is one such system, so another seed gives it
/// once more. On 15 points, 35 premises, it takes more than sixteen times the steps
/// that numbering the variables of a stored rule may take, and is refused as
/// it compiles, whatever its points are named.
#[dialog_common::test]
fn it_compiles_a_triple_system_to_one_identity() {
    let this = |seed: u64, order: &dyn Fn(usize) -> usize, reversed: bool| {
        let rule = paired_once(&steiner(9, seed), order, reversed);
        rule.expect("compiles").this()
    };
    let known = this(0x5eed, &|at| at, false);
    assert_eq!(known, this(0x5eed, &|at| 8 - at, true));
    assert_eq!(known, this(0x5eed, &|at| (at * 7 + 3) % 9, false));
    assert_eq!(known, this(7, &|at| at, false));

    let system = steiner(15, 0x5eed);
    for refused in [
        paired_once(&system, &|at| at, false),
        paired_once(&system, &|at| 14 - at, true),
    ] {
        assert!(
            matches!(refused, Err(TypeError::Unnamed { .. })),
            "{refused:?}"
        );
    }
}

/// The rule of the triples of `system`, its points named after `order`.
fn paired_once(
    system: &[[usize; 3]],
    order: &dyn Fn(usize) -> usize,
    reversed: bool,
) -> Result<DeductiveRule, TypeError> {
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
}

/// `copies` disjoint rings of six variables, each joined by two
/// attributes, `p/a` taking each to the next and `p/b` permuting them,
/// beside a premise binding the head; each premise is a concept of one
/// field. Refinement tells no variable of a ring apart from another, and
/// once one is fixed every other is, so each ring has six forms, all
/// different: no permutation of a ring but the identity keeps it. Each ring is
/// a part of its own, so forty of them are six forms to choose from forty
/// times, where a search over the whole had six to the fortieth. Such a rule
/// was refused from four rings on; it compiles, to one identity whatever its
/// variables are named and its premises ordered.
#[dialog_common::test]
fn it_compiles_a_rule_of_alike_parts_each_of_many_forms() {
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
    for copies in [1, 4, 40] {
        let count = copies * 6;
        let known = rule(copies, &|at| at, false).expect("the rings compile");
        // No count is a multiple of seven, so its steps reach every variable.
        for respelled in [
            rule(copies, &|at| count - 1 - at, true),
            rule(copies, &|at| (at * 7 + 5) % count, false),
        ] {
            assert_eq!(known.this(), respelled.expect("it compiles").this());
        }
    }
}
