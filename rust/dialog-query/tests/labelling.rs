//! The labelling a rule's canonical spelling is made by, given atoms of
//! a caller's own: anything that names variables apart from their
//! spelling, as the notation's stored definitions do, gets the names a
//! rule of the same structure would.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;
use std::convert::Infallible;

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

/// Four directed three-cycles nothing tells apart have no swap of two
/// variables that leaves them spelled alike, and telling them apart
/// takes 12 * 9 * 6 * 3 = 1944 leaves, past the bound: the best of the
/// leaves visited would depend on the names given, so there is no
/// labelling.
#[dialog_common::test]
fn it_gives_no_labelling_past_its_bound() {
    let names: Vec<String> = (0..12).map(|at| format!("v{at:02}")).collect();
    let atoms: Vec<Atom> = (0..12)
        .map(|at| {
            let next = at / 3 * 3 + (at + 1) % 3;
            atom("edge", &[("from", &names[at]), ("to", &names[next])])
        })
        .collect();
    let (names, spellings) = labelled(&atoms);
    assert_eq!(names, None);
    assert!(spellings > 1024, "{spellings} spellings asked for");
}
