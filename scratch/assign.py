p = "rust/dialog-notation/src/view/shape.rs"
s = open(p).read()

start = s.index("/// Give out `pool` among part `at`")
end = s.index("/// What to say of each repeat of `parts`")
new_fn = r'''/// Whether part `ancestor` stands above part `part`, or is it.
fn above(parts: &[Part], ancestor: usize, mut part: usize) -> bool {
    loop {
        if part == ancestor {
            return true;
        }
        match parts[part].parent {
            Some(parent) => part = parent,
            None => return false,
        }
    }
}

/// `among` with every part that stands above another of them left out:
/// the innermost on each line.
fn innermost(parts: &[Part], among: &BTreeSet<usize>) -> BTreeSet<usize> {
    among
        .iter()
        .copied()
        .filter(|part| {
            !among
                .iter()
                .any(|other| other != part && above(parts, *part, *other))
        })
        .collect()
}

/// How far each variable is from `from`, in premises: a variable of
/// `from` is 0, one a premise names beside it 1, and so on.
fn reach(from: &BTreeSet<String>, read: &[Vec<String>]) -> BTreeMap<String, usize> {
    let mut far: BTreeMap<String, usize> = from.iter().map(|name| (name.clone(), 0)).collect();
    let mut edge: Vec<String> = from.iter().cloned().collect();
    let mut step = 0;
    while !edge.is_empty() {
        step += 1;
        let mut next = Vec::new();
        for names in read {
            if !names.iter().any(|name| edge.contains(name)) {
                continue;
            }
            for name in names {
                if !far.contains_key(name) {
                    far.insert(name.clone(), step);
                    next.push(name.clone());
                }
            }
        }
        edge = next;
    }
    far
}

/// Give out `premises` among `parts`, and tell each repeat's rows apart.
///
/// Each variable is of one part, or of several beside each other:
///
/// - the subject's are the root's, and what a part's row shows, its
///   `key:` and its `by:` are that part's, the outermost where a row
///   shows what a row above it shows;
/// - any other is of the part whose shown variables it is fewest premises
///   from, the innermost on a line where two are as near, and of each of
///   several beside each other as near. One no shown variable reaches is
///   placed so by the part's key, and one nothing reaches is the root's.
///
/// So `(?l :list/board ?b) (?l :list/name ?ln)` puts `?l` with the lists
/// that show `?ln`, and `(?b :board/owner ?o) (?o :user/name ?n)` puts
/// `?o` with the root that shows `?n`, though a repeat reads it too.
///
/// A premise is read by the innermost part of its variables. Where those
/// are several beside each other, it is read by each, a premise of the
/// same rows shown twice, unless two of its variables are each of one of
/// them alone: that premise would join two repeats' rows, and is refused
/// as [`ShapeError::Crossed`].
///
/// A repeat with no `key:` tells its rows apart by every variable of its
/// own: what it shows and the variables of its part, never a repeat's
/// inside it.
fn assign(
    parts: &mut [Part],
    written: &[Syntax],
    subject: &Syntax,
    premises: &[Syntax],
) -> Result<(), ShapeError> {
    let read: Vec<Vec<String>> = premises.iter().map(names).collect();
    // The variables each part shows, outermost first.
    let mut of: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
    for name in names(subject) {
        of.insert(name, BTreeSet::from([0]));
    }
    let mut shown: Vec<BTreeSet<String>> = vec![BTreeSet::new(); parts.len()];
    let mut keyed: Vec<BTreeSet<String>> = vec![BTreeSet::new(); parts.len()];
    for (at, part) in parts.iter().enumerate() {
        for name in part.holes.iter().chain(&part.by) {
            if !of.contains_key(name) {
                of.insert(name.clone(), BTreeSet::from([at]));
                shown[at].insert(name.clone());
            }
        }
        for name in &part.key {
            if !of.contains_key(name) {
                of.insert(name.clone(), BTreeSet::from([at]));
                keyed[at].insert(name.clone());
            }
        }
    }
    let near: Vec<BTreeMap<String, usize>> = shown.iter().map(|from| reach(from, &read)).collect();
    let keyed_near: Vec<BTreeMap<String, usize>> = (0..parts.len())
        .map(|at| {
            let mut from = keyed[at].clone();
            from.extend(shown[at].iter().cloned());
            if at == 0 {
                from.extend(names(subject));
            }
            reach(&from, &read)
        })
        .collect();
    let mut every: Vec<String> = Vec::new();
    for names in &read {
        for name in names {
            if !every.contains(name) {
                every.push(name.clone());
            }
        }
    }
    for name in &every {
        if of.contains_key(name) {
            continue;
        }
        let nearest = |by: &[BTreeMap<String, usize>]| -> BTreeSet<usize> {
            let Some(least) = by.iter().filter_map(|far| far.get(name)).min() else {
                return BTreeSet::new();
            };
            by.iter()
                .enumerate()
                .filter(|(_, far)| far.get(name) == Some(least))
                .map(|(at, _)| at)
                .collect()
        };
        let mut parts_of = nearest(&near);
        if parts_of.is_empty() {
            parts_of = nearest(&keyed_near);
        }
        if parts_of.is_empty() {
            parts_of.insert(0);
        }
        of.insert(name.clone(), innermost(parts, &parts_of));
    }
    let mut given: Vec<Vec<Syntax>> = vec![Vec::new(); parts.len()];
    for (premise, names) in premises.iter().zip(&read) {
        let mut readers = BTreeSet::new();
        for name in names {
            readers.extend(of[name].iter().copied());
        }
        if readers.is_empty() {
            readers.insert(0);
        }
        let readers = innermost(parts, &readers);
        if readers.len() > 1 {
            // Two of its variables each of one repeat alone, beside the
            // other: the premise joins their rows.
            let alone: Vec<usize> = names
                .iter()
                .filter_map(|name| {
                    let parts_of = innermost(parts, &of[name]);
                    match parts_of.len() {
                        1 => parts_of.into_iter().next(),
                        _ => None,
                    }
                })
                .filter(|part| readers.iter().any(|reader| above(parts, *part, *reader)))
                .collect();
            let crossed = alone.iter().any(|one| {
                alone
                    .iter()
                    .any(|other| !above(parts, *one, *other) && !above(parts, *other, *one))
            });
            if crossed {
                return Err(ShapeError::Crossed {
                    premise: premise.to_string(),
                });
            }
        }
        for reader in readers {
            given[reader].push(premise.clone());
        }
    }
    for (at, premises) in given.into_iter().enumerate() {
        parts[at].premises = premises;
    }
    // Each repeat is read, and what each part shows is bound on its line.
    for at in 1..parts.len() {
        if parts[at].premises.is_empty() {
            return Err(ShapeError::Unread(written[at].to_string()));
        }
    }
    let subject_names = names(subject);
    for at in 0..parts.len() {
        let mut bound: BTreeSet<String> = subject_names.iter().cloned().collect();
        let mut line = Some(at);
        while let Some(part) = line {
            bound.extend(parts[part].premises.iter().flat_map(names));
            line = parts[part].parent;
        }
        let part = &parts[at];
        if let Some(hole) = part
            .holes
            .iter()
            .chain(&part.key)
            .chain(&part.by)
            .find(|name| !bound.contains(*name))
        {
            return Err(ShapeError::Unbound(hole.clone()));
        }
    }
    // A repeat with no `key:` tells its rows apart by its own variables.
    for at in 1..parts.len() {
        if !parts[at].key.is_empty() {
            parts[at].identity = parts[at].key.clone();
            continue;
        }
        let mut identity: Vec<String> = parts[at].holes.clone();
        for premise in &parts[at].premises {
            for name in names(premise) {
                if !identity.contains(&name) && of.get(&name).is_some_and(|of| of.contains(&at)) {
                    identity.push(name);
                }
            }
        }
        parts[at].identity = identity;
    }
    Ok(())
}

'''
s = s[:start] + new_fn + s[end:]

old_call = """        let outside: BTreeSet<String> = names(subject).into_iter().collect();
        give(&mut parts, &reading.written, 0, &outside, premises.clone())?;"""
assert old_call in s
s = s.replace(old_call, """        assign(&mut parts, &reading.written, subject, &premises)?;""")

# Shared is no longer made: a join on a parent's variable is kept.
old_shared = s[s.index("    /// A variable that a repeat's premises and the premises outside it\n"):s.index("    /// A hole of the root that no premise of it binds.")]
s = s.replace(old_shared, "")
s = s.replace("""            ShapeError::Shared { .. }
            | ShapeError::Crossed { .. }""", """            ShapeError::Crossed { .. }""")
s = s.replace("""    /// A hole of the root that no premise of it binds.
    #[error("the value shows ?{0}, which no premise outside its repeats binds")]""",
"""    /// A variable a row shows, or keys or orders its rows by, that no
    /// premise of it or of a row above it binds.
    #[error("the value shows ?{0}, which no premise of its row or of a row above it binds")]""")
s = s.replace("""    /// A premise that two repeats beside each other read.
    #[error("{premise} reads the rows of two repeats beside each other")]""" if "A premise that two repeats beside" in s else "@@none@@", "")
open(p, "w").write(s)
print("ok")
