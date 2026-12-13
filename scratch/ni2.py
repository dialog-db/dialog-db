p = 'rust/dialog-notation/src/view/shape.rs'
s = open(p).read()
start = s.index('/// Give out `premises` among `parts`, and tell each repeat\'s rows apart.')
end = s.index('/// Lay the chains from `line`, a chain hanging from `parent` where it')
new = r'''/// `among` with every part that stands below another of them left out:
/// the outermost on each line.
fn outermost(parts: &[Part], among: &BTreeSet<usize>) -> BTreeSet<usize> {
    among
        .iter()
        .copied()
        .filter(|part| {
            !among
                .iter()
                .any(|other| other != part && above(parts, *other, *part))
        })
        .collect()
}

/// A read as the analyzer writes one, `(domain subject name: term)`:
/// its relation, `domain/name`, its subject and its term as written,
/// the selector and the layer around it.
fn read_parts(tree: &Syntax) -> Option<(String, &Syntax, &Syntax)> {
    let Syntax::Application(operator, operand) = tree else {
        return None;
    };
    let Syntax::Reference(domain) = &**operator else {
        return None;
    };
    let [subject] = operand.items.as_slice() else {
        return None;
    };
    let mut terms = operand.terms.iter();
    let (Some((name, term)), None) = (terms.next(), terms.next()) else {
        return None;
    };
    Some((format!("{domain}/{name}"), subject, term))
}

/// The label of a wrapper the analyzer puts around a read's term,
/// `(:one X)`, `(:in X at: :session)`, and what it wraps.
fn wrapper(term: &Syntax) -> Option<(&str, &Syntax, &Parameters)> {
    let Syntax::Application(operator, inner) = term else {
        return None;
    };
    let Syntax::Constant(Value::Entity(label)) = &**operator else {
        return None;
    };
    let label = label.as_str().strip_suffix(':')?;
    let [held] = inner.items.as_slice() else {
        return None;
    };
    Some((label, held, inner))
}

/// Whether a read of `relation` whose term is `term` holds one value of
/// its subject: `(:one …)`, an elected `(:max …)` or `(:min …)`, and
/// `(:many …)` of a relation `functional` says holds one (an unstarred
/// concept or claim of a record, which elects one whole candidate). An
/// entry of a keyed collection or positional relation holds many.
fn one(term: &Syntax, relation: &str, functional: &dyn Fn(&str) -> bool) -> bool {
    let mut term = term;
    while let Some((label, held, _)) = wrapper(term) {
        match label {
            "entry" => return false,
            "one" | "max" | "min" => return true,
            "many" => return functional(relation),
            _ => term = held,
        }
    }
    false
}

/// The variables `premise` fixes once `fixed` are: a read of one value
/// of its subject fixes its value's once its subject is fixed, and a
/// formula its outputs once its inputs are. Nothing else fixes anything.
fn fixes(
    premise: &Syntax,
    fixed: &BTreeSet<String>,
    functional: &dyn Fn(&str) -> bool,
) -> Vec<String> {
    if let Some((relation, subject, term)) = read_parts(premise) {
        let subject_fixed = match subject {
            Syntax::Variable(name) => fixed.contains(name),
            _ => true,
        };
        return match subject_fixed && one(term, &relation, functional) {
            true => names(term),
            false => Vec::new(),
        };
    }
    if let Syntax::Application(operator, operand) = premise
        && matches!(&**operator, Syntax::Constant(Value::Entity(_)))
        && operand
            .items
            .iter()
            .flat_map(names)
            .all(|name| fixed.contains(&name))
    {
        return operand.terms.values().flat_map(names).collect();
    }
    Vec::new()
}

/// What `premises` determine from `fixed`: `fixed`, and every variable
/// a premise fixes from them, again until nothing more is fixed.
fn determined(
    fixed: &BTreeSet<String>,
    premises: &[Syntax],
    functional: &dyn Fn(&str) -> bool,
) -> BTreeSet<String> {
    let mut fixed = fixed.clone();
    loop {
        let before = fixed.len();
        for premise in premises {
            for name in fixes(premise, &fixed, functional) {
                fixed.insert(name);
            }
        }
        if fixed.len() == before {
            return fixed;
        }
    }
}

/// The entry of a keyed collection or positional relation `premise`
/// reads, `(?l :list/item {?k ?t})`: the variables of what it holds, `?t`,
/// and of its key, `?k`.
fn entry(premise: &Syntax) -> Option<(Vec<String>, Vec<String>)> {
    let (_, _, mut term) = read_parts(premise)?;
    while let Some((label, held, inner)) = wrapper(term) {
        if label == "entry" {
            let key = inner.terms.get("key").map(names).unwrap_or_default();
            return Some((names(held), key));
        }
        term = held;
    }
    None
}

/// Give out `premises` among `parts`, and tell each part's rows apart and
/// order them (`design/views/differential-subscriptions.md`, §3.1).
///
/// Each variable is of one part, or of several beside each other:
///
/// - the subject's are the root's, and what a part's row shows is that
///   part's, the outermost where a row shows what a row above it shows;
/// - any other is of the part whose shown variables it is fewest premises
///   from, the outermost on a line where two are as near: an outer row
///   joins its inner rows on it, so the outer reads it once and the inner
///   rows take it fixed. It is of each of several beside each other as
///   near; one nothing reaches is the root's.
///
/// So `(?l :list/board ?b) (?l :list/name ?ln)` puts `?l` with the lists
/// that show `?ln`, and `(?b :board/owner ?o) (?o :user/name ?n)` puts
/// `?o` with the root that shows `?n`, though a repeat reads it too.
///
/// A premise is read by the innermost part of its variables, so at the
/// outermost level where all of them are there. Where those are several
/// beside each other, it is read by each, a premise of the same rows
/// shown twice, unless two of its variables are each of one of them
/// alone: that premise would join two repeats' rows, and is refused as
/// [`ShapeError::Crossed`].
///
/// A part's identity is its own variables that nothing above it and no
/// read of one value determines ([`determined`]), never a repeat's
/// inside it; the root's is its subject, and a value it shows that the
/// subject does not determine is refused ([`ShapeError::Undetermined`]).
/// Its order is the key of the entry that introduces its rows, left out
/// of its identity; two such entries are refused
/// ([`ShapeError::Ordered`]).
fn assign(
    parts: &mut [Part],
    written: &[Syntax],
    subject: &Syntax,
    premises: &[Syntax],
    functional: &dyn Fn(&str) -> bool,
) -> Result<(), ShapeError> {
    let read: Vec<Vec<String>> = premises.iter().map(names).collect();
    // The variables each part shows, outermost first.
    let mut of: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
    for name in names(subject) {
        of.insert(name, BTreeSet::from([0]));
    }
    let mut shown: Vec<BTreeSet<String>> = vec![BTreeSet::new(); parts.len()];
    for (at, part) in parts.iter().enumerate() {
        for name in &part.holes {
            // A variable a row above shows is that row's; one a row
            // beside shows is of both.
            let beside = match of.get(name) {
                None => true,
                Some(owners) => owners
                    .iter()
                    .all(|owner| !above(parts, *owner, at) && !above(parts, at, *owner)),
            };
            if beside {
                of.entry(name.clone()).or_default().insert(at);
                shown[at].insert(name.clone());
            }
        }
    }
    let fixed = of.clone();
    let near: Vec<BTreeMap<String, usize>> = shown
        .iter()
        .enumerate()
        .map(|(at, from)| reach(at, from, &read, &fixed))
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
        let Some(least) = near.iter().filter_map(|far| far.get(name)).min() else {
            of.insert(name.clone(), BTreeSet::from([0]));
            continue;
        };
        let parts_of: BTreeSet<usize> = near
            .iter()
            .enumerate()
            .filter(|(_, far)| far.get(name) == Some(least))
            .map(|(at, _)| at)
            .collect();
        of.insert(name.clone(), outermost(parts, &parts_of));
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
        if let Some(hole) = parts[at].holes.iter().find(|name| !bound.contains(*name)) {
            return Err(ShapeError::Unbound(hole.clone()));
        }
    }
    // What tells each part's rows apart, and what orders them.
    for at in 0..parts.len() {
        let mut fixed: BTreeSet<String> = subject_names.iter().cloned().collect();
        let mut line = parts[at].parent;
        while let Some(part) = line {
            fixed.extend(
                of.iter()
                    .filter(|(_, owners)| owners.contains(&part))
                    .map(|(name, _)| name.clone()),
            );
            line = parts[part].parent;
        }
        let fixed = determined(&fixed, &parts[at].premises, functional);
        let own = |name: &String| of.get(name).is_some_and(|owners| owners.contains(&at));
        let mut ranged: Vec<String> = Vec::new();
        for premise in &parts[at].premises {
            for name in names(premise) {
                if own(&name) && !ranged.contains(&name) {
                    ranged.push(name);
                }
            }
        }
        for name in &parts[at].holes {
            if own(name) && !ranged.contains(name) {
                ranged.push(name.clone());
            }
        }
        if at == 0 {
            if let Some(hole) = parts[0].holes.iter().find(|hole| !fixed.contains(*hole)) {
                return Err(ShapeError::Undetermined(hole.clone()));
            }
            parts[0].identity = subject_names.clone();
            continue;
        }
        let mut entries = parts[at].premises.iter().filter_map(entry).filter(|(held, _)| {
            held.iter()
                .any(|name| own(name) && !fixed.contains(name))
        });
        let order = match (entries.next(), entries.next()) {
            (Some(_), Some(_)) => return Err(ShapeError::Ordered(written[at].to_string())),
            (Some((_, key)), None) => key,
            (None, _) => Vec::new(),
        };
        parts[at].identity = ranged
            .into_iter()
            .filter(|name| !fixed.contains(name) && !order.contains(name))
            .collect();
        parts[at].order = order;
    }
    Ok(())
}

'''
s = s[:start] + new + s[end:]
open(p, 'w').write(s)
