//! The closure of a definition's equalities: a head parameter that a
//! chain of the body's own equalities ties to a constant is that head
//! constant, and variables of the body tied to each other are one. So
//! every spelling of a definition is one definition, of one identity
//! (the maintainer, 2026-12-02).
//!
//! Only a positive `=` among the definition's own premises ties, each
//! side a variable or a constant, a symbol `'foo/bar` among them. A formula computes and a comparison
//! compares, so neither ties; an equality under `unless` is a test of a
//! row, not a binding of it; and a variable only an optional field binds
//! is never tied, so an equality does not make it required.

use std::cell::LazyCell;
use std::collections::{BTreeMap, BTreeSet};
use std::iter;

mod made;

use crate::Error;
use crate::phase::place::Places;
use crate::primitive::{FOLDS, LIST, OPTIONAL, QUASIQUOTE, QUOTE};
use crate::syntax::{Parameters, Syntax};
use crate::view::shape::spread::{Gather, is_rows, parts};

/// The variable under `term`, when it is written under `(:optional …)`.
fn optional_variable(term: &Syntax) -> Option<&str> {
    let mut node = term;
    let mut optional = false;
    while let Syntax::Application(operator, operand) = node {
        let [inner] = operand.items.as_slice() else {
            break;
        };
        optional |= operator.as_label() == Some(OPTIONAL);
        node = inner;
    }
    match node {
        Syntax::Variable(name) if optional => Some(name),
        _ => None,
    }
}

/// Each field of a read in `tree`, wherever it stands, whose value is a
/// variable written under `(:optional …)`: its field name and the
/// variable.
pub(crate) fn optional_fields(tree: &Syntax, found: &mut Vec<(String, String)>) {
    if let Syntax::Application(operator, operand) = tree {
        optional_fields(operator, found);
        for item in &operand.items {
            optional_fields(item, found);
        }
        for (label, term) in &operand.terms {
            match optional_variable(term) {
                Some(name) => found.push((label.clone(), name.to_string())),
                None => optional_fields(term, found),
            }
        }
    }
}

/// The variables of `trees` that stand nowhere but as the value of one
/// of the optional fields `found` among them.
pub(crate) fn optional_only(trees: &[Syntax], found: &[(String, String)]) -> BTreeSet<String> {
    let mut all = Vec::new();
    for tree in trees {
        tree.variables(&mut all);
    }
    found
        .iter()
        .map(|(_, name)| name)
        .filter(|name| {
            all.iter().filter(|other| other == name).count()
                == found.iter().filter(|(_, other)| other == *name).count()
        })
        .cloned()
        .collect()
}

/// The nodes of a graph, `edges` the nodes each reads, in groups that read
/// each other, each group after the groups it reads: Tarjan's strongly
/// connected components, on a stack of its own, so a chain may be of any
/// length.
pub(crate) fn groups(edges: &[BTreeSet<usize>]) -> Vec<Vec<usize>> {
    let mut groups = Vec::new();
    let mut order: Vec<Option<usize>> = vec![None; edges.len()];
    let mut low = vec![0; edges.len()];
    let mut open = vec![false; edges.len()];
    let mut pending = Vec::new();
    let mut met = 0;
    for root in 0..edges.len() {
        if order[root].is_some() {
            continue;
        }
        let mut path = vec![(root, edges[root].iter())];
        order[root] = Some(met);
        low[root] = met;
        met += 1;
        open[root] = true;
        pending.push(root);
        while let Some((node, rest)) = path.last_mut() {
            let node = *node;
            match rest.next() {
                Some(&next) => match order[next] {
                    None => {
                        order[next] = Some(met);
                        low[next] = met;
                        met += 1;
                        open[next] = true;
                        pending.push(next);
                        path.push((next, edges[next].iter()));
                    }
                    Some(at) if open[next] => low[node] = low[node].min(at),
                    Some(_) => {}
                },
                None => {
                    path.pop();
                    if let Some((parent, _)) = path.last() {
                        low[*parent] = low[*parent].min(low[node]);
                    }
                    if order[node] == Some(low[node]) {
                        let mut group = Vec::new();
                        while let Some(member) = pending.pop() {
                            open[member] = false;
                            group.push(member);
                            if member == node {
                                break;
                            }
                        }
                        groups.push(group);
                    }
                }
            }
        }
    }
    groups
}

/// `head` and `body` closed over the body's equalities as a concept's are:
/// each class of variables tied to a constant replaced by it (but a number a
/// read reads, which keeps its tie), each other class by one
/// of its variables, and the equalities that tied them left out. A
/// class tied to constants that are no one value is refused, once every
/// equality is read, naming each. `optional` are the variables only
/// optional fields bind, which nothing ties.
#[cfg(test)]
pub(crate) fn closed(
    head: &Syntax,
    body: &[Syntax],
    optional: &BTreeSet<String>,
) -> Result<(Syntax, Vec<Syntax>), Vec<Error>> {
    let (head, body) = closed_keeping(head, body, optional, Keep::BodyNumbers)?;
    Ok((head, body.into_iter().map(|(_, premise)| premise).collect()))
}

/// A select's head and premises closed over its equalities as a deduce
/// is ([`closed_definition`]) where a read, the select's own fact among them,
/// reads a variable tied to a number: its class stays one variable and
/// keeps the `=` tying it, which compares the number by its value,
/// so `(?p :a/f ?x) (?x = 3)` answers the stored `3.0` and not `3.5`,
/// which a `3` written into the read would match through its own type's
/// lens (#1078, #1145).
///
/// Beside each premise closed, the place among `body` of the one it was
/// written as: a premise the closure leaves out is written and not read.
pub(crate) fn closed_select(
    head: &Syntax,
    body: &[Syntax],
    optional: &BTreeSet<String>,
) -> Result<Closed, Vec<Error>> {
    closed_keeping(head, body, optional, Keep::ReadNumbers)
}

/// A head and its body closed, beside each premise the place among the body
/// of the one it was written as.
pub(crate) type Closed = (Syntax, Vec<(usize, Syntax)>);

/// Which ties to a number [`closed_keeping`] keeps as an `=`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Keep {
    /// A tie to a number of a variable some read reads, as a select keeps
    /// them: a variable tied only into a comparison takes the number, so
    /// a comparison with a float read compares the float nearest it.
    ReadNumbers,
    /// The same of a concept, whose head is no read: a variable only the head
    /// names takes the number.
    BodyNumbers,
}

/// [`closed`], where `keep` says which classes tied to a number stay one
/// variable, with the equalities tying it to the number, so each read of it reads
/// the variable and the `=` compares the number by its value (#1078),
/// where a number written into a read would match through its own type's
/// lens (#1145). Whatever `keep` says, a class with a variable a type is
/// written on, `(text ?v) (?v = "t")`, is kept so too: the type chooses
/// among the candidates and the `=` compares the one elected, where a
/// constant written into the read would only be compared. A type written
/// only within `unless` says nothing of the reads outside it: they take
/// the constant, and the `unless` that types the variable keeps it, bound
/// by its `=`.
fn closed_keeping(
    head: &Syntax,
    body: &[Syntax],
    optional: &BTreeSet<String>,
    keep: Keep,
) -> Result<Closed, Vec<Error>> {
    let mut order: Vec<String> = Vec::new();
    head.variables(&mut order);
    let in_head: BTreeSet<String> = order.iter().cloned().collect();
    let layers: BTreeSet<String> = body
        .iter()
        .filter_map(|premise| match premise {
            Syntax::Application(_, operand) => match operand
                .terms
                .get("in")
                .or_else(|| crate::phase::applied_layer(premise))
            {
                Some(Syntax::Variable(name)) => Some(name.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect();
    // A select's head is its own first read.
    let mut read_by_a_read = Vec::new();
    if keep == Keep::ReadNumbers {
        read_variables(head, &mut read_by_a_read);
    }
    for premise in body {
        read_variables(premise, &mut read_by_a_read);
    }
    let (mut classes, mut consumed) = tie(body, optional)?;
    held_by_itself(body, &mut classes, &consumed)?;
    let mut types = types_asserted(body);
    types_written(head, &mut types);
    // What a rule's head folds, `(count ?v)`, is a variable its body binds,
    // so it stays one, and the `=` beside it.
    let mut folded = Vec::new();
    if keep != Keep::ReadNumbers {
        folds(head, &mut folded);
    }
    let mut rows = Vec::new();
    repeated(head, &mut rows);
    let gathers = !folded.is_empty() || !rows.is_empty();
    let mut formed = Vec::new();
    for part in iter::once(head).chain(body) {
        in_forms(part, &mut formed);
    }
    let mut fallbacks = Vec::new();
    body.iter()
        .for_each(|premise| fallback(premise, &mut fallbacks));
    // The variables each `unless` types.
    let within: Vec<Vec<String>> = body
        .iter()
        .map(|premise| {
            let mut found = Vec::new();
            if premise.applies() == Some("unless") {
                types_written(premise, &mut found);
            }
            found.into_iter().map(|(name, _)| name).collect()
        })
        .collect();
    if classes.parent.len() > 1 {
        // The body's own variables by where they stand in it, so that which
        // of those tied stands for the others does not follow the order the
        // premises are written in.
        let mut own = Vec::new();
        for premise in body {
            premise.variables(&mut own);
        }
        let places = Places::of(body);
        own.sort_by_cached_key(|name| places.of_variable(name));
        order.extend(own);
    }
    let tied = classes.members(&order);
    fits(&tied, &classes, body)?;
    // A row a head repeats is told by a variable it is of, so one whose every
    // variable is tied to a constant keeps them.
    let fixed: BTreeSet<&String> = tied
        .iter()
        .filter(|(root, _)| classes.constant(root).is_some())
        .flat_map(|(_, members)| members)
        .collect();
    let held = (rows.into_iter()).filter(|row| row.iter().all(|name| fixed.contains(name)));
    folded.extend(held.flatten());
    let fixed_to: BTreeMap<String, Syntax> = tied
        .iter()
        .filter_map(|(root, members)| Some((classes.constant(root)?, members)))
        .flat_map(|(constant, members)| members.iter().map(|name| (name.clone(), constant.clone())))
        .collect();
    // What each tied variable becomes.
    let mut becomes: BTreeMap<String, Syntax> = BTreeMap::new();
    // The variable each stands for in a premise that keeps it where the
    // reads outside `unless` take the constant.
    let mut keeps: BTreeMap<String, Syntax> = BTreeMap::new();
    // The equalities kept for a type, which are read alike whichever side
    // the constant is on. One to a number is kept as written, as before.
    let mut turned: BTreeSet<usize> = BTreeSet::new();
    for (root, members) in tied {
        let heads: Vec<&String> = members
            .iter()
            .filter(|name| in_head.contains(*name))
            .collect();
        let number = |constant: &Syntax| matches!(constant, Syntax::Constant(value) if value.data_type().is_number());
        // A number is kept only for a class some read reads: written into
        // a comparison or formula it is compared as written.
        let read = members.iter().any(|member| read_by_a_read.contains(member));
        let typed = types.iter().any(|(name, _)| members.contains(name))
            || folded.iter().any(|name| members.contains(name));
        let in_form = |constant: &Syntax| {
            named_symbol(constant).is_some() && members.iter().any(|name| formed.contains(name))
        };
        // The engine wants what a `coalesce` gives to be of its fallback's
        // very type, `0` and no `3.0`, where an `=` compares the two.
        let unlike_its_fallback = |constant: &Syntax| {
            fallbacks.iter().any(|(given, fallback)| {
                let fallback = match fallback {
                    Syntax::Variable(name) => fixed_to.get(name).unwrap_or(fallback),
                    fallback => fallback,
                };
                members.contains(given) && is_constant(fallback) && !of_one_type(fallback, constant)
            })
        };
        let constant = classes.constant(&root).filter(|constant| {
            !typed
                && !(read && number(constant))
                && !in_form(constant)
                && !unlike_its_fallback(constant)
        });
        let typed_within = within
            .iter()
            .flatten()
            .any(|variable| members.contains(variable));
        if classes.constant(&root).is_some() && (constant.is_none() || typed_within) {
            // The equalities tying the class to its constant are kept.
            for (at, premise) in body.iter().enumerate() {
                if consumed[at]
                    && equated(premise).is_some_and(|(this, is)| {
                        [this, is].iter().any(|side| is_constant(side))
                            && [this, is].iter().any(|side| {
                                matches!(side, Syntax::Variable(name) if members.contains(name))
                            })
                    })
                {
                    consumed[at] = false;
                    if !classes.constant(&root).is_some_and(number) {
                        turned.insert(at);
                    }
                }
            }
        }
        if constant.is_some() && typed_within {
            let kept = Syntax::Variable(members[0].clone());
            keeps.extend(members.iter().map(|member| (member.clone(), kept.clone())));
        }
        let into = match constant {
            Some(constant) => constant.clone(),
            // Two variables a select reports are left as written: each is
            // read as its own relation's type, `3` and `3.0`. So are two of a
            // head that gathers: which rows a value is gathered from is told
            // by the variable it is.
            None if (keep == Keep::ReadNumbers || gathers) && heads.len() > 1 => {
                for (at, premise) in body.iter().enumerate() {
                    if consumed[at]
                        && equated(premise).is_some_and(|(this, is)| {
                            [this, is].iter().any(|side| {
                                matches!(side, Syntax::Variable(name) if members.contains(name))
                            })
                        })
                    {
                        consumed[at] = false;
                    }
                }
                continue;
            }
            // A head parameter keeps its name; otherwise a variable
            // naming a read's layer does, so a refusal of that read's
            // layer names the variable its author wrote there: of several,
            // the first by name, so that no order of the premises shows.
            None => Syntax::Variable(
                heads
                    .first()
                    .map(|name| (*name).clone())
                    .or_else(|| {
                        members
                            .iter()
                            .filter(|name| layers.contains(*name))
                            .min()
                            .cloned()
                    })
                    .unwrap_or_else(|| members[0].clone()),
            ),
        };
        for member in &members {
            if Syntax::Variable(member.clone()) != into {
                becomes.insert(member.clone(), into.clone());
            }
        }
    }
    let head = put(head, &becomes, true);
    let body = body
        .iter()
        .zip(&within)
        .enumerate()
        .filter(|(at, _)| !consumed[*at])
        .map(|(at, (premise, types))| {
            // The class whose constant this `=` gives, or whose variable
            // this `unless` types, keeps its variable here.
            let kept = |name: &String| match keeps.get(name) {
                Some(kept) => {
                    equated(premise).is_some()
                        || types.iter().any(|typed| keeps.get(typed) == Some(kept))
                }
                None => false,
            };
            let becomes = becomes
                .iter()
                .map(|(name, into)| match kept(name) {
                    true => (name.clone(), keeps[name].clone()),
                    false => (name.clone(), into.clone()),
                })
                .collect();
            let premise = put(premise, &becomes, premise.applies() != Some("unless"));
            let premise = match equated(&premise) {
                Some((constant, variable)) if is_constant(constant) && turned.contains(&at) => {
                    equality(variable, constant)
                }
                _ => premise,
            };
            (at, premise)
        })
        .collect();
    Ok((head, body))
}

/// `tree` with each variable `given` names put in by what it names. What
/// stands after `'` is data and holds no variable. A value that may be
/// missing, `(option ?v)`, whose variable is a constant is there, so where
/// `there` the mark goes with the variable: `:nick (option ?n)` beside
/// `(?n = "Al")` is `:nick "Al"`. Within a backtick `(option …)` is what the
/// template or the pattern says, and stays.
fn put(tree: &Syntax, given: &BTreeMap<String, Syntax>, there: bool) -> Syntax {
    let each = |part: &Syntax| put(part, given, there);
    match tree {
        Syntax::Variable(name) => given.get(name).cloned().unwrap_or_else(|| tree.clone()),
        Syntax::Application(operator, operand) => {
            if tree.applies() == Some(QUOTE) {
                return tree.clone();
            }
            if there
                && let Some(Syntax::Variable(name)) = crate::phase::option(tree)
                && let Some(constant) = given.get(name).filter(|given| is_constant(given))
            {
                return constant.clone();
            }
            let there = there && tree.applies() != Some(QUASIQUOTE);
            let each = |part: &Syntax| put(part, given, there);
            Syntax::Application(
                Box::new(each(operator)),
                Parameters {
                    items: operand.items.iter().map(each).collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(label, term)| (label.clone(), each(term)))
                        .collect(),
                },
            )
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (each(key), each(value)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(each).collect()),
        other => other.clone(),
    }
}

/// Into `found`, the variables that patterns of syntax in `tree` bind to more
/// than one part, `... ?xs`, or after a `'`, `'?x`. An equality says something
/// else of such a variable than of one part, so it is kept, and is refused or
/// asked where the rule is read.
pub(crate) fn unlike_a_part(tree: &Syntax, syntax: bool, found: &mut BTreeSet<String>) {
    let special = tree.applies() == Some(QUOTE) || crate::pattern::rest_of(tree).is_some();
    if syntax && special {
        let mut within = Vec::new();
        tree.variables(&mut within);
        found.extend(within);
        return;
    }
    let syntax = syntax || tree.applies() == Some(QUASIQUOTE);
    match tree {
        Syntax::Application(operator, operand) => {
            unlike_a_part(operator, syntax, found);
            for part in operand.items.iter().chain(operand.terms.values()) {
                unlike_a_part(part, syntax, found);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                let taken = matches!(key, Syntax::Reference(name) if name == crate::pattern::REST);
                match (syntax && taken, value) {
                    (true, Syntax::Variable(name)) => {
                        found.insert(name.clone());
                    }
                    _ => {
                        unlike_a_part(key, syntax, found);
                        unlike_a_part(value, syntax, found);
                    }
                }
            }
        }
        Syntax::Tuple(items) => {
            for item in items {
                unlike_a_part(item, syntax, found);
            }
        }
        _ => {}
    }
}

/// The variables of `body` that no equality ties: those only an optional
/// field binds, and those that hold no one part of a form.
fn untied(body: &[Syntax]) -> BTreeSet<String> {
    let mut found = Vec::new();
    for premise in body {
        optional_fields(premise, &mut found);
    }
    let mut untied = optional_only(body, &found);
    for premise in body {
        unlike_a_part(premise, false, &mut untied);
    }
    untied
}

/// The variables the reads in `tree` read where they must hold, within
/// `or` and other nesting as well. A read under `unless` is left out: a
/// variable only it reads takes the number, as on `feat/m1.2`, which the
/// claim refuses where the read cannot hold it (#1171).
fn read_variables(tree: &Syntax, found: &mut Vec<String>) {
    if crate::phase::formula_parts(tree).is_some()
        || crate::phase::typed(tree).is_some()
        || tree.applies() == Some("unless")
    {
        return;
    }
    match tree {
        // `or` and the like: what they hold is read.
        Syntax::Application(operator, operand)
            if !tree.is_read() && matches!(&**operator, Syntax::Reference(_)) =>
        {
            for item in &operand.items {
                read_variables(item, found);
            }
            for term in operand.terms.values() {
                read_variables(term, found);
            }
        }
        // A read, of a subject or of a relation.
        Syntax::Application(..) => tree.variables(found),
        _ => {}
    }
}

/// The classes `body`'s own equalities tie its variables into, each
/// with the constant it is tied to, and which premises tied them. A
/// class tied to constants that are no one value is refused, once every
/// equality is read, naming each. `optional` are the variables only
/// optional fields bind, which nothing ties.
fn tie(body: &[Syntax], optional: &BTreeSet<String>) -> Result<(Classes, Vec<bool>), Vec<Error>> {
    let mut classes = Classes::default();
    let mut consumed = vec![false; body.len()];
    for (at, premise) in body.iter().enumerate() {
        let Some((this, is)) = equated(premise) else {
            continue;
        };
        let touches_optional = [this, is]
            .iter()
            .any(|side| matches!(side, Syntax::Variable(name) if optional.contains(name)));
        if touches_optional {
            continue;
        }
        match (this, is) {
            (Syntax::Variable(a), Syntax::Variable(b)) => classes.join(a, b),
            (Syntax::Variable(a), constant) if is_constant(constant) => classes.fix(a, constant),
            (constant, Syntax::Variable(b)) if is_constant(constant) => classes.fix(b, constant),
            _ => continue,
        }
        consumed[at] = true;
    }
    classes.settle(body)?;
    Ok((classes, consumed))
}

/// The variable `premise` binds to a list or a record written out, and
/// the list or record: an `=` with it on either side, `(?h = [:h1 ?t])`,
/// `([:h1 ?t] = ?h)` or `(?h = {:a ?t})`.
fn list_bound(premise: &Syntax) -> Option<(&str, &Syntax)> {
    let composite = |tree| crate::phase::is_composite(tree) && !is_constant(tree);
    if let Some((Syntax::Variable(bound), "=", list)) = crate::phase::formula_parts(premise)
        && composite(list)
    {
        return Some((bound, list));
    }
    let Syntax::Application(list, operand) = premise else {
        return None;
    };
    match (&**list, operand.items.as_slice()) {
        (list, [Syntax::Reference(equal), Syntax::Variable(bound)])
            if composite(list) && equal == "=" && operand.terms.is_empty() =>
        {
            Some((bound, list))
        }
        _ => None,
    }
}

/// Whether `a` and `b`, two values written out, are no one value
/// whatever their variables are: lists of other lengths, records of other
/// members, a list and a record, or two other constants where they
/// stand. Two numbers are one where they are one number, however each
/// is written: `1`, `1.0` and `+1` are one in the band (the maintainer,
/// 2026-12-14: "We share one number band"). A variable, a hole or a form
/// stands for what it may be, and clashes with nothing.
fn clash(a: &Syntax, b: &Syntax) -> bool {
    if let (Syntax::Constant(x), Syntax::Constant(y)) = (a, b)
        && let Some(same) = one_number(x, y)
    {
        return !same;
    }
    match (a, b) {
        (Syntax::Tuple(x), Syntax::Tuple(y)) => {
            x.len() != y.len() || x.iter().zip(y).any(|(x, y)| clash(x, y))
        }
        (Syntax::Map(x), Syntax::Map(y)) => {
            x.len() != y.len()
                || x.iter().any(|(key, value)| {
                    y.iter()
                        .find(|(other, _)| other == key)
                        .is_none_or(|(_, other)| clash(value, other))
                })
        }
        (
            Syntax::Tuple(_) | Syntax::Map(_) | Syntax::Constant(_) | Syntax::Reference(_),
            Syntax::Tuple(_) | Syntax::Map(_) | Syntax::Constant(_) | Syntax::Reference(_),
        ) => a != b,
        _ => false,
    }
}

/// Whether `a` and `b`, two numbers, are one number, whichever of
/// natural, integer, float or decimal each was written as; `None` where
/// either is no number.
pub(crate) fn one_number(a: &dialog_corpus::Value, b: &dialog_corpus::Value) -> Option<bool> {
    (a.data_type().is_number() && b.data_type().is_number()).then(|| a.same_number(b))
}

/// Refuses a list or a record among `body`'s bindings that would hold
/// itself, or a variable bound to two values, which no value is. A
/// variable bound to two values written out that are no one value,
/// `(?h = [:h1 ?t]) (?h = [:h2 ?t])`, or to one and tied to a constant,
/// `([:h1 ?t] = ?h) (?h = 5)`, is bound twice, [`Error::BoundTwice`],
/// naming both. A variable bound to a list or a record written out that
/// holds a variable `classes` tie to it, `(?h = [:h1 ?t])` or `(?h =
/// {:a ?t})` beside `(?h = ?t)` or beside `(?t = ?u) (?u = ?h)`, is bound
/// twice, naming the first equality that tied them; one whose list holds
/// the variable itself, `(?h = [:a ?h])`, or a variable bound to a list
/// that holds it again, `(?h = [:h1 ?x]) (?x = [:b ?h])`, through as
/// many lists as it may, [`Error::Circular`].
///
/// The premises are asked by their words, so that a refusal quotes the same
/// ones in the same order however they are written. Each value bound twice
/// is refused once; of the lists that hold themselves, the first is.
fn held_by_itself(
    body: &[Syntax],
    classes: &mut Classes,
    consumed: &[bool],
) -> Result<(), Vec<Error>> {
    let mut asked: Vec<(&Syntax, bool)> = body.iter().zip(consumed.iter().copied()).collect();
    asked.sort_by_cached_key(|(premise, _)| premise.to_string());
    let bindings: Vec<(&Syntax, &str, &Syntax)> = asked
        .iter()
        .filter_map(|(premise, _)| list_bound(premise).map(|(bound, list)| (*premise, bound, list)))
        .collect();
    let mut twice: Vec<(&str, Error)> = Vec::new();
    let mut same = |a: &str, b: &str| a == b || classes.tied(a, b);
    // Two values written out bound to one variable that are no one value,
    // `(?h = [:h1 ?t]) (?h = [:h2 ?t])`, or one bound to a value written
    // out and tied to a constant, `([:h1 ?t] = ?h) (?h = 5)`: the
    // variable is bound twice.
    for (at, &(premise, bound, list)) in bindings.iter().enumerate() {
        if twice.iter().any(|(other, _)| same(other, bound)) {
            continue;
        }
        let clashes = bindings[at + 1..]
            .iter()
            .find(|(_, other, held)| same(bound, other) && clash(list, held))
            .map(|(other, _, _)| *other);
        let fixing = asked.iter().map(|(other, _)| *other).find(|other| {
            matches!(equated(other), Some((this, is))
                if matches!((this, is),
                    (Syntax::Variable(name), constant)
                    | (constant, Syntax::Variable(name))
                        if is_constant(constant) && same(name.as_str(), bound)))
        });
        if let Some(other) = clashes.or(fixing) {
            let error =
                Error::BoundTwice(bound.to_string(), premise.to_string(), other.to_string());
            twice.push((bound, error));
        }
    }
    if !twice.is_empty() {
        return Err(twice.into_iter().map(|(_, error)| error).collect());
    }
    for (premise, bound, list) in &bindings {
        let mut held = Vec::new();
        list.variables(&mut held);
        // A list holding the variable it is bound to, `(?h = [:a ?h])`.
        if held.iter().any(|name| name == bound) {
            return Err(vec![Error::Circular(
                bound.to_string(),
                vec![premise.to_string()],
            )]);
        }
        if !held
            .iter()
            .any(|name| name != bound && classes.tied(name, bound))
        {
            continue;
        }
        let tying = asked.iter().find_map(|(other, consumed)| {
            let (Syntax::Variable(a), Syntax::Variable(b)) = equated(other)? else {
                return None;
            };
            (*consumed && classes.tied(a, bound) && classes.tied(b, bound)).then_some(*other)
        });
        if let Some(tying) = tying {
            return Err(vec![Error::BoundTwice(
                bound.to_string(),
                premise.to_string(),
                tying.to_string(),
            )]);
        }
    }
    // Through other lists: from each binding, the bindings of the
    // variables its list holds, until one holds the first again.
    let mut class = |name: &str| match classes.parent.contains_key(name) {
        true => classes.root(name),
        false => name.to_string(),
    };
    let edges: Vec<(String, Vec<String>)> = bindings
        .iter()
        .map(|(_, bound, list)| {
            let mut held = Vec::new();
            list.variables(&mut held);
            (class(bound), held.iter().map(|name| class(name)).collect())
        })
        .collect();
    for (start, (_, bound, _)) in bindings.iter().enumerate() {
        let mut path = vec![start];
        let mut seen = BTreeSet::from([start]);
        if let Some(path) = around(&edges, &edges[start].0, &mut path, &mut seen) {
            return Err(vec![Error::Circular(
                bound.to_string(),
                path.iter().map(|at| bindings[*at].0.to_string()).collect(),
            )]);
        }
    }
    Ok(())
}

/// The bindings from the last of `path` on, among `edges`, each a
/// class bound to a list and the classes its list holds, that lead back
/// to `start`: `path` led round, or `None`.
fn around(
    edges: &[(String, Vec<String>)],
    start: &str,
    path: &mut Vec<usize>,
    seen: &mut BTreeSet<usize>,
) -> Option<Vec<usize>> {
    let last = *path.last()?;
    for held in &edges[last].1 {
        if held == start && path.len() > 1 {
            return Some(path.clone());
        }
        for (next, (bound, _)) in edges.iter().enumerate() {
            if bound != held || !seen.insert(next) {
                continue;
            }
            path.push(next);
            if let Some(found) = around(edges, start, path, seen) {
                return Some(found);
            }
            path.pop();
        }
    }
    None
}

/// Refuses premises, `body`, among which a list would hold itself
/// ([`held_by_itself`]): the refusal a concept's closure makes
/// ([`closed`]), made of a select's, a `deduce`'s and a display macro's
/// view's premises, which are not closed. Premises whose equalities tie
/// a variable to two constants are left to what refuses them.
pub(crate) fn self_held(body: &[Syntax]) -> Result<(), Vec<Error>> {
    // Premises that bind no list, nearly all, hold none.
    if !body.iter().any(|premise| list_bound(premise).is_some()) {
        return Ok(());
    }
    let mut found = Vec::new();
    for premise in body {
        optional_fields(premise, &mut found);
    }
    let optional = optional_only(body, &found);
    let Ok((mut classes, consumed)) = tie(body, &optional) else {
        return Ok(());
    };
    held_by_itself(body, &mut classes, &consumed)
}

/// Refuses premises, `body`, that tie a variable to two constants, or to one
/// the type written on it does not hold ([`fits`]): the refusals a
/// definition's closure makes ([`closed`]), made of a form that is not
/// closed, a view's, which would be kept and never hold (#1849).
pub(crate) fn contradicted(body: &[Syntax]) -> Result<(), Vec<Error>> {
    let (mut classes, _) = tie(body, &untied(body))?;
    if types_asserted(body).is_empty() {
        return Ok(());
    }
    let tied = classes.members(&[]);
    fits(&tied, &classes, body)
}

/// What a value is, as far as a constant tied to a typed variable can
/// be told apart from it: numbers are one kind, as the engine compares
/// them by their value.
fn kind_of_type(word: &str) -> Option<&'static str> {
    let word = word.trim_start_matches(':').trim_end_matches(':');
    let base = word.trim_end_matches(|c: char| c.is_ascii_digit());
    match base {
        "text" => Some("text"),
        "natural" | "integer" | "float" => Some("a number"),
        "boolean" => Some("a boolean"),
        "entity" => Some("an entity"),
        "keyword" => Some("a keyword"),
        "symbol" => Some("a symbol"),
        _ => None,
    }
}

fn kind_of_value(constant: &Syntax) -> Option<&'static str> {
    match constant {
        Syntax::Constant(value) => match value {
            dialog_corpus::Value::String(_) => Some("text"),
            dialog_corpus::Value::UnsignedInt(_)
            | dialog_corpus::Value::SignedInt(_)
            | dialog_corpus::Value::Float(_)
            | dialog_corpus::Value::Decimal(_) => Some("a number"),
            dialog_corpus::Value::Boolean(_) => Some("a boolean"),
            dialog_corpus::Value::Entity(_) => Some("an entity"),
            _ => None,
        },
        symbol => named_symbol(symbol).map(|_| "a symbol"),
    }
}

/// Refuses a constant a class of `tied` is tied to where a type `body`
/// writes on a variable of the class, `(text ?v)` or `([:done :todo] ?v)`,
/// does not hold it. One written within `unless` is not asked here: the
/// premise finds nothing there, and it is refused as an `unless` that leaves
/// nothing out (`super::resolve::tied_to_what_no_unless_holds`). Each is
/// refused, by the words of its refusal.
fn fits(
    tied: &[(String, Vec<String>)],
    classes: &Classes,
    body: &[Syntax],
) -> Result<(), Vec<Error>> {
    let types = types_asserted(body);
    let mut refused = Vec::new();
    for (root, members) in tied {
        let Some(constant) = classes.constant(root) else {
            continue;
        };
        for (variable, written) in &types {
            if members.contains(variable)
                && let Some(why) = misfit(variable, written, constant)
            {
                refused.push(why);
            }
        }
    }
    in_words(refused)
}

/// Refuses for each of `why`, in the order of their words, which does not
/// follow that of the premises.
fn in_words(mut why: Vec<String>) -> Result<(), Vec<Error>> {
    why.sort();
    why.dedup();
    match why.is_empty() {
        true => Ok(()),
        false => Err(why.into_iter().map(Error::Refused).collect()),
    }
}

/// Why `constant` is no value of `variable` as `written` types it.
fn misfit(variable: &str, written: &Syntax, constant: &Syntax) -> Option<String> {
    let given = kind_of_value(constant)?;
    if let Some((cases, _)) = crate::phase::listing(written) {
        let listed = cases
            .iter()
            .any(|case| crate::phase::keyword(case) == *constant);
        return (!listed).then(|| {
            format!(
                "?{variable} is one of the cases {written} lists, and is tied to {constant}, \
                 which it does not list: the definition would hold of nothing"
            )
        });
    }
    if crate::phase::recorded(written).is_some() {
        return Some(format!(
            "?{variable} is a record, as {written} says, and is tied to {constant}, which is \
             {given}: the definition would hold of nothing"
        ));
    }
    let word = type_word(written)?;
    let kind = kind_of_type(&word)?;
    let held = match kind {
        "a keyword" => given == "an entity",
        kind => kind == given,
    };
    (!held).then(|| {
        format!(
            "?{variable} is {kind}, as {word} says, and is tied to {constant}, which is \
             {given}: the definition would hold of nothing"
        )
    })
}

/// The word of the type `tree` writes on a term, `(:type ?v)` or
/// `(type ?v)`.
fn type_word(tree: &Syntax) -> Option<String> {
    let Syntax::Application(operator, _) = tree else {
        return None;
    };
    match &**operator {
        Syntax::Reference(word) => Some(word.clone()),
        word @ Syntax::Constant(_) => Some(word.to_string()),
        _ => None,
    }
}

/// Each variable a premise of `body` outside `unless` types, with the type.
fn types_asserted(body: &[Syntax]) -> Vec<(String, &Syntax)> {
    let mut found = Vec::new();
    for premise in body {
        if premise.applies() != Some("unless") {
            types_written(premise, &mut found);
        }
    }
    found
}

/// Into `found`, each variable `tree` types, `(text ?v)`, `(any ?v)` or
/// `([:done :todo] ?v)`, with the type as it is written. After a backtick or
/// a `'` such a form is syntax, and types nothing.
fn types_written<'a>(tree: &'a Syntax, found: &mut Vec<(String, &'a Syntax)>) {
    match tree {
        Syntax::Application(..) if matches!(tree.applies(), Some(QUASIQUOTE | QUOTE)) => {}
        Syntax::Application(operator, operand) => {
            if let [Syntax::Variable(name)] = operand.items.as_slice()
                && operand.terms.is_empty()
                && (crate::phase::written_type(tree).is_some()
                    || matches!(&**operator, Syntax::Constant(_))
                        && type_word(tree).is_some_and(|word| kind_of_type(&word).is_some()))
            {
                found.push((name.clone(), tree));
            }
            for part in operand.items.iter().chain(operand.terms.values()) {
                types_written(part, found);
            }
        }
        Syntax::Map(entries) => entries
            .iter()
            .for_each(|(_, value)| types_written(value, found)),
        Syntax::Tuple(items) => items.iter().for_each(|item| types_written(item, found)),
        _ => {}
    }
}

/// Whether `word` is one a head folds by.
fn is_fold(word: &str) -> bool {
    FOLDS.contains(&word) || word == LIST || word == "distinct"
}

/// Into `found`, the variables `row` shows itself, and not those of a row it
/// repeats.
fn of_a_row(row: &Syntax, found: &mut Vec<String>) {
    match row {
        _ if is_rows(row) => {}
        Syntax::Application(operator, operand) => {
            of_a_row(operator, found);
            for part in operand.items.iter().chain(operand.terms.values()) {
                of_a_row(part, found);
            }
        }
        Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
            of_a_row(key, found);
            of_a_row(value, found);
        }),
        Syntax::Tuple(items) => items.iter().for_each(|item| of_a_row(item, found)),
        _ => row.variables(found),
    }
}

/// Into `found`, the variables of each row `head` repeats, `... (distinct [:li ?v])`,
/// and the key of each it repeats in the order of one.
fn repeated(head: &Syntax, found: &mut Vec<Vec<String>>) {
    match head {
        Syntax::Application(_, operand) => {
            if let Some((row, key)) = parts(head) {
                let mut own = Vec::new();
                of_a_row(row, &mut own);
                found.push(own);
                // What the rows are in the order of is a variable too.
                found.extend(key.map(|key| vec![key.to_string()]));
            }
            for part in operand.items.iter().chain(operand.terms.values()) {
                repeated(part, found);
            }
        }
        Syntax::Map(entries) => entries.iter().for_each(|(_, value)| repeated(value, found)),
        Syntax::Tuple(items) => items.iter().for_each(|item| repeated(item, found)),
        _ => {}
    }
}

/// Into `found`, each variable `head` folds, `(count ?v)`, or folds by,
/// `(list ?v :by ?at)`: of a record it picks, what it is picked by.
fn folds(head: &Syntax, found: &mut Vec<String>) {
    match head {
        Syntax::Application(_, operand) => {
            match (head.applies(), operand.items.as_slice()) {
                // A record is picked by one of its variables. A constant tied
                // to any other is lifted into it, as into a record written
                // with no pick.
                (Some("max" | "min"), [Syntax::Map(_), by @ ..]) => {
                    by.iter()
                        .chain(operand.terms.values())
                        .for_each(|by| by.variables(found));
                }
                (Some(word), _) if is_fold(word) => head.variables(found),
                _ if Gather::of(head).is_some() => head.variables(found),
                _ => {}
            }
            if !matches!(head.applies(), Some(QUASIQUOTE | QUOTE)) {
                for part in operand.items.iter().chain(operand.terms.values()) {
                    folds(part, found);
                }
            }
        }
        Syntax::Map(entries) => entries.iter().for_each(|(_, value)| folds(value, found)),
        Syntax::Tuple(items) => items.iter().for_each(|item| folds(item, found)),
        _ => {}
    }
}

/// The two sides of `premise` where it is an equality of the body's own,
/// `(?a = b)`, each a variable or a constant.
pub(crate) fn equated(premise: &Syntax) -> Option<(&Syntax, &Syntax)> {
    let Some((this, "=", is)) = crate::phase::formula_parts(premise) else {
        return None;
    };
    let simple = |side: &Syntax| matches!(side, Syntax::Variable(_)) || is_constant(side);
    (simple(this) && simple(is)).then_some((this, is))
}

/// Whether `side` of an equality is one value, whatever else holds: a constant
/// or a symbol, `'foo/bar`.
fn is_constant(side: &Syntax) -> bool {
    matches!(side, Syntax::Constant(_)) || named_symbol(side).is_some()
}

/// The name of the symbol `tree` is, `'foo/bar` or `` `foo/bar ``. One that
/// spells a variable, `'?x`, or a blank has none.
fn named_symbol(tree: &Syntax) -> Option<&Syntax> {
    [QUOTE, QUASIQUOTE]
        .into_iter()
        .find_map(|quote| crate::phase::wrapped(tree, quote))
        .filter(|held| matches!(held, Syntax::Reference(_)))
}

/// Into `found`, the variable each `coalesce` in `premise` gives, with its
/// fallback.
fn fallback(premise: &Syntax, found: &mut Vec<(String, Syntax)>) {
    if let Some((Syntax::Map(given), "coalesce", Syntax::Variable(name))) =
        crate::phase::formula_parts(premise)
    {
        let fallback = given
            .iter()
            .find(|(key, _)| crate::phase::member(key) == Some("fallback"));
        found.extend(fallback.map(|(_, fallback)| (name.clone(), fallback.clone())));
    } else if premise.applies() == Some("unless")
        && let Some(operand) = premise.operand()
    {
        operand.items.iter().for_each(|part| fallback(part, found));
    }
}

/// Whether two constants are of one type, of which `0` and `3.0` are two.
fn of_one_type(one: &Syntax, other: &Syntax) -> bool {
    match (one, other) {
        (Syntax::Constant(one), Syntax::Constant(other)) => one.data_type() == other.data_type(),
        (one, other) => named_symbol(one).is_some() && named_symbol(other).is_some(),
    }
}

/// Into `found`, the variables `tree` names after a backtick. A symbol there
/// is written with no quote, and one such as `option` says something else
/// there.
fn in_forms(tree: &Syntax, found: &mut Vec<String>) {
    match tree {
        Syntax::Application(..) if tree.applies() == Some(QUASIQUOTE) => tree.variables(found),
        Syntax::Application(operator, operand) => {
            in_forms(operator, found);
            operand.items.iter().for_each(|part| in_forms(part, found));
            (operand.terms.values()).for_each(|part| in_forms(part, found));
        }
        Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
            in_forms(key, found);
            in_forms(value, found);
        }),
        Syntax::Tuple(items) => items.iter().for_each(|item| in_forms(item, found)),
        _ => {}
    }
}

/// `(this = is)`, as [`equated`] reads it.
fn equality(this: &Syntax, is: &Syntax) -> Syntax {
    let items = vec![Syntax::Reference("=".into()), is.clone()];
    let terms = Default::default();
    Syntax::Application(Box::new(this.clone()), Parameters { items, terms })
}

/// Variables tied into classes, each class with at most one constant once
/// it is settled ([`Classes::settle`]).
#[derive(Default)]
struct Classes {
    parent: BTreeMap<String, String>,
    /// Each constant a class is tied to, by its root.
    constants: BTreeMap<String, Vec<Syntax>>,
    /// The one constant a class is tied to, by its root.
    constant: BTreeMap<String, Syntax>,
}

impl Classes {
    fn root(&mut self, name: &str) -> String {
        let parent = self
            .parent
            .entry(name.to_string())
            .or_insert_with(|| name.to_string())
            .clone();
        if parent == name {
            return parent;
        }
        let root = self.root(&parent);
        self.parent.insert(name.to_string(), root.clone());
        root
    }

    fn join(&mut self, a: &str, b: &str) {
        let (ra, rb) = (self.root(a), self.root(b));
        if ra == rb {
            return;
        }
        if let Some(constants) = self.constants.remove(&rb) {
            self.constants
                .entry(ra.clone())
                .or_default()
                .extend(constants);
        }
        self.parent.insert(rb, ra);
    }

    fn fix(&mut self, name: &str, constant: &Syntax) {
        let root = self.root(name);
        self.constants
            .entry(root)
            .or_default()
            .push(constant.clone());
    }

    /// Give each class the one constant its ties in `body` make it, every tie
    /// being read. A class tied to constants that are no one value is refused,
    /// naming all its variables and all its constants, so the refusal is
    /// the same in whatever order the ties are written. Each such class is
    /// refused, by the words of its refusal, which name its variables by
    /// where they stand in `body`.
    fn settle(&mut self, body: &[Syntax]) -> Result<(), Vec<Error>> {
        let places = LazyCell::new(|| Places::of(body));
        let mut refused = Vec::new();
        for (root, mut members) in self.members(&[]) {
            let Some(constants) = self.constants.get(&root) else {
                continue;
            };
            let mut values: Vec<Syntax> = Vec::new();
            for constant in constants {
                let same = values
                    .iter_mut()
                    .find_map(|held| Some((one_constant(held, constant)?, held)));
                match same {
                    Some((kept, held)) => *held = kept,
                    None => values.push(constant.clone()),
                }
            }
            match values.as_slice() {
                [one] => {
                    self.constant.insert(root, one.clone());
                }
                several => {
                    members.sort_by_cached_key(|name| places.of_variable(name));
                    refused.push(apart(&members, several));
                }
            }
        }
        in_words(refused)
    }

    /// Whether `a` and `b` are tied, one class: a variable no equality
    /// names is in none.
    fn tied(&mut self, a: &str, b: &str) -> bool {
        self.parent.contains_key(a) && self.parent.contains_key(b) && self.root(a) == self.root(b)
    }

    fn constant(&self, root: &str) -> Option<&Syntax> {
        self.constant.get(root)
    }

    /// Each class of more than one variable, or of one tied to a
    /// constant, by its root, its variables in the order `order` first
    /// writes them.
    fn members(&mut self, order: &[String]) -> Vec<(String, Vec<String>)> {
        let names: Vec<String> = self.parent.keys().cloned().collect();
        let mut classes: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for name in names {
            let root = self.root(&name);
            classes.entry(root).or_default().push(name);
        }
        let place = |name: &String| {
            order
                .iter()
                .position(|seen| seen == name)
                .unwrap_or(usize::MAX)
        };
        classes
            .into_iter()
            .map(|(root, mut members)| {
                members.sort_by_key(place);
                (root, members)
            })
            .collect()
    }
}

/// The one constant `held` and `other`, two a class is tied to, are,
/// or `None` where they are two values. Two numbers are one where they
/// are one number however each is written, as [`clash`] compares them
/// (the maintainer, 2026-12-14: "We share one number band"): `(?h = 1)
/// (?h = 1.0)` ties `?h` to the one number. The spelling kept is the one
/// without a point where there is one, so the closed definition is one
/// whichever order the two are written in.
fn one_constant(held: &Syntax, other: &Syntax) -> Option<Syntax> {
    // A symbol is one whichever mark is before its name.
    let one_symbol = || named_symbol(held).is_some() && named_symbol(held) == named_symbol(other);
    if held == other || one_symbol() {
        return Some(held.clone());
    }
    let (Syntax::Constant(x), Syntax::Constant(y)) = (held, other) else {
        return None;
    };
    if one_number(x, y) != Some(true) {
        return None;
    }
    let pointed = |value: &dialog_corpus::Value| matches!(value, dialog_corpus::Value::Float(_));
    Some(
        if pointed(x) && !pointed(y) {
            other
        } else {
            held
        }
        .clone(),
    )
}

/// Why a class of the variables `members`, in this order, is refused, tied to `values`,
/// constants of which no two are one value: in words that do not follow
/// the order its ties are written in.
fn apart(members: &[String], values: &[Syntax]) -> String {
    let named: Vec<String> = members.iter().map(|name| format!("?{name}")).collect();
    let mut said: Vec<String> = values.iter().map(ToString::to_string).collect();
    said.sort();
    let said = match said.as_slice() {
        [first, second] => format!("both {first} and {second}"),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
        [] => String::new(),
    };
    format!(
        "{} {} tied to {said}, which no value is: a definition that holds of nothing",
        named.join(", "),
        if named.len() == 1 { "is" } else { "are" },
    )
}

/// `definition`, a `(rule (deduce head) …)`, closed over its body's equalities as
/// a select is ([`closed_select`]): a variable a read reads keeps its tie to
/// a number, so a read of it under `unless` compares the number and is not
/// refused for a type that holds no such number (#1592). A variable only an
/// optional field binds is never tied.
pub(crate) fn closed_definition(definition: &Syntax) -> Result<Syntax, Vec<Error>> {
    let Syntax::Application(operator, operand) = definition else {
        return Ok(definition.clone());
    };
    let Some((head, body)) = operand.items.split_first() else {
        return Ok(definition.clone());
    };
    let (head, body) = made::placed(closed_keeping(
        head,
        body,
        &untied(body),
        Keep::BodyNumbers,
    )?);
    let mut items = vec![head];
    items.extend(body.into_iter().map(|(_, premise)| premise));
    Ok(Syntax::Application(
        operator.clone(),
        Parameters {
            items,
            terms: operand.terms.clone(),
        },
    ))
}

/// `(deduce {:when #{…} :assert #{…}})` or an `induce` of that shape,
/// closed over the equalities among the members of its `:when` as
/// [`closed_definition`] closes one with its premises in a row: a rule is
/// one rule in either shape (#1541). What is not its `:when`, what it
/// writes and its attributes, is its head. The map is its first part, or,
/// as the reader gives it, its named parts. A form with no such map, or
/// with a `:when` that is no set, is given back as it is, and so is one
/// whose equalities are all it holds: they are what must hold.
pub(crate) fn closed_core(definition: &Syntax) -> Result<Syntax, Vec<Error>> {
    let Syntax::Application(operator, operand) = definition else {
        return Ok(definition.clone());
    };
    let (when, head) = match (operand.items.as_slice(), operand.terms.get("when")) {
        ([], Some(when)) => {
            let mut terms = operand.terms.clone();
            terms.remove("when");
            // The named parts as one tree, to be rewritten together.
            let parts = Parameters {
                items: Vec::new(),
                terms,
            };
            (when, Syntax::Application(operator.clone(), parts))
        }
        ([Syntax::Map(entries)], None) => {
            let is_when = |key: &Syntax| key.as_label() == Some("when");
            let Some((_, when)) = entries.iter().find(|(key, _)| is_when(key)) else {
                return Ok(definition.clone());
            };
            let rest = entries.iter().filter(|(key, _)| !is_when(key)).cloned();
            (when, Syntax::Map(rest.collect()))
        }
        _ => return Ok(definition.clone()),
    };
    let Syntax::Map(members) = when else {
        return Ok(definition.clone());
    };
    if !crate::select::is_set(when) {
        return Ok(definition.clone());
    }
    let premises: Vec<Syntax> = members.iter().map(|(_, member)| member.clone()).collect();
    let (head, closed) = closed_deduction(&head, &premises)?;
    if premises.iter().any(must_hold) && !closed.iter().any(must_hold) {
        return Ok(definition.clone());
    }
    // A set holds a member once: two reads the closure makes one are one.
    let mut members: Vec<Syntax> = Vec::with_capacity(closed.len());
    for premise in closed {
        if !members.contains(&premise) {
            members.push(premise);
        }
    }
    let when = crate::view::shape::set_of(members.into_iter());
    Ok(match head {
        Syntax::Application(operator, mut parts) => {
            parts.terms.insert("when".to_string(), when);
            Syntax::Application(operator, parts)
        }
        Syntax::Map(mut entries) => {
            entries.push((super::keyword("when"), when));
            Syntax::Application(
                operator.clone(),
                Parameters {
                    items: vec![Syntax::Map(entries)],
                    terms: operand.terms.clone(),
                },
            )
        }
        _ => definition.clone(),
    })
}

/// `(rule part :key value… part…)`, its premises and what it writes in
/// whatever order, closed over the equalities among its premises, as
/// [`closed_core`] closes the `induce` it stands for.
pub(crate) fn closed_effect(effect: &Syntax) -> Result<Syntax, Vec<Error>> {
    let Syntax::Application(operator, operand) = effect else {
        return Ok(effect.clone());
    };
    let Some((first, mut rest)) = operand.items.split_first() else {
        return Ok(effect.clone());
    };
    let mut attributes = Vec::new();
    while let [key, value, after @ ..] = rest
        && key.as_label().is_some()
    {
        attributes.extend([key.clone(), value.clone()]);
        rest = after;
    }
    let (writes, premises): (Vec<Syntax>, Vec<Syntax>) = std::iter::once(first)
        .chain(rest)
        .cloned()
        .partition(|part| matches!(part.applies(), Some("assert" | "retract")));
    let named = attributes.len();
    let head = Syntax::Tuple(attributes.into_iter().chain(writes).collect());
    let (head, premises) = closed_deduction(&head, &premises)?;
    let Syntax::Tuple(mut attributes) = head else {
        return Ok(effect.clone());
    };
    let writes = attributes.split_off(named);
    // The attributes stand after the first part, whichever is left first.
    let mut parts = premises.into_iter().chain(writes);
    let mut items: Vec<Syntax> = parts.next().into_iter().collect();
    items.extend(attributes);
    items.extend(parts);
    Ok(Syntax::Application(
        operator.clone(),
        Parameters {
            items,
            terms: operand.terms.clone(),
        },
    ))
}

/// `head` and `body` closed as those of a [`closed_definition`] are.
fn closed_deduction(head: &Syntax, body: &[Syntax]) -> Result<(Syntax, Vec<Syntax>), Vec<Error>> {
    let (head, body) = made::placed(closed_keeping(
        head,
        body,
        &untied(body),
        Keep::BodyNumbers,
    )?);
    Ok((head, body.into_iter().map(|(_, premise)| premise).collect()))
}

/// Whether `premise` is one that must hold, and no `unless`.
fn must_hold(premise: &Syntax) -> bool {
    premise.applies() != Some("unless")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::closed;
    use crate::parse;

    fn tree(text: &str) -> crate::syntax::Syntax {
        parse(text).unwrap().remove(0)
    }

    /// Closing a closed definition changes nothing.
    #[test]
    fn it_closes_a_closed_definition_to_itself() {
        let head = tree("(?x :thing/label {:is ?n :display ?d})");
        let body = [
            tree("(?x :thing/size ?n)"),
            tree("(?d = ?e)"),
            tree("(?e = :tui)"),
            tree("(?m = ?n)"),
            tree("(?m < 10)"),
            tree("(unless (?n = 4))"),
        ];
        let none = BTreeSet::new();
        let (once_head, once_body) = closed(&head, &body, &none).unwrap();
        assert_eq!(
            once_head.to_string(),
            "(?x :thing/label {:is ?n :display :tui})"
        );
        let (twice_head, twice_body) = closed(&once_head, &once_body, &none).unwrap();
        assert_eq!(twice_head, once_head);
        assert_eq!(twice_body, once_body);
    }
}
