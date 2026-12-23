//! Every way a pattern matches a tree.
//!
//! [`matches_in`] gives the first way: a set's members are tried in
//! their order and the first assignment that fits is taken. A rule the
//! engine evaluates wants a row for each way, one fact for each
//! `(assert …)` of an effect set, so [`every`] gives them all. Nothing
//! here is reached by the expander, which keeps asking [`matches_in`].
//!
//! What "every way" is, construct by construct:
//!
//! - A variable, `_`, a literal, a list with or without `... rest`, the
//!   named parts of a call, a map's keys, a key left out, and a run of
//!   entries (`... {?key ?value}`, which takes as many keyword pairs as
//!   there are): one way or none, as [`matches_in`] says. `...` in a
//!   list has one way because the parts before and after it are counted.
//! - A set, `#{p q ... r}`: one way for each assignment of the patterns
//!   written beside `...` to members of their own, in every order, the
//!   members left going to the rest. `#{(assert ?fact) ... ?others}`
//!   against a set of three asserts and a retract has three ways.
//!   `k` patterns over `n` members are up to `n!/(n-k)!` ways.
//! - `... p` where `p` itself has several ways for a member: every
//!   choice of a way for each member, the product of their counts.
//! - A pattern with several such parts: the product of their ways.
//!
//! Two ways that bind every variable alike are one way. No more than
//! [`MOST`] ways are kept: a pattern with more ways of one tree gives
//! up, as it does where the budget runs out ([`burn`]), and its caller
//! says so.

use std::borrow::Cow;
use std::collections::BTreeMap;

use super::{
    Binding, Bindings, COPY, Order, PairOf, Repeated, Run, absent, bind, burn, burn_bindings,
    burn_bulk, burn_copy, burn_held, dots, entry, exhausted, gather, is_set, key_label, leaf,
    matches_in, members_of, rank, repeat, row_key, same, split, struct_call,
};
use crate::syntax::Syntax;

/// The most ways one pattern may match one tree.
pub const MOST: usize = 1024;

thread_local! {
    /// Whether the search under way gave up for finding more than
    /// [`MOST`] ways.
    static OVER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The ways found so far: `None` where the search gave up, out of
/// budget or past [`MOST`]; no way is `Some` of none.
type Ways<'t> = Option<Vec<Bindings<'t>>>;

/// Why a search gave up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GaveUp {
    /// The budget of the bounded run it was in ran out.
    Budget,
    /// The pattern matches the tree in more than [`MOST`] ways.
    Ways,
}

/// No way, or giving up where a helper returned nothing because the
/// budget ran out.
fn none<'t>() -> Ways<'t> {
    match exhausted() {
        true => None,
        false => Some(Vec::new()),
    }
}

/// What [`matches_in`] and its helpers give, as ways: one or none.
fn one(found: Option<Bindings<'_>>) -> Ways<'_> {
    match found {
        Some(bindings) => Some(vec![bindings]),
        None => none(),
    }
}

/// Each of `ways` carried on by `next`, the ways it gives gathered.
fn then<'t>(ways: Vec<Bindings<'t>>, mut next: impl FnMut(Bindings<'t>) -> Ways<'t>) -> Ways<'t> {
    let mut gathered = Vec::new();
    for bindings in ways {
        gathered.extend(next(bindings)?);
        if gathered.len() > MOST {
            OVER.with(|over| over.set(true));
            return None;
        }
    }
    Some(gathered)
}

/// Whether `pattern` has a part with more than one way: a set that
/// writes a pattern beside `...`. One with none matches as
/// [`matches_in`] does.
pub(crate) fn choosy(pattern: &Syntax) -> bool {
    match pattern {
        Syntax::Application(operator, operand) => {
            choosy(operator)
                || operand.items.iter().any(choosy)
                || operand.terms.values().any(choosy)
        }
        Syntax::Map(entries) if crate::select::is_set(pattern) => {
            let mut after_dots = false;
            entries.iter().any(|(_, member)| {
                let rest = std::mem::replace(&mut after_dots, dots(member));
                // A member after `...` is the rest, with one way unless
                // it has a choice inside; any other is a choice.
                !dots(member) && (!rest || choosy(member))
            })
        }
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| choosy(key) || choosy(value)),
        Syntax::Tuple(items) => items.iter().any(choosy),
        _ => false,
    }
}

/// Every way `pattern` matches `tree`, a set's members tried in `order`:
/// each what [`matches_in`] could have bound had it tried the members of
/// a set in another order. The first of them is what [`matches_in`]
/// gives. `Err` where the search gave up.
pub fn every<'t>(
    tree: &'t Syntax,
    pattern: &Syntax,
    order: Order,
) -> Result<Vec<Bindings<'t>>, GaveUp> {
    OVER.with(|over| over.set(false));
    match ways(tree, pattern, Bindings::new(), order) {
        Some(found) => Ok(found),
        None if OVER.with(std::cell::Cell::get) => Err(GaveUp::Ways),
        None => Err(GaveUp::Budget),
    }
}

/// [`every`] on top of `bindings`.
fn ways<'t>(tree: &'t Syntax, pattern: &Syntax, bindings: Bindings<'t>, order: Order) -> Ways<'t> {
    // A pattern with no choice in it has the one way the matcher finds.
    if !burn_bulk(pattern) {
        return None;
    }
    if !choosy(pattern) {
        return one(matches_in(tree, pattern, bindings, order));
    }
    if !burn(1 + leaf(pattern)) {
        return None;
    }
    if let Syntax::Application(operator, operand) = tree
        && (operand.items.is_empty() || (operand.items.len() == 1 && !operand.terms.is_empty()))
        && let Some((wanted, fields)) = struct_call(pattern)
    {
        let mut keys = Vec::with_capacity(1 + operand.terms.len());
        if !operand.items.is_empty() {
            keys.push(Syntax::Reference("of".to_string()));
        }
        for label in operand.terms.keys() {
            if !burn(COPY + label.len()) {
                return None;
            }
            keys.push(crate::phase::member_key(label));
        }
        let values = operand
            .items
            .first()
            .into_iter()
            .chain(operand.terms.values());
        let entries: Vec<(&Syntax, &'t Syntax)> = keys.iter().zip(values).collect();
        let Syntax::Map(patterns) = fields else {
            return none();
        };
        let found = ways(operator, wanted, bindings, order)?;
        return then(found, |bindings| keyed(&entries, patterns, bindings, order));
    }
    match pattern {
        Syntax::Tuple(patterns) => match tree {
            Syntax::Tuple(items) => run(items, patterns, bindings, order),
            _ => Some(Vec::new()),
        },
        Syntax::Map(_) if crate::select::is_set(pattern) => {
            let (Some(given), Some(wanted)) = (members_of(tree), members_of(pattern)) else {
                return none();
            };
            among(given, &wanted, bindings, order)
        }
        Syntax::Map(patterns) => {
            let Syntax::Map(entries) = tree else {
                return Some(Vec::new());
            };
            match is_set(tree) {
                Some(false) => {}
                Some(true) => return Some(Vec::new()),
                None => return None,
            }
            if let ([(key @ Syntax::Variable(_), wanted)], [(given, value)]) =
                (patterns.as_slice(), entries.as_slice())
            {
                let found = ways(given, key, bindings, order)?;
                return then(found, |bindings| ways(value, wanted, bindings, order));
            }
            let entries: Vec<(&Syntax, &'t Syntax)> =
                entries.iter().map(|(key, value)| (key, value)).collect();
            keyed(&entries, patterns, bindings, order)
        }
        Syntax::Application(wanted, named) => {
            let Syntax::Application(operator, operand) = tree else {
                return Some(Vec::new());
            };
            let mut found = ways(operator, wanted, bindings, order)?;
            found = then(found, |bindings| {
                run(&operand.items, &named.items, bindings, order)
            })?;
            for (label, pattern) in &named.terms {
                found = then(found, |bindings| match operand.terms.get(label) {
                    Some(item) => ways(item, pattern, bindings, order),
                    None => one(absent(pattern, bindings, order)),
                })?;
            }
            // The named parts the pattern does not name, as the matcher
            // takes them: by the first rest that is a variable or `_`.
            let mut taker = None;
            for (at, part) in named.items.iter().enumerate() {
                if dots(part) {
                    let rest = named.items.get(at + 1).unwrap_or(&Syntax::Blank);
                    if matches!(rest, Syntax::Variable(_) | Syntax::Blank) {
                        taker = Some(rest);
                        break;
                    }
                }
            }
            let mut extra: BTreeMap<String, Cow<'t, Syntax>> = BTreeMap::new();
            for (label, item) in &operand.terms {
                if named.terms.contains_key(label) {
                    continue;
                }
                match taker {
                    Some(Syntax::Variable(_)) => {
                        if !burn(COPY + label.len()) {
                            return None;
                        }
                        extra.insert(label.clone(), Cow::Borrowed(item));
                    }
                    Some(_) => {}
                    None => return Some(Vec::new()),
                }
            }
            match taker {
                Some(Syntax::Variable(name)) => then(found, |bindings| {
                    one(bind(bindings, &row_key(name), Binding::Row(extra.clone())))
                }),
                _ => Some(found),
            }
        }
        // A variable, `_` and a literal have no choice in them.
        _ => one(matches_in(tree, pattern, bindings, order)),
    }
}

/// Every way a run of patterns matches a run of trees ([`super::run`]).
fn run<'t>(
    given: &'t [Syntax],
    wanted: &[Syntax],
    bindings: Bindings<'t>,
    order: Order,
) -> Ways<'t> {
    let Some(Run {
        before,
        rest,
        after,
    }) = split(wanted)
    else {
        return none();
    };
    let pairs = |found: Vec<Bindings<'t>>, items: &'t [Syntax], patterns: &[Syntax]| -> Ways<'t> {
        let mut found = found;
        for (item, pattern) in items.iter().zip(patterns) {
            found = then(found, |bindings| ways(item, pattern, bindings, order))?;
        }
        Some(found)
    };
    let Some(repeated) = rest else {
        if given.len() != wanted.len() {
            return Some(Vec::new());
        }
        return pairs(vec![bindings], given, wanted);
    };
    match entry(repeated) {
        None => return None,
        Some(Some((key, value))) => {
            return entries(given, before, (key, value), after, bindings, order);
        }
        Some(None) => {}
    }
    if given.len() < before.len() + after.len() {
        return Some(Vec::new());
    }
    let tail = given.len() - after.len();
    let found = repeated_ways(given[before.len()..tail].iter(), repeated, bindings, order)?;
    let found = pairs(found, &given[..before.len()], before)?;
    pairs(found, &given[tail..], after)
}

/// Every way a run whose first rest is a run of entries matches
/// ([`super::entries`]): the keyword pairs it takes are as many as
/// there are, so the choice is in the patterns alone.
fn entries<'t>(
    given: &'t [Syntax],
    before: &[Syntax],
    (key, value): (&Syntax, &Syntax),
    after: &[Syntax],
    bindings: Bindings<'t>,
    order: Order,
) -> Ways<'t> {
    if given.len() < before.len() {
        return Some(Vec::new());
    }
    let mut found = vec![bindings];
    for (item, pattern) in given[..before.len()].iter().zip(before) {
        found = then(found, |bindings| ways(item, pattern, bindings, order))?;
    }
    let mut needed = 0;
    let mut at = 0;
    while at < after.len() {
        match dots(&after[at]) {
            true => at += 2,
            false => {
                needed += 1;
                at += 1;
            }
        }
    }
    let from = before.len();
    let mut at = from;
    while at + 1 < given.len() && given[at].as_label().is_some() && given.len() - (at + 2) >= needed
    {
        if !burn(1) {
            return None;
        }
        at += 2;
    }
    let pair = [key.clone(), value.clone()];
    let found = then(found, |bindings| {
        paired_ways(
            given[from..at].as_chunks::<2>().0.iter(),
            &pair,
            bindings,
            order,
        )
    })?;
    then(found, |bindings| run(&given[at..], after, bindings, order))
}

/// Every way `... repeated` matches `items` ([`repeat`]): a way of
/// `repeated` chosen for each item.
fn repeated_ways<'t>(
    items: impl Iterator<Item = &'t Syntax>,
    repeated: &Syntax,
    bindings: Bindings<'t>,
    order: Order,
) -> Ways<'t> {
    if !choosy(repeated) {
        return one(repeat(items, repeated, bindings, order));
    }
    chosen(items, repeated.names(), bindings, |item| {
        ways(item, repeated, Bindings::new(), order)
    })
}

/// Every way a run of entries, `... {?key ?value}`, matches the keyword
/// pairs it takes, each read as the list of its two parts where it
/// stands: a way of the pair chosen for each.
fn paired_ways<'t>(
    pairs: impl Iterator<Item = &'t [Syntax; 2]>,
    pair: &[Syntax; 2],
    bindings: Bindings<'t>,
    order: Order,
) -> Ways<'t> {
    if !pair.iter().any(choosy) {
        return one(gather(pairs, PairOf(pair), bindings, |parts| {
            match burn(1) {
                true => super::run(parts, pair, Bindings::new(), order),
                false => None,
            }
        }));
    }
    chosen(pairs, PairOf(pair).names(), bindings, |parts| {
        if !(PairOf(pair).walked() && burn(1)) {
            return None;
        }
        run(parts, pair, Bindings::new(), order)
    })
}

/// Every choice of a way for each of `items`, `each` giving the ways of
/// one: what the variables `names` took of them all, on `bindings`.
fn chosen<'t, I>(
    items: impl Iterator<Item = I>,
    names: Vec<String>,
    bindings: Bindings<'t>,
    each: impl Fn(I) -> Ways<'t>,
) -> Ways<'t> {
    // Each choice so far: what every variable took of the items before.
    let mut columns: Vec<BTreeMap<&str, Vec<Cow<'t, Syntax>>>> = vec![
        names
            .iter()
            .map(|name| (name.as_str(), Vec::new()))
            .collect(),
    ];
    for item in items {
        let each = each(item)?;
        let mut grown = Vec::with_capacity(columns.len() * each.len());
        for column in &columns {
            for way in &each {
                let mut column = column.clone();
                for name in &names {
                    let Some(Binding::One(taken)) = way.get(name) else {
                        return Some(Vec::new());
                    };
                    if !burn_held(taken) {
                        return None;
                    }
                    if let Some(held) = column.get_mut(name.as_str()) {
                        held.push(taken.clone());
                    }
                }
                grown.push(column);
                if grown.len() > MOST {
                    OVER.with(|over| over.set(true));
                    return None;
                }
            }
        }
        columns = grown;
    }
    let mut found = Vec::new();
    for column in columns {
        let mut bound = Some(bindings.clone());
        for (name, taken) in column {
            bound = match bound {
                Some(bound) => bind(bound, name, Binding::Many(taken)),
                None => None,
            };
        }
        found.extend(one(bound)?);
    }
    Some(found)
}

/// Every way a set of patterns matches a set of trees
/// ([`super::among`]): each assignment of the patterns written beside
/// `...` to members of their own.
fn among<'t>(
    mut given: Vec<&'t Syntax>,
    wanted: &[&Syntax],
    bindings: Bindings<'t>,
    order: Order,
) -> Ways<'t> {
    let Some(Run {
        before,
        rest,
        after,
    }) = split(wanted)
    else {
        return none();
    };
    if !burn(wanted.len() + given.len()) {
        return None;
    }
    let own: Vec<&Syntax> = before.iter().chain(after).copied().collect();
    if order == Order::Ranked {
        given.sort_by_cached_key(|member| rank(member));
    }
    let mut taken = vec![false; given.len()];
    let mut found = Vec::new();
    take(&given, &mut taken, &own, rest, bindings, order, &mut found)?;
    // Two assignments that bind every variable alike are one way.
    let mut distinct: Vec<Bindings<'t>> = Vec::with_capacity(found.len());
    for way in found {
        if !distinct.contains(&way) {
            distinct.push(way);
        }
    }
    Some(distinct)
}

/// [`super::take`], going on past the first assignment that fits: each
/// is pushed onto `found`. `None` where the search gave up.
fn take<'t>(
    given: &[&'t Syntax],
    taken: &mut Vec<bool>,
    own: &[&Syntax],
    rest: Option<&Syntax>,
    bindings: Bindings<'t>,
    order: Order,
    found: &mut Vec<Bindings<'t>>,
) -> Option<()> {
    let Some((pattern, others)) = own.split_first() else {
        if !burn(given.len()) {
            return None;
        }
        let Some(repeated) = rest else {
            if taken.iter().all(|taken| *taken) {
                found.push(bindings);
            }
            return Some(());
        };
        // `... _` lets the members left be: nothing of them is bound, so
        // none is copied.
        if matches!(repeated, Syntax::Blank) {
            found.push(bindings);
            if found.len() > MOST {
                OVER.with(|over| over.set(true));
                return None;
            }
            return Some(());
        }
        let mut left = Vec::new();
        for (member, taken) in given.iter().zip(taken.iter()) {
            if !*taken {
                left.push(*member);
            }
        }
        found.extend(repeated_ways(left.into_iter(), repeated, bindings, order)?);
        if found.len() > MOST {
            OVER.with(|over| over.set(true));
            return None;
        }
        return Some(());
    };
    for at in 0..given.len() {
        if !burn(1) {
            return None;
        }
        if taken[at] {
            continue;
        }
        if !burn_bindings(&bindings) {
            return None;
        }
        for bound in ways(given[at], pattern, bindings.clone(), order)? {
            taken[at] = true;
            let went = take(given, taken, others, rest, bound, order, found);
            taken[at] = false;
            went?;
        }
    }
    Some(())
}

/// Every way a map pattern's entries match a map's ([`super::keyed`]).
fn keyed<'t>(
    entries: &[(&Syntax, &'t Syntax)],
    patterns: &[(Syntax, Syntax)],
    bindings: Bindings<'t>,
    order: Order,
) -> Ways<'t> {
    let mut rest = None;
    let mut named: Vec<&(Syntax, Syntax)> = Vec::new();
    for pair in patterns {
        match dots(&pair.0) {
            true => rest = rest.or(Some(&pair.1)),
            false => named.push(pair),
        }
    }
    let mut found = vec![bindings];
    for (key, pattern) in &named {
        let mut value = None;
        for (given, held) in entries.iter().copied() {
            match same(given, key) {
                Some(true) => {
                    value = Some(held);
                    break;
                }
                Some(false) => {}
                None => return None,
            }
        }
        found = then(found, |bindings| match value {
            Some(value) => ways(value, pattern, bindings, order),
            None => one(absent(pattern, bindings, order)),
        })?;
    }
    if rest.is_some_and(|rest| !matches!(rest, Syntax::Variable(_))) {
        return Some(found);
    }
    let mut extra: Vec<(&Syntax, &'t Syntax)> = Vec::new();
    for entry in entries.iter().copied() {
        let mut said = false;
        for (key, _) in &named {
            match same(key, entry.0) {
                Some(true) => {
                    said = true;
                    break;
                }
                Some(false) => {}
                None => return None,
            }
        }
        if !said {
            extra.push(entry);
        }
    }
    match rest {
        Some(Syntax::Variable(name)) => {
            let mut taken = BTreeMap::new();
            for (key, value) in extra {
                if !burn_copy(key) {
                    return None;
                }
                let Some(label) = key_label(key) else {
                    return Some(Vec::new());
                };
                taken.insert(label, Cow::Borrowed(value));
            }
            then(found, |bindings| {
                one(bind(bindings, &row_key(name), Binding::Row(taken.clone())))
            })
        }
        _ => match extra.is_empty() {
            true => Some(found),
            false => Some(Vec::new()),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pattern::bounded;

    fn tree(text: &str) -> Syntax {
        let forms = crate::read(text).expect("text that reads");
        Syntax::try_from(forms.first().expect("one form")).expect("a tree")
    }

    /// Each way `pattern` matches `form`, as what the variables `names`
    /// took, printed.
    fn found(form: &str, pattern: &str, names: &[&str]) -> Result<Vec<Vec<String>>, GaveUp> {
        let form = tree(form);
        let ways = every(&form, &tree(pattern), Order::Ranked)?;
        Ok(ways
            .iter()
            .map(|way| {
                names
                    .iter()
                    .map(|name| match way.get(*name) {
                        Some(Binding::One(tree)) => tree.to_string(),
                        Some(Binding::Many(trees)) => format!(
                            "[{}]",
                            trees
                                .iter()
                                .map(ToString::to_string)
                                .collect::<Vec<_>>()
                                .join(" ")
                        ),
                        Some(Binding::Row(rows)) => format!("{} rows", rows.len()),
                        None => "-".to_string(),
                    })
                    .collect()
            })
            .collect())
    }

    #[dialog_common::test]
    fn a_pattern_with_no_set_that_chooses_matches_as_the_matcher_does() {
        for (form, pattern) in [
            ("(app/a 1 2 3)", "(app/a ?x ... ?rest)"),
            ("(app/a 1 2 3)", "(app/a ?x)"),
            ("(app/a {:k 1 :j 2})", "(app/a {:k ?k ... ?others})"),
            ("(app/a #{1 2 3})", "(app/a #{... ?all})"),
            ("(app/a #{1})", "(app/a #{?one})"),
            ("(app/a (item 1) (item 2))", "(app/a ... (item ?x))"),
        ] {
            let form = tree(form);
            let first = matches_in(&form, &tree(pattern), Bindings::new(), Order::Ranked);
            let all = every(&form, &tree(pattern), Order::Ranked).expect("no giving up");
            assert_eq!(all, first.into_iter().collect::<Vec<_>>(), "{pattern}");
        }
    }

    #[dialog_common::test]
    fn a_member_named_beside_the_rest_matches_once_for_each_member_it_fits() {
        let ways = found(
            "(app/do #{(assert 1) (retract 2) (assert 3)})",
            "(app/do #{(assert ?fact) ... ?others})",
            &["fact", "others"],
        )
        .expect("no giving up");
        assert_eq!(
            ways,
            [
                ["1", "[(assert 3) (retract 2)]"],
                ["3", "[(assert 1) (retract 2)]"]
            ]
        );
        // The matcher the expander asks gives the first of them.
        let form = tree("(app/do #{(assert 1) (retract 2) (assert 3)})");
        let first = matches_in(
            &form,
            &tree("(app/do #{(assert ?fact) ... ?others})"),
            Bindings::new(),
            Order::Ranked,
        )
        .expect("a match");
        assert_eq!(
            first.get("fact"),
            Some(&Binding::One(Cow::Owned(tree("1"))))
        );
    }

    /// `tree` with `_` where the variable `name` stands: the reader
    /// takes no `_` among a set's members, and a caller that reads
    /// nothing of a variable writes it so.
    fn blanked(tree: &Syntax, name: &str) -> Syntax {
        match tree {
            Syntax::Variable(held) if held == name => Syntax::Blank,
            Syntax::Tuple(items) => {
                Syntax::Tuple(items.iter().map(|item| blanked(item, name)).collect())
            }
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| (key.clone(), blanked(value, name)))
                    .collect(),
            ),
            Syntax::Application(operator, operand) => Syntax::Application(
                operator.clone(),
                crate::syntax::Parameters {
                    items: operand
                        .items
                        .iter()
                        .map(|item| blanked(item, name))
                        .collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(label, term)| (label.clone(), blanked(term, name)))
                        .collect(),
                },
            ),
            other => other.clone(),
        }
    }

    /// `... _` binds nothing of the members left, so they are not
    /// copied: the ways are those of `... ?others` without what
    /// `?others` took, and the first is the matcher's.
    #[dialog_common::test]
    fn the_members_a_blank_rest_lets_be_change_no_way() {
        let named = tree("(app/do #{(assert ?fact) ... ?others})");
        let blank = blanked(&named, "others");
        assert_ne!(blank, named);
        for (form, count) in [
            ("(app/do #{(assert 1) (retract 2) (assert 3)})", 2),
            ("(app/do #{(assert 1)})", 1),
            ("(app/do #{(retract 2)})", 0),
        ] {
            let form = tree(form);
            let mut expected = every(&form, &named, Order::Written).expect("no giving up");
            for way in &mut expected {
                way.remove("others");
            }
            let all = every(&form, &blank, Order::Written).expect("no giving up");
            assert_eq!(all, expected);
            assert_eq!(all.len(), count);
            let first = matches_in(&form, &blank, Bindings::new(), Order::Written);
            assert_eq!(all.first(), first.as_ref());
        }
    }

    #[dialog_common::test]
    fn several_members_named_match_in_every_assignment() {
        let ways = found("(app/a #{1 2 3})", "(app/a #{?a ?b ... ?r})", &["a", "b"])
            .expect("no giving up");
        assert_eq!(ways.len(), 6, "3 * 2 ways: {ways:?}");
        let ways =
            found("(app/a #{1 2})", "(app/a #{?a ?a ... ?r})", &["a"]).expect("no giving up");
        assert_eq!(ways.len(), 0, "one variable is one value: {ways:?}");
        // Two patterns that fit the same members, and bind nothing: the
        // ways that bind the same are one.
        let ways =
            found("(app/a #{(k 1) (k 2)})", "(app/a #{(k _) (k _)})", &[]).expect("no giving up");
        assert_eq!(ways.len(), 1, "{ways:?}");
    }

    #[dialog_common::test]
    fn sets_in_two_places_match_in_every_pair_of_their_ways() {
        let ways = found(
            "(app/a #{1 2} #{3 4})",
            "(app/a #{?a ... ?r} #{?b ... ?s})",
            &["a", "b"],
        )
        .expect("no giving up");
        assert_eq!(ways, [["1", "3"], ["1", "4"], ["2", "3"], ["2", "4"]]);
    }

    #[dialog_common::test]
    fn more_ways_than_are_kept_is_giving_up_and_not_fewer_ways() {
        let form = "(app/a #{1 2 3 4 5 6 7 8 9 10 11 12})";
        assert!(matches!(
            found(form, "(app/a #{?a ?b ?c ?d ... ?r})", &["a"]),
            Err(GaveUp::Ways)
        ));
        // 12 * 11 * 10 = 1320 is more than are kept, 12 * 11 is not.
        assert!(matches!(
            found(form, "(app/a #{?a ?b ?c ... ?r})", &["a"]),
            Err(GaveUp::Ways)
        ));
        assert_eq!(
            found(form, "(app/a #{?a ?b ... ?r})", &["a"])
                .expect("no giving up")
                .len(),
            132
        );
    }

    #[dialog_common::test]
    fn a_budget_spent_is_giving_up() {
        let (found, _) = bounded(64, 0, || {
            found(
                "(app/a #{1 2 3 4 5 6 7 8 9 10 11 12})",
                "(app/a #{?a ?b ... ?r})",
                &["a"],
            )
        });
        assert!(matches!(found, Err(GaveUp::Budget)), "{found:?}");
    }
}
