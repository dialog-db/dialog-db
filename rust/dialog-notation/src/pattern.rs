//! Patterns and templates: taking a tree apart and building one.
//!
//! A pattern is a tree with variables in it. Matching binds each
//! variable to the part of a tree that stands where it stands. A
//! template is filled from those bindings.

use std::collections::BTreeMap;

use dialog_corpus::Value;

use crate::Error;
use crate::syntax::{Parameters, Syntax};

/// What a pattern's variable took.
#[derive(Clone, Debug, PartialEq)]
pub enum Binding {
    /// One tree.
    One(Syntax),
    /// The trees a repeated part took, in order.
    Many(Vec<Syntax>),
    /// The named parts a `... ?rest` took. The parts with no parameter name
    /// it took are [`Binding::Many`] under its name, and these are kept
    /// beside them, under a key of their own.
    Row(BTreeMap<String, Syntax>),
}

/// The symbol that stands before what takes the parts not named. The
/// reader gives it no meaning: it is read here, where a pattern is
/// matched and a template filled.
pub const REST: &str = "...";

/// What the named parts a `... ?name` took are kept under: a key no
/// variable has, since the name holds the parts with no parameter name.
pub(crate) fn row_key(name: &str) -> String {
    format!("{REST}{name}")
}

/// A run of parts as a pattern and a template read it.
struct Run<'a> {
    /// The parts before `...`.
    before: &'a [Syntax],
    /// What follows `...`, which each part not named has to match.
    /// `...` with nothing after it is `... _`.
    rest: Option<&'a Syntax>,
    /// The parts after that.
    after: &'a [Syntax],
}

fn split(parts: &[Syntax]) -> Run<'_> {
    const BLANK: &Syntax = &Syntax::Blank;
    match parts
        .iter()
        .position(|part| matches!(part, Syntax::Reference(name) if name == REST))
    {
        None => Run {
            before: parts,
            rest: None,
            after: &[],
        },
        Some(at) => Run {
            before: &parts[..at],
            rest: Some(parts.get(at + 1).unwrap_or(BLANK)),
            after: parts.get(at + 2..).unwrap_or_default(),
        },
    }
}

/// What each variable of a pattern took.
pub type Bindings = BTreeMap<String, Binding>;

/// The order a set's members are taken and built in.
///
/// - [`Order::Ranked`]: by the bytes each member is kept as ([`rank`]),
///   the order a stored set is kept in. A pattern tries a set's members
///   in that order, and a template's set is built in it.
/// - [`Order::Written`]: as written. A pattern tries a set's members in
///   the order they stand, and a template's set holds its members in
///   the order the template fills them, each once. Expanding keeps the
///   order an author wrote the premises in, so that the core form says
///   each where it was written; putting a definition in order is
///   canonicalizing's work, after resolving (`guide/src/definitions.md`,
///   "The way down").
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    /// By the bytes each member is kept as.
    Ranked,
    /// As written.
    Written,
}

fn bind(mut bindings: Bindings, name: &str, binding: Binding) -> Option<Bindings> {
    match bindings.get(name) {
        // A variable bound again is compared with what it holds, part by
        // part.
        Some(_) if !charge_by(|| heft(&binding)) => None,
        Some(bound) if *bound != binding => None,
        Some(_) => Some(bindings),
        None => {
            bindings.insert(name.to_string(), binding);
            Some(bindings)
        }
    }
}

/// What a run of patterns binds against a run of trees. `... p` takes
/// any number of trees, each matching `p`, and every variable in `p`
/// takes them all.
fn run(
    given: &[Syntax],
    wanted: &[Syntax],
    mut bindings: Bindings,
    order: Order,
) -> Option<Bindings> {
    let Run {
        before,
        rest,
        after,
    } = split(wanted);
    let Some(repeated) = rest else {
        if given.len() != wanted.len() {
            return None;
        }
        return given
            .iter()
            .zip(wanted)
            .try_fold(bindings, |bindings, (item, pattern)| {
                matches_in(item, pattern, bindings, order)
            });
    };
    if let Some(entry) = entry(repeated) {
        return entries(given, before, entry, after, bindings, order);
    }
    if given.len() < before.len() + after.len() {
        return None;
    }
    let tail = given.len() - after.len();
    bindings = repeat(&given[before.len()..tail], repeated, bindings, order)?;
    given[..before.len()]
        .iter()
        .zip(before)
        .chain(given[tail..].iter().zip(after))
        .try_fold(bindings, |bindings, (item, pattern)| {
            matches_in(item, pattern, bindings, order)
        })
}

/// The key and the value of `repeated` where it is an entry, a map of
/// one key and its value, `{?key ?value}`: what `... {?key ?value}` in a
/// run repeats.
fn entry(repeated: &Syntax) -> Option<(&Syntax, &Syntax)> {
    match repeated {
        Syntax::Map(entries) if !crate::select::is_set(repeated) => match entries.as_slice() {
            [(key, value)] if !dots(key) => Some((key, value)),
            _ => None,
        },
        _ => None,
    }
}

/// What a run binds whose first rest is a run of entries, `... {?key
/// ?value}`: after the parts before it, it takes the parts two at a
/// time while the first of the two is a keyword, `:name :todo/add`, as
/// many as there are, each keyword matching `?key` and the part after
/// it `?value`; the run goes on after the last, what follows the run of
/// entries in the pattern, a rest of its own among it, taking the parts
/// left. This is how a pattern tells an attribute written after a head
/// from a premise: an attribute is a keyword and its value, and a
/// premise is no keyword.
fn entries(
    given: &[Syntax],
    before: &[Syntax],
    (key, value): (&Syntax, &Syntax),
    after: &[Syntax],
    mut bindings: Bindings,
    order: Order,
) -> Option<Bindings> {
    if given.len() < before.len() {
        return None;
    }
    bindings = given[..before.len()]
        .iter()
        .zip(before)
        .try_fold(bindings, |bindings, (item, pattern)| {
            matches_in(item, pattern, bindings, order)
        })?;
    // What follows needs a part at least for each of its parts that is
    // no rest.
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
    // The keyed parts are copied into pairs, and the pattern's pair too.
    if !charge_by(|| 1 + bulk(key) + bulk(value)) {
        return None;
    }
    let mut at = before.len();
    let mut pairs = Vec::new();
    while at + 1 < given.len() && given[at].as_label().is_some() && given.len() - (at + 2) >= needed
    {
        if !charge_by(|| bulk(&given[at]) + bulk(&given[at + 1])) {
            return None;
        }
        pairs.push(Syntax::Tuple(vec![
            given[at].clone(),
            given[at + 1].clone(),
        ]));
        at += 2;
    }
    let pair = Syntax::Tuple(vec![key.clone(), value.clone()]);
    bindings = repeat(&pairs, &pair, bindings, order)?;
    run(&given[at..], after, bindings, order)
}

/// What `... repeated` binds against `items`: each item matches
/// `repeated` on its own, and every variable in it takes, in order, what
/// it took of each. None of them is a repeat with no items.
fn repeat(
    items: &[Syntax],
    repeated: &Syntax,
    mut bindings: Bindings,
    order: Order,
) -> Option<Bindings> {
    // Its variables are read from the whole pattern, and what each item
    // binds is copied into their columns.
    if !charge_by(|| 1 + bulk(repeated)) {
        return None;
    }
    let mut names = Vec::new();
    repeated.variables(&mut names);
    let mut columns: BTreeMap<&str, Vec<Syntax>> = names
        .iter()
        .map(|name| (name.as_str(), Vec::new()))
        .collect();
    for item in items {
        let one = matches_in(item, repeated, Bindings::new(), order)?;
        if !charge_by(|| weight(&one)) {
            return None;
        }
        for name in &names {
            let Some(Binding::One(taken)) = one.get(name) else {
                return None;
            };
            columns.get_mut(name.as_str())?.push(taken.clone());
        }
    }
    for (name, column) in columns {
        bindings = bind(bindings, name, Binding::Many(column))?;
    }
    Some(bindings)
}

/// The members of `tree`, where it is a set, `#{…}`: none for the empty
/// set, `#{}`. A set is read as a map whose every key is the empty name
/// ([`is_set`](crate::select::is_set)), and that is how it is kept.
pub(crate) fn members(tree: &Syntax) -> Option<Vec<Syntax>> {
    if crate::select::is_empty_set(tree) {
        return Some(Vec::new());
    }
    match tree {
        Syntax::Map(entries) if crate::select::is_set(tree) => {
            Some(entries.iter().map(|(_, member)| member.clone()).collect())
        }
        _ => None,
    }
}

/// What a tree is ordered by among the members of a set: the bytes of
/// the value it is kept as ([`Syntax::value`]), which is the order a
/// stored set's members are kept in. A tree with no value, a name too
/// long to keep, is ordered after every one that has one, by its text.
fn rank(tree: &Syntax) -> (bool, Vec<u8>) {
    match tree.value() {
        Ok(value) => (false, value.to_bytes()),
        Err(_) => (true, tree.to_string().into_bytes()),
    }
}

/// The set of `members`, each once, in their order ([`rank`]): a set
/// says the same in any order, so two sets of one membership are one
/// tree. With no member it is the empty set, `#{}`.
pub(crate) fn set(members: Vec<Syntax>) -> Syntax {
    let mut ranked: Vec<((bool, Vec<u8>), Syntax)> = members
        .into_iter()
        .map(|member| (rank(&member), member))
        .collect();
    ranked.sort_by(|a, b| a.0.cmp(&b.0));
    ranked.dedup_by(|a, b| a.1 == b.1);
    if ranked.is_empty() {
        return crate::select::empty_set();
    }
    Syntax::Map(
        ranked
            .into_iter()
            .map(|(_, member)| (Syntax::Reference(String::new()), member))
            .collect(),
    )
}

/// What a set of patterns binds against a set of trees. Each pattern
/// before or after `...` takes a member of its own, and `... p` takes
/// every member left, each matching `p`. A set has no order, so the
/// members are tried in their order ([`rank`]) and the first way every
/// pattern takes a member of its own is the one taken: `#{?p ?q}` binds
/// two members, never one twice.
fn among(
    given: &[Syntax],
    wanted: &[Syntax],
    bindings: Bindings,
    order: Order,
) -> Option<Bindings> {
    let Run {
        before,
        rest,
        after,
    } = split(wanted);
    let own: Vec<&Syntax> = before.iter().chain(after).collect();
    let mut given: Vec<&Syntax> = given.iter().collect();
    if order == Order::Ranked {
        given.sort_by_cached_key(|member| rank(member));
    }
    let mut taken = vec![false; given.len()];
    take(&given, &mut taken, &own, rest, bindings, order)
}

thread_local! {
    /// How much more work the bounded match under way may do, where it is
    /// bounded ([`bounded`]); `None` where it is not.
    static WORK: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    /// Whether the bounded match under way ran out of work.
    static SPENT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether the bounded match under way was given less than its own
    /// limit, what an outer bound had left: running out is then the outer
    /// bound's, not the match's.
    static CUT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// How many set patterns the match under way is inside of.
    static SETS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// What `run` gives, its work counted as inside a set pattern's match.
fn in_set<T>(run: impl FnOnce() -> T) -> T {
    struct Leave;
    impl Drop for Leave {
        fn drop(&mut self) {
            SETS.with(|sets| sets.set(sets.get() - 1));
        }
    }
    SETS.with(|sets| sets.set(sets.get() + 1));
    let _leave = Leave;
    run()
}

/// Whether the bound of the match under way was cut short by an outer
/// one ([`bounded`]): where it ran out, it is the outer bound, the
/// document's, that it went past.
pub(crate) fn cut() -> bool {
    CUT.with(std::cell::Cell::get)
}

/// Charge `cost` to the bounded match under way: `false` where it is past
/// what is left, and the match is then given up, `None` all the way out.
fn charge(cost: usize) -> bool {
    // Outside a set pattern a match walks its pattern and the tree once,
    // part by part, with no try to repeat: only what a set's tries do,
    // and a map's key comparisons ([`charge_always`]), is counted.
    if SETS.with(std::cell::Cell::get) == 0 {
        return true;
    }
    charge_always(cost)
}

/// [`charge`], wherever the match is.
fn charge_always(cost: usize) -> bool {
    WORK.with(|work| match work.get() {
        None => true,
        Some(left) if left >= cost => {
            work.set(Some(left - cost));
            true
        }
        Some(_) => {
            work.set(Some(0));
            SPENT.with(|spent| spent.set(true));
            false
        }
    })
}

/// Charge what `cost` gives to the bounded match under way, computing it
/// only where a match is bounded: an unbounded match pays nothing for
/// the count. `false` where it is past what is left, as [`charge`].
fn charge_by(cost: impl FnOnce() -> usize) -> bool {
    if WORK.with(|work| work.get().is_none()) || SETS.with(std::cell::Cell::get) == 0 {
        return true;
    }
    charge_always(cost())
}

/// What copying or comparing `tree` walks: one for each of its parts and
/// one for each byte of the names and constants at its leaves, so a long
/// string or name costs what walking it does.
pub(crate) fn bulk(tree: &Syntax) -> usize {
    let mut size = 0;
    let mut open = vec![tree];
    while let Some(tree) = open.pop() {
        size += 1 + leaf(tree);
        match tree {
            Syntax::Application(operator, operand) => {
                open.push(operator);
                open.extend(operand.items.iter());
                for (label, term) in &operand.terms {
                    size += label.len();
                    open.push(term);
                }
            }
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    open.push(key);
                    open.push(value);
                }
            }
            Syntax::Tuple(items) => open.extend(items.iter()),
            Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
        }
    }
    size
}

/// The bytes of `tree`'s own name or constant, where it is a leaf: what
/// comparing or copying it walks past its one part.
fn leaf(tree: &Syntax) -> usize {
    match tree {
        Syntax::Variable(name) | Syntax::Reference(name) => name.len(),
        Syntax::Constant(value) => match value {
            Value::String(text) => text.len(),
            Value::Bytes(bytes) | Value::Record(bytes) => bytes.len(),
            Value::Composite(composite) => composite.len(),
            _ => 0,
        },
        _ => 0,
    }
}

/// The parts of what `bindings` hold: what a try copies of them.
fn weight(bindings: &Bindings) -> usize {
    bindings.values().map(heft).sum()
}

/// The parts of what `binding` holds: what copying or comparing it walks.
fn heft(binding: &Binding) -> usize {
    match binding {
        Binding::One(tree) => bulk(tree),
        Binding::Many(trees) => trees.iter().map(bulk).sum(),
        Binding::Row(row) => row.values().map(bulk).sum(),
    }
}

/// Whether the bounded match under way ran out of work: the match that
/// just gave `None` gave up, and did not find that its pattern does not
/// apply.
pub(crate) fn exhausted() -> bool {
    SPENT.with(std::cell::Cell::get)
}

/// What `run` gives with none of its work counted: the prelude's own
/// rules, whose patterns are fixed and whose work is the expander's,
/// never a document's or a peer's.
pub(crate) fn unbounded<T>(run: impl FnOnce() -> T) -> T {
    struct Restore(Option<usize>, bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            WORK.with(|work| work.set(self.0));
            SPENT.with(|spent| spent.set(self.1));
        }
    }
    let _restore = Restore(WORK.with(|work| work.replace(None)), exhausted());
    SPENT.with(|spent| spent.set(false));
    run()
}

/// What `run` gives, with at most `limit` work spent by the patterns it
/// matches, and whether it ran out. A set pattern of `k` members against
/// a set of `n` may try every way to take `k` of them, `n!/(n-k)!`, a set
/// within a member multiplies that, and each try walks a member pattern,
/// copies what is bound so far and matches a member. So inside a set
/// pattern's match, a match pays for each part of the pattern it reaches
/// ([`matches_in`]), a variable for what it takes, a try for the
/// bindings it copies, a rest for the members left to it, and any other
/// copy or comparison for what it walks; anywhere, a map pattern pays
/// for each key it compares. A part is paid for by its size, [`bulk`]:
/// one, and one more for each byte of a name or constant at a leaf, so a
/// long string costs what walking it does: what the work is, not only
/// how many tries. Outside a set, a match walks its pattern and the
/// tree once and is not counted, so a rule's size costs nothing at a
/// form it does not fit, past the head it compares; the prelude's own
/// rules are not counted at all ([`unbounded`]). Out of work, a match
/// gives up as one that does not apply, and [`exhausted`] says so, so the
/// caller refuses the form rather than take it as unmatched.
///
/// Bounds nest: inside a bounded run, a bounded `run` first adds its
/// `grant` to what the outer run has left, then may spend at most the
/// lesser of its `limit` and that, and what it spends is taken from the
/// outer run too. A check bounds the whole document, and each expansion
/// of a form within it, so no form may spend more than its own limit,
/// and the forms together no more than the document's base and a grant
/// for each expansion the check makes. Matching is synchronous, so the work is counted per
/// thread, and the outer bound is put back when `run` ends, a panic
/// included.
pub(crate) fn bounded<T>(limit: usize, grant: usize, run: impl FnOnce() -> T) -> (T, bool) {
    struct Restore {
        outer: Option<usize>,
        outer_spent: bool,
        outer_cut: bool,
        start: usize,
    }
    impl Drop for Restore {
        fn drop(&mut self) {
            let left = WORK.with(|work| work.get()).unwrap_or(0);
            let used = self.start.saturating_sub(left);
            WORK.with(|work| work.set(self.outer.map(|outer| outer.saturating_sub(used))));
            SPENT.with(|spent| spent.set(self.outer_spent));
            CUT.with(|cut| cut.set(self.outer_cut));
        }
    }
    // An inner run brings its grant to the outer run's work first: each
    // walk of a form grants the document a little more, so the work the
    // document may do grows with the work the check itself does.
    let outer = WORK
        .with(|work| work.get())
        .map(|left| left.saturating_add(grant));
    let start = outer.map_or(limit, |left| limit.min(left));
    let _restore = Restore {
        outer,
        outer_spent: exhausted(),
        outer_cut: cut(),
        start,
    };
    WORK.with(|work| work.set(Some(start)));
    SPENT.with(|spent| spent.set(false));
    CUT.with(|cut| cut.set(start < limit));
    let made = run();
    let ran_out = exhausted();
    (made, ran_out)
}

fn take(
    given: &[&Syntax],
    taken: &mut Vec<bool>,
    own: &[&Syntax],
    rest: Option<&Syntax>,
    bindings: Bindings,
    order: Order,
) -> Option<Bindings> {
    let Some((pattern, others)) = own.split_first() else {
        let untaken = || {
            given
                .iter()
                .zip(taken.iter())
                .filter(|(_, taken)| !**taken)
                .map(|(member, _)| *member)
        };
        let Some(repeated) = rest else {
            // No rest: every member is taken, or the match fails, and
            // nothing is copied to say which.
            return untaken().next().is_none().then_some(bindings);
        };
        // The members left are copied and each matched by the rest: what
        // they hold is paid for, as a try pays for its member.
        if !charge_by(|| untaken().map(|member| 1 + bulk(member)).sum()) {
            return None;
        }
        let left: Vec<Syntax> = untaken().cloned().collect();
        return repeat(&left, repeated, bindings, order);
    };
    for at in 0..given.len() {
        if taken[at] {
            continue;
        }
        if !charge(1 + weight(&bindings)) {
            return None;
        }
        let Some(bound) = matches_in(given[at], pattern, bindings.clone(), order) else {
            continue;
        };
        taken[at] = true;
        if let Some(done) = take(given, taken, others, rest, bound, order) {
            return Some(done);
        }
        taken[at] = false;
    }
    None
}

/// What a part of a pattern binds where the tree leaves it out: a
/// part of variables binds nothing, as before; a set or a list that is a
/// rest and nothing else, `#{... ?w}` or `[... ?w]`, takes no member,
/// as it would of the empty one. Anything else has to be there.
fn absent(pattern: &Syntax, bindings: Bindings, order: Order) -> Option<Bindings> {
    // The pattern is walked to see whether it says anything, and copied.
    if !charge_by(|| 1 + bulk(pattern)) {
        return None;
    }
    if unsaid(pattern) {
        return Some(bindings);
    }
    let parts = match pattern {
        Syntax::Tuple(items) => items.clone(),
        _ => members(pattern)?,
    };
    match split(&parts) {
        Run {
            before: [],
            rest: Some(repeated),
            after: [],
        } => repeat(&[], repeated, bindings, order),
        _ => None,
    }
}

/// Whether `key` is the key that takes a map's other entries, `...`.
fn dots(key: &Syntax) -> bool {
    matches!(key, Syntax::Reference(name) if name == REST)
}

/// The label a map's key is, where it is one: `:when`, written as a key
/// or put there by a template. A bare type word, `{text entity}`, is a
/// keyed collection's key type and no label: the member `:text` is the
/// keyword ([`crate::phase::member_key`]).
fn key_label(key: &Syntax) -> Option<String> {
    match key {
        Syntax::Reference(name)
            if !name.is_empty() && name != REST && !crate::phase::is_type_word(name) =>
        {
            Some(name.clone())
        }
        Syntax::Reference(_) => None,
        other => other.as_label().map(str::to_string),
    }
}

/// The field name a key of a struct of field names is: a name, `:title`,
/// or a member named as a type word, the keyword `:text`.
fn field_name(key: &Syntax) -> Option<&str> {
    match key {
        Syntax::Reference(name) => Some(name),
        other => other
            .as_label()
            .filter(|name| crate::phase::is_type_word(name)),
    }
}

/// The operator and the struct of a pattern written as a call of one
/// struct of field names, `(do {:effect ?e ... ?rest})`: the struct
/// matches a call's named parts as its entries, `... ?rest` taking the
/// ones it does not name, where the call has no other part. `None` for
/// any other pattern, a struct with a variable key, `{?k ?v}`, among
/// them.
fn struct_call(pattern: &Syntax) -> Option<(&Syntax, &Syntax)> {
    let Syntax::Application(operator, operand) = pattern else {
        return None;
    };
    let ([fields @ Syntax::Map(entries)], true) =
        (operand.items.as_slice(), operand.terms.is_empty())
    else {
        return None;
    };
    (!crate::select::is_set(fields)
        && entries
            .iter()
            .all(|(key, _)| field_name(key).is_some_and(|name| !name.is_empty())))
    .then_some((&**operator, fields))
}

/// `tree` as a call, where it is the application of one struct of field
/// names, `(do {:effect e :when w})`: the call `(do effect: e when: w)`,
/// as the reader makes of it. `None` where it is not such an
/// application, or the struct says `...`.
fn called(tree: &Syntax) -> Option<Syntax> {
    let Syntax::Application(operator, operand) = tree else {
        return None;
    };
    let ([Syntax::Map(entries)], true) = (operand.items.as_slice(), operand.terms.is_empty())
    else {
        return None;
    };
    if entries.is_empty() || crate::select::is_set(&operand.items[0]) {
        return None;
    }
    let mut parameters = Parameters::default();
    for (key, value) in entries {
        let label = field_name(key)?.to_string();
        if label.is_empty()
            || dots(key)
            || parameters
                .terms
                .insert(label.clone(), value.clone())
                .is_some()
        {
            return None;
        }
    }
    Some(Syntax::Application(operator.clone(), primary(parameters)))
}

/// `parameters` as the reader makes them: a part named `of:`, where no
/// part is written without a parameter name, is that part
/// (`syntax.rs`), so a call a template fills is the tree its text reads
/// back as.
fn primary(mut parameters: Parameters) -> Parameters {
    if parameters.items.is_empty()
        && let Some(of) = parameters.terms.remove("of")
    {
        parameters.items.push(of);
    }
    parameters
}

/// What `pattern` binds against `tree`, on top of `bindings`, or `None`
/// when the tree does not have the pattern's shape.
///
/// - A variable takes any one tree, and the same tree wherever it
///   recurs. `_` takes anything.
/// - Parts with no parameter name match in order and in number; `... p` takes
///   any number of them, each matching `p`, and `...` alone is `... _`.
/// - A named part the tree leaves out leaves its variables unbound.
///   The named parts are one record with the part that has no
///   parameter name, so `... ?rest` takes the named parts the pattern does
///   not name as well, and `... _` lets them be. Without either the
///   tree may have none.
/// - A set, `#{…}`, matches a set: each pattern before or after `...`
///   takes a member of its own, in any order, and `... p` takes every
///   member left ([`among`]).
/// - A map is taken apart by key, in any order. `... ?rest` among its
///   entries takes the entries it does not name, as a call's `... ?rest`
///   takes the named parts, and a template's map or call is given them
///   back. A call written as one struct of field names,
///   `(do {:effect ?e ... ?rest})`, is the call it reads as,
///   `(do effect: ?e ... ?rest)`, an entry `:of` the part with no
///   parameter name beside named ones, as the reader reads it.
/// - A key or a named part the tree leaves out matches a pattern of
///   variables, which binds nothing, and a set or a list that is a rest
///   alone, `#{... ?w}` or `[... ?w]`, which takes nothing, as of the
///   empty one ([`absent`]).
///
/// A set's members are tried in [`Order::Ranked`]; [`matches_in`] takes
/// the order.
pub fn matches(tree: &Syntax, pattern: &Syntax, bindings: Bindings) -> Option<Bindings> {
    matches_in(tree, pattern, bindings, Order::Ranked)
}

/// What `pattern` binds against `tree`, as [`matches`] says, a set's
/// members tried in `order`. A run of parts may hold a run of entries,
/// `... {?key ?value}`, which takes keyword–value pairs ([`entries`]).
pub fn matches_in(
    tree: &Syntax,
    pattern: &Syntax,
    bindings: Bindings,
    order: Order,
) -> Option<Bindings> {
    // A bounded match pays one for each part of the pattern it reaches,
    // at every place it is tried: what a set pattern's tries multiply is
    // the pattern as much as the members ([`bounded`]). A part it never
    // reaches, past a head that does not fit, costs nothing.
    if !charge_by(|| 1 + leaf(pattern)) {
        return None;
    }
    if let Some((wanted, fields)) = struct_call(pattern)
        && let Syntax::Application(operator, operand) = tree
        && (operand.items.is_empty() || (operand.items.len() == 1 && !operand.terms.is_empty()))
    {
        // The call's named parts are the struct's entries, and the part
        // with no parameter name beside them is its `of:`, as the reader
        // reads `{:of e :is d}`.
        let bindings = matches_in(operator, wanted, bindings, order)?;
        // The call's parts are copied into a map.
        if !charge_by(|| bulk(tree)) {
            return None;
        }
        let entries = operand
            .items
            .first()
            .map(|of| (Syntax::Reference("of".to_string()), of.clone()))
            .into_iter()
            .chain(
                operand
                    .terms
                    .iter()
                    .map(|(label, term)| (crate::phase::member_key(label), term.clone())),
            )
            .collect();
        return matches_in(&Syntax::Map(entries), fields, bindings, order);
    }
    match pattern {
        // What a variable takes is copied into the bindings.
        Syntax::Variable(name) => {
            if !charge_by(|| bulk(tree)) {
                return None;
            }
            bind(bindings, name, Binding::One(tree.clone()))
        }
        Syntax::Blank => Some(bindings),
        Syntax::Tuple(patterns) => match tree {
            Syntax::Tuple(items) => run(items, patterns, bindings, order),
            _ => None,
        },
        Syntax::Map(_) if crate::select::is_set(pattern) => {
            // Both sets' members are copied out before any is tried: paid
            // for where this set is inside another's match.
            if !charge_by(|| bulk(tree) + bulk(pattern)) {
                return None;
            }
            in_set(|| among(&members(tree)?, &members(pattern)?, bindings, order))
        }
        // A map is taken apart by key: the pattern's keys are what they
        // are, and each has to be a key of the tree, or match its
        // absence.
        Syntax::Map(patterns) => {
            let Syntax::Map(entries) = tree else {
                return None;
            };
            if crate::select::is_set(tree) {
                return None;
            }
            // An entry, `{?k ?b}`, is the one place a key is a variable:
            // it takes the one entry of the tree, its key and its value.
            if let ([(key @ Syntax::Variable(_), wanted)], [(given, value)]) =
                (patterns.as_slice(), entries.as_slice())
            {
                let bindings = matches_in(given, key, bindings, order)?;
                return matches_in(value, wanted, bindings, order);
            }
            let rest = patterns
                .iter()
                .find(|(key, _)| dots(key))
                .map(|(_, rest)| rest);
            let named: Vec<&(Syntax, Syntax)> =
                patterns.iter().filter(|(key, _)| !dots(key)).collect();
            // Each named key is looked for among the entries, and each
            // entry among the named keys: a bounded match pays for both
            // scans, which a set pattern's tries would otherwise repeat
            // at a fraction of their price.
            if WORK.with(|work| work.get().is_some())
                && !charge_always({
                    let keys: usize = named.iter().map(|(key, _)| bulk(key)).sum();
                    let given: usize = entries.iter().map(|(key, _)| bulk(key)).sum();
                    named.len() * given + entries.len() * keys
                })
            {
                return None;
            }
            let mut bindings = named
                .iter()
                .try_fold(bindings, |bindings, (key, pattern)| {
                    match entries.iter().find(|(given, _)| given == key) {
                        Some((_, value)) => matches_in(value, pattern, bindings, order),
                        None => absent(pattern, bindings, order),
                    }
                })?;
            let extra: Vec<&(Syntax, Syntax)> = entries
                .iter()
                .filter(|(given, _)| !named.iter().any(|(key, _)| key == given))
                .collect();
            match rest {
                Some(Syntax::Variable(name)) => {
                    let mut taken = BTreeMap::new();
                    for (key, value) in extra {
                        taken.insert(key_label(key)?, value.clone());
                    }
                    bindings = bind(bindings, &row_key(name), Binding::Row(taken))?;
                    Some(bindings)
                }
                Some(_) => Some(bindings),
                None => extra.is_empty().then_some(bindings),
            }
        }
        Syntax::Application(wanted, named) => {
            let Syntax::Application(operator, operand) = tree else {
                return None;
            };
            let bindings = matches_in(operator, wanted, bindings, order)?;
            let mut bindings = run(&operand.items, &named.items, bindings, order)?;
            // A part a tree leaves out matches a part of variables under
            // its parameter name, which binds nothing, or a rest alone,
            // which takes nothing; a part that says a literal is what
            // has to be there.
            for (label, pattern) in &named.terms {
                match operand.terms.get(label) {
                    Some(item) => bindings = matches_in(item, pattern, bindings, order)?,
                    None => bindings = absent(pattern, bindings, order)?,
                }
            }
            // The parts the pattern does not name are copied out.
            if !charge_by(|| {
                operand
                    .terms
                    .iter()
                    .filter(|(label, _)| !named.terms.contains_key(*label))
                    .map(|(label, item)| label.len() + bulk(item))
                    .sum()
            }) {
                return None;
            }
            let extra: BTreeMap<String, Syntax> = operand
                .terms
                .iter()
                .filter(|(label, _)| !named.terms.contains_key(*label))
                .map(|(label, item)| (label.clone(), item.clone()))
                .collect();
            // The first rest that is a variable or `_` takes the named
            // parts: a run of entries, `... {?key ?value}`, takes none.
            match rests(&named.items)
                .find(|rest| matches!(rest, Syntax::Variable(_) | Syntax::Blank))
                .or_else(|| {
                    // `...` with nothing after it is `... _`.
                    named
                        .items
                        .last()
                        .filter(|last| dots(last))
                        .map(|_| &Syntax::Blank)
                }) {
                Some(Syntax::Variable(name)) => bind(bindings, &row_key(name), Binding::Row(extra)),
                Some(Syntax::Blank) => Some(bindings),
                _ => extra.is_empty().then_some(bindings),
            }
        }
        literal => (tree == literal).then_some(bindings),
    }
}

/// Whether a part of a pattern says nothing but variables: `?x`, `_`, or
/// a map or a list of them, `{?k ?v}`.
fn unsaid(pattern: &Syntax) -> bool {
    match pattern {
        Syntax::Variable(_) | Syntax::Blank => true,
        Syntax::Map(entries) => entries
            .iter()
            .all(|(key, value)| unsaid(key) && unsaid(value)),
        Syntax::Tuple(items) => items.iter().all(unsaid),
        _ => false,
    }
}

/// A run of templates, filled. `... p` is `p` filled once for each of
/// what its variables took, and a run may say it more than once:
/// `(all ... (assert ?a) ... (retract ?r))`. `...` with nothing after
/// it is `... _`.
///
/// A run of entries, `... {?key ?value}`, is filled with each key and
/// its value, one after the other: the parts a pattern's run of entries
/// took.
fn fill_run(
    templates: &[Syntax],
    bindings: &Bindings,
    fresh: &str,
    order: Order,
) -> Result<Vec<Syntax>, Error> {
    const BLANK: &Syntax = &Syntax::Blank;
    let mut filled = Vec::new();
    let mut at = 0;
    while let Some(template) = templates.get(at) {
        if dots(template) {
            let repeated = templates.get(at + 1).unwrap_or(BLANK);
            match entry(repeated) {
                Some(entry) => {
                    for (key, value) in fill_entries(entry, bindings, fresh, order)? {
                        filled.push(key);
                        filled.push(value);
                    }
                }
                None => fill_repeat(repeated, bindings, fresh, &mut filled, order)?,
            }
            at += 2;
        } else {
            filled.push(fill_in(template, bindings, fresh, order)?);
            at += 1;
        }
    }
    Ok(filled)
}

/// A run of entries, `... {?key ?value}`, filled: each key and its
/// value, in the order a pattern's run of entries took them.
fn fill_entries(
    (key, value): (&Syntax, &Syntax),
    bindings: &Bindings,
    fresh: &str,
    order: Order,
) -> Result<Vec<(Syntax, Syntax)>, Error> {
    let pair = Syntax::Tuple(vec![key.clone(), value.clone()]);
    let mut pairs = Vec::new();
    fill_repeat(&pair, bindings, fresh, &mut pairs, order)?;
    Ok(pairs
        .into_iter()
        .filter_map(|pair| match pair {
            Syntax::Tuple(parts) => match <[Syntax; 2]>::try_from(parts) {
                Ok([key, value]) => Some((key, value)),
                Err(_) => None,
            },
            _ => None,
        })
        .collect())
}

/// `repeated` filled once for each of what its repeating variables
/// took, onto `filled`.
fn fill_repeat(
    repeated: &Syntax,
    bindings: &Bindings,
    fresh: &str,
    filled: &mut Vec<Syntax>,
    order: Order,
) -> Result<(), Error> {
    {
        let mut names = Vec::new();
        repeated.variables(&mut names);
        let many: Vec<(&String, &Vec<Syntax>)> = names
            .iter()
            .filter_map(|name| match bindings.get(name) {
                Some(Binding::Many(trees)) => Some((name, trees)),
                _ => None,
            })
            .collect();
        // Each repeating variable took as many as the others: the repeat
        // is filled once for each.
        let Some((_, first)) = many.first() else {
            return Err(Error::Refused(format!(
                "... {repeated} repeats nothing: no variable in it took several"
            )));
        };
        let count = first.len();
        if let Some((name, trees)) = many.iter().find(|(_, trees)| trees.len() != count) {
            return Err(Error::Refused(format!(
                "... {repeated}: ?{name} took {} and ?{} took {count}, and a repeat takes as many \
                 of each",
                trees.len(),
                many[0].0
            )));
        }
        for index in 0..count {
            let mut each = bindings.clone();
            for (name, trees) in &many {
                if let Some(tree) = trees.get(index) {
                    each.insert((*name).clone(), Binding::One(tree.clone()));
                }
            }
            filled.push(fill_in(repeated, &each, fresh, order)?);
        }
    }
    Ok(())
}

/// The entries a template's `... ?rest` stands for, where `?rest` took
/// the named parts of a call or the entries of a map: each under its
/// label.
fn taken_row<'a>(rest: &Syntax, bindings: &'a Bindings) -> Option<&'a BTreeMap<String, Syntax>> {
    match rest {
        Syntax::Variable(name) => match bindings.get(&row_key(name)) {
            Some(Binding::Row(taken)) => Some(taken),
            _ => None,
        },
        _ => None,
    }
}

/// Every `... p` of a run: each `p`.
fn rests(parts: &[Syntax]) -> impl Iterator<Item = &Syntax> {
    parts
        .iter()
        .enumerate()
        .filter(|(_, part)| dots(part))
        .filter_map(|(at, _)| parts.get(at + 1))
}

/// `template` with every variable the bindings hold replaced by what it
/// took. Any other variable is the template's own: it is renamed with
/// `fresh`, so no two expansions share it and it cannot capture a
/// variable of the tree being expanded.
///
/// A parameter name the template writes and a `... ?rest` also brings is refused:
/// a tree says a parameter name once, and so is a key of a map.
///
/// A set is filled as a run, `#{?a ... ?r}`, and is the set of what it
/// is filled with ([`set`]). A map's `... ?rest`, where `?rest` took
/// named parts or entries, is filled with them, each under its label;
/// a key filled with a label, `:name`, is the key `:name` is written as.
/// A call whose one part is filled to a struct of field names is the
/// call it reads as ([`called`]).
///
/// A set is built in [`Order::Ranked`]; [`fill_in`] takes the order.
pub fn fill(template: &Syntax, bindings: &Bindings, fresh: &str) -> Result<Syntax, Error> {
    fill_in(template, bindings, fresh, Order::Ranked)
}

/// The set of `members` as written, each once where it is first filled:
/// [`Order::Written`]'s counterpart of [`set`].
fn written_set(members: Vec<Syntax>) -> Syntax {
    let mut kept: Vec<Syntax> = Vec::new();
    for member in members {
        if !kept.contains(&member) {
            kept.push(member);
        }
    }
    if kept.is_empty() {
        return crate::select::empty_set();
    }
    Syntax::Map(
        kept.into_iter()
            .map(|member| (Syntax::Reference(String::new()), member))
            .collect(),
    )
}

/// `template` filled, as [`fill`] says, a set built in `order`. A map's
/// run of entries, `... {?key ?value}` as one of its entries, is filled
/// with each key and its value: what a pattern's run of entries took.
pub fn fill_in(
    template: &Syntax,
    bindings: &Bindings,
    fresh: &str,
    order: Order,
) -> Result<Syntax, Error> {
    Ok(match template {
        Syntax::Variable(name) => match bindings.get(name) {
            Some(Binding::One(tree)) => tree.clone(),
            Some(Binding::Many(trees)) => Syntax::Tuple(trees.clone()),
            Some(Binding::Row(_)) | None => Syntax::Variable(crate::syntax::tagged(name, fresh)),
        },
        Syntax::Tuple(items) => Syntax::Tuple(fill_run(items, bindings, fresh, order)?),
        Syntax::Map(_) if crate::select::is_set(template) => {
            let filled = fill_run(
                &members(template).unwrap_or_default(),
                bindings,
                fresh,
                order,
            )?;
            match order {
                Order::Ranked => set(filled),
                Order::Written => written_set(filled),
            }
        }
        Syntax::Map(entries) => {
            let mut filled: Vec<(Syntax, Syntax)> = Vec::new();
            let mut put = |key: Syntax, value: Syntax| {
                let key = match key.as_label() {
                    Some(label) => crate::phase::member_key(label),
                    None => key,
                };
                if !dots(&key) && filled.iter().any(|(said, _)| *said == key) {
                    return Err(Error::Refused(format!(
                        "{template} says the key {key} twice, with what it is given"
                    )));
                }
                filled.push((key, value));
                Ok(())
            };
            for (key, value) in entries {
                match (dots(key), taken_row(value, bindings), entry(value)) {
                    (true, Some(taken), _) => {
                        for (label, item) in taken {
                            put(crate::phase::member_key(label), item.clone())?;
                        }
                    }
                    (true, None, Some(entry)) => {
                        for (key, value) in fill_entries(entry, bindings, fresh, order)? {
                            put(key, value)?;
                        }
                    }
                    _ => put(
                        fill_in(key, bindings, fresh, order)?,
                        fill_in(value, bindings, fresh, order)?,
                    )?,
                }
            }
            Syntax::Map(filled)
        }
        Syntax::Application(operator, operand) => {
            let mut filled = Parameters {
                items: fill_run(&operand.items, bindings, fresh, order)?,
                ..Parameters::default()
            };
            for (label, item) in &operand.terms {
                filled
                    .terms
                    .insert(label.clone(), fill_in(item, bindings, fresh, order)?);
            }
            for taken in rests(&operand.items).filter_map(|rest| taken_row(rest, bindings)) {
                for (label, item) in taken {
                    if filled.terms.insert(label.clone(), item.clone()).is_some() {
                        return Err(Error::Refused(format!(
                            "{template} says `{label}:`, and so does what it is given"
                        )));
                    }
                }
            }
            let made = Syntax::Application(
                Box::new(fill_in(operator, bindings, fresh, order)?),
                primary(filled),
            );
            called(&made).unwrap_or(made)
        }
        literal => literal.clone(),
    })
}

/// `tree` with each variable `given` names put in by what it names.
pub(crate) fn replaced(tree: &Syntax, given: &BTreeMap<String, Syntax>) -> Syntax {
    match tree {
        Syntax::Variable(name) => given.get(name).cloned().unwrap_or_else(|| tree.clone()),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(replaced(operator, given)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| replaced(item, given))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), replaced(term, given)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (replaced(key, given), replaced(value, given)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| replaced(item, given)).collect())
        }
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse;

    fn one(text: &str) -> Syntax {
        parse(text).unwrap().remove(0)
    }

    fn rewrite(tree: &str, pattern: &str, template: &str) -> Option<String> {
        let bindings = matches(&one(tree), &one(pattern), Bindings::new())?;
        Some(fill(&one(template), &bindings, "s").unwrap().to_string())
    }

    #[test]
    fn it_replaces_what_the_pattern_bound() {
        assert_eq!(
            rewrite(
                "(form (todo ?t))",
                "(form ?head)",
                "(rule (report ?head) ?head)"
            )
            .as_deref(),
            Some("(rule (report (todo ?t)) (todo ?t))")
        );
    }

    #[test]
    fn it_repeats_what_an_ellipsis_took() {
        assert_eq!(
            rewrite(
                "(form (all (a ?x) (b ?y)) (c ?x) (d ?y))",
                "(form (all ... ?head) ... ?premise)",
                "(rule (all ... (report ?head)) ... ?premise)"
            )
            .as_deref(),
            Some("(rule (all (report (a ?x)) (report (b ?y))) (c ?x) (d ?y))")
        );
        assert_eq!(
            rewrite("(form (a ?x))", "(form (all ... ?head) ... ?premise)", "x"),
            None
        );
    }

    #[test]
    fn it_ties_a_parameter_to_a_field_by_the_variable_not_the_name() {
        assert_eq!(
            rewrite(
                "(task ?mine title: \"Buy milk\")",
                "(task ?t title: ?x)",
                "(xyz.todo ?t text: (:last (:text ?x)))"
            )
            .as_deref(),
            Some("(xyz.todo ?mine text: (:last (:text \"Buy milk\")))")
        );
    }

    #[test]
    fn it_renames_a_variable_the_pattern_did_not_bind() {
        assert_eq!(
            rewrite("(todo ?t)", "(todo ?t text: ?x)", "(xyz.todo ?t text: ?x)").as_deref(),
            Some("(xyz.todo ?t text: ?x[s])")
        );
    }

    #[test]
    fn it_takes_the_labelled_parts_a_pattern_does_not_name() {
        assert_eq!(
            rewrite(
                "(add (todo list: list:home text: \"x\"))",
                "(?command (?concept ... ?fields))",
                "(?command.domain _ ... ?fields)"
            )
            .as_deref(),
            Some("(?command.domain[s] _ list: list:home text: \"x\")")
        );
        assert_eq!(
            rewrite("(todo ?t colour: ?c)", "(todo ?t text: ?x)", "x"),
            None
        );
    }

    /// A definition runs both ways: the template taken off what a call
    /// expanded to gives what the pattern's variables took, and the
    /// pattern filled with them is the call. So what a call was need
    /// not be kept beside what it became, only which definition it was.
    #[test]
    fn it_gives_back_a_call_by_running_its_definition_backwards() {
        for (call, pattern, template) in [
            (
                "(form (all (a ?x) (b ?y)) (c ?x) (d ?y))",
                "(form (all ... ?head) ... ?premise)",
                "(rule (all ... (report ?head)) ... ?premise)",
            ),
            (
                "(task ?mine title: \"Buy milk\")",
                "(task ?t title: ?x)",
                "(xyz.todo ?t text: (:last (:text ?x)))",
            ),
            (
                "(add (todo list: list:home text: \"x\"))",
                "(?command (?concept ... ?fields))",
                "(command ?command about: ?concept ... ?fields)",
            ),
        ] {
            let (call, pattern, template) = (one(call), one(pattern), one(template));
            let became = fill(
                &template,
                &matches(&call, &pattern, Bindings::new()).unwrap(),
                "s",
            )
            .unwrap();
            let took = matches(&became, &template, Bindings::new()).unwrap();
            assert_eq!(fill(&pattern, &took, "s").unwrap(), call, "{became}");
        }
    }

    /// What does not come back: a named part the call left out. The
    /// template names it with a variable of its own, and run backwards
    /// that variable stands where nothing was written.
    #[test]
    fn it_gives_back_a_part_the_call_left_out_as_the_templates_own_variable() {
        let (call, pattern, template) = (
            one("(task ?mine)"),
            one("(task ?t title: ?x)"),
            one("(xyz.todo ?t text: (:last (:text ?x)))"),
        );
        let became = fill(
            &template,
            &matches(&call, &pattern, Bindings::new()).unwrap(),
            "s",
        )
        .unwrap();
        let took = matches(&became, &template, Bindings::new()).unwrap();
        assert_eq!(
            fill(&pattern, &took, "s").unwrap().to_string(),
            "(task ?mine title: ?x[s])"
        );
    }

    #[test]
    fn it_refuses_a_label_the_template_and_the_rest_both_say() {
        let bindings = matches(
            &one("(add (todo state: :done text: \"x\"))"),
            &one("(?command (?concept ... ?fields))"),
            Bindings::new(),
        )
        .unwrap();
        assert!(matches!(
            fill(
                &one("(xyz.todo _ state: :open ... ?fields)"),
                &bindings,
                "s"
            ),
            Err(Error::Refused(_))
        ));
    }

    /// A named part of a pattern that is not a variable has to be
    /// there and be what it says: `(f ?x state: :done)` does not match
    /// `(f a)`. A variable under a parameter name may be left out.
    #[test]
    fn it_matches_a_labelled_literal_only_where_it_is_written() {
        let pattern = one("(f ?x state: :done)");
        assert!(matches(&one("(f a)"), &pattern, Bindings::new()).is_none());
        assert!(matches(&one("(f a state: :open)"), &pattern, Bindings::new()).is_none());
        assert!(matches(&one("(f a state: :done)"), &pattern, Bindings::new()).is_some());
        assert!(matches(&one("(f a)"), &one("(f ?x state: ?s)"), Bindings::new()).is_some());
        assert!(matches(&one("(f a)"), &one("(f ?x state: _)"), Bindings::new()).is_some());
    }

    /// A repeat fills its template once for each of what its repeating
    /// variables took, and they took as many each: two of other lengths
    /// are refused, and so is a repeat with nothing repeating in it.
    #[test]
    fn it_refuses_a_repeat_whose_parts_disagree_or_that_repeats_nothing() {
        let bindings = matches(
            &one("(f (a 1 2 3) (b 4 5))"),
            &one("(f (a ... ?xs) (b ... ?ys))"),
            Bindings::new(),
        )
        .unwrap();
        assert!(matches!(
            fill(&one("(g ... (pair ?xs ?ys))"), &bindings, "s"),
            Err(Error::Refused(why)) if why.contains("as many")
        ));
        assert!(matches!(
            fill(&one("(g ... (one ?z))"), &bindings, "s"),
            Err(Error::Refused(why)) if why.contains("nothing")
        ));
        assert_eq!(
            fill(&one("(g ... (pair ?xs ?xs))"), &bindings, "s")
                .unwrap()
                .to_string(),
            "(g (pair 1 1) (pair 2 2) (pair 3 3))"
        );
    }

    /// A template's `#{... ?r}` is the set of what `?r` took, and so is
    /// `#{?a ... ?r}`. A set says the same in any order: what is filled
    /// in two orders is one tree.
    #[test]
    fn it_splices_a_rest_into_a_set() {
        let one = rewrite("(f c a b)", "(f ... ?r)", "#{... ?r}");
        let other = rewrite("(f a b c)", "(f ... ?r)", "#{... ?r}");
        assert_eq!(one, other);
        assert_eq!(one.as_deref(), Some("#{a b c}"));
        assert_eq!(
            rewrite("(f b a)", "(f ?a ... ?r)", "#{?a ... ?r}").as_deref(),
            Some("#{a b}")
        );
        // A member said twice is one member, and no member is `#{}`.
        assert_eq!(
            rewrite("(f a a)", "(f ... ?r)", "#{... ?r}").as_deref(),
            Some("#{a}")
        );
        assert_eq!(
            rewrite("(f)", "(f ... ?r)", "#{... ?r}").as_deref(),
            Some("#{}")
        );
    }

    /// A pattern's `#{... ?r}` takes every member of a set, none
    /// included, and matches nothing but a set.
    #[test]
    fn it_takes_every_member_of_a_set() {
        assert_eq!(
            rewrite("(f #{b a})", "(f #{... ?r})", "(g ... ?r)").as_deref(),
            Some("(g a b)")
        );
        assert_eq!(
            rewrite("(f #{})", "(f #{... ?r})", "(g ... ?r)").as_deref(),
            Some("(g)")
        );
        assert_eq!(rewrite("(f [a b])", "(f #{... ?r})", "x"), None);
        assert_eq!(rewrite("(f {:a b})", "(f #{... ?r})", "x"), None);
    }

    /// Two patterns of a set take two members: `#{?p ?q}` binds two
    /// different members, never the first twice, and a set of one
    /// member does not match it.
    #[test]
    fn it_takes_a_member_of_its_own_for_each_pattern_of_a_set() {
        assert_eq!(
            rewrite("(f #{b a})", "(f #{?p ?q})", "(g ?p ?q)").as_deref(),
            Some("(g a b)")
        );
        assert_eq!(rewrite("(f #{a})", "(f #{?p ?q})", "x"), None);
        assert_eq!(rewrite("(f #{a b c})", "(f #{?p ?q})", "x"), None);
        // A pattern that says what a member is takes that one, wherever
        // it is written.
        assert_eq!(
            rewrite(
                "(f #{(retract y) (assert x)})",
                "(f #{(assert ?a) ?other})",
                "(g ?a ?other)"
            )
            .as_deref(),
            Some("(g x (retract y))")
        );
        assert_eq!(
            rewrite("(f #{2 1})", "(f #{1 2})", "ok").as_deref(),
            Some("ok")
        );
    }

    /// A key a map leaves out, or a named part a call leaves out,
    /// matches a set or a list that is a rest alone, as the empty one:
    /// one definition takes `(do {:effect …})` and `(do {:effect …
    /// :when …})`. Anything else under it has to be there.
    #[test]
    fn it_matches_a_key_left_out_as_the_empty_set() {
        let template = "(rule (all ... ?e) ... ?w)";
        for pattern in [
            "(do {:effect #{... ?e} :when #{... ?w}})",
            "(do effect: #{... ?e} when: #{... ?w})",
            "(do effect: #{... ?e} when: [... ?w])",
        ] {
            assert_eq!(
                rewrite("(do {:effect #{x}})", pattern, template).as_deref(),
                Some("(rule (all x))"),
                "{pattern}"
            );
        }
        for pattern in [
            "(do {:effect #{... ?e} :when #{... ?w}})",
            "(do effect: #{... ?e} when: #{... ?w})",
        ] {
            assert_eq!(
                rewrite("(do {:effect #{x} :when #{p}})", pattern, template).as_deref(),
                Some("(rule (all x) p)"),
                "{pattern}"
            );
        }
        assert_eq!(
            rewrite(
                "(m 1 {:a 1})",
                "(m ?x {:a ?a :b #{... ?b}})",
                "(n ?a ... ?b)"
            )
            .as_deref(),
            Some("(n 1)")
        );
        assert_eq!(
            rewrite("(do {:effect #{x}})", "(do effect: ?e when: #{p})", "x"),
            None
        );
        assert_eq!(rewrite("(m {:a 1})", "(m {:a ?a :b #{p}})", "x"), None);
    }

    /// A member named as a type word, `:text`, is the keyword it is
    /// written as wherever a template puts it, by a rest or by a key a
    /// variable took, and so is no keyed collection's key type, the bare
    /// word `{text entity}`, which a rest does not take.
    #[test]
    fn it_keeps_a_member_named_as_a_type_word_apart_from_a_key_type() {
        for word in ["text", "entity", "boolean", "keyword", "any", "natural64"] {
            assert_eq!(
                rewrite(
                    &format!("(m 1 {{:{word} 1 :b 2}})"),
                    "(m ?x {:b ?b ... ?r})",
                    "[{... ?r}]"
                ),
                Some(format!("[{{:{word} 1}}]")),
                "{word}"
            );
            assert_eq!(
                rewrite(&format!("(m {{:{word} 1}})"), "(m {... ?r})", "[{... ?r}]"),
                Some(format!("[{{:{word} 1}}]")),
                "{word}"
            );
            assert_eq!(
                rewrite(&format!("(m :{word} 1)"), "(m ?k ?v)", "[{?k ?v}]"),
                Some(format!("[{{:{word} 1}}]")),
                "{word}"
            );
            assert_eq!(
                rewrite(&format!("(m {{{word} entity}})"), "(m {... ?r})", "x"),
                None,
                "{word}"
            );
        }
        assert_eq!(
            rewrite("(m {text entity})", "(m ?type)", "[?type]").as_deref(),
            Some("[{text entity}]")
        );
    }

    /// A map's `... ?rest` takes the entries the pattern does not name,
    /// in a map and in a call written as one, and a template's map or
    /// call is given them back. A key a template fills with a label is
    /// the key it is written as.
    #[test]
    fn it_carries_the_entries_a_map_pattern_does_not_name() {
        assert_eq!(
            rewrite(
                "(do {:effect #{x} :name :y :doc \"d\"})",
                "(do {:effect ?e ... ?rest})",
                "(out {:effect ?e :when #{} ... ?rest})"
            )
            .as_deref(),
            Some("(out doc: \"d\" effect: #{x} name: :y when: #{})")
        );
        assert_eq!(
            rewrite(
                "(do {:effect #{x} :name :y})",
                "(do effect: ?e ... ?rest)",
                "(m 1 {:z 1 ... ?rest})"
            )
            .as_deref(),
            Some("(m 1 {:z 1 :name :y})")
        );
        assert_eq!(
            rewrite(
                "(m 1 {:a 1 :b 2})",
                "(m ?x {:a ?a ... ?r})",
                "(n {:z ?a ... ?r} ?x)"
            )
            .as_deref(),
            Some("(n {:z 1 :b 2} 1)")
        );
        assert_eq!(
            rewrite("(m :name 1)", "(m ?k ?v)", "(n {?k ?v})").as_deref(),
            Some("(n name: 1)")
        );
        // A key the template writes and the rest brings is refused.
        let bindings = matches(
            &one("(m {:a 1 :b 2})"),
            &one("(m {:a ?a ... ?r})"),
            Bindings::new(),
        )
        .unwrap();
        assert!(matches!(
            fill(&one("(n 0 {:b 3 ... ?r})"), &bindings, "s"),
            Err(Error::Refused(why)) if why.contains("twice")
        ));
    }

    /// `... {?key ?value}` in a run takes the keyword–value pairs that
    /// stand there, as many as there are, and stops at the first part
    /// that is no keyword, which the rest after it takes: an attribute
    /// written after a head is told from a premise. A template's run or
    /// map gives them back, a map as its keys.
    #[test]
    fn it_takes_the_attributes_after_a_head_as_a_run_of_entries() {
        let pattern = "(assert ?head ... {?key ?value} ... ?premise)";
        assert_eq!(
            rewrite(
                "(assert (?i :a 1) :name :x/y :doc \"d\" (p ?i) (q ?i))",
                pattern,
                "(out {:when #{... ?premise} :head ?head ... {?key ?value}})"
            )
            .as_deref(),
            Some("(out doc: \"d\" head: (?i :a 1) name: :x/y when: #{(p ?i) (q ?i)})")
        );
        // None of either, and a run given back.
        assert_eq!(
            rewrite(
                "(assert (?i :a 1))",
                pattern,
                "(out ?head ... {?key ?value} ... ?premise)"
            )
            .as_deref(),
            Some("(out (?i :a 1))")
        );
        assert_eq!(
            rewrite(
                "(assert (?i :a 1) :name :x/y (p ?i))",
                pattern,
                "(out ?head ... {?key ?value} ... ?premise)"
            )
            .as_deref(),
            Some("(out (?i :a 1) :name :x/y (p ?i))")
        );
        // A keyword with no value after it is no attribute: the rest
        // takes it, as it takes anything that is no keyword.
        assert_eq!(
            rewrite(
                "(assert (?i :a 1) :name)",
                pattern,
                "(out [... ?key] [... ?premise])"
            )
            .as_deref(),
            Some("(out [] [:name])")
        );
        assert_eq!(
            rewrite(
                "(assert (?i :a 1) \"x\" :name :y)",
                pattern,
                "(out [... ?key] [... ?premise])"
            )
            .as_deref(),
            Some("(out [] [\"x\" :name :y])")
        );
    }

    /// In [`Order::Written`] a set's members are tried in the order
    /// they stand, and a template's set holds its members in the order
    /// it is filled, each once; [`Order::Ranked`] puts both in the
    /// order a stored set is kept in.
    #[test]
    fn it_keeps_a_set_as_written_in_written_order() {
        let written = |tree: &str, pattern: &str, template: &str| {
            let bindings =
                matches_in(&one(tree), &one(pattern), Bindings::new(), Order::Written).unwrap();
            fill_in(&one(template), &bindings, "s", Order::Written)
                .unwrap()
                .to_string()
        };
        assert_eq!(
            written("(f c a b a)", "(f ... ?r)", "#{... ?r}"),
            "#{c a b}"
        );
        assert_eq!(
            rewrite("(f c a b a)", "(f ... ?r)", "#{... ?r}").as_deref(),
            Some("#{a b c}")
        );
        assert_eq!(
            written(
                "(f #{(p 2) (unless (q 1)) (p 1)})",
                "(f #{(unless ... ?u) ... ?w})",
                "(g #{... ?w} #{... ?u})"
            ),
            "(g #{(p 2) (p 1)} #{(q 1)})"
        );
    }

    /// A run of a template may splice more than one rest.
    #[test]
    fn it_splices_more_than_one_rest_into_a_run() {
        assert_eq!(
            rewrite(
                "(f #{a b} #{c})",
                "(f #{... ?x} #{... ?y})",
                "(all ... (assert ?x) ... (retract ?y))"
            )
            .as_deref(),
            Some("(all (assert a) (assert b) (retract c))")
        );
        assert_eq!(
            rewrite(
                "(f [a] [])",
                "(f [... ?x] [... ?y])",
                "[0 ... ?x 1 ... ?y 2]"
            )
            .as_deref(),
            Some("[0 a 1 2]")
        );
    }
}
