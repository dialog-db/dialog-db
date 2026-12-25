//! Patterns and templates: taking a tree apart and building one.
//!
//! A pattern is a tree with variables in it. Matching binds each
//! variable to the part of a tree that stands where it stands. A
//! template is filled from those bindings.

use std::borrow::{Borrow, Cow};
use std::collections::BTreeMap;

use dialog_corpus::Value;

use crate::Error;
use crate::syntax::{Parameters, Syntax};

// The driver of the rules about syntax is its one caller, and is not built
// without the repository.
pub mod collected;
#[cfg_attr(not(feature = "repository"), allow(dead_code))]
pub mod every;
pub(crate) mod optional;
pub(crate) mod parts;

/// What a pattern's variable took.
///
/// A match borrows what it binds from the tree matched, `'t`: nothing a
/// variable takes is copied until a template is filled with it. A
/// binding made of a tree that does not outlive it owns the tree
/// ([`Binding::into_owned`]).
#[derive(Clone, Debug, PartialEq)]
pub enum Binding<'t> {
    /// One tree.
    One(Cow<'t, Syntax>),
    /// The trees a repeated part took, in order.
    Many(Vec<Cow<'t, Syntax>>),
    /// The members of a set a variable alone took, `#{... ?rest}`: one
    /// set, as they stand in the tree. A set has no order, so where
    /// they are written in one, a list or the parts of a call, they are
    /// put in the order a stored set keeps them in ([`rank`]) then.
    Set(Vec<Cow<'t, Syntax>>),
    /// The named parts a `... ?rest` took. The parts with no parameter name
    /// it took are [`Binding::Many`] under its name, and these are kept
    /// beside them, under a key of their own.
    Row(BTreeMap<String, Cow<'t, Syntax>>),
    /// Nothing: the variable stands under `(option …)`, and the tree
    /// leaves the key out. It is no tree, so the variable written in
    /// another place of the pattern does not fit there.
    Nothing,
}

impl Binding<'_> {
    /// The binding owning what it took, each tree it borrowed copied:
    /// what outlives the tree matched.
    pub fn into_owned(self) -> Binding<'static> {
        let owned = |tree: Cow<'_, Syntax>| Cow::Owned(tree.into_owned());
        match self {
            Binding::One(tree) => Binding::One(owned(tree)),
            Binding::Many(trees) => Binding::Many(trees.into_iter().map(owned).collect()),
            Binding::Set(trees) => Binding::Set(trees.into_iter().map(owned).collect()),
            Binding::Row(row) => Binding::Row(
                row.into_iter()
                    .map(|(label, tree)| (label, owned(tree)))
                    .collect(),
            ),
            Binding::Nothing => Binding::Nothing,
        }
    }
}

/// The symbol that stands before what takes the parts not named. The
/// reader gives it and the form after it as one node, `(... form)`
/// ([`crate::Form::rest`]), wherever they are written: it is what a
/// pattern is matched by and a template filled by here ([`rest_of`]),
/// and what every other stage reads. Among a map's entries it is a key,
/// and what it applies to its value.
pub const REST: &str = "...";

/// The form `...` applies to, where `part` is `... form`, the one node
/// the reader gives for the two.
pub(crate) fn rest_of(part: &Syntax) -> Option<&Syntax> {
    match part {
        Syntax::Application(operator, operand) if dots(operator) && operand.terms.is_empty() => {
            match operand.items.as_slice() {
                [form] => Some(form),
                _ => None,
            }
        }
        _ => None,
    }
}

/// `... form` as the one node it is read as ([`rest_of`]).
pub(crate) fn rest(form: Syntax) -> Syntax {
    Syntax::Application(
        Box::new(Syntax::Reference(REST.into())),
        Parameters {
            items: vec![form],
            ..Parameters::default()
        },
    )
}

/// What the named parts a `... ?name` took are kept under: a key no
/// variable has, since the name holds the parts with no parameter name.
pub(crate) fn row_key(name: &str) -> String {
    format!("{REST}{name}")
}

/// A run of parts as a pattern and a template read it.
struct Run<'a, P = Syntax> {
    /// The parts before the first `... form`.
    before: &'a [P],
    /// The form of that `... form`, which each part not named has to
    /// match.
    rest: Option<&'a Syntax>,
    /// The parts after that.
    after: &'a [P],
}

/// `parts` as a run, burning one for each part it looks at for `...`
/// ([`burn`]): `None` where the budget ran out.
fn split<P: Borrow<Syntax>>(parts: &[P]) -> Option<Run<'_, P>> {
    for (at, part) in parts.iter().enumerate() {
        if !burn(1) {
            return None;
        }
        if let Some(rest) = rest_of(part.borrow()) {
            return Some(Run {
                before: &parts[..at],
                rest: Some(rest),
                after: &parts[at + 1..],
            });
        }
    }
    Some(Run {
        before: parts,
        rest: None,
        after: &[],
    })
}

/// What each variable of a pattern took.
pub type Bindings<'t> = BTreeMap<String, Binding<'t>>;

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

fn bind<'t>(mut bindings: Bindings<'t>, name: &str, binding: Binding<'t>) -> Option<Bindings<'t>> {
    // The name is looked up among those bound, and copied in where it is
    // new.
    if !burn(COPY + name.len()) {
        return None;
    }
    match bindings.get(name) {
        // A variable bound again is compared with what it holds.
        Some(bound) => same_binding(bound, &binding)?.then_some(bindings),
        None => {
            bindings.insert(name.to_string(), binding);
            Some(bindings)
        }
    }
}

/// What a run of patterns binds against a run of trees. `... p` takes
/// any number of trees, each matching `p`, and every variable in `p`
/// takes them all.
fn run<'t>(
    given: &'t [Syntax],
    wanted: &[Syntax],
    mut bindings: Bindings<'t>,
    order: Order,
) -> Option<Bindings<'t>> {
    let Run {
        before,
        rest,
        after,
    } = split(wanted)?;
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
    if let Some(entry) = entry(repeated)? {
        return entries(given, before, entry, after, bindings, order);
    }
    if given.len() < before.len() + after.len() {
        return None;
    }
    let tail = given.len() - after.len();
    bindings = repeat(given[before.len()..tail].iter(), repeated, bindings, order)?;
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
/// run repeats. `None` where the budget ran out looking ([`burn`]).
fn entry(repeated: &Syntax) -> Option<Option<(&Syntax, &Syntax)>> {
    Some(match repeated {
        Syntax::Map(entries) if !is_set(repeated)? => match entries.as_slice() {
            [(key, value)] if !dots(key) => Some((key, value)),
            _ => None,
        },
        _ => None,
    })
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
fn entries<'t>(
    given: &'t [Syntax],
    before: &[Syntax],
    (key, value): (&Syntax, &Syntax),
    after: &[Syntax],
    mut bindings: Bindings<'t>,
    order: Order,
) -> Option<Bindings<'t>> {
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
        if !burn(1) {
            return None;
        }
        if rest_of(&after[at]).is_none() {
            needed += 1;
        }
        at += 1;
    }
    // The pattern's pair is copied; the keyed parts are read two at a
    // time where they stand.
    if !(burn_copy(key) && burn_copy(value)) {
        return None;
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
    bindings = gather(
        given[from..at].as_chunks::<2>().0.iter(),
        PairOf(&pair),
        bindings,
        // A pair matches as the list of its two parts.
        |parts| match burn(1) {
            true => run(parts, &pair, Bindings::new(), order),
            false => None,
        },
    )?;
    run(&given[at..], after, bindings, order)
}

/// What a repeat's variables are read from: the pattern repeated, or the
/// key and the value of a run of entries, read as the list of the two.
trait Repeated {
    /// Burn what walking it takes ([`burn_bulk`]).
    fn walked(&self) -> bool;
    /// Its variables ([`Syntax::variables`]).
    fn names(&self) -> Vec<String>;
}

impl Repeated for &Syntax {
    fn walked(&self) -> bool {
        burn_bulk(self)
    }

    fn names(&self) -> Vec<String> {
        let mut names = Vec::new();
        self.variables(&mut names);
        names
    }
}

/// The key and the value of a run of entries, as the list of the two.
struct PairOf<'a>(&'a [Syntax; 2]);

impl Repeated for PairOf<'_> {
    fn walked(&self) -> bool {
        // The list is a part, and holds the two.
        burn_with(|left| {
            1usize
                .saturating_add(bulk_upto(&self.0[0], left))
                .saturating_add(bulk_upto(&self.0[1], left))
        })
    }

    fn names(&self) -> Vec<String> {
        let mut names = Vec::new();
        self.0.iter().for_each(|part| part.variables(&mut names));
        names
    }
}

/// What `... repeated` binds against `items`: each item matches
/// `repeated` on its own, and every variable in it takes, in order, what
/// it took of each. None of them is a repeat with no items.
fn repeat<'t>(
    items: impl Iterator<Item = &'t Syntax>,
    repeated: &Syntax,
    bindings: Bindings<'t>,
    order: Order,
) -> Option<Bindings<'t>> {
    gather(items, repeated, bindings, |item| {
        matches_in(item, repeated, Bindings::new(), order)
    })
}

/// [`repeat`] of items that `each` matches: every variable of `repeated`
/// takes, in order, what `each` bound it to of each item.
fn gather<'t, I>(
    items: impl Iterator<Item = I>,
    repeated: impl Repeated,
    mut bindings: Bindings<'t>,
    each: impl Fn(I) -> Option<Bindings<'t>>,
) -> Option<Bindings<'t>> {
    // Its variables are read from the whole pattern.
    if !repeated.walked() {
        return None;
    }
    // A variable written twice in the pattern is one variable, and
    // takes what it took of each item once.
    let mut names = repeated.names();
    names.sort();
    names.dedup();
    let mut columns: BTreeMap<&str, Vec<Cow<'t, Syntax>>> = names
        .iter()
        .map(|name| (name.as_str(), Vec::new()))
        .collect();
    for item in items {
        let one = each(item)?;
        // What each item bound is put into the columns.
        for name in &names {
            if !burn(1 + name.len()) {
                return None;
            }
            let Some(Binding::One(taken)) = one.get(name) else {
                return None;
            };
            if !burn_held(taken) {
                return None;
            }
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
/// Looking and copying burn budget ([`burn`]): `None` where it ran out.
pub(crate) fn members(tree: &Syntax) -> Option<Vec<Syntax>> {
    let read = members_of(tree)?;
    let mut members = Vec::with_capacity(read.len());
    for member in read {
        if !burn_copy(member) {
            return None;
        }
        members.push(member.clone());
    }
    Some(members)
}

/// The members of `tree` as [`members`] gives them, read where they
/// are: none is copied, and each burns one.
pub(crate) fn members_of(tree: &Syntax) -> Option<Vec<&Syntax>> {
    if crate::select::is_empty_set(tree) {
        return Some(Vec::new());
    }
    match tree {
        Syntax::Map(entries) if is_set(tree)? => {
            if !burn(entries.len()) {
                return None;
            }
            Some(entries.iter().map(|(_, member)| member).collect())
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

/// The members `taken` of a set in the order a stored set keeps them in
/// ([`rank`]): the same however the set was written. `None` where the
/// budget ran out ([`burn`]).
fn in_order<'a>(taken: &'a [Cow<'_, Syntax>]) -> Option<Vec<&'a Syntax>> {
    let mut members: Vec<&Syntax> = taken.iter().map(|member| &**member).collect();
    if members.len() > 1 {
        if !burn_ranking(members.iter().copied()) {
            return None;
        }
        members.sort_by_cached_key(|member| rank(member));
    }
    Some(members)
}

/// Burn what ranking `trees` and sorting them by their ranks walks: each
/// tree twice, to rank it and to compare it, once for each halving of
/// how many there are. `false` where the budget ran out ([`burn`]).
fn burn_ranking<'a>(trees: impl Iterator<Item = &'a Syntax> + Clone) -> bool {
    let halvings = (usize::BITS - trees.clone().count().leading_zeros()) as usize;
    trees
        .into_iter()
        .all(|tree| burn_with(|left| bulk_upto(tree, left).saturating_mul(2 + halvings)))
}

/// The set of `members`, each once, in their order ([`rank`]): a set
/// says the same in any order, so two sets of one membership are one
/// tree. With no member it is the empty set, `#{}`. `None` where the
/// budget ran out ([`burn`]).
pub(crate) fn set(members: Vec<Syntax>) -> Option<Syntax> {
    if !burn_ranking(members.iter()) {
        return None;
    }
    let mut ranked: Vec<((bool, Vec<u8>), Syntax)> = members
        .into_iter()
        .map(|member| (rank(&member), member))
        .collect();
    ranked.sort_by(|a, b| a.0.cmp(&b.0));
    // Neighbours of one rank are compared, each pair once.
    let mut kept: Vec<((bool, Vec<u8>), Syntax)> = Vec::with_capacity(ranked.len());
    for member in ranked {
        if let Some(last) = kept.last()
            && last.0 == member.0
            && same(&last.1, &member.1)?
        {
            continue;
        }
        kept.push(member);
    }
    if kept.is_empty() {
        return Some(crate::select::empty_set());
    }
    Some(Syntax::Map(
        kept.into_iter()
            .map(|(_, member)| (Syntax::Reference(String::new()), member))
            .collect(),
    ))
}

/// What a set of patterns binds against a set of trees: the set is
/// parted. A pattern written alone holds exactly one member, `... p`
/// every member that fits `p`, and a member is in one part only, the
/// most specific it fits ([`parts::parts`]). A member that fits no part
/// means no match, so `#{?m}` is a set of one and `#{}` the empty set;
/// `... ?others` and `... _` let every other member through.
///
/// Whether a member fits a part is asked of the two alone: a variable
/// of the part takes any tree there, one written twice the same tree
/// both times. What is bound already is compared once the set is
/// parted, and never moves a member to another part. Neither the order
/// the parts are written in nor the order of the members changes which
/// part a member is in, and neither changes which members a run holds.
/// They are bound as they stand, in no order of their own: what a
/// variable alone took is a set ([`Binding::Set`]), and what a pattern's
/// variables took is written back into sets and maps alone
/// ([`collected`]).
///
/// A set pattern two of whose parts can hold one member, with neither
/// the more specific, matches nothing: it is refused where a rule is
/// defined ([`parts::check`]).
fn among<'t>(
    mut given: Vec<&'t Syntax>,
    wanted: &[&Syntax],
    mut bindings: Bindings<'t>,
    order: Order,
) -> Option<Bindings<'t>> {
    // The patterns are read for their parts, each beside every other.
    if !burn(wanted.len() + given.len()) {
        return None;
    }
    if wanted.len() > 1
        && !wanted
            .iter()
            .all(|part| burn_with(|left| bulk_upto(part, left).saturating_mul(wanted.len())))
    {
        return None;
    }
    let parts = parts::parts(wanted).ok()?;
    if order == Order::Ranked {
        if !burn_ranking(given.iter().copied()) {
            return None;
        }
        given.sort_by_cached_key(|member| rank(member));
    }
    let mut held: Vec<Vec<&'t Syntax>> = parts.iter().map(|_| Vec::new()).collect();
    'members: for member in given {
        for (part, held) in parts.iter().zip(held.iter_mut()) {
            if !burn(1) {
                return None;
            }
            if matches_in(member, part.pattern, Bindings::new(), order).is_some() {
                held.push(member);
                continue 'members;
            }
            if exhausted() {
                return None;
            }
        }
        // A member no part holds.
        return None;
    }
    for (part, held) in parts.iter().zip(held) {
        bindings = match part.run {
            true => match part.pattern {
                Syntax::Variable(name) => {
                    let members: Vec<_> = held.into_iter().map(Cow::Borrowed).collect();
                    if !members.iter().all(burn_held) {
                        return None;
                    }
                    bind(bindings, name, Binding::Set(members))?
                }
                pattern => repeat(held.into_iter(), pattern, bindings, order)?,
            },
            false => {
                let [member] = held.as_slice() else {
                    return None;
                };
                matches_in(member, part.pattern, bindings, order)?
            }
        };
    }
    Some(bindings)
}

thread_local! {
    /// The budget the bounded run under way has left ([`bounded`]); `None`
    /// where no run is bounded.
    static BUDGET: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    /// Whether the bounded run under way ran out of budget.
    static SPENT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether the bounded run under way was given less than its own
    /// limit, what an outer bound had left: running out is then the outer
    /// bound's, not the run's.
    static CUT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether the bound of the run under way was cut short by an outer
/// one ([`bounded`]): where it ran out, it is the outer bound, the
/// document's, that it went past.
pub(crate) fn cut() -> bool {
    CUT.with(std::cell::Cell::get)
}

/// Burn `cost` budget, at least one, from the bounded run under way:
/// `false` where it has less left. The run has then run out
/// ([`exhausted`]), and every burn after fails, so every loop and every
/// recursion that burns gives up at once, `None` all the way out. Outside
/// a bounded run it burns nothing and holds.
pub(crate) fn burn(cost: usize) -> bool {
    BUDGET.with(|budget| match budget.get() {
        None => true,
        Some(left) if left >= cost.max(1) => {
            budget.set(Some(left - cost.max(1)));
            true
        }
        Some(_) => {
            budget.set(Some(0));
            SPENT.with(|spent| spent.set(true));
            false
        }
    })
}

/// Burn what `cost` says, given the budget left: it may stop counting
/// past that, since more than is left fails all the same. Outside a
/// bounded run it is not asked, and the burn holds.
pub(crate) fn burn_with(cost: impl FnOnce(usize) -> usize) -> bool {
    match BUDGET.with(std::cell::Cell::get) {
        None => true,
        Some(left) => burn(cost(left)),
    }
}

/// How much more copying a part burns than walking it: a copy allocates
/// what a walk only reads.
const COPY: usize = 8;

/// Burn what walking `tree` takes, its bulk ([`bulk_upto`]).
pub(crate) fn burn_bulk(tree: &Syntax) -> bool {
    burn_with(|left| bulk_upto(tree, left))
}

/// Burn what copying `tree` takes: [`COPY`] for each of its parts, each
/// one allocated, and one for each byte of its leaves ([`weigh`]).
pub(crate) fn burn_copy(tree: &Syntax) -> bool {
    burn_with(|left| weigh(tree, COPY, left))
}

/// What copying `tree` burns ([`burn_copy`]), counted no further than
/// past `most`.
pub(crate) fn copy_upto(tree: &Syntax, most: usize) -> usize {
    weigh(tree, COPY, most)
}

/// What copying what a binding holds of `tree` takes, counted no
/// further than past `most`: one part where the tree is borrowed from
/// the tree matched, since only where it stands is copied, and the
/// whole tree where the binding owns it ([`burn_copy`]).
// Whether the tree is borrowed is what is asked, so the `Cow` is taken.
#[allow(clippy::ptr_arg)]
fn held(tree: &Cow<'_, Syntax>, most: usize) -> usize {
    match tree {
        Cow::Borrowed(_) => COPY,
        Cow::Owned(tree) => weigh(tree, COPY, most),
    }
}

/// Burn what copying what a binding holds of `tree` takes ([`held`]).
#[allow(clippy::ptr_arg)]
pub(crate) fn burn_held(tree: &Cow<'_, Syntax>) -> bool {
    burn_with(|left| held(tree, left))
}

/// What copying or comparing `tree` walks, its bulk: one for each of its
/// parts and one for each byte of the names and constants at its leaves,
/// so a long string or name costs what walking it does. Counted no
/// further than past `most`: a tree larger than that is walked only as
/// far as it takes to know.
pub(crate) fn bulk_upto(tree: &Syntax, most: usize) -> usize {
    weigh(tree, 1, most)
}

/// What walking `tree` takes, `part` for each of its parts and one for
/// each byte of the names and constants at its leaves, counted no
/// further than past `most`.
fn weigh(tree: &Syntax, part: usize, most: usize) -> usize {
    let mut size = 0;
    let mut open = vec![tree];
    while let Some(tree) = open.pop() {
        size += part + leaf(tree);
        if size > most {
            return size;
        }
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
            Syntax::Said(form, said) => {
                open.push(form);
                open.extend(said.iter().flat_map(|said| &said.values));
            }
            Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
        }
    }
    size
}

/// How many parts `tree` has, itself among them, counted no further than
/// past `most`: a leaf is one part however long its name or constant.
/// What a walk of a form is granted by ([`crate::phase::expand::grant`]),
/// so a long string or name earns a walk no more than a short one.
pub(crate) fn parts_upto(tree: &Syntax, most: usize) -> usize {
    let mut parts = 0;
    let mut open = vec![tree];
    while let Some(tree) = open.pop() {
        parts += 1;
        if parts > most {
            return parts;
        }
        match tree {
            Syntax::Application(operator, operand) => {
                open.push(operator);
                open.extend(operand.items.iter());
                open.extend(operand.terms.values());
            }
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    open.push(key);
                    open.push(value);
                }
            }
            Syntax::Tuple(items) => open.extend(items.iter()),
            Syntax::Said(form, said) => {
                open.push(form);
                open.extend(said.iter().flat_map(|said| &said.values));
            }
            Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
        }
    }
    parts
}

/// How many bytes the names and constants at `tree`'s leaves hold,
/// labels among them, counted no further than past `most`.
pub(crate) fn bytes_upto(tree: &Syntax, most: usize) -> usize {
    weigh(tree, 0, most)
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

/// Whether `a` and `b` are one tree, as `==` says, burning one for each
/// pair of parts compared and one for each byte of the lesser leaf of
/// each pair: `None` where the budget ran out ([`burn`]).
pub(crate) fn same(a: &Syntax, b: &Syntax) -> Option<bool> {
    if BUDGET.with(std::cell::Cell::get).is_none() {
        return Some(a == b);
    }
    let mut open = vec![(a, b)];
    while let Some((a, b)) = open.pop() {
        if !burn(1 + leaf(a).min(leaf(b))) {
            return None;
        }
        let alike = match (a, b) {
            (Syntax::Application(f, x), Syntax::Application(g, y)) => {
                if x.items.len() != y.items.len() || x.terms.len() != y.terms.len() {
                    return Some(false);
                }
                open.push((f, g));
                open.extend(x.items.iter().zip(&y.items));
                for ((l, s), (m, t)) in x.terms.iter().zip(&y.terms) {
                    if !burn(1 + l.len().min(m.len())) {
                        return None;
                    }
                    if l != m {
                        return Some(false);
                    }
                    open.push((s, t));
                }
                true
            }
            (Syntax::Map(x), Syntax::Map(y)) => {
                if x.len() != y.len() {
                    return Some(false);
                }
                for ((k, v), (l, w)) in x.iter().zip(y) {
                    open.push((k, l));
                    open.push((v, w));
                }
                true
            }
            (Syntax::Tuple(x), Syntax::Tuple(y)) => {
                if x.len() != y.len() {
                    return Some(false);
                }
                open.extend(x.iter().zip(y));
                true
            }
            (Syntax::Variable(x), Syntax::Variable(y))
            | (Syntax::Reference(x), Syntax::Reference(y)) => x == y,
            (Syntax::Blank, Syntax::Blank) => true,
            (Syntax::Constant(x), Syntax::Constant(y)) => x == y,
            _ => false,
        };
        if !alike {
            return Some(false);
        }
    }
    Some(true)
}

/// Whether two bindings are one, as [`same`] compares trees.
fn same_binding(a: &Binding, b: &Binding) -> Option<bool> {
    match (a, b) {
        (Binding::One(a), Binding::One(b)) => same(a, b),
        (Binding::Many(a), Binding::Many(b)) => {
            if a.len() != b.len() {
                return Some(false);
            }
            for (a, b) in a.iter().zip(b) {
                if !same(a, b)? {
                    return Some(false);
                }
            }
            Some(true)
        }
        // Two sets are one where they hold the same members.
        (Binding::Set(a), Binding::Set(b)) => {
            if a.len() != b.len() {
                return Some(false);
            }
            let (a, b) = (in_order(a)?, in_order(b)?);
            for (a, b) in a.into_iter().zip(b) {
                if !same(a, b)? {
                    return Some(false);
                }
            }
            Some(true)
        }
        (Binding::Row(a), Binding::Row(b)) => {
            if a.len() != b.len() {
                return Some(false);
            }
            for ((l, s), (m, t)) in a.iter().zip(b) {
                if !burn(1 + l.len().min(m.len())) {
                    return None;
                }
                if l != m || !same(s, t)? {
                    return Some(false);
                }
            }
            Some(true)
        }
        (Binding::Nothing, Binding::Nothing) => Some(true),
        _ => Some(false),
    }
}

/// Whether `tree` is a set ([`crate::select::is_set`]), burning one for
/// each key it looks at: `None` where the budget ran out ([`burn`]).
fn is_set(tree: &Syntax) -> Option<bool> {
    let Syntax::Map(entries) = tree else {
        return Some(false);
    };
    if entries.is_empty() {
        return Some(false);
    }
    for (key, _) in entries {
        if !burn(1) {
            return None;
        }
        if !matches!(key, Syntax::Reference(name) if name.is_empty()) {
            return Some(false);
        }
    }
    Some(true)
}

/// Whether the bounded run under way ran out of budget: the match or the
/// fill that just gave `None` or an error gave up, and did not find that
/// its pattern does not apply.
pub(crate) fn exhausted() -> bool {
    SPENT.with(std::cell::Cell::get)
}

/// What `run` gives with no budget burnt: the prelude's own rules, whose
/// patterns and templates are fixed and whose work is the expander's,
/// never a document's or a peer's.
pub(crate) fn unbounded<T>(run: impl FnOnce() -> T) -> T {
    struct Restore(Option<usize>, bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            BUDGET.with(|budget| budget.set(self.0));
            SPENT.with(|spent| spent.set(self.1));
        }
    }
    let _restore = Restore(BUDGET.with(|budget| budget.replace(None)), exhausted());
    SPENT.with(|spent| spent.set(false));
    run()
}

/// The budget of the forms of a document judged apart ([`apart`]): what each
/// form's own base is, what each has left of it, the burst pool they
/// share, and the texts the check knows its forms and rules by, each
/// kept once and known by a small number ([`intern`]).
struct Accounts {
    base: usize,
    kept: std::collections::HashMap<u32, usize>,
    pool: usize,
    texts: std::collections::HashMap<std::sync::Arc<str>, u32>,
    /// Which check form by form these are: what an id an earlier one
    /// gave is told apart by ([`Interned`]), unique in the process.
    check: u64,
    /// Which pass of the check is under way ([`next_pass`]).
    pass: u64,
}

/// How many checks form by form the process has begun: each is numbered
/// apart, on whatever thread it runs, so a number a value kept from one
/// check is never taken for another's ([`Interned`]).
static CHECKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

thread_local! {
    /// The budget of the forms judged apart ([`apart`]); `None` where the
    /// forms of a document share the document's.
    static ACCOUNTS: std::cell::RefCell<Option<Accounts>> =
        const { std::cell::RefCell::new(None) };
}

/// What `run` gives with the forms of a document judged apart. Each walk
/// of a form ([`walk`]) burns first its grant, then a guaranteed base of
/// the form's own, `base`, and only once that is spent a burst pool of
/// `pool` every form shares, which what walks leave of their grants goes
/// to; with all spent, the form is refused. So
/// a form within its base is never starved by the others, wherever it
/// stands, a lone form has its base and the whole pool, and forms
/// refused for their budget cost their bases and the pool once. Each
/// form's base and the pool last the whole of `run`, however many times
/// it walks the forms again, and a walk taken again by the same rules is
/// given again, burning nothing. The texts forms and rules are known by
/// ([`intern`]) are kept for `run` alone, and dropped when it ends, a
/// panic included. Checking a document form by form
/// judges each form so; checking it whole bounds its forms together.
pub(crate) fn apart<T>(base: usize, pool: usize, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<Accounts>);
    impl Drop for Restore {
        fn drop(&mut self) {
            ACCOUNTS.with(|accounts| *accounts.borrow_mut() = self.0.take());
        }
    }
    let check = CHECKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    let _restore = Restore(ACCOUNTS.with(|accounts| {
        accounts.borrow_mut().replace(Accounts {
            base,
            kept: std::collections::HashMap::new(),
            pool,
            texts: std::collections::HashMap::new(),
            check,
            pass: 0,
        })
    }));
    run()
}

/// Whether the forms of the document under way are judged apart
/// ([`apart`]): a form that runs out has then spent its base and the
/// pool, not the document's budget.
pub(crate) fn judged_apart() -> bool {
    ACCOUNTS.with(|accounts| accounts.borrow().is_some())
}

/// The small number the check form by form under way knows `text` by,
/// the same for the same text and different for different ones: each
/// text is kept once a check, in a map that compares it whole, never by
/// a hash alone. `0` where no forms are judged apart.
pub(crate) fn intern(text: &str) -> u32 {
    ACCOUNTS.with(|accounts| {
        let mut accounts = accounts.borrow_mut();
        let Some(accounts) = accounts.as_mut() else {
            return 0;
        };
        if let Some(id) = accounts.texts.get(text) {
            return *id;
        }
        let id = u32::try_from(accounts.texts.len() + 1).unwrap_or(u32::MAX);
        accounts.texts.insert(std::sync::Arc::from(text), id);
        id
    })
}

/// What a form is known by among the accounts of forms judged apart
/// ([`apart`]): the number of its full text ([`intern`]).
pub(crate) fn account(key: &impl std::fmt::Display) -> u32 {
    intern(&key.to_string())
}

/// A number a value is known by in one check form by form ([`intern`]),
/// worked out once a check from the text that describes the value, and
/// kept with it: a clone keeps it, a change forgets it ([`reset`]), and
/// a check after works it out anew.
///
/// [`reset`]: Interned::reset
#[derive(Default)]
pub(crate) struct Interned(std::sync::Mutex<Option<(u64, u32)>>);

impl Interned {
    /// The number `text` gives in the check under way, worked out the
    /// first time it is asked in it; `0` where no forms are judged apart.
    pub(crate) fn get(&self, text: impl FnOnce() -> String) -> u32 {
        let check = ACCOUNTS.with(|accounts| accounts.borrow().as_ref().map(|a| a.check));
        let Some(check) = check else {
            return 0;
        };
        let mut kept = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((stamp, id)) = *kept
            && stamp == check
        {
            return id;
        }
        let id = intern(&text());
        *kept = Some((check, id));
        id
    }

    /// Forget the number, for a value that has changed.
    pub(crate) fn reset(&mut self) {
        *self
            .0
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}

impl Clone for Interned {
    fn clone(&self) -> Self {
        let kept = *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Interned(std::sync::Mutex::new(kept))
    }
}

impl std::fmt::Debug for Interned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Interned")
    }
}

/// Begin another pass of the check form by form under way ([`apart`]):
/// what a walk kept from an earlier pass gives the pool again
/// ([`Kept::hit`]).
pub(crate) fn next_pass() {
    ACCOUNTS.with(|accounts| {
        if let Some(accounts) = accounts.borrow_mut().as_mut() {
            accounts.pass += 1;
        }
    });
}

/// The pass of the check form by form under way, `0` where none is.
fn pass() -> u64 {
    ACCOUNTS.with(|accounts| accounts.borrow().as_ref().map_or(0, |a| a.pass))
}

/// Give the shared pool of the forms judged apart `budget` more.
fn credit(budget: usize) {
    ACCOUNTS.with(|accounts| {
        if let Some(accounts) = accounts.borrow_mut().as_mut() {
            accounts.pool = accounts.pool.saturating_add(budget);
        }
    });
}

/// What a walk gave, kept to be given again in a check form by form, with
/// what it left of its grant ([`walk_kept`]). A walk checked whole is
/// granted budget each time it is taken, and leaves what it does not burn
/// to the document; one given again here does no work, and leaves its
/// surplus to the shared pool as that walk would have: each time it is
/// given again in the pass it was taken in, and once in each pass after.
/// So in the first pass, while the two make the same walks, the pool a
/// check form by form has drawn on is at every point no more than the
/// budget a check of the document whole has burnt, and each form's base
/// only adds to it: where the check whole never runs out, the first pass
/// form by form never does. A later pass gives again the walks whose
/// rules in force are the same, and takes again, charged as any walk is,
/// those whose rules differ.
#[derive(Clone)]
pub(crate) struct Kept<T> {
    value: T,
    surplus: usize,
    made: u64,
    credited: u64,
}

impl<T> Kept<T> {
    /// `value`, which left `surplus` of its walk's grant, kept in the
    /// pass under way.
    pub(crate) fn new(value: T, surplus: usize) -> Self {
        let pass = pass();
        Kept {
            value,
            surplus,
            made: pass,
            credited: pass,
        }
    }

    /// The value, given again: its surplus goes to the pool, each time in
    /// the pass it was kept in, and once in each pass after.
    pub(crate) fn hit(&mut self) -> &T {
        let pass = pass();
        if self.made == pass || self.credited < pass {
            credit(self.surplus);
            self.credited = pass;
        }
        &self.value
    }
}

/// What `run` gives as one walk of the form known by `key` ([`account`]),
/// bounded by `limit` with its grant and its own allowance
/// ([`bounded_with`]). Where the forms are judged apart ([`apart`]), the
/// walk burns its grant, then the form's base, then the shared pool,
/// gives the pool what it leaves of its grant, and leaves the document's
/// budget as it was; elsewhere it burns the document's.
pub(crate) fn walk<T>(
    key: impl FnOnce() -> u32,
    limit: usize,
    grants: (usize, usize),
    run: impl FnOnce() -> T,
) -> T {
    walk_kept(key, limit, grants, run).0
}

/// [`walk`], and what the walk left of its grant where the forms are
/// judged apart: what it gives the pool each time it is given again
/// ([`Kept`]).
pub(crate) fn walk_kept<T>(
    key: impl FnOnce() -> u32,
    limit: usize,
    grants: (usize, usize),
    run: impl FnOnce() -> T,
) -> (T, usize) {
    if !judged_apart() {
        return (bounded_with(limit, grants.0, grants.1, run).0, 0);
    }
    walk_apart(key(), limit, grants, run)
}

/// [`walk`] where the forms are judged apart.
fn walk_apart<T>(
    key: u32,
    limit: usize,
    (grant, local): (usize, usize),
    run: impl FnOnce() -> T,
) -> (T, usize) {
    let (own, pool) = ACCOUNTS
        .with(|accounts| {
            accounts.borrow().as_ref().map(|accounts| {
                (
                    accounts.kept.get(&key).copied().unwrap_or(accounts.base),
                    accounts.pool,
                )
            })
        })
        .unwrap_or((0, 0));
    struct Restore<'a> {
        key: u32,
        own: usize,
        pool: usize,
        grant: usize,
        surplus: &'a mut usize,
        budget: Option<usize>,
        spent: bool,
        cut: bool,
    }
    impl Drop for Restore<'_> {
        fn drop(&mut self) {
            // What the walk burnt comes out of its grant first, then the
            // form's base, and only past them out of the pool; what it
            // leaves of its grant goes to the pool, as a walk checked
            // whole leaves it to the document.
            let left = BUDGET.with(|budget| budget.get()).unwrap_or(0);
            let given = self
                .own
                .saturating_add(self.pool)
                .saturating_add(self.grant);
            let used = given.saturating_sub(left);
            *self.surplus = self.grant.saturating_sub(used);
            let (own, pool) = if used <= self.grant {
                (self.own, self.pool.saturating_add(self.grant - used))
            } else if used - self.grant <= self.own {
                (self.own - (used - self.grant), self.pool)
            } else {
                let past = used - self.grant - self.own;
                (0, self.pool.saturating_sub(past))
            };
            ACCOUNTS.with(|accounts| {
                if let Some(accounts) = accounts.borrow_mut().as_mut() {
                    accounts.kept.insert(self.key, own);
                    accounts.pool = pool;
                }
            });
            BUDGET.with(|budget| budget.set(self.budget));
            SPENT.with(|spent| spent.set(self.spent));
            CUT.with(|cut| cut.set(self.cut));
        }
    }
    let mut surplus = 0;
    let made = {
        let _restore = Restore {
            key,
            own,
            pool,
            grant,
            surplus: &mut surplus,
            budget: BUDGET.with(|budget| budget.replace(Some(own.saturating_add(pool)))),
            spent: SPENT.with(|spent| spent.replace(false)),
            cut: cut(),
        };
        bounded_with(limit, grant, local, run).0
    };
    (made, surplus)
}

/// What `run` gives, with at most `limit` budget burnt by the patterns it
/// matches and the templates it fills, and whether it ran out.
///
/// Budget is one count of the steps the matcher and the filler take, as
/// a virtual machine meters the instructions it runs. Every step burns
/// it: each call of a match or a fill on a part of a pattern or a
/// template, each turn of every loop over parts, members, entries,
/// names or rules, and each copy or comparison of a tree. A comparison
/// burns one for each pair of parts it compares and one for each byte of
/// the lesser leaf of a pair ([`same`]); a copy burns [`COPY`] for each
/// part, each of which it allocates, and one for each byte of a name or
/// a constant at a leaf ([`burn_copy`]), so a long string costs what
/// copying it does. A set pattern of `k` members against a set of `n`
/// may try every way to take `k` of them, `n!/(n-k)!`, and each try burns
/// what it walks and copies; a map pattern burns each key it compares; a
/// part a match never reaches, past a head that does not fit, burns
/// nothing. So the time a run takes is its budget times a small constant,
/// whatever the rule and the form: measured 2026-12-20 in the dev
/// profile, each attack the reviews of #1108 found that is refused is
/// refused in 0.02 to 0.87 seconds more than its document takes to check
/// without the rule (`phase::expand::WALK_GRANT`). Out of budget, every burn
/// fails ([`burn`]), the run gives up as a match that does not apply or
/// a fill that fails, and [`exhausted`] says so, so the caller refuses
/// the form rather than take it as unmatched. The prelude's own rules
/// burn none ([`unbounded`]).
///
/// Bounds nest: inside a bounded run, a bounded `run` first adds its
/// `grant` to what the outer run has left, then may burn at most the
/// lesser of its `limit` and that, and what it burns is taken from the
/// outer run too. A check bounds the whole document, and each walk of a
/// form within it, so no walk may burn more than its own limit, and the
/// walks together no more than the document's base and a grant for each
/// walk the check makes. Matching is synchronous, so the budget is kept
/// per thread, and the outer bound is put back when `run` ends, a panic
/// included.
pub(crate) fn bounded<T>(limit: usize, grant: usize, run: impl FnOnce() -> T) -> (T, bool) {
    bounded_with(limit, grant, 0, run)
}

/// [`bounded`], with `local` more budget the run may burn that is its own:
/// it is burnt first, and what is left of it goes back to no outer run.
/// What a walk of a form is given for the bytes of its leaves, so a long
/// string can be matched and copied by its own form's walk and funds no
/// other ([`crate::phase::expand::grant`]).
pub(crate) fn bounded_with<T>(
    limit: usize,
    grant: usize,
    local: usize,
    run: impl FnOnce() -> T,
) -> (T, bool) {
    struct Restore {
        outer: Option<usize>,
        outer_spent: bool,
        outer_cut: bool,
        start: usize,
        local: usize,
    }
    impl Drop for Restore {
        fn drop(&mut self) {
            let left = BUDGET.with(|budget| budget.get()).unwrap_or(0);
            // The run's own budget is burnt first; only past it is the
            // outer run's taken.
            let used = self.start.saturating_sub(left).saturating_sub(self.local);
            BUDGET.with(|budget| budget.set(self.outer.map(|outer| outer.saturating_sub(used))));
            SPENT.with(|spent| spent.set(self.outer_spent));
            CUT.with(|cut| cut.set(self.outer_cut));
        }
    }
    // An inner run brings its grant to the outer run's budget first: each
    // walk of a form grants the document a little more, so the budget the
    // document may burn grows with the walks the check itself makes.
    let outer = BUDGET
        .with(|budget| budget.get())
        .map(|left| left.saturating_add(grant));
    let start = outer.map_or(limit, |left| limit.min(left.saturating_add(local)));
    let _restore = Restore {
        outer,
        outer_spent: exhausted(),
        outer_cut: cut(),
        start,
        local,
    };
    BUDGET.with(|budget| budget.set(Some(start)));
    SPENT.with(|spent| spent.set(false));
    CUT.with(|cut| cut.set(start < limit));
    let made = run();
    let ran_out = exhausted();
    (made, ran_out)
}

/// What a part of a pattern binds where the tree leaves it out. A part
/// written under a key has to be there, whatever it is. One written
/// `(option PATTERN)` may be left out: a variable of `PATTERN` under
/// `...` then took no member, and any other variable of it is bound to
/// nothing.
fn absent<'t>(pattern: &Syntax, bindings: Bindings<'t>, order: Order) -> Option<Bindings<'t>> {
    let (true, inner) = crate::phase::under_key(pattern) else {
        return None;
    };
    // The pattern is walked for what its runs name.
    if !burn_bulk(inner) {
        return None;
    }
    no_members(inner, bindings, order)
}

/// `bindings` with every run of `pattern`, `... p`, having taken no
/// member and every other variable of it nothing: what a part that may
/// be left out binds where it is.
fn no_members<'t>(pattern: &Syntax, bindings: Bindings<'t>, order: Order) -> Option<Bindings<'t>> {
    if let Some(repeated) = rest_of(pattern) {
        return repeat(std::iter::empty(), repeated, bindings, order);
    }
    match pattern {
        Syntax::Map(entries) if is_set(pattern)? => {
            entries
                .iter()
                .try_fold(bindings, |bindings, (_, member)| match rest_of(member) {
                    Some(Syntax::Variable(name)) => bind(bindings, name, Binding::Set(Vec::new())),
                    _ => no_members(member, bindings, order),
                })
        }
        Syntax::Tuple(items) => items
            .iter()
            .try_fold(bindings, |bindings, item| no_members(item, bindings, order)),
        Syntax::Map(entries) => entries.iter().try_fold(bindings, |bindings, (_, value)| {
            no_members(value, bindings, order)
        }),
        Syntax::Application(_, operand) => operand
            .items
            .iter()
            .chain(operand.terms.values())
            .try_fold(bindings, |bindings, item| no_members(item, bindings, order)),
        Syntax::Variable(name) => bind(bindings, name, Binding::Nothing),
        _ => Some(bindings),
    }
}

/// The pattern a part under a key is matched by where the key is
/// there: what `(option PATTERN)` wraps, or the part itself.
fn present(pattern: &Syntax) -> &Syntax {
    crate::phase::under_key(pattern).1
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
    // Each key is looked at, and its name among the type words, to say
    // whether it is a struct of field names; out of budget it is none, and
    // the match gives up at its next burn.
    if !burn(COPY.saturating_mul(entries.len())) {
        return None;
    }
    (!crate::select::is_set(fields)
        && entries
            .iter()
            .all(|(key, _)| field_name(key).is_some_and(|name| !name.is_empty())))
    .then_some((&**operator, fields))
}

/// `tree` as a call, where it is the application of one struct of field
/// names, `(do {:effect e :when w})`: the call `(do effect: e when: w)`,
/// as the reader makes of it. `tree` as it is where it is not such an
/// application, or the struct says `...`. Its entries are moved, not
/// copied, and looked over once, burning one each ([`burn`]).
fn called(tree: Syntax) -> Syntax {
    let Syntax::Application(_, operand) = &tree else {
        return tree;
    };
    let ([Syntax::Map(entries)], true) = (operand.items.as_slice(), operand.terms.is_empty())
    else {
        return tree;
    };
    if entries.is_empty()
        || !burn(COPY.saturating_mul(entries.len()))
        || crate::select::is_set(&operand.items[0])
    {
        return tree;
    }
    let mut labels = std::collections::BTreeSet::new();
    for (key, _) in entries {
        match field_name(key) {
            Some(label) if !label.is_empty() && !dots(key) && labels.insert(label) => {}
            _ => return tree,
        }
    }
    let Syntax::Application(operator, mut operand) = tree else {
        return tree;
    };
    let Some(Syntax::Map(entries)) = operand.items.pop() else {
        return Syntax::Application(operator, operand);
    };
    let mut parameters = Parameters::default();
    for (key, value) in entries {
        let label = field_name(&key).unwrap_or_default().to_string();
        parameters.terms.insert(label, value);
    }
    Syntax::Application(operator, primary(parameters))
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
/// - The named parts are one record with the part that has no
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
/// - A key or a named part the pattern writes has to be in the tree.
///   One written `(option p)` may be left out: a run of `p` then took
///   nothing, and its other variables are bound to nothing
///   ([`absent`]).
///
/// A set's members are tried in [`Order::Ranked`]; [`matches_in`] takes
/// the order.
///
/// What it binds owns its trees, so that a test may match a tree it
/// does not keep.
#[cfg(test)]
pub fn matches(
    tree: &Syntax,
    pattern: &Syntax,
    bindings: Bindings<'static>,
) -> Option<Bindings<'static>> {
    Some(
        matches_in(tree, pattern, bindings, Order::Ranked)?
            .into_iter()
            .map(|(name, binding)| (name, binding.into_owned()))
            .collect(),
    )
}

/// What `pattern` binds against `tree`, as [`matches`] says, a set's
/// members tried in `order`. A run of parts may hold a run of entries,
/// `... {?key ?value}`, which takes keyword–value pairs ([`entries`]).
pub fn matches_in<'t>(
    tree: &'t Syntax,
    pattern: &Syntax,
    bindings: Bindings<'t>,
    order: Order,
) -> Option<Bindings<'t>> {
    // Each part of the pattern a match reaches burns one, and its name or
    // constant what comparing it walks ([`bounded`]). A part it never
    // reaches, past a head that does not fit, burns nothing.
    if !burn(1 + leaf(pattern)) {
        return None;
    }
    if let Syntax::Application(operator, operand) = tree
        && (operand.items.is_empty() || (operand.items.len() == 1 && !operand.terms.is_empty()))
        && let Some((wanted, fields)) = struct_call(pattern)
    {
        // The call's named parts are the struct's entries, and the part
        // with no parameter name beside them is its `of:`, as the reader
        // reads `{:of e :is d}`.
        let bindings = matches_in(operator, wanted, bindings, order)?;
        // The call's parts are its entries, each under the key its
        // parameter name is written as; only the keys are made.
        let mut keys = Vec::with_capacity(1 + operand.terms.len());
        if !operand.items.is_empty() {
            if !burn(COPY + 2) {
                return None;
            }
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
        let entries: Vec<(&Syntax, &Syntax)> = keys.iter().zip(values).collect();
        let Syntax::Map(patterns) = fields else {
            return None;
        };
        if !burn(1) {
            return None;
        }
        return keyed(&entries, patterns, bindings, order);
    }
    match pattern {
        // What a variable takes is bound where it stands: nothing of it
        // is copied.
        Syntax::Variable(name) => bind(bindings, name, Binding::One(Cow::Borrowed(tree))),
        Syntax::Blank => Some(bindings),
        Syntax::Tuple(patterns) => match tree {
            Syntax::Tuple(items) => run(items, patterns, bindings, order),
            _ => None,
        },
        Syntax::Map(_) if is_set(pattern)? => {
            let given = members_of(tree)?;
            among(given, &members_of(pattern)?, bindings, order)
        }
        // A map is taken apart by key: the pattern's keys are what they
        // are, and each has to be a key of the tree, or match its
        // absence.
        Syntax::Map(patterns) => {
            let Syntax::Map(entries) = tree else {
                return None;
            };
            if is_set(tree)? {
                return None;
            }
            // An entry, `{?k ?b}`, is the one place a key is a variable:
            // it takes the one entry of the tree, its key and its value.
            if let ([(key @ Syntax::Variable(_), wanted)], [(given, value)]) =
                (patterns.as_slice(), entries.as_slice())
            {
                // A key is the keyword it is written as, whatever the
                // reader keeps it as.
                let bindings = match (given, key) {
                    (Syntax::Reference(label), Syntax::Variable(name))
                        if key_label(given).is_some() =>
                    {
                        let key = Cow::Owned(crate::phase::keyword(label));
                        bind(bindings, name, Binding::One(key))?
                    }
                    _ => matches_in(given, key, bindings, order)?,
                };
                return matches_in(value, wanted, bindings, order);
            }
            if !burn(entries.len()) {
                return None;
            }
            let entries: Vec<(&Syntax, &Syntax)> =
                entries.iter().map(|(key, value)| (key, value)).collect();
            keyed(&entries, patterns, bindings, order)
        }
        Syntax::Application(wanted, named) => {
            let Syntax::Application(operator, operand) = tree else {
                return None;
            };
            let bindings = matches_in(operator, wanted, bindings, order)?;
            let mut bindings = run(&operand.items, &named.items, bindings, order)?;
            // A part written under a parameter name has to be there,
            // but one written `(option p)`.
            for (label, pattern) in &named.terms {
                if !burn(1 + label.len()) {
                    return None;
                }
                match operand.terms.get(label) {
                    Some(item) => bindings = matches_in(item, present(pattern), bindings, order)?,
                    None => bindings = absent(pattern, bindings, order)?,
                }
            }
            // The first rest that is a variable or `_` takes the named
            // parts: a run of entries, `... {?key ?value}`, takes none.
            let mut taker = None;
            for part in &named.items {
                if !burn(1) {
                    return None;
                }
                if let Some(rest @ (Syntax::Variable(_) | Syntax::Blank)) = rest_of(part) {
                    taker = Some(rest);
                    break;
                }
            }
            // The parts the pattern does not name are looked for, and
            // bound where a rest takes them.
            let mut extra: BTreeMap<String, Cow<'t, Syntax>> = BTreeMap::new();
            for (label, item) in &operand.terms {
                if !burn(1 + label.len()) {
                    return None;
                }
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
                    None => return None,
                }
            }
            match taker {
                Some(Syntax::Variable(name)) => bind(bindings, &row_key(name), Binding::Row(extra)),
                _ => Some(bindings),
            }
        }
        literal => same(tree, literal)?.then_some(bindings),
    }
}

/// What `pattern` binds against `made` on top of `bindings`, as
/// [`matches_in`] says, where `made` does not outlive the match: a tree
/// made for it, what a formula gave. Each variable it binds anew owns a
/// copy of what it took; one bound before holds what it held.
pub fn matches_made<'t>(
    made: &Syntax,
    pattern: &Syntax,
    mut bindings: Bindings<'t>,
    order: Order,
) -> Option<Bindings<'t>> {
    let matched = matches_in(made, pattern, bindings.clone(), order)?;
    for (name, binding) in matched {
        bindings.entry(name).or_insert_with(|| binding.into_owned());
    }
    Some(bindings)
}

/// What a map pattern's entries, `patterns`, bind against a map's,
/// `entries`: each key the pattern names is looked for among them, and
/// `... ?rest` takes the entries it does not name ([`matches_in`]).
fn keyed<'t>(
    entries: &[(&Syntax, &'t Syntax)],
    patterns: &[(Syntax, Syntax)],
    bindings: Bindings<'t>,
    order: Order,
) -> Option<Bindings<'t>> {
    let mut rest = None;
    let mut named: Vec<&(Syntax, Syntax)> = Vec::new();
    for pair in patterns {
        if !burn(1) {
            return None;
        }
        match dots(&pair.0) {
            true => rest = rest.or(Some(&pair.1)),
            false => named.push(pair),
        }
    }
    // Each named key is looked for among the entries, and each
    // entry among the named keys, every comparison burnt.
    let mut bindings = bindings;
    for (key, pattern) in &named {
        let mut found = None;
        for (given, value) in entries.iter().copied() {
            if same(given, key)? {
                found = Some(value);
                break;
            }
        }
        bindings = match found {
            Some(value) => matches_in(value, present(pattern), bindings, order)?,
            None => absent(pattern, bindings, order)?,
        };
    }
    // `... _` lets the entries not named be.
    if rest.is_some_and(|rest| !matches!(rest, Syntax::Variable(_))) {
        return Some(bindings);
    }
    let mut extra: Vec<(&Syntax, &'t Syntax)> = Vec::new();
    for entry in entries.iter().copied() {
        if !burn(1) {
            return None;
        }
        let mut said = false;
        for (key, _) in &named {
            if same(key, entry.0)? {
                said = true;
                break;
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
                taken.insert(key_label(key)?, Cow::Borrowed(value));
            }
            bindings = bind(bindings, &row_key(name), Binding::Row(taken))?;
            Some(bindings)
        }
        _ => extra.is_empty().then_some(bindings),
    }
}

/// What a template's variables are filled with: the bindings, and what
/// each variable of the repeats being filled takes in the turn being
/// filled. A repeat's turn names its variables here, so no turn copies
/// the bindings.
struct Scope<'a> {
    bindings: &'a Bindings<'a>,
    each: BTreeMap<&'a str, &'a Syntax>,
}

/// What a variable of a template is filled with ([`Scope`]).
enum Took<'a> {
    One(&'a Syntax),
    Many(&'a [Cow<'a, Syntax>]),
    Set(&'a [Cow<'a, Syntax>]),
    Row,
}

impl<'a> Scope<'a> {
    fn of(bindings: &'a Bindings<'a>) -> Self {
        Scope {
            bindings,
            each: BTreeMap::new(),
        }
    }

    fn get(&self, name: &str) -> Option<Took<'a>> {
        if let Some(tree) = self.each.get(name) {
            return Some(Took::One(tree));
        }
        Some(match self.bindings.get(name)? {
            Binding::One(tree) => Took::One(tree),
            Binding::Many(trees) => Took::Many(trees),
            Binding::Set(trees) => Took::Set(trees),
            Binding::Row(_) => Took::Row,
            Binding::Nothing => return None,
        })
    }
}

/// Where what a repeat fills stands: among parts that have an order, a
/// list's or a call's, or in a set or among the entries of a map, which
/// have none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Placed {
    InOrder,
    Unordered,
}

/// What a fill gives up with when the budget runs out ([`burn`]): its
/// caller, seeing [`exhausted`], says what ran out and where.
fn spent() -> Error {
    Error::Refused("the budget of the rules about syntax ran out".to_string())
}

/// Burn `cost` within a fill: [`spent`] where the budget ran out.
fn burn_or_spent(burnt: bool) -> Result<(), Error> {
    match burnt {
        true => Ok(()),
        false => Err(spent()),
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
    scope: &Scope,
    fresh: &str,
    order: Order,
    placed: Placed,
) -> Result<Vec<Syntax>, Error> {
    let mut filled = Vec::new();
    for template in templates {
        burn_or_spent(burn(1))?;
        let Some(repeated) = rest_of(template) else {
            filled.push(fill_scoped(template, scope, fresh, order)?);
            continue;
        };
        match entry(repeated).ok_or_else(spent)? {
            Some(entry) => {
                for (key, value) in fill_entries(entry, scope, fresh, order, placed)? {
                    filled.push(key);
                    filled.push(value);
                }
            }
            None => fill_repeat(repeated, scope, fresh, &mut filled, order, placed)?,
        }
    }
    Ok(filled)
}

/// A run of entries, `... {?key ?value}`, filled: each key and its
/// value, in the order a pattern's run of entries took them.
fn fill_entries(
    (key, value): (&Syntax, &Syntax),
    scope: &Scope,
    fresh: &str,
    order: Order,
    placed: Placed,
) -> Result<Vec<(Syntax, Syntax)>, Error> {
    burn_or_spent(burn_copy(key) && burn_copy(value))?;
    let pair = Syntax::Tuple(vec![key.clone(), value.clone()]);
    let mut pairs = Vec::new();
    fill_repeat(&pair, scope, fresh, &mut pairs, order, placed)?;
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
/// took, onto `filled`. Each turn names what each variable takes in it
/// ([`Scope`]), so the fill is linear in what it makes.
fn fill_repeat(
    repeated: &Syntax,
    scope: &Scope,
    fresh: &str,
    filled: &mut Vec<Syntax>,
    order: Order,
    placed: Placed,
) -> Result<(), Error> {
    // Its variables are read from the whole template.
    burn_or_spent(burn_bulk(repeated))?;
    let mut names = Vec::new();
    repeated.variables(&mut names);
    let mut many: Vec<(&str, Vec<&Syntax>)> = Vec::new();
    for name in &names {
        burn_or_spent(burn(1 + name.len()))?;
        if scope.each.contains_key(name.as_str()) {
            continue;
        }
        if many.iter().any(|(held, _)| held == name) {
            continue;
        }
        let trees = match scope.bindings.get(name) {
            Some(Binding::Many(trees)) => trees.iter().map(|tree| &**tree).collect(),
            // The members of a set, written where parts have an order,
            // are written in the one every replica gives them.
            Some(Binding::Set(trees)) => match placed {
                Placed::InOrder => in_order(trees).ok_or_else(spent)?,
                Placed::Unordered => trees.iter().map(|tree| &**tree).collect(),
            },
            _ => continue,
        };
        many.push((name.as_str(), trees));
    }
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
    burn_or_spent(burn(scope.each.len()))?;
    let mut each = Scope {
        bindings: scope.bindings,
        each: scope.each.clone(),
    };
    for index in 0..count {
        for (name, trees) in &many {
            burn_or_spent(burn(1 + name.len()))?;
            each.each.insert(name, trees[index]);
        }
        filled.push(fill_scoped(repeated, &each, fresh, order)?);
    }
    Ok(())
}

/// The entries a template's `... ?rest` stands for, where `?rest` took
/// the named parts of a call or the entries of a map: each under its
/// label.
fn taken_row<'a>(
    rest: &Syntax,
    bindings: &'a Bindings<'a>,
) -> Option<&'a BTreeMap<String, Cow<'a, Syntax>>> {
    match rest {
        Syntax::Variable(name) => match bindings.get(&row_key(name)) {
            Some(Binding::Row(taken)) => Some(taken),
            _ => None,
        },
        _ => None,
    }
}

/// Refused where a run's `... ?rest` took named parts, `once: true`: a
/// list or a set holds no named part, so filling one would drop it. Only
/// a call puts them back, under their names.
fn unplaced(run: &[Syntax], bindings: &Bindings) -> Result<(), Error> {
    match rests(run)
        .filter_map(|rest| taken_row(rest, bindings))
        .find_map(|taken| taken.iter().next())
    {
        Some((label, item)) => Err(named_part(label, item)),
        None => Ok(()),
    }
}

/// The refusal of `label: item`, a part written with a name where nothing
/// takes one.
pub(crate) fn named_part(label: &str, item: &Syntax) -> Error {
    Error::Refused(format!(
        "`{label}: {item}` is a named part, and nothing here takes one: a form's parts \
         are written bare, and a record's fields as keys, `{{:{label} {item}}}`"
    ))
}

/// Every `... p` of a run: each `p`.
fn rests(parts: &[Syntax]) -> impl Iterator<Item = &Syntax> {
    parts.iter().filter_map(rest_of)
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
#[cfg(test)]
pub fn fill(template: &Syntax, bindings: &Bindings, fresh: &str) -> Result<Syntax, Error> {
    fill_in(template, bindings, fresh, Order::Ranked)
}

/// Trees seen, by their text, so that whether one was seen is found by
/// comparing it with the few of its text, not with every one: what
/// dedups a written set's members and a map's keys in time linear in
/// what they hold. Two trees that are one have one text; two of one
/// text are told apart by [`same`].
#[derive(Default)]
struct Seen {
    by_text: std::collections::HashMap<String, Vec<usize>>,
}

impl Seen {
    /// Whether `tree` is among the trees seen, each the tree `kept` gives
    /// for the index it was noted at, noting it at `at` where it is not:
    /// `None` where the budget ran out ([`burn`]).
    fn note<'k>(
        &mut self,
        tree: &Syntax,
        at: usize,
        kept: impl Fn(usize) -> &'k Syntax,
    ) -> Option<bool> {
        // Its text is written out, and hashed.
        if !burn_with(|left| bulk_upto(tree, left / 2).saturating_mul(2)) {
            return None;
        }
        let alike = self.by_text.entry(tree.to_string()).or_default();
        for other in alike.iter() {
            if same(kept(*other), tree)? {
                return Some(true);
            }
        }
        alike.push(at);
        Some(false)
    }
}

/// The set of `members` as written, each once where it is first filled:
/// [`Order::Written`]'s counterpart of [`set`]. `None` where the budget
/// ran out ([`burn`]).
fn written_set(members: Vec<Syntax>) -> Option<Syntax> {
    let mut kept: Vec<Syntax> = Vec::new();
    let mut seen = Seen::default();
    for member in members {
        if !seen.note(&member, kept.len(), |at| &kept[at])? {
            kept.push(member);
        }
    }
    if kept.is_empty() {
        return Some(crate::select::empty_set());
    }
    Some(Syntax::Map(
        kept.into_iter()
            .map(|member| (Syntax::Reference(String::new()), member))
            .collect(),
    ))
}

/// `template` filled, as [`fill`] says, a set built in `order`. A map's
/// run of entries, `... {?key ?value}` as one of its entries, is filled
/// with each key and its value: what a pattern's run of entries took.
///
/// Filling burns budget as matching does ([`bounded`]): each part of the
/// template it fills, each turn of a repeat, and what each tree it
/// copies in holds. Out of budget it gives up with an error, and
/// [`exhausted`] says so.
pub fn fill_in(
    template: &Syntax,
    bindings: &Bindings,
    fresh: &str,
    order: Order,
) -> Result<Syntax, Error> {
    fill_scoped(template, &Scope::of(bindings), fresh, order)
}

/// [`fill_in`] within `scope`: the bindings, and what each repeat being
/// filled takes in its turn.
fn fill_scoped(
    template: &Syntax,
    scope: &Scope,
    fresh: &str,
    order: Order,
) -> Result<Syntax, Error> {
    burn_or_spent(burn(1 + leaf(template)))?;
    let set = is_set(template).ok_or_else(spent)?;
    Ok(match template {
        Syntax::Variable(name) => match scope.get(name) {
            Some(Took::One(tree)) => {
                burn_or_spent(burn_copy(tree))?;
                tree.clone()
            }
            Some(Took::Many(trees)) => {
                burn_or_spent(trees.iter().all(|tree| burn_copy(tree)))?;
                Syntax::Tuple(trees.iter().map(|tree| Syntax::clone(tree)).collect())
            }
            // One set, whatever holds it.
            Some(Took::Set(trees)) => {
                burn_or_spent(trees.iter().all(|tree| burn_copy(tree)))?;
                let members = trees.iter().map(|tree| Syntax::clone(tree)).collect();
                match order {
                    Order::Ranked => set_of(members)?,
                    Order::Written => written_set(members).ok_or_else(spent)?,
                }
            }
            Some(Took::Row) | None => {
                burn_or_spent(burn(fresh.len()))?;
                Syntax::Variable(crate::syntax::tagged(name, fresh))
            }
        },
        Syntax::Tuple(items) => {
            unplaced(items, scope.bindings)?;
            Syntax::Tuple(fill_run(items, scope, fresh, order, Placed::InOrder)?)
        }
        Syntax::Map(_) if set => {
            let members = members(template).ok_or_else(spent)?;
            unplaced(&members, scope.bindings)?;
            let filled = fill_run(&members, scope, fresh, order, Placed::Unordered)?;
            match order {
                Order::Ranked => set_of(filled)?,
                Order::Written => written_set(filled).ok_or_else(spent)?,
            }
        }
        Syntax::Map(entries) => {
            let mut filled: Vec<(Syntax, Syntax)> = Vec::new();
            let mut seen = Seen::default();
            let mut put = |key: Syntax, value: Syntax| {
                let key = match key.as_label() {
                    Some(label) => crate::phase::member_key(label),
                    None => key,
                };
                if !dots(&key)
                    && seen
                        .note(&key, filled.len(), |at| &filled[at].0)
                        .ok_or_else(spent)?
                {
                    return Err(Error::Refused(format!(
                        "{template} says the key {key} twice, with what it is given"
                    )));
                }
                filled.push((key, value));
                Ok(())
            };
            for (key, value) in entries {
                burn_or_spent(burn(1))?;
                match (
                    dots(key),
                    taken_row(value, scope.bindings),
                    entry(value).ok_or_else(spent)?,
                ) {
                    (true, Some(taken), _) => {
                        for (label, item) in taken {
                            burn_or_spent(burn(label.len()) && burn_copy(item))?;
                            put(crate::phase::member_key(label), Syntax::clone(item))?;
                        }
                    }
                    (true, None, Some(entry)) => {
                        for (key, value) in
                            fill_entries(entry, scope, fresh, order, Placed::Unordered)?
                        {
                            put(key, value)?;
                        }
                    }
                    _ => put(
                        fill_scoped(key, scope, fresh, order)?,
                        fill_scoped(value, scope, fresh, order)?,
                    )?,
                }
            }
            Syntax::Map(filled)
        }
        Syntax::Application(operator, operand) => {
            let mut filled = Parameters {
                items: fill_run(&operand.items, scope, fresh, order, Placed::InOrder)?,
                ..Parameters::default()
            };
            for (label, item) in &operand.terms {
                burn_or_spent(burn(1 + label.len()))?;
                filled
                    .terms
                    .insert(label.clone(), fill_scoped(item, scope, fresh, order)?);
            }
            for part in &operand.items {
                burn_or_spent(burn(1))?;
                let taken = rest_of(part).and_then(|rest| taken_row(rest, scope.bindings));
                for (label, item) in taken.into_iter().flatten() {
                    burn_or_spent(burn(1 + label.len()) && burn_copy(item))?;
                    if filled
                        .terms
                        .insert(label.clone(), Syntax::clone(item))
                        .is_some()
                    {
                        return Err(Error::Refused(format!(
                            "{template} says `{label}:`, and so does what it is given"
                        )));
                    }
                }
            }
            let made = Syntax::Application(
                Box::new(fill_scoped(operator, scope, fresh, order)?),
                primary(filled),
            );
            called(made)
        }
        literal => {
            burn_or_spent(burn_copy(literal))?;
            literal.clone()
        }
    })
}

/// [`set`], failing as a fill does where the budget ran out.
fn set_of(members: Vec<Syntax>) -> Result<Syntax, Error> {
    set(members).ok_or_else(spent)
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

    /// The tree `text` reads as after a backtick, as a pattern and a
    /// template of a rule about syntax are read: `...` and the form
    /// after it one node.
    fn one(text: &str) -> Syntax {
        let held = parse(&format!("`{text}"))
            .unwrap_or_else(|error| panic!("{text}: {error}"))
            .remove(0);
        held.operand().unwrap().items[0].clone()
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
            rewrite(
                "(todo ?t)",
                "(todo ?t text: (option ?x))",
                "(xyz.todo ?t text: ?x)"
            )
            .as_deref(),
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
            one("(task ?t title: (option ?x))"),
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
            fill(&one("(task ?t title: ?x)"), &took, "s")
                .unwrap()
                .to_string(),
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
        // A part of variables has to be there as well, but one written
        // `(option p)`.
        assert!(matches(&one("(f a)"), &one("(f ?x state: ?s)"), Bindings::new()).is_none());
        assert!(matches(&one("(f a)"), &one("(f ?x state: _)"), Bindings::new()).is_none());
        for pattern in ["(f ?x state: (option ?s))", "(f ?x state: (option _))"] {
            assert!(matches(&one("(f a)"), &one(pattern), Bindings::new()).is_some());
            assert!(matches(&one("(f a state: :open)"), &one(pattern), Bindings::new()).is_some());
        }
        assert!(
            matches(
                &one("(f a state: :open)"),
                &one("(f ?x state: (option :done))"),
                Bindings::new()
            )
            .is_none()
        );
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

    /// A set pattern parts a set: a part written alone is one member
    /// written out, `... PATTERN` every member that fits it, and a member
    /// is in one part only, the most specific it fits, wherever the
    /// parts are written.
    #[test]
    fn it_parts_a_set_by_the_most_specific_part_a_member_fits() {
        // A part without `...` is one member written out: one that
        // holds a variable is refused, and matches nothing.
        for pattern in ["(f #{(assert ?a) ?other})", "(f #{?other (assert ?a)})"] {
            assert_eq!(rewrite("(f #{(retract y) (assert x)})", pattern, "x"), None);
        }
        // A member written out has to be there, and takes no part's
        // member.
        for pattern in [
            "(f #{(assert x) ... (?op ?y)})",
            "(f #{... (?op ?y) (assert x)})",
        ] {
            assert_eq!(
                rewrite("(f #{(retract y) (assert x)})", pattern, "(g ... ?y)").as_deref(),
                Some("(g y)")
            );
            assert_eq!(rewrite("(f #{(retract y)})", pattern, "x"), None);
        }
        // `assert` is taken by the part that names it, so the part that
        // takes any operator holds every other member.
        for pattern in [
            "(f #{... (assert ?a) ... (?op ?x)})",
            "(f #{... (?op ?x) ... (assert ?a)})",
        ] {
            assert_eq!(
                rewrite(
                    "(f #{(assert 1) (retract 2) (assert 3)})",
                    pattern,
                    "(g [... ?a] [... ?op] [... ?x])"
                )
                .as_deref(),
                Some("(g [1 3] [retract] [2])")
            );
            // A member that fits no part: the pattern is closed.
            assert_eq!(rewrite("(f #{(assert 1) :other})", pattern, "x"), None);
            // A run holds none as well as several.
            assert_eq!(
                rewrite("(f #{})", pattern, "(g [... ?a] [... ?op])").as_deref(),
                Some("(g [] [])")
            );
        }
        // `...` alone, and `... ?others`, let every other member through.
        assert_eq!(
            rewrite(
                "(f #{(assert 1) :other})",
                "(f #{... (assert ?a) ...})",
                "(g ... ?a)"
            )
            .as_deref(),
            Some("(g 1)")
        );
        assert_eq!(
            rewrite(
                "(f #{(assert 1) :other})",
                "(f #{... ?others ... (assert ?a)})",
                "(g [... ?a] [... ?others])"
            )
            .as_deref(),
            Some("(g [1] [:other])")
        );
        assert_eq!(
            rewrite("(f #{2 1})", "(f #{1 2})", "ok").as_deref(),
            Some("ok")
        );
    }

    /// `#{a}` is a set of one member and `#{}` the empty set: neither
    /// takes the other, nor a set of more. `#{?m}` is refused, and
    /// matches nothing.
    #[test]
    fn it_takes_a_set_of_one_and_the_empty_set_for_what_they_are() {
        assert_eq!(rewrite("(f #{a})", "(f #{?m})", "x"), None);
        assert_eq!(rewrite("(f #{a})", "(f #{a})", "ok").as_deref(), Some("ok"));
        assert_eq!(rewrite("(f #{})", "(f #{a})", "x"), None);
        assert_eq!(rewrite("(f #{a b})", "(f #{a})", "x"), None);
        assert_eq!(rewrite("(f #{})", "(f #{})", "ok").as_deref(), Some("ok"));
        assert_eq!(rewrite("(f #{a})", "(f #{})", "x"), None);
    }

    /// A set pattern whose parts do not say which of them holds a
    /// member matches nothing: it is refused where a rule is defined
    /// ([`parts::check`]), each with the reason the engine gives.
    #[test]
    fn it_matches_nothing_by_a_set_pattern_that_is_refused() {
        use dialog_query::SetPatternError;
        let check = |pattern: &str| parts::check(&one(pattern));
        // A part without `...` that holds a variable or a blank: one
        // member, a first member beside the rest, a member that fits
        // and the others let through.
        for pattern in [
            "(f #{?p})",
            "(f #{?p ?q})",
            "(f #{?first ... ?rest})",
            "(f #{... ?rest ?first})",
            "(f #{(assert ?a) ...})",
            "(f #{(assert ?a) (retract ?a)})",
        ] {
            assert_eq!(rewrite("(f #{b a})", pattern, "x"), None);
            assert_eq!(rewrite("(f #{(assert a)})", pattern, "x"), None);
            let refused = check(pattern);
            assert!(
                matches!(&refused, Err(SetPatternError::VariablePart { .. })),
                "{pattern}: {refused:?}"
            );
            let said = refused.unwrap_err().to_string();
            assert!(said.contains("collection/member"), "{said}");
        }
        // Two runs that take any member.
        assert_eq!(rewrite("(f #{b a})", "(f #{... ?p ... ?q})", "x"), None);
        assert!(matches!(
            check("(f #{... ?p ... ?q})"),
            Err(SetPatternError::EqualSpecificity { .. })
        ));
        // Two open maps that one member can fit, neither holding the
        // other.
        for pattern in [
            "(f #{... {:a 1 ... _} ... {:b 2 ... _}})",
            "(f #{... {:b 2 ... _} ... {:a 1 ... _}})",
        ] {
            assert_eq!(rewrite("(f #{{:a 1}})", pattern, "x"), None);
            assert!(
                matches!(
                    check(pattern),
                    Err(SetPatternError::EqualSpecificity { .. })
                ),
                "{pattern}"
            );
        }
        // Two patterns no member fits both of are accepted.
        assert_eq!(check("(f #{... (assert ?a) ... (retract ?b)})"), Ok(()));
        // Two records that differ by a key each has to hold are apart.
        assert_eq!(check("(f #{... {:a ?x} ... {:b ?y}})"), Ok(()));
        assert_eq!(
            check("(f #{... (assert ?a) ... (?op ?x) ... ?others})"),
            Ok(())
        );
        // A set nested in a pattern is checked too.
        assert!(matches!(
            check("(f [(g {:k #{?p ?q}})])"),
            Err(SetPatternError::VariablePart { .. })
        ));
    }

    /// A key a pattern writes has to be in the map, and a named part in
    /// the call, whatever the pattern under it is; one written
    /// `(option PATTERN)` may be left out, and what `PATTERN` collects
    /// under `...` is then nothing: one definition takes `(do {:effect
    /// …})` and `(do {:effect … :when …})`.
    #[test]
    fn it_matches_a_key_left_out_only_where_the_pattern_says_option() {
        let template = "(rule (all ... ?e) ... ?w)";
        for pattern in [
            "(do {:effect #{... ?e} :when (option #{... ?w})})",
            "(do effect: #{... ?e} when: (option #{... ?w}))",
            "(do effect: #{... ?e} when: (option [... ?w]))",
        ] {
            assert_eq!(
                rewrite("(do {:effect #{x}})", pattern, template).as_deref(),
                Some("(rule (all x))"),
                "{pattern}"
            );
        }
        for pattern in [
            "(do {:effect #{... ?e} :when (option #{... ?w})})",
            "(do effect: #{... ?e} when: (option #{... ?w}))",
        ] {
            assert_eq!(
                rewrite("(do {:effect #{x} :when #{p}})", pattern, template).as_deref(),
                Some("(rule (all x) p)"),
                "{pattern}"
            );
            // What is there has to fit the pattern.
            assert_eq!(rewrite("(do {:effect #{x} :when 1})", pattern, "x"), None);
        }
        // Without the mark the key has to be there, whatever is under
        // it: a variable, a set of one run, of several, a list.
        for pattern in [
            "(do {:effect #{... ?e} :when ?w})",
            "(do {:effect #{... ?e} :when _})",
            "(do {:effect #{... ?e} :when #{... ?w}})",
            "(do {:effect #{... ?e} :when #{... (a ?w)}})",
            "(do {:effect #{... ?e} :when #{... (a ?w) ... (b ?v)}})",
            "(do effect: #{... ?e} when: #{... ?w})",
            "(do effect: #{... ?e} when: [... ?w])",
            "(do effect: #{... ?e} when: {?k ?v})",
        ] {
            assert_eq!(
                rewrite("(do {:effect #{x}})", pattern, "x"),
                None,
                "{pattern}"
            );
        }
        // One run and several behave alike under the mark, and so does
        // a map below the top of a form.
        for pattern in [
            "(do {:effect #{... ?e} :when (option #{... (a ?w)})})",
            "(do {:effect #{... ?e} :when (option #{... (a ?w) ... (b ?v)})})",
        ] {
            assert_eq!(
                rewrite("(do {:effect #{x}})", pattern, "(n [... ?w])").as_deref(),
                Some("(n [])"),
                "{pattern}"
            );
        }
        assert_eq!(
            rewrite(
                "(m 1 {:a 1})",
                "(m ?x {:a ?a :b (option #{... ?b})})",
                "(n ?a ... ?b)"
            )
            .as_deref(),
            Some("(n 1)")
        );
        assert_eq!(rewrite("(m 1 {:a 1})", "(m ?x {:a ?a :b ?b})", "x"), None);
        assert_eq!(
            rewrite("(m 1 {:a 1})", "(m ?x {:a ?a :b #{... ?b}})", "x"),
            None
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

    /// In [`Order::Written`] a template's set holds its members in the
    /// order it is filled, each once, where [`Order::Ranked`] puts them
    /// in the order a stored set is kept in. What a run took of a set
    /// is in the set's own order either way: a set has no order of
    /// writing to keep, so the same set written another way fills the
    /// same.
    #[test]
    fn it_keeps_a_set_as_written_in_written_order() {
        let written = |tree: &str, pattern: &str, template: &str| {
            let tree = one(tree);
            let bindings =
                matches_in(&tree, &one(pattern), Bindings::new(), Order::Written).unwrap();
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
                "(f #{... (unless ?u) ... ?w})",
                "(g #{... ?w} #{... ?u})"
            ),
            "(g #{(p 2) (p 1)} #{(q 1)})"
        );
        assert_eq!(
            written(
                "(f #{(p 1) (p 2) (unless (q 1))})",
                "(f #{... (unless ?u) ... ?w})",
                "(g #{... ?w} #{... ?u})"
            ),
            "(g #{(p 1) (p 2)} #{(q 1)})"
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

    /// A pattern kept as a value keeps its meaning: `... ?others` is one
    /// node, so the order a set's members are kept in cannot part `...`
    /// from the form it applies to. The pattern read back from its value
    /// binds what the pattern as written binds, a set's members tried in
    /// either order.
    #[dialog_common::test]
    fn it_keeps_what_a_pattern_means_when_the_pattern_is_kept_as_a_value() {
        let held = |text: &str| parse(text).unwrap().remove(0);
        let forms = [
            "(app/do {:effect #{(assert 1) (retract 2) (assert 3)} :when #{(a) (b)}})",
            "(app/do {:effect #{(retract 2)} :when #{(a)}})",
            "(app/do {:effect #{(assert 7)}})",
            "(app/do {:effect #{} :when #{(a)}})",
            "(app/other 1)",
        ];
        for pattern in [
            "`(app/do {:effect #{... (assert ?fact) ... ?others} ... ?keys})",
            "`(app/do {:effect #{... ?others ... (assert ?fact)} ... ?keys})",
            "`(app/do {:effect #{... (assert ?fact)} :when (option #{... ?premise})})",
            "`(app/do {:effect #{... (retract ?one) ...} ... ?keys})",
            "`(app/do {:effect #{... ?all}})",
        ] {
            let written = held(pattern);
            let value = written.value().expect("a pattern is kept as a value");
            let read = Syntax::try_from(&value).expect("its value reads back");
            // Read back it is the pattern a backtick holds, `...` and
            // its form one member of the set.
            let pattern_of = |quoted: &Syntax| quoted.operand().unwrap().items[0].clone();
            let (written, read) = (pattern_of(&written), pattern_of(&read));
            let mut matched = 0;
            for form in forms {
                let form = one(form);
                for order in [Order::Ranked, Order::Written] {
                    let before = matches_in(&form, &written, Bindings::new(), order);
                    let after = matches_in(&form, &read, Bindings::new(), order);
                    assert_eq!(after, before, "{pattern} of {form} in {order:?}");
                    let every_before = every::every(&form, &written, order).unwrap();
                    let every_after = every::every(&form, &read, order).unwrap();
                    assert_eq!(
                        every_after, every_before,
                        "{pattern} of {form} in {order:?}"
                    );
                    matched += usize::from(after.is_some());
                }
            }
            assert!(matched > 0, "{pattern} matches a form");
        }
        // The two parts the reader gave before are parted by the order a
        // value keeps a set in: what the one node is for.
        let parted = Syntax::Map(vec![
            (Syntax::Reference(String::new()), one("(assert ?fact)")),
            (
                Syntax::Reference(String::new()),
                Syntax::Reference(REST.into()),
            ),
            (
                Syntax::Reference(String::new()),
                Syntax::Variable("others".into()),
            ),
        ]);
        let read = Syntax::try_from(&parted.value().unwrap()).unwrap();
        assert_ne!(
            read, parted,
            "a set is kept in the order of its members' bytes"
        );
    }
}
