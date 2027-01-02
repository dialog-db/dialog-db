//! How a definition fits a pattern.
//!
//! The parts of a rule fit in any order. A stored body keeps its premises in
//! an order of its own, which the author of a pattern does not know and which
//! means nothing.
//!
//! A part of a definition is held to a part of the pattern as the pattern
//! spells it ([`Member::spelled`]): by the name the pattern calls its relation,
//! with its layer where the pattern says one, a comparison from the side the
//! pattern starts at. So how an author happens to write a premise is no reason
//! for it not to be found.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;

use super::Claims;
use crate::data;
use crate::pattern::{
    Binding, Bindings, Order, as_written, burn, exhausted, fill_in, matches_in, parts, rest,
    rest_of, row_key,
};
use crate::phase::claim::{Field, Type, bare, is_open, says};
use crate::phase::primitive::Selector;
use crate::phase::resolve::firing;
use crate::phase::{apply, keyword, listing, member, option, typed_number, wrapped, written_type};
use crate::primitive::{CHANNEL, MEMORY, QUOTE};
use crate::supplied::asked::{Asked, Entry, Of, kept};
use crate::supplied::part;
use crate::supplied::stored::kept::{
    each_member, is_kept, is_kept_open, is_kept_rest, kept_option, said,
};
use crate::supplied::stored::written::sealed;
use crate::syntax::{Parameters, Syntax};

/// A part of a pattern written alone, and what may stand for it.
struct Alone<'p> {
    /// Its group, by position.
    group: usize,
    part: &'p Syntax,
    /// Each member of the group that fits by itself, as the part spells it.
    may: Vec<(usize, Syntax)>,
}

/// A definition, as the parts a pattern is held to.
pub(super) struct Rule {
    /// Whether it is an effect.
    pub(super) writes: bool,
    /// Each relation in full that fires it; none of a rule, or of an effect
    /// that does not say.
    pub(super) on: BTreeSet<String>,
    /// Its premises, what must not hold among them.
    pub(super) when: Vec<Member>,
    /// What it concludes, or asserts.
    pub(super) assert: Vec<Member>,
    /// What it retracts.
    pub(super) retract: Vec<Member>,
}

/// One part of a definition.
#[derive(Clone)]
pub(super) struct Member {
    /// `assert`, `retract` or `unless`, where the part is of a fact so said.
    pub(super) word: Option<&'static str>,
    /// As an author writes it, where one may.
    pub(super) written: Option<Written>,
    /// In its primitive spelling, where it has one.
    pub(super) primitive: Option<Syntax>,
    /// The facts it is of, where it is a fact of several relations under
    /// `unless`: they do not hold together. Empty of any other part.
    pub(super) together: Vec<Member>,
}

/// A part as an author writes it.
#[derive(Clone)]
pub(super) enum Written {
    Fact(Box<Said>),
    /// A formula, a comparison, a type, or a part of a claim.
    Other(Syntax),
}

/// `(?item :todo/title ?title :in :session)`.
#[derive(Clone)]
pub(super) struct Said {
    pub(super) of: Syntax,
    /// The relation in full.
    pub(super) the: String,
    /// The name it is given by.
    pub(super) name: String,
    /// `*` and `!`, which the name is written with.
    pub(super) marks: String,
    pub(super) is: Syntax,
    pub(super) layer: Syntax,
    /// Whether leaving the layer out says the same.
    pub(super) unsaid: bool,
    /// The type its claim gives the value.
    pub(super) kind: Option<Type>,
}

impl Said {
    /// The fact, its relation called `name`, its value as `is`, its layer
    /// where it is `said`.
    fn fact(&self, name: &str, is: Syntax, said: bool) -> Syntax {
        let mut items = vec![crate::phase::keyword(&format!("{name}{}", self.marks)), is];
        if said {
            items.extend([crate::phase::keyword("in"), self.layer.clone()]);
        }
        Syntax::Application(
            Box::new(self.of.clone()),
            Parameters {
                items,
                terms: BTreeMap::new(),
            },
        )
    }

    /// The fact as it is given.
    pub(super) fn form(&self) -> Syntax {
        self.fact(&self.name, self.is.clone(), !self.unsaid)
    }

    /// The fact as `pattern` spells one.
    fn spelled(&self, pattern: &Syntax, claims: &Claims) -> Syntax {
        let items = match pattern {
            Syntax::Application(_, operand) => operand.items.as_slice(),
            _ => &[],
        };
        let name = (items.first())
            .and_then(Syntax::as_label)
            .map(bare)
            .filter(|name| claims.means(name, &self.the))
            .unwrap_or(&self.name);
        let is = closed(&kept(&self.is.structured(), true));
        let kind = claims.kind(name, &self.marks).or(self.kind.as_ref());
        let is = match items.get(1) {
            Some(value) if rest_of(value).is_none() => like(&is, value, kind),
            _ => is,
        };
        let layer = match items {
            [_, _, key, layer, ..] if key.as_label() == Some("in") => Some(layer.as_label()),
            _ => None,
        };
        let mut fact = self.clone();
        let marked = |mark| {
            (items.first().and_then(Syntax::as_label)).is_some_and(|name| name.ends_with(mark))
        };
        match layer {
            // A command is sent on its channel, `!` or not.
            Some(Some(CHANNEL)) if !marked('!') => {
                fact.marks = fact.marks.replace('!', "");
            }
            // A rule concludes in memory where its head says no layer.
            Some(Some(MEMORY)) if self.unsaid && self.layer == Syntax::Blank => {
                fact.layer = crate::phase::keyword(MEMORY);
            }
            _ => {}
        }
        // The distinct values are several, marked so or not.
        if wrapped(&self.is, "distinct").is_some() {
            let star = if marked('*') { "*" } else { "" };
            fact.marks = format!("{star}{}", fact.marks.replace('*', ""));
        }
        fact.fact(name, is, layer.is_some() || !self.unsaid)
    }
}

impl Member {
    /// A part an author writes one way.
    pub(super) fn plain(tree: Syntax) -> Member {
        Member {
            word: None,
            written: Some(Written::Other(tree)),
            primitive: None,
            together: Vec::new(),
        }
    }

    /// What must not hold: `facts`, together. An author writes several as
    /// one fact, which says no layer.
    pub(super) fn absent(mut facts: Vec<Member>) -> Member {
        let word = Some("unless");
        if facts.len() == 1 {
            let fact = facts.remove(0);
            return Member { word, ..fact };
        }
        let said = facts.iter().map(|fact| match &fact.written {
            Some(Written::Fact(said)) if said.unsaid => Some(&**said),
            _ => None,
        });
        let primitive = facts.iter().map(|fact| fact.primitive.clone());
        Member {
            word,
            written: (said.collect::<Option<Vec<_>>>())
                .and_then(|said| one_fact(&said))
                .map(Written::Other),
            primitive: (primitive.collect::<Option<Vec<_>>>()).map(crate::phase::set),
            together: facts,
        }
    }

    fn wrap(&self, tree: Syntax) -> Syntax {
        match self.word {
            Some(word) => apply(word, vec![tree]),
            None => tree,
        }
    }

    /// The part as it is given.
    pub(super) fn form(&self) -> Option<Syntax> {
        let tree = match &self.written {
            Some(Written::Fact(said)) => said.form(),
            Some(Written::Other(tree)) => tree.clone(),
            None => self.primitive.clone()?,
        };
        Some(self.wrap(tree))
    }

    /// The part as `pattern`, one part of a pattern, spells it: each way it
    /// may be read as one.
    fn spelled(&self, pattern: &Syntax, claims: &Claims) -> Vec<Syntax> {
        let held = match self.word {
            Some(word) => wrapped(pattern, word).unwrap_or(&Syntax::Blank),
            None => pattern,
        };
        let trees = match (&self.written, &self.primitive) {
            _ if !self.together.is_empty() => match held {
                Syntax::Tuple(parts) => self.held_by(parts, claims),
                // One relation is not what several say together.
                Syntax::Application(_, operand)
                    if operand
                        .items
                        .first()
                        .is_none_or(|item| rest_of(item).is_none()) =>
                {
                    Vec::new()
                }
                _ => self.form_within().into_iter().collect(),
            },
            (_, Some(primitive)) if is_primitive(held) => {
                vec![in_full(primitive, held, claims)]
            }
            (Some(Written::Fact(said)), _) => vec![said.spelled(held, claims)],
            (Some(Written::Other(tree)), _) => {
                let tree = given(kept(&tree.structured(), true));
                let turned = turned(&tree).filter(|_| compares(held));
                let trees = [Some(tree), turned].into_iter().flatten();
                trees.map(|tree| parts_like(&tree, held)).collect()
            }
            (None, primitive) => primitive.iter().cloned().collect(),
        };
        let arranged = trees.iter().flat_map(|tree| arrangements(tree, held));
        arranged.map(|tree| self.wrap(tree)).collect()
    }

    /// The part as it is given, without its word.
    fn form_within(&self) -> Option<Syntax> {
        match &self.written {
            Some(Written::Other(tree)) => Some(tree.clone()),
            _ => self.primitive.clone(),
        }
    }

    /// The facts of several relations, one for each of `parts` in their order
    /// and as each spells it: every way that may be.
    fn held_by(&self, parts: &[Syntax], claims: &Claims) -> Vec<Syntax> {
        if parts.len() != self.together.len() {
            return Vec::new();
        }
        let mut ways = vec![(Vec::new(), Vec::new())];
        for part in parts {
            let mut may = Vec::new();
            for (at, fact) in self.together.iter().enumerate() {
                let trees = fact.spelled(part, claims).into_iter();
                may.extend(
                    trees
                        .map(|tree| (at, kept(&tree.structured(), true)))
                        .filter(|(_, tree)| {
                            matches_in(tree, part, Bindings::new(), Order::Written).is_some()
                        }),
                );
            }
            ways = (ways.iter())
                .flat_map(|(taken, trees): &(Vec<usize>, Vec<Syntax>)| {
                    let free = may.iter().filter(|(at, _)| !taken.contains(at));
                    free.map(|(at, tree)| {
                        let taken = taken.iter().copied().chain([*at]).collect();
                        (taken, trees.iter().cloned().chain([tree.clone()]).collect())
                    })
                })
                .take(ARRANGED + 1)
                .collect();
        }
        if ways.len() > ARRANGED {
            // More than a search goes through, which it says.
            burn(usize::MAX);
        }
        ways.into_iter()
            .map(|(_, trees)| Syntax::Tuple(trees))
            .collect()
    }
}

/// `facts` as the one fact of several relations they are,
/// `(?item :todo/done true :todo/hidden true)`: `None` where they are not of
/// one entity.
fn one_fact(facts: &[&Said]) -> Option<Syntax> {
    let of = &facts.first()?.of;
    let mut items = Vec::new();
    for said in facts {
        if said.of != *of {
            return None;
        }
        items.extend([
            crate::phase::keyword(&format!("{}{}", said.name, said.marks)),
            said.is.clone(),
        ]);
    }
    Some(Syntax::Application(
        Box::new(of.clone()),
        Parameters {
            items,
            terms: BTreeMap::new(),
        },
    ))
}

/// Whether `pattern` is of a fact in its primitive spelling, `(_ claim-one
/// {:the … :of … :is …})`.
fn is_primitive(pattern: &Syntax) -> bool {
    match pattern {
        Syntax::Application(_, operand) => match operand.items.as_slice() {
            [Syntax::Reference(name), _] => Selector::of(name).is_some(),
            [Syntax::Blank | Syntax::Variable(_), Syntax::Map(entries)] => {
                (entries.iter()).any(|(key, _)| matches!(member(key), Some("the" | "of" | "is")))
            }
            _ => false,
        },
        _ => false,
    }
}

/// The primitive `fact` with its relation called as `pattern` calls it, and
/// its value as `pattern` says one.
fn in_full(fact: &Syntax, pattern: &Syntax, claims: &Claims) -> Syntax {
    let asked = |name: &str| match pattern.operand()?.items.get(1)? {
        Syntax::Map(entries) => {
            (entries.iter()).find_map(|(key, value)| (member(key) == Some(name)).then_some(value))
        }
        _ => None,
    };
    let mut fact = kept(&fact.structured(), true);
    let Some([selector, Syntax::Map(entries)]) =
        (fact.operand_mut()).map(|operand| operand.items.as_mut_slice())
    else {
        return fact;
    };
    for (key, value) in entries {
        match member(key) {
            Some("the") => {
                let the = asked("the").and_then(Syntax::as_label).map(bare);
                let same = |held| the.is_some_and(|the| claims.means(the, held));
                if let (true, Some(asked)) = (value.as_label().is_some_and(same), asked("the")) {
                    *value = asked.clone();
                }
            }
            Some("is") => {
                // The distinct values are several, asked for so or not.
                if let (Some(_), Some(Syntax::Reference(name))) = (
                    wrapped(value, "distinct"),
                    pattern.operand().and_then(|operand| operand.items.first()),
                ) {
                    *selector = Syntax::Reference(name.clone());
                }
                if let Some(asked) = asked("is") {
                    *value = match open(asked) {
                        true => like(value, asked, None),
                        false => like(&closed(value), asked, None),
                    };
                }
            }
            _ => {}
        }
    }
    fact
}

/// Whether `pattern` writes the `... _` of a record itself.
fn open(pattern: &Syntax) -> bool {
    match pattern {
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| is_open(key, value) || open(value)),
        Syntax::Tuple(items) => items.iter().any(open),
        _ => false,
    }
}

/// The comparison `tree` from its other side: `(3 < ?n)` of `(?n > 3)`.
fn turned(tree: &Syntax) -> Option<Syntax> {
    let Syntax::Application(left, operand) = tree else {
        return None;
    };
    let [Syntax::Reference(name), right] = operand.items.as_slice() else {
        return None;
    };
    let name = match name.as_str() {
        "=" => "=",
        "<" => ">",
        ">" => "<",
        "<=" => ">=",
        ">=" => "<=",
        _ => return None,
    };
    Some(crate::phase::apply_parts(
        right.clone(),
        name,
        (**left).clone(),
    ))
}

/// Whether `pattern` names a comparison.
fn compares(pattern: &Syntax) -> bool {
    match pattern {
        Syntax::Application(_, operand) => {
            matches!(operand.items.as_slice(), [Syntax::Reference(_), _])
        }
        _ => false,
    }
}

/// `tree`, a part that is no fact, with what a formula gives [`closed`] as the
/// value of a fact is. The sides of a comparison are all of what they say.
fn given(mut tree: Syntax) -> Syntax {
    let compares = turned(&tree).is_some();
    if let Some([Syntax::Reference(_), output]) =
        (tree.operand_mut()).map(|operand| operand.items.as_mut_slice())
        && !compares
    {
        *output = closed(output);
    }
    tree
}

/// `value` without the `... _` of a record a fact reads: it is open, said or
/// not.
fn closed(value: &Syntax) -> Syntax {
    match value {
        Syntax::Map(entries) => {
            let record = !crate::select::is_set(value);
            Syntax::Map(
                (entries.iter())
                    .filter(|(key, value)| !(record && is_kept_open(key, value)))
                    .map(|(key, value)| (key.clone(), closed(value)))
                    .collect(),
            )
        }
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(closed).collect()),
        Syntax::Application(operator, operand) if is_kept(value) => Syntax::Application(
            operator.clone(),
            Parameters {
                items: operand.items.iter().map(closed).collect(),
                terms: BTreeMap::new(),
            },
        ),
        other => other.clone(),
    }
}

/// `tree` without the type written on it.
fn untyped(tree: &Syntax) -> Option<&Syntax> {
    let typed = written_type(tree).or_else(|| typed_number(tree));
    typed
        .map(|(_, inner)| inner)
        .or_else(|| Some(listing(tree)?.1))
}

/// Whether a type is written anywhere in `tree`.
fn is_typed(tree: &Syntax) -> bool {
    untyped(tree).is_some()
        || match tree {
            Syntax::Map(entries) => entries.iter().any(|(_, value)| is_typed(value)),
            Syntax::Tuple(items) => items.iter().any(is_typed),
            Syntax::Application(_, operand) => operand.items.iter().any(is_typed),
            _ => false,
        }
}

/// `tree` without any type written in it.
fn stripped(tree: &Syntax) -> Syntax {
    let tree = untyped(tree).unwrap_or(tree);
    match tree {
        Syntax::Map(entries) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| (key.clone(), stripped(value)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(stripped).collect()),
        Syntax::Application(operator, operand) if is_kept(tree) => Syntax::Application(
            operator.clone(),
            Parameters {
                items: operand.items.iter().map(stripped).collect(),
                terms: BTreeMap::new(),
            },
        ),
        other => other.clone(),
    }
}

/// Whether `given`, a number stored, is the number `asked`: a float is the
/// nearest one there is to the number written.
fn is_number(given: &Value, asked: &Value) -> bool {
    let near = |value: &Value| match value {
        Value::Float(number) => Some(*number),
        Value::UnsignedInt(number) => Some(*number as f64),
        Value::SignedInt(number) => Some(*number as f64),
        _ => None,
    };
    given.same_number(asked)
        || (matches!(given, Value::Float(_))
            && matches!(asked, Value::UnsignedInt(_) | Value::SignedInt(_))
            && near(given).is_some_and(|given| Some(given) == near(asked)))
}

/// How many ways the sets of one part may be arranged, each of which is tried.
const ARRANGED: usize = 64;

/// `given` with the members of each set in the order that `pattern` names them
/// in, where it names them one by one: each way that may be.
fn arrangements(given: &Syntax, pattern: &Syntax) -> Vec<Syntax> {
    let mut all = Vec::new();
    let mut at = 0;
    loop {
        let mut left = at;
        let mut count = 1;
        all.push(arranged(given, pattern, &mut left, &mut count));
        at += 1;
        if at >= count {
            return all;
        }
        if at >= ARRANGED {
            // More than a search goes through, which it says.
            burn(usize::MAX);
            return all;
        }
    }
}

/// The arrangement of `given` that `left` counts, `count` being multiplied by
/// how many there are.
fn arranged(given: &Syntax, pattern: &Syntax, left: &mut usize, count: &mut usize) -> Syntax {
    // `'_` is of a `_`, and of one a definition quotes itself.
    if let Some(held) = wrapped(given, QUOTE)
        && (as_written(pattern).is_some() || is_kept_rest(pattern))
    {
        return held.clone();
    }
    if let (Some(asked), Some(held)) = (each_member(pattern), crate::phase::members(given)) {
        let ways = assigned(&held, asked);
        let Some(way) = ways.get(*left % ways.len().max(1)) else {
            return given.clone();
        };
        *left /= ways.len();
        *count = count.saturating_mul(ways.len());
        let mut items = Vec::new();
        for (at, asked) in way.iter().zip(asked) {
            items.push(arranged(held[*at], asked, left, count));
        }
        let others = held.iter().enumerate().filter(|(at, _)| !way.contains(at));
        items.extend(others.map(|(_, member)| (*member).clone()));
        let mut set = pattern.clone();
        if let Some(operand) = set.operand_mut() {
            operand.items = items;
        }
        return set;
    }
    let mut run = |given: &[Syntax], asked: &[Syntax]| -> Vec<Syntax> {
        let first = asked.iter().position(|item| rest_of(item).is_some());
        let before = first.unwrap_or(asked.len());
        let after = asked.len() - first.map_or(asked.len(), |at| at + 1);
        let tail = given.len().saturating_sub(after);
        let items = given.iter().enumerate();
        items
            .map(|(at, item)| {
                let asked = match at < before {
                    true => asked.get(at),
                    false if at >= tail => asked.get(asked.len() - after + at - tail),
                    false => None,
                };
                asked.map_or_else(|| item.clone(), |asked| arranged(item, asked, left, count))
            })
            .collect()
    };
    match (given, pattern) {
        (Syntax::Application(operator, operand), Syntax::Application(_, asked)) => {
            Syntax::Application(
                operator.clone(),
                Parameters {
                    items: run(&operand.items, &asked.items),
                    terms: operand.terms.clone(),
                },
            )
        }
        (Syntax::Tuple(items), Syntax::Tuple(asked)) => Syntax::Tuple(run(items, asked)),
        (Syntax::Map(entries), Syntax::Map(asked)) if !crate::select::is_set(given) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| {
                    let asked = asked.iter().find(|(other, _)| other == key);
                    let value = asked.map_or_else(
                        || value.clone(),
                        |(_, asked)| arranged(value, asked, left, count),
                    );
                    (key.clone(), value)
                })
                .collect(),
        ),
        _ => given.clone(),
    }
}

/// Each way to give every member `asked` is written with a member of `held` of
/// its own that fits it by itself.
fn assigned(held: &[&Syntax], asked: &[Syntax]) -> Vec<Vec<usize>> {
    let open = asked.last().is_some_and(|last| rest_of(last).is_some());
    let alone = asked.len() - usize::from(open);
    if alone > held.len() || (!open && alone < held.len()) {
        return Vec::new();
    }
    let mut ways = vec![Vec::new()];
    for asked in &asked[..alone] {
        let fits = |at: &usize| {
            let mut trees = arrangements(held[*at], asked).into_iter();
            trees.any(|tree| matches_in(&tree, asked, Bindings::new(), Order::Written).is_some())
        };
        let may: Vec<usize> = (0..held.len()).filter(fits).collect();
        ways = (ways.iter())
            .flat_map(|way: &Vec<usize>| {
                let free = may.iter().filter(|at| !way.contains(at));
                free.map(|at| way.iter().copied().chain([*at]).collect())
            })
            .take(ARRANGED + 1)
            .collect();
    }
    ways
}

/// `given`, a formula or a comparison, with each of its terms [`like`] that of
/// `pattern`.
fn parts_like(given: &Syntax, pattern: &Syntax) -> Syntax {
    match (given, pattern) {
        (Syntax::Application(operator, operand), Syntax::Application(of, asked))
            if operand.items.len() == asked.items.len() =>
        {
            let items = operand.items.iter().zip(&asked.items);
            Syntax::Application(
                Box::new(like(operator, of, None)),
                Parameters {
                    items: items.map(|(item, asked)| like(item, asked, None)).collect(),
                    terms: operand.terms.clone(),
                },
            )
        }
        _ => given.clone(),
    }
}

/// `given`, a value of the type `kind`, as `pattern` says one: with a type
/// that `pattern` writes where the claim says it already, without one that
/// `pattern` leaves out, and a number as `pattern` writes it.
fn like(given: &Syntax, pattern: &Syntax, kind: Option<&Type>) -> Syntax {
    let typed = untyped(pattern).is_some();
    if let (false, Some(inner)) = (typed, untyped(given)) {
        return like(inner, pattern, kind);
    }
    if let Some((word, _)) = written_type(pattern)
        && matches!(given, Syntax::Variable(_) | Syntax::Blank)
        && kind.is_some_and(|kind| says(kind, word))
        && let Syntax::Application(operator, _) = pattern
    {
        return Syntax::Application(
            operator.clone(),
            Parameters {
                items: vec![given.clone()],
                terms: BTreeMap::new(),
            },
        );
    }
    match (given, pattern) {
        (Syntax::Constant(one), Syntax::Constant(other)) if is_number(one, other) => {
            pattern.clone()
        }
        (Syntax::Map(entries), Syntax::Map(asked)) if !crate::select::is_set(given) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| {
                    // The one entry of `{?key ?value}` is of any key.
                    let any = match asked.as_slice() {
                        [only @ (Syntax::Variable(_), _)] if entries.len() == 1 => Some(only),
                        _ => None,
                    };
                    let same = asked.iter().find(|(other, _)| other == key);
                    let Some((_, asked)) = same.or(any) else {
                        return (key.clone(), value.clone());
                    };
                    let kind = match (kind, member(key)) {
                        (Some(Type::Record(fields)), Some(name)) => {
                            (fields.iter()).find_map(|(field, Field { kind, .. })| {
                                (field == name).then_some(kind)
                            })
                        }
                        (Some(Type::Keyed { value, .. }), _) => Some(&**value),
                        _ => None,
                    };
                    let value = match (option(asked), kept_option(value)) {
                        (Some(asked), Some(value)) => like(value, asked, kind),
                        _ => like(value, asked, kind),
                    };
                    (key.clone(), value)
                })
                .collect(),
        ),
        (Syntax::Tuple(items), Syntax::Tuple(asked)) if items.len() == asked.len() => {
            let items = items.iter().zip(asked);
            Syntax::Tuple(items.map(|(item, asked)| like(item, asked, None)).collect())
        }
        (Syntax::Application(..), _)
            if is_kept(given) || option(given).is_some() && option(pattern).is_some() =>
        {
            match pattern {
                Syntax::Application(of, _) if matches!(given, Syntax::Application(operator, _) if operator == of) =>
                {
                    let (Some(held), Some(asked)) = (given.operand(), pattern.operand()) else {
                        return given.clone();
                    };
                    let items = held.items.iter().zip(&asked.items);
                    Syntax::Application(
                        of.clone(),
                        Parameters {
                            items: items.map(|(item, asked)| like(item, asked, kind)).collect(),
                            terms: BTreeMap::new(),
                        },
                    )
                }
                _ => given.clone(),
            }
        }
        // Which member is held to which is not known yet.
        (
            Syntax::Map(_) | Syntax::Tuple(_),
            Syntax::Map(_) | Syntax::Tuple(_) | Syntax::Application(..),
        ) if !is_typed(pattern) => stripped(given),
        _ => given.clone(),
    }
}

/// Members of a definition, and the parts of a pattern they are held to.
struct Group<'p> {
    members: Vec<Member>,
    parts: Vec<&'p Syntax>,
}

/// The ways a definition fits one reading of a pattern.
struct Fitting<'a> {
    claims: &'a Claims,
    asked: &'a Asked,
    /// The variables of the pattern as it is written.
    names: &'a BTreeSet<String>,
    /// Those given already, by their references.
    seen: BTreeSet<[u8; 32]>,
    ways: Vec<Value>,
}

/// Each way a definition, which each of `rules` says, fits one of `readings`, as what it holds where the pattern
/// has a variable, one of `names`: none where it does not fit, and each once.
/// `given` is its form. `Err` where there are more ways than one form may
/// cost.
pub(super) fn ways(
    given: &Syntax,
    rules: &[Rule],
    readings: &[Asked],
    names: &BTreeSet<String>,
    claims: &Claims,
) -> Result<Vec<Value>, ()> {
    let mut all = Fitting {
        claims,
        asked: &readings[0],
        names,
        seen: BTreeSet::new(),
        ways: Vec::new(),
    };
    // What one spelling of the definition fits, another adds nothing to.
    let spelled = (rules.iter().map(Some)).chain(rules.is_empty().then_some(None));
    for rule in spelled {
        for asked in readings {
            all.asked = asked;
            all.read(given, rule);
            if exhausted() && !(names.is_empty() && !all.ways.is_empty()) {
                return Err(());
            }
        }
        if !all.ways.is_empty() {
            break;
        }
    }
    Ok(all.ways)
}

/// Where each of `parts`, a rule as it was written, stands among the
/// [`parts`](Rule::parts) of `rule`, and what each variable shown there is
/// called in `parts`, which are [`sealed`]. `None` where one of them stands
/// nowhere.
pub(super) fn aligned(
    rule: &Rule,
    parts: &[Syntax],
    claims: &Claims,
) -> Option<(Vec<usize>, BTreeMap<String, String>)> {
    let members = rule.parts();
    let may = |part: &Syntax| {
        let mut may = Vec::new();
        for (at, member) in members.iter().enumerate() {
            for tree in member.spelled(part, claims) {
                let tree = kept(&sealed(&tree).structured(), true);
                if matches_in(&tree, part, Bindings::new(), Order::Written).is_some()
                    && !hides(part, &tree)
                {
                    may.push((at, tree));
                }
            }
        }
        may
    };
    let may: Vec<Vec<(usize, Syntax)>> = parts.iter().map(may).collect();
    if may.iter().any(Vec::is_empty) {
        return None;
    }
    let mut places = Vec::new();
    let held = placed(parts, &may, &mut places, Bindings::new())?;
    let mut names = BTreeMap::new();
    for (written, binding) in held {
        if let Binding::One(tree) = binding
            && let Syntax::Variable(shown) = &*tree
        {
            // One stored under two names, tied by an `=`, is called the first.
            names.entry(shown.clone()).or_insert(written);
        }
    }
    Some((places, names))
}

/// Gives each of `parts` one of the places it `may` have, none twice, after
/// those in `places`; what the variables take then.
fn placed(
    parts: &[Syntax],
    may: &[Vec<(usize, Syntax)>],
    places: &mut Vec<usize>,
    held: Bindings<'static>,
) -> Option<Bindings<'static>> {
    let Some(part) = parts.get(places.len()) else {
        return Some(held);
    };
    for (at, tree) in &may[places.len()] {
        if !burn(1) {
            return None;
        }
        if places.contains(at) {
            continue;
        }
        let Some(more) = matches_in(tree, part, held.clone(), Order::Written) else {
            continue;
        };
        // A variable was written, and stands for one or for nothing read.
        let names = |binding: &Binding| match binding {
            Binding::One(tree) => matches!(**tree, Syntax::Variable(_) | Syntax::Blank),
            _ => false,
        };
        if !more.values().all(names) {
            continue;
        }
        places.push(*at);
        if let Some(held) = placed(parts, may, places, owned(more)) {
            return Some(held);
        }
        places.pop();
    }
    None
}

/// Whether `pattern` has a `_` where `tree` says something.
fn hides(pattern: &Syntax, tree: &Syntax) -> bool {
    match (pattern, tree) {
        (Syntax::Blank, tree) => *tree != Syntax::Blank,
        (Syntax::Application(operator, operand), Syntax::Application(of, held)) => {
            hides(operator, of)
                || (operand.items.iter().zip(&held.items)).any(|(asked, held)| hides(asked, held))
        }
        (Syntax::Tuple(asked), Syntax::Tuple(held)) => asked
            .iter()
            .zip(held)
            .any(|(asked, held)| hides(asked, held)),
        (Syntax::Map(asked), Syntax::Map(held)) => asked.iter().any(|(key, asked)| {
            let held = held.iter().find(|(other, _)| other == key);
            held.is_some_and(|(_, held)| hides(asked, held))
        }),
        _ => false,
    }
}

impl Fitting<'_> {
    fn read(&mut self, given: &Syntax, rule: Option<&Rule>) {
        let asked = self.asked;
        match &asked.of {
            Of::Form(pattern) => {
                let form = match (pattern.applies(), rule) {
                    (Some("deduce" | "induce"), Some(rule)) => rule.primitive(),
                    _ => Some(kept(&given.structured(), true)),
                };
                if let Some(form) = form {
                    self.whole(&[(form, pattern)], Vec::new());
                }
            }
            Of::Parts { word, parts } => match rule {
                Some(rule) => {
                    let parts = Group {
                        members: rule.parts(),
                        parts: parts.iter().collect(),
                    };
                    self.whole(&[(Syntax::Reference("rule".into()), word)], vec![parts]);
                }
                // A claim, or why a definition is not read.
                None => {
                    let given = kept(&given.structured(), true);
                    let (Some(name), Some(operand)) = (given.applies(), given.operand()) else {
                        return;
                    };
                    let mut members = operand.items.as_slice();
                    let mut held = Vec::new();
                    if name == "concept"
                        && let Some((first, pairs)) = members.split_first()
                    {
                        let asked = parts.first().and_then(Syntax::as_label);
                        held.push(self.claims.claim_name(first, pairs, asked));
                        held.extend((pairs.chunks(2)).map(|pair| Syntax::Tuple(pair.to_vec())));
                        members = &[];
                    }
                    held.extend(members.iter().cloned());
                    let mut held = held.into_iter().map(Member::plain);
                    let head = held.next().into_iter().collect();
                    self.headed(name, word, head, held.collect(), parts);
                }
            },
            Of::Sets {
                word,
                entries,
                open,
            } => {
                let Some(rule) = rule else { return };
                let name = if rule.writes { "induce" } else { "deduce" };
                if *word != Syntax::Reference(name.into()) {
                    return;
                }
                let empty = Vec::new();
                let sets = [
                    ("when", &rule.when),
                    ("assert", &rule.assert),
                    ("retract", &rule.retract),
                ];
                let said = |key: &str| entries.iter().any(|(name, _)| name == key);
                if !open
                    && (sets.iter().any(|(key, set)| !set.is_empty() && !said(key))
                        || (!rule.on.is_empty() && !said("on")))
                {
                    return;
                }
                let mut whole = Vec::new();
                let mut groups = Vec::new();
                for (key, entry) in entries {
                    let set = sets.iter().find(|(name, _)| name == key);
                    let set = set.map_or(&empty, |(_, set)| *set);
                    match entry {
                        Entry::Set(parts) if key == "on" => {
                            let named = |on: &String| {
                                let named = |part: &&Syntax| self.claims.is_named(part, on);
                                let part = parts.iter().find(named).cloned();
                                Member::plain(part.unwrap_or_else(|| keyword(on)))
                            };
                            groups.push(Group {
                                members: rule.on.iter().map(named).collect(),
                                parts: parts.iter().collect(),
                            });
                        }
                        Entry::Set(parts) => groups.push(Group {
                            members: set.clone(),
                            parts: parts.iter().collect(),
                        }),
                        Entry::Whole(pattern) if key == "on" => {
                            if rule.on.is_empty() {
                                return;
                            }
                            whole.push((self.claims.fired_by(&rule.on, pattern), pattern));
                        }
                        Entry::Whole(_) if set.is_empty() => return,
                        Entry::Whole(pattern) => {
                            let forms: Option<Vec<Syntax>> = set.iter().map(Member::form).collect();
                            let Some(forms) = forms else { return };
                            whole.push((crate::phase::set(forms), pattern));
                        }
                    }
                }
                self.whole(&whole, groups);
            }
        }
    }

    /// The ways `name` and its `head` and `others` fit `word` and `parts`. A
    /// pattern that starts with `... x` says nothing of the head.
    fn headed(
        &mut self,
        name: &str,
        word: &Syntax,
        head: Vec<Member>,
        others: Vec<Member>,
        parts: &[Syntax],
    ) {
        let whole = [(Syntax::Reference(name.into()), word)];
        let groups = match parts.split_first() {
            Some((first, left)) if rest_of(first).is_none() => vec![
                Group {
                    members: head,
                    parts: vec![first],
                },
                Group {
                    members: others,
                    parts: left.iter().collect(),
                },
            ],
            _ => vec![Group {
                members: head.into_iter().chain(others).collect(),
                parts: parts.iter().collect(),
            }],
        };
        self.whole(&whole, groups);
    }

    /// The ways each tree of `whole` fits its pattern, and each of `groups`
    /// its parts, a variable being one thing in all of them.
    fn whole(&mut self, whole: &[(Syntax, &Syntax)], groups: Vec<Group>) {
        let mut held = Bindings::new();
        for (tree, pattern) in whole {
            let Some(more) = matches_in(tree, pattern, held, Order::Written) else {
                return;
            };
            held = owned(more);
        }
        // What each part written alone may take, by itself, as it spells it.
        let mut alone = Vec::new();
        let mut taken = Vec::new();
        for (at, group) in groups.iter().enumerate() {
            let parts = || group.parts.iter().filter(|part| rest_of(part).is_none());
            let rests = parts().count() < group.parts.len();
            let (asked, had) = (parts().count(), group.members.len());
            if asked > had || (!rests && asked < had) {
                return;
            }
            for part in parts() {
                let mut may = Vec::new();
                for (member, held) in group.members.iter().enumerate() {
                    for tree in held.spelled(part, self.claims) {
                        let tree = kept(&tree.structured(), true);
                        if matches_in(&tree, part, Bindings::new(), Order::Written).is_some() {
                            may.push((member, tree));
                        }
                    }
                }
                if may.is_empty() {
                    return;
                }
                alone.push(Alone {
                    group: at,
                    part,
                    may,
                });
            }
            taken.push(vec![false; group.members.len()]);
        }
        self.choose(&alone, &groups, &mut taken, held);
    }

    /// Goes through each choice of one member for each of `alone`, none chosen
    /// twice; whether to go on. With no variable to give, one way is enough.
    fn choose(
        &mut self,
        alone: &[Alone],
        groups: &[Group],
        taken: &mut [Vec<bool>],
        held: Bindings<'static>,
    ) -> bool {
        let Some((Alone { group, part, may }, left)) = alone.split_first() else {
            if let Some(way) = self.others(groups, taken, held)
                && self.seen.insert(*way.reference().as_bytes())
            {
                self.ways.push(way);
            }
            return !self.names.is_empty() || self.ways.is_empty();
        };
        for (member, tree) in may {
            if !burn(1) {
                return false;
            }
            if taken[*group][*member] {
                continue;
            }
            let Some(more) = matches_in(tree, part, held.clone(), Order::Written) else {
                continue;
            };
            taken[*group][*member] = true;
            let on = self.choose(left, groups, taken, owned(more));
            taken[*group][*member] = false;
            if !on {
                return false;
            }
        }
        true
    }

    /// What is held once each member not `taken` is under the `... x` it fits
    /// the most specific of.
    fn others(
        &self,
        groups: &[Group],
        taken: &[Vec<bool>],
        mut held: Bindings<'static>,
    ) -> Option<Value> {
        for (group, taken) in groups.iter().zip(taken) {
            let rests: Vec<&Syntax> = (group.parts.iter())
                .filter(|part| rest_of(part).is_some())
                .copied()
                .collect();
            let rests = parts::parts(&rests).ok()?;
            let mut under: Vec<Vec<Syntax>> = vec![Vec::new(); rests.len()];
            let left = group
                .members
                .iter()
                .zip(taken)
                .filter(|(_, taken)| !**taken);
            for (member, _) in left {
                let (tree, place) = rests.iter().enumerate().find_map(|(at, rest)| {
                    let trees = member.spelled(rest.pattern, self.claims).into_iter();
                    trees
                        .map(|tree| kept(&tree.structured(), true))
                        .find_map(|tree| {
                            matches_in(&tree, rest.pattern, Bindings::new(), Order::Written)?;
                            Some((tree, at))
                        })
                })?;
                under[place].push(tree);
            }
            for (part, under) in rests.iter().zip(under) {
                let pattern = Syntax::Tuple(vec![rest(part.pattern.clone())]);
                let under = Syntax::Tuple(under);
                held = owned(matches_in(&under, &pattern, held, Order::Written)?);
            }
        }
        self.found(&held)
    }

    /// What is held where the pattern as it is written has a variable.
    fn found(&self, held: &Bindings) -> Option<Value> {
        let mut found = Vec::new();
        for (at, name) in self.names.iter().enumerate() {
            let value = match held.get(&row_key(name)).or_else(|| held.get(name)) {
                Some(Binding::One(tree)) => said(tree).value().ok()?,
                Some(Binding::Many(trees) | Binding::Set(trees)) => {
                    let values = trees.iter().map(|tree| said(tree).value());
                    data::tuple(values.collect::<Result<Vec<_>, _>>().ok()?).ok()?
                }
                Some(Binding::Row(entries)) => {
                    let entries = entries.iter().map(|(label, tree)| {
                        (Syntax::Reference(label.clone()), tree.clone().into_owned())
                    });
                    said(&Syntax::Map(entries.collect())).value().ok()?
                }
                Some(Binding::Nothing) => continue,
                None => match self.asked.tied.iter().find(|(tied, _)| tied == name) {
                    Some((_, tree)) => said(&fill_in(tree, held, "", Order::Written).ok()?)
                        .value()
                        .ok()?,
                    None => continue,
                },
            };
            found.push((part(at), value));
        }
        data::map(found).ok()
    }
}

impl Rule {
    /// The parts of a rule, which stand in any order: what it deduces first, or
    /// what fires it first and what it writes last.
    pub(super) fn parts(&self) -> Vec<Member> {
        let said = |word, facts: &[Member]| {
            let said = |fact: &Member| Member {
                word: Some(word),
                ..fact.clone()
            };
            facts.iter().map(said).collect::<Vec<_>>()
        };
        let fires = |member: &Member| match (&member.word, &member.written) {
            (None, Some(Written::Fact(said))) => self.on.contains(&said.the),
            _ => false,
        };
        let (mut parts, others): (Vec<_>, Vec<_>) = self.when.iter().cloned().partition(fires);
        parts.extend(others);
        if !self.writes {
            let mut deduced = said("deduce", &self.assert);
            deduced.extend(parts);
            return deduced;
        }
        parts.extend(said("assert", &self.assert));
        parts.extend(said("retract", &self.retract));
        parts
    }

    /// Its primitive form.
    fn primitive(&self) -> Option<Syntax> {
        let mut entries = Vec::new();
        for (key, set) in [
            ("when", &self.when),
            ("assert", &self.assert),
            ("retract", &self.retract),
        ] {
            if set.is_empty() {
                continue;
            }
            let forms = set.iter().map(|member| {
                let tree = match (&member.primitive, &member.written) {
                    (Some(tree), _) | (None, Some(Written::Other(tree))) => tree.clone(),
                    _ => return member.form(),
                };
                Some(member.wrap(tree))
            });
            let forms = forms.collect::<Option<Vec<_>>>()?;
            entries.push((Syntax::Reference(key.into()), crate::phase::set(forms)));
        }
        if !self.on.is_empty() {
            entries.push((Syntax::Reference("on".into()), firing(self.on.clone())));
        }
        let word = if self.writes { "induce" } else { "deduce" };
        Some(apply(word, vec![Syntax::Map(entries)]))
    }
}

/// `held` of its own trees.
fn owned(held: Bindings) -> Bindings<'static> {
    (held.into_iter())
        .map(|(name, binding)| (name, binding.into_owned()))
        .collect()
}

impl Rule {
    /// Its form as an author writes it; `None` where a part of it has none, or
    /// nothing says what fires one that writes.
    pub(super) fn form(&self) -> Option<Syntax> {
        if self.writes && self.on.is_empty() {
            return None;
        }
        let written = |member: Member| member.written.is_some().then(|| member.form())?;
        let items = self.parts().into_iter().map(written);
        Some(apply("rule", items.collect::<Option<_>>()?))
    }
}
