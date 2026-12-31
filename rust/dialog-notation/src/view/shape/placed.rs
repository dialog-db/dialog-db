//! An order of a shape's variables that does not hang on what they are called.
//!
//! A shape is stored as rules, and which variables tell its rows apart stands
//! in them in some order. A name is no part of what a rule means, so the order
//! is told from where each variable stands.

use dialog_common::{Arrange as _, Gather as _};
use std::collections::{BTreeMap, BTreeSet};

use super::names;
use crate::primitive::QUOTE;
use crate::syntax::{Parameters, Syntax};

/// How many ways [`least`] goes through at most, for one variable to place.
const WAYS: usize = 100;

/// `names`, in an order that says nothing of what they are called: those of
/// `before` as they stand there, then each by how `premises` read it, beside
/// which of the ones already told apart, and where they read several alike, by
/// how `shape`, all its premises and its value, does. Two that nothing but
/// their names tells apart are the same either way.
///
/// Only of a shape with more than [`WAYS`] ways to tell variables apart that
/// are read alike and yet are not the same, circles of several lengths over
/// one relation, may the names decide.
pub(in crate::view) fn placed(
    names: impl IntoIterator<Item = String>,
    before: &[String],
    premises: &[Syntax],
    shape: &[Syntax],
) -> Vec<String> {
    let mut left: BTreeSet<String> = names.into_iter().gather();
    let mut order: Vec<String> = Vec::new();
    for name in before {
        if left.remove(name) {
            order.push(name.clone());
        }
    }
    if left.len() > 1 {
        let mut told: Vec<String> = Vec::new();
        for name in before {
            if !told.contains(name) {
                told.push(name.clone());
            }
        }
        while left.len() > 1 {
            let alike = first(left.iter().cloned().collect(), &told, premises);
            let next = match alike.as_slice() {
                [only] => only.clone(),
                _ => least(alike, &told, shape),
            };
            left.remove(&next);
            told.push(next.clone());
            order.push(next);
        }
    }
    order.extend(left);
    order
}

/// Those of `names` that `premises` read as the first of them, `told` being
/// told apart.
fn first(mut names: Vec<String>, told: &[String], premises: &[Syntax]) -> Vec<String> {
    let classes = classes(told, premises);
    let class = |name: &String| classes.get(name).copied();
    let least = names.iter().map(class).min().flatten();
    names.retain(|name| class(name) == least);
    names
}

/// The one of `alike` to place first: the one `shape` reads as the first, and
/// of several, the one that `shape` is written least with once every variable
/// is told apart from it on.
fn least(alike: Vec<String>, told: &[String], shape: &[Syntax]) -> String {
    let mut ways = WAYS;
    let alike = distinguished(first(alike, told, shape), shape);
    let mut written = |name: &String| {
        let mut told = told.to_vec();
        told.push(name.clone());
        written(told, shape, &mut ways)
    };
    match alike.as_slice() {
        [only] => only.clone(),
        _ => alike
            .iter()
            .min_by_key(|name| written(name))
            .cloned()
            .unwrap_or_default(),
    }
}

/// `shape` with each variable called by its place, `told` first, in the least
/// of the `ways` there are to place those that are read alike.
fn written(told: Vec<String>, shape: &[Syntax], ways: &mut usize) -> Vec<String> {
    let classes = classes(&told, shape);
    let mut held: BTreeMap<usize, Vec<String>> = BTreeMap::new();
    for (name, class) in &classes {
        held.entry(*class).or_default().push(name.clone());
    }
    let Some(alike) = held.into_values().find(|names| names.len() > 1) else {
        *ways = ways.saturating_sub(1);
        return called(shape, &|name| of_class(name, &classes));
    };
    let mut least: Option<Vec<String>> = None;
    for name in distinguished(alike, shape) {
        if least.is_some() && *ways == 0 {
            break;
        }
        let mut told = told.clone();
        told.push(name);
        let found = written(told, shape, ways);
        if least.as_ref().is_none_or(|least| found < *least) {
            least = Some(found);
        }
    }
    least.unwrap_or_default()
}

/// `names` without each that can change places with one before it and leave
/// `shape` as it is.
fn distinguished(names: Vec<String>, shape: &[Syntax]) -> Vec<String> {
    let same = called(shape, &|name| name.to_string());
    let mut kept: Vec<String> = Vec::new();
    for name in names {
        let changes = |other: &String| {
            let swapped = called(shape, &|read| match read {
                read if read == name => other.clone(),
                read if read == other => name.clone(),
                read => read.to_string(),
            });
            swapped != same
        };
        if kept.iter().all(changes) {
            kept.push(name);
        }
    }
    kept
}

/// The premises of `shape` with each variable called what `call` says, each
/// once, in the order of what that writes.
fn called(shape: &[Syntax], call: &dyn Fn(&str) -> String) -> Vec<String> {
    let written = shape.iter().map(|tree| called_by(tree, call).to_string());
    let written: BTreeSet<String> = written.gather();
    written.into_iter().collect()
}

fn of_class(name: &str, classes: &BTreeMap<String, usize>) -> String {
    format!("of{}", classes.get(name).copied().unwrap_or(0))
}

/// The variables `premises` read, each with the class of those read alike:
/// one of `told` is a class of its own, and any other is told by the premises
/// it stands in, each counted once however often it is written, and the
/// classes of what stands beside it there.
fn classes(told: &[String], premises: &[Syntax]) -> BTreeMap<String, usize> {
    let mut read: Vec<(Vec<String>, &Syntax)> = Vec::new();
    for premise in premises {
        if !read.iter().any(|(_, other)| *other == premise) {
            read.push((names(premise), premise));
        }
    }
    let all: BTreeSet<&String> = read.iter().flat_map(|(names, _)| names).gather();
    let mut classes: BTreeMap<String, usize> = all
        .iter()
        .map(|name| {
            let at = told.iter().position(|told| told == *name);
            ((*name).clone(), at.unwrap_or(told.len()))
        })
        .collect();
    let mut many = 0;
    loop {
        let marks: BTreeMap<&String, (usize, Vec<String>)> = all
            .iter()
            .map(|name| {
                let call = |other: &str| match other == name.as_str() {
                    true => "this".to_string(),
                    false => of_class(other, &classes),
                };
                let mut stands: Vec<String> = read
                    .iter()
                    .filter(|(names, _)| names.contains(name))
                    .map(|(_, premise)| called_by(premise, &call).to_string())
                    .collect();
                stands.arrange();
                (*name, (classes[*name], stands))
            })
            .collect();
        let distinct: BTreeSet<&(usize, Vec<String>)> = marks.values().gather();
        if distinct.len() == many {
            return classes;
        }
        many = distinct.len();
        let rank: BTreeMap<_, usize> = distinct.into_iter().zip(0..).gather();
        classes = marks
            .iter()
            .map(|(name, mark)| ((*name).clone(), rank[mark]))
            .collect();
    }
}

/// `tree` with each variable called what `call` says, the entries of a record
/// in the order of their keys.
fn called_by(tree: &Syntax, call: &dyn Fn(&str) -> String) -> Syntax {
    let inner = |tree: &Syntax| called_by(tree, call);
    match tree {
        Syntax::Variable(name) => Syntax::Variable(call(name)),
        // What a quote holds is a value: a `?x` in it is a symbol.
        Syntax::Application(..) if tree.applies() == Some(QUOTE) => tree.clone(),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(inner(operator)),
            Parameters {
                items: operand.items.iter().map(inner).collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(term, value)| (term.clone(), inner(value)))
                    .collect(),
            },
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(inner).collect()),
        Syntax::Map(entries) => {
            let mut entries: Vec<_> = entries
                .iter()
                .map(|(key, value)| (inner(key), inner(value)))
                .collect();
            entries.arrange_by_key(|(key, value)| (key.to_string(), value.to_string()));
            Syntax::Map(entries)
        }
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse;

    fn one(text: impl AsRef<str>) -> Syntax {
        parse(text.as_ref()).unwrap().remove(0)
    }

    /// Variables stand in one order whatever they are called: by the ones
    /// placed before them, then by how they are read.
    #[dialog_common::test]
    fn it_places_variables_by_how_they_are_read() {
        let order = |called: [&str; 4]| {
            let [p, a, b, c] = called;
            let premises = [
                one(format!("(?{p} :x/to* ?{a})")),
                one(format!("(?{a} :x/to* ?{b})")),
                one(format!("(?{c} :x/by {{:m ?{b} :k ?{a}}})")),
            ];
            let names = [c, b, a].map(str::to_string);
            let placed = placed(names, &[p.to_string()], &premises, &premises);
            let at = |name: &String| called.iter().position(|called| called == name);
            placed.iter().map(at).collect::<Vec<_>>()
        };
        let first = order(["p", "a", "b", "c"]);
        assert_eq!(first.len(), 3);
        for called in [
            ["a", "b", "c", "p"],
            ["z", "y", "x", "w"],
            ["b", "z", "a", "q"],
        ] {
            assert_eq!(order(called), first, "{called:?}");
        }
    }

    /// Where the premises a row reads tell two variables apart by nothing but
    /// how many they lead to, by what only the value shows of them, or by the
    /// length of the circle they stand in, that places them. Two that change
    /// places and leave the shape as it is stand either way.
    #[test]
    fn it_places_variables_read_alike_by_the_whole_shape() {
        let two = ["pa", "pb", "ac", "ad", "be"];
        let circles = ["pa", "pb", "pc", "pd", "pe", "ab", "ba", "cd", "de", "ec"];
        let same = ["pa", "pb", "pc", "pd", "pe", "pf", "pg", "ph", "pi", "pj"];
        for (ways, value, own) in [
            (&two[..], "?p", 5),
            (&two[..2], "{:many (count ?b)}", 2),
            (&circles, "?p", 5),
            (&same, "?p", 10),
        ] {
            let order = |by: &str| {
                let call = |at: u8| char::from(by.as_bytes()[usize::from(at - b'a')]);
                let whole = |at: char| if at == 'p' { 'q' } else { call(at as u8) };
                let mut shape: Vec<Syntax> = ways
                    .iter()
                    .map(|way| {
                        let mut ends = way.chars().map(whole);
                        let (from, to) = (ends.next().unwrap(), ends.next().unwrap());
                        one(format!("(?{from} :x/to* ?{to})"))
                    })
                    .collect();
                let premises = shape.clone();
                let value = match value {
                    "?p" => "?q".to_string(),
                    _ => format!("{{:many (count ?{})}}", whole('b')),
                };
                shape.push(one(value));
                let names = (0..own).map(|at| whole(char::from(b'a' + at)).to_string());
                let placed = placed(names, &["q".to_string()], &premises, &shape);
                let at = |name: &str| placed.iter().position(|placed| placed == name);
                called(&shape, &|name| format!("{:?}", at(name)))
            };
            let first = order("abcdefghij");
            for called in ["jihgfedcba", "badcfehgji", "cadbgejfih", "ebcadjgihf"] {
                assert_eq!(order(called), first, "{ways:?} {called}");
            }
        }
    }
}
