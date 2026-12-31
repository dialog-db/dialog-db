//! An order of a body's variables and premises that follows neither the
//! order the premises are written in nor what the variables are called.
//!
//! What a refusal names is chosen by it, so a body is refused in the same
//! words however its author wrote it.

use dialog_common::{Arrange as _, Gather as _};
use std::collections::{BTreeMap, BTreeSet};

use crate::syntax::{Syntax, unwritten};

/// The place of each variable of a body: a number that says where it stands
/// in the premises, and beside what. Two variables have one place where
/// nothing told them apart, as `?a` and `?b` in `(?a :x/n ?v) (?b :x/n ?v)`.
/// They may still stand differently: each variable of a ring of six and of
/// two rings of three has the same beside it, however far one looks.
pub(crate) struct Places(BTreeMap<String, usize>);

impl Places {
    /// The places of the variables of `body`. Each starts out alike, and is
    /// told apart by the premises it stands in, the others in them placed as
    /// they are so far, until that tells no more of them apart.
    pub(crate) fn of(body: &[Syntax]) -> Self {
        let occurring: Vec<Vec<String>> = body.iter().map(occurring).collect();
        let names: BTreeSet<&String> = occurring.iter().flatten().gather();
        let known: BTreeMap<&String, usize> = names
            .iter()
            .enumerate()
            .map(|(at, name)| (*name, at))
            .gather();
        // A premise is printed once, with no name for its variables: a number for
        // what it says of any, and which variable is at each place of one.
        let said: Vec<String> = body.iter().map(blanked).collect();
        let said = numbered(&said);
        let premises: Vec<(usize, Vec<usize>)> = said
            .into_iter()
            .zip(&occurring)
            .map(|(said, names)| (said, names.iter().map(|name| known[name]).collect()))
            .collect();
        let mut places = vec![0; known.len()];
        let mut apart = 1;
        while apart < places.len() {
            // What each premise is with its variables placed, by number.
            let placed: Vec<(usize, Vec<usize>)> = premises
                .iter()
                .map(|(said, at)| (*said, at.iter().map(|at| places[*at]).collect()))
                .collect();
            let placed = numbered(&placed);
            // Where each variable stands: its place so far, and each premise
            // it stands in, at which of the places there.
            let mut stands: Vec<(usize, Vec<(usize, usize)>)> =
                places.iter().map(|place| (*place, Vec::new())).collect();
            for ((_, names), premise) in premises.iter().zip(placed) {
                for (blank, name) in names.iter().enumerate() {
                    stands[*name].1.push((premise, blank));
                }
            }
            for (_, stands) in &mut stands {
                stands.arrange();
            }
            places = numbered(&stands);
            let told = places.iter().max().map_or(0, |last| last + 1);
            if told == apart {
                break;
            }
            apart = told;
        }
        Places(names.into_iter().cloned().zip(places).collect())
    }

    /// What `premise` is ordered by among the others: what it says of any
    /// variables, then the places of its own. Two that nothing tells apart go
    /// by their own text.
    pub(crate) fn of_premise(&self, premise: &Syntax) -> (String, Vec<usize>, String) {
        let places = occurring(premise)
            .iter()
            .map(|name| self.0.get(name).copied().unwrap_or(usize::MAX))
            .collect();
        (blanked(premise), places, premise.to_string())
    }

    /// What the variable `name` is ordered by among the others, those an
    /// author wrote first. Two that nothing tells apart go by their names.
    pub(crate) fn of_variable(&self, name: &str) -> (bool, usize, String) {
        let place = self.0.get(name).copied().unwrap_or(usize::MAX);
        (unwritten(name), place, name.to_string())
    }
}

/// The variable at each place of `premise` that holds one.
fn occurring(premise: &Syntax) -> Vec<String> {
    let mut found = Vec::new();
    premise.variables(&mut found);
    found
}

/// `premise` as text, with every variable `?`, a variable of no name. An author
/// can write no such one, and a `_` stays one: it is no variable.
fn blanked(premise: &Syntax) -> String {
    let blanks = occurring(premise)
        .into_iter()
        .map(|name| (name, Syntax::Variable(String::new())))
        .collect();
    crate::pattern::replaced(premise, &blanks).to_string()
}

/// Each of `these` as the number it has among them, those that are equal one
/// number.
fn numbered<T: Ord>(these: &[T]) -> Vec<usize> {
    let kinds: BTreeSet<&T> = these.iter().gather();
    let numbers: BTreeMap<&T, usize> = kinds
        .into_iter()
        .enumerate()
        .map(|(at, kind)| (kind, at))
        .gather();
    these.iter().map(|this| numbers[this]).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ordered(body: &str) -> Vec<String> {
        let body = crate::parse(body).expect("a body");
        let places = Places::of(&body);
        let mut names: Vec<String> = places.0.keys().cloned().collect();
        names.sort_by_key(|name| places.of_variable(name));
        names
    }

    /// A variable's place is told by what is joined to it, however far off.
    #[dialog_common::test]
    fn it_places_variables_by_where_they_stand() {
        let written = ordered("(?a :x/n ?v) (?b :x/n ?w) (?v :x/n ?c) (?w :x/n ?d) (?d :x/t ?e)");
        let turned = ordered("(?p :x/t ?a) (?q :x/n ?p) (?s :x/n ?q) (?r :x/n ?t) (?t :x/n ?z)");
        // `?a ?v ?c` is the chain of two, `?b ?w ?d ?e` the other.
        let names = [
            ("a", "r"),
            ("v", "t"),
            ("c", "z"),
            ("b", "s"),
            ("w", "q"),
            ("d", "p"),
            ("e", "a"),
        ];
        let names: BTreeMap<&str, &str> = names.into_iter().collect();
        let written: Vec<&str> = written.iter().map(|name| names[name.as_str()]).collect();
        assert_eq!(written, turned);
    }
}
