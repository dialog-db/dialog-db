//! An order of a body's variables and premises that follows neither the
//! order the premises are written in nor what the variables are called.
//!
//! What a refusal names is chosen by it, so a body is refused in the same
//! words however its author wrote it.

use std::collections::{BTreeMap, BTreeSet};

use crate::syntax::{Syntax, unwritten};

/// Where a variable stands: its place so far, and each premise it stands in,
/// with the others placed, beside which of the variables there it is.
type Stands = (usize, Vec<(String, usize)>);

/// The place of each variable of a body: a number that says where it stands
/// in the premises, and beside what. Two variables have one place only where
/// nothing told them apart, as `?a` and `?b` in `(?a :x/n ?v) (?b :x/n ?v)`.
pub(crate) struct Places(BTreeMap<String, usize>);

impl Places {
    /// The places of the variables of `body`. Each starts out alike, and is
    /// told apart by the premises it stands in, the others in them placed as
    /// they are so far, until that tells no more of them apart.
    pub(crate) fn of(body: &[Syntax]) -> Self {
        let occurring: Vec<Vec<String>> = body
            .iter()
            .map(|premise| {
                let mut found = Vec::new();
                premise.variables(&mut found);
                found
            })
            .collect();
        let mut places = Places(
            occurring
                .iter()
                .flatten()
                .map(|name| (name.clone(), 0))
                .collect(),
        );
        let mut apart = 1;
        while apart < places.0.len() {
            let mut seen: BTreeMap<&String, Stands> = places
                .0
                .iter()
                .map(|(name, place)| (name, (*place, Vec::new())))
                .collect();
            for (premise, names) in body.iter().zip(&occurring) {
                let text = places.text(premise);
                for (at, name) in names.iter().enumerate() {
                    if let Some((_, stands)) = seen.get_mut(name) {
                        stands.push((text.clone(), at));
                    }
                }
            }
            for (_, stands) in seen.values_mut() {
                stands.sort();
            }
            let kinds: BTreeSet<&Stands> = seen.values().collect();
            let numbered: BTreeMap<_, usize> = kinds
                .iter()
                .enumerate()
                .map(|(at, kind)| (*kind, at))
                .collect();
            let next = seen
                .iter()
                .map(|(name, kind)| ((*name).clone(), numbered[kind]))
                .collect();
            let told = numbered.len();
            places = Places(next);
            if told == apart {
                break;
            }
            apart = told;
        }
        places
    }

    /// `premise` with the place of each variable for its name.
    fn text(&self, premise: &Syntax) -> String {
        let named = self
            .0
            .iter()
            .map(|(name, place)| (name.clone(), Syntax::Variable(place.to_string())))
            .collect();
        crate::pattern::replaced(premise, &named).to_string()
    }

    /// What `premise` is ordered by among the others: what it says of any
    /// variables, then the places of its own. Two that nothing tells apart go
    /// by their own text.
    pub(crate) fn of_premise(&self, premise: &Syntax) -> (String, String, String) {
        let blank = self.0.keys().map(|name| (name.clone(), Syntax::Blank));
        let said = crate::pattern::replaced(premise, &blank.collect());
        (said.to_string(), self.text(premise), premise.to_string())
    }

    /// What the variable `name` is ordered by among the others, those an
    /// author wrote first. Two that nothing tells apart go by their names.
    pub(crate) fn of_variable(&self, name: &str) -> (bool, usize, String) {
        let place = self.0.get(name).copied().unwrap_or(usize::MAX);
        (unwritten(name), place, name.to_string())
    }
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
