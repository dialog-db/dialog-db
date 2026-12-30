//! Which of the paths an address is, and what each variable takes of it.

use std::cmp::Reverse;
use std::collections::BTreeMap;

use dialog_corpus::Entity;

use crate::paths::decoded;

/// A stretch of an address.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Term {
    /// This text.
    Text(String),
    /// What the variable of this name takes.
    Take(String, Take),
}

/// How much a variable takes: up to the first occurrence of the text that
/// follows it, or the end, and never nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Take {
    /// Slashes are taken too. Else one is where it does not fit.
    pub(crate) slashes: bool,
    /// Only what is an entity is taken.
    pub(crate) entity: bool,
}

/// What an address is made of. No two variables stand side by side.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Route(Vec<Term>);

impl Route {
    pub(crate) fn new(terms: Vec<Term>) -> Self {
        Self(terms)
    }

    /// What each variable takes of `address`, as it is written there. None
    /// where the address is not this route from its start to its end.
    fn read<'a>(&'a self, address: &'a str) -> Option<BTreeMap<&'a str, &'a str>> {
        let mut took = BTreeMap::new();
        let mut left = address;
        for (at, term) in self.0.iter().enumerate() {
            match term {
                Term::Text(text) => left = left.strip_prefix(text.as_str())?,
                Term::Take(name, take) => {
                    let end = match self.0.get(at + 1) {
                        Some(Term::Text(text)) => left.find(text.as_str())?,
                        _ => left.len(),
                    };
                    let (is, after) = left.split_at(end);
                    let fits = (take.slashes || !is.contains('/'))
                        && (!take.entity || decoded(is).parse::<Entity>().is_ok());
                    if is.is_empty() || !fits {
                        return None;
                    }
                    // A variable written twice is one value.
                    if took
                        .insert(name.as_str(), is)
                        .is_some_and(|before| before != is)
                    {
                        return None;
                    }
                    left = after;
                }
            }
        }
        left.is_empty().then_some(took)
    }

    /// The order routes are tried in, the first being the most literal: one
    /// that takes nothing past a slash, then the one with more text of its
    /// own, then the one with fewer variables.
    fn rank(&self) -> (u8, Reverse<usize>, usize) {
        let (mut broadest, mut text, mut variables) = (0, 0, 0);
        for term in &self.0 {
            match term {
                Term::Text(is) => text += is.len(),
                Term::Take(_, take) => {
                    variables += 1;
                    broadest = broadest.max(if take.slashes { 2 } else { 1 });
                }
            }
        }
        (broadest, Reverse(text), variables)
    }
}

/// Routes and what each leads to, the most literal first.
#[derive(Clone, Debug)]
pub(crate) struct Table<V>(Vec<(Route, V)>);

impl<V> Default for Table<V> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<V> FromIterator<(Route, V)> for Table<V> {
    /// Two routes as literal keep the order they are given in.
    fn from_iter<I: IntoIterator<Item = (Route, V)>>(routes: I) -> Self {
        let mut routes: Vec<_> = routes.into_iter().collect();
        routes.sort_by_key(|(route, _)| route.rank());
        Self(routes)
    }
}

impl<V> Table<V> {
    /// What `address` leads to, and what each variable took of it. A slash at
    /// its end says nothing.
    pub(crate) fn find<'a>(
        &'a self,
        address: &'a str,
    ) -> Option<(&'a V, BTreeMap<&'a str, &'a str>)> {
        let address = match address.strip_suffix('/') {
            Some(before) if !before.is_empty() => before,
            _ => address,
        };
        let mut routes = self.0.iter();
        routes.find_map(|(route, to)| Some((to, route.read(address)?)))
    }
}
