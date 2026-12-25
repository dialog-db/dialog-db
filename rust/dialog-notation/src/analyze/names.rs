//! Which forms of a document may read what a form defines, by the names
//! they write: what a form refused can touch, and what a form must be read
//! beside to be judged as it is in the whole document.

use std::collections::{BTreeMap, BTreeSet};

use crate::Syntax;
use crate::phase::expand::Rule;

/// The forms of a document by the names they write and define. A name counts
/// by its last part, with no star or bang: a relation is read by the name its
/// claim gives it and by its attribute, which end alike. So more forms may
/// be found than read each other, and none that does is missed.
pub(super) struct Names {
    written: BTreeMap<usize, BTreeSet<String>>,
    readers: BTreeMap<String, BTreeSet<usize>>,
    definers: BTreeMap<String, BTreeSet<usize>>,
    defined: BTreeMap<usize, BTreeSet<String>>,
    /// The rules about syntax, which may expand any form.
    rules: BTreeSet<usize>,
}

impl Names {
    pub(super) fn of(trees: &[Syntax]) -> Self {
        let mut names = Names {
            written: BTreeMap::new(),
            readers: BTreeMap::new(),
            definers: BTreeMap::new(),
            defined: BTreeMap::new(),
            rules: BTreeSet::new(),
        };
        for (at, tree) in trees.iter().enumerate() {
            if Rule::is(tree) {
                names.rules.insert(at);
            }
            let written = written_in([tree]);
            let defined = match (tree.applies(), tree.operand()) {
                (Some("select" | "assert" | "retract" | "induce" | "effect"), _) => BTreeSet::new(),
                (Some("concept" | "deduce"), Some(operand))
                    if operand
                        .items
                        .first()
                        .is_some_and(|head| !matches!(head, Syntax::Map(_))) =>
                {
                    written_in(
                        operand
                            .items
                            .first()
                            .into_iter()
                            .chain(operand.terms.values()),
                    )
                }
                // A claim defines what it names, and a macro's form may
                // define whatever it writes.
                _ => written.clone(),
            };
            for name in &written {
                names.readers.entry(name.clone()).or_default().insert(at);
            }
            for name in &defined {
                names.definers.entry(name.clone()).or_default().insert(at);
            }
            names.written.insert(at, written);
            names.defined.insert(at, defined);
        }
        names
    }

    /// The forms that write a name one of `refused` defines. `None` where one
    /// is a rule about syntax, which touches any form.
    pub(super) fn touched(&self, refused: &BTreeSet<usize>) -> Option<BTreeSet<usize>> {
        if !refused.is_disjoint(&self.rules) {
            return None;
        }
        Some(
            refused
                .iter()
                .flat_map(|at| &self.defined[at])
                .filter_map(|name| self.readers.get(name))
                .flatten()
                .copied()
                .collect(),
        )
    }

    /// `forms`, with every form but `gone` that defines what one of them
    /// writes, what one of those writes, and so on, and the rules about
    /// syntax.
    pub(super) fn beside(
        &self,
        forms: &BTreeSet<usize>,
        gone: impl Fn(usize) -> bool,
    ) -> BTreeSet<usize> {
        let mut found: BTreeSet<usize> = BTreeSet::new();
        let mut asked: BTreeSet<&String> = BTreeSet::new();
        let mut open: Vec<usize> = forms.iter().chain(&self.rules).copied().collect();
        while let Some(at) = open.pop() {
            if gone(at) || !found.insert(at) {
                continue;
            }
            for name in &self.written[&at] {
                if asked.insert(name) {
                    open.extend(self.definers.get(name).into_iter().flatten());
                }
            }
        }
        found
    }
}

/// The names written in `parts`, each by its last part.
fn written_in<'a>(parts: impl IntoIterator<Item = &'a Syntax>) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let mut open: Vec<&Syntax> = parts.into_iter().collect();
    while let Some(part) = open.pop() {
        match part {
            Syntax::Application(operator, operand) => {
                open.push(operator);
                open.extend(&operand.items);
                found.extend(operand.terms.keys().map(|key| last(key)));
                open.extend(operand.terms.values());
            }
            Syntax::Tuple(items) => open.extend(items),
            Syntax::Map(entries) => {
                open.extend(entries.iter().flat_map(|(key, value)| [key, value]))
            }
            Syntax::Said(form, said) => {
                open.push(form);
                open.extend(said.iter().flat_map(|said| &said.values));
            }
            Syntax::Reference(name) => {
                found.insert(last(name));
            }
            other => found.extend(other.as_label().map(last)),
        }
    }
    found
}

/// The last part of `name`, with no star, bang or colon.
fn last(name: &str) -> String {
    let name = name.rsplit('/').next().unwrap_or(name);
    name.trim_matches(|mark| matches!(mark, '*' | '!' | ':'))
        .to_string()
}
