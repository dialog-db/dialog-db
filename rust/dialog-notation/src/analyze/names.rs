//! Which forms of a document may read what a form defines, by the names
//! they write: what a form refused can touch, and what a form must be read
//! beside to be judged as it is in the whole document.

use std::collections::{BTreeMap, BTreeSet};

use crate::Syntax;
use crate::phase::Rules;
use crate::phase::expand::{Rule, several};

/// The forms of a document by the names they write and define, themselves or
/// in what they expand to: a use of a macro names neither what its expansion
/// declares nor what it reads, wherever the macro was written. A name counts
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
    /// The names of `trees`, expanded by `rules`: the rules about syntax of
    /// the pass before, which walked each form, so that no walk is taken
    /// again.
    pub(super) fn of(trees: &[Syntax], rules: &Rules) -> Self {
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
            let (steps, _) = match Rule::is(tree) {
                true => Default::default(),
                false => rules.walk(tree),
            };
            let forms = || std::iter::once(tree).chain(steps.iter().map(|step| &step.form));
            let written = written_in(forms());
            let defined: BTreeSet<String> = forms().flat_map(defined_by).collect();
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

/// The names `form`, or each of the several it is, may define.
fn defined_by(form: &Syntax) -> BTreeSet<String> {
    if let Some(forms) = several(form) {
        return forms.iter().flat_map(defined_by).collect();
    }
    let Some(operand) = form.operand() else {
        return written_in([form]);
    };
    match (form.applies(), operand.items.first()) {
        (Some("select" | "assert" | "retract" | "induce" | "effect"), _) => BTreeSet::new(),
        // A rule written as a struct reads what is under `when`.
        (Some("concept" | "deduce"), Some(Syntax::Map(entries))) => written_in(
            (entries.iter())
                .filter(|(key, _)| match key {
                    Syntax::Reference(name) => name != "when",
                    key => key.as_label() != Some("when"),
                })
                .map(|(_, value)| value),
        ),
        (Some("concept" | "deduce"), head) => {
            written_in(head.into_iter().chain(operand.terms.values()))
        }
        // A claim defines what it names, and a macro's form may define
        // whatever it writes.
        _ => written_in(operand.items.iter().chain(operand.terms.values())),
    }
}

/// The names written in `parts`, each by its last part.
fn written_in<'a>(parts: impl IntoIterator<Item = &'a Syntax>) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let mut open: Vec<&Syntax> = parts.into_iter().collect();
    while let Some(part) = open.pop() {
        match part {
            // The keys of a rule written as a struct, `name` among them, are
            // no names it writes.
            Syntax::Application(_, operand)
                if part.applies() == Some("deduce")
                    && matches!(operand.items.first(), Some(Syntax::Map(_))) =>
            {
                open.extend(operand.items.iter().flat_map(|item| match item {
                    Syntax::Map(entries) => entries.iter().map(|(_, value)| value).collect(),
                    item => vec![item],
                }));
                open.extend(operand.terms.values());
            }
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
                found.extend(said.iter().map(|said| last(&said.key)));
                open.extend(said.iter().flat_map(|said| &said.values));
            }
            Syntax::Reference(name) => {
                found.insert(last(name));
            }
            other => found.extend(other.as_label().map(last)),
        }
    }
    // An operator of marks alone, `*`, names nothing.
    found.remove("");
    found
}

/// The last part of `name`, with no star, bang or colon, or the whole of it
/// where that part is nothing else.
fn last(name: &str) -> String {
    let bare = |name: &str| {
        name.trim_matches(|mark| matches!(mark, '*' | '!' | ':'))
            .to_string()
    };
    match bare(name.rsplit('/').next().unwrap_or(name)) {
        part if part.is_empty() => bare(name),
        part => part,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Analyzer, Error, Segment, check_forms};

    const DOCUMENT: &str = "(claim :c/base :the xyz.c/base :as text)
        (assert (?x :c/one ?v) (?x :c/base ?v))
        (assert (?x :c/two* ?v) (?x :c/one ?v))
        (assert (x:1 :c/two* 1))
        (select (?x :other/one ?v))";

    fn names() -> Names {
        Names::of(
            &crate::parse(DOCUMENT).expect("the document parses"),
            &Rules::prelude(),
        )
    }

    #[dialog_common::test]
    fn it_finds_the_forms_that_write_a_name_a_form_defines() {
        // A concept defines its head and what it reads is not touched by it.
        // The select is found though it reads another relation, as only the
        // last part of a name counts.
        let touched = names().touched(&BTreeSet::from([1]));
        assert_eq!(touched, Some(BTreeSet::from([1, 2, 4])));
        // A refusal of a relation called `name` touches its readers alone.
        let named = Names::of(
            &crate::parse(
                "(claim :c/name :the xyz.c/name :as text) (claim :c/age :the xyz.c/age :as natural)
                 (assert (?x :c/one ?v) (?x :c/age ?v))
                 (assert (?x :c/two ?v) (?x :c/name ?v))",
            )
            .expect("the document parses"),
            &Rules::prelude(),
        );
        let touched = named.touched(&BTreeSet::from([0]));
        assert_eq!(touched, Some(BTreeSet::from([0, 3])));
        // A write defines nothing.
        assert_eq!(names().touched(&BTreeSet::from([3])), Some(BTreeSet::new()));
    }

    #[dialog_common::test]
    fn it_reads_a_form_beside_all_that_defines_what_it_reads() {
        let write = BTreeSet::from([3]);
        assert_eq!(
            names().beside(&write, |_| false),
            BTreeSet::from([0, 1, 2, 3])
        );
        // What is gone defines nothing, nor does what only it read.
        assert_eq!(names().beside(&write, |at| at == 1), BTreeSet::from([2, 3]));
    }

    /// A form that reads what a macro of an earlier document declares, or reads
    /// by one, stands beside a refusal it is judged again for: the macro's use
    /// writes neither name.
    #[dialog_common::test]
    fn it_judges_a_form_again_beside_the_macros_of_an_earlier_document() -> Result<(), Error> {
        let mut analyzer = Analyzer::new()?;
        let earlier = analyzer.take(&crate::parse(
            "(claim :c/base :the xyz.c/base :as natural)
             (deduce {:when #{(expand (app/mk ?a))}
                      :assert #{(syntax (claim :k/made :the xyz.k/made :as natural))
                                (syntax (assert (?t ?a ?y) (?t :c/base ?y)))}
                      :name :app/mk})
             (deduce {:when #{(expand (app/rd ?a ?b))}
                      :assert #{(syntax (assert (?t ?a ?y) (?t ?b ?y) (?t :k/told ?y)))}
                      :name :app/rd})",
        )?);
        assert_eq!(earlier.refusals().next(), None);
        for (declares, reader) in [
            (
                "(app/mk :k/other)",
                "(assert (?x :c/reader ?v) (?x :c/two ?v) (?x :k/made ?v))",
            ),
            (
                "(app/mk :k/other)",
                "(select (?x :c/two ?v) (?x :k/made ?v))",
            ),
            (
                "(claim :k/told :the xyz.k/told :as natural)",
                "(app/rd :c/reader :c/two)",
            ),
        ] {
            let text = format!(
                "{declares}
                 (assert (?x :c/two ?v) (?x :c/nowhere ?v))
                 (assert (?x :c/two ?v) (?x :c/base ?v))
                 {reader}"
            );
            let checked = check_forms(&analyzer, &text);
            let refused: Vec<_> = checked
                .refusals()
                .map(|refusal| (refusal.path[..1].to_vec(), refusal.message.clone()))
                .collect();
            assert!(
                matches!(refused.as_slice(), [(at, said)]
                    if *at == [Segment::Item(1)] && said.starts_with(":c/nowhere ")),
                "{text}: {refused:?}"
            );
        }
        Ok(())
    }
}
