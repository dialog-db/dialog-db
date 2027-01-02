//! What the forms of a document compile to, each compiled again only where a
//! shape it reaches has changed since.
//!
//! A form that reads a shaped rule's value compiles to what that rule is, and
//! may be written before it. So the forms are compiled over and over, until
//! every shape is kept, and once more in their order. What one compiles to
//! follows from the form and from the shapes it reaches alone, so a form that
//! reaches none is compiled once.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Entity;

use crate::analyze::deduced;
use crate::phase::answer::gathers_by;
use crate::phase::primitive::{Definition, Fact, Premise, The};
use crate::view::shape::{
    ShapeError, Shaped, everywhere, is_passed, is_view, reaches, says_html, selected,
};
use crate::{Analyzer, Error, Step, Syntax};

/// What a form compiled to, and how many shapes had changed by then.
struct Compiled {
    steps: Result<Vec<Step>, Error>,
    after: usize,
}

/// What a rule reads to conclude one relation, of what any rule concludes.
struct Read {
    the: String,
    reads: BTreeSet<String>,
    /// Whether it builds its value of many rows, or a page of what it reads.
    builds: bool,
    view: bool,
}

impl Read {
    /// Of the first fact `tree` deduces in the layer every read finds.
    fn of(tree: &Syntax) -> Option<Self> {
        let the = |fact: &Fact| match &fact.the {
            The::Attribute(the) if everywhere(&fact.layer) => Some(the.clone()),
            _ => None,
        };
        let definition = Definition::read(tree).ok()?;
        let fact = definition.assert.first()?;
        let concluded = deduced(tree);
        let own = the(fact).filter(|the| concluded.contains(the))?;
        let premises = definition.when.iter();
        let premises = premises.chain(definition.unless.iter().flatten());
        let reads = premises.filter_map(|premise| match premise {
            Premise::Fact(fact) => the(fact),
            _ => None,
        });
        let view = is_view(&fact.is) || is_passed(&fact.is);
        Some(Self {
            the: own,
            reads: reads.collect(),
            builds: view || (matches!(fact.is, Syntax::Map(_) | Syntax::Tuple(_)) && gathers(tree)),
            view,
        })
    }
}

/// Whether a part of `tree` gathers many rows into one value.
fn gathers(tree: &Syntax) -> bool {
    if gathers_by(tree) || crate::view::shape::is_repeat(tree) {
        return true;
    }
    match tree {
        Syntax::Application(operator, operand) => {
            let mut parts = operand.items.iter().chain(operand.terms.values());
            gathers(operator) || parts.any(gathers)
        }
        Syntax::Map(entries) => entries.iter().any(|(key, is)| gathers(key) || gathers(is)),
        Syntax::Tuple(items) => items.iter().any(gathers),
        Syntax::Said(form, _) => gathers(form),
        _ => false,
    }
}

/// What is found of the forms of one document before they are taken in order.
pub(super) struct Foreseen {
    /// The shapes kept before. A view of the document supersedes the one of its
    /// relation where it differs.
    prior: BTreeMap<String, Shaped>,
    /// Each shape kept in place of another or of none, by its relation, with
    /// the form that defines it, in the order they were kept.
    changed: Vec<(usize, String)>,
    /// The relations that several rules conclude, those kept before among
    /// them, and a list or a record one of them builds: no shape stands for
    /// what all of them conclude.
    shared: BTreeSet<String>,
    /// The relations rules of the document conclude as no view.
    beside: BTreeSet<String>,
    /// By the form's place among the trees.
    compiled: BTreeMap<usize, Compiled>,
}

impl Foreseen {
    /// Keep under `analyzer` every shape the forms `trees` of one document
    /// define, before any of them is compiled in its order, so that what a
    /// form means does not hang on where it is written: a select or a rule
    /// written before the rule kept as a shape reads that shape, as one after
    /// it does.
    pub fn of<'t>(
        trees: impl Iterator<Item = &'t Syntax> + Clone,
        analyzer: &mut Analyzer,
    ) -> Self {
        let mut foreseen = Self {
            prior: analyzer.shapes().clone(),
            changed: Vec::new(),
            shared: BTreeSet::new(),
            beside: BTreeSet::new(),
            compiled: BTreeMap::new(),
        };
        // A shape that calls another is laid out once that one is kept, so
        // the forms are passed over until no pass keeps another.
        let mut defined: BTreeSet<String> = BTreeSet::new();
        loop {
            let before = (defined.len(), foreseen.shared.len());
            for (at, tree) in trees.clone().enumerate() {
                let steps = foreseen.steps(at, tree, analyzer);
                for step in steps.iter().flatten() {
                    if let Step::Shaped(shaped) = step
                        && defined.insert(shaped.name.clone())
                    {
                        foreseen.keep(at, shaped, analyzer);
                    }
                }
                let after = foreseen.changed.len();
                foreseen.compiled.insert(at, Compiled { steps, after });
            }
            foreseen.share(trees.clone(), analyzer);
            // One laid out with a shape put in that stands no more is laid out
            // and kept again.
            let shapes = analyzer.shapes();
            defined.retain(|name| shapes.contains_key(name) || foreseen.shared.contains(name));
            if (defined.len(), foreseen.shared.len()) == before {
                foreseen.refuse_circles(trees, analyzer);
                return foreseen;
            }
        }
    }

    /// Keep no shape of a list or a record that another rule concludes too, of
    /// the document `trees` or of those `analyzer` keeps.
    fn share<'t>(&mut self, trees: impl Iterator<Item = &'t Syntax>, analyzer: &mut Analyzer) {
        let built = analyzer
            .shapes()
            .values()
            .filter(|shaped| !shaped.is_view());
        let built: BTreeSet<String> = built.map(|shaped| shaped.name.clone()).collect();
        if built.is_empty() {
            return;
        }
        let mut concluded: BTreeMap<String, BTreeSet<Vec<Entity>>> = BTreeMap::new();
        for (at, tree) in trees.enumerate() {
            let steps = self.compiled.get(&at).map(|compiled| &compiled.steps);
            let rules = steps.into_iter().flatten().flatten();
            let rules: Vec<Entity> = rules
                .filter_map(|step| match step {
                    Step::Deduce(rule) => Some(rule.this()),
                    Step::Shaped(shaped) => Some(shaped.rule()?.this()),
                    _ => None,
                })
                .collect();
            if rules.is_empty() {
                continue;
            }
            for relation in deduced(tree) {
                if built.contains(&relation) {
                    concluded.entry(relation).or_default().insert(rules.clone());
                }
            }
        }
        for (relation, rules) in concluded {
            let mut all = analyzer.rules_of(&relation);
            all.extend(rules.iter().map(Vec::as_slice));
            if all.len() > 1 {
                let gone = analyzer.unshape(&relation);
                self.changed
                    .extend(gone.into_iter().map(|name| (usize::MAX, name)));
                self.shared.insert(relation);
            }
        }
    }

    /// Refuse each form of `trees` that closes a circle in which a list, a
    /// count or a page is built of its own value, where a relation of the
    /// circle has several rules: a shape of each finds the others
    /// ([`crate::view::shape::recursive`]), and of those none is kept.
    fn refuse_circles<'t>(&mut self, trees: impl Iterator<Item = &'t Syntax>, analyzer: &Analyzer) {
        let trees: Vec<(usize, Read)> = trees
            .enumerate()
            .filter(|(at, _)| {
                let compiled = self.compiled.get(at);
                let steps = compiled.and_then(|compiled| compiled.steps.as_ref().ok());
                steps.is_some_and(|steps| {
                    let mut steps = steps.iter();
                    steps.any(|step| matches!(step, Step::Shaped(_) | Step::Deduce(_)))
                })
            })
            .filter_map(|(at, tree)| Some((at, Read::of(tree)?)))
            .collect();
        if trees.is_empty() {
            return;
        }
        // A view kept before is gone where the document has one in its place.
        let gone = |read: &Read| {
            let drawn = |kept: &Shaped| kept.is_view();
            read.view
                && trees
                    .iter()
                    .any(|(_, tree)| tree.view && tree.the == read.the)
                && self.prior.get(&read.the).is_some_and(drawn)
        };
        let kept = analyzer.kept_rules();
        let kept: Vec<Read> = kept
            .filter_map(|(_, tree)| Read::of(tree))
            .filter(|read| !gone(read))
            .collect();
        let rules: Vec<&Read> = trees.iter().map(|(_, read)| read).chain(&kept).collect();
        let plain = trees.iter().filter(|(_, rule)| !rule.view);
        self.beside = plain.map(|(_, rule)| rule.the.clone()).collect();
        // What `from` come to read through the rules, `from` among them where
        // a circle leads back.
        let reached = |from: &BTreeSet<String>| {
            let mut seen = from.clone();
            let mut open: Vec<String> = from.iter().cloned().collect();
            while let Some(the) = open.pop() {
                for rule in rules.iter().filter(|rule| rule.the == the) {
                    for read in &rule.reads {
                        if seen.insert(read.clone()) {
                            open.push(read.clone());
                        }
                    }
                }
            }
            seen
        };
        for (at, form) in &trees {
            let read = reached(&form.reads);
            if !read.contains(&form.the) {
                continue;
            }
            let circle: Vec<&&Read> = rules
                .iter()
                .filter(|rule| read.contains(&rule.the) && reached(&rule.reads).contains(&form.the))
                .collect();
            if circle.iter().any(|rule| rule.builds)
                && circle.iter().any(|rule| {
                    let same = |other: &&&Read| other.the == rule.the;
                    self.shared.contains(&rule.the) || rules.iter().filter(same).count() > 1
                })
                && let Some(compiled) = self.compiled.get_mut(at)
            {
                let reads = form.reads.iter().find(|read| {
                    let from = BTreeSet::from([(*read).clone()]);
                    reached(&from).contains(&form.the)
                });
                compiled.steps = Err(ShapeError::Recursive {
                    premise: format!(":{}", reads.unwrap_or(&form.the)),
                    relation: form.the.clone(),
                }
                .into());
            }
        }
    }

    /// Whether the select `tree` is read, not drawn: what a query concludes,
    /// and a view that it asks for no markup, where a rule that is no view
    /// answers too.
    pub fn is_read(&self, tree: &Syntax, analyzer: &Analyzer) -> bool {
        let Some(read) = selected(tree) else {
            return false;
        };
        // What a query concludes is laid over its read alone.
        if crate::phase::fold::is_queried(&read.relation) {
            return true;
        }
        let view = analyzer.shapes().get(&read.relation);
        if !view.is_some_and(Shaped::is_view) || says_html(read.term) {
            return false;
        }
        let of = |rule: &Read| rule.the == read.relation && !rule.view;
        self.beside.contains(&read.relation)
            || (analyzer.kept_rules()).any(|(_, tree)| Read::of(tree).as_ref().is_some_and(of))
    }

    /// Whether `shaped` is one of several rules of its relation, all of which
    /// answer.
    pub fn is_shared(&self, shaped: &Shaped) -> bool {
        !shaped.is_view() && self.shared.contains(&shaped.name)
    }

    /// The shape of `relation` kept before the document.
    pub fn prior(&self, relation: &str) -> Option<&Shaped> {
        self.prior.get(relation)
    }

    /// What `tree`, the form at `at`, compiles to under `analyzer`: what it
    /// did before, taken out, where no shape it reaches has changed since. Its
    /// own shape, kept since, is what it came to.
    pub fn steps(
        &mut self,
        at: usize,
        tree: &Syntax,
        analyzer: &Analyzer,
    ) -> Result<Vec<Step>, Error> {
        if let Some(Compiled { steps, after }) = self.compiled.remove(&at) {
            let changed = self.changed[after..].iter();
            let changed = changed.filter(|(by, _)| *by != at);
            let changed: BTreeSet<&str> = changed.map(|(_, relation)| relation.as_str()).collect();
            if !reaches(tree, &changed, analyzer.shapes()) {
                return steps;
            }
        }
        #[cfg(test)]
        tests::COMPILED.with(|compiled| compiled.set(compiled.get() + 1));
        crate::compile::compiled_with(tree, analyzer.shapes(), crate::phase::compile::Lowers::Now)
    }

    /// Keep `shaped`, which the form at `at` defines, under `analyzer`.
    pub fn keep(&mut self, at: usize, shaped: &Shaped, analyzer: &mut Analyzer) {
        if self.is_shared(shaped) {
            return;
        }
        let kept = analyzer.shapes().get(&shaped.name);
        // A page draws the view, whatever else answers a read.
        if !shaped.is_view() && kept.is_some_and(Shaped::is_view) {
            self.shared.insert(shaped.name.clone());
            return;
        }
        if !kept.is_some_and(|kept| kept.reads_as(shaped)) {
            self.changed.push((at, shaped.name.clone()));
        }
        analyzer.keep_shape(shaped);
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::Foreseen;
    use crate::{Analyzer, Step};

    thread_local! {
        /// How many forms this thread compiled.
        pub(super) static COMPILED: Cell<usize> = const { Cell::new(0) };
    }

    /// A page that places a list that places a card, each written before the
    /// one it places, and beside them forms that read none of the three.
    const BACKWARD: &str = r#"
        (concept :board/name :the app.board/name :as text)
        (concept :list/board :the app.list/board :as entity)
        (concept :list/name :the app.list/name :as text)
        (concept :card/list :the app.card/list :as entity)
        (concept :card/title :the app.card/title :as text)
        (concept :board/page :the app.board/page :as any)
        (concept :list/value :the app.list/value :as any)
        (concept :card/value :the app.card/value :as any)
        (concept :board/loud :the app.board/loud :as text)
        (rule (deduce (?b :board/page {:title ?bn :lists [... (distinct ?list)]}))
          (?b :board/name ?bn) (?l :list/board ?b) (?l :list/value ?list))
        (rule (deduce (?l :list/value {:name ?ln :cards [... (distinct ?card)]}))
          (?l :list/name ?ln) (?c :card/list ?l) (?c :card/value ?card))
        (rule (deduce (?c :card/value {:title ?ct :lists [... (distinct ?l)]}))
          (?c :card/title ?ct) (?c :card/list* ?l))
        (rule (deduce (?b :board/loud ?bn)) (?b :board/name ?bn))
        (?b :board/name ?n)
        (?b :board/loud ?n)
    "#;

    /// What `steps` install and keep, a shape as the rules it is stored as.
    fn said(steps: &[Step]) -> Vec<String> {
        let said = |step: &Step| match step {
            Step::Deduce(rule) => rule.this().to_string(),
            Step::Shaped(shaped) => {
                let stored: Vec<_> = shaped.stored.iter().map(|rule| rule.this()).collect();
                format!("{} {} {stored:?}", shaped.name, shaped.value)
            }
            other => format!("{other:?}"),
        };
        steps.iter().map(said).collect()
    }

    #[test]
    fn it_compiles_a_form_again_only_for_a_shape_it_reaches() -> Result<(), crate::Error> {
        let mut analyzer = Analyzer::new()?;
        let analysis = analyzer.take(&crate::parse_document(BACKWARD).trees);
        assert!(
            analysis.diagnostics.is_empty(),
            "{:?}",
            analysis.diagnostics
        );
        let trees = analysis.analyzed;
        COMPILED.set(0);
        let mut foreseen = Foreseen::of(trees.iter(), &mut analyzer);
        let shaped = ["app.board/page", "app.list/value", "app.card/value"];
        assert!(
            shaped
                .iter()
                .all(|name| analyzer.shapes().contains_key(*name))
        );
        // The list once more for the card, and the page for both, as each is
        // kept after the form that places it is compiled.
        let once = trees.len();
        let again = COMPILED.get() - once;
        assert!((2..=3).contains(&again), "{again} compiled again");
        for (at, tree) in trees.iter().enumerate() {
            let kept = foreseen.steps(at, tree, &analyzer)?;
            let anew = crate::compile::compiled_with(
                tree,
                analyzer.shapes(),
                crate::phase::compile::Lowers::Now,
            )?;
            assert_eq!(said(&kept), said(&anew), "{tree}");
        }
        assert_eq!(
            COMPILED.get(),
            once + again,
            "nothing is compiled a last time"
        );
        Ok(())
    }
}
