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
use crate::view::shape::{Shaped, reaches};
use crate::{Analyzer, Error, Step, Syntax};

/// What a form compiled to, and how many shapes had changed by then.
struct Compiled {
    steps: Result<Vec<Step>, Error>,
    after: usize,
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
          (?c :card/title ?ct) (?c :card/list ?l))
        (rule (deduce (?b :board/loud ?bn)) (?b :board/name ?bn))
        (select (?b :board/name ?n))
        (select (?b :board/loud ?n))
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
