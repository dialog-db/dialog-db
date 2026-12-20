//! Analysis: the second phase, from syntax trees to analyzed trees.
//!
//! The analyzer is given the trees a document parsed to. A rule about
//! syntax among them is kept as a definition; every other tree is
//! rewritten by the definitions in force until it is a rule of the
//! primitive. What comes back is those rules, the analyzed trees, and
//! what the definitions said about the document.
//!
//! The definitions are held here, in memory. They are to be read from a
//! replica, which is why this phase and not the others is the one that
//! reads a database.

use std::collections::{BTreeMap, BTreeSet};

use crate::diagnostic::{Diagnostic, Severity};
use crate::expand::Expander;
use crate::phase::claim::Clause;
use crate::written::Segment;
use crate::{Error, Syntax};

/// What analysis made of a document.
///
/// Plumbing: an embedder applies a document with [`stage`](crate::stage)
/// and [`answer`](crate::answer), and should prefer them over this.
#[derive(Clone, Debug, PartialEq)]
pub struct Analysis {
    /// The analyzed trees: every one a rule of the primitive forms, in the order
    /// their forms were written. A form several definitions take is a
    /// rule a definition. None when any tree of the document is
    /// refused.
    pub analyzed: Vec<Syntax>,
    /// For each analyzed tree, which tree of the document it came of.
    pub origin: Vec<usize>,
    /// Each tree of the document that came to a rule an earlier tree
    /// came to as well, a rule, a concept or a query written again, with
    /// that earlier tree: the rule is analyzed once, at the earlier tree.
    /// A write written again is analyzed again, in its place.
    pub repeats: Vec<(usize, usize)>,
    /// Everything there is to say about the document, each with the
    /// way to the form it is about: every refusal, in the order of
    /// their trees, and then what the definitions said without
    /// refusing.
    pub diagnostics: Vec<Diagnostic>,
}

impl Analysis {
    /// The refusals: the diagnostics that are errors.
    pub fn refusals(&self) -> impl Iterator<Item = &Diagnostic> {
        self.diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.severity() == Severity::Error)
    }
}

/// The second phase, with the definitions it has been given.
#[derive(Clone, Debug)]
pub struct Analyzer {
    expander: Expander,
    /// The rules whose value is structured, by their relation: what a
    /// select of one is kept by.
    shapes: std::collections::BTreeMap<String, crate::view::shape::Shaped>,
    /// The analyzed trees of the rules this analyzer kept on a branch,
    /// beside the entities of the rules each was installed as, which read
    /// what is stored of each relation they name: a relation one of them
    /// reads or writes is never kept as a shape after, which stores
    /// nothing, until those rules are retracted.
    stored: Vec<(Vec<dialog_corpus::Entity>, crate::syntax::Syntax)>,
    /// The clauses of concepts a document defined that are kept for the
    /// documents after it ([`crate::phase::Relations::bindings`]), beside
    /// the entities of the rules the concept was installed as and the
    /// relation it concludes: a clause every rule of which is retracted
    /// is forgotten.
    clauses: Vec<(Vec<dialog_corpus::Entity>, String, Clause)>,
    /// The commands the host serves, by attribute: a send of one is read,
    /// by the host, though no rule reads it ([`serving`](Self::serving)).
    served: std::collections::BTreeSet<String>,
}

impl Analyzer {
    pub(crate) fn relations(&self) -> &crate::phase::Relations {
        &self.expander.relations
    }

    pub(crate) fn document_claims(&self) -> &[(usize, crate::phase::Claim)] {
        &self.expander.document_claims
    }

    /// `text` with each derived attribute's relation this analyzer made
    /// written as the name it is written by, `list/count-open`, in place
    /// of the hash that names it: for what is shown of the trees compiled
    /// for Dialog-DB, [`crate::Checked::analyzed`]. Refusals from `check`
    /// and answers are written so already.
    pub fn spelled(&self, text: &str) -> String {
        crate::syntax::told(text)
    }

    /// An analyzer that knows the core forms, and reads views under no
    /// renderer's policy: a `ui` view is refused as
    /// [`Error::Unchecked`] until it is given one with
    /// [`with_policies`](Self::with_policies).
    pub fn new() -> Result<Self, Error> {
        Ok(Analyzer {
            expander: Expander::new()?,
            shapes: std::collections::BTreeMap::new(),
            stored: Vec::new(),
            clauses: Vec::new(),
            served: std::collections::BTreeSet::new(),
        })
    }

    /// This analyzer, for a host that serves the commands `attributes`
    /// name, each by the attribute its claim stores it under,
    /// `xyz.counter/reset`: the host reads a send of one, so the check
    /// says "no rule reads this command" ([`crate::Diagnostic::unread`])
    /// only of a send neither a rule nor the host reads. A command it
    /// does not name, one declared under another attribute or misspelled
    /// in its claim, is said so still.
    pub fn serving<I, S>(mut self, attributes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.served.extend(
            attributes
                .into_iter()
                .map(|attribute| attribute.into().trim_start_matches(':').to_string()),
        );
        self
    }

    /// Whether the host serves the command stored under `attribute`
    /// ([`serving`](Self::serving)).
    pub(crate) fn serves(&self, attribute: &str) -> bool {
        self.served.contains(attribute)
    }

    /// This analyzer, reading a view's template under `policies`: each
    /// display's renderer's. For HTML, `dialog_html::policies()`.
    pub fn with_policies(mut self, policies: crate::view::policy::Policies) -> Self {
        self.expander.policies = policies;
        self
    }

    /// This analyzer, expanding the forms of `expander`'s word by it: a
    /// display macro a host supplies, `view/tui`, beside the `view/html`
    /// every analyzer knows ([`crate::phase::Macro`]). A form of that
    /// word is checked by it and expanded to what it gives, a `concept`
    /// for a display macro; nothing after expansion asks which macro it
    /// was.
    ///
    /// A macro for a word the prelude's rules about syntax expand, or a
    /// built-in macro already registered expands, `view/html`, is
    /// refused, [`Error::Builtin`], and nothing is registered: it would
    /// take every form of the word from the rule, or silently replace
    /// the macro ([`crate::phase::Rules::with_macro`]).
    pub fn with_macro(
        mut self,
        expander: impl crate::phase::Macro + 'static,
    ) -> Result<Self, Error> {
        self.expander.agreed = self.expander.agreed.clone().with_macro(expander)?;
        Ok(self)
    }

    /// The policies it reads views under.
    pub(crate) fn policies(&self) -> &crate::view::policy::Policies {
        &self.expander.policies
    }

    /// The rules whose value is structured, by their relation.
    pub(crate) fn shapes(&self) -> &std::collections::BTreeMap<String, crate::view::shape::Shaped> {
        &self.shapes
    }

    /// Keep `shaped`, so that a select of its relation is kept by it.
    pub(crate) fn keep_shape(&mut self, shaped: &crate::view::shape::Shaped) {
        self.shapes.insert(shaped.name.clone(), shaped.clone());
    }

    /// The relations a read of which holds one value a subject though the
    /// analyzed form reads it `(:many …)`: every concept and claim of a
    /// record whose claim is cardinality one, by attribute. A concept's
    /// claim is unless its name is starred; a claim declared `:many` is
    /// not, star or not.
    pub(crate) fn functional(&self) -> std::collections::BTreeSet<String> {
        self.expander.relations.functional()
    }

    /// What each fold a premise reads in an aggregator's place is answered
    /// as by a select reporting it ([`crate::phase::Relations::folded`]).
    pub(crate) fn folded(&self) -> &std::collections::BTreeMap<String, (String, String)> {
        self.expander.relations.folded()
    }

    /// Keep `tree`, the analyzed tree of a rule kept on a branch as the
    /// rules `rules`, of the tree `origin` of the document last
    /// analyzed: the clauses of a concept that tree defined are tied to
    /// those rules ([`unrule`](Self::unrule)).
    pub(crate) fn keep_stored(
        &mut self,
        origin: usize,
        tree: &crate::syntax::Syntax,
        rules: Vec<dialog_corpus::Entity>,
    ) {
        for (at, relation, clause) in self.expander.relations.fresh() {
            if *at == origin {
                self.clauses
                    .push((rules.clone(), relation.clone(), clause.clone()));
            }
        }
        self.stored.push((rules, tree.clone()));
    }

    /// Forget the rule kept on a branch that was installed as `rule`, now
    /// retracted: it reads nothing stored any more, and a clause of a
    /// concept no rule kept installs any more no longer refuses a read
    /// of the concept.
    pub(crate) fn unrule(&mut self, rule: &dialog_corpus::Entity) {
        self.stored.retain(|(rules, _)| !rules.contains(rule));
        let (gone, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.clauses)
            .into_iter()
            .partition(|(rules, _, _)| rules.contains(rule));
        self.clauses = kept;
        for (_, relation, clause) in gone {
            let still = self
                .clauses
                .iter()
                .any(|(_, other, kept)| *other == relation && *kept == clause);
            if !still {
                self.expander.relations.forget_bindings(&relation, &clause);
            }
        }
    }

    /// The sends the document this analyzer last checked makes, each by
    /// the tree that makes it and the attribute it writes.
    pub(crate) fn sent(&self) -> &[(usize, String)] {
        &self.expander.sent
    }

    /// Whether a rule kept on a branch through this analyzer, and not
    /// retracted since, reads `attribute` as a premise.
    pub(crate) fn kept_reading(&self, attribute: &str) -> bool {
        use crate::phase::primitive::{Definition, Premise, The};
        self.stored.iter().any(|(_, tree)| {
            Definition::read(tree).is_ok_and(|definition| {
                definition
                    .when
                    .iter()
                    .chain(&definition.unless)
                    .any(|premise| {
                        matches!(premise, Premise::Fact(fact)
                            if matches!(&fact.the, The::Attribute(read) if read == attribute))
                    })
            })
        })
    }

    /// The first rule kept on a branch that reads or writes `relation`.
    pub(crate) fn stored_reading(&self, shaped: &crate::view::shape::Shaped) -> bool {
        let only = std::collections::BTreeMap::from([(shaped.name.clone(), shaped.clone())]);
        self.stored
            .iter()
            .any(|(_, tree)| crate::view::shape::reads(tree, &only).is_some())
    }

    /// Keep no shape of `relation`.
    pub(crate) fn forget_shape(&mut self, relation: &str) {
        self.shapes.remove(relation);
    }

    /// Analyze `trees`: keep the definitions among them, and give every
    /// other analyzed.
    ///
    /// Analysis does not stop at a refusal. It goes on to the end of
    /// the document and says every one, so an editor can show them all.
    /// A document with a refusal in it is refused whole: none of its
    /// trees comes back analyzed and none of its definitions is kept,
    /// so the same document can be analyzed again once it is mended.
    ///
    /// Plumbing: an embedder applies a document with [`stage`](crate::stage)
    /// and [`answer`](crate::answer), and should prefer them over this.
    pub fn analyze(&mut self, trees: &[Syntax]) -> Analysis {
        let mut trial = self.expander.clone();
        // The document's forms are bounded together, each within its own
        // bound and a grant for each (`phase::expand::WALK_GRANT`).
        let (analyzed, diagnostics) =
            crate::pattern::bounded(crate::phase::expand::DOCUMENT_WORK, 0, || {
                trial.check(trees.to_vec())
            })
            .0;
        let analysis = Analysis {
            analyzed,
            origin: trial.origin().to_vec(),
            repeats: trial.repeats().to_vec(),
            diagnostics,
        };
        if analysis.refusals().next().is_some() {
            return Analysis {
                analyzed: Vec::new(),
                origin: Vec::new(),
                repeats: Vec::new(),
                ..analysis
            };
        }
        self.expander = trial;
        analysis
    }

    /// What `trees` analyze to, with nothing of them kept: the
    /// analyzer is as it was.
    pub(crate) fn trial(&self, trees: &[Syntax]) -> Analysis {
        let mut trial = self.expander.clone();
        let (analyzed, diagnostics) = trial.check(trees.to_vec());
        Analysis {
            analyzed,
            origin: trial.origin().to_vec(),
            repeats: trial.repeats().to_vec(),
            diagnostics,
        }
    }

    /// Forget what the forms `refused` of the document last analyzed
    /// form by form were recorded as using: a form refused after
    /// analysis, when it was compiled, installed nothing.
    pub(crate) fn forget(&mut self, refused: &BTreeSet<usize>) {
        self.expander.forget_uses(refused);
    }

    /// Analyze `trees` form by form. A form that is refused gives no
    /// analyzed tree, and every other form gives its own; each refusal
    /// says the way to the form it is about. What the forms define is
    /// kept, so the analyzer is not left as it was when a form is
    /// refused, as it is by [`analyze`](Self::analyze).
    ///
    /// Two forms that define one name are both refused, whichever comes
    /// first, and what neither defines is analyzed without them: which
    /// of them would stand would depend on their order.
    pub(crate) fn analyze_forms(&mut self, trees: &[Syntax]) -> Analysis {
        // Each form is judged apart: a guaranteed base of its own and a
        // burst pool the forms share, both lasting every pass. A walk
        // taken again in a later pass does no work and is not charged
        // again, but gives the pool its surplus once a pass, so what the
        // passes may burn grows with them: one pass's grants for each,
        // linear in the passes, as the pass loop's own cost is (#1141;
        // `phase::expand::FORM_WORK`). The document's bound holds what no
        // walk of a form does.
        let _forget = crate::phase::expand::forget_walks();
        crate::pattern::bounded(crate::phase::expand::DOCUMENT_WORK, 0, || {
            crate::pattern::apart(
                crate::phase::expand::FORM_WORK,
                crate::phase::expand::DOCUMENT_WORK,
                || self.analyze_forms_within(trees),
            )
        })
        .0
    }

    /// [`analyze_forms`](Self::analyze_forms), within the work it bounds.
    fn analyze_forms_within(&mut self, trees: &[Syntax]) -> Analysis {
        let before = self.expander.clone();
        let mut skipping: BTreeMap<usize, Error> = BTreeMap::new();
        // The refusals of each form refused, as they were first said: a
        // form refused declares nothing, so the document is analyzed
        // again without it, and what is said of it is what was.
        let mut said: BTreeMap<usize, Vec<Diagnostic>> = BTreeMap::new();
        let at = |diagnostic: &Diagnostic| match diagnostic.path.first() {
            Some(Segment::Item(at)) if diagnostic.severity() == Severity::Error => Some(*at),
            _ => None,
        };
        loop {
            crate::pattern::next_pass();
            let (analyzed, diagnostics) = self.expander.check(trees.to_vec());
            let twice = std::mem::take(&mut self.expander.twice);
            if twice.is_empty() {
                let refused: BTreeSet<usize> = diagnostics
                    .iter()
                    .filter_map(at)
                    .filter(|at| !skipping.contains_key(at))
                    .collect();
                if refused.is_empty() {
                    let mut diagnostics: Vec<Diagnostic> = diagnostics
                        .into_iter()
                        .filter(|diagnostic| {
                            at(diagnostic).is_none_or(|at| !said.contains_key(&at))
                        })
                        .collect();
                    diagnostics.extend(said.into_values().flatten());
                    // The refusals first, in the order of their forms.
                    diagnostics.sort_by_key(|diagnostic| match at(diagnostic) {
                        Some(at) => (0, at),
                        None => (1, 0),
                    });
                    return Analysis {
                        analyzed,
                        origin: self.expander.origin().to_vec(),
                        repeats: self.expander.repeats().to_vec(),
                        diagnostics,
                    };
                }
                for form in refused {
                    let of: Vec<Diagnostic> = diagnostics
                        .iter()
                        .filter(|diagnostic| at(diagnostic) == Some(form))
                        .cloned()
                        .collect();
                    let error = of
                        .iter()
                        .find_map(|diagnostic| diagnostic.refusal.clone())
                        .unwrap_or_else(|| {
                            Error::Refused(
                                of.first().map(|d| d.message.clone()).unwrap_or_default(),
                            )
                        });
                    skipping.insert(form, error);
                    said.insert(form, of);
                }
                self.expander = before.clone();
                self.expander.skipping = skipping.clone();
                continue;
            }
            for (first, second, error) in twice {
                skipping.entry(first).or_insert_with(|| error.clone());
                skipping.entry(second).or_insert(error);
            }
            self.expander = before.clone();
            self.expander.skipping = skipping.clone();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::written::{Point, Segment, Span};
    use crate::{parse, parse_written};

    /// A warning says the way to the form it is about, which the
    /// mapping the parser gave turns into a place in the text. An
    /// analyzed tree says which tree it came of.
    #[dialog_common::test]
    fn it_says_where_the_form_a_warning_is_about_is() -> Result<(), Error> {
        let text = "(concept (todo/add text: ?x)
  (xyz.todo.add/text of: ?c is: ?x in: :channel cardinality: :many))

(rule (assert (todo/add text: ?x))
  (xyz.draft ?t text: ?x))
";
        let (trees, written) = parse_written(text)?;
        let analysis = Analyzer::new()?.analyze(&trees);
        let [warning] = analysis.diagnostics.as_slice() else {
            panic!("one warning: {:?}", analysis.diagnostics);
        };
        assert_eq!(warning.message, "no rule reads this command");
        assert_eq!(
            warning.path,
            vec![Segment::Item(1), Segment::Item(0), Segment::Item(0)]
        );
        assert_eq!(
            written.span(&warning.path),
            Some(Span {
                start: Point {
                    line: 3,
                    column: 14
                },
                end: Point {
                    line: 3,
                    column: 33
                },
            })
        );
        // The concept is kept as a definition, so the one analyzed tree
        // is the rule's.
        assert_eq!(analysis.origin, vec![1]);
        Ok(())
    }

    #[dialog_common::test]
    fn it_gives_an_analyzed_tree_a_form_and_keeps_a_definition() -> Result<(), Error> {
        let mut analyzer = Analyzer::new()?;
        let analysis = analyzer.analyze(&parse(
            "(concept (task ?t title: ?x)
               (xyz.todo ?t text: ?x))
             (select (task ?t title: ?x))",
        )?);
        assert!(analysis.diagnostics.is_empty());
        assert_eq!(
            analysis.analyzed,
            parse("(rule (report (xyz.todo ?t text: ?x)) (xyz.todo ?t text: ?x))")?
        );
        Ok(())
    }

    #[dialog_common::test]
    fn it_says_what_nothing_defines_and_where() -> Result<(), Error> {
        let mut analyzer = Analyzer::new()?;
        let analysis = analyzer.analyze(&parse("(rule (report (xyz.a ?x n: ?n)) (nonesuch ?x))")?);
        let [refused] = analysis.diagnostics.as_slice() else {
            panic!("one refusal: {:?}", analysis.diagnostics);
        };
        assert_eq!(refused.severity(), Severity::Error);
        assert!(matches!(&refused.refusal, Some(Error::Unknown(_))));
        assert_eq!(refused.path, vec![Segment::Item(0), Segment::Item(1)]);
        assert_eq!(refused.form.as_ref(), parse("(nonesuch ?x)")?.first());
        assert!(analysis.analyzed.is_empty());
        Ok(())
    }

    /// Analysis goes on past a refusal and says every one, each with
    /// where it is. A document with a refusal in it is refused whole:
    /// nothing of it comes back analyzed and no definition of it is
    /// kept, so it can be analyzed again once it is mended.
    #[dialog_common::test]
    fn it_says_every_refusal_of_a_document_and_keeps_nothing_of_it() -> Result<(), Error> {
        let broken = "(concept (todo ?t text: ?x)
  (xyz.todo/text of: ?t is: ?x as: :text cardinality: :one))

(rule (all (assert (xyz.todo ?t text: ?x))
           (retract (xyz.draft ?t text: ?x)))
  (xyz.draft ?t text: ?x))

(select (todo ?t text: ?x))

(rule (xyz.seen ?t text: ?x)
  (todo ?t text: ?x)
  (frobnicate ?t))
";
        let mut analyzer = Analyzer::new()?;
        let (trees, written) = parse_written(broken)?;
        let analysis = analyzer.analyze(&trees);
        let refusals: Vec<&Diagnostic> = analysis.refusals().collect();
        let [several, unknown] = refusals.as_slice() else {
            panic!("two refusals: {:?}", analysis.diagnostics);
        };
        // `(all …)` is no form: a name nothing defines, as `frobnicate`.
        assert!(
            matches!(&several.refusal, Some(Error::Unknown(said)) if said.starts_with("(all ")),
            "{several:?}"
        );
        assert_eq!(
            several.path,
            vec![Segment::Item(1), Segment::Item(0)],
            "{several:?}"
        );
        assert_eq!(
            written.span(&several.path).map(|span| span.start),
            Some(Point { line: 3, column: 6 })
        );
        assert!(matches!(&unknown.refusal, Some(Error::Unknown(_))));
        assert_eq!(unknown.path, vec![Segment::Item(3), Segment::Item(2)]);
        assert_eq!(
            written.span(&unknown.path),
            Some(Span {
                start: Point {
                    line: 11,
                    column: 2
                },
                end: Point {
                    line: 11,
                    column: 17
                },
            })
        );
        // The query in between is fine, and still nothing comes back.
        assert!(analysis.analyzed.is_empty());
        assert!(analysis.origin.is_empty());

        // The concept the refused document defined was not kept.
        let after = analyzer.analyze(&parse("(select (todo ?t text: ?x))")?);
        assert!(matches!(
            after
                .refusals()
                .next()
                .and_then(|refused| refused.refusal.as_ref()),
            Some(Error::Unknown(_))
        ));

        // Mended, the same document is analyzed, and its definition
        // kept.
        let mended = broken
            .replace("(rule (all (assert (xyz.todo ?t text: ?x))\n           (retract (xyz.draft ?t text: ?x)))", "(rule (assert (xyz.todo ?t text: ?x))")
            .replace("\n  (frobnicate ?t))", ")");
        let analysis = analyzer.analyze(&parse(&mended)?);
        assert!(
            analysis.diagnostics.is_empty(),
            "{:?}",
            analysis.diagnostics
        );
        assert_eq!(analysis.origin, vec![1, 2, 3]);
        let after = analyzer.analyze(&parse("(select (todo ?t text: ?x))")?);
        assert!(after.diagnostics.is_empty());
        assert_eq!(after.analyzed.len(), 1);
        Ok(())
    }

    /// `tree` with the variable `from` named `to`, as a caller that builds
    /// trees itself may name it.
    fn renamed(tree: &Syntax, from: &str, to: &str) -> Syntax {
        match tree {
            Syntax::Variable(name) if name == from => Syntax::Variable(to.into()),
            Syntax::Application(operator, operand) => Syntax::Application(
                Box::new(renamed(operator, from, to)),
                crate::syntax::Parameters {
                    items: operand
                        .items
                        .iter()
                        .map(|item| renamed(item, from, to))
                        .collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(label, term)| (label.clone(), renamed(term, from, to)))
                        .collect(),
                },
            ),
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| (renamed(key, from, to), renamed(value, from, to)))
                    .collect(),
            ),
            Syntax::Tuple(items) => {
                Syntax::Tuple(items.iter().map(|item| renamed(item, from, to)).collect())
            }
            other => other.clone(),
        }
    }

    /// Trees a caller builds itself, not read from text, may name a
    /// variable the notation makes, `?z[1]` or `?[source]b`, or a name
    /// under its namespace. Both entry points that take trees refuse
    /// them as the reader would never give them.
    #[dialog_common::test]
    fn it_refuses_trees_that_name_what_the_notation_makes() -> Result<(), Error> {
        let trees = parse(
            "(concept (memo ?t text: ?w) (xyz.memo/text of: ?t is: ?w as: :text cardinality: :one))
             (rule (xyz.out ?t v: ?w) (memo ?t text: ?w))",
        )?;
        for made in ["z[1]", "[source]b"] {
            let trees: Vec<Syntax> = trees.iter().map(|tree| renamed(tree, "w", made)).collect();
            for (entry, analysis) in [
                ("analyze", Analyzer::new()?.analyze(&trees)),
                ("analyze_forms", Analyzer::new()?.analyze_forms(&trees)),
            ] {
                assert!(
                    analysis.diagnostics.iter().any(|diagnostic| matches!(
                        &diagnostic.refusal,
                        Some(Error::Reserved(name)) if name == &format!("?{made}")
                    )),
                    "{entry} {made}: {:?}",
                    analysis.diagnostics
                );
                assert!(analysis.analyzed.is_empty(), "{entry} {made}");
            }
        }
        Ok(())
    }
}
