//! The three phases over one text, for whoever shows a document to its
//! author: an editor, a language server, a notebook.
//!
//! [`check`] parses a text, analyzes its trees and compiles the
//! analyzed trees. It gives what the document compiles to, and every
//! diagnostic of every phase with where in the text it is.

use crate::analyze::{Analyzer, Edition, Landing};
use crate::{Error, Syntax};
use std::collections::{BTreeMap, BTreeSet};
use std::iter::repeat_with;

use crate::compile::Step;
use crate::declare::{self, Declaration};
use crate::diagnostic::REFIRES;
use crate::diagnostic::{Diagnostic, Severity};
use crate::parse::parse_document;
use crate::phase::claim::respelled;
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::syntax::{CONCEPT, Parameters, WHILE};
#[cfg(feature = "repository")]
use crate::syntax_rules::{Origin, Origins};
use crate::written::{Segment, Written};
use dialog_corpus::{Entity, Value};

/// What the three phases made of a text.
#[derive(Debug, Clone)]
pub struct Checked {
    /// The analyzed trees the document came to, each with what the
    /// comments about the form it came of say as its `description:`.
    /// Nothing when any part of the document is refused. They are what
    /// is compiled for Dialog-DB, so a derived attribute in them is its
    /// relation, the hash: [`Analyzer::spelled`] writes one as a person
    /// reads it.
    pub(crate) analyzed: Vec<Syntax>,
    /// For each of `analyzed`, the top-level form it came of.
    pub(crate) analyzed_forms: Vec<usize>,
    /// What the analyzed trees compile to, in the order written.
    /// Nothing when any part of the document is refused.
    pub(crate) steps: Vec<Step>,
    /// For each of `steps`, the top-level form it came of, counted from
    /// 0 among the forms read.
    pub(crate) step_forms: Vec<usize>,
    /// Each form that came to a rule an earlier form came to as well, a
    /// rule, a concept or a query written again, with that earlier form:
    /// its steps are the earlier form's, given once. A write written
    /// again gives its steps again, in its place.
    pub(crate) repeats: Vec<(usize, usize)>,
    /// Whether the document was checked whole, by [`check`]: a refusal
    /// of any form refuses every form. False for [`check_forms`], where
    /// a refusal refuses its own form alone.
    pub(crate) whole: bool,
    /// What the document declares, in the order written: its concepts
    /// and commands, and its queries. Given whenever analysis refused
    /// nothing, whatever Dialog-DB's compiler refuses, so a back end
    /// that renders a view still reads it.
    pub(crate) declarations: Vec<Declaration>,
    /// For each of `declarations`, the top-level form it came of.
    pub(crate) declaration_forms: Vec<usize>,
    /// What the trees of the document leave out of its text.
    pub(crate) written: Written,
    /// The claims the document took from a database, by the name it uses
    /// each by.
    pub(crate) taken: Vec<crate::claimed::Taken>,
    /// What a database held under a name the document uses, set aside.
    pub(crate) set_aside: Vec<crate::claimed::SetAside>,
    /// The forms rules about syntax made of the document's, each name its
    /// rule's author claims marked with what it means there.
    #[cfg(feature = "repository")]
    pub(crate) made: Vec<Syntax>,
    /// Everything there is to say about the document, each with where
    /// in the text it is.
    pub(crate) diagnostics: Vec<Diagnostic>,
    /// The rows of `:syntax-origin*` of the compile: which rule about
    /// syntax concluded what of each form. Nothing where no rule about
    /// syntax was evaluated.
    #[cfg(feature = "repository")]
    pub(crate) origin: Origins,
    /// What the document defines and retracts, which
    /// [`Analyzer::applied`] puts in force.
    pub(crate) landing: Landing,
    /// What was in force in the analyzer it was checked by
    /// ([`Analyzer::is_current`]).
    pub(crate) edition: Edition,
}

/// What is said of each form, by the form.
type Relations = BTreeMap<usize, Vec<crate::syntax::Said>>;

impl Checked {
    /// Which rule about syntax concluded what of each form of the
    /// compile: the rows of `:syntax-origin*`, given by the compiler
    /// for this compile alone and held in no layer. Nothing where the
    /// text was checked with no rule about syntax evaluated.
    #[cfg(feature = "repository")]
    pub fn origin(&self) -> &[Origin] {
        self.origin.rows()
    }

    /// The analyzed trees the document came to, each with what the
    /// comments about the form it came of say as its `description:`.
    /// Nothing when any part of the document is refused.
    ///
    /// Plumbing: an embedder applies a document with [`stage`](crate::stage)
    /// and [`answer`](crate::answer), and should prefer them over this.
    pub fn analyzed(&self) -> &[Syntax] {
        &self.analyzed
    }

    /// What the analyzed trees compile to, in the order written.
    ///
    /// Plumbing: an embedder applies a document with [`stage`](crate::stage)
    /// and [`answer`](crate::answer), and should prefer them over this.
    pub fn steps(&self) -> &[Step] {
        &self.steps
    }

    /// For each of [`steps`](Self::steps), the top-level form it came of,
    /// counted from 0 among the forms read.
    ///
    /// Plumbing: an embedder applies a document with [`stage`](crate::stage)
    /// and [`answer`](crate::answer), and should prefer them over this.
    pub fn step_forms(&self) -> &[usize] {
        &self.step_forms
    }

    /// What the document declares, in the order written: its concepts
    /// and commands, and its queries.
    pub fn declarations(&self) -> &[Declaration] {
        &self.declarations
    }

    /// For each of [`declarations`](Self::declarations), the top-level
    /// form it came of.
    pub fn declaration_forms(&self) -> &[usize] {
        &self.declaration_forms
    }

    /// Whether claims, and what it says of them, are all the document
    /// writes: it may ask beside them. Where the commit of such a document
    /// cannot read a block of a remote that does not answer
    /// ([`CommitError::unfetched`](dialog_repository::CommitError::unfetched)),
    /// the document can be used all the same, with its claims saved later
    /// ([`Analyzer::applied_unsaved`]).
    #[cfg(feature = "repository")]
    pub fn only_claims(&self) -> bool {
        let claims = |declaration: &Declaration| matches!(declaration, Declaration::Claim(_));
        self.refusals().next().is_none()
            && self.declarations.iter().any(claims)
            && self.steps.iter().all(|step| match step {
                Step::Query(_) | Step::Subscribed(_) => true,
                Step::Relate(said) => crate::claimed::of_claim(said).is_some(),
                _ => false,
            })
    }

    /// The claims the document took from the database it was checked
    /// against ([`check_on`](crate::check_on)), for the names it uses and
    /// neither claims nor was given by an earlier document: which claim
    /// each name was.
    pub fn taken(&self) -> &[crate::claimed::Taken] {
        &self.taken
    }

    /// What that database held under a name the document uses and could not
    /// be used, each also said as a warning at the first form using the
    /// name.
    pub fn set_aside(&self) -> &[crate::claimed::SetAside] {
        &self.set_aside
    }

    /// Everything there is to say about the document, each with where in
    /// the text it is.
    pub fn diagnostics(&self) -> &[Diagnostic] {
        &self.diagnostics
    }

    /// The steps, to change: for the tests that make a step fail.
    #[cfg(feature = "inspect")]
    pub fn steps_mut(&mut self) -> &mut Vec<Step> {
        &mut self.steps
    }

    /// The refusals: the diagnostics that are errors.
    pub fn refusals(&self) -> impl Iterator<Item = &Diagnostic> {
        self.diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.severity() == Severity::Error)
    }

    fn of(
        analyzer: &Analyzer,
        mut parsed: crate::parse::Parsed,
    ) -> (Checked, Vec<Syntax>, Relations) {
        let (relations, misplaced) = crate::relate::take(&mut parsed.trees);
        parsed
            .diagnostics
            .extend(misplaced.into_iter().map(|mut said| {
                said.span = said.place(&parsed.written);
                said
            }));
        (
            Checked {
                analyzed: Vec::new(),
                analyzed_forms: Vec::new(),
                steps: Vec::new(),
                step_forms: Vec::new(),
                repeats: Vec::new(),
                whole: true,
                declarations: Vec::new(),
                declaration_forms: Vec::new(),
                written: parsed.written,
                taken: Vec::new(),
                set_aside: Vec::new(),
                #[cfg(feature = "repository")]
                made: Vec::new(),
                diagnostics: parsed.diagnostics,
                #[cfg(feature = "repository")]
                origin: Origins::default(),
                landing: Landing::default(),
                edition: analyzer.edition(),
            },
            parsed.trees,
            relations,
        )
    }

    /// The definitions the forms gave, by the form: the rules `installed`
    /// of each, the concepts and claims declared, and for a form of
    /// `repeats` those of the form it repeats.
    fn defined(
        &self,
        installed: BTreeMap<usize, BTreeSet<dialog_corpus::Entity>>,
        repeats: &[(usize, usize)],
    ) -> BTreeMap<usize, BTreeSet<dialog_corpus::Entity>> {
        let mut defined = installed;
        for (declaration, at) in self.declarations.iter().zip(&self.declaration_forms) {
            let entities = defined.entry(*at).or_default();
            match declaration {
                Declaration::Claim(claim) => {
                    entities.insert(claim.stored.this.clone());
                }
                Declaration::Concept(concept) => {
                    entities.extend(concept.descriptors.iter().map(|concept| concept.this()));
                }
            }
        }
        for (at, earlier) in repeats {
            let same = defined.get(earlier).cloned().unwrap_or_default();
            defined.entry(*at).or_default().extend(same);
        }
        defined
    }

    /// The claims declared, by the entity each is, as they are stored.
    fn claims(&self) -> BTreeMap<dialog_corpus::Entity, dialog_corpus::Value> {
        let claims = self.declarations.iter().filter_map(|given| match given {
            Declaration::Claim(claim) => Some(&claim.stored),
            Declaration::Concept(_) => None,
        });
        claims
            .map(|stored| (stored.this.clone(), stored.value.clone()))
            .collect()
    }

    /// The declarations of the forms `trees` analyzed to, a form in
    /// `refused` left out.
    ///
    /// A concept whose lines or read do not compile is refused, and the
    /// forms refused so are given back.
    fn declare(
        &mut self,
        trees: &[Syntax],
        analyzer: &Analyzer,
        refused: &BTreeSet<usize>,
    ) -> BTreeSet<usize> {
        let mut declared: Vec<(usize, Declaration)> = Vec::new();
        let mut failed = BTreeSet::new();
        for (at, claim) in analyzer.document_claims() {
            if refused.contains(at) {
                continue;
            }
            match declare::DeclaredClaim::new(claim, *at, &self.written) {
                Ok(claim) => declared.push((*at, Declaration::Claim(claim))),
                Err(error) => {
                    failed.insert(*at);
                    self.diagnostics.push(Diagnostic::refused(
                        Some(trees[*at].clone()),
                        vec![Segment::Item(*at)],
                        error,
                    ));
                }
            }
        }
        for (at, tree) in trees.iter().enumerate() {
            if tree.word() != Some(WHILE) || refused.contains(&at) {
                continue;
            }
            match declare::concept(tree, at, &self.written, analyzer) {
                Ok(Some(concept)) => declared.push((at, Declaration::Concept(concept))),
                Ok(None) => {}
                Err(error) => {
                    failed.insert(at);
                    self.diagnostics.push(Diagnostic::refused(
                        Some(tree.clone()),
                        vec![Segment::Item(at)],
                        error,
                    ));
                }
            }
        }
        declared.sort_by_key(|(at, _)| *at);
        for (at, declaration) in declared {
            self.declaration_forms.push(at);
            self.declarations.push(declaration);
        }
        failed
    }

    /// Which definitions of the document a later form of it retracts by
    /// their rules' entities, in the order written ([`Retracted`]). A rule
    /// one form defines, a second retracts and a third writes again stands;
    /// as it is installed where it is first written, its retraction is put
    /// before that.
    fn retracted(&mut self) -> Retracted {
        // Each rule the document retracts after it defines it last, with
        // the forms that retract it and those that define it.
        let mut taken: BTreeMap<Entity, (BTreeSet<usize>, BTreeSet<usize>)> = BTreeMap::new();
        let mut standing = BTreeSet::new();
        for (step, retracts) in self.steps.iter().zip(&self.step_forms) {
            let Step::Unrule(rule) = step else {
                continue;
            };
            let defining: BTreeSet<usize> = self
                .steps
                .iter()
                .zip(&self.step_forms)
                .filter(|(step, _)| installs(step).as_ref() == Some(rule))
                .map(|(_, at)| *at)
                .collect();
            let written: BTreeSet<usize> = self
                .repeats
                .iter()
                .filter(|(_, earlier)| defining.contains(earlier))
                .map(|(at, _)| *at)
                .chain(defining.iter().copied())
                .collect();
            if written.iter().any(|at| at > retracts) {
                standing.insert(rule.clone());
            } else if !written.is_empty() {
                let (by, _) = taken
                    .entry(rule.clone())
                    .or_insert_with(|| (BTreeSet::new(), written));
                by.insert(*retracts);
            }
        }
        // Of a form that stands for several rules, all go or none, whether the
        // compiler made them of it or a rule about syntax did.
        let mut found = Retracted::default();
        for (rule, (by, written)) in &taken {
            let of_one = |at: &usize| {
                let from = self.repeats.iter().filter(|(form, _)| form == at);
                let from = from.map(|(_, earlier)| *earlier).chain([*at]);
                let from: BTreeSet<usize> = from.map(|at| self.written.form_of(at)).collect();
                self.steps
                    .iter()
                    .zip(&self.step_forms)
                    .filter(|(step, form)| {
                        from.contains(&self.written.form_of(**form)) && !folds(step)
                    })
                    .filter_map(|(step, _)| installs(step))
                    .all(|other| taken.contains_key(&other))
            };
            if written.iter().all(of_one) {
                found.gone.extend(written);
                continue;
            }
            let relation = self
                .steps
                .iter()
                .find(|step| installs(step).as_ref() == Some(rule))
                .map(concluded)
                .unwrap_or_default();
            for at in by {
                let error = Error::RetractedPart(rule.to_string(), relation.clone());
                found.refused.entry(*at).or_insert(error);
            }
        }
        if !standing.is_empty() {
            let steps = std::mem::take(&mut self.steps);
            let forms = std::mem::take(&mut self.step_forms);
            let (first, then): (Vec<_>, Vec<_>) = steps.into_iter().zip(forms).partition(
                |(step, _)| matches!(step, Step::Unrule(rule) if standing.contains(rule)),
            );
            (self.steps, self.step_forms) = first.into_iter().chain(then).unzip();
        }
        found
    }

    /// Say each of `refused` of its form of `trees`, before what is said of
    /// a form after it.
    fn refuse(&mut self, refused: BTreeMap<usize, Error>, trees: &[Syntax]) {
        for (at, error) in refused {
            let mut diagnostic =
                Diagnostic::refused(trees.get(at).cloned(), vec![Segment::Item(at)], error);
            diagnostic.span = diagnostic.place(&self.written);
            self.say(diagnostic, at);
        }
    }

    /// Say `diagnostic`, a refusal of the form `at`, before what is said of
    /// a form after it.
    fn say(&mut self, diagnostic: Diagnostic, at: usize) {
        let place = self.diagnostics.iter().position(|said| {
            said.severity() != Severity::Error
                || matches!(said.path.first(), Some(Segment::Item(other)) if *other > at)
        });
        self.diagnostics
            .insert(place.unwrap_or(self.diagnostics.len()), diagnostic);
    }

    /// Give back what `read`, this document read whole, has of the forms
    /// `passed`, which this one was read without: each is applied where it
    /// is written, before the form that retracts it.
    fn put_back(&mut self, read: Checked, passed: &BTreeSet<usize>) {
        fn between<T>(
            kept: &mut Vec<T>,
            forms: &mut Vec<usize>,
            read: Vec<T>,
            of: Vec<usize>,
            passed: &BTreeSet<usize>,
        ) {
            for (item, at) in read.into_iter().zip(of) {
                if passed.contains(&at) {
                    // A rule's retraction put first stays first.
                    let place = forms.iter().rposition(|form| *form <= at);
                    let place = place.map_or(0, |place| place + 1);
                    kept.insert(place, item);
                    forms.insert(place, at);
                }
            }
        }
        between(
            &mut self.steps,
            &mut self.step_forms,
            read.steps,
            read.step_forms,
            passed,
        );
        between(
            &mut self.analyzed,
            &mut self.analyzed_forms,
            read.analyzed,
            read.analyzed_forms,
            passed,
        );
        between(
            &mut self.declarations,
            &mut self.declaration_forms,
            read.declarations,
            read.declaration_forms,
            passed,
        );
        let repeats = read.repeats.into_iter();
        self.repeats
            .extend(repeats.filter(|(at, _)| passed.contains(at)));
        self.repeats.sort();
    }
}

/// Parse, analyze and compile `text`, by the definitions in force in
/// `analyzer`. It changes none: what the document defines is in force
/// once its host says it is on the branch ([`Analyzer::applied`]).
///
/// A later phase runs when the one before it refused nothing, so a
/// refusal is not followed by the refusals it causes downstream. A
/// document with a refusal in it is refused whole: it compiles to
/// nothing, and defines nothing. To check it form by form, see
/// [`check_forms`].
pub fn check(analyzer: &Analyzer, text: &str) -> Checked {
    check_parsed(analyzer, parse_document(text))
}

/// [`check`] of `trees`, forms already built rather than read from text:
/// a send a page's event posts, built from what the page read
/// (`dialog_html::Command::send`). What the page read is a value in the
/// tree, never text the reader reads again, so nothing it holds can end
/// a word, open a form or start a comment. A diagnostic says where by
/// the way to its node alone: there is no text.
pub fn check_trees(analyzer: &Analyzer, trees: Vec<Syntax>) -> Checked {
    check_parsed(
        analyzer,
        crate::parse::Parsed {
            trees,
            written: Written::default(),
            diagnostics: Vec::new(),
        },
    )
}

/// [`check`] of a text already parsed, or of trees with what `written` says
/// of them.
pub(crate) fn check_parsed(analyzer: &Analyzer, parsed: crate::parse::Parsed) -> Checked {
    #[cfg(feature = "repository")]
    let parsed = match analyzer.is_for_lowered() {
        true => crate::syntax_rules::quoted_as_nodes(parsed),
        false => parsed,
    };
    let again = parsed.clone();
    let mut checked = checked_without(analyzer, parsed, BTreeSet::new());
    let Retracted { gone, refused } = checked.retracted();
    if !refused.is_empty() {
        checked.refuse(refused, &again.trees);
        checked.steps.clear();
        checked.step_forms.clear();
        checked.analyzed.clear();
        checked.analyzed_forms.clear();
        checked.repeats.clear();
        checked.landing = Landing::default();
        return checked;
    }
    if !gone.is_empty() {
        // Read again without the definitions it retracts after it writes
        // them: what uses one is refused, wherever it is written.
        let mut standing = checked_without(analyzer, again, gone.clone());
        if standing.refusals().next().is_none() {
            standing.retracted();
            standing.put_back(checked, &gone);
        }
        checked = standing;
    }
    checked
}

/// [`check_parsed`], of a document read as if its forms `passed` were not
/// written.
fn checked_without(
    analyzer: &Analyzer,
    parsed: crate::parse::Parsed,
    passed: BTreeSet<usize>,
) -> Checked {
    let (mut checked, trees, mut relations) = Checked::of(analyzer, parsed);
    relations.retain(|at, _| !passed.contains(at));
    if checked.refusals().next().is_some() {
        return checked;
    }
    let mut trial = analyzer.clone();
    trial.retract_first(&trees, &passed);
    let before = trial.retracts().then(|| trial.clone());
    trial.pass_over(passed.clone());
    let analysis = trial.take(&trees);
    checked.diagnostics = analysis.diagnostics.clone();
    if checked.refusals().next().is_none() {
        // A refusal is among the diagnostics, which refuse the whole.
        checked.declare(&trees, &trial, &passed);
    }
    let mut steps = Vec::new();
    let mut forms = Vec::new();
    let mut analyzed = Vec::new();
    let mut rules: BTreeMap<usize, BTreeSet<dialog_corpus::Entity>> = BTreeMap::new();
    let mut failed: BTreeSet<usize> = BTreeSet::new();
    let described_trees: Vec<Syntax> = analysis
        .analyzed
        .iter()
        .zip(&analysis.origin)
        .map(|(tree, origin)| described(tree, &checked.written, *origin))
        .collect();
    let Foreseen { prior, compiled } = foresee(described_trees.iter(), &mut trial);
    let foreseen = compiled.into_iter().map(Some).chain(repeat_with(|| None));
    // The rules kept on the branch, which read what is stored.
    let mut stored = Vec::new();
    let described_trees = described_trees.into_iter().zip(&analysis.origin);
    for ((tree, origin), foreseen) in described_trees.zip(foreseen) {
        let compiled = compiled_under(&tree, &mut trial, &prior, foreseen);
        if let Ok(steps) = &compiled
            && let rules = installed(steps)
            && !rules.is_empty()
        {
            stored.push((*origin, tree.clone(), rules));
        }
        analyzed.push(tree.clone());
        match compiled {
            Ok(compiled) => {
                rules
                    .entry(*origin)
                    .or_default()
                    .extend(crate::relate::rules(&compiled));
                checked
                    .diagnostics
                    .extend(warned(&compiled, &trees, *origin));
                checked
                    .diagnostics
                    .extend(unordered(&compiled, &trees, *origin, &trial));
                forms.extend(std::iter::repeat_n(*origin, compiled.len()));
                steps.extend(compiled);
            }
            // Said once of a form, however many rules it came to.
            Err(_) if failed.contains(origin) => {}
            Err(error) => {
                failed.insert(*origin);
                checked.diagnostics.extend(compile_refusals(
                    error,
                    &tree,
                    &trees,
                    *origin,
                    trial.relations(),
                ));
            }
        }
    }
    hold_folds(&mut steps, &forms, &mut trial);
    let laid = lay_folds(&mut steps, &mut forms, trial.folded());
    stored.retain(|(origin, _, rules)| {
        !rules
            .iter()
            .any(|rule| laid.contains(&(*origin, rule.clone())))
    });
    for (origin, error) in clashes(steps.iter().zip(forms.iter().copied()), &trees) {
        checked.diagnostics.push(Diagnostic::refused(
            trees.get(origin).cloned(),
            vec![Segment::Item(origin)],
            error,
        ));
    }
    // What is said of a form is judged once the forms themselves stand.
    if !relations.is_empty() && checked.refusals().next().is_none() {
        let defined = checked.defined(rules, &analysis.repeats);
        let (facts, refused) = crate::relate::relate(
            &relations,
            &defined,
            &checked.claims(),
            &BTreeSet::new(),
            &trial,
        );
        checked.diagnostics.extend(refused);
        crate::relate::place(&mut steps, &mut forms, facts);
    }
    checked
        .diagnostics
        .extend(unrevocable(&steps, &forms, &trees));
    for diagnostic in &mut checked.diagnostics {
        diagnostic.span = diagnostic.place(&checked.written);
        spell(diagnostic, &names(&analysis.analyzed));
    }
    if checked.refusals().next().is_none() {
        // In the document's order, as the branch applies it: a clause
        // stays kept while a rule that kept it stands once the whole
        // document is applied, so a rule retracted and then defined
        // again keeps its clause, and one defined and then retracted
        // does not.
        stored.sort_by_key(|(origin, _, _)| *origin);
        let mut pending = stored.into_iter().peekable();
        for (step, origin) in steps.iter().zip(&forms) {
            match step {
                Step::Relate(said) => trial.keep_name(said),
                Step::Unrule(rule) => {
                    trial.unname(rule);
                    trial.unclaim(rule, *origin);
                }
                Step::Shaped(shaped) => {
                    if let Some(superseded) = &shaped.replaced {
                        trial.supersede(&superseded.this());
                    }
                }
                _ => {}
            }
            if !matches!(step, Step::Revoke { .. }) {
                continue;
            }
            while let Some((at, tree, rules)) = pending.next_if(|(at, _, _)| at <= origin) {
                trial.keep_stored(at, &tree, rules);
            }
            // A rule the document defines again after retracting it
            // stands.
            trial.revoke(step, |rule| {
                pending.clone().any(|(_, _, rules)| rules.contains(rule))
            });
        }
        for (origin, tree, rules) in pending {
            trial.keep_stored(origin, &tree, rules);
        }
        trial.settle_derived();
        unread(&mut checked, &trees, &trial, &BTreeSet::new());
        unlike(&mut checked, &trees, &trial);
        older(&mut checked, &trees);
        constant(&mut checked, &trees);
        momentary(&mut checked, &trees);
        silenced(&mut checked, &trees, &trial);
        checked.analyzed = analyzed;
        said(&mut steps, &forms, &trees);
        checked.steps = steps;
        checked.step_forms = forms;
        checked.analyzed_forms = analysis.origin.clone();
        refiring(&mut checked, &trees, &trial);
        checked.repeats = analysis.repeats.clone();
        let before = before.as_ref().unwrap_or(analyzer);
        checked.landing = trial.landing(before, trees.len(), &BTreeSet::new());
    }
    checked
}

/// Lay the rules of the folds a select or a write with premises reads
/// (`crate::phase::fold`) over its read alone: each is a rule `steps`
/// would install, of the form, by `forms`, that asks or writes, and is
/// moved into the query's [`laid`](crate::Query::laid). A select stores
/// nothing. Every form reading a fold is given its rule
/// (`analyze::State::check`), so a rule a definition stores and a select lays
/// is stored by the one and laid by the other, in either order; one two
/// definitions store is installed once. Answers each rule moved or
/// dropped, by the form it was of.
fn lay_folds(
    steps: &mut Vec<Step>,
    forms: &mut Vec<usize>,
    folded: &BTreeMap<String, (String, String)>,
) -> BTreeSet<(usize, dialog_corpus::Entity)> {
    let mut entities = BTreeSet::new();
    // What a select reports of a fold, where the analyzer has met one.
    if !folded.is_empty() {
        for step in steps.iter_mut() {
            if let Step::Query(query) = step {
                query.answer_folds(folded);
            }
        }
    }
    let asking: BTreeSet<usize> = steps
        .iter()
        .zip(forms.iter())
        .filter(|(step, _)| matches!(step, Step::Query(_) | Step::Write(_)))
        .map(|(_, origin)| *origin)
        .collect();
    // A document whose forms that ask install no rule, and that installs
    // no rule twice, the document of nearly every check, moves nothing.
    let mut seen = BTreeSet::new();
    let moves = steps
        .iter()
        .zip(forms.iter())
        .any(|(step, origin)| match step {
            Step::Deduce(rule) => asking.contains(origin) || !seen.insert(rule.this()),
            _ => false,
        });
    if !moves {
        return entities;
    }
    let mut moved: BTreeMap<usize, Vec<dialog_query::DeductiveRule>> = BTreeMap::new();
    let mut installing: BTreeSet<dialog_corpus::Entity> = BTreeSet::new();
    let mut kept_steps = Vec::with_capacity(steps.len());
    let mut kept_forms = Vec::with_capacity(forms.len());
    for (step, origin) in std::mem::take(steps).into_iter().zip(std::mem::take(forms)) {
        match step {
            Step::Deduce(rule) if asking.contains(&origin) => {
                entities.insert((origin, rule.this()));
                moved.entry(origin).or_default().push(*rule);
            }
            // A rule two forms store is installed once.
            Step::Deduce(rule) if !installing.insert(rule.this()) => {
                entities.insert((origin, rule.this()));
            }
            step => {
                kept_steps.push(step);
                kept_forms.push(origin);
            }
        }
    }
    for (step, origin) in kept_steps.iter_mut().zip(&kept_forms) {
        let Some(rules) = moved.get(origin) else {
            continue;
        };
        match step {
            Step::Query(query) => query.laid.extend(rules.iter().cloned()),
            Step::Write(write) => write.query.laid.extend(rules.iter().cloned()),
            _ => {}
        }
    }
    *steps = kept_steps;
    *forms = kept_forms;
    entities
}

/// Give each view of `steps` the rules of the folds it reads, kept in
/// `analyzer` with it: the rules `steps` install of the same form, which
/// a view's form installs for its folds alone (`analyze::State::check`). Runs
/// before [`lay_folds`], which installs a rule two forms store once, so
/// that a view reading a fold another form also reads is given its rules
/// too. They stay installed as well, for whatever else reads the fold; a
/// view lays them while it is watched
/// ([`Shaped::laid`](crate::view::shape::Shaped)), so a peer that takes
/// the stored rule away does not change what it shows. A select of a view
/// compiled before this ran, in the same document, is given them here.
fn hold_folds(steps: &mut [Step], forms: &[usize], analyzer: &mut Analyzer) {
    let mut folds: BTreeMap<usize, Vec<dialog_query::DeductiveRule>> = BTreeMap::new();
    for (step, origin) in steps.iter().zip(forms) {
        if let Step::Deduce(rule) = step {
            folds.entry(*origin).or_default().push((**rule).clone());
        }
    }
    if folds.is_empty() {
        return;
    }
    let mut held: BTreeMap<String, Vec<dialog_query::DeductiveRule>> = BTreeMap::new();
    for (step, origin) in steps.iter_mut().zip(forms) {
        if let Step::Shaped(shaped) = step
            && let Some(rules) = folds.get(origin)
        {
            shaped.laid = rules.clone();
            held.insert(shaped.name.clone(), rules.clone());
            if analyzer.shapes().contains_key(&shaped.name) {
                analyzer.keep_shape(shaped);
            }
        }
    }
    for step in steps.iter_mut() {
        if let Step::Subscribed(subscription) = step
            && let Some(rules) = held.get(&subscription.shaped.name)
        {
            subscription.shaped.laid = rules.clone();
        }
    }
}

/// The entities of the rules `steps` install on a branch.
fn installed(steps: &[Step]) -> Vec<dialog_corpus::Entity> {
    steps.iter().filter_map(installs).collect()
}

/// A warning on each send the document makes of a command no rule kept
/// through `analyzer` reads and the host does not serve
/// ([`Analyzer::serving`]), this document's rules included and one it
/// retracts left out: it is issued all the same, and said so at the form
/// that sends it, [`Diagnostic::unread`]. A send of a form in `refused`
/// is not made. Applied to a branch, a rule the branch holds that this
/// analyzer never saw reads it as well (`crate::apply`).
fn unread(checked: &mut Checked, trees: &[Syntax], analyzer: &Analyzer, refused: &BTreeSet<usize>) {
    for (at, attribute) in analyzer.sent() {
        if refused.contains(at) || analyzer.kept_reading(attribute) || analyzer.serves(attribute) {
            continue;
        }
        let mut diagnostic = Diagnostic::unread(
            trees.get(*at).cloned(),
            vec![Segment::Item(*at)],
            attribute.clone(),
        );
        diagnostic.span = diagnostic.place(&checked.written);
        if !checked.diagnostics.contains(&diagnostic) {
            checked.diagnostics.push(diagnostic);
        }
    }
}

/// A warning on each definition of a concept the document gives beside one
/// of other members ([`Analyzer::unlike`]).
fn unlike(checked: &mut Checked, trees: &[Syntax], analyzer: &Analyzer) {
    for (at, message) in analyzer.unlike() {
        let mut diagnostic =
            Diagnostic::warned(trees.get(at).cloned(), vec![Segment::Item(at)], message);
        diagnostic.span = diagnostic.place(&checked.written);
        checked.diagnostics.push(diagnostic);
    }
}

/// A warning on each form that writes a rule with the older word, or a claim
/// in an older way ([`older_word`]).
fn older(checked: &mut Checked, trees: &[Syntax]) {
    for (at, tree) in trees.iter().enumerate() {
        let Some(mut diagnostic) = older_word(tree, at) else {
            continue;
        };
        diagnostic.span = diagnostic.place(&checked.written);
        checked.diagnostics.push(diagnostic);
    }
}

/// The warning on `tree`, the form at `at`, where it writes a rule with the
/// older word, `concept`, or a claim in an older way, itself or in the
/// template of a macro it defines: it is read as `(assert HEAD premise…)`, the
/// same rule, or as the claim that names its parts.
pub(crate) fn older_word(tree: &Syntax, at: usize) -> Option<Diagnostic> {
    let Some(form) = find(tree, |part| part.applies() == Some(CONCEPT)) else {
        let now = older_claim(tree)?;
        return Some(Diagnostic::warned(
            Some(tree.clone()),
            vec![Segment::Item(at)],
            format!(
                "this is an older way to write a claim: write `{now}`, which is the same claim"
            ),
        ));
    };
    let premised = form.operand().is_some_and(Parameters::premised);
    let message = match premised {
        true => {
            "`concept` is the older word for this rule: write `(assert HEAD premise…)`, which is \
             the same rule"
        }
        false => {
            "`concept` is the older word for a rule, and this one has no premise, which `assert` \
             would store as a fact: write markup that is always shown as `(view/html HEAD)`"
        }
    };
    Some(Diagnostic::warned(
        Some(tree.clone()),
        vec![Segment::Item(at)],
        message.to_string(),
    ))
}

/// How the first claim `tree` writes in an older way is written now
/// ([`respelled`]). A form that is a value, after a quote or a backtick, is
/// that value as it is written, and so is a pattern a rule about syntax reads
/// a form by: only the template of such a rule makes a claim, and what the
/// template itself holds after a backtick is a value again.
fn older_claim(tree: &Syntax) -> Option<Syntax> {
    let reads = |part: &Syntax| {
        part.as_label().map(|name| name.trim_end_matches('*')) == Some("syntax-form")
    };
    let templates = find(tree, reads).is_some();
    let mut open = vec![(tree, templates)];
    while let Some((part, template)) = open.pop() {
        if let Some(now) = respelled(part) {
            return Some(now);
        }
        match part {
            _ if part.applies() == Some(QUOTE) => {}
            _ if part.applies() == Some(QUASIQUOTE) && !template => {}
            Syntax::Said(form, _) => open.push((form, template)),
            Syntax::Application(_, operand) => {
                // A backtick inside the template's own writes a value.
                let template = template && part.applies() != Some(QUASIQUOTE);
                open.extend(operand.terms.values().map(|part| (part, template)));
                let items = operand.items.iter().enumerate();
                let pattern = |at: usize| at > 0 && reads(&operand.items[at - 1]);
                open.extend(
                    items
                        .rev()
                        .filter(|(at, _)| !pattern(*at))
                        .map(|(_, part)| (part, template)),
                );
            }
            Syntax::Tuple(items) => {
                open.extend(items.iter().rev().map(|part| (part, template)));
            }
            Syntax::Map(entries) => {
                let parts = entries.iter().rev().flat_map(|(key, value)| [value, key]);
                open.extend(parts.map(|part| (part, template)));
            }
            _ => {}
        }
    }
    None
}

/// A warning on each rule that needs a command, `(assert (?item
/// :grocery/done true) (_ :grocery/buy! {:item ?item}))`. A command is gone
/// after its turn, and what the rule concludes with it, so one who means to
/// store what follows from a command wants an effect.
///
/// A command under `unless` is not one the rule needs.
fn momentary(checked: &mut Checked, trees: &[Syntax]) {
    for (at, tree) in trees.iter().enumerate() {
        let Some([head, premises @ ..]) = tree
            .operand()
            .filter(|_| tree.word() == Some(WHILE))
            .map(|operand| operand.items.as_slice())
        else {
            continue;
        };
        let Some(command) = premises.iter().find(|premise| receives(premise)) else {
            continue;
        };
        let others = if premises.len() > 1 {
            " premise…"
        } else {
            ""
        };
        let message = format!(
            "{head} holds only while the command {command} is there, which is for one turn, and \
             nothing is stored. To store it when the command comes, write an effect: `(effect \
             {command}{others} (assert {head}))`"
        );
        let mut diagnostic =
            Diagnostic::warned(Some(tree.clone()), vec![Segment::Item(at)], message);
        diagnostic.span = diagnostic.place(&checked.written);
        checked.diagnostics.push(diagnostic);
    }
}

/// A warning on each effect that reads no command and asserts what fires it,
/// `(effect (?item :grocery/done ?done) (?done boolean-not ?flipped) (assert
/// (?item :grocery/done ?flipped)))`: its own write fires it again. One that
/// comes to rest works, so it is not refused; one that does not fails the
/// commit that installs it over facts, and is set aside where they arrive
/// later. Two effects that fire each other are not told of.
///
/// What it reads through a rule counts too. A retraction of what it reads
/// takes away what it fired on, and is not told of.
fn refiring(checked: &mut Checked, trees: &[Syntax], analyzer: &Analyzer) {
    use crate::phase::primitive::Definition;
    let mut found = Vec::new();
    let concluded = std::cell::LazyCell::new(|| analyzer.concluded_from());
    // An attribute, and every one it is concluded from, one through another.
    let rests_on = |attribute: &str| {
        let mut rests = BTreeSet::new();
        let mut open = vec![attribute.to_string()];
        while let Some(attribute) = open.pop() {
            let from = concluded.get(&attribute).into_iter().flatten();
            open.extend(from.filter(|read| !rests.contains(*read)).cloned());
            rests.insert(attribute);
        }
        rests
    };
    for (tree, at) in checked.analyzed.iter().zip(&checked.analyzed_forms) {
        if tree.applies() != Some("induce") {
            continue;
        }
        let Some(asserted) = Definition::read(tree)
            .ok()
            .and_then(|definition| Some(definition.refires(rests_on)?.to_string()))
        else {
            continue;
        };
        let written = trees.get(*at).and_then(|form| {
            find(form, |part| {
                part.applies() == Some("assert") && {
                    let fact = part.operand().and_then(|operand| operand.items.first());
                    let relation = fact.and_then(|fact| crate::phase::fact_parts(fact));
                    relation.is_some_and(|(_, relation, _)| {
                        relation.as_label().is_some_and(|name| {
                            let claims = analyzer.relations().claims(name);
                            name == asserted || claims.iter().any(|claim| claim.the == asserted)
                        })
                    })
                }
            })
        });
        let written = match written {
            Some(form) => form.to_string(),
            None => format!("a write of `:{asserted}`"),
        };
        let message = format!(
            "this effect reads no command, and {written} is what it reads: {REFIRES}. Unless it \
             comes to rest by itself it does not run: where there are facts for it as it is \
             defined the commit fails, and where they come later the effect is left out and \
             writes nothing. To write once, read a command, `(_ :todo/toggle! {{:todo ?todo}})`"
        );
        found.push(Diagnostic::warned(
            trees.get(*at).cloned(),
            vec![Segment::Item(*at)],
            message,
        ));
    }
    for mut diagnostic in found {
        diagnostic.span = diagnostic.place(&checked.written);
        if !checked.diagnostics.contains(&diagnostic) {
            checked.diagnostics.push(diagnostic);
        }
    }
}

/// Whether `premise` is a fact read from the channel, or a named one: its
/// relation is written with a `!`, or its layer is one.
fn receives(premise: &Syntax) -> bool {
    let Syntax::Application(operator, operand) = premise else {
        return false;
    };
    let command = |part: &Syntax| {
        part.as_label()
            .is_some_and(|name| name.trim_end_matches('*').ends_with('!'))
    };
    command(operator)
        || operand.items.first().is_some_and(command)
        || operand.items.windows(2).any(|pair| {
            pair[0].as_label() == Some("in") && crate::phase::resolve::is_channel(&pair[1])
        })
}

/// A warning on each `assert` of facts alone that hold no variable, `(assert
/// (item:1 :grocery/name "milk") (item:1 :grocery/done true))`. It reads as
/// two writes and is a rule, whose first fact holds while the others do, so
/// it stores nothing.
fn constant(checked: &mut Checked, trees: &[Syntax]) {
    for (at, tree) in trees.iter().enumerate() {
        let written = |part: &Syntax| {
            let open = |part: &Syntax| matches!(part, Syntax::Variable(_) | Syntax::Blank);
            crate::phase::is_fact(part) && find(part, open).is_none()
        };
        let Some([head, premises @ ..]) = tree
            .operand()
            .filter(|_| tree.applies() == Some("assert"))
            .map(|operand| operand.items.as_slice())
        else {
            continue;
        };
        if premises.is_empty() || !written(head) || !premises.iter().all(written) {
            continue;
        }
        let message = format!(
            "this stores nothing: it is a rule, and {head} holds only while what follows it \
             does. To store each fact, write each in its own `(assert …)`"
        );
        let mut diagnostic =
            Diagnostic::warned(Some(tree.clone()), vec![Segment::Item(at)], message);
        diagnostic.span = diagnostic.place(&checked.written);
        checked.diagnostics.push(diagnostic);
    }
}

/// The first part of `tree` that `held` says, itself among them. What is
/// quoted, `'(assert a b)`, is a value, and no part of it is asked.
fn find(tree: &Syntax, held: impl Fn(&Syntax) -> bool) -> Option<&Syntax> {
    let mut open = vec![tree];
    while let Some(part) = open.pop() {
        if held(part) {
            return Some(part);
        }
        match part {
            _ if part.applies() == Some(QUOTE) => {}
            Syntax::Said(form, _) => open.push(form),
            Syntax::Application(operator, operand) => {
                open.extend(operand.terms.values());
                open.extend(operand.items.iter().rev());
                open.push(operator);
            }
            Syntax::Tuple(items) => open.extend(items.iter().rev()),
            Syntax::Map(entries) => {
                open.extend(entries.iter().rev().flat_map(|(key, value)| [value, key]));
            }
            _ => {}
        }
    }
    None
}

/// What the forms of a document that retract a rule by its entity come to
/// ([`Checked::retracted`]).
#[derive(Default)]
struct Retracted {
    /// The forms whose definitions a later form retracts: they do not stand
    /// at the document's end.
    gone: BTreeSet<usize>,
    /// The forms refused, as each retracts one of several rules a form
    /// before it stands for: a form is read whole or not at all, and what
    /// uses the rules left would be held to the one retracted.
    refused: BTreeMap<usize, Error>,
}

/// Whether `step` installs a rule a fold is derived by, which is stored
/// beside the form that reads it and is no definition of the form's.
fn folds(step: &Step) -> bool {
    concluded(step).starts_with(&format!("{}.", crate::phase::fold::FOLDED))
}

/// The relation the rule `step` installs concludes, as Dialog-DB names it.
fn concluded(step: &Step) -> String {
    let concluded = match step {
        Step::Deduce(rule) => rule.conclusion(),
        Step::Induce(rule) => rule.conclusion(),
        Step::Shaped(shaped) => return shaped.name.clone(),
        _ => return String::new(),
    };
    concluded
        .with()
        .iter()
        .next()
        .map(|(_, attribute)| attribute.the().to_string())
        .unwrap_or_default()
}

/// The rule `step` installs, if it installs one: of a shape, the one its
/// author wrote.
fn installs(step: &Step) -> Option<Entity> {
    match step {
        Step::Deduce(rule) => Some(rule.this()),
        Step::Shaped(shaped) => shaped.rule().map(|rule| rule.this()),
        Step::Induce(rule) => Some(rule.this()),
        _ => None,
    }
}

/// A warning on each retraction of a rule that leaves another kept rule
/// reading nothing ([`Analyzer::silenced`]).
fn silenced(checked: &mut Checked, trees: &[Syntax], analyzer: &Analyzer) {
    for (rule, message) in analyzer.silenced() {
        let retracts = |tree: &Syntax| {
            tree.applies() == Some("retract")
                && matches!(tree.operand().map(|operand| operand.items.as_slice()),
                    Some([Syntax::Constant(Value::Entity(found))]) if *found == rule)
        };
        let Some(at) = trees.iter().position(retracts) else {
            continue;
        };
        let mut diagnostic =
            Diagnostic::warned(trees.get(at).cloned(), vec![Segment::Item(at)], message);
        diagnostic.span = diagnostic.place(&checked.written);
        checked.diagnostics.push(diagnostic);
    }
}

/// Each query of a `select` whose report is a fact, `(select (?t
/// :todo/item {…}) …)`, said as that fact: its rows are the facts an
/// author could write back (A5). A select of the older spelling reports
/// no fact and is said as before.
fn said(steps: &mut [Step], forms: &[usize], trees: &[Syntax]) {
    for (step, at) in steps.iter_mut().zip(forms) {
        let Some(tree) = trees.get(*at) else {
            continue;
        };
        if tree.applies() != Some("select") {
            continue;
        }
        let Some(first) = tree.operand().and_then(|operand| operand.items.first()) else {
            continue;
        };
        let relations = written_relations(first);
        match step {
            Step::Query(query) => query.said = relations,
            // A subscription reports one relation, the shape it keeps.
            Step::Subscribed(subscription) => {
                if let [(relation, _)] = relations.as_slice() {
                    subscription.said = Some(relation.clone());
                }
            }
            _ => {}
        }
    }
}

/// Each relation `fact` was written with and the value written for it,
/// in the order written: `todo/name` and `?n`, `todo/done` and `false`
/// of `(?t :todo/name ?n :todo/done false)`. Empty for a form that is no
/// fact.
fn written_relations(fact: &Syntax) -> Vec<(String, Syntax)> {
    if !crate::phase::is_fact(fact) {
        return Vec::new();
    }
    if let Some((_, relation, value)) = crate::phase::fact_parts(fact) {
        return relation
            .as_label()
            .map(|relation| vec![(relation.to_string(), value)])
            .unwrap_or_default();
    }
    let Some(operand) = fact.operand() else {
        return Vec::new();
    };
    let mut relations = Vec::new();
    for pair in operand.items.chunks(2) {
        let [relation, value] = pair else {
            return Vec::new();
        };
        let Some(relation) = relation.as_label() else {
            return Vec::new();
        };
        relations.push((relation.to_string(), value.clone()));
    }
    relations
}

/// What the steps a form at `origin` of `trees` compiled to say of it
/// without refusing it: a shape's warnings.
fn warned(steps: &[Step], trees: &[Syntax], origin: usize) -> Vec<Diagnostic> {
    steps
        .iter()
        .filter_map(|step| match step {
            Step::Shaped(shaped) => Some(&shaped.warnings),
            _ => None,
        })
        .flatten()
        .map(|warning| {
            Diagnostic::warned(
                trees.get(origin).cloned(),
                vec![Segment::Item(origin)],
                warning.clone(),
            )
        })
        .collect()
}

/// A warning on each rule of `steps`, of the form at `origin` of `trees`,
/// that asserts one value of a subject and another beside it: `:x` and `:x*`
/// of one entity. A rule makes its writes at once, so neither value is the
/// later one, and a read of `:x` may show either.
fn unordered(
    steps: &[Step],
    trees: &[Syntax],
    origin: usize,
    analyzer: &Analyzer,
) -> Vec<Diagnostic> {
    use dialog_query::rule::{Write, write::Polarity};
    let both = |rule: &dialog_query::InductiveRule| -> BTreeSet<String> {
        let asserts = |one: bool| {
            rule.writes()
                .iter()
                .filter(move |(polarity, write)| {
                    *polarity == Polarity::Assert && write.attribute.cardinality().elects() == one
                })
                .map(|(_, write)| write)
        };
        let beside = |one: &Write, other: &Write| {
            one.attribute.the() == other.attribute.the()
                && one.attribute.layer() == other.attribute.layer()
                && one.of == other.of
                && one.key == other.key
                && one.is != other.is
        };
        asserts(true)
            .filter(|one| asserts(false).any(|other| beside(one, other)))
            .map(|write| write.attribute.the().to_string())
            .collect()
    };
    let named = |attribute: &str| {
        let claims = analyzer.relations().kept_under(attribute);
        let plain = claims.iter().find(|claim| !claim.starred());
        format!(":{}", plain.map_or(attribute, |claim| &claim.name))
    };
    let rules = steps.iter().filter_map(|step| match step {
        Step::Induce(rule) => Some(rule),
        _ => None,
    });
    let written: BTreeSet<String> = rules.flat_map(|rule| both(rule.as_ref())).collect();
    written
        .iter()
        .map(|attribute| {
            let name = named(attribute);
            Diagnostic::warned(
                trees.get(origin).cloned(),
                vec![Segment::Item(origin)],
                format!(
                    "this asserts both `{name}` and `{name}*` of one entity {UNORDERED}: a read \
                     of `{name}` afterwards may show either value. Assert only the value it \
                     should show, or write the two in transactions of their own",
                    UNORDERED = crate::diagnostic::UNORDERED
                ),
            )
        })
        .collect()
}

/// A warning on each name `steps`, whose forms `forms` are, give a rule
/// that fires on no one attribute, an `induce` with no `:on`: a revoke finds
/// an effect by its trigger, so none finds this one by the name.
fn unrevocable(steps: &[Step], forms: &[usize], trees: &[Syntax]) -> Vec<Diagnostic> {
    let untriggered: BTreeSet<dialog_corpus::Entity> = steps
        .iter()
        .filter_map(|step| match step {
            Step::Induce(rule) if rule.label().trigger.is_none() => Some(rule.this()),
            _ => None,
        })
        .collect();
    let named = steps.iter().zip(forms).filter_map(|(step, at)| match step {
        Step::Relate(said)
            if said.the.as_str() == dialog_corpus::tree::META_NAME
                && untriggered.contains(&said.of) =>
        {
            Some((at, crate::relate::called(&said.is)?))
        }
        _ => None,
    });
    named
        .map(|(at, name)| {
            Diagnostic::warned(
                trees.get(*at).cloned(),
                vec![Segment::Item(*at)],
                format!(
                    "the rule `@name :{name}` {UNREVOCABLE}: to revoke it by `(retract (effect \
                     <trigger> @name :{name}))`, add `:on <trigger>`, the relation it fires on, \
                     or write it as an `effect`",
                    UNREVOCABLE = crate::diagnostic::UNREVOCABLE
                ),
            )
        })
        .collect()
}

/// Keep under `analyzer` every shape the forms `trees` of one document
/// define, before any of them is compiled, so that what a form means
/// does not hang on where it is written: a select or a rule written
/// before the rule kept as a shape reads that shape, as one after it
/// does.
fn foresee<'t>(
    trees: impl Iterator<Item = &'t Syntax> + Clone,
    analyzer: &mut Analyzer,
) -> Foreseen {
    let prior = analyzer.shapes().clone();
    // A shape that calls another is laid out once that one is kept, so
    // the forms are passed over until no pass keeps another.
    let mut defined: BTreeSet<String> = BTreeSet::new();
    loop {
        let before = defined.len();
        let mut compiled = Vec::new();
        for tree in trees.clone() {
            let steps = crate::compile::compiled_with(tree, analyzer.shapes());
            for step in steps.iter().flatten() {
                if let Step::Shaped(shaped) = step
                    && defined.insert(shaped.name.clone())
                {
                    analyzer.keep_shape(shaped);
                }
            }
            if defined.is_empty() {
                compiled.push(steps);
            }
        }
        if defined.is_empty() {
            return Foreseen { prior, compiled };
        }
        if defined.len() == before {
            return Foreseen {
                prior,
                compiled: Vec::new(),
            };
        }
    }
}

/// What [`foresee`] finds of the forms of one document.
struct Foreseen {
    /// The shapes kept before, which a rule of the document supersedes where
    /// it differs.
    prior: std::collections::BTreeMap<String, crate::view::shape::Shaped>,
    /// What each form compiles to, in order, where none defines a shape: no
    /// shape is kept then before the last is compiled, so each comes to the
    /// same compiled again. Empty where one does.
    compiled: Vec<Result<Vec<Step>, Error>>,
}

/// The steps `tree` compiles to under `analyzer`. A select of a shaped
/// rule's value is its subscription, and any other read of one reads what
/// it is stored as, as it would any relation; a write of one is refused,
/// since the rule is what it holds. A shaped rule is kept by `analyzer`,
/// for the selects after it.
/// `prior` holds the shapes kept before the document began, which a
/// rule of it supersedes where it differs, and `foreseen` what `tree`
/// compiles to where [`foresee`] found that already.
fn compiled_under(
    tree: &Syntax,
    analyzer: &mut Analyzer,
    prior: &std::collections::BTreeMap<String, crate::view::shape::Shaped>,
    foreseen: Option<Result<Vec<Step>, Error>>,
) -> Result<Vec<Step>, Error> {
    if let Some(subscription) = crate::view::shape::Subscription::of(tree, analyzer.shapes())? {
        return Ok(vec![Step::Subscribed(Box::new(subscription))]);
    }
    let mut steps = match foreseen {
        Some(compiled) => compiled?,
        None => crate::compile::compiled_with(tree, analyzer.shapes())?,
    };
    let shaped = steps.iter().any(|step| matches!(step, Step::Shaped(_)));
    if !shaped && let Some(relation) = crate::view::shape::written_by(tree, analyzer.shapes()) {
        return Err(Error::Unsupported(format!(
            "{relation} is kept as a shape: the rule that defines it is what it holds, and \
             nothing else writes it. Write what that rule reads, or define it again"
        )));
    }
    for step in &mut steps {
        let Step::Shaped(shaped) = step else {
            continue;
        };
        shaped.templated(analyzer.policies())?;
        // A rule of a relation an earlier document keeps as a shape
        // supersedes it, as a document defined again does, and says so;
        // two in one document are refused where they clash. The same
        // rule again is the one kept. A document already on the branch
        // supersedes nothing more: which of the rules stand is what the
        // branch holds.
        if !analyzer.reads_landed()
            && let Some(kept) = prior.get(&shaped.name)
            && !kept.same_rule(shaped)
        {
            shaped.warnings.push(format!(
                "this rule of {} supersedes the one kept as its shape before it",
                shaped.name
            ));
            shaped.replaced = kept
                .rule()
                .filter(|rule| !shaped.stored.contains(rule))
                .map(|rule| Box::new(rule.clone()));
        }
        shaped.source = crate::view::synced::source(tree, shaped);
        analyzer.keep_shape(shaped);
    }
    Ok(steps)
}

/// What the compiler refuses of the rule `tree`, which came of the tree
/// at `origin`, said of that tree: nothing yet says which part of it.
/// Where the refusal quotes the rule it compiled, the author's form is
/// quoted. [`check`] and [`check_forms`] both say it so.
///
/// A premise with a `_` where it needs a value is refused whatever stands
/// beside it, so each one written is said, at its place. One a rule about
/// syntax made is written nowhere, and is said of the form.
fn compile_refusals(
    error: Error,
    tree: &Syntax,
    trees: &[Syntax],
    origin: usize,
    relations: &crate::phase::Relations,
) -> Vec<Diagnostic> {
    let written = trees.get(origin).cloned();
    let blank = written.iter().flat_map(crate::phase::blank::premises);
    let mut said: Vec<Diagnostic> = blank
        .map(|(at, premise, error)| {
            let at = std::iter::once(Segment::Item(origin)).chain(at).collect();
            Diagnostic::refused(Some(premise), at, error)
        })
        .collect();
    if said.is_empty() {
        let made = crate::phase::blank::premises(tree).into_iter();
        let mut made: Vec<Error> = made.map(|(_, _, error)| error).collect();
        made.sort_by_cached_key(Error::to_string);
        made.dedup();
        said.extend(
            made.into_iter().map(|error| {
                Diagnostic::refused(written.clone(), vec![Segment::Item(origin)], error)
            }),
        );
    }
    if !said.is_empty() {
        return said;
    }
    let error = match (&error, &written) {
        (Error::Shape(_), Some(written)) => {
            let written = written.to_string();
            error.said(&|premise| called(premise, &written, relations))
        }
        _ => error,
    };
    let shown = &tree.to_string();
    let error = match &written {
        Some(written) => {
            let written = written.to_string();
            error.said(&|text| text.replace(shown, &written))
        }
        None => error,
    };
    vec![Diagnostic::refused(
        written,
        vec![Segment::Item(origin)],
        error,
    )]
}

/// `premise`, a read a rule kept as a shape is refused for, `(?t
/// :app.todo/card ?card)`, with its relation called as `written`, the
/// author's form, calls it, `:todo/card`, by what `relations` say is kept
/// under the attribute. One under `unless` is called as the read it negates.
fn called(premise: &str, written: &str, relations: &crate::phase::Relations) -> String {
    let negated = premise.strip_prefix("(unless ");
    if let Some(negated) = negated.and_then(|negated| negated.strip_suffix(')')) {
        return format!("(unless {})", called(negated, written, relations));
    }
    let mut parts = premise.splitn(3, ' ');
    let (Some(subject), Some(attribute), Some(rest)) = (parts.next(), parts.next(), parts.next())
    else {
        return premise.to_string();
    };
    let kept = relations.kept_under(attribute.trim_start_matches(':'));
    let name = kept
        .iter()
        .find(|claim| written.contains(&format!(":{} ", claim.name)))
        .or(kept.first());
    match name {
        Some(claim) => format!("{subject} :{} {rest}", claim.name),
        None => premise.to_string(),
    }
}

/// Parse, analyze and compile `text` form by form, by the definitions in
/// force in `analyzer`, of which it changes none ([`check`]). A form that is refused, by whichever
/// phase, gives no tree, no step and no declaration, and every other
/// form gives its own; each refusal says which form it is about, by its
/// way and its place in the text. What the document defines
/// ([`Analyzer::applied`]) is what the forms not refused do.
///
/// A form the reader cannot read is no form: the forms after it are
/// counted from where it would have been.
#[cfg_attr(not(feature = "inspect"), allow(dead_code))]
pub fn check_forms(analyzer: &Analyzer, text: &str) -> Checked {
    check_forms_parsed(analyzer, &parse_document(text), &BTreeSet::new())
}

/// [`check_forms`] of a text already parsed, read as if its forms `without`
/// were not written.
pub(crate) fn check_forms_parsed(
    analyzer: &Analyzer,
    parsed: &crate::parse::Parsed,
    without: &BTreeSet<usize>,
) -> Checked {
    let mut checked = check_forms_without(analyzer, parsed, without.clone());
    let Retracted { mut gone, refused } = checked.retracted();
    let parted: BTreeSet<usize> = refused.keys().chain(without).copied().collect();
    if !refused.is_empty() {
        // The retractions refused retract nothing.
        checked = check_forms_without(analyzer, parsed, parted.clone());
        gone = checked.retracted().gone;
    }
    if !gone.is_empty() {
        let passed = gone.union(&parted).copied().collect();
        let mut standing = check_forms_without(analyzer, parsed, passed);
        standing.retracted();
        standing.put_back(checked, &gone);
        checked = standing;
    }
    if !refused.is_empty() {
        checked.refuse(refused, &parsed.trees);
    }
    checked
}

/// [`check_forms`], of a document already on the branch, by an analyzer
/// that reads it so ([`Analyzer::landed`]). Every form of it is read, one
/// that a later form retracts too: the branch says which rules stand.
#[cfg(feature = "repository")]
pub(crate) fn check_landed(reading: &Analyzer, parsed: &crate::parse::Parsed) -> Checked {
    let mut checked = check_forms_without(reading, parsed, BTreeSet::new());
    let shapes = checked
        .steps
        .iter()
        .filter_map(|step| match step {
            Step::Shaped(shaped) => Some((**shaped).clone()),
            _ => None,
        })
        .collect();
    checked.landing = std::mem::take(&mut checked.landing).shaping(shapes);
    checked
}

/// [`check_forms`], of a document read as if its forms `passed` were not
/// written.
///
/// A form refused once the document is analyzed, by the compiler, for what
/// it clashes with or for what is said of it, defines nothing for the others
/// either: they are read again without it, until a read refuses none so.
fn check_forms_without(
    analyzer: &Analyzer,
    parsed: &crate::parse::Parsed,
    mut passed: BTreeSet<usize>,
) -> Checked {
    let mut late: Vec<Vec<(usize, Diagnostic)>> = Vec::new();
    loop {
        match read_forms(analyzer, parsed, &passed) {
            Ok(mut checked) => {
                let refused = late.iter().flatten().map(|(at, _)| *at);
                checked.landing.uncompiled = refused.collect();
                for (at, mut diagnostic) in late.into_iter().rev().flatten() {
                    diagnostic.span = diagnostic.place(&checked.written);
                    checked.say(diagnostic, at);
                }
                return checked;
            }
            Err(refused) => {
                passed.extend(refused.iter().map(|(at, _)| *at));
                late.push(refused);
            }
        }
    }
}

/// One read of the forms of `parsed` but `passed`: what they come to, or the
/// refusals of those refused once all were analyzed, each with its form.
fn read_forms(
    before: &Analyzer,
    parsed: &crate::parse::Parsed,
    passed: &BTreeSet<usize>,
) -> Result<Checked, Vec<(usize, Diagnostic)>> {
    let mut trial = before.clone();
    let analyzer = &mut trial;
    let (mut checked, trees, mut relations) = Checked::of(before, parsed.clone());
    // What is said of a form of a document on the branch is on it already.
    let landed = before.reads_landed();
    relations.retain(|at, _| !landed && !passed.contains(at));
    checked.whole = false;
    analyzer.retract_first(&trees, passed);
    let retracted = analyzer.retracts().then(|| analyzer.clone());
    analyzer.pass_over(passed.clone());
    let analysis = analyzer.analyze_forms(&trees);
    checked
        .diagnostics
        .extend(analysis.diagnostics.iter().cloned());
    let mut refused: BTreeSet<usize> = analysis
        .refusals()
        .filter_map(|refusal| match refusal.path.first() {
            Some(Segment::Item(at)) => Some(*at),
            _ => None,
        })
        .collect();
    // A form with a relation said of a form inside it is refused too.
    refused.extend(
        checked
            .refusals()
            .filter_map(|refusal| match refusal.path.first() {
                Some(Segment::Item(at)) => Some(*at),
                _ => None,
            }),
    );
    let before_late = checked.diagnostics.len();
    refused.extend(checked.declare(&trees, analyzer, &refused.union(passed).copied().collect()));
    // The refusals from here on, for which the others are read again.
    let mut late = checked.diagnostics.split_off(before_late);
    let mut compiled: Vec<(usize, Syntax, Vec<Step>)> = Vec::new();
    let described_trees: Vec<(Syntax, usize)> = analysis
        .analyzed
        .iter()
        .zip(&analysis.origin)
        .filter(|(_, origin)| !refused.contains(origin))
        .map(|(tree, origin)| (described(tree, &checked.written, *origin), *origin))
        .collect();
    let Foreseen {
        prior,
        compiled: foreseen,
    } = foresee(described_trees.iter().map(|(tree, _)| tree), analyzer);
    // Each form beside what it compiled to, before any is passed over.
    let foreseen = foreseen.into_iter().map(Some).chain(repeat_with(|| None));
    for ((tree, origin), foreseen) in described_trees.into_iter().zip(foreseen) {
        let origin = &origin;
        // Said once of a form, however many rules it came to.
        if refused.contains(origin) {
            continue;
        }
        // The analyzer refused what no rule may write, so the tree is
        // compiled as `check` compiles it, and a refusal is said alike.
        match compiled_under(&tree, analyzer, &prior, foreseen) {
            Ok(steps) => {
                checked.diagnostics.extend(warned(&steps, &trees, *origin));
                compiled.push((*origin, tree, steps));
            }
            Err(error) => {
                refused.insert(*origin);
                late.extend(compile_refusals(
                    error,
                    &tree,
                    &trees,
                    *origin,
                    analyzer.relations(),
                ));
            }
        }
    }
    let mut facts = Vec::new();
    if !relations.is_empty() {
        let mut rules: BTreeMap<usize, BTreeSet<dialog_corpus::Entity>> = BTreeMap::new();
        for (origin, _, steps) in &compiled {
            let of = rules.entry(*origin).or_default();
            of.extend(crate::relate::rules(steps));
        }
        let defined = checked.defined(rules, &analysis.repeats);
        let (said, diagnostics) =
            crate::relate::relate(&relations, &defined, &checked.claims(), &refused, analyzer);
        late.extend(diagnostics);
        facts = said;
    }
    // Only forms that stand clash.
    if late.is_empty() {
        let steps = compiled
            .iter()
            .flat_map(|(origin, _, steps)| steps.iter().map(|step| (step, *origin)));
        late.extend(clashes(steps, &trees).into_iter().map(|(origin, error)| {
            let written = trees.get(origin).cloned();
            Diagnostic::refused(written, vec![Segment::Item(origin)], error)
        }));
    }
    if !late.is_empty() {
        let names = names(&analysis.analyzed);
        return Err(late
            .into_iter()
            .map(|mut diagnostic| {
                spell(&mut diagnostic, &names);
                let at = match diagnostic.path.first() {
                    Some(Segment::Item(at)) => *at,
                    _ => 0,
                };
                (at, diagnostic)
            })
            .collect());
    }
    // A form that asks lays the rules of its folds over its read alone
    // (`lay_folds`): nothing of it is kept on the branch.
    let asking: BTreeSet<usize> = compiled
        .iter()
        .filter(|(_, _, steps)| {
            steps
                .iter()
                .any(|step| matches!(step, Step::Query(_) | Step::Write(_)))
        })
        .map(|(origin, _, _)| *origin)
        .collect();
    let kept: Vec<(usize, &Syntax, &Vec<Step>, Vec<dialog_corpus::Entity>)> = compiled
        .iter()
        .filter(|(origin, _, _)| !refused.contains(origin))
        .map(|(origin, tree, steps)| {
            let rules = steps
                .iter()
                .filter_map(|step| match step {
                    Step::Deduce(_) if asking.contains(origin) => None,
                    step => installs(step),
                })
                .collect();
            (*origin, tree, steps, rules)
        })
        .collect();
    // In the document's order, as the branch applies it: a rule a later
    // form defines again stands, and so do the definitions it gave.
    let mut called = facts
        .iter()
        .filter_map(|(at, step)| match step {
            Step::Relate(said) if !refused.contains(at) => Some((*at, said)),
            _ => None,
        })
        .peekable();
    for (at, (origin, tree, steps, rules)) in kept.iter().enumerate() {
        for step in steps.iter() {
            if let Step::Shaped(shaped) = step
                && let Some(superseded) = &shaped.replaced
            {
                analyzer.supersede(&superseded.this());
            }
        }
        if !rules.is_empty() {
            analyzer.keep_stored(*origin, tree, rules.clone());
        }
        while let Some((_, said)) = called.next_if(|(of, _)| of <= origin) {
            analyzer.keep_name(said);
        }
        for step in steps.iter() {
            if let Step::Unrule(rule) = step {
                analyzer.unname(rule);
                analyzer.unclaim(rule, *origin);
            }
            analyzer.revoke(step, |rule| {
                kept[at + 1..]
                    .iter()
                    .any(|(_, _, _, later)| later.contains(rule))
            });
        }
    }
    for (_, said) in called {
        analyzer.keep_name(said);
    }
    analyzer.undefine_refused(&refused);
    analyzer.settle_derived();
    unlike(&mut checked, &trees, analyzer);
    older(&mut checked, &trees);
    constant(&mut checked, &trees);
    momentary(&mut checked, &trees);
    silenced(&mut checked, &trees, analyzer);
    for (origin, _, steps) in &compiled {
        if !refused.contains(origin) {
            for step in steps {
                if let Step::Shaped(shaped) = step {
                    analyzer.keep_shape(shaped);
                }
            }
        }
    }
    // A shape foreseen of a form refused at any phase is not kept: the
    // shape kept before the document is, or none.
    let kept: BTreeSet<&str> = compiled
        .iter()
        .filter(|(origin, _, _)| !refused.contains(origin))
        .flat_map(|(_, _, steps)| steps)
        .filter_map(|step| match step {
            Step::Shaped(shaped) => Some(shaped.name.as_str()),
            _ => None,
        })
        .collect();
    let foreseen: Vec<String> = analyzer
        .shapes()
        .keys()
        .filter(|name| !kept.contains(name.as_str()))
        .cloned()
        .collect();
    for name in foreseen {
        match prior.get(&name) {
            Some(before) => analyzer.keep_shape(before),
            None => analyzer.forget_shape(&name),
        }
    }
    for (origin, tree, steps) in compiled {
        if refused.contains(&origin) {
            continue;
        }
        checked.analyzed.push(tree);
        checked.analyzed_forms.push(origin);
        checked
            .step_forms
            .extend(std::iter::repeat_n(origin, steps.len()));
        checked.steps.extend(steps);
    }
    hold_folds(&mut checked.steps, &checked.step_forms, analyzer);
    lay_folds(
        &mut checked.steps,
        &mut checked.step_forms,
        analyzer.folded(),
    );
    facts.retain(|(at, _)| !refused.contains(at));
    crate::relate::place(&mut checked.steps, &mut checked.step_forms, facts);
    said(&mut checked.steps, &checked.step_forms, &trees);
    checked.repeats = analysis
        .repeats
        .iter()
        .filter(|(at, earlier)| !refused.contains(at) && !refused.contains(earlier))
        .copied()
        .collect();
    checked
        .diagnostics
        .extend(unrevocable(&checked.steps, &checked.step_forms, &trees));
    for diagnostic in &mut checked.diagnostics {
        diagnostic.span = diagnostic.place(&checked.written);
        spell(diagnostic, &names(&analysis.analyzed));
    }
    unread(&mut checked, &trees, analyzer, &refused);
    refiring(&mut checked, &trees, analyzer);
    let before = retracted.as_ref().unwrap_or(before);
    // A form passed over defines nothing either: one refused for what is
    // said of it is among them.
    refused.extend(passed);
    checked.landing = trial.landing(before, trees.len(), &refused);
    Ok(checked)
}

/// `diagnostic` as a person reads it: a derived attribute it names is
/// written as the name it is written by, `names` holding Dialog-DB's
/// name for each the document's trees wrote, never the hash of it.
fn spell(diagnostic: &mut Diagnostic, names: &BTreeMap<String, String>) {
    // A reserved name is said as the document wrote it.
    if matches!(diagnostic.refusal, Some(Error::Reserved(_))) {
        return;
    }
    diagnostic.message = crate::syntax::told_with(&diagnostic.message, names);
    diagnostic.refusal = diagnostic
        .refusal
        .take()
        .map(|error| error.said(&|text| crate::syntax::told_with(text, names)));
}

/// The derived attributes `trees` name, by Dialog-DB's name for each.
fn names(trees: &[Syntax]) -> BTreeMap<String, String> {
    trees
        .iter()
        .flat_map(crate::syntax::derived_names)
        .collect()
}

/// Each form of `steps` whose report relation is named as one of an
/// earlier form's is, after another site: the two would derive into one
/// relation, and the later is refused, naming both.
fn clashes<'s>(
    steps: impl IntoIterator<Item = (&'s Step, usize)>,
    trees: &[Syntax],
) -> Vec<(usize, Error)> {
    let form = |at: usize| trees.get(at).map(ToString::to_string).unwrap_or_default();
    let mut named: BTreeMap<String, (String, usize)> = BTreeMap::new();
    let mut shapes: BTreeMap<String, usize> = BTreeMap::new();
    let mut clashes = Vec::new();
    for (step, origin) in steps {
        // Two forms of one document that keep one relation as a shape
        // are two shapes of one value, which no subscription keeps.
        if let Step::Shaped(shaped) = step {
            match shapes.get(&shaped.name) {
                Some(at) if *at != origin => clashes.push((
                    origin,
                    crate::view::shape::ShapeError::Redefined {
                        relation: shaped.name.clone(),
                    }
                    .into(),
                )),
                Some(_) => {}
                None => {
                    shapes.insert(shaped.name.clone(), origin);
                }
            }
        }
        for (relation, site) in step.derives() {
            match named.get(&relation) {
                Some((other, at)) if *other != site => {
                    clashes.push((origin, Error::Clash(relation, form(*at), form(origin))));
                }
                Some(_) => {}
                None => {
                    named.insert(relation, (site, origin));
                }
            }
        }
    }
    clashes
}

/// `analyzed` with what the comments about the tree it came of say as
/// its `description:`, when it has none.
fn described(analyzed: &Syntax, written: &Written, origin: usize) -> Syntax {
    let said = crate::written::description(written.comments(&[Segment::Item(origin)]));
    let mut analyzed = analyzed.clone();
    // A write made once takes it as it does any attribute, after its fact.
    let once = analyzed
        .applies()
        .and_then(crate::phase::Kind::of)
        .is_some_and(crate::phase::Kind::once);
    if let (true, Some(said)) = (once, &said) {
        return crate::phase::read::described(analyzed, said.clone());
    }
    if let (Some(said), Syntax::Application(_, operand)) = (said, &mut analyzed) {
        operand
            .terms
            .entry("description".into())
            .or_insert_with(|| Syntax::Constant(Value::String(said)));
    }
    analyzed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;
    use crate::written::{Comment, Point};

    /// A form nested past [`crate::form::DEPTH`] is refused where it
    /// goes too deep, and the forms beside it are read; one nested to the
    /// limit is read, analyzed, compiled and kept as a value, every stage
    /// on a thread with the default stack. Nesting a list and a formula
    /// both, since a quote, a bracket and an application each recurse.
    #[test]
    fn it_refuses_a_form_nested_too_deep_and_runs_one_at_the_limit() {
        use crate::form::DEPTH;
        let run = std::thread::spawn(|| -> Result<(), Error> {
            let list = |depth: usize| format!("{}1{}", "[".repeat(depth), "]".repeat(depth));
            let formula =
                |depth: usize| format!("{}?n{}", "(+ 1 : ".repeat(depth), ")".repeat(depth));
            let quoted = |depth: usize| format!("{}x", "'".repeat(depth));
            // `(assert (xyz.note {:of note:1 :v X}))` holds X two forms down.
            for deep in [list(DEPTH - 2), quoted(DEPTH - 2)] {
                let analyzer = Analyzer::new()?;
                let checked = check(
                    &analyzer,
                    &format!("(assert (xyz.note {{:of note:1 :v {deep}}}))"),
                );
                assert!(checked.refusals().next().is_none() || checked.steps.is_empty());
                for tree in &checked.analyzed {
                    let _ = tree.value();
                }
            }
            let analyzer = Analyzer::new()?;
            let checked = check(
                &analyzer,
                &format!(
                    "(rule (xyz.out {{:of ?t :n {}}}) (xyz.in {{:of ?t :n ?n}}))",
                    formula((DEPTH - 3) / 2)
                ),
            );
            for tree in &checked.analyzed {
                let _ = tree.value();
            }
            for deep in [
                format!("(select (xyz.note {{:of ?n :v {}}}))", list(DEPTH)),
                format!("(select (xyz.note {{:of ?n :v {}}}))", quoted(DEPTH)),
                format!("{}x{}", "(".repeat(2000), ")".repeat(2000)),
            ] {
                let analyzer = Analyzer::new()?;
                let checked = check(
                    &analyzer,
                    &format!("{deep}\n(select (xyz.a {{:of ?a :n ?n}}))"),
                );
                let refusals: Vec<&Diagnostic> = checked.refusals().collect();
                assert!(
                    matches!(refusals.as_slice(), [refused] if matches!(&refused.refusal, Some(Error::Read(why)) if why.contains("nested"))
                        && refused.span.is_some()),
                    "{refusals:?}"
                );
                let parsed =
                    crate::parse_document(&format!("{deep}\n(select (xyz.a {{:of ?a :n ?n}}))"));
                assert_eq!(parsed.trees.len(), 1, "the form beside it is read");
            }
            Ok(())
        });
        assert!(matches!(run.join(), Ok(Ok(()))));
    }

    /// Every name the notation makes for itself is under one namespace,
    /// `dialog.n`, and a document that names anything under it is
    /// refused where it does, naming it, with nothing compiled. Every
    /// other name is the author's: `report.quarterly`, `concept.list`,
    /// `?a.b`, `?view-of` and `?source-key` are refused no more. Reading
    /// `syntax.meta`, which is there to be read, is not refused; writing
    /// it is.
    #[test]
    fn it_refuses_only_what_is_under_the_notations_own_namespace() -> Result<(), Error> {
        let refused = [
            (
                "(claim :r/x :the dialog.n.query.row/x :as text)",
                "dialog.n.query.row/x",
            ),
            (
                "(claim :r/x :the dialog.n.select/x :as text)",
                "dialog.n.select/x",
            ),
            (
                "(claim :r/x :the dialog.n.once.write/n :as text)",
                "dialog.n.once.write/n",
            ),
            (
                "(claim :r/x :the dialog.n.view.layer/row :as text)",
                "dialog.n.view.layer/row",
            ),
            (
                "(claim :r/x :the dialog.n.report.qabc/c0 :as text)",
                "dialog.n.report.qabc/c0",
            ),
            (
                "(claim :r/x :the dialog.n.concept.list.count-open/is :as text)",
                "dialog.n.concept.list.count-open/is",
            ),
            ("(claim :r/x :the dialog.n/x :as text)", "dialog.n/x"),
            (
                "(claim :r/x :the dialog.n.anything/x :as text)",
                "dialog.n.anything/x",
            ),
            (
                r#"(claim :meta/description :the syntax.meta/description :as text)
                   (assert (rule:1 :meta/description "mine"))"#,
                "syntax.meta",
            ),
        ];
        for (text, name) in refused {
            let analyzer = Analyzer::new()?;
            let checked = check(&analyzer, text);
            let refusals: Vec<&Diagnostic> = checked.refusals().collect();
            assert!(
                refusals
                    .iter()
                    .any(|refused| matches!(&refused.refusal, Some(Error::Reserved(said)) if said == name)),
                "{text}: {refusals:?}"
            );
            assert!(checked.steps.is_empty(), "{text}");
        }
        for text in [
            "(claim :q/total :the report.quarterly/total :as natural) (select (?x :q/total ?y))",
            "(claim :l/name :the concept.list/name :as text) (select (?x :l/name ?y))",
            "(claim :a/n :the xyz.a/n :as natural) (select (?a.b :a/n ?n))",
            "(claim :a/n :the xyz.a/n :as natural) (select (?a :a/n ?view-of))",
            "(claim :a/n :the xyz.a/n :as natural) (select (?a :a/n ?source-key))",
            "(claim :a/n :the xyz.a/n :as natural) (claim :a/m :the xyz.a/m :as natural) (select (?a :a/n ?collect-0 :a/m ?query-row))",
            "(claim :meta/description :the syntax.meta/description :as text) (select (?rule :meta/description ?text))",
            // The engine's own `dialog.node` shares a string prefix with
            // `dialog.n` and no segment: the notation leaves it alone.
            "(claim :probe/node :the dialog.node.probe/node :as entity) (select (?c :probe/node ?node))",
            // Nothing under the namespace the notation had is its own.
            "(claim :sel/n :the dialog.notation.select/n :as natural) (select (?x :sel/n ?y))",
        ] {
            let analyzer = Analyzer::new()?;
            let checked = check(&analyzer, text);
            assert!(
                checked.refusals().next().is_none(),
                "{text}: {:?}",
                checked.diagnostics
            );
            assert!(!checked.steps.is_empty(), "{text}");
        }
        // A derived attribute's domain is told by whole segments.
        use crate::syntax::{Named, named};
        assert_ne!(named("dialog.node.probe"), Named::Reserved);
        assert_eq!(named("dialog.n.cx"), Named::Reserved);
        assert_eq!(named("dialog.n.c/list/count-open"), Named::Derived);
        assert_eq!(
            named(&crate::syntax::derived("list", "count-open")?),
            Named::Reserved
        );
        // The reader never reads a `[` in a variable, so no document
        // writes a variable the notation makes.
        for text in [
            "(claim :a/v :the xyz.a/v :as natural) (select (?x[1] :a/v 1))",
            "(claim :a/v :the xyz.a/v :as natural) (select (?[q1]x :a/v 1))",
        ] {
            assert!(
                crate::parse(text)
                    .map(|trees| trees.iter().all(|tree| {
                        let mut names = Vec::new();
                        tree.variables(&mut names);
                        names.iter().all(|name| !crate::syntax::unwritten(name))
                    }))
                    .unwrap_or(true),
                "{text}"
            );
        }
        // An author's `?a.b` is the author's variable: named only where
        // it must not hold, it is refused as any such variable is, and
        // not taken for one an expansion made.
        let claims = "(claim :a/n :the xyz.a/n :as natural) (claim :b/m :the xyz.b/m :as natural)";
        let checked = check(
            &Analyzer::new()?,
            &format!("{claims} (select (?a :a/n ?n) (unless (?a :b/m ?a.b)))"),
        );
        let plain = check(
            &Analyzer::new()?,
            &format!("{claims} (select (?a :a/n ?n) (unless (?a :b/m ?ab)))"),
        );
        assert_eq!(
            checked.refusals().count(),
            plain.refusals().count(),
            "{:?} against {:?}",
            checked.diagnostics,
            plain.diagnostics
        );
        Ok(())
    }

    /// Two sites whose report relations would be named alike are refused,
    /// not read as one: the name is a prefix of the site's reference, and
    /// a test shortens it until two sites of one document meet.
    #[test]
    fn it_refuses_two_sites_named_alike() -> Result<(), Error> {
        let short = crate::compile::sites_named_with(0);
        let analyzer = Analyzer::new()?;
        let checked = check(
            &analyzer,
            "(claim :a/n :the xyz.a/n :as natural)
             (claim :b/n :the xyz.b/n :as natural)
             (claim :c/n :the xyz.c/n :as natural)
             (claim :d/n :the xyz.d/n :as natural)
             (select (?a :a/n ?n) (?b :b/n ?n))
             (select (?a :c/n ?n) (?b :d/n ?n))",
        );
        drop(short);
        let refusals: Vec<&Diagnostic> = checked.refusals().collect();
        assert!(
            refusals
                .iter()
                .any(|refused| matches!(&refused.refusal, Some(Error::Clash(..)))),
            "{refusals:?}"
        );
        assert!(checked.steps.is_empty());
        Ok(())
    }

    /// What `text` is, as `check` and `check_forms` say it: for each
    /// form, by its text, what it compiled to or that it was refused and
    /// why; and the declarations. The same for every order of the forms
    /// is what a document means whatever order it is written in.
    fn meaning(text: &str) -> Result<(Vec<String>, Vec<String>), Error> {
        let whole = check(&Analyzer::new()?, text);
        let mut said: Vec<String> = match whole.refusals().next() {
            Some(_) => {
                let mut refused: Vec<String> = whole
                    .refusals()
                    .filter_map(|refused| refused.refusal.as_ref())
                    .map(|error| format!("refused: {}", error_kind(error)))
                    .collect();
                refused.sort();
                refused.dedup();
                refused
            }
            None => {
                let mut trees: Vec<String> =
                    whole.analyzed.iter().map(ToString::to_string).collect();
                trees.sort();
                trees
            }
        };
        let forms = check_forms(&Analyzer::new()?, text);
        let trees = crate::parse(text)?;
        let mut each: Vec<String> = Vec::new();
        for (at, tree) in trees.iter().enumerate() {
            let refused = forms
                .refusals()
                .any(|refused| refused.path.first() == Some(&Segment::Item(at)));
            let compiled = forms.step_forms.iter().filter(|form| **form == at).count();
            each.push(format!("{tree}: refused {refused}, {compiled} steps"));
        }
        each.sort();
        said.extend(each);
        // A declaration says where it is written, which moves with the
        // order: what it declares is the same whatever the order.
        let mut declared: Vec<String> = forms
            .declarations
            .iter()
            .map(|declaration| {
                let mut declaration = declaration.clone();
                let unplaced = crate::DeclarationSource {
                    index: 0,
                    span: None,
                };
                match &mut declaration {
                    Declaration::Concept(concept) => concept.source = unplaced,
                    Declaration::Claim(claim) => claim.source = unplaced,
                }
                format!("{declaration:?}")
            })
            .collect();
        declared.sort();
        Ok((said, declared))
    }

    fn error_kind(error: &Error) -> &'static str {
        match error {
            Error::Read(_) => "read",
            Error::StrayComma => "stray-comma",
            Error::Unsaid(_) => "unsaid",
            Error::UnknownSaid(_) => "unknown-said",
            Error::SaidType(..) => "said-type",
            Error::SaidTwice(_) => "said-twice",
            Error::MisplacedSaid(_) => "misplaced-said",
            Error::NameWithin(_) => "name-within",
            Error::Unknown(_) => "unknown",
            Error::Lacking(..) => "lacking",
            Error::Undeclared(_) => "undeclared",
            Error::Unclaimed(_) => "unclaimed",
            Error::ReadUnmarked(_) => "read-unmarked",
            Error::OnlyOptional(..) => "only-optional",
            Error::SharedOptional(..) => "shared-optional",
            Error::WritesOptional(..) => "writes-optional",
            Error::Unfitting(..) => "unfitting",
            Error::Forged(_) => "forged",
            Error::Concluded(_) => "concluded",
            Error::Subjectless(_) => "subjectless",
            Error::Refused(_) => "refused",
            Error::SetPattern(..) => "set-pattern",
            Error::Collected(_) => "collected-variable",
            Error::Coded(..) => "coded",
            Error::Unplaced(_) => "unplaced",
            Error::Sent(_) => "sent",
            Error::UnknownLayer(..) => "unknown-layer",
            Error::UnknownFormula(..) => "unknown-formula",
            Error::Unkeyed(..) => "unkeyed",
            Error::Unpositioned(..) => "unpositioned",
            Error::Unfolded(..) => "unfolded",
            Error::Twofold(..) => "twofold",
            Error::Unsupported(_) => "unsupported",
            Error::Reserved(_) => "reserved",
            Error::DialogName(_) => "dialog-name",
            Error::Clash(..) => "clash",
            Error::Several(..) => "several",
            Error::Together(..) => "together",
            Error::Unsettled(..) => "unsettled",
            Error::Unsafe(_) => "unsafe",
            Error::Unchecked(_) => "unchecked",
            Error::Cycle(..) => "cycle",
            Error::Endless(..) => "endless",
            Error::Cardinality(..) => "cardinality",
            Error::Unheld(..) => "unheld",
            Error::Unfounded(..) => "unfounded",
            Error::Mistyped(..) => "mistyped",
            Error::EventType(..) => "event-type",
            Error::Starred(_) => "starred",
            Error::CollectionAttribute(..) => "collection-attribute",
            Error::AttributeDomain(..) => "attribute-domain",
            Error::UnstarredPosition(..) => "unstarred-position",
            Error::ElectsOne(..) => "elects-one",
            Error::Unranked(..) => "unranked",
            Error::ClaimLayer(..) => "claim-layer",
            Error::FormLayer(..) => "form-layer",
            Error::InNoLayer(..) => "in-no-layer",
            Error::BangClaim(..) => "bang-claim",
            Error::Unspelled(..) => "unspelled",
            Error::Contested(..) => "contested",
            Error::Misnamed(..) => "misnamed",
            Error::Disjoint(..) => "disjoint",
            Error::Supplants(..) => "supplants",
            Error::ClaimlessConcept(..) => "claimless-concept",
            Error::RetractedPart(..) => "retracted-part",
            Error::ByName(..) => "by-name",
            Error::Shape(_) => "shape",
            Error::Unfilled(..) => "unfilled",
            Error::StarredView(_) => "starred-view",
            Error::EventKey(..) => "event-key",
            Error::EventRead(..) => "event-read",
            Error::Handler(..) => "handler",
            Error::Posted(..) => "posted",
            Error::Unbuilt(..) => "unbuilt",
            Error::SizedFloat(_) => "sized-float",
            Error::TypesNoRead(..) => "types-no-read",
            Error::Inert(_) => "inert",
            Error::DialogOwned(_) => "dialog-owned",
            Error::Approves => "approves",
            Error::Unkept(..) => "unkept",
            Error::Derived(_) => "derived",
            Error::InvalidRelation(_) => "invalid-relation",
            Error::Unlisted(_) => "unlisted",
            Error::Builtin(..) => "builtin",
            Error::Unnamespaced(..) => "unnamespaced",
            Error::BoundTwice(..) => "bound-twice",
            Error::Unsubstituted(..) => "unsubstituted",
            Error::Unmarked(..) => "unmarked",
            Error::Circular(..) => "circular",
            Error::BlankInput(..) => "blank-input",
            Error::Untriggered(_) => "untriggered",
            Error::EntryTrigger(_) => "entry-trigger",
            Error::Unread(_) => "unread",
            Error::Unnamed(..) => "unnamed",
            Error::Untriggerable(_) => "untriggerable",
            Error::Ambiguous(..) => "ambiguous",
            Error::TwoMeanings(..) => "two-meanings",
            Error::PremisedWrite(_) => "premised-write",
            Error::Bare(_) => "bare",
            Error::Retired(..) => "retired",
        }
    }

    /// Every order of `forms`, each once: Heap's algorithm.
    fn orders(forms: &[&str]) -> Vec<Vec<String>> {
        let mut forms: Vec<String> = forms.iter().map(ToString::to_string).collect();
        let mut all = vec![forms.clone()];
        let mut counts = vec![0; forms.len()];
        let mut at = 0;
        while at < forms.len() {
            if counts[at] < at {
                forms.swap(if at % 2 == 0 { 0 } else { counts[at] }, at);
                all.push(forms.clone());
                counts[at] += 1;
                at = 0;
            } else {
                counts[at] = 0;
                at += 1;
            }
        }
        all
    }

    /// A document means the same in every order of its forms: what it
    /// declares, what each form compiles to, or that it is refused and
    /// why.
    #[test]
    fn it_means_the_same_in_every_order_of_its_forms() -> Result<(), Error> {
        let documents: Vec<Vec<&str>> = vec![
            vec![
                "(claim :todo/text :the xyz.todo/text :as text)",
                "(claim :out/n :the xyz.out/n :as text)",
                "(claim :task/item :the demo.task/item :as {:title text})
                 (assert (?t :task/item {:title ?x}) (?t :todo/text ?x))",
                "(assert (?t :out/n ?x) (?t :task/item {:title ?x}))",
                "(select (?t :task/item {:title ?x}))",
            ],
            // A concept over another concept beside what reads it.
            vec![
                "(claim :alt/text :the xyz.alt/text :as text)",
                "(claim :alt/card :the xyz.alt/card :as {:text text})
                 (assert (?a :alt/card {:text ?x}) (?a :alt/text ?x))",
                "(claim :doc/plain :the demo.doc/plain :as {:text any})
                 (assert (?d :doc/plain {:text ?x}) (?d :alt/card {:text ?x}))",
                "(select (?d :doc/plain {:text ?x}))",
            ],
        ];
        for forms in documents {
            let first = meaning(&forms.join("\n"))?;
            assert!(
                !first
                    .0
                    .iter()
                    .any(|said| said.starts_with("refused:") || said.contains("refused true")),
                "{forms:#?}: {first:#?}"
            );
            for order in orders(&forms) {
                assert_eq!(meaning(&order.join("\n"))?, first, "{order:#?}");
            }
        }
        Ok(())
    }

    /// A concept's lines are declared as the primitive forms read them: a type,
    /// a cardinality, a variant's cases and an entry of a collection each give
    /// the line its type, its cardinality and its field name.
    #[test]
    fn it_declares_every_line_as_its_primitive_read() -> Result<(), Error> {
        let checked = check(
            &Analyzer::new()?,
            r#"(claim :todo/text :the xyz.todo/text :as text)
               (claim :todo/state :the xyz.todo/state :as [:open :done])
               (claim :todo/list :the xyz.todo/list :as entity)
               (claim :todo/card :the xyz.todo/card :as {:list entity :state [:done :open] :text text})
               (assert (?t :todo/card* {:text ?x :state ?s :list ?l})
                 (?t :todo/text ?x)
                 (?t :todo/state* ?s)
                 (?t :todo/list ?l))"#,
        );
        assert!(
            checked.refusals().next().is_none(),
            "{:?}",
            checked.diagnostics
        );
        let Some(Declaration::Concept(todo)) = checked
            .declarations
            .iter()
            .find(|decl| matches!(decl, Declaration::Concept(_)))
        else {
            panic!("a concept: {:?}", checked.declarations);
        };
        let line = |concept: &crate::Concept, label: &str| {
            concept
                .lines
                .iter()
                .find(|line| line.parameter_name.as_deref() == Some(label))
                .cloned()
                .unwrap_or_else(|| panic!("a line named {label}: {:?}", concept.lines))
        };
        let text = line(todo, "text");
        assert_eq!(text.is, Syntax::Variable("x".into()));
        assert_eq!(text.kind.map(|kind| kind.to_string()), Some(":text".into()));
        assert_eq!(text.cardinality.as_deref(), Some("one"));
        assert!(text.descriptor.is_some());
        let state = line(todo, "state");
        assert_eq!(state.is, Syntax::Variable("s".into()));
        assert_eq!(state.cardinality.as_deref(), Some("many"));
        let list = line(todo, "list");
        assert_eq!(list.is, Syntax::Variable("l".into()));
        assert_eq!(list.cardinality.as_deref(), Some("one"));
        Ok(())
    }

    /// What a comment right above a rule says is the rule's
    /// description: the analyzed tree holds it, and the compiler is
    /// given it. A comment with a blank line under it is not about the
    /// rule.
    /// Its lines are kept as written (the maintainer, 2026-11-30;
    /// `tests/descriptions.rs` pins the rule).
    #[dialog_common::test]
    fn it_gives_a_rule_the_comment_above_it_as_its_description() -> Result<(), Error> {
        let analyzer = Analyzer::new()?;
        let checked = check(
            &analyzer,
            "; How a list is kept.

; Something to do, on a list.
(claim :todo/text :the xyz.todo/text :as text)
(claim :todo/done :the xyz.todo/done :as boolean)
(claim :todo/pending :the xyz.pending/text :as text)
(claim :todo/completed :the xyz.done/text :as text)

; Adding a to-do.
(claim :todo/add :the xyz.todo/add :as {:todo entity :text text})

; Adding a to-do
; opens it.
(effect (_ :todo/add! {:todo ?t :text ?x}) @name :todo/open
  (assert (?t :todo/text ?x :todo/done false))) ; and that is all

; What is left to do.
(assert (?t :todo/pending ?x)
  (?t :todo/text ?x)
  (?t :todo/done false))

(assert (?t :todo/completed ?x)
  (?t :todo/text ?x)
  (?t :todo/done true))
",
        );
        assert_eq!(checked.diagnostics, Vec::new());
        let descriptions: Vec<Option<String>> = checked
            .analyzed
            .iter()
            .map(|rule| {
                crate::phase::Definition::read(rule)
                    .ok()
                    .and_then(|def| match def.key("description") {
                        Some(Syntax::Constant(Value::String(s))) => Some(s.clone()),
                        _ => None,
                    })
                    .or_else(|| {
                        rule.operand()
                            .and_then(|operand| operand.terms.get("description"))
                            .and_then(|value| match value {
                                Syntax::Constant(Value::String(s)) => Some(s.clone()),
                                _ => None,
                            })
                    })
            })
            .collect();
        assert_eq!(
            descriptions,
            vec![
                Some("Adding a to-do\nopens it.\nand that is all".to_string()),
                Some("What is left to do.".to_string()),
                None,
            ]
        );
        let said: Vec<&str> = checked
            .written
            .comments(&[Segment::Item(0)])
            .into_iter()
            .map(Comment::said)
            .collect();
        assert_eq!(said, vec!["Something to do, on a list."]);

        let mut rules = Vec::new();
        let mut described = Vec::new();
        for step in &checked.steps {
            match step {
                Step::Induce(rule) => rules.push(rule.this()),
                Step::Deduce(rule) => {
                    assert_eq!(rule.descriptor().description, None);
                    rules.push(rule.this());
                }
                Step::Assert(statement) => described.push(statement.this.clone()),
                _ => {}
            }
        }
        assert_eq!(rules.len(), 3);
        assert_eq!(described, rules[..2].to_vec());
        Ok(())
    }

    fn started(diagnostic: &Diagnostic) -> (u32, u32) {
        let start = diagnostic.span.expect("a place in the text").start;
        (start.line, start.column)
    }

    #[dialog_common::test]
    fn it_gives_what_a_document_compiles_to_and_what_was_said_of_it() -> Result<(), Error> {
        let analyzer = Analyzer::new()?;
        let checked = check(
            &analyzer,
            "(claim :todo/text :the xyz.todo/text :as text)\n(claim :todo/add :the xyz.todo/add :as {:text text})\n(assert (todo:1 :todo/text \"milk\"))\n(:todo/add! {:text \"eggs\"})\n",
        );
        assert_eq!(checked.refusals().count(), 0);
        let [warning] = checked.diagnostics.as_slice() else {
            panic!("one warning: {:?}", checked.diagnostics);
        };
        assert_eq!(warning.severity(), Severity::Warning);
        assert_eq!(started(warning), (3, 0));
        assert!(matches!(checked.steps.first(), Some(Step::Assert(_))));
        assert!(checked.steps.len() > 1);
        Ok(())
    }

    /// Each phase says where what it refuses is, and a later phase does
    /// not run on what an earlier one refused.
    #[dialog_common::test]
    fn it_says_where_each_phase_refuses() -> Result<(), Error> {
        let analyzer = Analyzer::new()?;

        let misread = check(&analyzer, "(?a :a/n ?n)\n  (frobnicate ?a))");
        let [refused] = misread.diagnostics.as_slice() else {
            panic!("one refusal: {:?}", misread.diagnostics);
        };
        assert!(matches!(&refused.refusal, Some(Error::Read(_))));
        assert_eq!(started(refused), (1, 17));

        let unknown = check(
            &analyzer,
            "(claim :a/n :the xyz.a/n :as natural)\n(select (?a :a/n ?n)\n  (frobnicate ?a))",
        );
        let [refused] = unknown.diagnostics.as_slice() else {
            panic!("one refusal: {:?}", unknown.diagnostics);
        };
        assert!(matches!(&refused.refusal, Some(Error::Unknown(_))));
        assert_eq!(started(refused), (2, 2));
        assert_eq!(
            refused.span.map(|span| span.end),
            Some(Point {
                line: 2,
                column: 17
            })
        );

        let unsupported = check(
            &analyzer,
            "(claim :a/n :the xyz.a/n :as natural)\n  (select (?a :a/n ?n) (?n like \"x\"))",
        );
        let [refused] = unsupported.diagnostics.as_slice() else {
            panic!("one refusal: {:?}", unsupported.diagnostics);
        };
        assert!(matches!(&refused.refusal, Some(Error::UnknownFormula(..))));
        assert_eq!(started(refused), (1, 23));
        assert!(unsupported.steps.is_empty());
        Ok(())
    }

    /// The reader refuses a field a struct says twice (`:of`) at the form
    /// that says them.
    #[dialog_common::test]
    fn it_refuses_what_a_record_and_three_dots_may_not_say() -> Result<(), Error> {
        let analyzer = Analyzer::new()?;
        let text = "(claim :a/n :the xyz.a/n :as natural)\n  (f {:of 1 :of 2})";
        let checked = check(&analyzer, text);
        let [refused] = checked.diagnostics.as_slice() else {
            panic!("one refusal of {text}: {:?}", checked.diagnostics);
        };
        assert!(
            matches!(&refused.refusal, Some(Error::Refused(_))),
            "{text}: {refused:?}"
        );
        assert!(
            refused.message.contains("says `:of` twice"),
            "{}",
            refused.message
        );
        assert_eq!(started(refused), (1, 2), "{text}");
        assert!(checked.steps.is_empty());
        Ok(())
    }

    /// A document the compiler refuses is refused whole: the analyzer
    /// keeps none of its definitions.
    #[dialog_common::test]
    fn it_keeps_no_definition_of_a_document_the_compiler_refuses() -> Result<(), Error> {
        let analyzer = Analyzer::new()?;
        let refused = check(
            &analyzer,
            "(claim :item/n :the xyz.a/n :as natural)\n(select (?a :item/n ?n) (?n like \"x\"))",
        );
        assert!(matches!(
            refused
                .refusals()
                .next()
                .and_then(|refused| refused.refusal.as_ref()),
            Some(Error::UnknownFormula(..))
        ));
        assert!(refused.steps.is_empty());
        let after = check(&analyzer, "(select (?i :item/n ?n))");
        assert!(matches!(
            after
                .refusals()
                .next()
                .and_then(|refused| refused.refusal.as_ref()),
            Some(Error::Undeclared(_))
        ));
        Ok(())
    }

    const LIST: &str = "(claim :todo/text :the xyz.todo/text :as text)
(claim :todo/list :the xyz.todo/list :as entity)
(claim :todo/item :the xyz.todo/item :as {:list entity :text text})
(assert (?t :todo/item {:text ?x :list ?l})
  (?t :todo/text ?x)
  (?t :todo/list ?l))

(claim :list/items :the xyz.list :as {position entity})
(claim :list/entry :the demo.list/entry :as {:item entity :key text})
(assert (?l :list/entry* {:key ?k :item ?i})
  (?l :list/items* {?k ?i}))
";

    /// The `the:` of a line's descriptor, as Dialog-DB writes it.
    fn the(line: &crate::declare::Line) -> serde_json::Value {
        let descriptor = line.descriptor.as_ref().expect("a descriptor");
        serde_json::to_value(descriptor).expect("a descriptor writes")["the"].clone()
    }

    /// A line gives the field name its value goes by in the concept's head,
    /// and the attribute descriptor it compiles to, a line written as a
    /// read's field and one over a collection alike.
    #[dialog_common::test]
    fn it_gives_each_line_its_label_and_its_descriptor() -> Result<(), Error> {
        let checked = check(&Analyzer::new()?, LIST);
        assert_eq!(checked.diagnostics, Vec::new());
        let concepts: Vec<&crate::Concept> = checked
            .declarations
            .iter()
            .filter_map(|decl| match decl {
                Declaration::Concept(concept) => Some(concept),
                _ => None,
            })
            .collect();
        let [todo, list] = concepts.as_slice() else {
            panic!("two concepts: {:?}", checked.declarations);
        };
        let labels: Vec<Option<&str>> = todo
            .lines
            .iter()
            .map(|line| line.parameter_name.as_deref())
            .collect();
        assert_eq!(labels, vec![Some("text"), Some("list")]);
        assert_eq!(the(&todo.lines[0]), serde_json::json!("xyz.todo/text"));
        assert_eq!(the(&todo.lines[1]), serde_json::json!("xyz.todo/list"));
        let [entries] = list.lines.as_slice() else {
            panic!("one line: {:?}", list.lines);
        };
        assert_eq!(entries.parameter_name.as_deref(), Some("item"));
        assert_eq!(
            entries
                .key
                .as_ref()
                .and_then(|key| key.parameter_name.as_deref()),
            Some("key")
        );
        assert_eq!(the(entries)["domain"], serde_json::json!("xyz.list"));
        Ok(())
    }

    /// Each declaration and each step says the top-level form it came
    /// of, counted from 0.
    #[dialog_common::test]
    fn it_says_which_form_each_declaration_and_step_came_of() -> Result<(), Error> {
        let text = format!(
            "{LIST}
(claim :listed/text :the xyz.listed/text :as text)
(assert (todo:1 :todo/text \"milk\" :todo/list list:1))

; What is on a list.
(assert (?t :listed/text ?x) (?t :todo/item {{:text ?x :list ?l}}))
"
        );
        let checked = check(&Analyzer::new()?, &text);
        assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics);
        // A rule declares the relation it concludes, and is a step too.
        assert_eq!(checked.declaration_forms, vec![0, 1, 2, 3, 4, 5, 6, 7, 9]);
        assert_eq!(checked.step_forms.len(), checked.steps.len());
        assert!(
            checked
                .steps
                .iter()
                .any(|step| matches!(step, Step::Assert(_)))
        );
        assert!(checked.step_forms.contains(&8));
        assert!(checked.step_forms.contains(&9));
        Ok(())
    }

    /// Checked form by form, a document with a refused form still gives
    /// what its other forms declare and compile to, and the refusal says
    /// which form it is, by its way and its place. `check` refuses the
    /// same document whole.
    #[dialog_common::test]
    fn it_checks_a_document_form_by_form() -> Result<(), Error> {
        let text = format!(
            "{LIST}
(claim :listed/text :the xyz.listed/text :as text)
(nowhere ?t)

; What is on a list.
(assert (?t :listed/text ?x) (?t :todo/item {{:text ?x :list ?l}}))
"
        );
        let whole = check(&Analyzer::new()?, &text);
        assert!(whole.refusals().count() > 0);
        assert!(whole.steps.is_empty());

        let mut analyzer = Analyzer::new()?;
        let checked = check_forms(&analyzer, &text);
        let [refusal] = checked.refusals().collect::<Vec<_>>()[..] else {
            panic!("one refusal: {:?}", checked.diagnostics);
        };
        assert!(matches!(refusal.refusal, Some(Error::Unknown(_))));
        assert_eq!(refusal.path.first(), Some(&Segment::Item(8)));
        // A rule declares the relation it concludes, and is a step too.
        assert_eq!(checked.declaration_forms, vec![0, 1, 2, 3, 4, 5, 6, 7, 9]);
        assert!(!checked.steps.is_empty());
        assert!(checked.step_forms.contains(&9));
        // The steps carry the rule's description, as `check` gives it.
        assert!(
            checked
                .steps
                .iter()
                .any(|step| matches!(step, Step::Assert(_)))
        );
        // Applied, what the other forms defined is in force.
        analyzer.applied(&checked);
        let after = check(&analyzer, "(select (?t :todo/item {:text ?x :list ?l}))");
        assert_eq!(after.refusals().count(), 0);
        Ok(())
    }

    /// A form the compiler refuses drops only its own steps; what it
    /// declares is still given.
    #[dialog_common::test]
    fn it_keeps_the_other_forms_of_a_document_the_compiler_refuses_a_form_of() -> Result<(), Error>
    {
        let text = "(claim :item/n :the xyz.a/n :as natural)
(select (?a :item/n ?n) (?n like \"x\"))
(assert (item:1 :item/n 1))
";
        let checked = check_forms(&Analyzer::new()?, text);
        let [refusal] = checked.refusals().collect::<Vec<_>>()[..] else {
            panic!("one refusal: {:?}", checked.diagnostics);
        };
        assert!(matches!(refusal.refusal, Some(Error::UnknownFormula(..))));
        assert_eq!(refusal.path.first(), Some(&Segment::Item(1)));
        assert_eq!(checked.declaration_forms, vec![0]);
        assert_eq!(checked.step_forms, vec![2]);
        assert!(matches!(checked.steps.as_slice(), [Step::Assert(_)]));
        Ok(())
    }

    /// What compile refuses is said the same by `check` and by
    /// `check_forms`: of the form as the author wrote it, never of the
    /// rule it expanded to.
    #[test]
    fn it_quotes_the_authors_form_form_by_form_as_whole() -> Result<(), Error> {
        let claims = "(claim :list/name :the xyz.list/name :as text)
                      (claim :list/label :the xyz.list/label :as text)";
        let text = format!("{claims} (select (?l :list/name ?n) (unless (?l :list/label ?q)))");
        let said = |checked: Checked| {
            checked
                .diagnostics
                .iter()
                .map(|said| (said.form.clone(), said.path.clone(), said.message.clone()))
                .collect::<Vec<_>>()
        };
        let whole = said(check(&Analyzer::new()?, &text));
        let each = said(check_forms(&Analyzer::new()?, &text));
        assert_eq!(whole, each, "{text}");
        assert!(
            each.iter()
                .all(|(_, _, message)| !message.contains("(rule (report")),
            "{each:?}"
        );
        Ok(())
    }

    /// A test that shortens site names gives them back when it ends,
    /// however it ends: tests share a thread on wasm, and every later one
    /// would name its sites short and see two meet. A panic is caught
    /// only natively: on wasm it aborts, so this runs natively only, and
    /// the guard it tests is the same code there, held by
    /// `it_refuses_two_sites_named_alike`, which runs on both.
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn it_names_sites_in_full_after_a_test_that_shortened_them_fails() {
        let failed = std::panic::catch_unwind(|| {
            let _short = crate::compile::sites_named_with(0);
            panic!("a test that shortened site names fails");
        });
        assert!(failed.is_err());
        assert_eq!(
            crate::compile::SITE_LENGTH.with(std::cell::Cell::get),
            crate::compile::SITE
        );
    }

    /// A form the compiler refuses is refused alone: every other form
    /// compiles to what it does by itself, those that stand for several
    /// rules and those after it among them. Each is compiled once, where the
    /// shapes are looked for, and paired there with what it came to.
    #[test]
    fn it_compiles_each_form_to_its_own_steps_beside_a_refused_one() -> Result<(), Error> {
        let claims = "(claim :b/n :the xyz.b/n :as text)
                      (claim :b/m :the xyz.b/m :as text)
                      (claim :b/o :the xyz.b/o :as text)";
        let counts = "(assert (?t :app.c/n ?n) (?t :b/n ?n) (?t :b/m (count ?m)))";
        // Two rules, the second of which the compiler refuses.
        let refused = "(select (?t :b/n ?n) (?t :b/m (count ?m)) (unless (?t :b/o ?q)))";
        let plain = "(assert (?t :app.c/o ?o) (?t :b/o ?o))";
        let select = "(select (?t :b/m ?m))";
        // One whose value is a shape, by which every form is compiled again.
        let shape = "(assert (?t :app.c/v {:l [... (distinct ?n)]}) (?t :b/m _) (?t :b/n ?n))";
        let steps = |checked: &Checked, at: usize| -> Vec<String> {
            let steps = checked.steps.iter().zip(&checked.step_forms);
            let of = steps.filter(|(_, form)| **form == at);
            of.map(|(step, _)| match step {
                Step::Deduce(rule) => rule.this().to_string(),
                // What it is stored as is told by entity: a compiled rule
                // numbers its variables anew each time.
                Step::Shaped(shaped) => {
                    let stored = shaped.stored.iter().map(|rule| rule.this().to_string());
                    let stored: Vec<_> = stored.collect();
                    let written = (&shaped.subject, &shaped.value, &shaped.premises);
                    format!("{written:?} {:?} {stored:?}", shaped.parts)
                }
                step => format!("{step:?}"),
            })
            .collect()
        };
        for (forms, shaped) in [
            (vec![counts, refused, plain, select], false),
            (vec![refused, select, counts, plain], false),
            (vec![counts, refused, shape, plain, select], true),
        ] {
            let text = format!("{claims}\n{}", forms.join("\n"));
            let checked = check_forms(&Analyzer::new()?, &text);
            let made = |step: &Step| matches!(step, Step::Shaped(_));
            assert_eq!(
                checked.steps.iter().any(made),
                shaped,
                "{:?}",
                checked.diagnostics
            );
            for (at, form) in forms.iter().enumerate() {
                let alone = check(&Analyzer::new()?, &format!("{claims}\n{form}"));
                assert_eq!(alone.refusals().next().is_some(), *form == refused);
                assert_eq!(
                    steps(&checked, at + 3),
                    steps(&alone, 3),
                    "{form} of {text}"
                );
            }
            let paths: Vec<_> = checked.refusals().map(|said| said.path.clone()).collect();
            let at = forms.iter().position(|form| *form == refused);
            assert_eq!(paths, [vec![Segment::Item(at.unwrap_or_default() + 3)]]);
            assert!(check(&Analyzer::new()?, &text).steps.is_empty(), "{text}");
        }
        Ok(())
    }

    /// What the compiler refuses is said once per form, whole or form by
    /// form.
    #[test]
    fn it_says_a_compile_refusal_once_per_form() -> Result<(), Error> {
        let text = "(claim :b/n :the xyz.b/Name :as text) (select (?t :b/n ?n))";
        for checked in [
            check(&Analyzer::new()?, text),
            check_forms(&Analyzer::new()?, text),
        ] {
            let mut paths: Vec<_> = checked.refusals().map(|said| said.path.clone()).collect();
            let all = paths.len();
            paths.dedup();
            assert_eq!(paths.len(), all, "{:?}", checked.diagnostics);
        }
        Ok(())
    }

    /// A write written again in a document is a step again, in its
    /// place: a document is a sequence, and the second assert of a claim
    /// after its retract is what leaves the claim. A rule written again
    /// is one step, as installing it again changes nothing.
    #[test]
    fn it_keeps_a_write_written_again_and_installs_a_rule_once() -> Result<(), Error> {
        for (text, steps) in [
            (
                r#"(claim :r/o :the xyz.r/o :as text)
                   (assert (x:1 :r/o "A"))
                   (retract (x:1 :r/o "A"))
                   (assert (x:1 :r/o "A"))"#,
                3,
            ),
            (
                r#"(claim :m/tag :the xyz.m/tag :as text)
                   (claim :n/v :the xyz.n/v :as natural)
                   (effect (?t :n/v 3) (assert (?t :m/tag "seen")))
                   (effect (?t :n/v 3) (assert (?t :m/tag "seen")))"#,
                1,
            ),
        ] {
            let checked = check(&Analyzer::new()?, text);
            assert!(
                checked.refusals().next().is_none(),
                "{text}: {:?}",
                checked.diagnostics
            );
            assert_eq!(checked.steps.len(), steps, "{text}: {:?}", checked.steps);
        }
        Ok(())
    }

    /// A select whose head folds declares the claim of its fold for the
    /// document that asks it alone: a session running many selects, each
    /// distinct, holds after they are applied the relations it held before
    /// them.
    #[test]
    fn it_keeps_no_head_folds_claim_of_an_applied_select() -> Result<(), Error> {
        let mut analyzer = Analyzer::new()?;
        let claims = check(
            &analyzer,
            "(claim :c/v :the xyz.c/v :as integer)
             (claim :out/m :the xyz.out/m :as integer)",
        );
        assert!(
            claims.refusals().next().is_none(),
            "{:?}",
            claims.diagnostics()
        );
        analyzer.applied(&claims);
        let before = analyzer.relations().clone();
        for at in 0..50 {
            let select = check(
                &analyzer,
                &format!("(select (?t :out/m (max ?v)) (?t :c/v* ?v) (?v = {at}))"),
            );
            assert!(
                select.refusals().next().is_none(),
                "{:?}",
                select.diagnostics()
            );
            analyzer.applied(&select);
            assert_eq!(analyzer.relations(), &before);
        }
        Ok(())
    }
}
