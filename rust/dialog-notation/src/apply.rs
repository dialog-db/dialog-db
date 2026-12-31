//! Applying a document to a branch: the one way its forms are run.
//!
//! [`apply`] takes what [`check`](crate::check) made of a document and
//! runs it on a branch as one transaction, its forms a sequence:
//!
//! - Each write is staged in the order written, and each write with a
//!   a write's premises read the branch as the forms before it left it, through
//!   the transaction it is part of: what they asserted and retracted,
//!   and what the rules they installed derive. A write under
//!   claim of one value a subject reads as the commit will leave its cell.
//! - Every match of a write's premises is read before any of them is written, so
//!   a write does not see itself.
//! - A command a form issues, and what the inductive rules it fires
//!   write, land at commit, after every form has run: a later write's premises in
//!   the same document reads the command itself, through the relations
//!   of the layer commands are on, but not what rules make of it. What
//!   a rule writes lands in the commit the forms' writes do, and under
//!   a claim of one value a subject succeeds the newest claim, one a form of the
//!   same document wrote too.
//! - The document commits once. A refusal or an error on the way writes
//!   nothing. When another writer moves the branch first, the document
//!   is run again over the head that won, its premises read again.
//! - Queries, selects and views are answered after the commit, so each
//!   reads what the whole document left, form by form: each form's
//!   answer is its own, and one that fails hides no other.
//!
//! It comes in layers. [`stage`] stages a document into a transaction
//! the caller holds, on a branch or through a stack ([`Stage`]), reads
//! each write's premises through it, and reports what each form did
//! ([`DocumentReport`]); it never commits. [`answer`] answers the
//! document's queries, selects and views from a branch once the caller
//! has committed. [`apply`] is the two on a branch: it opens the
//! transaction, stages, commits once and answers.
//!
//! An embedder that drives [`Step`]s itself takes these on itself: each
//! [`Write`](crate::Write) has to be read through the transaction the
//! steps before it are staged in, and the answers read after the
//! commit.

use dialog_capability::Provider;
use dialog_effects::archive::Import;
use dialog_effects::authority::Attest;
use dialog_effects::blob::Import as BlobImport;
use dialog_effects::blob::Size as BlobSize;
use dialog_effects::memory::Publish;
use futures_util::future::join_all;
use futures_util::stream::{self, StreamExt as _};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Mutex, PoisonError};

use dialog_corpus::{Entity, Relation, Statement, Value, ValueDataType, memory_layer};
use dialog_query::attribute::Attribution;
use dialog_query::concept::descriptor::ConceptStatement;
use dialog_query::error::EvaluationError;
use dialog_query::{Cardinality, ConceptConclusion};
use dialog_repository::{
    Branch, CommitError, Retraction, RetractionOutcome, Retractions, Revision, SESSION,
    StackTransaction, Transaction, TransactionBatch, Transient,
};

use crate::claimed::Owed;
use crate::live::gather;
use crate::live::{Live, LiveError, Reader};
use futures_util::future::try_join;

use crate::store::{LeftOut, Read, Rows};
use crate::view::leveled::{CHAINS_AT_ONCE, Leveled};
use crate::view::shape::Subscription;
use crate::written::Segment;
use crate::{Analyzer, Checked, Declaration, Diagnostic, Error, Step, StoredClaim, Syntax};

/// What a document is applied through: what a [`Reader`] reads through,
/// and what a commit publishes through.
pub trait Writer:
    Reader
    + Provider<BlobSize>
    + Provider<BlobImport>
    + Provider<Import>
    + Provider<Publish>
    + Provider<Attest>
{
}

impl<T> Writer for T where
    T: Reader
        + Provider<BlobSize>
        + Provider<BlobImport>
        + Provider<Import>
        + Provider<Publish>
        + Provider<Attest>
{
}

/// What applying a document made.
#[derive(Debug)]
pub struct Applied {
    /// The revision the branch stands at after the document: the one it
    /// committed, or the one it stood at when the document wrote
    /// nothing.
    pub revision: Option<Revision>,
    /// What each form that asks answers, in the order written: each
    /// form's own, so one that fails hides no other.
    pub answers: Answers,
    /// What there is to say about the document that refuses nothing:
    /// its warnings.
    pub diagnostics: Vec<Diagnostic>,
    /// What each form of the document staged, as [`stage`] says it.
    pub report: DocumentReport,
    /// Whether the branch was read again once the document had committed,
    /// for what other writers left since. An error says it could not be:
    /// the document is on the branch all the same, and `revision` and
    /// `answers` are of the branch as its commit left it.
    pub refreshed: Result<(), CommitError>,
    /// Whether what the document writes is on the branch. An error says it
    /// is not, and why: the document writes claims and nothing else, and its
    /// commit reads a block this replica does not hold, of a remote that did
    /// not answer ([`CommitError::unfetched`]). Its claims are in force in
    /// the analyzer, and the next document applied that writes anything
    /// saves them with its own. An analyzer dropped before that takes them
    /// with it: evaluate the document again. A warning says so too.
    pub saved: Result<(), CommitError>,
}

/// Why a document was not applied, or was applied and not answered.
#[derive(Debug, thiserror::Error)]
pub enum ApplyError {
    /// The document was checked by other definitions than are in force
    /// now: one that defines or retracts something has landed since
    /// ([`Analyzer::is_current`]), and may be what this one is refused
    /// with. Nothing of the document was applied. Check it again, which
    /// refuses it where the two clash and says why, and apply that.
    #[error(
        "the document was checked before another that defines or retracts something was applied: \
         check it again, and apply what that check gives"
    )]
    Stale,
    /// A form of the document is refused: nothing of it was applied. The
    /// diagnostic says which, and where.
    #[error("{}", .0.message)]
    Refused(Box<Diagnostic>),
    /// What a match of a write's premises made is refused: nothing of the
    /// document was applied.
    #[error("{}", crate::syntax::told(&.0.to_string()))]
    Notation(#[from] Error),
    /// Dialog-DB failed to read a write's premises: nothing of the
    /// document was applied.
    #[error(transparent)]
    Evaluation(#[from] EvaluationError),
    /// The commit failed: nothing of the document was applied.
    #[error(transparent)]
    Commit(#[from] CommitError),
    /// A rule's retraction names a rule the notation stored for a fold a
    /// definition reads in a premise (`crate::phase::fold`): it is not
    /// the author's to retract, as no definition reading the fold would
    /// answer without it. Nothing of the document was applied.
    #[error(
        "{0} is a rule the notation stores for a fold a definition reads, `(?s :rel (count \
         ?n))`: it is not uninstalled by itself; uninstall the definitions that read the fold"
    )]
    Generated(Entity),
    /// A rule cannot write what it answers a command of the document with
    /// ([`CommitError::CommandUnanswered`]), be it one another replica
    /// stored: nothing of the document was applied. A document that
    /// uninstalls the rule is not refused for it.
    // `reason` is no `source`: it names the rule by its bare identity, which
    // a caller that prints the chain would show beside the form to run.
    #[error(
        "nothing of this was stored, as a rule that acts on a command it sends cannot write what \
         it is to: {}. `(uninstall {rule})` takes that rule out",
        unwritable(.reason)
    )]
    Unanswered {
        /// The rule.
        rule: Entity,
        /// Why it cannot write.
        reason: Box<CommitError>,
    },
}

/// What a rule cannot write, for `reason`, without the rule's identity.
fn unwritable(reason: &CommitError) -> String {
    match reason {
        CommitError::Key { error, .. } => error.to_string(),
        CommitError::HeadKeyNotText {
            attribute, value, ..
        } => format!("an entry of {attribute} is keyed by {value}, and a key is text"),
        CommitError::HeadLayerNotEntity {
            attribute, value, ..
        } => format!("{attribute} goes into the layer {value}, which is no entity"),
        reason => reason.to_string(),
    }
}

mod sealed {
    /// What only the crate implements [`Stage`](super::Stage) for.
    pub trait Sealed {}
    impl Sealed for dialog_repository::Transaction<&dialog_repository::Branch> {}
    impl Sealed for dialog_repository::Transaction<dialog_repository::TransactionBatch> {}
    impl Sealed for dialog_repository::StackTransaction<&dialog_repository::Branch> {}
}

/// What a document is staged into: a transaction the caller builds, on a
/// branch, through a stack, or of a chain of commits, which is how an
/// application stores its rules anew in a migration
/// ([`Branch::migration`]). Implemented for [`Transaction`] and
/// [`StackTransaction`] on a branch and for a [`Transaction`] of a
/// [`TransactionBatch`], and for nothing else. What is staged
/// is read back through [`Read`], which both implement: a stage that
/// cannot read what is staged in it could not read a write's premises.
pub trait Stage: sealed::Sealed + Sized {
    /// `statement` asserted.
    fn assert<S: Statement>(self, statement: S) -> Self;
    /// `statement` retracted.
    fn retract<S: Statement>(self, statement: S) -> Self;
    /// `statement`, a command, issued: it holds for the commit.
    fn dispatch<S: Statement>(self, statement: S) -> Self;
    /// Whether nothing is staged yet.
    fn is_empty(&self) -> bool;
}

impl Stage for Transaction<&Branch> {
    fn assert<S: Statement>(self, statement: S) -> Self {
        Transaction::assert(self, statement)
    }
    fn retract<S: Statement>(self, statement: S) -> Self {
        Transaction::retract(self, statement)
    }
    fn dispatch<S: Statement>(self, statement: S) -> Self {
        Transaction::dispatch(self, statement)
    }
    fn is_empty(&self) -> bool {
        Transaction::is_empty(self)
    }
}

impl Stage for Transaction<TransactionBatch> {
    fn assert<S: Statement>(self, statement: S) -> Self {
        Transaction::assert(self, statement)
    }
    fn retract<S: Statement>(self, statement: S) -> Self {
        Transaction::retract(self, statement)
    }
    fn dispatch<S: Statement>(self, statement: S) -> Self {
        Transaction::dispatch(self, statement)
    }
    fn is_empty(&self) -> bool {
        Transaction::is_empty(self)
    }
}

impl Stage for StackTransaction<&Branch> {
    fn assert<S: Statement>(self, statement: S) -> Self {
        StackTransaction::assert(self, statement)
    }
    fn retract<S: Statement>(self, statement: S) -> Self {
        StackTransaction::retract(self, statement)
    }
    fn dispatch<S: Statement>(self, statement: S) -> Self {
        StackTransaction::dispatch(self, statement)
    }
    fn is_empty(&self) -> bool {
        StackTransaction::is_empty(self)
    }
}

/// What [`stage`] staged of a document, form by form.
#[derive(Debug, Clone, Default)]
pub struct DocumentReport {
    /// A report for each form read, in the order written.
    pub forms: Vec<FormReport>,
    /// What is to be said of what the reads left out, a warning at each
    /// form whose write read less than the store holds; and at a claim, that
    /// the store holds another of its name nothing tells it from.
    pub diagnostics: Vec<Diagnostic>,
    /// The claims of earlier documents that no commit has stored
    /// ([`Analyzer::applied_unsaved`]), staged with this one: once it has
    /// committed, tell the analyzer ([`Analyzer::saved`]).
    pub saved: Vec<StoredClaim>,
}

impl DocumentReport {
    /// Tell the facts retracted that were stored from those that were not,
    /// [`Did::NotStored`], by `retractions`, what the commit of the document
    /// found of them ([`Transaction::tell`]). A fact an earlier form
    /// asserted, retracted, or put another value in the place of, is told
    /// by that form. A retraction from a session layer also takes what an
    /// earlier form asserted into the primary or a durable layer; of what one
    /// took from there, or hid from another session layer, it is told as it
    /// was before the document.
    ///
    /// [`apply`] does this. A caller that stages a document itself has its
    /// transaction [tell](Transaction::tell), and calls this once it has
    /// committed.
    pub fn told(&mut self, retractions: Vec<Retraction>) {
        let found: HashMap<(Cell, Value), Retraction> = retractions
            .into_iter()
            .map(|told| {
                let fact = told.fact.clone();
                let cell = (told.layer.clone(), fact.the, fact.of);
                ((cell, fact.is), told)
            })
            .collect();
        // How many retractions of each fact the forms before made.
        let mut made: HashMap<(Cell, Value), usize> = HashMap::new();
        let mut written = Written::default();
        let layer = |fact: &Attribution| fact.layer.clone().unwrap_or_else(memory_layer);
        for form in &mut self.forms {
            let mut did = Vec::with_capacity(form.did.len());
            for done in std::mem::take(&mut form.did) {
                match done {
                    Did::Asserted(facts) => {
                        for fact in &facts.with {
                            written.assert(&layer(fact), &facts.this, fact);
                        }
                        did.push(Did::Asserted(facts));
                    }
                    Did::Retracted(facts) => {
                        let this = facts.this;
                        let (mut stored, mut absent, mut passed) = (vec![], vec![], vec![]);
                        for fact in facts.with {
                            let layer = layer(&fact);
                            let cell = (layer.clone(), fact.the.clone(), this.clone());
                            let at = (cell, fact.is.clone());
                            let told = found.get(&at);
                            let made = made.entry(at).or_default();
                            let said = told.and_then(|told| *told.each.get(*made)?);
                            *made += 1;
                            let took = said.map(|said| said == RetractionOutcome::Taken);
                            let left = written.retract(&layer, &this, &fact, took);
                            let took = left.or_else(|| told.map(|told| told.held));
                            match (took.unwrap_or(true), said) {
                                (true, _) => stored.push(fact),
                                (false, Some(RetractionOutcome::NotLast)) => passed.push(fact),
                                (false, _) => absent.push(fact),
                            }
                        }
                        let facts = |with| ConceptStatement {
                            this: this.clone(),
                            with,
                        };
                        if !stored.is_empty() {
                            did.push(Did::Retracted(facts(stored)));
                        }
                        if !absent.is_empty() {
                            did.push(Did::NotStored(facts(absent)));
                        }
                        if !passed.is_empty() {
                            did.push(Did::NotLast(facts(passed)));
                        }
                    }
                    other => did.push(other),
                }
            }
            form.did = did;
        }
    }

    /// Say of each retraction of a record that took nothing which record of
    /// the relation holds what it names and more: a read of a record is open,
    /// `{:a 1}` finds `{:a 1 :b 2}`, and a retraction is of the whole.
    fn larger(&self, retractions: &[Retraction]) -> Vec<Diagnostic> {
        let mut said = Vec::new();
        for form in &self.forms {
            for did in &form.did {
                let Did::NotStored(facts) = did else {
                    continue;
                };
                for fact in &facts.with {
                    let layer = fact.layer.clone().unwrap_or_else(memory_layer);
                    let told = retractions.iter().find(|told| {
                        let named = (&told.fact.of, &told.fact.the, &told.fact.is);
                        told.layer == layer && named == (&facts.this, &fact.the, &fact.is)
                    });
                    let held = told.into_iter().flat_map(|told| &told.beside);
                    if let Some(message) = held.filter_map(|held| part_of(&fact.is, held)).next() {
                        let path = vec![Segment::Item(form.form)];
                        said.push(Diagnostic::warned(None, path, message));
                    }
                }
            }
        }
        said
    }
}

/// What is said where `named` is a record and `held` another that has all of
/// it and more.
fn part_of(named: &Value, held: &Value) -> Option<String> {
    let entries = |value| crate::data::entries(value).ok().flatten();
    let (part, whole) = (entries(named)?, entries(held)?);
    let within = part
        .iter()
        .all(|(key, value)| whole.get(key) == Some(value));
    if named == held || !within {
        return None;
    }
    let shown = |value| Syntax::of_value(value).ok();
    let (named, held) = (shown(named)?, shown(held)?);
    Some(format!(
        "nothing is retracted: a record is retracted whole, and the one stored is {held}, which \
         holds more than {named}. Write all of it, or read it into a variable in a rule and \
         retract that"
    ))
}

/// An attribute of an entity in a layer.
type Cell = (Entity, Relation, Entity);

/// What the forms of a document read so far left of each cell they wrote.
#[derive(Default)]
struct Written(HashMap<Cell, Left>);

/// What a document's forms left of a cell.
#[derive(Default)]
struct Left {
    /// Whether each value a form wrote is there.
    values: HashMap<Value, bool>,
    /// The last value a form asserted of each stratum, which a read of one
    /// value returns and the next assertion of one takes the place of.
    last: HashMap<ValueDataType, Value>,
}

impl Left {
    /// Whether a retraction of `fact` finds what it names, `None` where no
    /// form says. Of one value that is the last alone.
    fn holds(&self, fact: &Attribution) -> Option<bool> {
        let written = |value: &Value| self.values.get(value).copied();
        match self.last.get(&fact.is.stratum()) {
            Some(last) if fact.cardinality == Cardinality::One => {
                Some(last.reads_through(&fact.is, fact.lens) && written(last) == Some(true))
            }
            _ => written(&fact.is),
        }
    }
}

impl Written {
    /// `fact` of `this` asserted into `layer`.
    fn assert(&mut self, layer: &Entity, this: &Entity, fact: &Attribution) {
        let cell = (layer.clone(), fact.the.clone(), this.clone());
        let left = self.0.entry(cell).or_default();
        let last = left.last.insert(fact.is.stratum(), fact.is.clone());
        if fact.cardinality == Cardinality::One
            && let Some(last) = last
        {
            left.values.insert(last, false);
        }
        left.values.insert(fact.is.clone(), true);
    }

    /// `fact` of `this` retracted from `layer`: whether it was there, `None`
    /// where only the commit knows. `said` is what the commit says of this
    /// very retraction, which goes before what the forms do.
    fn retract(
        &mut self,
        layer: &Entity,
        this: &Entity,
        fact: &Attribution,
        said: Option<bool>,
    ) -> Option<bool> {
        let cell = (layer.clone(), fact.the.clone(), this.clone());
        let left = self.0.entry(cell).or_default();
        let held = said.or_else(|| left.holds(fact));
        if held != Some(false) {
            let last = left.last.get(&fact.is.stratum());
            let last = last.filter(|_| fact.cardinality == Cardinality::One);
            let taken = last.unwrap_or(&fact.is).clone();
            left.values.insert(taken, false);
        }
        let session = |layer: &Entity| layer.as_str().starts_with(SESSION);
        // One from a session layer hides the fact in the layers beneath.
        let beneath = || {
            let there = self.0.iter().any(|((at, the, of), left)| {
                !session(at) && *the == fact.the && of == this && left.holds(fact) == Some(true)
            });
            there.then_some(true)
        };
        match held {
            None if session(layer) => beneath(),
            held => held,
        }
    }
}

/// What one form of a document did.
#[derive(Debug, Clone)]
pub struct FormReport {
    /// Which form, counted from 0 among the forms read.
    pub form: usize,
    /// Its refusal, when it was refused: it staged nothing. A form with
    /// none was kept. In a document checked whole (`Checked::whole`),
    /// a form refused with the document holds the document's first
    /// refusal.
    pub refused: Option<Diagnostic>,
    /// What it staged, in order.
    pub did: Vec<Did>,
}

/// One thing a form did.
#[derive(Debug, Clone)]
pub enum Did {
    /// Facts asserted.
    Asserted(ConceptStatement),
    /// A fact written about a definition of the form, said on it with a
    /// key of no namespace, `@name :todo/card`.
    Related(crate::Meta),
    /// A claim stored, under its short name.
    Claimed(StoredClaim),
    /// Facts retracted: what [`stage`] says of every retraction, and once
    /// the commit has told what it found ([`DocumentReport::told`]), as
    /// [`apply`] has it do, those that were stored in the layer the
    /// retraction names, or, where that is a session layer, read in the
    /// primary or a durable layer: it hides them there.
    Retracted(ConceptStatement),
    /// Facts retracted that were not stored in the layer the retraction
    /// names, nor, where that is a session layer, read in the primary or a
    /// durable layer, each with it: nothing was taken for them, which is no
    /// error. A fact a rule derives is one, and still reads: retract what it
    /// is derived from, or the rule. A session layer keeps the retraction of
    /// one no rule derives, and today goes on hiding the fact when it is
    /// written beneath later.
    NotStored(ConceptStatement),
    /// Facts a plain retraction names that are stored where it retracts
    /// them, and are not the last of their relation: another value is, the
    /// one a plain read returns. Nothing was taken for them, which is no
    /// error. A retraction with `*` on the relation, `(retract (?p :post/tag*
    /// "draft"))`, takes a value whether it is the last or not.
    NotLast(ConceptStatement),
    /// A command issued.
    Issued(ConceptStatement),
    /// What was installed, and the entity it is stored under. Always
    /// given: every rule that compiles has an identity since main's
    /// "`this()` and `encode()` are total". The `Option` stays so a match
    /// on it does not change.
    Installed(Installation, Option<Entity>),
    /// What the branch stores already as the form writes it, and the entity
    /// it is stored under: nothing of it was written. Whether it is in force
    /// was not looked at: a rule can be stored and set aside, and a view
    /// stored under a newer one. [`not_in_force`] says so, and whoever shows
    /// an author what a document did asks it.
    Stored(Installation, Entity),
    /// A write's premises read. Each match follows as the
    /// [`Asserted`](Did::Asserted), [`Retracted`](Did::Retracted),
    /// [`NotStored`](Did::NotStored) or [`NotLast`](Did::NotLast) it made, so nothing follows when nothing matched.
    Read,
    /// What the write's read left out: the write was applied with the
    /// rows the read gave, which may be fewer than the store holds.
    LeftOut(Vec<LeftOut>),
    /// A query, a select or a view, answered after the commit
    /// ([`answer`]).
    Asked,
    /// A rule, a concept or a query written again: it is the same as the
    /// one the form named here came to, installed once, at that form.
    Repeats(usize),
    /// A stored definition uninstalled, by its entity: the facts it was found
    /// by, or every fact of a claim.
    Uninstalled(Entity),
    /// A rule whose value is structured, kept as the shape its selects
    /// and subscriptions are kept by: nothing of it is written.
    Shaped,
}

/// What a form installed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Installation {
    /// A rule that derives: a concept's, a query's, a derived attribute's.
    Deduction,
    /// A rule that writes when its premises come to hold.
    Induction,
    /// A rule about syntax: what a form of its operator stands for.
    Syntax,
    /// A concept marked as a command's: its facts hold for one round.
    Transient,
}

/// A commit refused for `effect`, which acted on the facts `held` and did not
/// end that, as a refusal of the form of `checked` it was written in.
fn unending(
    analyzer: &Analyzer,
    checked: &Checked,
    effect: Entity,
    held: Vec<dialog_corpus::Fact>,
) -> ApplyError {
    let mut steps = checked.steps.iter().zip(&checked.step_forms);
    let form = steps.find_map(|(step, form)| match step {
        Step::Induce(rule) if rule.this() == effect => Some(*form),
        _ => None,
    });
    let Some(form) = form else {
        return ApplyError::Commit(CommitError::EffectHolds { effect, held });
    };
    let facts = held.iter().map(|fact| {
        let the = fact.the.to_string();
        let claims = analyzer.relations().kept_under(&the);
        let names = claims.iter().map(|claim| claim.name.trim_end_matches('*'));
        let name = names.min().unwrap_or(&the);
        let is = crate::compile::written(&fact.is);
        format!("`({} :{name} {is})`", fact.of)
    });
    let facts = facts.collect::<Vec<_>>().join(" and ");
    let path = vec![crate::Segment::Item(form)];
    let mut refused = Diagnostic::refused(None, path, Error::Unending(facts));
    refused.span = refused.place(&checked.written);
    ApplyError::Refused(Box::new(refused))
}

/// Stage `checked`, what [`check`](crate::check) or
/// [`check_forms`](crate::check_forms) made of a document, into
/// `transaction`, the caller's: its writes in order, each write with a
/// premises read through `transaction` as the forms before it left it,
/// with the rule its premises read through laid over that read alone.
/// It never commits: the caller commits, tells `analyzer` that the
/// document landed ([`Analyzer::applied`]), and may then [`answer`] the
/// document's questions, or drops the transaction to write nothing.
///
/// `analyzer` is the one that checked the document. Where a document that
/// defines or retracts something has landed since that check, this one is
/// refused, [`ApplyError::Stale`], and nothing is staged: check it again.
/// Keep the analyzer from other documents until the commit, as nothing
/// after this asks again.
///
/// It refuses no form itself of a document it stages: it stages the steps
/// `checked` holds and says each form's refusal beside it, so a document
/// checked form by form keeps the forms that were not refused. A document [`check`]
/// refused holds no step and stages nothing. An error reading a write's premises
/// is returned, with nothing more staged.
///
/// [`check`]: crate::check
pub async fn stage<T: Stage + Read<E>, E: Reader>(
    transaction: T,
    analyzer: &Analyzer,
    checked: &Checked,
    env: &E,
) -> Result<(T, DocumentReport), ApplyError> {
    if !analyzer.is_current(checked) {
        return Err(ApplyError::Stale);
    }
    staged(transaction, analyzer.owed(), checked, env).await
}

/// [`stage`], of a document known to be current.
async fn staged<T: Stage + Read<E>, E: Reader>(
    mut transaction: T,
    owed: &Owed,
    checked: &Checked,
    env: &E,
) -> Result<(T, DocumentReport), ApplyError> {
    // The views the document's own took the place of.
    let mut replaced = BTreeSet::new();
    let mut forms: Vec<FormReport> = (0..read(checked))
        .map(|form| FormReport {
            form,
            refused: None,
            did: Vec::new(),
        })
        .collect();
    for refused in checked.refusals() {
        if let Some(Segment::Item(at)) = refused.path.first()
            && let Some(report) = forms.get_mut(*at)
            && report.refused.is_none()
        {
            report.refused = Some(refused.clone());
        }
    }
    // A document checked whole is refused whole: each form is refused
    // with it, by its own refusal or the first of the document.
    if checked.whole
        && let Some(first) = checked.refusals().next()
    {
        for report in forms.iter_mut().filter(|report| report.refused.is_none()) {
            report.refused = Some(first.clone());
        }
    }
    for (at, earlier) in &checked.repeats {
        if let Some(report) = forms.get_mut(*at) {
            report.did.push(Did::Repeats(*earlier));
        }
    }
    let mut claims: Vec<(usize, &StoredClaim)> = checked
        .declarations
        .iter()
        .zip(&checked.declaration_forms)
        .filter_map(|(declaration, at)| match declaration {
            Declaration::Claim(claim) => Some((*at, &*claim.stored)),
            _ => None,
        })
        .collect();
    claims.sort_by_key(|(at, _)| *at);
    let standing = crate::names::standing(checked, &transaction, env).await;
    let mut claims = claims.into_iter().peekable();
    // The claims up to a form are stored before what the form comes to, so
    // one retracted and then claimed again stands.
    let mut claim = |mut transaction: T, until: usize, forms: &mut Vec<FormReport>| {
        while let Some((at, stored)) = claims.next_if(|(at, _)| *at <= until) {
            if let Some(report) = forms.get_mut(at)
                && report.refused.is_none()
            {
                report.did.push(Did::Claimed(stored.clone()));
                // One the store holds is not written again, so a document
                // of claims that are there and reads makes no revision.
                if !standing
                    .claims
                    .contains(&(stored.this.clone(), stored.name.clone()))
                {
                    transaction = transaction.assert(stored.clone());
                }
            }
        }
        transaction
    };
    let mut left: Vec<Diagnostic> = standing.overlapping;
    left.extend(standing.competing);
    // One the branch stores is not written again: a text that is applied at
    // each start says nothing new, and a write would stand after an
    // uninstall this replica has not heard of.
    let stored_already = |of: &Entity| standing.definitions.contains(of);
    let made = |kind: Installation, of: Entity| match stored_already(&of) {
        true => Did::Stored(kind, of),
        false => Did::Installed(kind, Some(of)),
    };
    for (step, at) in checked.steps.iter().zip(&checked.step_forms) {
        transaction = claim(transaction, *at, &mut forms);
        let mut did = Vec::new();
        transaction = match step {
            Step::Write(write) => {
                let read: Rows<ConceptConclusion> = transaction
                    .read(write.query.select.clone(), &write.query.rules(), env)
                    .await?;
                did.push(Did::Read);
                if !read.left_out.is_empty() {
                    for left_out in &read.left_out {
                        let diagnostic = Diagnostic::left_out(
                            None,
                            vec![Segment::Item(*at)],
                            left_out.clone(),
                            write.query.said(left_out),
                        );
                        if !left.contains(&diagnostic) {
                            left.push(diagnostic);
                        }
                    }
                    did.push(Did::LeftOut(read.left_out.clone()));
                }
                for row in &read.rows {
                    let statement = write.statement(row)?;
                    transaction = if write.retract {
                        did.push(Did::Retracted(statement.clone()));
                        transaction.retract(statement)
                    } else {
                        did.push(Did::Asserted(statement.clone()));
                        transaction.assert(statement)
                    };
                }
                transaction
            }
            Step::Assert(statement) => {
                did.push(Did::Asserted(statement.clone()));
                transaction.assert(statement.clone())
            }
            Step::Relate(meta) => {
                did.push(Did::Related(meta.clone()));
                match standing.said.contains(meta) {
                    true => transaction,
                    false => transaction.assert(meta.clone()),
                }
            }
            Step::Retract(statement) => {
                did.push(Did::Retracted(statement.clone()));
                transaction.retract(statement.clone())
            }
            Step::Issue(statement) => {
                did.push(Did::Issued(statement.clone()));
                transaction.dispatch(statement.clone())
            }
            // A rule is kept on the branch, one that holds a struct too.
            Step::Deduce(rule) => {
                did.push(made(Installation::Deduction, rule.this()));
                match stored_already(&rule.this()) {
                    true => transaction,
                    false => transaction.assert((**rule).clone()),
                }
            }
            Step::Induce(rule) => {
                did.push(made(Installation::Induction, rule.this()));
                match stored_already(&rule.this()) {
                    true => transaction,
                    false => transaction.assert((**rule).clone()),
                }
            }
            Step::Syntax(rule) => {
                let entity = rule.entity().clone();
                did.push(made(Installation::Syntax, entity));
                match stored_already(rule.entity()) {
                    true => transaction,
                    false => transaction.assert((**rule).clone()),
                }
            }
            Step::Transient(concept) => {
                did.push(made(Installation::Transient, concept.clone()));
                match stored_already(concept) {
                    true => transaction,
                    false => transaction.assert(Transient(concept.clone())),
                }
            }
            Step::Query(_) | Step::Subscribed(_) => {
                did.push(Did::Asked);
                transaction
            }
            // The rules a shape is stored as, kept as any other rule is.
            Step::Shaped(shaped) => {
                did.push(Did::Shaped);
                if let Some(superseded) = &shaped.replaced {
                    // With what was said of it: its form and its names are
                    // of the rule that takes its place.
                    let rule = superseded.this();
                    let stored = transaction.read(rule_facts(&rule), &[], env).await?;
                    let facts = stored.rows.iter();
                    for claim in facts.filter(|claim| goes_with_rule(&claim.the().to_string())) {
                        transaction = withdraw(transaction, claim);
                    }
                    replaced.insert(rule.clone());
                    did.push(Did::Uninstalled(rule));
                }
                for rule in &shaped.stored {
                    did.push(made(Installation::Deduction, rule.this()));
                    if !stored_already(&rule.this()) {
                        transaction = transaction.assert(rule.clone());
                    }
                }
                if let (Some(rule), Some(source)) = (shaped.rule(), &shaped.source)
                    && !stored_already(&rule.this())
                {
                    transaction = transaction.assert(crate::view::synced::beside(rule, source));
                }
                transaction
            }
            // Read through the transaction, so a rule installed by a form
            // before it in the document is found too.
            Step::Unrule(rule) => 'step: {
                // What a claim is stored as is under its names, which the
                // claim does not say, so every one is read, beside the rest.
                let claims = async {
                    match crate::claimed::is_claim(rule) {
                        true => transaction.read(stored_claims(), &[], env).await,
                        false => Ok(Rows {
                            rows: Vec::new(),
                            left_out: Vec::new(),
                        }),
                    }
                };
                let (stored, claims) =
                    try_join(transaction.read(rule_facts(rule), &[], env), claims).await?;
                let facts: Vec<_> = stored
                    .rows
                    .into_iter()
                    .filter(|claim| goes_with_rule(&claim.the().to_string()))
                    .collect();
                // A claim goes whole: under every name it is stored under,
                // with what was said of it. It is one by what is stored of it:
                // a concept declared in Rust is an entity of the same scheme.
                let claimed = claims.rows.into_iter().filter(|claim| {
                    crate::claimed::entity(&claim.is).is_ok_and(|this| this == *rule)
                });
                let claimed: Vec<_> = claimed.collect();
                // One that no commit has stored yet is in force as well.
                let owes = owed.claims.iter().any(|claim| claim.this == *rule);
                if !claimed.is_empty() || owes {
                    for claim in claimed.into_iter().chain(facts) {
                        transaction = withdraw(transaction, &claim);
                    }
                    did.push(Did::Uninstalled(rule.clone()));
                    break 'step transaction;
                }
                let indexes = dialog_query::rule::statement::index_attrs();
                let indexes = indexes.map(dialog_query::Relation::from);
                let found = facts.iter().filter(|claim| indexes.contains(claim.the()));
                let mut found: Vec<_> = found.collect();
                // An index of no body, which only a peer writes, names no
                // definition unless a read would come to it.
                let finding = dialog_query::rule::statement::finding_attrs();
                let finding = finding.map(dialog_query::Relation::from);
                let body = dialog_query::rule::statement::source_attr();
                let body = dialog_query::Relation::from(body);
                let bodied = facts.iter().any(|claim| *claim.the() == body);
                if !bodied && !found.iter().any(|claim| finding.contains(claim.the())) {
                    found.clear();
                }
                // A body that is no rule of the entity, a peer's, is reported
                // whatever is stored beside it, so it goes with the index. Where
                // the entity holds no other, all a rule is stored as goes, and
                // what was said of the entity stays: it may be more than a rule.
                // One of a newer release is a definition this one cannot read,
                // out of force already.
                let known =
                    |claim: &dialog_query::Claim| is_rule(rule, claim) || is_newer(rule, claim);
                let (own, none): (Vec<_>, Vec<_>) = facts
                    .iter()
                    .filter(|claim| *claim.the() == body)
                    .partition(|claim| known(claim));
                if own.is_empty() && !none.is_empty() {
                    let stored = |claim: &&dialog_query::Claim| {
                        claim.the().to_string().starts_with(RULE_FACTS)
                    };
                    found = facts.iter().filter(stored).collect();
                } else {
                    found.extend(none);
                }
                // A view the document writes anew took its place, and what it
                // was stored as went with it.
                if found.is_empty() && replaced.contains(rule) {
                    did.push(Did::Uninstalled(rule.clone()));
                    break 'step transaction;
                }
                if found.is_empty() {
                    return Err(refused(checked, *at, Error::NotInstalled(rule.to_string())));
                }
                // A rule the notation derives a fold by is named after
                // the fold's relation, under its own domain. One stored
                // there that is not that fold answers nothing, and is
                // anyone's to retract.
                let folded = format!("on:{}.", crate::phase::fold::FOLDED);
                if facts.iter().any(|claim| {
                    *claim.the()
                        == dialog_query::Relation::from(
                            dialog_query::rule::statement::derives_attr(),
                        )
                        && matches!(&claim.is, dialog_corpus::Value::Entity(on)
                            if on.to_string().starts_with(&folded))
                }) && facts.iter().any(|claim| {
                    matches!(&claim.is, Value::Bytes(body)
                        if dialog_query::DeductiveRule::decode(body)
                            .is_ok_and(|rule| dialog_query::notation::fold::names(&rule)))
                }) {
                    return Err(ApplyError::Generated(rule.clone()));
                }
                for claim in found {
                    transaction = withdraw(transaction, claim);
                }
                did.push(Did::Uninstalled(rule.clone()));
                transaction
            }
        };
        if let Some(report) = forms.get_mut(*at) {
            report.did.extend(did);
        }
    }
    transaction = claim(transaction, usize::MAX, &mut forms);
    // What earlier documents left unsaved goes with a commit there is
    // anyway: a document that writes nothing is not made to wait for one.
    let mut saved = Vec::new();
    if !transaction.is_empty() {
        let mut owed = owed.clone();
        owed.settle(checked);
        owed.forget(|claim| {
            let taken = |step: &Step| matches!(step, Step::Unrule(of) if of == claim);
            checked.steps.iter().any(taken)
        });
        for said in owed.said {
            transaction = transaction.assert(said);
        }
        for claim in &owed.claims {
            transaction = transaction.assert(claim.clone());
        }
        saved = owed.claims;
    }
    Ok((
        transaction,
        DocumentReport {
            forms,
            diagnostics: left,
            saved,
        },
    ))
}

/// The refusal of the form at `at` for what the store holds, `error`.
fn refused(checked: &Checked, at: usize, error: Error) -> ApplyError {
    let mut refused = Diagnostic::refused(None, vec![Segment::Item(at)], error);
    refused.span = refused.place(&checked.written);
    ApplyError::Refused(Box::new(refused))
}

/// The namespace of the facts a rule is stored as.
const RULE_FACTS: &str = "dialog.rule/";

/// Whether a fact of `the` about a rule or a claim goes when it is
/// retracted: what a rule is stored as, what the engine reported of it, and
/// what its form said of it under `dialog.meta/`, which no document can retract on its own.
///
/// A fact under a `dialog.rule/` name this release does not write is a
/// peer's, of a later release say. It stays: a commit writes no such name,
/// so taking it would refuse the retraction of the rule, and what it means
/// is not known here.
fn goes_with_rule(the: &str) -> bool {
    (the.starts_with(RULE_FACTS) && dialog_corpus::tree::is_engine_written(the))
        || the.starts_with(dialog_corpus::tree::META)
}

/// Whether `claim` is a body a newer release writes under `entity`: of a later
/// format, or a definition of a later version.
fn is_newer(entity: &Entity, claim: &dialog_query::Claim) -> bool {
    use dialog_query::definition::{NamedDefinition, NamedError};
    use dialog_query::rule::body::{FORMAT, format_of};
    match &claim.is {
        Value::Bytes(body) => format_of(body).is_some_and(|of| of > FORMAT),
        body => matches!(
            NamedDefinition::read(entity, body),
            Err(NamedError::Newer { .. })
        ),
    }
}

/// Whether `claim` is the body of the rule `entity`.
fn is_rule(entity: &Entity, claim: &dialog_query::Claim) -> bool {
    match &claim.is {
        Value::Bytes(body) => {
            dialog_query::DeductiveRule::decode(body).is_ok_and(|rule| rule.this() == *entity)
                || dialog_query::InductiveRule::decode(body)
                    .is_ok_and(|rule| rule.this() == *entity)
        }
        body => dialog_query::definition::syntax::SyntaxRule::read(entity, body).is_ok(),
    }
}

/// `transaction` with the fact `claim` of a rule withdrawn, as the
/// engine's own.
fn withdraw<T: Stage>(transaction: T, claim: &dialog_query::Claim) -> T {
    let (the, of, is) = (claim.the.clone().into(), claim.of.clone(), claim.is.clone());
    match claim.the().to_string().starts_with(RULE_FACTS) {
        true => transaction.retract(dialog_query::rule::statement::RuleFact { the, of, is }),
        false => transaction.retract(crate::Meta { the, of, is }),
    }
}

/// Every claim, under every name.
fn stored_claims() -> dialog_query::attribute::query::all::AttributeQueryAll {
    use dialog_query::Term;
    dialog_query::attribute::query::all::AttributeQueryAll::new(
        Term::from(dialog_query::the!("dialog.concept/value")),
        Term::var("of"),
        Term::var("is"),
        Term::var("cause"),
    )
}

/// Every fact stored under `rule`, whatever its attribute.
fn rule_facts(rule: &Entity) -> dialog_query::attribute::query::all::AttributeQueryAll {
    use dialog_query::Term;
    dialog_query::attribute::query::all::AttributeQueryAll::new(
        Term::var("the"),
        Term::from(rule.clone()),
        Term::var("is"),
        Term::var("cause"),
    )
}

/// How many forms `checked` read: every form a step, a refusal, a repeat
/// or the text's own notes name.
fn read(checked: &Checked) -> usize {
    let noted = checked
        .written
        .notes
        .keys()
        .filter_map(|path| match path.as_slice() {
            [Segment::Item(at)] => Some(*at),
            _ => None,
        });
    let refused =
        checked
            .diagnostics
            .iter()
            .filter_map(|diagnostic| match diagnostic.path.first() {
                Some(Segment::Item(at)) => Some(*at),
                _ => None,
            });
    let repeated = checked.repeats.iter().map(|(at, _)| *at);
    let declared = checked.declaration_forms.iter().copied();
    noted
        .chain(refused)
        .chain(repeated)
        .chain(declared)
        .chain(checked.step_forms.iter().copied())
        .max()
        .map_or(0, |last| last + 1)
}

/// What a document's queries, selects and views answer, form by form.
#[derive(Debug, Default)]
pub struct Answers {
    /// Each form that asks, in the order written.
    pub forms: Vec<FormAnswer>,
    /// What is to be said of what the answers' reads left out, a warning
    /// at each form that may answer differently for it.
    pub diagnostics: Vec<Diagnostic>,
}

/// What one form that asks answers.
#[derive(Debug)]
pub struct FormAnswer {
    /// Which form, counted from 0 among the forms read, as
    /// [`FormReport::form`] counts it.
    pub form: usize,
    /// Its answer, or why it has none: its own, whatever the other
    /// forms answer.
    pub answered: Result<Vec<Syntax>, LiveError>,
    /// What its reads left out, each once: it may answer differently for
    /// it.
    pub left_out: Vec<LeftOut>,
}

/// How many of a document's queries, selects and views are read at once: a
/// document may hold any number.
///
/// It multiplies with how many lists of one page are ([`CHAINS_AT_ONCE`]):
/// 64 pages of 16 lists would be 1,024 reads at once. Where a document's
/// views have more than [`LISTS_AT_ONCE`] lists, each reads fewer of its own
/// together ([`chains_at_once`]).
const READS_AT_ONCE: usize = 64;

/// How many lists of all the views read at once are read together. Over six
/// connections more were no faster: 64 pages of 16 lists take as long 2
/// lists of each at once as 16.
const LISTS_AT_ONCE: usize = 128;

/// How many lists of each of `views` are read at once: as many as a view
/// read alone, unless they have too many together.
fn chains_at_once<'a>(views: impl Iterator<Item = &'a Subscription>) -> usize {
    let (views, lists) = views.fold((0, 0), |(views, lists), view| {
        (views + 1, lists + view.shaped.count())
    });
    match lists <= LISTS_AT_ONCE {
        true => CHAINS_AT_ONCE,
        false => (LISTS_AT_ONCE / READS_AT_ONCE.min(views)).min(CHAINS_AT_ONCE),
    }
}

/// What one step that asks answers, and what its reads left out.
type Answered = Result<(Vec<Syntax>, Vec<LeftOut>), LiveError>;

/// What `asked`, the step at `step`, answers, `chains` lists of a view read
/// at once.
async fn ask<S: Read<E>, E: Reader>(
    store: &S,
    live: &Live,
    step: usize,
    asked: &Step,
    chains: usize,
    env: &E,
) -> (usize, Answered) {
    let answered = match asked {
        Step::Query(query) => rows(store, query, env)
            .await
            .map(|read| (read.rows, read.left_out)),
        Step::Subscribed(view) => match view.leveled(live) {
            Ok(mut leveled) => view.answer_from(&mut leveled, env, chains).await,
            Err(error) => Err(error),
        },
        _ => Ok((Vec::new(), Vec::new())),
    };
    (step, answered)
}

/// What `view`, the step at `step`, answers through `leveled`, its levels,
/// `chains` lists of it read at once.
async fn poll<E: Reader>(
    step: usize,
    view: &Subscription,
    leveled: &mut Leveled,
    chains: usize,
    env: &E,
) -> (usize, Answered) {
    (step, view.answer_from(leveled, env, chains).await)
}

/// Whether `error` is of the store or the network, and so may not come again:
/// not of what the step asks.
fn may_pass(error: &LiveError) -> bool {
    matches!(
        error,
        LiveError::Evaluation(EvaluationError::Store(_) | EvaluationError::UnreadLayer { .. })
    )
}

/// What each of `asks`, steps that ask, answers. None reads what another
/// answers, so they are read together, a bounded number at once.
async fn ask_together<'a, S, E>(
    store: &S,
    live: &Live,
    asks: impl Iterator<Item = (usize, &'a Step)> + Clone,
    env: &E,
) -> BTreeMap<usize, Answered>
where
    S: Read<E> + dialog_common::ConditionalSync,
    E: Reader,
{
    let chains = chains_at_once(asks.clone().filter_map(|(_, asked)| match asked {
        Step::Subscribed(view) => Some(&**view),
        _ => None,
    }));
    // Those that lay a fold on the session overlay wait for the others:
    // laying one moves the session, which a view reads again for.
    let mut plain = Vec::new();
    let mut laying = Vec::new();
    for (step, asked) in asks {
        match asked {
            Step::Subscribed(view) if !view.shaped.laid.is_empty() => laying.push((step, view)),
            _ => plain.push(Box::pin(ask(store, live, step, asked, chains, env))),
        }
    }
    let mut read: BTreeMap<usize, Answered> =
        stream::iter(plain).buffered(READS_AT_ONCE).collect().await;
    for together in laying.chunks(READS_AT_ONCE) {
        // Every fold is laid before any view is read, and taken off once
        // all have been.
        let mut views = Vec::with_capacity(together.len());
        for (step, view) in together {
            match view.leveled(live) {
                Ok(leveled) => views.push((*step, view, leveled)),
                Err(error) => {
                    read.insert(*step, Err(error));
                }
            }
        }
        let mut polls = Vec::with_capacity(views.len());
        for (step, view, leveled) in &mut views {
            polls.push(Box::pin(poll(*step, view, leveled, chains, env)));
        }
        read.extend(join_all(polls).await);
    }
    read
}

/// The answers to the queries, selects and views of `checked`, form by
/// form, read from `store` as it stands: after the caller committed
/// what [`stage`] staged, what the whole document left. A form that
/// cannot be answered says why in its own entry, and the forms after it
/// are answered still. They are read together, a bounded number at once,
/// and those that fail on the store or the network once more.
///
/// `store` is a [`Branch`] or a [`Stack`](dialog_repository::Stack) over
/// one. A document staged through a stack is answered through the same
/// stack: a form that reads a layer the stack holds reads it there, and
/// read from the bare branch it would not.
pub async fn answer<S, E>(store: &S, checked: &Checked, env: &E) -> Answers
where
    S: Read<E> + dialog_common::ConditionalSync,
    for<'a> &'a S: Into<Live>,
    E: Reader,
{
    let live: Live = store.into();
    let no_names = BTreeMap::new();
    let asks = || {
        checked
            .steps
            .iter()
            .enumerate()
            .filter(|(_, step)| matches!(step, Step::Query(_) | Step::Subscribed(_)))
    };
    let asked = ask_together(store, &live, asks(), env);
    let mut read = crate::names::begun(checked, store, env, asked).await;
    // Steps read together share the request for a block, and so its failure.
    // Those it failed are read once more, together, so that one request
    // dropped fails none of them. Once: a link that is down stays down.
    let failed: BTreeSet<usize> = read
        .iter()
        .filter(|(_, answered)| matches!(answered, Err(error) if may_pass(error)))
        .map(|(step, _)| *step)
        .collect();
    if !failed.is_empty() {
        let again = asks().filter(|(step, _)| failed.contains(step));
        read.extend(ask_together(store, &live, again, env).await);
    }
    let mut answers = Answers::default();
    for (step, asked) in asks() {
        let Some(at) = checked.step_forms.get(step) else {
            continue;
        };
        let (answered, left_out) = match read.remove(&step) {
            Some(Ok((rows, left_out))) => (Ok(rows), left_out),
            Some(Err(error)) => (Err(error), Vec::new()),
            None => continue,
        };
        let names = match asked {
            Step::Query(query) => &query.names,
            _ => &no_names,
        };
        for left in &left_out {
            let diagnostic = Diagnostic::left_out(
                None,
                vec![Segment::Item(*at)],
                left.clone(),
                crate::compile::said(left, names),
            );
            if !answers.diagnostics.contains(&diagnostic) {
                answers.diagnostics.push(diagnostic);
            }
        }
        // A form of several steps that ask is one entry: its answers
        // together, or its first error.
        match answers.forms.last_mut() {
            Some(last) if last.form == *at => {
                gather(&mut last.left_out, left_out);
                last.answered = match (
                    std::mem::replace(&mut last.answered, Ok(Vec::new())),
                    answered,
                ) {
                    (Ok(mut before), Ok(more)) => {
                        before.extend(more);
                        Ok(before)
                    }
                    (Err(error), _) | (Ok(_), Err(error)) => Err(error),
                };
            }
            _ => answers.forms.push(FormAnswer {
                form: *at,
                answered,
                left_out,
            }),
        }
    }
    answers
}

/// The rows `query` answers on `store`, its own rule, when it has
/// several premises, laid over the branch for it alone.
async fn rows<S: Read<E>, E: Reader>(
    store: &S,
    query: &crate::Query,
    env: &E,
) -> Result<Rows<Syntax>, LiveError> {
    if let Some(asked) = &query.asked {
        crate::supplied::supply_stored(env);
        let found: Rows<dialog_query::query::PremiseRow> =
            store.read(asked.query.clone(), &[], env).await?;
        return Ok(Rows {
            rows: query.asked_rows(&found.rows)?,
            left_out: found.left_out,
        });
    }
    let found: Rows<ConceptConclusion> = store
        .read(query.select.clone(), &query.rules(), env)
        .await?;
    Ok(Rows {
        rows: found
            .rows
            .iter()
            .map(|row| query.row(row))
            .collect::<Result<_, Error>>()?,
        left_out: found.left_out,
    })
}

/// Apply `checked`, what [`check`](crate::check) made of a document, to
/// `branch`: [`stage`] it in a transaction of the branch, commit once,
/// built again over the head that won when another writer moves the
/// branch first, put what it defines in force in `analyzer`, and
/// [`answer`] it from what the commit left: once it
/// has committed it errs no more, so an error always means nothing of the
/// document was applied, and a form that cannot be answered says so in
/// [`Applied::answers`]. See the [module docs](self).
///
/// One document is applied though its commit failed: one that writes claims
/// and nothing else, where the commit reads a block of a remote that does
/// not answer. It is in force for `analyzer`, and saved with the next
/// document that writes ([`Applied::saved`]).
///
/// `analyzer` is the one that checked the document. Where a document that
/// defines or retracts something has landed since that check, this one is
/// [`ApplyError::Stale`] and nothing of it is applied: check it again. The
/// analyzer is held until the document has landed, so none lands between.
/// To answer several documents that only ask at once, use [`answer`], which
/// does not take it.
///
/// A document with a refusal is [`ApplyError::Refused`], with the first
/// refusal, and nothing of it is applied: a document is applied whole.
pub async fn apply<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    checked: &Checked,
    env: &E,
) -> Result<Applied, ApplyError> {
    // Before its refusals, which rest on what was in force then too.
    if !analyzer.is_current(checked) {
        return Err(ApplyError::Stale);
    }
    if let Some(refused) = checked.refusals().next() {
        return Err(ApplyError::Refused(Box::new(refused.clone())));
    }
    let report: Mutex<DocumentReport> = Mutex::new(DocumentReport::default());
    // Only a document that retracts a fact has anything to be told.
    let retracts = checked.steps.iter().any(|step| match step {
        Step::Retract(_) => true,
        Step::Write(write) => write.retract,
        _ => false,
    });
    let retractions = Retractions::new();
    let owed = analyzer.owed();
    let committed = branch
        .transact(|transaction| {
            let (report, retractions) = (&report, &retractions);
            async move {
                let (transaction, made) = staged(transaction, owed, checked, env).await?;
                *report.lock().unwrap_or_else(PoisonError::into_inner) = made;
                Ok::<_, ApplyError>(match retracts {
                    true => transaction.tell(retractions),
                    false => transaction,
                })
            }
        })
        .perform(env)
        .await;
    let mut report = report.into_inner().unwrap_or_else(PoisonError::into_inner);
    let saved = match committed {
        Ok(_) => {
            analyzer.applied(checked);
            analyzer.saved(&report);
            Ok(())
        }
        Err(ApplyError::Commit(error)) if error.unfetched() && checked.only_claims() => {
            analyzer.applied_unsaved(checked);
            report.saved.clear();
            Err(error)
        }
        Err(ApplyError::Commit(CommitError::EffectHolds { effect, held })) => {
            return Err(unending(analyzer, checked, effect, held));
        }
        Err(ApplyError::Commit(CommitError::CommandUnanswered { rule, reason })) => {
            return Err(ApplyError::Unanswered { rule, reason });
        }
        Err(error) => return Err(error),
    };
    // The document is on the branch from here on: an error now is not of
    // applying it, and a caller told of one would take it for not landed.
    let refreshed = branch.refresh(env).await.map_err(CommitError::from);
    let revision = branch.revision();
    let answers = answer(branch, checked, env).await;
    if retracts {
        let retractions = retractions.take();
        report.told(retractions.clone());
        let larger = report.larger(&retractions);
        report.diagnostics.extend(larger);
    }
    let mut diagnostics = Vec::new();
    for diagnostic in checked
        .diagnostics
        .iter()
        .chain(&report.diagnostics)
        .chain(&answers.diagnostics)
    {
        if let Some(attribute) = &diagnostic.unread
            && !unread_on(branch, attribute, env).await
        {
            continue;
        }
        diagnostics.push(diagnostic.clone());
    }
    if let Err(error) = &saved {
        diagnostics.push(Diagnostic::warned(
            None,
            Vec::new(),
            format!(
                "the concepts of this text hold for this session and are not saved yet: {error}. \
                 They are saved with the next text that writes something. If the session ends \
                 before that, evaluate this text again"
            ),
        ));
    }
    Ok(Applied {
        revision,
        answers,
        diagnostics,
        report,
        refreshed,
        saved,
    })
}

/// Why the definitions `report` says were stored already ([`Did::Stored`]) are
/// not in force in `store`, a warning each, with the form to write to change it
/// where there is one: a rule that was set aside, and a view that is stored
/// under a newer one. `report` is what [`apply`] or [`stage`] said of `checked`.
///
/// Nothing is said of a macro stored under a newer one of the same pattern: a
/// form comes to what the newer one says, though this one is not in force.
///
/// Ask it wherever an author is shown what a document did. Applying a document
/// does not wait for it, as an app that applies its text at each start has
/// nobody to tell. For each definition it reads the rules that a read of what
/// the definition concludes reaches, and none other of the space.
pub async fn not_in_force<S, E>(
    store: &S,
    checked: &Checked,
    report: &DocumentReport,
    env: &E,
) -> Result<Vec<Diagnostic>, EvaluationError>
where
    S: Read<E>,
    E: Reader,
{
    let stored: Vec<(usize, &Entity)> = (report.forms.iter())
        .flat_map(|form| form.did.iter().map(move |did| (form.form, did)))
        .filter_map(|(at, did)| match did {
            Did::Stored(_, of) => Some((at, of)),
            _ => None,
        })
        .collect();
    let definitions = stored.iter().map(|(_, of)| (*of).clone()).collect();
    let views = crate::names::views(checked);
    let why = crate::names::not_in_force(&definitions, &views, store, env).await?;
    let said = stored.into_iter().filter_map(|(at, of)| {
        let why = why.get(of)?;
        let message = format!("this is stored already, {why}");
        let at = vec![Segment::Item(at)];
        Some(Diagnostic::warned(None, at, message))
    });
    Ok(said.collect())
}

/// Whether no rule `branch` holds reads `attribute`: the warning a check
/// gives a send no rule the analyzer kept reads
/// ([`Diagnostic::unread`]) stands only where none of the branch's does
/// either, one this analyzer never saw (another session's, a peer's)
/// included. A rule reads an attribute when its trigger index names it
/// (`dialog.rule/on`, an inductive rule's premises) or its reverse index
/// does (`dialog.rule/reads`, a deductive rule's body). Where the branch
/// cannot be read, it is not known, and nothing is said.
async fn unread_on<E: Reader>(branch: &Branch, attribute: &str, env: &E) -> bool {
    use dialog_query::rule::statement::{on_attr, on_entity, reads_attr};
    use dialog_query::stream::TryStreamExt as _;
    let Ok(relation) = attribute.parse::<dialog_corpus::Relation>() else {
        return false;
    };
    let Some(on) = on_entity(&relation) else {
        return false;
    };
    for index in [on_attr(), reads_attr()] {
        let selector = dialog_corpus::Selector::new()
            .the(index)
            .is(dialog_corpus::Value::Entity(on.clone()));
        let Ok(rows) = branch.claims().select(selector).perform(env).await else {
            return false;
        };
        let mut rows = std::pin::pin!(rows);
        match rows.try_next().await {
            Ok(None) => {}
            Ok(Some(_)) | Err(_) => return false,
        }
    }
    true
}
