//! Which rules about syntax a member approved together.
//!
//! Two rules that conclude different forms of one form are warned of until
//! a member says that both are meant, `(assert (rule:A
//! :syntax-approved-with* rule:B))`. It is a fact of the space like any
//! other: whoever may write writes it, every replica that syncs has it, and
//! it covers the two rules wherever they meet and whichever of them it
//! names first. A rule is named by its entity, so an edited rule is another
//! rule and is asked about again.
//!
//! Only what a member wrote counts. The facts are read as they are stored
//! in the branch, so nothing a deduction concludes is one, and no rule may
//! write one ([`dialog_corpus::tree::is_withheld_from_rules`]). A value
//! that names no rule approves nothing.

use dialog_common::Gather as _;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, OnceLock, PoisonError};

use dialog_corpus::tree::APPROVED_WITH;
use dialog_corpus::{Entity, Relation, Selector, Value};
use dialog_query::stream::TryStreamExt as _;
use dialog_repository::Branch;
use futures_util::future::try_join_all;

use super::checked::relations;
use super::spelling::Kept;
use crate::live::Reader;
use crate::phase::claim::{Claim, Relations};
use crate::phase::core::Kind;
use crate::{Analyzer, Error, Syntax, phase};

/// The approvals the forms of a compile are held to: those a branch
/// stores, and those written beside the forms. They are read only once two
/// rules disagree about a form, those of each rule once.
#[derive(Debug, Default)]
pub struct Approvals<'a> {
    branch: Option<&'a Branch>,
    /// What is written beside the forms, over what the branch stores:
    /// whether the two are approved, the first named first.
    written: BTreeMap<(Entity, Entity), bool>,
    read: Mutex<BTreeMap<Entity, Vec<Entity>>>,
    /// The text the forms are of, checked by the analyzer: what a name the
    /// text writes means.
    text: Option<(&'a Analyzer, &'a [Syntax])>,
    document: OnceLock<Relations>,
}

impl<'a> Approvals<'a> {
    /// Those `branch` stores.
    pub fn of(branch: &'a Branch) -> Approvals<'a> {
        Approvals {
            branch: Some(branch),
            ..Approvals::default()
        }
    }

    /// These, with what `forms` assert and without what they retract, the
    /// last word on two rules standing: a text is applied whole, so an
    /// approval stands with the rules and the forms written beside it. A
    /// relation is an approval by what `kept` says it is kept under.
    pub(super) fn beside(mut self, forms: &[Syntax], kept: &Kept) -> Approvals<'a> {
        for form in forms {
            for (pair, stands) in approves(form, kept) {
                self.written.insert(pair, stands);
            }
        }
        self
    }

    /// These, for forms of the text `trees`, which `analyzer` checks.
    pub(super) fn for_text(mut self, analyzer: &'a Analyzer, trees: &'a [Syntax]) -> Self {
        self.text = Some((analyzer, trees));
        self
    }

    /// The claims in force where the forms are written, found once a rule asks:
    /// `None` for forms of no text.
    pub(super) fn document(&self) -> Option<&Relations> {
        let (analyzer, trees) = self.text?;
        Some(self.document.get_or_init(|| relations(analyzer, trees)))
    }

    /// The approvals among `rules`, each as the fact names its two. What is
    /// not known yet is read at once, so it waits once however many rules
    /// there are.
    pub(super) async fn among<E: Reader>(
        &self,
        rules: &BTreeSet<&Entity>,
        env: &E,
    ) -> Result<Vec<(Entity, Entity)>, Error> {
        let known = || self.read.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(branch) = self.branch {
            let unread: Vec<Entity> = {
                let known = known();
                let unread = rules.iter().filter(|rule| !known.contains_key(**rule));
                unread.map(|rule| (*rule).clone()).collect()
            };
            let read = try_join_all(unread.iter().map(|rule| stored(branch, rule, env))).await?;
            known().extend(unread.into_iter().zip(read));
        }
        let mut pairs: BTreeSet<(Entity, Entity)> = known()
            .iter()
            .flat_map(|(one, with)| with.iter().map(|other| (one.clone(), other.clone())))
            .gather();
        for (pair, stands) in &self.written {
            match stands {
                true => pairs.insert(pair.clone()),
                false => pairs.remove(pair),
            };
        }
        pairs.retain(|(one, other)| rules.contains(one) && rules.contains(other));
        Ok(pairs.into_iter().collect())
    }
}

/// The rules `branch` stores as approved with `rule`, by the facts that name
/// it first.
async fn stored<E: Reader>(branch: &Branch, rule: &Entity, env: &E) -> Result<Vec<Entity>, Error> {
    let refused = |error: &dyn std::fmt::Display| {
        Error::Read(format!("the approvals of {rule} were not read: {error}"))
    };
    let the: Relation = APPROVED_WITH.parse().map_err(|error| refused(&error))?;
    let selector = Selector::new().the(the).of(rule.clone());
    let rows = branch
        .claims()
        .select(selector)
        .perform(env)
        .await
        .map_err(|error| refused(&error))?;
    let mut rows = std::pin::pin!(rows);
    let mut with = Vec::new();
    while let Some(row) = rows.try_next().await.map_err(|error| refused(&error))? {
        let fact = row.to_owned().map_err(|error| refused(&error))?;
        if let Value::Entity(other) = fact.is {
            with.push(other);
        }
    }
    Ok(with)
}

/// The rules `form` approves, or takes back the approval of, two by two:
/// each fact an `assert` or a `retract` writes of the relation, alone or in
/// a set, with both written out. One written into a layer is of that layer
/// and no word of a member's to the others.
fn approves(form: &Syntax, kept: &Kept) -> Vec<((Entity, Entity), bool)> {
    let stands = match form.applies() {
        Some(word) if word == Kind::Assert.word() => true,
        Some(word) if word == Kind::Retract.word() => false,
        _ => return Vec::new(),
    };
    let entity = |part: &Syntax| match part {
        Syntax::Constant(Value::Entity(entity)) => Some(entity.clone()),
        _ => None,
    };
    let of = |fact: &Syntax| {
        let layer = phase::applied_layer(fact);
        if layer.is_some_and(|layer| layer.as_label() != Some("memory")) {
            return None;
        }
        let (Some(one), relation, other) = phase::fact_parts(fact)? else {
            return None;
        };
        kept.attributes(relation.as_label()?)
            .contains(&APPROVED_WITH)
            .then_some(())?;
        Some(((entity(one)?, entity(&other)?), stands))
    };
    let facts = form.operand().into_iter().flat_map(|parts| &parts.items);
    facts
        .flat_map(|fact| phase::members(fact).unwrap_or_else(|| vec![fact]))
        .filter_map(of)
        .collect()
}

/// The parts of `form`, its operator and what is said of it among them.
fn parts_of(form: &Syntax) -> Vec<&Syntax> {
    match form {
        Syntax::Application(operator, operand) => std::iter::once(&**operator)
            .chain(&operand.items)
            .chain(operand.terms.values())
            .collect(),
        Syntax::Map(entries) => entries.iter().flat_map(|(key, of)| [key, of]).collect(),
        Syntax::Tuple(items) => items.iter().collect(),
        Syntax::Said(form, said) => std::iter::once(&**form)
            .chain(said.iter().flat_map(|said| &said.values))
            .collect(),
        _ => Vec::new(),
    }
}

/// The claims anywhere in `form` that keep a relation as approvals are kept,
/// however they are written. One in a template may have variables.
pub(super) fn claims(form: &Syntax) -> Vec<&Syntax> {
    fn names(part: &Syntax) -> bool {
        match part {
            Syntax::Reference(name) => name == APPROVED_WITH,
            part => part.as_label() == Some(APPROVED_WITH) || parts_of(part).into_iter().any(names),
        }
    }
    let mut found = Vec::new();
    let mut open = vec![form];
    while let Some(part) = open.pop() {
        let is_claim = part.applies() == Some("concept");
        if is_claim && (names(part) || Claim::read(part).is_ok_and(|of| of.the == APPROVED_WITH)) {
            found.push(part);
        }
        open.extend(parts_of(part));
    }
    found
}

/// The names the claims in `form` give the relation of approvals.
pub(super) fn named(form: &Syntax) -> impl Iterator<Item = String> {
    let read = claims(form)
        .into_iter()
        .filter_map(|of| Claim::read(of).ok());
    read.flat_map(|claim| claim.names()).map(|claim| claim.name)
}

/// Whether `made`, what rules made of `written`, says something of an
/// approval that its author did not: a claim of the relation, by whose name
/// any form beside it could write one, or a fact that names one of `names`, the
/// names of the relation, and does not stand in `written` whole, under the
/// same word. An author's `select` or `retract` of an approval is not their
/// `assert` of it, nor is their approval of two rules one of two others.
pub(super) fn unwritten(made: &Syntax, written: &Syntax, names: &BTreeSet<String>) -> bool {
    let wrote = claims(written);
    if claims(made).iter().any(|claim| !wrote.contains(claim)) {
        return true;
    }
    let mut said = Vec::new();
    saying(made, names, &mut said);
    if said.is_empty() {
        return false;
    }
    let mut wrote = Vec::new();
    saying(written, names, &mut wrote);
    said.iter().any(|said| !wrote.contains(said))
}

/// Each part of `form` that names one of `names` and is said by a word, with
/// the nearest word around it: `assert` and `(rule:A :syntax-approved-with*
/// rule:B)`, a member of a set by itself. Gives whether `form` names one
/// that no word in it says.
fn saying<'a>(
    form: &'a Syntax,
    names: &BTreeSet<String>,
    said: &mut Vec<(&'a str, &'a Syntax)>,
) -> bool {
    match form {
        Syntax::Application(operator, operand) => {
            let parts = operand.items.iter().chain(operand.terms.values());
            let Syntax::Reference(word) = &**operator else {
                let mut open = saying(operator, names, said);
                for part in parts {
                    open |= saying(part, names, said);
                }
                return open;
            };
            for part in parts.flat_map(|part| phase::members(part).unwrap_or_else(|| vec![part])) {
                if saying(part, names, said) {
                    said.push((word, part));
                }
            }
            false
        }
        Syntax::Map(entries) => {
            let mut open = false;
            for (key, value) in entries {
                open |= saying(key, names, said);
                open |= saying(value, names, said);
            }
            open
        }
        Syntax::Tuple(items) => items
            .iter()
            .fold(false, |open, item| saying(item, names, said) | open),
        part => part.as_label().is_some_and(|name| names.contains(name)),
    }
}
