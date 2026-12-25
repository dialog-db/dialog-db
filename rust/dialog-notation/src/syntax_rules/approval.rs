//! Which rules about syntax a member approved together.
//!
//! Two rules that conclude different forms of one form are warned of until
//! a member says that both are meant, `(assert (rule:A
//! :syntax/approved-with* rule:B))`. It is a fact of the space like any
//! other: whoever may write writes it, every replica that syncs has it, and
//! it covers the two rules wherever they meet and whichever of them it
//! names first. A rule is named by its entity, so an edited rule is another
//! rule and is asked about again.
//!
//! Only what a member wrote counts. The facts are read as they are stored
//! in the branch, so nothing a deduction concludes is one, and no rule may
//! write one ([`dialog_corpus::tree::is_withheld_from_rules`]). A value
//! that names no rule approves nothing.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

use dialog_corpus::tree::APPROVED_WITH;
use dialog_corpus::{Entity, Relation, Selector, Value};
use dialog_query::stream::TryStreamExt as _;
use dialog_repository::Branch;

use super::spelling::Kept;
use crate::live::Reader;
use crate::phase::core::Kind;
use crate::{Error, Syntax, phase};

/// The approvals the forms of a compile are held to: those a branch
/// stores, and those written beside the forms. They are read only once two
/// rules disagree about a form, those of each rule once.
#[derive(Debug, Default)]
pub struct Approvals<'a> {
    branch: Option<&'a Branch>,
    written: Vec<(Entity, Entity)>,
    read: Mutex<BTreeMap<Entity, Vec<Entity>>>,
}

impl<'a> Approvals<'a> {
    /// Those `branch` stores.
    pub fn of(branch: &'a Branch) -> Approvals<'a> {
        Approvals {
            branch: Some(branch),
            ..Approvals::default()
        }
    }

    /// These, with the ones `forms` assert: a text is applied whole, so an
    /// approval stands with the rules and the forms written beside it. A
    /// relation is an approval by what `kept` says it is kept under.
    pub(super) fn beside(mut self, forms: &[Syntax], kept: &Kept) -> Approvals<'a> {
        self.written
            .extend(forms.iter().filter_map(|form| approves(form, kept)));
        self
    }

    /// The rules `rule` is approved with, by the facts that name it first.
    pub(super) async fn with<E: Reader>(
        &self,
        rule: &Entity,
        env: &E,
    ) -> Result<Vec<Entity>, Error> {
        let known = || self.read.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(known) = known().get(rule) {
            return Ok(known.clone());
        }
        let mut with: Vec<Entity> = self
            .written
            .iter()
            .filter(|(one, _)| one == rule)
            .map(|(_, other)| other.clone())
            .collect();
        if let Some(branch) = self.branch {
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
            while let Some(row) = rows.try_next().await.map_err(|error| refused(&error))? {
                let fact = row.to_owned().map_err(|error| refused(&error))?;
                if let Value::Entity(other) = fact.is {
                    with.push(other);
                }
            }
        }
        known().insert(rule.clone(), with.clone());
        Ok(with)
    }
}

/// The two rules `form` approves, an `assert` of the relation with both
/// written out.
fn approves(form: &Syntax, kept: &Kept) -> Option<(Entity, Entity)> {
    if form.applies() != Some(Kind::Assert.word()) {
        return None;
    }
    let [fact] = form.operand()?.items.as_slice() else {
        return None;
    };
    let (Some(one), relation, other) = phase::fact_parts(fact)? else {
        return None;
    };
    if !kept
        .attributes(relation.as_label()?)
        .contains(&APPROVED_WITH)
    {
        return None;
    }
    let entity = |part: &Syntax| match part {
        Syntax::Constant(Value::Entity(entity)) => Some(entity.clone()),
        _ => None,
    };
    Some((entity(one)?, entity(&other)?))
}
