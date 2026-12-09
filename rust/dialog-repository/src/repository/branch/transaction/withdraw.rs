//! Retracting a rule withdraws every body stored for it.
//!
//! A rule is retracted by the body this release writes for it and by its
//! indexes (see [`dialog_query::rule::statement`]). An earlier release may
//! have stored the same rule under the same entity in other bytes: an
//! earlier format, or another spelling of one rule that this release
//! writes in one. Left behind, such a body is what
//! [`Branch::upgrade_rules`](crate::Branch::upgrade_rules) reads and
//! installs again, so a rule a user retracted would come back.
//!
//! At commit, a retraction of a body that reads as the rule belonging
//! under its entity also withdraws every other body stored there that
//! reads as that rule, unless the commit writes a body of the rule there
//! again. A body under the entity that reads as another rule is left: an
//! earlier release stored rules that differ only in a layer under one
//! entity, and the upgrade moves such a body under its own identity. The
//! index facts such a body writes are kept too, since rules that conclude
//! alike share them.

use crate::CommitError;
use crate::repository::branch::session::{Erased, select_from_source};
use crate::repository::branch::upgrade::{Decoded, Read};
use crate::repository::source::Source;
use dialog_corpus::{Change, Changes, Entity, Relation, Selector, Value};
use dialog_query::rule::statement::source_attr;
use futures_util::TryStreamExt as _;
use std::collections::HashSet;
use std::sync::LazyLock;

/// The relation a rule's body is stored under, built once: every commit
/// looks for it.
static SOURCE: LazyLock<Relation> = LazyLock::new(source_attr);

/// Each entity `changes` retracts a rule body from, in the order first
/// retracted. A commit retracting no body pays for one pass over its
/// writes and allocates nothing, so a caller awaits
/// [`withdraw_retracted_rules`] only when this is not empty.
pub(crate) fn retracted_rules(changes: &Changes) -> Vec<Entity> {
    let body: &Relation = &SOURCE;
    let mut entities: Vec<Entity> = Vec::new();
    for (of, the, change) in changes.iter() {
        if matches!(change, Change::Retract(Value::Bytes(_)))
            && the == body
            && !entities.contains(of)
        {
            entities.push(of.clone());
        }
    }
    entities
}

/// Withdraw, beside the rule `changes` retracts from each of `entities`
/// (see [`retracted_rules`]), every other body stored for that rule
/// under its entity in `source`, and keep the index facts a body left
/// under the entity writes. Only the writes bound for the primary, where
/// rules are stored, are read.
pub(crate) async fn withdraw_retracted_rules(
    source: &Source,
    entities: Vec<Entity>,
    changes: &mut Changes,
    env: &Erased,
) -> Result<(), CommitError> {
    let body: &Relation = &SOURCE;
    for entity in entities {
        let written = changes.take_cell(body, &entity);
        let mut retracted: Vec<Vec<u8>> = Vec::new();
        let mut asserted: Vec<Vec<u8>> = Vec::new();
        for change in &written {
            let Value::Bytes(bytes) = change.value() else {
                continue;
            };
            retracted.retain(|held| held != bytes);
            asserted.retain(|held| held != bytes);
            match change {
                Change::Retract(_) => retracted.push(bytes.clone()),
                Change::Assert(..) => asserted.push(bytes.clone()),
            }
        }
        changes.put_cell(body.clone(), entity.clone(), written);
        let belongs = |bytes: &[u8]| match Decoded::read(bytes) {
            Read::Rule(rule) if rule.identity() == entity => Some(rule),
            _ => None,
        };
        // Only a retraction of the rule that belongs here withdraws it:
        // moving another rule's body off the entity leaves this one, and
        // a commit writing a body of the rule here installs it again.
        if !retracted.iter().any(|bytes| belongs(bytes).is_some())
            || asserted.iter().any(|bytes| belongs(bytes).is_some())
        {
            continue;
        }
        let stored: Vec<Vec<u8>> = select_from_source(
            source,
            env,
            Selector::new().the(body.clone()).of(entity.clone()),
        )
        .await?
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .filter_map(|row| match row.to_owned().ok()?.is {
            Value::Bytes(bytes) => Some(bytes),
            _ => None,
        })
        .collect();
        let mut left: Vec<Decoded> = Vec::new();
        for bytes in stored {
            if retracted.contains(&bytes) {
                continue;
            }
            match Decoded::read(&bytes) {
                Read::Rule(rule) if rule.identity() == entity => {
                    changes.put_cell(
                        body.clone(),
                        entity.clone(),
                        vec![Change::Retract(Value::Bytes(bytes))],
                    );
                }
                Read::Rule(rule) => left.push(rule),
                Read::Unmapped(_) | Read::Undecodable => {}
            }
        }
        for bytes in &asserted {
            if let Read::Rule(rule) = Decoded::read(bytes) {
                left.push(rule);
            }
        }
        // The index facts a body left under the entity writes, which
        // the retraction keeps.
        let mut kept: HashSet<(Relation, Value)> = HashSet::new();
        for rule in &left {
            let mut facts = Changes::new();
            rule.assert_into(&mut facts);
            for (_, the, change) in facts.iter() {
                if the != body {
                    kept.insert((the.clone(), change.value().clone()));
                }
            }
        }
        if kept.is_empty() {
            continue;
        }
        let attributes: HashSet<Relation> = kept.iter().map(|(the, _)| the.clone()).collect();
        for the in attributes {
            let cell = changes.take_cell(&the, &entity);
            let cell: Vec<Change> = cell
                .into_iter()
                .filter(|change| {
                    !matches!(change, Change::Retract(is) if kept.contains(&(the.clone(), is.clone())))
                })
                .collect();
            changes.put_cell(the, entity.clone(), cell);
        }
    }
    Ok(())
}
