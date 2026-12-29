//! Looking values up in a relation that is held, whose index by value is not.

use std::collections::HashMap;
use std::sync::Arc;

use dialog_capability::Provider;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    AtHand, FactView, Likelihood, Measure, Measuring, Preload, PreloadRequest, Select, Selector,
    encode_value_owned,
};
use futures_util::{StreamExt as _, stream};

use super::way::{FEW, Rows, Way};
use crate::Value;
use crate::attribute::query::all::AttributeQueryAll;
use crate::corpus::Type as ValueDataType;
use crate::recall::Memo;
use crate::selection::Match;
use crate::term::Term;

/// The facts of a relation by their value.
#[derive(Debug, Default)]
pub(crate) struct ByValue {
    facts: Vec<FactView>,
    /// Where among `facts` those of a value are, in their order.
    of: HashMap<ByteKey, Vec<u32>>,
}

impl ByValue {
    /// Add `fact`, where it is found by its value alone. One that does not
    /// decode has no value that is looked for.
    fn add(&mut self, fact: FactView) {
        let key = fact.value().ok().as_ref().and_then(key);
        if let (Some(key), Ok(at)) = (key, u32::try_from(self.facts.len())) {
            self.of.entry(key).or_default().push(at);
            self.facts.push(fact);
        }
    }

    /// The facts of the value `key` is of.
    fn of(&self, key: &ByteKey) -> impl Iterator<Item = &FactView> {
        let places = self.of.get(key).into_iter().flatten();
        places.filter_map(|at| self.facts.get(*at as usize))
    }
}

/// A value's type and its bytes.
type ByteKey = (ValueDataType, Vec<u8>);

/// How many times a query reads a relation whole that it holds, for rows that
/// [`ByValue`] does not find. Each is as much work as the relation has facts,
/// and saves a round trip.
const REREADS: usize = 4;

/// Where [`ByValue`] has the facts of `value`. None of a number, which is
/// looked for as each number it reads as, nor of what may hold one.
fn key(value: &Value) -> Option<ByteKey> {
    let of = value.data_type();
    let exact = matches!(
        of,
        ValueDataType::Entity
            | ValueDataType::String
            | ValueDataType::Symbol
            | ValueDataType::Bytes
            | ValueDataType::Boolean
    );
    exact.then(|| (of, encode_value_owned(value)))
}

/// The value `resolved` looks for, where a relation's facts can be found by it.
fn looked_for(resolved: &AttributeQueryAll) -> Option<ByteKey> {
    match resolved.is() {
        Term::Constant(value) => key(value),
        _ => None,
    }
}

/// How the rows of `resolved` are found without waiting, a scan of `relation`
/// for the value `base` binds or for a range, `range` being its selector. It is
/// so where the query has read `relation` whole before, or where many rows look
/// something up in it and it is held (`many`, as [`joined`] says).
///
/// A recursion makes a read of its own for each row it derives. Once the
/// relation is held none of them waits for anything, so what they ask for ahead
/// never comes, and each would read the relation whole. So the first value that
/// is not at hand has the relation's facts put in order by their value, for all
/// that follow: that fetches nothing. A query whose values are all at hand reads
/// a few facts for each and never does so. What is not found by its value alone,
/// as a number or a range, reads the relation whole [`REREADS`] times, and by
/// the value index then.
pub(super) async fn held<'a, Env>(
    env: &'a Env,
    relation: &Selector<Constrained>,
    range: &Selector<Constrained>,
    many: bool,
    resolved: &AttributeQueryAll,
    base: &Match,
) -> Option<(Way, Option<Rows<'a>>)>
where
    Env: crate::Scope<'a>,
{
    let way = Way::Range {
        rows: None,
        beside: true,
        rest: false,
    };
    let memo = env.memo()?;
    let times = memo.reads(relation);
    if times == 0 && !many {
        return None;
    }
    let at_hand = async |selector: &Selector<Constrained>| {
        Provider::<AtHand>::execute(env, selector.clone()).await
    };
    if let Some(key) = looked_for(resolved) {
        let facts = match memo.by_value(relation) {
            Some(facts) => facts,
            None if !many && !at_hand(relation).await => return None,
            None if at_hand(range).await => return Some((way, None)),
            None => in_order(env, memo, relation).await?,
        };
        return Some((way, Some(found(&facts, &key, resolved, base))));
    }
    if times < REREADS || !at_hand(relation).await {
        return None;
    }
    // The leaves of every value, those from this one on and those up to it, so
    // that the next row waits for none.
    if let Term::Constant(value) = resolved.is() {
        ask(env, relation.clone().is_at_least(value.clone())).await;
        ask(env, relation.clone().is_at_most(value.clone())).await;
    }
    Some((way, None))
}

/// Whether many rows, each with a value of its own, find that value's facts in
/// `relation` by [`held`]: it is held, or has no more than a [`FEW`] leaves,
/// which are then fetched together. Their cells are in them too, where the
/// lookups of the values would come first and those of the cells after.
pub(super) async fn joined<'a, Env>(
    env: &'a Env,
    relation: &Selector<Constrained>,
    resolved: &AttributeQueryAll,
) -> bool
where
    Env: crate::Scope<'a>,
{
    let (Some(memo), Some(_)) = (env.memo(), looked_for(resolved)) else {
        return false;
    };
    if memo.by_value(relation).is_some() || Provider::<AtHand>::execute(env, relation.clone()).await
    {
        return true;
    }
    let measuring = Measuring {
        selector: relation.clone(),
        nodes: 0,
    };
    let measured = Provider::<Measure>::execute(env, measuring).await;
    if !matches!(measured, Ok(Some(extent)) if extent.leaves <= FEW) {
        return false;
    }
    ask(env, relation.clone()).await;
    in_order(env, memo, relation).await.is_some()
}

/// Ask for what `selector` reads.
async fn ask<'a, Env>(env: &'a Env, selector: Selector<Constrained>)
where
    Env: crate::Scope<'a>,
{
    let request = PreloadRequest {
        selector,
        likelihood: Likelihood::Needed,
    };
    Provider::<Preload>::execute(env, request).await;
}

/// The facts of `relation` by their value, kept for the rest of the query.
/// `None` where they cannot be read: the read that follows meets the error.
async fn in_order<'a, Env>(
    env: &'a Env,
    memo: &Memo,
    relation: &Selector<Constrained>,
) -> Option<Arc<ByValue>>
where
    Env: crate::Scope<'a>,
{
    let mut rows = Provider::<Select<'_>>::execute(env, relation.clone())
        .await
        .ok()?;
    let mut facts = ByValue::default();
    while let Some(row) = rows.next().await {
        facts.add(row.ok()?);
    }
    facts.facts.shrink_to_fit();
    Some(memo.keep_by_value(relation, facts))
}

/// The rows of `resolved` among `facts`, over `base`, as a scan of the value
/// index gives them.
fn found<'a>(
    facts: &ByValue,
    key: &ByteKey,
    resolved: &AttributeQueryAll,
    base: &Match,
) -> Rows<'a> {
    let mut placement = None;
    let layer = resolved.pinned_layer();
    let rows: Vec<_> = facts
        .of(key)
        .filter_map(|fact| {
            let row = resolved.extend(&mut placement, base, fact.clone(), layer);
            row.transpose()
        })
        .collect();
    Box::pin(stream::iter(rows))
}
