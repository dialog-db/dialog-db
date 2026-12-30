//! Formulas over a collection held as one value.
//!
//! A pattern takes a list apart from its front and a map by the keys it
//! names. Neither says "some member": a rule that wants one row for each
//! tag of a post, or to know whether a set holds a value, asks
//! [`Member`]. Two collections from one, the members that fit a pattern
//! and the others, are a
//! [partition](crate::constraint::partition).

use std::collections::BTreeSet;

use crate::Formula;
use crate::corpus::{Composite, Value};
use crate::formula::Input;

/// One row for each member of the list or the set `of`.
///
/// Where `is` is bound the formula is a test: the row stands when the
/// collection holds that value. A list that holds a value twice gives it
/// once, since a row is what holds, not where. A value that is neither a
/// list nor a set has no member and gives no row: a map's entries are
/// keyed, and are read by a pattern.
#[derive(Debug, Clone, Formula)]
pub struct Member {
    /// The list or the set.
    pub of: Value,
    /// A member of it.
    #[output]
    pub is: Value,
}

impl Member {
    /// One row for each distinct member, in the order the collection
    /// keeps them.
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        let Value::Composite(collection) = &input.of else {
            return Vec::new();
        };
        if collection.is_map() {
            return Vec::new();
        }
        let mut members: Vec<Value> = Vec::with_capacity(collection.len());
        for member in collection.items() {
            if !members.contains(&member) {
                members.push(member);
            }
        }
        members
            .into_iter()
            .map(|is| Member {
                of: input.of.clone(),
                is,
            })
            .collect()
    }
}

/// The items of the list `first`, then those of the list `second`: one
/// list, as `text-concatenate` makes one text of two. No row where either
/// is no list.
#[derive(Debug, Clone, Formula)]
pub struct Concatenate {
    /// The items that come first.
    pub first: Value,
    /// The items after them.
    pub second: Value,
    /// All of them, in that order.
    #[output]
    pub is: Value,
}

impl Concatenate {
    /// The one list of both.
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        let (Some(first), Some(second)) = (list(&input.first), list(&input.second)) else {
            return Vec::new();
        };
        Composite::tuple(first.items().chain(second.items()))
            .map(|is| Concatenate {
                first: input.first.clone(),
                second: input.second.clone(),
                is: is.into(),
            })
            .into_iter()
            .collect()
    }
}

/// The value beside each key's first standing in `of`, a list of pairs
/// `[key value]`, in the order those stand in: a member listed under two
/// positions is one member, where it first stands. No row where `of` is
/// no list of pairs.
#[derive(Debug, Clone, Formula)]
pub struct Firsts {
    /// The list of pairs, `[key value]`.
    pub of: Value,
    /// The list of values, one a key.
    #[output]
    pub is: Value,
}

impl Firsts {
    /// The one list of each key's first value.
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        let Some(pairs) = list(&input.of) else {
            return Vec::new();
        };
        let mut met = BTreeSet::new();
        let mut firsts = Vec::with_capacity(pairs.len());
        for pair in pairs.items() {
            let Some(pair) = list(&pair) else {
                return Vec::new();
            };
            let mut parts = pair.items();
            let (Some(key), Some(value), None) = (parts.next(), parts.next(), parts.next()) else {
                return Vec::new();
            };
            if met.insert(key.identity_key()) {
                firsts.push(value);
            }
        }
        Composite::tuple(firsts)
            .map(|is| Firsts {
                of: input.of.clone(),
                is: is.into(),
            })
            .into_iter()
            .collect()
    }
}

/// The record `of` where it holds every key the list `with` names, and the
/// empty record where it lacks one: what is there together or not at all.
/// `{:note "ripe" :unit "kg"}` with `["note" "unit"]` is itself, and `{:unit
/// "kg"}` with the same is `{}`. No row where `of` is no record, or `with` no
/// list.
#[derive(Debug, Clone, Formula)]
pub struct Whole {
    /// The record.
    pub of: Value,
    /// The keys it has to hold.
    pub with: Value,
    /// The record, or the empty one.
    #[output]
    pub is: Value,
}

impl Whole {
    /// The record whole, or nothing of it.
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        let Value::Composite(record) = &input.of else {
            return Vec::new();
        };
        let Some(with) = list(&input.with).filter(|_| record.is_map()) else {
            return Vec::new();
        };
        let held: BTreeSet<Vec<u8>> = record
            .entries()
            .map(|(key, _)| key.identity_key())
            .collect();
        let is = match with.items().all(|key| held.contains(&key.identity_key())) {
            true => Some(record.clone()),
            false => Composite::map(Vec::new()).ok(),
        };
        is.map(|is| Whole {
            of: input.of.clone(),
            with: input.with.clone(),
            is: is.into(),
        })
        .into_iter()
        .collect()
    }
}

/// `value` where it is a list: a set and a map have no order of their own.
fn list(value: &Value) -> Option<&Composite> {
    match value {
        Value::Composite(held) if held.is_tuple() => Some(held),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::query::{Application, Output};
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::{Query, Term};
    use dialog_peer::helpers::{test_repo, test_session_with_peer};

    fn text(text: &str) -> Value {
        Value::String(text.into())
    }

    /// A record is itself where it has every key asked of it, whatever else it
    /// has, and is empty where one is missing.
    #[dialog_common::test]
    fn it_keeps_a_record_whole_or_nothing_of_it() -> anyhow::Result<()> {
        let record = |entries: &[(&str, &str)]| -> anyhow::Result<Value> {
            let entries = entries.iter().map(|(key, value)| (text(key), text(value)));
            Ok(Composite::map(entries)?.into())
        };
        let with = |keys: &[&str]| -> anyhow::Result<Value> {
            Ok(Composite::tuple(keys.iter().map(|key| text(key)))?.into())
        };
        let whole = |of: &Value, with: &Value| {
            let input = WholeInput {
                of: of.clone(),
                with: with.clone(),
            };
            let rows = Whole::compute(input);
            rows.into_iter().map(|row| row.is).next()
        };
        let both = record(&[("note", "ripe"), ("unit", "kg")])?;
        let one = record(&[("unit", "kg")])?;
        let empty = record(&[])?;
        let asked = with(&["note", "unit"])?;
        assert_eq!(whole(&both, &asked), Some(both.clone()));
        assert_eq!(whole(&one, &asked), Some(empty.clone()));
        assert_eq!(whole(&empty, &asked), Some(empty.clone()));
        assert_eq!(whole(&both, &with(&["note"])?), Some(both.clone()));
        assert_eq!(whole(&one, &with(&[])?), Some(one.clone()));
        // What is no record, or no list of keys, has no row.
        assert_eq!(whole(&text("ripe"), &asked), None);
        assert_eq!(whole(&both, &text("note")), None);
        Ok(())
    }

    /// The members the formula gives for `of`, with `is` as `is` says.
    async fn members(of: Value, is: Term<Value>) -> anyhow::Result<Vec<Value>> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let query = Query::<Member> {
            of: Term::Constant(of),
            is,
        };
        Ok(query
            .perform(&source)
            .try_vec()
            .await?
            .into_iter()
            .map(|row| row.is)
            .collect())
    }

    #[dialog_common::test]
    async fn it_gives_each_item_of_a_list_in_order() -> anyhow::Result<()> {
        let list = Value::from(Composite::tuple([text("b"), text("a"), text("c")])?);
        assert_eq!(
            members(list, Term::var("member")).await?,
            [text("b"), text("a"), text("c")]
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_gives_an_item_a_list_holds_twice_once() -> anyhow::Result<()> {
        let list = Value::from(Composite::tuple([text("a"), text("b"), text("a")])?);
        assert_eq!(
            members(list, Term::var("member")).await?,
            [text("a"), text("b")]
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_gives_each_member_of_a_set() -> anyhow::Result<()> {
        let set = Value::from(Composite::set([text("b"), text("a")])?);
        let found = members(set, Term::var("member")).await?;
        assert_eq!(found.len(), 2);
        assert!(found.contains(&text("a")) && found.contains(&text("b")));
        Ok(())
    }

    #[dialog_common::test]
    async fn it_gives_nothing_for_an_empty_collection() -> anyhow::Result<()> {
        let list = Value::from(Composite::tuple(Vec::<Value>::new())?);
        assert!(members(list, Term::var("member")).await?.is_empty());
        let set = Value::from(Composite::set(Vec::<Value>::new())?);
        assert!(members(set, Term::var("member")).await?.is_empty());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_tests_membership_where_the_member_is_given() -> anyhow::Result<()> {
        let set = Value::from(Composite::set([text("b"), text("a")])?);
        assert_eq!(
            members(set.clone(), Term::Constant(text("a"))).await?,
            [text("a")]
        );
        assert!(members(set, Term::Constant(text("z"))).await?.is_empty());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_gives_nothing_for_what_is_no_list_and_no_set() -> anyhow::Result<()> {
        assert!(members(text("abc"), Term::var("member")).await?.is_empty());
        let map = Value::from(Composite::map([(text("k"), text("v"))])?);
        assert!(members(map, Term::var("member")).await?.is_empty());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_gives_members_that_are_collections_themselves() -> anyhow::Result<()> {
        let pair = Value::from(Composite::tuple([text("key"), text("value")])?);
        let list = Value::from(Composite::tuple([pair.clone()])?);
        assert_eq!(members(list, Term::var("member")).await?, [pair]);
        Ok(())
    }

    /// `one` and then `other`, as the formula gives it.
    fn concatenated(one: Value, other: Value) -> Vec<Value> {
        let input = ConcatenateInput {
            first: one,
            second: other,
        };
        let rows = Concatenate::compute(input).into_iter();
        rows.map(|row| row.is).collect()
    }

    /// The first value of each key of `pairs`, as the formula gives it.
    fn firsts(pairs: Value) -> Vec<Value> {
        let rows = Firsts::compute(FirstsInput { of: pairs }).into_iter();
        rows.map(|row| row.is).collect()
    }

    fn tuple(items: impl IntoIterator<Item = Value>) -> anyhow::Result<Value> {
        Ok(Composite::tuple(items)?.into())
    }

    #[dialog_common::test]
    fn it_makes_one_list_of_two_in_their_order() -> anyhow::Result<()> {
        let (one, other) = (tuple([text("b"), text("a")])?, tuple([text("a")])?);
        assert_eq!(
            concatenated(one.clone(), other)[..],
            [tuple([text("b"), text("a"), text("a")])?]
        );
        assert_eq!(concatenated(tuple([])?, one.clone()), vec![one.clone()]);
        let set = Value::from(Composite::set([text("a")])?);
        assert!(concatenated(one.clone(), set).is_empty());
        assert!(concatenated(text("a"), one).is_empty());
        Ok(())
    }

    #[dialog_common::test]
    fn it_gives_the_first_value_of_each_key() -> anyhow::Result<()> {
        let pair = |key: &str, value: &str| tuple([text(key), text(value)]);
        assert_eq!(
            firsts(tuple([pair("k", "a")?, pair("j", "b")?, pair("k", "c")?])?)[..],
            [tuple([text("a"), text("b")])?]
        );
        assert_eq!(firsts(tuple([])?)[..], [tuple([])?]);
        assert!(firsts(tuple([pair("k", "a")?, text("k")])?).is_empty());
        assert!(firsts(tuple([tuple([text("k")])?])?).is_empty());
        assert!(firsts(text("k")).is_empty());
        Ok(())
    }
}
