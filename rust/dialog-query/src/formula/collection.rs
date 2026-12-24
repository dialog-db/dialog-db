//! Formulas over a collection held as one value.
//!
//! A pattern takes a list apart from its front and a map by the keys it
//! names. Neither says "some member": a rule that wants one row for each
//! tag of a post, or to know whether a set holds a value, asks
//! [`Member`].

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
        if !(collection.is_list() || collection.is_set()) {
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

/// One row for each place of the list, or each member of the set, `of`:
/// `is` is the list of two, the member there and the collection without
/// it.
///
/// A pattern takes a list apart from its ends and [`Member`] gives one
/// member with nothing said of the others. A rule that names two
/// members of one collection, or one and what is left, asks this twice
/// over: the second of what the first left, so the two are different
/// members and what the last leaves is every other one.
///
/// A list keeps its order without the member, and one that holds a
/// value twice gives it once for each place, as two rows only where
/// what is left differs. A value that is neither a list nor a set gives
/// no row, as with [`Member`].
#[derive(Debug, Clone, Formula)]
pub struct Apart {
    /// The list or the set.
    pub of: Value,
    /// A member of it, and the collection without that member.
    #[output]
    pub is: Value,
}

impl Apart {
    /// One row for each member taken out, in the order the collection
    /// keeps them.
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        let Value::Composite(collection) = &input.of else {
            return Vec::new();
        };
        if !(collection.is_list() || collection.is_set()) {
            return Vec::new();
        }
        let members: Vec<Value> = collection.items().collect();
        let mut rows: Vec<Value> = Vec::with_capacity(members.len());
        for at in 0..members.len() {
            let others = members
                .iter()
                .enumerate()
                .filter(|(other, _)| *other != at)
                .map(|(_, member)| member.clone());
            let rest = match collection.is_list() {
                true => Composite::list(others),
                false => Composite::set(others),
            };
            let Ok(rest) = rest else {
                continue;
            };
            let Ok(pair) = Composite::list([members[at].clone(), Value::Composite(rest)]) else {
                continue;
            };
            let pair = Value::Composite(pair);
            if !rows.contains(&pair) {
                rows.push(pair);
            }
        }
        rows.into_iter()
            .map(|is| Apart {
                of: input.of.clone(),
                is,
            })
            .collect()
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

    /// What [`Apart`] gives for `of`: each member with what is left.
    async fn apart(of: Value) -> anyhow::Result<Vec<Value>> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let query = Query::<Apart> {
            of: Term::Constant(of),
            is: Term::var("pair"),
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
    async fn it_takes_each_item_out_of_a_list_and_gives_the_others_in_order() -> anyhow::Result<()>
    {
        let texts = |items: &[&str]| -> anyhow::Result<Value> {
            Ok(Value::from(Composite::list(
                items.iter().map(|item| text(item)),
            )?))
        };
        let pair = |member: &str, others: &[&str]| -> anyhow::Result<Value> {
            Ok(Value::from(Composite::list([
                text(member),
                texts(others)?,
            ])?))
        };
        assert_eq!(
            apart(texts(&["b", "a", "c"])?).await?,
            [
                pair("b", &["a", "c"])?,
                pair("a", &["b", "c"])?,
                pair("c", &["b", "a"])?
            ]
        );
        // The one item leaves the empty list, and the empty list has no
        // member to take.
        assert_eq!(apart(texts(&["a"])?).await?, [pair("a", &[])?]);
        assert!(apart(texts(&[])?).await?.is_empty());
        // A value held twice is taken from each place: one row where
        // what is left is the same, two where it differs.
        assert_eq!(apart(texts(&["a", "a"])?).await?, [pair("a", &["a"])?]);
        assert_eq!(
            apart(texts(&["a", "b", "a"])?).await?,
            [
                pair("a", &["b", "a"])?,
                pair("b", &["a", "a"])?,
                pair("a", &["a", "b"])?
            ]
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_takes_each_member_out_of_a_set() -> anyhow::Result<()> {
        let set = Value::from(Composite::set([text("b"), text("a")])?);
        let found = apart(set).await?;
        let pair = |member: &str, other: &str| -> anyhow::Result<Value> {
            Ok(Value::from(Composite::list([
                text(member),
                Value::from(Composite::set([text(other)])?),
            ])?))
        };
        assert_eq!(found.len(), 2);
        assert!(found.contains(&pair("a", "b")?) && found.contains(&pair("b", "a")?));
        // Neither a text nor a map is taken apart.
        assert!(apart(text("abc")).await?.is_empty());
        let map = Value::from(Composite::map([(text("k"), text("v"))])?);
        assert!(apart(map).await?.is_empty());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_gives_each_item_of_a_list_in_order() -> anyhow::Result<()> {
        let list = Value::from(Composite::list([text("b"), text("a"), text("c")])?);
        assert_eq!(
            members(list, Term::var("member")).await?,
            [text("b"), text("a"), text("c")]
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_gives_an_item_a_list_holds_twice_once() -> anyhow::Result<()> {
        let list = Value::from(Composite::list([text("a"), text("b"), text("a")])?);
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
        let list = Value::from(Composite::list(Vec::<Value>::new())?);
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
        let pair = Value::from(Composite::list([text("key"), text("value")])?);
        let list = Value::from(Composite::list([pair.clone()])?);
        assert_eq!(members(list, Term::var("member")).await?, [pair]);
        Ok(())
    }
}
