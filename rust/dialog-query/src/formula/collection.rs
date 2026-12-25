//! Formulas over a collection held as one value.
//!
//! A pattern takes a list apart from its front and a map by the keys it
//! names. Neither says "some member": a rule that wants one row for each
//! tag of a post, or to know whether a set holds a value, asks
//! [`Member`]. Two collections from one, the members that fit a pattern
//! and the others, are a
//! [partition](crate::constraint::partition).

use crate::Formula;
use crate::corpus::{CompositeKind, Value};
use crate::formula::Input;

/// One row for each member of the list or the set `of`.
///
/// Where `is` is bound the formula is a test: the row stands when the
/// collection holds that value. A list that holds a value twice gives it
/// once, since a row is what holds, not where. A tuple is read as a list is.
/// A value that is none of them has no member and gives no row: a map's entries are
/// keyed, and are read by a pattern.
#[derive(Debug, Clone, Formula)]
pub struct Member {
    /// The tuple, the list or the set.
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
        if collection.kind() == CompositeKind::Map {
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

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::corpus::Composite;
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
