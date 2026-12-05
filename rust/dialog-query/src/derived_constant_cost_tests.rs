//! What a read of a derived concept with one field held to a constant
//! costs, against the same read of a stored concept, pinned as tests.
//!
//! `item{title, price}` is derived from `stock/title` and `stock/price`,
//! one premise each. A read of `item` with `title` held to a constant
//! looks `stock/title` up by its value and `stock/price` up by each
//! entity that finds, as a read of the stored `stock{title, price}`
//! does: the facts it streams follow the entities that match, not the
//! entities there are. With `title` a variable, every entity matches,
//! and both reads stream each fact of both attributes once, merging the
//! two premises on the entity.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::AttributeStatement;
use crate::query::Application as _;
use crate::query::Output as _;
use crate::rule::DeductiveRuleDescriptor;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::the;
use crate::{ConceptDescriptor, ConceptQuery, Entity, Match, Parameters, Term, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

/// `item{title, price}`, the derived concept.
fn item() -> anyhow::Result<ConceptDescriptor> {
    Ok(serde_json::from_value(serde_json::json!({
        "with": {
            "title": { "the": "item/title", "as": "text:" },
            "price": { "the": "item/price", "as": "natural:" }
        }
    }))?)
}

/// `stock{title, price}`, the stored concept `item` is derived from.
fn stock() -> anyhow::Result<ConceptDescriptor> {
    Ok(serde_json::from_value(serde_json::json!({
        "with": {
            "title": { "the": "stock/title", "as": "text:" },
            "price": { "the": "stock/price", "as": "natural:" }
        }
    }))?)
}

/// `item{title, price}` deduced from two premises over `stock`.
fn rule() -> anyhow::Result<DeductiveRuleDescriptor> {
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": {
            "title": { "the": "item/title", "as": "text:" },
            "price": { "the": "item/price", "as": "natural:" }
        } },
        "when": [
            {
                "assert": { "with": { "title": { "the": "stock/title", "as": "text:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "title" } }
                }
            },
            {
                "assert": { "with": { "price": { "the": "stock/price", "as": "natural:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "price": { "?": { "name": "price" } }
                }
            }
        ]
    }))?)
}

/// What a read answered and what it streamed to answer it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Cost {
    rows: usize,
    streamed: usize,
}

/// The rows and the facts streamed for a read of `predicate` with its
/// title held to `title`, once its plan is cached.
async fn read(
    source: &TestEnv<'_>,
    predicate: ConceptDescriptor,
    title: Term<Value>,
) -> anyhow::Result<Cost> {
    let query = || {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("title".into(), title.clone().into());
        terms.insert("price".into(), Term::var("price"));
        ConceptQuery {
            terms,
            predicate: predicate.clone(),
        }
    };
    query()
        .evaluate(Match::new().seed(), source)
        .try_vec()
        .await?;
    source.reset();
    let rows = query()
        .evaluate(Match::new().seed(), source)
        .try_vec()
        .await?
        .len();
    Ok(Cost {
        rows,
        streamed: source.streamed(),
    })
}

/// The four reads over `n` stock entities, `milk` of which are titled
/// "Milk": stored and derived, the title held to "Milk" and free.
struct Costs {
    stored_constant: Cost,
    stored_variable: Cost,
    derived_constant: Cost,
    derived_variable: Cost,
}

/// Measure the four reads over `n` entities with `milk` of them titled
/// "Milk", spread over the entity order and none of them first.
async fn costs(n: usize, milk: usize) -> anyhow::Result<Costs> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    let stride = n / milk;
    for i in 0..n {
        // Entities order as their names do, so `Milk` sits past the
        // middle of each stride: a merge on the entity reads past it.
        let of: Entity = format!("id:stock-{i:05}").parse()?;
        let title = if i % stride == stride / 2 + stride / 4 {
            "Milk".to_string()
        } else {
            format!("title-{i}")
        };
        transaction = transaction
            .assert(AttributeStatement {
                the: the!("stock/title"),
                of: of.clone(),
                is: Value::String(title),
                cause: None,
                cardinality: None,
            })
            .assert(AttributeStatement {
                the: the!("stock/price"),
                of,
                is: Value::UnsignedInt(i as u128),
                cause: None,
                cardinality: None,
            });
    }
    transaction.commit().publish().perform(&operator).await?;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut registry = RuleRegistry::new();
    registry.register(rule()?.compile()?)?;
    let source = TestEnv::new(&branch, &operator, registry);

    let constant = || Term::Constant(Value::String("Milk".into()));
    Ok(Costs {
        stored_constant: read(&source, stock()?, constant()).await?,
        stored_variable: read(&source, stock()?, Term::var("title")).await?,
        derived_constant: read(&source, item()?, constant()).await?,
        derived_variable: read(&source, item()?, Term::var("title")).await?,
    })
}

/// A read of a derived concept with a field held to a constant streams
/// a handful of facts at any size, as the read of the stored concept
/// does, where it streamed about half of the entities when the premise
/// it did not pin was merged on the entity (#966). The reads with the
/// title free still merge: each streams both attributes once.
#[dialog_common::test]
async fn a_derived_read_held_to_a_constant_costs_what_a_stored_one_does() -> anyhow::Result<()> {
    for n in [10, 100, 1000] {
        let costs = costs(n, 1).await?;
        assert_eq!(costs.stored_constant.rows, 1, "N={n}");
        assert_eq!(costs.derived_constant.rows, 1, "N={n}");
        assert_eq!(costs.stored_variable.rows, n, "N={n}");
        assert_eq!(costs.derived_variable.rows, n, "N={n}");
        assert!(
            costs.derived_constant.streamed <= 6,
            "N={n}: the derived read streamed {} facts",
            costs.derived_constant.streamed,
        );
        assert!(
            costs.derived_constant.streamed <= 2 * costs.stored_constant.streamed,
            "N={n}: the derived read streamed {} facts where the stored one streamed {}",
            costs.derived_constant.streamed,
            costs.stored_constant.streamed,
        );
        assert_eq!(costs.stored_variable.streamed, 2 * n, "N={n}");
        assert_eq!(costs.derived_variable.streamed, 2 * n, "N={n}");
    }
    Ok(())
}

/// Held to a constant several entities share, the derived read streams
/// what the stored read streams for them, about two facts an entity,
/// and not the entities between them.
#[dialog_common::test]
async fn a_derived_read_held_to_a_shared_constant_follows_its_matches() -> anyhow::Result<()> {
    let costs = costs(1000, 5).await?;
    assert_eq!(costs.stored_constant.rows, 5);
    assert_eq!(costs.derived_constant.rows, 5);
    assert!(
        costs.derived_constant.streamed <= 2 * costs.stored_constant.streamed,
        "the derived read streamed {} facts where the stored one streamed {}",
        costs.derived_constant.streamed,
        costs.stored_constant.streamed,
    );
    Ok(())
}
