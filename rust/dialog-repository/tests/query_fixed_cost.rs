//! What a query costs before it reads a fact, and that the ways of
//! paying less of it answer the same.
//!
//! A query through a layer of rules laid over a read builds the store
//! the rules are read from, names the rule facts every layer holds, finds
//! the rule set assembled for them and plans. None of that depends on the
//! facts read, so a caller asking many queries by the same rules can have
//! it done once: it keeps the layer it built ([`QueryLayer`]) and the rule
//! sets its queries assemble ([`KeptRules`]). The tests here pin that a
//! query answers the same whichever way it is asked, and that a layer
//! whose rules change answers by the rules it holds, never by the ones it
//! held.
//!
//! The functions named `probe_*` are the bodies a profiler measures, one
//! warm query each:
//!
//! ```text
//! cargo test -p dialog-repository --test query_fixed_cost --no-run
//! PROBE_QUERIES=12 valgrind --tool=callgrind --toggle-collect='*probe_layered*' \
//!     <the test binary> a_warm_query_through_a_layer_of_rules --test-threads=1
//! ```
//!
//! and likewise `probe_plain` with `a_warm_query_through_no_layer_of_rules`,
//! and `probe_built` with `a_warm_query_through_a_layer_built_once`. The
//! first query of a test is cold, so what one warm query costs is the
//! difference between two runs divided by the difference between their
//! `PROBE_QUERIES`. Nothing here asserts a cost.

#![allow(deprecated)]

use std::pin::Pin;

use dialog_corpus::Entity;
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::concept::descriptor::{ConceptConclusion, ConceptDescriptor};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{DeductiveRule, Output as _, Parameters, Term, the};
use dialog_repository::{Branch, Ephemeral, KeptRules, QueryLayer};
use dialog_storage::provider::storage::VolatileSpace;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type Operator = Peer<VolatileSpace, Session>;

/// What a probe answers: the entities of the employees, sorted. Boxed, so
/// that the query is polled through a call a profiler can name.
type Probed<'a> = Pin<Box<dyn Future<Output = anyhow::Result<Vec<String>>> + 'a>>;

/// The concept `employee`, of one field. No fact of it is written: its
/// rows come from rules alone.
fn employee() -> ConceptDescriptor {
    serde_json::from_value(serde_json::json!({
        "with": { "name": { "the": "org/employee-name", "as": "text:" } }
    }))
    .expect("the descriptor parses")
}

/// A rule: whoever has a fact of `attribute` is an employee of that name.
fn employee_from(attribute: &str) -> DeductiveRule {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "name": { "the": "org/employee-name", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "name": { "the": attribute, "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "name": { "?": { "name": "name" } }
            }
        }]
    }))
    .expect("the rule parses");
    descriptor.compile().expect("the rule compiles")
}

/// The query of every employee.
fn employees() -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    ConceptQuery {
        predicate: employee(),
        terms,
    }
}

/// The entities of `rows`, sorted.
fn entities(rows: Vec<ConceptConclusion>) -> Vec<String> {
    let mut entities: Vec<String> = rows.iter().map(|row| row.entity().to_string()).collect();
    entities.sort();
    entities
}

/// A memory holding the name of each person of `who`.
fn holding(who: &[&str]) -> anyhow::Result<Ephemeral> {
    let memory = Ephemeral::new();
    for name in who {
        memory.assert(
            the!("org/person-name")
                .of(format!("id:{name}").parse::<Entity>()?)
                .is(name.to_string()),
        )?;
    }
    Ok(memory)
}

/// One query of the employees `rules` derive over `memory`, the rules
/// laid over the read for this query alone and the rule sets kept in
/// `kept`.
#[inline(never)]
fn probe_layered<'a>(
    memory: &'a Ephemeral,
    rules: &'a [DeductiveRule],
    kept: &'a KeptRules,
    operator: &'a Operator,
) -> Probed<'a> {
    Box::pin(async move {
        let mut layer = QueryLayer::from(memory).keeping(kept);
        for rule in rules {
            layer = layer.with(rule.clone());
        }
        Ok(entities(
            layer
                .select(employees())
                .perform(operator)
                .try_vec()
                .await?,
        ))
    })
}

/// One query of the employees `rules`, a layer built once, derive over
/// `memory`, the rule sets kept in `kept`.
#[inline(never)]
fn probe_built<'a>(
    memory: &'a Ephemeral,
    rules: &'a QueryLayer<'static>,
    kept: &'a KeptRules,
    operator: &'a Operator,
) -> Probed<'a> {
    Box::pin(async move {
        Ok(entities(
            QueryLayer::from(memory)
                .join(rules.clone())
                .keeping(kept)
                .select(employees())
                .perform(operator)
                .try_vec()
                .await?,
        ))
    })
}

/// One query of the employees `branch` holds, through no layer of rules.
#[inline(never)]
fn probe_plain<'a>(branch: &'a Branch, operator: &'a Operator) -> Probed<'a> {
    Box::pin(async move {
        Ok(entities(
            branch
                .query()
                .select(employees())
                .perform(operator)
                .try_vec()
                .await?,
        ))
    })
}

/// How many queries a test that is measured asks: `PROBE_QUERIES`, or
/// two.
fn queries() -> usize {
    std::env::var("PROBE_QUERIES")
        .ok()
        .and_then(|count| count.parse().ok())
        .unwrap_or(2)
}

/// Rules that derive employees from four attributes, as a text of a few
/// rules would.
fn four_rules() -> Vec<DeductiveRule> {
    [
        "org/person-name",
        "org/staff-name",
        "org/crew-name",
        "org/hand-name",
    ]
    .into_iter()
    .map(employee_from)
    .collect()
}

#[dialog_common::test]
async fn a_warm_query_through_a_layer_of_rules() -> anyhow::Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = four_rules();
    let kept = KeptRules::new();
    // A memory of its own each query, as each round of a caller's has.
    for _ in 0..queries() {
        let memory = holding(&["alice"])?;
        assert_eq!(
            probe_layered(&memory, &rules, &kept, &operator).await?,
            ["id:alice"]
        );
    }
    Ok(())
}

/// The entities of the employees a query of `layer` answers.
async fn asked<'a>(layer: QueryLayer<'a>, operator: &'a Operator) -> anyhow::Result<Vec<String>> {
    let rows: Vec<ConceptConclusion> = layer
        .select(employees())
        .perform(operator)
        .try_vec()
        .await?;
    Ok(entities(rows))
}

/// The layer of `rules`, built once for every query by them.
fn built(rules: &[DeductiveRule]) -> QueryLayer<'static> {
    rules
        .iter()
        .fold(QueryLayer::new(), |layer, rule| layer.with(rule.clone()))
}

#[dialog_common::test]
async fn a_warm_query_through_a_layer_built_once() -> anyhow::Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = built(&four_rules());
    let kept = KeptRules::new();
    for _ in 0..queries() {
        let memory = holding(&["alice"])?;
        assert_eq!(
            probe_built(&memory, &rules, &kept, &operator).await?,
            ["id:alice"]
        );
    }
    Ok(())
}

/// A layer built once answers what a layer built for each query answers,
/// over a memory that changes between queries, and whether or not the
/// rule sets are kept.
#[dialog_common::test]
async fn a_layer_built_once_answers_as_one_built_for_each_query() -> anyhow::Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = four_rules();
    let once = built(&rules);
    let kept = KeptRules::new();
    let memory = holding(&["alice"])?;
    let crew = |who: &str| -> anyhow::Result<()> {
        memory.assert(
            the!("org/crew-name")
                .of(format!("id:{who}").parse::<Entity>()?)
                .is(who.to_string()),
        )?;
        Ok(())
    };
    let mut expected = vec!["id:alice".to_string()];
    for who in ["bob", "carol", "dave"] {
        let each = probe_layered(&memory, &rules, &KeptRules::new(), &operator).await?;
        assert_eq!(each, expected);
        assert_eq!(
            probe_built(&memory, &once, &kept, &operator).await?,
            each,
            "kept"
        );
        assert_eq!(
            probe_built(&memory, &once, &KeptRules::new(), &operator).await?,
            each,
            "nothing kept"
        );
        // The layer alone, with no rule sets kept anywhere.
        let alone: Vec<ConceptConclusion> = QueryLayer::from(&memory)
            .join(once.clone())
            .select(employees())
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(entities(alone), each, "the layer alone");
        crew(who)?;
        expected.push(format!("id:{who}"));
    }
    Ok(())
}

/// A layer answers by the rules it holds. One a rule is folded into
/// after it was asked answers by that rule too, and the layer it was
/// made from, and a clone taken before, still answer without it: no
/// query reads the store, or the rule set, of another layer's rules.
#[dialog_common::test]
async fn a_layer_whose_rules_change_is_not_answered_from_the_ones_it_held() -> anyhow::Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let kept = KeptRules::new();
    let memory = holding(&["alice"])?;
    memory.assert(
        the!("org/staff-name")
            .of("id:bob".parse::<Entity>()?)
            .is("bob".to_string()),
    )?;

    let people = QueryLayer::new().with(employee_from("org/person-name"));
    // Asked twice, so the store and the rule set of its rules are kept.
    for _ in 0..2 {
        assert_eq!(
            probe_built(&memory, &people, &kept, &operator).await?,
            ["id:alice"]
        );
    }

    // A rule more, folded into a clone of the layer asked.
    let both = people.clone().with(employee_from("org/staff-name"));
    assert_eq!(
        probe_built(&memory, &both, &kept, &operator).await?,
        ["id:alice", "id:bob"],
        "the rule folded in after the layer was asked is read"
    );
    assert_eq!(
        probe_built(&memory, &people, &kept, &operator).await?,
        ["id:alice"],
        "the layer the rule was not folded into answers without it"
    );

    // The layer itself replaced by one of another rule alone.
    let mut layer = people.clone();
    assert_eq!(
        probe_built(&memory, &layer, &kept, &operator).await?,
        ["id:alice"]
    );
    layer = QueryLayer::new().with(employee_from("org/staff-name"));
    assert_eq!(
        probe_built(&memory, &layer, &kept, &operator).await?,
        ["id:bob"],
        "another rule alone answers by that rule alone"
    );

    // A rule more, folded into the very layer asked, which nothing else
    // holds by then: the store kept of its rules is not the grown
    // layer's.
    let alone = QueryLayer::new().with(employee_from("org/person-name"));
    for _ in 0..2 {
        assert_eq!(
            probe_built(&memory, &alone, &kept, &operator).await?,
            ["id:alice"]
        );
    }
    let grown = alone.with(employee_from("org/staff-name"));
    assert_eq!(
        probe_built(&memory, &grown, &kept, &operator).await?,
        ["id:alice", "id:bob"],
        "the rule folded into the layer asked is read"
    );

    // Joined to a read that lays a rule of its own: both are read, and
    // the layer joined is left as it was.
    let joined: Vec<ConceptConclusion> = QueryLayer::from(&memory)
        .with(employee_from("org/staff-name"))
        .join(people.clone())
        .keeping(&kept)
        .select(employees())
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(entities(joined), ["id:alice", "id:bob"]);
    assert_eq!(
        probe_built(&memory, &people, &kept, &operator).await?,
        ["id:alice"]
    );

    // No rule at all answers nothing, whatever was kept.
    let none: Vec<ConceptConclusion> = QueryLayer::from(&memory)
        .keeping(&kept)
        .select(employees())
        .perform(&operator)
        .try_vec()
        .await?;
    assert!(none.is_empty(), "{:?}", entities(none));
    Ok(())
}

/// The store a layer hands out is the layer's to read. One written to is
/// not read by the layer's next query, which answers by its own changes.
#[dialog_common::test]
async fn a_store_written_to_is_built_again() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let _ = profile;
    let memory = holding(&["alice"])?;
    let people = QueryLayer::new().with(employee_from("org/person-name"));
    let kept = KeptRules::new();
    assert_eq!(
        probe_built(&memory, &people, &kept, &operator).await?,
        ["id:alice"]
    );
    let identity = dialog_effects::authority::Identify
        .perform(&operator)
        .await?;
    let handed = people.overlay(&identity);
    assert_eq!(
        handed.revision(),
        people.overlay(&identity).revision(),
        "the layer hands out the store it keeps"
    );
    // A rule written into the store handed out, behind the layer's back.
    let mut written = dialog_corpus::Changes::new();
    dialog_corpus::Statement::assert(employee_from("org/staff-name"), &mut written);
    handed.apply(written)?;
    memory.assert(
        the!("org/staff-name")
            .of("id:bob".parse::<Entity>()?)
            .is("bob".to_string()),
    )?;
    assert_eq!(
        probe_built(&memory, &people, &kept, &operator).await?,
        ["id:alice"],
        "the layer answers by the rule it holds"
    );
    Ok(())
}

/// A read of a branch through a layer of rules built once answers as one
/// built for each query, before and after the branch's head moves.
#[dialog_common::test]
async fn a_layer_built_once_over_a_branch_reads_each_head() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let once = QueryLayer::new().with(employee_from("org/person-name"));
    let mut expected = Vec::new();
    for who in ["alice", "bob", "carol"] {
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(format!("id:{who}").parse::<Entity>()?)
                    .is(who.to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        expected.push(format!("id:{who}"));
        // Twice at each head: the second reads the store the first kept.
        for _ in 0..2 {
            assert_eq!(
                asked(branch.query().join(once.clone()), &operator).await?,
                expected
            );
        }
        assert_eq!(
            asked(branch.with(employee_from("org/person-name")), &operator).await?,
            expected
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn a_warm_query_through_no_layer_of_rules() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    branch
        .transaction()
        .assert(
            the!("org/employee-name")
                .of("id:alice".parse::<Entity>()?)
                .is("alice".to_string()),
        )
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    for _ in 0..queries() {
        assert_eq!(probe_plain(&branch, &operator).await?, ["id:alice"]);
    }
    Ok(())
}
