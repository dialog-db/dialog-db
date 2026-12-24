//! A read may ask which rule a fact came through (`by:`): a variable is
//! bound to the entity of the rule that deduced each fact, as the rule
//! was installed, and an entity reads the facts that rule deduced. A
//! read that asks reads deduced facts alone, a fact once for each rule
//! that deduces it, and elects within each rule.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::AttributeStatement;
use crate::error::{EvaluationError, TypeError};
use crate::query::Output as _;
use crate::rule::{DeduceDescriptor, DeductiveRule};
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::{
    AttributeQuery, Cardinality, Entity, Environment, Match, OptionalAttributeQuery, Planner,
    Premise, Proposition, Relation, Term, Value,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Value as Json, json};

/// The relation the rules deduce into, which holds many values.
const LABEL: &str = "probe.by/label";
/// A relation the rules deduce into that holds one value.
const TAG: &str = "probe.by/tag";
const NAME: &str = "probe.by/name";
const TITLE: &str = "probe.by/title";
const MANAGER: &str = "probe.by/manager";

fn relation(the: &str) -> Relation {
    Relation::from(the.parse::<dialog_corpus::Relation>().expect("a relation"))
}

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn entity(name: &str) -> Entity {
    format!("id:{name}").parse().expect("an entity")
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}

/// `(the ?of ?is)` as an attribute premise.
fn reads(the: &str, of: &str, is: Json) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": variable(of), "is": is }
    })
}

/// A rule concluding `the` of `?who` is `is`, from `when`.
fn deduce(the: &str, cardinality: &str, is: Json, when: Vec<Json>) -> DeductiveRule {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": when,
        "deduce": [{
            "attribute": { "the": the, "as": "text:", "cardinality": cardinality },
            "of": variable("who"),
            "is": is
        }]
    }))
    .expect("a descriptor");
    descriptor.compile().expect("a rule")
}

/// A person's label is their name.
fn by_name(the: &str, cardinality: &str) -> DeductiveRule {
    deduce(
        the,
        cardinality,
        variable("name"),
        vec![reads(NAME, "who", variable("name"))],
    )
}

/// A person's label is their title.
fn by_title(the: &str, cardinality: &str) -> DeductiveRule {
    deduce(
        the,
        cardinality,
        variable("title"),
        vec![reads(TITLE, "who", variable("title"))],
    )
}

/// Whoever has a manager is labelled an engineer.
fn by_manager() -> DeductiveRule {
    deduce(
        LABEL,
        "many",
        json!("engineer"),
        vec![reads(MANAGER, "who", variable("manager"))],
    )
}

/// Ada, an engineer, reports to Grace, an admiral; Grace has a label
/// that was written.
async fn people(branch: &Branch, operator: &Peer<VolatileSpace, Session>) -> anyhow::Result<()> {
    let mut transaction = branch.transaction();
    for (who, the, is) in [
        ("ada", NAME, text("Ada")),
        ("ada", TITLE, text("engineer")),
        ("ada", MANAGER, Value::Entity(entity("grace"))),
        ("grace", NAME, text("Grace")),
        ("grace", TITLE, text("admiral")),
        ("grace", LABEL, text("written")),
        ("grace", TAG, text("written")),
    ] {
        transaction = transaction.assert(AttributeStatement {
            the: relation(the),
            of: entity(who),
            is,
            cardinality: Some(match the {
                LABEL => Cardinality::Many,
                _ => Cardinality::One,
            }),
        });
    }
    transaction.commit().publish().perform(operator).await?;
    Ok(())
}

/// A read of `the`, binding `who` and `label`, asking the rule as `by`
/// says.
fn read(the: &str, cardinality: Cardinality, by: Term<Entity>) -> AttributeQuery {
    AttributeQuery::new(
        Term::from(relation(the)),
        Term::<Entity>::var("who"),
        Term::var("label"),
        Term::blank(),
        Some(cardinality),
    )
    .with_by(by)
}

/// The rows `premises` find on `source`, each the values of `select` it
/// binds, spelled and sorted.
async fn rows(
    source: &TestEnv<'_>,
    premises: Vec<Premise>,
    select: &[&str],
) -> Result<Vec<String>, EvaluationError> {
    let rows: Vec<Match> = Planner::from(premises)
        .plan(&Environment::new())
        .expect("a plan")
        .evaluate(Match::new().seed(), source)
        .try_vec()
        .await?;
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|row| {
            select
                .iter()
                .map(|name| match row.value_of(name) {
                    Some(Value::String(text)) => text.clone(),
                    Some(Value::Entity(entity)) => entity.to_string(),
                    Some(other) => format!("{other:?}"),
                    None => "-".to_string(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    spelled.sort();
    Ok(spelled)
}

fn sorted(mut rows: Vec<String>) -> Vec<String> {
    rows.sort();
    rows
}

/// Three rules deduce into one relation. A read that binds the rule
/// answers each deduced fact with the entity of the rule that deduced
/// it, a fact two rules deduce once for each, and no written fact; a
/// read that names a rule answers that rule's facts; a read that does
/// not ask answers as it did.
#[dialog_common::test]
async fn it_binds_the_rule_each_fact_came_through() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    people(&branch, &operator).await?;
    let (name, title, manager) = (
        by_name(LABEL, "many"),
        by_title(LABEL, "many"),
        by_manager(),
    );
    let mut registry = RuleRegistry::new();
    for rule in [&name, &title, &manager] {
        registry.register(rule.clone())?;
    }
    let source = TestEnv::new(&branch, &operator, registry);
    let select = ["who", "label", "rule"];

    let asked = rows(
        &source,
        vec![read(LABEL, Cardinality::Many, Term::var("rule")).into()],
        &select,
    )
    .await?;
    assert_eq!(
        asked,
        sorted(vec![
            format!("id:ada Ada {}", name.this()),
            format!("id:ada engineer {}", title.this()),
            format!("id:ada engineer {}", manager.this()),
            format!("id:grace Grace {}", name.this()),
            format!("id:grace admiral {}", title.this()),
        ]),
        "each deduced fact, once for each rule that deduces it"
    );

    let one = rows(
        &source,
        vec![read(LABEL, Cardinality::Many, Term::from(manager.this())).into()],
        &["who", "label"],
    )
    .await?;
    assert_eq!(one, ["id:ada engineer"], "the facts of the rule named");

    // Within a layer the rules are rewritten to read it, and are told by
    // the rule each was installed as.
    let memory: Entity = "memory:".parse()?;
    let within = rows(
        &source,
        vec![
            read(LABEL, Cardinality::Many, Term::var("rule"))
                .with_layer(Term::from(memory))
                .into(),
        ],
        &select,
    )
    .await?;
    assert_eq!(within, asked, "read within the layer the facts are in");

    let no_rule: Entity = "rule:none".parse()?;
    let none = rows(
        &source,
        vec![read(LABEL, Cardinality::Many, Term::from(no_rule)).into()],
        &["who", "label"],
    )
    .await?;
    assert!(none.is_empty(), "an entity no rule has: {none:?}");

    let plain = rows(
        &source,
        vec![read(LABEL, Cardinality::Many, Term::blank()).into()],
        &["who", "label"],
    )
    .await?;
    assert_eq!(
        plain,
        [
            "id:ada Ada",
            "id:ada engineer",
            "id:grace Grace",
            "id:grace admiral",
            "id:grace written",
        ],
        "a read that does not ask reads written and deduced facts, each once"
    );
    Ok(())
}

/// A relation that keeps one value of an entity keeps one for each rule
/// under a read that binds the rule, and one of them all under a read
/// that does not.
#[dialog_common::test]
async fn it_elects_within_each_rule() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    people(&branch, &operator).await?;
    let (name, title) = (by_name(TAG, "one"), by_title(TAG, "one"));
    let mut registry = RuleRegistry::new();
    registry.register(name.clone())?;
    registry.register(title.clone())?;
    let source = TestEnv::new(&branch, &operator, registry);

    let asked = rows(
        &source,
        vec![read(TAG, Cardinality::One, Term::var("rule")).into()],
        &["who", "label", "rule"],
    )
    .await?;
    assert_eq!(
        asked,
        sorted(vec![
            format!("id:ada Ada {}", name.this()),
            format!("id:ada engineer {}", title.this()),
            format!("id:grace Grace {}", name.this()),
            format!("id:grace admiral {}", title.this()),
        ])
    );
    let plain = rows(
        &source,
        vec![read(TAG, Cardinality::One, Term::blank()).into()],
        &["who"],
    )
    .await?;
    assert_eq!(plain, ["id:ada", "id:grace"], "one value of each entity");
    Ok(())
}

/// A rule that concludes two attributes, and one that folds, are told
/// by the entity of the rule as it was written: a head split from it
/// says its source.
#[dialog_common::test]
async fn it_tells_a_rule_of_several_writes_and_a_fold_by_the_rule_written() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    people(&branch, &operator).await?;
    let both: DeduceDescriptor = serde_json::from_value(json!({
        "when": [reads(NAME, "who", variable("name")), reads(TITLE, "who", variable("title"))],
        "deduce": [
            {
                "attribute": { "the": LABEL, "as": "text:", "cardinality": "many" },
                "of": variable("who"),
                "is": variable("name")
            },
            {
                "attribute": { "the": TAG, "as": "text:", "cardinality": "one" },
                "of": variable("who"),
                "is": variable("title")
            }
        ]
    }))?;
    let both = both.compile()?;
    let counted: DeduceDescriptor = serde_json::from_value(json!({
        "when": [reads(MANAGER, "report", variable("who"))],
        "deduce": [{
            "attribute": { "the": "probe.by/reports", "cardinality": "one" },
            "of": variable("who"),
            "is": variable("report"),
            "fold": { "apply": "count" }
        }]
    }))?;
    let counted = counted.compile()?;
    let mut registry = RuleRegistry::new();
    registry.register(both.clone())?;
    registry.register(counted.clone())?;
    let source = TestEnv::new(&branch, &operator, registry);

    for (the, cardinality) in [(LABEL, Cardinality::Many), (TAG, Cardinality::One)] {
        let asked = rows(
            &source,
            vec![read(the, cardinality, Term::var("rule")).into()],
            &["who", "rule"],
        )
        .await?;
        assert_eq!(
            asked,
            sorted(vec![
                format!("id:ada {}", both.this()),
                format!("id:grace {}", both.this()),
            ]),
            "{the}"
        );
    }
    let folded = rows(
        &source,
        vec![read("probe.by/reports", Cardinality::One, Term::var("rule")).into()],
        &["who", "rule"],
    )
    .await?;
    assert_eq!(folded, [format!("id:grace {}", counted.this())]);
    let named = rows(
        &source,
        vec![
            read(
                "probe.by/reports",
                Cardinality::One,
                Term::from(counted.this()),
            )
            .into(),
        ],
        &["who"],
    )
    .await?;
    assert_eq!(named, ["id:grace"]);
    Ok(())
}

/// An ordinary rule reads the rule a fact came through as it reads any
/// term, and concludes with it: who is labelled by which rule. The rule
/// that asks is told apart from the one that does not, and is one rule
/// whatever its variable is called.
#[dialog_common::test]
async fn a_rule_reads_the_rule_a_fact_came_through() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    people(&branch, &operator).await?;
    let (name, manager) = (by_name(LABEL, "many"), by_manager());
    let through = |by: Option<Json>, concluded: Json| {
        let mut read = reads(LABEL, "who", variable("label"));
        if let Some(by) = by {
            read["where"]["by"] = by;
        }
        let descriptor: DeduceDescriptor = serde_json::from_value(json!({
            "when": [read],
            "deduce": [{
                "attribute": { "the": "probe.by/through", "cardinality": "many" },
                "of": variable("who"),
                "is": concluded
            }]
        }))
        .expect("a descriptor");
        descriptor.compile().expect("a rule")
    };
    let asking = through(Some(variable("rule")), variable("rule"));
    assert_eq!(
        asking.this(),
        through(Some(variable("which")), variable("which")).this(),
        "one rule whatever the variable is called"
    );
    assert_ne!(
        asking.this(),
        through(None, variable("label")).this(),
        "a rule that asks is another rule"
    );
    assert_ne!(
        through(Some(variable("unread")), variable("label")).this(),
        through(None, variable("label")).this(),
        "a variable nothing else reads asks all the same: it reads deduced facts alone"
    );
    let of_one = through(
        Some(json!({ "entity:": manager.this().to_string() })),
        variable("label"),
    );
    assert_ne!(
        of_one.this(),
        through(None, variable("label")).this(),
        "a rule that names a rule is another rule"
    );
    assert_ne!(
        of_one.this(),
        through(
            Some(json!({ "entity:": name.this().to_string() })),
            variable("label")
        )
        .this(),
        "and another for each rule it names"
    );
    // A read whose value is a pattern asks alike.
    let apart = |ask: Option<(&str, Json)>| {
        let mut read = json!({
            "assert": { "the": { "symbol:": LABEL }, "cardinality": "many" },
            "where": {
                "of": variable("who"),
                "is": {
                    "match": {
                        "map": [[{ "text:": "name" }, variable("label")]],
                        "...": { "?": {} }
                    }
                }
            }
        });
        if let Some((slot, asked)) = ask {
            read["where"][slot] = asked;
        }
        let descriptor: DeduceDescriptor = serde_json::from_value(json!({
            "when": [read],
            "deduce": [{
                "attribute": { "the": "probe.by/through", "cardinality": "many" },
                "of": variable("who"),
                "is": variable("label")
            }]
        }))
        .expect("a descriptor");
        descriptor.compile().expect("a rule").this()
    };
    let named = |rule: &DeductiveRule| json!({ "entity:": rule.this().to_string() });
    assert_ne!(
        apart(Some(("by", named(&manager)))),
        apart(None),
        "a pattern read that names a rule is another rule"
    );
    assert_ne!(
        apart(Some(("by", named(&manager)))),
        apart(Some(("by", named(&name)))),
        "and another for each rule it names"
    );
    assert_ne!(
        apart(Some(("by", variable("unread")))),
        apart(None),
        "and one that asks by a variable nothing else reads"
    );
    let stored = DeductiveRule::decode(&asking.encode()).map_err(anyhow::Error::msg)?;
    assert_eq!(stored.this(), asking.this(), "it is stored as it is");

    let mut registry = RuleRegistry::new();
    for rule in [&name, &manager, &stored, &of_one] {
        registry.register(rule.clone())?;
    }
    let source = TestEnv::new(&branch, &operator, registry);
    let concluded = rows(
        &source,
        vec![
            AttributeQuery::new(
                Term::from(relation("probe.by/through")),
                Term::<Entity>::var("who"),
                Term::var("through"),
                Term::blank(),
                Some(Cardinality::Many),
            )
            .into(),
        ],
        &["who", "through"],
    )
    .await?;
    assert_eq!(
        concluded,
        sorted(vec![
            format!("id:ada {}", name.this()),
            format!("id:ada {}", manager.this()),
            "id:ada engineer".to_string(),
            format!("id:grace {}", name.this()),
        ])
    );
    Ok(())
}

/// A relation no rule deduces into has no fact that came through a
/// rule, and neither has a read of written facts alone: a read that
/// asks answers nothing there. An optional read answers each entity
/// once, with no value and no rule.
#[dialog_common::test]
async fn it_answers_no_written_fact() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    people(&branch, &operator).await?;
    let name = by_name(LABEL, "many");
    let mut registry = RuleRegistry::new();
    registry.register(name.clone())?;
    let source = TestEnv::new(&branch, &operator, registry);

    for (case, premise) in [
        (
            "a relation no rule deduces into",
            Premise::from(read(TITLE, Cardinality::One, Term::var("rule"))),
        ),
        (
            "written facts alone",
            Premise::from(
                read(LABEL, Cardinality::Many, Term::var("rule")).with_deduced(Term::from(false)),
            ),
        ),
    ] {
        let answered = rows(&source, vec![premise], &["who", "label", "rule"]).await?;
        assert!(answered.is_empty(), "{case}: {answered:?}");
    }

    let people = AttributeQuery::new(
        Term::from(relation(NAME)),
        Term::<Entity>::var("who"),
        Term::blank(),
        Term::blank(),
        Some(Cardinality::One),
    );
    let optional = OptionalAttributeQuery::new(
        Term::from(relation(TITLE)),
        Term::<Entity>::var("who"),
        Term::var("label"),
        Term::blank(),
        Some(Cardinality::One),
    )
    .with_by(Term::var("rule"));
    let answered = rows(
        &source,
        vec![
            people.into(),
            Premise::Assert(Proposition::OptionalAttribute(Box::new(optional))),
        ],
        &["who", "label", "rule"],
    )
    .await?;
    assert_eq!(answered, ["id:ada - -", "id:grace - -"]);
    Ok(())
}

/// Under `unless`, a read that asks excludes what a rule deduced and
/// nothing a write stored: naming a rule, the entities that rule deduced
/// a fact of, and binding none, the entities any rule did.
#[dialog_common::test]
async fn it_excludes_what_a_rule_deduced_under_unless() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    people(&branch, &operator).await?;
    let (title, manager) = (by_title(LABEL, "many"), by_manager());
    let labelled = |by: Term<Entity>| {
        AttributeQuery::new(
            Term::from(relation(LABEL)),
            Term::<Entity>::var("who"),
            Term::blank(),
            Term::blank(),
            Some(Cardinality::Many),
        )
        .with_by(by)
    };
    let unless = |query: AttributeQuery| match Premise::from(query) {
        Premise::Assert(proposition) => proposition.not(),
        negated => negated,
    };

    let mut registry = RuleRegistry::new();
    registry.register(title.clone())?;
    registry.register(manager.clone())?;
    let source = TestEnv::new(&branch, &operator, registry);
    // Ada and Grace both have a label through their title; Ada has one
    // through her manager as well.
    let answered = rows(
        &source,
        vec![
            read(LABEL, Cardinality::Many, Term::from(title.this())).into(),
            unless(labelled(Term::from(manager.this()))),
        ],
        &["who", "label"],
    )
    .await?;
    assert_eq!(answered, ["id:grace admiral"], "no fact of the rule named");

    // With the one rule, Grace's only label is the one that was written,
    // which a read that asks does not read.
    let mut registry = RuleRegistry::new();
    registry.register(manager.clone())?;
    let source = TestEnv::new(&branch, &operator, registry);
    let named = AttributeQuery::new(
        Term::from(relation(NAME)),
        Term::<Entity>::var("who"),
        Term::blank(),
        Term::blank(),
        Some(Cardinality::One),
    );
    // A variable under `unless` binds nothing, so one no other premise
    // binds is refused as the premises are planned, as any other is; no
    // fact of any rule is said by whether a fact was deduced.
    let unbound = Planner::from(vec![
        named.clone().into(),
        unless(labelled(Term::var("rule"))),
    ])
    .plan(&Environment::new());
    assert!(
        matches!(&unbound, Err(TypeError::RequiredBindings { required }) if required.contains("rule")),
        "{:?}",
        unbound.err()
    );
    let answered = rows(
        &source,
        vec![
            named.clone().into(),
            unless(labelled(Term::blank()).with_deduced(Term::from(true))),
        ],
        &["who"],
    )
    .await?;
    assert_eq!(answered, ["id:grace"], "no fact of any rule");
    let answered = rows(
        &source,
        vec![named.into(), unless(labelled(Term::blank()))],
        &["who"],
    )
    .await?;
    assert!(
        answered.is_empty(),
        "a read that does not ask excludes the written label too: {answered:?}"
    );
    Ok(())
}

/// A relation derived on a cycle of rules is read by its fixpoint, whose
/// rows keep no rule: a read of it that asks which rule a fact came
/// through is refused, and one that does not ask reads it.
#[dialog_common::test]
async fn it_refuses_to_ask_the_rule_of_a_fact_on_a_cycle() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    people(&branch, &operator).await?;
    let forth = deduce(
        LABEL,
        "many",
        variable("name"),
        vec![reads("probe.by/alias", "who", variable("name"))],
    );
    let back = deduce(
        "probe.by/alias",
        "many",
        variable("label"),
        vec![reads(LABEL, "who", variable("label"))],
    );
    let mut registry = RuleRegistry::new();
    registry.register(forth)?;
    registry.register(back)?;
    let source = TestEnv::new(&branch, &operator, registry);

    let asked = rows(
        &source,
        vec![read(LABEL, Cardinality::Many, Term::var("rule")).into()],
        &["who", "rule"],
    )
    .await;
    assert!(
        matches!(
            &asked,
            Err(EvaluationError::Store(why)) if why.contains("the rule they came through")
        ),
        "{asked:?}"
    );
    let plain = rows(
        &source,
        vec![read(LABEL, Cardinality::Many, Term::blank()).into()],
        &["who", "label"],
    )
    .await?;
    assert_eq!(plain, ["id:grace written"]);
    Ok(())
}
