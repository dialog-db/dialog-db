//! A rule reading a keyed collection's entries by key sees the entries
//! another rule concludes into the collection beside the ones written
//! there, by a variable key, a text key and a range of keys, under
//! either cardinality, and through a recursion over the collection.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::{AttributeStatement, Relation};
use crate::corpus::CorpusRelation;
use crate::query::Application as _;
use crate::query::Output as _;
use crate::rule::DeduceDescriptor;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{Cardinality, ConceptQuery, Entity, Match, Parameters, Term, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Value as Json, json};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn text(value: &str) -> Json {
    json!({ "text:": value })
}

/// A read of the entries of the dictionary `app.list` about `of`, each
/// under `key`, of `cardinality`.
fn entries(of: Json, key: Json, is: Json, cardinality: &str) -> Json {
    json!({
        "assert": { "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": cardinality },
        "where": { "of": of, "is": is, "key": key }
    })
}

/// The rule that concludes the list's entries: each to-do on a list is
/// its entry under the to-do's title.
fn joining() -> Json {
    json!({
        "deduce": [{
            "attribute": { "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many" },
            "of": var("list"),
            "key": var("title"),
            "is": var("todo")
        }],
        "when": [
            { "assert": { "the": { "symbol:": "app/title" }, "cardinality": "many" },
              "where": { "of": var("todo"), "is": var("title") } },
            { "assert": { "the": { "symbol:": "app/on" }, "cardinality": "many" },
              "where": { "of": var("todo"), "is": var("list") } }
        ]
    })
}

/// A rule concluding `app/key` of each entry `read` reads: the entry's
/// value and its key, past what `beside` asks of the key.
fn keys(read: Json, beside: Vec<Json>) -> Json {
    let mut when = vec![read];
    when.extend(beside);
    json!({
        "deduce": [{ "attribute": { "the": "app/key", "cardinality": "many" }, "of": var("item"), "is": var("k") }],
        "when": when
    })
}

fn statement(the: &str, of: &Entity, is: Value) -> AttributeStatement {
    AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>().expect("a relation")),
        of: of.clone(),
        is,
        cardinality: Some(Cardinality::Many),
    }
}

/// A list holding `written` under "a", and the to-dos `b`, `c` and `d`
/// on it, which [`joining`] concludes entries of under their titles.
struct Listed {
    list: Entity,
    written: Entity,
    todos: [Entity; 3],
}

async fn listed(
    branch: &Branch,
    operator: &Peer<VolatileSpace, Session>,
) -> anyhow::Result<Listed> {
    let list = Entity::new()?;
    let written = Entity::new()?;
    let todos = [Entity::new()?, Entity::new()?, Entity::new()?];
    let mut transaction = branch.transaction().assert(statement(
        "app.list/a",
        &list,
        Value::Entity(written.clone()),
    ));
    for (todo, title) in todos.iter().zip(["b", "c", "d"]) {
        transaction = transaction
            .assert(statement("app/title", todo, Value::String(title.into())))
            .assert(statement("app/on", todo, Value::Entity(list.clone())));
    }
    transaction.commit().publish().perform(operator).await?;
    Ok(Listed {
        list,
        written,
        todos,
    })
}

/// What `rules` conclude of `the`: each entity and value, sorted.
async fn concluded(
    branch: &Branch,
    operator: &Peer<VolatileSpace, Session>,
    rules: Vec<Json>,
    the: &str,
) -> anyhow::Result<Vec<(Entity, Value)>> {
    let mut registry = RuleRegistry::new();
    for rule in rules {
        let descriptor: DeduceDescriptor = serde_json::from_value(rule)?;
        registry.register(descriptor.compile()?)?;
    }
    let source = TestEnv::new(branch, operator, registry);
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    let rows = ConceptQuery {
        terms,
        predicate: serde_json::from_value(
            json!({ "with": { "value": { "the": the, "cardinality": "many" } } }),
        )?,
    }
    .evaluate(Match::new().seed(), &source)
    .try_vec()
    .await?;
    let mut found = Vec::new();
    for row in rows {
        let Value::Entity(this) = row.lookup(&Term::<Any>::var("this"))?.content()? else {
            anyhow::bail!("an entity");
        };
        found.push((this, row.lookup(&Term::<Any>::var("value"))?.content()?));
    }
    found.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    Ok(found)
}

fn sorted(mut rows: Vec<(Entity, Value)>) -> Vec<(Entity, Value)> {
    rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows
}

fn keyed(entity: &Entity, key: &str) -> (Entity, Value) {
    (entity.clone(), Value::String(key.into()))
}

/// A rule reading the collection by a variable key reads the entry
/// written there and every entry another rule concludes, each under its
/// key, under either cardinality.
#[dialog_common::test]
async fn a_rule_reads_the_entries_another_rule_concludes_by_a_variable_key() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let Listed { written, todos, .. } = listed(&branch, &operator).await?;
    let expected = sorted(vec![
        keyed(&written, "a"),
        keyed(&todos[0], "b"),
        keyed(&todos[1], "c"),
        keyed(&todos[2], "d"),
    ]);
    for cardinality in ["many", "one"] {
        let reading = keys(
            entries(var("list"), var("k"), var("item"), cardinality),
            vec![],
        );
        assert_eq!(
            concluded(&branch, &operator, vec![joining(), reading], "app/key").await?,
            expected,
            "read under cardinality {cardinality}"
        );
    }
    Ok(())
}

/// A rule reading the collection by a text key reads the one entry the
/// key names, whether written or concluded.
#[dialog_common::test]
async fn a_rule_reads_the_entry_another_rule_concludes_by_a_text_key() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let Listed {
        list,
        written,
        todos,
    } = listed(&branch, &operator).await?;
    for cardinality in ["many", "one"] {
        for (key, member) in [("a", &written), ("c", &todos[1])] {
            let reading = json!({
                "deduce": [{ "attribute": { "the": "app/member", "cardinality": "many" }, "of": var("list"), "is": var("item") }],
                "when": [entries(var("list"), text(key), var("item"), cardinality)]
            });
            assert_eq!(
                concluded(&branch, &operator, vec![joining(), reading], "app/member").await?,
                vec![(list.clone(), Value::Entity(member.clone()))],
                "the entry under {key:?}, read under cardinality {cardinality}"
            );
        }
    }
    Ok(())
}

/// A rule comparing the key it reads by takes the entries in the range,
/// concluded and written alike.
#[dialog_common::test]
async fn a_rule_reads_a_range_of_the_keys_another_rule_concludes() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let Listed { written, todos, .. } = listed(&branch, &operator).await?;
    let reading = keys(
        entries(var("list"), var("k"), var("item"), "many"),
        vec![
            json!({ "assert": "<=", "where": { "of": text("a"), "with": var("k") } }),
            json!({ "assert": "<", "where": { "of": var("k"), "with": text("d") } }),
        ],
    );
    assert_eq!(
        concluded(&branch, &operator, vec![joining(), reading], "app/key").await?,
        sorted(vec![
            keyed(&written, "a"),
            keyed(&todos[0], "b"),
            keyed(&todos[1], "c"),
        ])
    );
    Ok(())
}

/// A rule that reads the collection and concludes entries of it reads
/// what it concluded, and stops where it concludes nothing new: each
/// list's entries are an entry of the list that follows it as well, and
/// the lists follow each other round.
#[dialog_common::test]
async fn a_recursion_through_a_keyed_read_reaches_its_fixpoint() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let Listed {
        list,
        written,
        todos,
    } = listed(&branch, &operator).await?;
    let next = Entity::new()?;
    let last = Entity::new()?;
    branch
        .transaction()
        .assert(statement("app/next", &list, Value::Entity(next.clone())))
        .assert(statement("app/next", &next, Value::Entity(last.clone())))
        .assert(statement("app/next", &last, Value::Entity(list.clone())))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let following = json!({
        "deduce": [{
            "attribute": { "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many" },
            "of": var("after"),
            "key": var("k"),
            "is": var("item")
        }],
        "when": [
            entries(var("list"), var("k"), var("item"), "many"),
            { "assert": { "the": { "symbol:": "app/next" }, "cardinality": "many" },
              "where": { "of": var("list"), "is": var("after") } }
        ]
    });
    let member = json!({
        "deduce": [{ "attribute": { "the": "app/holds", "cardinality": "many" }, "of": var("list"), "is": var("item") }],
        "when": [entries(var("list"), var("k"), var("item"), "many")]
    });
    let mut expected = Vec::new();
    for each in [&list, &next, &last] {
        for item in [&written, &todos[0], &todos[1], &todos[2]] {
            expected.push((each.clone(), Value::Entity(item.clone())));
        }
    }
    assert_eq!(
        concluded(
            &branch,
            &operator,
            vec![joining(), following, member],
            "app/holds"
        )
        .await?,
        sorted(expected)
    );
    Ok(())
}

/// A body evaluated as it is written, not as a rule installed beside the
/// one concluding the entries (as an inductive rule's body is): its keyed
/// read reads the concluded entries as the read is evaluated, binding
/// the key and the attribute of each, by a variable key and a text key.
#[dialog_common::test]
async fn a_keyed_read_evaluated_in_place_reads_the_entries_a_rule_concludes() -> anyhow::Result<()>
{
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let Listed { written, todos, .. } = listed(&branch, &operator).await?;
    let mut registry = RuleRegistry::new();
    let descriptor: DeduceDescriptor = serde_json::from_value(joining())?;
    registry.register(descriptor.compile()?)?;
    let source = TestEnv::new(&branch, &operator, registry);
    for (key, expected) in [
        (
            var("k"),
            sorted(vec![
                keyed(&written, "a"),
                keyed(&todos[0], "b"),
                keyed(&todos[1], "c"),
                keyed(&todos[2], "d"),
            ]),
        ),
        (text("c"), vec![keyed(&todos[1], "c")]),
    ] {
        let read: crate::Proposition =
            serde_json::from_value(entries(var("list"), key.clone(), var("item"), "many"))?;
        let rows = crate::Planner::from(vec![crate::Premise::Assert(read)])
            .plan(&crate::Environment::new())?
            .evaluate(Match::new().seed(), &source)
            .try_vec()
            .await?;
        let mut found = Vec::new();
        for row in rows {
            let Value::Entity(item) = row.lookup(&Term::<Any>::var("item"))?.content()? else {
                anyhow::bail!("an entity");
            };
            let k = match &key {
                Json::Object(_) if key.get("text:").is_some() => Value::String("c".into()),
                _ => row.lookup(&Term::<Any>::var("k"))?.content()?,
            };
            found.push((item, k));
        }
        assert_eq!(sorted(found), expected, "read by {key}");
    }
    Ok(())
}
