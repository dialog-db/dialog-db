//! A pattern where a rule's cell stands: an attribute read taking apart a
//! record it reads, `entity/from` given a record it builds, a write
//! building a record, a write of a value only an equality builds, and a
//! read of a keyed collection's entries by key. Each is one premise or
//! one write, as written, and evaluates as the equality beside a
//! variable it lowers to does.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::{AttributeStatement, Relation};
use crate::corpus::{Composite, CorpusRelation};
use crate::formula::entity::record;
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

fn relation(the: &str) -> Relation {
    Relation::from(the.parse::<CorpusRelation>().expect("a relation"))
}

fn record_of(entries: &[(&str, Value)]) -> Value {
    Value::Composite(
        Composite::map(
            entries
                .iter()
                .map(|(key, value)| (Value::String((*key).into()), value.clone())),
        )
        .expect("a record"),
    )
}

async fn assert_claims(
    branch: &Branch,
    operator: &Peer<VolatileSpace, Session>,
    claims: Vec<(&str, Entity, Value)>,
) -> anyhow::Result<()> {
    let mut transaction = branch.transaction();
    for (the, of, is) in claims {
        transaction = transaction.assert(AttributeStatement {
            the: relation(the),
            of,
            is,
            cardinality: Some(Cardinality::Many),
        });
    }
    transaction.commit().publish().perform(operator).await?;
    Ok(())
}

/// What `rule` concludes of `the`: each entity and value, sorted.
async fn concluded(
    branch: &Branch,
    operator: &Peer<VolatileSpace, Session>,
    rule: Json,
    the: &str,
) -> anyhow::Result<Vec<(Entity, Value)>> {
    let descriptor: DeduceDescriptor = serde_json::from_value(rule)?;
    let mut registry = RuleRegistry::new();
    registry.register(descriptor.compile()?)?;
    let source = TestEnv::new(branch, operator, registry);
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    let rows = ConceptQuery {
        terms,
        predicate: serde_json::from_value(json!({ "with": { "value": { "the": the } } }))?,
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

/// A read whose value is a record pattern takes each record it reads
/// apart, binding its members, and passes over a value that is not such
/// a record.
#[dialog_common::test]
async fn a_read_takes_apart_the_record_in_its_cell() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let milk = Entity::new()?;
    let bread = Entity::new()?;
    assert_claims(
        &branch,
        &operator,
        vec![
            (
                "app/item",
                milk.clone(),
                record_of(&[
                    ("title", Value::String("milk".into())),
                    ("done", Value::Boolean(false)),
                    ("aisle", Value::UnsignedInt(3)),
                ]),
            ),
            ("app/item", bread.clone(), Value::String("bread".into())),
        ],
    )
    .await?;
    let rule = json!({
        "deduce": [{ "attribute": { "the": "app/title" }, "of": var("x"), "is": var("t") }],
        "when": [{
            "assert": { "the": { "symbol:": "app/item" }, "cardinality": "many" },
            "where": {
                "of": var("x"),
                "is": { "match": { "map": [[text("title"), var("t")]], "...": { "?": {} } } }
            }
        }]
    });
    assert_eq!(
        concluded(&branch, &operator, rule, "app/title").await?,
        vec![(milk, Value::String("milk".into()))]
    );
    Ok(())
}

/// `entity/from` given a record in its cell derives the entity the
/// record names: the one [`record`] gives for the record built of what
/// the rule read.
#[dialog_common::test]
async fn entity_from_derives_the_entity_of_the_record_in_its_cell() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let item = Entity::new()?;
    assert_claims(
        &branch,
        &operator,
        vec![(
            "demo.grocery/name",
            item.clone(),
            Value::String("milk".into()),
        )],
    )
    .await?;
    let rule = json!({
        "deduce": [{ "attribute": { "the": "demo.grocery/toggles" }, "of": var("e"), "is": var("item") }],
        "when": [
            { "assert": { "the": { "symbol:": "demo.grocery/name" }, "cardinality": "many" },
              "where": { "of": var("item"), "is": { "?": {} } } },
            { "assert": "entity/from",
              "where": {
                  "of": { "match": { "map": [
                      [text("payload"), { "map": [[text("item"), var("item")]] }],
                      [text("relation"), { "symbol:": "demo.grocery/toggle" }]
                  ] } },
                  "is": var("e")
              } }
        ]
    });
    let expected = record(&record_of(&[
        ("relation", Value::Symbol("demo.grocery/toggle".parse()?)),
        (
            "payload",
            record_of(&[("item", Value::Entity(item.clone()))]),
        ),
    ]))
    .expect("an entity");
    assert_eq!(
        concluded(&branch, &operator, rule, "demo.grocery/toggles").await?,
        vec![(expected, Value::Entity(item))]
    );
    Ok(())
}

/// A write holding a record builds it of what the body binds.
#[dialog_common::test]
async fn a_write_builds_the_record_in_its_value() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let milk = Entity::new()?;
    assert_claims(
        &branch,
        &operator,
        vec![
            ("app/name", milk.clone(), Value::String("milk".into())),
            ("app/done", milk.clone(), Value::Boolean(true)),
        ],
    )
    .await?;
    let rule = json!({
        "deduce": [{
            "attribute": { "the": "app/view" },
            "of": var("x"),
            "is": { "match": { "map": [[text("name"), var("n")], [text("done"), var("d")]] } }
        }],
        "when": [
            { "assert": { "the": { "symbol:": "app/name" }, "cardinality": "many" },
              "where": { "of": var("x"), "is": var("n") } },
            { "assert": { "the": { "symbol:": "app/done" }, "cardinality": "many" },
              "where": { "of": var("x"), "is": var("d") } }
        ]
    });
    assert_eq!(
        concluded(&branch, &operator, rule, "app/view").await?,
        vec![(
            milk,
            record_of(&[
                ("name", Value::String("milk".into())),
                ("done", Value::Boolean(true)),
            ])
        )]
    );
    Ok(())
}

/// A write of a variable only an equality with a pattern binds writes
/// the value the equality builds.
#[dialog_common::test]
async fn a_write_holds_a_value_an_equality_builds() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let milk = Entity::new()?;
    assert_claims(
        &branch,
        &operator,
        vec![("app/name", milk.clone(), Value::String("milk".into()))],
    )
    .await?;
    let rule = json!({
        "deduce": [{ "attribute": { "the": "app/view" }, "of": var("x"), "is": var("view") }],
        "when": [
            { "assert": { "the": { "symbol:": "app/name" }, "cardinality": "many" },
              "where": { "of": var("x"), "is": var("n") } },
            { "assert": "==",
              "where": {
                  "this": var("view"),
                  "is": { "match": { "tuple": [text("li"), var("n")] } }
              } }
        ]
    });
    let built = Value::Composite(Composite::tuple([
        Value::String("li".into()),
        Value::String("milk".into()),
    ])?);
    assert_eq!(
        concluded(&branch, &operator, rule, "app/view").await?,
        vec![(milk, built)]
    );
    Ok(())
}

/// A read of a dictionary's entries by a variable key reads each entry
/// and binds its key; by a text key it reads the one entry.
#[dialog_common::test]
async fn a_read_reads_a_collections_entries_by_key() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let list = Entity::new()?;
    let first = Entity::new()?;
    let second = Entity::new()?;
    assert_claims(
        &branch,
        &operator,
        vec![
            ("app.list/milk", list.clone(), Value::Entity(first.clone())),
            (
                "app.list/bread",
                list.clone(),
                Value::Entity(second.clone()),
            ),
            ("app/other", list.clone(), Value::Entity(second.clone())),
        ],
    )
    .await?;
    let by = |key: Json| {
        json!({
            "deduce": [{ "attribute": { "the": "app/key" }, "of": var("item"), "is": var("k") }],
            "when": [
                { "assert": { "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many" },
                  "where": { "of": var("list"), "is": var("item"), "key": key } }
            ]
        })
    };
    let mut expected = vec![
        (first.clone(), Value::String("milk".into())),
        (second.clone(), Value::String("bread".into())),
    ];
    expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(
        concluded(&branch, &operator, by(var("k")), "app/key").await?,
        expected
    );
    let one = json!({
        "deduce": [{ "attribute": { "the": "app/first" }, "of": var("list"), "is": var("item") }],
        "when": [
            { "assert": { "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many" },
              "where": { "of": var("list"), "is": var("item"), "key": text("milk") } }
        ]
    });
    assert_eq!(
        concluded(&branch, &operator, one, "app/first").await?,
        vec![(list, Value::Entity(first))]
    );
    Ok(())
}

/// A member of a record pattern that is typed, a variable or a blank,
/// takes only a value of its type: a record whose member is of another
/// type is passed over, as a read whose value is so typed passes over a
/// claim of another type.
#[dialog_common::test]
async fn a_typed_member_of_a_record_pattern_takes_only_its_type() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let milk = Entity::new()?;
    let eggs = Entity::new()?;
    let entry = |title: &str, done: Value| {
        record_of(&[("title", Value::String(title.into())), ("done", done)])
    };
    assert_claims(
        &branch,
        &operator,
        vec![
            (
                "app/item",
                milk.clone(),
                entry("milk", Value::Boolean(false)),
            ),
            (
                "app/item",
                eggs.clone(),
                entry("eggs", Value::String("yes".into())),
            ),
        ],
    )
    .await?;
    let done = |done: Term<bool>| -> anyhow::Result<Json> {
        Ok(json!({
            "deduce": [{ "attribute": { "the": "app/title" }, "of": var("x"), "is": var("t") }],
            "when": [{
                "assert": { "the": { "symbol:": "app/item" }, "cardinality": "many" },
                "where": {
                    "of": var("x"),
                    "is": { "match": { "map": [
                        [text("title"), var("t")],
                        [text("done"), serde_json::to_value(Term::<Any>::from(done))?]
                    ] } }
                }
            }]
        }))
    };
    for typed in [Term::<bool>::var("d"), Term::<bool>::blank()] {
        assert_eq!(
            concluded(&branch, &operator, done(typed.clone())?, "app/title").await?,
            vec![(milk.clone(), Value::String("milk".into()))],
            "{typed:?}"
        );
    }
    Ok(())
}

fn list_of(items: &[&str]) -> Value {
    Value::Composite(
        Composite::tuple(items.iter().map(|item| Value::String((*item).into()))).expect("a list"),
    )
}

/// A read whose value is a list pattern with items after its run takes
/// the last items of each list it reads, and what stands between: the
/// leaf of a path and the folders above it. A list too short to hold the
/// first and the last items is passed over.
#[dialog_common::test]
async fn a_read_takes_the_last_items_of_a_list() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let deep = Entity::new()?;
    let flat = Entity::new()?;
    let bare = Entity::new()?;
    assert_claims(
        &branch,
        &operator,
        vec![
            (
                "app/path",
                deep.clone(),
                list_of(&["home", "notes", "2026", "plan.md"]),
            ),
            ("app/path", flat.clone(), list_of(&["home", "todo.md"])),
            ("app/path", bare.clone(), list_of(&["home"])),
        ],
    )
    .await?;
    let read = |the: &str, value: &str| {
        json!({
            "deduce": [{ "attribute": { "the": the }, "of": var("x"), "is": var(value) }],
            "when": [{
                "assert": { "the": { "symbol:": "app/path" }, "cardinality": "many" },
                "where": {
                    "of": var("x"),
                    "is": { "match": {
                        "tuple": [text("home")],
                        "...": var("folders"),
                        "after": [var("leaf")]
                    } }
                }
            }]
        })
    };
    assert_eq!(
        concluded(&branch, &operator, read("app/leaf", "leaf"), "app/leaf").await?,
        {
            let mut leaves = vec![
                (deep.clone(), Value::String("plan.md".into())),
                (flat.clone(), Value::String("todo.md".into())),
            ];
            leaves.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
            leaves
        }
    );
    assert_eq!(
        concluded(
            &branch,
            &operator,
            read("app/folders", "folders"),
            "app/folders"
        )
        .await?,
        {
            let mut folders = vec![(deep, list_of(&["notes", "2026"])), (flat, list_of(&[]))];
            folders.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
            folders
        }
    );
    Ok(())
}

/// A rule builds a list by a pattern with items after its run: the
/// folders it read, then a file name it read elsewhere.
#[dialog_common::test]
async fn a_write_builds_a_list_that_ends_with_its_last_items() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let file = Entity::new()?;
    assert_claims(
        &branch,
        &operator,
        vec![
            ("app/folders", file.clone(), list_of(&["notes", "2026"])),
            ("app/name", file.clone(), Value::String("plan.md".into())),
        ],
    )
    .await?;
    let rule = json!({
        "deduce": [{ "attribute": { "the": "app/path" }, "of": var("x"), "is": var("path") }],
        "when": [
            { "assert": { "the": { "symbol:": "app/folders" }, "cardinality": "many" },
              "where": { "of": var("x"), "is": var("folders") } },
            { "assert": { "the": { "symbol:": "app/name" }, "cardinality": "many" },
              "where": { "of": var("x"), "is": var("name") } },
            { "assert": "==",
              "where": {
                  "this": var("path"),
                  "is": { "match": {
                      "tuple": [text("home")],
                      "...": var("folders"),
                      "after": [var("name")]
                  } }
              } }
        ]
    });
    assert_eq!(
        concluded(&branch, &operator, rule, "app/path").await?,
        vec![(file, list_of(&["home", "notes", "2026", "plan.md"]))]
    );
    Ok(())
}

/// A map of text keys and values, as a line of an order is.
fn line(sku: &str, count: i128) -> Value {
    Value::Composite(
        Composite::map([
            (Value::String("sku".into()), Value::String(sku.into())),
            (Value::String("count".into()), Value::SignedInt(count)),
        ])
        .expect("a map"),
    )
}

/// A read whose value is a list pattern with a pattern for each item of
/// its run binds each variable of that pattern to a list: of every
/// line of an order, its sku and its count, in the order of the lines.
/// An order one line of which is no such record is passed over, and an
/// order of no lines has the empty list of each.
#[dialog_common::test]
async fn a_read_takes_a_part_of_each_item_of_a_list() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let order = Entity::new()?;
    let empty = Entity::new()?;
    let odd = Entity::new()?;
    let lines = |lines: Vec<Value>| Value::Composite(Composite::tuple(lines).expect("a list"));
    assert_claims(
        &branch,
        &operator,
        vec![
            (
                "app/lines",
                order.clone(),
                lines(vec![line("nut", 4), line("bolt", 2), line("nut", 1)]),
            ),
            ("app/lines", empty.clone(), lines(Vec::new())),
            (
                "app/lines",
                odd.clone(),
                lines(vec![line("nut", 4), Value::String("a note".into())]),
            ),
        ],
    )
    .await?;
    let read = |the: &str, value: &str| {
        json!({
            "deduce": [{ "attribute": { "the": the }, "of": var("x"), "is": var(value) }],
            "when": [{
                "assert": { "the": { "symbol:": "app/lines" }, "cardinality": "many" },
                "where": {
                    "of": var("x"),
                    "is": { "match": {
                        "tuple": [],
                        "each": { "map": [
                            [text("sku"), var("skus")],
                            [text("count"), var("counts")]
                        ] }
                    } }
                }
            }]
        })
    };
    let sorted = |mut rows: Vec<(Entity, Value)>| {
        rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        rows
    };
    assert_eq!(
        concluded(&branch, &operator, read("app/skus", "skus"), "app/skus").await?,
        sorted(vec![
            (order.clone(), list_of(&["nut", "bolt", "nut"])),
            (empty.clone(), list_of(&[])),
        ])
    );
    let counts = |counts: &[i128]| {
        Value::Composite(
            Composite::tuple(counts.iter().map(|count| Value::SignedInt(*count))).expect("a list"),
        )
    };
    assert_eq!(
        concluded(
            &branch,
            &operator,
            read("app/counts", "counts"),
            "app/counts"
        )
        .await?,
        sorted(vec![(order, counts(&[4, 2, 1])), (empty, counts(&[]))])
    );
    Ok(())
}

/// A rule builds a list by a pattern written once for each place of the
/// lists its variables hold: the lines of an order from its skus and
/// its counts. Lists of different lengths make no list, and the rule
/// concludes nothing of that order.
#[dialog_common::test]
async fn a_write_builds_an_item_for_each_place_of_its_lists() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let order = Entity::new()?;
    let uneven = Entity::new()?;
    let counts = |counts: &[i128]| {
        Value::Composite(
            Composite::tuple(counts.iter().map(|count| Value::SignedInt(*count))).expect("a list"),
        )
    };
    assert_claims(
        &branch,
        &operator,
        vec![
            ("app/skus", order.clone(), list_of(&["nut", "bolt"])),
            ("app/counts", order.clone(), counts(&[4, 2])),
            ("app/skus", uneven.clone(), list_of(&["nut", "bolt"])),
            ("app/counts", uneven.clone(), counts(&[4])),
        ],
    )
    .await?;
    let rule = json!({
        "deduce": [{ "attribute": { "the": "app/lines" }, "of": var("x"), "is": var("lines") }],
        "when": [
            { "assert": { "the": { "symbol:": "app/skus" }, "cardinality": "many" },
              "where": { "of": var("x"), "is": var("skus") } },
            { "assert": { "the": { "symbol:": "app/counts" }, "cardinality": "many" },
              "where": { "of": var("x"), "is": var("counts") } },
            { "assert": "==",
              "where": {
                  "this": var("lines"),
                  "is": { "match": {
                      "tuple": [],
                      "each": { "map": [
                          [text("sku"), var("skus")],
                          [text("count"), var("counts")]
                      ] }
                  } }
              } }
        ]
    });
    assert_eq!(
        concluded(&branch, &operator, rule, "app/lines").await?,
        vec![(
            order,
            Value::Composite(Composite::tuple([line("nut", 4), line("bolt", 2)]).expect("a list"))
        )]
    );
    Ok(())
}
