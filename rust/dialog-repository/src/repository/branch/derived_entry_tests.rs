//! A write of a collection's entry is not lost where a rule derives the
//! collection (#1285): what it says is what a read answers next, as for an
//! attribute that a rule derives.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Pick, Relation as CorpusRelation, Selector, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptConclusion, ConceptQuery, DeductiveRule, Parameters,
    Term,
};
use futures_util::{StreamExt as _, TryStreamExt as _};
use serde_json::{Value as Json, json};

use crate::Branch;
use crate::helpers::test_repo;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The relation the program writes and a rule derives.
#[derive(Debug, Clone, Copy)]
enum Cell {
    /// The attribute `doc/tag`.
    Attribute,
    /// The entry `a` of the dictionary `doc.tags`.
    Entry,
}

impl Cell {
    fn relation(self) -> &'static str {
        match self {
            Cell::Attribute => "doc/tag",
            Cell::Entry => "doc.tags/a",
        }
    }

    /// What a read and the rule's head name the relation by.
    fn the(self) -> Json {
        match self {
            Cell::Attribute => json!("doc/tag"),
            Cell::Entry => json!({ "domain": "doc.tags", "keyed": "dictionary" }),
        }
    }

    /// The rule that concludes the relation from `doc/label`, an entry
    /// under the key `doc/key` holds.
    fn rule(self) -> Result<DeductiveRule> {
        let mut with = json!({ "label": { "the": "doc/label", "as": "text:" } });
        let mut bound = json!({ "this": var("this"), "label": var("tag") });
        if let Cell::Entry = self {
            with["key"] = json!({ "the": "doc/key", "as": "text:" });
            bound["key"] = var("tag/key");
        }
        let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": { "with": { "tag": { "the": self.the(), "as": "text:" } } },
            "when": [{ "assert": { "with": with }, "where": bound }]
        }))?;
        Ok(rule.compile()?)
    }

    /// What a read of the relation answers for `doc:1`, the newest value.
    async fn read<S: PeerSpace>(
        self,
        branch: &Branch,
        env: &Peer<S, Session>,
    ) -> Result<Vec<String>> {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::from("doc:1".parse::<Entity>()?).into());
        terms.insert("tag".into(), Term::var("tag"));
        if let Cell::Entry = self {
            terms.insert("tag/key".into(), Term::Constant(Value::String("a".into())));
        }
        let rows: Vec<ConceptConclusion> = branch
            .select(ConceptQuery {
                predicate: serde_json::from_value(json!({ "with": { "tag": {
                    "the": self.the(), "as": "text:", "pick": "last:"
                } } }))?,
                terms,
            })
            .perform(env)
            .try_vec()
            .await?;
        rows.iter()
            .map(|row| Ok(row.get::<String>("tag")?))
            .collect()
    }
}

/// `the` of `doc:1` as `is`, a write that succeeds the newest value.
fn last(the: &str, is: &str) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: "doc:1".parse()?,
        is: Value::String(is.into()),
        cause: None,
        cardinality: Some(Cardinality::One),
        pick: Some(Pick::Last),
    })
}

/// Writes `w`, lets the rule conclude the newer `d`, and writes `w` again.
/// Answers what a read gives after each of the three commits.
async fn answers<S: PeerSpace>(
    cell: Cell,
    branch: &Branch,
    env: &Peer<S, Session>,
) -> Result<Vec<Vec<String>>> {
    branch
        .transaction()
        .assert(&cell.rule()?)
        .assert(last("doc/key", "a")?)
        .commit()
        .publish()
        .perform(env)
        .await?;
    let mut answers = Vec::new();
    for (the, is) in [
        (cell.relation(), "w"),
        ("doc/label", "d"),
        (cell.relation(), "w"),
    ] {
        branch
            .transaction()
            .assert(last(the, is)?)
            .commit()
            .publish()
            .perform(env)
            .await?;
        branch.refresh(env).await?;
        answers.push(cell.read(branch, env).await?);
    }
    Ok(answers)
}

async fn a_value_written_again_is_read<S: PeerSpace>(
    cell: Cell,
    env: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(env, profile).await;
    let branch = repo.branch("main").open().perform(env).await?;
    assert_eq!(
        answers(cell, &branch, env).await?,
        [["w"], ["d"], ["w"]],
        "{cell:?}: after `w`, after the rule's newer `d`, after `w` again"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_an_attribute_written_again_over_a_rules_value() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    a_value_written_again_is_read(Cell::Attribute, &operator, &profile).await
}

#[dialog_common::test]
async fn it_reads_an_entry_written_again_over_a_rules_value() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    a_value_written_again_is_read(Cell::Entry, &operator, &profile).await
}

/// A rule that never settles does not block a write of an entry it
/// concludes: each entry of `doc.tags` derives another, one letter longer.
#[dialog_common::test]
async fn it_writes_an_entry_beside_a_rule_that_never_settles() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let tag = json!({ "the": Cell::Entry.the(), "as": "text:" });
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "tag": tag } },
        "when": [
            {
                "assert": { "with": { "tag": tag } },
                "where": { "this": var("this"), "tag": var("before"), "tag/key": var("tag/key") }
            },
            { "assert": "text/concatenate",
              "where": { "first": var("before"), "second": "x", "is": var("tag") } }
        ]
    }))?;
    branch
        .transaction()
        .assert(&rule.compile()?)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    for is in ["w", "w", "v"] {
        branch
            .transaction()
            .assert(last(Cell::Entry.relation(), is)?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        let stored: Vec<_> = branch
            .claims()
            .select(
                Selector::new()
                    .the(Cell::Entry.relation().parse()?)
                    .of("doc:1".parse()?),
            )
            .perform(&operator)
            .await?
            .map(|row| row.and_then(|row| row.to_owned()))
            .try_collect()
            .await?;
        let stored: Vec<Value> = stored.into_iter().map(|fact| fact.is).collect();
        assert_eq!(stored, [Value::String(is.into())]);
    }
    Ok(())
}

/// On the filesystem provider. Native only: in the browser a branch is
/// kept in IndexedDB and OPFS, and the web runs of
/// `it_reads_an_attribute_written_again_over_a_rules_value` and
/// `it_reads_an_entry_written_again_over_a_rules_value` cover it there.
#[cfg(not(target_arch = "wasm32"))]
mod filesystem {
    use super::*;
    use dialog_capability::Subject;
    use dialog_effects::storage::Location;
    use dialog_peer::helpers::{open_peer, test_owned, unique_name};
    use dialog_storage::provider::storage::Storage;

    async fn on_files(cell: Cell) -> Result<()> {
        let storage = test_owned(Storage::temp()).await;
        let profile = open_peer(storage, Location::profile(unique_name("entry"))).await?;
        let operator = profile
            .session(b"test")
            .space(profile.state())
            .allow(Subject::any())
            .await?;
        a_value_written_again_is_read(cell, &operator, &profile).await
    }

    #[dialog_common::test]
    async fn it_reads_an_attribute_written_again_over_a_rules_value_on_files() -> Result<()> {
        on_files(Cell::Attribute).await
    }

    #[dialog_common::test]
    async fn it_reads_an_entry_written_again_over_a_rules_value_on_files() -> Result<()> {
        on_files(Cell::Entry).await
    }
}
