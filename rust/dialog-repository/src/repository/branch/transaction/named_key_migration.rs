//! Rules 0.5.1 stored that conclude one entry of a collection by its name,
//! upgraded and read on this release.
//!
//! 0.5.1 stored such a head, `{"a" ?t}`, as one of a variable key beside a
//! premise that says which text it is. The rows are captured from it
//! (`fixtures/v0.5.1-named-keys.json`, as `fixtures/README.md` says).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, bail};
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::Output as _;
use dialog_query::{ConceptConclusion, ConceptQuery, Parameters, Term};
use dialog_storage::provider::storage::VolatileSpace;
use serde::Deserialize;
use serde_json::json;

use crate::Branch;
use crate::helpers::{arrive, test_repo};

type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

/// An entity, a relation, the kind of a value and the value.
type Row = (String, String, String, String);

#[derive(Deserialize)]
struct Program {
    facts: Vec<Row>,
    /// Of each rule, its entity and relation the other way round.
    installed: Vec<Vec<Row>>,
    /// What 0.5.1 answered.
    answered: Vec<String>,
    /// What the rules conclude, and the facts beside it.
    answers: Vec<String>,
}

fn value(kind: &str, is: &str) -> Result<Value> {
    Ok(match kind {
        "text" => Value::String(is.into()),
        "entity" => Value::Entity(is.parse()?),
        "bytes" => Value::Bytes(
            (0..is.len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&is[at..at + 2], 16))
                .collect::<Result<_, _>>()?,
        ),
        other => bail!("not captured: {other}"),
    })
}

/// Every entry of `app.ks`, as `p:1 a shut`.
async fn entries(branch: &Branch, operator: &Operator) -> Result<Vec<String>> {
    let mut entries = Vec::new();
    for key in ["a", "b", "c"] {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("tag".into(), Term::var("tag"));
        terms.insert("tag/key".into(), Term::Constant(Value::String(key.into())));
        let rows: Vec<ConceptConclusion> = branch
            .select(ConceptQuery {
                predicate: serde_json::from_value(json!({ "with": { "tag": {
                    "the": { "domain": "app.ks", "keyed": "dictionary" },
                    "as": "text:"
                } } }))?,
                terms,
            })
            .perform(operator)
            .try_vec()
            .await?;
        for row in rows {
            let (this, tag) = (row.get::<Entity>("this")?, row.get::<String>("tag")?);
            entries.push(format!("{this} {key} {tag}"));
        }
    }
    entries.sort();
    Ok(entries)
}

/// Rules that each conclude an entry of their own, and are on no loop that
/// decides on a value, are all in force once they are upgraded. Taken to
/// conclude whichever entry, they closed one, and the newest was set aside:
/// what 0.5.1 had answered by it was gone.
///
/// Of the 15 programs of #2562 four are left out. In three a loop does decide on
/// a value and a rule of it has to go. In two of these the migration forgets
/// which was installed last (#2635). In the third (1984) another one goes than in
/// 0.5.1 even where the order is kept. In the fourth (1706) a rule concludes a
/// value for an entry that is stored with another of the same age, and which of
/// two that stand equal wins is not for this test to say (#2424).
#[dialog_common::test]
async fn it_keeps_the_rules_that_conclude_an_entry_by_name() -> Result<()> {
    let programs: Vec<Program> =
        serde_json::from_str(include_str!("fixtures/v0.5.1-named-keys.json"))?;
    assert_eq!(programs.len(), 11);
    let orders = |at| [(at, false), (at, true)];
    for (at, reversed) in (0..programs.len()).flat_map(orders) {
        let program = &programs[at];
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut facts = Changes::new();
        for (of, the, kind, is) in &program.facts {
            facts.associate(
                the.parse()?,
                of.parse()?,
                value(kind, is)?,
                Cardinality::Many,
            );
        }
        let commit = branch.transaction().assert(facts).commit().publish();
        commit.perform(&operator).await?;
        branch.refresh(&operator).await?;
        let mut installed: Vec<_> = program.installed.iter().collect();
        if reversed {
            installed.reverse();
        }
        for rule in installed {
            let mut rows = Changes::new();
            for (the, of, kind, is) in rule {
                rows.associate(
                    the.parse()?,
                    of.parse()?,
                    value(kind, is)?,
                    Cardinality::Many,
                );
            }
            arrive(&branch, &operator, rows).await?;
            branch.refresh(&operator).await?;
        }

        let upgraded = branch.migrate().perform(&operator).await?.rules;
        branch.refresh(&operator).await?;
        assert_eq!(
            upgraded.reinstalled.len(),
            program.installed.len(),
            "program {at}, reversed: {reversed}: {upgraded:?}"
        );

        let read = entries(&branch, &operator).await?;
        assert_eq!(read, program.answers, "program {at}, reversed: {reversed}");
        let lost = program.answered.iter().find(|row| !read.contains(row));
        assert_eq!(
            lost, None,
            "program {at}, reversed: {reversed}, loses what 0.5.1 answered"
        );
    }
    Ok(())
}
