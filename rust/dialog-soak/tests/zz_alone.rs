#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

//! What an effect that writes into a durable layer does with a fact committed
//! on the branch alone (#2102).

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Selector, Update as _, Value};
use dialog_peer::helpers::Seed;
use dialog_query::InductiveRule;
use dialog_query::query::Output as _;
use dialog_query::rule::canonical::Label;
use dialog_repository::{LayerDeclaration, LayerType, RepositoryExt as _};

const LAYER: &str = "memory:log";

fn text(the: &str, of: &str, is: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    let is = Value::String(is.into());
    changes.associate(the.parse()?, of.parse()?, is, Cardinality::Many);
    Ok(changes)
}

fn effect(into: Option<&str>) -> Result<InductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let read = |field: &str, the: &str, is: &str| {
        serde_json::json!({
            "assert": { "with": { field: { "the": the, "as": "text:" } } },
            "where": { "this": var("this"), field: var(is) }
        })
    };
    let mut head = serde_json::json!({ "the": "log/seen", "as": "text:" });
    if let Some(into) = into {
        head["in"] = into.into();
    }
    let rule: InductiveRule = serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "seen": head } },
        "when": [read("done", "cmd/done", "done"), read("title", "doc/title", "seen")]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?)
}

async fn alone(into: Option<&str>) -> Result<()> {
    let seed = Seed::new(2_102);
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("alone"))
        .create()
        .perform(&operator)
        .await?;
    let branch = repository.branch("main").open().perform(&operator).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(LAYER.parse()?, LayerType::Branch))
        .assert(text("doc/title", "doc:1", "a")?)
        .assert(text("doc/title", "doc:2", "a")?)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let rule = effect(into)?;
    let entity = rule.this();
    let stack = branch.stack().perform(&operator).await?;
    stack.assert(rule).perform(&operator).await?;
    branch.refresh(&operator).await?;
    let seen = async || -> Result<Vec<String>> {
        let stack = branch.stack().perform(&operator).await?;
        let mut terms = dialog_query::Parameters::new();
        terms.insert("this".into(), dialog_query::Term::var("this"));
        terms.insert("seen".into(), dialog_query::Term::var("seen"));
        let predicate = serde_json::from_value(
            serde_json::json!({ "with": { "seen": { "the": "log/seen", "as": "text:" } } }),
        )?;
        let query = dialog_query::concept::query::ConceptQuery { predicate, terms };
        let rows: Vec<dialog_query::concept::descriptor::ConceptConclusion> = stack
            .query()
            .select(query)
            .perform(&operator)
            .try_vec()
            .await?;
        Ok(rows.iter().map(|row| row.entity().to_string()).collect())
    };
    let before = branch.revision();
    let saved = branch
        .transaction()
        .assert(text("cmd/done", "doc:1", "a")?)
        .commit()
        .publish()
        .perform(&operator)
        .await;
    println!("ZZ {into:?} alone: {:?}", saved.as_ref().map(|_| ()));
    branch.refresh(&operator).await?;
    println!("ZZ {into:?} moved {}", branch.revision() != before);
    let said: Vec<String> = branch
        .overlay()
        .scan(&Selector::new().of(entity))
        .into_iter()
        .map(|fact| format!("{} {:?}", fact.the, fact.is))
        .collect();
    println!("ZZ {into:?} said {said:?}");
    println!("ZZ {into:?} seen {:?}", seen().await?);
    for of in ["doc:60", "doc:61"] {
        let stack = branch.stack().perform(&operator).await?;
        stack
            .assert(text("other/note", of, "a")?)
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        println!("ZZ {into:?} after another commit {:?}", seen().await?);
    }
    let stack = branch.stack().perform(&operator).await?;
    stack
        .assert(text("cmd/done", "doc:2", "a")?)
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    println!("ZZ {into:?} doc:2 through a stack {:?}", seen().await?);
    Ok(())
}

#[tokio::test]
async fn zz_alone() -> Result<()> {
    for into in [None, Some(LAYER)] {
        if let Err(error) = alone(into).await {
            println!("ZZ {into:?} FAILED {error:?}");
        }
    }
    Ok(())
}
