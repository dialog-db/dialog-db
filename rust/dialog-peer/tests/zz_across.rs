//! What 0.5.1 leaves of a fact that one commit says in one layer and takes
//! back in `session:`, beside the same steps in a commit each.
#![cfg(all(feature = "helpers", not(target_arch = "wasm32")))]
#![allow(deprecated)]

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::deductive::descriptor::DeductiveRuleDescriptor;
use dialog_query::{Parameters, Pick, Term};
use dialog_repository::{LayerDeclaration, LayerType, Stack};
use serde_json::{Value as Json, json};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn has(the: &str, kind: &str, is: Json) -> Json {
    json!({
        "assert": { "with": { "is": { "the": the, "as": kind, "cardinality": "many" } } },
        "where": { "this": var("this"), "is": is }
    })
}

macro_rules! commit {
    ($stack:expr, $session:expr, $changes:expr) => {
        $stack.transaction().assert($changes).commit().publish().perform($session).await?
    };
}

macro_rules! led {
    ($stack:expr, $session:expr) => {{
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("is".into(), Term::var("is"));
        let query = ConceptQuery {
            predicate: serde_json::from_value(json!({
                "with": { "is": { "the": "site/leads", "as": "entity:", "cardinality": "many" } }
            }))?,
            terms,
        };
        let claims = $stack.query().select(query).perform($session).try_vec().await?;
        claims.len()
    }};
}

#[tokio::test]
async fn zz_across() -> Result<()> {
    let page: Entity = "page:start".parse()?;
    let a = Value::Entity("page:a".parse()?);
    for from in ["memory:", "memory:notes", "session:"] {
        for ruled in [true, false] {
            for together in [true, false] {
                let (session, peer) = test_session_with_peer().await;
                let repo = test_repo(&session, &peer).await;
                let branch = repo.branch("main").open().perform(&session).await?;
                let mut held = Changes::new();
                LayerDeclaration::new("memory:notes".parse()?, LayerType::Branch).assert(&mut held);
                held.associate("site/link".parse()?, page.clone(), a.clone(), Pick::All);
                held.associate("site/state".parse()?, page.clone(), Value::String("open".into()), Pick::All);
                if ruled {
                    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
                        "deduce": { "with": { "is": { "the": "site/leads", "as": "entity:", "cardinality": "many" } } },
                        "when": [has("site/link", "entity:", var("is")), has("site/state", "text:", json!("open"))]
                    }))?;
                    rule.compile()?.assert(&mut held);
                }
                branch.transaction().assert(held).commit().publish().perform(&session).await?;
                branch.refresh(&session).await?;
                let stack: Stack = branch.stack().perform(&session).await?;
                let start = led!(stack, &session);

                let mut batch = Changes::new();
                batch.associate_in(from.parse()?, "site/leads".parse()?, page.clone(), a.clone(), Pick::All);
                if !together {
                    commit!(stack, &session, std::mem::take(&mut batch));
                }
                batch.dissociate_in("session:".parse()?, "site/leads".parse()?, page.clone(), a.clone());
                commit!(stack, &session, batch);
                let after = led!(stack, &session);

                let mut close = Changes::new();
                close.dissociate("site/state".parse()?, page.clone(), Value::String("open".into()));
                commit!(stack, &session, close);
                let left = led!(stack, &session);
                let mut later = Changes::new();
                later.associate("site/leads".parse()?, page.clone(), a.clone(), Pick::All);
                commit!(stack, &session, later);
                let later = led!(stack, &session);
                println!("+a in {from}, -a in session: | rule {ruled} | {} | at first {start}, after {after}, rule closed {left}, written later {later}",
                    if together { "one commit" } else { "apart     " });
            }
        }
    }
    Ok(())
}
