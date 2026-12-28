//! A concept read by itself, two of whose optional fields are read in one
//! layer that nothing says, is refused before anything is read, asked anew
//! and by a subscription (#2120). It lost the person who had one of the two.
//! Where the caller says the layer every person is kept. Run on the volatile
//! and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::Entity;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::descriptor::{ConceptConclusion, ConceptDescriptor};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::error::{EvaluationError, TypeError};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::types::Any;
use dialog_query::{Parameters, Premise, Proposition, Term, the};
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::memory_layer;

/// Every person, their name, nickname and email, the last two in the layer
/// `at`.
fn people(at: Term<Any>) -> Result<ConceptQuery> {
    let field = |the: &str| {
        let at = json!({ "?": { "name": "at" } });
        json!({ "the": the, "as": "Text", "optional": true, "in": at })
    };
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        "name": { "the": "person/name", "as": "Text" },
        "nick": field("person/nickname"),
        "email": field("person/email")
    } }))?;
    let mut terms = Parameters::new();
    for name in ["this", "name", "nick", "email"] {
        terms.insert(name.into(), Term::var(name));
    }
    terms.insert("at".into(), at);
    Ok(ConceptQuery { predicate, terms })
}

fn who(rows: &[ConceptConclusion]) -> Vec<String> {
    let mut who: Vec<String> = rows.iter().map(|row| row.entity().to_string()).collect();
    who.sort();
    who
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let said = || "said".to_string();
    let [both, email, name, nick] = ["id:both", "id:email", "id:name", "id:nick"]
        .map(|id| id.parse::<Entity>().expect("an entity"));
    let mut transaction = branch.transaction();
    for of in [&both, &email, &name, &nick] {
        transaction = transaction.assert(the!("person/name").of(of.clone()).is(said()));
    }
    for of in [&both, &nick] {
        transaction = transaction.assert(the!("person/nickname").of(of.clone()).is(said()));
    }
    transaction
        .assert(the!("person/email").of(both).is(said()))
        .assert(the!("person/email").of(email.clone()).is(said()))
        .commit()
        .publish()
        .perform(session)
        .await?;

    let free = people(Term::var("at"))?;
    let asked = branch
        .query()
        .select(free.clone())
        .perform(session)
        .try_vec()
        .await;
    assert!(
        matches!(&asked, Err(EvaluationError::Unsettled(why)) if why.names == ["at"]),
        "{asked:?}"
    );
    let mut live = branch.subscribe(free.clone());
    for _ in 0..2 {
        let polled = live.poll(session).await;
        assert!(
            matches!(&polled, Err(EvaluationError::Unsettled(why)) if why.names == ["at"]),
            "{polled:?}"
        );
    }
    let premise = Premise::Assert(Proposition::Concept(free));
    let refused = PremiseQuery::new(vec![premise], ["this", "nick", "email", "at"]);
    assert!(
        matches!(&refused, Err(TypeError::Unsettled(why)) if why.names == ["at"]),
        "{refused:?}"
    );

    let given = people(Term::from(memory_layer()).into())?;
    let everyone = ["id:both", "id:email", "id:name", "id:nick"];
    let asked = branch
        .query()
        .select(given.clone())
        .perform(session)
        .try_vec()
        .await?;
    assert_eq!(who(&asked), everyone);
    let mut live = branch.subscribe(given);
    let first = live.poll(session).await?.expect("a first answer");
    assert_eq!(who(&first.asserted), everyone);
    branch
        .transaction()
        .retract(the!("person/email").of(email).is(said()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    // Their row is another, and they are kept.
    let next = live.poll(session).await?.expect("a change");
    assert_eq!(who(&next.asserted), ["id:email"]);
    assert_eq!(who(&next.retracted), ["id:email"]);
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_read_whose_fields_say_no_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_refuses_a_read_whose_fields_say_no_layer_on_a_volatile_branch` covers
/// the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_read_whose_fields_say_no_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
