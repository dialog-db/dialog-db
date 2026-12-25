//! A read that names one variable for a subject and its value answers the
//! rows where the two agree and none where they differ. One fact that
//! differs, one pulled from another replica included, fails no read, no
//! commit and no subscription. Run on the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Fact, Instruction, Pick, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, Cardinality, ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule,
    Parameters, Premise, Proposition, Term,
};
use futures_util::stream;
use serde_json::json;

use crate::helpers::test_repo;
use crate::{Branch, Download, Repository};

/// The ways a read of `p/b` picks among the values of a subject.
const PICKS: [&str; 4] = ["all:", "last:", "max:", "min:"];

/// The concept whose one field, `value`, is `the`.
fn concept(the: &str, pick: &str) -> Result<ConceptDescriptor> {
    Ok(serde_json::from_value(json!({
        "with": { "value": { "the": the, "pick": pick } }
    }))?)
}

/// A read of `the`, its subject and its value the variables given.
fn read(the: &str, pick: &str, this: &str, value: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::<Any>::var(this));
    terms.insert("value".into(), Term::<Any>::var(value));
    Ok(ConceptQuery {
        predicate: concept(the, pick)?,
        terms,
    })
}

fn premise(query: ConceptQuery) -> Premise {
    Premise::Assert(Proposition::Concept(query))
}

/// The bodies that read `p/b` of `?this` is `?this`: alone, and beside
/// another premise in each order. Each binds `?value` or is given it.
fn bodies(pick: &str) -> Result<Vec<(&'static str, Vec<Premise>)>> {
    let pair = || read("p/b", pick, "this", "this").map(premise);
    let number = || read("x/n", "all:", "this", "value").map(premise);
    Ok(vec![
        ("before", vec![pair()?, number()?]),
        ("after", vec![number()?, pair()?]),
    ])
}

/// What is stored: a subject and its `p/b`.
fn facts() -> Result<Vec<(&'static str, Value)>> {
    Ok(vec![
        ("t:0", Value::Entity("t:1".parse()?)),
        ("t:2", Value::Entity("t:2".parse()?)),
        ("t:3", Value::String("t:3".into())),
        ("t:4", Value::Entity("t:2".parse()?)),
    ])
}

async fn write<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    of: &str,
    is: Value,
) -> Result<()> {
    let fact = |the: &str, is| -> Result<Instruction> {
        Ok(Instruction::Assert(
            Fact {
                the: the.parse()?,
                of: of.parse()?,
                is,
                cause: None,
            },
            Pick::Last,
        ))
    };
    branch
        .commit(stream::iter(vec![
            fact("p/b", is)?,
            fact("x/n", Value::UnsignedInt(1))?,
        ]))
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(())
}

/// The subjects `query` answers on `branch`, sorted.
async fn subjects<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    query: ConceptQuery,
) -> Result<Vec<String>> {
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    let mut subjects = rows
        .iter()
        .map(|row| Ok(row.get::<Entity>("this")?.to_string()))
        .collect::<Result<Vec<_>>>()?;
    subjects.sort();
    Ok(subjects)
}

async fn opened<S: PeerSpace>(
    repo: &Repository,
    session: &Peer<S, Session>,
    name: &str,
) -> Result<Branch> {
    Ok(repo.branch(name).open().perform(session).await?)
}

/// A select, and rules reading the pair, over facts written here and over
/// facts pulled from another branch.
async fn agreeing_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let theirs = opened(&repo, session, "theirs").await?;
    for (of, is) in facts()? {
        write(&theirs, session, of, is).await?;
    }
    let mut failed = Vec::new();
    let mut check = |name: String, read: Result<Vec<String>>| {
        if !matches!(&read, Ok(read) if *read == ["t:2"]) {
            failed.push(format!("{name}: {read:?}"));
        }
    };
    for pick in PICKS {
        let selected = subjects(&theirs, session, read("p/b", pick, "this", "this")?).await;
        check(format!("{pick} selected"), selected);
        for (name, body) in bodies(pick)? {
            let rule = DeductiveRule::new(concept("z/u", "all:")?, body)?;
            let ours = opened(
                &repo,
                session,
                &format!("{}{name}", pick.trim_end_matches(':')),
            )
            .await?;
            ours.transaction()
                .assert(&rule)
                .commit()
                .publish()
                .perform(session)
                .await?;
            ours.refresh(session).await?;
            ours.set_upstream(&theirs).perform(session).await?;
            ours.pull(Download::MinimalRanges).perform(session).await?;
            ours.refresh(session).await?;
            let concluded = subjects(&ours, session, read("z/u", "all:", "this", "value")?).await;
            check(format!("{pick} {name}, pulled"), concluded);
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    Ok(())
}

/// A select of the attribute itself, not of a concept. No stored rule holds
/// such a read, so this is the one way a host makes it.
async fn attribute_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = opened(&repo, session, "main").await?;
    for (of, is) in facts()? {
        write(&branch, session, of, is).await?;
    }
    let mut failed = Vec::new();
    for cardinality in [Cardinality::Many, Cardinality::One] {
        let query = AttributeQuery::new(
            Term::from("p/b".parse::<dialog_query::Relation>()?),
            Term::<Entity>::var("this"),
            Term::<Any>::var("this"),
            Term::blank(),
            Some(cardinality),
        );
        let rows = branch
            .query()
            .select(query)
            .perform(session)
            .try_vec()
            .await;
        let of = rows.map(|rows| {
            rows.iter()
                .map(|row| row.of().to_string())
                .collect::<Vec<_>>()
        });
        if !matches!(&of, Ok(of) if *of == ["t:2"]) {
            failed.push(format!("{cardinality:?}: {of:?}"));
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    Ok(())
}

/// The value elected is the one compared: a subject whose own name was
/// superseded answers nothing, and one that names itself last answers.
async fn elected_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let branch = opened(&test_repo(session, peer).await, session, "main").await?;
    for (of, is) in [
        ("t:8", "t:8"),
        ("t:8", "t:9"),
        ("t:9", "t:8"),
        ("t:9", "t:9"),
    ] {
        write(&branch, session, of, Value::Entity(is.parse()?)).await?;
    }
    let rows = subjects(&branch, session, read("p/b", "last:", "this", "this")?).await?;
    assert_eq!(rows, ["t:9"]);
    Ok(())
}

/// A commit that wakes an effect reading the pair succeeds, and the effect
/// concludes of the subjects that agree.
async fn effect_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    for pick in PICKS {
        let branch = opened(&repo, session, pick.trim_end_matches(':')).await?;
        let body = vec![
            premise(read("x/n", "all:", "this", "value")?),
            premise(read("p/b", pick, "this", "this")?),
        ];
        branch
            .transaction()
            .assert(InductiveRule::new(concept("z/u", "all:")?, body)?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        branch.refresh(session).await?;
        for (of, is) in facts()? {
            branch
                .transaction()
                .assert(stated("p/b", of, is)?)
                .assert(stated("x/n", of, Value::UnsignedInt(1))?)
                .commit()
                .publish()
                .perform(session)
                .await?;
            branch.refresh(session).await?;
        }
        let stored = subjects(&branch, session, read("x/n", "all:", "this", "value")?).await?;
        assert_eq!(stored, ["t:0", "t:2", "t:3", "t:4"], "{pick}");
        let concluded = subjects(&branch, session, read("z/u", "all:", "this", "value")?).await?;
        assert_eq!(concluded, ["t:2"], "{pick}");
    }
    Ok(())
}

fn stated(the: &str, of: &str, is: Value) -> Result<dialog_query::AttributeStatement> {
    Ok(dialog_query::AttributeStatement {
        the: the.parse::<dialog_corpus::Relation>()?.into(),
        of: of.parse()?,
        is,
        cause: None,
        cardinality: None,
        pick: Some(Pick::Last),
    })
}

/// A subscription agrees with a fresh read after every commit.
async fn subscribed_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    for pick in PICKS {
        let branch = opened(&repo, session, pick.trim_end_matches(':')).await?;
        let mut subscription = branch.subscribe(read("p/b", pick, "this", "this")?);
        let mut live = 0;
        for (of, is) in facts()? {
            write(&branch, session, of, is).await?;
            if let Some(change) = subscription.poll(session).await? {
                live = live + change.asserted.len() - change.retracted.len();
            }
            let fresh = subjects(&branch, session, read("p/b", pick, "this", "this")?).await?;
            assert_eq!(fresh.len(), live, "{pick}, {of}");
        }
        assert_eq!(live, 1, "{pick}");
    }
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_answers_where_the_subject_and_the_value_agree() -> Result<()> {
                let (session, peer) = $session;
                agreeing_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_answers_a_select_of_the_attribute_itself() -> Result<()> {
                let (session, peer) = $session;
                attribute_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_compares_the_value_elected() -> Result<()> {
                let (session, peer) = $session;
                elected_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_commits_what_wakes_an_effect_naming_one_variable_twice() -> Result<()> {
                let (session, peer) = $session;
                effect_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_answers_a_subscription_as_a_fresh_read() -> Result<()> {
                let (session, peer) = $session;
                subscribed_scenario(&session, &peer).await
            }
        }
    };
}

cases!(volatile, test_session_with_peer().await);

/// A peer on the filesystem, and its session.
#[cfg(not(target_arch = "wasm32"))]
async fn on_files() -> Result<(
    Peer<dialog_storage::NativeTempSpace, Session>,
    Peer<dialog_storage::NativeTempSpace>,
)> {
    use dialog_capability::Subject;
    use dialog_effects::storage::Location;
    use dialog_peer::helpers::{open_peer, test_owned, unique_name};
    use dialog_storage::provider::storage::Storage;

    let storage = test_owned(Storage::temp()).await;
    let peer = open_peer(storage, Location::profile(unique_name("repeated"))).await?;
    let session = peer
        .session(b"test")
        .space(peer.state())
        .allow(Subject::any())
        .await?;
    Ok((session, peer))
}

// Native only: the filesystem provider is the native one. In the browser a
// branch is kept in IndexedDB and OPFS, and the web run of the `volatile`
// cases pins the same scenarios there.
#[cfg(not(target_arch = "wasm32"))]
cases!(filesystem, on_files().await?);
