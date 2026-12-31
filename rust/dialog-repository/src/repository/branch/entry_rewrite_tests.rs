//! A rule that concludes an entry of a keyed collection and reads that entry
//! goes round its own cell, however it names what it reads: what it concludes
//! takes the place of the value it read, and the rule is not set aside.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use serde_json::{Value as Json, json};

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn named(the: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "one" },
        "where": { "of": var("e"), "is": var(is) }
    })
}

/// How a rule names the entry `c` of `k.d` it reads.
#[derive(Clone, Copy, Debug)]
enum Named {
    Collection,
    Attribute,
    Concept,
}

impl Named {
    fn read(self, is: &str) -> Json {
        match self {
            Named::Attribute => named("k.d/c", is),
            Named::Concept => json!({
                "assert": { "with": { "v": { "the": "k.d/c", "cardinality": "one" } } },
                "where": { "this": var("e"), "v": var(is) }
            }),
            Named::Collection => json!({
                "assert": { "with": { "v": {
                    "the": { "domain": "k.d", "keyed": "dictionary" }, "cardinality": "one"
                } } },
                "where": { "this": var("e"), "v": { "the": { "text:": "c" }, "is": var(is) } }
            }),
        }
    }
}

fn below(of: &str, limit: u32) -> Json {
    json!({ "assert": "<", "where": { "of": var(of), "with": limit } })
}

fn next(of: &str, is: &str) -> Json {
    json!({
        "assert": "math/sum",
        "where": { "of": var(of), "with": { "natural:": 1 }, "is": var(is) }
    })
}

/// The entry `c` of `k.d` is `is`, where `when`.
fn entering(is: &str, when: Vec<Json>) -> Result<DeductiveRule> {
    let rule = json!({
        "deduce": [{
            "attribute": {
                "the": { "domain": "k.d", "keyed": "dictionary" }, "cardinality": "one"
            },
            "of": var("e"), "is": var(is), "key": "c"
        }],
        "when": when
    });
    Ok(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?)
}

/// What `read` binds `v` to.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    read: Json,
) -> Result<Vec<Value>> {
    let premise = Premise::Assert(serde_json::from_value::<Proposition>(read)?);
    let query = PremiseQuery::new(vec![premise], ["e", "v"])?;
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| row.get("v").cloned())
        .collect())
}

/// Counts the entry up to three from `x/n`, however the step names the entry and
/// however it is read, the rules committed here or come from a peer. No rule is
/// set aside.
async fn counts_up<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let spellings = [Named::Collection, Named::Attribute, Named::Concept];
    for step in spellings {
        for here in [true, false] {
            let repo = test_repo(session, peer).await;
            let branch = repo.branch("main").open().perform(session).await?;
            let one = AttributeStatement {
                the: Relation::from("x/n".parse::<CorpusRelation>()?),
                of: "person:alice".parse()?,
                is: Value::UnsignedInt(1),
                cardinality: Some(Cardinality::One),
            };
            let mut transaction = branch.transaction().assert(one);
            let rules = [
                entering("v", vec![named("x/n", "v")])?,
                entering("n", vec![step.read("m"), below("m", 3), next("m", "n")])?,
            ];
            if here {
                transaction = transaction.assert(&rules[0]).assert(&rules[1]);
            }
            transaction.commit().publish().perform(session).await?;
            if !here {
                let mut changes = Changes::new();
                rules.iter().for_each(|rule| rule.assert(&mut changes));
                arrive(&branch, session, changes).await?;
                branch.refresh(session).await?;
            }
            for read in spellings {
                assert_eq!(
                    answers(&branch, session, read.read("v")).await?,
                    [Value::UnsignedInt(3)],
                    "stepped by {step:?}, read by {read:?}, here {here}"
                );
            }
            assert_eq!(
                answers(&branch, session, named("dialog.rule/error", "v")).await?,
                [],
                "stepped by {step:?}, here {here}"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_counts_an_entry_up_however_its_step_names_it() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    counts_up(&session, &peer).await
}

/// As [`it_counts_an_entry_up_however_its_step_names_it`], on the filesystem.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_counts_an_entry_up_however_its_step_names_it_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    counts_up(&session, &peer).await
}
