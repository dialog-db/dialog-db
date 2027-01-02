//! A read naming a claim's cause answers for the claims with that cause and
//! no other (#1322): the cause a constant or a variable another premise
//! binds, the relation a constant or a variable, the read a premise or the
//! only one under `unless`, one-valued or many-valued, of a stored claim or
//! one of the session, asked as a query or by a rule. No definition says a
//! rule that reads a cause, so it is laid over the read, and no branch holds
//! it. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Negation, Premise, Proposition, Relation,
};
use serde_json::{Value as Json, json};

use super::unsaid::{assert_never_held, laying};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, session_layer};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A read of `the` of `?x`.
fn read(the: Json, cardinality: &str, is: Json) -> Json {
    json!({
        "assert": { "the": the, "cardinality": cardinality },
        "where": { "of": var("x"), "is": is }
    })
}

fn named(the: &str) -> Json {
    json!({ "symbol:": the })
}

fn premise(json: &Json) -> Result<Proposition> {
    Ok(serde_json::from_value(json.clone())?)
}

/// Commits what each thing holds: a text whose cause is read, a mark every
/// read starts from, and two causes, the one a first claim has (32 zero
/// bytes) and another.
async fn put<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    of: &str,
    in_session: bool,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for (the, is) in [
        ("x/text", Value::String("v".into())),
        ("x/on", Value::Boolean(true)),
        ("x/first", Value::Bytes(vec![0; 32])),
        ("x/other", Value::Bytes(vec![1; 32])),
    ] {
        let fact = AttributeStatement {
            the: Relation::from(the.parse::<CorpusRelation>()?),
            of: of.parse::<Entity>()?,
            is,
            cardinality: Some(Cardinality::Many),
        };
        transaction = match in_session {
            true => transaction.assert(fact.at(session_layer())),
            false => transaction.assert(fact),
        };
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

/// The things `rows` name.
fn things(rows: &[PremiseRow]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| match row.get("x") {
            Some(Value::Entity(entity)) => Some(entity.to_string()),
            _ => None,
        })
        .collect()
}

/// One way to read a cause, and whether the claim read has it.
struct Case {
    in_session: bool,
    cardinality: &'static str,
    relation: Json,
    negated: bool,
    /// The relation whose value is the cause, where a premise binds it.
    bound: Option<&'static str>,
    cause: Json,
    matches: bool,
    by_rule: bool,
}

impl Case {
    /// Every case.
    fn all() -> Vec<Self> {
        let mut cases = Vec::new();
        for at in 0..128u8 {
            let is = |bit: u8| at & (1 << bit) != 0;
            let (matches, bound) = (is(0), is(1));
            cases.push(Case {
                in_session: is(2),
                cardinality: if is(3) { "many" } else { "one" },
                relation: if is(4) { named("x/text") } else { var("r") },
                negated: is(5),
                bound: bound.then_some(if matches { "x/first" } else { "x/other" }),
                cause: match bound {
                    true => var("c"),
                    false => json!({ "bytes:": vec![u8::from(!matches); 32] }),
                },
                matches,
                by_rule: is(6),
            });
        }
        cases
    }

    /// The premises before the read of the cause.
    fn given(&self) -> Vec<Json> {
        let mut given = vec![read(named("x/on"), "many", var("on"))];
        given.extend(self.bound.map(|the| read(named(the), "many", var("c"))));
        given
    }

    /// The read of the cause. Under `unless` it binds nothing: a relation
    /// variable is a blank, and the value tells the text from the others.
    fn read(&self) -> Json {
        let named = self.relation.get("symbol:").is_some();
        let (relation, is) = match (self.negated, named) {
            (false, _) => (self.relation.clone(), var("v")),
            (true, true) => (self.relation.clone(), json!({ "?": {} })),
            (true, false) => (json!({ "?": {} }), json!({ "text:": "v" })),
        };
        let mut read = read(relation, self.cardinality, is);
        read["where"]["cause"] = self.cause.clone();
        read
    }

    /// The query of the things the premises answer, or of what a rule of them
    /// concludes, and that rule: one that a read lays, as no definition says a
    /// rule that reads a cause.
    fn query(&self) -> Result<(PremiseQuery, Option<DeductiveRule>)> {
        let mut premises = self.given();
        if !self.negated {
            premises.push(self.read());
        }
        if !self.by_rule {
            let mut asked = premises
                .iter()
                .map(|each| Ok(Premise::Assert(premise(each)?)))
                .collect::<Result<Vec<_>>>()?;
            if self.negated {
                asked.push(Premise::Unless(Negation::not(premise(&self.read())?)));
            }
            return Ok((PremiseQuery::new(asked, ["x"])?, None));
        }
        let mut rule = json!({
            "deduce": [{
                "attribute": { "the": "log/x", "cardinality": "many" },
                "of": var("x"),
                "is": var("on")
            }],
            "when": premises
        });
        if self.negated {
            rule["unless"] = json!([self.read()]);
        }
        let rule = serde_json::from_value::<DeduceDescriptor>(rule)?.compile_unstored()?;
        let concluded = premise(&read(named("log/x"), "many", var("on")))?;
        let query = PremiseQuery::new(vec![Premise::Assert(concluded)], ["x"])?;
        Ok((query, Some(rule)))
    }

    /// What goes wrong in this case: the query asked of the branch, of a
    /// stack and by a subscription, before and after a second thing is
    /// written.
    async fn wrong<S: PeerSpace>(
        &self,
        session: &Peer<S, Session>,
        peer: &Peer<S>,
    ) -> Result<Vec<String>> {
        let expected = |of: &[&str]| -> BTreeSet<String> {
            of.iter()
                .filter(|_| self.matches != self.negated)
                .map(|name| name.to_string())
                .collect()
        };
        let mut wrong = Vec::new();
        let mut check = |by: &str, found: &BTreeSet<String>, of: &[&str]| {
            if *found != expected(of) {
                wrong.push(format!("{by}: {found:?}"));
            }
        };
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        put(&branch, session, "t:1", self.in_session).await?;
        let (query, laid) = self.query()?;
        if let Some(rule) = &laid {
            assert_never_held(&branch, session, rule).await?;
        }

        let live = branch.subscribe(query.clone());
        let mut live = laid.iter().fold(live, |live, rule| live.with(rule));
        let mut held = BTreeSet::new();
        if let Some(change) = live.poll(session).await? {
            held.extend(things(&change.asserted));
        }
        check("a subscription", &held, &["t:1"]);
        let rows = laying(branch.query(), &laid)
            .select(query.clone())
            .perform(session)
            .try_vec()
            .await?;
        check("the branch", &things(&rows), &["t:1"]);
        let stack = branch.stack().perform(session).await?;
        let rows = laying(stack.query(), &laid)
            .select(query.clone())
            .perform(session)
            .try_vec()
            .await?;
        check("a stack", &things(&rows), &["t:1"]);

        put(&branch, session, "t:2", self.in_session).await?;
        if let Some(change) = live.poll(session).await? {
            for gone in things(&change.retracted) {
                held.remove(&gone);
            }
            held.extend(things(&change.asserted));
        }
        check("a subscription after a commit", &held, &["t:1", "t:2"]);
        let rows = laying(branch.query(), &laid)
            .select(query)
            .perform(session)
            .try_vec()
            .await?;
        check("the branch after a commit", &things(&rows), &["t:1", "t:2"]);
        Ok(wrong)
    }
}

async fn reads_by_cause<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let mut wrong = Vec::new();
    for case in Case::all() {
        for each in case.wrong(session, peer).await? {
            wrong.push(format!(
                "session {}, {}, of {}, cause {}, unless {}, rule {}: {each}",
                case.in_session,
                case.cardinality,
                case.relation,
                case.bound.unwrap_or("a constant"),
                case.negated,
                case.by_rule
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_claim_by_its_cause_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    reads_by_cause(&session, &peer).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_reads_a_claim_by_its_cause_on_a_volatile_branch` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_claim_by_its_cause_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    reads_by_cause(&session, &peer).await
}
