//! A relation derived on a cycle of rules and read there in several ways,
//! by type or by cardinality: each read answers as it does where no rule is
//! on a cycle, and what a rule concludes does not depend on who asks
//! (#1824). Asked anew and by a subscription after each commit, on the
//! volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::{Result, ensure};
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, Subscription};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn typed(name: &str, kind: &str) -> Json {
    json!({ "?": { "name": name, "type": { "type": { kind: {} } } } })
}

/// The one value of `the` of `of`.
fn one(the: &str, of: &str, is: Json) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "one" },
        "where": { "of": var(of), "is": is }
    })
}

/// `the` of `?e` is `?v`, `when`.
fn rule(the: &str, cardinality: &str, when: Vec<Json>) -> Result<DeductiveRule> {
    let rule = json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": cardinality },
            "of": var("e"),
            "is": var("v")
        }],
        "when": when
    });
    Ok(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?)
}

/// A field that reads `the`, of `kind` where one is given.
fn field(the: &str, cardinality: &str, kind: Option<&str>) -> Json {
    let mut field = json!({ "the": the, "cardinality": cardinality });
    if let Some(kind) = kind {
        field["as"] = json!(kind);
    }
    field
}

fn premise(read: Json) -> Result<Premise> {
    Ok(Premise::Assert(serde_json::from_value::<Proposition>(
        read,
    )?))
}

fn fact(the: &str, of: &str, is: Value, cardinality: Cardinality) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse::<Entity>()?,
        is,
        cardinality: Some(cardinality),
    })
}

fn number(number: u32) -> Value {
    Value::UnsignedInt(number.into())
}

fn text(text: &str) -> Value {
    Value::String(text.into())
}

fn named(value: Option<&Value>) -> String {
    match value {
        Some(Value::UnsignedInt(number)) => number.to_string(),
        Some(Value::SignedInt(number)) => number.to_string(),
        Some(Value::String(text)) => text.clone(),
        Some(Value::Entity(entity)) => entity.to_string(),
        value => format!("{value:?}"),
    }
}

/// A question, asked anew and by a subscription.
struct Asked {
    query: PremiseQuery,
    names: Vec<&'static str>,
    live: Subscription<PremiseQuery>,
    held: BTreeSet<String>,
}

impl Asked {
    fn new(branch: &Branch, read: Json, names: &[&'static str]) -> Result<Self> {
        let query = PremiseQuery::new(vec![premise(read)?], names.iter().copied())?;
        Ok(Self {
            live: branch.subscribe(query.clone()),
            query,
            names: names.to_vec(),
            held: BTreeSet::new(),
        })
    }

    fn spelled(&self, rows: &[PremiseRow]) -> BTreeSet<String> {
        rows.iter()
            .map(|row| {
                let values: Vec<String> = self.names.iter().map(|it| named(row.get(it))).collect();
                values.join(" ")
            })
            .collect()
    }

    /// The rows anew, which the subscription holds as well.
    async fn rows<S: PeerSpace>(
        &mut self,
        branch: &Branch,
        session: &Peer<S, Session>,
    ) -> Result<BTreeSet<String>> {
        let rows = branch
            .query()
            .select(self.query.clone())
            .perform(session)
            .try_vec()
            .await?;
        let fresh = self.spelled(&rows);
        if let Some(change) = self.live.poll(session).await? {
            for gone in self.spelled(&change.retracted) {
                self.held.remove(&gone);
            }
            let asserted = self.spelled(&change.asserted);
            self.held.extend(asserted);
        }
        ensure!(self.held == fresh, "live {:?}, anew {fresh:?}", self.held);
        Ok(fresh)
    }
}

async fn open<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rule: Option<&DeductiveRule>,
) -> Result<Branch> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    if let Some(rule) = rule {
        let transaction = branch.transaction().assert(rule);
        transaction.commit().publish().perform(session).await?;
    }
    Ok(branch)
}

async fn write<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    facts: Vec<AttributeStatement>,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for fact in facts {
        transaction = transaction.assert(fact);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

/// How a field reads `r/d`: its cardinality and its type.
type Way = (&'static str, Option<&'static str>);

/// A concept of two fields over `r/d`, on a cycle through a rule that
/// concludes nothing new, answers as it does with no rule.
async fn a_concept_reads_each_way<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let ways: [(Way, Way); 4] = [
        (("many", None), ("one", None)),
        (("many", None), ("many", Some("text:"))),
        (("one", None), ("one", Some("natural:"))),
        (("many", None), ("one", Some("text:"))),
    ];
    let writes = [
        vec![number(10), number(12)],
        vec![number(12), number(10)],
        vec![number(10), text("old"), number(12), text("new")],
        vec![text("old"), number(10), text("new"), number(12)],
    ];
    let mut wrong = Vec::new();
    let mut met = 0;
    for (one_way, other) in ways {
        for (a, b) in [(one_way, other), (other, one_way)] {
            let concept = json!({ "with": {
                "a": field("r/d", a.0, a.1), "b": field("r/d", b.0, b.1)
            } });
            let read = |this: &str, a: &str, b: &str| {
                json!({
                    "assert": concept,
                    "where": { "this": var(this), "a": var(a), "b": var(b) }
                })
            };
            let next = one("r/next", "e", typed("x", "entity"));
            let rules = [
                rule("r/d", "many", vec![read("e", "v", "w")])?,
                rule("r/d", "many", vec![next, read("x", "v", "w")])?,
            ];
            for values in &writes {
                let plain = open(session, peer, None).await?;
                let mut expected = Asked::new(&plain, read("e", "p", "q"), &["p", "q"])?;
                let mut asked = Vec::new();
                for rule in &rules {
                    let branch = open(session, peer, Some(rule)).await?;
                    let question = Asked::new(&branch, read("e", "p", "q"), &["p", "q"])?;
                    asked.push((branch, question));
                }
                for (step, value) in values.iter().enumerate() {
                    let written = || fact("r/d", "t:p", value.clone(), Cardinality::Many);
                    write(&plain, session, vec![written()?]).await?;
                    let expected = expected.rows(&plain, session).await?;
                    met += expected.len();
                    for (at, (branch, question)) in asked.iter_mut().enumerate() {
                        write(branch, session, vec![written()?]).await?;
                        match question.rows(branch, session).await {
                            Ok(rows) if rows == expected => {}
                            rows => wrong.push(format!(
                                "{a:?} {b:?}, {values:?} at {step}, rule {at}: {rows:?}, not \
                                 {expected:?}"
                            )),
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
    assert!(met > 0);
    Ok(())
}

/// A rule on a cycle that reads one value of the relation it concludes, by a
/// type or by none, concludes what the same rule off the cycle does; and what
/// a question reads of it is of its own type, and no more.
async fn a_rule_reads_its_own_way<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let mut wrong = Vec::new();
    let one_value = |of: &str, is: Value| fact("k/e", of, is, Cardinality::One);
    for (reads, first, second, concluded) in [
        (Some("uint"), number(1), text("x"), "1"),
        (Some("text"), text("x"), number(1), "x"),
        (Some("uint"), text("x"), number(1), "1"),
        (None, number(1), text("x"), "x"),
        (None, text("x"), number(1), "1"),
    ] {
        for head in ["k/e", "k/z"] {
            let is = reads.map_or_else(|| var("v"), |kind| typed("v", kind));
            let up = one("k/up", "e", typed("y", "entity"));
            let rule = rule(head, "one", vec![up, one("k/e", "y", is)])?;
            let branch = open(session, peer, Some(&rule)).await?;
            let mut asked = Vec::new();
            for (kind, of) in [(None, "1 x"), (Some("natural:"), "1"), (Some("text:"), "x")] {
                let read = json!({
                    "assert": { "with": { "v": field(head, "one", kind) } },
                    "where": { "this": var("e"), "v": var("v") }
                });
                asked.push((kind, of, Asked::new(&branch, read, &["e", "v"])?));
            }
            let up =
                |of: &str, to: &str| fact("k/up", of, Value::Entity(to.parse()?), Cardinality::One);
            let steps = [
                vec![
                    up("t:3", "t:2")?,
                    up("t:2", "t:1")?,
                    one_value("t:1", first.clone())?,
                ],
                vec![one_value("t:1", second.clone())?],
            ];
            for facts in steps {
                write(&branch, session, facts).await?;
                for (_, _, question) in &mut asked {
                    question.rows(&branch, session).await?;
                }
            }
            for (kind, of, question) in &mut asked {
                let rows = question.rows(&branch, session).await?;
                let holds = of.split(' ').any(|value| value == concluded);
                for thing in ["t:2", "t:3"] {
                    // Off the cycle nothing is concluded of the next one.
                    let given = holds && (thing == "t:2" || head == "k/e");
                    let found: Vec<&String> =
                        rows.iter().filter(|row| row.starts_with(thing)).collect();
                    let expected: Vec<String> = given
                        .then(|| format!("{thing} {concluded}"))
                        .into_iter()
                        .collect();
                    if found != expected.iter().collect::<Vec<_>>() {
                        wrong.push(format!(
                            "read as {reads:?}, {first:?} then {second:?}, into {head}, asked as \
                             {kind:?}: {found:?}, not {expected:?}"
                        ));
                    }
                }
                // What is stored is read by each type, on a cycle too.
                if head == "k/e" {
                    let stored = match kind {
                        None => named(Some(&second)),
                        Some(_) => of.to_string(),
                    };
                    if !rows.contains(&format!("t:1 {stored}")) {
                        wrong.push(format!(
                            "{reads:?} asked as {kind:?}: no `t:1 {stored}` in {rows:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

/// [`a_concept_reads_each_way`] on the volatile provider, on every target.
#[dialog_common::test]
async fn it_reads_each_field_its_own_way_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    a_concept_reads_each_way(&session, &peer).await
}

/// [`a_concept_reads_each_way`] on the filesystem provider. A wasm build has
/// no filesystem: there
/// `it_reads_each_field_its_own_way_on_a_volatile_branch` runs the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_each_field_its_own_way_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    a_concept_reads_each_way(&session, &peer).await
}

/// [`a_rule_reads_its_own_way`] on the volatile provider, on every target.
#[dialog_common::test]
async fn it_concludes_by_what_the_rule_reads_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    a_rule_reads_its_own_way(&session, &peer).await
}

/// [`a_rule_reads_its_own_way`] on the filesystem provider. A wasm build has
/// no filesystem: there
/// `it_concludes_by_what_the_rule_reads_on_a_volatile_branch` runs the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_concludes_by_what_the_rule_reads_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    a_rule_reads_its_own_way(&session, &peer).await
}
