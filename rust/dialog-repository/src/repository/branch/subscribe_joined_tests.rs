//! Live queries of a relation that a rule derives by reading other entities
//! than the one its row is about, pinned as tests.
//!
//! The label of a document is the title of the one it links to. A changed
//! title then moves the labels of others, and no fact of theirs changed. The
//! same is asked in each of the ways a host asks it: as the relation, of every
//! document and of one, as a concept, and as a `select` of one premise. After
//! every change the rows each has kept are those a new subscription reads. On
//! the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result, bail};
use dialog_common::ConditionalSync;
use dialog_corpus::{Entity, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::descriptor::{ConceptConclusion, ConceptDescriptor};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::{Application, PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, Cardinality, Claim, Conclusion, DeductiveRule, Parameters, Relation, Term, the,
};
use serde_json::{Value as Json, json};

use crate::helpers::test_repo;
use crate::{Branch, Download, Subscription};

/// How many documents link to the one whose title changes.
const LINKED: [usize; 2] = [1, 101];

/// The one `the` of an entity, as a concept's fields.
fn one(the: &str) -> Json {
    json!({ "with": { "value": { "the": the, "cardinality": "one" } } })
}

/// `row/label` is the `row/title` of what `row/link` names.
fn labels() -> Result<DeductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, this: &str, value: &str| {
        let terms = json!({ "this": var(this), "value": var(value) });
        json!({ "assert": one(the), "where": terms })
    };
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": one("row/label"),
        "when": [read("row/link", "this", "to"), read("row/title", "to", "value")]
    }))?;
    Ok(rule.compile()?)
}

/// The label of `of`, as an attribute query.
fn relation(of: Term<Entity>) -> Result<AttributeQuery> {
    Ok(AttributeQuery::new(
        Term::from("row/label".parse::<Relation>()?),
        of,
        Term::<Any>::var("value"),
        Term::blank(),
        Some(Cardinality::One),
    ))
}

/// Every label, as a concept.
fn concept() -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(one("row/label"))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok(ConceptQuery { predicate, terms })
}

/// A row's document and its label.
type Row = (Entity, String);

fn text(value: &Value) -> Result<String> {
    match value {
        Value::String(text) => Ok(text.clone()),
        other => bail!("a label is a text, not {other:?}"),
    }
}

/// What the rows of a query say.
trait Says: Conclusion {
    fn says(&self) -> Result<Row>;
}

impl Says for Claim {
    fn says(&self) -> Result<Row> {
        Ok((self.of().clone(), text(self.is())?))
    }
}

impl Says for ConceptConclusion {
    fn says(&self) -> Result<Row> {
        Ok((self.this().clone(), self.get("value")?))
    }
}

impl Says for PremiseRow {
    fn says(&self) -> Result<Row> {
        let value = self.get("value").context("the premise binds its value")?;
        Ok((self.this().clone(), text(value)?))
    }
}

/// A live query and the rows its deltas add up to.
struct Live<Q: Application> {
    query: Q,
    subscription: Subscription<Q>,
    rows: Vec<Row>,
}

impl<Q> Live<Q>
where
    Q: Application + ConditionalSync,
    Q::Conclusion: Says + PartialEq + Clone + ConditionalSync,
{
    fn of(branch: &Branch, query: Q) -> Self {
        Self {
            subscription: branch.subscribe(query.clone()),
            query,
            rows: Vec::new(),
        }
    }

    /// Poll, and hold the rows kept against those of a new subscription.
    /// Answers how many rows were added and how many were taken back.
    async fn agrees<S: PeerSpace>(
        &mut self,
        branch: &Branch,
        session: &Peer<S, Session>,
        after: &str,
    ) -> Result<(usize, usize)> {
        let mut moved = (0, 0);
        if let Some(delta) = self.subscription.poll(session).await? {
            moved = (delta.asserted.len(), delta.retracted.len());
            for row in &delta.retracted {
                let gone = row.says()?;
                let at = self.rows.iter().position(|row| *row == gone);
                self.rows.remove(at.context("a row taken back was held")?);
            }
            for row in &delta.asserted {
                self.rows.push(row.says()?);
            }
        }
        let mut anew = branch.subscribe(self.query.clone());
        let read = anew.poll(session).await?.context("a first poll reads")?;
        let mut read: Vec<Row> = read
            .asserted
            .iter()
            .map(Says::says)
            .collect::<Result<_>>()?;
        read.sort();
        self.rows.sort();
        assert_eq!(self.rows, read, "after {after}");
        Ok(moved)
    }
}

/// Each way to ask follows every change it pulls to a title that `linked`
/// documents link to, and to a link.
async fn follows<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    linked: usize,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let branch = repo.branch("device").open().perform(session).await?;
    branch.set_upstream(&main).perform(session).await?;
    let entity = |name: &str| format!("doc:{name}").parse::<Entity>();
    let (target, elsewhere) = (entity("target")?, entity("elsewhere")?);
    let title = |of: &Entity, is: &str| the!("row/title").of(of.clone()).is(is.to_string());
    let link = |of: &Entity, to: &Entity| the!("row/link").of(of.clone()).is(to.clone());
    let documents = (0..linked)
        .map(|nth| entity(&format!("linked-{nth:03}")))
        .collect::<Result<Vec<_>, _>>()?;
    let first = &documents[0];
    let apart = entity("apart")?;
    let mut filled = main
        .transaction()
        .assert(labels()?)
        .assert(title(&target, "first"))
        .assert(title(&elsewhere, "still"))
        .assert(link(&apart, &elsewhere));
    for document in &documents {
        filled = filled.assert(link(document, &target));
    }
    filled.commit().publish().perform(session).await?;
    branch
        .pull(Download::MinimalRanges)
        .perform(session)
        .await?;

    let of = |entity: &Entity| Term::Constant(Value::Entity(entity.clone()));
    let select = PremiseQuery::new(vec![relation(Term::var("this"))?.into()], ["this", "value"])?;
    let mut all = Live::of(&branch, relation(Term::var("this"))?);
    // What the query calls the document is the host's to choose, and `this`
    // is only the name most give it.
    let mut named = Live::of(&branch, relation(Term::var("document"))?);
    let mut single = Live::of(&branch, relation(of(first))?);
    let mut other = Live::of(&branch, relation(of(&apart))?);
    let mut concept = Live::of(&branch, concept()?);
    let mut select = Live::of(&branch, select.this("this")?);

    // A title written over another leaves the first one beneath it.
    let steps: [(&str, usize, usize); 7] = [
        ("nothing", 0, 0),
        ("another title", linked, linked),
        ("the title taken back", linked, linked),
        ("no title", 0, linked),
        ("a title again", linked, 0),
        ("a link to another", 1, 1),
        ("the link taken back", 1, 1),
    ];
    for (nth, (after, added, taken)) in steps.into_iter().enumerate() {
        let change = main.transaction();
        let change = match nth {
            0 => None,
            1 => Some(change.assert(title(&target, "second"))),
            2 => Some(change.retract(title(&target, "second"))),
            3 => Some(change.retract(title(&target, "first"))),
            4 => Some(change.assert(title(&target, "third"))),
            5 => Some(change.assert(link(first, &elsewhere))),
            _ => Some(change.retract(link(first, &elsewhere))),
        };
        if let Some(change) = change {
            change.commit().publish().perform(session).await?;
            branch
                .pull(Download::MinimalRanges)
                .perform(session)
                .await?;
        }
        let moved = [
            all.agrees(&branch, session, after).await?,
            named.agrees(&branch, session, after).await?,
            concept.agrees(&branch, session, after).await?,
            select.agrees(&branch, session, after).await?,
        ];
        let its = single.agrees(&branch, session, after).await?;
        let apart = other.agrees(&branch, session, after).await?;
        if nth == 0 {
            assert_eq!(moved, [(linked + 1, 0); 4]);
        } else {
            assert_eq!(moved, [(added, taken); 4], "after {after}");
            assert_eq!(its, (added.min(1), taken.min(1)), "after {after}");
            assert_eq!(apart, (0, 0), "after {after}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_follows_a_row_derived_of_another_entity_on_a_volatile_branch() -> Result<()> {
    for linked in LINKED {
        let (session, peer) = test_session_with_peer().await;
        follows(&session, &peer, linked).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is. The web run of
/// `it_follows_a_row_derived_of_another_entity_on_a_volatile_branch` pins the
/// same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_a_row_derived_of_another_entity_on_a_filesystem_branch() -> Result<()> {
    use crate::helpers::filesystem_session_with_peer;

    for linked in LINKED {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        follows(&session, &peer, linked).await?;
    }
    Ok(())
}
