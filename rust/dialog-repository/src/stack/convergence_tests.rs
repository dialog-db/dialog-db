//! Replicas that write the same durable layer apart converge on it as
//! they converge on the primary: whatever order they sync in, two at a
//! time or all at once, every replica ends with the layer at one
//! revision, the same tree, and every single-valued cell electing the
//! value the cardinality-one election picks of the claims written, by
//! edition, then the tie-break, never the value of whoever merged last.
//!
//! Each replica is a branch of one repository with a mailbox: a branch
//! that pulls from the replica. A replica pulls from every other
//! replica's mailbox, and the mailboxes are brought up to date only
//! after a step. So in a step where every replica syncs, each pulls what
//! the others held before the step, and none sees another's merge: the
//! symmetric exchange of replicas that pull each other at once.
//!
//! [`it_converges_the_primary_in_every_sync_order`] states what the
//! primary does with the same writes: the oracle the durable layer is
//! held to.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::history::Version;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, Term};
use std::fmt::{self, Display, Formatter};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::stack::durable::{claims, standing};
use crate::{Branch, Download, LayerDeclaration, LayerType, Stack, TreeReference, erased};

/// One step of a sync order: one replica syncs, or every replica syncs
/// against what the others held before the step. The mailboxes catch up
/// after the step.
#[derive(Clone, Copy, Debug)]
enum Step {
    One(usize),
    All,
}

/// The sync orders run for `replicas` replicas, each named.
fn orders(replicas: usize) -> Vec<(&'static str, Vec<Step>)> {
    use Step::{All, One};
    match replicas {
        2 => vec![
            ("a, b, a", vec![One(0), One(1), One(0)]),
            ("b, a, b", vec![One(1), One(0), One(1)]),
            ("a and b at once, four rounds", vec![All, All, All, All]),
            (
                "a, then a and b at once, three rounds",
                vec![One(0), All, All, All],
            ),
        ],
        _ => vec![
            (
                "a, b, c, a, b",
                vec![One(0), One(1), One(2), One(0), One(1)],
            ),
            (
                "c, b, a, c, b",
                vec![One(2), One(1), One(0), One(2), One(1)],
            ),
            ("all at once, five rounds", vec![All, All, All, All, All]),
            (
                "b, then all at once, four rounds",
                vec![One(1), All, All, All, All],
            ),
        ],
    }
}

/// The replica names, by index.
const NAMES: [&str; 3] = ["a", "b", "c"];

/// The single-valued cell every replica writes once: the claims tie on
/// edition, so the tie-break decides.
fn shared() -> Entity {
    "doc:shared".parse().unwrap()
}

/// The single-valued cell every replica writes once and the first
/// writes again: its second claim stands at the greatest edition, so it
/// is elected whoever merges last.
fn later() -> Entity {
    "doc:later".parse().unwrap()
}

fn notes() -> Entity {
    "memory:notes".parse().unwrap()
}

fn headline_attr() -> Relation {
    "doc/headline".parse().unwrap()
}

/// `doc/headline` of `doc` as `text`, under `last`, in `at` (the
/// primary when `None`).
fn headline(doc: &Entity, text: &str, at: Option<&Entity>) -> Changes {
    written(
        AttributeStatement {
            the: QueryRelation::from(headline_attr()),
            of: doc.clone(),
            is: Value::String(text.to_string()),
            cardinality: Some(Cardinality::One),
        },
        at,
    )
}

/// `statement`, written into `at` (the primary when `None`).
fn written(statement: AttributeStatement, at: Option<&Entity>) -> Changes {
    let mut changes = Changes::new();
    match at {
        Some(at) => statement.at(at.clone()).assert(&mut changes),
        None => statement.assert(&mut changes),
    }
    changes
}

/// `doc/note` of `doc:<name>` as `from <name>`, in `at`.
fn note(name: &str, at: Option<&Entity>) -> Changes {
    written(noted(name), at)
}

/// The retraction of [`note`].
fn unnoted(name: &str, at: Option<&Entity>) -> Changes {
    let mut changes = Changes::new();
    match at {
        Some(at) => noted(name).at(at.clone()).retract(&mut changes),
        None => noted(name).retract(&mut changes),
    }
    changes
}

fn noted(name: &str) -> AttributeStatement {
    AttributeStatement {
        the: QueryRelation::from("doc/note".parse::<Relation>().unwrap()),
        of: format!("doc:{name}").parse().unwrap(),
        is: Value::String(format!("from {name}")),
        cardinality: Some(Cardinality::Many),
    }
}

/// The claims of `doc/headline` on `doc` that `tree` holds, each with
/// the versions that wrote it, sorted.
async fn held<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    tree: &TreeReference,
    doc: &Entity,
) -> Result<Vec<(Value, Vec<Version>)>> {
    let mut held: Vec<(Value, Vec<Version>)> = claims(
        &branch.archive(),
        tree,
        &headline_attr(),
        Some(doc),
        erased(operator),
    )
    .await?
    .into_iter()
    .map(|(_, value, versions)| (value, versions))
    .collect();
    held.sort_by_key(|(value, _)| format!("{value:?}"));
    Ok(held)
}

/// The value the cardinality-one election picks of `claims`: the one
/// standing greatest, by edition and then the tie-break.
fn elect(claims: &[(Value, Vec<Version>)]) -> Option<String> {
    claims
        .iter()
        .max_by_key(|(_, versions)| standing(versions))
        .map(|(value, _)| format!("{value:?}"))
}

/// The `doc/headline` of `doc` a read under `last` returns, through a
/// query that `layer` narrows (`None`: the branch's own read).
fn headline_query(doc: &Entity, layer: Option<&Entity>) -> AttributeQuery {
    let query = AttributeQuery::new(
        Term::from(QueryRelation::from(headline_attr())),
        Term::from(doc.clone()),
        Term::var("v"),
        Term::blank(),
        Some(Cardinality::One),
    );
    match layer {
        Some(layer) => query.with_layer(Term::Constant(Value::Entity(layer.clone()))),
        None => query,
    }
}

/// The `doc/note` values a read finds, sorted, narrowed to `layer`.
fn notes_query(layer: Option<&Entity>) -> AttributeQuery {
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from("doc/note".parse::<Relation>().unwrap()))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    );
    match layer {
        Some(layer) => query.with_layer(Term::Constant(Value::Entity(layer.clone()))),
        None => query,
    }
}

fn rendered(claims: &[dialog_query::Claim]) -> Vec<String> {
    let mut rows: Vec<String> = claims
        .iter()
        .map(|claim| format!("{:?}", claim.is))
        .collect();
    rows.sort();
    rows
}

/// What one replica reads: its `doc:shared` and `doc:later` headlines,
/// and its notes.
#[derive(Debug, Clone, PartialEq)]
struct Reads {
    shared: Vec<String>,
    later: Vec<String>,
    notes: Vec<String>,
}

/// Where the replicas write: the primary, or the durable layer
/// `memory:notes` through a stack.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Target {
    Primary,
    Layer,
}

/// One replica: its branch, the stack on it when the writes go to the
/// layer, and its mailbox.
struct Replica {
    branch: Branch,
    stack: Option<Stack>,
    mail: Branch,
}

impl Replica {
    async fn sync<S: PeerSpace>(&self, operator: &Peer<S, Session>) -> Result<()> {
        match &self.stack {
            Some(stack) => {
                stack
                    .sync(Download::QueriedRanges)
                    .perform(operator)
                    .await?;
            }
            None => {
                self.branch
                    .pull(Download::QueriedRanges)
                    .perform(operator)
                    .await?;
            }
        }
        Ok(())
    }

    /// The tree the replica's cell is held in: the layer's tree, or the
    /// primary's.
    fn tree(&self) -> Option<TreeReference> {
        match &self.stack {
            Some(stack) => stack.pointed(&notes()).map(|revision| revision.tree),
            None => self.branch.revision().map(|revision| revision.tree),
        }
    }

    /// The revision the replica's cell is held at, by what names it.
    fn at(&self) -> Option<(Entity, TreeReference)> {
        let revision = match &self.stack {
            Some(stack) => stack.pointed(&notes()),
            None => self.branch.revision(),
        };
        revision.map(|revision| (revision.entity(), revision.tree))
    }

    /// Commit `writes` in one dispatch, or one transaction of the
    /// primary.
    async fn write<S: PeerSpace>(
        &self,
        operator: &Peer<S, Session>,
        writes: Vec<Changes>,
    ) -> Result<()> {
        match &self.stack {
            Some(stack) => {
                let mut dispatch = stack.transaction();
                for changes in writes {
                    dispatch = dispatch.assert(changes);
                }
                dispatch.commit().publish().perform(operator).await?;
            }
            None => {
                let mut transaction = self.branch.transaction();
                for changes in writes {
                    transaction = transaction.assert(changes);
                }
                transaction.commit().publish().perform(operator).await?;
            }
        }
        Ok(())
    }

    async fn reads<S: PeerSpace>(&self, operator: &Peer<S, Session>) -> Result<Reads> {
        match &self.stack {
            Some(stack) => read_stack(stack, operator).await,
            None => {
                let select = |query: AttributeQuery| async move {
                    let claims: Vec<dialog_query::Claim> = self
                        .branch
                        .query()
                        .select(query)
                        .perform(operator)
                        .try_vec()
                        .await?;
                    anyhow::Ok(rendered(&claims))
                };
                Ok(Reads {
                    shared: select(headline_query(&shared(), None)).await?,
                    later: select(headline_query(&later(), None)).await?,
                    notes: select(notes_query(None)).await?,
                })
            }
        }
    }
}

async fn read_stack<S: PeerSpace>(stack: &Stack, operator: &Peer<S, Session>) -> Result<Reads> {
    let layer = notes();
    let select = |query: AttributeQuery| async move {
        let claims: Vec<dialog_query::Claim> = stack
            .query()
            .select(query)
            .perform(operator)
            .try_vec()
            .await?;
        anyhow::Ok(rendered(&claims))
    };
    Ok(Reads {
        shared: select(headline_query(&shared(), Some(&layer))).await?,
        later: select(headline_query(&later(), Some(&layer))).await?,
        notes: select(notes_query(Some(&layer))).await?,
    })
}

/// Bring every mailbox up to date with its replica.
async fn deliver<S: PeerSpace>(replicas: &[Replica], operator: &Peer<S, Session>) -> Result<()> {
    for replica in replicas {
        replica
            .mail
            .pull(Download::QueriedRanges)
            .perform(operator)
            .await?;
    }
    Ok(())
}

/// Run `order` for `count` replicas writing to `target`, and check that
/// every replica ends on one revision electing what the claims elect,
/// that a further round of every replica syncing at once changes
/// nothing, and that each replica opened afresh reads the same.
async fn converge<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    target: Target,
    count: usize,
    label: &str,
    order: &[Step],
) -> Result<Vec<String>> {
    let mut failures = Vec::new();
    let repo = test_repo(operator, peer).await;
    let layer = notes();
    let at = (target == Target::Layer).then_some(&layer);
    let mut replicas = Vec::new();
    for name in &NAMES[..count] {
        let branch = repo.branch(*name).open().perform(operator).await?;
        if target == Target::Layer {
            branch
                .transaction()
                .assert(LayerDeclaration::new(layer.clone(), LayerType::Branch))
                .commit()
                .publish()
                .perform(operator)
                .await?;
            branch.refresh(operator).await?;
        }
        let mail = repo
            .branch(format!("{name}-mail"))
            .open()
            .perform(operator)
            .await?;
        mail.pull_from(&branch).perform(operator).await?;
        replicas.push(Replica {
            branch,
            stack: None,
            mail,
        });
    }
    for (index, replica) in replicas.iter().enumerate() {
        for (other, theirs) in replicas.iter().enumerate() {
            if other != index {
                replica
                    .branch
                    .pull_from(&theirs.mail)
                    .perform(operator)
                    .await?;
            }
        }
    }
    if target == Target::Layer {
        for replica in &mut replicas {
            replica.stack = Some(replica.branch.stack().perform(operator).await?);
        }
    }

    // Every replica writes its note and both headlines; the first then
    // writes `doc:later` again. The claims each write leaves are kept:
    // they are what the election is held to.
    let mut written_shared = Vec::new();
    let mut written_later = Vec::new();
    for (index, replica) in replicas.iter().enumerate() {
        let name = NAMES[index];
        let writes: Vec<Vec<Changes>> = if index == 0 {
            vec![
                vec![headline(&shared(), name, at), headline(&later(), name, at)],
                vec![headline(&later(), &format!("{name}2"), at)],
            ]
        } else {
            vec![vec![
                headline(&shared(), name, at),
                headline(&later(), name, at),
            ]]
        };
        for (step, mut statements) in writes.into_iter().enumerate() {
            if step == 0 {
                statements.push(note(name, at));
            }
            replica.write(operator, statements).await?;
        }
        let tree = replica.tree().expect("the replica wrote");
        written_shared.extend(held(&replica.branch, operator, &tree, &shared()).await?);
        written_later.extend(held(&replica.branch, operator, &tree, &later()).await?);
    }
    written_shared.sort_by_key(|(value, _)| format!("{value:?}"));
    written_later.sort_by_key(|(value, _)| format!("{value:?}"));
    let expected_shared = elect(&written_shared);
    let expected_later = elect(&written_later);
    assert_eq!(
        expected_later.as_deref(),
        Some("String(\"a2\")"),
        "the second claim of `doc:later` stands greatest"
    );
    let mut expected_notes: Vec<String> = NAMES[..count]
        .iter()
        .map(|name| format!("String(\"from {name}\")"))
        .collect();
    expected_notes.sort();
    let expected = Reads {
        shared: expected_shared.into_iter().collect(),
        later: expected_later.into_iter().collect(),
        notes: expected_notes,
    };

    let context = Context {
        target,
        count,
        label,
        quiesces: !(target == Target::Primary && count == 3 && label.starts_with("all at once")),
    };
    deliver(&replicas, operator).await?;
    failures.extend(
        run(
            &replicas,
            operator,
            order,
            &context,
            "written apart",
            &expected,
        )
        .await?,
    );
    if target == Target::Layer || context.quiesces {
        for (index, replica) in replicas.iter().enumerate() {
            let stored = held(
                &replica.branch,
                operator,
                &replica.tree().expect("written"),
                &shared(),
            )
            .await?;
            if stored != written_shared {
                failures.push(format!(
                    "{context}: {} holds the claims {stored:?} of `doc:shared`, written {written_shared:?}",
                    NAMES[index]
                ));
            }
        }
    }

    // Then, each having seen every write, the first retracts the second's
    // note and writes `doc:shared` again, while the second writes
    // `doc:later` again: both new claims stand above every claim their
    // writers saw, and the retraction covers the note on every replica.
    let first = &replicas[0];
    let second = &replicas[1];
    first
        .write(
            operator,
            vec![unnoted(NAMES[1], at), headline(&shared(), "a3", at)],
        )
        .await?;
    second
        .write(operator, vec![headline(&later(), "b3", at)])
        .await?;
    let mut notes_after = expected.notes.clone();
    notes_after.retain(|note| note != &format!("String(\"from {}\")", NAMES[1]));
    let expected = Reads {
        shared: vec!["String(\"a3\")".to_string()],
        later: vec!["String(\"b3\")".to_string()],
        notes: notes_after,
    };
    deliver(&replicas, operator).await?;
    failures.extend(
        run(
            &replicas,
            operator,
            order,
            &context,
            "written again",
            &expected,
        )
        .await?,
    );

    // Each replica opened afresh reads as it did.
    for (index, replica) in replicas.iter().enumerate() {
        let name = NAMES[index];
        let branch = repo.branch(name).open().perform(operator).await?;
        let reads = match target {
            Target::Layer => {
                let cold = branch.stack().perform(operator).await?;
                read_stack(&cold, operator).await?
            }
            Target::Primary => {
                Replica {
                    branch,
                    stack: None,
                    mail: replica.mail.clone(),
                }
                .reads(operator)
                .await?
            }
        };
        if reads != expected {
            failures.push(format!(
                "{context}: {name} reopened reads {reads:?}, the claims elect {expected:?}"
            ));
        }
    }
    Ok(failures)
}

/// What a run of [`converge`] is: for the failures it reports.
struct Context<'a> {
    target: Target,
    count: usize,
    label: &'a str,
    /// Whether every replica's head stands still once they converge. A
    /// layer's always does. Three primaries that each pull the other two
    /// at once, round after round, elect alike but keep minting merges:
    /// a pull merges its upstreams one at a time, so each round each
    /// replica mints two merges, and the branch pull settles rival
    /// merges only one merge apart (`pull.rs` `rival_merges`).
    quiesces: bool,
}

impl Display for Context<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:?} {} replicas, {}",
            self.target, self.count, self.label
        )
    }
}

/// Run `order`, then check that every replica stands at one revision
/// reading `expected`, and that a further round of every replica
/// syncing at once moves none.
async fn run<S: PeerSpace>(
    replicas: &[Replica],
    operator: &Peer<S, Session>,
    order: &[Step],
    context: &Context<'_>,
    phase: &str,
    expected: &Reads,
) -> Result<Vec<String>> {
    let mut failures = Vec::new();
    for step in order {
        match step {
            Step::One(index) => replicas[*index].sync(operator).await?,
            Step::All => {
                for replica in replicas {
                    replica.sync(operator).await?;
                }
            }
        }
        deliver(replicas, operator).await?;
    }
    let at_end: Vec<_> = replicas.iter().map(Replica::at).collect();
    for (index, replica) in replicas.iter().enumerate() {
        let name = NAMES[index];
        if context.quiesces && at_end[index] != at_end[0] {
            failures.push(format!(
                "{context}, {phase}: {name} stands at {:?}, a at {:?}",
                at_end[index], at_end[0]
            ));
        }
        let reads = replica.reads(operator).await?;
        if &reads != expected {
            failures.push(format!(
                "{context}, {phase}: {name} reads {reads:?}, the claims elect {expected:?}"
            ));
        }
    }
    for replica in replicas {
        replica.sync(operator).await?;
    }
    deliver(replicas, operator).await?;
    for (index, replica) in replicas.iter().enumerate() {
        if context.quiesces && replica.at() != at_end[index] {
            failures.push(format!(
                "{context}, {phase}: {} moved on a further round, from {:?} to {:?}",
                NAMES[index],
                at_end[index],
                replica.at()
            ));
        }
        let reads = replica.reads(operator).await?;
        if &reads != expected {
            failures.push(format!(
                "{context}, {phase}: {} reads {reads:?} after a further round, the claims elect {expected:?}",
                NAMES[index]
            ));
        }
    }
    Ok(failures)
}

/// Every order of [`orders`], for two replicas and three, writing to
/// `target`.
async fn every_order<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    target: Target,
) -> Result<()> {
    let mut failures = Vec::new();
    for count in [2, 3] {
        for (label, order) in orders(count) {
            failures.extend(converge(operator, peer, target, count, label, &order).await?);
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// The oracle: replicas writing the primary apart, synced in every
/// order, end on one head electing what the claims elect.
#[dialog_common::test]
async fn it_converges_the_primary_in_every_sync_order() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    every_order(&operator, &peer, Target::Primary).await
}

/// Replicas writing a durable layer apart, synced in every order,
/// end with the layer at one revision electing what the claims elect,
/// as the primary does.
#[dialog_common::test]
async fn it_converges_a_durable_layer_in_every_sync_order() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    every_order(&operator, &peer, Target::Layer).await
}

/// [`it_converges_a_durable_layer_in_every_sync_order`] on the
/// filesystem provider. Native only: the filesystem provider is the
/// native one; in the browser the volatile run pins the same orders.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_converges_a_durable_layer_in_every_sync_order_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    every_order(&operator, &peer, Target::Layer).await
}
