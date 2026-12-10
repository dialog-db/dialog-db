//! A read in the middle of a transaction reads what its commit leaves,
//! for every pair of writes one transaction makes to one cell in two
//! different layers. Each write is a write under cardinality one, a
//! write under many or a retraction; the cell is held beforehand in the
//! tree, the overlay, both or neither; and the transaction runs on a
//! branch with no stack, over the primary and `session:`, and through a
//! stack, over the primary, `session:`, `session:a` and `memory:notes`.
//! Every layer and no layer is read in the middle of the transaction and
//! after the commit: the two reads are equal, and equal to the values
//! [`EXPECTED`] lists for the pair. After the commit, or its refusal, the
//! primary's tree is read directly too, with no stack and no overlay:
//! through a stack the overlay's `x` reads as `memory:`, and would hide
//! whether the tree kept it. The tree holds what the writes into the
//! primary leave of what it held, and nothing a write into any other
//! layer wrote (see [`tree_after`]). Run on the volatile and the
//! filesystem providers.
//!
//! A retraction from a memory layer (`session:`, `session:a`) of an `x`
//! that layer does not hold leaves a tombstone hiding `x` beneath the
//! layer. So once the commit lands, a read of any other layer finds no
//! `x`, `memory:notes` and the primary included, though their trees still
//! hold it (`Stacked Tree memory::many session:a:retract => memory:=[p]
//! ... memory:notes=[] *=[p]`, with the primary's tree storing `[p,x]`).
//! That is `main`'s behaviour, kept as it is. Whether a tombstone in one
//! session layer should hide another layer's claim is an open question
//! for the maintainer, which this test pins and does not decide.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Relation, Selector, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{AttributeQuery, Premise, Proposition, Term};
use futures_util::TryStreamExt as _;
use std::future::Future;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, LayerDeclaration, LayerType, memory_layer, session_layer};

/// The value every held cell starts with, and the one a retraction
/// retracts.
const HELD: &str = "x";

/// The value the first write of a pair writes, and the second's.
const WRITTEN: [&str; 2] = ["p", "q"];

/// Whether the transaction runs on a branch with no stack or through a
/// stack.
#[derive(Clone, Copy, Debug)]
enum Mode {
    Bare,
    Stacked,
}

/// Where the cell holds [`HELD`] before the transaction. Over no stack
/// the tree is the primary's and the overlay the branch's session
/// overlay, which `session:` names. Through a stack the tree is every
/// durable layer's, the primary's and `memory:notes`'s, and the overlay
/// every memory layer's: the branch's session overlay, which the
/// primary reads, `session:` and `session:a`.
#[derive(Clone, Copy, Debug)]
enum Held {
    Neither,
    Tree,
    Overlay,
    Both,
}

impl Held {
    fn tree(self) -> bool {
        matches!(self, Held::Tree | Held::Both)
    }

    fn overlay(self) -> bool {
        matches!(self, Held::Overlay | Held::Both)
    }
}

/// The layer a write lands in.
#[derive(Clone, Copy, Debug, PartialEq)]
enum At {
    Primary,
    Session,
    SessionA,
    Notes,
}

impl At {
    fn layer(self) -> Option<Entity> {
        match self {
            At::Primary => None,
            At::Session => Some(session_layer()),
            At::SessionA => Some(session_a()),
            At::Notes => Some(notes()),
        }
    }

    fn name(self) -> &'static str {
        match self {
            At::Primary => "memory:",
            At::Session => "session:",
            At::SessionA => "session:a",
            At::Notes => "memory:notes",
        }
    }
}

/// What a write does.
#[derive(Clone, Copy, Debug)]
enum Op {
    One,
    Many,
    Retract,
}

impl Op {
    fn name(self) -> &'static str {
        match self {
            Op::One => "one",
            Op::Many => "many",
            Op::Retract => "retract",
        }
    }
}

const OPS: [Op; 3] = [Op::One, Op::Many, Op::Retract];

fn session_a() -> Entity {
    "session:a".parse().expect("a layer")
}

fn notes() -> Entity {
    "memory:notes".parse().expect("a layer")
}

fn doc() -> Entity {
    "doc:1".parse().expect("an entity")
}

fn title() -> Relation {
    "doc/title".parse().expect("a relation")
}

/// The layers a transaction in `mode` writes into.
fn layers(mode: Mode) -> &'static [At] {
    match mode {
        Mode::Bare => &[At::Primary, At::Session],
        Mode::Stacked => &[At::Primary, At::Session, At::SessionA, At::Notes],
    }
}

/// `op` on `doc:1 doc/title` in `at`, writing `value` or retracting
/// [`HELD`].
fn write(at: At, op: Op, value: &str) -> Changes {
    let mut changes = Changes::new();
    let held = Value::String(HELD.into());
    let value = Value::String(value.into());
    match (at.layer(), op) {
        (None, Op::One) => changes.associate(title(), doc(), value, Cardinality::One),
        (None, Op::Many) => changes.associate(title(), doc(), value, Cardinality::Many),
        (None, Op::Retract) => changes.dissociate(title(), doc(), held),
        (Some(layer), Op::One) => {
            changes.associate_in(layer, title(), doc(), value, Cardinality::One)
        }
        (Some(layer), Op::Many) => {
            changes.associate_in(layer, title(), doc(), value, Cardinality::Many)
        }
        (Some(layer), Op::Retract) => changes.dissociate_in(layer, title(), doc(), held),
    }
    changes
}

/// A read of every `doc/title` of `doc:1` into `?v`, in `layer` when one
/// is named.
fn titles(layer: Option<&Entity>) -> Result<PremiseQuery> {
    let mut query = AttributeQuery::new(
        Term::from(QueryRelation::from(title())),
        Term::from(doc()),
        Term::var("v"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    if let Some(layer) = layer {
        query = query.with_layer(Term::Constant(Value::Entity(layer.clone())));
    }
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
        ["v"],
    )?)
}

/// The layers a read in `mode` names, each with its label; `None` reads
/// every layer.
fn reads(mode: Mode) -> Vec<(&'static str, Option<Entity>)> {
    let mut reads: Vec<(&'static str, Option<Entity>)> = layers(mode)
        .iter()
        .map(|at| (at.name(), Some(at.layer().unwrap_or_else(memory_layer))))
        .collect();
    reads.push(("*", None));
    reads
}

fn listed(rows: &[PremiseRow]) -> String {
    let mut values: Vec<String> = rows
        .iter()
        .filter_map(|row| match row.get("v") {
            Some(Value::String(value)) => Some(value.clone()),
            Some(other) => Some(format!("{other:?}")),
            None => None,
        })
        .collect();
    values.sort();
    format!("[{}]", values.join(","))
}

/// Every read of `mode`, as `select` answers it, on one line.
async fn read_all<F, Fut>(mode: Mode, select: F) -> String
where
    F: Fn(PremiseQuery) -> Fut,
    Fut: Future<Output = Result<Vec<PremiseRow>>>,
{
    let mut found = Vec::new();
    for (label, layer) in reads(mode) {
        let rows = match titles(layer.as_ref()) {
            Ok(query) => select(query).await,
            Err(error) => Err(error),
        };
        match rows {
            Ok(rows) => found.push(format!("{label}={}", listed(&rows))),
            Err(error) => found.push(format!("{label}=ERR({error})")),
        }
    }
    found.join(" ")
}

/// Every `doc/title` of `doc:1` the primary's tree stores, read from the
/// branch's fact index directly: no stack, no overlay.
async fn stored<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<String> {
    branch.refresh(operator).await?;
    let selector: Selector<Constrained> = Selector::new().the(title()).of(doc());
    let facts: Vec<Fact> = branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(operator)
        .await?
        .try_collect()
        .await?;
    let mut values: Vec<String> = facts
        .iter()
        .map(|fact| match &fact.is {
            Value::String(value) => value.clone(),
            other => format!("{other:?}"),
        })
        .collect();
    values.sort();
    Ok(format!("[{}]", values.join(",")))
}

/// What the primary's tree holds after `writes` commit, as the
/// changelog says a write into the primary is judged against the primary
/// alone: one under cardinality one succeeds the tree's claim, whatever
/// another layer or the overlay holds, and leaves only its value; one
/// under many adds its value; a retraction removes [`HELD`]. A write into
/// any other layer, a session layer's or `memory:notes`'s, leaves the
/// primary's tree as it was, and so does a refused commit.
fn tree_after(held: Held, writes: [(At, Op); 2], committed: bool) -> String {
    let mut values: Vec<&str> = if held.tree() { vec![HELD] } else { vec![] };
    if committed {
        for (index, (at, op)) in writes.into_iter().enumerate() {
            if at != At::Primary {
                continue;
            }
            match op {
                Op::One => values = vec![WRITTEN[index]],
                Op::Many => values.push(WRITTEN[index]),
                Op::Retract => values.retain(|value| *value != HELD),
            }
        }
    }
    values.sort();
    format!("[{}]", values.join(","))
}

/// Commit `changes` on `branch`, and read it again.
async fn commit_bare<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    changes: Changes,
) -> Result<()> {
    branch
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    Ok(())
}

fn held_in(at: At) -> Changes {
    write(at, Op::One, HELD)
}

fn overlay_holds(branch: &Branch) -> Result<()> {
    branch.overlay().assert(
        dialog_query::the!("doc/title")
            .of(doc())
            .is(HELD.to_string()),
    )?;
    Ok(())
}

/// One pair, on a fresh branch: the reads in the middle of the
/// transaction, the reads after its commit, or the commit's error, and
/// what the primary's tree stores after it.
async fn pair<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    mode: Mode,
    held: Held,
    writes: [(At, Op); 2],
) -> Result<(String, String, String)> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let [(first, first_op), (second, second_op)] = writes;
    match mode {
        Mode::Bare => {
            if held.tree() {
                commit_bare(&branch, operator, held_in(At::Primary)).await?;
            }
            if held.overlay() {
                overlay_holds(&branch)?;
            }
            let transaction = branch
                .transaction()
                .assert(write(first, first_op, WRITTEN[0]))
                .assert(write(second, second_op, WRITTEN[1]));
            let mid = read_all(mode, |query| {
                let transaction = &transaction;
                async move {
                    Ok(transaction
                        .query()
                        .select(query)
                        .perform(operator)
                        .try_vec()
                        .await?)
                }
            })
            .await;
            let after = match transaction.commit().publish().perform(operator).await {
                Ok(_) => {
                    branch.refresh(operator).await?;
                    read_all(mode, |query| {
                        let branch = &branch;
                        async move {
                            Ok(branch
                                .query()
                                .select(query)
                                .perform(operator)
                                .try_vec()
                                .await?)
                        }
                    })
                    .await
                }
                Err(error) => format!("ERR({error:?})"),
            };
            Ok((mid, after, stored(&branch, operator).await?))
        }
        Mode::Stacked => {
            branch
                .transaction()
                .assert(LayerDeclaration::new(session_a(), LayerType::Session))
                .assert(LayerDeclaration::new(notes(), LayerType::Branch))
                .commit()
                .publish()
                .perform(operator)
                .await?;
            branch.refresh(operator).await?;
            let stack = branch.stack().perform(operator).await?;
            let mut holds: Vec<At> = Vec::new();
            if held.tree() {
                holds.extend([At::Primary, At::Notes]);
            }
            if held.overlay() {
                overlay_holds(&branch)?;
                holds.extend([At::Session, At::SessionA]);
            }
            for at in holds {
                stack
                    .transaction()
                    .assert(held_in(at))
                    .commit()
                    .publish()
                    .perform(operator)
                    .await?;
            }
            let transaction = stack
                .transaction()
                .assert(write(first, first_op, WRITTEN[0]))
                .assert(write(second, second_op, WRITTEN[1]));
            let mid = read_all(mode, |query| {
                let transaction = &transaction;
                async move {
                    Ok(transaction
                        .query()
                        .select(query)
                        .perform(operator)
                        .try_vec()
                        .await?)
                }
            })
            .await;
            let after = match transaction.commit().publish().perform(operator).await {
                Ok(_) => {
                    read_all(mode, |query| {
                        let stack = &stack;
                        async move {
                            Ok(stack
                                .query()
                                .select(query)
                                .perform(operator)
                                .try_vec()
                                .await?)
                        }
                    })
                    .await
                }
                Err(error) => format!("ERR({error:?})"),
            };
            Ok((mid, after, stored(&branch, operator).await?))
        }
    }
}

/// The name of a pair, as [`EXPECTED`] lists it.
fn named(mode: Mode, held: Held, writes: [(At, Op); 2]) -> String {
    let [(first, first_op), (second, second_op)] = writes;
    format!(
        "{mode:?} {held:?} {}:{} {}:{}",
        first.name(),
        first_op.name(),
        second.name(),
        second_op.name()
    )
}

/// What every read finds after each pair's commit, by the pair's name:
/// `name => reads`.
fn expected(name: &str) -> Option<&'static str> {
    EXPECTED.lines().find_map(|line| {
        let (key, reads) = line.split_once(" => ")?;
        (key.trim() == name).then(|| reads.trim())
    })
}

/// Every pair of `mode` with the cell held as `held`: a read in the
/// middle of the transaction finds what a read after the commit finds,
/// and both find what [`EXPECTED`] lists.
async fn pairs<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    mode: Mode,
    held: Held,
) -> Result<()> {
    let mut failures: Vec<String> = Vec::new();
    let mut count = 0;
    for &first in layers(mode) {
        for &second in layers(mode) {
            if first == second {
                continue;
            }
            for first_op in OPS {
                for second_op in OPS {
                    let writes = [(first, first_op), (second, second_op)];
                    let name = named(mode, held, writes);
                    let (mid, read, tree) = pair(operator, peer, mode, held, writes).await?;
                    count += 1;
                    let after = format!("{read} tree={tree}");
                    println!("PAIR {name} => {after}");
                    let committed = !read.starts_with("ERR");
                    if committed && mid != read {
                        failures.push(format!("{name}: mid {mid} | after {read}"));
                    }
                    let documented = tree_after(held, writes, committed);
                    if tree != documented {
                        failures.push(format!("{name}: tree {tree} | documented {documented}"));
                    }
                    match expected(&name) {
                        Some(listed) if listed == after => {}
                        Some(listed) => {
                            failures.push(format!("{name}: after {after} | expected {listed}"))
                        }
                        None => failures.push(format!("{name}: unlisted, after {after}")),
                    }
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {count} pairs fail:\n{}",
        failures.len(),
        failures.join("\n")
    );
    Ok(())
}

macro_rules! on_both {
    ($mode:ident, $held:ident, $volatile:ident, $filesystem:ident) => {
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (operator, peer) = test_session_with_peer().await;
            pairs(&operator, &peer, Mode::$mode, Held::$held).await
        }

        /// Native only: the filesystem provider is the native one. In the
        /// browser the volatile run of the same pairs pins them.
        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
            pairs(&operator, &peer, Mode::$mode, Held::$held).await
        }
    };
}

on_both!(
    Bare,
    Neither,
    it_reads_every_pair_of_writes_as_committed_with_no_stack_and_nothing_held,
    it_reads_every_pair_of_writes_as_committed_with_no_stack_and_nothing_held_on_the_filesystem
);
on_both!(
    Bare,
    Tree,
    it_reads_every_pair_of_writes_as_committed_with_no_stack_and_the_tree_holding,
    it_reads_every_pair_of_writes_as_committed_with_no_stack_and_the_tree_holding_on_the_filesystem
);
on_both!(
    Bare,
    Overlay,
    it_reads_every_pair_of_writes_as_committed_with_no_stack_and_the_overlay_holding,
    it_reads_every_pair_of_writes_as_committed_with_no_stack_and_the_overlay_holding_on_the_filesystem
);
on_both!(
    Bare,
    Both,
    it_reads_every_pair_of_writes_as_committed_with_no_stack_and_both_holding,
    it_reads_every_pair_of_writes_as_committed_with_no_stack_and_both_holding_on_the_filesystem
);
on_both!(
    Stacked,
    Neither,
    it_reads_every_pair_of_writes_as_committed_through_a_stack_and_nothing_held,
    it_reads_every_pair_of_writes_as_committed_through_a_stack_and_nothing_held_on_the_filesystem
);
on_both!(
    Stacked,
    Tree,
    it_reads_every_pair_of_writes_as_committed_through_a_stack_and_the_trees_holding,
    it_reads_every_pair_of_writes_as_committed_through_a_stack_and_the_trees_holding_on_the_filesystem
);
on_both!(
    Stacked,
    Overlay,
    it_reads_every_pair_of_writes_as_committed_through_a_stack_and_the_overlays_holding,
    it_reads_every_pair_of_writes_as_committed_through_a_stack_and_the_overlays_holding_on_the_filesystem
);
on_both!(
    Stacked,
    Both,
    it_reads_every_pair_of_writes_as_committed_through_a_stack_and_both_holding,
    it_reads_every_pair_of_writes_as_committed_through_a_stack_and_both_holding_on_the_filesystem
);

/// What every read finds after each pair's commit. The reads are, in
/// order, each layer the mode writes into, every layer (`*`), and the
/// primary's tree read directly (`tree`).
const EXPECTED: &str = "
Bare Both memory::many session::many => memory:=[p,x] session:=[q,x] *=[p,q,x] tree=[p,x]
Bare Both memory::many session::one => memory:=[p,x] session:=[q] *=[p,q,x] tree=[p,x]
Bare Both memory::many session::retract => memory:=[p,x] session:=[] *=[p,x] tree=[p,x]
Bare Both memory::one session::many => memory:=[p] session:=[q,x] *=[p,q,x] tree=[p]
Bare Both memory::one session::one => memory:=[p] session:=[q] *=[p,q] tree=[p]
Bare Both memory::one session::retract => memory:=[p] session:=[] *=[p] tree=[p]
Bare Both memory::retract session::many => memory:=[] session:=[q] *=[q] tree=[]
Bare Both memory::retract session::one => memory:=[] session:=[q] *=[q] tree=[]
Bare Both memory::retract session::retract => memory:=[] session:=[] *=[] tree=[]
Bare Both session::many memory::many => memory:=[q,x] session:=[p,x] *=[p,q,x] tree=[q,x]
Bare Both session::many memory::one => memory:=[q] session:=[p,x] *=[p,q,x] tree=[q]
Bare Both session::many memory::retract => memory:=[] session:=[p] *=[p] tree=[]
Bare Both session::one memory::many => memory:=[q,x] session:=[p] *=[p,q,x] tree=[q,x]
Bare Both session::one memory::one => memory:=[q] session:=[p] *=[p,q] tree=[q]
Bare Both session::one memory::retract => memory:=[] session:=[p] *=[p] tree=[]
Bare Both session::retract memory::many => memory:=[q,x] session:=[] *=[q,x] tree=[q,x]
Bare Both session::retract memory::one => memory:=[q] session:=[] *=[q] tree=[q]
Bare Both session::retract memory::retract => memory:=[] session:=[] *=[] tree=[]
Bare Neither memory::many session::many => memory:=[p] session:=[q] *=[p,q] tree=[p]
Bare Neither memory::many session::one => memory:=[p] session:=[q] *=[p,q] tree=[p]
Bare Neither memory::many session::retract => memory:=[p] session:=[] *=[p] tree=[p]
Bare Neither memory::one session::many => memory:=[p] session:=[q] *=[p,q] tree=[p]
Bare Neither memory::one session::one => memory:=[p] session:=[q] *=[p,q] tree=[p]
Bare Neither memory::one session::retract => memory:=[p] session:=[] *=[p] tree=[p]
Bare Neither memory::retract session::many => memory:=[] session:=[q] *=[q] tree=[]
Bare Neither memory::retract session::one => memory:=[] session:=[q] *=[q] tree=[]
Bare Neither memory::retract session::retract => memory:=[] session:=[] *=[] tree=[]
Bare Neither session::many memory::many => memory:=[q] session:=[p] *=[p,q] tree=[q]
Bare Neither session::many memory::one => memory:=[q] session:=[p] *=[p,q] tree=[q]
Bare Neither session::many memory::retract => memory:=[] session:=[p] *=[p] tree=[]
Bare Neither session::one memory::many => memory:=[q] session:=[p] *=[p,q] tree=[q]
Bare Neither session::one memory::one => memory:=[q] session:=[p] *=[p,q] tree=[q]
Bare Neither session::one memory::retract => memory:=[] session:=[p] *=[p] tree=[]
Bare Neither session::retract memory::many => memory:=[q] session:=[] *=[q] tree=[q]
Bare Neither session::retract memory::one => memory:=[q] session:=[] *=[q] tree=[q]
Bare Neither session::retract memory::retract => memory:=[] session:=[] *=[] tree=[]
Bare Overlay memory::many session::many => memory:=[p] session:=[q,x] *=[p,q,x] tree=[p]
Bare Overlay memory::many session::one => memory:=[p] session:=[q] *=[p,q] tree=[p]
Bare Overlay memory::many session::retract => memory:=[p] session:=[] *=[p] tree=[p]
Bare Overlay memory::one session::many => memory:=[p] session:=[q,x] *=[p,q,x] tree=[p]
Bare Overlay memory::one session::one => memory:=[p] session:=[q] *=[p,q] tree=[p]
Bare Overlay memory::one session::retract => memory:=[p] session:=[] *=[p] tree=[p]
Bare Overlay memory::retract session::many => memory:=[] session:=[q] *=[q] tree=[]
Bare Overlay memory::retract session::one => memory:=[] session:=[q] *=[q] tree=[]
Bare Overlay memory::retract session::retract => memory:=[] session:=[] *=[] tree=[]
Bare Overlay session::many memory::many => memory:=[q] session:=[p,x] *=[p,q,x] tree=[q]
Bare Overlay session::many memory::one => memory:=[q] session:=[p,x] *=[p,q,x] tree=[q]
Bare Overlay session::many memory::retract => memory:=[] session:=[p] *=[p] tree=[]
Bare Overlay session::one memory::many => memory:=[q] session:=[p] *=[p,q] tree=[q]
Bare Overlay session::one memory::one => memory:=[q] session:=[p] *=[p,q] tree=[q]
Bare Overlay session::one memory::retract => memory:=[] session:=[p] *=[p] tree=[]
Bare Overlay session::retract memory::many => memory:=[q] session:=[] *=[q] tree=[q]
Bare Overlay session::retract memory::one => memory:=[q] session:=[] *=[q] tree=[q]
Bare Overlay session::retract memory::retract => memory:=[] session:=[] *=[] tree=[]
Bare Tree memory::many session::many => memory:=[p,x] session:=[q] *=[p,q,x] tree=[p,x]
Bare Tree memory::many session::one => memory:=[p,x] session:=[q] *=[p,q,x] tree=[p,x]
Bare Tree memory::many session::retract => memory:=[p] session:=[] *=[p] tree=[p,x]
Bare Tree memory::one session::many => memory:=[p] session:=[q] *=[p,q] tree=[p]
Bare Tree memory::one session::one => memory:=[p] session:=[q] *=[p,q] tree=[p]
Bare Tree memory::one session::retract => memory:=[p] session:=[] *=[p] tree=[p]
Bare Tree memory::retract session::many => memory:=[] session:=[q] *=[q] tree=[]
Bare Tree memory::retract session::one => memory:=[] session:=[q] *=[q] tree=[]
Bare Tree memory::retract session::retract => memory:=[] session:=[] *=[] tree=[]
Bare Tree session::many memory::many => memory:=[q,x] session:=[p] *=[p,q,x] tree=[q,x]
Bare Tree session::many memory::one => memory:=[q] session:=[p] *=[p,q] tree=[q]
Bare Tree session::many memory::retract => memory:=[] session:=[p] *=[p] tree=[]
Bare Tree session::one memory::many => memory:=[q,x] session:=[p] *=[p,q,x] tree=[q,x]
Bare Tree session::one memory::one => memory:=[q] session:=[p] *=[p,q] tree=[q]
Bare Tree session::one memory::retract => memory:=[] session:=[p] *=[p] tree=[]
Bare Tree session::retract memory::many => memory:=[q] session:=[] *=[q] tree=[q,x]
Bare Tree session::retract memory::one => memory:=[q] session:=[] *=[q] tree=[q]
Bare Tree session::retract memory::retract => memory:=[] session:=[] *=[] tree=[]
Stacked Both memory::many memory:notes:many => memory:=[p,x] session:=[x] session:a=[x] memory:notes=[q,x] *=[p,q,x] tree=[p,x]
Stacked Both memory::many memory:notes:one => memory:=[p,x] session:=[x] session:a=[x] memory:notes=[q] *=[p,q,x] tree=[p,x]
Stacked Both memory::many memory:notes:retract => memory:=[p,x] session:=[x] session:a=[x] memory:notes=[] *=[p,x] tree=[p,x]
Stacked Both memory::many session::many => memory:=[p,x] session:=[q,x] session:a=[x] memory:notes=[x] *=[p,q,x] tree=[p,x]
Stacked Both memory::many session::one => memory:=[p,x] session:=[q] session:a=[x] memory:notes=[x] *=[p,q,x] tree=[p,x]
Stacked Both memory::many session::retract => memory:=[p,x] session:=[] session:a=[x] memory:notes=[x] *=[p,x] tree=[p,x]
Stacked Both memory::many session:a:many => memory:=[p,x] session:=[x] session:a=[q,x] memory:notes=[x] *=[p,q,x] tree=[p,x]
Stacked Both memory::many session:a:one => memory:=[p,x] session:=[x] session:a=[q] memory:notes=[x] *=[p,q,x] tree=[p,x]
Stacked Both memory::many session:a:retract => memory:=[p,x] session:=[x] session:a=[] memory:notes=[x] *=[p,x] tree=[p,x]
Stacked Both memory::one memory:notes:many => memory:=[p,x] session:=[x] session:a=[x] memory:notes=[q,x] *=[p,q,x] tree=[p]
Stacked Both memory::one memory:notes:one => memory:=[p,x] session:=[x] session:a=[x] memory:notes=[q] *=[p,q,x] tree=[p]
Stacked Both memory::one memory:notes:retract => memory:=[p,x] session:=[x] session:a=[x] memory:notes=[] *=[p,x] tree=[p]
Stacked Both memory::one session::many => memory:=[p,x] session:=[q,x] session:a=[x] memory:notes=[x] *=[p,q,x] tree=[p]
Stacked Both memory::one session::one => memory:=[p,x] session:=[q] session:a=[x] memory:notes=[x] *=[p,q,x] tree=[p]
Stacked Both memory::one session::retract => memory:=[p,x] session:=[] session:a=[x] memory:notes=[x] *=[p,x] tree=[p]
Stacked Both memory::one session:a:many => memory:=[p,x] session:=[x] session:a=[q,x] memory:notes=[x] *=[p,q,x] tree=[p]
Stacked Both memory::one session:a:one => memory:=[p,x] session:=[x] session:a=[q] memory:notes=[x] *=[p,q,x] tree=[p]
Stacked Both memory::one session:a:retract => memory:=[p,x] session:=[x] session:a=[] memory:notes=[x] *=[p,x] tree=[p]
Stacked Both memory::retract memory:notes:many => memory:=[] session:=[x] session:a=[x] memory:notes=[q,x] *=[q,x] tree=[]
Stacked Both memory::retract memory:notes:one => memory:=[] session:=[x] session:a=[x] memory:notes=[q] *=[q,x] tree=[]
Stacked Both memory::retract memory:notes:retract => memory:=[] session:=[x] session:a=[x] memory:notes=[] *=[x] tree=[]
Stacked Both memory::retract session::many => memory:=[] session:=[q,x] session:a=[x] memory:notes=[x] *=[q,x] tree=[]
Stacked Both memory::retract session::one => memory:=[] session:=[q] session:a=[x] memory:notes=[x] *=[q,x] tree=[]
Stacked Both memory::retract session::retract => memory:=[] session:=[] session:a=[x] memory:notes=[x] *=[x] tree=[]
Stacked Both memory::retract session:a:many => memory:=[] session:=[x] session:a=[q,x] memory:notes=[x] *=[q,x] tree=[]
Stacked Both memory::retract session:a:one => memory:=[] session:=[x] session:a=[q] memory:notes=[x] *=[q,x] tree=[]
Stacked Both memory::retract session:a:retract => memory:=[] session:=[x] session:a=[] memory:notes=[x] *=[x] tree=[]
Stacked Both memory:notes:many memory::many => memory:=[q,x] session:=[x] session:a=[x] memory:notes=[p,x] *=[p,q,x] tree=[q,x]
Stacked Both memory:notes:many memory::one => memory:=[q,x] session:=[x] session:a=[x] memory:notes=[p,x] *=[p,q,x] tree=[q]
Stacked Both memory:notes:many memory::retract => memory:=[] session:=[x] session:a=[x] memory:notes=[p,x] *=[p,x] tree=[]
Stacked Both memory:notes:many session::many => memory:=[x] session:=[q,x] session:a=[x] memory:notes=[p,x] *=[p,q,x] tree=[x]
Stacked Both memory:notes:many session::one => memory:=[x] session:=[q] session:a=[x] memory:notes=[p,x] *=[p,q,x] tree=[x]
Stacked Both memory:notes:many session::retract => memory:=[x] session:=[] session:a=[x] memory:notes=[p,x] *=[p,x] tree=[x]
Stacked Both memory:notes:many session:a:many => memory:=[x] session:=[x] session:a=[q,x] memory:notes=[p,x] *=[p,q,x] tree=[x]
Stacked Both memory:notes:many session:a:one => memory:=[x] session:=[x] session:a=[q] memory:notes=[p,x] *=[p,q,x] tree=[x]
Stacked Both memory:notes:many session:a:retract => memory:=[x] session:=[x] session:a=[] memory:notes=[p,x] *=[p,x] tree=[x]
Stacked Both memory:notes:one memory::many => memory:=[q,x] session:=[x] session:a=[x] memory:notes=[p] *=[p,q,x] tree=[q,x]
Stacked Both memory:notes:one memory::one => memory:=[q,x] session:=[x] session:a=[x] memory:notes=[p] *=[p,q,x] tree=[q]
Stacked Both memory:notes:one memory::retract => memory:=[] session:=[x] session:a=[x] memory:notes=[p] *=[p,x] tree=[]
Stacked Both memory:notes:one session::many => memory:=[x] session:=[q,x] session:a=[x] memory:notes=[p] *=[p,q,x] tree=[x]
Stacked Both memory:notes:one session::one => memory:=[x] session:=[q] session:a=[x] memory:notes=[p] *=[p,q,x] tree=[x]
Stacked Both memory:notes:one session::retract => memory:=[x] session:=[] session:a=[x] memory:notes=[p] *=[p,x] tree=[x]
Stacked Both memory:notes:one session:a:many => memory:=[x] session:=[x] session:a=[q,x] memory:notes=[p] *=[p,q,x] tree=[x]
Stacked Both memory:notes:one session:a:one => memory:=[x] session:=[x] session:a=[q] memory:notes=[p] *=[p,q,x] tree=[x]
Stacked Both memory:notes:one session:a:retract => memory:=[x] session:=[x] session:a=[] memory:notes=[p] *=[p,x] tree=[x]
Stacked Both memory:notes:retract memory::many => memory:=[q,x] session:=[x] session:a=[x] memory:notes=[] *=[q,x] tree=[q,x]
Stacked Both memory:notes:retract memory::one => memory:=[q,x] session:=[x] session:a=[x] memory:notes=[] *=[q,x] tree=[q]
Stacked Both memory:notes:retract memory::retract => memory:=[] session:=[x] session:a=[x] memory:notes=[] *=[x] tree=[]
Stacked Both memory:notes:retract session::many => memory:=[x] session:=[q,x] session:a=[x] memory:notes=[] *=[q,x] tree=[x]
Stacked Both memory:notes:retract session::one => memory:=[x] session:=[q] session:a=[x] memory:notes=[] *=[q,x] tree=[x]
Stacked Both memory:notes:retract session::retract => memory:=[x] session:=[] session:a=[x] memory:notes=[] *=[x] tree=[x]
Stacked Both memory:notes:retract session:a:many => memory:=[x] session:=[x] session:a=[q,x] memory:notes=[] *=[q,x] tree=[x]
Stacked Both memory:notes:retract session:a:one => memory:=[x] session:=[x] session:a=[q] memory:notes=[] *=[q,x] tree=[x]
Stacked Both memory:notes:retract session:a:retract => memory:=[x] session:=[x] session:a=[] memory:notes=[] *=[x] tree=[x]
Stacked Both session::many memory::many => memory:=[q,x] session:=[p,x] session:a=[x] memory:notes=[x] *=[p,q,x] tree=[q,x]
Stacked Both session::many memory::one => memory:=[q,x] session:=[p,x] session:a=[x] memory:notes=[x] *=[p,q,x] tree=[q]
Stacked Both session::many memory::retract => memory:=[] session:=[p,x] session:a=[x] memory:notes=[x] *=[p,x] tree=[]
Stacked Both session::many memory:notes:many => memory:=[x] session:=[p,x] session:a=[x] memory:notes=[q,x] *=[p,q,x] tree=[x]
Stacked Both session::many memory:notes:one => memory:=[x] session:=[p,x] session:a=[x] memory:notes=[q] *=[p,q,x] tree=[x]
Stacked Both session::many memory:notes:retract => memory:=[x] session:=[p,x] session:a=[x] memory:notes=[] *=[p,x] tree=[x]
Stacked Both session::many session:a:many => memory:=[x] session:=[p,x] session:a=[q,x] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Both session::many session:a:one => memory:=[x] session:=[p,x] session:a=[q] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Both session::many session:a:retract => memory:=[x] session:=[p,x] session:a=[] memory:notes=[x] *=[p,x] tree=[x]
Stacked Both session::one memory::many => memory:=[q,x] session:=[p] session:a=[x] memory:notes=[x] *=[p,q,x] tree=[q,x]
Stacked Both session::one memory::one => memory:=[q,x] session:=[p] session:a=[x] memory:notes=[x] *=[p,q,x] tree=[q]
Stacked Both session::one memory::retract => memory:=[] session:=[p] session:a=[x] memory:notes=[x] *=[p,x] tree=[]
Stacked Both session::one memory:notes:many => memory:=[x] session:=[p] session:a=[x] memory:notes=[q,x] *=[p,q,x] tree=[x]
Stacked Both session::one memory:notes:one => memory:=[x] session:=[p] session:a=[x] memory:notes=[q] *=[p,q,x] tree=[x]
Stacked Both session::one memory:notes:retract => memory:=[x] session:=[p] session:a=[x] memory:notes=[] *=[p,x] tree=[x]
Stacked Both session::one session:a:many => memory:=[x] session:=[p] session:a=[q,x] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Both session::one session:a:one => memory:=[x] session:=[p] session:a=[q] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Both session::one session:a:retract => memory:=[x] session:=[p] session:a=[] memory:notes=[x] *=[p,x] tree=[x]
Stacked Both session::retract memory::many => memory:=[q,x] session:=[] session:a=[x] memory:notes=[x] *=[q,x] tree=[q,x]
Stacked Both session::retract memory::one => memory:=[q,x] session:=[] session:a=[x] memory:notes=[x] *=[q,x] tree=[q]
Stacked Both session::retract memory::retract => memory:=[] session:=[] session:a=[x] memory:notes=[x] *=[x] tree=[]
Stacked Both session::retract memory:notes:many => memory:=[x] session:=[] session:a=[x] memory:notes=[q,x] *=[q,x] tree=[x]
Stacked Both session::retract memory:notes:one => memory:=[x] session:=[] session:a=[x] memory:notes=[q] *=[q,x] tree=[x]
Stacked Both session::retract memory:notes:retract => memory:=[x] session:=[] session:a=[x] memory:notes=[] *=[x] tree=[x]
Stacked Both session::retract session:a:many => memory:=[x] session:=[] session:a=[q,x] memory:notes=[x] *=[q,x] tree=[x]
Stacked Both session::retract session:a:one => memory:=[x] session:=[] session:a=[q] memory:notes=[x] *=[q,x] tree=[x]
Stacked Both session::retract session:a:retract => memory:=[x] session:=[] session:a=[] memory:notes=[x] *=[x] tree=[x]
Stacked Both session:a:many memory::many => memory:=[q,x] session:=[x] session:a=[p,x] memory:notes=[x] *=[p,q,x] tree=[q,x]
Stacked Both session:a:many memory::one => memory:=[q,x] session:=[x] session:a=[p,x] memory:notes=[x] *=[p,q,x] tree=[q]
Stacked Both session:a:many memory::retract => memory:=[] session:=[x] session:a=[p,x] memory:notes=[x] *=[p,x] tree=[]
Stacked Both session:a:many memory:notes:many => memory:=[x] session:=[x] session:a=[p,x] memory:notes=[q,x] *=[p,q,x] tree=[x]
Stacked Both session:a:many memory:notes:one => memory:=[x] session:=[x] session:a=[p,x] memory:notes=[q] *=[p,q,x] tree=[x]
Stacked Both session:a:many memory:notes:retract => memory:=[x] session:=[x] session:a=[p,x] memory:notes=[] *=[p,x] tree=[x]
Stacked Both session:a:many session::many => memory:=[x] session:=[q,x] session:a=[p,x] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Both session:a:many session::one => memory:=[x] session:=[q] session:a=[p,x] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Both session:a:many session::retract => memory:=[x] session:=[] session:a=[p,x] memory:notes=[x] *=[p,x] tree=[x]
Stacked Both session:a:one memory::many => memory:=[q,x] session:=[x] session:a=[p] memory:notes=[x] *=[p,q,x] tree=[q,x]
Stacked Both session:a:one memory::one => memory:=[q,x] session:=[x] session:a=[p] memory:notes=[x] *=[p,q,x] tree=[q]
Stacked Both session:a:one memory::retract => memory:=[] session:=[x] session:a=[p] memory:notes=[x] *=[p,x] tree=[]
Stacked Both session:a:one memory:notes:many => memory:=[x] session:=[x] session:a=[p] memory:notes=[q,x] *=[p,q,x] tree=[x]
Stacked Both session:a:one memory:notes:one => memory:=[x] session:=[x] session:a=[p] memory:notes=[q] *=[p,q,x] tree=[x]
Stacked Both session:a:one memory:notes:retract => memory:=[x] session:=[x] session:a=[p] memory:notes=[] *=[p,x] tree=[x]
Stacked Both session:a:one session::many => memory:=[x] session:=[q,x] session:a=[p] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Both session:a:one session::one => memory:=[x] session:=[q] session:a=[p] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Both session:a:one session::retract => memory:=[x] session:=[] session:a=[p] memory:notes=[x] *=[p,x] tree=[x]
Stacked Both session:a:retract memory::many => memory:=[q,x] session:=[x] session:a=[] memory:notes=[x] *=[q,x] tree=[q,x]
Stacked Both session:a:retract memory::one => memory:=[q,x] session:=[x] session:a=[] memory:notes=[x] *=[q,x] tree=[q]
Stacked Both session:a:retract memory::retract => memory:=[] session:=[x] session:a=[] memory:notes=[x] *=[x] tree=[]
Stacked Both session:a:retract memory:notes:many => memory:=[x] session:=[x] session:a=[] memory:notes=[q,x] *=[q,x] tree=[x]
Stacked Both session:a:retract memory:notes:one => memory:=[x] session:=[x] session:a=[] memory:notes=[q] *=[q,x] tree=[x]
Stacked Both session:a:retract memory:notes:retract => memory:=[x] session:=[x] session:a=[] memory:notes=[] *=[x] tree=[x]
Stacked Both session:a:retract session::many => memory:=[x] session:=[q,x] session:a=[] memory:notes=[x] *=[q,x] tree=[x]
Stacked Both session:a:retract session::one => memory:=[x] session:=[q] session:a=[] memory:notes=[x] *=[q,x] tree=[x]
Stacked Both session:a:retract session::retract => memory:=[x] session:=[] session:a=[] memory:notes=[x] *=[x] tree=[x]
Stacked Neither memory::many memory:notes:many => memory:=[p] session:=[] session:a=[] memory:notes=[q] *=[p,q] tree=[p]
Stacked Neither memory::many memory:notes:one => memory:=[p] session:=[] session:a=[] memory:notes=[q] *=[p,q] tree=[p]
Stacked Neither memory::many memory:notes:retract => memory:=[p] session:=[] session:a=[] memory:notes=[] *=[p] tree=[p]
Stacked Neither memory::many session::many => memory:=[p] session:=[q] session:a=[] memory:notes=[] *=[p,q] tree=[p]
Stacked Neither memory::many session::one => memory:=[p] session:=[q] session:a=[] memory:notes=[] *=[p,q] tree=[p]
Stacked Neither memory::many session::retract => memory:=[p] session:=[] session:a=[] memory:notes=[] *=[p] tree=[p]
Stacked Neither memory::many session:a:many => memory:=[p] session:=[] session:a=[q] memory:notes=[] *=[p,q] tree=[p]
Stacked Neither memory::many session:a:one => memory:=[p] session:=[] session:a=[q] memory:notes=[] *=[p,q] tree=[p]
Stacked Neither memory::many session:a:retract => memory:=[p] session:=[] session:a=[] memory:notes=[] *=[p] tree=[p]
Stacked Neither memory::one memory:notes:many => memory:=[p] session:=[] session:a=[] memory:notes=[q] *=[p,q] tree=[p]
Stacked Neither memory::one memory:notes:one => memory:=[p] session:=[] session:a=[] memory:notes=[q] *=[p,q] tree=[p]
Stacked Neither memory::one memory:notes:retract => memory:=[p] session:=[] session:a=[] memory:notes=[] *=[p] tree=[p]
Stacked Neither memory::one session::many => memory:=[p] session:=[q] session:a=[] memory:notes=[] *=[p,q] tree=[p]
Stacked Neither memory::one session::one => memory:=[p] session:=[q] session:a=[] memory:notes=[] *=[p,q] tree=[p]
Stacked Neither memory::one session::retract => memory:=[p] session:=[] session:a=[] memory:notes=[] *=[p] tree=[p]
Stacked Neither memory::one session:a:many => memory:=[p] session:=[] session:a=[q] memory:notes=[] *=[p,q] tree=[p]
Stacked Neither memory::one session:a:one => memory:=[p] session:=[] session:a=[q] memory:notes=[] *=[p,q] tree=[p]
Stacked Neither memory::one session:a:retract => memory:=[p] session:=[] session:a=[] memory:notes=[] *=[p] tree=[p]
Stacked Neither memory::retract memory:notes:many => memory:=[] session:=[] session:a=[] memory:notes=[q] *=[q] tree=[]
Stacked Neither memory::retract memory:notes:one => memory:=[] session:=[] session:a=[] memory:notes=[q] *=[q] tree=[]
Stacked Neither memory::retract memory:notes:retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Neither memory::retract session::many => memory:=[] session:=[q] session:a=[] memory:notes=[] *=[q] tree=[]
Stacked Neither memory::retract session::one => memory:=[] session:=[q] session:a=[] memory:notes=[] *=[q] tree=[]
Stacked Neither memory::retract session::retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Neither memory::retract session:a:many => memory:=[] session:=[] session:a=[q] memory:notes=[] *=[q] tree=[]
Stacked Neither memory::retract session:a:one => memory:=[] session:=[] session:a=[q] memory:notes=[] *=[q] tree=[]
Stacked Neither memory::retract session:a:retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Neither memory:notes:many memory::many => memory:=[q] session:=[] session:a=[] memory:notes=[p] *=[p,q] tree=[q]
Stacked Neither memory:notes:many memory::one => memory:=[q] session:=[] session:a=[] memory:notes=[p] *=[p,q] tree=[q]
Stacked Neither memory:notes:many memory::retract => memory:=[] session:=[] session:a=[] memory:notes=[p] *=[p] tree=[]
Stacked Neither memory:notes:many session::many => memory:=[] session:=[q] session:a=[] memory:notes=[p] *=[p,q] tree=[]
Stacked Neither memory:notes:many session::one => memory:=[] session:=[q] session:a=[] memory:notes=[p] *=[p,q] tree=[]
Stacked Neither memory:notes:many session::retract => memory:=[] session:=[] session:a=[] memory:notes=[p] *=[p] tree=[]
Stacked Neither memory:notes:many session:a:many => memory:=[] session:=[] session:a=[q] memory:notes=[p] *=[p,q] tree=[]
Stacked Neither memory:notes:many session:a:one => memory:=[] session:=[] session:a=[q] memory:notes=[p] *=[p,q] tree=[]
Stacked Neither memory:notes:many session:a:retract => memory:=[] session:=[] session:a=[] memory:notes=[p] *=[p] tree=[]
Stacked Neither memory:notes:one memory::many => memory:=[q] session:=[] session:a=[] memory:notes=[p] *=[p,q] tree=[q]
Stacked Neither memory:notes:one memory::one => memory:=[q] session:=[] session:a=[] memory:notes=[p] *=[p,q] tree=[q]
Stacked Neither memory:notes:one memory::retract => memory:=[] session:=[] session:a=[] memory:notes=[p] *=[p] tree=[]
Stacked Neither memory:notes:one session::many => memory:=[] session:=[q] session:a=[] memory:notes=[p] *=[p,q] tree=[]
Stacked Neither memory:notes:one session::one => memory:=[] session:=[q] session:a=[] memory:notes=[p] *=[p,q] tree=[]
Stacked Neither memory:notes:one session::retract => memory:=[] session:=[] session:a=[] memory:notes=[p] *=[p] tree=[]
Stacked Neither memory:notes:one session:a:many => memory:=[] session:=[] session:a=[q] memory:notes=[p] *=[p,q] tree=[]
Stacked Neither memory:notes:one session:a:one => memory:=[] session:=[] session:a=[q] memory:notes=[p] *=[p,q] tree=[]
Stacked Neither memory:notes:one session:a:retract => memory:=[] session:=[] session:a=[] memory:notes=[p] *=[p] tree=[]
Stacked Neither memory:notes:retract memory::many => memory:=[q] session:=[] session:a=[] memory:notes=[] *=[q] tree=[q]
Stacked Neither memory:notes:retract memory::one => memory:=[q] session:=[] session:a=[] memory:notes=[] *=[q] tree=[q]
Stacked Neither memory:notes:retract memory::retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Neither memory:notes:retract session::many => memory:=[] session:=[q] session:a=[] memory:notes=[] *=[q] tree=[]
Stacked Neither memory:notes:retract session::one => memory:=[] session:=[q] session:a=[] memory:notes=[] *=[q] tree=[]
Stacked Neither memory:notes:retract session::retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Neither memory:notes:retract session:a:many => memory:=[] session:=[] session:a=[q] memory:notes=[] *=[q] tree=[]
Stacked Neither memory:notes:retract session:a:one => memory:=[] session:=[] session:a=[q] memory:notes=[] *=[q] tree=[]
Stacked Neither memory:notes:retract session:a:retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Neither session::many memory::many => memory:=[q] session:=[p] session:a=[] memory:notes=[] *=[p,q] tree=[q]
Stacked Neither session::many memory::one => memory:=[q] session:=[p] session:a=[] memory:notes=[] *=[p,q] tree=[q]
Stacked Neither session::many memory::retract => memory:=[] session:=[p] session:a=[] memory:notes=[] *=[p] tree=[]
Stacked Neither session::many memory:notes:many => memory:=[] session:=[p] session:a=[] memory:notes=[q] *=[p,q] tree=[]
Stacked Neither session::many memory:notes:one => memory:=[] session:=[p] session:a=[] memory:notes=[q] *=[p,q] tree=[]
Stacked Neither session::many memory:notes:retract => memory:=[] session:=[p] session:a=[] memory:notes=[] *=[p] tree=[]
Stacked Neither session::many session:a:many => memory:=[] session:=[p] session:a=[q] memory:notes=[] *=[p,q] tree=[]
Stacked Neither session::many session:a:one => memory:=[] session:=[p] session:a=[q] memory:notes=[] *=[p,q] tree=[]
Stacked Neither session::many session:a:retract => memory:=[] session:=[p] session:a=[] memory:notes=[] *=[p] tree=[]
Stacked Neither session::one memory::many => memory:=[q] session:=[p] session:a=[] memory:notes=[] *=[p,q] tree=[q]
Stacked Neither session::one memory::one => memory:=[q] session:=[p] session:a=[] memory:notes=[] *=[p,q] tree=[q]
Stacked Neither session::one memory::retract => memory:=[] session:=[p] session:a=[] memory:notes=[] *=[p] tree=[]
Stacked Neither session::one memory:notes:many => memory:=[] session:=[p] session:a=[] memory:notes=[q] *=[p,q] tree=[]
Stacked Neither session::one memory:notes:one => memory:=[] session:=[p] session:a=[] memory:notes=[q] *=[p,q] tree=[]
Stacked Neither session::one memory:notes:retract => memory:=[] session:=[p] session:a=[] memory:notes=[] *=[p] tree=[]
Stacked Neither session::one session:a:many => memory:=[] session:=[p] session:a=[q] memory:notes=[] *=[p,q] tree=[]
Stacked Neither session::one session:a:one => memory:=[] session:=[p] session:a=[q] memory:notes=[] *=[p,q] tree=[]
Stacked Neither session::one session:a:retract => memory:=[] session:=[p] session:a=[] memory:notes=[] *=[p] tree=[]
Stacked Neither session::retract memory::many => memory:=[q] session:=[] session:a=[] memory:notes=[] *=[q] tree=[q]
Stacked Neither session::retract memory::one => memory:=[q] session:=[] session:a=[] memory:notes=[] *=[q] tree=[q]
Stacked Neither session::retract memory::retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Neither session::retract memory:notes:many => memory:=[] session:=[] session:a=[] memory:notes=[q] *=[q] tree=[]
Stacked Neither session::retract memory:notes:one => memory:=[] session:=[] session:a=[] memory:notes=[q] *=[q] tree=[]
Stacked Neither session::retract memory:notes:retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Neither session::retract session:a:many => memory:=[] session:=[] session:a=[q] memory:notes=[] *=[q] tree=[]
Stacked Neither session::retract session:a:one => memory:=[] session:=[] session:a=[q] memory:notes=[] *=[q] tree=[]
Stacked Neither session::retract session:a:retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Neither session:a:many memory::many => memory:=[q] session:=[] session:a=[p] memory:notes=[] *=[p,q] tree=[q]
Stacked Neither session:a:many memory::one => memory:=[q] session:=[] session:a=[p] memory:notes=[] *=[p,q] tree=[q]
Stacked Neither session:a:many memory::retract => memory:=[] session:=[] session:a=[p] memory:notes=[] *=[p] tree=[]
Stacked Neither session:a:many memory:notes:many => memory:=[] session:=[] session:a=[p] memory:notes=[q] *=[p,q] tree=[]
Stacked Neither session:a:many memory:notes:one => memory:=[] session:=[] session:a=[p] memory:notes=[q] *=[p,q] tree=[]
Stacked Neither session:a:many memory:notes:retract => memory:=[] session:=[] session:a=[p] memory:notes=[] *=[p] tree=[]
Stacked Neither session:a:many session::many => memory:=[] session:=[q] session:a=[p] memory:notes=[] *=[p,q] tree=[]
Stacked Neither session:a:many session::one => memory:=[] session:=[q] session:a=[p] memory:notes=[] *=[p,q] tree=[]
Stacked Neither session:a:many session::retract => memory:=[] session:=[] session:a=[p] memory:notes=[] *=[p] tree=[]
Stacked Neither session:a:one memory::many => memory:=[q] session:=[] session:a=[p] memory:notes=[] *=[p,q] tree=[q]
Stacked Neither session:a:one memory::one => memory:=[q] session:=[] session:a=[p] memory:notes=[] *=[p,q] tree=[q]
Stacked Neither session:a:one memory::retract => memory:=[] session:=[] session:a=[p] memory:notes=[] *=[p] tree=[]
Stacked Neither session:a:one memory:notes:many => memory:=[] session:=[] session:a=[p] memory:notes=[q] *=[p,q] tree=[]
Stacked Neither session:a:one memory:notes:one => memory:=[] session:=[] session:a=[p] memory:notes=[q] *=[p,q] tree=[]
Stacked Neither session:a:one memory:notes:retract => memory:=[] session:=[] session:a=[p] memory:notes=[] *=[p] tree=[]
Stacked Neither session:a:one session::many => memory:=[] session:=[q] session:a=[p] memory:notes=[] *=[p,q] tree=[]
Stacked Neither session:a:one session::one => memory:=[] session:=[q] session:a=[p] memory:notes=[] *=[p,q] tree=[]
Stacked Neither session:a:one session::retract => memory:=[] session:=[] session:a=[p] memory:notes=[] *=[p] tree=[]
Stacked Neither session:a:retract memory::many => memory:=[q] session:=[] session:a=[] memory:notes=[] *=[q] tree=[q]
Stacked Neither session:a:retract memory::one => memory:=[q] session:=[] session:a=[] memory:notes=[] *=[q] tree=[q]
Stacked Neither session:a:retract memory::retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Neither session:a:retract memory:notes:many => memory:=[] session:=[] session:a=[] memory:notes=[q] *=[q] tree=[]
Stacked Neither session:a:retract memory:notes:one => memory:=[] session:=[] session:a=[] memory:notes=[q] *=[q] tree=[]
Stacked Neither session:a:retract memory:notes:retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Neither session:a:retract session::many => memory:=[] session:=[q] session:a=[] memory:notes=[] *=[q] tree=[]
Stacked Neither session:a:retract session::one => memory:=[] session:=[q] session:a=[] memory:notes=[] *=[q] tree=[]
Stacked Neither session:a:retract session::retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Overlay memory::many memory:notes:many => memory:=[p,x] session:=[x] session:a=[x] memory:notes=[q] *=[p,q,x] tree=[p]
Stacked Overlay memory::many memory:notes:one => memory:=[p,x] session:=[x] session:a=[x] memory:notes=[q] *=[p,q,x] tree=[p]
Stacked Overlay memory::many memory:notes:retract => memory:=[p,x] session:=[x] session:a=[x] memory:notes=[] *=[p,x] tree=[p]
Stacked Overlay memory::many session::many => memory:=[p,x] session:=[q,x] session:a=[x] memory:notes=[] *=[p,q,x] tree=[p]
Stacked Overlay memory::many session::one => memory:=[p,x] session:=[q] session:a=[x] memory:notes=[] *=[p,q,x] tree=[p]
Stacked Overlay memory::many session::retract => memory:=[p,x] session:=[] session:a=[x] memory:notes=[] *=[p,x] tree=[p]
Stacked Overlay memory::many session:a:many => memory:=[p,x] session:=[x] session:a=[q,x] memory:notes=[] *=[p,q,x] tree=[p]
Stacked Overlay memory::many session:a:one => memory:=[p,x] session:=[x] session:a=[q] memory:notes=[] *=[p,q,x] tree=[p]
Stacked Overlay memory::many session:a:retract => memory:=[p,x] session:=[x] session:a=[] memory:notes=[] *=[p,x] tree=[p]
Stacked Overlay memory::one memory:notes:many => memory:=[p,x] session:=[x] session:a=[x] memory:notes=[q] *=[p,q,x] tree=[p]
Stacked Overlay memory::one memory:notes:one => memory:=[p,x] session:=[x] session:a=[x] memory:notes=[q] *=[p,q,x] tree=[p]
Stacked Overlay memory::one memory:notes:retract => memory:=[p,x] session:=[x] session:a=[x] memory:notes=[] *=[p,x] tree=[p]
Stacked Overlay memory::one session::many => memory:=[p,x] session:=[q,x] session:a=[x] memory:notes=[] *=[p,q,x] tree=[p]
Stacked Overlay memory::one session::one => memory:=[p,x] session:=[q] session:a=[x] memory:notes=[] *=[p,q,x] tree=[p]
Stacked Overlay memory::one session::retract => memory:=[p,x] session:=[] session:a=[x] memory:notes=[] *=[p,x] tree=[p]
Stacked Overlay memory::one session:a:many => memory:=[p,x] session:=[x] session:a=[q,x] memory:notes=[] *=[p,q,x] tree=[p]
Stacked Overlay memory::one session:a:one => memory:=[p,x] session:=[x] session:a=[q] memory:notes=[] *=[p,q,x] tree=[p]
Stacked Overlay memory::one session:a:retract => memory:=[p,x] session:=[x] session:a=[] memory:notes=[] *=[p,x] tree=[p]
Stacked Overlay memory::retract memory:notes:many => memory:=[] session:=[x] session:a=[x] memory:notes=[q] *=[q,x] tree=[]
Stacked Overlay memory::retract memory:notes:one => memory:=[] session:=[x] session:a=[x] memory:notes=[q] *=[q,x] tree=[]
Stacked Overlay memory::retract memory:notes:retract => memory:=[] session:=[x] session:a=[x] memory:notes=[] *=[x] tree=[]
Stacked Overlay memory::retract session::many => memory:=[] session:=[q,x] session:a=[x] memory:notes=[] *=[q,x] tree=[]
Stacked Overlay memory::retract session::one => memory:=[] session:=[q] session:a=[x] memory:notes=[] *=[q,x] tree=[]
Stacked Overlay memory::retract session::retract => memory:=[] session:=[] session:a=[x] memory:notes=[] *=[x] tree=[]
Stacked Overlay memory::retract session:a:many => memory:=[] session:=[x] session:a=[q,x] memory:notes=[] *=[q,x] tree=[]
Stacked Overlay memory::retract session:a:one => memory:=[] session:=[x] session:a=[q] memory:notes=[] *=[q,x] tree=[]
Stacked Overlay memory::retract session:a:retract => memory:=[] session:=[x] session:a=[] memory:notes=[] *=[x] tree=[]
Stacked Overlay memory:notes:many memory::many => memory:=[q,x] session:=[x] session:a=[x] memory:notes=[p] *=[p,q,x] tree=[q]
Stacked Overlay memory:notes:many memory::one => memory:=[q,x] session:=[x] session:a=[x] memory:notes=[p] *=[p,q,x] tree=[q]
Stacked Overlay memory:notes:many memory::retract => memory:=[] session:=[x] session:a=[x] memory:notes=[p] *=[p,x] tree=[]
Stacked Overlay memory:notes:many session::many => memory:=[x] session:=[q,x] session:a=[x] memory:notes=[p] *=[p,q,x] tree=[]
Stacked Overlay memory:notes:many session::one => memory:=[x] session:=[q] session:a=[x] memory:notes=[p] *=[p,q,x] tree=[]
Stacked Overlay memory:notes:many session::retract => memory:=[x] session:=[] session:a=[x] memory:notes=[p] *=[p,x] tree=[]
Stacked Overlay memory:notes:many session:a:many => memory:=[x] session:=[x] session:a=[q,x] memory:notes=[p] *=[p,q,x] tree=[]
Stacked Overlay memory:notes:many session:a:one => memory:=[x] session:=[x] session:a=[q] memory:notes=[p] *=[p,q,x] tree=[]
Stacked Overlay memory:notes:many session:a:retract => memory:=[x] session:=[x] session:a=[] memory:notes=[p] *=[p,x] tree=[]
Stacked Overlay memory:notes:one memory::many => memory:=[q,x] session:=[x] session:a=[x] memory:notes=[p] *=[p,q,x] tree=[q]
Stacked Overlay memory:notes:one memory::one => memory:=[q,x] session:=[x] session:a=[x] memory:notes=[p] *=[p,q,x] tree=[q]
Stacked Overlay memory:notes:one memory::retract => memory:=[] session:=[x] session:a=[x] memory:notes=[p] *=[p,x] tree=[]
Stacked Overlay memory:notes:one session::many => memory:=[x] session:=[q,x] session:a=[x] memory:notes=[p] *=[p,q,x] tree=[]
Stacked Overlay memory:notes:one session::one => memory:=[x] session:=[q] session:a=[x] memory:notes=[p] *=[p,q,x] tree=[]
Stacked Overlay memory:notes:one session::retract => memory:=[x] session:=[] session:a=[x] memory:notes=[p] *=[p,x] tree=[]
Stacked Overlay memory:notes:one session:a:many => memory:=[x] session:=[x] session:a=[q,x] memory:notes=[p] *=[p,q,x] tree=[]
Stacked Overlay memory:notes:one session:a:one => memory:=[x] session:=[x] session:a=[q] memory:notes=[p] *=[p,q,x] tree=[]
Stacked Overlay memory:notes:one session:a:retract => memory:=[x] session:=[x] session:a=[] memory:notes=[p] *=[p,x] tree=[]
Stacked Overlay memory:notes:retract memory::many => memory:=[q,x] session:=[x] session:a=[x] memory:notes=[] *=[q,x] tree=[q]
Stacked Overlay memory:notes:retract memory::one => memory:=[q,x] session:=[x] session:a=[x] memory:notes=[] *=[q,x] tree=[q]
Stacked Overlay memory:notes:retract memory::retract => memory:=[] session:=[x] session:a=[x] memory:notes=[] *=[x] tree=[]
Stacked Overlay memory:notes:retract session::many => memory:=[x] session:=[q,x] session:a=[x] memory:notes=[] *=[q,x] tree=[]
Stacked Overlay memory:notes:retract session::one => memory:=[x] session:=[q] session:a=[x] memory:notes=[] *=[q,x] tree=[]
Stacked Overlay memory:notes:retract session::retract => memory:=[x] session:=[] session:a=[x] memory:notes=[] *=[x] tree=[]
Stacked Overlay memory:notes:retract session:a:many => memory:=[x] session:=[x] session:a=[q,x] memory:notes=[] *=[q,x] tree=[]
Stacked Overlay memory:notes:retract session:a:one => memory:=[x] session:=[x] session:a=[q] memory:notes=[] *=[q,x] tree=[]
Stacked Overlay memory:notes:retract session:a:retract => memory:=[x] session:=[x] session:a=[] memory:notes=[] *=[x] tree=[]
Stacked Overlay session::many memory::many => memory:=[q,x] session:=[p,x] session:a=[x] memory:notes=[] *=[p,q,x] tree=[q]
Stacked Overlay session::many memory::one => memory:=[q,x] session:=[p,x] session:a=[x] memory:notes=[] *=[p,q,x] tree=[q]
Stacked Overlay session::many memory::retract => memory:=[] session:=[p,x] session:a=[x] memory:notes=[] *=[p,x] tree=[]
Stacked Overlay session::many memory:notes:many => memory:=[x] session:=[p,x] session:a=[x] memory:notes=[q] *=[p,q,x] tree=[]
Stacked Overlay session::many memory:notes:one => memory:=[x] session:=[p,x] session:a=[x] memory:notes=[q] *=[p,q,x] tree=[]
Stacked Overlay session::many memory:notes:retract => memory:=[x] session:=[p,x] session:a=[x] memory:notes=[] *=[p,x] tree=[]
Stacked Overlay session::many session:a:many => memory:=[x] session:=[p,x] session:a=[q,x] memory:notes=[] *=[p,q,x] tree=[]
Stacked Overlay session::many session:a:one => memory:=[x] session:=[p,x] session:a=[q] memory:notes=[] *=[p,q,x] tree=[]
Stacked Overlay session::many session:a:retract => memory:=[x] session:=[p,x] session:a=[] memory:notes=[] *=[p,x] tree=[]
Stacked Overlay session::one memory::many => memory:=[q,x] session:=[p] session:a=[x] memory:notes=[] *=[p,q,x] tree=[q]
Stacked Overlay session::one memory::one => memory:=[q,x] session:=[p] session:a=[x] memory:notes=[] *=[p,q,x] tree=[q]
Stacked Overlay session::one memory::retract => memory:=[] session:=[p] session:a=[x] memory:notes=[] *=[p,x] tree=[]
Stacked Overlay session::one memory:notes:many => memory:=[x] session:=[p] session:a=[x] memory:notes=[q] *=[p,q,x] tree=[]
Stacked Overlay session::one memory:notes:one => memory:=[x] session:=[p] session:a=[x] memory:notes=[q] *=[p,q,x] tree=[]
Stacked Overlay session::one memory:notes:retract => memory:=[x] session:=[p] session:a=[x] memory:notes=[] *=[p,x] tree=[]
Stacked Overlay session::one session:a:many => memory:=[x] session:=[p] session:a=[q,x] memory:notes=[] *=[p,q,x] tree=[]
Stacked Overlay session::one session:a:one => memory:=[x] session:=[p] session:a=[q] memory:notes=[] *=[p,q,x] tree=[]
Stacked Overlay session::one session:a:retract => memory:=[x] session:=[p] session:a=[] memory:notes=[] *=[p,x] tree=[]
Stacked Overlay session::retract memory::many => memory:=[q,x] session:=[] session:a=[x] memory:notes=[] *=[q,x] tree=[q]
Stacked Overlay session::retract memory::one => memory:=[q,x] session:=[] session:a=[x] memory:notes=[] *=[q,x] tree=[q]
Stacked Overlay session::retract memory::retract => memory:=[] session:=[] session:a=[x] memory:notes=[] *=[x] tree=[]
Stacked Overlay session::retract memory:notes:many => memory:=[x] session:=[] session:a=[x] memory:notes=[q] *=[q,x] tree=[]
Stacked Overlay session::retract memory:notes:one => memory:=[x] session:=[] session:a=[x] memory:notes=[q] *=[q,x] tree=[]
Stacked Overlay session::retract memory:notes:retract => memory:=[x] session:=[] session:a=[x] memory:notes=[] *=[x] tree=[]
Stacked Overlay session::retract session:a:many => memory:=[x] session:=[] session:a=[q,x] memory:notes=[] *=[q,x] tree=[]
Stacked Overlay session::retract session:a:one => memory:=[x] session:=[] session:a=[q] memory:notes=[] *=[q,x] tree=[]
Stacked Overlay session::retract session:a:retract => memory:=[x] session:=[] session:a=[] memory:notes=[] *=[x] tree=[]
Stacked Overlay session:a:many memory::many => memory:=[q,x] session:=[x] session:a=[p,x] memory:notes=[] *=[p,q,x] tree=[q]
Stacked Overlay session:a:many memory::one => memory:=[q,x] session:=[x] session:a=[p,x] memory:notes=[] *=[p,q,x] tree=[q]
Stacked Overlay session:a:many memory::retract => memory:=[] session:=[x] session:a=[p,x] memory:notes=[] *=[p,x] tree=[]
Stacked Overlay session:a:many memory:notes:many => memory:=[x] session:=[x] session:a=[p,x] memory:notes=[q] *=[p,q,x] tree=[]
Stacked Overlay session:a:many memory:notes:one => memory:=[x] session:=[x] session:a=[p,x] memory:notes=[q] *=[p,q,x] tree=[]
Stacked Overlay session:a:many memory:notes:retract => memory:=[x] session:=[x] session:a=[p,x] memory:notes=[] *=[p,x] tree=[]
Stacked Overlay session:a:many session::many => memory:=[x] session:=[q,x] session:a=[p,x] memory:notes=[] *=[p,q,x] tree=[]
Stacked Overlay session:a:many session::one => memory:=[x] session:=[q] session:a=[p,x] memory:notes=[] *=[p,q,x] tree=[]
Stacked Overlay session:a:many session::retract => memory:=[x] session:=[] session:a=[p,x] memory:notes=[] *=[p,x] tree=[]
Stacked Overlay session:a:one memory::many => memory:=[q,x] session:=[x] session:a=[p] memory:notes=[] *=[p,q,x] tree=[q]
Stacked Overlay session:a:one memory::one => memory:=[q,x] session:=[x] session:a=[p] memory:notes=[] *=[p,q,x] tree=[q]
Stacked Overlay session:a:one memory::retract => memory:=[] session:=[x] session:a=[p] memory:notes=[] *=[p,x] tree=[]
Stacked Overlay session:a:one memory:notes:many => memory:=[x] session:=[x] session:a=[p] memory:notes=[q] *=[p,q,x] tree=[]
Stacked Overlay session:a:one memory:notes:one => memory:=[x] session:=[x] session:a=[p] memory:notes=[q] *=[p,q,x] tree=[]
Stacked Overlay session:a:one memory:notes:retract => memory:=[x] session:=[x] session:a=[p] memory:notes=[] *=[p,x] tree=[]
Stacked Overlay session:a:one session::many => memory:=[x] session:=[q,x] session:a=[p] memory:notes=[] *=[p,q,x] tree=[]
Stacked Overlay session:a:one session::one => memory:=[x] session:=[q] session:a=[p] memory:notes=[] *=[p,q,x] tree=[]
Stacked Overlay session:a:one session::retract => memory:=[x] session:=[] session:a=[p] memory:notes=[] *=[p,x] tree=[]
Stacked Overlay session:a:retract memory::many => memory:=[q,x] session:=[x] session:a=[] memory:notes=[] *=[q,x] tree=[q]
Stacked Overlay session:a:retract memory::one => memory:=[q,x] session:=[x] session:a=[] memory:notes=[] *=[q,x] tree=[q]
Stacked Overlay session:a:retract memory::retract => memory:=[] session:=[x] session:a=[] memory:notes=[] *=[x] tree=[]
Stacked Overlay session:a:retract memory:notes:many => memory:=[x] session:=[x] session:a=[] memory:notes=[q] *=[q,x] tree=[]
Stacked Overlay session:a:retract memory:notes:one => memory:=[x] session:=[x] session:a=[] memory:notes=[q] *=[q,x] tree=[]
Stacked Overlay session:a:retract memory:notes:retract => memory:=[x] session:=[x] session:a=[] memory:notes=[] *=[x] tree=[]
Stacked Overlay session:a:retract session::many => memory:=[x] session:=[q,x] session:a=[] memory:notes=[] *=[q,x] tree=[]
Stacked Overlay session:a:retract session::one => memory:=[x] session:=[q] session:a=[] memory:notes=[] *=[q,x] tree=[]
Stacked Overlay session:a:retract session::retract => memory:=[x] session:=[] session:a=[] memory:notes=[] *=[x] tree=[]
Stacked Tree memory::many memory:notes:many => memory:=[p,x] session:=[] session:a=[] memory:notes=[q,x] *=[p,q,x] tree=[p,x]
Stacked Tree memory::many memory:notes:one => memory:=[p,x] session:=[] session:a=[] memory:notes=[q] *=[p,q,x] tree=[p,x]
Stacked Tree memory::many memory:notes:retract => memory:=[p,x] session:=[] session:a=[] memory:notes=[] *=[p,x] tree=[p,x]
Stacked Tree memory::many session::many => memory:=[p,x] session:=[q] session:a=[] memory:notes=[x] *=[p,q,x] tree=[p,x]
Stacked Tree memory::many session::one => memory:=[p,x] session:=[q] session:a=[] memory:notes=[x] *=[p,q,x] tree=[p,x]
Stacked Tree memory::many session::retract => memory:=[p] session:=[] session:a=[] memory:notes=[] *=[p] tree=[p,x]
Stacked Tree memory::many session:a:many => memory:=[p,x] session:=[] session:a=[q] memory:notes=[x] *=[p,q,x] tree=[p,x]
Stacked Tree memory::many session:a:one => memory:=[p,x] session:=[] session:a=[q] memory:notes=[x] *=[p,q,x] tree=[p,x]
Stacked Tree memory::many session:a:retract => memory:=[p] session:=[] session:a=[] memory:notes=[] *=[p] tree=[p,x]
Stacked Tree memory::one memory:notes:many => memory:=[p] session:=[] session:a=[] memory:notes=[q,x] *=[p,q,x] tree=[p]
Stacked Tree memory::one memory:notes:one => memory:=[p] session:=[] session:a=[] memory:notes=[q] *=[p,q] tree=[p]
Stacked Tree memory::one memory:notes:retract => memory:=[p] session:=[] session:a=[] memory:notes=[] *=[p] tree=[p]
Stacked Tree memory::one session::many => memory:=[p] session:=[q] session:a=[] memory:notes=[x] *=[p,q,x] tree=[p]
Stacked Tree memory::one session::one => memory:=[p] session:=[q] session:a=[] memory:notes=[x] *=[p,q,x] tree=[p]
Stacked Tree memory::one session::retract => memory:=[p] session:=[] session:a=[] memory:notes=[] *=[p] tree=[p]
Stacked Tree memory::one session:a:many => memory:=[p] session:=[] session:a=[q] memory:notes=[x] *=[p,q,x] tree=[p]
Stacked Tree memory::one session:a:one => memory:=[p] session:=[] session:a=[q] memory:notes=[x] *=[p,q,x] tree=[p]
Stacked Tree memory::one session:a:retract => memory:=[p] session:=[] session:a=[] memory:notes=[] *=[p] tree=[p]
Stacked Tree memory::retract memory:notes:many => memory:=[] session:=[] session:a=[] memory:notes=[q,x] *=[q,x] tree=[]
Stacked Tree memory::retract memory:notes:one => memory:=[] session:=[] session:a=[] memory:notes=[q] *=[q] tree=[]
Stacked Tree memory::retract memory:notes:retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Tree memory::retract session::many => memory:=[] session:=[q] session:a=[] memory:notes=[x] *=[q,x] tree=[]
Stacked Tree memory::retract session::one => memory:=[] session:=[q] session:a=[] memory:notes=[x] *=[q,x] tree=[]
Stacked Tree memory::retract session::retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Tree memory::retract session:a:many => memory:=[] session:=[] session:a=[q] memory:notes=[x] *=[q,x] tree=[]
Stacked Tree memory::retract session:a:one => memory:=[] session:=[] session:a=[q] memory:notes=[x] *=[q,x] tree=[]
Stacked Tree memory::retract session:a:retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Tree memory:notes:many memory::many => memory:=[q,x] session:=[] session:a=[] memory:notes=[p,x] *=[p,q,x] tree=[q,x]
Stacked Tree memory:notes:many memory::one => memory:=[q] session:=[] session:a=[] memory:notes=[p,x] *=[p,q,x] tree=[q]
Stacked Tree memory:notes:many memory::retract => memory:=[] session:=[] session:a=[] memory:notes=[p,x] *=[p,x] tree=[]
Stacked Tree memory:notes:many session::many => memory:=[x] session:=[q] session:a=[] memory:notes=[p,x] *=[p,q,x] tree=[x]
Stacked Tree memory:notes:many session::one => memory:=[x] session:=[q] session:a=[] memory:notes=[p,x] *=[p,q,x] tree=[x]
Stacked Tree memory:notes:many session::retract => memory:=[] session:=[] session:a=[] memory:notes=[p] *=[p] tree=[x]
Stacked Tree memory:notes:many session:a:many => memory:=[x] session:=[] session:a=[q] memory:notes=[p,x] *=[p,q,x] tree=[x]
Stacked Tree memory:notes:many session:a:one => memory:=[x] session:=[] session:a=[q] memory:notes=[p,x] *=[p,q,x] tree=[x]
Stacked Tree memory:notes:many session:a:retract => memory:=[] session:=[] session:a=[] memory:notes=[p] *=[p] tree=[x]
Stacked Tree memory:notes:one memory::many => memory:=[q,x] session:=[] session:a=[] memory:notes=[p] *=[p,q,x] tree=[q,x]
Stacked Tree memory:notes:one memory::one => memory:=[q] session:=[] session:a=[] memory:notes=[p] *=[p,q] tree=[q]
Stacked Tree memory:notes:one memory::retract => memory:=[] session:=[] session:a=[] memory:notes=[p] *=[p] tree=[]
Stacked Tree memory:notes:one session::many => memory:=[x] session:=[q] session:a=[] memory:notes=[p] *=[p,q,x] tree=[x]
Stacked Tree memory:notes:one session::one => memory:=[x] session:=[q] session:a=[] memory:notes=[p] *=[p,q,x] tree=[x]
Stacked Tree memory:notes:one session::retract => memory:=[] session:=[] session:a=[] memory:notes=[p] *=[p] tree=[x]
Stacked Tree memory:notes:one session:a:many => memory:=[x] session:=[] session:a=[q] memory:notes=[p] *=[p,q,x] tree=[x]
Stacked Tree memory:notes:one session:a:one => memory:=[x] session:=[] session:a=[q] memory:notes=[p] *=[p,q,x] tree=[x]
Stacked Tree memory:notes:one session:a:retract => memory:=[] session:=[] session:a=[] memory:notes=[p] *=[p] tree=[x]
Stacked Tree memory:notes:retract memory::many => memory:=[q,x] session:=[] session:a=[] memory:notes=[] *=[q,x] tree=[q,x]
Stacked Tree memory:notes:retract memory::one => memory:=[q] session:=[] session:a=[] memory:notes=[] *=[q] tree=[q]
Stacked Tree memory:notes:retract memory::retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Tree memory:notes:retract session::many => memory:=[x] session:=[q] session:a=[] memory:notes=[] *=[q,x] tree=[x]
Stacked Tree memory:notes:retract session::one => memory:=[x] session:=[q] session:a=[] memory:notes=[] *=[q,x] tree=[x]
Stacked Tree memory:notes:retract session::retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[x]
Stacked Tree memory:notes:retract session:a:many => memory:=[x] session:=[] session:a=[q] memory:notes=[] *=[q,x] tree=[x]
Stacked Tree memory:notes:retract session:a:one => memory:=[x] session:=[] session:a=[q] memory:notes=[] *=[q,x] tree=[x]
Stacked Tree memory:notes:retract session:a:retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[x]
Stacked Tree session::many memory::many => memory:=[q,x] session:=[p] session:a=[] memory:notes=[x] *=[p,q,x] tree=[q,x]
Stacked Tree session::many memory::one => memory:=[q] session:=[p] session:a=[] memory:notes=[x] *=[p,q,x] tree=[q]
Stacked Tree session::many memory::retract => memory:=[] session:=[p] session:a=[] memory:notes=[x] *=[p,x] tree=[]
Stacked Tree session::many memory:notes:many => memory:=[x] session:=[p] session:a=[] memory:notes=[q,x] *=[p,q,x] tree=[x]
Stacked Tree session::many memory:notes:one => memory:=[x] session:=[p] session:a=[] memory:notes=[q] *=[p,q,x] tree=[x]
Stacked Tree session::many memory:notes:retract => memory:=[x] session:=[p] session:a=[] memory:notes=[] *=[p,x] tree=[x]
Stacked Tree session::many session:a:many => memory:=[x] session:=[p] session:a=[q] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Tree session::many session:a:one => memory:=[x] session:=[p] session:a=[q] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Tree session::many session:a:retract => memory:=[] session:=[p] session:a=[] memory:notes=[] *=[p] tree=[x]
Stacked Tree session::one memory::many => memory:=[q,x] session:=[p] session:a=[] memory:notes=[x] *=[p,q,x] tree=[q,x]
Stacked Tree session::one memory::one => memory:=[q] session:=[p] session:a=[] memory:notes=[x] *=[p,q,x] tree=[q]
Stacked Tree session::one memory::retract => memory:=[] session:=[p] session:a=[] memory:notes=[x] *=[p,x] tree=[]
Stacked Tree session::one memory:notes:many => memory:=[x] session:=[p] session:a=[] memory:notes=[q,x] *=[p,q,x] tree=[x]
Stacked Tree session::one memory:notes:one => memory:=[x] session:=[p] session:a=[] memory:notes=[q] *=[p,q,x] tree=[x]
Stacked Tree session::one memory:notes:retract => memory:=[x] session:=[p] session:a=[] memory:notes=[] *=[p,x] tree=[x]
Stacked Tree session::one session:a:many => memory:=[x] session:=[p] session:a=[q] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Tree session::one session:a:one => memory:=[x] session:=[p] session:a=[q] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Tree session::one session:a:retract => memory:=[] session:=[p] session:a=[] memory:notes=[] *=[p] tree=[x]
Stacked Tree session::retract memory::many => memory:=[q] session:=[] session:a=[] memory:notes=[] *=[q] tree=[q,x]
Stacked Tree session::retract memory::one => memory:=[q] session:=[] session:a=[] memory:notes=[] *=[q] tree=[q]
Stacked Tree session::retract memory::retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Tree session::retract memory:notes:many => memory:=[] session:=[] session:a=[] memory:notes=[q] *=[q] tree=[x]
Stacked Tree session::retract memory:notes:one => memory:=[] session:=[] session:a=[] memory:notes=[q] *=[q] tree=[x]
Stacked Tree session::retract memory:notes:retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[x]
Stacked Tree session::retract session:a:many => memory:=[] session:=[] session:a=[q] memory:notes=[] *=[q] tree=[x]
Stacked Tree session::retract session:a:one => memory:=[] session:=[] session:a=[q] memory:notes=[] *=[q] tree=[x]
Stacked Tree session::retract session:a:retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[x]
Stacked Tree session:a:many memory::many => memory:=[q,x] session:=[] session:a=[p] memory:notes=[x] *=[p,q,x] tree=[q,x]
Stacked Tree session:a:many memory::one => memory:=[q] session:=[] session:a=[p] memory:notes=[x] *=[p,q,x] tree=[q]
Stacked Tree session:a:many memory::retract => memory:=[] session:=[] session:a=[p] memory:notes=[x] *=[p,x] tree=[]
Stacked Tree session:a:many memory:notes:many => memory:=[x] session:=[] session:a=[p] memory:notes=[q,x] *=[p,q,x] tree=[x]
Stacked Tree session:a:many memory:notes:one => memory:=[x] session:=[] session:a=[p] memory:notes=[q] *=[p,q,x] tree=[x]
Stacked Tree session:a:many memory:notes:retract => memory:=[x] session:=[] session:a=[p] memory:notes=[] *=[p,x] tree=[x]
Stacked Tree session:a:many session::many => memory:=[x] session:=[q] session:a=[p] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Tree session:a:many session::one => memory:=[x] session:=[q] session:a=[p] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Tree session:a:many session::retract => memory:=[] session:=[] session:a=[p] memory:notes=[] *=[p] tree=[x]
Stacked Tree session:a:one memory::many => memory:=[q,x] session:=[] session:a=[p] memory:notes=[x] *=[p,q,x] tree=[q,x]
Stacked Tree session:a:one memory::one => memory:=[q] session:=[] session:a=[p] memory:notes=[x] *=[p,q,x] tree=[q]
Stacked Tree session:a:one memory::retract => memory:=[] session:=[] session:a=[p] memory:notes=[x] *=[p,x] tree=[]
Stacked Tree session:a:one memory:notes:many => memory:=[x] session:=[] session:a=[p] memory:notes=[q,x] *=[p,q,x] tree=[x]
Stacked Tree session:a:one memory:notes:one => memory:=[x] session:=[] session:a=[p] memory:notes=[q] *=[p,q,x] tree=[x]
Stacked Tree session:a:one memory:notes:retract => memory:=[x] session:=[] session:a=[p] memory:notes=[] *=[p,x] tree=[x]
Stacked Tree session:a:one session::many => memory:=[x] session:=[q] session:a=[p] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Tree session:a:one session::one => memory:=[x] session:=[q] session:a=[p] memory:notes=[x] *=[p,q,x] tree=[x]
Stacked Tree session:a:one session::retract => memory:=[] session:=[] session:a=[p] memory:notes=[] *=[p] tree=[x]
Stacked Tree session:a:retract memory::many => memory:=[q] session:=[] session:a=[] memory:notes=[] *=[q] tree=[q,x]
Stacked Tree session:a:retract memory::one => memory:=[q] session:=[] session:a=[] memory:notes=[] *=[q] tree=[q]
Stacked Tree session:a:retract memory::retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[]
Stacked Tree session:a:retract memory:notes:many => memory:=[] session:=[] session:a=[] memory:notes=[q] *=[q] tree=[x]
Stacked Tree session:a:retract memory:notes:one => memory:=[] session:=[] session:a=[] memory:notes=[q] *=[q] tree=[x]
Stacked Tree session:a:retract memory:notes:retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[x]
Stacked Tree session:a:retract session::many => memory:=[] session:=[q] session:a=[] memory:notes=[] *=[q] tree=[x]
Stacked Tree session:a:retract session::one => memory:=[] session:=[q] session:a=[] memory:notes=[] *=[q] tree=[x]
Stacked Tree session:a:retract session::retract => memory:=[] session:=[] session:a=[] memory:notes=[] *=[] tree=[x]
";
