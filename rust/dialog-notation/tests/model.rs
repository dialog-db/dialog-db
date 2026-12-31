//! The write path against a model of what it should leave: every
//! sequence of a few writes, enumerated, applied to a real branch by
//! the crate's driver and read back from the relations themselves,
//! claim by claim. Each sequence is applied two ways, a document for
//! each write and one document of every write, and each way is held to
//! the model exactly.

#![allow(deprecated)]

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;
use dialog_notation::Error;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Three claimed relations — `:r/o` (`:one`), `:r/m*` (`:many`), and `:r/s`
/// (`:one` in a second domain) — and two commands whose rules write them.
const CONCEPT: &str = r#"(concept :r/o :the xyz.r/o :as text)
(concept :r/m :the xyz.r/m :as text)
(concept :r/s :the abc.r/s :as text)
(concept :r/drop :the xyz.r/drop :as {:subject entity})
(concept :r/set :the xyz.r/set :as {:subject entity :to text})
(induce {:when    #{(_ :r/drop! {:subject ?t})
                    (?t :r/o ?v)}
         :retract #{(?t :r/o ?v)}})
(induce {:when    #{(_ :r/drop! {:subject ?t})
                    (?t :r/m* ?v)}
         :retract #{(?t :r/m* ?v)}})
(induce {:when    #{(_ :r/drop! {:subject ?t})
                    (?t :r/s ?v)}
         :retract #{(?t :r/s ?v)}})
(induce {:when   #{(_ :r/set! {:subject ?t :to ?v})}
         :assert #{(?t :r/o ?v) (?t :r/m* ?v) (?t :r/s ?v)}})"#;

/// Each relation: its short name, and whether it is under `:one`.
const FIELDS: [(&str, bool); 3] = [(":r/o", true), (":r/m*", false), (":r/s", true)];

/// One write, of one entity.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    /// All three relations asserted with the same value.
    Assert(&'static str),
    /// All three relations retracted with the same value.
    Retract(&'static str),
    /// `:r/o "A"` asserted on its own.
    Put,
    /// `:r/o "A"` retracted on its own.
    Take,
    /// The command whose rules retract every field of the entity.
    Dropping,
    /// The command whose rule asserts every field with `"A"`.
    Setting,
}

impl Op {
    fn commands(self) -> bool {
        matches!(self, Op::Dropping | Op::Setting)
    }
}

/// The writes at the top level.
const WRITES: [Op; 6] = [
    Op::Assert("A"),
    Op::Assert("B"),
    Op::Retract("A"),
    Op::Retract("B"),
    Op::Put,
    Op::Take,
];

/// The writes a rule makes, a command issued.
const COMMANDS: [Op; 2] = [Op::Dropping, Op::Setting];

/// The form of `op` on the entity `x:{entity}`.
fn form(entity: u32, op: Op) -> String {
    let record =
        |value: &str| format!(r#"(x:{entity} :r/o "{value}" :r/m* "{value}" :r/s "{value}")"#);
    match op {
        Op::Assert(value) => format!("(assert {})", record(value)),
        Op::Retract(value) => format!("(retract {})", record(value)),
        Op::Put => format!(r#"(assert (x:{entity} :r/o "A"))"#),
        Op::Take => format!(r#"(retract (x:{entity} :r/o "A"))"#),
        Op::Dropping => format!("(:r/drop! {{:subject x:{entity}}})"),
        Op::Setting => format!(r#"(:r/set! {{:subject x:{entity} :to "A"}})"#),
    }
}

/// A cell: which of the sequence's two entities, and which field.
type Cell = (usize, usize);

/// A change a transaction makes to a cell, as Dialog-DB is handed it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Change {
    /// Asserted, under `:one` when `true`.
    Assert(&'static str, bool),
    Retract(&'static str),
}

/// What a branch holds: each cell's claims, oldest first.
#[derive(Clone, Default, PartialEq, Debug)]
struct State(BTreeMap<Cell, Vec<&'static str>>);

impl State {
    /// `changes`, one transaction's, applied in order. An assert under
    /// `:one` succeeds the cell's newest claim and keeps the others; one
    /// under `:many` adds; a retract removes that claim.
    fn apply(&mut self, changes: &[(Cell, Change)]) {
        for (cell, change) in changes {
            let claims = self.0.entry(*cell).or_default();
            match change {
                Change::Assert(value, one) => {
                    if *one {
                        claims.pop();
                    }
                    if !claims.contains(value) {
                        claims.push(value);
                    }
                }
                Change::Retract(value) => claims.retain(|claim| claim != value),
            }
        }
        self.0.retain(|_, claims| !claims.is_empty());
    }

    /// Every claim, as a read of its relation says it, of the two
    /// entities named `entities`.
    fn claims(&self, entities: [u32; 2]) -> BTreeSet<String> {
        self.0
            .iter()
            .flat_map(|((which, at), claims)| {
                let (relation, _) = FIELDS[*at];
                let entity = entities[*which];
                claims
                    .iter()
                    .map(move |value| format!(r#"(x:{entity} {relation} "{value}")"#))
            })
            .collect()
    }
}

/// The changes `op` on `which` makes over `view`, what the transaction
/// reads.
fn changes(view: &State, which: usize, op: Op) -> Vec<(Cell, Change)> {
    let mut made = Vec::new();
    for (at, (_, one)) in FIELDS.iter().enumerate() {
        let cell = (which, at);
        match op {
            Op::Assert(value) => made.push((cell, Change::Assert(value, *one))),
            Op::Retract(value) => made.push((cell, Change::Retract(value))),
            Op::Dropping => {
                for value in view.0.get(&cell).into_iter().flatten() {
                    made.push((cell, Change::Retract(value)));
                }
            }
            Op::Put if at == 0 => made.push((cell, Change::Assert("A", *one))),
            Op::Take if at == 0 => made.push((cell, Change::Retract("A"))),
            Op::Setting => made.push((cell, Change::Assert("A", *one))),
            Op::Put | Op::Take => {}
        }
    }
    made
}

/// What each write in a document of its own leaves.
fn apart(sequence: &[(usize, Op)]) -> State {
    let mut state = State::default();
    for (which, op) in sequence {
        let made = changes(&state, *which, *op);
        state.apply(&made);
    }
    state
}

/// Whether one document of `sequence` gives a cell two values under `:one`:
/// its forms have no order, so neither is the later and it is refused.
fn refused(sequence: &[(usize, Op)]) -> bool {
    let mut one: BTreeMap<Cell, &'static str> = BTreeMap::new();
    let none = State::default();
    let writes = sequence.iter().filter(|(_, op)| !op.commands());
    writes
        .flat_map(|(which, op)| changes(&none, *which, *op))
        .any(|(cell, change)| match change {
            Change::Assert(value, true) => one.insert(cell, value).is_some_and(|it| it != value),
            _ => false,
        })
}

/// What every write in one document leaves, by the driver's rule: what the
/// forms retract goes first and what they assert after it, whatever the order
/// they are written in; the commands land at commit, their rules' writes one
/// round read from what the forms left.
fn together(sequence: &[(usize, Op)]) -> State {
    let mut state = State::default();
    if refused(sequence) {
        return state;
    }
    let writes = sequence.iter().filter(|(_, op)| !op.commands());
    let made: Vec<_> = writes
        .flat_map(|(which, op)| changes(&state, *which, *op))
        .collect();
    let (gone, stand): (Vec<_>, Vec<_>) =
        (made.into_iter()).partition(|(_, change)| matches!(change, Change::Retract(_)));
    state.apply(&gone);
    state.apply(&stand);
    // The round the commands fire in: each rule reads what the forms
    // left, and a claim one rule retracts and another asserts is held.
    // Under `:one` a rule's write succeeds the cell's newest claim, one
    // a form of the same document wrote too (#872).
    let mut round = Vec::new();
    for which in 0..2 {
        let issued = |command: Op| sequence.contains(&(which, command));
        let mut retracted = if issued(Op::Dropping) {
            changes(&state, which, Op::Dropping)
        } else {
            Vec::new()
        };
        if issued(Op::Setting) {
            let set = changes(&state, which, Op::Setting);
            retracted.retain(|(cell, change)| {
                !set.iter().any(|(at, set)| {
                    at == cell
                        && matches!((change, set), (Change::Retract(a), Change::Assert(b, _)) if a == b)
                })
            });
            round.extend(retracted);
            round.extend(set);
        } else {
            round.extend(retracted);
        }
    }
    state.apply(&round);
    state
}

/// Every sequence of `length` writes or fewer of `alphabet` over the two
/// entities, one of each pair that differ only by which entity is which:
/// the first write is of the first entity.
fn sequences(alphabet: &[Op], length: usize) -> Vec<Vec<(usize, Op)>> {
    let symbols: Vec<(usize, Op)> = [0, 1]
        .into_iter()
        .flat_map(|which| alphabet.iter().map(move |op| (which, *op)))
        .collect();
    let mut all = Vec::new();
    let mut last: Vec<Vec<(usize, Op)>> = vec![Vec::new()];
    for _ in 0..length {
        let mut next = Vec::new();
        for sequence in &last {
            for symbol in &symbols {
                if sequence.is_empty() && symbol.0 != 0 {
                    continue;
                }
                let mut longer = sequence.clone();
                longer.push(*symbol);
                next.push(longer);
            }
        }
        all.extend(next.iter().cloned());
        last = next;
    }
    all
}

/// The writes of `sequence` as forms, `entities` the two it is of.
fn forms(sequence: &[(usize, Op)], entities: [u32; 2]) -> Vec<String> {
    sequence
        .iter()
        .map(|(which, op)| form(entities[*which], *op))
        .collect()
}

/// Every claim the branch holds of the concept's attributes, read from
/// each attribute's relation, by entity.
async fn held(notebook: &mut Notebook) -> Result<BTreeMap<String, BTreeSet<String>>> {
    let mut all: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (relation, _) in FIELDS {
        let read = format!("(select (?e {relation} ?v))");
        for claim in notebook.submit(&read).await?.0 {
            let entity = claim
                .trim_start_matches('(')
                .split_whitespace()
                .next()
                .unwrap_or_default()
                .to_string();
            all.entry(entity).or_default().insert(claim);
        }
    }
    Ok(all)
}

/// A sequence that left what the model did not.
#[derive(Debug)]
#[allow(dead_code)]
struct Differs {
    forms: Vec<String>,
    model: BTreeSet<String>,
    branch: BTreeSet<String>,
}

/// Each sequence of `alphabet` up to `length` whose place in the
/// enumeration is `shard` modulo `shards`, applied both ways on one
/// branch, each on entities of its own, and held to the model, saying
/// the shortest that differs; and how many sequences the command rule
/// makes leave one thing as a document each and another as one
/// document.
async fn hold(alphabet: &[Op], length: usize, shard: usize, shards: usize) -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CONCEPT).await?;
    let all: Vec<_> = sequences(alphabet, length)
        .into_iter()
        .enumerate()
        .filter(|(at, _)| at % shards == shard)
        .map(|(_, sequence)| sequence)
        .collect();
    let entities = |at: usize, way: u32| {
        let base = (at as u32) * 4 + way * 2 + 1;
        [base, base + 1]
    };
    for (at, sequence) in all.iter().enumerate() {
        for form in forms(sequence, entities(at, 0)) {
            notebook.submit(&form).await?;
        }
        let text = forms(sequence, entities(at, 1)).join("\n");
        match notebook.submit(&text).await {
            Err(error) if refused(sequence) => assert!(
                matches!(error.downcast_ref::<Error>(), Some(Error::TwoWritten(..))),
                "{text}: {error:#}"
            ),
            landed => {
                landed?;
                assert!(!refused(sequence), "{text} says two values of one cell");
            }
        }
    }
    let held = held(&mut notebook).await?;
    let of = |pair: [u32; 2]| -> BTreeSet<String> {
        pair.iter()
            .flat_map(|entity| {
                held.get(&format!("x:{entity}"))
                    .cloned()
                    .unwrap_or_default()
            })
            .collect()
    };
    let (mut apart_differ, mut together_differ) = (Vec::new(), Vec::new());
    let mut at_commit = 0;
    for (at, sequence) in all.iter().enumerate() {
        let pair = entities(at, 0);
        let model = apart(sequence).claims(pair);
        let branch = of(pair);
        if branch != model {
            apart_differ.push(Differs {
                forms: forms(sequence, pair),
                model,
                branch,
            });
        }
        let pair = entities(at, 1);
        let model = together(sequence).claims(pair);
        if model != apart(sequence).claims(pair) {
            at_commit += 1;
        }
        let branch = of(pair);
        if branch != model {
            together_differ.push(Differs {
                forms: forms(sequence, pair),
                model,
                branch,
            });
        }
    }
    apart_differ.sort_by_key(|differs| differs.forms.len());
    together_differ.sort_by_key(|differs| differs.forms.len());
    println!(
        "{} sequences up to {length} of {} writes: {at_commit} leave apart what they do not \
         together, by the command rule",
        all.len(),
        alphabet.len()
    );
    assert!(
        apart_differ.is_empty(),
        "{} sequences, a document each write, differ; the shortest: {:#?}",
        apart_differ.len(),
        apart_differ.first()
    );
    assert!(
        together_differ.is_empty(),
        "{} sequences, one document, differ; the shortest: {:#?}",
        together_differ.len(),
        together_differ.first()
    );
    Ok(())
}

/// The sequences of a few writes, at the top level and through the
/// commands' rules, whose place is `shard` modulo [`SHARDS`]: the four
/// shards together are every sequence. Each shard is a test of its own,
/// so none runs past a browser test's time limit: the rules the commands
/// fire, one for each relation, make a sequence dearer than writes alone.
async fn hold_with_commands(shard: usize) -> Result<()> {
    let alphabet: Vec<Op> = WRITES.iter().chain(COMMANDS.iter()).copied().collect();
    hold(&alphabet, LENGTH_WITH_COMMANDS, shard, SHARDS).await
}

/// [`hold_with_commands`], the first shard.
#[dialog_common::test]
async fn it_leaves_what_the_model_of_writes_and_commands_leaves() -> Result<()> {
    hold_with_commands(0).await
}

/// [`hold_with_commands`], the second shard.
#[dialog_common::test]
async fn it_leaves_what_the_model_of_writes_and_commands_leaves_second() -> Result<()> {
    hold_with_commands(1).await
}

/// [`hold_with_commands`], the third shard.
#[dialog_common::test]
async fn it_leaves_what_the_model_of_writes_and_commands_leaves_third() -> Result<()> {
    hold_with_commands(2).await
}

/// [`hold_with_commands`], the fourth shard.
#[dialog_common::test]
async fn it_leaves_what_the_model_of_writes_and_commands_leaves_fourth() -> Result<()> {
    hold_with_commands(3).await
}

/// Every sequence of a few more writes at the top level.
#[dialog_common::test]
async fn it_leaves_what_the_model_of_writes_leaves() -> Result<()> {
    hold(&WRITES, LENGTH, 0, 1).await
}

/// The shards the sequences with commands are held in.
const SHARDS: usize = 4;

const LENGTH_WITH_COMMANDS: usize = 3;
const LENGTH: usize = 3;
