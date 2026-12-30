//! A single-valued write replaces what a reader of the written value's
//! type reads, and nothing else, in every layer alike: a number written
//! through one claim of a relation leaves the text written through
//! another, and a read that names no type answers the last written. The
//! primary, a durable layer, the stack's session, a session layer and a
//! branch's overlay all answer what the primary does, whether a commit
//! writes, a rule a command fires, or a rule a message fires.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::slice::from_ref;

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value, ValueDataType};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, Cardinality as Read, ConceptQuery, InductiveRule, Parameters, Premise,
    Proposition, Term,
};
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::stack::Subscriber;
use crate::{Branch, Download, LayerDeclaration, LayerType, Stack};

/// The layers beside the primary, which answer as it does.
const LAYERS: [&str; 3] = ["memory:notes", "session:", "session:state"];

/// The types the cell is read as, each a claim of the one relation.
const TYPES: [&str; 5] = ["text", "integer", "float", "entity", "any"];

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

fn text(text: &str) -> Value {
    Value::String(text.into())
}

/// One write of the cell: a value under cardinality one, a value under
/// many, or a retraction.
#[derive(Clone, Debug)]
enum Write {
    Put(Value),
    Add(Value),
    Take(Value),
}
use Write::{Add, Put, Take};

/// How a program's writes are made: by the commit itself, by a rule a
/// dispatched command fires, or by a rule a message sent to a channel
/// fires. A rule makes the single-valued writes; the commit the others.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Writer {
    Commit,
    Command,
    Message,
}

/// The programs, each a run of writes of the one cell, and what the text,
/// integer, float and entity claims of it and a read of no type then read.
fn programs() -> Vec<(Vec<Write>, [Vec<Value>; 5])> {
    let int = |number: i64| Value::SignedInt(number.into());
    let case = |name: &str| Value::Entity(entity(name));
    let none = Vec::new;
    let float = |number: f64| Value::Float(number);
    let mut programs = vec![
        // A text and a number, in both orders, and the second taken back.
        (
            vec![Put(text("v")), Put(int(-7))],
            [
                vec![text("v")],
                vec![int(-7)],
                vec![float(-7.0)],
                none(),
                vec![int(-7)],
            ],
        ),
        (
            vec![Put(int(-7)), Put(text("v"))],
            [
                vec![text("v")],
                vec![int(-7)],
                vec![float(-7.0)],
                none(),
                vec![text("v")],
            ],
        ),
        (
            vec![Put(text("v")), Put(int(-8))],
            [
                vec![text("v")],
                vec![int(-8)],
                vec![float(-8.0)],
                none(),
                vec![int(-8)],
            ],
        ),
        (
            vec![Put(int(-8)), Put(text("v"))],
            [
                vec![text("v")],
                vec![int(-8)],
                vec![float(-8.0)],
                none(),
                vec![text("v")],
            ],
        ),
        (
            vec![Put(text("v")), Put(int(-7)), Take(int(-7))],
            [vec![text("v")], none(), none(), none(), vec![text("v")]],
        ),
        (
            vec![Put(int(-7)), Put(text("v")), Take(text("v"))],
            [
                none(),
                vec![int(-7)],
                vec![float(-7.0)],
                none(),
                vec![int(-7)],
            ],
        ),
        // Each still replaces the value of its own type.
        (
            vec![Put(text("v")), Put(int(-7)), Put(text("w")), Put(int(-8))],
            [
                vec![text("w")],
                vec![int(-8)],
                vec![float(-8.0)],
                none(),
                vec![int(-8)],
            ],
        ),
        // A case of a listing beside a text, and a case replacing another.
        (
            vec![Put(text("v")), Put(case("case:a")), Put(case("case:b"))],
            [
                vec![text("v")],
                none(),
                none(),
                vec![case("case:b")],
                vec![case("case:b")],
            ],
        ),
        // Numbers are one kind, whichever claim writes them: one replaces
        // another, a near one too where the write says no type (see
        // [`by_rule`]).
        (
            vec![Put(float(-4.5)), Put(int(-7))],
            [
                none(),
                vec![int(-7)],
                vec![float(-7.0)],
                none(),
                vec![int(-7)],
            ],
        ),
        (
            vec![Put(float(-4.5)), Put(int(-5))],
            [
                none(),
                vec![int(-5)],
                vec![float(-5.0)],
                none(),
                vec![int(-5)],
            ],
        ),
        // A number the cell holds already is written again after a text: it
        // is the last (#1542). Another number beside it, near enough that
        // the written one's type reads it as that, is no holder of it
        // (#1145).
        (
            vec![Add(float(4.3)), Add(int(4)), Add(text("w")), Put(int(4))],
            [
                vec![text("w")],
                vec![int(4)],
                vec![float(4.0)],
                none(),
                vec![int(4)],
            ],
        ),
        // So is any value written again after one of another type.
        (
            vec![Put(int(-7)), Put(text("v")), Put(int(-7))],
            [
                vec![text("v")],
                vec![int(-7)],
                vec![float(-7.0)],
                none(),
                vec![int(-7)],
            ],
        ),
        (
            vec![Put(text("v")), Put(int(-7)), Put(text("v"))],
            [
                vec![text("v")],
                vec![int(-7)],
                vec![float(-7.0)],
                none(),
                vec![text("v")],
            ],
        ),
        (
            vec![Put(case("case:a")), Put(text("v")), Put(case("case:a"))],
            [
                vec![text("v")],
                none(),
                none(),
                vec![case("case:a")],
                vec![case("case:a")],
            ],
        ),
        (
            vec![Put(int(-7)), Put(text("v")), Put(int(-7)), Put(text("v"))],
            [
                vec![text("v")],
                vec![int(-7)],
                vec![float(-7.0)],
                none(),
                vec![text("v")],
            ],
        ),
    ];
    // Two rows that hold the one number, added in either order, and it
    // written as either. A read of `any` answers what was written last, the
    // 4.0 where that is a 4.0: the write succeeds the row it finds, whichever
    // of the two that is, as any write of a cell of one value does, and does
    // not leave the older spelling to answer for it.
    for (first, second) in [(float(4.0), int(4)), (int(4), float(4.0))] {
        for again in [&first, &second] {
            programs.push((
                vec![
                    Add(first.clone()),
                    Add(second.clone()),
                    Add(text("w")),
                    Put(again.clone()),
                ],
                [
                    vec![text("w")],
                    vec![int(4)],
                    vec![float(4.0)],
                    none(),
                    vec![again.clone()],
                ],
            ));
        }
    }
    // A value the cell holds already beside others is written again, and
    // replaces the one a read returned (#1291): whichever of three values,
    // added in whichever order.
    for (first, second, third) in [("p", "q", "r"), ("q", "r", "p"), ("r", "p", "q")] {
        for again in [first, second, third] {
            programs.push((
                vec![
                    Add(text(first)),
                    Add(text(second)),
                    Add(text(third)),
                    Put(text(again)),
                ],
                [vec![text(again)], none(), none(), none(), vec![text(again)]],
            ));
        }
    }
    programs
}

/// What `program` leaves where a rule makes its writes, which says the type
/// it writes through: an integer reads the -4.5 as -5 already, so a -5
/// written through it changes nothing (#1510), and nor does a number its type
/// reads already under a newer text, which it does not see. A commit's own
/// write says none, and leaves what [`programs`] says. So does a rule's write
/// of a text or an entity: a type is kept with a number alone.
fn by_rule(program: &[Write]) -> Option<[Vec<Value>; 5]> {
    let int = |number: i64| Value::SignedInt(number.into());
    match program {
        [Put(Value::Float(held)), Put(number)] if *held == -4.5 && *number == int(-5) => Some([
            Vec::new(),
            vec![int(-5)],
            vec![Value::Float(-4.5)],
            Vec::new(),
            vec![Value::Float(-4.5)],
        ]),
        [
            Put(held @ Value::SignedInt(_)),
            Put(over @ Value::String(_)),
            Put(number),
        ] if held == number => Some([
            vec![over.clone()],
            vec![int(-7)],
            vec![Value::Float(-7.0)],
            Vec::new(),
            vec![over.clone()],
        ]),
        [
            ..,
            Add(over @ Value::String(_)),
            Put(Value::SignedInt(_) | Value::Float(_)),
        ] => Some([
            vec![over.clone()],
            vec![int(4)],
            vec![Value::Float(4.0)],
            Vec::new(),
            vec![over.clone()],
        ]),
        _ => None,
    }
}

/// The cell read as `kind` in `layer`, or in every layer of a branch.
fn read(kind: &str, layer: Option<&str>) -> Result<PremiseQuery> {
    let value: Term<Any> = match kind {
        "text" => Term::<Any>::from(&Term::<String>::var("value")),
        "integer" => Term::<Any>::from(&Term::<i64>::var("value")),
        "float" => Term::<Any>::from(&Term::<f64>::var("value")),
        "any" => Term::<Any>::var("value"),
        _ => Term::<Any>::from(&Term::<Entity>::var("value")),
    };
    let mut query = AttributeQuery::new(
        Term::<Relation>::from(Relation::from("p/x".parse::<dialog_corpus::Relation>()?)),
        Term::from(entity("t:0")),
        value,
        Term::blank(),
        Some(Read::One),
    );
    if let Some(layer) = layer {
        query = query.with_layer(Term::Constant(Value::Entity(entity(layer))));
    }
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::from(query))],
        ["value"],
    )?)
}

fn values(rows: &[PremiseRow]) -> Vec<Value> {
    rows.iter()
        .filter_map(|row| row.get("value").cloned())
        .collect()
}

/// Whether `answers`, one read of each of [`TYPES`], are `expected`. A read of
/// `any` names no type for a number, and the primary answers 4 for a stored
/// 4.0 where a session layer answers 4.0 (#1394): it is compared as the number
/// it is, the others as they are written.
fn alike(answers: &[Vec<Value>], expected: &[Vec<Value>]) -> bool {
    let (Some((any, typed)), Some((expected_any, expected_typed))) =
        (answers.split_last(), expected.split_last())
    else {
        return false;
    };
    typed == expected_typed
        && any.len() == expected_any.len()
        && any
            .iter()
            .zip(expected_any)
            .all(|(one, other)| one.reads_as(other))
}

/// `write` of the cell in `layer`, added to `changes`.
fn put(changes: &mut Changes, write: &Write, layer: &str) -> Result<()> {
    let the = "p/x".parse()?;
    let of = entity("t:0");
    match (write.clone(), layer) {
        (Put(value), "memory:") => changes.associate(the, of, value, Cardinality::One),
        (Add(value), "memory:") => changes.associate(the, of, value, Cardinality::Many),
        (Take(value), "memory:") => changes.dissociate(the, of, value),
        (Put(value), _) => {
            changes.associate_in(entity(layer), the, of, value, Cardinality::One);
        }
        (Add(value), _) => {
            changes.associate_in(entity(layer), the, of, value, Cardinality::Many);
        }
        (Take(value), _) => changes.dissociate_in(entity(layer), the, of, value),
    }
    Ok(())
}

/// A stack on a fresh repository whose primary declares `memory:notes`.
async fn stack<S: PeerSpace>((session, peer): &(Peer<S, Session>, Peer<S>)) -> Result<Stack> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(
            entity("memory:notes"),
            LayerType::Branch,
        ))
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(branch.stack().perform(session).await?)
}

/// The relation a command's value of `value`'s type is under.
fn command_relation(value: &Value) -> &'static str {
    match value {
        Value::String(_) => "cmd.put/text",
        Value::Entity(_) => "cmd.put/case",
        Value::Float(_) => "cmd.put/float",
        _ => "cmd.put/integer",
    }
}

/// The rules that write a command's value into the cell of its target in
/// `layer`, one for each type of value.
fn rules(layer: &str) -> Result<Vec<InductiveRule>> {
    let var = |name: &str| json!({ "?": { "name": name } });
    [
        ("cmd.put/text", "Text"),
        ("cmd.put/case", "Entity"),
        ("cmd.put/float", "Float"),
        ("cmd.put/integer", "SignedInteger"),
    ]
    .iter()
    .map(|(the, kind)| {
        Ok(serde_json::from_value(json!({
            "assert!": { "with": { "value": {
                "the": "p/x", "as": kind, "cardinality": "one", "in": layer
            } } },
            "when": [{
                "assert": { "with": {
                    "value": { "the": the, "as": kind },
                    "target": { "the": "cmd.put/target", "as": "Entity" }
                } },
                "where": {
                    "this": var("command"),
                    "value": var("value"),
                    "target": var("this")
                }
            }]
        }))?)
    })
    .collect()
}

/// The name of the command that writes `value`.
fn command_name(value: &Value) -> String {
    let hash: String = value.tiebreak()[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("put:{hash}")
}

/// `value` as a command of its own, a row of `channel`.
fn command(changes: &mut Changes, value: &Value, channel: &str) -> Result<()> {
    let relation = command_relation(value);
    let this = entity(&command_name(value));
    let rows = [
        (relation, value.clone()),
        ("cmd.put/target", Value::Entity(entity("t:0"))),
    ];
    for (the, is) in rows {
        let (channel, this) = (entity(channel), this.clone());
        changes.associate_in(channel, the.parse()?, this, is, Cardinality::Many);
    }
    Ok(())
}

/// What a concept whose field reads the last value of the cell in `layer`
/// answers, asked anew.
async fn last<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    layer: &str,
) -> Result<Vec<Value>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    let premise = Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate: serde_json::from_value(json!({
            "with": { "value": { "the": "p/x", "pick": "last", "in": layer } }
        }))?,
        terms,
    }));
    let query = PremiseQuery::new(vec![premise], ["value"])?;
    let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
    Ok(values(&rows))
}

/// What each type reads of the cell in `layer`, asked anew.
async fn answers<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    layer: Option<&str>,
) -> Result<Vec<Vec<Value>>> {
    let mut answers = Vec::new();
    for kind in TYPES {
        let query = read(kind, layer)?;
        let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
        answers.push(values(&rows));
    }
    if let Some(layer) = layer {
        assert_eq!(
            last(stack, env, layer).await?,
            answers[4],
            "last in {layer}"
        );
    }
    Ok(answers)
}

/// Subscriptions to the cell read as each type, and what they said so far.
struct Live(Vec<(Subscriber<PremiseQuery>, Vec<Value>)>);

impl Live {
    fn of(stack: &Stack, layer: Option<&str>) -> Result<Self> {
        let mut live = Vec::new();
        for kind in TYPES {
            live.push((stack.subscribe(read(kind, layer)?), Vec::new()));
        }
        Ok(Self(live))
    }

    /// What each type reads now.
    fn poll(&mut self) -> Vec<Vec<Value>> {
        for (reader, held) in &mut self.0 {
            for delta in reader.poll() {
                for gone in values(&delta.retracted) {
                    held.retain(|value| *value != gone);
                }
                held.extend(values(&delta.asserted));
            }
        }
        self.0.iter().map(|(_, held)| held.clone()).collect()
    }
}

/// Numbers that are the same every run (splitmix64).
struct Dice(u64);

impl Dice {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((mixed ^ (mixed >> 31)) % bound as u64) as usize
    }

    /// A write of one of two texts and a number.
    fn write(&mut self) -> Write {
        let value = [text("v"), text("w"), Value::SignedInt((-7i64).into())][self.below(3)].clone();
        match self.below(5) {
            0 | 1 => Add(value),
            2 | 3 => Put(value),
            _ => Take(value),
        }
    }
}

/// What each type reads of the cell in `layer` of a new stack once
/// `batches`, a commit each, are written by `writer`, asked anew; a
/// subscription kept throughout answers the same.
async fn written<S: PeerSpace>(
    peers: &(Peer<S, Session>, Peer<S>),
    batches: &[&[Write]],
    layer: &str,
    writer: Writer,
) -> Result<Vec<Vec<Value>>> {
    let env = &peers.0;
    let stack = stack(peers).await?;
    if writer != Writer::Commit {
        let mut installs = stack.transaction();
        for rule in rules(layer)? {
            installs = installs.assert(rule);
        }
        installs.commit().publish().perform(env).await?;
    }
    let mut live = Live::of(&stack, Some(layer))?;
    stack.settle(env).await?;
    for batch in batches {
        let mut changes = Changes::new();
        for write in *batch {
            match (writer, write) {
                (Writer::Command, Put(value)) => command(&mut changes, value, "channel:")?,
                (Writer::Message, Put(value)) => command(&mut changes, value, "channel:box")?,
                _ => put(&mut changes, write, layer)?,
            }
        }
        stack.assert(changes).perform(env).await?;
        stack.schedule_poll();
        stack.settle(env).await?;
        live.poll();
    }
    let answers = answers(&stack, env, Some(layer)).await?;
    assert_eq!(
        live.poll(),
        answers,
        "live: {batches:?} in {layer} by {writer:?}"
    );
    Ok(answers)
}

/// Every program in every layer, by every writer: its writes one by one
/// read as expected.
async fn writes_alike<S: PeerSpace>(peers: &(Peer<S, Session>, Peer<S>)) -> Result<()> {
    for (program, expected) in programs() {
        let batches: Vec<&[Write]> = program.chunks(1).collect();
        for layer in ["memory:"].iter().chain(&LAYERS) {
            for writer in [Writer::Commit, Writer::Command, Writer::Message] {
                // A rule's write of a value the primary holds already is
                // lost there (#1376). In every other layer it is not.
                let again = matches!(program[0], Add(_));
                if again && *layer == "memory:" && writer != Writer::Commit {
                    continue;
                }
                let answers = written(peers, &batches, layer, writer).await?;
                let expected = by_rule(&program)
                    .filter(|_| writer != Writer::Commit)
                    .unwrap_or_else(|| expected.clone());
                assert!(
                    alike(&answers, &expected),
                    "{program:?} in {layer} by {writer:?}: {answers:?}, not {expected:?}"
                );
            }
        }
    }
    Ok(())
}

/// Two values one commit writes into one cell: in every layer the read is
/// the primary's, whichever of the two is written first, since a commit
/// writes at one time.
async fn commits_at_one_time<S: PeerSpace>(peers: &(Peer<S, Session>, Peer<S>)) -> Result<()> {
    let pairs = [
        [Put(text("v")), Put(Value::SignedInt((-7i64).into()))],
        [Put(text("v")), Put(Value::SignedInt((-8i64).into()))],
        [Put(text("v")), Put(Value::Entity(entity("case:a")))],
        [Add(text("p")), Add(text("q"))],
        [Add(text("r")), Add(text("q"))],
    ];
    for pair in pairs {
        let [one, other] = pair.clone();
        let swapped = [other, one];
        for writer in [Writer::Commit, Writer::Command, Writer::Message] {
            let expected = written(peers, &[&pair], "memory:", writer).await?;
            for layer in ["memory:"].iter().chain(&LAYERS) {
                for batch in [&pair, &swapped] {
                    let answers = written(peers, &[batch], layer, writer).await?;
                    assert_eq!(answers, expected, "{batch:?} in {layer} by {writer:?}");
                }
            }
        }
    }
    Ok(())
}

/// Programs drawn at random, of commits of one to three writes, most of them
/// into a cell that holds rows already: a value it holds is written again,
/// beside another or in its place. Every layer reads what the primary does
/// after each commit, live and asked anew.
async fn commits_into_held_cells<S: PeerSpace>(
    peers: &(Peer<S, Session>, Peer<S>),
    programs: u64,
) -> Result<()> {
    let env = &peers.0;
    let seven = Value::SignedInt((-7i64).into());
    // What the review of #1381 found, before the random ones.
    let mut drawn: Vec<Vec<Vec<Write>>> = Vec::new();
    for (one, other) in [("v", "w"), ("w", "v")] {
        let (one, other) = (text(one), text(other));
        drawn.push(vec![
            vec![Add(one.clone())],
            vec![Add(one.clone()), Add(other.clone())],
        ]);
        drawn.push(vec![
            vec![Add(one.clone())],
            vec![Add(one.clone()), Add(other.clone()), Put(text("x"))],
        ]);
        drawn.push(vec![
            vec![Add(one.clone())],
            vec![Add(other)],
            vec![Put(one), Add(seven.clone())],
        ]);
    }
    for seed in 0..programs {
        let mut dice = Dice(seed);
        let commits = 2 + dice.below(3);
        drawn.push(
            (0..commits)
                .map(|_| (0..=dice.below(3)).map(|_| dice.write()).collect())
                .collect(),
        );
    }
    for program in drawn {
        // A stack for each layer: what is taken back in one layer hides the
        // fact in the layers beneath it.
        let mut expected = Vec::new();
        for layer in ["memory:"].iter().chain(&LAYERS) {
            let stack = stack(peers).await?;
            let mut live = Live::of(&stack, Some(layer))?;
            stack.settle(env).await?;
            for (at, commit) in program.iter().enumerate() {
                let mut changes = Changes::new();
                for write in commit {
                    put(&mut changes, write, layer)?;
                }
                stack.assert(changes).perform(env).await?;
                stack.schedule_poll();
                stack.settle(env).await?;
                let answers = answers(&stack, env, Some(layer)).await?;
                assert_eq!(
                    live.poll(),
                    answers,
                    "live: {program:?} after {at} in {layer}"
                );
                if *layer == "memory:" {
                    expected.push(answers);
                } else {
                    assert_eq!(answers, expected[at], "{program:?} after {at} in {layer}");
                }
            }
        }
    }
    Ok(())
}

/// Writes drawn at random, a commit each, into two session layers by turns:
/// a read across the two answers the last written of what they hold, live
/// and asked anew, also where the write changed nothing its layer reads. A
/// single-valued write of what its layer reads already is none, as in the
/// primary.
async fn reads_across_held_cells<S: PeerSpace>(
    peers: &(Peer<S, Session>, Peer<S>),
    programs: u64,
) -> Result<()> {
    let env = &peers.0;
    let seven = Value::SignedInt((-7i64).into());
    let mut drawn = vec![
        vec![
            (0, Add(text("v"))),
            (0, Add(text("w"))),
            (1, Add(seven)),
            (0, Put(text("v"))),
        ],
        vec![
            (0, Add(text("w"))),
            (1, Add(text("v"))),
            (0, Add(text("w"))),
        ],
        vec![
            (0, Put(text("w"))),
            (1, Put(text("v"))),
            (0, Put(text("w"))),
        ],
    ];
    for seed in 0..programs {
        let mut dice = Dice(seed);
        let writes = 3 + dice.below(4);
        drawn.push((0..writes).map(|_| (dice.below(2), dice.write())).collect());
    }
    for program in drawn {
        let stack = stack(peers).await?;
        let mut live = Live::of(&stack, None)?;
        stack.settle(env).await?;
        // The rows of each layer, oldest first, each with its commit.
        let mut held: [Vec<(usize, Value)>; 2] = [Vec::new(), Vec::new()];
        for (at, (layer, write)) in program.iter().enumerate() {
            let rows = &mut held[*layer];
            let is_text = |value: &Value| matches!(value, Value::String(_));
            match write {
                Take(value) => rows.retain(|(_, held)| held != value),
                Add(value) | Put(value) => {
                    let newest = rows
                        .iter()
                        .rposition(|(_, held)| is_text(held) == is_text(value))
                        .filter(|_| matches!(write, Put(_)));
                    // What the layer reads already is not written. Under a
                    // newer value of another type it does not read it.
                    let last = rows.len();
                    if newest.is_none_or(|at| rows[at].1 != *value || at + 1 != last) {
                        newest.map(|at| rows.remove(at));
                        rows.retain(|(_, held)| held != value);
                        rows.push((at, value.clone()));
                    }
                }
            }
            let mut changes = Changes::new();
            put(&mut changes, write, ["session:a", "session:b"][*layer])?;
            stack.assert(changes).perform(env).await?;
            stack.schedule_poll();
            stack.settle(env).await?;
            let newest = |kind: &dyn Fn(&Value) -> bool| -> Vec<Value> {
                let rows = held.iter().flatten().filter(|(_, value)| kind(value));
                let newest = rows.max_by_key(|(at, _)| *at);
                newest.map(|(_, value)| value.clone()).into_iter().collect()
            };
            let answers = answers(&stack, env, None).await?;
            assert_eq!(answers[0], newest(&is_text), "{program:?} after {at}");
            assert_eq!(answers[4], newest(&|_| true), "{program:?} after {at}");
            assert_eq!(live.poll(), answers, "live: {program:?} after {at}");
        }
    }
    Ok(())
}

/// Three rows whose order within a layer and whose hashes go round: in
/// one session layer a value written before another, in a second layer one
/// whose hash lies between theirs. The last written of all is read across
/// the layers, whatever the layers are named and whichever is written,
/// and so read, first.
async fn reads_the_last_across_layers<S: PeerSpace>(
    peers: &(Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    let mut tags: Vec<Value> = ["p", "q", "r"].map(text).to_vec();
    tags.sort_by_key(Value::tiebreak);
    let [least, middle, greatest] = [&tags[0], &tags[1], &tags[2]];
    let names = ["session:", "session:a", "session:b"];
    for pair in names {
        for lone in names.iter().filter(|name| **name != pair) {
            let writes = [(greatest, pair), (least, pair), (middle, *lone)];
            // The greatest before the least, in one layer; the middle at
            // any place among them.
            for order in [[0, 1, 2], [0, 2, 1], [2, 0, 1]] {
                let stack = stack(peers).await?;
                for at in order {
                    let (value, layer) = writes[at];
                    let mut changes = Changes::new();
                    put(&mut changes, &Add(value.clone()), layer)?;
                    stack.assert(changes).perform(env).await?;
                }
                let last = writes[order[2]].0.clone();
                let answers = answers(&stack, env, None).await?;
                assert_eq!(answers[0], from_ref(&last), "{order:?} {pair} {lone}");
                assert_eq!(answers[4], [last], "{order:?} {pair} {lone}");
            }
        }
    }
    // One commit writes two layers: it writes them at one time.
    for (one, other) in [(least, greatest), (greatest, least)] {
        for flip in [false, true] {
            let stack = stack(peers).await?;
            let mut writes = [(one, "session:a"), (other, "session:b")];
            if flip {
                writes.reverse();
            }
            let mut changes = Changes::new();
            for (value, layer) in writes {
                put(&mut changes, &Put(value.clone()), layer)?;
            }
            stack.assert(changes).perform(env).await?;
            assert_eq!(answers(&stack, env, None).await?[4], from_ref(greatest));
        }
    }
    Ok(())
}

/// Two sessions of one process write at once, and share what numbers their
/// commits: each program, written into a session layer of one while the
/// other writes the programs in the reverse order, reads as it does alone,
/// and so do two layers of one session written by turns.
async fn writes_at_once<S: PeerSpace>(peers: &(Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    let run = async |programs: Vec<(Vec<Write>, [Vec<Value>; 5])>| -> Result<()> {
        for (program, expected) in programs {
            let stack = stack(peers).await?;
            for write in &program {
                for layer in ["session:a", "session:b"] {
                    let mut changes = Changes::new();
                    put(&mut changes, write, layer)?;
                    stack.assert(changes).perform(env).await?;
                }
            }
            for layer in ["session:a", "session:b"] {
                let answers = answers(&stack, env, Some(layer)).await?;
                assert!(
                    alike(&answers, &expected),
                    "{program:?} in {layer}: {answers:?}, not {expected:?}"
                );
            }
        }
        Ok(())
    };
    let reversed = programs().into_iter().rev().collect();
    futures_util::try_join!(run(programs()), run(reversed))?;
    Ok(())
}

/// A value saved again over one of another type that a peer wrote in between
/// and a pull brought is what each of them reads next (#1542).
async fn writes_over_a_peers<S: PeerSpace>(peers: &(Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    let seven = Value::SignedInt((-7i64).into());
    for (one, other) in [
        (seven.clone(), text("v")),
        (text("v"), seven),
        (Value::Entity(entity("case:a")), text("v")),
    ] {
        let repo = test_repo(env, &peers.1).await;
        let theirs = repo.branch("theirs").open().perform(env).await?;
        let ours = repo.branch("ours").open().perform(env).await?;
        for (branch, value) in [(&theirs, &one), (&theirs, &other), (&ours, &one)] {
            if branch.name() == ours.name() {
                ours.set_upstream(&theirs).perform(env).await?;
                ours.pull(Download::MinimalRanges).perform(env).await?;
            }
            let mut changes = Changes::new();
            put(&mut changes, &Put(value.clone()), "memory:")?;
            branch
                .transaction()
                .assert(changes)
                .commit()
                .publish()
                .perform(env)
                .await?;
        }
        ours.push().perform(env).await?;
        theirs.refresh(env).await?;
        for branch in [&ours, &theirs] {
            let query = branch.query();
            let read = query.select(read("any", None)?).perform(env);
            let rows: Vec<PremiseRow> = read.try_vec().await?;
            assert_eq!(values(&rows), from_ref(&one), "over {other:?}");
        }
    }
    Ok(())
}

/// A form of several values of one cell, each with the number type it is
/// written through, if any.
type Form = Vec<(Value, Option<ValueDataType>)>;

/// The forms saved over and over below: every two of a text, a number and an
/// entity whose hashes fall either way, all three, and numbers written through
/// their type.
fn forms() -> Vec<Form> {
    let natural = |number: u64| Value::UnsignedInt(number.into());
    let case = || (Value::Entity(entity("e:1")), None);
    let mut forms = Vec::new();
    for tag in ["a", "b", "c", "d"] {
        let tag = || (text(tag), None);
        let through = (natural(3), Some(ValueDataType::UnsignedInt));
        forms.push(vec![tag(), case()]);
        forms.push(vec![tag(), (natural(3), None)]);
        forms.push(vec![tag(), through.clone()]);
        forms.push(vec![tag(), through, case()]);
    }
    forms
}

/// `form` written into the cell in `layer`, in one commit.
fn save(form: &Form, layer: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    for (value, lens) in form.clone() {
        let (the, of, one) = ("p/x".parse()?, entity("t:0"), Cardinality::One);
        match layer {
            "memory:" => changes.associate_through(the, of, value, one, lens),
            _ => changes.associate_through_in(entity(layer), the, of, value, one, lens),
        }
    }
    Ok(changes)
}

/// The place of `value` in what [`answers`] answers: the read of its type.
fn typed(answers: &[Vec<Value>], value: &Value) -> bool {
    answers
        .iter()
        .take(4)
        .any(|answer| alike(from_ref(answer), &[vec![value.clone()]]))
}

/// A form of values of several types over one cell, saved again as it is,
/// changes nothing: each type and a read of any answer as after the first
/// save, in every layer, whichever way round the form names its fields, and
/// the primary's head stays where it is. That holds of a form over values
/// saved one by one before too: a read of any answers the last of them. Over
/// one of another type written since, a read of any answers one of the form's
/// again, and goes on to. Saved with one field changed, a read of any answers
/// that field, and each type its own.
async fn saves_again<S: PeerSpace>(peers: &(Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    for form in forms() {
        let swapped: Form = form.iter().rev().cloned().collect();
        let once = |field: &(Value, Option<ValueDataType>)| vec![field.clone()];
        let one_by_one: Vec<Form> = form.iter().map(once).collect();
        let reversed: Vec<Form> = swapped.iter().map(once).collect();
        let over = vec![form.clone(), vec![(Value::Boolean(true), None)]];
        for (before, last) in [
            (Vec::new(), None),
            (one_by_one, form.last()),
            (reversed, form.first()),
            (over, None),
        ] {
            let mut said: Option<Vec<Vec<Value>>> = None;
            for layer in ["memory:"].iter().chain(&LAYERS) {
                let stack = stack(peers).await?;
                for field in &before {
                    stack.assert(save(field, layer)?).perform(env).await?;
                }
                let mut head = None;
                for form in [&form, &form, &swapped, &form] {
                    stack.assert(save(form, layer)?).perform(env).await?;
                    let answers = answers(&stack, env, Some(layer)).await?;
                    let expected = said.get_or_insert_with(|| answers.clone());
                    let context = format!("{form:?} in {layer} after {before:?}: {answers:?}");
                    assert!(alike(&answers, expected), "{context}, not {expected:?}");
                    let any = from_ref(&answers[4]);
                    match last {
                        Some((last, _)) => assert!(alike(any, &[vec![last.clone()]]), "{context}"),
                        None => assert!(
                            form.iter().any(|(is, _)| alike(any, &[vec![is.clone()]])),
                            "{context}"
                        ),
                    }
                    let now = stack.primary().revision();
                    let head = head.get_or_insert_with(|| now.clone());
                    assert_eq!(*head, now, "{context}");
                }
            }
        }
        for at in 0..form.len() {
            let mut changed = form.clone();
            changed[at].0 = match &form[at].0 {
                Value::String(_) => text("z"),
                Value::Entity(_) => Value::Entity(entity("e:2")),
                _ => Value::UnsignedInt(5),
            };
            for layer in ["memory:"].iter().chain(&LAYERS) {
                let stack = stack(peers).await?;
                for form in [&form, &form, &changed, &changed] {
                    stack.assert(save(form, layer)?).perform(env).await?;
                }
                let answers = answers(&stack, env, Some(layer)).await?;
                let context = format!("{form:?} then {changed:?} in {layer}: {answers:?}");
                let any = from_ref(&answers[4]);
                assert!(alike(any, &[vec![changed[at].0.clone()]]), "{context}");
                for (field, _) in &changed {
                    assert!(typed(&answers, field), "{context}");
                }
            }
        }
    }
    Ok(())
}

/// Two replicas hold a form, and each edits other fields of it at once: one
/// saves its fields by themselves, the other the whole form. Every edit is
/// read by its type once they have synced, and after a sync more, whichever
/// of them saves the form, whichever syncs first, and whichever wins a read
/// of any.
async fn edits_two_fields_at_once<S: PeerSpace>(peers: &(Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    let land = async |branch: &Branch, form: &Form| -> Result<()> {
        let write = branch.transaction().assert(save(form, "memory:")?);
        write.commit().publish().perform(env).await?;
        Ok(())
    };
    for form in forms() {
        for edited in ["x", "y", "z"] {
            // The form as edited in its text, and the other fields' edits.
            let mut whole = form.clone();
            whole[0].0 = text(edited);
            let mut fields: Form = form[1..].to_vec();
            for (value, _) in &mut fields {
                *value = match value {
                    Value::Entity(_) => Value::Entity(entity("e:7")),
                    _ => Value::UnsignedInt(5),
                };
            }
            for flip in [false, true] {
                let repo = test_repo(env, &peers.1).await;
                let theirs = repo.branch("theirs").open().perform(env).await?;
                let ours = repo.branch("ours").open().perform(env).await?;
                land(&theirs, &form).await?;
                ours.set_upstream(&theirs).perform(env).await?;
                ours.pull(Download::MinimalRanges).perform(env).await?;
                let (saves, edits) = match flip {
                    false => (&ours, &theirs),
                    true => (&theirs, &ours),
                };
                land(saves, &whole).await?;
                for field in &fields {
                    land(edits, &vec![field.clone()]).await?;
                }
                for sync in 0..2 {
                    ours.pull(Download::MinimalRanges).perform(env).await?;
                    ours.push().perform(env).await?;
                    theirs.refresh(env).await?;
                    for branch in [&ours, &theirs] {
                        let stack = branch.clone().stack().perform(env).await?;
                        let answers = answers(&stack, env, None).await?;
                        for (field, _) in whole[..1].iter().chain(&fields) {
                            assert!(
                                typed(&answers, field),
                                "{form:?}, {field:?} on {}, flip {flip}, sync {sync}: {answers:?}",
                                branch.name()
                            );
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_edits_two_replicas_make_to_two_fields() -> Result<()> {
    edits_two_fields_at_once(&test_session_with_peer().await).await
}

#[dialog_common::test]
async fn it_changes_nothing_where_a_form_of_several_types_is_saved_again() -> Result<()> {
    saves_again(&test_session_with_peer().await).await
}

/// Two commands of one commit that write a cell a text and an entity by a
/// rule, sent over and over, leave what the first two left, in every layer.
#[dialog_common::test]
async fn it_reads_two_types_a_rule_writes_again_as_the_first_time() -> Result<()> {
    let peers = test_session_with_peer().await;
    for tag in ["a", "b", "c", "d"] {
        let pair = [Put(text(tag)), Put(Value::Entity(entity("e:1")))];
        for writer in [Writer::Commit, Writer::Command, Writer::Message] {
            for layer in ["memory:"].iter().chain(&LAYERS) {
                let once = written(&peers, &[&pair], layer, writer).await?;
                for times in 2..5 {
                    let batches: Vec<&[Write]> = vec![&pair; times];
                    let answers = written(&peers, &batches, layer, writer).await?;
                    assert_eq!(
                        answers, once,
                        "{pair:?} {times} times in {layer} by {writer:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_writes_a_value_again_over_one_of_another_type_a_peer_wrote() -> Result<()> {
    writes_over_a_peers(&test_session_with_peer().await).await
}

/// Two links of one chain are two commits: what the second writes is the
/// newer, read by a third link before the chain publishes and after.
#[dialog_common::test]
async fn it_reads_the_later_link_of_a_chain() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    for number in [-7i64, -8] {
        for flip in [false, true] {
            for layer in ["memory:"].iter().chain(&LAYERS) {
                let stack = stack(&peers).await?;
                let mut writes = [text("v"), Value::SignedInt(number.into())];
                if flip {
                    writes.reverse();
                }
                let [first, second] = writes.map(|value| {
                    let mut changes = Changes::new();
                    put(&mut changes, &Put(value), layer).expect("a write");
                    changes
                });
                let chain = stack
                    .transaction()
                    .assert(first)
                    .commit()
                    .perform(env)
                    .await?;
                let chain = chain
                    .transaction()
                    .assert(second)
                    .commit()
                    .perform(env)
                    .await?;
                let expected = if flip {
                    text("v")
                } else {
                    Value::SignedInt(number.into())
                };
                // A third link reads the two before it.
                let third = chain.transaction();
                let query = third.query().select(read("any", Some(layer))?);
                let rows: Vec<PremiseRow> = query.perform(env).try_vec().await?;
                assert_eq!(values(&rows), from_ref(&expected), "staged in {layer}");
                let chain = third
                    .assert(
                        dialog_query::the!("p/pad")
                            .of(entity("t:1"))
                            .is("x".to_string()),
                    )
                    .commit()
                    .perform(env)
                    .await?;
                chain.publish().perform(env).await?;
                let answers = answers(&stack, env, Some(layer)).await?;
                assert_eq!(answers[4], [expected], "published in {layer}");
            }
        }
    }
    Ok(())
}

/// A restored stack reads each cell of its session layers as the stack
/// that was backed up did.
#[dialog_common::test]
async fn it_keeps_the_last_written_through_a_backup() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    for (program, expected) in programs() {
        for layer in ["session:", "session:state"] {
            let repo = test_repo(env, &peers.1).await;
            let branch = repo.branch("main").open().perform(env).await?;
            let stack = branch.stack().perform(env).await?;
            for write in &program {
                let mut changes = Changes::new();
                put(&mut changes, write, layer)?;
                stack.assert(changes).perform(env).await?;
            }
            let bytes = serde_json::to_vec(&stack.backup())?;
            let handle = repo.branch("main").open().perform(env).await?;
            let restored = handle
                .stack()
                .restore(serde_json::from_slice(&bytes)?)
                .perform(env)
                .await?;
            let answers = answers(&restored, env, Some(layer)).await?;
            assert!(
                alike(&answers, &expected),
                "{program:?} in {layer}: {answers:?}, not {expected:?}"
            );
        }
    }
    Ok(())
}

/// The same programs written into a branch's overlay.
async fn overlays_alike<S: PeerSpace>(peers: &(Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    for (program, expected) in programs() {
        let repo = test_repo(env, &peers.1).await;
        let branch = repo.branch("main").open().perform(env).await?;
        for write in &program {
            let mut changes = Changes::new();
            put(&mut changes, write, "memory:")?;
            branch.overlay().apply(changes)?;
        }
        let mut answers = Vec::new();
        for kind in TYPES {
            let rows: Vec<PremiseRow> = branch
                .query()
                .select(read(kind, None)?)
                .perform(env)
                .try_vec()
                .await?;
            answers.push(values(&rows));
        }
        assert!(
            alike(&answers, &expected),
            "{program:?}: {answers:?}, not {expected:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_replaces_a_value_of_the_written_type_alone_in_every_layer() -> Result<()> {
    writes_alike(&test_session_with_peer().await).await
}

#[dialog_common::test]
async fn it_orders_no_two_writes_of_one_commit() -> Result<()> {
    commits_at_one_time(&test_session_with_peer().await).await
}

#[dialog_common::test]
async fn it_writes_a_held_value_again_as_the_primary_does() -> Result<()> {
    commits_into_held_cells(&test_session_with_peer().await, 80).await
}

#[dialog_common::test]
async fn it_reads_a_held_value_written_again_across_session_layers() -> Result<()> {
    reads_across_held_cells(&test_session_with_peer().await, 80).await
}

#[dialog_common::test]
async fn it_reads_the_last_written_across_session_layers() -> Result<()> {
    reads_the_last_across_layers(&test_session_with_peer().await).await
}

#[dialog_common::test]
async fn it_reads_the_last_written_of_two_sessions_at_once() -> Result<()> {
    writes_at_once(&test_session_with_peer().await).await
}

#[dialog_common::test]
async fn it_replaces_a_value_of_the_written_type_alone_in_an_overlay() -> Result<()> {
    overlays_alike(&test_session_with_peer().await).await
}

/// A read over two branches joined orders the rows of their overlays by the
/// commits that wrote them, as it does the rows of two session layers: the
/// last written is read whichever branch the read names first. By the hash
/// between two overlays and by the commit within one, three such rows would
/// go round.
#[dialog_common::test]
async fn it_reads_the_last_written_over_two_overlays() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let mut tags: Vec<Value> = ["p", "q", "r"].map(text).to_vec();
    tags.sort_by_key(Value::tiebreak);
    let [least, middle, greatest] = [&tags[0], &tags[1], &tags[2]];
    for order in [[0, 1, 2], [0, 2, 1], [2, 0, 1]] {
        let repo = test_repo(env, &peers.1).await;
        let one = repo.branch("one").open().perform(env).await?;
        let two = repo.branch("two").open().perform(env).await?;
        let writes = [(greatest, &one), (least, &one), (middle, &two)];
        for at in order {
            let (value, branch) = writes[at];
            let mut changes = Changes::new();
            put(&mut changes, &Add(value.clone()), "memory:")?;
            branch.overlay().apply(changes)?;
        }
        for (first, second) in [(&one, &two), (&two, &one)] {
            let rows: Vec<PremiseRow> = first
                .query()
                .join(second)
                .select(read("any", None)?)
                .perform(env)
                .try_vec()
                .await?;
            assert_eq!(values(&rows), [writes[order[2]].0.clone()], "{order:?}");
        }
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. In the browser
/// the tests above run the same programs on the volatile provider.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_replaces_a_value_of_the_written_type_alone_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let peers = filesystem_session_with_peer(root.path()).await?;
    writes_alike(&peers).await?;
    commits_at_one_time(&peers).await?;
    commits_into_held_cells(&peers, 10).await?;
    reads_across_held_cells(&peers, 10).await?;
    reads_the_last_across_layers(&peers).await?;
    writes_at_once(&peers).await?;
    writes_over_a_peers(&peers).await?;
    saves_again(&peers).await?;
    edits_two_fields_at_once(&peers).await?;
    overlays_alike(&peers).await
}
