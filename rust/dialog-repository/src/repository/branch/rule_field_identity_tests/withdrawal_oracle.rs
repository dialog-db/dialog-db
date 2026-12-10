//! Every way one commit can retract the rule bodies one entity holds,
//! checked against what the withdrawal promises.
//!
//! The promise: after a commit, at each entity where it, or a rule's
//! firing in it, retracts a rule body, every body of a rule whose own
//! body it retracts there is gone unless it writes one back, and the
//! `dialog.rule/*` index facts left are those that were there or that it
//! asserts which a readable body left there writes, with, only where a
//! body this release cannot read is left too, those that were there or
//! that it asserts which it does not retract.
//!
//! The entity is the one this release gives [`alike`], and it holds the
//! indexes `main` stored there with any of `main`'s body of [`alike`],
//! `main`'s bodies of the rules reading `c` in `control:` and in
//! `archive:` (which `main` stored under the same entity), and bytes that
//! are no rule. The `archive:` reader reads `t` from `p/d`, so it writes
//! an index the other two do not, and the index facts a body left writes
//! are told apart from every index the entity holds. Each body it holds is left alone, retracted by a
//! statement, retracted by a firing, retracted by a firing that another
//! firing undoes, or retracted and asserted again by statements; for
//! [`alike`], the statements retract and install the rule itself, its
//! indexes with it. One commit writes it all, on the branch, through a
//! stack, as the second link of a staged batch, or on a snapshot. The
//! facts the entity holds afterwards are compared with the promise, and,
//! but on the snapshot, `upgrade_rules` then installs each rule a body of
//! which is left under its identity, and nothing else: the rule this
//! release gives the entity fires exactly when a body of it is left and
//! no bytes that are no rule are (the upgrade leaves those, and a rule
//! beside them does not fire), an entity holding such bytes keeps every
//! fact but the bodies the upgrade moves away from it, and a second
//! upgrade finds nothing.
//!
//! A commit asserting the body of the rule reading in `control:` or
//! `archive:` under the entity, which that body does not hash to, is
//! refused and writes nothing, whatever else it does.

use super::*;
use crate::CommitError;

/// What one commit does to a body the entity may hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// The entity does not hold it.
    Absent,
    /// The commit leaves it alone.
    Untouched,
    /// A statement retracts it; for [`alike`], the statement retracting
    /// the rule.
    Statement,
    /// A `retract!` rule's firing retracts it.
    Firing,
    /// A `retract!` rule's firing retracts it and an `assert!` rule's
    /// firing in the same round asserts it again.
    FiringUndone,
    /// Statements retract it and assert it again; for [`alike`], the
    /// statements retracting and installing the rule.
    Reinstated,
}

const FATES: [Fate; 6] = [
    Fate::Absent,
    Fate::Untouched,
    Fate::Statement,
    Fate::Firing,
    Fate::FiringUndone,
    Fate::Reinstated,
];

impl Fate {
    /// Whether the commit, or a firing in it, writes a retraction of the
    /// body.
    fn retracts(self) -> bool {
        matches!(self, Fate::Statement | Fate::Firing | Fate::Reinstated)
    }
}

/// How the commit is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Path {
    Branch,
    Stack,
    Batch,
    Snapshot,
}

/// The bodies the entity holds and what the commit does to each.
#[derive(Debug, Clone, Copy)]
struct Shape {
    alike: Fate,
    control: Fate,
    archive: Fate,
    junk: bool,
}

impl Shape {
    fn every() -> Vec<Shape> {
        let mut shapes = Vec::new();
        for alike in FATES {
            for control in FATES {
                for archive in FATES {
                    for junk in [false, true] {
                        shapes.push(Shape {
                            alike,
                            control,
                            archive,
                            junk,
                        });
                    }
                }
            }
        }
        shapes
    }
}

/// Bytes stored as a body that read as no rule.
const JUNK: [u8; 3] = [1, 2, 3];

/// [`alike`] reading `c` in `archive:` and its blank `t` from `p/d`
/// rather than `p/c`: a rule writing an index the other two do not.
fn archive_reader(inductive: bool) -> Result<Alike> {
    let head = if inductive { "assert!" } else { "deduce" };
    let mut descriptor = alike(head, Some("archive:"));
    descriptor["when"][0]["assert"]["with"]["t"]["the"] = "p/d".into();
    Ok(if inductive {
        let rule: InductiveRuleDescriptor = serde_json::from_value(descriptor)?;
        Alike::Inductive(rule.compile()?)
    } else {
        let rule: DeductiveRuleDescriptor = serde_json::from_value(descriptor)?;
        Alike::Deductive(rule.compile()?)
    })
}

/// `main`'s body of [`archive_reader`]: its body of the rule reading `c`
/// in `control:`, the layer renamed (both eight characters) and the
/// first `p/c`, `t`'s, read as `p/d`.
fn before_in_archive(rule: &Alike) -> Vec<u8> {
    let hex = match rule {
        Alike::Deductive(_) => ALIKE_CONTROL_DEDUCTIVE_BEFORE.to_string(),
        Alike::Inductive(_) => ALIKE_CONTROL_DEDUCTIVE_BEFORE.replace(DEDUCE, ASSERT),
    };
    unhex(
        &hex.replace("636f6e74726f6c3a", "617263686976653a")
            .replacen("63702f63", "63702f64", 1),
    )
}

/// Adds to `into` each of `facts` it does not hold.
fn add(into: &mut Vec<(String, Value)>, facts: &[(String, Value)]) {
    for fact in facts {
        if !into.contains(fact) {
            into.push(fact.clone());
        }
    }
}

/// An `assert!` rule writing `dialog.rule/source` of the entity a
/// command names, the bytes the command names too: the firing undoing
/// [`retracting_bodies`]'s.
fn asserting_bodies() -> Result<InductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let rule: InductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "body": {
            "the": "dialog.rule/source", "as": "bytes:", "cardinality": "many"
        } } },
        "when": [{
            "assert": { "with": {
                "target": { "the": "back/target" },
                "bytes": { "the": "back/bytes", "as": "bytes:" }
            } },
            "where": { "this": var("cmd"), "target": var("this"), "bytes": var("body") }
        }]
    }))?;
    Ok(rule.compile()?)
}

fn statement(the: &str, of: &Entity, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: relation(the)?,
        of: of.clone(),
        is,
        cause: None,
        cardinality: Some(Cardinality::Many),
    })
}

/// One of the three rules, its body `main` stored under the entity, the
/// facts installing it writes, and the index facts among them.
struct Body {
    rule: Alike,
    before: Vec<u8>,
    installed: Vec<(String, Value)>,
    indexes: Vec<(String, Value)>,
}

impl Body {
    async fn new<S: PeerSpace>(
        repo: &Repository<dialog_credentials::Credential>,
        session: &Peer<S, Session>,
        rule: Alike,
        before: Vec<u8>,
    ) -> Result<Self> {
        let installed = rule.installed(repo, session).await?;
        let source = source_attr().as_str().to_string();
        let indexes = installed
            .iter()
            .filter(|(the, _)| *the != source)
            .cloned()
            .collect();
        Ok(Self {
            rule,
            before,
            installed,
            indexes,
        })
    }
}

/// The rules of one kind, deducing or asserting, and what the oracle
/// needs of them.
struct Rules {
    alike: Body,
    control: Body,
    archive: Body,
    retracting: InductiveRule,
    asserting: InductiveRule,
}

impl Rules {
    async fn new<S: PeerSpace>(
        session: &Peer<S, Session>,
        peer: &Peer<S>,
        inductive: bool,
    ) -> Result<Self> {
        let repo = test_repo(session, peer).await;
        let rule = Alike::new(inductive)?;
        let (before, in_control, in_archive) = (
            rule.before(),
            rule.before_in_control(),
            before_in_archive(&rule),
        );
        let alike = Body::new(&repo, session, rule, before).await?;
        let control = Alike::reading(inductive, Some("control:"))?;
        let control = Body::new(&repo, session, control, in_control).await?;
        let archive = archive_reader(inductive)?;
        let archive = Body::new(&repo, session, archive, in_archive).await?;
        assert_eq!(
            archive.rule.identity_of(&archive.before)?,
            archive.rule.this(),
            "the archive: body reads as the rule reading in archive:"
        );
        assert_eq!(
            control.indexes, alike.indexes,
            "the control: reader writes the indexes alike does"
        );
        assert!(
            archive
                .indexes
                .iter()
                .any(|fact| !alike.indexes.contains(fact)),
            "the archive: reader writes an index alike does not: {:?}",
            archive.indexes
        );
        Ok(Self {
            alike,
            control,
            archive,
            retracting: retracting_bodies(false)?,
            asserting: asserting_bodies()?,
        })
    }
}

/// What the oracle expects of one shape.
struct Expected {
    /// The `dialog.rule/*` facts under the entity once the commit lands.
    committed: Vec<(String, Value)>,
    /// Whether a body of `alike`, `control:`'s reader and `archive:`'s
    /// reader is left.
    left: [bool; 3],
    /// Whether the entity holds bytes that are no rule.
    junk: bool,
    /// Whether the commit is refused, writing nothing: it asserts a body
    /// under an entity the body does not hash to.
    refused: bool,
}

/// The index facts `main` stored under the entity before the commit:
/// `alike`'s, and those of each other rule whose body it holds.
fn landed_indexes(rules: &Rules, shape: Shape) -> Vec<(String, Value)> {
    let mut indexes = rules.alike.indexes.clone();
    for (fate, body) in [
        (shape.control, &rules.control),
        (shape.archive, &rules.archive),
    ] {
        if fate != Fate::Absent {
            add(&mut indexes, &body.indexes);
        }
    }
    indexes
}

/// The promise, applied to `shape`.
fn expect(rules: &Rules, shape: Shape) -> Expected {
    // Asserting the body of the rule reading in `control:` or `archive:`
    // under the entity, which it does not hash to, is refused: the commit
    // writes nothing, and the entity holds what it held.
    let refused = [shape.control, shape.archive].contains(&Fate::Reinstated);
    let shape = if refused {
        let held = |fate: Fate| {
            if fate == Fate::Absent {
                Fate::Absent
            } else {
                Fate::Untouched
            }
        };
        Shape {
            alike: held(shape.alike),
            control: held(shape.control),
            archive: held(shape.archive),
            junk: shape.junk,
        }
    } else {
        shape
    };
    let source = source_attr().as_str().to_string();
    let body = |bytes: &[u8]| (source.clone(), Value::Bytes(bytes.to_vec()));
    // Every body of `alike` goes when the commit retracts one and writes
    // none back.
    let withdrawn = matches!(shape.alike, Fate::Statement | Fate::Firing);
    let stays = |fate: Fate| !matches!(fate, Fate::Absent | Fate::Statement | Fate::Firing);
    let mut bodies: Vec<(String, Value)> = Vec::new();
    let alike_left = stays(shape.alike) && !withdrawn;
    if alike_left {
        bodies.push(body(&rules.alike.before));
    }
    if shape.alike == Fate::Reinstated {
        bodies.push(body(&rules.alike.rule.encode()));
    }
    let control_left = stays(shape.control);
    if control_left {
        bodies.push(body(&rules.control.before));
    }
    let archive_left = stays(shape.archive);
    if archive_left {
        bodies.push(body(&rules.archive.before));
    }
    if shape.junk {
        bodies.push(body(&JUNK));
    }
    let retracted = [shape.alike, shape.control, shape.archive]
        .iter()
        .any(|fate| fate.retracts());
    // The index facts that were there or that the commit asserts:
    // installing `alike` again asserts its indexes after retracting them.
    let mut known = landed_indexes(rules, shape);
    if shape.alike == Fate::Reinstated {
        add(&mut known, &rules.alike.indexes);
    }
    let indexes: Vec<(String, Value)> = if !retracted {
        known
    } else {
        // Those a readable body left writes stay.
        let mut written = Vec::new();
        for (left, body) in [
            (alike_left, &rules.alike),
            (control_left, &rules.control),
            (archive_left, &rules.archive),
        ] {
            if left {
                add(&mut written, &body.indexes);
            }
        }
        let mut indexes: Vec<(String, Value)> = known
            .iter()
            .filter(|fact| written.contains(fact))
            .cloned()
            .collect();
        if shape.junk {
            // Beside bytes that are no rule, so does each the commit does
            // not retract: retracting `alike` retracts its indexes.
            let unretracted: Vec<(String, Value)> = known
                .iter()
                .filter(|fact| {
                    shape.alike != Fate::Statement || !rules.alike.indexes.contains(fact)
                })
                .cloned()
                .collect();
            add(&mut indexes, &unretracted);
        }
        indexes
    };
    let mut committed = bodies;
    committed.extend(indexes);
    committed.sort_by_key(|fact| format!("{fact:?}"));
    Expected {
        committed,
        left: [alike_left, control_left, archive_left],
        junk: shape.junk,
        refused,
    }
}

/// The `dialog.rule/*` facts and the `note/label` under `entity` in the
/// facts `facts`, sorted.
fn sorted(facts: Vec<Fact>) -> (Vec<(String, Value)>, bool) {
    let mut noted = false;
    let mut rules: Vec<(String, Value)> = Vec::new();
    for fact in facts {
        let the = fact.the.as_str().to_string();
        if the == "note/label" {
            noted = true;
        } else if the.starts_with("dialog.rule/") {
            rules.push((the, fact.is));
        }
    }
    rules.sort_by_key(|fact| format!("{fact:?}"));
    (rules, noted)
}

/// A readable name for each fact, for a report.
fn named_facts(rules: &Rules, facts: &[(String, Value)]) -> Vec<String> {
    facts
        .iter()
        .map(|(the, is)| match is {
            Value::Bytes(bytes) if *bytes == rules.alike.before => format!("{the}=alike-before"),
            Value::Bytes(bytes) if *bytes == rules.alike.rule.encode() => {
                format!("{the}=alike")
            }
            Value::Bytes(bytes) if *bytes == rules.control.before => format!("{the}=control"),
            Value::Bytes(bytes) if *bytes == rules.archive.before => format!("{the}=archive"),
            Value::Bytes(bytes) if *bytes == JUNK => format!("{the}=junk"),
            _ => the.trim_start_matches("dialog.rule/").to_string(),
        })
        .collect()
}

/// Writes `shape`'s commit on `branch` by `path`, then checks it against
/// the promise. Answers what differs, if anything.
async fn run<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rules: &Rules,
    shape: Shape,
    path: Path,
) -> Result<Vec<String>> {
    let entity = rules.alike.rule.this();
    let source = source_attr().as_str().to_string();
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut landing = landed_indexes(rules, shape);
    for (fate, bytes) in [
        (shape.alike, &rules.alike.before),
        (shape.control, &rules.control.before),
        (shape.archive, &rules.archive.before),
    ] {
        if fate != Fate::Absent {
            landing.push((source.clone(), Value::Bytes(bytes.clone())));
        }
    }
    if shape.junk {
        landing.push((source.clone(), Value::Bytes(JUNK.to_vec())));
    }
    landed(&branch, session, &entity, landing).await?;
    branch
        .transaction()
        .assert(&rules.retracting)
        .assert(&rules.asserting)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;

    let note = statement("note/label", &entity, Value::String("kept".into()))?;
    let mut statements: Vec<(bool, AttributeStatement)> = Vec::new();
    for (name, fate, bytes) in [
        ("alike", shape.alike, &rules.alike.before),
        ("control", shape.control, &rules.control.before),
        ("archive", shape.archive, &rules.archive.before),
    ] {
        let command: Entity = format!("cmd:{name}").parse()?;
        let target = Value::Entity(entity.clone());
        let bytes = Value::Bytes(bytes.clone());
        match fate {
            Fate::Firing | Fate::FiringUndone => {
                statements.push((true, statement("kill/target", &command, target.clone())?));
                statements.push((true, statement("kill/bytes", &command, bytes.clone())?));
                if fate == Fate::FiringUndone {
                    statements.push((true, statement("back/target", &command, target)?));
                    statements.push((true, statement("back/bytes", &command, bytes)?));
                }
            }
            Fate::Statement | Fate::Reinstated if name != "alike" => {
                statements.push((false, statement(&source, &entity, bytes.clone())?));
                if fate == Fate::Reinstated {
                    statements.push((true, statement(&source, &entity, bytes)?));
                }
            }
            _ => {}
        }
    }
    // The commit's writes, on any transaction.
    macro_rules! writes {
        ($transaction:expr) => {{
            let mut transaction = $transaction.assert(note);
            transaction = match (&rules.alike.rule, shape.alike) {
                (Alike::Deductive(rule), Fate::Statement) => transaction.retract(rule),
                (Alike::Inductive(rule), Fate::Statement) => transaction.retract(rule),
                (Alike::Deductive(rule), Fate::Reinstated) => {
                    transaction.retract(rule).assert(rule)
                }
                (Alike::Inductive(rule), Fate::Reinstated) => {
                    transaction.retract(rule).assert(rule)
                }
                _ => transaction,
            };
            for (assert, statement) in statements {
                transaction = if assert {
                    transaction.assert(statement)
                } else {
                    transaction.retract(statement)
                };
            }
            transaction
        }};
    }
    let selector = || Selector::new().of(entity.clone());
    // What the commit answers: `Err` when it is refused.
    let mut outcome: Result<(), CommitError> = Ok(());
    let committed = match path {
        Path::Branch => {
            outcome = writes!(branch.transaction())
                .commit()
                .publish()
                .perform(session)
                .await
                .map(|_| ());
            None
        }
        Path::Stack => {
            let stack = branch.stack().perform(session).await?;
            outcome = writes!(stack.transaction())
                .commit()
                .publish()
                .perform(session)
                .await
                .map(|_| ());
            None
        }
        Path::Batch => {
            let first: Entity = "note:first".parse()?;
            let batch = branch
                .transaction()
                .assert(statement(
                    "note/label",
                    &first,
                    Value::String("first".into()),
                )?)
                .commit()
                .perform(session)
                .await?;
            match writes!(batch.transaction()).commit().perform(session).await {
                Ok(batch) => {
                    batch.publish().perform(session).await?;
                }
                Err(error) => outcome = Err(error),
            }
            None
        }
        Path::Snapshot => {
            let snapshot = branch.snapshot().expect("a committed branch snapshots");
            outcome = writes!(snapshot.transaction())
                .commit()
                .perform(session)
                .await
                .map(|_| ());
            let facts: Vec<Fact> = snapshot
                .claims()
                .select(selector())
                .to_owned()
                .perform(session)
                .await?
                .try_collect()
                .await?;
            Some(facts)
        }
    };
    let read = |of: Entity| {
        let repo = &repo;
        async move {
            let branch = repo.branch("main").load().perform(session).await?;
            let facts: Vec<Fact> = branch
                .claims()
                .select(Selector::new().of(of))
                .to_owned()
                .perform(session)
                .await?
                .try_collect()
                .await?;
            anyhow::Ok(sorted(facts))
        }
    };
    let (held, noted) = match committed {
        Some(facts) => sorted(facts),
        None => read(entity.clone()).await?,
    };

    let expected = expect(rules, shape);
    let mut differs = Vec::new();
    match (&outcome, expected.refused) {
        (Ok(()), false) | (Err(CommitError::InvalidRule { .. }), true) => {}
        (outcome, refused) => differs.push(format!(
            "commit answered {:?}, refused promised {refused}",
            outcome.as_ref().map_err(|error| error.to_string())
        )),
    }
    if held != expected.committed {
        differs.push(format!(
            "committed: held {:?}, promised {:?}",
            named_facts(rules, &held),
            named_facts(rules, &expected.committed)
        ));
    }
    if noted == expected.refused {
        differs.push(format!(
            "committed: the note is held {noted}, refused {}",
            expected.refused
        ));
    }
    if path == Path::Snapshot {
        return Ok(differs);
    }

    let branch = repo.branch("main").load().perform(session).await?;
    branch.upgrade_rules().perform(session).await?;
    let [alike_left, control_left, archive_left] = expected.left;
    let bodies = |left: bool, body: &Body| {
        if left {
            body.installed.clone()
        } else {
            Vec::new()
        }
    };
    let upgraded_here = if alike_left {
        let mut facts = rules.alike.installed.clone();
        if expected.junk {
            // Beside bytes that are no rule, the upgrade withdraws no
            // index the commit left, as a commit withdraws none there.
            let indexes: Vec<(String, Value)> = expected
                .committed
                .iter()
                .filter(|(the, _)| *the != source)
                .cloned()
                .collect();
            add(&mut facts, &indexes);
            facts.push((source.clone(), Value::Bytes(JUNK.to_vec())));
        }
        facts.sort_by_key(|fact| format!("{fact:?}"));
        facts
    } else if control_left || archive_left {
        if expected.junk {
            // An entity holding bytes that are no rule keeps every fact
            // but the bodies the upgrade moves away from it.
            let mut facts: Vec<(String, Value)> = expected
                .committed
                .iter()
                .filter(|(the, _)| *the != source)
                .cloned()
                .collect();
            facts.push((source.clone(), Value::Bytes(JUNK.to_vec())));
            facts.sort_by_key(|fact| format!("{fact:?}"));
            facts
        } else {
            Vec::new()
        }
    } else {
        expected.committed.clone()
    };
    let (here, _) = read(entity.clone()).await?;
    if here != upgraded_here {
        differs.push(format!(
            "upgraded: held {:?}, promised {:?}",
            named_facts(rules, &here),
            named_facts(rules, &upgraded_here)
        ));
    }
    for (left, body) in [
        (control_left, &rules.control),
        (archive_left, &rules.archive),
    ] {
        let (there, _) = read(body.rule.this()).await?;
        if there != bodies(left, body) {
            differs.push(format!(
                "upgraded: {} holds {:?}, promised {:?}",
                body.rule.this(),
                named_facts(rules, &there),
                named_facts(rules, &bodies(left, body))
            ));
        }
    }
    let branch = repo.branch("main").load().perform(session).await?;
    // Bytes that are no rule, which the upgrade leaves, keep the rule
    // beside them from firing.
    let fires = alike_left && !expected.junk;
    if rules.alike.rule.fires(&repo, &branch, session).await? != fires {
        differs.push(format!("upgraded: alike fires is not {fires}"));
    }
    let again = branch.upgrade_rules().perform(session).await?;
    if again.revision.is_some() {
        differs.push(format!("a second upgrade wrote: {again:?}"));
    }
    Ok(differs)
}

/// Runs every shape of one kind by one path, and fails with each that
/// breaks the promise.
async fn every_shape<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    path: Path,
) -> Result<()> {
    let mut broken = Vec::new();
    let mut count = 0;
    for inductive in [false, true] {
        let rules = Rules::new(session, peer, inductive).await?;
        for shape in Shape::every() {
            count += 1;
            let differs = run(session, peer, &rules, shape, path).await?;
            if !differs.is_empty() {
                broken.push(format!(
                    "inductive {inductive}, {path:?}, {shape:?}: {}",
                    differs.join("; ")
                ));
            }
        }
    }
    assert!(
        broken.is_empty(),
        "{} of {count} shapes break the promise:\n{}",
        broken.len(),
        broken.join("\n")
    );
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_withdrawal_promise_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    every_shape(&session, &peer, Path::Branch).await
}

#[dialog_common::test]
async fn it_keeps_the_withdrawal_promise_through_a_volatile_stack() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    every_shape(&session, &peer, Path::Stack).await
}

#[dialog_common::test]
async fn it_keeps_the_withdrawal_promise_in_a_volatile_batch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    every_shape(&session, &peer, Path::Batch).await
}

#[dialog_common::test]
async fn it_keeps_the_withdrawal_promise_on_a_volatile_snapshot() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    every_shape(&session, &peer, Path::Snapshot).await
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_keeps_the_withdrawal_promise_on_a_volatile_branch` pins the
/// same shapes there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_withdrawal_promise_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    every_shape(&session, &peer, Path::Branch).await
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_keeps_the_withdrawal_promise_through_a_volatile_stack` pins
/// the same shapes there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_withdrawal_promise_through_a_filesystem_stack() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    every_shape(&session, &peer, Path::Stack).await
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_keeps_the_withdrawal_promise_in_a_volatile_batch` pins the
/// same shapes there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_withdrawal_promise_in_a_filesystem_batch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    every_shape(&session, &peer, Path::Batch).await
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_keeps_the_withdrawal_promise_on_a_volatile_snapshot` pins the
/// same shapes there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_withdrawal_promise_on_a_filesystem_snapshot() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    every_shape(&session, &peer, Path::Snapshot).await
}
