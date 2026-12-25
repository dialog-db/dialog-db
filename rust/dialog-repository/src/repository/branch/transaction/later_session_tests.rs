//! A later link of a batch reads the session as the links before it left
//! it, with a stack and without: publishing a chain stores, and leaves in
//! the session, what publishing its links one at a time does
//! (dialog-db/dialog-db#1633). Run on the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{
    AttributeQuery, DeductiveRule, DeductiveRuleDescriptor, InductiveRule, Premise, Proposition,
    Term,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, Stack};

/// A write of `doc:1` under cardinality many: the relation, its value, and
/// whether it is asserted or retracted; `session:` before the relation puts
/// it there.
type Write = (&'static str, &'static str, bool);

/// What happens at a link: the writes of its commit, and before it is
/// opened, those made straight to the branch's session overlay.
#[derive(Clone)]
struct Step {
    overlay: Vec<Write>,
    link: Vec<Write>,
}

fn link(link: &[Write]) -> Step {
    Step {
        overlay: Vec::new(),
        link: link.to_vec(),
    }
}

fn after(overlay: &[Write], link: &[Write]) -> Step {
    Step {
        overlay: overlay.to_vec(),
        link: link.to_vec(),
    }
}

fn changes(writes: &[Write]) -> Result<Changes> {
    let mut changes = Changes::new();
    let doc: Entity = "doc:1".parse()?;
    for (the, is, asserted) in writes {
        let is = Value::String((*is).into());
        match (the.strip_prefix("session:"), asserted) {
            (None, true) => changes.associate(the.parse()?, doc.clone(), is, Cardinality::Many),
            (None, false) => changes.dissociate(the.parse()?, doc.clone(), is),
            (Some(the), true) => changes.associate_in(
                "session:".parse()?,
                the.parse()?,
                doc.clone(),
                is,
                Cardinality::Many,
            ),
            (Some(the), false) => {
                changes.dissociate_in("session:".parse()?, the.parse()?, doc.clone(), is)
            }
        }
    }
    Ok(changes)
}

/// A premise binding `name` to every `the` of the rule's entity.
fn premise(the: &str, name: &str) -> Json {
    let layer = if the == "doc/note" {
        json!("session:")
    } else {
        Json::Null
    };
    let mut field = json!({ "the": the, "as": "text:", "cardinality": "many" });
    if !layer.is_null() {
        field["in"] = layer;
    }
    json!({
        "assert": { "with": { "v": field } },
        "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": name } } }
    })
}

fn head(the: &str) -> Json {
    json!({ "with": { "value": { "the": the, "as": "text:", "cardinality": "many" } } })
}

/// The rules of every run. Each stored relation is of one of them:
/// `doc/joined` of a tag with a note in the session, `doc/unnoted` of a tag
/// with none, `doc/through` of a tag whose note a deductive rule concludes
/// from, and `doc/chained` of what the first of them stored.
fn rules() -> Result<(Vec<InductiveRule>, DeductiveRule)> {
    let store = |the: &str, when: Json, unless: Json| -> Result<InductiveRule> {
        let mut rule = json!({ "assert!": head(the), "when": when });
        if unless != json!([]) {
            rule["unless"] = unless;
        }
        Ok(serde_json::from_value(rule)?)
    };
    let tag = || premise("doc/tag", "value");
    let note = || premise("doc/note", "n");
    // Every note is this one: `unless` binds no variable.
    let mut noted = note();
    noted["where"]["v"] = json!("n");
    let rules = vec![
        store("doc/joined", json!([tag(), note()]), json!([]))?,
        store("doc/unnoted", json!([tag()]), json!([noted]))?,
        store(
            "doc/through",
            json!([tag(), premise("doc/noted", "n")]),
            json!([]),
        )?,
        store(
            "doc/chained",
            json!([premise("doc/joined", "value"), note()]),
            json!([]),
        )?,
    ];
    let concluded = serde_json::from_value::<DeductiveRuleDescriptor>(json!({
        "deduce": head("doc/noted"),
        "when": [premise("doc/note", "value")]
    }))?
    .compile()?;
    Ok((rules, concluded))
}

const READ: [&str; 6] = [
    "doc/joined",
    "doc/unnoted",
    "doc/through",
    "doc/chained",
    "doc/noted",
    "session:doc/note",
];

/// A read of every value of `the` of `doc:1`.
fn values_of(the: &str) -> Result<PremiseQuery> {
    let (the, layer) = match the.strip_prefix("session:") {
        Some(the) => (the, Some("session:")),
        None => (the, None),
    };
    let mut query = AttributeQuery::new(
        Term::from(QueryRelation::from(the.parse::<Relation>()?)),
        Term::from("doc:1".parse::<Entity>()?),
        Term::var("v"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    if let Some(layer) = layer {
        query = query.with_layer(Term::Constant(Value::Entity(layer.parse()?)));
    }
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
        ["v"],
    )?)
}

/// Reads each relation of [`READ`] through `$query`, spelled and sorted.
macro_rules! read {
    ($env:expr, $query:expr) => {{
        let mut read: Vec<String> = Vec::new();
        for the in READ {
            let rows: Vec<PremiseRow> = $query
                .select(values_of(the)?)
                .perform($env)
                .try_vec()
                .await?;
            for row in &rows {
                match row.get("v") {
                    Some(Value::String(value)) => read.push(format!("{the} {value}")),
                    other => read.push(format!("{the} {other:?}")),
                }
            }
        }
        read.sort();
        read
    }};
}

/// A branch holding [`rules`].
async fn ruled<S: PeerSpace>((session, peer): &(Peer<S, Session>, Peer<S>)) -> Result<Branch> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let (stored, concluded) = rules()?;
    let mut transaction = branch.transaction().assert(concluded);
    for rule in stored {
        transaction = transaction.assert(rule);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(branch)
}

/// Runs `$steps` over `$line` (a branch or a stack), whose session is
/// `$session`: as one batch when `$chained`, else as commits. Yields what is read after each step (of a
/// batch, inside its next transaction) and after the whole.
macro_rules! run {
    ($env:expr, $line:expr, $session:expr, $steps:expr, $chained:expr) => {{
        let mut seen = Vec::new();
        if $chained {
            let first = &$steps[0];
            $session.apply(changes(&first.overlay)?)?;
            let mut batch = $line
                .transaction()
                .assert(changes(&first.link)?)
                .commit()
                .perform($env)
                .await?;
            for step in &$steps[1..] {
                $session.apply(changes(&step.overlay)?)?;
                let next = batch.transaction();
                seen.push(read!($env, next.query()));
                batch = next
                    .assert(changes(&step.link)?)
                    .commit()
                    .perform($env)
                    .await?;
            }
            batch.publish().perform($env).await?;
        } else {
            for (at, step) in $steps.iter().enumerate() {
                $session.apply(changes(&step.overlay)?)?;
                if at > 0 {
                    seen.push(read!($env, $line.query()));
                }
                $line
                    .transaction()
                    .assert(changes(&step.link)?)
                    .commit()
                    .publish()
                    .perform($env)
                    .await?;
            }
        }
        seen.push(read!($env, $line.query()));
        seen
    }};
}

/// The chains, each with what `doc/joined` holds in the end, so that a
/// comparison of two runs that both lost it does not pass.
fn chains() -> Vec<(&'static str, Vec<Step>, usize)> {
    let tagged = |tag: &'static str| ("doc/tag", tag, true);
    let note = |held: bool| ("session:doc/note", "n", held);
    // Straight into the overlay, a fact is named for no layer.
    let held = |held: bool| ("doc/note", "n", held);
    vec![
        (
            "held before the first link",
            vec![
                after(&[held(true)], &[tagged("a")]),
                link(&[tagged("b")]),
                link(&[tagged("c")]),
            ],
            3,
        ),
        (
            "written by the first link",
            vec![
                link(&[tagged("a"), note(true)]),
                link(&[tagged("b")]),
                link(&[tagged("c")]),
            ],
            3,
        ),
        (
            "written by the second link",
            vec![
                link(&[tagged("a")]),
                link(&[note(true)]),
                link(&[tagged("c")]),
            ],
            2,
        ),
        (
            "taken out of the session between two links",
            vec![
                after(&[held(true)], &[tagged("a")]),
                after(&[held(false)], &[tagged("b")]),
                link(&[tagged("c")]),
            ],
            1,
        ),
        (
            "put into the session between two links",
            vec![
                link(&[tagged("a")]),
                after(&[held(true)], &[tagged("b")]),
                link(&[tagged("c")]),
            ],
            // No commit wrote the note, so the first tag is not looked at again.
            2,
        ),
        (
            "written by one link and retracted by the next",
            vec![
                link(&[tagged("a"), note(true)]),
                link(&[note(false)]),
                link(&[tagged("c")]),
            ],
            1,
        ),
        (
            "retracted by one link and written again by the next",
            vec![
                after(&[held(true)], &[tagged("a")]),
                link(&[note(false), tagged("b")]),
                link(&[note(true)]),
                link(&[tagged("d")]),
            ],
            3,
        ),
    ]
}

async fn as_one_at_a_time<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    for (name, steps, joined) in chains() {
        let branch = ruled(&peers).await?;
        let apart = run!(env, branch, branch.overlay(), steps, false);
        let count = |seen: &[Vec<String>]| {
            let last = seen.last().into_iter().flatten();
            last.filter(|row| row.starts_with("doc/joined")).count()
        };
        assert_eq!(count(&apart), joined, "{name}: commits");

        let branch = ruled(&peers).await?;
        let chained = run!(env, branch, branch.overlay(), steps, true);
        assert_eq!(chained, apart, "{name}: a batch");

        let branch = ruled(&peers).await?;
        let stack: Stack = branch.stack().perform(env).await?;
        let session = stack.session(&"session:".parse()?)?;
        let through = run!(env, stack, session, steps, false);
        assert_eq!(through, apart, "{name}: commits through a stack");

        let branch = ruled(&peers).await?;
        let stack: Stack = branch.stack().perform(env).await?;
        let session = stack.session(&"session:".parse()?)?;
        let through = run!(env, stack, session, steps, true);
        assert_eq!(through, apart, "{name}: a batch through a stack");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_what_its_links_published_apart_leave() -> Result<()> {
    as_one_at_a_time(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_what_its_links_published_apart_leave_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    as_one_at_a_time(filesystem_session_with_peer(root.path()).await?).await
}

/// Every link of a staged chain is the revision its commit mints, tree and
/// all, and a chain that is dropped leaves the session as it was.
async fn mints_what_commits_mint<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    for (name, steps, _) in chains() {
        // The chain and the commits run over one branch, so the session is
        // moved by links alone.
        if steps[1..].iter().any(|step| !step.overlay.is_empty()) {
            continue;
        }
        let branch = ruled(&peers).await?;
        branch.overlay().apply(changes(&steps[0].overlay)?)?;
        let before = read!(env, branch.query());
        let mut batch = branch
            .transaction()
            .assert(changes(&steps[0].link)?)
            .commit()
            .perform(env)
            .await?;
        let mut staged = vec![batch.revision()];
        for step in &steps[1..] {
            batch = batch
                .assert(changes(&step.link)?)
                .commit()
                .perform(env)
                .await?;
            staged.push(batch.revision());
        }
        drop(batch);
        assert_eq!(read!(env, branch.query()), before, "{name}: dropped");

        let mut minted = Vec::new();
        for step in &steps {
            let transaction = branch.transaction().assert(changes(&step.link)?);
            transaction.commit().publish().perform(env).await?;
            minted.extend(branch.revision());
        }
        assert_eq!(staged, minted, "{name}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_mints_the_revisions_its_links_published_apart_mint() -> Result<()> {
    mints_what_commits_mint(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_mints_the_revisions_its_links_published_apart_mint_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    mints_what_commits_mint(filesystem_session_with_peer(root.path()).await?).await
}

/// A link that amends the one before it takes out of the session what that
/// one wrote, though the two are one commit; and a batch reads the session
/// as its links leave it.
#[dialog_common::test]
async fn it_takes_out_what_the_link_it_amends_wrote() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let branch = ruled(&peers).await?;
    let note = "session:doc/note n".to_string();
    let wrote = branch
        .transaction()
        .assert(changes(&[("session:doc/note", "n", true)])?)
        .commit()
        .perform(env)
        .await?;
    assert!(read!(env, wrote.query()).contains(&note), "written");
    let next = wrote
        .transaction()
        .assert(changes(&[("session:doc/note", "n", false)])?);
    assert!(!read!(env, next.query()).contains(&note), "while pending");
    let amended = next.commit().amend().perform(env).await?;
    assert!(!read!(env, amended.query()).contains(&note), "retracted");
    amended.publish().perform(env).await?;
    assert!(!read!(env, branch.query()).contains(&note), "published");
    Ok(())
}

/// What a read of the one value of `doc/note` in the session answers, of
/// two rows one commit wrote: which it is depends on the time each was
/// written at.
fn one_note() -> Result<PremiseQuery> {
    let query = AttributeQuery::new(
        Term::from(QueryRelation::from("doc/note".parse::<Relation>()?)),
        Term::from("doc:1".parse::<Entity>()?),
        Term::var("v"),
        Term::blank(),
        Some(dialog_query::Cardinality::One),
    )
    .with_layer(Term::Constant(Value::Entity("session:".parse()?)));
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
        ["v"],
    )?)
}

/// A link that amends the one before it writes at that one's time, and a
/// link that does not writes later, in the batch as in what it publishes: of
/// two values, whichever is written first, both pick the same.
/// Each link writes a stored fact too: one that mints no revision is not
/// amended, and the next is a commit of its own.
#[dialog_common::test]
async fn it_writes_an_amended_link_at_the_time_of_its_commit() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let mut picked = Vec::new();
    for (first, second) in [("a", "z"), ("z", "a")] {
        for amend in [false, true] {
            let branch = ruled(&peers).await?;
            let wrote = branch
                .transaction()
                .assert(changes(&[
                    ("doc/tag", first, true),
                    ("session:doc/note", first, true),
                ])?)
                .commit()
                .perform(env)
                .await?;
            let mut commit = wrote
                .assert(changes(&[
                    ("doc/tag", second, true),
                    ("session:doc/note", second, true),
                ])?)
                .commit();
            if amend {
                commit = commit.amend();
            }
            let batch = commit.perform(env).await?;
            let staged: Vec<PremiseRow> = batch
                .query()
                .select(one_note()?)
                .perform(env)
                .try_vec()
                .await?;
            batch.publish().perform(env).await?;
            let published: Vec<PremiseRow> = branch
                .query()
                .select(one_note()?)
                .perform(env)
                .try_vec()
                .await?;
            let value = |rows: &[PremiseRow]| match rows {
                [row] => row.get("v").cloned(),
                _ => None,
            };
            assert!(value(&staged).is_some(), "one value: {staged:?}");
            assert_eq!(
                value(&staged),
                value(&published),
                "{first}, {second}, {amend}"
            );
            picked.push(value(&staged));
        }
    }
    // Two commits: the later. One commit: the same whatever the order.
    assert_eq!(picked[0], Some(Value::String("z".into())));
    assert_eq!(picked[2], Some(Value::String("a".into())));
    assert_eq!(picked[1], picked[3]);
    Ok(())
}
