//! A window over a list that a replica fetches as it is read: what a live
//! query fetches, and how many fetches wait for one another.

use super::*;
use crate::{Download, LayerDeclaration, LayerType, Stack, session_layer};
use dialog_corpus::{Cardinality, Changes, Statement as _};
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::rule::{DeductiveRule, DeductiveRuleDescriptor};
use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Term};
use serde_json::json;
use std::time::Duration;

/// How many messages a window shows.
const WIDTH: u64 = 50;

const WINDOW: &str = "window:0";
const ROOM: &str = "room:0";

/// The key of the message at `at`.
fn key(at: u64) -> String {
    format!("n{at:05}")
}

/// That `of` has the one value `is` of `the`.
fn one(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: the.parse()?,
        of: of.parse()?,
        is,
        cardinality: Some(Cardinality::One),
    })
}

/// Write `statement` into `layer`, or into the primary for none.
fn write(changes: &mut Changes, statement: AttributeStatement, layer: Option<&Entity>) {
    match layer {
        Some(layer) => statement.at(layer.clone()).assert(changes),
        None => statement.assert(changes),
    }
}

/// The window at `lower`, in `layer` or in the primary.
fn bounds(lower: u64, layer: Option<&Entity>) -> Result<Changes> {
    let mut changes = Changes::new();
    for (the, at) in [("window/lower", lower), ("window/upper", lower + WIDTH)] {
        let bound = one(the, WINDOW, Value::String(key(at)))?;
        write(&mut changes, bound, layer);
    }
    Ok(changes)
}

/// The rule of what the window shows, and the query of it.
fn shown() -> Result<(DeductiveRule, ConceptQuery)> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let head = json!({ "with": {
        "at": { "the": "page/at", "as": "text:" },
        "body": { "the": "page/body", "as": "text:" }
    }});
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": head,
        "when": [
            { "assert": { "with": {
                "lower": { "the": "window/lower", "as": "text:" },
                "upper": { "the": "window/upper", "as": "text:" }
              }},
              "where": { "this": { "entity:": WINDOW },
                         "lower": var("lower"), "upper": var("upper") } },
            { "assert": { "the": { "domain": "room.log", "keyed": "dictionary" },
                          "cardinality": "many" },
              "where": { "of": { "entity:": ROOM },
                         "is": var("this"), "key": var("at") } },
            { "assert": { "with": { "body": { "the": "message/body", "as": "text:" } } },
              "where": { "this": var("this"), "body": var("body") } },
            { "assert": ">=", "where": { "of": var("at"), "with": var("lower") } },
            { "assert": "<", "where": { "of": var("at"), "with": var("upper") } }
        ]
    }))?;
    let rule = rule.compile()?;
    let predicate: ConceptDescriptor = serde_json::from_value(head)?;
    let mut terms = Parameters::new();
    for name in ["this", "at", "body"] {
        terms.insert(name.into(), Term::var(name));
    }
    Ok((rule, ConceptQuery { predicate, terms }))
}

/// Publish a list of `messages`, their bodies in `layer` if one is given,
/// the rule and the window at 100. Each is `wordy` where it holds texts
/// the window does not show, so that a leaf holds few of them.
async fn publish(
    s3: &S3Address,
    messages: u64,
    layer: Option<&Entity>,
    wordy: bool,
) -> Result<(
    Repository<SignerCredential>,
    Branch,
    Peer<VolatileSpace, dialog_peer::Session>,
)> {
    let (operator, profile) = test_session_with_peer().await;
    let (repo, branch) = setup_repo_with_s3_remote(&operator, &profile, s3, "window-a").await?;
    if let Some(layer) = layer {
        branch
            .transaction()
            .assert(LayerDeclaration::new(layer.clone(), LayerType::Branch))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
    }
    let author = branch.stack().perform(&operator).await?;
    for start in (0..messages).step_by(2_000) {
        let mut changes = Changes::new();
        for at in start..(start + 2_000).min(messages) {
            let this = format!("message:{at}");
            let body = one(
                "message/body",
                &this,
                Value::String(format!("message {at}")),
            )?;
            write(&mut changes, body, layer);
            if wordy {
                for the in [
                    "message/draft",
                    "message/mood",
                    "message/note",
                    "message/style",
                ] {
                    let text = Value::String(format!("{at:.<80}"));
                    write(&mut changes, one(the, &this, text)?, None);
                }
            }
            let entry = Value::Entity(this.parse()?);
            write(
                &mut changes,
                one(&format!("room.log/{}", key(at)), ROOM, entry)?,
                None,
            );
        }
        author.assert(changes).perform(&operator).await?;
    }
    branch
        .transaction()
        .assert(&shown()?.0)
        .assert(bounds(100, None)?)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.push().perform(&operator).await?.context("pushed")?;
    Ok((repo, branch, operator))
}

/// A replica of the list, and the env it performs through.
struct Follower {
    branch: Branch,
    stack: Stack,
    env: Counting<Peer<VolatileSpace, dialog_peer::Session>>,
}

/// A replica that adopted the list and read none of it, its
/// stack declaring `layer` if one is given, and the env it performs through.
async fn window_follower(
    s3: &S3Address,
    subject: dialog_varsig::Did,
    name: &str,
    layer: Option<&Entity>,
    pull: Download,
) -> Result<Follower> {
    let (operator, profile) = test_session_with_peer().await;
    let env = Counting::new(operator);
    let site = s3_site_address(s3);
    profile
        .secrets()
        .site(&site)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile)
        .await?;
    let repo = profile
        .space(unique_name(name))
        .open()
        .perform(&env)
        .await?;
    let origin = connect("origin", site, subject, &env).await?;
    let branch = repo.branch("main").open().perform(&env).await?;
    let remote = origin.branch("main").open().perform(&env).await?;
    branch.set_upstream(remote).perform(&env).await?;
    branch
        .pull(pull)
        .perform(&env)
        .await?
        .context("the list's head is adopted")?;
    let mut stack = branch.stack();
    if let Some(layer) = layer {
        stack = stack.declare(LayerDeclaration::new(layer.clone(), LayerType::Branch));
    }
    let stack = stack.perform(&env).await?;
    Ok(Follower { branch, stack, env })
}

/// On a replica that holds none of the rows a window moves to, the live
/// query fetches what the same query asked afresh fetches, and waits for no
/// longer a run of fetches one after another. Over the primary alone.
#[dialog_common::test]
async fn it_moves_a_window_on_a_cold_replica_for_what_a_fresh_read_fetches(
    s3: S3Address,
) -> Result<()> {
    moves_on_a_cold_replica(&s3, false).await
}

/// The same over three layers: the list in the primary, the messages'
/// bodies in a durable layer of its own, and the window in `session:`.
#[dialog_common::test]
async fn it_moves_a_window_over_three_layers_of_a_cold_replica_for_what_a_fresh_read_fetches(
    s3: S3Address,
) -> Result<()> {
    moves_on_a_cold_replica(&s3, true).await
}

/// Two replicas in one state: one keeps the query of a window and polls it,
/// the other asks it anew at each move.
async fn moves_on_a_cold_replica(s3: &S3Address, layered: bool) -> Result<()> {
    let notes: Entity = "memory:notes".parse()?;
    let layer = layered.then_some(&notes);
    let session = layered.then(session_layer);
    let (repo, _branch, _operator) = publish(s3, 6_000, layer, false).await?;
    let (_, query) = shown()?;
    let lazily = Download::MinimalRanges;
    let keeps = window_follower(s3, repo.did(), "window-b", layer, lazily.clone()).await?;
    let asks = window_follower(s3, repo.did(), "window-c", layer, lazily).await?;
    let (keeps, kept_env) = (keeps.stack, keeps.env);
    let (asks, asked_env) = (asks.stack, asks.env);
    kept_env.reset();
    let mut kept = keeps.subscription(query.clone());
    kept.poll(&kept_env).await?.context("the first window")?;
    println!(
        "WINDOW first, layered {layered}: {} fetches, round trips {}",
        kept_env.count("Hydrate"),
        kept_env.longest_serial_fetch_run()
    );
    let mut first = asks.subscription(query.clone());
    first.poll(&asked_env).await?.context("the first window")?;

    for lower in [3_000, 5_000, 1_500] {
        for (stack, env) in [(&keeps, &kept_env), (&asks, &asked_env)] {
            stack
                .assert(bounds(lower, session.as_ref())?)
                .perform(env)
                .await?;
            env.reset();
        }
        let delta = kept.poll(&kept_env).await?.context("the window moved")?;
        assert_eq!(delta.asserted.len(), WIDTH as usize, "rows at {lower}");
        let mut asked = asks.subscription(query.clone());
        let delta = asked.poll(&asked_env).await?.context("asked afresh")?;
        assert_eq!(delta.asserted.len(), WIDTH as usize, "rows at {lower}");
        let fetched = |env: &Counting<_>| (env.count("Hydrate"), env.longest_serial_fetch_run());
        let (moved, fresh) = (fetched(&kept_env), fetched(&asked_env));
        println!(
            "WINDOW at {lower}, layered {layered}: kept {moved:?}, asked {fresh:?} (fetches, serial run)"
        );
        assert!(fresh.0 > 0, "the replica is cold at {lower}");
        assert!(
            moved.0 <= fresh.0 && moved.1 <= fresh.1,
            "at {lower} the kept query fetched {moved:?}, the asked one {fresh:?}"
        );
    }
    Ok(())
}

/// The round trips of the polls of a replica that pulls each time a peer
/// edited every message and moved the window to the next of `moves`.
async fn follow(s3: &S3Address, moves: &[u64], pull: Download) -> Result<usize> {
    let messages = 800;
    let (repo, branch, author) = publish(s3, messages, None, true).await?;
    let follower = window_follower(s3, repo.did(), "window-b", None, pull.clone()).await?;
    let env = &follower.env.clone().delayed(Duration::from_millis(12));
    let mut kept = follower.stack.subscription(shown()?.1);
    kept.poll(env).await?.context("the first window")?;
    let mut trips = 0;
    for (round, lower) in moves.iter().enumerate() {
        let mut changes = bounds(*lower, None)?;
        for at in 0..messages {
            let pin = one(
                "message/pin",
                &format!("message:{at}"),
                Value::String(format!("{round}")),
            )?;
            write(&mut changes, pin, None);
        }
        branch
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(&author)
            .await?;
        branch.push().perform(&author).await?.context("pushed")?;
        env.reset();
        follower
            .branch
            .pull(pull.clone())
            .perform(env)
            .await?
            .context("the edits")?;
        env.reset();
        kept.poll(env).await?.context("the window moved")?;
        trips += env.round_trips();
        assert_eq!(kept.results().len(), WIDTH as usize, "round {round}");
    }
    Ok(trips)
}

/// A window that swings between two places of a list, each of whose
/// messages a peer edits in the meantime, finds the place it comes back to
/// fetched with the changes. Joining each move with the query took 80 to
/// 85 round trips here, and evaluating the query with nothing fetched
/// ahead 99 to 104.
#[dialog_common::test]
async fn it_swings_a_window_over_edits_in_the_round_trips_of_a_join(s3: S3Address) -> Result<()> {
    let moves: Vec<u64> = (0..20).map(|round| 300 + (round % 2) * 100).collect();
    for (pull, most) in [(Download::MinimalRanges, 92), (Download::QueriedRanges, 2)] {
        let trips = follow(&s3, &moves, pull.clone()).await?;
        println!("WINDOW swings, {pull:?}: {trips} round trips");
        assert!(trips <= most, "{pull:?}: {trips} round trips");
    }
    Ok(())
}
