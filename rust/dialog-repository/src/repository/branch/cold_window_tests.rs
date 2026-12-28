//! A window that moves on a replica that fetches what it reads, against what
//! the same polls waited for before a moved window was read by one evaluation
//! (#1360).
//!
//! That evaluation reads less than the joins it took the place of. Some of
//! what they read too early was of use to a later poll, so one poll may now
//! wait for a block that it found held before. It never waits for more than
//! was saved until then.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Value};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::rule::{DeduceDescriptor, DeductiveRule};
use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use serde_json::json;

use crate::helpers::{Counting, Order, connect};
use crate::{Download, RepositoryExt as _, SiteAddress};

const WINDOW: &str = "window:0";

/// How many messages the window shows.
const WIDTH: u64 = 6;

/// How a window goes on from poll to poll, over how many messages, and how
/// many of them a peer edits each time.
struct Walk {
    name: &'static str,
    messages: u64,
    edits: u64,
    /// Where the window is after so many moves, from a random number.
    to: fn(u64, u64) -> u64,
    /// The trips of each poll before the change, as [`trips`] counts them on
    /// the code of the integration branch.
    before: [usize; POLLS],
}

const POLLS: usize = 16;

const WALKS: [Walk; 4] = [
    Walk {
        name: "jumps",
        messages: 2_500,
        edits: 0,
        to: |_, random| random % 2_480,
        before: [0; POLLS],
    },
    Walk {
        name: "jumps, with edits",
        messages: 2_500,
        edits: 5,
        to: |_, random| random % 2_480,
        before: [0; POLLS],
    },
    Walk {
        name: "goes on, with edits",
        messages: 600,
        edits: 150,
        to: |nth, _| 100 + 3 * nth,
        before: [0; POLLS],
    },
    Walk {
        name: "swings, with edits",
        messages: 600,
        edits: 150,
        to: |nth, _| [100, 400][nth as usize % 2],
        before: [0; POLLS],
    },
];

/// Numbers that are the same in every run.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// Assert in `changes` that `of` has the one value `is` of `the`.
fn put(changes: &mut Changes, the: &str, of: &str, is: Value) -> Result<()> {
    AttributeStatement {
        the: the.parse()?,
        of: of.parse()?,
        is,
        cardinality: Some(Cardinality::One),
    }
    .assert(changes);
    Ok(())
}

fn natural(is: u64) -> Value {
    Value::UnsignedInt(is.into())
}

/// Put the window at `at`.
fn place(changes: &mut Changes, at: u64) -> Result<()> {
    put(changes, "window/from", WINDOW, natural(at))?;
    put(changes, "window/to", WINDOW, natural(at + WIDTH))
}

/// Each message of the window with the mood of the one it answers, and the
/// query of it.
fn shown() -> Result<(DeductiveRule, ConceptQuery)> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let one = |the: &str, of: serde_json::Value, is: &str| {
        json!({ "assert": { "the": { "symbol:": the }, "cardinality": "one" },
                "where": { "of": of, "is": var(is) } })
    };
    let attribute = json!({ "the": "page/mood", "cardinality": "one" });
    let window = json!({ "entity:": WINDOW });
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{ "attribute": attribute, "of": var("message"), "is": var("mood") }],
        "when": [
            one("window/from", window.clone(), "from"),
            one("window/to", window, "to"),
            one("message/at", var("message"), "at"),
            { "assert": ">=", "where": { "of": var("at"), "with": var("from") } },
            { "assert": "<", "where": { "of": var("at"), "with": var("to") } },
            one("message/answers", var("message"), "answered"),
            one("message/mood", var("answered"), "mood")
        ]
    }))?;
    let predicate: ConceptDescriptor =
        serde_json::from_value(json!({ "with": { "mood": attribute } }))?;
    let mut terms = Parameters::new();
    for name in ["this", "mood"] {
        terms.insert(name.into(), Term::var(name));
    }
    Ok((rule.compile()?, ConceptQuery { predicate, terms }))
}

/// The round trips each poll of `walk` waits for, the answers of a trip given
/// in `order`. The tree is the same in every run.
async fn trips(walk: &Walk, order: Order) -> Result<Vec<usize>> {
    let seed = Seed::new(1360);
    let _entropy = seed.entropy();
    let (author, profile) = seed.session_with_peer().await;
    let list = profile
        .space(seed.name("list"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&author)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold-window"));
    let site = FileSystem::open(&location).await?;
    list.did()
        .credential()
        .key("self")
        .save(Credential::Signer(list.credential().clone()))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), list.did(), &author).await?;
    let served = remote.branch("main").open().perform(&author).await?;
    let upstream = list.branch("main").open().perform(&author).await?;
    upstream.set_upstream(served).perform(&author).await?;

    let mut random = Random(0x9e37_79b9);
    let (rule, query) = shown()?;
    let mut changes = Changes::new();
    for at in 0..walk.messages {
        let this = format!("message:{at}");
        let answered: Entity = format!("message:{}", random.next() % walk.messages).parse()?;
        put(&mut changes, "message/at", &this, natural(at))?;
        put(&mut changes, "message/mood", &this, natural(random.next() % 6))?;
        put(&mut changes, "message/answers", &this, Value::Entity(answered))?;
        let text = Value::String(format!("{at:.<200}"));
        put(&mut changes, "message/text", &this, text)?;
    }
    place(&mut changes, 2)?;
    upstream
        .transaction()
        .assert(&rule)
        .integrate(changes)
        .commit()
        .publish()
        .perform(&author)
        .await?;
    upstream.push().perform(&author).await?.context("pushed")?;

    let keys = Seed::new(1361);
    let (session, reader) = keys.session_with_peer().await;
    let grant = list
        .access()
        .claim(&list)
        .delegate(reader.did())
        .perform(&author)
        .await?;
    reader.access().save(grant).perform(&session).await?;
    let replica = reader
        .space(keys.name("replica"))
        .create()
        .with_credential(keys.signer("replica").await?)
        .perform(&session)
        .await?;
    let origin = connect("origin", address, list.did(), &session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let env = Counting::new(session).on_demand();

    let mut kept = branch.subscribe(query.clone());
    let mut taken = Vec::new();
    for nth in 0..POLLS {
        if nth > 0 {
            let at = (walk.to)(nth as u64, random.next());
            let mut changes = Changes::new();
            place(&mut changes, at)?;
            for _ in 0..walk.edits {
                let this = format!("message:{}", random.next() % walk.messages);
                put(&mut changes, "message/mood", &this, natural(random.next() % 6))?;
            }
            upstream
                .transaction()
                .integrate(changes)
                .commit()
                .publish()
                .perform(&author)
                .await?;
            upstream.push().perform(&author).await?.context("pushed")?;
        }
        branch.pull(Download::MinimalRanges).perform(&env).await?;
        branch.refresh(&env).await?;
        let (polled, rounds) = env.rounds(order, kept.poll(&env)).await;
        polled?;
        assert_eq!(kept.results().len(), WIDTH as usize, "{} {nth}", walk.name);
        taken.push(rounds.len());
    }
    Ok(taken)
}

/// No poll of a moving window waits for more than one trip above what it did
/// before the change, and from the first poll to any later one they never wait
/// for more in all.
#[dialog_common::test]
async fn it_is_never_behind_in_all_where_one_poll_waits_a_trip_longer() -> Result<()> {
    for walk in &WALKS {
        for order in [Order::Together, Order::LastFirst] {
            let taken = trips(walk, order).await?;
            let said = format!(
                "{}, {order:?}: {taken:?}, and before {:?}",
                walk.name, walk.before
            );
            let (mut now, mut then) = (0, 0);
            for (taken, before) in taken.iter().zip(walk.before) {
                (now, then) = (now + taken, then + before);
                assert!(*taken <= before + 1, "{said}");
                assert!(now <= then, "{said}");
            }
        }
    }
    Ok(())
}
