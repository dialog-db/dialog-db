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
use dialog_capability::Provider;
use dialog_corpus::{
    Cardinality, Changes, Entity, FetchBudget, Speculation, Statement as _, Value,
};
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

const PAGE: &str = "page:0";

/// How many messages the window shows.
const WIDTH: u64 = 6;

/// What the live query asks for.
#[derive(Clone, Copy, PartialEq)]
enum Asked {
    /// Each message of the window, with the mood of the one it answers.
    Messages,
    /// The moods of the window's messages, gathered on one page, and the
    /// messages that answer the page. None does, so a move changes the page
    /// and no row, and to find that the page changed is all there is to do.
    Page,
    /// The mood of every message, beside what a page of its name may gather.
    /// None is a page, so a move changes nothing here either.
    Beside,
}

/// How a window goes on from poll to poll, over how many messages, and how
/// many of them a peer edits each time.
struct Walk {
    name: &'static str,
    asked: Asked,
    messages: u64,
    edits: u64,
    /// Where the window is after so many moves, from a random number.
    to: fn(u64, u64) -> u64,
    /// The trips of each poll before the change, as [`trips`] counts them on
    /// the integration branch, whatever the order.
    before: [usize; POLLS],
}

const POLLS: usize = 16;

const WALKS: [Walk; 6] = [
    Walk {
        name: "jumps",
        asked: Asked::Messages,
        messages: 2_500,
        edits: 0,
        to: |_, random| random % 2_480,
        before: [8, 9, 3, 3, 3, 3, 3, 3, 3, 2, 1, 1, 1, 2, 1, 1],
    },
    Walk {
        name: "jumps, with edits",
        asked: Asked::Messages,
        messages: 2_500,
        edits: 5,
        to: |_, random| random % 2_480,
        before: [8, 9, 3, 3, 3, 2, 3, 3, 2, 2, 4, 1, 1, 4, 1, 2],
    },
    Walk {
        name: "goes on, with edits",
        asked: Asked::Messages,
        messages: 600,
        edits: 150,
        to: |nth, _| 100 + 3 * nth,
        before: [8, 2, 4, 3, 3, 4, 4, 2, 2, 2, 2, 4, 4, 2, 2, 2],
    },
    Walk {
        name: "swings, with edits",
        asked: Asked::Messages,
        messages: 600,
        edits: 150,
        to: |nth, _| [100, 400][nth as usize % 2],
        before: [8, 2, 4, 3, 4, 5, 3, 2, 2, 2, 2, 2, 5, 2, 2, 2],
    },
    // Finding out that the page changed asks for the window's messages side by
    // side. Where answers come one at a time, to stop at the first drops the
    // rest, and the fourth poll waits for them again.
    Walk {
        name: "jumps, on a page nothing answers",
        asked: Asked::Page,
        messages: 600,
        edits: 5,
        to: |_, random| random % 580,
        before: [5, 1, 2, 1, 1, 1, 2, 1, 1, 1, 2, 1, 1, 1, 4, 1],
    },
    // A rule that stops at its first row once the poll has waited drops the
    // lookups under way, and the third poll waits for them again.
    Walk {
        name: "swings, beside a page",
        asked: Asked::Beside,
        messages: 600,
        edits: 5,
        to: |nth, _| [500, 20, 260][nth as usize % 3],
        before: [9, 2, 2, 1, 2, 1, 2, 1, 1, 1, 2, 1, 1, 1, 1, 4],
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

/// The rules of what is asked for, and the query of it.
fn shown(asked: Asked) -> Result<(Vec<DeductiveRule>, ConceptQuery)> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, cardinality: &str, of: &serde_json::Value, is: &str| {
        json!({ "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
                "where": { "of": of, "is": var(is) } })
    };
    let one = |the: &str, of: &str, is: &str| read(the, "one", &var(of), is);
    let window = json!({ "entity:": WINDOW });
    let within = [
        read("window/from", "one", &window, "from"),
        read("window/to", "one", &window, "to"),
        one("message/at", "message", "at"),
        json!({ "assert": ">=", "where": { "of": var("at"), "with": var("from") } }),
        json!({ "assert": "<", "where": { "of": var("at"), "with": var("to") } }),
    ];
    let rule = |the: &str, cardinality: &str, of: &str, when: Vec<serde_json::Value>| {
        let rule: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{ "attribute": { "the": the, "cardinality": cardinality },
                         "of": var(of), "is": var("mood") }],
            "when": when
        }))?;
        anyhow::Ok(rule.compile()?)
    };
    let (rules, field) = match asked {
        Asked::Messages => {
            let mut when = within.to_vec();
            when.push(one("message/answers", "message", "answered"));
            when.push(one("message/mood", "answered", "mood"));
            let shown = rule("shown/mood", "one", "message", when)?;
            (vec![shown], ("shown/mood", "one"))
        }
        Asked::Beside => {
            let mut when = within.to_vec();
            when.push(one("message/answers", "message", "answered"));
            when.push(read("message/mood", "one", &var("answered"), "far"));
            when.push(read("message/mood", "many", &var("message"), "mood"));
            when.push(json!({ "assert": "==",
                "where": { "this": var("page"), "is": { "entity:": PAGE } } }));
            let page = rule("page/mood", "one", "page", when)?;
            let mut gathered = one("page/mood", "message", "any");
            gathered["assert"]["optional"] = json!(true);
            let reads = vec![gathered, one("message/mood", "message", "mood")];
            let beside = rule("answer/mood", "many", "message", reads)?;
            (vec![page, beside], ("answer/mood", "many"))
        }
        Asked::Page => {
            let mut when = within.to_vec();
            when.push(read("message/mood", "many", &var("message"), "mood"));
            when.push(json!({ "assert": "==",
                "where": { "this": var("page"), "is": { "entity:": PAGE } } }));
            let page = rule("page/mood", "one", "page", when)?;
            let reads = vec![
                read("page/mood", "many", &var("page"), "any"),
                one("message/mood", "page", "mood"),
                one("message/answers", "message", "page"),
            ];
            let answers = rule("answer/mood", "many", "message", reads)?;
            (vec![page, answers], ("answer/mood", "many"))
        }
    };
    let predicate: ConceptDescriptor = serde_json::from_value(
        json!({ "with": { "mood": { "the": field.0, "cardinality": field.1 } } }),
    )?;
    let mut terms = Parameters::new();
    for name in ["this", "mood"] {
        terms.insert(name.into(), Term::var(name));
    }
    Ok((rules, ConceptQuery { predicate, terms }))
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
    let (rules, query) = shown(walk.asked)?;
    let mut changes = Changes::new();
    for rule in &rules {
        rule.assert(&mut changes);
    }
    for at in 0..walk.messages {
        let this = format!("message:{at}");
        let answered: Entity = format!("message:{}", random.next() % walk.messages).parse()?;
        put(&mut changes, "message/at", &this, natural(at))?;
        put(
            &mut changes,
            "message/mood",
            &this,
            natural(random.next() % 6),
        )?;
        put(
            &mut changes,
            "message/answers",
            &this,
            Value::Entity(answered),
        )?;
        let text = Value::String(format!("{at:.<200}"));
        put(&mut changes, "message/text", &this, text)?;
    }
    place(&mut changes, 2)?;
    upstream
        .transaction()
        .integrate(changes)
        .commit()
        .publish()
        .perform(&author)
        .await?;
    upstream.push().perform(&author).await?.context("pushed")?;

    let keys = Seed::new(1361);
    let (session, reader) = keys.session_with_peer().await;
    Provider::<Speculation>::execute(&session, ())
        .await
        .set_budget(FetchBudget::ZERO);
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
    let env = Counting::new(session);

    let mut kept = branch.subscribe(query.clone());
    let mut taken = Vec::new();
    for nth in 0..POLLS {
        if nth > 0 {
            let at = (walk.to)(nth as u64, random.next());
            let mut changes = Changes::new();
            place(&mut changes, at)?;
            for _ in 0..walk.edits {
                let this = format!("message:{}", random.next() % walk.messages);
                put(
                    &mut changes,
                    "message/mood",
                    &this,
                    natural(random.next() % 6),
                )?;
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
        let rows = match walk.asked {
            Asked::Messages => WIDTH as usize,
            Asked::Page => 0,
            Asked::Beside => walk.messages as usize,
        };
        assert_eq!(kept.results().len(), rows, "{} {nth}", walk.name);
        taken.push(rounds.len());
    }
    Ok(taken)
}

/// No poll of a moving window waits for more than one trip above what it did
/// before the change, and from the first poll to any later one they never wait
/// for more in all.
#[dialog_common::test]
async fn it_is_never_behind_in_all_where_one_poll_waits_a_trip_longer() -> Result<()> {
    let mut worse = Vec::new();
    for walk in &WALKS {
        for order in Order::ALL {
            let taken = trips(walk, order).await?;
            let (mut now, mut then) = (0, 0);
            let kept = taken.iter().zip(&walk.before).all(|(taken, before)| {
                (now, then) = (now + taken, then + before);
                *taken <= before + 1 && now <= then
            });
            if !kept {
                let name = walk.name;
                worse.push(format!(
                    "{name}, {order:?}: {taken:?} for {:?}",
                    walk.before
                ));
            }
        }
    }
    assert!(worse.is_empty(), "{}", worse.join("\n"));
    Ok(())
}

/// Each move of a window that jumps is found by asking for the new head, so
/// the poll has waited before it evaluates anything. What the rows of the new
/// window point at is then asked for together. An evaluation that knew only
/// of its own waits asked for the first alone, and for the rest once that was
/// there: 3 trips more over the first of these walks, and 5 over the second.
#[dialog_common::test]
async fn it_asks_together_for_what_the_rows_point_at_once_the_poll_has_waited() -> Result<()> {
    let most = [
        [8, 3, 3, 3, 3, 2, 2, 2, 3, 2, 1, 1, 1, 2, 1, 1],
        [8, 3, 2, 2, 2, 2, 2, 3, 1, 2, 3, 1, 1, 4, 1, 2],
    ];
    for (walk, most) in WALKS.iter().zip(most) {
        for order in Order::ALL {
            let taken = trips(walk, order).await?;
            assert!(
                taken.iter().zip(most).all(|(taken, most)| *taken <= most),
                "{}, {order:?}: {taken:?} for {most:?}",
                walk.name
            );
        }
    }
    Ok(())
}
