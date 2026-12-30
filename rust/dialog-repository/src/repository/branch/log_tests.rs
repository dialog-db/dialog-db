//! A log: the messages of a channel as a keyed collection of the channel,
//! where the key of each entry holds the order of its message. These tests
//! read a window of a log as a rule does: the entries of one collection
//! between two keys, each joined to its message. They count the rows that
//! each read takes from the store.
//!
//! The entity index sorts by entity, then attribute, then value, and the
//! attribute of an entry is its domain, a `/`, and its key. So the entries of
//! one log sit side by side in key order, and a comparison on the key reads
//! the entries in its range alone (see `ConceptQuery::key_bound`).

use anyhow::Result;
use dialog_corpus::position::{self, Bias, Position};
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, Session};
use dialog_query::attribute::Relation;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptConclusion, ConceptQuery, DeductiveRule, Output as _,
    Parameters, Term,
};
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Map, Value as Json, json};

use crate::Branch;
use crate::helpers::test_repo;

type Operator = Peer<VolatileSpace, Session>;

/// The fields of a message, each read once per entity under `last`.
const FIELDS: [(&str, &str); 3] = [
    ("channel", "entity:"),
    ("number", "natural:"),
    ("text", "text:"),
];

/// The fields of a message, as a concept of `namespace`.
fn fields(namespace: &str) -> Json {
    let mut with = Map::new();
    for (name, kind) in FIELDS {
        with.insert(
            name.to_string(),
            json!({ "the": format!("{namespace}/{name}"), "as": kind }),
        );
    }
    json!({ "with": with })
}

/// How a log keys its entries.
#[derive(Clone, Copy, PartialEq)]
enum Keyed {
    /// A symbol: the letter `n` and the number, padded so that the keys
    /// order as the numbers do.
    Dictionary,
    /// A position, as `dialog/position` derives one for each append.
    Sequence,
}

impl Keyed {
    fn name(self) -> &'static str {
        match self {
            Keyed::Dictionary => "dictionary",
            Keyed::Sequence => "sequence",
        }
    }
}

/// The keys of the entries of one log, in the order of their numbers.
struct Keys(Vec<String>);

impl Keys {
    fn of(keyed: Keyed, count: u64) -> Result<Keys> {
        let mut keys = Vec::new();
        let mut last: Option<Position> = None;
        for number in 0..count {
            keys.push(match keyed {
                Keyed::Dictionary => format!("n{number:05}"),
                Keyed::Sequence => {
                    let bias = Bias::derive(format!("message:{number}").as_bytes());
                    let next = match &last {
                        Some(last) => position::insert(&bias, last..),
                        None => position::insert(&bias, ..),
                    };
                    let next = next.map_err(|error| anyhow::anyhow!("{error}"))?;
                    last = Some(next.clone());
                    next.as_str().to_string()
                }
            });
        }
        Ok(Keys(keys))
    }

    fn at(&self, number: u64) -> &str {
        &self.0[number as usize]
    }
}

/// The concept of a channel that a window reads: its log alone.
fn log(keyed: Keyed) -> Json {
    json!({ "with": { "log": {
        "the": { "domain": "chat.channel.log", "keyed": keyed.name() },
        "as": "entity:",
        "pick": "all",
    } } })
}

/// One side of a window: a key, and whether the window holds it.
#[derive(Clone, Copy)]
struct Bound<'a> {
    key: &'a str,
    inclusive: bool,
}

/// A window of the log of a channel: its bounds on the key, and its channel.
#[derive(Clone, Copy)]
struct Window<'a> {
    /// Whether the head of the rule also holds the key of each entry.
    key_in_head: bool,
    keyed: Keyed,
    channel: Option<&'a str>,
    lower: Option<Bound<'a>>,
    upper: Option<Bound<'a>>,
}

impl Window<'_> {
    /// The rule of the window, as a renderer writes the rule of a segment:
    /// each entry of the log between the bounds, joined to its message.
    fn rule(&self) -> Result<DeductiveRule> {
        let channel = match self.channel {
            Some(channel) => json!({ "entity:": channel }),
            None => json!({ "?": { "name": "of" } }),
        };
        let mut when = vec![json!({
            "assert": log(self.keyed),
            "where": {
                "this": channel,
                "log": {
                    "the": { "?": { "name": "key" } },
                    "is": { "?": { "name": "this" } }
                }
            }
        })];
        for (bound, lower) in [(self.lower, true), (self.upper, false)] {
            let Some(bound) = bound else { continue };
            let assert = match (lower, bound.inclusive) {
                (true, true) => ">=",
                (true, false) => ">",
                (false, true) => "<=",
                (false, false) => "<",
            };
            when.push(json!({
                "assert": assert,
                "where": { "of": { "?": { "name": "key" } }, "with": { "text:": bound.key } }
            }));
        }
        let mut terms = Map::new();
        terms.insert("this".to_string(), json!({ "?": { "name": "this" } }));
        for (name, _) in FIELDS {
            terms.insert(name.to_string(), json!({ "?": { "name": name } }));
        }
        when.push(json!({ "assert": fields("chat.message"), "where": terms }));
        let deduce = self.head();
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": deduce,
            "when": when,
        }))?;
        Ok(descriptor.compile()?)
    }

    /// The head of the rule: each field of a message, and the key of its
    /// entry when the window asks for it.
    fn head(&self) -> Json {
        let mut head = fields("test.window");
        if self.key_in_head {
            head["with"]["key"] = json!({ "the": "test.window/key", "as": "text:", "pick": "all" });
        }
        head
    }

    /// The query of the head of the rule.
    fn query(&self) -> Result<ConceptQuery> {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        for (name, _) in FIELDS {
            terms.insert(name.into(), Term::var(name));
        }
        if self.key_in_head {
            terms.insert("key".into(), Term::var("key"));
        }
        Ok(ConceptQuery {
            predicate: serde_json::from_value(self.head())?,
            terms,
        })
    }
}

/// The entity of a channel.
fn channel(at: usize) -> String {
    format!("channel:{at}")
}

/// The facts of one message of a channel, and its entry in the log of that
/// channel under `key`.
fn post<L: crate::Line>(
    mut transaction: crate::Transaction<L>,
    at: usize,
    name: &str,
    number: u64,
    key: &str,
) -> Result<crate::Transaction<L>> {
    let of: Entity = channel(at).parse()?;
    let this: Entity = format!("message:{at}-{name}").parse()?;
    let entry = Relation::from(CorpusRelation::try_from(format!("chat.channel.log/{key}"))?);
    transaction = transaction
        .assert(
            dialog_query::the!("chat.message/channel")
                .of(this.clone())
                .is(of.clone()),
        )
        .assert(
            dialog_query::the!("chat.message/number")
                .of(this.clone())
                .is(number),
        )
        .assert(
            dialog_query::the!("chat.message/text")
                .of(this.clone())
                .is("hello".to_string()),
        )
        .assert(entry.of(of).is(this));
    Ok(transaction)
}

/// A new branch of a chat: one channel for each count of `counts`, with that
/// many messages, each with its entry in the log of its channel. A channel
/// also has a name, which is a fact of the channel outside its log.
async fn opened(keyed: Keyed, counts: &[u64]) -> Result<(Branch, Operator, Keys)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let most = counts.iter().copied().max().unwrap_or(0);
    let keys = Keys::of(keyed, most)?;
    for (at, count) in counts.iter().enumerate() {
        let of: Entity = channel(at).parse()?;
        branch
            .transaction()
            .assert(
                dialog_query::the!("chat.channel/name")
                    .of(of)
                    .is(format!("channel {at}")),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        // A few thousand messages for each commit keeps a commit small.
        for start in (0..*count).step_by(2_000) {
            let mut transaction = branch.transaction();
            for number in start..(*count).min(start + 2_000) {
                transaction = post(
                    transaction,
                    at,
                    &number.to_string(),
                    number,
                    keys.at(number),
                )?;
            }
            transaction.commit().publish().perform(&operator).await?;
        }
    }
    Ok((branch, operator, keys))
}

/// What a first read of a window reads: its rows, and how many rows of the
/// store it took to find them.
///
/// The window's rule is laid in the branch's overlay for this read and
/// retracted after it: two rules with one head both answer, so a rule left
/// from an earlier read would answer for this one.
async fn first_read(
    branch: &Branch,
    operator: &Operator,
    window: Window<'_>,
) -> Result<(Vec<ConceptConclusion>, usize)> {
    let rule = window.rule()?;
    branch.overlay().assert(rule.clone())?;
    let mut subscription = branch.subscribe(window.query()?).counting();
    let delta = subscription.poll(operator).await?.expect("the first read");
    let read = subscription
        .rows_read()
        .ok_or_else(|| anyhow::anyhow!("a counting subscription counts"))?;
    branch.overlay().retract(rule)?;
    Ok((delta.asserted, read))
}

/// The numbers of `rows`, sorted.
fn numbers(rows: &[ConceptConclusion]) -> Result<Vec<u64>> {
    let mut numbers = rows
        .iter()
        .map(|row| row.get::<u64>("number"))
        .collect::<Result<Vec<_>, _>>()?;
    numbers.sort_unstable();
    Ok(numbers)
}

/// The channel and the number of each of `rows`, sorted.
fn places(rows: &[ConceptConclusion]) -> Result<Vec<(String, u64)>> {
    let mut places = rows
        .iter()
        .map(|row| {
            Ok((
                row.get::<Entity>("channel")?.to_string(),
                row.get::<u64>("number")?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    places.sort();
    Ok(places)
}

fn at_least(key: &str) -> Option<Bound<'_>> {
    Some(Bound {
        key,
        inclusive: true,
    })
}

fn below(key: &str) -> Option<Bound<'_>> {
    Some(Bound {
        key,
        inclusive: false,
    })
}

/// The most rows that a read of a window of `rows` messages takes from the
/// store: one entry of the log and one row of each field for each message.
/// Each field of the head follows from the message, so the body of the rule
/// is evaluated once for all of them (see `DeductiveRule::repeats`).
/// The two rows more are slack for an entry at an exclusive bound.
fn budget(rows: usize) -> usize {
    (1 + FIELDS.len()) * rows + 2
}

/// A window of 99 messages of a log of 10,000 reads the entries of the window
/// and the fields of their messages. Its cost follows the window, and not the
/// log: with no narrowing, the scan of the log alone reads 10,000 entries.
#[dialog_common::test]
async fn it_reads_a_window_of_a_log_by_its_keys() -> Result<()> {
    let (branch, operator, keys) = opened(Keyed::Dictionary, &[10_000, 300, 300]).await?;
    let general = channel(0);
    let window = Window {
        key_in_head: false,
        keyed: Keyed::Dictionary,
        channel: Some(&general),
        lower: at_least(keys.at(4_901)),
        upper: below(keys.at(5_000)),
    };
    let (rows, read) = first_read(&branch, &operator, window).await?;
    assert_eq!(numbers(&rows)?, (4_901..5_000).collect::<Vec<_>>());
    assert!(
        rows.iter()
            .all(|row| row.get::<Entity>("channel").unwrap().to_string() == general)
    );
    println!("a window of 99 of 10,000 entries reads {read} rows of the store");
    assert!(
        read <= budget(99),
        "a window of 99 rows reads about its rows, and not the 10,000 entries of the log, got {read}"
    );
    Ok(())
}

/// Each form of a window answers the rows that its comparisons keep: a lower
/// bound alone, an upper bound alone, both, an exclusive and an inclusive form
/// of each, and a range that holds no entry. Each read stays near its rows.
#[dialog_common::test]
async fn it_answers_each_form_of_a_window_as_its_comparisons_do() -> Result<()> {
    let (branch, operator, keys) = opened(Keyed::Dictionary, &[400, 100]).await?;
    let general = channel(0);
    let window = |lower, upper| Window {
        key_in_head: false,
        keyed: Keyed::Dictionary,
        channel: Some(&general),
        lower,
        upper,
    };
    let strict = |key| {
        Some(Bound {
            key,
            inclusive: false,
        })
    };
    let closed = |key| {
        Some(Bound {
            key,
            inclusive: true,
        })
    };
    for (lower, upper, expected) in [
        (closed(keys.at(390)), None, 390..400),
        (strict(keys.at(390)), None, 391..400),
        (None, strict(keys.at(12)), 0..12),
        (None, closed(keys.at(12)), 0..13),
        (closed(keys.at(100)), strict(keys.at(120)), 100..120),
        (strict(keys.at(100)), closed(keys.at(120)), 101..121),
        (closed(keys.at(50)), strict(keys.at(50)), 0..0),
        (closed(keys.at(60)), strict(keys.at(20)), 0..0),
        (closed("n99000"), None, 0..0),
    ] {
        let expected: Vec<u64> = expected.collect();
        let (rows, read) = first_read(&branch, &operator, window(lower, upper)).await?;
        assert_eq!(numbers(&rows)?, expected);
        assert!(
            read <= budget(expected.len()),
            "a window of {} rows read {read}",
            expected.len()
        );
    }

    // No bound reads the whole log, as it did.
    let (rows, _) = first_read(&branch, &operator, window(None, None)).await?;
    assert_eq!(numbers(&rows)?, (0..400).collect::<Vec<_>>());
    Ok(())
}

/// A sequence keys its entries by position. A position holds digits of its
/// member after its whole part, and the positions of a log still order as its
/// appends do, so a window between two positions reads as one between two
/// symbols does.
#[dialog_common::test]
async fn it_reads_a_window_of_a_sequence() -> Result<()> {
    let (branch, operator, keys) = opened(Keyed::Sequence, &[600, 50]).await?;
    assert!(
        keys.0.windows(2).all(|pair| pair[0] < pair[1]),
        "the positions of the appends ascend"
    );
    let general = channel(0);
    let window = Window {
        key_in_head: false,
        keyed: Keyed::Sequence,
        channel: Some(&general),
        lower: at_least(keys.at(500)),
        upper: below(keys.at(540)),
    };
    let (rows, read) = first_read(&branch, &operator, window).await?;
    assert_eq!(numbers(&rows)?, (500..540).collect::<Vec<_>>());
    assert!(read <= budget(40), "a window of 40 rows read {read}");
    Ok(())
}

/// With the channel free, a window answers the rows of each log between its
/// keys. The plan of the rule is free to start from the messages here, and it
/// does, so this test holds the answer and no count of the rows read.
#[dialog_common::test]
async fn it_reads_a_window_of_each_log_with_the_channel_free() -> Result<()> {
    let (branch, operator, keys) = opened(Keyed::Dictionary, &[300, 300, 150]).await?;
    let window = Window {
        key_in_head: false,
        keyed: Keyed::Dictionary,
        channel: None,
        lower: at_least(keys.at(148)),
        upper: below(keys.at(152)),
    };
    let (rows, _) = first_read(&branch, &operator, window).await?;
    let mut expected = Vec::new();
    for (at, count) in [300u64, 300, 150].into_iter().enumerate() {
        for number in 148..152 {
            if number < count {
                expected.push((channel(at), number));
            }
        }
    }
    expected.sort();
    assert_eq!(places(&rows)?, expected);
    Ok(())
}

/// A live query of a window keeps the range of its keys as what it demands.
/// A new entry outside the range leaves it at rest, with no row read. A new
/// entry inside the range reaches it as one row, and so does an entry that
/// leaves.
#[dialog_common::test]
async fn it_keeps_a_live_window_at_rest_for_an_entry_outside_its_keys() -> Result<()> {
    let (branch, operator, keys) = opened(Keyed::Dictionary, &[200, 200]).await?;
    let general = channel(0);
    let window = Window {
        key_in_head: false,
        keyed: Keyed::Dictionary,
        channel: Some(&general),
        lower: at_least(keys.at(100)),
        upper: below("n00104"),
    };
    branch.overlay().assert(window.rule()?)?;
    let mut subscription = branch.subscribe(window.query()?).counting();
    let first = subscription.poll(&operator).await?.expect("the first read");
    assert_eq!(numbers(&first.asserted)?, vec![100, 101, 102, 103]);

    // A new message at the end of the same log, and one in another log
    // under a key of the window.
    let read = subscription.rows_read();
    let recomputes = subscription.recomputes();
    post(branch.transaction(), 0, "late", 200, "n00200")?
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    assert!(subscription.poll(&operator).await?.is_none());
    post(branch.transaction(), 1, "other", 900, "n00102")?
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    assert!(subscription.poll(&operator).await?.is_none());
    assert_eq!(
        subscription.rows_read(),
        read,
        "an entry outside the window reads nothing"
    );
    assert_eq!(subscription.recomputes(), recomputes);

    // A second message under a key of the window: two devices that wrote
    // the same number.
    post(branch.transaction(), 0, "twin", 102, "n00102")?
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let delta = subscription.poll(&operator).await?.expect("a new row");
    assert_eq!(numbers(&delta.asserted)?, vec![102]);
    assert!(delta.retracted.is_empty());

    // An entry that leaves the log leaves the window.
    let of: Entity = general.parse()?;
    let gone: Entity = "message:0-101".parse()?;
    let entry = Relation::from(CorpusRelation::try_from(
        "chat.channel.log/n00101".to_string(),
    )?);
    branch
        .transaction()
        .retract(entry.of(of).is(gone))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let delta = subscription.poll(&operator).await?.expect("a row left");
    assert_eq!(numbers(&delta.retracted)?, vec![101]);
    assert!(delta.asserted.is_empty());
    Ok(())
}

/// A read of a window merges the tree with the session overlay of its
/// snapshot. An entry that the overlay holds shows when its key is in the
/// window, and stays out when it is not, as it would once committed.
#[dialog_common::test]
async fn it_reads_a_window_through_a_session_overlay() -> Result<()> {
    let (branch, operator, keys) = opened(Keyed::Dictionary, &[50]).await?;
    let general = channel(0);
    let window = Window {
        key_in_head: false,
        keyed: Keyed::Dictionary,
        channel: Some(&general),
        lower: at_least(keys.at(40)),
        upper: below("n00060"),
    };
    let snapshot = branch.snapshot().expect("a snapshot");
    let of: Entity = general.parse()?;
    for (name, number, key) in [("inside", 55u64, "n00055"), ("outside", 70, "n00070")] {
        let this: Entity = format!("message:0-{name}").parse()?;
        let entry = Relation::from(CorpusRelation::try_from(format!("chat.channel.log/{key}"))?);
        let overlay = snapshot.overlay();
        overlay.assert(
            dialog_query::the!("chat.message/channel")
                .of(this.clone())
                .is(of.clone()),
        )?;
        overlay.assert(
            dialog_query::the!("chat.message/number")
                .of(this.clone())
                .is(number),
        )?;
        overlay.assert(
            dialog_query::the!("chat.message/text")
                .of(this.clone())
                .is("hello".to_string()),
        )?;
        overlay.assert(entry.of(of.clone()).is(this))?;
    }
    let rows = snapshot
        .query()
        .with(window.rule()?)
        .select(window.query()?)
        .perform(&operator)
        .try_vec()
        .await?;
    let mut expected: Vec<u64> = (40..50).collect();
    expected.push(55);
    assert_eq!(numbers(&rows)?, expected);
    Ok(())
}

/// A second entry of the log that holds a message of the channel `at`, under
/// `key`.
async fn held_again(
    branch: &Branch,
    operator: &Operator,
    at: usize,
    name: &str,
    key: &str,
) -> Result<()> {
    let of: Entity = channel(at).parse()?;
    let this: Entity = format!("message:{at}-{name}").parse()?;
    let entry = Relation::from(CorpusRelation::try_from(format!("chat.channel.log/{key}"))?);
    branch
        .transaction()
        .assert(entry.of(of).is(this))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(())
}

/// The body of the rule of a window gives one row for each entry, so a message
/// that two entries hold comes from it twice. Each field of the head follows
/// from the message, so the two rows are one row of the head, and the window
/// answers it once. The answer equals what one evaluation for each field
/// gives: a stored fact of an attribute of the head turns the fast path off,
/// and the same window then reads each field through the rule on its own.
#[dialog_common::test]
async fn it_answers_a_window_once_for_a_message_that_two_entries_hold() -> Result<()> {
    let (branch, operator, keys) = opened(Keyed::Dictionary, &[400, 100]).await?;
    held_again(&branch, &operator, 0, "150", "n00155x").await?;
    let general = channel(0);
    let window = Window {
        key_in_head: false,
        keyed: Keyed::Dictionary,
        channel: Some(&general),
        lower: at_least(keys.at(140)),
        upper: below(keys.at(160)),
    };
    let (fast, fast_read) = first_read(&branch, &operator, window).await?;
    assert_eq!(numbers(&fast)?, (140..160).collect::<Vec<_>>());
    assert!(
        fast_read <= budget(21),
        "20 messages from 21 entries read {fast_read}"
    );

    // A row with a value of one field alone is no instance of the head: the
    // answer stays the same, and each attribute now has a stored source.
    let lone: Entity = "other:lone".parse()?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("test.window/text")
                .of(lone)
                .is("alone".to_string()),
        )
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let (slow, slow_read) = first_read(&branch, &operator, window).await?;
    assert_eq!(numbers(&slow)?, numbers(&fast)?);
    assert!(
        fast_read * 2 < slow_read,
        "the slow path reads the body for each field: {fast_read} against {slow_read}"
    );
    Ok(())
}

/// A head that holds the key of each entry is not determined by its entity:
/// a message that two entries hold has two keys. Each other field of the head
/// follows from the message, so the body is evaluated once for all the fields,
/// and the window answers the message once for each of its keys. The answer
/// equals what one evaluation for each field gives: a stored fact of an
/// attribute of the head turns the fast path off for the comparison.
#[dialog_common::test]
async fn it_answers_each_key_of_a_message_when_the_head_holds_the_key() -> Result<()> {
    let (branch, operator, keys) = opened(Keyed::Dictionary, &[400]).await?;
    held_again(&branch, &operator, 0, "150", "n00155x").await?;
    let general = channel(0);
    let window = Window {
        key_in_head: true,
        keyed: Keyed::Dictionary,
        channel: Some(&general),
        lower: at_least(keys.at(140)),
        upper: below(keys.at(160)),
    };
    let (rows, read) = first_read(&branch, &operator, window).await?;
    let mut expected: Vec<u64> = (140..160).collect();
    expected.push(150);
    expected.sort_unstable();
    assert_eq!(numbers(&rows)?, expected);
    let mut held: Vec<String> = rows
        .iter()
        .filter(|row| row.get::<u64>("number").unwrap() == 150)
        .map(|row| row.get::<String>("key").unwrap())
        .collect();
    held.sort();
    assert_eq!(held, vec!["n00150".to_string(), "n00155x".to_string()]);
    assert!(
        read <= budget(21),
        "21 entries of 20 messages read one entry and each field of each: {read}"
    );

    lone_field(&branch, &operator).await?;
    let (slow, slow_read) = first_read(&branch, &operator, window).await?;
    assert_eq!(entries(&slow)?, entries(&rows)?);
    assert!(
        read * 2 < slow_read,
        "the slow path reads the body for each field: {read} against {slow_read}"
    );
    Ok(())
}

/// A stored fact of one field of the head of a window, on an entity that no
/// entry holds. It is no instance of the head, so the answer of a window stays
/// the same. Each attribute of the head then has a stored source, which turns
/// the fast path of a rule off: the window reads each field through the rule
/// on its own.
async fn lone_field(branch: &Branch, operator: &Operator) -> Result<()> {
    let lone: Entity = "other:lone".parse()?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("test.window/text")
                .of(lone)
                .is("alone".to_string()),
        )
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(())
}

/// Each of `rows` as a line of its entity, its key, and each field, sorted.
fn entries(rows: &[ConceptConclusion]) -> Result<Vec<String>> {
    let mut lines = rows
        .iter()
        .map(|row| {
            Ok(format!(
                "{} key={} channel={} number={} text={}",
                row.entity(),
                row.get::<String>("key")?,
                row.get::<Entity>("channel")?,
                row.get::<u64>("number")?,
                row.get::<String>("text")?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    lines.sort();
    Ok(lines)
}

/// The five fields of a message of a chat, each read once per entity under
/// `last`: those of [`FIELDS`], and an author and a time.
const MESSAGE: [(&str, &str); 5] = [
    ("author", "entity:"),
    ("channel", "entity:"),
    ("number", "natural:"),
    ("text", "text:"),
    ("time", "natural:"),
];

/// The rule of a segment of a list of a collection: each entry of the log of
/// `channel` from the key `lower` up to the key `upper`, which it leaves out,
/// joined to its message of five fields. The head holds the key of each entry
/// beside the five fields.
fn segment(channel: &str, lower: &str, upper: &str) -> Result<(DeductiveRule, ConceptQuery)> {
    let mut with = Map::new();
    let mut read = Map::new();
    let mut terms = Map::new();
    let mut parameters = Parameters::new();
    terms.insert("this".to_string(), json!({ "?": { "name": "this" } }));
    parameters.insert("this".into(), Term::var("this"));
    for (name, kind) in MESSAGE {
        with.insert(
            name.to_string(),
            json!({ "the": format!("test.segment/{name}"), "as": kind }),
        );
        read.insert(
            name.to_string(),
            json!({ "the": format!("chat.message/{name}"), "as": kind }),
        );
        terms.insert(name.to_string(), json!({ "?": { "name": name } }));
        parameters.insert(name.into(), Term::var(name));
    }
    with.insert(
        "key".to_string(),
        json!({ "the": "test.segment/key", "as": "text:", "pick": "all" }),
    );
    parameters.insert("key".into(), Term::var("key"));
    let head = json!({ "with": with });
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": head,
        "when": [
            {
                "assert": log(Keyed::Dictionary),
                "where": {
                    "this": { "entity:": channel },
                    "log": {
                        "the": { "?": { "name": "key" } },
                        "is": { "?": { "name": "this" } }
                    }
                }
            },
            {
                "assert": ">=",
                "where": { "of": { "?": { "name": "key" } }, "with": { "text:": lower } }
            },
            {
                "assert": "<",
                "where": { "of": { "?": { "name": "key" } }, "with": { "text:": upper } }
            },
            { "assert": { "with": read }, "where": terms },
        ]
    }))?;
    let query = ConceptQuery {
        predicate: serde_json::from_value(head)?,
        terms: parameters,
    };
    Ok((descriptor.compile()?, query))
}

/// A segment of 20 entries of a log, whose head holds the key of each entry
/// beside the five fields of a message, reads one entry and one row for each
/// field of each message: 6 rows for each entry. With one evaluation of the
/// body for each field of the head, it read 36.
#[dialog_common::test]
async fn it_reads_one_entry_and_each_field_of_a_message_when_the_head_holds_the_key() -> Result<()>
{
    let (branch, operator, keys) = opened(Keyed::Dictionary, &[200]).await?;
    let of: Entity = channel(0).parse()?;
    let author: Entity = "person:ana".parse()?;
    let mut transaction = branch.transaction();
    for number in 0..200u64 {
        let this: Entity = format!("message:0-{number}").parse()?;
        transaction = transaction
            .assert(
                dialog_query::the!("chat.message/author")
                    .of(this.clone())
                    .is(author.clone()),
            )
            .assert(
                dialog_query::the!("chat.message/time")
                    .of(this)
                    .is(1_700_000_000_000 + number),
            );
    }
    transaction.commit().publish().perform(&operator).await?;

    let (rule, query) = segment(&channel(0), keys.at(100), keys.at(120))?;
    let mut subscription = branch.subscribe(query).counting().with(rule);
    let first = subscription.poll(&operator).await?.expect("the first read");
    assert_eq!(numbers(&first.asserted)?, (100..120).collect::<Vec<_>>());
    for row in &first.asserted {
        let number = row.get::<u64>("number")?;
        assert_eq!(row.get::<String>("key")?, keys.at(number));
        assert_eq!(row.get::<Entity>("author")?, author);
        assert_eq!(row.get::<Entity>("channel")?, of);
        assert_eq!(row.get::<u64>("time")?, 1_700_000_000_000 + number);
    }
    let read = subscription.rows_read().expect("counting");
    assert!(
        read <= (1 + MESSAGE.len()) * 20 + 2,
        "one entry and 5 fields for each of 20 entries, got {read}"
    );
    Ok(())
}

/// A live window whose head holds the key keeps the rows that a first read
/// gives, with the fast path and with the slow path. A second entry of a
/// message of the window adds a row with its own key, the first entry of that
/// message leaves, a new message comes inside the window and another outside
/// it, and a field of a message of the window changes. After each change, the
/// rows that the live query holds are the rows of a first read, and they are
/// the same rows on both paths.
#[dialog_common::test]
async fn it_keeps_a_live_window_that_holds_the_key_as_a_first_read_gives_it() -> Result<()> {
    let fast = live_keyed_window(false).await?;
    let slow = live_keyed_window(true).await?;
    assert_eq!(fast, slow);
    Ok(())
}

/// The rows of a live window whose head holds the key after each change of
/// [`it_keeps_a_live_window_that_holds_the_key_as_a_first_read_gives_it`],
/// each checked against a first read. With `slow`, a stored fact of a field of
/// the head turns the fast path off first.
async fn live_keyed_window(slow: bool) -> Result<Vec<Vec<String>>> {
    let (branch, operator, keys) = opened(Keyed::Dictionary, &[200]).await?;
    if slow {
        lone_field(&branch, &operator).await?;
    }
    let general = channel(0);
    let window = Window {
        key_in_head: true,
        keyed: Keyed::Dictionary,
        channel: Some(&general),
        lower: at_least(keys.at(140)),
        upper: below(keys.at(160)),
    };
    let mut subscription = branch
        .subscribe(window.query()?)
        .counting()
        .with(window.rule()?);
    subscription.poll(&operator).await?.expect("the first read");
    let mut seen = vec![entries(subscription.results())?];

    let of: Entity = general.parse()?;
    let held: Entity = "message:0-150".parse()?;
    let edited: Entity = "message:0-145".parse()?;
    let entry = |key: &str| -> Result<Relation> {
        Ok(Relation::from(CorpusRelation::try_from(format!(
            "chat.channel.log/{key}"
        ))?))
    };
    // Each step opens its transaction when it runs: a transaction commits
    // against the head it opened at, so one opened before the step ahead of
    // it published would be refused.
    type Step<'s> = Box<
        dyn Fn(
                crate::Transaction<&'s crate::Branch>,
            ) -> Result<crate::Transaction<&'s crate::Branch>>
            + 's,
    >;
    let steps: Vec<Step<'_>> = vec![
        Box::new(|transaction| {
            Ok(transaction.assert(entry("n00155x")?.of(of.clone()).is(held.clone())))
        }),
        Box::new(|transaction| {
            Ok(transaction.retract(entry("n00150")?.of(of.clone()).is(held.clone())))
        }),
        Box::new(|transaction| post(transaction, 0, "new", 900, "n00151x")),
        Box::new(|transaction| post(transaction, 0, "late", 901, "n00170x")),
        Box::new(|transaction| {
            Ok(transaction
                .retract(
                    dialog_query::the!("chat.message/text")
                        .of(edited.clone())
                        .is("hello".to_string()),
                )
                .assert(
                    dialog_query::the!("chat.message/text")
                        .of(edited.clone())
                        .is("edited".to_string()),
                ))
        }),
    ];
    for step in steps {
        step(branch.transaction())?
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        subscription.poll(&operator).await?;
        let live = entries(subscription.results())?;
        let (fresh, _) = first_read(&branch, &operator, window).await?;
        assert_eq!(live, entries(&fresh)?, "the live query holds a first read");
        seen.push(live);
    }
    let last = seen.last().expect("a step");
    let holds = |key: &str, number: u64| {
        last.iter().any(|row| {
            row.contains(&format!(" key={key} ")) && row.contains(&format!(" number={number} "))
        })
    };
    assert!(holds("n00155x", 150), "the second entry of 150 stays");
    assert!(!holds("n00150", 150), "the first entry of 150 left");
    assert!(holds("n00151x", 900), "the new message inside the window");
    assert!(!holds("n00170x", 901), "the new message outside the window");
    assert!(
        last.iter()
            .any(|row| row.contains(" number=145 text=edited"))
    );
    Ok(seen)
}

/// The rule of a window of the log of `channel` from the key `lower` up to the
/// key `upper`, which it leaves out, whose head holds the key of each entry
/// beside the fields of its message. The body also joins each message to the
/// entries of the log of `other` that hold it, and the head names no field of
/// those entries. So the body gives one row for each pair of an entry of the
/// window and an entry of `other` that hold one message.
fn window_twice(
    channel: &str,
    other: &str,
    lower: &str,
    upper: &str,
) -> Result<(DeductiveRule, ConceptQuery)> {
    let window = Window {
        key_in_head: true,
        keyed: Keyed::Dictionary,
        channel: Some(channel),
        lower: at_least(lower),
        upper: below(upper),
    };
    let head = window.head();
    let mut terms = Map::new();
    terms.insert("this".to_string(), json!({ "?": { "name": "this" } }));
    for (name, _) in FIELDS {
        terms.insert(name.to_string(), json!({ "?": { "name": name } }));
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": head,
        "when": [
            {
                "assert": log(Keyed::Dictionary),
                "where": {
                    "this": { "entity:": channel },
                    "log": {
                        "the": { "?": { "name": "key" } },
                        "is": { "?": { "name": "this" } }
                    }
                }
            },
            {
                "assert": log(Keyed::Dictionary),
                "where": {
                    "this": { "entity:": other },
                    "log": {
                        "the": { "?": { "name": "elsewhere" } },
                        "is": { "?": { "name": "this" } }
                    }
                }
            },
            {
                "assert": ">=",
                "where": { "of": { "?": { "name": "key" } }, "with": { "text:": lower } }
            },
            {
                "assert": "<",
                "where": { "of": { "?": { "name": "key" } }, "with": { "text:": upper } }
            },
            { "assert": fields("chat.message"), "where": terms },
        ]
    }))?;
    Ok((descriptor.compile()?, window.query()?))
}

/// An entry of a window whose head holds the key gives one row, though the
/// body derives it twice. Each message of the window has two entries in the
/// log of a second channel, so the body gives two rows for each entry of the
/// window, with the same key and the same fields. The window answers one row
/// for each entry. When one of the two entries of the second channel leaves,
/// the row stays, and when the other leaves too, the row leaves. After each
/// change, the live query holds the rows of a first read.
#[dialog_common::test]
async fn it_answers_an_entry_that_the_body_derives_twice_once_when_the_head_holds_the_key()
-> Result<()> {
    let (branch, operator, keys) = opened(Keyed::Dictionary, &[200, 0]).await?;
    let other: Entity = channel(1).parse()?;
    let entry = |key: &str| -> Result<Relation> {
        Ok(Relation::from(CorpusRelation::try_from(format!(
            "chat.channel.log/{key}"
        ))?))
    };
    let mut transaction = branch.transaction();
    for number in 100..110u64 {
        let message: Entity = format!("message:0-{number}").parse()?;
        transaction = transaction
            .assert(
                entry(&format!("x{number}a"))?
                    .of(other.clone())
                    .is(message.clone()),
            )
            .assert(entry(&format!("x{number}b"))?.of(other.clone()).is(message));
    }
    transaction.commit().publish().perform(&operator).await?;

    let (rule, query) = window_twice(&channel(0), &channel(1), keys.at(100), keys.at(110))?;
    let mut subscription = branch
        .subscribe(query.clone())
        .counting()
        .with(rule.clone());
    let first = subscription.poll(&operator).await?.expect("the first read");
    assert_eq!(
        numbers(&first.asserted)?,
        (100..110).collect::<Vec<_>>(),
        "one row for each entry"
    );
    for row in &first.asserted {
        assert_eq!(
            row.get::<String>("key")?,
            keys.at(row.get::<u64>("number")?)
        );
    }

    let message: Entity = "message:0-105".parse()?;
    for (key, stays) in [("x105a", true), ("x105b", false)] {
        branch
            .transaction()
            .retract(entry(key)?.of(other.clone()).is(message.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        subscription.poll(&operator).await?;
        let mut fresh = branch
            .subscribe(query.clone())
            .counting()
            .with(rule.clone());
        let fresh = fresh.poll(&operator).await?.expect("the first read");
        assert_eq!(
            entries(subscription.results())?,
            entries(&fresh.asserted)?,
            "the live query holds a first read"
        );
        let expected: Vec<u64> = (100..110)
            .filter(|number| stays || *number != 105)
            .collect();
        assert_eq!(
            numbers(subscription.results())?,
            expected,
            "after the leave of {key}"
        );
    }
    Ok(())
}

/// How a query of a range of a log whose head holds the key binds that key.
#[derive(Clone, Copy, Debug)]
enum KeyBinding {
    /// The query leaves the key free.
    Free,
    /// The query binds the key to the constant `n00150`.
    Constant,
    /// A rule reads the range with the key bound to a variable, which an
    /// earlier premise of its body binds to `n00150`.
    Variable,
}

/// A query of a range of a log whose head holds the key can bind that key, to a
/// constant or to a variable that an earlier premise binds. The query then asks
/// for the rows of one key. Each path of evaluation gives the same rows for it
/// as for a free key: the path of one evaluation for each entry, and the path
/// of one evaluation for each field of the head. A stored fact of a field of
/// the head turns the second path on, and the test runs it with a stored fact
/// of the text and with a stored fact of the key. The rows are the same with
/// the holder of the log bound and with the holder free, on a first read and in
/// a live query after each change.
#[dialog_common::test]
async fn it_answers_a_bound_key_on_each_path_when_the_head_holds_the_key() -> Result<()> {
    for holder_bound in [true, false] {
        for key in [KeyBinding::Constant, KeyBinding::Variable, KeyBinding::Free] {
            let fast = rows_of_a_bound_key(None, holder_bound, key).await?;
            for lone in ["text", "key"] {
                let slow = rows_of_a_bound_key(Some(lone), holder_bound, key).await?;
                assert_eq!(
                    fast, slow,
                    "holder bound: {holder_bound}, key: {key:?}, a stored {lone}"
                );
            }
            let counts: Vec<usize> = fast.iter().map(Vec::len).collect();
            let expected = match (key, holder_bound) {
                (KeyBinding::Free, true) => [20, 19, 20, 20, 21],
                (KeyBinding::Free, false) => [40, 39, 40, 40, 41],
                (_, true) => [1, 0, 1, 1, 1],
                (_, false) => [2, 1, 2, 2, 2],
            };
            assert_eq!(
                counts, expected,
                "holder bound: {holder_bound}, key: {key:?}"
            );
        }
    }
    Ok(())
}

/// The rows of a live query of a range of the log of the first holder, or of
/// the log of each holder when `holder_bound` is false, whose head holds the
/// key, as the query binds the key. The rows are those of the first read and
/// those after each of four changes: the leave of the entry under the key
/// `n00150` of the first log, a new entry under that key, a change of the text
/// of the item of that entry, and a new entry under another key of the range.
/// After each change the live query must hold the rows of a first read. With a
/// `lone` field, a stored fact of that field of the head, on an entity that no
/// entry holds, turns the fast path off first.
async fn rows_of_a_bound_key(
    lone: Option<&str>,
    holder_bound: bool,
    key: KeyBinding,
) -> Result<Vec<Vec<String>>> {
    let (branch, operator, keys) = opened(Keyed::Dictionary, &[200, 200]).await?;
    let chosen = "n00150".to_string();
    let mut setup = branch.transaction().assert(
        dialog_query::the!("test.choice/key")
            .of("choice:one".parse::<Entity>()?)
            .is(chosen.clone()),
    );
    if let Some(field) = lone {
        let the = Relation::from(CorpusRelation::try_from(format!("test.window/{field}"))?);
        setup = setup.assert(
            the.of("other:lone".parse::<Entity>()?)
                .is("alone".to_string()),
        );
    }
    setup.commit().publish().perform(&operator).await?;

    let general = channel(0);
    let window = Window {
        key_in_head: true,
        keyed: Keyed::Dictionary,
        channel: holder_bound.then_some(general.as_str()),
        lower: at_least(keys.at(140)),
        upper: below(keys.at(160)),
    };
    let rule = window.rule()?;
    let mut query = window.query()?;
    // The rule of a choice reads the range under the key that the stored
    // choice names, and its head holds what the range holds.
    let mut head = fields("test.chosen");
    head["with"]["key"] = json!({ "the": "test.chosen/key", "as": "text:", "pick": "all" });
    let mut terms = Map::new();
    terms.insert("this".to_string(), json!({ "?": { "name": "this" } }));
    terms.insert("key".to_string(), json!({ "?": { "name": "key" } }));
    for (name, _) in FIELDS {
        terms.insert(name.to_string(), json!({ "?": { "name": name } }));
    }
    let choice: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": head.clone(),
        "when": [
            {
                "assert": { "with": { "key": { "the": "test.choice/key", "as": "text:" } } },
                "where": { "this": { "entity:": "choice:one" }, "key": { "?": { "name": "key" } } }
            },
            { "assert": window.head(), "where": terms },
        ]
    }))?;
    let choice = choice.compile()?;
    match key {
        KeyBinding::Free => {}
        KeyBinding::Constant => {
            query.terms.insert("key".into(), Term::constant(chosen));
        }
        KeyBinding::Variable => {
            query.predicate = serde_json::from_value(head)?;
        }
    }
    let subscribe = || {
        branch
            .subscribe(query.clone())
            .counting()
            .with(rule.clone())
            .with(choice.clone())
    };
    let mut subscription = subscribe();
    subscription.poll(&operator).await?.expect("the first read");
    let mut seen = vec![entries(subscription.results())?];

    let of: Entity = general.parse()?;
    let held: Entity = "message:0-150".parse()?;
    let new: Entity = "message:0-new".parse()?;
    let entry = |key: &str| -> Result<Relation> {
        Ok(Relation::from(CorpusRelation::try_from(format!(
            "chat.channel.log/{key}"
        ))?))
    };
    // Each step opens its transaction when it runs: a transaction commits
    // against the head it opened at, so one opened before the step ahead of
    // it published would be refused.
    type Step<'s> = Box<
        dyn Fn(
                crate::Transaction<&'s crate::Branch>,
            ) -> Result<crate::Transaction<&'s crate::Branch>>
            + 's,
    >;
    let steps: Vec<Step<'_>> = vec![
        Box::new(|transaction| {
            Ok(transaction.retract(entry("n00150")?.of(of.clone()).is(held.clone())))
        }),
        Box::new(|transaction| post(transaction, 0, "new", 900, "n00150")),
        Box::new(|transaction| {
            Ok(transaction
                .retract(
                    dialog_query::the!("chat.message/text")
                        .of(new.clone())
                        .is("hello".to_string()),
                )
                .assert(
                    dialog_query::the!("chat.message/text")
                        .of(new.clone())
                        .is("edited".to_string()),
                ))
        }),
        Box::new(|transaction| post(transaction, 0, "other", 901, "n00151x")),
    ];
    for step in steps {
        step(branch.transaction())?
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        subscription.poll(&operator).await?;
        let live = entries(subscription.results())?;
        let mut fresh = subscribe();
        let fresh = fresh.poll(&operator).await?.expect("the first read");
        assert_eq!(
            live,
            entries(&fresh.asserted)?,
            "the live query holds a first read"
        );
        seen.push(live);
    }
    Ok(seen)
}

/// A live window keeps a message for as long as one entry of its range holds
/// it. Two entries hold message 150. The window answers it once, keeps it when
/// one of the two entries leaves, and drops it when the other leaves too.
#[dialog_common::test]
async fn it_keeps_a_row_of_a_live_window_while_one_entry_still_holds_it() -> Result<()> {
    let (branch, operator, keys) = opened(Keyed::Dictionary, &[400]).await?;
    held_again(&branch, &operator, 0, "150", "n00155x").await?;
    let general = channel(0);
    let window = Window {
        key_in_head: false,
        keyed: Keyed::Dictionary,
        channel: Some(&general),
        lower: at_least(keys.at(140)),
        upper: below(keys.at(160)),
    };
    let mut subscription = branch
        .subscribe(window.query()?)
        .counting()
        .with(window.rule()?);
    let first = subscription.poll(&operator).await?.expect("the first read");
    assert_eq!(numbers(&first.asserted)?, (140..160).collect::<Vec<_>>());

    let of: Entity = general.parse()?;
    let held: Entity = "message:0-150".parse()?;
    let leave = |key: &str| -> Result<_> {
        let entry = Relation::from(CorpusRelation::try_from(format!("chat.channel.log/{key}"))?);
        Ok(branch
            .transaction()
            .retract(entry.of(of.clone()).is(held.clone())))
    };
    leave("n00150")?
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    if let Some(delta) = subscription.poll(&operator).await? {
        assert!(
            delta.asserted.is_empty() && delta.retracted.is_empty(),
            "the other entry still holds the message"
        );
    }
    assert_eq!(subscription.results().len(), 20);

    leave("n00155x")?
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let delta = subscription.poll(&operator).await?.expect("the row left");
    assert_eq!(numbers(&delta.retracted)?, vec![150]);
    assert_eq!(subscription.results().len(), 19);
    Ok(())
}

/// The field of a head that may have several values for one entity.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Free {
    /// None: an entity has one row.
    None,
    /// The key of the entry.
    Key,
    /// A value of a field that keeps many.
    Tag,
    /// A number of a field that keeps many, stored as numbers of several
    /// types.
    Amount,
}

impl Free {
    const ALL: [Free; 4] = [Free::None, Free::Key, Free::Tag, Free::Amount];

    fn field(self) -> Option<(&'static str, &'static str)> {
        match self {
            Free::None => None,
            Free::Key => Some(("key", "text:")),
            Free::Tag => Some(("tag", "text:")),
            Free::Amount => Some(("amount", "number:")),
        }
    }
}

/// The rule of a list of the items that a holder's entries name, and the
/// concept it concludes: two fields of an item, and the one of `free`. The
/// body reads the tags and the amounts of an item too, where `beside`, which
/// repeats its rows.
fn list_of_items(free: Free, beside: bool) -> Result<(DeductiveRule, Json)> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let many = |name: &str, kind: &str| {
        json!({
            "assert": { "with": { "is": {
                "the": format!("item/{name}"), "as": kind, "cardinality": "many"
            } } },
            "where": { "this": var("this"), "is": var(name) }
        })
    };
    let mut when = vec![
        json!({
            "assert": { "with": { "log": {
                "the": { "domain": "holder.log", "keyed": "dictionary" },
                "as": "entity:",
                "cardinality": "many"
            } } },
            "where": { "this": var("of"), "log": { "the": var("key"), "is": var("this") } }
        }),
        json!({
            "assert": { "with": {
                "title": { "the": "item/title", "as": "text:" },
                "size": { "the": "item/size", "as": "number:" }
            } },
            "where": { "this": var("this"), "title": var("title"), "size": var("size") }
        }),
    ];
    if beside || free == Free::Tag {
        when.push(many("tag", "text:"));
    }
    if beside || free == Free::Amount {
        when.push(many("amount", "number:"));
    }
    let mut head = json!({ "with": {
        "title": { "the": "list/title", "as": "text:" },
        "size": { "the": "list/size", "as": "number:" }
    } });
    if let Some((name, kind)) = free.field() {
        head["with"][name] =
            json!({ "the": format!("list/{name}"), "as": kind, "cardinality": "many" });
    }
    let rule: DeductiveRuleDescriptor =
        serde_json::from_value(json!({ "deduce": head.clone(), "when": when }))?;
    Ok((rule.compile()?, head))
}

/// The rule that keeps one value of `field` of a list, for `item`, or of all
/// its items: the newest, which it can tell by how the rows of the list stand.
fn newest_of_a_list(head: &Json, field: &str, item: Option<&str>) -> Result<DeductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let item = match item {
        Some(item) => json!({ "entity:": item }),
        None => var("item"),
    };
    let mut terms = json!({ "this": item });
    for name in head["with"].as_object().expect("the fields").keys() {
        terms[name] = var(name);
    }
    let kind = &head["with"][field]["as"];
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { field: { "the": "newest/is", "as": kind } } },
        "when": [
            { "assert": head, "where": terms },
            { "assert": "==", "where": { "this": var("this"), "is": { "entity:": "newest:one" } } }
        ]
    }))?;
    Ok(rule.compile()?)
}

/// `rows` as text, sorted: the entity and each of `fields`.
fn written(rows: &[ConceptConclusion], fields: &[String]) -> Result<Vec<String>> {
    let mut lines = Vec::new();
    for row in rows {
        let mut line = row.entity().to_string();
        for field in fields {
            line += &format!(" {field}={:?}", row.view(field));
        }
        lines.push(line);
    }
    lines.sort();
    Ok(lines)
}

/// What a list answers when its rule is evaluated once is what it answers when
/// each field is read on its own, whatever is stored: the same rows, as often,
/// and the same value to a rule that keeps the newest of them. A stored fact
/// of a field of the head, of an entity that is no item, has each field read on
/// its own.
#[dialog_common::test]
async fn it_answers_a_list_as_a_read_of_each_field_does() -> Result<()> {
    let numbers = [
        Value::UnsignedInt(4),
        Value::SignedInt(-4),
        Value::Float(4.0),
        Value::Float(4.3),
        Value::Decimal("4.3".parse()?),
        Value::Decimal("4.0".parse()?),
    ];
    let lone: Entity = "other:lone".parse()?;
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut below = move |bound: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        ((state >> 32) % bound as u64) as usize
    };
    let (operator, profile) = test_session_with_peer().await;
    let mut repeated = 0;
    for round in 0..8 {
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        // One fact in each commit, so that each stands on its own.
        for _ in 0..80 {
            let item = format!("item:{}", below(4));
            let text = |name: usize| Value::String(format!("t{name}"));
            let number = |at: usize| numbers[at].clone();
            let (the, of, is, cardinality) = match below(6) {
                0 | 1 => (
                    format!("holder.log/k{}", below(6)),
                    format!("holder:{}", below(2)),
                    Value::Entity(item.parse()?),
                    Cardinality::One,
                ),
                2 => (
                    "item/title".to_string(),
                    item,
                    text(below(3)),
                    Cardinality::One,
                ),
                3 => (
                    "item/size".to_string(),
                    item,
                    number(below(6)),
                    Cardinality::One,
                ),
                4 => (
                    "item/tag".to_string(),
                    item,
                    text(below(3)),
                    Cardinality::Many,
                ),
                _ => (
                    "item/amount".to_string(),
                    item,
                    number(below(6)),
                    Cardinality::Many,
                ),
            };
            let fact = AttributeStatement {
                the: Relation::from(CorpusRelation::try_from(the)?),
                of: of.parse()?,
                is,
                cardinality: Some(cardinality),
            };
            let transaction = branch.transaction().assert(fact);
            transaction.commit().publish().perform(&operator).await?;
        }

        let mut queries = Vec::new();
        for free in Free::ALL {
            for beside in [false, true] {
                let (rule, head) = list_of_items(free, beside)?;
                let fields: Vec<String> = (head["with"].as_object().expect("the fields").keys())
                    .cloned()
                    .collect();
                let mut whole = Parameters::new();
                whole.insert("this".into(), Term::var("this"));
                for field in &fields {
                    whole.insert(field.clone(), Term::var(field.clone()));
                }
                let mut of_one = whole.clone();
                of_one.insert("this".into(), Term::constant("item:1".parse::<Entity>()?));
                let mut titled = whole.clone();
                titled.insert("title".into(), Term::constant("t1".to_string()));
                let mut asked = vec![whole, of_one, titled];
                if free == Free::Key {
                    let mut keyed = asked[0].clone();
                    keyed.insert("key".into(), Term::constant("k1".to_string()));
                    asked.push(keyed);
                }
                for terms in asked {
                    let what = format!("{free:?}, beside {beside}, {terms:?}");
                    let predicate = serde_json::from_value(head.clone())?;
                    let query = ConceptQuery { predicate, terms };
                    queries.push((what, vec![rule.clone()], query, fields.clone()));
                }
                for field in &fields {
                    for item in [None, Some("item:1")] {
                        let newest = newest_of_a_list(&head, field, item)?;
                        let mut terms = Parameters::new();
                        terms.insert("this".into(), Term::var("this"));
                        terms.insert(field.clone(), Term::var(field.clone()));
                        let kind = &head["with"][field]["as"];
                        let predicate = serde_json::from_value(
                            json!({ "with": { field: { "the": "newest/is", "as": kind } } }),
                        )?;
                        queries.push((
                            format!("the newest {field} of {free:?}, beside {beside}, of {item:?}"),
                            vec![rule.clone(), newest],
                            ConceptQuery { predicate, terms },
                            vec![field.clone()],
                        ));
                    }
                }
            }
        }
        let mut answers: [Vec<Vec<String>>; 2] = [Vec::new(), Vec::new()];
        for apart in [false, true] {
            if apart {
                branch
                    .transaction()
                    .assert(
                        dialog_query::the!("list/title")
                            .of(lone.clone())
                            .is("alone".to_string()),
                    )
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await?;
            }
            for (_, rules, query, fields) in &queries {
                let mut read = branch.query();
                for rule in rules {
                    read = read.with(rule.clone());
                }
                let rows = read
                    .select(query.clone())
                    .perform(&operator)
                    .try_vec()
                    .await?;
                answers[usize::from(apart)].push(written(&rows, fields)?);
            }
        }
        let [once, apart] = answers;
        for (at, (what, ..)) in queries.iter().enumerate() {
            assert_eq!(once[at], apart[at], "round {round}: {what}");
            repeated += usize::from(once[at].len() > 1);
        }
    }
    assert!(repeated > 100, "the lists have rows to compare: {repeated}");
    Ok(())
}
