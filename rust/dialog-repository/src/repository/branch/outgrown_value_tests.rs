//! A row left out because a value it would hold is too large, or nests too
//! deep, is reported (#1746).
//!
//! The rows beside it answer, whoever wrote the fact or the rule that would
//! make the value: a read, a subscription and a commit each go on, and each
//! says which rule left rows out and which limit it met.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{
    Cardinality, Changes, Composite, Entity, Fact, MAX_DEPTH, Selector, Statement as _,
    Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::growth::{Limits, SetLimits};
use dialog_query::error::TypeError;
use dialog_query::query::{Application, Fold, PremiseQuery};
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::rule::body::WRITES_FORMAT;
use dialog_query::rule::statement::derives_entities;
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};
use dialog_query::types::Any;
use dialog_query::unmade::ValueLimit;
use dialog_query::{DeductiveRule, MapPattern, Premise, Proposition, Term};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use crate::helpers::{arrive, test_repo};
use crate::rules::error::set_aside_attr;
use crate::{Branch, CommitError, Download, Entry, Report, RuleError};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `the` of `?of` is `?is`.
fn read(the: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var(of), "is": var(is) }
    })
}

/// A list of the variable `of` alone, one deeper than it is.
fn listing(of: &str) -> Json {
    json!({ "match": { "list": [var(of)] } })
}

fn equal(this: Json, is: Json) -> Json {
    json!({ "assert": "==", "where": { "this": this, "is": is } })
}

/// A rule concluding `is` under `the` of `?t` where `when` holds.
fn deducing(the: &str, is: Json, when: Vec<Json>) -> Result<DeductiveRule> {
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": "many" },
            "of": var("t"),
            "is": is
        }],
        "when": when
    }))?;
    Ok(rule.compile()?)
}

/// `s/listed` of a thing is a list of each of its `s/holds`.
fn wrapping() -> Result<DeductiveRule> {
    deducing("s/listed", listing("n"), vec![read("s/holds", "t", "n")])
}

/// The query of `premises` for `select`.
fn asking(premises: Vec<Json>, select: &[&str]) -> Result<PremiseQuery> {
    let premises = premises
        .into_iter()
        .map(|premise| {
            Ok(Premise::Assert(serde_json::from_value::<Proposition>(
                premise,
            )?))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(PremiseQuery::new(premises, select.iter().copied())?)
}

/// What each `?t` has of `the`.
fn holding(the: &str) -> Result<PremiseQuery> {
    asking(vec![read(the, "t", "n")], &["t", "n"])
}

fn put(changes: &mut Changes, the: &str, of: &str, is: Value) -> Result<()> {
    changes.associate(the.parse()?, of.parse()?, is, Cardinality::Many);
    Ok(())
}

fn text(text: &str) -> Value {
    Value::String(text.into())
}

/// A list nested `depth` deep.
fn nested(depth: usize) -> Result<Value> {
    let mut value = text("core");
    for _ in 0..depth {
        value = Value::Composite(Composite::list([value])?);
    }
    Ok(value)
}

fn left_out(rule: Option<&Entity>, limit: ValueLimit) -> Entry {
    let rule = rule.cloned();
    Entry::RowsLeftOut { rule, limit }
}

/// The things `query` answers about, sorted, and what its report says: asked
/// anew, and of a subscription polled twice, which say the same.
async fn answered<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    query: &PremiseQuery,
) -> Result<(BTreeSet<String>, Vec<Entry>)> {
    let about = |rows: &[<PremiseQuery as Application>::Conclusion]| -> BTreeSet<String> {
        rows.iter()
            .map(|row| match row.get("t") {
                Some(Value::Entity(thing)) => thing.to_string(),
                other => panic!("no thing: {other:?}"),
            })
            .collect()
    };
    let (rows, report) = branch
        .query()
        .select(query.clone())
        .perform(session)
        .try_report()
        .await?;
    let anew = (about(&rows), report.entries());

    let mut live = branch.subscribe(query.clone());
    live.poll(session).await?;
    assert_eq!((about(live.results()), live.report().entries()), anew);
    // A poll that finds nothing moved gives no rows, and what the rows it
    // keeps left out is said still.
    assert!(live.poll(session).await?.is_none());
    assert_eq!((about(live.results()), live.report().entries()), anew);
    Ok(anew)
}

/// One text or composite of no more than some kilobytes: forty values each
/// twice the one before pass it without taking the memory of a release's.
fn small() -> SetLimits {
    Limits {
        weight_of_one: 1 << 14,
        ..Limits::RELEASED
    }
    .set()
}

/// Forty rules of a peer, each concluding the value of the one before twice:
/// the one that meets the limit is named, by a read of what it derives and
/// by a read of the last, and the rows of those before it answer.
#[dialog_common::test]
async fn it_names_the_pulled_rule_that_made_a_value_too_large() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    for texts in [false, true] {
        let repo = test_repo(session, &peer).await;
        let theirs = repo.branch("theirs").open().perform(session).await?;
        let mut facts = Changes::new();
        put(&mut facts, "c/v0", "t:1", text("a"))?;
        let mut rules = Vec::new();
        for at in 1..=40 {
            let mut when = vec![read(&format!("c/v{}", at - 1), "t", "n")];
            let is = match texts {
                true => var("m"),
                false => json!({ "match": { "map": [
                    [{ "text:": "left" }, var("n")],
                    [{ "text:": "right" }, var("n")]
                ] } }),
            };
            when.extend(texts.then(|| {
                json!({
                    "assert": "text/concatenate",
                    "where": { "first": var("n"), "second": var("n"), "is": var("m") }
                })
            }));
            let rule = deducing(&format!("c/v{at}"), is, when)?;
            rule.clone().assert(&mut facts);
            rules.push(rule.this());
        }
        arrive(&theirs, session, facts).await?;

        let main = repo.branch("main").open().perform(session).await?;
        let mut own = Changes::new();
        put(&mut own, "s/own", "t:1", text("kept"))?;
        main.transaction()
            .assert(own)
            .commit()
            .publish()
            .perform(session)
            .await?;
        main.pull(Download::MinimalRanges)
            .from(&theirs)
            .perform(session)
            .await?;

        let mut met = None;
        for (at, rule) in rules.iter().enumerate() {
            let (rows, said) =
                answered(&main, session, &holding(&format!("c/v{}", at + 1))?).await?;
            if rows.is_empty() {
                assert_eq!(said, [left_out(Some(rule), ValueLimit::Size)]);
                met = Some(rule);
                break;
            }
            assert_eq!(said, [], "texts: {texts}, after {at}");
        }
        let met = met.expect("a rule meets the limit");
        let (rows, said) = answered(&main, session, &holding("c/v40")?).await?;
        assert_eq!(rows, BTreeSet::new());
        assert_eq!(said, [left_out(Some(met), ValueLimit::Size)]);

        // Nothing of it is stored: the rule holds as it was written, and
        // what else the replica reads says nothing of it.
        let (rows, said) = answered(&main, session, &holding("s/own")?).await?;
        assert_eq!((rows.len(), said), (1, vec![]));
        for relation in ["dialog.rule/error", "dialog.rule/quarantined"] {
            let (rows, _) = answered(&main, session, &holding(relation)?).await?;
            assert_eq!(rows, BTreeSet::new(), "{relation}");
        }
    }
    Ok(())
}

/// Facts of a peer, each as deep as a value may be, make a rule meet the
/// limit: they take no row of another fact with them, however the rule makes
/// its value, and the rule is said once for all of them.
#[dialog_common::test]
async fn it_answers_beside_a_fact_that_makes_a_rule_meet_the_limit() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let several: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [
            {
                "attribute": { "the": "s/listed", "cardinality": "many" },
                "of": var("t"),
                "is": listing("n")
            },
            {
                "attribute": { "the": "s/seen", "cardinality": "many" },
                "of": var("t"),
                "is": listing("n")
            }
        ],
        "when": [read("s/holds", "t", "n")]
    }))?;
    let gathering = |fold: Json| -> Result<DeductiveRule> {
        let rule: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{
                "attribute": { "the": "s/listed", "cardinality": "one" },
                "of": var("t"),
                "is": var("n"),
                "fold": fold
            }],
            "when": [read("s/holds", "t", "n")]
        }))?;
        Ok(rule.compile()?)
    };
    // A recursion that ends: what starts it makes the value, and it follows
    // `s/next` to things that hold nothing themselves.
    let following = deducing(
        "s/listed",
        var("n"),
        vec![read("s/next", "b", "t"), read("s/listed", "b", "n")],
    )?;
    for (name, rule, beside) in [
        ("one head", wrapping()?, None),
        ("two heads", several.compile()?, None),
        (
            "a list",
            gathering(json!({ "apply": "list", "by": var("n") }))?,
            None,
        ),
        ("a set", gathering(json!({ "apply": "distinct" }))?, None),
        ("a recursion", wrapping()?, Some(following)),
    ] {
        let repo = test_repo(session, &peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let mut facts = Changes::new();
        for at in 0..20 {
            put(
                &mut facts,
                "s/holds",
                &format!("deep:{at}"),
                nested(MAX_DEPTH)?,
            )?;
        }
        put(&mut facts, "s/holds", "t:2", nested(MAX_DEPTH - 1)?)?;
        put(&mut facts, "s/holds", "t:3", text("flat"))?;
        rule.clone().assert(&mut facts);
        let recurs = beside.is_some();
        if let Some(beside) = beside {
            put(&mut facts, "s/next", "t:3", Value::Entity("t:4".parse()?))?;
            beside.assert(&mut facts);
        }
        arrive(&main, session, facts).await?;

        let (rows, said) = answered(&main, session, &holding("s/listed")?).await?;
        let mut expected = BTreeSet::from(["t:2".to_string(), "t:3".to_string()]);
        expected.extend(recurs.then(|| "t:4".to_string()));
        assert_eq!(rows, expected, "{name}");
        assert_eq!(
            said,
            [left_out(Some(&rule.this()), ValueLimit::Depth)],
            "{name}"
        );

        let (rows, said) = answered(&main, session, &holding("s/holds")?).await?;
        assert_eq!((rows.len(), said), (22, vec![]), "{name}");
    }
    Ok(())
}

/// A subscription says it of a fact that arrives after it answered, when it
/// maintains the one thing the fact is about.
#[dialog_common::test]
async fn it_says_live_what_a_fact_arriving_later_leaves_out() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut facts = Changes::new();
    let rule = wrapping()?;
    rule.clone().assert(&mut facts);
    put(&mut facts, "s/holds", "t:1", text("flat"))?;
    arrive(&main, session, facts).await?;

    let mut live = main.subscribe(holding("s/listed")?);
    live.poll(session).await?;
    assert_eq!((live.results().len(), live.report().entries()), (1, vec![]));

    let mut later = Changes::new();
    put(&mut later, "s/holds", "t:2", nested(MAX_DEPTH)?)?;
    put(&mut later, "s/holds", "t:3", text("flat"))?;
    arrive(&main, session, later).await?;
    live.poll(session).await?;
    assert_eq!(live.results().len(), 2);
    assert_eq!(
        live.report().entries(),
        [left_out(Some(&rule.this()), ValueLimit::Depth)]
    );
    Ok(())
}

/// A value a query makes itself, of a fact a peer wrote: the read answers
/// the others and names the query, not a rule. Where the query compares
/// what it makes with what is stored, no row is missing and nothing is said.
#[dialog_common::test]
async fn it_names_the_query_where_the_query_makes_the_value() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut facts = Changes::new();
    put(&mut facts, "s/holds", "t:1", nested(MAX_DEPTH)?)?;
    put(&mut facts, "s/holds", "t:2", text("flat"))?;
    arrive(&main, session, facts).await?;

    let makes = asking(
        vec![read("s/holds", "t", "n"), equal(var("m"), listing("n"))],
        &["t", "m"],
    )?;
    let (rows, said) = answered(&main, session, &makes).await?;
    assert_eq!(rows, BTreeSet::from(["t:2".to_string()]));
    assert_eq!(said, [left_out(None, ValueLimit::Depth)]);

    let compares = asking(
        vec![
            read("s/holds", "t", "n"),
            read("s/holds", "u", "m"),
            equal(var("m"), listing("n")),
        ],
        &["t", "m"],
    )?;
    let (rows, _) = answered(&main, session, &compares).await?;
    assert_eq!(rows, BTreeSet::new());
    Ok(())
}

/// A value that nests too deep as it is written is one no fact gives: the
/// query and the rule are refused where they are made.
#[dialog_common::test]
fn it_refuses_a_value_written_past_the_limit() -> Result<()> {
    let written = |depth: usize| {
        let list = (0..depth).fold(var("n"), |inner, _| json!({ "list": [inner] }));
        json!({ "match": list })
    };
    let query = |depth: usize| -> Result<Result<PremiseQuery, TypeError>> {
        let premises = vec![read("s/holds", "t", "n"), equal(var("m"), written(depth))]
            .into_iter()
            .map(|premise| {
                Ok(Premise::Assert(serde_json::from_value::<Proposition>(
                    premise,
                )?))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(PremiseQuery::new(premises, ["t", "m"]))
    };
    let rule = |depth: usize| -> Result<Result<DeductiveRule, TypeError>> {
        let rule: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{
                "attribute": { "the": "s/listed", "cardinality": "many" },
                "of": var("t"),
                "is": written(depth)
            }],
            "when": [read("s/holds", "t", "n")]
        }))?;
        Ok(rule.compile())
    };
    let depth = ValueLimit::Depth;
    assert!(query(30)?.is_ok());
    assert!(rule(30)?.is_ok());
    let refused = query(MAX_DEPTH + 1)?;
    assert!(
        matches!(&refused, Err(TypeError::Outgrown { limit }) if *limit == depth),
        "{refused:?}"
    );
    let refused = rule(MAX_DEPTH + 1)?;
    assert!(
        matches!(&refused, Err(TypeError::Outgrown { limit }) if *limit == depth),
        "{refused:?}"
    );
    Ok(())
}

/// A rule that writes a value past the limit, stored: the commit that would
/// store it is refused and writes nothing, and one of a peer is set aside
/// and reported, while the rule beside it answers. The value is a constant
/// that nests far and the lists around it, as no body that writes every
/// level itself is read back.
#[dialog_common::test]
async fn it_sets_aside_a_stored_rule_written_past_the_limit() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let beside = wrapping()?;
    let around = 20;
    let constant = Term::<Any>::Constant(nested(MAX_DEPTH - around)?);
    let list = (0..=around).fold(
        serde_json::to_value(constant)?,
        |inner, _| json!({ "list": [inner] }),
    );
    #[derive(serde::Serialize)]
    struct Body {
        format: u64,
        rule: DeduceDescriptor,
    }
    let body = Body {
        format: WRITES_FORMAT,
        rule: serde_json::from_value(json!({
            "deduce": [{
                "attribute": { "the": "s/listed", "cardinality": "many" },
                "of": var("t"),
                "is": { "match": list }
            }],
            "when": [read("s/holds", "t", "n")]
        }))?,
    };
    let rule: Entity = "rule:deep".parse()?;
    let mut stored = Changes::new();
    let source = Value::Bytes(serde_ipld_dagcbor::to_vec(&body)?);
    put(&mut stored, "dialog.rule/source", "rule:deep", source)?;

    let before = main.revision();
    let refused = main
        .transaction()
        .assert(stored.clone())
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule { rule: refused, reason: RuleError::IllTyped { .. } })
                if *refused == rule
        ),
        "{refused:?}"
    );
    main.refresh(session).await?;
    assert_eq!(main.revision(), before);

    for derives in derives_entities(&beside) {
        let derives = Value::Entity(derives);
        put(&mut stored, "dialog.rule/derives", "rule:deep", derives)?;
    }
    beside.assert(&mut stored);
    put(&mut stored, "s/holds", "t:1", text("flat"))?;
    arrive(&main, session, stored).await?;
    main.refresh(session).await?;
    let (rows, _) = answered(&main, session, &holding("s/listed")?).await?;
    assert_eq!(rows, BTreeSet::from(["t:1".to_string()]));
    let (rows, _) = answered(&main, session, &holding("dialog.rule/invalid")?).await?;
    assert_eq!(rows, BTreeSet::from([rule.to_string()]));
    Ok(())
}

/// A standing fold leaves a group out that would gather too deep a value, or
/// whose projection would be one, says so while it does, and holds the row
/// again once the fact is gone. A fold asked anew says the same.
#[dialog_common::test]
async fn it_says_which_limit_a_fold_met_while_a_group_is_left_out() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let fold = |aggregator: Aggregator, projected: bool| -> Result<_> {
        let fold = Fold::new(
            asking(vec![read("s/named", "t", "name")], &["t"])?,
            holding("s/holds")?,
            Reduce::new(
                vec!["t".into()],
                vec![ReduceEntry::new("all", aggregator, Term::var("n"))],
            ),
        );
        Ok(match projected {
            false => fold,
            true => fold.with_projection(
                "shown",
                MapPattern::new([(text("all"), Term::var("all").into())])?,
            )?,
        })
    };
    // A list of a value one short of the limit is at it, and a map of that
    // list past it.
    for (projected, depth) in [(false, MAX_DEPTH), (true, MAX_DEPTH - 1)] {
        let repo = test_repo(session, &peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let mut facts = Changes::new();
        for thing in ["t:1", "t:2"] {
            put(&mut facts, "s/named", thing, text("name"))?;
            put(&mut facts, "s/holds", thing, text("flat"))?;
        }
        arrive(&main, session, facts).await?;
        let mut live = main.subscribe_fold(fold(Aggregator::List, projected)?);
        live.poll(session).await?;
        assert_eq!(live.results().count(), 2);
        assert_eq!(live.leaves_out(), []);

        let mut deep = Changes::new();
        put(&mut deep, "s/holds", "t:1", nested(depth)?)?;
        arrive(&main, session, deep).await?;
        let moved = live.poll(session).await?.expect("a group is gone");
        assert_eq!((moved.asserted.len(), moved.retracted.len()), (0, 1));
        assert_eq!(live.leaves_out(), [left_out(None, ValueLimit::Depth)]);

        let (rows, report) = main
            .query()
            .select(fold(Aggregator::List, projected)?)
            .perform(session)
            .try_report()
            .await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(report.entries(), [left_out(None, ValueLimit::Depth)]);

        let mut gone = Changes::new();
        gone.dissociate("s/holds".parse()?, "t:1".parse()?, nested(depth)?);
        arrive(&main, session, gone).await?;
        let moved = live.poll(session).await?.expect("the group is back");
        assert_eq!((moved.asserted.len(), moved.retracted.len()), (1, 0));
        assert_eq!(live.leaves_out(), []);
    }
    Ok(())
}

/// The facts of `the` the branch holds, as the things they are about.
async fn written<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<String>> {
    let selector = Selector::new().the(the.parse()?);
    let facts = branch.claims().select(selector).to_owned();
    let facts: Vec<Fact> = facts.perform(session).await?.try_collect().await?;
    Ok(facts.iter().map(|fact| fact.of.to_string()).collect())
}

/// An inductive rule of a peer, or a rule of a peer it reads, that meets the
/// limit fails no commit: the row is left out, what else the rule writes
/// lands, and the rule is reported with those the commit set aside.
#[dialog_common::test]
async fn it_commits_beside_a_rule_that_meets_the_limit() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let writing = |is: Json, when: Json| -> Result<_> {
        let rule: InduceDescriptor = serde_json::from_value(json!({
            "induce": { "assert": [{
                "attribute": { "the": "log/listed", "cardinality": "many" },
                "of": var("t"),
                "is": is
            }] },
            "when": [when]
        }))?;
        Ok(rule.compile()?)
    };
    for reads in [false, true] {
        let repo = test_repo(session, &peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let mut rules = Changes::new();
        let blamed = if reads {
            let read_rule = wrapping()?;
            read_rule.clone().assert(&mut rules);
            writing(var("n"), read("s/listed", "t", "n"))?.assert(&mut rules);
            read_rule.this()
        } else {
            let rule = writing(listing("n"), read("s/holds", "t", "n"))?;
            rule.clone().assert(&mut rules);
            rule.this()
        };
        arrive(&main, session, rules).await?;

        let mut staged = Changes::new();
        put(&mut staged, "s/holds", "t:1", nested(MAX_DEPTH)?)?;
        put(&mut staged, "s/holds", "t:2", text("flat"))?;
        put(&mut staged, "s/own", "t:1", text("kept"))?;
        let report = Report::default();
        main.transaction()
            .assert(staged)
            .reporting(&report)
            .commit()
            .publish()
            .perform(session)
            .await?;
        assert_eq!(
            report.entries(),
            [left_out(Some(&blamed), ValueLimit::Depth)],
            "{reads}"
        );

        assert_eq!(
            written(&main, session, "log/listed").await?,
            ["t:2"],
            "{reads}"
        );
        assert_eq!(written(&main, session, "s/own").await?, ["t:1"], "{reads}");
        let selector = Selector::new().the(set_aside_attr()).of(blamed.clone());
        let said: Vec<Value> = main
            .overlay()
            .scan(&selector)
            .into_iter()
            .map(|fact| fact.is)
            .collect();
        let limit = ValueLimit::Depth;
        let expected = format!(
            "rule {blamed} left out what it would derive of a value {limit}, which no value may be"
        );
        assert_eq!(said, [Value::String(expected)], "{reads}");
    }
    Ok(())
}

mod zz {
    use super::*;

    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            ((self.0 >> 11) % n as u64) as usize
        }
    }

    fn pool() -> Result<Vec<(&'static str, DeductiveRule)>> {
        let gather: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{
                "attribute": { "the": "s/all", "cardinality": "one" },
                "of": var("t"), "is": var("n"),
                "fold": { "apply": "list", "by": var("n") }
            }],
            "when": [read("s/holds", "t", "n")]
        }))?;
        Ok(vec![
            ("wrap", wrapping()?),
            (
                "over",
                deducing("s/over", listing("n"), vec![read("s/listed", "t", "n")])?,
            ),
            (
                "follow",
                deducing(
                    "s/listed",
                    var("n"),
                    vec![read("s/next", "b", "t"), read("s/listed", "b", "n")],
                )?,
            ),
            ("gather", gather.compile()?),
            (
                "join",
                deducing(
                    "s/joined",
                    listing("n"),
                    vec![read("s/next", "b", "t"), read("s/listed", "b", "n")],
                )?,
            ),
            (
                "equal",
                deducing(
                    "s/equal",
                    var("m"),
                    vec![
                        read("s/holds", "t", "n"),
                        read("s/next", "t", "u"),
                        read("s/holds", "u", "m"),
                        equal(var("m"), listing("n")),
                    ],
                )?,
            ),
        ])
    }

    fn sorted(entries: Vec<Entry>, names: &[(String, &'static str)]) -> Vec<String> {
        let mut said: Vec<String> = entries
            .iter()
            .map(|e| {
                let mut s = format!("{e:?}");
                for (id, name) in names {
                    s = s.replace(id, name);
                }
                s
            })
            .collect();
        said.sort();
        said
    }

    #[tokio::test]
    async fn zz_random() -> Result<()> {
        let env = |k: &str, d: u64| {
            std::env::var(k)
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(d)
        };
        let (
            mut stale,
            mut missing,
            mut rows_differ,
            mut order,
            mut order_rows,
            mut polls,
            mut some,
        ) = (0, 0, 0, 0, 0, 0, 0);
        let mut dup = 0;
        let (mut maintained, mut recomputed) = (0, 0);
        for seed in env("ZS", 0)..env("ZE", 40) {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            for _ in 0..4 {
                rng.below(2);
            }
            let (session, peer) = test_session_with_peer().await;
            let session = &session;
            let mut rules = pool()?;
            rules.retain(|_| rng.below(4) != 0);
            let names: Vec<(String, &'static str)> = rules
                .iter()
                .map(|(n, r)| (r.this().to_string(), *n))
                .collect();
            let mut branches = Vec::new();
            for turned in [false, true] {
                let repo = test_repo(session, &peer).await;
                let main = repo.branch("main").open().perform(session).await?;
                let mut order: Vec<_> = rules.iter().collect();
                if turned {
                    order.reverse();
                }
                for (_, rule) in order {
                    let mut one = Changes::new();
                    rule.clone().assert(&mut one);
                    arrive(&main, session, one).await?;
                }
                branches.push(main);
            }
            let mut queries: Vec<(String, PremiseQuery)> = Vec::new();
            for the in ["s/listed", "s/over", "s/all", "s/joined", "s/equal"] {
                queries.push((the.into(), holding(the)?.this("t")?));
            }
            queries.push((
                "makes".into(),
                asking(
                    vec![read("s/holds", "t", "n"), equal(var("m"), listing("n"))],
                    &["t", "m"],
                )?
                .this("t")?,
            ));
            queries.push((
                "pair".into(),
                asking(
                    vec![
                        read("s/listed", "t", "n"),
                        read("s/next", "t", "u"),
                        read("s/over", "u", "m"),
                    ],
                    &["t", "n", "m"],
                )?
                .this("t")?,
            ));
            let mut lives = Vec::new();
            for (_, q) in &queries {
                let mut live = branches[0].subscribe(q.clone());
                live.poll(session).await?;
                lives.push(live);
            }
            let mut held: Vec<(&str, String, Value)> = Vec::new();
            let mut story = Vec::new();
            for step in 0..14 {
                let mut changes = Changes::new();
                if !held.is_empty() && rng.below(5) < 2 {
                    let (the, of, is) = held.swap_remove(rng.below(held.len()));
                    story.push(format!("{step}: - {the} {of}"));
                    changes.dissociate(the.parse()?, of.parse()?, is);
                } else {
                    let of = format!("t:{}", rng.below(4));
                    let (the, is) = if rng.below(3) == 0 {
                        let to = rng.below(4);
                        story.push(format!("{step}: + next {of} t:{to}"));
                        ("s/next", Value::Entity(format!("t:{to}").parse()?))
                    } else {
                        let d = [0, 126, 127, 128][rng.below(4)];
                        story.push(format!("{step}: + holds {of} {d}"));
                        ("s/holds", nested(d)?)
                    };
                    put(&mut changes, the, &of, is.clone())?;
                    held.push((the, of, is));
                }
                for branch in &branches {
                    arrive(branch, session, changes.clone()).await?;
                }
                for ((name, q), live) in queries.iter().zip(&mut lives) {
                    let was = (live.maintenances(), live.recomputes());
                    live.poll(session).await?;
                    maintained += live.maintenances() - was.0;
                    recomputed += live.recomputes() - was.1;
                    polls += 1;
                    let mut fresh = branches[0].subscribe(q.clone());
                    fresh.poll(session).await?;
                    let raw = live.report().entries();
                    let l = sorted(raw.clone(), &names);
                    let f = sorted(fresh.report().entries(), &names);
                    let mut u = l.clone();
                    u.dedup();
                    if u.len() != l.len() {
                        dup += 1;
                    }
                    some += usize::from(!f.is_empty());
                    let key = |rows: &[<PremiseQuery as Application>::Conclusion]| {
                        let mut r: Vec<String> = rows.iter().map(|r| format!("{r:?}")).collect();
                        r.sort();
                        r
                    };
                    if key(live.results()) != key(fresh.results()) {
                        rows_differ += 1;
                        println!("ROWS {seed} {name} {story:?}");
                    }
                    if l.iter().any(|e| !f.contains(e)) {
                        stale += 1;
                        if stale < 12 {
                            println!(
                                "STALE {seed}/{step} {name} rules {:?} live {l:?} fresh {f:?} {story:?}",
                                names.iter().map(|n| n.1).collect::<Vec<_>>()
                            );
                        }
                    }
                    if f.iter().any(|e| !l.contains(e)) {
                        missing += 1;
                        if missing < 12 {
                            println!(
                                "MISSING {seed}/{step} {name} rules {:?} live {l:?} fresh {f:?} {story:?}",
                                names.iter().map(|n| n.1).collect::<Vec<_>>()
                            );
                        }
                    }
                    let mut other = branches[1].subscribe(q.clone());
                    other.poll(session).await?;
                    if key(other.results()) != key(fresh.results()) {
                        order_rows += 1;
                    }
                    let o = sorted(other.report().entries(), &names);
                    if o != f {
                        order += 1;
                        if order < 6 {
                            println!("ORDER {seed}/{step} {name} {o:?} {f:?} {story:?}");
                        }
                    }
                }
            }
        }
        println!("PATHS maintained {maintained} recomputed {recomputed}");
        println!(
            "TOTAL polls {polls} with something {some}: stale {stale} missing {missing} rows {rows_differ} dup {dup} order {order} order rows {order_rows}"
        );
        Ok(())
    }

    /// The comparison that the author's test says is silent, and each way round.
    #[tokio::test]
    async fn zz_compares() -> Result<()> {
        let (session, peer) = test_session_with_peer().await;
        let session = &session;
        let repo = test_repo(session, &peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let mut facts = Changes::new();
        put(&mut facts, "s/holds", "t:1", nested(MAX_DEPTH)?)?;
        put(&mut facts, "s/holds", "t:2", text("flat"))?;
        put(&mut facts, "s/holds", "t:3", nested(1)?)?;
        arrive(&main, session, facts).await?;
        let premises = vec![
            read("s/holds", "t", "n"),
            read("s/holds", "u", "m"),
            equal(var("m"), listing("n")),
        ];
        for turn in 0..3 {
            let mut p = premises.clone();
            p.rotate_left(turn);
            let (rows, said) = answered(&main, session, &asking(p, &["t", "m"])?).await?;
            println!("COMPARES {turn} {rows:?} {said:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn zz_commit() -> Result<()> {
        let (session, peer) = test_session_with_peer().await;
        let session = &session;
        let writing = |the: &str, is: Json, when: Json| -> Result<_> {
            let rule: InduceDescriptor = serde_json::from_value(json!({
                "induce": { "assert": [{ "attribute": { "the": the, "cardinality": "many" }, "of": var("t"), "is": is }] },
                "when": [when]
            }))?;
            Ok(rule.compile()?)
        };
        for unrelated in [0, 1, 2] {
            for turned in [false, true] {
                let repo = test_repo(session, &peer).await;
                let main = repo.branch("main").open().perform(session).await?;
                let mut all = Vec::new();
                let mut names: Vec<(String, &'static str)> = Vec::new();
                let mut c = Changes::new();
                let r = wrapping()?;
                names.push((r.this().to_string(), "WRAP"));
                r.assert(&mut c);
                all.push(c);
                let mut c = Changes::new();
                let r = writing("log/a", var("n"), read("s/listed", "t", "n"))?;
                names.push((r.this().to_string(), "A"));
                r.assert(&mut c);
                all.push(c);
                let mut c = Changes::new();
                let r = writing("log/b", listing("n"), read("s/holds", "t", "n"))?;
                names.push((r.this().to_string(), "B"));
                r.assert(&mut c);
                all.push(c);
                if unrelated > 0 {
                    let mut c = Changes::new();
                    let r = writing("log/c", var("n"), read("s/other", "t", "n"))?;
                    names.push((r.this().to_string(), "C"));
                    r.assert(&mut c);
                    all.push(c);
                }
                if unrelated > 1 {
                    for (a, b) in [("log/c", "log/d"), ("log/d", "log/e")] {
                        let mut c = Changes::new();
                        writing(b, var("n"), read(a, "t", "n"))?.assert(&mut c);
                        all.push(c);
                    }
                }
                if turned {
                    all.reverse();
                }
                for c in all {
                    arrive(&main, session, c).await?;
                }
                for go in 0..2 {
                    let mut staged = Changes::new();
                    if go == 0 {
                        put(&mut staged, "s/holds", "t:1", nested(MAX_DEPTH)?)?;
                        put(&mut staged, "s/holds", "t:2", text("flat"))?;
                    }
                    if unrelated > 0 || go == 1 {
                        put(&mut staged, "s/other", &format!("t:{go}"), text("o"))?;
                    }
                    let report = Report::default();
                    main.transaction()
                        .assert(staged)
                        .reporting(&report)
                        .commit()
                        .publish()
                        .perform(session)
                        .await?;
                    let selector = Selector::new().the(set_aside_attr());
                    let mut aside: Vec<String> = main
                        .overlay()
                        .scan(&selector)
                        .into_iter()
                        .map(|f| {
                            let mut s = format!("{} {:?}", f.of, f.is);
                            for (i, n) in &names {
                                s = s.replace(i, n);
                            }
                            s
                        })
                        .collect();
                    aside.sort();
                    println!(
                        "COMMIT unrelated {unrelated} turned {turned} commit {go}: report {:?} aside {} {aside:?} a {:?} b {:?} e {:?}",
                        report
                            .entries()
                            .iter()
                            .map(|e| {
                                let mut s = format!("{e:?}");
                                for (i, n) in &names {
                                    s = s.replace(i, n);
                                }
                                s
                            })
                            .collect::<Vec<_>>(),
                        aside.len(),
                        written(&main, session, "log/a").await?,
                        written(&main, session, "log/b").await?,
                        written(&main, session, "log/e").await?
                    );
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn zz_plan() -> Result<()> {
        let (session, peer) = test_session_with_peer().await;
        let session = &session;
        let one = |the: &str, of: &str, is: &str| json!({ "assert": { "the": { "symbol:": the }, "cardinality": "one" }, "where": { "of": var(of), "is": var(is) } });
        for many in [0usize, 200] {
            let repo = test_repo(session, &peer).await;
            let main = repo.branch("main").open().perform(session).await?;
            let mut facts = Changes::new();
            put(&mut facts, "s/holds", "t:1", nested(MAX_DEPTH)?)?;
            put(&mut facts, "s/holds", "t:2", text("flat"))?;
            put(&mut facts, "s/want", "t:1", text("x"))?;
            put(&mut facts, "s/want", "t:2", nested(1)?)?;
            for at in 0..many {
                put(&mut facts, "s/holds", &format!("o:{at}"), text("o"))?;
            }
            arrive(&main, session, facts).await?;
            for (name, premises) in [
                (
                    "many many",
                    vec![read("s/holds", "t", "n"), read("s/want", "t", "m")],
                ),
                (
                    "one want",
                    vec![read("s/holds", "t", "n"), one("s/want", "t", "m")],
                ),
                (
                    "one holds",
                    vec![one("s/holds", "t", "n"), read("s/want", "t", "m")],
                ),
                (
                    "both one",
                    vec![one("s/holds", "t", "n"), one("s/want", "t", "m")],
                ),
                (
                    "want of t:1",
                    vec![
                        read("s/holds", "t", "n"),
                        json!({ "assert": { "the": { "symbol:": "s/want" }, "cardinality": "many" }, "where": { "of": { "/": "t:1" }, "is": var("m") } }),
                    ],
                ),
            ] {
                let mut premises = premises;
                premises.push(equal(var("m"), listing("n")));
                for turn in 0..3 {
                    let mut p = premises.clone();
                    p.rotate_left(turn);
                    match asking(p, &["t", "m"]) {
                        Ok(q) => {
                            let (rows, said) = answered(&main, session, &q).await?;
                            println!("PLAN {many} {name} {turn}: {rows:?} {said:?}");
                        }
                        Err(e) => println!("PLAN {name} refused {e}"),
                    }
                }
            }
        }
        Ok(())
    }

    /// What a change costs a live query that leaves a row out, beside one that does not.
    #[tokio::test]
    async fn zz_cost() -> Result<()> {
        let (session, peer) = test_session_with_peer().await;
        let session = &session;
        for depth in [0, MAX_DEPTH] {
            let repo = test_repo(session, &peer).await;
            let main = repo.branch("main").open().perform(session).await?;
            let mut facts = Changes::new();
            wrapping()?.assert(&mut facts);
            for at in 0..2000 {
                put(&mut facts, "s/holds", &format!("o:{at}"), text("o"))?;
            }
            put(&mut facts, "s/holds", "t:1", nested(depth)?)?;
            arrive(&main, session, facts).await?;
            let mut live = main.subscribe(holding("s/listed")?.this("t")?).counting();
            live.poll(session).await?;
            for go in 0..5 {
                let mut c = Changes::new();
                put(&mut c, "s/holds", &format!("n:{go}"), text("n"))?;
                arrive(&main, session, c).await?;
                let (r, n, t) = (
                    live.recomputes(),
                    live.rows_read().unwrap_or(0),
                    std::time::Instant::now(),
                );
                live.poll(session).await?;
                println!(
                    "COST depth {depth} change {go}: recomputes +{} rows read +{} {:?} report {}",
                    live.recomputes() - r,
                    live.rows_read().unwrap_or(0) - n,
                    t.elapsed(),
                    live.report().entries().len()
                );
            }
            // The row small again.
            let mut c = Changes::new();
            c.dissociate("s/holds".parse()?, "t:1".parse()?, nested(depth)?);
            put(&mut c, "s/holds", "t:1", text("small"))?;
            arrive(&main, session, c).await?;
            let r = live.recomputes();
            live.poll(session).await?;
            println!(
                "COST depth {depth} small again: recomputes +{} report {:?} rows {}",
                live.recomputes() - r,
                live.report().entries().len(),
                live.results().len()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn zz_final() -> Result<()> {
        let (session, peer) = test_session_with_peer().await;
        let session = &session;
        let two = || vec![read("s/next", "b", "t"), read("s/holds", "b", "n")];
        // A row is left out by a change: live, and anew.
        for (name, depth, linked) in [
            ("linked", MAX_DEPTH, true),
            ("linked, fits", 1, true),
            ("not linked", MAX_DEPTH, false),
        ] {
            let repo = test_repo(session, &peer).await;
            let main = repo.branch("main").open().perform(session).await?;
            let mut facts = Changes::new();
            deducing("s/joined", listing("n"), two())?.assert(&mut facts);
            put(&mut facts, "s/holds", "t:9", text("o"))?;
            put(&mut facts, "s/next", "t:9", Value::Entity("t:8".parse()?))?;
            arrive(&main, session, facts).await?;
            let q = holding("s/joined")?.this("t")?;
            let mut live = main.subscribe(q.clone());
            live.poll(session).await?;
            let mut c = Changes::new();
            put(&mut c, "s/holds", "t:1", nested(depth)?)?;
            if linked {
                put(&mut c, "s/next", "t:1", Value::Entity("t:3".parse()?))?;
            }
            arrive(&main, session, c).await?;
            live.poll(session).await?;
            let (rows, report) = main
                .query()
                .select(q.clone())
                .perform(session)
                .try_report()
                .await?;
            println!(
                "FINAL {name}: live rows {} report {:?} (recomputes {} maintenances {}); anew rows {} report {:?}",
                live.results().len(),
                live.report().entries(),
                live.recomputes(),
                live.maintenances(),
                rows.len(),
                report.entries()
            );
        }
        // A commit whose rule meets the limit in no row: nothing to blame.
        for linked in [false, true] {
            for cardinality in ["many", "one"] {
                let repo = test_repo(session, &peer).await;
                let main = repo.branch("main").open().perform(session).await?;
                let next = json!({ "assert": { "the": { "symbol:": "s/next" }, "cardinality": cardinality }, "where": { "of": var("b"), "is": var("t") } });
                let rule: InduceDescriptor = serde_json::from_value(json!({
                    "induce": { "assert": [{ "attribute": { "the": "log/joined", "cardinality": "many" }, "of": var("t"), "is": listing("n") }] },
                    "when": [read("s/holds", "b", "n"), next]
                }))?;
                let mut c = Changes::new();
                rule.compile()?.assert(&mut c);
                arrive(&main, session, c).await?;
                let mut staged = Changes::new();
                put(&mut staged, "s/holds", "t:1", nested(MAX_DEPTH)?)?;
                if linked {
                    put(&mut staged, "s/next", "t:1", Value::Entity("t:3".parse()?))?;
                }
                let report = Report::default();
                main.transaction()
                    .assert(staged)
                    .reporting(&report)
                    .commit()
                    .publish()
                    .perform(session)
                    .await?;
                let aside = main
                    .overlay()
                    .scan(&Selector::new().the(set_aside_attr()))
                    .len();
                println!(
                    "FINAL commit linked {linked} next {cardinality}: report {:?} set aside {aside}",
                    report.entries()
                );
            }
        }
        Ok(())
    }
}
