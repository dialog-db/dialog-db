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
use dialog_peer::helpers::{Seed, test_session_with_peer};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::growth::{Limits, SetLimits};
use dialog_query::error::TypeError;
use dialog_query::query::{Application, Fold, PremiseQuery};
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::rule::body::WRITES_FORMAT;
use dialog_query::rule::canonical::Label;
use dialog_query::rule::statement::derives_entities;
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};
use dialog_query::types::Any;
use dialog_query::unmade::ValueLimit;
use dialog_query::{DeductiveRule, MapPattern, Premise, Proposition, Term};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use super::cold_lookup_tests::{REPLICA, replica_of};
use super::missing::Things;
use crate::helpers::{arrive, test_repo};
use crate::rules::error::set_aside_attr;
use crate::{Branch, CommitError, Download, Entry, Report, RuleError, Subscription};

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

fn entity(name: &str) -> Value {
    Value::Entity(name.parse().expect("an entity"))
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

/// What `live` answers and says after a poll, which is what the query says
/// anew.
async fn polled<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    live: &mut Subscription<PremiseQuery>,
    query: &PremiseQuery,
) -> Result<(usize, Vec<Entry>)> {
    live.poll(session).await?;
    let (rows, report) = branch
        .query()
        .select(query.clone())
        .perform(session)
        .try_report()
        .await?;
    let said = (live.results().len(), live.report().entries());
    assert_eq!(said, (rows.len(), report.entries()));
    Ok(said)
}

/// A subscription says it of a fact that arrives after it answered, while it
/// maintains the things the facts are about, and stops saying it once the
/// row is there.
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

    let query = holding("s/listed")?.this("t")?;
    let mut live = main.subscribe(query.clone());
    assert_eq!(
        polled(&main, session, &mut live, &query).await?,
        (1, vec![])
    );
    let mut flat = Changes::new();
    put(&mut flat, "s/holds", "t:3", text("flat"))?;
    arrive(&main, session, flat).await?;
    assert_eq!(
        polled(&main, session, &mut live, &query).await?,
        (2, vec![])
    );
    assert_eq!((live.maintenances(), live.recomputes()), (1, 1));

    let deep = nested(MAX_DEPTH)?;
    let mut later = Changes::new();
    put(&mut later, "s/holds", "t:2", deep.clone())?;
    arrive(&main, session, later).await?;
    let missing = left_out(Some(&rule.this()), ValueLimit::Depth);
    assert_eq!(
        polled(&main, session, &mut live, &query).await?,
        (2, vec![missing])
    );
    assert_eq!((live.maintenances(), live.recomputes()), (2, 1));

    let mut back = Changes::new();
    back.dissociate("s/holds".parse()?, "t:2".parse()?, deep);
    put(&mut back, "s/holds", "t:2", text("flat"))?;
    arrive(&main, session, back).await?;
    assert_eq!(
        polled(&main, session, &mut live, &query).await?,
        (3, vec![])
    );
    Ok(())
}

/// Rows of several things that one rule leaves out are each kept: the rule is
/// said until the last of them is mended, by polls that derive the things that
/// changed and nothing else.
#[dialog_common::test]
async fn it_says_a_rule_live_until_the_last_of_its_rows_is_there() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let deep = nested(MAX_DEPTH)?;
    let rule = wrapping()?;
    let mut facts = Changes::new();
    rule.clone().assert(&mut facts);
    for thing in ["t:1", "t:2", "t:3"] {
        put(&mut facts, "s/holds", thing, deep.clone())?;
    }
    arrive(&main, session, facts).await?;

    let query = holding("s/listed")?.this("t")?;
    let mut live = main.subscribe(query.clone());
    let missing = vec![left_out(Some(&rule.this()), ValueLimit::Depth)];
    let said = polled(&main, session, &mut live, &query).await?;
    assert_eq!(said, (0, missing.clone()));

    for (at, thing) in ["t:2", "t:1", "t:3"].into_iter().enumerate() {
        // A change to another thing leaves what is said as it is.
        let mut other = Changes::new();
        put(&mut other, "s/holds", &format!("x:{at}"), text("flat"))?;
        arrive(&main, session, other).await?;
        let said = polled(&main, session, &mut live, &query).await?;
        assert_eq!(said, (2 * at + 1, missing.clone()));

        let mut mended = Changes::new();
        mended.dissociate("s/holds".parse()?, thing.parse()?, deep.clone());
        put(&mut mended, "s/holds", thing, text("flat"))?;
        arrive(&main, session, mended).await?;
        let said = polled(&main, session, &mut live, &query).await?;
        let left = if at == 2 { vec![] } else { missing.clone() };
        assert_eq!(said, (2 * at + 2, left), "{thing}");
    }
    assert_eq!((live.maintenances(), live.recomputes()), (6, 1));
    Ok(())
}

/// A row that a rule leaves out of a thing the query reads through another is
/// said until the query is evaluated whole again, as no poll evaluates it for
/// that: the thing derived again is not the one the row is about.
#[dialog_common::test]
async fn it_says_a_rule_read_through_another_thing_until_evaluated_anew() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let deep = nested(MAX_DEPTH)?;
    let rule = wrapping()?;
    let mut facts = Changes::new();
    rule.clone().assert(&mut facts);
    put(&mut facts, "s/next", "t:1", entity("t:2"))?;
    put(&mut facts, "s/holds", "t:2", deep.clone())?;
    arrive(&main, session, facts).await?;

    let premises = vec![read("s/next", "t", "o"), read("s/listed", "o", "n")];
    let query = asking(premises, &["t", "n"])?.this("t")?;
    let mut live = main.subscribe(query.clone());
    let missing = vec![left_out(Some(&rule.this()), ValueLimit::Depth)];
    let said = polled(&main, session, &mut live, &query).await?;
    assert_eq!(said, (0, missing.clone()));

    let mut mended = Changes::new();
    mended.dissociate("s/holds".parse()?, "t:2".parse()?, deep);
    put(&mut mended, "s/holds", "t:2", text("flat"))?;
    arrive(&main, session, mended).await?;
    live.poll(session).await?;
    assert_eq!(live.results().len(), 1);
    assert_eq!(live.report().entries(), missing);
    assert_eq!((live.maintenances(), live.recomputes()), (1, 1));

    // A rule that arrives has it evaluated whole.
    let other = deducing("s/listed", var("n"), vec![read("s/other", "t", "n")])?;
    let mut rules = Changes::new();
    other.assert(&mut rules);
    arrive(&main, session, rules).await?;
    let said = polled(&main, session, &mut live, &query).await?;
    assert_eq!(said, (1, vec![]));
    assert_eq!(live.recomputes(), 2);
    Ok(())
}

/// A replica that holds none of the tree fetches nothing for what is said of
/// the rows a rule leaves out: one whose other premise lies in blocks that are
/// not here is not said, and is once they are, for the same answer.
#[dialog_common::test]
async fn it_fetches_nothing_to_say_what_is_left_out() -> Result<()> {
    let rule = deducing(
        "s/joined",
        listing("n"),
        vec![
            read("s/holds", "t", "n"),
            read("s/next", "t", "b"),
            read("s/tagged", "b", "g"),
        ],
    )?;
    let written = rule.clone();
    let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let mut facts = Changes::new();
        written.assert(&mut facts);
        put(&mut facts, "s/holds", "t:2999", nested(MAX_DEPTH)?)?;
        put(&mut facts, "s/next", "t:2999", entity("z:2999"))?;
        for at in 0..4000 {
            put(&mut facts, "s/tagged", &format!("z:{at}"), text("yes"))?;
        }
        arrive(upstream, operator, facts).await?;
        Ok(())
    })
    .await?;
    let query = holding("s/joined")?.this("t")?;
    let asked = async || -> Result<Vec<Entry>> {
        let source = branch.query();
        let answer = source.select(query.clone()).perform(&env);
        let (rows, report) = answer.try_report().await?;
        assert!(rows.is_empty());
        Ok(report.entries())
    };
    assert_eq!(asked().await?, vec![]);
    let fetched = env.fetched().len();
    assert!(fetched > 0, "the replica held none of it");
    let mut live = branch.subscribe(query.clone());
    live.poll(&env).await?;
    assert_eq!(live.report().entries(), vec![]);
    assert_eq!(env.fetched().len(), fetched, "it is asked of what is here");

    let tags = asking(vec![read("s/tagged", "t", "g")], &["t"])?;
    let source = branch.query();
    let tagged = source.select(tags).perform(&env);
    assert_eq!(tagged.try_collect::<Vec<_>>().await?.len(), 4000);
    for (thing, facts) in [("t:2999", 2), ("z:2999", 1)] {
        let of = Selector::new().of(thing.parse::<Entity>()?);
        let of = branch.claims().select(of).perform(&env).await?;
        assert_eq!(of.try_collect::<Vec<_>>().await?.len(), facts);
    }
    let missing = left_out(Some(&rule.this()), ValueLimit::Depth);
    assert_eq!(asked().await?, vec![missing]);
    Ok(())
}

/// Past as many things as are kept by name, a rule is said until the query is
/// evaluated whole again, also once every row is there.
#[dialog_common::test]
async fn it_keeps_no_more_things_by_name_than_it_may() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let deep = nested(MAX_DEPTH)?;
    let rule = wrapping()?;
    let query = holding("s/listed")?.this("t")?;
    let missing = vec![left_out(Some(&rule.this()), ValueLimit::Depth)];
    for (things, left) in [(Things::KEPT, vec![]), (Things::KEPT + 1, missing.clone())] {
        let repo = test_repo(session, &peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let (mut facts, mut mended) = (Changes::new(), Changes::new());
        rule.clone().assert(&mut facts);
        for at in 0..things {
            let thing = format!("t:{at}");
            put(&mut facts, "s/holds", &thing, deep.clone())?;
            mended.dissociate("s/holds".parse()?, thing.parse()?, deep.clone());
        }
        arrive(&main, session, facts).await?;
        let mut live = main.subscribe(query.clone());
        let said = polled(&main, session, &mut live, &query).await?;
        assert_eq!(said, (0, missing.clone()), "{things}");

        arrive(&main, session, mended).await?;
        live.poll(session).await?;
        assert_eq!(live.report().entries(), left, "{things}");
        assert_eq!(live.recomputes(), 1);
    }
    Ok(())
}

/// A rule that makes its value before it asks another premise says a row is
/// left out where the other premise takes the row. The query left the row out
/// before it asked that premise, so what the premise reads is nothing a poll
/// looks at: a fact of it that comes or goes alone changes nothing a live
/// query says, until the thing is derived again.
#[dialog_common::test]
async fn it_says_live_what_a_join_leaves_out() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let rule = deducing(
        "s/joined",
        listing("n"),
        vec![read("s/next", "b", "t"), read("s/holds", "b", "n")],
    )?;
    let next = |changes: &mut Changes| put(changes, "s/next", "t:1", entity("t:3"));
    let holds = |changes: &mut Changes| put(changes, "s/holds", "t:1", nested(MAX_DEPTH)?);
    let missing = vec![left_out(Some(&rule.this()), ValueLimit::Depth)];
    let query = holding("s/joined")?.this("t")?;
    // Both at once, or either first.
    for order in ["both", "next", "holds"] {
        let repo = test_repo(session, &peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let mut facts = Changes::new();
        rule.clone().assert(&mut facts);
        put(&mut facts, "s/next", "t:0", entity("t:2"))?;
        put(&mut facts, "s/holds", "t:0", text("flat"))?;
        arrive(&main, session, facts).await?;
        let mut live = main.subscribe(query.clone());
        let said = polled(&main, session, &mut live, &query).await?;
        assert_eq!(said, (1, vec![]), "{order}");

        let (mut first, mut second) = (Changes::new(), Changes::new());
        match order {
            "both" => {
                next(&mut first)?;
                holds(&mut first)?;
            }
            "next" => {
                next(&mut first)?;
                holds(&mut second)?;
            }
            _ => {
                holds(&mut first)?;
                next(&mut second)?;
            }
        }
        if order != "both" {
            arrive(&main, session, first).await?;
            let said = polled(&main, session, &mut live, &query).await?;
            assert_eq!(said, (1, vec![]), "{order}");
            first = second;
        }
        arrive(&main, session, first).await?;
        live.poll(session).await?;
        // The value was looked at before the fact that completes its row came.
        let before = if order == "holds" {
            vec![]
        } else {
            missing.clone()
        };
        assert_eq!(live.report().entries(), before, "{order}");
        let (_, said) = answered(&main, session, &query).await?;
        assert_eq!(said, missing, "{order}");

        let mut gone = Changes::new();
        gone.dissociate("s/next".parse()?, "t:1".parse()?, entity("t:3"));
        arrive(&main, session, gone).await?;
        live.poll(session).await?;
        assert_eq!(live.report().entries(), before, "{order}");
        let (_, said) = answered(&main, session, &query).await?;
        assert_eq!(said, [], "{order}");

        let mut again = Changes::new();
        put(&mut again, "s/next", "t:5", entity("t:3"))?;
        put(&mut again, "s/holds", "t:5", text("flat"))?;
        arrive(&main, session, again).await?;
        let said = polled(&main, session, &mut live, &query).await?;
        assert_eq!(said, (2, vec![]), "{order}");
        assert_eq!(live.recomputes(), 1, "{order}");
    }
    Ok(())
}

/// A recursive rule that makes its value beside what it reads of itself is
/// said as any other is. The value grows with no round, so the recursion
/// ends, and it leaves out the row that would hold a list too deep.
#[dialog_common::test]
async fn it_names_a_rule_that_makes_its_value_beside_its_recursion() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let starting = deducing("s/reach", var("n"), vec![read("s/starts", "t", "n")])?;
    let following = deducing(
        "s/reach",
        listing("k"),
        vec![
            read("s/next", "t", "b"),
            read("s/reach", "b", "n"),
            read("s/holds", "t", "k"),
        ],
    )?;
    let mut facts = Changes::new();
    starting.assert(&mut facts);
    following.clone().assert(&mut facts);
    put(&mut facts, "s/starts", "t:0", text("start"))?;
    put(&mut facts, "s/next", "t:1", entity("t:0"))?;
    put(&mut facts, "s/holds", "t:1", text("flat"))?;
    put(&mut facts, "s/next", "t:2", entity("t:1"))?;
    put(&mut facts, "s/holds", "t:2", nested(MAX_DEPTH)?)?;
    arrive(&main, session, facts).await?;

    let (rows, said) = answered(&main, session, &holding("s/reach")?).await?;
    assert_eq!(rows, BTreeSet::from(["t:0".into(), "t:1".into()]));
    assert_eq!(said, [left_out(Some(&following.this()), ValueLimit::Depth)]);
    Ok(())
}

/// Nothing is said where another premise leaves the row out, whichever is
/// asked first: one that finds nothing, one that compares the value with what
/// is stored, one that compares it through another variable, and one under
/// `unless`. Said where every one takes it, `unless` a value that is no value
/// among them.
#[dialog_common::test]
async fn it_says_a_row_is_left_out_only_where_every_other_premise_takes_it() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let unless = |the: &str, of: &str, is: &str| -> Result<Premise> {
        Ok(!Premise::Assert(serde_json::from_value(read(the, of, is))?))
    };
    let holds = || read("s/holds", "t", "n");
    let makes = || equal(var("m"), listing("n"));
    let same = || equal(var("k"), var("m"));
    let cases: Vec<(&str, Vec<Json>, Vec<Premise>, bool)> = vec![
        ("alone", vec![holds(), makes()], vec![], true),
        ("renamed", vec![holds(), makes(), same()], vec![], true),
        (
            "found",
            vec![holds(), makes(), read("s/want", "t", "w")],
            vec![],
            true,
        ),
        (
            "not found",
            vec![holds(), makes(), read("s/none", "t", "w")],
            vec![],
            false,
        ),
        (
            "compared",
            vec![holds(), makes(), read("s/want", "t", "m")],
            vec![],
            false,
        ),
        (
            "compared, renamed",
            vec![holds(), makes(), same(), read("s/want", "t", "k")],
            vec![],
            false,
        ),
        (
            "unless none",
            vec![holds(), makes()],
            vec![unless("s/none", "t", "n")?],
            true,
        ),
        (
            "unless one",
            vec![holds(), makes()],
            vec![unless("s/holds", "t", "n")?],
            false,
        ),
        (
            "unless the value",
            vec![holds(), makes()],
            vec![unless("s/want", "t", "m")?],
            true,
        ),
    ];
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut facts = Changes::new();
    put(&mut facts, "s/holds", "t:1", nested(MAX_DEPTH)?)?;
    put(&mut facts, "s/want", "t:1", text("flat"))?;
    arrive(&main, session, facts).await?;
    for (name, asserted, negated, says) in cases {
        let mut premises = Vec::new();
        for premise in asserted {
            premises.push(Premise::Assert(serde_json::from_value(premise)?));
        }
        premises.extend(negated);
        // In the order written and the other way round.
        for _ in 0..2 {
            let query = PremiseQuery::new(premises.clone(), ["t"])?;
            let (rows, said) = answered(&main, session, &query).await?;
            assert_eq!(rows, BTreeSet::new(), "{name}");
            let expected = says.then(|| left_out(None, ValueLimit::Depth));
            assert_eq!(said, Vec::from_iter(expected), "{name}");
            premises.reverse();
        }
    }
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
    let (rows, said) = answered(&main, session, &compares).await?;
    assert_eq!((rows, said), (BTreeSet::new(), vec![]));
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

/// An inductive rule says it where the row would have been written: not
/// where another premise of its body finds nothing.
#[dialog_common::test]
async fn it_commits_beside_a_rule_whose_row_another_premise_leaves_out() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let rule: InduceDescriptor = serde_json::from_value(json!({
        "induce": { "assert": [{
            "attribute": { "the": "log/listed", "cardinality": "many" },
            "of": var("t"),
            "is": listing("n")
        }] },
        "when": [read("s/holds", "t", "n"), read("s/next", "t", "u")]
    }))?;
    let rule = rule.compile()?;
    for found in [false, true] {
        let repo = test_repo(session, &peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let mut rules = Changes::new();
        rule.clone().assert(&mut rules);
        arrive(&main, session, rules).await?;
        let mut staged = Changes::new();
        put(&mut staged, "s/holds", "t:1", nested(MAX_DEPTH)?)?;
        if found {
            put(&mut staged, "s/next", "t:1", entity("t:2"))?;
        }
        let report = Report::default();
        main.transaction()
            .assert(staged)
            .reporting(&report)
            .commit()
            .publish()
            .perform(session)
            .await?;
        let missing = found.then(|| left_out(Some(&rule.this()), ValueLimit::Depth));
        assert_eq!(report.entries(), Vec::from_iter(missing), "{found}");
        let selector = Selector::new().the(set_aside_attr()).of(rule.this());
        let aside = main.overlay().scan(&selector).len();
        assert_eq!(aside, usize::from(found));
    }
    Ok(())
}

/// A commit whose rounds start again, as an effect has no end (#2270), says
/// nothing of the rows left out in the rounds it took back: the rule that made
/// the value too deep reads there only what that effect wrote.
#[dialog_common::test]
async fn it_says_nothing_of_rows_left_out_in_rounds_taken_back() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let writing = |the: &str, is: Json, when: Json| -> Result<_> {
        let rule: InduceDescriptor = serde_json::from_value(json!({
            "induce": { "assert": [{
                "attribute": { "the": the, "cardinality": "many" },
                "of": var("t"),
                "is": is
            }] },
            "when": [when]
        }))?;
        Ok(rule.compile()?)
    };
    for ends in [false, true] {
        let repo = test_repo(session, &peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let moving = writing("s/moved", var("n"), read("s/holds", "t", "n"))?;
        // Without a trigger it derives, and nothing has to end its match.
        let moving = match ends {
            true => moving,
            false => moving.labeled(Label {
                trigger: Some("s/holds".into()),
            })?,
        };
        let list = writing("log/listed", listing("n"), read("s/moved", "t", "n"))?;
        let mut rules = Changes::new();
        moving.clone().assert(&mut rules);
        list.clone().assert(&mut rules);
        arrive(&main, session, rules).await?;

        let mut staged = Changes::new();
        put(&mut staged, "s/holds", "t:1", nested(MAX_DEPTH)?)?;
        let report = Report::default();
        main.transaction()
            .assert(staged)
            .reporting(&report)
            .commit()
            .publish()
            .perform(session)
            .await?;
        let moved = written(&main, session, "s/moved").await?;
        assert_eq!(moved.len(), usize::from(ends), "{ends}");
        let missing = ends.then(|| left_out(Some(&list.this()), ValueLimit::Depth));
        assert_eq!(report.entries(), Vec::from_iter(missing), "{ends}");
        let set_aside = |rule: &Entity| {
            let selector = Selector::new().the(set_aside_attr()).of(rule.clone());
            main.overlay().scan(&selector).len()
        };
        assert_eq!(set_aside(&moving.this()), usize::from(!ends), "{ends}");
        assert_eq!(set_aside(&list.this()), usize::from(ends), "{ends}");
    }
    Ok(())
}
