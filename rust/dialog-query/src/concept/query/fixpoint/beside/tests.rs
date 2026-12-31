//! What the rules of a round may hold between them, and which are read side by
//! side at all.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::{AT_ONCE, Allowance, ROWS, Turns, spent};
use crate::query::Application as _;
use crate::rule::DeductiveRuleDescriptor;
use crate::selection::Match;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::{
    Cardinality, Changes, ConceptDescriptor, ConceptQuery, DeductiveRule, Entity, Parameters, Term,
    Update as _, Value,
};
use anyhow::Result;
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use futures_util::future::{join_all, poll_fn};
use futures_util::{StreamExt as _, TryStreamExt as _, stream};
use serde_json::{Value as Json, json};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

/// How many rules lead on: enough that what each may hold alone is several
/// times the allowance.
const RULES: usize = 8;

/// A program whose rules each join what they lead on from with rows that have
/// nothing to do with it.
struct Program {
    starts: usize,
    items: usize,
    /// How long the text of an item is.
    text: usize,
    /// What each rule reads beside what it leads on from.
    beside: Vec<Json>,
    unless: Vec<Json>,
    /// Rules that are no part of the recursion.
    below: Vec<DeductiveRule>,
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "with": { "is": { "the": the, "pick": "all" } } },
        "where": { "this": var(of), "is": var(is) }
    })
}

fn rule(the: &str, when: Vec<Json>, unless: Vec<Json>) -> Result<DeductiveRule> {
    let mut rule = json!({
        "deduce": { "with": { "to": { "the": the, "pick": "all" } } },
        "when": when
    });
    if !unless.is_empty() {
        rule["unless"] = unless.into();
    }
    Ok(serde_json::from_value::<DeductiveRuleDescriptor>(rule)?.compile()?)
}

fn named(what: &str, at: usize) -> Result<Entity> {
    Ok(format!("{what}:{at}").parse()?)
}

impl Program {
    /// How many rows the recursion comes to with `rules` rules that lead on,
    /// and what each round of it read side by side came to.
    async fn found(&self, rules: usize) -> Result<(usize, Vec<(usize, bool)>)> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut facts = Changes::new();
        let mut write = |the: &str, of: Entity, is: Value| -> Result<()> {
            facts.associate(the.parse()?, of, is, Cardinality::Many);
            Ok(())
        };
        for at in 0..self.starts {
            let start = named("start", at)?;
            write("way/start", start.clone(), start.clone().into())?;
            for by in 0..rules {
                let next = named("next", at * rules + by)?;
                write(&format!("way/by-{by}"), start.clone(), next.into())?;
            }
        }
        for at in 0..self.items {
            let text = format!("{at:0>width$}", width = self.text);
            write("item/text", named("item", at)?, Value::String(text))?;
        }
        branch
            .transaction()
            .integrate(facts)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut registry = RuleRegistry::new();
        for rule in &self.below {
            registry.register(rule.clone())?;
        }
        registry.register(rule(
            "way/to",
            vec![read("way/start", "this", "to")],
            vec![],
        )?)?;
        for by in 0..rules {
            let mut when = vec![
                read("way/to", "this", "on"),
                read(&format!("way/by-{by}"), "on", "to"),
            ];
            when.extend(self.beside.iter().cloned());
            registry.register(rule("way/to", when, self.unless.clone())?)?;
        }
        let predicate: ConceptDescriptor = serde_json::from_value(json!({
            "with": { "to": { "the": "way/to", "pick": "all" } }
        }))?;
        assert!(registry.is_recursive(&predicate.this())?);
        let mut terms = Parameters::new();
        for name in ["this", "to"] {
            terms.insert(name.to_string(), Term::var(name));
        }
        let env = TestEnv::new(&branch, &operator, registry);
        spent::take();
        let rows: Vec<Match> = ConceptQuery { terms, predicate }
            .evaluate(Match::new().seed(), &env)
            .try_collect()
            .await?;
        Ok((rows.len(), spent::take()))
    }
}

/// A peer's rules that hold less than the allowance each, and several times as
/// much between them, are given up where they reach it, whatever they collect
/// their rows for, and answer as they do one after another. The same rules over
/// a few rows are read side by side.
#[dialog_common::test]
async fn it_holds_no_more_than_the_allowance_however_many_rules_ask_for_it() -> Result<()> {
    let items = read("item/text", "item", "text");
    // By what the rows are collected for: a scan, one of long texts that are read, a join
    // with the table of the recursion, and the candidates of an `unless`.
    let off = vec![read("item/off", "item", "text")];
    for (what, starts, many, text, beside, unless) in [
        ("rows", 20, 600, 1, vec![items.clone()], vec![]),
        ("bytes", 10, 40, 4_000, vec![items.clone()], off.clone()),
        (
            "table",
            100,
            1,
            1,
            vec![read("way/to", "other", "there")],
            vec![],
        ),
        ("candidates", 20, 600, 1, vec![items.clone()], off.clone()),
    ] {
        let mut program = Program {
            starts,
            items: many,
            text,
            beside,
            unless,
            below: Vec::new(),
        };
        let (found, rounds) = program.found(RULES).await?;
        assert_eq!(found, starts * (1 + RULES), "{what}");
        let over = rounds.iter().filter(|(_, over)| *over).count();
        assert_eq!(over, 1, "{what}: {rounds:?}");
        for (rows, _) in &rounds {
            assert!(*rows <= ROWS + 1, "{what}: {rounds:?}");
        }

        // Two of them are within it.
        let few = RULES / 4;
        (program.starts, program.items) = (starts / 4, many.min(20));
        let (found, rounds) = program.found(few).await?;
        assert_eq!(found, program.starts * (1 + few), "{what}");
        assert!(!rounds.is_empty(), "{what}");
        assert!(rounds.iter().all(|(_, over)| !over), "{what}: {rounds:?}");
    }
    Ok(())
}

/// What a rule derives may be collected where nothing counts it, so rules of a
/// recursion that read any of it are read one after another.
#[dialog_common::test]
async fn it_reads_no_two_rules_beside_one_another_that_read_what_a_third_derives() -> Result<()> {
    let mut program = Program {
        starts: 3,
        items: 4,
        text: 1,
        beside: vec![read("item/said", "item", "text")],
        unless: vec![],
        below: Vec::new(),
    };
    let (found, rounds) = program.found(RULES).await?;
    assert_eq!((found, rounds.is_empty()), (3, false), "nothing is said");

    program.below = vec![rule(
        "item/said",
        vec![read("item/text", "this", "to")],
        vec![],
    )?];
    let (found, rounds) = program.found(RULES).await?;
    assert_eq!(found, 3 * (1 + RULES));
    assert_eq!(rounds, vec![]);
    Ok(())
}

/// Once the allowance is spent no other rule goes on, not even in the poll that
/// spent it: a join is made whole before any row of it is counted, so each
/// would hold one.
#[dialog_common::test]
async fn it_lets_no_rule_join_once_another_spent_the_allowance() -> Result<()> {
    let allowance = Allowance::default();
    let joined = AtomicUsize::new(0);
    let rules = (0..AT_ONCE).map(|_| {
        Box::pin(allowance.one_of(async {
            let rows = vec![Match::new(); ROWS + 1];
            joined.fetch_add(1, Ordering::Relaxed);
            for row in &rows {
                allowance.take(row).await;
            }
            rows.len()
        }))
    });
    let rules = stream::iter(rules.collect::<Vec<_>>()).buffered(AT_ONCE);
    let done = allowance.within(rules.collect::<Vec<_>>()).await;
    assert_eq!(done, None);
    assert_eq!(joined.load(Ordering::Relaxed), 1);
    Ok(())
}

/// Which of three rules went on in each poll of a round, where the rules wait
/// as many times as `waits` says.
async fn turns_of(waits: [usize; 3]) -> Vec<Vec<usize>> {
    let turns = Turns::default();
    let polls = Mutex::new(Vec::<Vec<usize>>::new());
    let rules = waits.into_iter().enumerate().map(|(at, mut left)| {
        let polls = &polls;
        turns.one_of(poll_fn(move |context| {
            polls.lock().unwrap().last_mut().unwrap().push(at);
            if left == 0 {
                return Poll::Ready(());
            }
            left -= 1;
            context.waker().wake_by_ref();
            Poll::Pending
        }))
    });
    let mut round = Box::pin(turns.all(join_all(rules)));
    poll_fn(|context| {
        polls.lock().unwrap().push(Vec::new());
        round.as_mut().poll(context).map(drop)
    })
    .await;
    drop(round);
    polls.into_inner().unwrap()
}

/// Rules that wait for nothing are done in one poll: whoever reads the round for
/// many rows would begin it again for each of them if it gave way.
#[dialog_common::test]
async fn it_gives_way_only_once_a_rule_waits() -> Result<()> {
    assert_eq!(turns_of([0, 0, 0]).await, vec![vec![0, 1, 2]]);
    // The one that waits is alone in its poll, and so is each after it: what it
    // asked for is set out on before another asks for more.
    let polls = turns_of([0, 1, 0]).await;
    assert_eq!(polls[0], vec![0, 1]);
    assert!(polls[1..].iter().all(|went| went.len() <= 1), "{polls:?}");
    assert_eq!(polls.concat().len(), 4, "{polls:?}");
    Ok(())
}
