//! A live query over a recursion that reads its relations in layers, carried
//! from change to change, answers what one asked anew does (#1335).
//!
//! A row of such a recursion can be found by one read of its relation and not
//! by another: a fact beside the primary is read `:in _` and not `:in :memory`.
//! A change may take a row from one read and leave it to the other.

// The commits publish through `CommitTransaction::publish`: one writer, so
// no race to lose.
#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result, bail};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Query, Step, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::ConceptConclusion;
use dialog_repository::{Branch, CommitError, LayerDeclaration, LayerType, RuleError, Stack};

const CLAIMS: &str = r#"
(concept :e/up :the app.edge/up :as entity)
(concept :e/off :the app.edge/off :as text)
(concept :r/a :the app.reach/a :as entity)
(concept :r/b :the app.reach/b :as entity)
(concept :r/c :the app.reach/c :as entity)
"#;

/// Where a fact is written.
const PLACES: [&str; 4] = ["", " :in :session", " :in session:state", " :in memory:a"];

/// What a premise says of the layer it reads a fact in.
const FACTS: [&str; 5] = ["", " :in _", " :in _", " :in :session", " :in memory:a"];

/// What a premise says of the layer it reads a derived relation in. The last
/// finds stored facts alone.
const DERIVED: [&str; 5] = ["", "", " :in :memory", " :in _", " :in :session"];

const SELECTS: [&str; 7] = [
    "(select (?x :r/a* ?y))",
    "(select (?x :r/a* ?y :in _))",
    "(select (?x :r/a* ?y :in :session))",
    "(select (?x :r/b* ?y))",
    "(select (?x :r/b* ?y :in _))",
    "(select (?x :r/c ?y))",
    "(select (?x :r/c ?y :in _))",
];

/// Programs that notice, of the first 800, a table carried on that takes a row
/// for found by a read that does not find it. The first six answer wrongly
/// where a join does so, of the rows held or of those just come, and the rest
/// where the rows answered with do, or the search for those that moved. One in
/// a hundred programs does, so a run of the first few would show nothing.
const SEEDS: [u64; 10] = [43, 166, 295, 406, 486, 540, 232, 456, 674, 690];

/// What a rule says of the layer it concludes in, `?l` being the one a premise
/// of it reads in.
const HEADS: [&str; 6] = [
    "",
    "",
    " :in :session",
    " :in memory:a",
    " :in ?l",
    " :in ?l",
];

/// Selects that bind the layer of a value, or name another than the primary.
const BINDING: [&str; 7] = [
    "(select (?x :r/a* ?y :in ?l))",
    "(select (?x :r/b* ?y :in ?l))",
    "(select (t:1 :r/a* ?y :in ?l))",
    "(select (?x :r/a* ?y :in memory:a))",
    "(select (?x :r/b* ?y :in :session))",
    "(select (?x :r/a* ?y :in _))",
    "(select (?x :r/a* ?y))",
];

/// Numbers that follow from a seed, the same on every platform.
struct Draw(u64);

impl Draw {
    fn of(seed: u64) -> Self {
        Draw(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % bound as u64) as usize
    }

    fn one<'t>(&mut self, of: &[&'t str]) -> &'t str {
        of[self.below(of.len())]
    }
}

/// A rule of a recursion through the three relations.
fn rule(draw: &mut Draw) -> String {
    let relations = [":r/a*", ":r/a*", ":r/b*", ":r/c"];
    let (head, one, two) = (
        draw.one(&relations),
        draw.one(&relations),
        draw.one(&relations),
    );
    let (fact, of, is) = (draw.one(&FACTS), draw.one(&DERIVED), draw.one(&DERIVED));
    // One value a subject, where the relation holds one.
    let z = match head {
        ":r/c" => "?each",
        _ => "?z",
    };
    let greatest = match head {
        ":r/c" => " (?z = (max ?each))",
        _ => "",
    };
    let body = match draw.below(7) {
        0 | 1 => format!("(?x :e/up* {z}{fact})"),
        2 => format!("(?x :e/up* ?y{fact}) (?y {one} {z}{of})"),
        3 => format!("(?x {one} ?y{of}) (?y {two} {z}{is})"),
        4 => format!("(?x {one} ?y{of}) (?y :e/up* ?w{fact}) (?w {two} {z}{is})"),
        5 => format!("(?x {one} {z}{of})"),
        _ => format!(r#"(?x {one} {z}{of}) (unless (?x :e/off* "off"{fact}))"#),
    };
    format!("(rule (deduce (?x {head} ?z)) {body}{greatest})")
}

/// A rule of a recursion through two relations that may conclude in a layer,
/// and may read the layer that a value is in.
fn placed(draw: &mut Draw) -> String {
    let relations = [":r/a*", ":r/b*"];
    let (head, one, two) = (
        draw.one(&relations),
        draw.one(&relations),
        draw.one(&relations),
    );
    let at = draw.one(&HEADS);
    let (fact, mut of, mut is) = (draw.one(&FACTS), draw.one(&DERIVED), draw.one(&DERIVED));
    let mut fact = fact;
    // The layer of one premise, bound for the head, or for nothing.
    if at.ends_with("?l") || draw.below(4) == 0 {
        match draw.below(3) {
            0 => fact = " :in ?l",
            1 => of = " :in ?l",
            _ => is = " :in ?l",
        }
        // Two premises that read in one layer, whichever it is.
        if draw.below(2) == 0 {
            match draw.below(2) {
                0 => (of, is) = (" :in ?l", " :in ?l"),
                _ => (fact, of) = (" :in ?l", " :in ?l"),
            }
        }
    }
    let body = match draw.below(6) {
        0 | 1 => format!("(?x :e/up* ?z{fact})"),
        2 => format!("(?x :e/up* ?y{fact}) (?y {one} ?z{of})"),
        3 => format!("(?x {one} ?y{of}) (?y {two} ?z{is})"),
        4 => format!("(?x {one} ?z{of})"),
        _ => format!("(?x :e/up* ?y{fact}) (?y {one} ?z{of}) (?x {two} ?z{is})"),
    };
    format!("(rule (deduce (?x {head} ?z{at})) {body})")
}

/// One of `held` taken back and written again, which stands newer, and all
/// that rests on it.
fn again(draw: &mut Draw, held: &[String]) -> Option<[String; 2]> {
    let fact = held.get(draw.below(held.len().max(1)))?;
    Some([format!("(retract ({fact}))"), format!("(assert ({fact}))")])
}

/// A write of one fact, or of one of `held` taken back, half the time.
fn write(draw: &mut Draw, held: &mut Vec<String>) -> String {
    if !held.is_empty() && draw.below(2) == 0 {
        let at = draw.below(held.len());
        return format!("(retract ({}))", held.swap_remove(at));
    }
    let (of, is) = (draw.below(5), draw.below(5));
    let place = draw.one(&PLACES);
    let fact = match draw.below(8) {
        0..=3 => format!("t:{of} :e/up* t:{is}{place}"),
        4 => format!("t:{of} :r/a* t:{is}{place}"),
        5 => format!("t:{of} :r/b* t:{is}{place}"),
        6 => format!("t:{of} :r/c t:{is}{place}"),
        _ => format!("t:{of} :e/off* \"off\"{place}"),
    };
    held.push(fact.clone());
    format!("(assert ({fact}))")
}

struct Space<E> {
    env: E,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

async fn space() -> Result<Space<impl Writer>> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(
            "memory:a".parse()?,
            LayerType::Branch,
        ))
        .commit()
        .publish()
        .perform(&env)
        .await?;
    branch.refresh(&env).await?;
    let stack = branch.stack().perform(&env).await?;
    Ok(Space {
        env,
        branch,
        stack,
        analyzer: Analyzer::new()?,
    })
}

impl<E: Writer> Space<E> {
    /// Whether `text` checks, as a rule does not that may conclude several
    /// values for a relation that holds one.
    fn takes(&self, text: &str) -> bool {
        check(&self.analyzer, text).refusals().next().is_none()
    }

    async fn submit(&mut self, text: &str) -> Result<()> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let transaction = self.stack.transaction();
        let staged = stage(transaction, &self.analyzer, &checked, &self.env).await;
        let (staged, _) = staged.with_context(|| text.to_string())?;
        let landed = staged.commit().publish().perform(&self.env).await;
        landed.with_context(|| text.to_string())?;
        self.analyzer.applied(&checked);
        self.branch.refresh(&self.env).await?;
        Ok(())
    }

    /// Polls every select after each of `steps` writes, and gives how many
    /// polls answered other than the one before.
    async fn follows(
        &mut self,
        rules: &[String],
        selects: &[&str],
        draw: &mut Draw,
        steps: usize,
        rewrite: bool,
    ) -> Result<usize> {
        let checked = check(&self.analyzer, &selects.join(" "));
        if let Some(refused) = checked.refusals().next() {
            bail!("{selects:?}: {}", refused.message);
        }
        let queries: Vec<&Query> = (checked.steps().iter())
            .filter_map(|step| match step {
                Step::Query(query) => Some(&**query),
                _ => None,
            })
            .collect();
        assert_eq!(queries.len(), selects.len());
        let mut kept = Vec::new();
        for query in &queries {
            let mut live = self.stack.subscription(query.select.clone());
            live.poll(&self.env).await?;
            kept.push(live);
        }
        let (mut held, mut writes, mut moved) = (Vec::new(), Vec::new(), 0);
        for _ in 0..steps {
            let rewritten = match rewrite && draw.below(3) == 0 {
                true => again(draw, &held),
                false => None,
            };
            let from = writes.len();
            match rewritten {
                Some(twice) => writes.extend(twice),
                None => writes.push(write(draw, &mut held)),
            }
            for written in &writes[from..] {
                self.submit(written).await?;
            }
            for ((query, live), text) in queries.iter().zip(&mut kept).zip(selects) {
                let before = said(query, live.results())?;
                live.poll(&self.env).await?;
                let mut fresh = self.stack.subscription(query.select.clone());
                fresh.poll(&self.env).await?;
                let after = said(query, live.results())?;
                assert_eq!(
                    after,
                    said(query, fresh.results())?,
                    "{text} of {rules:#?} after {writes:#?}"
                );
                moved += usize::from(before != after);
            }
        }
        Ok(moved)
    }
}

/// Whether a commit is refused for a rule that closes a cycle through what
/// asks for all of it.
fn closes(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref(),
        Some(CommitError::InvalidRule {
            reason: RuleError::Closes { .. },
            ..
        })
    )
}

fn said(query: &Query, rows: &[ConceptConclusion]) -> Result<Vec<String>> {
    let mut said = rows
        .iter()
        .map(|row| Ok(query.row(row)?.to_string()))
        .collect::<Result<Vec<_>>>()?;
    said.sort();
    Ok(said)
}

/// Random recursions and random writes, each seed another program.
#[dialog_common::test]
async fn it_answers_as_a_query_asked_anew_whatever_layer_each_premise_reads() -> Result<()> {
    let (mut moved, mut electing) = (0, 0);
    for seed in SEEDS {
        let mut draw = Draw::of(seed + 1);
        let mut space = space().await?;
        space.submit(CLAIMS).await?;
        let mut rules = Vec::new();
        let count = 2 + draw.below(4);
        while rules.len() < count {
            let rule = rule(&mut draw);
            if space.takes(&rule) {
                match space.submit(&rule).await {
                    Ok(()) => rules.push(rule),
                    // The greatest of what a cycle concludes is no rule.
                    Err(error) if closes(&error) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        electing += (rules.iter())
            .filter(|rule| rule.contains("(max ?each)"))
            .count();
        moved += space
            .follows(&rules, &SELECTS, &mut draw, 16, false)
            .await?;
    }
    assert!(moved > 100, "{moved} polls answered other than before");
    assert!(electing > 0, "no rule of one value a subject");
    Ok(())
}

/// Random recursions that conclude in layers and read them, read once in each
/// layer and by the newest of a thing's values, over facts that are written
/// again as well as come and go (#1848).
#[dialog_common::test]
async fn it_follows_the_layer_and_the_newness_of_what_a_cycle_concludes() -> Result<()> {
    let mut moved = 0;
    for seed in 0..16 {
        let mut draw = Draw::of(seed + 1);
        let mut space = space().await?;
        space.submit(CLAIMS).await?;
        let mut rules = Vec::new();
        let count = 2 + draw.below(4);
        while rules.len() < count {
            let rule = placed(&mut draw);
            if space.takes(&rule) {
                space.submit(&rule).await?;
                rules.push(rule);
            }
        }
        moved += space.follows(&rules, &BINDING, &mut draw, 12, true).await?;
    }
    assert!(moved > 100, "{moved} polls answered other than before");
    Ok(())
}

/// A fact that goes takes with it what rests on it in the layer it was in,
/// where a rule binds that layer: to join its premises by it, to conclude in
/// it, or to conclude it (#2056).
#[dialog_common::test]
async fn it_takes_back_what_rested_on_a_fact_where_a_rule_binds_its_layer() -> Result<()> {
    let joined = (
        [
            "(rule (deduce (?x :r/a* ?z :in :session)) (?x :r/b* ?z))",
            "(rule (deduce (?x :r/b* ?z)) (?x :e/up* ?y :in ?l) (?y :r/a* ?z :in ?l))",
        ],
        vec![
            "t:1 :e/up* t:2 :in :session",
            "t:0 :e/up* t:1 :in :session",
            "t:2 :r/a* t:3 :in :session",
        ],
        "(select (?x :r/b* ?y))",
        vec!["(t:0 :r/b* t:3)", "(t:1 :r/b* t:3)"],
        vec![],
    );
    let concluded = (
        [
            "(rule (deduce (?x :r/a* ?y :in :session)) (?x :e/up* ?y))",
            "(rule (deduce (?x :r/a* ?l)) (?x :r/a* _ :in ?l))",
        ],
        vec!["t:1 :e/up* t:0"],
        "(select (?x :r/a* ?y :in ?l))",
        vec![
            "(t:1 :r/a* :memory)",
            "(t:1 :r/a* :session)",
            "(t:1 :r/a* t:0)",
        ],
        vec![],
    );
    let within_each = (
        [
            "(rule (deduce (?x :r/a* ?y :in ?l)) (?x :e/up* ?y :in ?l))",
            "(rule (deduce (?x :r/a* ?z :in ?l)) (?x :r/a* ?y :in ?l) (?y :r/a* ?z :in ?l))",
        ],
        vec![
            "t:0 :e/up* t:1",
            "t:0 :e/up* t:1 :in :session",
            "t:1 :e/up* t:2",
        ],
        "(select (?x :r/a* ?y :in ?l))",
        vec![
            "(t:0 :r/a* t:1)",
            "(t:0 :r/a* t:1)",
            "(t:0 :r/a* t:2)",
            "(t:1 :r/a* t:2)",
        ],
        vec!["(t:0 :r/a* t:1)", "(t:0 :r/a* t:1)"],
    );
    for (rules, facts, select, with, without) in [joined, concluded, within_each] {
        let mut space = space().await?;
        space.submit(CLAIMS).await?;
        for rule in rules {
            space.submit(rule).await?;
        }
        for fact in &facts {
            space.submit(&format!("(assert ({fact}))")).await?;
        }
        let checked = check(&space.analyzer, select);
        let Some(Step::Query(query)) = checked.steps().first() else {
            bail!("a query: {select}");
        };
        let mut live = space.stack.subscription(query.select.clone());
        live.poll(&space.env).await?;
        assert_eq!(said(query, live.results())?, with, "{rules:?}");
        let last = facts[facts.len() - 1];
        space.submit(&format!("(retract ({last}))")).await?;
        live.poll(&space.env).await?;
        assert_eq!(said(query, live.results())?, without, "{rules:?}");
        assert_eq!(live.recomputes(), 1, "the recursion is carried on");
    }
    Ok(())
}
