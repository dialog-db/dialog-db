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

use anyhow::{Result, bail};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Query, Step, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::ConceptConclusion;
use dialog_repository::{Branch, LayerDeclaration, LayerType, Stack};

const CLAIMS: &str = r#"
(claim (:e/up* entity) :app.edge/up)
(claim (:e/off* text) :app.edge/off)
(claim (:r/a* entity) :app.reach/a)
(claim (:r/b* entity) :app.reach/b)
(claim (:r/c entity) :app.reach/c)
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
        ":r/c" => "(max ?z)",
        _ => "?z",
    };
    let body = match draw.below(7) {
        0 | 1 => format!("(?x :e/up* {z}{fact})"),
        2 => format!("(?x :e/up* ?y{fact}) (?y {one} {z}{of})"),
        3 => format!("(?x {one} ?y{of}) (?y {two} {z}{is})"),
        4 => format!("(?x {one} ?y{of}) (?y :e/up* ?w{fact}) (?w {two} {z}{is})"),
        5 => format!("(?x {one} {z}{of})"),
        _ => format!(r#"(?x {one} {z}{of}) (unless (?x :e/off* "off"{fact}))"#),
    };
    format!("(deduce (?x {head} ?z) {body})")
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
        let (staged, _) = stage(transaction, &self.analyzer, &checked, &self.env).await?;
        staged.commit().publish().perform(&self.env).await?;
        self.analyzer.applied(&checked);
        self.branch.refresh(&self.env).await?;
        Ok(())
    }

    /// Polls every select after each of `steps` writes, and gives how many
    /// polls answered other than the one before.
    async fn follows(&mut self, rules: &[String], draw: &mut Draw, steps: usize) -> Result<usize> {
        let checked = check(&self.analyzer, &SELECTS.join(" "));
        let queries: Vec<&Query> = (checked.steps().iter())
            .filter_map(|step| match step {
                Step::Query(query) => Some(&**query),
                _ => None,
            })
            .collect();
        assert_eq!(queries.len(), SELECTS.len());
        let mut kept = Vec::new();
        for query in &queries {
            let mut live = self.stack.subscription(query.select.clone());
            live.poll(&self.env).await?;
            kept.push(live);
        }
        let (mut held, mut writes, mut moved) = (Vec::new(), Vec::new(), 0);
        for _ in 0..steps {
            writes.push(write(draw, &mut held));
            self.submit(&writes[writes.len() - 1]).await?;
            for ((query, live), text) in queries.iter().zip(&mut kept).zip(SELECTS) {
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
                space.submit(&rule).await?;
                rules.push(rule);
            }
        }
        electing += (rules.iter())
            .filter(|rule| rule.contains("(max ?z)"))
            .count();
        moved += space.follows(&rules, &mut draw, 16).await?;
    }
    assert!(moved > 100, "{moved} polls answered other than before");
    assert!(electing > 0, "no rule of one value a subject");
    Ok(())
}
