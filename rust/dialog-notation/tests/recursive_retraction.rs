//! A standing read of a recursive relation of numbers holds what the same
//! read asked anew answers, after every fact added and taken back, whatever
//! number type the fact, the rule and the relation each name (#1299).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result, bail};
use dialog_corpus::Entity;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Step, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, CommitError, LayerDeclaration, LayerType, Stack};
use dialog_storage::provider::storage::VolatileSpace;

struct Replica {
    operator: Peer<VolatileSpace, Session>,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    async fn open(text: &str) -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let layer: Entity = "memory:b".parse()?;
        branch
            .transact(|transaction| {
                let layer = LayerDeclaration::new(layer.clone(), LayerType::Branch);
                async move { Ok::<_, CommitError>(transaction.assert(layer)) }
            })
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let mut replica = Replica {
            operator,
            branch,
            stack,
            analyzer: Analyzer::new()?,
        };
        replica.write(text).await?;
        Ok(replica)
    }

    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = check(&self.analyzer, &self.branch, text, &self.operator).await?;
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let (transaction, _) = stage(
            self.stack.transaction(),
            &self.analyzer,
            &checked,
            &self.operator,
        )
        .await?;
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        self.analyzer.applied(&checked);
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    /// The rows `select` answers asked anew, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let checked = check(&self.analyzer, &self.branch, select, &self.operator).await?;
        let mut rows = Vec::new();
        for form in dialog_notation::answer(&self.stack, &checked, &self.operator)
            .await
            .forms
        {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }

    /// `select`, kept current.
    async fn keep(&self, select: &str) -> Result<Standing> {
        let checked = check(&self.analyzer, &self.branch, select, &self.operator).await?;
        if let Some(refused) = checked.refusals().next() {
            bail!("{select}: {}", refused.message);
        }
        let query = checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Query(query) => Some((**query).clone()),
                _ => None,
            })
            .with_context(|| format!("{select} is kept"))?;
        Ok(Live::over(self.stack.clone()).standing(query)?)
    }

    /// The rows `kept` holds, `held` when a poll moved nothing.
    async fn poll(&self, kept: &mut Standing, held: &mut Vec<String>) -> Result<()> {
        if let Some(rows) = kept.poll(&self.operator).await? {
            *held = rows.iter().map(ToString::to_string).collect();
            held.sort();
        }
        Ok(())
    }
}

const READ: &str = "(select (?t :h/r* ?x))";

/// A small deterministic generator (xorshift64).
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// The program of #1299: the fact a row rests on is retracted after a
/// write beside it, in another layer.
#[dialog_common::test]
async fn a_retracted_number_leaves_a_standing_recursion() -> Result<()> {
    for (kind, value) in [("integer", "2"), ("natural", "2"), ("float", "2.0")] {
        let mut replica = Replica::open(&format!(
            "(concept :n/w :the app.n/w :as {kind})
(concept :n/z :the app.n/z :as {kind})
(concept :n/next :the app.n/next :as entity)
(concept :h/r :the demo.h/r :as {kind})
(rule (deduce (?t :h/r* ?x)) (?t :n/w* ?x :in _))
(rule (deduce (?t :h/r* ?x)) (?t :n/next* ?u :in _) (?u :h/r* ?x :in _) (?u :n/z* _ :in _))"
        ))
        .await?;
        let mut kept = replica.keep(READ).await?;
        let mut held = Vec::new();
        replica.poll(&mut kept, &mut held).await?;
        let fact = format!("(n:3 :n/w* {value} :in :memory)");
        for (write, rows) in [
            (format!("(assert {fact})"), 1),
            ("(assert (n:4 :n/next* n:3 :in memory:b))".to_string(), 1),
            (format!("(retract {fact})"), 0),
        ] {
            replica.write(&write).await?;
            replica.poll(&mut kept, &mut held).await?;
            assert_eq!(held.len(), rows, "{kind}: {write}: {held:?}");
            assert_eq!(held, replica.rows(READ).await?, "{kind}: {write}");
        }
    }
    Ok(())
}

/// Over generated rules and writes: a base read by a variable and by a
/// constant, of each number type, the facts in one layer or two.
#[dialog_common::test]
async fn a_standing_recursion_of_numbers_holds_what_is_read_anew() -> Result<()> {
    let mut random = Random(0x5eed_1299);
    let mut stale = Vec::new();
    for program in 0..60 {
        let kind = ["natural", "integer", "float"][program % 3];
        let spell = |value: usize| match kind {
            "float" => format!("{value}.0"),
            _ => value.to_string(),
        };
        let mut rules = vec![
            "(rule (deduce (?t :h/r* ?x)) (?t :n/w* ?x :in _))".to_string(),
            [
                "(rule (deduce (?t :h/r* ?x)) (?t :n/next* ?u :in _) (?u :h/r* ?x :in _))",
                "(rule (deduce (?t :h/r* ?x)) (?t :n/next* ?u :in _) (?u :h/r* ?x :in _) (?u :n/z* _ :in _))",
            ][random.below(2)]
            .to_string(),
        ];
        if random.below(2) == 0 {
            rules.push(format!(
                "(rule (deduce (?t :h/r* {})) (?t :n/v* {} :in _))",
                spell(3),
                spell(1)
            ));
        }
        if random.below(3) == 0 {
            rules.push(format!(
                "(rule (deduce (?t :h/r* {})) (?t :n/z* _ :in _) (unless (?t :n/v* {} :in _)))",
                spell(4),
                spell(1)
            ));
        }
        let text = format!(
            "(concept :n/w :the app.n/w :as {kind})
(concept :n/v :the app.n/v :as {kind})
(concept :n/z :the app.n/z :as {kind})
(concept :n/next :the app.n/next :as entity)
(concept :h/r :the demo.h/r :as {kind})
{}",
            rules.join("\n")
        );
        let mut replica = Replica::open(&text).await?;
        let mut kept = replica.keep(READ).await?;
        let mut held = Vec::new();
        replica.poll(&mut kept, &mut held).await?;
        let mut facts: Vec<String> = Vec::new();
        for step in 0..12 {
            let write = if !facts.is_empty() && random.below(5) < 2 {
                format!("(retract {})", facts.swap_remove(random.below(facts.len())))
            } else {
                let subject = 1 + random.below(4);
                let value = spell(1 + random.below(2));
                let layer = [":memory", "memory:b"][random.below(2)];
                let fact = match random.below(5) {
                    0 | 1 => format!(
                        "(n:{subject} :n/next* n:{} :in {layer})",
                        1 + random.below(4)
                    ),
                    2 => format!("(n:{subject} :n/v* {value} :in {layer})"),
                    3 => format!("(n:{subject} :n/z* {value} :in {layer})"),
                    _ => format!("(n:{subject} :n/w* {value} :in {layer})"),
                };
                if !facts.contains(&fact) {
                    facts.push(fact.clone());
                }
                format!("(assert {fact})")
            };
            replica.write(&write).await?;
            replica.poll(&mut kept, &mut held).await?;
            let anew = replica.rows(READ).await?;
            if held != anew {
                stale.push(format!(
                    "program {program}, step {step}, {write}: holds {held:?}, anew {anew:?}, over\n{text}\nwith {facts:?}"
                ));
                break;
            }
        }
    }
    assert!(
        stale.is_empty(),
        "{} of 60 programs: {}",
        stale.len(),
        stale.join("\n\n")
    );
    Ok(())
}
