//! What `(max ?v)` and `(min ?v)` pick beside another read of the same
//! entities (#1814). Of many entities the two are read together, and what is
//! picked is one claim of an entity all the same: each row is held to what
//! the same select answers of that entity alone, which is looked up, and the
//! picks to what was written.

#![allow(deprecated)]

#[path = "support/elects.rs"]
mod elects;
use elects::elects;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[path = "support/row.rs"]
mod row;

use anyhow::{Result, bail};
use std::fmt::Write as _;

use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, answer, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, LayerDeclaration, LayerType, Stack};
use dialog_storage::provider::storage::VolatileSpace;

/// More entities than a read looks up in one group, so the reads are merged.
const ENTITIES: usize = 330;

/// How the values of an entity are held, one entity after another.
const KINDS: usize = 11;

const CLAIMS: &str = "
(concept :o/n :the app.o/n :as natural)
(concept :o/other :the app.o/other :as natural)
(concept :o/m :the app.o/m :as any)
(concept :o/seed :the app.o/seed :as natural)
(concept :o/drawn :the app.o/drawn :as natural)
(rule (deduce (?c :o/drawn* ?v)) (?c :o/seed ?v))
(concept :o/most :the app.o/most :as any)
(rule (deduce (?c :o/most* (max ?v))) (?c :o/m* ?v))
";

struct Replica {
    operator: Peer<VolatileSpace, Session>,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    /// A branch and a durable layer beside it, `memory:a`.
    async fn open() -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        branch
            .transaction()
            .assert(LayerDeclaration::new(
                "memory:a".parse()?,
                LayerType::Branch,
            ))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let analyzer = Analyzer::new()?;
        let mut replica = Replica {
            operator,
            branch,
            stack,
            analyzer,
        };
        replica.write(CLAIMS).await?;
        Ok(replica)
    }

    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{}", refused.message);
        }
        let transaction = self.stack.transaction();
        let (transaction, _) = stage(transaction, &self.analyzer, &checked, &self.operator).await?;
        self.analyzer.applied(&checked);
        let commit = transaction.commit().publish();
        commit.perform(&self.operator).await?;
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    /// The rows `select` answers, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let checked = check(&self.analyzer, select);
        if let Some(refused) = checked.refusals().next() {
            bail!("{select}: {}", refused.message);
        }
        let mut rows = Vec::new();
        for form in answer(&self.stack, &checked, &self.operator).await.forms {
            rows.extend(form.answered?.iter().map(row::value));
        }
        rows.sort();
        Ok(rows)
    }
}

fn entity(at: usize) -> String {
    format!("c:{at:04}")
}

/// Every kind of entity, over the branch, the layer and the session.
async fn held() -> Result<Replica> {
    let mut replica = Replica::open().await?;
    let (mut own, mut layer) = (String::new(), String::new());
    for at in 0..ENTITIES {
        let of = entity(at);
        let mut put = |value: &str| writeln!(own, "(assert ({of} :o/m* {value}))");
        match at % KINDS {
            0 => ["1", "5", "3"].into_iter().try_for_each(&mut put)?,
            1 | 7 => put("4")?,
            2 => ["7", "\"seven\""].into_iter().try_for_each(&mut put)?,
            3 => ["4", "9"].into_iter().try_for_each(&mut put)?,
            4 => {
                put("6")?;
                writeln!(layer, "(assert ({of} :o/m* 6 :in memory:a))")?;
            }
            5 => {
                put("6")?;
                writeln!(layer, "(assert ({of} :o/m* 8 :in memory:a))")?;
            }
            6 => {
                put("6")?;
                writeln!(layer, "(assert ({of} :o/m* 8 :in session:))")?;
            }
            8 => ["2", "2.0", "1.5"].into_iter().try_for_each(&mut put)?,
            9 => ["true", "c:0001"].into_iter().try_for_each(&mut put)?,
            _ => {}
        }
        if at % KINDS != 7 {
            writeln!(own, "(assert ({of} :o/n {}))", at % 5)?;
        }
        writeln!(own, "(assert ({of} :o/other {at}))")?;
        if at % 2 == 0 {
            writeln!(own, "(assert ({of} :o/seed {}))", at % 9)?;
        }
        if at % 3 == 0 {
            writeln!(own, "(assert ({of} :o/drawn* 4))")?;
        }
    }
    replica.write(&own).await?;
    replica.write(&layer).await?;
    let retracted: String = (0..ENTITIES)
        .filter(|at| at % KINDS == 3)
        .map(|at| format!("(retract ({} :o/m* 9))\n", entity(at)))
        .collect();
    replica.write(&retracted).await?;
    Ok(replica)
}

/// What a concept of `premises` answers, which bind `?k` and `?v`: of each
/// entity what it answers of that entity alone. `at` tells it from the others.
async fn both(replica: &mut Replica, at: usize, premises: &str) -> Result<Vec<String>> {
    let name = format!(":o/both{at}");
    let concept = format!(
        "(concept {name} :the app.o/both{at} :as {{:beside any :picked any}})
         (rule (deduce (?c {name} {{:beside ?k :picked ?v}})) {premises})"
    );
    let concept = elects(CLAIMS, &concept);
    replica.write(&concept).await?;
    let select = format!("(?c {name} {{:beside ?k :picked ?v}})");
    held_alone(replica, &select).await
}

/// The rows of `select`, which answers of each entity what it answers of that
/// entity alone.
async fn held_alone(replica: &Replica, select: &str) -> Result<Vec<String>> {
    let rows = replica.rows(select).await?;
    // Two of each kind.
    for at in (0..2 * KINDS).map(|at| at * 13 % ENTITIES) {
        let of = entity(at);
        let alone = replica.rows(&select.replace("?c", &of)).await?;
        let told: Vec<_> = rows.iter().filter(|row| row.contains(&of)).collect();
        assert_eq!(told, alone.iter().collect::<Vec<_>>(), "{select}, {of}");
    }
    Ok(rows)
}

#[dialog_common::test]
async fn it_picks_beside_another_read_what_it_picks_of_one_entity() -> Result<()> {
    let mut replica = held().await?;
    let picked = ENTITIES / KINDS * (KINDS - 2);
    let drawn = |at: &usize| at.is_multiple_of(2) || at.is_multiple_of(3);
    let mut concepts = 0..;
    for pick in ["max", "min"] {
        for (premises, rows) in [
            (
                vec![
                    "(?c :o/n ?k :in _)",
                    "(?c :o/m* ?v-each :in _) (?v = (PICK ?v-each))",
                ],
                picked,
            ),
            (
                vec!["(?c :o/n ?k)", "(?c :o/m* ?v-each) (?v = (PICK ?v-each))"],
                picked,
            ),
            (
                vec![
                    "(?c :o/n ?k :in _)",
                    "(?c :o/other _ :in _)",
                    "(?c :o/m* ?v-each :in _) (?v = (PICK ?v-each))",
                ],
                picked,
            ),
            (
                vec![
                    "(?c :o/other ?k)",
                    "(?c :o/drawn* ?v-each) (?v = (PICK ?v-each))",
                ],
                (0..ENTITIES).filter(drawn).count(),
            ),
            (
                vec![
                    "(?c :o/drawn* ?k-each) (?k = (PICK ?k-each))",
                    "(?c :o/m* ?v-each) (?v = (PICK ?v-each))",
                ],
                (0..ENTITIES)
                    .filter(|at| drawn(at) && at % KINDS != 10)
                    .count(),
            ),
        ] {
            let backwards: Vec<_> = premises.iter().rev().copied().collect();
            for premises in [premises, backwards] {
                let premises = premises.join(" ").replace("PICK", pick);
                let told = both(&mut replica, concepts.next().unwrap(), &premises).await?;
                assert_eq!(told.len(), rows, "{premises}");
            }
        }
    }
    // The other read binds what is picked too, or hides it, and a select
    // gathers its own rows.
    for select in [
        "(query (deduce (my:row :my/row* [?c ?v])) (?c :o/n ?v) (?c :o/m* ?v-each) (?v = (max ?v-each)))",
        "(query (deduce (my:row :my/row* [?c ?v])) (?c :o/n ?v) (unless (?c :o/most* ?v)))",
        "(query (deduce (my:row :my/row* [?c ?v])) (?c :o/drawn* ?v-each) (?v = (max ?v-each)) (?c :o/other ?v))",
    ] {
        let rows = held_alone(&replica, select).await?;
        assert!(!rows.is_empty(), "{select}");
    }
    Ok(())
}

/// What is picked of each kind of entity, by what was written.
#[dialog_common::test]
async fn it_picks_the_greatest_of_every_value_an_entity_holds() -> Result<()> {
    let mut replica = held().await?;
    for (concept, (premises, picks)) in [
        (
            "(?c :o/n ?k :in _) (?c :o/m* ?v-each :in _) (?v = (max ?v-each))",
            [(0, "5"), (1, "4"), (3, "4"), (4, "6"), (5, "8"), (6, "8")],
        ),
        (
            "(?c :o/n ?k) (?c :o/m* ?v-each) (?v = (max ?v-each))",
            [(0, "5"), (1, "4"), (3, "4"), (4, "6"), (5, "6"), (6, "6")],
        ),
        (
            "(?c :o/n ?k :in _) (?c :o/m* ?v-each :in _) (?v = (min ?v-each))",
            [(0, "1"), (1, "4"), (3, "4"), (4, "6"), (5, "6"), (6, "6")],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let rows = both(&mut replica, concept, premises).await?;
        for (kind, value) in picks {
            for at in (kind..ENTITIES).step_by(KINDS) {
                let expected = format!(
                    "({} :o/both{concept} {{:beside {} :picked {value}}})",
                    entity(at),
                    at % 5
                );
                assert!(rows.contains(&expected), "{premises}: {expected}");
            }
        }
    }
    Ok(())
}
