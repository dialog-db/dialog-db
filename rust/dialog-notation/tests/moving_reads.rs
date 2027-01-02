//! What a reader of 0.5.0 that this release has no field for is written as
//! (#2453, #2392): several relations read as one, the first that has a value,
//! and a pick over a whole keyed collection. `Branch::migrate` leaves a stored
//! rule that holds one, and says this in its place.

// The commits publish through `CommitTransaction::publish`: one writer, so
// no race to lose.
#![allow(deprecated)]

#[path = "support/elects.rs"]
mod elects;
use elects::elects;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Syntax, answer, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, CommitError, LayerDeclaration, LayerType, Stack};
use dialog_storage::provider::storage::VolatileSpace;

struct Space {
    env: Peer<VolatileSpace, Session>,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Space {
    async fn open() -> Result<Self> {
        let (env, profile) = test_session_with_peer().await;
        let repo = test_repo(&env, &profile).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let layer = LayerDeclaration::new("memory:b".parse()?, LayerType::Branch);
        branch
            .transact(|transaction| {
                let staged = transaction.assert(layer.clone());
                async move { Ok::<_, CommitError>(staged) }
            })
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

    async fn submit(&mut self, text: &str) -> Result<()> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("{text}: {}", refused.message);
        }
        let transaction = self.stack.transaction();
        let (staged, _) = stage(transaction, &self.analyzer, &checked, &self.env).await?;
        staged.commit().publish().perform(&self.env).await?;
        self.analyzer.applied(&checked);
        self.branch.refresh(&self.env).await?;
        Ok(())
    }

    async fn read(&self, select: &str) -> Result<Vec<String>> {
        let checked = check(&self.analyzer, select);
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("{select}: {}", refused.message);
        }
        let mut rows: Vec<String> = Vec::new();
        for form in answer(&self.stack, &checked, &self.env).await.forms {
            rows.extend(form.answered?.iter().map(Syntax::to_string));
        }
        rows.sort();
        Ok(rows)
    }
}

/// `{"the": ["x/a", "x/b", "x/c"]}` of 0.5.0.
const CHAIN: &str = "
(rule (deduce (?x :x/to ?v)) (?x :x/a ?v :in _))
(rule (deduce (?x :x/to ?v)) (?x :x/b ?v :in _)
  (unless (?x :x/a _ :in _)))
(rule (deduce (?x :x/to ?v)) (?x :x/c ?v :in _)
  (unless (?x :x/a _ :in _))
  (unless (?x :x/b _ :in _)))";

/// A rule for each relation, each unless an earlier one has a value. The rows
/// are those 0.5.0 answered for the same facts, in one layer and with each
/// group in a layer of its own: what was stored, the session, and what a query
/// adds. A read of 0.5.0 named no layer and elected among them all, as [`elects`] has
/// it.
#[dialog_common::test]
async fn it_says_several_relations_read_as_one_as_a_rule_for_each() -> Result<()> {
    let groups = [
        [
            r#"t:a :x/a "a1""#,
            r#"t:b :x/b "b1""#,
            r#"t:c :x/c "c1""#,
            r#"t:ab :x/a "a1""#,
            r#"t:bc :x/c "c1""#,
            r#"t:none :x/other "o""#,
            r#"t:aa :x/a "a1""#,
            r#"t:abc :x/c "c1""#,
        ]
        .as_slice(),
        &[
            r#"t:ab :x/b "b1""#,
            r#"t:bc :x/b "b1""#,
            r#"t:aa :x/a "a2""#,
            r#"t:abc :x/b "b1""#,
        ],
        &[r#"t:abc :x/a "a1""#, r#"t:late :x/b "b1""#],
    ];
    for layers in [["", "", ""], ["", " :in :session", " :in memory:b"]] {
        let mut space = Space::open().await?;
        let concepts = ["a", "b", "c", "other", "to"]
            .map(|name| format!("(concept :x/{name} :the xyz.x/{name} :as text)"));
        space.submit(&concepts.concat()).await?;
        space.submit(&elects(&concepts.concat(), CHAIN)).await?;
        for (group, layer) in groups.iter().zip(layers) {
            let facts: String = (group.iter())
                .map(|fact| format!("(assert ({fact}{layer}))"))
                .collect();
            space.submit(&facts).await?;
        }
        let expected = [
            r#"(t:a :x/to* "a1")"#,
            r#"(t:aa :x/to* "a2")"#,
            r#"(t:ab :x/to* "a1")"#,
            r#"(t:abc :x/to* "a1")"#,
            r#"(t:b :x/to* "b1")"#,
            r#"(t:bc :x/to* "b1")"#,
            r#"(t:c :x/to* "c1")"#,
            r#"(t:late :x/to* "b1")"#,
        ];
        let rows = space.read("(select (?x :x/to* ?v))").await?;
        assert_eq!(rows, expected, "{layers:?}");
    }
    Ok(())
}

/// The greatest of the whole collection, which 0.5.0 answered for
/// `{"the": {"domain": …, "keyed": …}, "pick": "max"}`.
const GREATEST: &str = "
(rule (deduce (?x :x/greatest (max ?v))) (?x :k/entry* {_ ?v} :in _))";

/// The greatest under each key, which 0.5.0 documented for it.
const EACH: &str = "
(rule (deduce (?x :x/beaten* {:key ?k :value ?v}))
  (?x :k/entry* {?k ?v} :in _) (?x :k/entry* {?k ?w} :in _) (?w > ?v))
(rule (deduce (?x :x/each* {?k ?v}))
  (?x :k/entry* {?k ?v} :in _)
  (?beaten = {:key ?k :value ?v})
  (unless (?x :x/beaten* ?beaten)))";

/// The two things a pick over a whole collection could mean, each as rules.
#[dialog_common::test]
async fn it_says_each_meaning_of_a_pick_over_a_collection() -> Result<()> {
    for layers in [["", ""], ["", " :in :session"]] {
        let mut space = Space::open().await?;
        space
            .submit(
                "(concept :k/entry :the xyz.k :as {text text})
                 (concept :x/greatest :the xyz.x/greatest :as text)
                 (concept :x/each :the xyz.each :as {text text})
                 (concept :x/beaten :the xyz.x/beaten :as {:key text :value text})",
            )
            .await?;
        space.submit(GREATEST).await?;
        space.submit(EACH).await?;
        let entries = [
            [("t:1", "p", "a"), ("t:1", "p", "c"), ("t:1", "q", "a")],
            [("t:1", "p", "b"), ("t:1", "q", "b"), ("t:2", "p", "d")],
        ];
        for (group, layer) in entries.iter().zip(layers) {
            let facts: String = (group.iter())
                .map(|(of, key, is)| {
                    format!(r#"(assert ({of} :k/entry* {{"{key}" "{is}"}}{layer}))"#)
                })
                .collect();
            space.submit(&facts).await?;
        }
        assert_eq!(
            space.read("(select (?x :x/greatest ?v))").await?,
            [r#"(t:1 :x/greatest "c")"#, r#"(t:2 :x/greatest "d")"#],
            "{layers:?}"
        );
        assert_eq!(
            space.read("(select (?x :x/each* {?k ?v}))").await?,
            [
                r#"(t:1 :x/each* {"p" "c"})"#,
                r#"(t:1 :x/each* {"q" "b"})"#,
                r#"(t:2 :x/each* {"p" "d"})"#,
            ],
            "{layers:?}"
        );
    }
    Ok(())
}
