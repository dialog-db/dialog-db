//! A recursion that binds the layer it reads, and counts, ends (#2084): the
//! rule that would count for ever is left out and reported, as it is where no
//! layer is named, and what the facts say is answered. Asked anew, kept live,
//! and where a peer wrote the rules. One that ends by itself answers whole.

// The commits publish through `CommitTransaction::publish`: one writer, so
// no race to lose.
#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, LeftOut, Step, Syntax, answer, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, Download, Stack};
use dialog_storage::provider::storage::VolatileSpace;

const CLAIMS: &str = "(concept :t/start :the xyz.t/start :as natural)
    (concept :t/count :the xyz.t/count :as natural)
    (concept :t/other :the xyz.t/other :as natural)
    (concept :t/note :the xyz.t/note :as natural)
    (concept :t/twice :the xyz.t/twice :as natural)
    (concept :t/place :the xyz.t/place :as entity)
    (concept :t/edge :the xyz.t/edge :as entity)
    (concept :t/path :the xyz.t/path :as entity)
    (rule (deduce (?a :t/twice* ?m)) (?a :t/note ?n) ({:of ?n :with ?n} math-sum ?m))";

struct Replica {
    env: Peer<VolatileSpace, Session>,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    /// A branch that holds nothing, and another of its repository.
    async fn two() -> Result<(Self, Self)> {
        let (env, profile) = test_session_with_peer().await;
        let repo = test_repo(&env, &profile).await;
        let mut opened = Vec::new();
        for name in ["main", "peer"] {
            let branch = repo.branch(name).open().perform(&env).await?;
            opened.push(Replica {
                env: env.clone(),
                stack: branch.stack().perform(&env).await?,
                branch,
                analyzer: Analyzer::new()?,
            });
        }
        let peer = opened.pop().context("two")?;
        Ok((opened.pop().context("two")?, peer))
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

    /// Takes in what `peer` holds, and how it spells it.
    async fn pull(&mut self, peer: &Replica) -> Result<()> {
        self.branch
            .pull(Download::MinimalRanges)
            .from(&peer.branch)
            .perform(&self.env)
            .await?;
        self.branch.refresh(&self.env).await?;
        self.analyzer = peer.analyzer.clone();
        Ok(())
    }

    /// The rows `select` answers, in order, and why each rule left out is.
    async fn read(&self, select: &str) -> Result<(Vec<String>, Vec<String>)> {
        let checked = check(&self.analyzer, select);
        let (mut rows, mut left) = (Vec::new(), Vec::new());
        for form in answer(&self.stack, &checked, &self.env).await.forms {
            left.extend(reasons(&form.left_out));
            rows.extend(form.answered?.iter().map(Syntax::to_string));
        }
        rows.sort();
        Ok((rows, left))
    }

    /// [`read`](Self::read), kept from before `facts` are written.
    async fn kept(&mut self, select: &str, facts: &str) -> Result<(Vec<String>, Vec<String>)> {
        let checked = check(&self.analyzer, select);
        let query = (checked.steps().iter())
            .find_map(|step| match step {
                Step::Query(query) => Some(&**query),
                _ => None,
            })
            .context("a select")?;
        let mut standing = Live::over(self.stack.clone()).standing(query)?;
        let mut rows = standing.poll(&self.env).await?.unwrap_or_default();
        assert_eq!(rows.len(), 0, "{select} before a fact");
        self.submit(facts).await?;
        if let Some(now) = standing.poll(&self.env).await? {
            rows = now;
        }
        let mut rows: Vec<String> = rows.iter().map(Syntax::to_string).collect();
        rows.sort();
        Ok((rows, reasons(&standing.left_out())))
    }
}

fn reasons(left: &[LeftOut]) -> Vec<String> {
    left.iter().map(|left| format!("{left:?}")).collect()
}

/// Recursions that count for ever, each with the facts it starts from. Every
/// one starts from `t:2`, at 0.
const ENDLESS: [(&str, &str); 6] = [
    // In the layer it reads.
    (
        "(rule (deduce (?a :t/count* ?n :in ?l)) (?a :t/start* ?n :in ?l))
         (rule (deduce (?a :t/count* ?n :in ?l)) (?a :t/count* ?m :in ?l) ({:of ?m :with 3} math-sum ?n))",
        "(assert (t:2 :t/start* 0))",
    ),
    // The layer read bound, and the head in one.
    (
        "(rule (deduce (?a :t/count* ?n)) (?a :t/start* ?n))
         (rule (deduce (?a :t/count* ?n)) (?a :t/count* ?m :in ?l) (?a :t/place* ?l) ({:of ?m :with 3} math-sum ?n))",
        "(assert (t:2 :t/start* 0)) (assert (t:2 :t/place* :memory))",
    ),
    // A layer a fact names, concluded in.
    (
        "(rule (deduce (?a :t/count* ?n :in ?l)) (?a :t/start* ?n) (?a :t/place* ?l))
         (rule (deduce (?a :t/count* ?n :in ?l)) (?a :t/place* ?l) (?a :t/count* ?m :in ?l) ({:of ?m :with 3} math-sum ?n))",
        "(assert (t:2 :t/start* 0)) (assert (t:2 :t/place* :memory))",
    ),
    // Two rules through each other, each in the layer the other reads.
    (
        "(rule (deduce (?a :t/count* ?n)) (?a :t/start* ?n))
         (rule (deduce (?a :t/count* ?n :in :session)) (?a :t/count* ?m :in :memory) ({:of ?m :with 3} math-sum ?n))
         (rule (deduce (?a :t/count* ?n :in :memory)) (?a :t/count* ?m :in :session) ({:of ?m :with 3} math-sum ?n))",
        "(assert (t:2 :t/start* 0))",
    ),
    // The same through two relations, with a layer bound.
    (
        "(rule (deduce (?a :t/count* ?n :in ?l)) (?a :t/start* ?n :in ?l))
         (rule (deduce (?a :t/other* ?n :in :session)) (?a :t/count* ?m :in ?l) ({:of ?m :with 3} math-sum ?n))
         (rule (deduce (?a :t/count* ?n :in :memory)) (?a :t/other* ?n :in ?l))",
        "(assert (t:2 :t/start* 0))",
    ),
    // About many things.
    (
        "(rule (deduce (?a :t/count* ?n :in ?l)) (?a :t/start* ?n :in ?l))
         (rule (deduce (?b :t/count* ?n :in ?l)) (?a :t/edge* ?b) (?a :t/count* ?m :in ?l) ({:of ?m :with 3} math-sum ?n))",
        "(assert (t:2 :t/start* 0)) (assert (t:2 :t/edge* t:3)) (assert (t:3 :t/edge* t:2))",
    ),
];

const ASKED: [&str; 3] = [
    "(select (t:2 :t/count* ?n))",
    "(select (t:2 :t/count* ?n :in _))",
    "(select (t:2 :t/count* ?n :in ?at))",
];

/// Asserts that `rows` hold what the facts say, which a recursion left short
/// loses none of, and that `left` says the rule that counts is.
fn ended(program: &str, select: &str, (rows, left): (Vec<String>, Vec<String>)) {
    assert!(
        rows.iter().any(|row| row.contains(":t/count* 0")),
        "{program} {select}: {rows:?}"
    );
    assert!(rows.len() < 10, "{program} {select}: {} rows", rows.len());
    assert!(
        left.iter().any(|left| left.contains("unsettled")),
        "{program} {select}: {left:?}"
    );
}

#[dialog_common::test]
async fn it_ends_a_recursion_that_counts_in_the_layer_it_binds() -> Result<()> {
    for (at, (rules, facts)) in ENDLESS.into_iter().enumerate() {
        let (mut replica, _) = Replica::two().await?;
        replica.submit(&format!("{CLAIMS} {rules}")).await?;
        replica.submit("(assert (n:1 :t/note 4))").await?;
        let [kept, anew] = [at, at + 1].map(|at| ASKED[at % ASKED.len()]);
        ended(rules, kept, replica.kept(kept, facts).await?);
        ended(rules, anew, replica.read(anew).await?);
        let (unrelated, left) = replica.read("(select (?a :t/twice* ?n))").await?;
        assert_eq!(unrelated, ["(n:1 :t/twice* 8)"], "{rules}");
        assert_eq!(left, [""; 0], "{rules}");
    }
    Ok(())
}

/// The rules and the facts come from a peer, to a replica that has read the
/// relation and another before.
#[dialog_common::test]
async fn it_ends_a_recursion_a_peer_wrote() -> Result<()> {
    for (at, (rules, facts)) in ENDLESS.into_iter().enumerate() {
        let (mut replica, mut peer) = Replica::two().await?;
        peer.submit(CLAIMS).await?;
        peer.submit("(assert (n:1 :t/note 4))").await?;
        replica.pull(&peer).await?;
        let twice = "(select (?a :t/twice* ?n))";
        let before = replica.read(twice).await?;
        assert_eq!(before.0, ["(n:1 :t/twice* 8)"]);
        let select = ASKED[(at + 2) % ASKED.len()];
        assert_eq!(replica.read(select).await?.0, [""; 0]);

        peer.submit(rules).await?;
        peer.submit(facts).await?;
        replica.pull(&peer).await?;
        ended(rules, select, replica.read(select).await?);
        assert_eq!(replica.read(twice).await?, before, "{rules}");
    }
    Ok(())
}

/// What ends by itself is answered whole, in each layer it is concluded in,
/// however many rounds it takes and whether it makes values or follows facts.
#[dialog_common::test]
async fn it_answers_whole_a_recursion_through_layers_that_ends() -> Result<()> {
    let path = "(rule (deduce (?a :t/path* ?z :in ?l)) (?a :t/edge* ?z :in ?l))
        (rule (deduce (?a :t/path* ?z :in ?l)) (?a :t/path* ?b :in ?l) (?b :t/edge* ?z :in ?l))";
    let across = "(rule (deduce (?a :t/path* ?z :in ?l)) (?a :t/edge* ?z :in ?l))
        (rule (deduce (?a :t/path* ?z :in ?l)) (?a :t/path* ?b :in _) (?b :t/edge* ?z :in ?l))";
    let placed = "(rule (deduce (?a :t/path* ?z :in ?l)) (?a :t/edge* ?z) (?a :t/place* ?l))
        (rule (deduce (?a :t/path* ?z :in :session)) (?a :t/path* ?b :in ?l) (?b :t/edge* ?z :in _))";
    let edges =
        "(assert (t:0 :t/edge* t:1)) (assert (t:1 :t/edge* t:2)) (assert (t:2 :t/edge* t:0))
        (assert (t:1 :t/edge* t:3 :in :session)) (assert (t:3 :t/edge* t:4 :in :session))
        (assert (t:0 :t/place* :session))";
    let bounded = "(rule (deduce (?a :t/count* ?n :in ?l)) (?a :t/start* ?n :in ?l))
        (rule (deduce (?a :t/count* ?n :in ?l)) (?a :t/count* ?m :in ?l) (?m < 300) ({:of ?m :with 1} math-sum ?n))";
    let starts = "(assert (t:0 :t/start* 0)) (assert (t:0 :t/start* 200 :in :session))";
    for (rules, facts, select, count) in [
        // Round the ring of three in memory, and one way in the session.
        (path, edges, "(select (?a :t/path* ?z :in :memory))", 9),
        (path, edges, "(select (?a :t/path* ?z :in :session))", 3),
        (path, edges, "(select (?a :t/path* ?z :in ?l))", 12),
        (path, edges, "(select (?a :t/path* ?z :in _))", 12),
        // Out of the ring into the session, wherever the way there lies.
        (across, edges, "(select (?a :t/path* ?z :in :session))", 7),
        (across, edges, "(select (?a :t/path* ?z :in ?l))", 16),
        (across, edges, "(select (?a :t/path* ?z :in _))", 16),
        // In the layer an entity names.
        (placed, edges, "(select (?a :t/path* ?z :in :session))", 5),
        (placed, edges, "(select (?a :t/path* ?z :in ?l))", 5),
        (
            bounded,
            starts,
            "(select (?a :t/count* ?n :in :memory))",
            301,
        ),
        (
            bounded,
            starts,
            "(select [?a ?n ?l] (?a :t/count* ?n :in ?l))",
            402,
        ),
        (bounded, starts, "(select (?a :t/count* ?n :in ?l))", 301),
        (bounded, starts, "(select (?a :t/count* ?n :in _))", 301),
    ] {
        let (mut replica, _) = Replica::two().await?;
        replica.submit(&format!("{CLAIMS} {rules}")).await?;
        let kept = replica.kept(select, facts).await?;
        assert_eq!(kept, replica.read(select).await?, "{rules} {select}");
        assert_eq!(kept.0.len(), count, "{rules} {select}: {:?}", kept.0);
        assert_eq!(kept.1, [""; 0], "{rules} {select}");
    }
    Ok(())
}
