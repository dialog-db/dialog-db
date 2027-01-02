//! A live query over a rule that reads a fact in a layer variable, and
//! another that may be missing in that layer, answers after each write what
//! the query asked anew answers (#1523).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result, bail};
use dialog_notation::apply::Writer;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Step, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, CommitError, LayerDeclaration, LayerType, Stack};
use dialog_storage::provider::storage::VolatileSpace;

struct Replica<E = Peer<VolatileSpace, Session>> {
    operator: E,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    /// A volatile replica holding `text` ([`over`](Replica::over)).
    async fn open(text: &str) -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        Replica::over(operator, branch, text).await
    }
}

impl<E: Writer> Replica<E> {
    /// `branch` with the layer `memory:a`, holding `text`. A `session:` layer
    /// is there once it is written into.
    async fn over(operator: E, branch: Branch, text: &str) -> Result<Self> {
        let declared = LayerDeclaration::new("memory:a".parse()?, LayerType::Branch);
        branch
            .transact(|transaction| {
                let staged = transaction.assert(declared.clone());
                async move { Ok::<_, CommitError>(staged) }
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
        self.branch.refresh(&self.operator).await?;
        self.analyzer.applied(&checked);
        Ok(())
    }

    /// The rows `select` answers asked anew, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let checked = check(&self.analyzer, &self.branch, select, &self.operator).await?;
        if let Some(refused) = checked.refusals().next() {
            bail!("{select}: {}", refused.message);
        }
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
        let query = check(&self.analyzer, &self.branch, select, &self.operator)
            .await?
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Query(query) => Some((**query).clone()),
                _ => None,
            })
            .with_context(|| format!("{select} is kept"))?;
        Ok(Live::over(self.stack.clone()).standing(query)?)
    }
}

/// A rule that reads a value that may be missing in every layer, `:in _`,
/// beside one that is there, concludes a row for each subject: in either
/// order, of a relation of one value and of several, with the value blank,
/// bound and unused, and bound and concluded. The answer is the same live and
/// asked anew, before and after a value is written in another layer (#1528).
#[dialog_common::test]
async fn it_concludes_from_what_may_be_missing_in_every_layer() -> Result<()> {
    const PROGRAM: &str = "(concept :n/w :the app.n/w :as natural)
(concept :h/one :the app.h/one :as natural) (concept :h/many :the app.h/many :as natural)
(concept :o/r :the app.o/r :as natural)
(concept :o/y :the app.o/y :as {:x natural :y (option natural)})
(assert (n:1 :n/w* 1)) (assert (n:2 :n/w* 1))
(assert (n:1 :h/one 7)) (assert (n:1 :h/many* 7))";
    let plain = ["(n:1 :o/r* 1)", "(n:2 :o/r* 1)"];
    let missing = ["(n:1 :o/y* {:x 1 :y 7})", "(n:2 :o/y* {:x 1})"];
    let written = ["(n:1 :o/y* {:x 1 :y 7})", "(n:2 :o/y* {:x 1 :y 8})"];
    for relation in [":h/one", ":h/many*"] {
        for (value, head, select, before, after) in [
            (
                "?y",
                "(?t :o/r* ?x)",
                "(?t :o/r* ?r)",
                plain,
                plain,
            ),
            ("_", "(?t :o/r* ?x)", "(?t :o/r* ?r)", plain, plain),
            (
                "?y",
                "(?t :o/y* {:x ?x :y (option ?y)})",
                "(?t :o/y* ?r)",
                missing,
                written,
            ),
        ] {
            let optional = format!("(?t {relation} (option {value}) :in _)");
            let there = "(?t :n/w* ?x)";
            for rule in [
                format!("(rule (deduce {head}) {optional} {there})"),
                format!("(rule (deduce {head}) {there} {optional})"),
            ] {
                let mut replica = Replica::open(PROGRAM).await?;
                replica.write(&rule).await?;
                let mut standing = replica.keep(select).await?;
                let mut held = Vec::new();
                for (write, expected) in [
                    (None, before),
                    (
                        Some(format!("(assert (n:2 {relation} 8 :in memory:a))")),
                        after,
                    ),
                ] {
                    if let Some(write) = &write {
                        replica.write(write).await?;
                    }
                    if let Some(rows) = standing.poll(&replica.operator).await? {
                        held = rows.iter().map(ToString::to_string).collect::<Vec<_>>();
                        held.sort();
                    }
                    assert_eq!(replica.rows(select).await?, expected, "{rule} {write:?}");
                    assert_eq!(held, expected, "live: {rule} {write:?}");
                }
            }
        }
    }
    Ok(())
}

const CLAIMS: &str = "(concept :n/w :the app.n/w :as natural) (concept :h/one :the app.h/one :as natural)
(concept :h/r :the app.h/r :as natural) (concept :h/o :the app.h/o :as {:x natural :y (option natural)})";

/// The two facts in either order, concluded by a `deduce` and by a concept,
/// with the value that may be missing left out and kept.
const RULES: [(&str, &str); 6] = [
    (
        "(rule (deduce (?a :h/r* ?x)) (?a :n/w* ?x :in ?l) (?a :h/one (option ?y) :in ?l))",
        "(?t :h/r* ?x",
    ),
    (
        "(rule (deduce (?a :h/r* ?x)) (?a :h/one (option ?y) :in ?l) (?a :n/w* ?x :in ?l))",
        "(?t :h/r* ?x",
    ),
    (
        "(concept :k/r :the demo.k/r :as {:x natural})
         (rule (deduce (?a :k/r* {:x ?x})) (?a :n/w* ?x :in ?l) (?a :h/one (option ?y) :in ?l))",
        "(?t :k/r* ?r",
    ),
    (
        "(concept :k/r :the demo.k/r :as {:x natural})
         (rule (deduce (?a :k/r* {:x ?x})) (?a :h/one (option ?y) :in ?l) (?a :n/w* ?x :in ?l))",
        "(?t :k/r* ?r",
    ),
    (
        "(rule (deduce (?a :h/o* {:x ?x :y (option ?y)})) (?a :n/w* ?x :in ?l) (?a :h/one (option ?y) :in ?l))",
        "(?t :h/o* ?r",
    ),
    (
        "(rule (deduce (?a :h/o* {:x ?x :y (option ?y)})) (?a :h/one (option ?y) :in ?l) (?a :n/w* ?x :in ?l))",
        "(?t :h/o* ?r",
    ),
];

#[dialog_common::test]
async fn it_answers_live_what_the_query_answers_anew() -> Result<()> {
    let mut wrong = Vec::new();
    for (rule, read) in RULES {
        for layer in ["", " :in memory:a", " :in session:s"] {
            let mut replica = Replica::open(&format!("{CLAIMS} {rule}")).await?;
            // A read of a concept in a layer a variable names is refused.
            let reads: &[&str] = match rule.starts_with("(rule (deduce") {
                true => &["", " :in _"],
                false => &["", " :in _", " :in ?in"],
            };
            let selects: Vec<String> = reads
                .iter()
                .map(|at| format!("(query (deduce (my:row :my/row* {read})){at}))"))
                .collect();
            let mut kept = Vec::new();
            for select in &selects {
                kept.push((replica.keep(select).await?, Vec::new()));
            }
            for write in [
                format!("(assert (n:3 :n/w* 1{layer}))"),
                format!("(assert (n:3 :h/one 7{layer}))"),
                format!("(assert (n:4 :h/one 7{layer}))"),
                format!("(assert (n:4 :n/w* 2{layer}))"),
                format!("(retract (n:3 :h/one 7{layer}))"),
                "(assert (n:3 :h/one 8))".to_string(),
                format!("(retract (n:3 :n/w* 1{layer}))"),
                format!("(retract (n:4 :h/one 7{layer})) (assert (n:3 :n/w* 5{layer}))"),
            ] {
                replica.write(&write).await?;
                for (select, (standing, held)) in selects.iter().zip(&mut kept) {
                    if let Some(rows) = standing.poll(&replica.operator).await? {
                        *held = rows.iter().map(ToString::to_string).collect::<Vec<_>>();
                        held.sort();
                    }
                    let anew = replica.rows(select).await?;
                    if *held != anew {
                        wrong.push(format!(
                            "{rule}\n  {select} after {write}: {held:?}, anew {anew:?}"
                        ));
                    }
                }
            }
            // The scripts do answer something, or nothing is compared.
            let anew = replica.rows(&selects[1]).await?;
            assert!(!anew.is_empty(), "{rule} in{layer}");
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A select that reads a value that may be missing in every layer, `:in _`,
/// beside one that is there, answers a row for each subject, written in
/// either order and with the value bound or blank, of a relation of one
/// value and of several. Each was accepted and failed as it ran, or was
/// refused with a name of the engine's own (#1528).
#[dialog_common::test]
async fn it_answers_a_select_of_what_may_be_missing_in_every_layer() -> Result<()> {
    const PROGRAM: &str =
        "(concept :n/w :the app.n/w :as natural) (concept :h/one :the app.h/one :as natural)
(concept :h/many :the app.h/many :as natural)
(assert (n:1 :n/w* 1)) (assert (n:2 :n/w* 1))
(assert (n:1 :h/one 7)) (assert (n:1 :h/many* 7))";
    for relation in [":h/one", ":h/many*"] {
        for value in ["?y", "_"] {
            let optional = format!("(?t {relation} (option {value}) :in _)");
            let plain = "(?t :n/w* ?x)";
            // What is there is in the answer, and what is not is left out.
            let (head, seven, eight) = match value {
                "_" => ("[?t]", "[n:1]", "[n:2]"),
                _ => ("[?t (option ?y)]", "[n:1 7]", "[n:2 8]"),
            };
            for (select, found, missing) in [
                (
                    format!("(query (deduce (my:row :my/row* {head})) {optional} {plain})"),
                    seven.to_string(),
                    ["[n:2]".to_string(), eight.to_string()],
                ),
                (
                    format!("(query (deduce (my:row :my/row* [?t ?x])) {plain} {optional})"),
                    "[n:1 1]".to_string(),
                    ["[n:2 1]".to_string(), "[n:2 1]".to_string()],
                ),
            ] {
                let mut replica = Replica::open(PROGRAM).await?;
                let mut standing = replica.keep(&select).await?;
                let mut held = Vec::new();
                for (write, second) in [
                    ("", &missing[0]),
                    (
                        &*format!("(assert (n:2 {relation} 8 :in memory:a))"),
                        &missing[1],
                    ),
                ] {
                    if !write.is_empty() {
                        replica.write(write).await?;
                    }
                    if let Some(rows) = standing.poll(&replica.operator).await? {
                        held = rows.iter().map(ToString::to_string).collect::<Vec<_>>();
                        held.sort();
                    }
                    let expected = [found.clone(), second.clone()];
                    assert_eq!(replica.rows(&select).await?, expected, "{select} {write}");
                    assert_eq!(held, expected, "live: {select} {write}");
                }
            }
        }
    }
    Ok(())
}
