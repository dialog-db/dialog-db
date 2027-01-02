//! Reads merged on the entity they share, one of which does not answer in
//! its order (#1432): a relation rules derive answers as its rows are
//! gathered, and a collection's entries come key by key. A merge steps
//! through its inputs in the order of what they share, so rows were lost,
//! and which ones hung on what else was written, and when.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[path = "support/row.rs"]
mod row;

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Step, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

struct Replica {
    operator: Peer<VolatileSpace, Session>,
    branch: Branch,
    analyzer: Analyzer,
}

impl Replica {
    async fn open(text: &str) -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut replica = Replica {
            operator,
            branch,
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
        apply(&mut self.analyzer, &self.branch, &checked, &self.operator).await?;
        Ok(())
    }

    /// The rows `select` answers asked anew, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let mut analyzer = self.analyzer.clone();
        let checked = check(&analyzer, &self.branch, select, &self.operator).await?;
        let applied = apply(&mut analyzer, &self.branch, &checked, &self.operator).await?;
        let mut rows = Vec::new();
        for form in applied.answers.forms {
            rows.extend(form.answered?.iter().map(row::value));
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
        Ok(Live::new(self.branch.clone()).standing(query)?)
    }

    /// The rows `kept` holds, `held` when a poll moved nothing.
    async fn poll(&self, kept: &mut Standing, held: &mut Vec<String>) -> Result<()> {
        if let Some(rows) = kept.poll(&self.operator).await? {
            *held = rows.iter().map(row::value).collect();
            held.sort();
        }
        Ok(())
    }
}

/// `premises` in each order they may be written in.
fn orders(premises: &[&str]) -> Vec<String> {
    if premises.len() < 2 {
        return vec![premises.concat()];
    }
    let mut all = Vec::new();
    for at in 0..premises.len() {
        let mut rest = premises.to_vec();
        let first = rest.remove(at);
        for rest in orders(&rest) {
            all.push(format!("{first} {rest}"));
        }
    }
    all
}

/// What is written of `:n/w*`. What is written of `:h/i` beside what its
/// rule derives is of other entities, and reaches nothing.
#[derive(Default)]
struct Model {
    weights: BTreeMap<u8, u8>,
}

impl Model {
    /// `:h/r*`: each weight, of the entity it is of.
    fn reached(&self) -> Vec<String> {
        let mut rows: Vec<String> = self
            .weights
            .iter()
            .map(|(of, weight)| format!("(n:{of} :h/r* {weight})"))
            .collect();
        rows.sort();
        rows
    }

    /// What `:h/i` and `:n/w*` both hold something of.
    fn paired(&self) -> Vec<String> {
        let mut entities: Vec<String> = self.weights.keys().map(|of| format!("n:{of}")).collect();
        entities.sort();
        entities
    }
}

/// The rules of #1432 and their neighbours: a recursion that joins what
/// it derives with a relation another rule derives, its premises in every
/// order, over one derived relation and over two, of one value and of
/// many. Each is asked anew while the facts of the entities arrive in an
/// order that is not theirs, and answers what the model does. A select that
/// joins the derived relation with a stored one is kept live too. The
/// recursion is not: a kept recursion does not follow what rules outside it
/// derive (#1317).
#[dialog_common::test]
async fn it_answers_a_recursion_over_derived_relations_in_every_order() -> Result<()> {
    let mut programs = Vec::new();
    for many in ["*", ""] {
        for second in [false, true] {
            let read = format!("(?a :h/i{many} ?x)");
            let any = format!("(?a :h/i{many} _)");
            let weight = if many.is_empty() { "one" } else { "w*" };
            let mut recursion = vec!["(?a :h/r* ?y)", read.as_str()];
            let mut base = vec![any.as_str(), "(?a :n/w* ?x)"];
            if second {
                recursion.push("(?a :h/j* _)");
                base.push("(?a :h/j* _)");
            }
            for (recursion, base) in orders(&recursion)
                .into_iter()
                .flat_map(|one| orders(&base).into_iter().map(move |two| (one.clone(), two)))
            {
                programs.push(format!(
                    "(concept :n/w :the app.n/w :as natural)
                     (concept :n/one :the app.n/one :as natural)
                     (concept :n/v :the app.n/v :as natural)
                     (concept :h/i :the demo.h/i :as natural)
                     (concept :h/j :the demo.h/j :as natural)
                     (concept :h/r :the demo.h/r :as natural)
                     (rule (deduce (?a :h/i{many} ?x)) (?a :n/{weight} ?x) (?a :n/v* (option ?y)))
                     (rule (deduce (?a :h/j* ?x)) (?a :n/w* ?x))
                     (rule (deduce (?a :h/r* ?x)) {recursion})
                     (rule (deduce (?a :h/r* ?x)) {base})"
                ));
            }
        }
    }
    for program in programs {
        let many = if program.contains("(rule (deduce (?a :h/i* ") {
            "*"
        } else {
            ""
        };
        let mut replica = Replica::open(&program).await?;
        let mut model = Model::default();
        let reached = "(?x :h/r* ?v)";
        // Plain selects over the derived relation, in either order, kept.
        let paired = orders(&[&format!("(?x :h/i{many} ?i)"), "(?x :n/w* ?w)"])
            .into_iter()
            .map(|premises| asking(&premises));
        let mut kept = Vec::new();
        for select in paired {
            let standing = replica.keep(&select).await?;
            kept.push((select, standing, Vec::new()));
        }
        // Entities `:h/i` is written of, and ones it is derived of, among
        // each other: enough of both that the reads are merged.
        for (written, weighed) in [(4..5, 2..3), (10..40, 0..0), (0..0, 40..70), (70..80, 5..9)] {
            let mut text = String::new();
            for of in written {
                text += &format!("(assert (n:{of} :h/i{many} 3))");
            }
            for of in weighed {
                model.weights.insert(of, of);
                text += &format!("(assert (n:{of} :n/w* {of}))");
                if many.is_empty() {
                    // `:h/i` of one value is derived from `:n/one`.
                    text += &format!("(assert (n:{of} :n/one {of}))");
                }
            }
            replica.write(&text).await?;
            let expected = model.reached();
            assert_eq!(replica.rows(reached).await?, expected, "anew: {program}");
            for (select, standing, held) in &mut kept {
                let rows = replica.rows(select).await?;
                let mut entities: Vec<String> = rows
                    .iter()
                    .filter_map(|row| row.trim_start_matches(['(', '[']).split(' ').next())
                    .map(str::to_string)
                    .collect();
                entities.sort();
                assert_eq!(entities, model.paired(), "{select}: {program}");
                replica.poll(standing, held).await?;
                assert_eq!(*held, rows, "live: {select}: {program}");
            }
        }
    }
    Ok(())
}

/// The entries of a collection that is written, not derived, joined on
/// their subject: they are read key by key, so which subjects a merge
/// passed over hung on the keys others hold.
#[dialog_common::test]
async fn it_answers_the_entries_of_a_collection_whatever_keys_others_hold() -> Result<()> {
    for keys in [["b", "a"], ["a", "b"]] {
        let [mine, other] = keys;
        let replica = Replica::open(&format!(
            r#"(concept :a/k :the xyz.ka :as {{text text}})
               (concept :a/b :the xyz.q/b :as text)
               (concept :a/o :the xyz.q/o :as text)
               (assert (x:2 :a/k* {{"{mine}" "t"}}))
               (assert (x:3 :a/k* {{"{other}" "t"}}))
               (assert (x:2 :a/b* "t"))
               (assert (x:2 :a/o "t"))"#
        ))
        .await?;
        for (relation, value) in [("b*", "?v"), ("b*", "?w"), ("o", "?v"), ("o", "?w")] {
            for premises in orders(&[&format!("(?x :a/{relation} {value})"), "(?x :a/k* {?k ?v})"])
            {
                let select = asking(&premises);
                let rows = replica.rows(&select).await?;
                assert_eq!(rows.len(), 1, "{keys:?} {select}: {rows:?}");
                assert!(rows[0].contains("x:2"), "{keys:?} {select}: {rows:?}");
                let mut kept = replica.keep(&select).await?;
                let mut held = Vec::new();
                replica.poll(&mut kept, &mut held).await?;
                assert_eq!(held, rows, "live: {keys:?} {select}");
            }
        }
    }
    Ok(())
}
