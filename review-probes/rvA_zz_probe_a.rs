//! Throwaway review probes for feat/m1-legacy-removal (needs, sets).
#![allow(deprecated)]

use anyhow::{Result, bail};
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;
use dialog_notation::view::mount::Mount;
use dialog_notation::{Analyzer, Step, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

const SCORES: &str = r#"
(claim (:board/name text) :app.board/name)
(claim (:board/score* integer) :app.board/score)
(assert (b:1 :board/name "Home"))
(assert (b:2 :board/name "Away"))
(assert (b:3 :board/name "Solo"))
(assert (b:1 :board/score* 1))
(assert (b:1 :board/score* 3))
(assert (b:3 :board/score* 5))"#;

struct Replica<E> {
    operator: E,
    branch: Branch,
    analyzer: Analyzer,
}

impl<E: Writer> Replica<E> {
    fn new(operator: E, branch: Branch) -> Result<Self> {
        Ok(Replica {
            operator,
            branch,
            analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
        })
    }

    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = check(&mut self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("REFUSED {text}: {}", refused.message);
        }
        apply(&self.branch, &checked, &self.operator).await?;
        Ok(())
    }

    async fn try_write(&mut self, text: &str) -> String {
        match self.write(text).await {
            Ok(()) => "accepted".into(),
            Err(e) => format!("{e:#}"),
        }
    }

    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let mut analyzer = self.analyzer.clone();
        let checked = check(&mut analyzer, select);
        if let Some(refused) = checked.refusals().next() {
            bail!("REFUSED {select}: {}", refused.message);
        }
        let answers = dialog_notation::apply::answer(&self.branch, &checked, &self.operator).await;
        let mut rows = Vec::new();
        for form in answers.forms {
            for l in &form.left_out {
                rows.push(format!("LEFT-OUT {l:?}"));
            }
            match form.answered {
                Ok(a) => rows.extend(a.iter().map(ToString::to_string)),
                Err(e) => rows.push(format!("ERROR {e:?}")),
            }
        }
        rows.sort();
        Ok(rows)
    }

    async fn show(&self, select: &str) {
        match self.rows(select).await {
            Ok(rows) => eprintln!("PROBE {select}\n   => {rows:#?}"),
            Err(e) => eprintln!("PROBE {select}\n   => Err {e:#}"),
        }
    }
}

type Volatile =
    dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>;

async fn pull(to: &Replica<Volatile>, from: &Replica<Volatile>) -> Result<()> {
    to.branch.set_upstream(&from.branch).perform(&to.operator).await?;
    to.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&to.operator)
        .await?;
    Ok(())
}

async fn two() -> Result<(Replica<Volatile>, Replica<Volatile>)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let here = repo.branch("here").open().perform(&operator).await?;
    let there = repo.branch("there").open().perform(&operator).await?;
    Ok((Replica::new(operator.clone(), here)?, Replica::new(operator, there)?))
}

/// PA1: the fold rule exists but is set aside by a cycle (quarantine);
/// the definition needing it is not set aside for Needs. What does it answer?
#[dialog_common::test]
async fn pa1_fold_rule_quarantined_by_a_cycle() -> Result<()> {
    for order in [std::env::var("PA1").unwrap_or("definition-first".into())] {
        let order = order.as_str();
        eprintln!("=== PA1 {order}");
        let (mut here, mut there) = two().await?;
        let full = "(claim (:p/full {:n any}) :app.p/full)
(concept (?b :p/full {:n ?n}) (?b :board/name _) (?b :board/score* (count ?n)))";
        let deduce = "(deduce (?b :board/score* 9) (?b :board/name _) (unless (?b :p/full _)))";
        here.write(SCORES).await?;
        if order == "definition-first" {
            here.write(full).await?;
            pull(&there, &here).await?;
            // there's analyzer never read the definition, only the claim
            let r = there
                .try_write(&format!(
                    "(claim (:board/name text) :app.board/name)
(claim (:board/score* integer) :app.board/score)
(claim (:p/full {{:n any}}) :app.p/full)
{deduce}"
                ))
                .await;
            eprintln!("there writes the deduce: {r}");
        } else {
            here.write("(claim (:p/full {:n any}) :app.p/full)").await?;
            let r = here.try_write(deduce).await;
            eprintln!("here writes the deduce: {r}");
            pull(&there, &here).await?;
            // a second writer stores the definition after
            let r = there
                .try_write(&format!(
                    "(claim (:board/name text) :app.board/name)
(claim (:board/score* integer) :app.board/score)
{full}"
                ))
                .await;
            eprintln!("there writes the definition: {r}");
        }
        there.show("(select (?b :p/full ?v))").await;
        there.show("(select (?b :board/score* ?s))").await;
        there.show("(select (?b :board/name ?m))").await;
        there
            .show("(select (dialog.rule/quarantined of: ?r is: ?v))")
            .await;
        there.show("(select (dialog.rule/error of: ?r is: ?v))").await;
    }
    Ok(())
}

/// PA1 without a fold: the same peer cycle through a fact read.
#[dialog_common::test]
async fn pa6_same_cycle_without_a_fold() -> Result<()> {
    let (mut here, mut there) = two().await?;
    here.write(SCORES).await?;
    here.write(
        "(claim (:p/full {:n integer}) :app.p/full)
(concept (?b :p/full {:n ?n}) (?b :board/name _) (?b :board/score* ?n))",
    )
    .await?;
    pull(&there, &here).await?;
    let r = there
        .try_write(
            "(claim (:board/name text) :app.board/name)
(claim (:board/score* integer) :app.board/score)
(claim (:p/full {:n integer}) :app.p/full)
(deduce (?b :board/score* 9) (?b :board/name _) (unless (?b :p/full _)))",
        )
        .await;
    eprintln!("=== PA6 there writes the deduce: {r}");
    there.show("(select (?b :board/name ?m))").await;
    there.show("(select (?b :p/full ?v))").await;
    Ok(())
}

/// PA7: the fold cycle in one document, through `distinct`, and the
/// same cycle without folds.
#[dialog_common::test]
async fn pa7_one_document_cycles() -> Result<()> {
    for (label, text) in [
        (
            "count via concept, one doc, no fold",
            "(claim (:p/a {:n any}) :app.p/a)
(claim (:p/b {:n any}) :app.p/b)
(concept (?b :p/a {:n ?n}) (?b :board/name _) (?b :p/b {:n ?n}))
(concept (?b :p/b {:n ?n}) (?b :board/name _) (?b :p/a {:n ?n}))",
        ),
        (
            "self fold, one doc",
            "(claim (:p/s {:n any}) :app.p/s)
(concept (?b :p/s {:n ?n}) (?b :board/name _) (?b :p/s (count ?n)))",
        ),
    ] {
        let (mut here, _) = two().await?;
        here.write(SCORES).await?;
        let r = here.try_write(text).await;
        eprintln!("=== PA7 {label}: {r}");
        here.show("(select (?b :board/name ?m))").await;
        here.show("(select (?b :p/a ?v))").await;
        here.show("(select (?b :p/s ?v))").await;
    }
    Ok(())
}

/// PA8: a set literal in another order.
#[dialog_common::test]
async fn pa8_set_order() -> Result<()> {
    let (mut here, _) = two().await?;
    here.write(SCORES).await?;
    here.write(
        "(claim (:p/body {:all any}) :app.p/body)
(concept (?b :p/body {:all ?s}) (?b :board/name _) (?b :board/score* (distinct ?s)))",
    )
    .await?;
    for s in [
        "(select (?b :p/body {:all #{1 3}}))",
        "(select (?b :p/body {:all #{3 1}}))",
        "(select (?b :p/body {:all [3 1]}))",
        "(select (?b :p/body {:all #{1}}))",
    ] {
        here.show(s).await;
    }
    Ok(())
}

/// PA2: a cycle through aggregation across two definitions, each reading
/// a fold of the other's relation.
#[dialog_common::test]
async fn pa2_cycle_of_needs() -> Result<()> {
    let a = "(claim (:p/a {:n any}) :app.p/a)
(claim (:p/b {:n any}) :app.p/b)
(concept (?b :p/a {:n ?n}) (?b :board/name _) (?b :p/b (count ?n)))";
    let b = "(concept (?b :p/b {:n ?n}) (?b :board/name _) (?b :p/a (count ?n)))";
    // one document
    {
        let (mut here, _) = two().await?;
        here.write(SCORES).await?;
        let r = here.try_write(&format!("{a}\n{b}")).await;
        eprintln!("=== PA2 one document: {r}");
        here.show("(select (?b :p/a ?v))").await;
        here.show("(select (?b :board/name ?m))").await;
    }
    // two documents, two analyzers (peer)
    {
        let (mut here, mut there) = two().await?;
        here.write(SCORES).await?;
        let r = here.try_write(a).await;
        eprintln!("=== PA2 here writes a: {r}");
        pull(&there, &here).await?;
        let r = there
            .try_write(&format!(
                "(claim (:board/name text) :app.board/name)
(claim (:p/a {{:n any}}) :app.p/a)
(claim (:p/b {{:n any}}) :app.p/b)
{b}"
            ))
            .await;
        eprintln!("=== PA2 there writes b: {r}");
        there.show("(select (?b :p/a ?v))").await;
        there.show("(select (?b :p/b ?v))").await;
        there.show("(select (?b :board/name ?m))").await;
        there
            .show("(select (dialog.rule/quarantined of: ?r is: ?v))")
            .await;
        there.show("(select (dialog.rule/error of: ?r is: ?v))").await;
    }
    Ok(())
}

/// PA3: the fold rule a peer removed arrives again by sync (not by a
/// local re-store).
#[dialog_common::test]
async fn pa3_need_arrives_later_by_sync() -> Result<()> {
    let tally = "(claim (:p/tally {:n any}) :app.p/tally)
(concept (?b :p/tally {:n ?n}) (?b :board/name _) (?b :board/score* (count ?n)))";
    let (mut here, mut there) = two().await?;
    here.write(SCORES).await?;
    here.write(tally).await?;
    let fold = check(&mut here.analyzer.clone(), tally)
        .steps()
        .iter()
        .find_map(|s| match s {
            Step::Deduce(r) if r.needs().is_empty() => Some(r.this()),
            _ => None,
        })
        .unwrap();
    pull(&there, &here).await?;
    there
        .write(
            "(claim (:board/name text) :app.board/name)
(claim (:board/score* integer) :app.board/score)
(claim (:p/tally {:n any}) :app.p/tally)",
        )
        .await?;
    there.show("(select (?b :p/tally ?v))").await;
    // peer removes the fold rule's facts on here
    {
        use dialog_notation::store::Read as _;
        use dialog_query::Term;
        let query = dialog_query::attribute::query::all::AttributeQueryAll::new(
            Term::var("the"),
            Term::from(fold.clone()),
            Term::var("is"),
            Term::var("cause"),
        );
        let stored = here.branch.read(query, &[], &here.operator).await?;
        let facts: Vec<_> = stored
            .rows
            .into_iter()
            .filter(|c| c.the().to_string().starts_with("dialog.rule/"))
            .collect();
        here.branch
            .transact(|mut t| {
                let facts = facts.clone();
                async move {
                    for c in facts {
                        t = t.retract(dialog_query::AttributeStatement {
                            the: c.the.clone(),
                            of: c.of.clone(),
                            is: c.is.clone(),
                            cardinality: Some(dialog_query::Cardinality::Many),
                        });
                    }
                    Ok::<_, anyhow::Error>(t)
                }
            })
            .perform(&here.operator)
            .await?;
        here.branch.refresh(&here.operator).await?;
    }
    pull(&there, &here).await?;
    eprintln!("=== PA3 after the peer removed the fold rule");
    there.show("(select (?b :p/tally ?v))").await;
    // here (the peer) stores the definition again; there only pulls.
    here.write(tally).await?;
    pull(&there, &here).await?;
    eprintln!("=== PA3 after the peer stored it again and there pulled");
    there.show("(select (?b :p/tally ?v))").await;
    there.show("(select (dialog.rule/error of: ?r is: ?v))").await;
    Ok(())
}

/// PA4: can an induce read a fold?
#[dialog_common::test]
async fn pa4_induce_reads_a_fold() -> Result<()> {
    let (mut here, _) = two().await?;
    here.write(SCORES).await?;
    here.write("(claim (:p/c natural) :app.p/c)").await?;
    for text in [
        "(induce {:when #{(?b :board/name _) (?b :board/score* (count ?n))} :assert #{(?b :p/c ?n)}})",
        "(deduce {:when #{(?b :board/name _) (?b :board/score* (count ?n))} :assert #{(?b :p/c ?n)}})",
        "(assert (?b :p/c ?n) (?b :board/name _) (?b :board/score* (count ?n)))",
    ] {
        let r = here.try_write(text).await;
        eprintln!("=== PA4 {text}\n   => {r}");
    }
    here.show("(select (?b :p/c ?n))").await;
    Ok(())
}

/// PA5: where is a premise's distinct (and a head's) said as a set, and
/// where as a list?
#[dialog_common::test]
async fn pa5_sets_everywhere() -> Result<()> {
    let (mut here, mut there) = two().await?;
    here.write(SCORES).await?;
    here.write(
        "(claim (:p/body {:all any}) :app.p/body)
(concept (?b :p/body {:all ?s}) (?b :board/name _) (?b :board/score* (distinct ?s)))
(claim (:p/again {:all any}) :app.p/again)
(concept (?b :p/again {:all ?a}) (?b :p/body {:all ?a}))
(claim (:p/copy any) :app.p/copy)
(deduce (?b :p/copy ?a) (?b :p/body {:all ?a}))
(claim (:p/page {:html any}) :app.p/page)
(view (?b :p/page {:html ?h}) (?b :board/name ?m) (?b :board/score* (distinct ?s)) (?h = [:p ?m \" \" ?s]))",
    )
    .await?;
    eprintln!("=== PA5 same replica");
    for s in [
        "(select (?b :p/body ?v))",
        "(select (?b :p/again ?v))",
        "(select (?b :p/copy ?v))",
        "(select (?b :p/body {:all #{1 3}}))",
        "(select (?b :p/body {:all [1 3]}))",
        "(select (?b :p/body {:all #{}}))",
        "(select (?b :p/body {:all []}))",
        "(select (?b :p/body {:all ?a}) (?a = #{1 3}))",
        "(select (?b :p/body {:all ?a}) (?a = [1 3]))",
        "(select (?b :p/body {:all ?a}) (?a = #{3 1}))",
        "(select (?b :p/body {:all ?a}) (?a = [3 1]))",
        "(select (?b :p/page ?v))",
    ] {
        here.show(s).await;
    }
    // the view, subscribed
    {
        let sub = check(&mut here.analyzer.clone(), "(select (b:1 :p/page {:html ?h}))")
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Subscribed(s) => Some((**s).clone()),
                _ => None,
            });
        match sub {
            None => eprintln!("PA5 view: not a subscription"),
            Some(subscription) => {
                let stack = here.branch.stack().perform(&here.operator).await?;
                let mut leveled = Live::over(stack).watch(&subscription)?;
                let mut mount = Mount::new(leveled.chains().to_vec())?;
                let mut host = subscription.shaped.host();
                let frame = leveled.poll(&here.operator).await?;
                let edits = mount.apply(frame)?;
                host.apply(&edits)?;
                eprintln!(
                    "PA5 view b:1 page value: {:?}",
                    host.value().map(|v| v.to_string())
                );
            }
        }
    }
    // a replica whose analyzer never read the definition
    pull(&there, &here).await?;
    there
        .write("(claim (:board/name text) :app.board/name)\n(claim (:p/body {:all any}) :app.p/body)")
        .await?;
    eprintln!("=== PA5 other analyzer (claims only)");
    for s in [
        "(select (?b :p/body ?v))",
        "(select (?b :p/body {:all #{}}))",
        "(select (?b :p/body {:all []}))",
    ] {
        there.show(s).await;
    }
    Ok(())
}
