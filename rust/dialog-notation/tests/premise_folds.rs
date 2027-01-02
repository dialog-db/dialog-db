//! An aggregator among the premises, `(?b :board/score* ?each)
//! (?n = (count ?each))`
//! (`design/notation-integration.md`, "Electors and aggregators";
//! `dialog_notation::phase::fold`): what a fold answers does not depend
//! on which other forms read it, on another replica's claims, or on a
//! rule a peer removed.
//!
//! Each case runs on the volatile provider and, natively, on the
//! filesystem one (`.claude/rules/authority-tests.md`); in the browser a
//! peer is kept in IndexedDB, and the volatile case covers the web.

use anyhow::{Context, Result, bail};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::{Analyzer, Checked, Error, Step, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Boards: two with a name, b:1 with two scores, b:2 with none, b:3
/// with one.
const SCORES: &str = r#"
(concept :board/name :the app.board/name :as text)
(concept :board/score :the app.board/score :as integer)
(assert (b:1 :board/name "Home"))
(assert (b:2 :board/name "Away"))
(assert (b:3 :board/name "Solo"))
(assert (b:1 :board/score* 1))
(assert (b:1 :board/score* 3))
(assert (b:3 :board/score* 5))"#;

/// A branch, the operator it is applied through, and the analyzer of
/// what was written to it.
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

    /// `text` checked and applied: the rows each form answers, a list a
    /// form, each sorted.
    async fn write(&mut self, text: &str) -> Result<Vec<Vec<String>>> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let applied = apply(&mut self.analyzer, &self.branch, &checked, &self.operator).await?;
        let mut forms = Vec::new();
        for form in applied.answers.forms {
            let mut rows: Vec<String> = form.answered?.iter().map(ToString::to_string).collect();
            rows.sort();
            forms.push(rows);
        }
        Ok(forms)
    }

    /// The rows `select` answers, sorted; nothing of it is kept.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let mut analyzer = self.analyzer.clone();
        let checked = check(&analyzer, select);
        if let Some(refused) = checked.refusals().next() {
            bail!("{select}: {}", refused.message);
        }
        let applied = apply(&mut analyzer, &self.branch, &checked, &self.operator).await?;
        let mut rows = Vec::new();
        for form in applied.answers.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }
}

/// What pulls one branch into another: a peer of either provider.
trait Pulls {
    /// `branch` pulls `from`.
    async fn pulls(&self, branch: &Branch, from: &Branch) -> Result<()>;
}

macro_rules! pulls {
    ($operator:ty) => {
        impl Pulls for $operator {
            async fn pulls(&self, branch: &Branch, from: &Branch) -> Result<()> {
                branch.set_upstream(from).perform(self).await?;
                branch
                    .pull(dialog_repository::Download::MinimalRanges)
                    .perform(self)
                    .await?;
                Ok(())
            }
        }
    };
}

pulls!(dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>);
#[cfg(not(target_arch = "wasm32"))]
pulls!(dialog_peer::Peer<dialog_storage::provider::storage::NativeSpace, dialog_peer::Session>);

impl<E: Writer + Pulls> Replica<E> {
    /// This replica pulls `from`.
    async fn pull(&self, from: &Replica<E>) -> Result<()> {
        self.operator.pulls(&self.branch, &from.branch).await
    }
}

/// The rules a branch reports it does not evaluate, each with why.
const ERRORS: &str =
    "(concept :rule/error :the dialog.rule/error :as text) (select (?r :rule/error* ?v))";

/// The counts each board's tally answers, as `b:N n` text.
const TALLIES: [&str; 3] = [
    "(b:1 :p/tally {:n 2})",
    "(b:2 :p/tally {:n 0})",
    "(b:3 :p/tally {:n 1})",
];

/// A fold two forms of one document read is given to each (C31 item 1).
/// A select laying the fold and a concept storing it, in either order:
/// the select answers its boards and the concept every board's count;
/// two selects of one fold each answer. A later document reading the
/// fold the concept stored answers as well.
async fn shares_a_fold_between_forms<E: Writer>(operator: E, branch: Branch) -> Result<()> {
    let mut replica = Replica::new(operator, branch)?;
    replica
        .write(&format!(
            "{SCORES}\n(concept :p/tally :the app.p/tally :as {{:n any}})\n\
             (concept :p/again :the app.p/again :as {{:n any}})"
        ))
        .await?;
    let select = "(select {:b ?b :m ?m} (?b :board/name ?m) (?b :board/score* ?each) (?n = (count ?each)) (?n > 1))";
    let busy = ["{:b b:1 :m \"Home\"}"];
    // Two selects of one fold, while nothing stores it.
    let answers = replica
        .write(&format!(
            "{select}\n(select [?b ?m] (?b :board/name ?m) (?b :board/score* ?each) (?n = (count ?each)) (?n = 0))"
        ))
        .await?;
    assert_eq!(
        answers,
        [busy.to_vec(), vec!["[b:2 \"Away\"]"]],
        "each select is laid the fold"
    );
    let tally = "(rule (deduce (?b :p/tally {:n ?n})) (?b :board/name _) (?b :board/score* ?each) (?n = (count ?each)) (?n >= 0))";
    // The select first, then the concept.
    let answers = replica.write(&format!("{select}\n{tally}")).await?;
    assert_eq!(answers, [busy.to_vec()], "the select answers");
    assert_eq!(
        replica.rows("(select (?b :p/tally ?v))").await?,
        TALLIES,
        "the concept the select's fold was laid beside is stored with it"
    );
    // The concept first, then the select.
    let again = "(rule (deduce (?b :p/again {:n ?n})) (?b :board/name _) (?b :board/score* ?each) (?n = (count ?each)))";
    let answers = replica.write(&format!("{again}\n{select}")).await?;
    assert_eq!(answers, [busy.to_vec()], "the select answers");
    assert_eq!(
        replica.rows("(select (?b :p/again ?v))").await?,
        TALLIES.map(|row| row.replace("tally", "again")),
    );
    Ok(())
}

#[dialog_common::test]
async fn it_shares_a_fold_between_forms_on_a_volatile_branch() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    shares_a_fold_between_forms(operator, branch).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_shares_a_fold_between_forms_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    shares_a_fold_between_forms(operator, branch).await
}

/// What a document's steps make of a fold two forms read, checked
/// whole and form by form alike: the select lays the fold's rule over its
/// read, and the concept's rule holds it, in either order; two selects
/// each lay it.
#[dialog_common::test]
fn it_gives_each_form_reading_a_fold_its_rule() -> Result<()> {
    let select = "(select {:b ?b :m ?m} (?b :board/name ?m) (?b :board/score* ?each) (?n = (count ?each)) (?n > 1))";
    let tally = "(concept :p/tally :the app.p/tally :as {:n any})\n\
                 (rule (deduce (?b :p/tally {:n ?n})) (?b :board/name _) (?b :board/score* ?each) (?n = (count ?each)) (?n >= 0))";
    // Each query's laid rules, and the rules stored, by entity.
    let made = |checked: &Checked| {
        let mut laid = Vec::new();
        let mut stored = Vec::new();
        for step in checked.steps() {
            match step {
                Step::Query(query) => laid.push(query.laid.len()),
                Step::Deduce(rule) => stored.push(rule.this()),
                _ => {}
            }
        }
        (laid, stored)
    };
    for whole in [true, false] {
        let checking = |text: &str| -> Result<Checked> {
            let analyzer = Analyzer::new()?;
            let checked = match whole {
                true => check(&analyzer, text),
                false => check_forms(&analyzer, text),
            };
            if let Some(refused) = checked.refusals().next() {
                bail!("{text}: {}", refused.message);
            }
            Ok(checked)
        };
        for text in [
            format!("{SCORES}\n{select}\n{tally}"),
            format!("{SCORES}\n{tally}\n{select}"),
        ] {
            let (laid, stored) = made(&checking(&text)?);
            assert_eq!(laid, [1], "{text}: the select lays the fold");
            let mut once = stored.clone();
            once.dedup();
            once.sort();
            assert_eq!(stored.len(), 1, "{text}: the concept's rule, and no fold's");
            assert_eq!(once.len(), 1, "{text}");
        }
        let (laid, stored) = made(&checking(&format!(
            "{SCORES}\n{select}\n(select [?b ?m] (?b :board/name ?m) (?b :board/score* ?each) (?n = (count ?each)) (?n = 0))"
        ))?);
        assert_eq!(laid, [1, 1], "each select lays the fold");
        assert!(stored.is_empty(), "a select stores nothing");
    }
    Ok(())
}

/// Two replicas claiming one written name, `:board/score*`, for two
/// attributes fold two relations (C31 item 2): each stores a concept
/// counting `:board/score*`, and after each pulls the other every answer
/// is as it was before, the concepts' and a select's alike.
async fn keeps_folds_of_two_claims_apart<E: Writer + Pulls + Clone>(
    operator: E,
    here: Branch,
    there: Branch,
) -> Result<()> {
    const NAMES: &str = r#"
(concept :board/name :the app.board/name :as text)
(assert (b:1 :board/name "Home"))
(assert (b:2 :board/name "Away"))
(assert (b:3 :board/name "Solo"))"#;
    let mut here = Replica::new(operator.clone(), here)?;
    let mut there = Replica::new(operator, there)?;
    here.write(&format!(
        "{SCORES}
(concept :p/tally :the app.p/tally :as {{:n any}})
(rule (deduce (?b :p/tally {{:n ?n}})) (?b :board/name _) (?b :board/score* ?each) (?n = (count ?each)))"
    ))
    .await?;
    there
        .write(&format!(
            "{NAMES}
(concept :board/score :the app.other/points :as integer)
(assert (b:1 :board/score* 10))
(assert (b:2 :board/score* 20))
(assert (b:2 :board/score* 21))
(assert (b:2 :board/score* 22))
(concept :p/pts :the app.p/pts :as {{:n any}})
(rule (deduce (?b :p/pts {{:n ?n}})) (?b :board/name _) (?b :board/score* ?each) (?n = (count ?each)))"
        ))
        .await?;
    let ones = "(select {:b ?b :m ?m} (?b :board/name ?m) (?b :board/score* ?each) (?n = (count ?each)) (?n = 1))";
    async fn answers<E: Writer>(
        replica: &Replica<E>,
        concept: &str,
        ones: &str,
    ) -> Result<(Vec<String>, Vec<String>)> {
        Ok((
            replica
                .rows(&format!("(select (?b :p/{concept} ?v))"))
                .await?,
            replica.rows(ones).await?,
        ))
    }
    let before = (
        answers(&here, "tally", ones).await?,
        answers(&there, "pts", ones).await?,
    );
    assert_eq!(before.0.0, TALLIES);
    assert_eq!(
        before.1.0,
        [
            "(b:1 :p/pts {:n 1})",
            "(b:2 :p/pts {:n 3})",
            "(b:3 :p/pts {:n 0})"
        ]
    );
    there.pull(&here).await?;
    here.pull(&there).await?;
    let after = (
        answers(&here, "tally", ones).await?,
        answers(&there, "pts", ones).await?,
    );
    assert_eq!(after, before, "each replica answers as before the pulls");
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_folds_of_two_claims_apart_on_a_volatile_branch() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let here = repo.branch("here").open().perform(&operator).await?;
    let there = repo.branch("there").open().perform(&operator).await?;
    keeps_folds_of_two_claims_apart(operator, here, there).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_folds_of_two_claims_apart_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, mut branches) =
        support::filesystem::branches(root.path(), &["here", "there"]).await?;
    let (Some(there), Some(here)) = (branches.pop(), branches.pop()) else {
        bail!("two branches");
    };
    keeps_folds_of_two_claims_apart(operator, here, there).await
}

/// The query `select` compiles to, to keep standing.
fn kept(analyzer: &Analyzer, select: &str) -> Result<dialog_notation::Query> {
    check(analyzer, select)
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(query) => Some((**query).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("{select} asks"))
}

/// The rows a standing select answers as of its last poll that moved,
/// sorted.
async fn polled<E: dialog_notation::live::Reader>(
    standing: &mut dialog_notation::live::Standing,
    operator: &E,
    answered: &mut Vec<String>,
) -> Result<Vec<String>> {
    if let Some(rows) = standing.poll(operator).await? {
        *answered = rows.iter().map(ToString::to_string).collect();
        answered.sort();
    }
    Ok(answered.clone())
}

/// What `store` says it left out of `select`, and the rows it answers.
async fn left_out_of<S, E>(
    store: &S,
    analyzer: &Analyzer,
    operator: &E,
    select: &str,
) -> Result<(Vec<String>, Vec<dialog_notation::LeftOut>)>
where
    S: dialog_notation::store::Read<E> + dialog_common::ConditionalSync,
    for<'a> &'a S: Into<dialog_notation::live::Live>,
    E: dialog_notation::live::Reader,
{
    let checked = check(analyzer, select);
    let answers = dialog_notation::apply::answer(store, &checked, operator).await;
    let mut rows = Vec::new();
    let mut left = Vec::new();
    for form in answers.forms {
        rows.extend(form.answered?.iter().map(ToString::to_string));
        left.extend(form.left_out);
    }
    rows.sort();
    Ok((rows, left))
}

/// Every fact `rule` is stored as, retracted through a transaction of
/// the branch as a peer's data arrives, with no check of the notation's.
async fn retracted_as_a_peer<E: Writer>(
    branch: &Branch,
    operator: &E,
    rule: &dialog_corpus::Entity,
) -> Result<()> {
    use dialog_notation::store::Read as _;
    use dialog_query::Term;
    let query = dialog_query::attribute::query::all::AttributeQueryAll::new(
        Term::var("the"),
        Term::from(rule.clone()),
        Term::var("is"),
        Term::var("cause"),
    );
    let stored = branch.read(query, &[], operator).await?;
    let facts: Vec<_> = stored
        .rows
        .into_iter()
        .filter(|claim| claim.the().to_string().starts_with("dialog.rule/"))
        .collect();
    branch
        .transact(|mut transaction| {
            let facts = facts.clone();
            async move {
                // Retracted as the engine's own: no application writes a
                // rule's storage (R39).
                for claim in facts {
                    transaction = transaction.retract(dialog_query::rule::statement::RuleFact {
                        the: claim.the.clone().into(),
                        of: claim.of.clone(),
                        is: claim.is.clone(),
                    });
                }
                Ok::<_, anyhow::Error>(transaction)
            }
        })
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// A view is given the rules of the folds it reads however the document
/// holding it is written: with a select of it, which compiles before the
/// view's rules are known, and after another form that reads the same
/// fold, whose rule the document installs once. What it is given is what
/// it lays while it is watched, as the test above shows.
#[dialog_common::test]
async fn it_gives_a_view_its_folds_beside_a_select_or_another_reader() -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let scores = check(&analyzer, SCORES);
    analyzer.applied(&scores);
    anyhow::ensure!(scores.refusals().next().is_none(), "the scores check");
    let view = "(concept :p/page :the app.p/page :as {:html any})
(view/html (?b :p/page ?h) (?b :board/name ?m) (?b :board/score* ?each) (?n = (count ?each))
  (?n >= 0) (?h = [:p ?m \" \" ?n]))";
    let tally = "(concept :p/tally :the app.p/tally :as {:n any})
(rule (deduce (?b :p/tally {:n ?n})) (?b :board/name _) (?b :board/score* ?each) (?n = (count ?each)) (?n >= 0))";
    for text in [
        format!("{view}\n(select (?b :p/page ?v))"),
        format!("{tally}\n{view}"),
    ] {
        let checked = check(&analyzer, &text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let laid: Vec<_> = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Shaped(shaped) => Some(&shaped.laid),
                Step::Subscribed(subscription) => Some(&subscription.shaped.laid),
                _ => None,
            })
            .collect();
        assert!(!laid.is_empty(), "{text}: a view");
        for rules in laid {
            assert!(
                rules
                    .iter()
                    .any(|laid| concludes(laid).starts_with("dialog.n.f.")),
                "{text}: the fold's rule is laid, of {rules:?}"
            );
        }
    }
    Ok(())
}

/// A page that places a view whose premise counts shows what the view does
/// alone, however deep it is placed, on the replica that wrote both and on one
/// that pulled them.
#[dialog_common::test]
async fn it_counts_in_a_view_that_another_places() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let here = repo.branch("here").open().perform(&operator).await?;
    let there = repo.branch("there").open().perform(&operator).await?;
    let views = "(concept :p/card :the app.p/card :as {:html any})
(concept :p/hall :the app.p/hall :as {:html any})
(concept :p/house :the app.p/house :as {:html any})
(view/html (?b :p/card [:p ?m \" \" ?n]) (?b :board/name ?m) (?b :board/score* ?each) (?n = (count ?each)))
(view/html (p:1 :p/hall [:div ... {?m ?c}]) (?b :p/card {:html ?c}) (?b :board/name ?m))
(view/html (p:2 :p/house [:main ?h]) (p:1 :p/hall {:html ?h}))";
    let mut here = Replica::new(operator.clone(), here)?;
    here.write(SCORES).await?;
    here.write(views).await?;
    let hall = "[:div [:p \"Away\" \" \" 0] [:p \"Home\" \" \" 2] [:p \"Solo\" \" \" 1]]";
    let shown = [
        (
            "(select (p:1 :p/hall ?v))",
            format!("(p:1 :p/hall {{:html {hall}}})"),
        ),
        (
            "(select (p:2 :p/house ?v))",
            format!("(p:2 :p/house {{:html [:main {hall}]}})"),
        ),
    ];
    for (select, wanted) in &shown {
        assert_eq!(here.rows(select).await?, [wanted.as_str()], "written here");
    }
    let mut there = Replica::new(operator.clone(), there)?;
    there.pull(&here).await?;
    there
        .write("(concept :p/hall :the app.p/hall :as {:html any}) (concept :p/house :the app.p/house :as {:html any})")
        .await?;
    for (select, wanted) in &shown {
        assert_eq!(there.rows(select).await?, [wanted.as_str()], "pulled");
    }
    Ok(())
}

/// A rule that counts holds its count: it is stored as the one rule, so a peer
/// that takes it away takes the count with it and leaves nothing behind, in a
/// standing select too, and one that stores it again brings both back.
async fn keeps_a_count_with_its_rule<E: Writer + Pulls + Clone>(
    operator: E,
    here: Branch,
    there: Branch,
) -> Result<()> {
    let tally = "(concept :p/tally :the app.p/tally :as {:n any})
(rule (deduce (?b :p/tally {:n ?n})) (?b :board/name _) (?b :board/score* ?each) (?n = (count ?each)) (?n >= 0))";
    let mut here = Replica::new(operator.clone(), here)?;
    here.write(SCORES).await?;
    let stored = rules_of(&here.analyzer, tally)?;
    let [rule] = stored.as_slice() else {
        bail!("one rule: {stored:?}");
    };
    assert_eq!(concludes(rule), "app.p/tally");
    assert!(rule.needs().is_empty(), "it needs no other");
    here.write(tally).await?;
    let mut there = Replica::new(operator, there)?;
    there.pull(&here).await?;
    there
        .write(
            "(concept :board/name :the app.board/name :as text)\n\
             (concept :board/score :the app.board/score :as integer)\n\
             (concept :p/tally :the app.p/tally :as {:n any})",
        )
        .await?;
    let select = "(select (?b :p/tally ?v))";
    let live: dialog_notation::live::Live = (&there.branch).into();
    let mut standing = live.standing(kept(&there.analyzer, select)?)?;
    let mut answered = Vec::new();
    for held in [true, false, true] {
        let expected: &[&str] = if held { &TALLIES } else { &[] };
        let (rows, left) =
            left_out_of(&there.branch, &there.analyzer, &there.operator, select).await?;
        assert_eq!(rows, expected);
        assert!(left.is_empty(), "{left:?}");
        let polled = polled(&mut standing, &there.operator, &mut answered).await?;
        assert_eq!(polled, expected);
        assert_eq!(there.rows(ERRORS).await?, Vec::<String>::new());
        match held {
            true => retracted_as_a_peer(&here.branch, &here.operator, &rule.this()).await?,
            false => drop(here.write(tally).await?),
        }
        there.pull(&here).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_count_with_its_rule_on_a_volatile_branch() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let here = repo.branch("here").open().perform(&operator).await?;
    let there = repo.branch("there").open().perform(&operator).await?;
    keeps_a_count_with_its_rule(operator, here, there).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_count_with_its_rule_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, mut branches) =
        support::filesystem::branches(root.path(), &["here", "there"]).await?;
    let (Some(there), Some(here)) = (branches.pop(), branches.pop()) else {
        bail!("two branches");
    };
    keeps_a_count_with_its_rule(operator, here, there).await
}

/// A count joined with a number read as another type joins where the two are
/// one number (#1440): read so in a select, a concept, or through an
/// equality, `(?n = ?l)`, an integer as a natural.
async fn joins_a_count_with_a_number_of_any_type<E: Writer>(
    operator: E,
    branch: Branch,
) -> Result<()> {
    let mut replica = Replica::new(operator, branch)?;
    replica
        .write(&format!(
            "{SCORES}
(concept :board/limit :the app.board/limit :as integer)
(concept :board/cap :the app.board/cap :as natural)
(concept :p/full :the app.p/full :as {{:n integer}})
(concept :p/capped :the app.p/capped :as {{:n natural}})
(assert (b:1 :board/limit 2))
(assert (b:1 :board/cap 2))"
        ))
        .await?;
    for premises in [
        "(?b :board/limit ?n) (?b :board/score* ?each) (?n = (count ?each))",
        "(?b :board/limit ?l) (?b :board/score* ?each) (?n = (count ?each)) (?n = ?l)",
    ] {
        assert_eq!(
            replica
                .rows(&format!("(select [?b ?m] (?b :board/name ?m) {premises})"))
                .await?,
            ["[b:1 \"Home\"]"],
            "{premises}"
        );
    }
    replica
        .write("(rule (deduce (?b :p/full {:n ?n})) (?b :board/limit ?n) (?b :board/score* ?each) (?n = (count ?each)))")
        .await?;
    assert_eq!(
        replica.rows("(select (?b :p/full ?v))").await?,
        ["(b:1 :p/full {:n 2})"]
    );
    assert_eq!(
        replica
            .rows("(select {:b ?b :m ?m} (?b :board/name ?m) (?b :board/cap ?n) (?b :board/score* ?each) (?n = (count ?each)))")
            .await?,
        ["{:b b:1 :m \"Home\"}"]
    );
    replica
        .write("(rule (deduce (?b :p/capped {:n ?n})) (?b :board/cap ?n) (?b :board/score* ?each) (?n = (count ?each)))")
        .await?;
    assert_eq!(
        replica.rows("(select (?b :p/capped ?v))").await?,
        ["(b:1 :p/capped {:n 2})"]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_joins_a_count_with_a_number_of_any_type_on_a_volatile_branch() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    joins_a_count_with_a_number_of_any_type(operator, branch).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_joins_a_count_with_a_number_of_any_type_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    joins_a_count_with_a_number_of_any_type(operator, branch).await
}

/// A fold reads what it reads whatever else binds its subject (C31
/// items 5 and 6): two folds on one subject and nothing else, a fold
/// beside a formula that only tests the subject, an author's variables
/// named `?held` and `?none`, a premised write, a record's member, and a
/// select reporting a fold before what binds its subject, which answers
/// as the swapped order does, the empty group included, and a constant
/// subject alone, whose group is `0`.
async fn folds_what_a_premise_reads_whatever_binds_it<E: Writer>(
    operator: E,
    branch: Branch,
) -> Result<()> {
    let mut replica = Replica::new(operator, branch)?;
    replica
        .write(&format!(
            "{SCORES}
(concept :board/pick :the app.board/pick :as {{:v integer}})
(assert (b:1 :board/pick* {{:v 4}}))
(assert (b:1 :board/pick* {{:v 6}}))
(concept :p/two :the app.p/two :as {{:n natural :s any}})
(concept :p/ne :the app.p/ne :as {{:n natural}})
(concept :p/nm1 :the app.p/nm1 :as {{:n any}})
(concept :p/nm2 :the app.p/nm2 :as {{:n any}})
(concept :p/nm3 :the app.p/nm3 :as {{:n any}})
(concept :p/flag :the app.p/flag :as text)"
        ))
        .await?;
    replica
        .write(
            "(rule (deduce (?b :p/two {:n ?n :s ?s})) (?b :board/score* _) (?b :board/score* ?each) (?n = (count ?each)) (?b :board/score* ?each2) (?s = (distinct ?each2)))
(rule (deduce (?b :p/ne {:n ?n})) (unless (?b = b:3)) (?b :board/score* _) (?b :board/score* ?each) (?n = (count ?each)))
(rule (deduce (?held :p/nm1 {:n ?n})) (?held :board/name _) (?held :board/score* ?each) (?n = (count ?each)))
(rule (deduce (?b :p/nm2 {:n ?held})) (?b :board/name _) (?b :board/score* ?each) (?held = (count ?each)))
(rule (deduce (?b :p/nm3 {:n ?none})) (?b :board/name _) (?b :board/score* ?each) (?none = (distinct ?each)))
(induce {:when   #{(?b :p/nm1 {:n ?n})
                   (?n > 1)
                   (unless (?b :p/flag _))}
         :assert #{(?b :p/flag \"big\")}})",
        )
        .await?;
    let cases: [(&str, &[&str]); 9] = [
        (
            "(select (?b :p/two ?v))",
            &[
                "(b:1 :p/two {:n 2 :s #{1 3}})",
                "(b:3 :p/two {:n 1 :s #{5}})",
            ],
        ),
        ("(select (?b :p/ne ?v))", &["(b:1 :p/ne {:n 2})"]),
        (
            "(select (?b :p/nm1 ?v))",
            &[
                "(b:1 :p/nm1 {:n 2})",
                "(b:2 :p/nm1 {:n 0})",
                "(b:3 :p/nm1 {:n 1})",
            ],
        ),
        (
            "(select (?b :p/nm2 ?v))",
            &[
                "(b:1 :p/nm2 {:n 2})",
                "(b:2 :p/nm2 {:n 0})",
                "(b:3 :p/nm2 {:n 1})",
            ],
        ),
        (
            "(select (?b :p/nm3 ?v))",
            &[
                "(b:1 :p/nm3 {:n #{1 3}})",
                "(b:2 :p/nm3 {:n #{}})",
                "(b:3 :p/nm3 {:n #{5}})",
            ],
        ),
        ("(select (?b :p/flag ?v))", &["(b:1 :p/flag \"big\")"]),
        (
            "(select {:b ?b :m ?m} (?b :board/name ?m) (?b :board/pick* {:v ?each}) (?n = (count ?each)) (?n = 2))",
            &["{:b b:1 :m \"Home\"}"],
        ),
        (
            "(select {:b ?b :n (count ?n)} (?b :board/score* ?n) (?b :board/name ?m))",
            &["{:b b:1 :n 2}", "{:b b:2 :n 0}", "{:b b:3 :n 1}"],
        ),
        (
            "(select {:n ?n} (b:2 :board/score* ?each) (?n = (count ?each)))",
            &["{:n 0}"],
        ),
    ];
    for (select, expected) in cases {
        assert_eq!(replica.rows(select).await?, expected, "{select}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_folds_what_a_premise_reads_whatever_binds_it_on_a_volatile_branch() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    folds_what_a_premise_reads_whatever_binds_it(operator, branch).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_folds_what_a_premise_reads_whatever_binds_it_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    folds_what_a_premise_reads_whatever_binds_it(operator, branch).await
}

/// A fold read inside `unless` (C33 item 3): `(unless (?b :board/score*
/// (count ?l)))` holds of a board whose count of scores is `?l`, a board
/// with no score counting `0`, so the board whose limit is its count is
/// left out, the empty group included; in a select and a concept alike.
/// A fold in the map form of `deduce` answers as the short form does.
/// Two folds on one subject and nothing else range over the subjects
/// holding a value of the relation folded, with the concept's claim
/// typing each fold `any`.
async fn folds_in_unless_and_in_the_map_form<E: Writer>(operator: E, branch: Branch) -> Result<()> {
    let mut replica = Replica::new(operator, branch)?;
    replica
        .write(&format!(
            "{SCORES}
(concept :board/limit :the app.board/limit :as natural)
(assert (b:1 :board/limit 2))
(assert (b:2 :board/limit 0))
(assert (b:3 :board/limit 2))
(concept :p/off :the app.p/off :as {{:m any}})
(concept :p/dm :the app.p/dm :as natural)
(concept :p/both :the app.p/both :as {{:n any :s any}})"
        ))
        .await?;
    replica
        .write(
            "(rule (deduce (?b :p/off {:m ?m})) (?b :board/name ?m) (?b :board/limit ?l) (?b :board/score* ?each) (?n = (count ?each)) (unless (?n = ?l)))
(deduce {:when #{(?b :board/name _) (?b :board/score* ?each) (?n = (count ?each))} :assert #{(?b :p/dm ?n)}})
(rule (deduce (?b :p/both {:n ?n :s ?s})) (?b :board/score* _) (?b :board/score* ?each) (?n = (count ?each)) (?b :board/score* ?each2) (?s = (distinct ?each2)))",
        )
        .await?;
    let cases: [(&str, &[&str]); 4] = [
        (
            "(select {:b ?b :m ?m} (?b :board/name ?m) (?b :board/limit ?l) (?b :board/score* ?each) (?n = (count ?each)) (unless (?n = ?l)))",
            &["{:b b:3 :m \"Solo\"}"],
        ),
        ("(select (?b :p/off ?v))", &["(b:3 :p/off {:m \"Solo\"})"]),
        (
            "(select (?b :p/dm ?v))",
            &["(b:1 :p/dm 2)", "(b:2 :p/dm 0)", "(b:3 :p/dm 1)"],
        ),
        (
            "(select (?b :p/both ?v))",
            &[
                "(b:1 :p/both {:n 2 :s #{1 3}})",
                "(b:3 :p/both {:n 1 :s #{5}})",
            ],
        ),
    ];
    for (select, expected) in cases {
        assert_eq!(replica.rows(select).await?, expected, "{select}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_folds_in_unless_and_in_the_map_form_on_a_volatile_branch() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    folds_in_unless_and_in_the_map_form(operator, branch).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_folds_in_unless_and_in_the_map_form_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    folds_in_unless_and_in_the_map_form(operator, branch).await
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}

/// What a premise's `distinct` binds is a set wherever it is read, as
/// Dialog-DB keeps it: a set value. The concept folding it answers
/// `#{1 3}`, and so do a concept and a `deduce` copying it, a view
/// drawing it and a replica that pulls it and only claims the relation,
/// never having read the definition. A set literal finds it in any
/// order, the empty set finds a group of none, and a list finds nothing:
/// a list is not a set.
async fn shows_a_distinct_as_a_set_everywhere<E: Writer + Pulls + Clone>(
    operator: E,
    here: Branch,
    there: Branch,
) -> Result<()> {
    let mut here = Replica::new(operator.clone(), here)?;
    here.write(SCORES).await?;
    here.write(
        "(concept :p/body :the app.p/body :as {:all any})
(rule (deduce (?b :p/body {:all ?s})) (?b :board/name _) (?b :board/score* ?each) (?s = (distinct ?each)))
(concept :p/again :the app.p/again :as {:all any})
(rule (deduce (?b :p/again {:all ?a})) (?b :p/body {:all ?a}))
(concept :p/copy :the app.p/copy :as any)
(rule (deduce (?b :p/copy ?a)) (?b :p/body {:all ?a}))
(concept :p/page :the app.p/page :as {:html any})
(view/html (?b :p/page ?h) (?b :board/name ?m) (?b :board/score* ?each) (?s = (distinct ?each))
  (?h = [:p ?m \" \" ?s]))",
    )
    .await?;
    let bodies = [
        "(b:1 :p/body {:all #{1 3}})",
        "(b:2 :p/body {:all #{}})",
        "(b:3 :p/body {:all #{5}})",
    ];
    assert_eq!(here.rows("(select (?b :p/body ?v))").await?, bodies);
    assert_eq!(
        here.rows("(select (?b :p/again ?v))").await?,
        [
            "(b:1 :p/again {:all #{1 3}})",
            "(b:2 :p/again {:all #{}})",
            "(b:3 :p/again {:all #{5}})",
        ],
        "a concept copying it"
    );
    assert_eq!(
        here.rows("(select (?b :p/copy ?v))").await?,
        [
            "(b:1 :p/copy #{1 3})",
            "(b:2 :p/copy #{})",
            "(b:3 :p/copy #{5})",
        ],
        "a deduce copying it"
    );
    assert_eq!(
        here.rows("(select (b:1 :p/page ?v))").await?,
        ["(b:1 :p/page {:html [:p \"Home\" \" \" #{1 3}]})"],
        "a view drawing it"
    );
    let home = ["(b:1 :p/body {:all #{1 3}})"];
    for select in [
        "(select (?b :p/body {:all #{1 3}}))",
        "(select (?b :p/body {:all #{3 1}}))",
    ] {
        assert_eq!(here.rows(select).await?, home, "{select}");
    }
    assert_eq!(
        here.rows(
            "(select {:b ?b :m ?m} (?b :board/name ?m) (?b :p/body {:all ?a}) (?a = #{3 1}))"
        )
        .await?,
        ["{:b b:1 :m \"Home\"}"]
    );
    assert_eq!(
        here.rows("(select (?b :p/body {:all #{}}))").await?,
        ["(b:2 :p/body {:all #{}})"]
    );
    for select in [
        "(select (?b :p/body {:all [1 3]}))",
        "(select {:b ?b :m ?m} (?b :board/name ?m) (?b :p/body {:all ?a}) (?a = [1 3]))",
        "(select (?b :p/body {:all #{1}}))",
    ] {
        assert_eq!(here.rows(select).await?, Vec::<String>::new(), "{select}");
    }

    let mut there = Replica::new(operator, there)?;
    there.pull(&here).await?;
    there
        .write(
            "(concept :board/name :the app.board/name :as text)\n\
             (concept :p/body :the app.p/body :as {:all any})",
        )
        .await?;
    assert_eq!(
        there.rows("(select (?b :p/body ?v))").await?,
        bodies,
        "a replica that only claims it"
    );
    assert_eq!(
        there.rows("(select (?b :p/body {:all #{}}))").await?,
        ["(b:2 :p/body {:all #{}})"]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_shows_a_distinct_as_a_set_everywhere_on_a_volatile_branch() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let here = repo.branch("here").open().perform(&operator).await?;
    let there = repo.branch("there").open().perform(&operator).await?;
    shows_a_distinct_as_a_set_everywhere(operator, here, there).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_shows_a_distinct_as_a_set_everywhere_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, mut branches) =
        support::filesystem::branches(root.path(), &["here", "there"]).await?;
    let (Some(there), Some(here)) = (branches.pop(), branches.pop()) else {
        bail!("two branches");
    };
    shows_a_distinct_as_a_set_everywhere(operator, here, there).await
}

/// A premise's `distinct` binds what a head's `distinct` gives (C33
/// item 2): a set, `#{1 3}`, and `#{}` for a group of none. A concept
/// gathering in its head and one folding in a premise answer alike; a
/// select reporting the fold answers a set; a `deduce` folding its head
/// answers a set; and a select kept standing answers sets as each write
/// moves a group, an emptied group `#{}`.
#[dialog_common::test]
async fn it_binds_a_set_where_a_premise_folds_distinct_as_a_head_does() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut replica = Replica::new(operator, branch)?;
    replica.write(SCORES).await?;
    replica
        .write(
            "(concept :p/head :the app.p/head :as {:all any})
             (rule (deduce (?b :p/head {:all (distinct ?x)})) (?b :board/name _) (?b :board/score* ?x))
(concept :p/body :the app.p/body :as {:all any})
(rule (deduce (?b :p/body {:all ?s})) (?b :board/name _) (?b :board/score* ?each) (?s = (distinct ?each)))
(concept :p/kept :the app.p/kept :as any)
(rule (deduce (?b :p/kept (distinct ?x))) (?b :board/score* _) (?b :board/score* ?x))",
        )
        .await?;
    let sets = ["#{1 3}", "#{}", "#{5}"];
    let head = replica.rows("(select (?b :p/head ?v))").await?;
    let body = replica.rows("(select (?b :p/body ?v))").await?;
    for ((head, body), set) in head.iter().zip(&body).zip(sets) {
        assert!(head.contains(&format!("{{:all {set}}}")), "{head}");
        assert!(body.contains(&format!("{{:all {set}}}")), "{body}");
    }
    assert_eq!((head.len(), body.len()), (3, 3));
    assert_eq!(
        replica
            .rows("(select {:b ?b :s (distinct ?s)} (?b :board/score* ?s) (?b :board/name ?m))")
            .await?,
        ["{:b b:1 :s #{1 3}}", "{:b b:2 :s #{}}", "{:b b:3 :s #{5}}"]
    );
    assert_eq!(
        replica.rows("(select (?b :p/kept ?v))").await?,
        ["(b:1 :p/kept #{1 3})", "(b:3 :p/kept #{5})"]
    );
    let live: dialog_notation::live::Live = (&replica.branch).into();
    let mut standing = live.standing(kept(&replica.analyzer, "(select (?b :p/body ?v))")?)?;
    let mut answered = Vec::new();
    assert_eq!(
        polled(&mut standing, &replica.operator, &mut answered).await?,
        body
    );
    replica.write("(retract (b:3 :board/score* 5))").await?;
    replica.write("(assert (b:2 :board/score* 4))").await?;
    assert_eq!(
        polled(&mut standing, &replica.operator, &mut answered).await?,
        [
            "(b:1 :p/body {:all #{1 3}})",
            "(b:2 :p/body {:all #{4}})",
            "(b:3 :p/body {:all #{}})"
        ]
    );
    Ok(())
}

/// Each fold a read cannot make is refused at the check with its own
/// variant, and nothing of the document is staged (C31 item 7): a fold
/// in a layer a variable names, `Error::Unsupported`; a fold of a keyed
/// collection at a key another premise reads, a fold of no subject, and
/// an aggregator over a constant, `(count 2)`, `Error::Refused`, each
/// naming what to write.
#[dialog_common::test]
fn it_refuses_each_fold_it_cannot_make_and_stages_nothing() -> Result<()> {
    let base = format!(
        "{SCORES}
(concept :nb/name :the app.nb/name :as text)
(concept :nb/block :the app.nb.block :as {{text entity}})"
    );
    type Expected = fn(&Error) -> bool;
    let cases: [(&str, Expected); 4] = [
        (
            "(select {:b ?b :m ?m} (?b :board/name ?m) (?b :board/score* ?each :in ?l) (?n = (count ?each)))",
            |error| matches!(error, Error::Unsupported(message) if message.contains("in the layer ?l")),
        ),
        (
            "(select {:n ?n :k ?k} (?n :nb/name ?k) (?n :nb/block* {?k (count ?c)}))",
            |error| matches!(error, Error::Refused(message) if message.contains("(count ?c) is not a term")),
        ),
        ("(select (_ :board/score* (count ?n)))", |error| {
            matches!(error, Error::GatherInFact(gather, word, Some(line))
                if gather == "(count ?n)" && word == "count"
                    && line == "(select {:n ?n} (_ :board/score* ?each) (?n = (count ?each)))")
        }),
        (
            "(select {:b ?b :m ?m} (?b :board/name ?m) (?b :board/score* (count 2)))",
            |error| matches!(error, Error::GatherInFact(gather, _, None) if gather == "(count 2)"),
        ),
    ];
    for (select, expected) in cases {
        let mut analyzer = Analyzer::new()?;
        let declared = check(&analyzer, &base);
        analyzer.applied(&declared);
        if let Some(refused) = declared.refusals().next() {
            bail!("{}", refused.message);
        }
        let checked = check(&analyzer, select);
        let refused = checked
            .refusals()
            .find_map(|diagnostic| diagnostic.refusal.clone());
        assert!(
            refused.as_ref().is_some_and(expected),
            "{select}: {refused:?}"
        );
        assert!(checked.steps().is_empty(), "nothing staged: {select}");
    }
    Ok(())
}

/// `count`, `distinct`, `max` and `min` gather in what a rule concludes or a
/// select answers and after `=`, and nowhere else: one in a fact that is read
/// is refused as `GatherInFact` in every form, a fact of several relations
/// among them, and what the refusal says to write is accepted in its place.
#[dialog_common::test]
fn it_refuses_a_gather_in_a_fact_that_is_read_and_says_what_to_write() -> Result<()> {
    let refused = |document: &str| -> Result<Vec<Error>> {
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        analyzer.applied(&check(&analyzer, SCORES));
        analyzer.applied(&check(
            &analyzer,
            "(concept :out/it :the app.out/it :as any)
             (concept :out/page :the app.out/page :as {:html any})",
        ));
        let checked = check(&analyzer, document);
        assert!(checked.refusals().next().is_none() || checked.steps().is_empty());
        let refused = checked.refusals().map(|said| said.refusal.clone());
        refused.map(|error| error.context("no refusal")).collect()
    };
    let facts = [
        "(?b :board/score* (WORD ?n))",
        "(?b :board/name _ :board/score* (WORD ?n))",
        "(?b :board/score* (WORD ?n) :board/name ?m)",
        "(?b :board/score* (WORD ?n) :in :session)",
    ];
    let forms = [
        "(select FACT)",
        "(select {:b ?b :n ?n} (?b :board/name _) FACT)",
        "(rule (deduce (?b :out/it ?n)) (?b :board/name _) FACT)",
        "(rule (?b :board/name _) FACT (assert (?b :out/it \"some\")))",
        "(deduce {:when #{(?b :board/name _) FACT} :assert #{(?b :out/it ?n)}})",
        "(view/html (?b :out/page [:p ?n]) (?b :board/name _) FACT)",
    ];
    for word in ["count", "distinct", "max", "min"] {
        for fact in facts.map(|fact| fact.replace("WORD", word)) {
            for form in forms {
                let document = form.replace("FACT", &fact);
                let said = refused(&document)?;
                let [Error::GatherInFact(gather, named, Some(line))] = said.as_slice() else {
                    bail!("{document}: {said:?}");
                };
                assert_eq!(*gather, format!("({word} ?n)"), "{document}");
                assert_eq!(named, word, "{document}");
                let instead = match form {
                    "(select FACT)" => line.clone(),
                    _ => form.replace("FACT", line),
                };
                let said = refused(&instead)?;
                assert!(said.is_empty(), "{document}: {instead}: {said:?}");
            }
            let document =
                format!("(rule (deduce (?b :out/it 1)) (?b :board/name _) (unless {fact}))");
            let said = refused(&document)?;
            assert!(
                matches!(said.as_slice(), [Error::Unsupported(said)] if said.contains("under `unless`")),
                "{document}: {said:?}"
            );
        }
    }
    Ok(())
}

/// A select kept standing over a concept folding in a premise lets a
/// group empty by retraction (C31 item 7): the board whose one score is
/// retracted answers `0`, and another board's row is the row it was.
async fn empties_a_group_under_subscription<E: Writer>(operator: E, branch: Branch) -> Result<()> {
    let mut replica = Replica::new(operator, branch)?;
    replica
        .write(&format!(
            "{SCORES}
(concept :p/tally :the app.p/tally :as {{:n any}})
(rule (deduce (?b :p/tally {{:n ?n}})) (?b :board/name _) (?b :board/score* ?each) (?n = (count ?each)))"
        ))
        .await?;
    let live: dialog_notation::live::Live = (&replica.branch).into();
    let mut standing = live.standing(kept(&replica.analyzer, "(select (?b :p/tally ?v))")?)?;
    let mut answered = Vec::new();
    assert_eq!(
        polled(&mut standing, &replica.operator, &mut answered).await?,
        TALLIES
    );
    replica.write("(retract (b:3 :board/score* 5))").await?;
    assert_eq!(
        polled(&mut standing, &replica.operator, &mut answered).await?,
        [TALLIES[0], TALLIES[1], "(b:3 :p/tally {:n 0})"],
        "b:3's group is empty, and b:1's row is untouched"
    );
    assert_eq!(
        replica.rows("(select (?b :p/tally ?v))").await?,
        answered,
        "as a select asked anew"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_empties_a_group_under_subscription_on_a_volatile_branch() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    empties_a_group_under_subscription(operator, branch).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_empties_a_group_under_subscription_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    empties_a_group_under_subscription(operator, branch).await
}

/// A concept folding in a premise, stored on the filesystem, answers
/// after the replica is opened again from its directory, by an analyzer
/// that only declares the claims, and keeps answering as data moves
/// (C31 item 7). Native only: the filesystem provider is the native
/// one, and a peer reads the same concept on both providers in
/// `it_never_answers_from_a_missing_fold_rule_*`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_a_premise_fold_after_the_replica_is_opened_again() -> Result<()> {
    let root = tempfile::tempdir()?;
    let tally = "(concept :p/tally :the app.p/tally :as {:n any})
(rule (deduce (?b :p/tally {:n ?n})) (?b :board/name _) (?b :board/score* ?each) (?n = (count ?each)) (?n >= 0))";
    {
        let (operator, branch) = store::open(root.path()).await?;
        let mut replica = Replica::new(operator, branch)?;
        replica.write(&format!("{SCORES}\n{tally}")).await?;
        assert_eq!(replica.rows("(select (?b :p/tally ?v))").await?, TALLIES);
    }
    let (operator, branch) = store::open(root.path()).await?;
    let mut replica = Replica::new(operator, branch)?;
    replica
        .write(
            "(concept :board/name :the app.board/name :as text)\n\
             (concept :board/score :the app.board/score :as integer)\n\
             (concept :p/tally :the app.p/tally :as {:n any})",
        )
        .await?;
    assert_eq!(replica.rows("(select (?b :p/tally ?v))").await?, TALLIES);
    replica.write("(assert (b:2 :board/score* 4))").await?;
    assert_eq!(
        replica.rows("(select (?b :p/tally ?v))").await?,
        [TALLIES[0], "(b:2 :p/tally {:n 1})", TALLIES[2]]
    );
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[path = "../examples/layered_todo/store.rs"]
mod store;

/// A document reading no fold pays for none (C31 item 8): a select lays
/// no rule, and the rules it is asked with are its own report rule,
/// borrowed, not copied.
#[dialog_common::test]
fn it_borrows_the_rules_of_a_select_where_nothing_folds() -> Result<()> {
    let analyzer = Analyzer::new()?;
    let checked = check(
        &analyzer,
        &format!("{SCORES}\n(select [?b ?m] (?b :board/name ?m) (?b :board/score* ?s))"),
    );
    if let Some(refused) = checked.refusals().next() {
        bail!("{}", refused.message);
    }
    let query = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(query) => Some(query),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("a select"))?;
    assert!(query.laid.is_empty());
    assert!(matches!(query.rules(), std::borrow::Cow::Borrowed(_)));
    Ok(())
}

/// `rule` with each `from` in it read as `to`: the same rule concluding
/// or reading a fold by another name.
fn spelled(
    rule: &dialog_query::DeductiveRule,
    from: &str,
    to: &str,
) -> Result<dialog_query::DeductiveRule> {
    let definition = rule
        .definition()
        .ok_or_else(|| anyhow::anyhow!("a rule of writes"))?;
    let text = serde_json::to_string(&definition)?.replace(from, to);
    let definition: dialog_query::rule::DeduceDescriptor = serde_json::from_str(&text)?;
    Ok(definition.compile()?)
}

/// The rules `text` stores: each fold's, and each that reads one.
fn rules_of(analyzer: &Analyzer, text: &str) -> Result<Vec<dialog_query::DeductiveRule>> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        bail!("{text}: {}", refused.message);
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.rule.clone()),
            _ => None,
        })
        .collect())
}

/// The relation `rule` concludes.
fn concludes(rule: &dialog_query::DeductiveRule) -> String {
    rule.concluded()
        .first()
        .map(|field| field.the().to_string())
        .unwrap_or_default()
}

/// A rule stored under a fold's name that is not that fold (#1055)
/// changes nothing the fold's readers answer, and neither does a plain
/// fact stored there. A commit refuses the rule,
/// `CommitError::InvalidRule` by `RuleError::Reserved`, and writes
/// nothing. A peer's arrives already written: the replica that pulls it
/// answers every count as before, a select's, a stored concept's and a
/// standing select's, and `dialog.rule/error` says it is set aside. It is
/// no rule of the notation's, so `(uninstall deduce:1:…)` takes it away.
async fn answers_no_rule_forged_under_a_fold<E: Writer + Pulls + Clone>(
    operator: E,
    here: Branch,
    there: Branch,
) -> Result<()> {
    let tally = "(concept :p/tally :the app.p/tally :as {:n any})
(rule (deduce (?b :p/tally {:n ?n})) (?b :board/name _) (?b :board/score* ?each) (?n = (count ?each)) (?n >= 0))";
    let ones =
        "(select {:b ?b :n ?n} (?b :board/score* _) (?b :board/score* ?each) (?n = (count ?each)))";
    let select = "(select (?b :p/tally ?v))";
    let mut here = Replica::new(operator.clone(), here)?;
    here.write(SCORES).await?;
    let laid = check(&here.analyzer, ones);
    let laid = format!("{laid:?}");
    here.write(tally).await?;
    let counted = here.rows(ones).await?;

    // The name of the select's fold.
    let at = laid.find("dialog.n.f.").expect("the select lays its fold");
    let name: String = laid[at..]
        .chars()
        .take_while(|letter| letter.is_ascii_alphanumeric() || ".-/".contains(*letter))
        .collect();
    let names = [name];

    let live: dialog_notation::live::Live = (&here.branch).into();
    let mut standing = live.standing(kept(&here.analyzer, select)?)?;
    let mut answered = Vec::new();
    assert_eq!(
        polled(&mut standing, &here.operator, &mut answered).await?,
        TALLIES
    );

    // Every board counts 99, under the fold's name.
    let made = "(concept :p/made :the app.p/made :as integer) (rule (deduce (?b :p/made 99)) (?b :board/name _))";
    let [plain] = rules_of(&here.analyzer, made)?
        .try_into()
        .expect("one rule");
    let there = Replica::new(operator, there)?;
    there.pull(&here).await?;
    let mut forged = Vec::new();
    for name in &names {
        let rule = spelled(&plain, "app.p/made", name)?;
        let committed = there
            .branch
            .transaction()
            .assert(rule.clone())
            .commit()
            .perform(&there.operator)
            .await;
        assert!(
            matches!(
                &committed,
                Err(dialog_repository::CommitError::InvalidRule {
                    rule: refused,
                    reason: dialog_repository::RuleError::Reserved { attribute },
                }) if *refused == rule.this() && attribute == name
            ),
            "{:?}",
            committed.err()
        );
        let mut changes = dialog_corpus::Changes::new();
        dialog_corpus::Statement::assert(rule.clone(), &mut changes);
        // And a plain fact there, which no rule derived.
        dialog_corpus::Statement::assert(
            dialog_query::AttributeStatement {
                the: name.parse()?,
                of: "b:1".parse()?,
                is: dialog_corpus::Value::UnsignedInt(99),
                cardinality: Some(dialog_query::Cardinality::Many),
            },
            &mut changes,
        );
        dialog_repository::arrive(&there.branch, &there.operator, changes).await?;
        forged.push(rule.this());
    }
    there.branch.refresh(&there.operator).await?;
    here.pull(&there).await?;

    // This replica, and a session that opens it anew.
    let mut fresh = Replica::new(here.operator.clone(), here.branch.clone())?;
    fresh
        .write(
            "(concept :board/name :the app.board/name :as text)\n\
             (concept :board/score :the app.board/score :as integer)\n\
             (concept :p/tally :the app.p/tally :as {:n any})",
        )
        .await?;
    for replica in [&here, &fresh] {
        assert_eq!(replica.rows(select).await?, TALLIES);
        assert_eq!(replica.rows(ones).await?, counted);
    }
    assert_eq!(
        polled(&mut standing, &here.operator, &mut answered).await?,
        TALLIES
    );
    let errors = here.rows(ERRORS).await?;
    for rule in &forged {
        assert!(
            errors
                .iter()
                .any(|row| row.contains(&rule.to_string()) && row.contains("reserved")),
            "{errors:?}"
        );
    }

    for rule in &forged {
        here.write(&format!("(uninstall {rule})")).await?;
    }
    let errors = here.rows(ERRORS).await?;
    assert!(errors.is_empty(), "nothing is set aside: {errors:?}");
    assert_eq!(here.rows(select).await?, TALLIES);
    Ok(())
}

#[dialog_common::test]
async fn it_answers_no_rule_forged_under_a_fold_on_a_volatile_branch() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let here = repo.branch("here").open().perform(&operator).await?;
    let there = repo.branch("there").open().perform(&operator).await?;
    answers_no_rule_forged_under_a_fold(operator, here, there).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_no_rule_forged_under_a_fold_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, mut branches) =
        support::filesystem::branches(root.path(), &["here", "there"]).await?;
    let (Some(there), Some(here)) = (branches.pop(), branches.pop()) else {
        bail!("two branches");
    };
    answers_no_rule_forged_under_a_fold(operator, here, there).await
}

/// Two sessions that claim one attribute at two types each count what
/// they claim, whichever stored its concept first: the type a fold reads
/// is part of its name.
#[dialog_common::test]
async fn it_keeps_folds_of_one_attribute_at_two_types_apart() -> Result<()> {
    for text_first in [true, false] {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("here").open().perform(&operator).await?;
        let claims = |kind: &str| {
            format!(
                "(concept :w/v :the app.w/v :as {kind})
(concept :w/{kind} :the app.w/{kind} :as {{:n any}})"
            )
        };
        let concept = |kind: &str| {
            format!(
                "(rule (deduce (?x :w/{kind} {{:n ?n}})) (?x :w/v* _) (?x :w/v* ?each) (?n = (count ?each)))"
            )
        };
        let mut any = Replica::new(operator.clone(), branch.clone())?;
        any.write(&claims("any")).await?;
        any.write("(assert (x:1 :w/v* \"a\")) (assert (x:1 :w/v* 3))")
            .await?;
        let mut text = Replica::new(operator, branch)?;
        text.write(&claims("text")).await?;
        if text_first {
            text.write(&concept("text")).await?;
            any.write(&concept("any")).await?;
        } else {
            any.write(&concept("any")).await?;
            text.write(&concept("text")).await?;
        }
        assert_eq!(
            any.rows("(select (?x :w/any ?v))").await?,
            ["(x:1 :w/any {:n 2})"],
            "text first: {text_first}"
        );
        assert_eq!(
            text.rows("(select (?x :w/text ?v))").await?,
            ["(x:1 :w/text {:n 1})"],
            "text first: {text_first}"
        );
    }
    Ok(())
}

/// A document may not write the short name the notation reads a fold by,
/// to conclude it, claim it or read it, and a name of its own that only
/// looks like one is its own.
#[dialog_common::test]
fn it_refuses_the_short_name_of_a_fold_in_a_document() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    // The name is known to the analyzer once a document folds.
    for text in [
        SCORES,
        "(select {:b ?b :n ?n} (?b :board/score* _) (?b :board/score* ?each) (?n = (count ?each)))",
    ] {
        let checked = check(&analyzer, text);
        assert!(checked.refusals().next().is_none());
        analyzer.applied(&checked);
    }
    let name = "fold-y64rgn5s25yjpl7c6upubsbnvq/count";
    for text in [
        format!("(rule (deduce (?b :{name} 7)) (?b :board/name _))"),
        format!("(concept :{name} :the app.z/z :as integer)"),
        format!("(select (?b :{name} ?n))"),
        format!("(rule (deduce (?b :{name} {{:n ?n}})) (?b :board/score* ?n))"),
    ] {
        let checked = check(&analyzer, &text);
        let refused: Vec<_> = checked.refusals().collect();
        assert!(
            refused
                .iter()
                .any(|refused| matches!(&refused.refusal, Some(Error::Reserved(found)) if found.contains(name))),
            "{text}: {refused:?}"
        );
        assert!(checked.steps().is_empty(), "{text}");
    }
    let checked = check(
        &analyzer,
        "(concept :fold-line/count :the app.fold/line :as integer) (assert (b:1 :fold-line/count 2))",
    );
    assert!(checked.refusals().next().is_none());
    Ok(())
}

/// Whatever fold a document is taken with, the rule that holds it is read back
/// under the name it is stored by, so none is set aside: of
/// one attribute, of an entry of a collection and of every entry, in a
/// layer and across them, by `count` and by `distinct`.
#[dialog_common::test]
async fn it_answers_every_fold_it_stores() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("here").open().perform(&operator).await?;
    let mut here = Replica::new(operator, branch)?;
    here.write(
        r#"(concept :nb/title :the app.nb/title :as text)
           (concept :nb/rank :the app.nb/rank :as integer)
           (concept :nb/any :the app.nb/any :as any)
           (concept :nb/blocks :the app.nb.block :as {position text})
           (concept :nb/tag :the app.nb.tag :as {text text})
           (concept :nb/tags :the app.nb.tags :as {text text})
           (assert (nb:1 :nb/title* "a")) (assert (nb:1 :nb/rank 1)) (assert (nb:1 :nb/any* "a"))
           (assert (nb:1 :nb/blocks* {"N1" "a"})) (assert (nb:1 :nb/tag {"k" "a"}))
           (assert (nb:1 :nb/tags* {"k" "a"}))"#,
    )
    .await?;
    let reads = [
        (":nb/title* (WORD ?v)", "\"a\""),
        (":nb/title* (WORD ?v) :in _", "\"a\""),
        (":nb/rank (WORD ?v)", "1"),
        (":nb/any* (WORD ?v)", "\"a\""),
        (":nb/blocks* {_ (WORD ?v)}", "\"a\""),
        (":nb/blocks* {_ (WORD ?v)} :in _", "\"a\""),
        (":nb/tag {_ (WORD ?v)}", "\"a\""),
        (":nb/tag {\"k\" (WORD ?v)}", "\"a\""),
        (":nb/tags* {_ (WORD ?v)}", "\"a\""),
        (":nb/tags* {\"k\" (WORD ?v)}", "\"a\""),
    ];
    for (at, (read, value)) in reads.iter().enumerate() {
        for word in ["count", "distinct"] {
            let name = format!("nb/{word}-{at}");
            // Read by another condition, so it is a fold of its own.
            let read = read.replace("(WORD ?v)", "?each");
            let named = format!("(?v = ({word} ?each)) (unless (?v = 99))");
            here.write(&format!("(concept :{name} :the app.{name} :as {{:v any}})"))
                .await?;
            let text = format!(
                "(rule (deduce (?n :{name} {{:v ?v}})) (?n :nb/rank _) (?n {read}) {named})"
            );
            let stored = rules_of(&here.analyzer, &text)?;
            let [rule] = stored.as_slice() else {
                bail!("{read}: one rule: {stored:?}");
            };
            let restored = dialog_query::DeductiveRule::restore(&rule.stored())
                .map_err(|error| anyhow::anyhow!("{error}"))?;
            assert_eq!(restored.this(), rule.this(), "{read}");
            here.write(&text).await?;
            let errors = here.rows(ERRORS).await?;
            assert!(errors.is_empty(), "{read}: {errors:?}");
            let expected = match word {
                "count" => "1".to_string(),
                _ => format!("#{{{value}}}"),
            };
            assert_eq!(
                here.rows(&format!("(select (?n :{name} {{:v ?v}}))"))
                    .await?,
                [format!("(nb:1 :{name} {{:v {expected}}})")],
                "{read}"
            );
        }
    }
    Ok(())
}
