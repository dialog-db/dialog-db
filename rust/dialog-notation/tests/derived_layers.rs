//! What a rule concludes is in the layer its head says, `:memory` where it
//! says none, whichever layers its premises were read in (#1848): a read
//! finds it as it finds a fact stored there. So one body answers the same as
//! a select, with its subject named, as a concept and as a deduction, in
//! every order of its premises, asked anew or kept live, on the volatile and
//! the filesystem providers.
//!
//! So it is where the relation is concluded in a circle of rules and holds
//! stored facts besides, for a member of the circle and for a reader outside
//! it (#1148, #1429).

// The commits publish through `CommitTransaction::publish`: one writer, so
// no race to lose.
#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result, ensure};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Error, Query, Step, Syntax, answer, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::{Branch, Stack};

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}

struct Space<E> {
    env: E,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl<E: Writer> Space<E> {
    async fn over(env: E, branch: Branch) -> Result<Self> {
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

    /// The rows each of `selects` answers once `facts` are written, which are
    /// the same asked then and kept from before the first of them.
    async fn answers(&mut self, selects: &[String], facts: &[&str]) -> Result<Vec<Vec<String>>> {
        let live = Live::over(self.stack.clone());
        let mut kept = Vec::new();
        for select in selects {
            let checked = check(&self.analyzer, select);
            ensure!(checked.refusals().next().is_none(), "{select}");
            let query: &Query = (checked.steps().iter())
                .find_map(|step| match step {
                    Step::Query(query) => Some(&**query),
                    _ => None,
                })
                .context("a select")?;
            let mut standing = live.standing(query)?;
            let rows = standing.poll(&self.env).await?.unwrap_or_default();
            assert_eq!(rows.len(), 0, "{select} before a fact");
            kept.push((standing, rows));
        }
        for fact in facts {
            self.submit(fact).await?;
            for (standing, rows) in &mut kept {
                if let Some(now) = standing.poll(&self.env).await? {
                    *rows = now;
                }
            }
        }
        let mut answers = Vec::new();
        for (select, (_, kept)) in selects.iter().zip(&kept) {
            let checked = check(&self.analyzer, select);
            let mut anew = Vec::new();
            for form in answer(&self.stack, &checked, &self.env).await.forms {
                anew.extend(form.answered?);
            }
            let [mut anew, mut kept] =
                [&anew, kept].map(|rows| rows.iter().map(Syntax::to_string).collect::<Vec<_>>());
            anew.sort();
            kept.sort();
            assert_eq!(anew, kept, "{select}: asked anew, and kept");
            answers.push(anew);
        }
        Ok(answers)
    }

    /// Asserts that each of `selects` answers its count of rows once `facts`
    /// are written.
    async fn counts(&mut self, selects: Vec<(String, usize)>, facts: &[&str]) -> Result<()> {
        let (selects, counts): (Vec<_>, Vec<_>) = selects.into_iter().unzip();
        let answers = self.answers(&selects, facts).await?;
        for ((select, count), rows) in selects.iter().zip(counts).zip(answers) {
            assert_eq!(rows.len(), count, "{select}: {rows:?}");
        }
        Ok(())
    }
}

/// A rule over a derived relation whose own premise reads every layer, and
/// one in the primary.
async fn finds_what_a_chain_concludes<E: Writer>(mut space: Space<E>) -> Result<()> {
    space
        .submit(
            r#"(claim :p/link* :the app.part/link :as entity)
               (claim :p/a :the app.part/a :as natural)
               (claim :q/r* :the app.whole/r :as entity)
               (claim :q/b* :the app.whole/b :as natural)
               (deduce (?x :q/r* ?y) (?x :p/link* ?y :in _))
               (deduce (?x :q/b* ?v) (?x :q/r* ?y) (?y :p/a ?v))"#,
        )
        .await?;
    let selects = [
        ("(select (?x :q/b* ?v))", 1),
        ("(select (e:4 :q/b* ?v))", 1),
        ("(select (?x :q/b* ?v :in :memory))", 1),
        ("(select (e:4 :q/b* ?v :in :memory))", 1),
        ("(select (?x :q/b* ?v :in ?at))", 1),
        ("(select (e:4 :q/b* ?v :in ?at))", 1),
        ("(select (?x :q/b* ?v :in :session))", 0),
    ]
    .map(|(select, rows)| (select.to_string(), rows))
    .to_vec();
    let facts = [
        "(assert (e:4 :p/link* e:0 :in :session))",
        "(assert (e:0 :p/a 4))",
    ];
    space.counts(selects, &facts).await
}

#[dialog_common::test]
async fn it_finds_what_a_chain_concludes() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    finds_what_a_chain_concludes(Space::over(env, branch).await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_finds_what_a_chain_concludes` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_finds_what_a_chain_concludes_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, branch) = support::filesystem::branch(root.path()).await?;
    finds_what_a_chain_concludes(Space::over(env, branch).await?).await
}

/// Bodies over a derived relation and, as the control, over a stored one,
/// each asked in the four ways a body can be written.
async fn answers_one_body_alike_however_it_is_asked<E: Writer>(mut space: Space<E>) -> Result<()> {
    space
        .submit(
            r#"(claim :doc/note* :the app.doc/note :as text)
               (claim :doc/pick :the app.doc/pick :as entity)
               (claim :doc/s* :the app.doc/s :as text)
               (claim :doc/every* :the app.doc/every :as text)
               (deduce (?d :doc/every* ?n) (?d :doc/note* ?n :in _))"#,
        )
        .await?;
    let bodies = [
        ("(?d :doc/every* ?n)", 1),
        ("(?d :doc/every* ?n :in :memory)", 1),
        ("(?d :doc/every* ?n :in :session)", 0),
        ("(?d :doc/every* ?n :in memory:none)", 0),
        ("(?d :doc/every* ?n :in ?l)", 1),
        ("(?d :doc/pick ?l) (?d :doc/every* ?n :in ?l)", 1),
        ("(?d :doc/every* ?n :in ?l) (?d :doc/pick ?l)", 1),
        // The layer is bound, and a stored fact in it is found.
        ("(?d :doc/pick ?l) (?d :doc/s* ?n :in ?l)", 1),
        ("(?d :doc/s* ?n :in ?l) (?d :doc/pick ?l)", 1),
    ];
    let mut definitions = String::new();
    let mut selects = Vec::new();
    for (at, (body, rows)) in bodies.into_iter().enumerate() {
        definitions += &format!(
            "(claim :o/shown{at}* :the app.out/shown{at} :as text)
             (deduce (?d :o/shown{at}* ?n) {body})
             (claim :o/held{at}* :the app.o/held{at} :as {{:n text}})
             (concept (?d :o/held{at}* {{:n ?n}}) {body})\n"
        );
        for select in [
            format!("(select {body})"),
            format!("(select {})", body.replace("?d", "d:1")),
            format!("(select (?d :o/held{at}* {{:n ?n}}))"),
            format!("(select (?d :o/shown{at}* ?n))"),
        ] {
            selects.push((select, rows));
        }
    }
    space.submit(&definitions).await?;
    let facts = [
        r#"(assert (d:1 :doc/note* "n1" :in :session))"#,
        "(assert (d:1 :doc/pick :memory))",
        r#"(assert (d:1 :doc/s* "s" :in :memory))"#,
    ];
    space.counts(selects, &facts).await
}

#[dialog_common::test]
async fn it_answers_one_body_alike_however_it_is_asked() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    answers_one_body_alike_however_it_is_asked(Space::over(env, branch).await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_answers_one_body_alike_however_it_is_asked` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_one_body_alike_however_it_is_asked_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, branch) = support::filesystem::branch(root.path()).await?;
    answers_one_body_alike_however_it_is_asked(Space::over(env, branch).await?).await
}

/// The entities of `row`, `1-2` for `n:1` and `n:2`, with a layer or a truth
/// that stands as a value of its own where `values` says so.
fn said(row: &str, values: bool) -> String {
    row.split([' ', '(', ')'])
        .filter_map(|word| match word {
            ":memory" | ":session" | "true" | "false" => values.then_some(word),
            word => word.strip_prefix("n:"),
        })
        .collect::<Vec<_>>()
        .join("-")
}

/// Links n:1 to n:2 to n:3, and what n:3 reaches, stored in the primary
/// (n:7) and in the session (n:8). One rule concludes a reach from a link and
/// another, with one of several members, from itself.
async fn reads_a_circle_in_the_layer_a_member_names<E: Writer>(mut space: Space<E>) -> Result<()> {
    // Each body, and what it adds to `1-2 2-3 3-7`, which a read naming no
    // layer answers without it.
    let link = "(?x :d/link* ?y)";
    let claim = ":session claim-many {:the :app.o/reach@ :of ?y :is ?v :deduced";
    let members = [
        (
            "(?x :d/link* ?y :in ?l) (?y :o/reach@* ?v :in ?l)".to_string(),
            "1-3 1-7 2-7",
        ),
        (
            format!("{link} (?y :o/reach@* ?v :in ?l) (?l = :session)"),
            "2-8",
        ),
        (
            format!("{link} (?l = :memory) (?y :o/reach@* ?v :in ?l)"),
            "1-3 1-7 2-7",
        ),
        (
            format!("{link} (?y :o/reach@* ?v :in :memory)"),
            "1-3 1-7 2-7",
        ),
        (
            format!("{link} (?y :o/reach@* ?v :in _)"),
            "1-3 1-7 1-8 2-7 2-8",
        ),
        (format!("{link} (?y :o/reach@* ?v :in :session)"), "2-8"),
        (
            format!("{link} (?y :o/reach@* (max ?v) :in :session)"),
            "2-8",
        ),
        (format!("{link} ({claim} false}})"), "2-8"),
        (format!("{link} ({claim} ?d}}) (?d = false)"), "2-8"),
        (
            format!(
                "{link} (?y :o/reach@* ?v :in :session)
                 (unless (?y :o/reach@* n:7 :in :session))"
            ),
            "2-8",
        ),
        (
            format!("{link} (?y :o/reach@* ?v) (unless (?y :o/reach@* n:7 :in :session))"),
            "1-3 1-7 2-7",
        ),
    ];
    let mut definitions = "(claim :d/link* :the app.d/link :as entity)\n".to_string();
    let mut facts = [
        "(assert (n:1 :d/link* n:2)) (assert (n:2 :d/link* n:3))".to_string(),
        String::new(),
        String::new(),
    ];
    let mut selects = Vec::new();
    let mut expected = Vec::new();
    for (at, (body, more)) in members.iter().enumerate() {
        definitions += &format!(
            "(claim :o/reach{at}* :the app.o/reach{at} :as entity)
             (deduce (?x :o/reach{at}* ?v) (?x :d/link* ?v))
             (deduce (?x :o/reach{at}* ?v) {})\n",
            body.replace('@', &at.to_string())
        );
        facts[1] += &format!("(assert (n:3 :o/reach{at}* n:7))");
        facts[2] += &format!("(assert (n:3 :o/reach{at}* n:8 :in :session))");
        selects.push(format!("(select (?x :o/reach{at}* ?v))"));
        let mut rows: Vec<_> = more.split(' ').chain(["1-2", "2-3", "3-7"]).collect();
        rows.sort();
        expected.push(rows);
    }
    space.submit(&definitions).await?;
    let facts: Vec<_> = facts.iter().map(String::as_str).collect();
    let answers = space.answers(&selects, &facts).await?;
    for (((body, _), expected), rows) in members.iter().zip(expected).zip(answers) {
        let mut rows: Vec<_> = rows.iter().map(|row| said(row, false)).collect();
        rows.sort();
        assert_eq!(rows, expected, "{body}");
    }
    Ok(())
}

/// The same facts, with the circle closed by a member that names no layer,
/// read from outside it by a select and by a rule.
async fn reads_a_circle_from_outside_in_a_layer<E: Writer>(mut space: Space<E>) -> Result<()> {
    let claim = ":session claim-many {:the :app.o/reach :of ?x";
    let reads = [
        (
            "(?x :o/reach* ?v :in ?l)".to_string(),
            "1-2 1-3 1-7 2-3 2-7 3-7 3-8",
        ),
        (
            "(?x :o/reach* _ :in ?v)".to_string(),
            "1-:memory 2-:memory 3-:memory 3-:session",
        ),
        ("(?x :o/reach* ?v :in :session)".to_string(), "3-8"),
        (
            "(?x :o/reach* ?v :in :memory)".to_string(),
            "1-2 1-3 1-7 2-3 2-7 3-7",
        ),
        (
            "(?x :o/reach* ?v :in _)".to_string(),
            "1-2 1-3 1-7 2-3 2-7 3-7 3-8",
        ),
        ("(?x :o/reach* (max ?v))".to_string(), "1-7 2-7 3-7"),
        ("(?x :o/reach* (max ?v) :in :session)".to_string(), "3-8"),
        (format!("({claim} :is ?v :deduced false}})"), "3-8"),
        (format!("({claim} :is _ :deduced ?v}})"), "3-false"),
    ];
    let mut definitions = "(claim :d/link* :the app.d/link :as entity)
        (claim :o/reach* :the app.o/reach :as entity)
        (deduce (?x :o/reach* ?v) (?x :d/link* ?v))
        (deduce (?x :o/reach* ?v) (?x :d/link* ?y) (?y :o/reach* ?v))\n"
        .to_string();
    let mut selects = Vec::new();
    let mut asked = Vec::new();
    for (at, (read, expected)) in reads.iter().enumerate() {
        let kind = match expected.ends_with("false") {
            true => "boolean",
            false => "entity",
        };
        definitions += &format!(
            "(claim :o/out{at}* :the app.o/out{at} :as {kind})
             (deduce (?x :o/out{at}* ?v) {read})\n"
        );
        selects.push(format!("(select (?x :o/out{at}* ?v))"));
        asked.push((read, expected, true));
        // A layer is no value of a select's row, and the last two are said
        // in a rule alone.
        if at != 1 && at < 7 {
            selects.push(format!("(select {read})"));
            asked.push((read, expected, false));
        }
    }
    space.submit(&definitions).await?;
    let facts = [
        "(assert (n:1 :d/link* n:2)) (assert (n:2 :d/link* n:3))",
        "(assert (n:3 :o/reach* n:7))",
        "(assert (n:3 :o/reach* n:8 :in :session))",
    ];
    let answers = space.answers(&selects, &facts).await?;
    for ((read, expected, by_rule), rows) in asked.into_iter().zip(answers) {
        let mut rows: Vec<_> = rows.iter().map(|row| said(row, by_rule)).collect();
        rows.sort();
        assert_eq!(rows.join(" "), **expected, "{read}, by a rule: {by_rule}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_circle_in_the_layer_a_member_names() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    reads_a_circle_in_the_layer_a_member_names(Space::over(env, branch).await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_reads_a_circle_in_the_layer_a_member_names` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_circle_in_the_layer_a_member_names_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, branch) = support::filesystem::branch(root.path()).await?;
    reads_a_circle_in_the_layer_a_member_names(Space::over(env, branch).await?).await
}

#[dialog_common::test]
async fn it_reads_a_circle_from_outside_in_a_layer() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    reads_a_circle_from_outside_in_a_layer(Space::over(env, branch).await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_reads_a_circle_from_outside_in_a_layer` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_circle_from_outside_in_a_layer_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, branch) = support::filesystem::branch(root.path()).await?;
    reads_a_circle_from_outside_in_a_layer(Space::over(env, branch).await?).await
}

/// Rules that conclude in a layer of their own: a named one, the one their
/// premise was read in, and one a fact names. `d:1` holds a note in the
/// primary and another in the session.
async fn concludes_in_the_layer_a_head_says<E: Writer>(mut space: Space<E>) -> Result<()> {
    space
        .submit(
            r#"(claim :doc/note* :the app.doc/note :as text)
               (claim :doc/title :the app.doc/title :as text)
               (claim :doc/pick :the app.doc/pick :as entity)
               (claim :o/plain* :the app.o/plain :as text)
               (claim :o/tab* :the app.o/tab :as text)
               (claim :o/same* :the app.o/same :as text)
               (claim :o/one :the app.o/one :as text)
               (claim :o/count :the app.o/count :as natural)
               (claim :o/picked* :the app.o/picked :as text)
               (claim :o/lost* :the app.o/lost :as text)
               (claim :o/stray* :the app.o/stray :as text)
               (claim :o/again* :the app.o/again :as text)
               (claim :o/card* :the app.o/card :as {:n text})
               (deduce (?d :o/plain* ?n) (?d :doc/note* ?n :in :session))
               (deduce (?d :o/tab* ?n :in :session) (?d :doc/note* ?n :in :memory))
               (deduce (?d :o/same* ?n :in ?l) (?d :doc/note* ?n :in ?l))
               (deduce (?d :o/one ?n :in ?l) (?d :doc/title ?n :in ?l))
               (deduce (?d :o/count (count ?n) :in ?l) (?d :doc/note* ?n :in ?l))
               (deduce (?d :o/picked* ?n :in ?l) (?d :doc/note* ?n) (d:1 :doc/pick ?l))
               (deduce (?d :o/lost* ?n :in ?l) (?d :doc/note* ?n) (d:2 :doc/pick ?l))
               (deduce (?d :o/stray* ?n :in ?l) (?d :doc/note* ?n) (d:3 :doc/pick ?l))
               (deduce (?d :o/again* ?n) (?d :o/tab* ?n :in :session))
               (concept (?d :o/card* {:n ?n} :in ?l) (?d :doc/note* ?n :in ?l))"#,
        )
        .await?;
    // The rows of a read of every layer, of one naming none or `:memory`, of
    // one in `:session` and of one binding the layer.
    let counts = [
        (":o/plain*", [1, 1, 0, 1]),
        (":o/tab*", [1, 0, 1, 1]),
        (":o/same*", [2, 1, 1, 2]),
        (":o/one", [1, 1, 1, 2]),
        (":o/count", [1, 1, 1, 2]),
        (":o/picked*", [1, 0, 0, 1]),
        (":o/lost*", [0, 0, 0, 0]),
        (":o/stray*", [0, 0, 0, 0]),
        (":o/again*", [1, 1, 0, 1]),
        (":o/card*", [2, 1, 1, 2]),
    ];
    let mut definitions = String::new();
    let mut selects = Vec::new();
    for (at, (name, rows)) in counts.into_iter().enumerate() {
        for (layer, rows) in [" :in _", " :in :memory", " :in :session", " :in ?l"]
            .into_iter()
            .zip(rows)
        {
            let nth = selects.len();
            let kind = match at {
                4 => "natural",
                _ => "text",
            };
            let value = match name {
                ":o/card*" => "{:n ?n}",
                _ => "?n",
            };
            definitions += &format!(
                "(claim :x/out{nth}* :the app.x/out{nth} :as {kind})
                 (deduce (?d :x/out{nth}* ?n) (?d {name} {value}{layer}))\n"
            );
            selects.push((format!("(select (?d {name} {value}{layer}))"), rows));
            selects.push((format!("(select (d:1 {name} {value}{layer}))"), rows));
            // One that keeps no layer says each value once.
            let values = match at {
                4 => rows.min(1),
                _ => rows,
            };
            selects.push((format!("(select (?d :x/out{nth}* ?n))"), values));
        }
    }
    space.submit(&definitions).await?;
    let facts = [
        "(assert (d:1 :doc/pick session:draft))",
        "(assert (d:2 :doc/pick channel:gone))",
        "(assert (d:3 :doc/pick id:alice))",
        r#"(assert (d:1 :doc/note* "stored")) (assert (d:1 :doc/title "a"))"#,
        r#"(assert (d:1 :doc/note* "shown" :in :session))"#,
        r#"(assert (d:1 :doc/title "b" :in :session))"#,
    ];
    space.counts(selects, &facts).await
}

/// Rules on a circle whose layer is their value or their entity too: what
/// the premises bind to a layer is concluded there, what they bind to a
/// channel or to an entity naming no layer nowhere.
async fn concludes_on_a_circle_in_what_it_names<E: Writer>(mut space: Space<E>) -> Result<()> {
    space
        .submit(
            "(claim :c/next :the app.c/next :as entity)
             (claim :c/at* :the app.c/at :as entity)
             (claim :o/at* :the app.o/at :as entity)
             (claim :o/holds* :the app.o/holds :as entity)
             (deduce (?d :o/at* ?l :in ?l) (?d :c/at* ?l))
             (deduce (?d :o/at* ?l :in ?l) (?d :c/next ?e) (?e :o/at* ?l :in ?l))
             (deduce (?l :o/holds* ?d :in ?l) (?d :c/at* ?l))
             (deduce (?l :o/holds* ?d :in ?l) (?d :c/next ?e) (?l :o/holds* ?e :in ?l))",
        )
        .await?;
    let selects = [
        ("(?d :o/at* ?v :in _)", 4),
        ("(?d :o/at* ?v :in ?l)", 4),
        ("(?d :o/at* ?v :in session:draft)", 2),
        ("(?d :o/at* ?v)", 0),
        ("(d:1 :o/at* ?v :in _)", 2),
        ("(?t :o/holds* ?d :in _)", 4),
        ("(?t :o/holds* ?d :in ?l)", 4),
        ("(?t :o/holds* ?d :in memory:notes)", 2),
        ("(?t :o/holds* ?d)", 0),
    ];
    let selects = selects
        .into_iter()
        .map(|(read, rows)| (format!("(select {read})"), rows))
        .collect();
    let facts = [
        "(assert (d:1 :c/next d:2))",
        "(assert (d:2 :c/at* session:draft))",
        "(assert (d:2 :c/at* memory:notes))",
        "(assert (d:2 :c/at* channel:gone))",
        "(assert (d:2 :c/at* id:alice))",
    ];
    space.counts(selects, &facts).await
}

/// A concept of several fields that picks one of them and binds the layer
/// answers for each layer the facts are in, and says which.
async fn picks_a_record_in_each_layer<E: Writer>(mut space: Space<E>) -> Result<()> {
    space
        .submit(
            "(claim :s/score* :the app.s/score :as integer)
             (claim :s/name :the app.s/name :as text)
             (claim :o/score* :the app.o/score :as integer)
             (claim :o/top :the app.o/top :as {:rank integer :name text})
             (deduce (?t :o/score* ?r :in ?l) (?t :s/score* ?r :in ?l))
             (concept (?t :o/top {:rank ?r :name ?n} :in ?l)
               (?t :o/score* (max ?r) :in ?l) (?t :s/name ?n))",
        )
        .await?;
    let selects = [
        ("(?t :o/top {:rank ?r :name ?n} :in ?l)", 2),
        ("(?t :o/top {:rank 3 :name ?n} :in :session)", 1),
        ("(?t :o/top {:rank 2 :name ?n} :in :memory)", 1),
        ("(?t :o/top {:rank ?r :name ?n})", 1),
    ];
    let selects = selects
        .into_iter()
        .map(|(read, rows)| (format!("(select {read})"), rows))
        .collect();
    let facts = [
        r#"(assert (t:1 :s/name "ann")) (assert (t:1 :s/score* 1)) (assert (t:1 :s/score* 2))"#,
        "(assert (t:1 :s/score* 3 :in :session))",
    ];
    space.counts(selects, &facts).await
}

/// A circle of rules that keeps to the layer it reads: links n:1 to n:2 to
/// n:3 in the primary and n:3 to n:4 to n:5 in the session.
async fn reaches_within_each_layer<E: Writer>(mut space: Space<E>) -> Result<()> {
    space
        .submit(
            "(claim :d/link* :the app.d/link :as entity)
             (claim :o/reach* :the app.o/reach :as entity)
             (claim :o/ends* :the app.o/ends :as entity)
             (deduce (?x :o/reach* ?y :in ?l) (?x :d/link* ?y :in ?l))
             (deduce (?x :o/reach* ?z :in ?l)
               (?x :d/link* ?y :in ?l) (?y :o/reach* ?z :in ?l))
             (deduce (?x :o/ends* ?y :in ?l)
               (?x :o/reach* ?y :in ?l) (unless (?y :d/link* _ :in ?l)))",
        )
        .await?;
    let memory = "1-2 1-3 2-3";
    let session = "3-4 3-5 4-5";
    let every = "1-2 1-3 2-3 3-4 3-5 4-5";
    let reads = [
        ("(?x :o/reach* ?y)", memory),
        ("(?x :o/reach* ?y :in _)", every),
        ("(?x :o/reach* ?y :in :memory)", memory),
        ("(?x :o/reach* ?y :in :session)", session),
        ("(?x :o/reach* ?y :in ?l)", every),
        ("(?x :o/reach* n:5 :in ?l)", "3-5 4-5"),
        ("(?x :o/ends* ?y)", "1-3 2-3"),
        ("(?x :o/ends* ?y :in _)", "1-3 2-3 3-5 4-5"),
        ("(?x :o/ends* ?y :in :session)", "3-5 4-5"),
    ];
    let selects: Vec<_> = reads
        .iter()
        .map(|(read, _)| format!("(select {read})"))
        .collect();
    let facts = [
        "(assert (n:2 :d/link* n:3)) (assert (n:3 :d/link* n:4 :in :session))",
        "(assert (n:1 :d/link* n:2))",
        "(assert (n:4 :d/link* n:5 :in :session))",
    ];
    let answers = space.answers(&selects, &facts).await?;
    for ((read, expected), rows) in reads.iter().zip(answers) {
        let mut rows: Vec<_> = rows.iter().map(|row| said(row, false)).collect();
        rows.sort();
        assert_eq!(rows.join(" "), *expected, "{read}");
    }
    Ok(())
}

/// A read of a type on a circle gives the value of that type in each layer it
/// reads, though the rules conclude from the newest of any type there: `:k/x`
/// holds the texts, and never the numbers. A value two layers hold is read in
/// both.
async fn reads_a_type_on_a_circle_in_each_layer<E: Writer>(mut space: Space<E>) -> Result<()> {
    space
        .submit(
            "(claim :k/e :the xyz.k/e :as any) (claim :k/x :the xyz.k/x :as any)
             (deduce (?t :k/e ?v :in ?l) (?t :k/x ?v :in ?l))
             (deduce (?t :k/x ?v :in ?l) (?t :k/e ?v :in ?l))
             (claim :k/f :the xyz.k/f :as any) (claim :k/g :the xyz.k/g :as any)
             (deduce (?t :k/f ?v :in ?l) (?t :k/g ?v :in ?l))
             (deduce (?t :k/g ?v :in ?l) (?t :k/f ?v :in ?l))",
        )
        .await?;
    let reads = [
        ("(?t :k/e (integer ?v) :in ?l)", vec!["1", "2"]),
        ("(?t :k/e (text ?v) :in ?l)", vec!["\"x\"", "\"y\""]),
        ("(?t :k/e (integer ?v))", vec!["1"]),
        ("(?t :k/e (integer ?v) :in :session)", vec!["2"]),
        ("(?t :k/e (text ?v) :in :session)", vec!["\"y\""]),
        ("(?t :k/x (integer ?v) :in ?l)", vec![]),
        ("(?t :k/x (text ?v) :in ?l)", vec!["\"x\"", "\"y\""]),
        ("(?t :k/e ?v :in ?l)", vec!["\"x\"", "\"y\""]),
        ("(?t :k/f (integer ?v) :in ?l)", vec!["3", "3"]),
        ("(?t :k/f 3 :in ?l)", vec!["3", "3"]),
        ("(?t :k/f (integer ?v) :in _)", vec!["3"]),
    ];
    let selects: Vec<_> = (reads.iter())
        .map(|(read, _)| format!("(select {read})"))
        .collect();
    let facts = [
        "(assert (t:1 :k/e 1))",
        "(assert (t:1 :k/e \"x\"))",
        "(assert (t:1 :k/f 3)) (assert (t:1 :k/f 3 :in :session))",
        "(assert (t:1 :k/e 2 :in :session))",
        "(assert (t:1 :k/e \"y\" :in :session))",
    ];
    let answers = space.answers(&selects, &facts).await?;
    for ((read, values), rows) in reads.iter().zip(answers) {
        let (_, relation) = (read.split_once(' ')).context("a relation")?;
        let (relation, _) = relation.split_once(' ').context("a value")?;
        let expected: Vec<_> = (values.iter())
            .map(|value| format!("(t:1 {relation} {value})"))
            .collect();
        assert_eq!(rows, expected, "{read}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_type_on_a_circle_in_each_layer() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    reads_a_type_on_a_circle_in_each_layer(Space::over(env, branch).await?).await
}

#[dialog_common::test]
async fn it_concludes_in_the_layer_a_head_says() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    concludes_in_the_layer_a_head_says(Space::over(env, branch).await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_concludes_in_the_layer_a_head_says` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_concludes_in_the_layer_a_head_says_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, branch) = support::filesystem::branch(root.path()).await?;
    concludes_in_the_layer_a_head_says(Space::over(env, branch).await?).await
}

#[dialog_common::test]
async fn it_concludes_on_a_circle_in_what_it_names() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    concludes_on_a_circle_in_what_it_names(Space::over(env, branch).await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_concludes_on_a_circle_in_what_it_names` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_concludes_on_a_circle_in_what_it_names_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, branch) = support::filesystem::branch(root.path()).await?;
    concludes_on_a_circle_in_what_it_names(Space::over(env, branch).await?).await
}

#[dialog_common::test]
async fn it_picks_a_record_in_each_layer() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    picks_a_record_in_each_layer(Space::over(env, branch).await?).await
}

#[dialog_common::test]
async fn it_reaches_within_each_layer() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    reaches_within_each_layer(Space::over(env, branch).await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_reaches_within_each_layer` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reaches_within_each_layer_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, branch) = support::filesystem::branch(root.path()).await?;
    reaches_within_each_layer(Space::over(env, branch).await?).await
}

/// A concept that elects its record by a field, `(max ?rank)`, elects among
/// all that match, in memory. One that names a layer besides is refused at
/// the check; without the layer, or without the
/// election, it is accepted.
#[dialog_common::test]
fn it_refuses_an_electing_concept_that_names_a_layer() -> Result<()> {
    let concept = |rank: &str, layer: &str| {
        format!(
            "(claim :a/rank :the xyz.a/rank :as integer)
             (claim :a/best :the xyz.a/best :as {{:rank integer}})
             (concept (?t :a/best {{:rank {rank}}}{layer}) (?t :a/rank ?r))"
        )
    };
    let checked = check(&Analyzer::new()?, &concept("(max ?r)", " :in :session"));
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refusals.as_slice(), [refused]
            if matches!(&refused.refusal, Some(Error::Refused(said)) if said.contains("elects a record"))),
        "{refusals:?}"
    );
    for (rank, layer) in [("(max ?r)", ""), ("?r", " :in :session")] {
        let checked = check(&Analyzer::new()?, &concept(rank, layer));
        assert!(
            checked.refusals().next().is_none(),
            "{:?}",
            checked.diagnostics()
        );
    }
    Ok(())
}
