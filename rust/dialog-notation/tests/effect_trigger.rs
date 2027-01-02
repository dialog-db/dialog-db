//! An effect stored with a trigger, `:on`, fires on that relation and on no
//! other premise (R58, R60; the maintainer, 2026-12-13, Q21). So does every
//! effect an older build stored, and one written today that reads a command
//! or a single relation. One that reads no command and several relations
//! fires on each of them (`effect.rs`), so what is asked here of one of two
//! stored relations is written as the `induce` that names it.
//! What else its body reads is its circumstance, read when the trigger
//! fires it:
//!
//! - a premise that comes to hold later, asserted, derived, or written by
//!   another effect, fires nothing;
//! - a fact of the trigger fires it for that fact alone, however many older
//!   ones hold beside it;
//! - a trigger that is a concept fires when the concept comes to hold or
//!   changes, in a field the effect names or in another;
//! - an effect fires on what holds already as it is installed;
//! - an `induce` written with no `:on` fires on every premise.
//!
//! Each runs on the volatile and the filesystem providers, in the
//! session that installed the effect and after the branch is opened
//! again, and with an effect that a peer's data brought.

#![allow(deprecated)]

use anyhow::Result;
use dialog_corpus::{Entity, Relation, Statement as _};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, ApplyError, Step};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as AttributeRelation;
use dialog_query::query::Output as _;
use dialog_query::{Any, AttributeQuery, InductiveRule, Term};
use dialog_repository::{Branch, CommitError, Download};

#[path = "support/elects.rs"]
mod elects;
use elects::elects;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type Repository = dialog_repository::Repository<dialog_credentials::Credential>;

const CLAIMS: &str = r#"(concept :c/done :the app.c/done :as text)
(concept :c/note :the app.c/note :as text)
(concept :o/v :the app.o/v :as text)
(concept :o/hold :the app.o/hold :as boolean)
(concept :o/tag :the app.o/tag :as text)
(concept :o/out :the app.o/out :as text)
(concept :o/count :the app.o/count :as integer)
(concept :c/ready :the app.c/ready :as {:done text :note text})
(rule (deduce (?t :c/ready {:done ?d :note ?n})) (?t :c/done ?d) (?t :c/note ?n))
(concept :o/open :the app.o/open :as text)
(rule (deduce (?t :o/open* ?v)) (?t :o/v* ?v) (unless (?t :o/hold true)))"#;

/// The effect of #1339: what is done is taken out of `:o/v`.
const TAKES: &str = r#"(induce {:on :c/done
          :when #{(?x :c/done ?v) (?x :o/v* ?v)}
          :retract #{(?x :o/v* ?v)}} @name :app/e)"#;

/// `TAKES` with no trigger: the core `induce`.
const TAKES_ON_EITHER: &str = r#"(induce {:when #{(?x :c/done ?v) (?x :o/v* ?v)}
  :retract #{(?x :o/v* ?v)}})"#;

/// Copies what a thing holds when it is done.
const COPIES: &str = r#"(induce {:on :c/done
          :when #{(?x :c/done _) (?x :o/v* ?v) (unless (?x :o/out* ?v))}
          :assert #{(?x :o/out* ?v)}} @name :app/copy)"#;

/// The relation `head`, a fact as it is written, reads.
fn relation(head: &str) -> &str {
    head.split_whitespace().nth(1).unwrap_or_default()
}

/// The rows `select` answers.
async fn rows<E: Writer>(notebook: &mut Notebook<E>, select: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(select).await?.0)
}

/// The `:o/out` rows.
async fn out<E: Writer>(notebook: &mut Notebook<E>) -> Result<Vec<String>> {
    rows(notebook, "(select (?x :o/out* ?v))").await
}

/// The inductive rules `text` compiles to beside `CLAIMS`.
fn induced(text: &str) -> Result<Vec<InductiveRule>> {
    let mut analyzer = Analyzer::new()?;
    let landed = check(&analyzer, CLAIMS);
    analyzer.applied(&landed);
    let checked = check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("{text} is refused: {}", refused.message);
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Induce(rule) => Some(rule.rule.clone()),
            _ => None,
        })
        .collect())
}

/// How an effect comes to a branch.
#[derive(Clone, Copy, Debug)]
enum Installed {
    /// Submitted to the notebook that goes on writing.
    Live,
    /// Submitted, and the branch opened again.
    Reopened,
    /// Arrived as what a peer stored: the facts an effect stored before
    /// this release holds too, its index naming every premise.
    Synced,
}

const INSTALLED: [Installed; 3] = [Installed::Live, Installed::Reopened, Installed::Synced];

/// A notebook on a branch of `repository` of its own, holding `CLAIMS`
/// and `rules`, come as `installed` says.
async fn holding<S: PeerSpace + 'static>(
    operator: &Peer<S, Session>,
    repository: &Repository,
    rules: &str,
    installed: Installed,
) -> Result<Notebook<Peer<S, Session>>>
where
    Peer<S, Session>: Writer,
{
    let name = dialog_peer::helpers::unique_name("branch");
    let open = || repository.branch(name.clone()).open().perform(operator);
    let mut notebook = Notebook::on(operator.clone(), open().await?)?;
    match installed {
        Installed::Live => {
            notebook.submit(&format!("{CLAIMS}\n{rules}")).await?;
        }
        Installed::Reopened => {
            notebook.submit(&format!("{CLAIMS}\n{rules}")).await?;
            notebook = Notebook::on(operator.clone(), open().await?)?;
            notebook.submit(CLAIMS).await?;
        }
        Installed::Synced => {
            notebook.submit(CLAIMS).await?;
            let mut changes = dialog_corpus::Changes::new();
            for rule in induced(rules)? {
                rule.assert(&mut changes);
            }
            dialog_repository::helpers::arrive(&notebook.branch, operator, changes).await?;
            notebook.branch.refresh(operator).await?;
            // The commit that finds the rules arrived installs them.
            notebook.submit("(assert (x:0 :c/note \"-\"))").await?;
        }
    }
    Ok(notebook)
}

/// #1339 as written, and an `induce` with no trigger beside it.
async fn fires_on_its_head<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let held = "(select (?x :o/v* ?v))";
    for installed in INSTALLED {
        for (rule, premise_fires) in [(TAKES, false), (TAKES_ON_EITHER, true)] {
            let mut n = holding(&operator, &repository, rule, installed).await?;
            n.submit(r#"(assert (x:1 :o/v* "a"))"#).await?;
            n.submit(r#"(assert (x:1 :c/done "a"))"#).await?;
            assert_eq!(
                rows(&mut n, held).await?,
                Vec::<String>::new(),
                "{installed:?}: the head comes last: {rule}"
            );
            n.submit(r#"(assert (x:2 :c/done "a"))"#).await?;
            n.submit(r#"(assert (x:2 :o/v* "a"))"#).await?;
            let stays = vec![r#"(x:2 :o/v* "a")"#.to_string()];
            assert_eq!(
                rows(&mut n, held).await?,
                if premise_fires { vec![] } else { stays },
                "{installed:?}: the head comes first: {rule}"
            );
        }
    }
    Ok(())
}

/// Both facts in one commit are read together, in either order.
async fn sees_what_is_written_with_it<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for installed in INSTALLED {
        let mut n = holding(&operator, &repository, COPIES, installed).await?;
        n.submit(r#"(assert (x:1 :c/done "d")) (assert (x:1 :o/v* "a"))"#)
            .await?;
        n.submit(r#"(assert (x:2 :o/v* "b")) (assert (x:2 :c/done "d"))"#)
            .await?;
        assert_eq!(
            out(&mut n).await?,
            [r#"(x:1 :o/out* "a")"#, r#"(x:2 :o/out* "b")"#],
            "{installed:?}"
        );
    }
    Ok(())
}

/// Two things were done before; what they hold since fires nothing, and
/// when one is done again the effect writes for that one alone.
async fn writes_for_the_touched_row_alone<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for installed in INSTALLED {
        let mut n = holding(&operator, &repository, COPIES, installed).await?;
        n.submit(r#"(assert (x:1 :c/done "d")) (assert (x:2 :c/done "d"))"#)
            .await?;
        n.submit(r#"(assert (x:1 :o/v* "a")) (assert (x:2 :o/v* "b"))"#)
            .await?;
        assert_eq!(out(&mut n).await?, Vec::<String>::new(), "{installed:?}");
        n.submit(r#"(assert (x:2 :c/done "again"))"#).await?;
        let second = r#"(x:2 :o/out* "b")"#;
        assert_eq!(out(&mut n).await?, [second], "{installed:?}: a new value");
        n.submit(r#"(assert (x:3 :c/done "d")) (assert (x:3 :o/v* "c"))"#)
            .await?;
        let third = r#"(x:3 :o/out* "c")"#;
        assert_eq!(
            out(&mut n).await?,
            [second, third],
            "{installed:?}: a third"
        );
        n.submit(r#"(assert (x:1 :c/done "d"))"#).await?;
        assert_eq!(
            out(&mut n).await?,
            [r#"(x:1 :o/out* "a")"#, second, third],
            "{installed:?}: a held fact asserted again fires, as it did"
        );
    }
    Ok(())
}

/// A premise that comes to hold as a concept derives, or as another effect
/// writes it, fires nothing. An `unless` that is lifted completes the match of
/// an effect that names all else it reads, and fires it.
async fn no_other_premise_fires<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let lifted = r#"(rule (?x :c/done ?d) @name :app/unless
        (unless (?x :o/hold true)) (unless (?x :o/out* ?d)) (assert (?x :o/out* ?d)))"#;
    let derived = r#"(induce {:on :c/done
          :when #{(?x :c/done ?d) (?x :o/open* ?v) (unless (?x :o/out* ?v))}
          :assert #{(?x :o/out* ?v)}} @name :app/derived)"#;
    let written = r#"(rule (?x :c/done ?d) @name :app/first (unless (?x :o/v* ?d)) (assert (?x :o/v* ?d)))
        (induce {:on :c/done
          :when #{(?x :c/done ?d) (?x :o/v* ?v) (unless (?x :o/out* ?v))}
          :assert #{(?x :o/out* ?v)}} @name :app/second)"#;
    for installed in INSTALLED {
        let mut n = holding(&operator, &repository, lifted, installed).await?;
        n.submit(r#"(assert (x:1 :o/hold true)) (assert (x:1 :c/done "d"))"#)
            .await?;
        assert_eq!(out(&mut n).await?, Vec::<String>::new(), "{installed:?}");
        n.submit("(retract (x:1 :o/hold true))").await?;
        assert_eq!(
            out(&mut n).await?,
            [r#"(x:1 :o/out* "d")"#],
            "{installed:?}: its guard is lifted"
        );

        let mut n = holding(&operator, &repository, derived, installed).await?;
        n.submit(
            r#"(assert (x:1 :o/hold true)) (assert (x:1 :c/done "d")) (assert (x:1 :o/v* "a"))"#,
        )
        .await?;
        n.submit("(retract (x:1 :o/hold true))").await?;
        assert_eq!(out(&mut n).await?, Vec::<String>::new(), "{installed:?}");
        n.submit(r#"(assert (x:1 :c/done "e"))"#).await?;
        assert_eq!(
            out(&mut n).await?,
            [r#"(x:1 :o/out* "a")"#],
            "{installed:?}"
        );

        let mut n = holding(&operator, &repository, written, installed).await?;
        n.submit(r#"(assert (x:1 :c/done "d"))"#).await?;
        assert_eq!(
            rows(&mut n, "(select (?x :o/v* ?v))").await?,
            [r#"(x:1 :o/v* "d")"#],
            "{installed:?}"
        );
        assert_eq!(
            out(&mut n).await?,
            Vec::<String>::new(),
            "{installed:?}: what an effect writes in answer comes a round later"
        );
    }
    Ok(())
}

/// A concept in the head fires as it comes to hold and as it changes, in
/// the field the effect names and in the other, for the entity it
/// changed for; no retraction, and no other premise, fires it.
async fn fires_on_a_concept<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let ready = r#"(induce {:on :c/ready
          :when #{(?x :c/ready {:done ?d}) (?x :o/v* ?v) (unless (?x :o/out* ?v))}
          :assert #{(?x :o/out* ?v)}} @name :app/ready)"#;
    for installed in INSTALLED {
        let mut n = holding(&operator, &repository, ready, installed).await?;
        n.submit(
            r#"(assert (x:1 :c/done "d")) (assert (x:1 :c/note "n"))
               (assert (x:2 :c/done "d")) (assert (x:2 :o/v* "b"))"#,
        )
        .await?;
        n.submit(r#"(assert (x:1 :o/v* "a"))"#).await?;
        assert_eq!(
            out(&mut n).await?,
            Vec::<String>::new(),
            "{installed:?}: the first is ready with no value, the second is not"
        );
        n.submit(r#"(assert (x:2 :c/note "n"))"#).await?;
        let second = r#"(x:2 :o/out* "b")"#;
        assert_eq!(out(&mut n).await?, [second], "{installed:?}: comes to hold");
        n.submit(r#"(assert (x:1 :c/note "m"))"#).await?;
        assert_eq!(
            out(&mut n).await?,
            [r#"(x:1 :o/out* "a")"#, second],
            "{installed:?}: the field not named"
        );
        n.submit(r#"(assert (x:1 :o/v* "c")) (assert (x:2 :o/v* "d"))"#)
            .await?;
        assert_eq!(out(&mut n).await?.len(), 2, "{installed:?}");
        n.submit(r#"(retract (x:1 :c/note "m"))"#).await?;
        assert_eq!(out(&mut n).await?.len(), 2, "{installed:?}: a retraction");
        n.submit(r#"(assert (x:2 :c/done "e"))"#).await?;
        assert_eq!(
            out(&mut n).await?,
            [r#"(x:1 :o/out* "a")"#, second, r#"(x:2 :o/out* "d")"#],
            "{installed:?}: the field named"
        );
    }
    Ok(())
}

/// Facts that arrive, raw or from a peer, fire an effect as facts of a
/// commit do, at the next one: a stored head, and a derived one, for
/// what arrived alone.
async fn fires_on_what_arrives<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let ready = r#"(induce {:on :c/ready
          :when #{(?x :c/ready {:done ?d}) (?x :o/v* ?v) (unless (?x :o/out* ?v))}
          :assert #{(?x :o/out* ?v)}} @name :app/ready)"#;
    for (rule, arrives) in [(COPIES, "app.c/done"), (ready, "app.c/note")] {
        let mut n = holding(&operator, &repository, rule, Installed::Live).await?;
        n.submit(
            r#"(assert (x:1 :c/done "d")) (assert (x:1 :c/note "n"))
               (assert (x:2 :c/done "d"))"#,
        )
        .await?;
        n.submit(r#"(assert (x:1 :o/v* "a")) (assert (x:2 :o/v* "b"))"#)
            .await?;
        assert_eq!(out(&mut n).await?, Vec::<String>::new());
        let mut changes = dialog_corpus::Changes::new();
        dialog_corpus::Update::associate(
            &mut changes,
            arrives.parse()?,
            "x:2".parse()?,
            dialog_corpus::Value::String("new".into()),
            dialog_corpus::Cardinality::Many,
        );
        dialog_repository::helpers::arrive(&n.branch, &operator, changes).await?;
        n.branch.refresh(&operator).await?;
        n.submit(r#"(assert (x:9 :o/hold true))"#).await?;
        assert_eq!(out(&mut n).await?, [r#"(x:2 :o/out* "b")"#], "{rule}");
    }
    Ok(())
}

/// A retraction of a whole cell of the trigger's own relation reads the
/// cell to empty it, and is no premise that fires.
async fn the_cell_it_retracts_fires_nothing<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    // `?x` done is what fires; `?y`, named by its note, is emptied.
    let rule = r#"(induce {:on :c/done
          :when #{(?x :c/done "all") (?y :o/hold true) (unless (?y :o/out* "emptied"))}
          :assert #{(?y :o/out* "emptied")}
          :retract #{(?y :c/done _)}} @name :app/empties)"#;
    for installed in INSTALLED {
        let mut n = holding(&operator, &repository, rule, installed).await?;
        n.submit(r#"(assert (x:1 :c/done "all"))"#).await?;
        n.submit("(assert (x:2 :o/hold true))").await?;
        n.submit(r#"(assert (x:2 :c/done "one"))"#).await?;
        assert_eq!(
            out(&mut n).await?,
            Vec::<String>::new(),
            "{installed:?}: the head, `all`, is old"
        );
        n.submit(r#"(assert (x:3 :c/done "all"))"#).await?;
        assert_eq!(
            out(&mut n).await?,
            [r#"(x:2 :o/out* "emptied")"#],
            "{installed:?}"
        );
        assert_eq!(
            rows(&mut n, r#"(select (?x :c/done ?d))"#).await?,
            [r#"(x:1 :c/done "all")"#, r#"(x:3 :c/done "all")"#],
            "{installed:?}"
        );
    }
    Ok(())
}

/// A ring closed through another premise ends once an effect fires on
/// its head alone, so the commit that installs it lands; one closed
/// through the heads is refused, and writes nothing.
async fn a_ring_through_its_heads_is_refused<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let counts = r#"(induce {:on :c/done
          :when #{(?x :c/done _) (?x :o/count ?n) ({:of ?n :with 1} math-sum ?m)}
          :assert #{(?x :o/count ?m)}} @name :app/count)"#;
    let ring = r#"(rule (?x :o/count ?n) @name :app/ring
        ({:of ?n :with 1} math-sum ?m) (assert (?x :o/count ?m)))"#;
    let facts = r#"(assert (x:1 :o/count 0)) (assert (x:1 :c/done "d"))"#;
    let count = "(select (?x :o/count ?n))";

    let mut n = holding(&operator, &repository, "", Installed::Live).await?;
    n.submit(&format!("{counts}\n{facts}")).await?;
    assert_eq!(rows(&mut n, count).await?, ["(x:1 :o/count 1)"]);
    n.submit(r#"(assert (x:1 :c/done "e"))"#).await?;
    assert_eq!(rows(&mut n, count).await?, ["(x:1 :o/count 2)"]);

    let mut n = holding(&operator, &repository, "", Installed::Live).await?;
    let refused = n.submit(&format!("{ring}\n{facts}")).await;
    let error = refused.err();
    assert!(
        matches!(
            error.as_ref().and_then(|error| error.downcast_ref()),
            Some(ApplyError::Commit(CommitError::InductionDivergence(_)))
        ),
        "{error:?}"
    );
    assert_eq!(rows(&mut n, count).await?, Vec::<String>::new());
    Ok(())
}

/// An effect needing two facts that may come in either order: fired by
/// one it ships only where the address came first; fired by the concept
/// of the two it ships at the second, whichever that is, and once.
async fn fires_when_the_second_of_two_comes<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let claims = "(concept :order/paid :the app.order/paid :as boolean)
        (concept :order/address :the app.order/address :as text)
        (concept :order/shipping :the app.order/shipping :as text)
        (concept :order/shipped :the app.order/shipped :as integer)";
    let on_paid = "(induce {:on :order/paid
          :when #{(?x :order/paid true) (?x :order/address ?a) (unless (?x :order/shipping ?a))}
          :assert #{(?x :order/shipping ?a)}} @name :app/ship)";
    let on_ready = "(concept :order/ready :the app.order/ready :as {:address text})
                    (rule (deduce (?x :order/ready {:address ?a}))
  (?x :order/paid true)
  (?x :order/address ?a))
(rule (?x :order/ready {:address ?a}) @name :app/ship
  (unless (?x :order/shipping ?a)) (assert (?x :order/shipping ?a)))";
    // Counts each firing.
    let counts = "(induce {:on :order/ready
          :when #{(?x :order/ready {:address ?a}) (?x :order/shipped ?n) ({:of ?n :with 1} math-sum ?m)}
          :assert #{(?x :order/shipped ?m)}} @name :app/count)";
    let ready = format!("{on_ready}\n{counts}");
    let paid = |x: &str| format!("(assert ({x} :order/paid true))");
    let address = |x: &str| format!(r#"(assert ({x} :order/address "here"))"#);
    for (rules, both) in [(on_paid, false), (ready.as_str(), true)] {
        let name = dialog_peer::helpers::unique_name("branch");
        let branch = repository.branch(name).open().perform(&operator).await?;
        let mut n = Notebook::on(operator.clone(), branch)?;
        n.submit(&format!("{claims}\n{rules}")).await?;
        n.submit("(assert (x:1 :order/shipped 0)) (assert (x:2 :order/shipped 0))")
            .await?;
        n.submit(&address("x:1")).await?;
        n.submit(&paid("x:2")).await?;
        let shipping = "(select (?x :order/shipping ?a))";
        assert_eq!(rows(&mut n, shipping).await?, Vec::<String>::new());
        n.submit(&paid("x:1")).await?;
        n.submit(&address("x:2")).await?;
        let (first, second) = (
            r#"(x:1 :order/shipping "here")"#.to_string(),
            r#"(x:2 :order/shipping "here")"#.to_string(),
        );
        let expected = if both {
            vec![first, second]
        } else {
            vec![first]
        };
        assert_eq!(rows(&mut n, shipping).await?, expected, "{rules}");
        if both {
            n.submit("(assert (x:3 :order/shipped 0))").await?;
            assert_eq!(
                rows(&mut n, "(select (?x :order/shipped ?n))").await?,
                [
                    "(x:1 :order/shipped 1)",
                    "(x:2 :order/shipped 1)",
                    "(x:3 :order/shipped 0)"
                ],
                "each fires once"
            );
        }
    }
    Ok(())
}

/// A derived head that comes to hold as an `unless` in its deduction
/// clears fires; a retraction of the head's own fact fires nothing.
async fn a_retraction_fires_what_it_derives<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let opened = r#"(rule (?x :o/open* ?v) @name :app/opened
        (unless (?x :o/out* ?v)) (assert (?x :o/out* ?v)))"#;
    for installed in INSTALLED {
        let mut n = holding(&operator, &repository, opened, installed).await?;
        n.submit(
            r#"(assert (x:1 :o/hold true)) (assert (x:1 :o/v* "a"))
               (assert (x:2 :o/hold true)) (assert (x:2 :o/v* "b"))"#,
        )
        .await?;
        assert_eq!(out(&mut n).await?, Vec::<String>::new(), "{installed:?}");
        n.submit("(retract (x:1 :o/hold true))").await?;
        assert_eq!(
            out(&mut n).await?,
            [r#"(x:1 :o/out* "a")"#],
            "{installed:?}"
        );

        // Two values of the head, and the effect's write taken back: a
        // firing on the value left would write it again.
        let copies = COPIES.replace(":c/done", ":o/tag*");
        let mut n = holding(&operator, &repository, &copies, installed).await?;
        n.submit(
            r#"(assert (x:1 :o/v* "a"))
               (assert (x:1 :o/tag* "s")) (assert (x:1 :o/tag* "t"))"#,
        )
        .await?;
        assert_eq!(
            out(&mut n).await?,
            [r#"(x:1 :o/out* "a")"#],
            "{installed:?}"
        );
        n.submit(r#"(retract (x:1 :o/out* "a"))"#).await?;
        n.submit(r#"(retract (x:1 :o/tag* "s"))"#).await?;
        assert_eq!(out(&mut n).await?, Vec::<String>::new(), "{installed:?}");
    }
    Ok(())
}

/// An effect fires on what holds already at the commit that installs it:
/// the one submitting it, or the first after a pull that brought it.
async fn fires_on_what_holds_when_installed<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let facts = r#"(assert (x:1 :c/done "d")) (assert (x:1 :o/v* "a"))"#;
    let mut n = holding(&operator, &repository, "", Installed::Live).await?;
    n.submit(facts).await?;
    n.submit(COPIES).await?;
    assert_eq!(out(&mut n).await?, [r#"(x:1 :o/out* "a")"#]);

    let mut n = holding(&operator, &repository, "", Installed::Live).await?;
    n.submit(facts).await?;
    let from = holding(&operator, &repository, COPIES, Installed::Live).await?;
    n.branch
        .set_upstream(&from.branch)
        .perform(&operator)
        .await?;
    n.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&operator)
        .await?;
    n.branch.refresh(&operator).await?;
    n.submit("(assert (x:9 :o/hold true))").await?;
    assert_eq!(out(&mut n).await?, [r#"(x:1 :o/out* "a")"#]);
    Ok(())
}

/// `the` of `of`, `is`, written into `layer`, or the primary.
fn text(layer: Option<&str>, the: &str, of: &str, is: &str) -> Result<dialog_corpus::Changes> {
    use dialog_corpus::Update as _;
    let mut changes = dialog_corpus::Changes::new();
    let is = dialog_corpus::Value::String(is.into());
    let many = dialog_corpus::Cardinality::Many;
    match layer {
        Some(layer) => changes.associate_in(layer.parse()?, the.parse()?, of.parse()?, is, many),
        None => changes.associate(the.parse()?, of.parse()?, is, many),
    }
    Ok(changes)
}

/// A trigger row a pull brings in a durable layer fires at the first
/// commit through the stack after it, as one in the primary does, for a
/// head read in the layer, in any layer, and derived from any layer; and
/// it fires though this replica wrote the layer too, before the pull or
/// in the commit after it, whichever of the two trees the layer reads.
async fn fires_on_what_a_layer_receives<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    use dialog_repository::{Download, LayerDeclaration, LayerType};
    let heads = [
        ("(?x :c/done ?k :in memory:a)", "app.c/done"),
        ("(?x :c/done ?k :in _)", "app.c/done"),
        ("(?x :o/any* ?k :in _)", "app.o/tag"),
    ];
    let derives = "(concept :o/any :the app.o/any :as text)\n(rule (deduce (?t :o/any* ?v)) (?t :o/tag* ?v :in _))";
    for (head, the) in heads {
        for ours in ["none", "before", "after", "both"] {
            let case = format!("{head}, this replica writes the layer: {ours}");
            let on = relation(head);
            let rule = format!(
                "{derives}\n(induce {{:on {on}
          :when #{{{head} (?x :o/v* ?v) (unless (?x :o/out* ?v))}}
          :assert #{{(?x :o/out* ?v)}}}} @name :app/copy)"
            );
            let main = holding(&operator, &repository, &rule, Installed::Live).await?;
            let stack = main.branch.stack().perform(&operator).await?;
            stack
                .assert(LayerDeclaration::new(
                    "memory:a".parse()?,
                    LayerType::Branch,
                ))
                .perform(&operator)
                .await?;
            let mut two = holding(&operator, &repository, "", Installed::Live).await?;
            two.branch
                .set_upstream(&main.branch)
                .perform(&operator)
                .await?;
            let pull = || two.branch.pull(Download::MinimalRanges).perform(&operator);
            pull().await?;
            two.branch.refresh(&operator).await?;
            let theirs = two.branch.stack().perform(&operator).await?;
            theirs
                .assert(text(None, "app.o/v", "x:1", "two")?)
                .assert(text(None, "app.o/v", "x:2", "own")?)
                .perform(&operator)
                .await?;
            // More commits than the other side's, so this replica's claim
            // of the layer is the newer in one case and the older in
            // another.
            if matches!(ours, "before" | "both") {
                for is in ["m1", "m2", "m3"] {
                    theirs
                        .assert(text(Some("memory:a"), the, "x:2", is)?)
                        .perform(&operator)
                        .await?;
                }
                two.branch
                    .transaction()
                    .assert({
                        let mut fired = dialog_corpus::Changes::new();
                        dialog_corpus::Update::dissociate(
                            &mut fired,
                            "app.o/out".parse()?,
                            "x:2".parse()?,
                            dialog_corpus::Value::String("own".into()),
                        );
                        fired
                    })
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await?;
            }

            main.branch.refresh(&operator).await?;
            let stack = main.branch.stack().perform(&operator).await?;
            stack
                .assert(text(Some("memory:a"), the, "x:1", "m")?)
                .perform(&operator)
                .await?;
            pull().await?;
            two.branch.refresh(&operator).await?;
            let theirs = two.branch.stack().perform(&operator).await?;
            let layer = matches!(ours, "after" | "both").then_some("memory:a");
            theirs
                .assert(text(layer, "app.c/note", "x:9", "j")?)
                .perform(&operator)
                .await?;
            // Nothing arrives at the next.
            let theirs = two.branch.stack().perform(&operator).await?;
            theirs
                .assert(text(None, "app.c/note", "x:9", "k")?)
                .perform(&operator)
                .await?;
            two.branch.refresh(&operator).await?;
            assert_eq!(out(&mut two).await?, [r#"(x:1 :o/out* "two")"#], "{case}");
        }
    }
    Ok(())
}

/// A relation holds a text beside a number, and an effect fires on the
/// text. It answers alike wherever the two are written: in the primary, in
/// a durable layer and in a session layer, where a write takes the place
/// of a value of its own type alone and the later commit is the one read
/// (#1381). A number fires nothing and leaves the text, and a text the
/// cell had before the one it holds fires when it is written once more.
async fn fires_on_the_written_type_in_every_layer<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    use dialog_corpus::{Cardinality, Update as _, Value};
    use dialog_repository::{LayerDeclaration, LayerType};
    let claims = "(concept :m/text :the app.m/v :as text)
        (concept :o/any :the app.o/any :as text)
        (rule (deduce (?t :o/any ?v)) (?t :m/text ?v :in _))";
    let claims = elects("", claims);
    let written = |is: &str| Value::String(is.into());
    for head in ["(?x :m/text ?k :in _)", "(?x :o/any ?k :in _)"] {
        for layer in [None, Some("memory:a"), Some("session:"), Some("session:s")] {
            let on = relation(head);
            let rule = format!(
                "{claims}\n(induce {{:on {on}
          :when #{{{head} (?x :o/v* _ :in _) (unless (?x :o/out* ?k))}}
          :assert #{{(?x :o/out* ?k)}}}} @name :app/copy)"
            );
            let mut n = holding(&operator, &repository, &rule, Installed::Live).await?;
            let stack = n.branch.stack().perform(&operator).await?;
            let declared = LayerDeclaration::new("memory:a".parse()?, LayerType::Branch);
            stack.assert(declared).perform(&operator).await?;
            stack
                .assert(text(None, "app.o/v", "x:1", "held")?)
                .perform(&operator)
                .await?;
            let steps = [
                ("a text", written("a"), Some("a")),
                ("a number beside it", Value::SignedInt(1), None),
                ("another text", written("b"), Some("b")),
                ("another number", Value::SignedInt(2), None),
                ("the first text again", written("a"), Some("a")),
            ];
            for (step, is, fired) in steps {
                let case = format!("{head}, written in {layer:?}: {step}");
                let mut changes = dialog_corpus::Changes::new();
                let (the, of) = ("app.m/v".parse()?, "x:1".parse()?);
                match layer {
                    Some(at) => changes.associate_in(at.parse()?, the, of, is, Cardinality::One),
                    None => changes.associate(the, of, is, Cardinality::One),
                }
                stack.assert(changes).perform(&operator).await?;
                n.branch.refresh(&operator).await?;
                let expected: Vec<String> = fired
                    .iter()
                    .map(|k| format!(r#"(x:1 :o/out* "{k}")"#))
                    .collect();
                assert_eq!(out(&mut n).await?, expected, "{case}");
                // Taken away, so the next step shows what it wrote itself.
                if let Some(k) = fired {
                    let mut taken = dialog_corpus::Changes::new();
                    taken.dissociate("app.o/out".parse()?, "x:1".parse()?, written(k));
                    stack.assert(taken).perform(&operator).await?;
                    n.branch.refresh(&operator).await?;
                    assert_eq!(out(&mut n).await?, Vec::<String>::new(), "{case}, taken");
                }
            }
        }
    }
    Ok(())
}

/// The deductive rules of `out` retracted and those of `into` installed,
/// each checked after `claims`.
fn swap(claims: &str, out: &str, into: &str) -> Result<dialog_corpus::Changes> {
    use dialog_corpus::Statement as _;
    let mut changes = dialog_corpus::Changes::new();
    for (rules, retracted) in [(out, true), (into, false)] {
        let mut analyzer = Analyzer::new()?;
        let landed = check(&analyzer, CLAIMS);
        analyzer.applied(&landed);
        let landed = check(&analyzer, claims);
        analyzer.applied(&landed);
        for step in check(&analyzer, rules).steps() {
            if let Step::Deduce(rule) = step {
                match retracted {
                    true => rule.rule.clone().retract(&mut changes),
                    false => rule.rule.clone().assert(&mut changes),
                }
            }
        }
    }
    Ok(changes)
}

/// A derived head that comes to hold as a pull takes a deductive rule out
/// fires at the first commit after it. One retracted by the commit itself
/// does not yet ([`answers_with_a_rule_the_commit_retracts`]).
async fn fires_as_a_pull_retracts_a_rule<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let claims = "(concept :o/blocked :the app.o/blocked :as text)";
    let noted = "(rule (deduce (?t :o/blocked ?v)) (?t :c/note ?v))";
    let done = "(rule (deduce (?t :o/blocked ?v)) (?t :c/done ?v))";
    let free = r#"(concept :o/free :the app.o/free :as text)
                  (rule (deduce (?t :o/free* ?v)) (?t :o/v* ?v) (unless (?t :o/blocked "blk")))
        (rule (?x :o/free* ?k) @name :app/free (unless (?x :o/out* ?k)) (assert (?x :o/out* ?k)))"#;
    for into in ["", done] {
        let rules = format!("{claims}\n{noted}\n{free}");
        let mut n = holding(&operator, &repository, &rules, Installed::Live).await?;
        n.submit(r#"(assert (x:1 :c/note "blk")) (assert (x:1 :o/v* "1"))"#)
            .await?;
        assert_eq!(out(&mut n).await?, Vec::<String>::new());
        let arrives = swap(claims, noted, into)?;
        dialog_repository::helpers::arrive(&n.branch, &operator, arrives).await?;
        n.branch.refresh(&operator).await?;
        n.submit("(assert (x:9 :o/hold true))").await?;
        assert_eq!(out(&mut n).await?, [r#"(x:1 :o/out* "1")"#], "{into}");
    }

    // Two rules derive a relation of one value, and the one that stood
    // over the other goes.
    let effect = "(rule (?x :o/blocked ?k) @name :app/blocked (unless (?x :o/out* ?k)) (assert (?x :o/out* ?k)))";
    let rules = format!("{claims}\n{noted}\n{done}\n{effect}");
    let mut n = holding(&operator, &repository, &rules, Installed::Live).await?;
    n.submit(r#"(assert (x:1 :c/note "note")) (assert (x:1 :c/done "done"))"#)
        .await?;
    let stood = out(&mut n).await?;
    let goes = match stood.as_slice() {
        [row] if row == r#"(x:1 :o/out* "note")"# => noted,
        [row] if row == r#"(x:1 :o/out* "done")"# => done,
        rows => panic!("one value stands: {rows:?}"),
    };
    let arrives = swap(claims, goes, "")?;
    dialog_repository::helpers::arrive(&n.branch, &operator, arrives).await?;
    n.branch.refresh(&operator).await?;
    n.submit("(assert (x:9 :o/hold true))").await?;
    assert_eq!(
        out(&mut n).await?,
        [r#"(x:1 :o/out* "done")"#, r#"(x:1 :o/out* "note")"#]
    );
    Ok(())
}

/// A derived head that comes to hold as a pull brings the deductive rule
/// that concludes it, over facts this replica held before.
async fn fires_as_a_pull_installs_a_rule<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let claims = "(concept :o/blocked :the app.o/blocked :as text)";
    let effect = "(rule (?x :o/blocked ?k) @name :app/blocked (unless (?x :o/out* ?k)) (assert (?x :o/out* ?k)))";
    let noted = "(rule (deduce (?t :o/blocked ?v)) (?t :c/note ?v))";
    let both = "(rule (deduce (?t :o/blocked ?v)) (?t :c/note ?v) (?t :o/v* ?v))";
    // Where the first rule concluded it before, the copy taken back is made
    // again at once, and the second rule that says the same changes nothing.
    for (held, arrives) in [("", noted), ("", both), (noted, both)] {
        let rules = format!("{claims}\n{held}\n{effect}");
        let mut n = holding(&operator, &repository, &rules, Installed::Live).await?;
        n.submit(r#"(assert (x:1 :c/note "n")) (assert (x:1 :o/v* "n"))"#)
            .await?;
        let before = out(&mut n).await?;
        assert_eq!(before.is_empty(), held.is_empty(), "{before:?}");
        n.submit(r#"(retract (x:1 :o/out* "n"))"#).await?;
        let changes = swap(claims, "", arrives)?;
        dialog_repository::helpers::arrive(&n.branch, &operator, changes).await?;
        n.branch.refresh(&operator).await?;
        n.submit("(assert (x:9 :o/hold true))").await?;
        assert_eq!(
            out(&mut n).await?,
            [r#"(x:1 :o/out* "n")"#],
            "{held} then {arrives}"
        );
    }
    Ok(())
}

/// A body that needs a fact of each side of a layer two replicas wrote
/// finds both at the first commit after the pull, whichever claim of the
/// layer is the newer.
async fn fires_across_a_layer_both_wrote<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    use dialog_repository::{Download, LayerDeclaration, LayerType};
    for (ours, theirs) in [(1, 4), (4, 1)] {
        let rule = "(induce {:on :c/done
          :when #{(?x :c/done ?k :in _) (?x :o/v* ?v :in _) (unless (?x :o/out* ?v))}
          :assert #{(?x :o/out* ?v)}} @name :app/copy)";
        let main = holding(&operator, &repository, rule, Installed::Live).await?;
        let stack = main.branch.stack().perform(&operator).await?;
        let layer = LayerDeclaration::new("memory:a".parse()?, LayerType::Branch);
        stack.assert(layer).perform(&operator).await?;
        let mut two = holding(&operator, &repository, "", Installed::Live).await?;
        let upstream = two.branch.set_upstream(&main.branch);
        upstream.perform(&operator).await?;
        let pull = || two.branch.pull(Download::MinimalRanges).perform(&operator);
        pull().await?;
        for (branch, writes, the, of, is) in [
            (&two.branch, ours, "app.o/v", "x:1", "held"),
            (&main.branch, theirs, "app.c/done", "x:1", "m"),
        ] {
            branch.refresh(&operator).await?;
            let stack = branch.stack().perform(&operator).await?;
            stack
                .assert(text(Some("memory:a"), the, of, is)?)
                .perform(&operator)
                .await?;
            for at in 1..writes {
                stack
                    .assert(text(
                        Some("memory:a"),
                        "app.c/note",
                        "x:9",
                        &at.to_string(),
                    )?)
                    .perform(&operator)
                    .await?;
            }
        }
        pull().await?;
        two.branch.refresh(&operator).await?;
        let stack = two.branch.stack().perform(&operator).await?;
        stack
            .assert(text(None, "app.c/note", "x:9", "j")?)
            .perform(&operator)
            .await?;
        two.branch.refresh(&operator).await?;
        let case = format!("{ours} commits here, {theirs} there");
        assert_eq!(out(&mut two).await?, [r#"(x:1 :o/out* "held")"#], "{case}");
    }
    Ok(())
}

/// Two replicas of a branch with `memory:a`, `rule` stored: `main`, and
/// `two`, which tracks it and holds what it held.
async fn replicas<S: PeerSpace + 'static>(
    operator: &Peer<S, Session>,
    repository: &Repository,
    rule: &str,
) -> Result<[Notebook<Peer<S, Session>>; 2]>
where
    Peer<S, Session>: Writer,
{
    use dialog_repository::{Download, LayerDeclaration, LayerType};
    let main = holding(operator, repository, rule, Installed::Live).await?;
    let stack = main.branch.stack().perform(operator).await?;
    let layer = LayerDeclaration::new("memory:a".parse()?, LayerType::Branch);
    stack.assert(layer).perform(operator).await?;
    main.branch.refresh(operator).await?;
    let two = holding(operator, repository, "", Installed::Live).await?;
    let upstream = two.branch.set_upstream(&main.branch);
    upstream.perform(operator).await?;
    let pull = two.branch.pull(Download::MinimalRanges);
    pull.perform(operator).await?;
    two.branch.refresh(operator).await?;
    Ok([main, two])
}

/// `changes` committed through a stack of `branch` opened for it.
async fn stacked<S: PeerSpace + 'static>(
    operator: &Peer<S, Session>,
    branch: &dialog_repository::Branch,
    changes: dialog_corpus::Changes,
) -> Result<()> {
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    stack.assert(changes).perform(operator).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// A trigger row a pull brings in a durable layer fires its effect once,
/// at the next commit through the stack, whether or not a commit on the
/// branch alone, which reads no layer, comes first (#1370).
async fn fires_after_a_commit_on_the_branch<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    use dialog_corpus::Update as _;
    use dialog_repository::Download;
    let rule = "(induce {:on :c/done
          :when #{(?x :c/done ?k :in memory:a) (?x :o/v* ?v) (unless (?x :o/out* ?v))}
          :assert #{(?x :o/out* ?v)}} @name :app/copy)";
    for alone in [0, 1, 2] {
        let case = format!("{alone} commits on the branch alone");
        let [main, mut two] = replicas(&operator, &repository, rule).await?;
        stacked(&operator, &two.branch, text(None, "app.o/v", "x:1", "v")?).await?;
        let done = text(Some("memory:a"), "app.c/done", "x:1", "d")?;
        stacked(&operator, &main.branch, done).await?;
        let pull = two.branch.pull(Download::MinimalRanges);
        pull.perform(&operator).await?;
        two.branch.refresh(&operator).await?;
        for at in 0..alone {
            let note = text(None, "app.c/note", "x:8", &at.to_string())?;
            let transaction = two.branch.transaction().assert(note);
            transaction.commit().publish().perform(&operator).await?;
            two.branch.refresh(&operator).await?;
        }
        stacked(
            &operator,
            &two.branch,
            text(None, "app.c/note", "x:9", "j")?,
        )
        .await?;
        assert_eq!(out(&mut two).await?, [r#"(x:1 :o/out* "v")"#], "{case}");

        // Taken away, what it wrote does not come back: it fired once.
        let mut taken = text(None, "app.c/note", "x:9", "k")?;
        let v = dialog_corpus::Value::String("v".into());
        taken.dissociate("app.o/out".parse()?, "x:1".parse()?, v);
        stacked(&operator, &two.branch, taken).await?;
        stacked(
            &operator,
            &two.branch,
            text(None, "app.c/note", "x:9", "l")?,
        )
        .await?;
        assert_eq!(out(&mut two).await?, Vec::<String>::new(), "{case}: once");
    }
    Ok(())
}

/// What a commit does with a rule it retracts itself. The rule still
/// answers within that commit, until dialog-db/dialog-db#1356 is closed:
/// a derived row that holds without it fires nothing, then or later, and
/// where another rule of the relation is installed in its place, a row only
/// the retracted one derives fires. Both are wrong, and this holds them to
/// be changed with #1356. Retracted alone, it fires nothing, which is right.
async fn answers_with_a_rule_the_commit_retracts<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let claims = "(concept :o/blocked :the app.o/blocked :as text)";
    let noted = "(rule (deduce (?t :o/blocked ?v)) (?t :c/note ?v))";
    let done = "(rule (deduce (?t :o/blocked ?v)) (?t :c/done ?v))";
    let free = r#"(concept :o/free :the app.o/free :as text)
                  (rule (deduce (?t :o/free* ?v)) (?t :o/v* ?v) (unless (?t :o/blocked "blk")))
        (rule (?x :o/free* ?k) @name :app/free (unless (?x :o/out* ?k)) (assert (?x :o/out* ?k)))"#;
    let blocked = "(rule (?x :o/blocked ?k) @name :app/blocked (unless (?x :o/out* ?k)) (assert (?x :o/out* ?k)))";
    let commits = async |n: &mut Notebook<Peer<S, Session>>, changes| -> Result<()> {
        let transaction = n.branch.transaction().assert(changes);
        transaction.commit().publish().perform(&operator).await?;
        n.branch.refresh(&operator).await?;
        Ok(())
    };

    // Retracted alone, and with another installed in its place.
    for into in ["", done] {
        let rules = format!("{claims}\n{noted}\n{free}");
        let mut n = holding(&operator, &repository, &rules, Installed::Live).await?;
        n.submit(r#"(assert (x:1 :c/note "blk")) (assert (x:1 :o/v* "1"))"#)
            .await?;
        commits(&mut n, swap(claims, noted, into)?).await?;
        assert_eq!(
            rows(&mut n, "(select (?x :o/free* ?v))").await?,
            [r#"(x:1 :o/free* "1")"#]
        );
        n.submit("(assert (x:9 :o/hold true))").await?;
        assert_eq!(out(&mut n).await?, Vec::<String>::new(), "{into}");
    }

    // Retracted beside a fact it reads.
    for (into, fired) in [("", false), (done, true)] {
        let rules = format!("{claims}\n{noted}\n{blocked}");
        let mut n = holding(&operator, &repository, &rules, Installed::Live).await?;
        let mut changes = swap(claims, noted, into)?;
        changes.merge(text(None, "app.c/note", "x:1", "c")?);
        commits(&mut n, changes).await?;
        assert_eq!(
            rows(&mut n, "(select (?x :o/blocked ?v))").await?,
            Vec::<String>::new()
        );
        let expected: &[&str] = if fired {
            &[r#"(x:1 :o/out* "c")"#]
        } else {
            &[]
        };
        assert_eq!(out(&mut n).await?, expected, "{into}");
    }
    Ok(())
}

/// A session and a fresh repository, on the volatile provider.
async fn volatile() -> Result<(
    Peer<dialog_storage::provider::storage::VolatileSpace, Session>,
    Repository,
)> {
    let (operator, profile) = dialog_peer::helpers::test_session_with_peer().await;
    let repository = dialog_peer::helpers::test_repo(&operator, &profile).await;
    Ok((operator, repository))
}

/// Each scenario as two tests: on the volatile provider, and on the
/// filesystem one. The second is native only: in the browser a branch is
/// kept in IndexedDB and OPFS, and the web run of the first pins the same
/// scenario there.
macro_rules! on_both_providers {
    ($($scenario:ident: $volatile:ident, $filesystem:ident;)*) => {$(
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (operator, repository) = volatile().await?;
            $scenario(operator, repository).await
        }

        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (operator, repository) = filesystem::repository(root.path()).await?;
            $scenario(operator, repository).await
        }
    )*};
}

/// A layer that two replicas moved is read on its newer side alone until the
/// two are merged, by a select through the stack as by the body of an effect
/// (#1445). [`Branch::pull`](dialog_repository::Branch::pull) merges no layer
/// and `Stack::set_aside` names the one that waits;
/// [`Stack::sync`](dialog_repository::Stack::sync) merges it, and so does a
/// commit that writes into it, but not one that writes elsewhere.
async fn reads_the_newer_side_until_they_merge<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let derived =
        "(concept :o/any :the app.o/any :as text)\n(rule (deduce (?t :o/any* ?v)) (?t :c/done ?v))";
    for head in ["(?x :c/done ?k :in _)", "(?x :o/any* ?k :in _)"] {
        // Either replica's side of the layer the newer. The side with more
        // commits is, by far enough: with about as many on each, the hash of
        // the versions decides, which differs from run to run.
        for (ours, theirs) in [(1, 4), (4, 1)] {
            for merges in [false, true] {
                let case = format!("{head}, {ours} here, {theirs} there, merges: {merges}");
                let on = relation(head);
                let rule = format!(
                    "{derived}\n(induce {{:on {on}
          :when #{{{head} (?x :o/v* ?v :in _) (unless (?x :o/out* ?v))}}
          :assert #{{(?x :o/out* ?v)}}}} @name :app/copy)"
                );
                let [main, mut two] = replicas(&operator, &repository, &rule).await?;
                for at in 0..ours {
                    let note = text(Some("memory:a"), "app.c/note", "x:7", &at.to_string())?;
                    stacked(&operator, &two.branch, note).await?;
                }
                for at in 1..theirs {
                    let note = text(Some("memory:a"), "app.c/note", "x:6", &at.to_string())?;
                    stacked(&operator, &main.branch, note).await?;
                }
                let v = text(Some("memory:a"), "app.o/v", "x:1", "theirs")?;
                stacked(&operator, &main.branch, v).await?;
                two.branch.refresh(&operator).await?;
                if merges {
                    let stack = two.branch.stack().perform(&operator).await?;
                    let sync = stack.sync(Download::MinimalRanges);
                    sync.perform(&operator).await?;
                } else {
                    let pull = two.branch.pull(Download::MinimalRanges);
                    pull.perform(&operator).await?;
                }
                two.branch.refresh(&operator).await?;

                // What the layer shows, and that it waits for a merge or not.
                let shows =
                    async |branch: &Branch, read: bool, merged: bool, after: &str| -> Result<()> {
                        let stack = branch.stack().perform(&operator).await?;
                        let the = AttributeRelation::from("app.o/v".parse::<Relation>()?);
                        let query = AttributeQuery::new(
                            Term::from(the),
                            Term::<Entity>::var("of"),
                            Term::<Any>::var("is"),
                            Term::<Vec<u8>>::blank(),
                            None,
                        );
                        let reader = stack.query();
                        let rows = reader.select(query).perform(&operator).try_vec().await?;
                        assert_eq!(rows.len(), usize::from(read), "{case}, after {after}");
                        let waits: Vec<String> = stack
                            .set_aside()
                            .iter()
                            .map(|aside| aside.layer.to_string())
                            .collect();
                        let waiting: &[&str] = if merged { &[] } else { &["memory:a"] };
                        assert_eq!(waits, waiting, "{case}, after {after}");
                        Ok(())
                    };
                let read = merges || theirs > ours;
                shows(&two.branch, read, merges, "it").await?;
                let elsewhere = text(None, "app.c/note", "x:8", "i")?;
                stacked(&operator, &two.branch, elsewhere).await?;
                shows(&two.branch, read, merges, "a commit into the primary").await?;
                let done = text(None, "app.c/done", "x:1", "go")?;
                stacked(&operator, &two.branch, done).await?;
                let theirs = [r#"(x:1 :o/out* "theirs")"#];
                let wrote = if read { &theirs[..] } else { &[] };
                assert_eq!(out(&mut two).await?, wrote, "{case}");

                let into = text(Some("memory:a"), "app.c/note", "x:9", "i")?;
                stacked(&operator, &two.branch, into).await?;
                shows(&two.branch, true, true, "a commit into the layer").await?;
                // The effect that missed the row does not fire again for it.
                assert_eq!(out(&mut two).await?, wrote, "{case}, merged");
                let done = text(None, "app.c/done", "x:1", "again")?;
                stacked(&operator, &two.branch, done).await?;
                assert_eq!(out(&mut two).await?, theirs, "{case}, triggered again");
            }
        }
    }
    Ok(())
}

on_both_providers! {
    reads_the_newer_side_until_they_merge:
        it_reads_the_newer_side_of_a_layer_until_they_merge_on_a_volatile_branch,
        it_reads_the_newer_side_of_a_layer_until_they_merge_on_a_filesystem_branch;
    fires_after_a_commit_on_the_branch:
        it_fires_after_a_commit_on_the_branch_on_a_volatile_branch,
        it_fires_after_a_commit_on_the_branch_on_a_filesystem_branch;
    fires_on_the_written_type_in_every_layer:
        it_fires_on_the_written_type_in_every_layer_on_a_volatile_branch,
        it_fires_on_the_written_type_in_every_layer_on_a_filesystem_branch;
    fires_on_what_a_layer_receives:
        it_fires_on_what_a_layer_receives_on_a_volatile_branch,
        it_fires_on_what_a_layer_receives_on_a_filesystem_branch;
    fires_as_a_pull_retracts_a_rule:
        it_fires_as_a_pull_retracts_a_rule_on_a_volatile_branch,
        it_fires_as_a_pull_retracts_a_rule_on_a_filesystem_branch;
    fires_as_a_pull_installs_a_rule:
        it_fires_as_a_pull_installs_a_rule_on_a_volatile_branch,
        it_fires_as_a_pull_installs_a_rule_on_a_filesystem_branch;
    fires_across_a_layer_both_wrote:
        it_fires_across_a_layer_both_wrote_on_a_volatile_branch,
        it_fires_across_a_layer_both_wrote_on_a_filesystem_branch;
    answers_with_a_rule_the_commit_retracts:
        it_answers_with_a_rule_the_commit_retracts_on_a_volatile_branch,
        it_answers_with_a_rule_the_commit_retracts_on_a_filesystem_branch;
    fires_when_the_second_of_two_comes:
        it_fires_when_the_second_of_two_comes_on_a_volatile_branch,
        it_fires_when_the_second_of_two_comes_on_a_filesystem_branch;
    a_retraction_fires_what_it_derives:
        a_retraction_fires_what_it_derives_on_a_volatile_branch,
        a_retraction_fires_what_it_derives_on_a_filesystem_branch;
    fires_on_what_holds_when_installed:
        it_fires_on_what_holds_when_installed_on_a_volatile_branch,
        it_fires_on_what_holds_when_installed_on_a_filesystem_branch;
    fires_on_its_head:
        it_fires_on_its_head_on_a_volatile_branch,
        it_fires_on_its_head_on_a_filesystem_branch;
    sees_what_is_written_with_it:
        it_sees_what_is_written_with_its_head_on_a_volatile_branch,
        it_sees_what_is_written_with_its_head_on_a_filesystem_branch;
    writes_for_the_touched_row_alone:
        it_writes_for_the_touched_row_alone_on_a_volatile_branch,
        it_writes_for_the_touched_row_alone_on_a_filesystem_branch;
    no_other_premise_fires:
        no_other_premise_fires_it_on_a_volatile_branch,
        no_other_premise_fires_it_on_a_filesystem_branch;
    fires_on_a_concept:
        it_fires_on_each_field_of_a_concept_on_a_volatile_branch,
        it_fires_on_each_field_of_a_concept_on_a_filesystem_branch;
    fires_on_what_arrives:
        it_fires_on_what_arrives_on_a_volatile_branch,
        it_fires_on_what_arrives_on_a_filesystem_branch;
    the_cell_it_retracts_fires_nothing:
        the_cell_it_retracts_fires_nothing_on_a_volatile_branch,
        the_cell_it_retracts_fires_nothing_on_a_filesystem_branch;
    a_ring_through_its_heads_is_refused:
        a_ring_through_its_heads_is_refused_on_a_volatile_branch,
        a_ring_through_its_heads_is_refused_on_a_filesystem_branch;
}
