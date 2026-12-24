//! An elector belongs to the relation (#1237): `(max ?t)` in one
//! definition's head ranks the candidates of every definition of the
//! relation, whichever is evaluated first and whichever replica wrote it.
//!
//! These pin what a reader sees, and nothing of how the core rule holds
//! the elector. The answers of `it_ranks_a_plain_definition_too` and the
//! refusals are the coordinator's decisions of 2026-12-23, which the
//! maintainer has to confirm (#1351).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Error, Result, bail};
use dialog_corpus::{Changes, Statement as _};
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Error as Refused, Step, check};
use dialog_query::query::Output as _;
use dialog_query::{Composite, ConceptQuery, DeductiveRule, Parameters, Term, Value};
use dialog_repository::helpers::arrive;
use dialog_repository::{Branch, CommitError, Download, RuleError, Transaction};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "
    (claim (:e/at* integer) :app.e/at)
    (claim (:p/lo* integer) :app.p/lo)
    (claim (:p/dflt integer) :app.p/dflt)";

const FACTS: &str = "
    (assert (p:1 :e/at* 1))
    (assert (p:1 :e/at* 5))
    (assert (p:1 :p/lo* 3))
    (assert (p:1 :p/lo* 8))
    (assert (p:1 :p/dflt 2))";

/// The candidates 1 and 5, elected by the greatest.
const GREATEST: &str = "(concept (?p :app/latest {:at (max ?t)}) (?p :e/at* ?t))";
/// The candidates 3 and 8, elected by the greatest.
const GREATEST_LO: &str = "(concept (?p :app/latest {:at (max ?t)}) (?p :p/lo* ?t))";
/// The candidates 3 and 8, elected by the least.
const LEAST_LO: &str = "(concept (?p :app/latest {:at (min ?t)}) (?p :p/lo* ?t))";
/// The candidate 2, and no elector.
const PLAIN: &str = "(concept (?p :app/latest {:at ?t}) (?p :p/dflt ?t))";

const SELECT: &str = "(select (?p :app/latest {:at ?t}))";

/// The one record `:app/latest` answers, ranked `at`.
fn latest(at: i64) -> Vec<String> {
    vec![format!("(p:1 :app/latest {{:at {at}}})")]
}

/// The rows `select` answers, sorted.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let (mut rows, _) = notebook.submit(select).await?;
    rows.sort();
    Ok(rows)
}

/// What `:app/latest` answers with `definitions` submitted one after
/// another.
async fn answered(definitions: &[&str]) -> Result<Vec<String>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for definition in definitions {
        notebook.submit(definition).await?;
    }
    notebook.submit(FACTS).await?;
    rows(&mut notebook, SELECT).await
}

/// What `:app/latest` answers on two replicas, each of which wrote one of
/// two definitions, once each pulled the other's.
async fn met(here: &str, there: &str) -> Result<[Vec<String>; 2]> {
    let (mut one, mut other) = Notebook::open_two().await?;
    for notebook in [&mut one, &mut other] {
        notebook.submit(CLAIMS).await?;
        notebook.submit(FACTS).await?;
    }
    one.submit(here).await?;
    other.submit(there).await?;
    pull(&one, &other).await?;
    pull(&other, &one).await?;
    Ok([
        rows(&mut one, SELECT).await?,
        rows(&mut other, SELECT).await?,
    ])
}

/// `into` pulls what `from` holds.
async fn pull(into: &Notebook, from: &Notebook) -> Result<()> {
    into.branch
        .set_upstream(&from.branch)
        .perform(&into.operator)
        .await?;
    into.branch
        .pull(Download::MinimalRanges)
        .perform(&into.operator)
        .await?;
    Ok(())
}

/// What the check refuses of `last`, evaluated after `before`.
fn refused(before: &str, last: &str) -> Result<Vec<String>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let first = check(&mut analyzer, before);
    if let Some(refusal) = first.refusals().next() {
        bail!("{before}: {}", refusal.message);
    }
    Ok(check(&mut analyzer, last)
        .refusals()
        .map(|refusal| refusal.message.clone())
        .collect())
}

/// Two definitions naming one elector have one maximum.
#[dialog_common::test]
async fn it_elects_the_greatest_of_two_definitions() -> Result<()> {
    assert_eq!(answered(&[GREATEST, GREATEST_LO]).await?, latest(8));
    assert_eq!(answered(&[GREATEST_LO, GREATEST]).await?, latest(8));
    assert_eq!(met(GREATEST, GREATEST_LO).await?, [latest(8), latest(8)]);
    assert_eq!(met(GREATEST_LO, GREATEST).await?, [latest(8), latest(8)]);
    Ok(())
}

/// A definition naming no elector gives a candidate like any other: 5 is
/// the greatest of 1, 5 and 2, and 2 does not stand past the rank.
#[dialog_common::test]
async fn it_ranks_a_plain_definition_too() -> Result<()> {
    assert_eq!(answered(&[GREATEST, PLAIN]).await?, latest(5));
    assert_eq!(answered(&[PLAIN, GREATEST]).await?, latest(5));
    Ok(())
}

/// [`it_ranks_a_plain_definition_too`], where a replica each wrote them.
#[dialog_common::test]
async fn it_ranks_a_plain_definition_a_peer_wrote() -> Result<()> {
    assert_eq!(met(GREATEST, PLAIN).await?, [latest(5), latest(5)]);
    assert_eq!(met(PLAIN, GREATEST).await?, [latest(5), latest(5)]);
    Ok(())
}

/// Two electors of one relation are refused where their author can act,
/// in one document and in a later one, and the refusal names both.
#[dialog_common::test]
fn it_refuses_a_second_elector_of_a_relation() -> Result<()> {
    for (one, other) in [(GREATEST, LEAST_LO), (LEAST_LO, GREATEST)] {
        let together = refused(CLAIMS, &format!("{one} {other}"))?;
        let later = refused(&format!("{CLAIMS} {one}"), other)?;
        for said in [together, later] {
            assert!(
                said.iter()
                    .any(|said| said.contains("max") && said.contains("min")),
                "{one} beside {other}: {said:?}"
            );
        }
    }
    Ok(())
}

/// Two electors that met by a pull both stay, since neither author can be
/// refused: each elects among its own
/// definition's candidates, 5 and 3, and the ordinary election picks one
/// of the two, the same on both replicas.
#[dialog_common::test]
async fn it_keeps_two_electors_that_met_by_a_pull() -> Result<()> {
    assert_eq!(met(GREATEST, LEAST_LO).await?, [latest(3), latest(3)]);
    assert_eq!(met(LEAST_LO, GREATEST).await?, [latest(3), latest(3)]);
    Ok(())
}

/// A read elects first and narrows after: a losing rank answers nothing,
/// and a read that does not ask for the ranked field elects by it all the
/// same.
#[dialog_common::test]
async fn it_elects_before_a_read_narrows() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:e/at integer) :app.e/at)
(claim (:e/label text) :app.e/label)
(claim (:e/owner entity) :app.e/owner)
(concept (?p :app/latest {:at (max ?t) :label ?l})
  (?e :e/owner ?p) (?e :e/at ?t) (?e :e/label ?l))
(assert (e:1 :e/owner p:1)) (assert (e:1 :e/at 5)) (assert (e:1 :e/label "five"))
(assert (e:2 :e/owner p:1)) (assert (e:2 :e/at 1)) (assert (e:2 :e/label "one"))"#,
        )
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?p :app/latest {:label ?l}))").await?,
        [r#"(p:1 :app/latest {:at 5 :label "five"})"#]
    );
    let none: [&str; 0] = [];
    assert_eq!(
        rows(&mut notebook, "(select (?p :app/latest {:at 1}))").await?,
        none
    );
    assert_eq!(
        rows(&mut notebook, r#"(select (?p :app/latest {:label "one"}))"#).await?,
        none
    );
    Ok(())
}

/// The next answers of `standing`, `None` where nothing moved.
async fn polled(standing: &mut Standing, notebook: &Notebook) -> Result<Option<Vec<String>>> {
    Ok(standing
        .poll(&notebook.operator)
        .await?
        .map(|answers| answers.iter().map(ToString::to_string).collect()))
}

/// A live query moves with the elected record, and only with it: a
/// greater value wins, the next greatest stands again once it is
/// retracted, and a value that loses moves nothing.
#[dialog_common::test]
async fn it_keeps_the_elected_record_current() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(GREATEST).await?;
    notebook.submit(FACTS).await?;
    let mut standing = Live::new(notebook.branch.clone()).standing(notebook.select(SELECT)?)?;
    assert_eq!(polled(&mut standing, &notebook).await?, Some(latest(5)));
    notebook.submit("(assert (p:1 :e/at* 7))").await?;
    assert_eq!(polled(&mut standing, &notebook).await?, Some(latest(7)));
    notebook.submit("(retract (p:1 :e/at* 7))").await?;
    assert_eq!(polled(&mut standing, &notebook).await?, Some(latest(5)));
    notebook.submit("(assert (p:1 :e/at* 2))").await?;
    assert_eq!(polled(&mut standing, &notebook).await?, None);
    Ok(())
}

/// A live query elects again when a definition arrives by a pull.
#[dialog_common::test]
async fn it_elects_again_when_a_definition_arrives() -> Result<()> {
    let (mut one, mut other) = Notebook::open_two().await?;
    for notebook in [&mut one, &mut other] {
        notebook.submit(CLAIMS).await?;
        notebook.submit(FACTS).await?;
    }
    one.submit(GREATEST).await?;
    other.submit(GREATEST_LO).await?;
    let mut standing = Live::new(one.branch.clone()).standing(one.select(SELECT)?)?;
    assert_eq!(polled(&mut standing, &one).await?, Some(latest(5)));
    pull(&one, &other).await?;
    assert_eq!(polled(&mut standing, &one).await?, Some(latest(8)));
    Ok(())
}

/// The bodies of the two rules stored for [`GREATEST`] before #1237, byte
/// for byte: the one gathering the candidates, and the one reading the
/// greatest of them.
const OLDER: [&[u8]; 2] = [
    include_bytes!("fixtures/elector-candidates.cbor"),
    include_bytes!("fixtures/elector-greatest.cbor"),
];

/// The ranks `:app/latest` answers for each subject, read by its
/// attribute: a replica may hold the older rules and no document that
/// names them.
async fn ranks(notebook: &Notebook) -> Result<Vec<Composite>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    let query = ConceptQuery {
        predicate: serde_json::from_str(
            r#"{ "with": { "value": { "the": "concept.app/latest" } } }"#,
        )?,
        terms,
    };
    let found = notebook
        .branch
        .query()
        .select(query)
        .perform(&notebook.operator)
        .try_vec()
        .await?;
    Ok(found
        .iter()
        .filter_map(|row| row.get::<Composite>("value").ok())
        .collect())
}

/// Lands `transaction` on the notebook's branch, which it alone writes.
#[allow(deprecated)]
async fn land(transaction: Transaction<&Branch>, notebook: &Notebook) -> Result<()> {
    transaction
        .commit()
        .publish()
        .perform(&notebook.operator)
        .await?;
    Ok(())
}

/// The two rules a build before 0.6 stored for an electing concept are not
/// carried over: a commit of them is refused, and where they are held
/// already the one that gathers the candidates is set aside and reported.
/// The concept answers nothing by them, everything else answers as before,
/// and the concept answers once it is evaluated again.
#[dialog_common::test]
async fn it_sets_aside_the_rules_an_unreleased_build_stored() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FACTS).await?;
    let mut older = Vec::new();
    for stored in OLDER {
        let rule = DeductiveRule::decode(stored).map_err(Error::msg)?;
        assert_eq!(rule.encode(), stored, "stored as it was");
        older.push(rule);
    }
    let gathers = older[0].this();

    let before = notebook.branch.revision();
    let refused = notebook
        .branch
        .transaction()
        .assert(older[0].clone())
        .assert(older[1].clone())
        .commit()
        .publish()
        .perform(&notebook.operator)
        .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule { rule, reason: RuleError::Reserved { attribute } })
                if *rule == gathers && attribute.starts_with("dialog.n.c.")
        ),
        "{refused:?}"
    );
    assert_eq!(notebook.branch.revision(), before, "nothing is written");

    let mut changes = Changes::new();
    for rule in &older {
        rule.assert(&mut changes);
    }
    arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    assert_eq!(ranks(&notebook).await?, []);
    let (aside, _) = notebook
        .submit(
            "(claim (:rule/error text) :dialog.rule/error)
             (select (?r :rule/error ?why))",
        )
        .await?;
    assert!(
        matches!(aside.as_slice(), [row]
            if row.contains(&gathers.to_string()) && row.contains("reserved:")),
        "{aside:?}"
    );
    let held = rows(&mut notebook, "(select (?p :e/at* ?t))").await?;
    assert_eq!(held, ["(p:1 :e/at* 1)", "(p:1 :e/at* 5)"]);

    notebook.submit(GREATEST).await?;
    assert_eq!(rows(&mut notebook, SELECT).await?, latest(5));
    let record = Composite::map([(Value::String("at".into()), Value::UnsignedInt(5))])?;
    assert_eq!(ranks(&notebook).await?, [record]);
    Ok(())
}

/// The rules `definition` compiles to, evaluated after [`CLAIMS`].
fn compiled(definition: &str) -> Result<Vec<DeductiveRule>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{CLAIMS} {definition}"));
    if let Some(refusal) = checked.refusals().next() {
        bail!("{definition}: {}", refusal.message);
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some((**rule).clone()),
            _ => None,
        })
        .collect())
}

/// What the check refuses `last` with, evaluated after `before`.
fn refusals(before: &str, last: &str) -> Result<Vec<Refused>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    if let Some(refusal) = check(&mut analyzer, before).refusals().next() {
        bail!("{before}: {}", refusal.message);
    }
    Ok(check(&mut analyzer, last)
        .refusals()
        .filter_map(|refusal| refusal.refusal.clone())
        .collect())
}

/// An electing definition is one rule, which holds the elector in its
/// head.
#[dialog_common::test]
fn it_stores_the_elector_in_one_rule() -> Result<()> {
    for definition in [GREATEST, LEAST_LO] {
        let rules = compiled(definition)?;
        let [rule] = rules.as_slice() else {
            bail!("{definition} is {} rules", rules.len());
        };
        let stored = rule.encode();
        assert!(
            stored.windows(5).any(|word| word == b"elect"),
            "{definition} stores no elector"
        );
    }
    Ok(())
}

/// A head that a macro of the document's own writes keeps its elector: it
/// is the rule the head written out is, and it ranks a plain definition.
#[dialog_common::test]
async fn it_keeps_the_elector_of_a_head_a_macro_writes() -> Result<()> {
    const MACRO: &str = "(deduce {:when #{(expand (app/newest ?relation ?source))}
              :assert #{(syntax (concept (?p ?relation {:at (max ?t)}) (?p ?source ?t)))}
              :name :newest})";
    const USED: &str = "(app/newest :app/latest :e/at*)";
    let identities =
        |rules: Vec<DeductiveRule>| -> Vec<_> { rules.iter().map(DeductiveRule::this).collect() };
    assert_eq!(
        identities(compiled(&format!("{MACRO} {USED}"))?),
        identities(compiled(GREATEST)?)
    );
    assert_eq!(answered(&[MACRO, USED, PLAIN]).await?, latest(5));
    Ok(())
}

/// The refusal of a second elector is one of its own, and so is that of
/// an elector where the relation holds every record.
#[dialog_common::test]
fn it_says_which_elector_it_refuses() -> Result<()> {
    let second = refusals(&format!("{CLAIMS} {GREATEST}"), LEAST_LO)?;
    assert!(
        matches!(second.as_slice(), [Refused::Electors(_, first, second)]
            if first.contains("max") && second.contains("min")),
        "{second:?}"
    );
    let starred = refusals(
        CLAIMS,
        "(concept (?p :app/latest* {:at (max ?t)}) (?p :e/at* ?t))",
    )?;
    assert!(
        matches!(starred.as_slice(), [Refused::ElectsEvery(relation, elector)]
            if relation == ":app/latest*" && elector.contains("max")),
        "{starred:?}"
    );
    Ok(())
}

/// A document that retracts the rule electing by one end and defines the
/// relation by the other is accepted, in either order.
#[dialog_common::test]
async fn it_takes_another_elector_with_the_first_retracted() -> Result<()> {
    let rules = compiled(GREATEST)?;
    let retract = format!("(retract {})", rules[0].this());
    for swap in [
        format!("{retract} {LEAST_LO}"),
        format!("{LEAST_LO} {retract}"),
    ] {
        assert_eq!(answered(&[GREATEST, &swap]).await?, latest(3), "{swap}");
    }
    Ok(())
}

/// A definition evaluated again is the rule it is, after a pull brought
/// one with another elector.
#[dialog_common::test]
async fn it_evaluates_a_definition_again_beside_a_peers_elector() -> Result<()> {
    let (mut one, mut other) = Notebook::open_two().await?;
    for notebook in [&mut one, &mut other] {
        notebook.submit(CLAIMS).await?;
        notebook.submit(FACTS).await?;
    }
    one.submit(GREATEST).await?;
    other.submit(LEAST_LO).await?;
    pull(&one, &other).await?;
    let before = rows(&mut one, SELECT).await?;
    one.submit(GREATEST).await?;
    assert_eq!(rows(&mut one, SELECT).await?, before);
    Ok(())
}

/// A `concept` that derives an entry of a claimed keyed collection is
/// refused, and the refusal writes the `deduce` that derives it (#1425):
/// what it says to write is accepted, elector and all, and the collection
/// answers the entry, read whole and by its key.
#[dialog_common::test]
async fn it_writes_the_deduction_of_a_keyed_entry_a_concept_cannot_define() -> Result<()> {
    for (value, member, body, answered) in [
        ("integer", "?t", "(?p :p/dflt ?t)", "2"),
        ("any", "{:at (max ?t)}", "(?p :e/at* ?t)", "{:at 5}"),
        ("any", "{:at (min ?t)}", "(?p :e/at* ?t)", "{:at 1}"),
    ] {
        let mut notebook = Notebook::open().await?;
        let collection = format!("(claim (:k/e {{text {value}}}) :app.keyed)");
        for document in [CLAIMS, FACTS, &collection] {
            notebook.submit(document).await?;
        }
        let rule = format!(r#"(?p :k/e {{"latest" {member}}}) {body}"#);
        let written = format!("(deduce {rule})");
        let refused = notebook
            .submit(&format!("(concept {rule})"))
            .await
            .map_err(|error| error.downcast::<Refused>());
        assert!(
            matches!(&refused, Err(Ok(Refused::Refused(message)))
                if message.ends_with(&written) && !message.contains("declare a claim")),
            "{rule}: {refused:?}"
        );
        notebook.submit(&written).await?;
        for select in [
            r#"(select (?p :k/e {"latest" ?v}))"#,
            "(select (?p :k/e {?k ?v}))",
        ] {
            assert_eq!(
                rows(&mut notebook, select).await?,
                [format!(r#"(p:1 :k/e {{"latest" {answered}}})"#)],
                "{written}: {select}"
            );
        }
    }
    Ok(())
}

/// An elector ranks a value only an optional premise binds, and a subject
/// without one answers the record without the member, as the same head with
/// no elector does.
#[dialog_common::test]
async fn it_elects_a_member_that_may_be_missing() -> Result<()> {
    for (member, answered) in [("(max ?t)", 8), ("(min ?t)", 3)] {
        let mut notebook = Notebook::open().await?;
        for document in [
            CLAIMS,
            FACTS,
            "(assert (p:2 :p/dflt 2))",
            &format!(
                "(concept (?p :app/latest {{:at {member}}})
                   (?p :p/dflt ?d) (?p :p/lo* (option ?t)))"
            ),
        ] {
            notebook.submit(document).await?;
        }
        assert_eq!(
            rows(&mut notebook, "(select (?p :app/latest ?v))").await?,
            [
                format!("(p:1 :app/latest {{:at {answered}}})"),
                "(p:2 :app/latest {})".to_string()
            ],
            "{member}"
        );
    }
    Ok(())
}

/// Two applications on one branch each write `:p/top`, claimed as
/// attributes of their own, and define it with `max` in the head. Neither
/// answers with what the other derives, in the session that wrote it or in
/// a new one, whichever defined it first.
#[dialog_common::test]
async fn it_keeps_two_attributes_of_one_written_name_apart() -> Result<()> {
    const READS: &str = "
        (claim (:p/x* integer) :xyz.p/x)
        (claim (:p/n text) :xyz.p/n)
        (claim (:p/z* integer) :xyz.p/z)";
    let ours = format!("{READS} (claim (:p/top {{:rank integer :n text}}) :app.p/top)");
    let theirs = format!("{READS} (claim (:p/top {{:rank integer :n text}}) :other.p/top)");
    const OURS: &str = "(concept (?x :p/top {:rank (max ?r) :n ?n}) (?x :p/x* ?r) (?x :p/n ?n))";
    const THEIRS: &str = "(concept (?x :p/top {:rank (max ?r) :n \"other\"}) (?x :p/z* ?r))";
    const TOP: &str = "(select (?x :p/top {:rank ?r :n ?n}))";

    for ours_first in [true, false] {
        let mut app = Notebook::open().await?;
        app.submit(&ours).await?;
        app.submit("(assert (p:1 :p/x* 1)) (assert (p:1 :p/x* 3)) (assert (p:1 :p/n \"a\")) (assert (p:1 :p/z* 99))")
            .await?;
        let mut other = Notebook::on(app.operator.clone(), app.branch.clone())?;
        other.submit(&theirs).await?;
        if ours_first {
            app.submit(OURS).await?;
            other.submit(THEIRS).await?;
        } else {
            other.submit(THEIRS).await?;
            app.submit(OURS).await?;
        }
        let mut again = Notebook::on(app.operator.clone(), app.branch.clone())?;
        again.submit(&ours).await?;
        let own = vec!["(p:1 :p/top {:n \"a\" :rank 3})".to_string()];
        assert_eq!(rows(&mut app, TOP).await?, own, "ours first: {ours_first}");
        assert_eq!(
            rows(&mut again, TOP).await?,
            own,
            "a new session, {ours_first}"
        );
        let foreign = vec!["(p:1 :p/top {:n \"other\" :rank 99})".to_string()];
        assert_eq!(
            rows(&mut other, TOP).await?,
            foreign,
            "ours first: {ours_first}"
        );
    }
    Ok(())
}
