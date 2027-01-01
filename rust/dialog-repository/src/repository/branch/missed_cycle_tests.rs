//! A cycle of rules the program analysis does not see is set aside and
//! reported by the first read, or the first commit, that goes round it.
//!
//! Two rules close a cycle through an absence test:
//! `unseen/p(x) := base :- unseen/base(x) = base, unless unseen/q(x) = true`
//! and `unseen/q(x) := p :- unseen/p(x) = p`. The analysis sets a rule of
//! such a cycle aside before any read; here a branch's analysis is shown
//! no rule deriving `unseen/q` ([`hide_from_analysis`]), as it would not
//! see a cycle a peer's rules close through an edge it does not model, so
//! a read of `unseen/p` evaluates top-down and goes round the cycle. The
//! read finds itself inside its own read, a rule of the cycle is set
//! aside, the read runs again without it and answers, and the rule is
//! reported: in the read's report as [`RuleError::ReadsItself`], under
//! `dialog.rule/quarantined` and under `dialog.rule/error`. The rest of
//! the replica answers as before, and the read writes nothing. A commit
//! whose rules read round the cycle (an inductive rule's body, a write
//! succeeding a claim some rule derives) sets the rule aside the same way
//! and lands. Run on the volatile and the filesystem providers, with the
//! closing rule synced from a peer.
//!
//! What is set aside is kept in memory only, with the rule sets of the
//! branch: each process, and each replica, learns it again on the first
//! read that meets the cycle.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::error::EvaluationError;
use dialog_query::query::{PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{
    ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule, Parameters, Premise,
    Proposition, Term,
};
use futures_util::StreamExt as _;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{hide_from_analysis, test_repo};
use crate::rules::Transient;
use crate::{Branch, Entry, Report, RuleError};
use std::iter::once;

/// A deductive rule from its descriptor.
fn rule(descriptor: serde_json::Value) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(descriptor)?;
    Ok(descriptor.compile()?)
}

/// `unseen/{to}(x) := base :- unseen/base(x) = base, unless unseen/q(x) = true`.
fn negating_into(to: &str) -> Result<DeductiveRule> {
    rule(json!({
        "deduce": { "with": { "v": { "the": format!("unseen/{to}"), "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "base": { "the": "unseen/base", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "base": { "?": { "name": "v" } } }
        }],
        "unless": [{
            "assert": { "with": { "q": { "the": "unseen/q", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "q": true }
        }]
    }))
}

/// `unseen/p(x) := base :- unseen/base(x) = base, unless unseen/q(x) = true`.
pub(super) fn negating() -> Result<DeductiveRule> {
    negating_into("p")
}

/// `unseen/{to}(x) := v :- unseen/{from}(x) = v`.
pub(super) fn link(to: &str, from: &str) -> Result<DeductiveRule> {
    rule(json!({
        "deduce": { "with": { "v": { "the": format!("unseen/{to}"), "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "v": { "the": format!("unseen/{from}"), "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
        }]
    }))
}

/// `unseen/q(x) := p :- unseen/p(x) = p`, which closes the cycle.
pub(super) fn closing() -> Result<DeductiveRule> {
    link("q", "p")
}

/// `unseen/q(x) := p :- unseen/p(x) = p, unseen/r(x) = _`: a rule of two
/// cycles, one through `unseen/p` and one through `unseen/r`.
fn closing_both() -> Result<DeductiveRule> {
    rule(json!({
        "deduce": { "with": { "v": { "the": "unseen/q", "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "v": { "the": "unseen/p", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
            },
            {
                "assert": { "with": { "v": { "the": "unseen/r", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "other" } } }
            }
        ]
    }))
}

/// `the` of `?this`, as `name`, read as `kind`.
pub(super) fn read_of(the: &str, name: &str, kind: &str) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        name: { "the": the, "as": kind }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert(name.to_string(), Term::<Any>::var(name));
    Ok(ConceptQuery { predicate, terms })
}

/// The read of `unseen/{relation}`.
pub(super) fn unseen(relation: &str) -> Result<ConceptQuery> {
    read_of(&format!("unseen/{relation}"), relation, "boolean:")
}

/// `doc:1`, whose `unseen/base` is true.
pub(super) fn document() -> Entity {
    "doc:1".parse().expect("an entity")
}

/// The `on:` entity naming `unseen/{relation}`.
fn on(relation: &str) -> Entity {
    format!("on:unseen/{relation}").parse().expect("an entity")
}

/// The rows `query` answers on `branch`, each the entity it is of, in the
/// order they came, and the report of what the read left out.
async fn read_in_order<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    query: ConceptQuery,
) -> Result<(Vec<Entity>, Report)> {
    let (rows, report) = branch
        .query()
        .select(query)
        .perform(session)
        .try_report()
        .await?;
    let entities: Vec<Entity> = rows
        .iter()
        .map(|row| row.get::<Entity>("this"))
        .collect::<Result<_, _>>()?;
    Ok((entities, report))
}

/// The rows `query` answers on `branch`, each the entity it is of,
/// sorted, and the report of what the read left out.
async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    query: ConceptQuery,
) -> Result<(Vec<Entity>, Report)> {
    let (mut entities, report) = read_in_order(branch, session, query).await?;
    entities.sort();
    Ok((entities, report))
}

/// Commit `rules` and `changes` on `branch`.
async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: Vec<DeductiveRule>,
    changes: Changes,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for rule in rules {
        transaction = transaction.assert(rule);
    }
    transaction
        .assert(changes)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// `unseen/base(doc:1) = true` and a note no rule reads.
pub(super) fn base() -> Result<Changes> {
    let mut changes = Changes::new();
    changes.associate(
        "unseen/base".parse()?,
        document(),
        Value::Boolean(true),
        Cardinality::One,
    );
    changes.associate(
        "unseen/note".parse()?,
        "note:1".parse()?,
        Value::String("kept".into()),
        Cardinality::Many,
    );
    Ok(changes)
}

/// `branch` holding `unseen/base(doc:1) = true`, a note no rule reads,
/// and `rule`.
async fn seeded<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: DeductiveRule,
) -> Result<()> {
    commit(branch, session, vec![rule], base()?).await
}

/// Each rule the entries report set aside for going round a cycle, with
/// the concept it concludes and the cycle.
pub(super) fn set_aside_all(entries: &[Entry]) -> Vec<(Entity, Entity, Vec<Entity>)> {
    entries
        .iter()
        .filter_map(|entry| match entry {
            Entry::RuleSkipped {
                rule,
                reason: RuleError::ReadsItself { concept, cycle },
                ..
            } => Some((rule.clone(), concept.clone(), cycle.clone())),
            _ => None,
        })
        .collect()
}

/// The rule the reports name set aside for going round the cycle: one,
/// reported as [`RuleError::ReadsItself`] through `unseen/p` and
/// `unseen/q`.
fn set_aside(entries: &[Entry]) -> Entity {
    let reported = set_aside_all(entries);
    let [(rule, concept, cycle)] = reported.as_slice() else {
        panic!("one rule is set aside for going round the cycle: {entries:?}");
    };
    assert!(
        *concept == on("p") || *concept == on("q"),
        "the rule concludes a concept of the cycle: {concept}"
    );
    assert_eq!(
        cycle.len(),
        2,
        "the read went round `unseen/p` and `unseen/q`: {cycle:?}"
    );
    rule.clone()
}

/// The rules `branch` answers under `relation` (`dialog.rule/quarantined`
/// or `dialog.rule/error`), as the entities they are of.
async fn rules_under<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    relation: &str,
    kind: &str,
) -> Result<Vec<Entity>> {
    Ok(read(branch, session, read_of(relation, "value", kind)?)
        .await?
        .0)
}

/// The closing rule arrives on `main`, which holds the negating one, by a
/// pull from `other`, a peer that installed it. A read of `unseen/p` on
/// `main` goes round the cycle the analysis does not see: it answers,
/// reports the rule set aside, and so does every read after it; the rule
/// is answered under `dialog.rule/quarantined` and `dialog.rule/error`;
/// the unrelated note reads as before; and the reads wrote nothing.
async fn set_aside_when_a_peer_closes_it<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    hide_from_analysis(&main, "unseen/q");
    let other = repo.branch("other").open().perform(session).await?;
    seeded(&main, session, negating()?).await?;
    commit(&other, session, vec![closing()?], Changes::new()).await?;
    main.pull(crate::Download::MinimalRanges)
        .from(&other)
        .perform(session)
        .await?;
    let revision = main.revision();

    let (rows, report) = read(&main, session, unseen("p")?).await?;
    let rule = set_aside(&report.entries());
    let (negating, closing) = (negating()?.this(), closing()?.this());
    assert!(
        rule == negating || rule == closing,
        "a rule of the cycle is set aside: {rule}"
    );
    // Without the negating rule nothing derives `p`; without the closing
    // rule nothing derives `q`, and `p` holds where the base does.
    let expected = if rule == closing {
        vec![document()]
    } else {
        vec![]
    };
    assert_eq!(
        rows, expected,
        "`unseen/p` answers without the rule set aside"
    );

    let (again, report) = read(&main, session, unseen("p")?).await?;
    assert_eq!(again, expected, "a read after it answers the same");
    assert_eq!(
        set_aside(&report.entries()),
        rule,
        "and reports the same rule"
    );
    let (q, report) = read(&main, session, unseen("q")?).await?;
    assert_eq!(
        q,
        Vec::<Entity>::new(),
        "`unseen/q` answers: nothing derives it once either rule is set aside"
    );
    assert_eq!(set_aside(&report.entries()), rule);

    assert_eq!(
        rules_under(&main, session, "dialog.rule/quarantined", "entity:").await?,
        vec![rule.clone()],
        "the rule is answered as set aside"
    );
    assert_eq!(
        rules_under(&main, session, "dialog.rule/error", "text:").await?,
        vec![rule.clone()],
        "the rule is answered with why"
    );

    let (notes, report) = read(&main, session, read_of("unseen/note", "note", "text:")?).await?;
    assert_eq!(
        notes,
        vec!["note:1".parse::<Entity>()?],
        "an unrelated read answers"
    );
    assert!(report.is_empty(), "{:?}", report.entries());

    assert_eq!(main.revision(), revision, "the reads wrote nothing");
    Ok(())
}

/// Both rules installed on one replica, the closing one last: the read
/// sets the closing rule aside, the newest of the cycle, and `unseen/p`
/// reads as it did before the closing rule arrived.
async fn set_aside_newest_installed<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    hide_from_analysis(&branch, "unseen/q");
    seeded(&branch, session, negating()?).await?;
    let (before, _) = read(&branch, session, unseen("p")?).await?;
    assert_eq!(before, vec![document()]);
    commit(&branch, session, vec![closing()?], Changes::new()).await?;
    let (rows, report) = read(&branch, session, unseen("p")?).await?;
    assert_eq!(
        set_aside(&report.entries()),
        closing()?.this(),
        "the closing rule, installed last, is set aside"
    );
    assert_eq!(rows, before, "`unseen/p` reads as before it arrived");
    Ok(())
}

/// A cycle far longer than the depth a read starts checking from:
/// `unseen/p` negates `unseen/q`, which reads `d59`, each `dN` reading
/// `d(N-1)` and `d0` reading `p`, sixty-two concepts round. The read goes
/// round it once without finding itself, finds itself on the second
/// round, and the newest rule of the sixty-two is set aside, the whole
/// cycle reported; the stack holds however deep the read went.
async fn set_aside_a_deep_cycle<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    const LINKS: usize = 60;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    hide_from_analysis(&branch, "unseen/q");
    seeded(&branch, session, negating()?).await?;
    let mut links = vec![link("d0", "p")?];
    for at in 1..LINKS {
        links.push(link(&format!("d{at}"), &format!("d{}", at - 1))?);
    }
    commit(&branch, session, links, Changes::new()).await?;
    // The rule closing the cycle, installed last.
    let closing = link("q", &format!("d{}", LINKS - 1))?;
    commit(&branch, session, vec![closing.clone()], Changes::new()).await?;

    let (rows, report) = read(&branch, session, unseen("p")?).await?;
    let reported = set_aside_all(&report.entries());
    let [(rule, concept, cycle)] = reported.as_slice() else {
        panic!("one rule is set aside: {:?}", report.entries());
    };
    assert_eq!(*rule, closing.this(), "the rule installed last");
    assert_eq!(*concept, on("q"), "which concludes `unseen/q`");
    // The cycle names the relations the descent read, as the analysis
    // names them, whatever the rule body read each as: `unseen/q` as
    // `p`'s rule negates it, every other relation as a link reads it.
    let mut round: Vec<Entity> = cycle.clone();
    round.sort();
    let mut expected: Vec<Entity> = once("q".to_string())
        .chain(once("p".to_string()))
        .chain((0..LINKS).map(|at| format!("d{at}")))
        .map(|relation| on(&relation))
        .collect();
    expected.sort();
    assert_eq!(round, expected, "the whole cycle is reported");
    assert_eq!(
        rows,
        vec![document()],
        "`unseen/p` reads as before the cycle closed"
    );
    Ok(())
}

/// The closing rule set aside, then retracted: the report clears, the
/// rule is answered set aside no longer, and `unseen/p` answers what the
/// base holds, with nothing left out.
async fn retracting_the_rule_set_aside_clears_the_report<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    hide_from_analysis(&main, "unseen/q");
    seeded(&main, session, negating()?).await?;
    commit(&main, session, vec![closing()?], Changes::new()).await?;
    let (_, report) = read(&main, session, unseen("p")?).await?;
    assert_eq!(set_aside(&report.entries()), closing()?.this());
    assert_eq!(
        rules_under(&main, session, "dialog.rule/quarantined", "entity:").await?,
        vec![closing()?.this()]
    );

    main.transaction()
        .retract(closing()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let (rows, report) = read(&main, session, unseen("p")?).await?;
    assert_eq!(rows, vec![document()], "`unseen/p` answers the base");
    assert!(
        set_aside_all(&report.entries()).is_empty(),
        "nothing is reported set aside: {:?}",
        report.entries()
    );
    assert_eq!(
        rules_under(&main, session, "dialog.rule/quarantined", "entity:").await?,
        Vec::<Entity>::new(),
        "no rule is answered set aside"
    );
    assert_eq!(
        rules_under(&main, session, "dialog.rule/error", "text:").await?,
        Vec::<Entity>::new(),
        "no rule is answered with an error"
    );
    Ok(())
}

/// `unseen/p(x) := b :- unseen/base0(x) = b`: a rule of `unseen/p` beside
/// the cycle, answering `doc:0` without going round it.
fn direct() -> Result<DeductiveRule> {
    link("p", "base0")
}

/// A read that hands its caller rows before it meets the cycle cannot
/// run again without handing them twice. It ends with
/// [`EvaluationError::ReadsItself`] after them, naming the cycle, and
/// reports nothing itself. The rule is set aside for every read after it,
/// which answers each row once and reports the rule.
///
/// A concept's read gathers every rule's answer for a row before it
/// yields, so it meets the cycle before it yields anything and is run
/// again (the tests above). A body asked with no rule (a
/// [`PremiseQuery`]) yields as each row of its first premise is joined.
/// Here `unseen/seed` holds `doc:0` and `doc:1`. `doc:0`'s `unseen/p` is
/// answered by the rule beside the cycle; `doc:1`'s goes round it.
async fn a_read_that_answered_before_the_cycle<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    hide_from_analysis(&main, "unseen/q");
    let mut changes = Changes::new();
    changes.associate(
        "unseen/base0".parse()?,
        "doc:0".parse()?,
        Value::Boolean(true),
        Cardinality::One,
    );
    for each in ["doc:0", "doc:1"] {
        for the in ["unseen/seed", "unseen/order"] {
            changes.associate(
                the.parse()?,
                each.parse()?,
                Value::Boolean(true),
                Cardinality::One,
            );
        }
    }
    commit(&main, session, vec![direct()?], changes).await?;
    seeded(&main, session, negating()?).await?;
    commit(&main, session, vec![closing()?], Changes::new()).await?;
    let revision = main.revision();
    let doc0: Entity = "doc:0".parse()?;

    let query = main.query();
    let answered = query.select(seeded_p()?).perform(session);
    let report = answered.report();
    let first: Vec<Result<PremiseRow, EvaluationError>> = answered.collect().await;
    let [Ok(row), Err(error)] = first.as_slice() else {
        panic!("one row, then the error: {first:?}");
    };
    assert_eq!(
        row.get("this"),
        Some(&Value::Entity(doc0.clone())),
        "the row answered before the cycle"
    );
    assert!(
        matches!(error, EvaluationError::ReadsItself { cycle, .. } if cycle.len() == 2),
        "the read ends naming the cycle: {error:?}"
    );
    assert_eq!(
        set_aside_all(&report.entries()),
        Vec::new(),
        "the read that failed reports no rule: its error names the cycle"
    );

    for _ in 0..2 {
        let query = main.query();
        let (rows, report) = query
            .select(seeded_p()?)
            .perform(session)
            .try_report()
            .await?;
        let rows: Vec<Option<&Value>> = rows.iter().map(|row| row.get("this")).collect();
        assert_eq!(
            rows,
            vec![
                Some(&Value::Entity(doc0.clone())),
                Some(&Value::Entity(document()))
            ],
            "each row once, `doc:1` as `unseen/p` answers it without the rule"
        );
        assert_eq!(
            set_aside(&report.entries()),
            closing()?.this(),
            "the rule set aside is reported"
        );
    }
    assert_eq!(main.revision(), revision, "the reads wrote nothing");
    Ok(())
}

/// `unseen/seed` and `unseen/order` of `?this`, both true: a concept of
/// two attributes, read row by row rather than merged on the entity as an
/// attribute's read is.
fn seed() -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        "seed": { "the": "unseen/seed", "as": "boolean:" },
        "order": { "the": "unseen/order", "as": "boolean:" }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    for name in ["seed", "order"] {
        terms.insert(name.to_string(), Term::Constant(Value::Boolean(true)));
    }
    Ok(ConceptQuery { predicate, terms })
}

/// `seed(x), x = that, unseen/p(x) = p`, asked with no rule: each `x`
/// `seed` holds, joined to its `unseen/p` in turn. The equality is a step
/// no merge reads, so the premises join row by row.
fn seeded_p() -> Result<PremiseQuery> {
    let premises = vec![
        Premise::Assert(Proposition::Concept(seed()?)),
        Term::<Entity>::var("this").is(Term::<Entity>::var("that")),
        Premise::Assert(Proposition::Concept(unseen("p")?)),
    ];
    Ok(PremiseQuery::new(premises, ["this"])?.this("this")?)
}

/// Read `unseen/{first}` then `unseen/{second}` on `branch`: the rules
/// the reads reported set aside, in the order they were, then what
/// `unseen/p` and `unseen/{other}` answer and which rules
/// `dialog.rule/quarantined` names once both were read.
async fn read_in_turn<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    other: &str,
    order: [&str; 2],
) -> Result<(Vec<Entity>, Vec<Vec<Entity>>, Vec<Entity>)> {
    let mut set: Vec<Entity> = Vec::new();
    for relation in order {
        let (_, report) = read(branch, session, unseen(relation)?).await?;
        for (rule, _, _) in set_aside_all(&report.entries()) {
            if !set.contains(&rule) {
                set.push(rule);
            }
        }
    }
    let mut after = Vec::new();
    for relation in ["p", other] {
        after.push(read(branch, session, unseen(relation)?).await?.0);
    }
    let mut quarantined =
        rules_under(branch, session, "dialog.rule/quarantined", "entity:").await?;
    quarantined.sort();
    Ok((set, after, quarantined))
}

/// Two cycles sharing a rule, `p -> q -> p` and `r -> q -> r`, where the
/// shared rule `unseen/q := p, r` reads both `p` and `r`, on two branches
/// holding the same rules, the shared one installed first: one branch
/// reads `p` then `r`, the other `r` then `p`.
///
/// They set aside the same rule. Every read of `unseen/q` reads `p` first,
/// as the stored rule has its premises in one order, so whichever relation a
/// read starts from, it goes round `p` and `q`. The choice
/// ([`ProgramAnalysis::set_aside_over`]) depends on the cycle's concepts only,
/// and is `unseen/p`'s rule, the newer of the two. With it aside `p` has no
/// row and so `q` has none: `r` answers `doc:1` and `p` nothing, on both.
///
/// [`ProgramAnalysis::set_aside_over`]: dialog_query::session::ProgramAnalysis::set_aside_over
async fn overlapping_cycles_read_in_two_orders<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let p = negating()?.this();
    for (name, order) in [("first", ["p", "r"]), ("second", ["r", "p"])] {
        let branch = repo.branch(name).open().perform(session).await?;
        hide_from_analysis(&branch, "unseen/q");
        commit(&branch, session, vec![closing_both()?], Changes::new()).await?;
        commit(&branch, session, vec![negating()?], base()?).await?;
        commit(&branch, session, vec![negating_into("r")?], Changes::new()).await?;
        let (set, after, quarantined) = read_in_turn(&branch, session, "r", order).await?;
        assert_eq!(
            set,
            vec![p.clone()],
            "{name}: `unseen/p`'s rule is set aside"
        );
        assert_eq!(
            after,
            vec![vec![], vec![document()]],
            "{name}: `r` answers `doc:1`, `p` nothing"
        );
        assert_eq!(quarantined, vec![p.clone()], "{name}: and is quarantined");
    }
    Ok(())
}

/// The outcome of reading two crossing cycles in either order, on two
/// branches holding the same rules:
///
/// - `p -> q -> s -> p`: `unseen/p` negates `unseen/q`, `q := s`, `s := p`;
/// - `{other} -> q -> s -> {other}`: `unseen/{other}` negates `unseen/q`,
///   `q := s`, `s := {other}`.
///
/// `q := s` is on both, installed after `p`'s rule and `s := p` and
/// before `{other}`'s rule and `s := {other}`: the newest of the first
/// cycle and not of the second.
async fn crossing<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    other: &str,
) -> Result<Vec<(Vec<Entity>, Vec<Vec<Entity>>, Vec<Entity>)>> {
    let repo = test_repo(session, peer).await;
    let mut outcomes = Vec::new();
    for (name, order) in [("first", ["p", other]), ("second", [other, "p"])] {
        let branch = repo.branch(name).open().perform(session).await?;
        hide_from_analysis(&branch, "unseen/q");
        commit(
            &branch,
            session,
            vec![negating()?, link("s", "p")?],
            base()?,
        )
        .await?;
        commit(&branch, session, vec![link("q", "s")?], Changes::new()).await?;
        commit(
            &branch,
            session,
            vec![negating_into(other)?, link("s", other)?],
            Changes::new(),
        )
        .await?;
        outcomes.push(read_in_turn(&branch, session, other, order).await?);
    }
    Ok(outcomes)
}

/// Two cycles sharing a rule that is the newest of one and not of the
/// other ([`crossing`]), read in either order on two branches.
///
/// The orders agree. A read of `p` or of the other goes through
/// `unseen/s`, whose two rules are tried in the same order whichever
/// concept the read entered by, so both orders meet the same cycle first:
/// the order of `s`'s rules decides which, not the order of the reads.
///
/// - Where `s := p` is tried first, every read meets the first cycle,
///   `q := s` (its newest) is set aside, and that breaks both.
/// - Where `s := {other}` is tried first, every read meets the second cycle,
///   whose newest is the rule of `{other}`, set aside; the next read meets
///   the first and sets `q := s` aside.
///
/// Which cycle is met first, and so what is set aside, can differ
/// between two programs that differ only in a rule's identity, but not
/// between two replicas holding the same rules that read in another
/// order.
async fn crossing_cycles_read_in_two_orders<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let shared = link("q", "s")?.this();
    // The rules of one concept are tried in the order of their identities, and
    // of the two rules one commit brings, the one of the greater identity
    // counts as the newer: here the rule of `{other}`.
    let named = |before: bool| -> Result<String> {
        let ours = link("s", "p")?.this();
        for at in 0..32 {
            let name = format!("r{at}");
            let linking = link("s", &name)?.this();
            if (linking < ours) == before && linking < negating_into(&name)?.this() {
                return Ok(name);
            }
        }
        anyhow::bail!("no name of 32 is tried before `s := p`: {before}")
    };
    let late = named(false)?;
    let [first, second] = crossing(session, peer, &late)
        .await?
        .try_into()
        .expect("two");
    assert_eq!(first, second, "named `{late}`, the orders agree");
    assert_eq!(
        first,
        (
            vec![shared.clone()],
            vec![vec![document()], vec![document()]],
            vec![shared.clone()]
        ),
        "named `{late}`, `q := s` is set aside and both answer `doc:1`"
    );

    let early = named(true)?;
    let other = negating_into(&early)?.this();
    let [first, second] = crossing(session, peer, &early)
        .await?
        .try_into()
        .expect("two");
    assert_eq!(first, second, "named `{early}`, the orders agree");
    let mut quarantined = vec![other.clone(), shared.clone()];
    quarantined.sort();
    assert_eq!(
        first,
        (
            vec![other, shared],
            vec![vec![document()], vec![]],
            quarantined
        ),
        "named `{early}`, its rule is set aside, then `q := s`"
    );
    Ok(())
}

/// `main` holding `unseen/p`'s rule and [`seeing`], `unseen/p`'s concept
/// marked a command when `command`, then the closing rule committed, then
/// a commit writing `unseen/poke(doc:1)`, which [`seeing`] watches. Each
/// commit lands. What `unseen/poke` and `unseen/seen` hold after, the
/// rule the reads report set aside, and the rules
/// `dialog.rule/quarantined` names.
async fn commit_round_the_cycle<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    command: bool,
) -> Result<(Vec<Entity>, Vec<Entity>, Entity, Vec<Entity>)> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    hide_from_analysis(&main, "unseen/q");
    seeded(&main, session, negating()?).await?;
    let mut install = main.transaction().assert(seeing()?);
    if command {
        install = install.assert(Transient(
            read_of("unseen/p", "p", "boolean:")?.predicate.this(),
        ));
    }
    install.commit().publish().perform(session).await?;
    commit(&main, session, vec![closing()?], Changes::new()).await?;
    let mut poke = Changes::new();
    poke.associate(
        "unseen/poke".parse()?,
        document(),
        Value::Boolean(true),
        Cardinality::One,
    );
    commit(&main, session, Vec::new(), poke).await?;

    let (poked, _) = read(&main, session, unseen("poke")?).await?;
    let (seen, _) = read(&main, session, unseen("seen")?).await?;
    let (_, report) = read(&main, session, unseen("p")?).await?;
    let quarantined = rules_under(&main, session, "dialog.rule/quarantined", "entity:").await?;
    Ok((poked, seen, set_aside(&report.entries()), quarantined))
}

/// A commit writing what an inductive rule watches evaluates the rule's
/// body seeded by the write, and the body goes round a cycle the closing
/// rule, committed before, closed: the commit lands, its own fact with
/// it, the closing rule is set aside and reported, and the inductive rule
/// derives what `unseen/p` holds without it.
async fn a_commit_seeding_a_rule_round_the_cycle<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (poked, seen, rule, quarantined) = commit_round_the_cycle(session, peer, false).await?;
    assert_eq!(poked, vec![document()], "the commit's own fact landed");
    assert_eq!(rule, closing()?.this(), "the closing rule is set aside");
    assert_eq!(quarantined, vec![rule], "and answered as set aside");
    assert_eq!(
        seen,
        vec![document()],
        "the inductive rule derived what `unseen/p` holds without it"
    );
    Ok(())
}

/// An inductive rule whose body reads a command (`unseen/p`'s concept,
/// marked transient) is first asked whether the command has a row this
/// round, a read of `unseen/p` alone, and that read goes round the cycle
/// as the commit installing the closing rule evaluates it: the commit
/// lands, and so does the next, the closing rule set aside and reported.
async fn a_commit_reading_a_command_round_the_cycle<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (poked, seen, rule, quarantined) = commit_round_the_cycle(session, peer, true).await?;
    assert_eq!(poked, vec![document()], "the commit's own fact landed");
    assert_eq!(rule, closing()?.this(), "the closing rule is set aside");
    assert_eq!(quarantined, vec![rule], "and answered as set aside");
    assert_eq!(
        seen,
        vec![document()],
        "the inductive rule derived what `unseen/p` holds without it"
    );
    Ok(())
}

/// `unseen/seen(x) := p` whenever `unseen/poke(x)` is written and
/// `unseen/p(x) = p`, unless that is said: an inductive rule whose body reads
/// round the cycle.
pub(super) fn seeing() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": "unseen/seen", "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "poke": { "the": "unseen/poke", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "poke": true }
            },
            {
                "assert": { "with": { "p": { "the": "unseen/p", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "p": { "?": { "name": "seen" } } }
            }
        ],
        "unless": [{
            "assert": { "with": { "seen": { "the": "unseen/seen", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "seen": { "?": { "name": "seen" } } }
        }]
    }))?)
}

/// The closing rule and an inductive rule reading `unseen/p` arrive on
/// `main` from a peer. A commit on `main` writing what the inductive
/// rule watches fires it, and its body goes round the cycle: the commit
/// lands, its own facts with it, the rule of the cycle is set aside and
/// reported as a read reports it, and what the inductive rule derives is
/// derived without it.
async fn a_commit_whose_rule_goes_round_the_cycle<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    hide_from_analysis(&main, "unseen/q");
    let other = repo.branch("other").open().perform(session).await?;
    seeded(&main, session, negating()?).await?;
    other
        .transaction()
        .assert(closing()?)
        .assert(seeing()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    main.pull(crate::Download::MinimalRanges)
        .from(&other)
        .perform(session)
        .await?;

    let mut poke = Changes::new();
    poke.associate(
        "unseen/poke".parse()?,
        document(),
        Value::Boolean(true),
        Cardinality::One,
    );
    commit(&main, session, Vec::new(), poke).await?;

    let (poked, _) = read(&main, session, unseen("poke")?).await?;
    assert_eq!(poked, vec![document()], "the commit's own fact landed");
    let (_, report) = read(&main, session, unseen("p")?).await?;
    // `unseen/p`'s rule and the closing rule were committed concurrently,
    // each at the first edition of its line, so neither is newer: the
    // hash of the version that carries each breaks the tie. Every replica
    // holding the two commits breaks it alike, but the hash varies with
    // the keys that signed them, so which rule it is varies run to run.
    let rule = set_aside(&report.entries());
    let (negating, closing) = (negating()?.this(), closing()?.this());
    assert!(
        rule == negating || rule == closing,
        "a rule of the cycle: {rule}"
    );
    assert_eq!(
        rules_under(&main, session, "dialog.rule/quarantined", "entity:").await?,
        vec![rule.clone()],
        "the rule is answered as set aside"
    );
    let (seen, _) = read(&main, session, unseen("seen")?).await?;
    let expected = if rule == closing {
        vec![document()]
    } else {
        vec![]
    };
    assert_eq!(
        seen, expected,
        "the inductive rule derived what `unseen/p` holds without the rule"
    );
    Ok(())
}

/// A commit writing `unseen/p(doc:1)`, a relation a rule derives, under
/// cardinality one reads what the rules derive of it to succeed it, and
/// that read goes round the cycle: the commit lands and the rule of the
/// cycle is set aside and reported.
async fn a_commit_succeeding_a_derived_claim_goes_round_the_cycle<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    hide_from_analysis(&main, "unseen/q");
    seeded(&main, session, negating()?).await?;
    commit(&main, session, vec![closing()?], Changes::new()).await?;

    let mut claim = Changes::new();
    claim.associate(
        "unseen/p".parse()?,
        document(),
        Value::Boolean(false),
        Cardinality::One,
    );
    commit(&main, session, Vec::new(), claim).await?;

    let (_, report) = read(&main, session, unseen("p")?).await?;
    assert_eq!(
        set_aside(&report.entries()),
        closing()?.this(),
        "the closing rule, installed last, is set aside"
    );
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_sets_aside_a_cycle_a_peer_closes_that_the_analysis_does_not_see()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                set_aside_when_a_peer_closes_it(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_the_newest_rule_of_a_cycle_the_analysis_does_not_see()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                set_aside_newest_installed(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_cycle_far_deeper_than_the_check_starts() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                set_aside_a_deep_cycle(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_clears_the_report_when_the_rule_set_aside_is_retracted() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                retracting_the_rule_set_aside_clears_the_report(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_ends_a_read_that_answered_before_meeting_the_cycle() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                a_read_that_answered_before_the_cycle(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_cycles_sharing_a_rule_read_in_either_order() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                overlapping_cycles_read_in_two_orders(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_crossing_cycles_read_in_either_order() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                crossing_cycles_read_in_two_orders(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_lands_a_commit_seeding_a_rule_round_the_cycle() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                a_commit_seeding_a_rule_round_the_cycle(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_lands_a_commit_reading_a_command_round_the_cycle() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                a_commit_reading_a_command_round_the_cycle(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_lands_a_commit_whose_inductive_rule_goes_round_the_cycle() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                a_commit_whose_rule_goes_round_the_cycle(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_lands_a_commit_succeeding_a_claim_read_round_the_cycle() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                a_commit_succeeding_a_derived_claim_goes_round_the_cycle(&session, &peer).await
            }
        }
    };
}

// The volatile provider needs no root.
cases!(volatile, _root = (), test_session_with_peer().await);

// Native only: the filesystem provider is the native one. In the browser
// a branch is kept in IndexedDB and OPFS, and the web run of the
// `volatile` cases pins the same scenarios there.
#[cfg(not(target_arch = "wasm32"))]
cases!(
    filesystem,
    root = tempfile::tempdir()?,
    filesystem_session_with_peer(root.path()).await?
);
