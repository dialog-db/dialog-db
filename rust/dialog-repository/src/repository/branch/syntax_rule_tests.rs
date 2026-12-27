//! Rules about syntax stored in a branch: written by an author, by a peer
//! past the check, and read by the operators of the forms being compiled.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

mod ahead;
mod sync;

use std::collections::BTreeSet;

use anyhow::Result;
use base58::ToBase58 as _;
use dialog_corpus::{
    Cardinality, Composite, Entity, Fact, Instruction, Relation, Selector, Statement, Update, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::definition::Definition;
use dialog_query::definition::syntax::SyntaxRule;
use dialog_query::query::Output as _;
use dialog_query::{ConceptConclusion, ConceptQuery, Parameters, Term};
use futures_util::{TryStreamExt as _, stream};

use crate::helpers::test_repo;
use crate::{Branch, CommitError, RuleError};

fn symbol(name: &str) -> Value {
    Value::Symbol(match name.contains('/') {
        true => name.parse().expect("a symbol"),
        false => format!("/{name}").parse().expect("a word"),
    })
}

fn text(text: &str) -> Value {
    Value::String(text.into())
}

fn list(items: impl IntoIterator<Item = Value>) -> Value {
    Value::Composite(Composite::list(items).expect("a list"))
}

fn set(items: impl IntoIterator<Item = Value>) -> Value {
    Value::Composite(Composite::set(items).expect("a set"))
}

fn map<'a>(entries: impl IntoIterator<Item = (&'a str, Value)>) -> Value {
    let entries = entries.into_iter().map(|(key, value)| (text(key), value));
    Value::Composite(Composite::map(entries).expect("a map"))
}

/// `(_ dialog/claim-many {:the the :of ?f :is is})`
fn fact(the: &str, is: Value) -> Value {
    let the = Value::Entity(format!("{the}:").parse().expect("a relation"));
    list([
        symbol("_"),
        symbol("dialog/claim-many"),
        map([("the", the), ("of", symbol("?f")), ("is", is)]),
    ])
}

/// `` `(operator ?x) ``
fn form(operator: &str) -> Value {
    list([symbol("quasiquote"), list([symbol(operator), symbol("?x")])])
}

fn reads_form(operator: &str) -> Value {
    fact("dialog.syntax/form", form(operator))
}

fn unless(premise: Value) -> Value {
    list([symbol("unless"), premise])
}

fn deduce(when: impl IntoIterator<Item = Value>, assert: Value) -> Value {
    list([
        symbol("deduce"),
        map([("when", set(when)), ("assert", set([assert]))]),
    ])
}

fn rule(when: impl IntoIterator<Item = Value>, assert: Value) -> Result<SyntaxRule> {
    let definition = Definition::read(&deduce(when, assert))?;
    Ok(SyntaxRule::new(&definition)?)
}

/// A rule that expands `(operator ?x)` to `(made ?x)`.
pub(super) fn expands(operator: &str, made: &str) -> Result<SyntaxRule> {
    rule(
        [reads_form(operator)],
        fact("dialog.syntax/expansion", form(made)),
    )
}

/// Facts written as the engine's own, whatever they say.
struct Recorded(Vec<(Relation, Entity, Value)>);

impl Statement for Recorded {
    fn assert(self, update: &mut impl Update) {
        for (the, of, is) in self.0 {
            update.record(the, of, is, Cardinality::Many);
        }
    }

    fn retract(self, update: &mut impl Update) {
        for (the, of, is) in self.0 {
            update.unrecord(the, of, is);
        }
    }
}

type Facts = Vec<(Relation, Entity, Value)>;

fn facts_of(rule: &SyntaxRule) -> Facts {
    (rule.facts().into_iter())
        .map(|(the, is)| (the, rule.entity().clone(), is))
        .collect()
}

fn index(attribute: &str, of: &Entity, key: &str) -> Result<(Relation, Entity, Value)> {
    Ok((attribute.parse()?, of.clone(), Value::Entity(key.parse()?)))
}

const SOURCE: &str = "dialog.rule/source";
const OPERATOR: &str = "dialog.rule/operator";

/// `value` under the entity that names it at the version `spelled`, found by
/// `operator`.
fn stored_as(spelled: &str, value: Value, operator: &str) -> Result<(Entity, Facts)> {
    let reference = value.reference().as_bytes().as_slice().to_base58();
    let entity: Entity = format!("deduce:{spelled}:{reference}").parse()?;
    let facts = vec![
        (SOURCE.parse()?, entity.clone(), value),
        index(OPERATOR, &entity, &format!("operator:{operator}"))?,
    ];
    Ok((entity, facts))
}

/// `definition` with `version` in it.
fn stamped(definition: &Value, version: &str) -> Value {
    let Value::Composite(parts) = definition else {
        panic!("a definition")
    };
    let parts: Vec<Value> = parts.items().collect();
    let Value::Composite(body) = &parts[1] else {
        panic!("a struct")
    };
    let stamp = (text("version"), text(version));
    let body = Composite::map(body.entries().chain([stamp])).expect("a map");
    list([parts[0].clone(), Value::Composite(body)])
}

async fn commit<S: PeerSpace, T: Statement>(
    branch: &Branch,
    session: &Peer<S, Session>,
    statement: T,
) -> Result<(), CommitError> {
    #[allow(deprecated)]
    let done = (branch.transaction().assert(statement).commit())
        .publish()
        .perform(session)
        .await;
    done.map(|_| ())
}

/// Lands `facts` as a pull does: past the check an author's commit takes.
async fn arrive<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    facts: Facts,
) -> Result<()> {
    let written = facts.into_iter().map(|(the, of, is)| {
        let fact = Fact { the, of, is };
        Instruction::Assert(fact, Cardinality::Many)
    });
    branch
        .commit(stream::iter(written.collect::<Vec<_>>()))
        .machinery()
        .perform(session)
        .await?;
    Ok(())
}

/// Every fact stored of `entity`.
async fn stored<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    entity: &Entity,
) -> Result<Vec<Fact>> {
    let facts = (branch.claims().select(Selector::new().of(entity.clone())))
        .to_owned()
        .perform(session)
        .await?;
    Ok(facts.try_collect().await?)
}

/// What `dialog.rule/invalid` answers: each rule and why.
async fn reported<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<(Entity, String)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("reason".into(), Term::var("reason"));
    let predicate = serde_json::from_value(serde_json::json!({ "with": {
        "reason": { "the": "dialog.rule/invalid", "as": "text:", "cardinality": "many" }
    }}))?;
    let rows = (branch.query().select(ConceptQuery { predicate, terms }))
        .perform(session)
        .try_vec()
        .await?;
    let reason = |row: &ConceptConclusion| match row.source().value_of("reason") {
        Some(Value::String(reason)) => Some((row.entity().clone(), reason.clone())),
        _ => None,
    };
    Ok(rows.iter().filter_map(reason).collect())
}

/// The entities of the rules `operators` take part by, and of those set aside
/// with the kind of each.
async fn taken<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    operators: &[&str],
) -> Result<(BTreeSet<Entity>, Vec<(Entity, &'static str)>)> {
    let mut rules = branch.syntax_rules();
    assert!(rules.take(operators.iter().copied(), session).await?);
    assert!(!rules.take(operators.iter().copied(), session).await?);
    let used = rules.rules().map(|rule| rule.entity().clone()).collect();
    let aside = (rules.set_aside().iter())
        .map(|(entity, error)| (entity.clone(), error.code()))
        .collect();
    Ok((used, aside))
}

fn entities<'r>(rules: impl IntoIterator<Item = &'r SyntaxRule>) -> BTreeSet<Entity> {
    (rules.into_iter())
        .map(|rule| rule.entity().clone())
        .collect()
}

/// The rules of an operator are read with what they lead to and nothing else.
#[dialog_common::test]
async fn it_reads_the_rules_of_an_operator_and_what_they_lead_to() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let nothing = taken(&branch, &session, &["app/greet"]).await?;
    assert_eq!(nothing, Default::default(), "a branch with no commit");

    let greet = expands("app/greet", "app/say")?;
    let other = expands("app/other", "app/say")?;
    // `app/do` concludes a relation. Another rule, of no operator, turns it
    // into a warning, and a third is what it is read beside.
    let does = rule([reads_form("app/do")], fact("app.do/part", symbol("?x")))?;
    let tells = rule(
        [
            fact("app.do/part", symbol("?x")),
            fact("app.do/why", symbol("?y")),
        ],
        fact("dialog.syntax/warning", symbol("?y")),
    )?;
    let why = rule([reads_form("app/why")], fact("app.do/why", symbol("?x")))?;
    for rule in [&greet, &other, &does, &tells, &why] {
        commit(&branch, &session, rule.clone()).await?;
    }
    let (used, aside) = taken(&branch, &session, &["app/greet"]).await?;
    assert_eq!((used, aside), (entities([&greet]), vec![]));
    let (used, aside) = taken(&branch, &session, &["app/do"]).await?;
    assert_eq!((used, aside), (entities([&does, &tells, &why]), vec![]));

    // One that reads what any rule concludes of a form takes part in each.
    let watches = rule(
        [fact("dialog.syntax/expansion", symbol("_"))],
        fact("dialog.syntax/warning", text("seen")),
    )?;
    commit(&branch, &session, watches.clone()).await?;
    let (used, _) = taken(&branch, &session, &["app/greet"]).await?;
    assert_eq!(used, entities([&greet, &watches]));

    // An open set stays at its revision, and a rule withdrawn is not found.
    let mut open = branch.syntax_rules();
    #[allow(deprecated)]
    (branch.transaction().retract(greet.clone()).commit())
        .publish()
        .perform(&session)
        .await?;
    open.take(["app/greet"], &session).await?;
    assert_eq!(entities(open.rules()), entities([&greet, &watches]));
    let (used, aside) = taken(&branch, &session, &["app/greet"]).await?;
    assert_eq!((used, aside), (entities([&watches]), vec![]));
    assert!(
        stored(&branch, &session, greet.entity()).await?.is_empty(),
        "nothing of it is left"
    );
    commit(&branch, &session, greet.clone()).await?;
    let (used, _) = taken(&branch, &session, &["app/greet"]).await?;
    assert_eq!(used, entities([&greet, &watches]), "asserted again");
    assert_eq!(reported(&branch, &session).await?, vec![]);
    Ok(())
}

/// What an author writes and no compile could use is refused at the commit
/// with its reason, and nothing of it is stored.
#[dialog_common::test]
async fn it_refuses_a_rule_no_compile_could_use_at_the_commit() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let greet = expands("app/greet", "app/say")?;
    let expansion = || fact("dialog.syntax/expansion", form("app/say"));
    let core = stamped(&deduce([reads_form("concept")], expansion()), "1");

    let refused = async |facts: Facts| -> Result<RuleError> {
        let entity = facts[0].1.clone();
        match commit(&branch, &session, Recorded(facts)).await {
            Err(CommitError::InvalidRule { rule, reason }) => {
                assert_eq!(rule, entity);
                assert!(stored(&branch, &session, &entity).await?.is_empty());
                Ok(reason)
            }
            other => anyhow::bail!("{other:?}"),
        }
    };
    // Its variables are not numbered.
    let (_, facts) = stored_as("1", core, "concept")?;
    assert_eq!(refused(facts).await?, RuleError::Uncanonical);
    let named = Definition::read(&deduce([reads_form("concept")], expansion()))?.named()?;
    let (_, facts) = stored_as("1", named.value().clone(), "concept")?;
    assert_eq!(
        refused(facts).await?,
        RuleError::DialogOperator {
            operator: "concept".into()
        }
    );
    let newer = stamped(&deduce([], fact("app/new", text("x"))), "2");
    let (_, facts) = stored_as("2", newer, "app/greet")?;
    assert_eq!(
        refused(facts).await?,
        RuleError::NewerDefinition { version: 2 }
    );
    // Under the entity of another rule, with no index, and with one too many.
    let mut forged = facts_of(&greet);
    forged[0].2 = expands("app/other", "app/say")?.value().clone();
    assert_eq!(refused(forged).await?, RuleError::Forged);
    let unlisted = facts_of(&greet)[..1].to_vec();
    assert_eq!(
        refused(unlisted).await?,
        RuleError::Misindexed {
            missing: vec!["dialog.rule/operator operator:app/greet".into()],
            beyond: vec![],
        }
    );
    let mut more = facts_of(&greet);
    more.push(index(OPERATOR, greet.entity(), "operator:app/other")?);
    assert_eq!(
        refused(more).await?,
        RuleError::Misindexed {
            missing: vec![],
            beyond: vec!["dialog.rule/operator operator:app/other".into()],
        }
    );
    commit(&branch, &session, greet.clone()).await?;
    let (used, _) = taken(&branch, &session, &["app/greet"]).await?;
    assert_eq!(used, entities([&greet]));
    Ok(())
}

/// Two rules that are each good and rest on each other's absence.
fn joint() -> Result<(SyntaxRule, SyntaxRule)> {
    let one = |this: &str, other: &str| {
        rule(
            [reads_form("app/pair"), unless(fact(other, symbol("_")))],
            fact(this, text("holds")),
        )
    };
    Ok((
        one("app.pair/a", "app.pair/b")?,
        one("app.pair/b", "app.pair/a")?,
    ))
}

/// An author is refused the rule that closes a cycle, beside the one stored
/// and in one commit, and may write it once the other goes.
#[dialog_common::test]
async fn it_refuses_a_rule_that_closes_a_cycle_at_the_commit() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let (one, other) = joint()?;
    let cycle = |refused: Result<(), CommitError>| {
        assert!(
            matches!(
                &refused,
                Err(CommitError::InvalidRule { reason: RuleError::SyntaxCycle { cycle }, .. })
                    if *cycle == [":app.pair/a", ":app.pair/b"]
            ),
            "{refused:?}"
        );
    };
    let both = [facts_of(&one), facts_of(&other)].concat();
    cycle(commit(&branch, &session, Recorded(both)).await);
    commit(&branch, &session, one.clone()).await?;
    cycle(commit(&branch, &session, other.clone()).await);
    let (used, _) = taken(&branch, &session, &["app/pair"]).await?;
    assert_eq!(used, entities([&one]));

    #[allow(deprecated)]
    (branch
        .transaction()
        .retract(one)
        .assert(other.clone())
        .commit())
    .publish()
    .perform(&session)
    .await?;
    let (used, aside) = taken(&branch, &session, &["app/pair"]).await?;
    assert_eq!((used, aside), (entities([&other]), vec![]));
    Ok(())
}

/// A rule a branch holds keeps its place beside a newer one a peer adds that
/// closes a cycle with it: its author may write it again, and it goes on
/// taking part.
#[dialog_common::test]
async fn it_takes_a_rule_it_holds_again_beside_a_newer_one() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let (one, other) = joint()?;
    commit(&branch, &session, one.clone()).await?;
    arrive(&branch, &session, facts_of(&other)).await?;
    let aside = vec![(other.entity().clone(), "cycle")];
    for _ in 0..2 {
        let (used, set_aside) = taken(&branch, &session, &["app/pair"]).await?;
        assert_eq!((used, &set_aside), (entities([&one]), &aside));
        let mut rules = branch.syntax_rules();
        rules.lay([one.clone()], &session).await?;
        assert!(rules.set_aside().contains_key(other.entity()));
        assert!(!rules.set_aside().contains_key(one.entity()));
        commit(&branch, &session, one.clone()).await?;
    }
    // The newer one is refused again, though it is held as well.
    let refused = commit(&branch, &session, other.clone()).await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule { rule, reason: RuleError::SyntaxCycle { .. } })
                if rule == other.entity()
        ),
        "{refused:?}"
    );
    Ok(())
}

/// A rule a peer stores for an operator that is Dialog's own takes no part,
/// is reported, and is not looked for.
#[dialog_common::test]
async fn it_sets_aside_a_rule_for_a_view() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let expansion = fact("dialog.syntax/expansion", form("app/say"));
    let view = Definition::read(&deduce([reads_form("view/html")], expansion))?.named()?;
    let (entity, facts) = stored_as("1", view.value().clone(), "view/html")?;
    let refused = commit(&branch, &session, Recorded(facts.clone())).await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule { reason: RuleError::DialogOperator { operator }, .. })
                if operator == "view/html"
        ),
        "{refused:?}"
    );
    assert!(stored(&branch, &session, &entity).await?.is_empty());
    arrive(&branch, &session, facts).await?;
    let mut rules = branch.syntax_rules();
    assert!(!rules.take(["view/html", "concept"], &session).await?);
    let (used, aside) = taken(&branch, &session, &["view/html", "app/say"]).await?;
    assert_eq!((used, aside), (BTreeSet::new(), vec![]));
    let reported = reported(&branch, &session).await?;
    assert!(reported.iter().any(|(rule, _)| *rule == entity));
    Ok(())
}

/// A rule that worked goes on working beside one a peer adds that cannot be
/// used with it, and an author is refused that one.
#[dialog_common::test]
async fn it_keeps_the_rule_that_reads_what_a_newer_one_counts() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let read = rule(
        [
            reads_form("app/part"),
            unless(fact("app.part/n", symbol("_"))),
        ],
        fact("dialog.syntax/warning", text("no parts")),
    )?;
    let count = rule(
        [reads_form("app/part")],
        fact("app.part/n", list([symbol("count"), symbol("?x")])),
    )?;
    commit(&branch, &session, read.clone()).await?;
    let refused = commit(&branch, &session, count.clone()).await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule { rule, reason: RuleError::ReadsGathered { relation } })
                if rule == count.entity() && relation == "app.part/n"
        ),
        "{refused:?}"
    );
    assert!(stored(&branch, &session, count.entity()).await?.is_empty());
    arrive(&branch, &session, facts_of(&count)).await?;
    let (used, aside) = taken(&branch, &session, &["app/part"]).await?;
    assert_eq!(used, entities([&read]));
    assert_eq!(aside, vec![(count.entity().clone(), "reads-gathered")]);
    Ok(())
}

/// What a peer wrote and is no rule here is set aside and reported. The
/// branch opens, its other facts read, and every other rule takes part, the
/// good one a peer listed under more operators among them.
#[dialog_common::test]
async fn it_sets_aside_what_a_peer_wrote_and_uses_the_rest() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let greet = expands("app/greet", "app/say")?;
    let other = expands("app/other", "app/say")?;
    commit(&branch, &session, greet.clone()).await?;

    let mut bad = facts_of(&other);
    let expansion = fact("dialog.syntax/expansion", form("app/say"));
    let reserved = deduce(
        [reads_form("app/greet")],
        fact("dialog.rule/invalid", text("x")),
    );
    let reserved = Definition::read(&reserved)?.named()?;
    let (reserved, facts) = stored_as("1", reserved.value().clone(), "app/greet")?;
    bad.extend(facts);
    let written = stamped(&deduce([reads_form("app/greet")], expansion), "1");
    let (uncanonical, facts) = stored_as("1", written, "app/greet")?;
    bad.extend(facts);
    let newer = stamped(&deduce([], fact("app/new", text("x"))), "9");
    let (newer, facts) = stored_as("9", newer, "app/greet")?;
    bad.extend(facts);
    let (junk, facts) = stored_as("1", list([text("junk")]), "app/greet")?;
    bad.extend(facts);
    let absent: Entity = "deduce:1:nothing".parse()?;
    bad.push(index(OPERATOR, &absent, "operator:app/greet")?);
    // Beside a good rule: another value, and an index it does not say.
    bad.push((SOURCE.parse()?, greet.entity().clone(), text("other")));
    bad.push(index(OPERATOR, greet.entity(), "operator:app/other")?);
    let (one, two) = joint()?;
    commit(&branch, &session, one.clone()).await?;
    bad.extend(facts_of(&two));
    arrive(&branch, &session, bad).await?;

    let branch = repo.branch("main").load().perform(&session).await?;
    let (used, aside) = taken(&branch, &session, &["app/greet"]).await?;
    assert_eq!(used, entities([&greet]));
    let mut expected = vec![
        (reserved, "reserved"),
        (uncanonical, "uncanonical"),
        (newer.clone(), "newer"),
        (junk, "undecodable"),
        (absent.clone(), "absent"),
    ];
    expected.sort();
    assert_eq!(aside, expected);
    let mut rules = branch.syntax_rules();
    rules.take(["app/greet", "app/other"], &session).await?;
    assert_eq!(entities(rules.rules()), entities([&greet, &other]));
    assert_eq!(
        rules
            .unread("app/greet")
            .keys()
            .copied()
            .collect::<BTreeSet<_>>(),
        expected.iter().map(|(entity, _)| entity).collect()
    );

    // The newest rule of a cycle, so the one that worked goes on working.
    let (used, aside) = taken(&branch, &session, &["app/pair"]).await?;
    assert_eq!(used, entities([&one]));
    assert_eq!(aside, vec![(two.entity().clone(), "cycle")]);

    // The report says each body that is no rule, and the index facts.
    expected.retain(|(entity, _)| *entity != absent);
    expected.push((greet.entity().clone(), "beside"));
    expected.push((greet.entity().clone(), "misindexed"));
    expected.sort();
    let mut told = reported(&branch, &session).await?;
    told.sort();
    let told: Vec<(Entity, &str)> = (told.iter())
        .map(|(rule, reason)| (rule.clone(), reason.split(':').next().unwrap_or_default()))
        .collect();
    assert_eq!(told, expected);

    // An author goes on writing.
    let more = expands("app/more", "app/say")?;
    commit(&branch, &session, more.clone()).await?;
    let (used, _) = taken(&branch, &session, &["app/more"]).await?;
    assert_eq!(used, entities([&more]));
    Ok(())
}
