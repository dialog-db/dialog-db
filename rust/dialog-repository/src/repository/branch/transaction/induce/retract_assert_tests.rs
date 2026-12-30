//! A round of induction that retracts a claim and asserts one, for one
//! cell.
//!
//! Retracting the old value and asserting the new one is how a rule
//! renames or replaces a record. When the two values coincide in one
//! round, the claim must hold afterwards: retracting it and asserting it
//! again leaves it where it was. The mirror cases pin that a retract
//! alone still removes a claim, an assert alone still adds one, and a
//! retract of one value beside an assert of another leaves the other.
//!
//! Two rules meeting in one round fire in the order of their identities.
//! The outcome must not depend on it, so each case that pairs a retract
//! with an assert runs with the retracting rule firing first and with
//! the asserting rule firing first (see [`Pair`]).
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, CommitError};
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Selector, Update, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::{InductiveRule, InductiveRuleDescriptor, TypeError};
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn entity(name: &str) -> Entity {
    name.parse().expect("a test entity parses")
}

fn relation(the: &str) -> Relation {
    the.parse().expect("a test attribute parses")
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}

fn task() -> Entity {
    entity("task:1")
}

fn list() -> Entity {
    entity("list:1")
}

/// A text field under `the`, of `cardinality`.
fn field(the: &str, cardinality: Cardinality) -> Json {
    json!({ "the": the, "as": "text:", "cardinality": cardinality.name() })
}

/// The values `the` of `of` holds on the branch, sorted.
async fn values<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    of: &Entity,
) -> Result<Vec<Value>> {
    branch.refresh(session).await?;
    let selector = Selector::new().the(relation(the)).of(of.clone());
    let stream = branch.claims().select(selector).perform(session).await?;
    let facts: Vec<_> = stream.collect().await;
    let mut values = facts
        .into_iter()
        .map(|item| item.and_then(|view| view.to_owned()).map(|fact| fact.is))
        .collect::<Result<Vec<_>, _>>()?;
    values.sort_by_key(|value| format!("{value:?}"));
    Ok(values)
}

/// Commits `changes`, the rules in `rules` beside them.
async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: &[InductiveRule],
    changes: Changes,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for rule in rules {
        transaction = transaction.assert(rule.clone());
    }
    transaction
        .assert(changes)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Dispatches `command`: the round it starts is the one tick the rules
/// it triggers write in.
async fn dispatch<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    command: Changes,
) -> Result<()> {
    branch
        .transaction()
        .dispatch(command)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Writes `is` as `the` of `of`, under `cardinality`.
fn write(changes: &mut Changes, the: &str, of: &Entity, is: Value, cardinality: Cardinality) {
    changes.associate(relation(the), of.clone(), is, cardinality);
}

/// A command `cmd:1` under `domain`, its fields as given.
fn command(domain: &str, fields: &[(&str, Value)]) -> Changes {
    let mut changes = Changes::new();
    for (name, value) in fields {
        write(
            &mut changes,
            &format!("{domain}/{name}"),
            &entity("cmd:1"),
            value.clone(),
            Cardinality::One,
        );
    }
    changes
}

/// A premise reading a command under `domain`: its fields, each from
/// `relations`, bound as `binds` says.
fn command_premise(domain: &str, relations: &[(&str, &str)], binds: Json) -> Json {
    let mut with = serde_json::Map::new();
    for (name, value_type) in relations {
        with.insert(
            (*name).into(),
            json!({ "the": format!("{domain}/{name}"), "as": value_type }),
        );
    }
    json!({ "assert": { "with": with }, "where": binds })
}

/// A rule retracting and a rule asserting, built for one firing order.
///
/// Rules meeting in a round fire in the order of their identities, and
/// a rule's identity is its content. The command domain both rules read
/// is varied (`cmd.<name><n>`) until the retracting rule's identity sorts
/// before the asserting rule's, or after it, as asked.
struct Pair {
    domain: String,
    retract: InductiveRule,
    assert: InductiveRule,
}

impl Pair {
    fn build(
        name: &str,
        retract_first: bool,
        retract: impl Fn(&str) -> Result<InductiveRule>,
        assert: impl Fn(&str) -> Result<InductiveRule>,
    ) -> Result<Self> {
        for n in 0..256 {
            let domain = format!("cmd.{name}{n}");
            let (retracting, asserting) = (retract(&domain)?, assert(&domain)?);
            if (retracting.this() < asserting.this()) == retract_first {
                return Ok(Pair {
                    domain,
                    retract: retracting,
                    assert: asserting,
                });
            }
        }
        anyhow::bail!("no command domain gives the firing order asked for")
    }

    fn rules(&self) -> Vec<InductiveRule> {
        vec![self.retract.clone(), self.assert.clone()]
    }
}

/// `retract! task{title: ?title} when <domain>{task: ?this}, task{this:
/// ?this, title: ?title}`: retracts the title the task holds.
fn retract_title(domain: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "retract!": { "with": { "title": field("task/title", Cardinality::One) } },
        "when": [
            command_premise(domain, &[("task", "entity:")], json!({ "task": var("this") })),
            {
                "assert": { "with": { "title": field("task/title", Cardinality::One) } },
                "where": { "this": var("this"), "title": var("title") }
            }
        ]
    }))?)
}

/// `assert! task{title: ?title} when <domain>{task: ?this, title:
/// ?title}`: asserts the title the command names.
fn assert_title(domain: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "title": field("task/title", Cardinality::One) } },
        "when": [
            command_premise(
                domain,
                &[("task", "entity:"), ("title", "text:")],
                json!({ "task": var("this"), "title": var("title") }),
            )
        ]
    }))?)
}

/// Renames `task:1`, titled `from`, to `to` in one tick: a rule
/// retracting the old title and a rule asserting the new one, firing in
/// the order asked. What the task is titled afterwards.
async fn rename<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    from: &str,
    to: &str,
    retract_first: bool,
) -> Result<Vec<Value>> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let pair = Pair::build("rename", retract_first, retract_title, assert_title)?;

    let mut ground = Changes::new();
    write(
        &mut ground,
        "task/title",
        &task(),
        text(from),
        Cardinality::One,
    );
    commit(&branch, session, &pair.rules(), ground).await?;
    dispatch(
        &branch,
        session,
        command(
            &pair.domain,
            &[("task", Value::Entity(task())), ("title", text(to))],
        ),
    )
    .await?;
    values(&branch, session, "task/title", &task()).await
}

/// Case 1: renamed to the title it already has, the task keeps it.
async fn rename_to_the_same_title<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for retract_first in [true, false] {
        assert_eq!(
            rename(session, peer, "Buy milk", "Buy milk", retract_first).await?,
            vec![text("Buy milk")],
            "renamed to its own title, the task keeps it (retract fires first: {retract_first})"
        );
    }
    Ok(())
}

/// Renamed to another title, the task holds the new one alone.
async fn rename_to_another_title<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for retract_first in [true, false] {
        assert_eq!(
            rename(session, peer, "Buy milk", "Buy oat milk", retract_first).await?,
            vec![text("Buy oat milk")],
            "renamed, the task holds the new title alone (retract fires first: {retract_first})"
        );
    }
    Ok(())
}

/// A retract with no assert beside it removes the claim.
async fn retract_alone<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let domain = "cmd.clear";
    let mut ground = Changes::new();
    write(
        &mut ground,
        "task/title",
        &task(),
        text("Buy milk"),
        Cardinality::One,
    );
    commit(&branch, session, &[retract_title(domain)?], ground).await?;
    dispatch(
        &branch,
        session,
        command(domain, &[("task", Value::Entity(task()))]),
    )
    .await?;
    assert_eq!(
        values(&branch, session, "task/title", &task()).await?,
        Vec::<Value>::new(),
        "a retract alone removes the title"
    );
    Ok(())
}

/// An assert with no retract beside it adds the claim; under
/// cardinality one it replaces the value held.
async fn assert_alone<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let domain = "cmd.title";
    commit(&branch, session, &[assert_title(domain)?], Changes::new()).await?;

    dispatch(
        &branch,
        session,
        command(
            domain,
            &[("task", Value::Entity(task())), ("title", text("Buy milk"))],
        ),
    )
    .await?;
    assert_eq!(
        values(&branch, session, "task/title", &task()).await?,
        vec![text("Buy milk")],
        "an assert alone adds the title"
    );

    dispatch(
        &branch,
        session,
        command(
            domain,
            &[
                ("task", Value::Entity(task())),
                ("title", text("Buy oat milk")),
            ],
        ),
    )
    .await?;
    assert_eq!(
        values(&branch, session, "task/title", &task()).await?,
        vec![text("Buy oat milk")],
        "an assert alone of cardinality one replaces the title held"
    );
    Ok(())
}

/// `retract! task{tag: ?tag} when <domain>{task: ?this, from: ?tag},
/// task{this: ?this, tag: ?tag}`: retracts the tag the command names
/// from among the task's tags.
fn retract_tag(domain: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "retract!": { "with": { "tag": field("task/tag", Cardinality::Many) } },
        "when": [
            command_premise(
                domain,
                &[("task", "entity:"), ("from", "text:")],
                json!({ "task": var("this"), "from": var("tag") }),
            ),
            {
                "assert": { "with": { "tag": field("task/tag", Cardinality::Many) } },
                "where": { "this": var("this"), "tag": var("tag") }
            }
        ]
    }))?)
}

/// `assert! task{tag: ?tag} when <domain>{task: ?this, to: ?tag}`: adds
/// the tag the command names.
fn assert_tag(domain: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "tag": field("task/tag", Cardinality::Many) } },
        "when": [
            command_premise(
                domain,
                &[("task", "entity:"), ("to", "text:")],
                json!({ "task": var("this"), "to": var("tag") }),
            )
        ]
    }))?)
}

/// Retags `task:1`, tagged `errand` and `home`, from `from` to `to` in
/// one tick, the rules firing in the order asked. The task's tags
/// afterwards.
async fn retag<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    from: &str,
    to: &str,
    retract_first: bool,
) -> Result<Vec<Value>> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let pair = Pair::build("retag", retract_first, retract_tag, assert_tag)?;

    let mut ground = Changes::new();
    for tag in ["errand", "home"] {
        write(
            &mut ground,
            "task/tag",
            &task(),
            text(tag),
            Cardinality::Many,
        );
    }
    commit(&branch, session, &pair.rules(), ground).await?;
    dispatch(
        &branch,
        session,
        command(
            &pair.domain,
            &[
                ("task", Value::Entity(task())),
                ("from", text(from)),
                ("to", text(to)),
            ],
        ),
    )
    .await?;
    values(&branch, session, "task/tag", &task()).await
}

/// Under cardinality many, a retract of one value beside an assert of
/// another leaves the other and not the one.
async fn retag_to_another_tag<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for retract_first in [true, false] {
        assert_eq!(
            retag(session, peer, "errand", "work", retract_first).await?,
            vec![text("home"), text("work")],
            "retagged, the task holds the new tag and not the old (retract fires first: {retract_first})"
        );
    }
    Ok(())
}

/// Under cardinality many, a retract of a value beside an assert of the
/// same value leaves the value.
async fn retag_to_the_same_tag<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for retract_first in [true, false] {
        assert_eq!(
            retag(session, peer, "errand", "errand", retract_first).await?,
            vec![text("errand"), text("home")],
            "retagged to the tag it has, the task keeps it (retract fires first: {retract_first})"
        );
    }
    Ok(())
}

/// The fields of a task record, each of cardinality one.
fn record() -> Json {
    json!({
        "title": field("task/title", Cardinality::One),
        "state": field("task/state", Cardinality::One),
        "list": { "the": "task/list", "as": "entity:" }
    })
}

/// `retract! task{title, state, list} when <domain>{task: ?this},
/// task{this: ?this, title: ?title, state: ?state, list: ?list}`:
/// retracts the record, every field named.
fn retract_record(domain: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "retract!": { "with": record() },
        "when": [
            command_premise(domain, &[("task", "entity:")], json!({ "task": var("this") })),
            {
                "assert": { "with": record() },
                "where": {
                    "this": var("this"),
                    "title": var("title"),
                    "state": var("state"),
                    "list": var("list")
                }
            }
        ]
    }))?)
}

/// `assert! task{title, state, list} when <domain>{task: ?this, state:
/// ?state}, task{this: ?this, title: ?title, list: ?list}`: asserts the
/// record with the state the command names.
fn assert_record(domain: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": record() },
        "when": [
            command_premise(
                domain,
                &[("task", "entity:"), ("state", "text:")],
                json!({ "task": var("this"), "state": var("state") }),
            ),
            {
                "assert": {
                    "with": {
                        "title": field("task/title", Cardinality::One),
                        "list": { "the": "task/list", "as": "entity:" }
                    }
                },
                "where": { "this": var("this"), "title": var("title"), "list": var("list") }
            }
        ]
    }))?)
}

/// Case 2: a record retracted whole and asserted with its state changed
/// keeps every field, the state changed.
async fn replace_a_record<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for retract_first in [true, false] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let pair = Pair::build("complete", retract_first, retract_record, assert_record)?;

        let mut ground = Changes::new();
        write(
            &mut ground,
            "task/title",
            &task(),
            text("Buy milk"),
            Cardinality::One,
        );
        write(
            &mut ground,
            "task/state",
            &task(),
            text("open"),
            Cardinality::One,
        );
        write(
            &mut ground,
            "task/list",
            &task(),
            Value::Entity(list()),
            Cardinality::One,
        );
        commit(&branch, session, &pair.rules(), ground).await?;
        dispatch(
            &branch,
            session,
            command(
                &pair.domain,
                &[("task", Value::Entity(task())), ("state", text("done"))],
            ),
        )
        .await?;

        let record = (
            values(&branch, session, "task/title", &task()).await?,
            values(&branch, session, "task/state", &task()).await?,
            values(&branch, session, "task/list", &task()).await?,
        );
        assert_eq!(
            record,
            (
                vec![text("Buy milk")],
                vec![text("done")],
                vec![Value::Entity(list())]
            ),
            "the replaced record keeps its title and list, its state done (retract fires first: {retract_first})"
        );
    }
    Ok(())
}

/// No rule: one transaction retracting a claim the branch holds and
/// asserting it again, in that order, leaves it; asserting it and then
/// retracting it removes it. A cell's writes in one commit take effect
/// in the order written.
async fn direct_writes_in_order<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let the = relation("task/title");
    let mut ground = Changes::new();
    write(
        &mut ground,
        "task/title",
        &task(),
        text("Buy milk"),
        Cardinality::One,
    );
    commit(&branch, session, &[], ground).await?;

    let mut again = Changes::new();
    again.dissociate(the.clone(), task(), text("Buy milk"));
    again.associate(the.clone(), task(), text("Buy milk"), Cardinality::One);
    commit(&branch, session, &[], again).await?;
    assert_eq!(
        values(&branch, session, "task/title", &task()).await?,
        vec![text("Buy milk")],
        "retracted and asserted again in one commit, the title holds"
    );

    let mut undone = Changes::new();
    undone.associate(the.clone(), task(), text("Buy milk"), Cardinality::One);
    undone.dissociate(the, task(), text("Buy milk"));
    commit(&branch, session, &[], undone).await?;
    assert_eq!(
        values(&branch, session, "task/title", &task()).await?,
        Vec::<Value>::new(),
        "asserted and then retracted in one commit, the title is gone"
    );
    Ok(())
}

/// One write of [`three_direct_writes`]: an assertion or a retraction of
/// a title.
#[derive(Clone, Copy, Debug)]
enum Write {
    Assert(&'static str),
    Retract(&'static str),
}

/// `task/title` of every task, as an attribute query reads it.
fn titles() -> dialog_query::AttributeQuery {
    use dialog_query::Term;
    use dialog_query::attribute::Relation as QueryRelation;
    dialog_query::AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from(relation("task/title")))
            .of(Term::<Entity>::var("this"))
            .is(Term::<String>::var("title")),
    )
}

/// The titles `claims` hold, sorted.
fn read_titles(claims: &[dialog_query::Claim]) -> Vec<Value> {
    let mut titles: Vec<Value> = claims.iter().map(|claim| claim.is.clone()).collect();
    titles.sort_by_key(|value| format!("{value:?}"));
    titles
}

/// No rule: one transaction writing `writes` of the task's title, each
/// its own call, in order, under `cardinality`, over the titles `ground`
/// committed before. What the title reads as three ways, which must
/// agree: the transaction's own query before it commits, the branch's
/// query after, and the claims the branch stores.
async fn three_direct_writes<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    ground: &[&str],
    writes: [Write; 3],
    cardinality: Cardinality,
) -> Result<Vec<Value>> {
    use dialog_query::query::Output as _;

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    if !ground.is_empty() {
        let mut held = Changes::new();
        for title in ground {
            write(&mut held, "task/title", &task(), text(title), cardinality);
        }
        commit(&branch, session, &[], held).await?;
    }

    let mut transaction = branch.transaction();
    for step in writes {
        let mut change = Changes::new();
        match step {
            Write::Assert(title) => {
                write(&mut change, "task/title", &task(), text(title), cardinality)
            }
            Write::Retract(title) => change.dissociate(relation("task/title"), task(), text(title)),
        }
        transaction = transaction.assert(change);
    }
    let staged = read_titles(
        &transaction
            .query()
            .select(titles())
            .perform(session)
            .try_vec()
            .await?,
    );
    transaction.commit().publish().perform(session).await?;
    branch.refresh(session).await?;

    let committed = read_titles(
        &branch
            .query()
            .select(titles())
            .perform(session)
            .try_vec()
            .await?,
    );
    let stored = values(&branch, session, "task/title", &task()).await?;
    assert_eq!(
        staged, committed,
        "{writes:?} under {cardinality:?}: the transaction reads what it commits"
    );
    assert_eq!(
        committed, stored,
        "{writes:?} under {cardinality:?}: a query reads what is stored"
    );
    Ok(stored)
}

/// No rule: three writes of one claim in one transaction take effect in
/// the order written, as two do ([`direct_writes_in_order`]). Asserting,
/// retracting and asserting again leaves the claim; with it stored,
/// retracting, asserting and retracting again leaves nothing; and under
/// cardinality one, asserting `A`, `B` and `A` again leaves `A`.
async fn three_direct_writes_in_order<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    use Write::{Assert, Retract};
    for cardinality in [Cardinality::One, Cardinality::Many] {
        assert_eq!(
            three_direct_writes(
                session,
                peer,
                &[],
                [Assert("A"), Retract("A"), Assert("A")],
                cardinality
            )
            .await?,
            vec![text("A")],
            "asserted, retracted and asserted again under {cardinality:?}, the claim holds"
        );
        assert_eq!(
            three_direct_writes(
                session,
                peer,
                &["A"],
                [Retract("A"), Assert("A"), Retract("A")],
                cardinality
            )
            .await?,
            Vec::<Value>::new(),
            "retracted, asserted and retracted again under {cardinality:?}, the claim is gone"
        );
    }
    assert_eq!(
        three_direct_writes(
            session,
            peer,
            &[],
            [Assert("A"), Assert("B"), Assert("A")],
            Cardinality::One
        )
        .await?,
        vec![text("A")],
        "under cardinality one, the last of three assertions holds alone"
    );
    Ok(())
}

/// `assert! task{title: ?title} when <domain>{task: ?this, <name>:
/// ?title}`: asserts the title the command names in its field `name`.
fn assert_title_from(domain: &str, name: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "title": field("task/title", Cardinality::One) } },
        "when": [
            command_premise(
                domain,
                &[("task", "entity:"), (name, "text:")],
                json!({ "task": var("this"), name: var("title") }),
            )
        ]
    }))?)
}

/// The permutation of `rules` their identities sort them in: the order
/// they fire in when they meet in a round.
fn firing_order(rules: &[InductiveRule]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..rules.len()).collect();
    order.sort_by_key(|at| rules[*at].this());
    order
}

/// On a cardinality-one cell holding `A`, one round in which a rule
/// asserts `A`, another asserts `B` and a third retracts `A`: two
/// claims asserted for one cell, a conflict before any retraction
/// meets it. Every one of the six firing orders the rules can take
/// leaves the cell as the others do, holding `B` alone: the assertion
/// of `B` succeeds `A` whether or not the retraction of `A` is kept.
async fn retract_beside_two_asserts<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let mut seen: Vec<Vec<usize>> = Vec::new();
    for n in 0..512 {
        let domain = format!("cmd.conflict{n}");
        let rules = vec![
            assert_title_from(&domain, "same")?,
            assert_title_from(&domain, "other")?,
            retract_title(&domain)?,
        ];
        let order = firing_order(&rules);
        if seen.contains(&order) {
            continue;
        }
        seen.push(order.clone());

        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let mut ground = Changes::new();
        write(
            &mut ground,
            "task/title",
            &task(),
            text("A"),
            Cardinality::One,
        );
        commit(&branch, session, &rules, ground).await?;
        dispatch(
            &branch,
            session,
            command(
                &domain,
                &[
                    ("task", Value::Entity(task())),
                    ("same", text("A")),
                    ("other", text("B")),
                ],
            ),
        )
        .await?;
        assert_eq!(
            values(&branch, session, "task/title", &task()).await?,
            vec![text("B")],
            "the cell holds the other assertion alone (firing order {order:?})"
        );
        if seen.len() == 6 {
            return Ok(());
        }
    }
    anyhow::bail!("only the firing orders {seen:?} were found")
}

/// `assert! task{pinned: "yes"} when task{wanted: "yes"} unless
/// task{pinned: "no"}`: watches `task/pinned` through its `unless`, so
/// a round touching the claim evaluates it.
fn pin() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "pinned": field("task/pinned", Cardinality::One) } },
        "when": [
            {
                "assert": { "with": { "wanted": field("task/wanted", Cardinality::One) } },
                "where": { "this": var("this"), "wanted": "yes" }
            },
            { "assert": "==", "where": { "this": var("pinned"), "is": "yes" } }
        ],
        "unless": [
            {
                "assert": { "with": { "pinned": field("task/pinned", Cardinality::One) } },
                "where": { "this": var("this"), "pinned": "no" }
            }
        ]
    }))?)
}

/// `retract! task{pinned: ?pinned} when task{pinned: ?pinned}, task{wanted:
/// "yes"}`: takes back the pin wherever the task is wanted.
fn unpin() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "retract!": { "with": { "pinned": field("task/pinned", Cardinality::One) } },
        "when": [
            {
                "assert": { "with": { "pinned": field("task/pinned", Cardinality::One) } },
                "where": { "this": var("this"), "pinned": var("pinned") }
            },
            {
                "assert": { "with": { "wanted": field("task/wanted", Cardinality::One) } },
                "where": { "this": var("this"), "wanted": "yes" }
            }
        ]
    }))?)
}

/// An `assert!` rule and a `retract!` rule of one claim, both watching
/// its attribute, meeting with the claim held. They retract the old
/// value and assert the new, and the two coincide, so the claim holds
/// and the round writes nothing: the commit settles. (Before, the
/// retraction was kept, the next round asserted the claim again, the
/// one after retracted it, and the commit failed with
/// `InductionDivergence`.)
async fn opposed_rules_settle<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut ground = Changes::new();
    write(
        &mut ground,
        "task/pinned",
        &task(),
        text("yes"),
        Cardinality::One,
    );
    commit(&branch, session, &[pin()?, unpin()?], ground).await?;

    let mut wanted = Changes::new();
    write(
        &mut wanted,
        "task/wanted",
        &task(),
        text("yes"),
        Cardinality::One,
    );
    commit(&branch, session, &[], wanted).await?;
    assert_eq!(
        values(&branch, session, "task/pinned", &task()).await?,
        vec![text("yes")],
        "the pin both rules name holds"
    );
    Ok(())
}

/// The layer the layered cases write in.
fn state() -> Entity {
    entity("session:state")
}

/// `task/title` as a head or premise field landing in the state layer.
fn layered_title() -> Json {
    json!({ "the": "task/title", "as": "text:", "in": "session:state" })
}

/// [`retract_title`], its head and premise in the state layer.
fn retract_layered_title(domain: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "retract!": { "with": { "title": layered_title() } },
        "when": [
            command_premise(domain, &[("task", "entity:")], json!({ "task": var("this") })),
            {
                "assert": { "with": { "title": layered_title() } },
                "where": { "this": var("this"), "title": var("title") }
            }
        ]
    }))?)
}

/// [`assert_title`], its head in the state layer.
fn assert_layered_title(domain: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "title": layered_title() } },
        "when": [
            command_premise(
                domain,
                &[("task", "entity:"), ("title", "text:")],
                json!({ "task": var("this"), "title": var("title") }),
            )
        ]
    }))?)
}

/// Renames `task:1`, titled `from` in the state layer, to `to` there in
/// one tick, through a stack, the rules firing in the order asked. What
/// the layer holds of the task's title afterwards.
async fn rename_in_a_layer<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    from: &str,
    to: &str,
    retract_first: bool,
) -> Result<Vec<Value>> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let pair = Pair::build(
        "relabel",
        retract_first,
        retract_layered_title,
        assert_layered_title,
    )?;
    let mut transaction = branch.transaction();
    for rule in pair.rules() {
        transaction = transaction.assert(rule);
    }
    transaction.commit().publish().perform(session).await?;
    branch.refresh(session).await?;

    let stack = branch.stack().perform(session).await?;
    let mut ground = Changes::new();
    ground.associate_in(
        state(),
        relation("task/title"),
        task(),
        text(from),
        Cardinality::One,
    );
    stack
        .transaction()
        .assert(ground)
        .commit()
        .publish()
        .perform(session)
        .await?;
    stack
        .invoke(command(
            &pair.domain,
            &[("task", Value::Entity(task())), ("title", text(to))],
        ))
        .perform(session)
        .await?;

    let memory = stack
        .layer(&state())
        .and_then(|layer| layer.ephemeral().cloned())
        .ok_or_else(|| anyhow::anyhow!("the state layer"))?;
    let mut held: Vec<Value> = memory
        .scan(&Selector::new().the(relation("task/title")).of(task()))
        .into_iter()
        .map(|fact| fact.is)
        .collect();
    held.sort_by_key(|value| format!("{value:?}"));
    Ok(held)
}

/// In a layer, a rename to the title the task has keeps it, and a
/// rename to another title leaves the new one alone.
async fn rename_in_a_layer_cases<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for retract_first in [true, false] {
        assert_eq!(
            rename_in_a_layer(session, peer, "Buy milk", "Buy milk", retract_first).await?,
            vec![text("Buy milk")],
            "renamed to its own title in the layer, the task keeps it (retract fires first: {retract_first})"
        );
        assert_eq!(
            rename_in_a_layer(session, peer, "Buy milk", "Buy oat milk", retract_first).await?,
            vec![text("Buy oat milk")],
            "renamed in the layer, the task holds the new title alone (retract fires first: {retract_first})"
        );
    }
    Ok(())
}

/// A rule titling the task a command names in the layer the command
/// names (`in: ?at`), `at` bound by the command's `at` field.
fn title_where_told(domain: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "title": {
            "the": "task/title", "as": "text:", "in": var("at")
        } } },
        "when": [command_premise(
            domain,
            &[("task", "entity:"), ("title", "text:"), ("at", "entity:")],
            json!({ "task": var("this"), "title": var("title"), "at": var("at") }),
        )]
    }))?)
}

/// A head writing into a variable layer writes into the layer its body
/// binds the variable to: a command naming the state layer titles the
/// task there, and the primary holds no title.
async fn title_in_a_layer_the_command_names<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let domain = "cmd.where";
    branch
        .transaction()
        .assert(title_where_told(domain)?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;

    let stack = branch.stack().perform(session).await?;
    stack
        .invoke(command(
            domain,
            &[
                ("task", Value::Entity(task())),
                ("title", text("Buy milk")),
                ("at", Value::Entity(state())),
            ],
        ))
        .perform(session)
        .await?;

    let memory = stack
        .layer(&state())
        .and_then(|layer| layer.ephemeral().cloned())
        .ok_or_else(|| anyhow::anyhow!("the state layer"))?;
    let held: Vec<Value> = memory
        .scan(&Selector::new().the(relation("task/title")).of(task()))
        .into_iter()
        .map(|fact| fact.is)
        .collect();
    assert_eq!(held, vec![text("Buy milk")], "titled in the state layer");
    assert_eq!(
        values(&branch, session, "task/title", &task()).await?,
        Vec::<Value>::new(),
        "no title in the primary"
    );
    Ok(())
}

/// The reasons `rule`'s firings were set aside, as `session:` of `stack`
/// gives them under `dialog.rule/set-aside`.
fn set_aside(stack: &crate::Stack, rule: &Entity) -> Result<Vec<String>> {
    let session = stack
        .layer(&crate::session_layer())
        .and_then(|layer| layer.ephemeral().cloned())
        .ok_or_else(|| anyhow::anyhow!("the session layer"))?;
    Ok(reasons(&session, rule))
}

/// The reasons `rule`'s firings were set aside, as `session` gives them.
fn reasons(session: &crate::Ephemeral, rule: &Entity) -> Vec<String> {
    session
        .scan(
            &Selector::new()
                .the(relation("dialog.rule/set-aside"))
                .of(rule.clone()),
        )
        .into_iter()
        .map(|fact| format!("{:?}", fact.is))
        .collect()
}

/// What the state layer of `stack` holds of `the` of the task: nothing
/// before a write makes the layer.
fn in_state(stack: &crate::Stack, the: &str) -> Result<Vec<Value>> {
    let Some(memory) = stack
        .layer(&state())
        .and_then(|layer| layer.ephemeral().cloned())
    else {
        return Ok(Vec::new());
    };
    Ok(memory
        .scan(&Selector::new().the(relation(the)).of(task()))
        .into_iter()
        .map(|fact| fact.is)
        .collect())
}

/// A rule titling the task a command names in the layer the task's
/// `task/place` names (`in: ?w`): the layer variable is bound by a premise
/// of its own, not by the command.
fn title_where_placed(domain: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "title": {
            "the": "task/title", "as": "text:", "in": var("w")
        } } },
        "when": [
            command_premise(
                domain,
                &[("task", "entity:"), ("title", "text:")],
                json!({ "task": var("this"), "title": var("title") }),
            ),
            {
                "assert": { "with": { "place": { "the": "task/place", "as": "entity:" } } },
                "where": { "this": var("this"), "place": var("w") }
            }
        ]
    }))?)
}

/// A rule marking the task a command names with the layer the command
/// names, written into that layer: the head field is its own layer
/// (`at in: ?at`).
fn mark_in_itself(domain: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "at": {
            "the": "task/at", "as": "entity:", "in": var("at")
        } } },
        "when": [command_premise(
            domain,
            &[("task", "entity:"), ("at", "entity:")],
            json!({ "task": var("this"), "at": var("at") }),
        )]
    }))?)
}

/// A head writing into a variable layer a premise other than the
/// command binds writes into the layer the premise names, and not into
/// the primary, where the release before this one wrote it. A head
/// whose value names its own layer writes there. Once the rules are
/// retracted, a command writes nothing.
async fn heads_in_layers_premises_bind<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let (placed, marked) = ("cmd.placed", "cmd.marked");
    let rules = [title_where_placed(placed)?, mark_in_itself(marked)?];
    let mut place = Changes::new();
    write(
        &mut place,
        "task/place",
        &task(),
        Value::Entity(state()),
        Cardinality::One,
    );
    let mut transaction = branch.transaction().assert(place);
    for rule in &rules {
        transaction = transaction.assert(rule.clone());
    }
    transaction.commit().publish().perform(session).await?;
    branch.refresh(session).await?;

    let stack = branch.stack().perform(session).await?;
    stack
        .invoke(command(
            placed,
            &[("task", Value::Entity(task())), ("title", text("Buy milk"))],
        ))
        .perform(session)
        .await?;
    stack
        .invoke(command(
            marked,
            &[
                ("task", Value::Entity(task())),
                ("at", Value::Entity(state())),
            ],
        ))
        .perform(session)
        .await?;
    assert_eq!(
        in_state(&stack, "task/title")?,
        vec![text("Buy milk")],
        "titled in the layer the task's place names"
    );
    assert_eq!(
        in_state(&stack, "task/at")?,
        vec![Value::Entity(state())],
        "marked in the layer the mark names"
    );
    for the in ["task/title", "task/at"] {
        assert_eq!(
            values(&branch, session, the, &task()).await?,
            Vec::<Value>::new(),
            "no {the} in the primary"
        );
    }

    let mut transaction = branch.transaction();
    for rule in &rules {
        transaction = transaction.retract(rule.clone());
    }
    transaction.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    let stack = branch.stack().perform(session).await?;
    stack
        .invoke(command(
            placed,
            &[
                ("task", Value::Entity(task())),
                ("title", text("Buy oat milk")),
            ],
        ))
        .perform(session)
        .await?;
    assert_eq!(
        in_state(&stack, "task/title")?,
        Vec::<Value>::new(),
        "a retracted rule titles nothing"
    );
    Ok(())
}

/// How [`title_where_bound`]'s body binds the layer its head writes in.
#[derive(Clone, Copy, Debug)]
enum BoundBy {
    /// An equality with the layer (`?at == session:state`).
    Equality,
    /// The layer the premise reading the title reads it in
    /// (`title in: ?at`).
    Premise,
}

/// A rule titling a task what `draft/title` says of it, in the layer its
/// body binds `?at` to as `by` says.
fn title_where_bound(by: BoundBy) -> Result<InductiveRule> {
    let mut draft = json!({ "the": "draft/title", "as": "text:" });
    let mut binds = json!({ "this": var("this"), "title": var("title") });
    if matches!(by, BoundBy::Premise) {
        draft["in"] = var("at");
        binds["at"] = var("at");
    }
    let mut when = vec![json!({ "assert": { "with": { "title": draft } }, "where": binds })];
    if matches!(by, BoundBy::Equality) {
        when.push(json!({
            "assert": "==",
            "where": { "this": var("at"), "is": { "entity:": "session:state" } }
        }));
    }
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "title": {
            "the": "task/title", "as": "text:", "in": var("at")
        } } },
        "when": when
    }))?)
}

/// A head writing into a variable layer writes into the layer an equality
/// binds it to, or the layer the premise it reads its value from read it
/// in, and nothing into the primary (#1008).
async fn heads_in_layers_a_body_binds<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for by in [BoundBy::Equality, BoundBy::Premise] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        branch
            .transaction()
            .assert(title_where_bound(by)?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        branch.refresh(session).await?;
        let stack = branch.stack().perform(session).await?;
        let mut draft = Changes::new();
        draft.associate_in(
            state(),
            relation("draft/title"),
            task(),
            text("Buy milk"),
            Cardinality::One,
        );
        stack
            .transaction()
            .integrate(draft)
            .commit()
            .publish()
            .perform(session)
            .await?;
        assert_eq!(
            in_state(&stack, "task/title")?,
            vec![text("Buy milk")],
            "{by:?}: titled in the state layer"
        );
        assert_eq!(
            values(&branch, session, "task/title", &task()).await?,
            Vec::<Value>::new(),
            "{by:?}: no title in the primary"
        );
    }
    Ok(())
}

/// A head writing into a layer its body binds nowhere is refused as it
/// compiles, so there is no rule to install: a command naming the state
/// layer titles the task neither there nor in the primary.
async fn title_in_a_layer_nothing_names<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let domain = "cmd.nowhere";
    let descriptor: InductiveRuleDescriptor = serde_json::from_value(json!({
        "assert!": { "with": { "title": {
            "the": "task/title", "as": "text:", "in": var("nowhere")
        } } },
        "when": [command_premise(
            domain,
            &[("task", "entity:"), ("title", "text:"), ("at", "entity:")],
            json!({ "task": var("this"), "title": var("title"), "at": var("at") }),
        )]
    }))?;
    let compiled = descriptor.compile();
    assert!(
        matches!(
            &compiled,
            Err(TypeError::RequiredBindings { required }) if required.contains("nowhere")
        ),
        "{:?}",
        compiled.map(|rule| rule.this())
    );

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    let stack = branch.stack().perform(session).await?;
    stack
        .invoke(command(
            domain,
            &[
                ("task", Value::Entity(task())),
                ("title", text("Buy milk")),
                ("at", Value::Entity(state())),
            ],
        ))
        .perform(session)
        .await?;
    assert_eq!(
        in_state(&stack, "task/title")?,
        Vec::<Value>::new(),
        "no title in the state layer"
    );
    assert_eq!(
        values(&branch, session, "task/title", &task()).await?,
        Vec::<Value>::new(),
        "no title in the primary"
    );
    Ok(())
}

/// A rule titling the task in the layer `at` the command names, `at`
/// read as `kind` (`text:`, say), or as any value with none.
fn title_where_typed(domain: &str, kind: Option<&str>) -> Json {
    let mut at = json!({ "the": format!("{domain}/at") });
    if let Some(kind) = kind {
        at["as"] = kind.into();
    }
    json!({
        "assert!": { "with": { "title": {
            "the": "task/title", "as": "text:", "in": var("at")
        } } },
        "when": [{
            "assert": { "with": {
                "task": { "the": format!("{domain}/task"), "as": "entity:" },
                "title": { "the": format!("{domain}/title"), "as": "text:" },
                "at": at
            } },
            "where": { "this": var("this"), "title": var("title"), "at": var("at") }
        }]
    })
}

/// A layer is an entity. A head written in a variable its body binds
/// only to text, or in a blank, is refused as it compiles. A head
/// written in a variable the body may bind to anything compiles, and a
/// command binding it to text naming the state layer, or to a number, is
/// refused for `HeadLayerNotEntity`. The same facts saved land: the firing
/// is the data's, so it is set aside with that reason under
/// `dialog.rule/set-aside`. Neither writes a title into the state layer or
/// the primary. Each commit's report of the rule replaces the one before.
async fn title_in_a_layer_no_entity_names<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let domain = "cmd.text";
    let descriptor: InductiveRuleDescriptor =
        serde_json::from_value(title_where_typed(domain, Some("text:")))?;
    let compiled = descriptor.compile();
    assert!(
        matches!(
            &compiled,
            Err(TypeError::HeadLayer { field, layer, .. }) if field == "title" && layer == "?at"
        ),
        "{:?}",
        compiled.map(|rule| rule.this())
    );
    let mut blank = title_where_typed(domain, Some("entity:"));
    blank["assert!"]["with"]["title"]["in"] = json!({ "?": {} });
    let descriptor: InductiveRuleDescriptor = serde_json::from_value(blank)?;
    let compiled = descriptor.compile();
    assert!(
        matches!(
            &compiled,
            Err(TypeError::HeadLayer { field, layer, .. }) if field == "title" && layer == "_"
        ),
        "{:?}",
        compiled.map(|rule| rule.this())
    );

    let domain = "cmd.any";
    let rule: InductiveRule =
        serde_json::from_value::<InductiveRuleDescriptor>(title_where_typed(domain, None))?
            .compile()?;
    let entity = rule.this();
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    let stack = branch.stack().perform(session).await?;
    // Each commit's report replaces the last one's: the rule keeps one
    // report per reason, the latest commit's.
    for (at, said) in [
        (text("session:state"), "session:state"),
        (Value::UnsignedInt(7), "UnsignedInt(7)"),
    ] {
        let facts = command(
            domain,
            &[
                ("task", Value::Entity(task())),
                ("title", text("Buy milk")),
                ("at", at.clone()),
            ],
        );
        let before = set_aside(&stack, &entity)?;
        let asked = stack.invoke(facts.clone()).perform(session).await;
        assert!(
            matches!(
                asked.as_ref().map(|_| ()),
                Err(CommitError::CommandUnanswered { rule, reason })
                    if *rule == entity
                        && matches!(**reason, CommitError::HeadLayerNotEntity { .. })
            ),
            "{at:?}: {:?}",
            asked.map(|_| ())
        );
        assert_eq!(set_aside(&stack, &entity)?, before, "{at:?}: no report");

        stack.assert(facts).perform(session).await?;
        assert_eq!(
            values(&branch, session, "cmd.any/title", &"cmd:1".parse()?).await?,
            vec![text("Buy milk")],
            "{at:?}: what is saved lands"
        );
        let reasons = set_aside(&stack, &entity)?;
        assert_eq!(reasons.len(), 1, "{at:?}: {reasons:?}");
        assert!(
            reasons.iter().all(|reason| reason.contains("task/title")
                && reason.contains(said)
                && reason.contains("which is no entity")),
            "{at:?}: {reasons:?}"
        );
        assert_eq!(
            in_state(&stack, "task/title")?,
            Vec::<Value>::new(),
            "{at:?}: no title in the state layer"
        );
        assert_eq!(
            values(&branch, session, "task/title", &task()).await?,
            Vec::<Value>::new(),
            "{at:?}: no title in the primary"
        );
    }
    Ok(())
}

/// A rule firing whose head layer is bound to a durable layer the stack
/// holds none of (`memory:nowhere`, a layer the branch never declared)
/// writes the head nowhere; the release before wrote such a head into the
/// primary. A command that binds it is refused for `UnboundLayer`. A plain
/// commit whose facts fire the rule lands with what it staged, since the
/// layer is the data's, and the head is set aside, reported under
/// `dialog.rule/set-aside` of the rule. Bound to `memory:`, the primary's
/// own name, the head writes the primary.
async fn title_in_a_layer_the_branch_lacks<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let domain = "cmd.any";
    let command_rule: InductiveRule =
        serde_json::from_value::<InductiveRuleDescriptor>(title_where_typed(domain, None))?
            .compile()?;
    let plain_rule: InductiveRule = serde_json::from_value::<InductiveRuleDescriptor>(json!({
        "assert!": { "with": { "title": {
            "the": "task/title", "as": "text:", "in": var("at")
        } } },
        "when": [{
            "assert": { "with": {
                "title": { "the": "plain/title", "as": "text:" },
                "at": { "the": "plain/at" }
            } },
            "where": { "this": var("this"), "title": var("title"), "at": var("at") }
        }]
    }))?
    .compile()?;
    let command_entity = command_rule.this();
    let plain_entity = plain_rule.this();
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(command_rule)
        .assert(plain_rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    let nowhere = entity("memory:nowhere");

    let stack = branch.stack().perform(session).await?;
    let asked = stack
        .invoke(command(
            domain,
            &[
                ("task", Value::Entity(task())),
                ("title", text("Buy milk")),
                ("at", Value::Entity(nowhere.clone())),
            ],
        ))
        .perform(session)
        .await;
    assert!(
        matches!(
            asked.as_ref().map(|_| ()),
            Err(CommitError::CommandUnanswered { rule, reason })
                if *rule == command_entity
                    && matches!(
                        &**reason,
                        CommitError::UnboundLayer { attribute, layer }
                            if attribute == "task/title" && layer == "memory:nowhere"
                    )
        ),
        "{:?}",
        asked.map(|_| ())
    );
    assert_eq!(
        set_aside(&stack, &command_entity)?,
        Vec::<String>::new(),
        "a refused command reports nothing"
    );
    assert_eq!(
        in_state(&stack, "task/title")?,
        Vec::<Value>::new(),
        "no title in the state layer"
    );
    assert_eq!(
        values(&branch, session, "task/title", &task()).await?,
        Vec::<Value>::new(),
        "no title in the primary"
    );

    let fire = |at: Value| {
        let mut changes = Changes::new();
        changes.associate(
            relation("plain/title"),
            task(),
            text("Buy milk"),
            Cardinality::One,
        );
        changes.associate(relation("plain/at"), task(), at, Cardinality::One);
        changes
    };
    branch
        .transaction()
        .integrate(fire(Value::Entity(nowhere)))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        values(&branch, session, "task/title", &task()).await?,
        Vec::<Value>::new(),
        "the head is written nowhere"
    );
    assert_eq!(
        values(&branch, session, "plain/title", &task()).await?,
        vec![text("Buy milk")],
        "what the commit staged lands"
    );
    let said = reasons(branch.overlay(), &plain_entity);
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("memory:nowhere"), "{said:?}");

    branch
        .transaction()
        .integrate(fire(Value::Entity(entity("memory:"))))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        values(&branch, session, "task/title", &task()).await?,
        vec![text("Buy milk")],
        "a head in memory: is written into the primary"
    );
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_keeps_a_title_renamed_to_itself() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                rename_to_the_same_title(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_keeps_a_record_retracted_and_asserted_with_one_field_changed() -> Result<()>
            {
                let $root = $make;
                let (session, peer) = $session;
                replace_a_record(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_renames_to_another_title() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                rename_to_another_title(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_removes_a_title_retracted_alone() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                retract_alone(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_adds_and_replaces_a_title_asserted_alone() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                assert_alone(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_keeps_a_tag_retagged_to_itself() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                retag_to_the_same_tag(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_retags_to_another_tag() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                retag_to_another_tag(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_takes_one_commits_writes_to_a_cell_in_order() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                direct_writes_in_order(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_takes_three_writes_of_one_claim_in_order() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                three_direct_writes_in_order(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_settles_opposed_rules_of_a_held_claim() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                opposed_rules_settle(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_leaves_one_value_whatever_order_two_asserts_and_a_retract_fire_in()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                retract_beside_two_asserts(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_keeps_a_layered_title_renamed_to_itself() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                rename_in_a_layer_cases(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_writes_a_head_into_the_layer_its_body_binds() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                title_in_a_layer_the_command_names(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_writes_heads_into_the_layers_their_premises_bind() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                heads_in_layers_premises_bind(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_installs_no_head_writing_into_a_layer_nothing_names() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                title_in_a_layer_nothing_names(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_writes_no_head_in_a_layer_that_is_no_entity() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                title_in_a_layer_no_entity_names(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_writes_no_head_in_a_layer_the_branch_lacks() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                title_in_a_layer_the_branch_lacks(&session, &peer).await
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

#[dialog_common::test]
async fn it_writes_a_head_into_the_layer_an_equality_or_a_read_binds_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    heads_in_layers_a_body_binds(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run of
/// `it_writes_a_head_into_the_layer_an_equality_or_a_read_binds_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_a_head_into_the_layer_an_equality_or_a_read_binds_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    heads_in_layers_a_body_binds(&session, &peer).await
}
