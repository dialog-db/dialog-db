//! A stored deduction whose writes fold: each list's titles, in the order
//! of the positions they were read beside, and how many entries it has.
//!
//! What a branch answers of it: two entries at one position are both
//! listed, in the order of their identities; positions that are numbers
//! order as numbers; a list with no entry has no fold, and one whose last
//! entry leaves loses its fold; a subscription over the folds maintains
//! the list a change touches, and only it, without recomputing the
//! others. Each scenario runs on the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeQuery, AttributeStatement, Cardinality, ConceptDescriptor, ConceptQuery,
    DeductiveRule, Parameters, Premise, Proposition, Relation, Term,
};
use serde_json::{Value as Json, json};

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;

const LIST: &str = "probe.entry/list";
const POSITION: &str = "probe.entry/position";
const TITLE: &str = "probe.entry/title";
const TITLES: &str = "probe.list/titles";
const SIZE: &str = "probe.list/size";

fn relation(the: &str) -> Relation {
    Relation::from(the.parse::<CorpusRelation>().expect("a relation"))
}

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn entity(name: &str) -> Entity {
    format!("id:{name}").parse().expect("an entity")
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}

/// `(the ?of ?is)` as an attribute premise.
fn read(the: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "one" },
        "where": { "of": variable(of), "is": variable(is) }
    })
}

/// `TITLES(list)`, the titles of its entries in the order of their
/// positions, and `SIZE(list)`, how many entries it has.
fn listing() -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [
            {
                "attribute": { "the": TITLES, "cardinality": "one" },
                "of": variable("list"),
                "is": variable("title"),
                "fold": { "apply": "list", "by": variable("position") }
            },
            {
                "attribute": { "the": SIZE, "cardinality": "one" },
                "of": variable("list"),
                "is": variable("entry"),
                "fold": { "apply": "count" }
            }
        ],
        "when": [
            read(LIST, "entry", "list"),
            read(POSITION, "entry", "position"),
            read(TITLE, "entry", "title")
        ]
    }))?;
    Ok(descriptor.compile()?)
}

fn claim(the: &str, of: &Entity, is: Value) -> AttributeStatement {
    AttributeStatement {
        the: relation(the),
        of: of.clone(),
        is,
        cause: None,
        cardinality: Some(Cardinality::One),
    }
}

/// The claims of one entry: its list, position and title.
fn entry(name: &str, list: &Entity, position: Value, title: &str) -> Vec<AttributeStatement> {
    let this = entity(name);
    vec![
        claim(LIST, &this, Value::Entity(list.clone())),
        claim(POSITION, &this, position),
        claim(TITLE, &this, text(title)),
    ]
}

async fn install<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<()> {
    branch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

async fn assert<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    claims: Vec<AttributeStatement>,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for claim in claims {
        transaction = transaction.assert(claim);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

async fn retract<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    claims: Vec<AttributeStatement>,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for claim in claims {
        transaction = transaction.retract(claim);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

/// `(?list the ?value)`, keyed by the list.
fn folded(the: &str) -> Result<PremiseQuery> {
    let premise = AttributeQuery::new(
        Term::from(relation(the)),
        Term::<Entity>::var("list"),
        Term::var("value"),
        Term::blank(),
        Some(Cardinality::One),
    )
    .into();
    Ok(PremiseQuery::new(vec![premise], ["list", "value"])?.this("list")?)
}

/// `the` of each list, read through the concept of the relation: the
/// read a subscription maintains through the rule deriving it.
fn through_concept(the: &str) -> Result<PremiseQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "value": { "the": the, "cardinality": "one" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("list"));
    terms.insert("value".into(), Term::var("value"));
    let concept = ConceptQuery { predicate, terms };
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Concept(concept))],
        ["list", "value"],
    )?
    .this("list")?)
}

/// A row as `list value`.
fn spell(row: &PremiseRow) -> (Entity, Value) {
    let list = match row.get("list") {
        Some(Value::Entity(list)) => list.clone(),
        other => panic!("a row about a list: {other:?}"),
    };
    let value = row.get("value").cloned().expect("a row's value");
    (list, value)
}

/// What the branch answers of `the`, by list.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<(Entity, Value)>> {
    let rows = branch
        .query()
        .select(folded(the)?)
        .perform(session)
        .try_vec()
        .await?;
    let mut rows: Vec<(Entity, Value)> = rows.iter().map(spell).collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(rows)
}

/// A list of texts, as a fold gives it.
fn texts(items: &[&str]) -> Value {
    Value::Composite(
        dialog_corpus::Composite::list(items.iter().map(|item| text(item))).expect("a list"),
    )
}

fn values(items: Vec<Value>) -> Value {
    Value::Composite(dialog_corpus::Composite::list(items).expect("a list"))
}

/// Two entries at one position are both listed, in the order of their
/// identities, whatever order they were written in; the others follow
/// their positions; the count is of every entry.
async fn orders_by_position<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = listing()?;
    let (apples, avocado) = ("Apples", "Avocado");
    let tied = if text(apples).identity_key() < text(avocado).identity_key() {
        [apples, avocado]
    } else {
        [avocado, apples]
    };
    let expected = texts(&[tied[0], tied[1], "Bread", "Cheese"]);
    for (round, order) in [[0usize, 1, 2, 3], [3, 2, 1, 0]].into_iter().enumerate() {
        let repo = test_repo(session, peer).await;
        let branch = repo
            .branch(format!("main-{round}"))
            .open()
            .perform(session)
            .await?;
        install(&branch, session, &rule).await?;
        let list = entity("shopping");
        let entries = [
            entry("bread", &list, text("b"), "Bread"),
            entry("apples", &list, text("a"), apples),
            entry("cheese", &list, text("c"), "Cheese"),
            entry("avocado", &list, text("a"), avocado),
        ];
        for at in order {
            assert(&branch, session, entries[at].clone()).await?;
        }
        assert_eq!(
            answers(&branch, session, TITLES).await?,
            vec![(list.clone(), expected.clone())],
            "written in the order {order:?}"
        );
        assert_eq!(
            answers(&branch, session, SIZE).await?,
            vec![(list.clone(), Value::UnsignedInt(4))]
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_lists_in_the_order_of_positions_and_ties_by_identity_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    orders_by_position(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run
/// of `it_lists_in_the_order_of_positions_and_ties_by_identity_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lists_in_the_order_of_positions_and_ties_by_identity_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    orders_by_position(&session, &peer).await
}

/// Positions that are numbers order as numbers (9 before 10 before 100),
/// not as the texts they would print as.
async fn orders_numbers<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    install(&branch, session, &listing()?).await?;
    let list = entity("numbered");
    for (name, position) in [("ten", 10u128), ("nine", 9), ("hundred", 100)] {
        assert(
            &branch,
            session,
            entry(name, &list, Value::UnsignedInt(position), name),
        )
        .await?;
    }
    assert_eq!(
        answers(&branch, session, TITLES).await?,
        vec![(list, texts(&["nine", "ten", "hundred"]))]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_orders_positions_that_are_numbers_as_numbers_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    orders_numbers(&session, &peer).await
}

/// Native only: see
/// `it_orders_positions_that_are_numbers_as_numbers_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_orders_positions_that_are_numbers_as_numbers_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    orders_numbers(&session, &peer).await
}

/// A list no entry names has no fold; a list whose last entry leaves
/// loses its fold, under a query and under a subscription, whose poll
/// retracts the rows it held. A subscription keeps the lists a change
/// does not touch: changing one entry's title maintains its list alone,
/// and recomputes nothing.
async fn maintains_groups<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    install(&branch, session, &listing()?).await?;
    let home = entity("home");
    let work = entity("work");
    let empty = entity("empty");
    assert(
        &branch,
        session,
        [
            entry("milk", &home, text("a"), "Milk"),
            entry("eggs", &home, text("b"), "Eggs"),
            entry("report", &work, text("a"), "Report"),
            vec![claim("probe.list/name", &empty, text("Empty"))],
        ]
        .concat(),
    )
    .await?;

    let mut titles = branch.subscribe(through_concept(TITLES)?);
    let first = titles
        .poll(session)
        .await?
        .expect("the first poll evaluates");
    let mut asserted: Vec<(Entity, Value)> = first.asserted.iter().map(spell).collect();
    asserted.sort_by(|a, b| a.0.cmp(&b.0));
    let mut expected = vec![
        (home.clone(), texts(&["Milk", "Eggs"])),
        (work.clone(), texts(&["Report"])),
    ];
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(asserted, expected, "no fold of the list with no entry");
    let recomputes = titles.recomputes();
    let maintenances = titles.maintenances();

    // One entry of `home` changes its title: `home`'s list moves, and
    // `work`'s is not looked at again.
    assert(
        &branch,
        session,
        vec![claim(TITLE, &entity("eggs"), text("Bacon"))],
    )
    .await?;
    let delta = titles
        .poll(session)
        .await?
        .expect("a title the fold reads changed");
    assert_eq!(
        delta.retracted.iter().map(spell).collect::<Vec<_>>(),
        vec![(home.clone(), texts(&["Milk", "Eggs"]))]
    );
    assert_eq!(
        delta.asserted.iter().map(spell).collect::<Vec<_>>(),
        vec![(home.clone(), texts(&["Milk", "Bacon"]))]
    );
    assert_eq!(titles.recomputes(), recomputes, "nothing is recomputed");
    assert_eq!(
        titles.maintenances(),
        maintenances + 1,
        "the change is maintained"
    );

    // `work`'s only entry leaves the list: its fold is gone.
    retract(
        &branch,
        session,
        vec![claim(LIST, &entity("report"), Value::Entity(work.clone()))],
    )
    .await?;
    let delta = titles.poll(session).await?.expect("the fold of work goes");
    assert_eq!(
        delta.retracted.iter().map(spell).collect::<Vec<_>>(),
        vec![(work.clone(), texts(&["Report"]))]
    );
    assert!(delta.asserted.is_empty(), "{:?}", delta.asserted);
    assert_eq!(titles.recomputes(), recomputes, "nothing is recomputed");
    assert_eq!(
        answers(&branch, session, SIZE).await?,
        vec![(home.clone(), Value::UnsignedInt(2))],
        "a query sees no fold of a list with no entry"
    );
    // The order of the rows stays the order of their positions as one
    // more is put between them.
    assert(&branch, session, entry("bread", &home, text("ab"), "Bread")).await?;
    let delta = titles.poll(session).await?.expect("an entry joined");
    assert_eq!(
        delta.asserted.iter().map(spell).collect::<Vec<_>>(),
        vec![(
            home.clone(),
            values(vec![text("Milk"), text("Bread"), text("Bacon")])
        )]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_maintains_the_fold_of_the_list_a_change_touches_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    maintains_groups(&session, &peer).await
}

/// Native only: see
/// `it_maintains_the_fold_of_the_list_a_change_touches_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_maintains_the_fold_of_the_list_a_change_touches_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    maintains_groups(&session, &peer).await
}
