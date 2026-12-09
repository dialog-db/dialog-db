//! The read of the greatest keys of a collection
//! ([`QueryLayer::keys`](crate::QueryLayer::keys),
//! [`TransactionQuery::keys`](crate::TransactionQuery::keys)).
//!
//! A collection is the entries of one domain of attributes under one entity;
//! the name half of each entry's attribute is its key. The read takes the
//! greatest keys of one collection, below a key or from the end, with one
//! reverse read of what a query of the same layer reads, which stops after
//! the count of keys. These tests check what it answers, that it reads what
//! a query reads (a retraction, a settled cell), and that it takes about the
//! count of rows from a line whatever the collection's length. The core
//! scenarios run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::position::{self, Bias, Position};
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    Changes, DialogCorpusError, Entity, Name, Relation as CorpusRelation, Selector, Statement as _,
    Symbol, Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::Keyed;
use dialog_query::attribute::{AttributeStatement, Cardinality};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::layer::Order;
use crate::{Branch, CollectionKeys, QueryLayer, session_layer};

/// The domain of the collection that these tests read.
const DOMAIN: &str = "todo.list";

/// The entity that holds the collection.
fn list() -> Result<Entity> {
    Ok("list:groceries".parse()?)
}

/// The domain of the collection, as a symbol.
fn domain() -> Result<Symbol> {
    Ok(DOMAIN.parse()?)
}

/// The keys of a sequence of `count` entries, in the order of the entries:
/// each a position after the one before it, as `dialog/position` derives one
/// for each append.
fn positions(count: usize) -> Result<Vec<String>> {
    let mut keys = Vec::with_capacity(count);
    let mut last: Option<Position> = None;
    for number in 0..count {
        let bias = Bias::derive(format!("item:{number}").as_bytes());
        let next = match &last {
            Some(last) => position::insert(&bias, last..),
            None => position::insert(&bias, ..),
        }
        .map_err(|error| anyhow::anyhow!("{error}"))?;
        keys.push(next.as_str().to_string());
        last = Some(next);
    }
    Ok(keys)
}

/// The entry of `of` under `key` of the collection, whose member is
/// `member`, under `cardinality`.
fn entry_as(
    of: &Entity,
    key: &str,
    member: &str,
    cardinality: Cardinality,
) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: CorpusRelation::try_from(format!("{DOMAIN}/{key}"))?.into(),
        of: of.clone(),
        is: Value::Entity(member.parse()?),
        cause: None,
        cardinality: Some(cardinality),
    })
}

/// The entry of `of` under `key` of the collection, whose member is
/// `member`. An entry is one claim among many of its attribute, so two
/// entries can share one key.
fn entry(of: &Entity, key: &str, member: &str) -> Result<AttributeStatement> {
    entry_as(of, key, member, Cardinality::Many)
}

/// A fact of `of` outside the collection.
fn fact(the: &str, of: &Entity, is: &str) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: the.parse()?,
        of: of.clone(),
        is: Value::String(is.into()),
        cause: None,
        cardinality: Some(Cardinality::Many),
    })
}

/// Commits the entry of `list()` under each of `keys`, a few thousand in a
/// commit, each with a member of its own: `item:<chunk>-<at>`.
async fn hold<S: PeerSpace>(
    branch: &Branch,
    env: &Peer<S, Session>,
    keys: &[String],
) -> Result<()> {
    let of = list()?;
    for (chunk, keys) in keys.chunks(5_000).enumerate() {
        let mut transaction = branch.transaction();
        for (at, key) in keys.iter().enumerate() {
            transaction = transaction.assert(entry(&of, key, &format!("item:{chunk}-{at}"))?);
        }
        transaction.commit().publish().perform(env).await?;
    }
    Ok(())
}

/// The greatest keys of the collection in `query`, below `below`.
async fn read<S: PeerSpace>(
    query: QueryLayer<'_>,
    env: &Peer<S, Session>,
    keyed: Keyed,
    below: Option<&str>,
    count: usize,
) -> Result<CollectionKeys> {
    let below = below.map(Name::try_from).transpose()?;
    Ok(query
        .keys(list()?, domain()?, keyed, below, count)
        .perform(env)
        .await?)
}

/// `keys`, the greatest first, each once.
fn greatest_first(keys: &[String]) -> Vec<String> {
    let mut keys = keys.to_vec();
    keys.sort();
    keys.dedup();
    keys.reverse();
    keys
}

/// A read of the 50 greatest keys of a sequence of 1,000 entries answers
/// them, the greatest first; a read below the least of them answers the next
/// 50, and so on to the start, and a read below the least key answers none.
/// The facts beside the collection stay out of each answer: the entity's
/// other attributes, the entries of a dictionary in the same domain, and
/// another entity's collection. A stack over the branch answers the same.
async fn paging_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let keys = positions(1_000)?;
    hold(&branch, operator, &keys).await?;
    let of = list()?;
    let other: Entity = "list:chores".parse()?;
    branch
        .transaction()
        .assert(fact("todo.box/name", &of, "below the domain")?)
        .assert(fact("todo.list.zone/name", &of, "above the domain")?)
        .assert(fact("todo.lists/name", &of, "after the domain")?)
        .assert(entry(&of, "note", "item:dictionary")?)
        .assert(entry(&other, &keys[999], "item:other")?)
        .assert(entry(&other, "Zz", "item:other-last")?)
        .commit()
        .publish()
        .perform(operator)
        .await?;

    let expected = greatest_first(&keys);
    let first = read(branch.query(), operator, Keyed::Sequence, None, 50).await?;
    assert_eq!(
        first.keys,
        expected[..50],
        "the 50 greatest, greatest first"
    );
    assert_eq!(first.rows, 50, "one row for each key");

    let mut paged = first.keys.clone();
    while let Some(last) = paged.last().cloned() {
        let page = read(branch.query(), operator, Keyed::Sequence, Some(&last), 50).await?;
        if page.keys.is_empty() {
            break;
        }
        assert!(page.keys.len() <= 50);
        paged.extend(page.keys);
    }
    assert_eq!(
        paged, expected,
        "the pages are the whole sequence, in order"
    );

    let stack = branch.stack().perform(operator).await?;
    let through_stack = read(stack.query(), operator, Keyed::Sequence, None, 50).await?;
    assert_eq!(
        through_stack.keys, first.keys,
        "a stack over the branch answers the same"
    );

    let dictionary = read(branch.query(), operator, Keyed::Dictionary, None, 50).await?;
    assert_eq!(dictionary.keys, vec!["note".to_string()]);
    Ok(())
}

#[dialog_common::test]
async fn it_reads_the_greatest_keys_of_a_sequence_page_by_page() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    paging_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser a
/// branch is kept in IndexedDB and OPFS, and the web run of
/// `it_reads_the_greatest_keys_of_a_sequence_page_by_page` pins the same
/// scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_the_greatest_keys_of_a_sequence_page_by_page_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    paging_scenario(&operator, &peer).await
}

/// A key that two entries share is in an answer once, and the read takes a
/// row for each of its entries.
#[dialog_common::test]
async fn it_answers_a_key_that_two_entries_share_once() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let keys = positions(100)?;
    hold(&branch, &operator, &keys).await?;
    let expected = greatest_first(&keys);
    branch
        .transaction()
        .assert(entry(&list()?, &expected[3], "item:moved")?)
        .commit()
        .publish()
        .perform(&operator)
        .await?;

    let answer = read(branch.query(), &operator, Keyed::Sequence, None, 10).await?;
    assert_eq!(
        answer.keys,
        expected[..10],
        "the shared key is in the answer once"
    );
    assert_eq!(answer.rows, 11, "the shared key is two rows");
    Ok(())
}

/// A read of 50 keys takes 50 rows from a line, for a collection of 100,000
/// entries as for one of 1,000, at its end and in its middle: its cost
/// follows the count, and not the length of the collection.
#[dialog_common::test]
async fn it_reads_about_count_rows_of_a_collection_of_100_000_entries() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let small = repo.branch("small").open().perform(&operator).await?;
    let large = repo.branch("large").open().perform(&operator).await?;
    let keys = positions(100_000)?;
    hold(&small, &operator, &keys[..1_000]).await?;
    hold(&large, &operator, &keys).await?;

    for (branch, keys) in [(&small, &keys[..1_000]), (&large, &keys[..])] {
        let expected = greatest_first(keys);
        let end = read(branch.query(), &operator, Keyed::Sequence, None, 50).await?;
        assert_eq!(end.keys, expected[..50]);
        assert_eq!(
            end.rows,
            50,
            "50 keys of {} entries take 50 rows",
            keys.len()
        );
        let middle = &expected[keys.len() / 2];
        let below = read(branch.query(), &operator, Keyed::Sequence, Some(middle), 50).await?;
        let at = keys.len() / 2 + 1;
        assert_eq!(below.keys, expected[at..at + 50]);
        assert_eq!(below.rows, 50);
    }
    Ok(())
}

/// Over a stack, the answer holds the keys of the primary and of the
/// stack's own layer, in the order of the keys, and a key that both hold
/// once. Main reads every layer that holds an attribute (it has no
/// read-side placement), so this pins the merge alone.
async fn two_layers_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let keys = positions(40)?;
    // The primary holds the entries of even number, the stack's own layer
    // those of odd number, and both hold the last.
    let even: Vec<String> = keys.iter().step_by(2).cloned().collect();
    hold(&branch, operator, &even).await?;
    let stack = branch.stack().perform(operator).await?;
    let of = list()?;
    let mut odd = Changes::new();
    for key in keys.iter().skip(1).step_by(2).chain([&keys[38]]) {
        entry(&of, key, &format!("item:layer-{key}"))?.assert(&mut odd);
    }
    stack
        .assert(odd.at(session_layer()))
        .perform(operator)
        .await?;

    let expected = greatest_first(&keys);
    let both = read(stack.query(), operator, Keyed::Sequence, None, 20).await?;
    assert_eq!(
        both.keys,
        expected[..20],
        "the keys of both layers, in order"
    );
    let rest = read(
        stack.query(),
        operator,
        Keyed::Sequence,
        both.keys.last().map(String::as_str),
        100,
    )
    .await?;
    assert_eq!(
        rest.keys,
        expected[20..],
        "and below them, the rest of both"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_the_keys_of_a_stacks_layers_in_order() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    two_layers_scenario(&operator, &peer).await
}

/// Native only, as `it_reads_the_greatest_keys_of_a_sequence_page_by_page_on_the_filesystem`
/// is; `it_reads_the_keys_of_a_stacks_layers_in_order` runs the scenario on
/// the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_the_keys_of_a_stacks_layers_in_order_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    two_layers_scenario(&operator, &peer).await
}

/// Over a stack, the read resolves the stack's layers as a select does: a
/// durable layer declared after the stack opened is read once declared,
/// and read where the primary points it after another handle's stack
/// moved it, with no new stack.
#[dialog_common::test]
async fn it_reads_the_keys_of_a_durable_layer_declared_and_moved_while_live() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let keys = positions(6)?;
    hold(&branch, &operator, &keys[..2]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let of = list()?;
    let late: Entity = "memory:late".parse()?;

    stack
        .assert(crate::LayerDeclaration::new(
            late.clone(),
            crate::LayerType::Branch,
        ))
        .perform(&operator)
        .await?;
    let mut declared = Changes::new();
    for key in &keys[2..4] {
        entry(&of, key, &format!("item:late-{key}"))?.assert(&mut declared);
    }
    stack
        .assert(declared.at(late.clone()))
        .perform(&operator)
        .await?;
    let read_now = read(stack.query(), &operator, Keyed::Sequence, None, 100).await?;
    assert_eq!(
        read_now.keys,
        greatest_first(&keys[..4]),
        "the primary's keys and the declared layer's"
    );

    // Another handle of the primary, through a stack of its own, moves
    // the layer; the first stack reads it where the primary now points.
    let handle = repo.branch("main").open().perform(&operator).await?;
    let other = handle.stack().perform(&operator).await?;
    let mut moved = Changes::new();
    for key in &keys[4..] {
        entry(&of, key, &format!("item:moved-{key}"))?.assert(&mut moved);
    }
    other
        .assert(moved.at(late.clone()))
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let read_after = read(stack.query(), &operator, Keyed::Sequence, None, 100).await?;
    assert_eq!(
        read_after.keys,
        greatest_first(&keys),
        "the layer where the primary points it"
    );
    Ok(())
}

/// The read takes what a query of the layer reads beside the line: the
/// branch's session overlay, and the query's own changes, whose retraction
/// hides an entry of the line. A dictionary entry of the query stays out of
/// a read of the sequence.
#[dialog_common::test]
async fn it_reads_the_keys_of_each_source_of_a_query() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let keys = positions(30)?;
    hold(&branch, &operator, &keys[..20]).await?;
    let of = list()?;
    for key in &keys[20..25] {
        branch.overlay().assert(entry(&of, key, "item:session")?)?;
    }
    let mut with = Changes::new();
    for key in &keys[25..30] {
        entry(&of, key, "item:with")?.assert(&mut with);
    }
    // The entry of the line under `keys[5]` is `item:0-5`, as `hold` names it.
    let hidden = &keys[5];
    with.dissociate(
        format!("{DOMAIN}/{hidden}").parse()?,
        of.clone(),
        Value::Entity("item:0-5".parse()?),
    );
    entry(&of, "note", "item:note")?.assert(&mut with);

    let answer = read(
        branch.query().with(with),
        &operator,
        Keyed::Sequence,
        None,
        100,
    )
    .await?;
    let visible: Vec<String> = keys.iter().filter(|key| *key != hidden).cloned().collect();
    assert_eq!(answer.keys, greatest_first(&visible));
    Ok(())
}

/// A read of a transaction takes its staged writes beside the line and the
/// branch's session overlay, in the order of the keys. The line, the
/// overlay and the staged writes each hold every third key, so the three
/// sources interleave key by key; one key is in all three, and one in the
/// line and the staged writes. The transaction retracts the line's entry
/// under one key and the overlay's under another, so neither is in the
/// answer. A read of the whole collection, and reads page by page, answer
/// the same keys, the greatest first, each once.
async fn staged_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let keys = positions(30)?;
    let of = list()?;

    // The line holds the keys 0, 3, 6, and so on, under `item:0-0`,
    // `item:0-1`, and so on.
    let line: Vec<String> = keys.iter().step_by(3).cloned().collect();
    hold(&branch, operator, &line).await?;
    // The overlay holds the keys 1, 4, 7, and so on, and the key 9 of the
    // line.
    for key in keys.iter().skip(1).step_by(3).chain([&keys[9]]) {
        branch
            .overlay()
            .assert(entry(&of, key, &format!("item:session-{key}"))?)?;
    }

    // The staged writes hold the keys 2, 5, 8, and so on, the key 9 of the
    // line and the overlay, and the key 15 of the line.
    let mut transaction = branch.transaction();
    for key in keys.iter().skip(2).step_by(3).chain([&keys[9], &keys[15]]) {
        transaction = transaction.assert(entry(&of, key, &format!("item:staged-{key}"))?);
    }
    // The line holds the key 12 as its fifth entry, and the overlay holds
    // the key 13. Each has one entry, so each leaves the answer.
    let retracted = [&keys[12], &keys[13]];
    transaction = transaction
        .retract(entry(&of, retracted[0], "item:0-4")?)
        .retract(entry(
            &of,
            retracted[1],
            &format!("item:session-{}", keys[13]),
        )?);

    let visible: Vec<String> = keys
        .iter()
        .filter(|key| !retracted.contains(key))
        .cloned()
        .collect();
    let expected = greatest_first(&visible);
    let read = |below: Option<String>, count: usize| {
        let query = transaction.query();
        let of = of.clone();
        async move {
            let below = below.as_deref().map(Name::try_from).transpose()?;
            anyhow::Ok(
                query
                    .keys(of, domain()?, Keyed::Sequence, below, count)
                    .perform(operator)
                    .await?,
            )
        }
    };

    let whole = read(None, 100).await?;
    assert_eq!(
        whole.keys, expected,
        "the keys of the line, the overlay, and the staged writes, in order"
    );
    assert_eq!(
        whole.rows,
        expected.len() + 3,
        "the key 9 is three rows, and the key 15 is two"
    );

    let mut paged: Vec<String> = Vec::new();
    loop {
        let page = read(paged.last().cloned(), 4).await?;
        if page.keys.is_empty() {
            break;
        }
        paged.extend(page.keys);
    }
    assert_eq!(
        paged, expected,
        "the pages are the whole collection, in order"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_the_keys_of_the_staged_writes_of_a_transaction_in_order() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    staged_scenario(&operator, &peer).await
}

/// Native only, as the other filesystem runs are;
/// `it_reads_the_keys_of_the_staged_writes_of_a_transaction_in_order` runs
/// the scenario on the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_the_keys_of_the_staged_writes_of_a_transaction_in_order_on_the_filesystem()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    staged_scenario(&operator, &peer).await
}

/// A choosing write staged under cardinality one settles its cell before
/// the read, whichever the read's order: the line's claim it succeeds is
/// hidden from a forward read and from a reverse one alike. The line holds
/// the entries of ten keys; the transaction writes another member under one
/// of them with cardinality one, which succeeds the line's. The rows of the
/// collection read forward, reversed, are the rows read in reverse, and the
/// keys read answers each key once, the settled one with one row.
#[dialog_common::test]
async fn it_settles_a_staged_choosing_write_whichever_the_order() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let keys = positions(10)?;
    hold(&branch, &operator, &keys).await?;
    let of = list()?;
    let chosen = &keys[4];
    let transaction =
        branch
            .transaction()
            .assert(entry_as(&of, chosen, "item:chosen", Cardinality::One)?);

    let selector: Selector<Constrained> = Selector::new()
        .of(of.clone())
        .with_domain(&domain()?)
        .with_name_shape(dialog_corpus::NameShape::Position);
    let mut forward = transaction
        .query()
        .rows_in(selector.clone(), Order::Ascending, &operator)
        .await?;
    let reverse = transaction
        .query()
        .rows_in(selector, Order::Descending, &operator)
        .await?;
    assert_eq!(forward.len(), keys.len(), "the settled cell is one row");
    assert!(
        forward
            .iter()
            .any(|fact| fact.is == Value::Entity("item:chosen".parse().expect("an entity"))),
        "the chosen member stands"
    );
    forward.reverse();
    assert_eq!(
        reverse, forward,
        "the reverse read is the forward read reversed"
    );

    let answer = transaction
        .query()
        .keys(of, domain()?, Keyed::Sequence, None, 100)
        .perform(&operator)
        .await?;
    assert_eq!(answer.keys, greatest_first(&keys));
    assert_eq!(
        answer.rows,
        keys.len(),
        "one row for each key, the settled one too"
    );
    Ok(())
}

/// A collection held in a memory layer is read whole by the keys read:
/// a memory store gives every row of the window it holds, so a read of 50
/// keys of a collection of 2,000 held in the stack's own layer reads all
/// 2,000 from it, though it takes 50. A long collection lives in a committed
/// line, which the read walks from the end; this pins the number for the
/// day a memory layer holds one.
#[dialog_common::test]
async fn it_reads_every_row_of_a_collection_held_in_memory() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;
    let keys = positions(2_000)?;
    let of = list()?;
    let mut held = Changes::new();
    for key in &keys {
        entry(&of, key, &format!("item:{key}"))?.assert(&mut held);
    }
    stack
        .assert(held.at(session_layer()))
        .perform(&operator)
        .await?;

    let answer = read(stack.query(), &operator, Keyed::Sequence, None, 50).await?;
    assert_eq!(answer.keys, greatest_first(&keys)[..50]);
    assert_eq!(answer.rows, 50, "the read takes 50 rows");
    let window: Selector<Constrained> = Selector::new()
        .of(of)
        .with_domain(&domain()?)
        .with_name_shape(dialog_corpus::NameShape::Position);
    let layer = stack
        .layer(&session_layer())
        .and_then(|layer| layer.ephemeral().cloned())
        .ok_or_else(|| anyhow::anyhow!("every stack holds its own layer"))?;
    assert_eq!(
        layer.scan(&window).len(),
        2_000,
        "the memory layer gives every row of the collection to the read"
    );
    Ok(())
}

/// A read of a dictionary takes its symbols, the greatest first, below a
/// symbol too.
#[dialog_common::test]
async fn it_reads_the_greatest_keys_of_a_dictionary() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let names: Vec<String> = (0..30).map(|number| format!("n{number:03}")).collect();
    hold(&branch, &operator, &names).await?;
    hold(&branch, &operator, &positions(5)?).await?;

    let answer = read(
        branch.query(),
        &operator,
        Keyed::Dictionary,
        Some("n020"),
        5,
    )
    .await?;
    let expected: Vec<String> = (15..20)
        .rev()
        .map(|number| format!("n{number:03}"))
        .collect();
    assert_eq!(answer.keys, expected);
    Ok(())
}

/// A count of zero answers nothing, and a bound of the other kind of key is
/// refused with `InvalidRelation`: a symbol sorts above each position, so it
/// would bound nothing.
#[dialog_common::test]
async fn it_refuses_a_bound_of_the_other_kind_of_key() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    hold(&branch, &operator, &positions(5)?).await?;

    let none = read(branch.query(), &operator, Keyed::Sequence, None, 0).await?;
    assert!(none.keys.is_empty());
    assert_eq!(none.rows, 0);

    let symbol = branch
        .query()
        .keys(
            list()?,
            domain()?,
            Keyed::Sequence,
            Some(Name::try_from("note")?),
            5,
        )
        .perform(&operator)
        .await;
    assert!(
        matches!(symbol, Err(DialogCorpusError::InvalidRelation(_))),
        "a symbol bounds no sequence: {symbol:?}"
    );
    let position = positions(1)?.remove(0);
    let positioned = branch
        .query()
        .keys(
            list()?,
            domain()?,
            Keyed::Dictionary,
            Some(Name::try_from(position.as_str())?),
            5,
        )
        .perform(&operator)
        .await;
    assert!(
        matches!(positioned, Err(DialogCorpusError::InvalidRelation(_))),
        "a position bounds no dictionary: {positioned:?}"
    );
    Ok(())
}
