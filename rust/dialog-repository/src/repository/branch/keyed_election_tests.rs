//! A read of one entry of a keyed collection under cardinality one, the
//! entity and the value bound and the key free, answers the keys whose
//! cell the value wins, and reads the cells holding the value, not the
//! whole collection.
//!
//! A notebook holds its blocks as a sequence (`doc.block/<position>`),
//! one block to a position. The read
//!
//! ```text
//! { this: notebook, block: { ?key: block } }
//! ```
//!
//! elects each position among the blocks written there and answers the
//! positions the block wins. A position the block was written at and
//! another block won since is not among them; a block held at two
//! positions is at both.
//!
//! Electing a position needs every block written there, so the read
//! cannot be a scan of the value alone. Until it found the positions
//! holding the block first, it elected every position of the notebook
//! to keep the ones the block won: a probe per block read the whole
//! notebook, and a rule probing each block, as a notebook's stray-entry
//! rule does, read it once per block.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::Branch;
use crate::helpers::test_repo;
use anyhow::Result;
use dialog_corpus::{Entity, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::{ConceptConclusion, ConceptQuery};
use serde_json::{Value as Json, json};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn block(at: usize) -> Result<Entity> {
    Ok(format!("block:{at}").parse()?)
}

fn notebook() -> Result<Entity> {
    Ok("notebook:0".parse()?)
}

/// The `at`th position: `N`, four digits and a `1`, so that it is
/// canonical (a position never ends in `0`) and orders as `at` does.
fn position(at: usize) -> String {
    format!("N{at:04}1")
}

fn entry(at: usize) -> Result<dialog_query::Relation> {
    let relation: dialog_corpus::Relation = format!("doc.block/{}", position(at)).parse()?;
    Ok(dialog_query::Relation::from(relation))
}

/// The keyed sequence, under `cardinality`.
fn sequence(cardinality: &str) -> Json {
    json!({ "with": { "block": {
        "the": { "domain": "doc.block", "keyed": "sequence" },
        "cardinality": cardinality,
        "as": "entity:"
    } } })
}

/// The read of the module docs for `block`, under `cardinality`.
fn probe(cardinality: &str, block: &Entity) -> Result<ConceptQuery> {
    Ok(serde_json::from_value(json!({
        "assert": sequence(cardinality),
        "where": {
            "this": Value::Entity(notebook()?),
            "block": { "the": var("key"), "is": Value::Entity(block.clone()) }
        }
    }))?)
}

/// The `key` of each answer, sorted.
fn keys(answers: &[ConceptConclusion]) -> Result<Vec<String>> {
    let mut keys = answers
        .iter()
        .map(|answer| answer.get::<String>("block/key"))
        .collect::<Result<Vec<_>, _>>()?;
    keys.sort();
    Ok(keys)
}

async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    query: ConceptQuery,
) -> Result<Vec<String>> {
    let answers: Vec<ConceptConclusion> = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    keys(&answers)
}

/// A notebook of `blocks` blocks, block `n` at position `n`, written in
/// one commit.
async fn notebook_of<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    blocks: usize,
) -> Result<Branch> {
    let repository = test_repo(session, peer).await;
    let branch: Branch = repository.branch("main").open().perform(session).await?;
    let mut transaction = branch.transaction();
    for at in 0..blocks {
        transaction = transaction.assert(entry(at)?.of(notebook()?).is(block(at)?));
    }
    transaction.commit().publish().perform(session).await?;
    Ok(branch)
}

/// The block that wins `position` of `notebook`, read with the position
/// named: an exact attribute, elected as a cardinality-one attribute is
/// wherever the key is known, on a path the probe does not take. The
/// probe must agree with it.
async fn winner<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    notebook: &Entity,
    position: &str,
) -> Result<Option<Entity>> {
    let query: ConceptQuery = serde_json::from_value(json!({
        "assert": sequence("one"),
        "where": {
            "this": Value::Entity(notebook.clone()),
            "block": { "the": position, "is": var("block") }
        }
    }))?;
    let answers: Vec<ConceptConclusion> = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    let mut winners = answers
        .iter()
        .map(|answer| answer.get::<Entity>("block"))
        .collect::<Result<Vec<_>, _>>()?;
    assert!(
        winners.len() <= 1,
        "a position has at most one winner: {winners:?}"
    );
    Ok(winners.pop())
}

/// For every block in `blocks`, the positions the probe answers are the
/// positions among `positions` whose winner it is.
async fn agrees<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    blocks: &[usize],
    positions: &[usize],
) -> Result<()> {
    let mut winners = Vec::new();
    for at in positions {
        winners.push((
            position(*at),
            winner(branch, session, &notebook()?, &position(*at)).await?,
        ));
    }
    for at in blocks {
        let block = block(*at)?;
        let mut expected: Vec<String> = winners
            .iter()
            .filter(|(_, winner)| winner.as_ref() == Some(&block))
            .map(|(position, _)| position.clone())
            .collect();
        expected.sort();
        assert_eq!(
            read(branch, session, probe("one", &block)?).await?,
            expected,
            "block {at} is at the positions it wins"
        );
    }
    Ok(())
}

/// The cases of the module docs, each held to the positions' winners:
///
/// - position 5 is won by block 9, written there after block 5;
/// - block 3 is at positions 3 and 10;
/// - block 11 was written at position 6 and retracted, and block 12 at
///   position 20 and retracted;
/// - another notebook holds block 3 at position 3 and at position 11,
///   which the probe of this notebook must not answer;
/// - the session's overlay writes block 13 at position 7.
async fn elects<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let branch = notebook_of(session, peer, 8).await?;
    let other: Entity = "notebook:1".parse()?;
    branch
        .transaction()
        .assert(entry(5)?.of(notebook()?).is(block(9)?))
        .assert(entry(10)?.of(notebook()?).is(block(3)?))
        .assert(entry(6)?.of(notebook()?).is(block(11)?))
        .assert(entry(20)?.of(notebook()?).is(block(12)?))
        .assert(entry(3)?.of(other.clone()).is(block(3)?))
        .assert(entry(11)?.of(other).is(block(3)?))
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch
        .transaction()
        .retract(entry(6)?.of(notebook()?).is(block(11)?))
        .retract(entry(20)?.of(notebook()?).is(block(12)?))
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch
        .overlay()
        .assert(entry(7)?.of(notebook()?).is(block(13)?))?;

    assert_eq!(
        read(&branch, session, probe("many", &block(5)?)?).await?,
        vec![position(5)],
        "block 5 is still written at position 5: the cardinality-one read elects it out"
    );
    assert_eq!(
        read(&branch, session, probe("many", &block(3)?)?).await?,
        vec![position(3), position(10)],
        "a cardinality-many read answers every position holding block 3, and none of \
         the other notebook's"
    );
    assert_eq!(
        read(&branch, session, probe("one", &block(5)?)?).await?,
        Vec::<String>::new(),
        "block 9 won position 5, so block 5 is at no position"
    );
    assert_eq!(
        read(&branch, session, probe("one", &block(9)?)?).await?,
        vec![position(5)],
        "block 9 is at the position it won"
    );
    assert_eq!(
        read(&branch, session, probe("one", &block(3)?)?).await?,
        vec![position(3), position(10)],
        "block 3 is at both positions it holds, and none of the other notebook's"
    );
    for retracted in [11, 12] {
        assert_eq!(
            read(&branch, session, probe("one", &block(retracted)?)?).await?,
            Vec::<String>::new(),
            "block {retracted} was retracted from its position"
        );
    }
    assert_eq!(
        read(&branch, session, probe("one", &block(42)?)?).await?,
        Vec::<String>::new(),
        "a block the notebook does not hold is at no position"
    );
    agrees(
        &branch,
        session,
        &[0, 1, 2, 3, 4, 5, 6, 7, 9, 11, 12, 13, 42],
        &[0, 1, 2, 3, 4, 5, 6, 7, 10, 11, 20],
    )
    .await
}

/// The stray-entry rule of a notebook: a block strays at a position
/// when the notebook holds it at an earlier one. Its second read names
/// the notebook its first bound, so it is the probe of the module docs,
/// made once for each block the rule is asked about.
fn stray_rule() -> Result<dialog_query::DeductiveRule> {
    let holds = |key: &str| {
        json!({
            "assert": sequence("one"),
            "where": { "this": var("notebook"), "block": { "the": var(key), "is": var("this") } }
        })
    };
    Ok(
        serde_json::from_value::<dialog_query::rule::DeductiveRuleDescriptor>(json!({
            "deduce": stray(),
            "when": [
                holds("first"),
                holds("at"),
                { "assert": "<", "where": { "of": var("first"), "with": var("at") } }
            ]
        }))?
        .compile()?,
    )
}

fn stray() -> Json {
    json!({ "with": { "at": { "the": "doc.block/stray-at", "as": "text:", "cardinality": "many" } } })
}

/// The rows a probe of the middle block reads in a notebook of `blocks`
/// blocks, read directly and through the stray-entry rule.
async fn rows_read<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    blocks: usize,
) -> Result<(usize, usize)> {
    let branch = notebook_of(session, peer, blocks).await?;
    branch
        .transaction()
        .assert(stray_rule()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let middle = block(blocks / 2)?;

    let mut direct = branch.subscribe(probe("one", &middle)?).counting();
    direct.poll(session).await?;
    assert_eq!(
        keys(direct.results())?,
        vec![position(blocks / 2)],
        "the probed block is at its position"
    );

    let strays: ConceptQuery = serde_json::from_value(json!({
        "assert": stray(),
        "where": { "this": Value::Entity(middle), "at": var("at") }
    }))?;
    let mut through = branch.subscribe(strays).counting();
    through.poll(session).await?;
    assert!(
        through.results().is_empty(),
        "a block held at one position strays nowhere"
    );

    let counted =
        |rows: Option<usize>| rows.ok_or_else(|| anyhow::anyhow!("a counting subscription counts"));
    Ok((counted(direct.rows_read())?, counted(through.rows_read())?))
}

/// A probe reads the same in a notebook twice and four times the size,
/// read directly and through the stray-entry rule.
async fn reads<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let mut counts = Vec::new();
    for blocks in [128, 256, 512] {
        counts.push((blocks, rows_read(session, peer, blocks).await?));
    }
    println!("rows read per probe, (direct, stray rule): {counts:?}");
    let (_, first) = counts[0];
    for (blocks, rows) in &counts {
        assert_eq!(
            *rows, first,
            "a probe reads the cells holding the block, whatever the notebook's size: \
             (direct, stray rule) rows at {blocks} blocks against {first:?} at 128 ({counts:?})"
        );
    }
    Ok(())
}

/// An entry written under a position that is not canonical: `N00010`
/// ends in `0`, which a position never does. The fact is stored, and a
/// read of the sequence does not answer it, without an error: not a
/// cardinality-many read of the block's positions, and not a read naming
/// that position.
///
/// The drop is on the read side, and it is pinned here so that it stays
/// deliberate: a write of such an entry is not refused, and a reader has
/// no sign the entry exists. Refusing the write is the other half.
async fn drops_a_non_canonical_position<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    use futures_util::{StreamExt as _, TryStreamExt as _};

    let branch = notebook_of(session, peer, 4).await?;
    let odd: dialog_corpus::Relation = "doc.block/N00010".parse()?;
    branch
        .transaction()
        .assert(
            dialog_query::Relation::from(odd.clone())
                .of(notebook()?)
                .is(block(3)?),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;

    let stored: Vec<_> = branch
        .claims()
        .select(dialog_corpus::Selector::new().the(odd).of(notebook()?))
        .perform(session)
        .await?
        .map(|item| item.and_then(|view| view.to_owned()))
        .try_collect()
        .await?;
    assert_eq!(stored.len(), 1, "the entry is stored");

    assert_eq!(
        read(&branch, session, probe("many", &block(3)?)?).await?,
        vec![position(3)],
        "a cardinality-many read answers block 3's canonical position only"
    );
    assert_eq!(
        read(&branch, session, probe("one", &block(3)?)?).await?,
        vec![position(3)],
        "a cardinality-one read answers block 3's canonical position only"
    );
    assert_eq!(
        winner(&branch, session, &notebook()?, "N00010").await?,
        None,
        "a read naming the position answers nothing"
    );
    Ok(())
}

macro_rules! on_both {
    ($scenario:ident, $volatile:ident, $filesystem:ident) => {
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (session, peer) = test_session_with_peer().await;
            $scenario(&session, &peer).await
        }

        /// Native only: the filesystem provider is the native one. In the
        /// browser the volatile run of the same scenario pins it.
        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            use crate::helpers::filesystem_session_with_peer;

            let root = tempfile::tempdir()?;
            let (session, peer) = filesystem_session_with_peer(root.path()).await?;
            $scenario(&session, &peer).await
        }
    };
}

on_both!(
    elects,
    it_answers_the_positions_a_block_wins_on_a_volatile_branch,
    it_answers_the_positions_a_block_wins_on_a_filesystem_branch
);
on_both!(
    reads,
    it_reads_the_same_for_a_probe_in_a_larger_notebook_on_a_volatile_branch,
    it_reads_the_same_for_a_probe_in_a_larger_notebook_on_a_filesystem_branch
);
on_both!(
    drops_a_non_canonical_position,
    it_stores_but_does_not_read_a_non_canonical_position_on_a_volatile_branch,
    it_stores_but_does_not_read_a_non_canonical_position_on_a_filesystem_branch
);
