//! Which lines a commit looks for a rule's body in, where the rows of the
//! rule stand apart: its body in one line, the index rows that name it in
//! another, or either alone.
//!
//! A commit asks for a rule's body in the lines whose index names the
//! rule, and in no other. A body without its index rows is what a
//! withdrawal left: v0.5.0 withdraws a rule's body in its own format alone,
//! so of a rule this release stored it takes the index rows and leaves the
//! body. Each case is asked of an effect and of a rule an effect reads,
//! and beside an effect that no case touches.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_corpus::Instruction;
use serde_json::json;

use super::*;
use crate::placement::{branch_revision_attr, branch_tree_attr, revision_entity, tree_value};
use crate::{Download, LayerDeclaration, LayerType, session_layer};

/// What the rule under test ends in, whichever rule it is.
const FIRED: &str = "person.copy/name";
/// What the effect beside it, which no case touches, writes.
const OTHER: &str = "person.other/name";

/// The rule under test.
#[derive(Clone, Copy, Debug)]
enum Tested {
    /// The effect that writes [`FIRED`].
    Effect,
    /// The rule that derives what the effect writing [`FIRED`] reads.
    Deduction,
}

impl Tested {
    const BOTH: [Tested; 2] = [Tested::Effect, Tested::Deduction];

    /// The rows this release stores of the rule, its entity, and what v0.5.0
    /// stored of it: an entity of its own and its body.
    fn stored(self) -> Result<(Changes, Entity, (Entity, Value))> {
        let mut rows = Changes::new();
        let (entity, earlier, descriptor) = match self {
            Tested::Effect => {
                let rule = inducing(FIRED, "person/name")?;
                rule.clone().assert(&mut rows);
                let spelled = rule.concept_descriptor().expect("one concept's head");
                let earlier = rule.earlier_identity();
                (rule.this(), earlier, serde_json::to_value(spelled)?)
            }
            Tested::Deduction => {
                let rule = deducing("person.display/name", "person/name")?;
                rule.clone().assert(&mut rows);
                let earlier = rule.earlier_identity();
                (
                    rule.this(),
                    earlier,
                    serde_json::to_value(rule.descriptor())?,
                )
            }
        };
        let older = serde_ipld_dagcbor::to_vec(&json!({ "format": 3, "rule": descriptor }))?;
        let read = match self {
            Tested::Effect => InductiveRule::decode(&older).map(|rule| rule.this()),
            Tested::Deduction => DeductiveRule::decode(&older).map(|rule| rule.this()),
        };
        assert_eq!(read, Ok(entity.clone()), "the older body is the rule's");
        Ok((rows, entity, (earlier, Value::Bytes(older))))
    }

    /// The rows of the rule, those of its body or the others.
    fn half(self, body: bool) -> Result<Changes> {
        let mut half = Changes::new();
        for row in self.stored()?.0.into_instructions() {
            if let Instruction::Assert(fact, cardinality) = row
                && (fact.the == source_attr()) == body
            {
                half.associate(fact.the, fact.of, fact.is, cardinality);
            }
        }
        Ok(half)
    }
}

/// What a line holds of the rule under test.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Held {
    Nothing,
    /// Its rows as a commit of this release stores them.
    Whole,
    /// Its body, and none of the rows that name it, as a release that does not
    /// know its form leaves it.
    Withdrawn,
    /// The index rows that name it. No release leaves them so.
    Named,
    /// The index rows, and bytes that are no rule in place of its body. No
    /// release writes them.
    Forged,
}

/// Lands on `branch` what a line that holds `held` of `tested` holds, as a
/// peer's facts arrive.
async fn hold<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    tested: Tested,
    held: Held,
) -> Result<()> {
    let (rows, entity, _) = tested.stored()?;
    match held {
        Held::Nothing => return Ok(()),
        Held::Whole => {
            arrive(branch, session, rows).await?;
        }
        Held::Withdrawn => {
            arrive(branch, session, rows).await?;
            branch.refresh(session).await?;
            // The index rows alone.
            let mut withdrawal = Changes::new();
            for row in tested.half(false)?.into_instructions() {
                if let Instruction::Assert(fact, _) = row {
                    withdrawal.dissociate(fact.the, fact.of, fact.is);
                }
            }
            arrive(branch, session, withdrawal).await?;
            branch.refresh(session).await?;
            assert_eq!(bodies(branch, session, &entity).await?.len(), 1, "the body");
            assert_eq!(left(branch, session, &entity).await?, 1, "and nothing else");
        }
        Held::Named => {
            arrive(branch, session, tested.half(false)?).await?;
        }
        Held::Forged => {
            let mut rows = tested.half(false)?;
            let forged = Value::Bytes(b"no rule".to_vec());
            rows.associate(source_attr(), entity, forged, Cardinality::Many);
            arrive(branch, session, rows).await?;
        }
    }
    branch.refresh(session).await?;
    Ok(())
}

/// How many facts the branch stores under `rule`.
async fn left<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<usize> {
    let facts: Vec<_> = branch
        .claims()
        .select(dialog_corpus::Selector::new().of(rule.clone()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts.len())
}

/// A branch over durable layers, the first of `lines` what the branch
/// holds of `tested` and each of the others what a layer does, each layer
/// a tree another writer minted. The effects no case touches are on the
/// branch.
async fn over<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    tested: Tested,
    lines: &[Held],
) -> Result<Branch> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut transaction = branch.transaction().assert(inducing(OTHER, "person/name")?);
    if matches!(tested, Tested::Deduction) {
        transaction = transaction.assert(inducing(FIRED, "person.display/name")?);
    }
    for at in 1..lines.len() {
        let layer: Entity = format!("memory:layer-{at}").parse()?;
        transaction = transaction.assert(LayerDeclaration::new(layer, LayerType::Branch));
    }
    transaction.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    for (at, held) in lines.iter().enumerate() {
        if at == 0 {
            hold(&branch, session, tested, *held).await?;
            continue;
        }
        let donor = repo.branch(format!("donor-{at}")).open();
        let donor = donor.perform(session).await?;
        donor
            .transaction()
            .assert(the!("doc/title").of(Entity::new()?).is("Doc".to_string()))
            .commit()
            .publish()
            .perform(session)
            .await?;
        donor.refresh(session).await?;
        hold(&donor, session, tested, *held).await?;
        let minted = donor.revision().expect("the donor's revision");
        let layer: Entity = format!("memory:layer-{at}").parse()?;
        let mut pointer = Changes::new();
        for (the, is) in [
            (branch_revision_attr(), revision_entity(&minted)),
            (branch_tree_attr(), tree_value(&minted.tree)),
        ] {
            pointer.associate(the, layer.clone(), is, Cardinality::One);
        }
        arrive(&branch, session, pointer).await?;
        branch.refresh(session).await?;
    }
    Ok(branch)
}

/// Commits `person/name` of a new entity through the branch's stack, and
/// says what fired: the rule under test, once an entity it met.
async fn fired<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    name: &str,
) -> Result<Vec<String>> {
    let stack = branch.stack().perform(session).await?;
    let mut write = Changes::new();
    the!("person/name")
        .of(Entity::new()?)
        .is(name.to_string())
        .assert(&mut write);
    stack.assert(write).perform(session).await?;
    branch.refresh(session).await?;
    let others = read(branch, session, OTHER).await?;
    assert!(others.contains(&name.to_string()), "the other effect fires");
    read(branch, session, FIRED).await
}

/// A rule fires wherever one line holds it whole, whatever is left of it in
/// the others, and a withdrawn one fires nowhere.
async fn rows_a_release_leaves<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    use Held::{Forged, Nothing, Whole, Withdrawn};
    let alice: &[&str] = &["Alice"];
    let cases: [(&[Held], &[&str]); 9] = [
        (&[Whole, Nothing], alice),
        (&[Nothing, Whole], alice),
        (&[Withdrawn, Nothing], &[]),
        (&[Nothing, Withdrawn], &[]),
        (&[Withdrawn, Whole], alice),
        (&[Whole, Withdrawn], alice),
        (&[Nothing, Withdrawn, Whole], alice),
        // Not a release's rows but a peer's: something else stands where
        // the first line that names the rule holds its body.
        (&[Forged, Whole], alice),
        (&[Forged, Withdrawn, Forged, Whole], alice),
    ];
    let mut changed = Changed::new();
    for tested in Tested::BOTH {
        for (lines, expected) in cases {
            let branch = over(session, peer, tested, lines).await?;
            let found = fired(&branch, session, "Alice").await?;
            check(
                &mut changed,
                &format!("{tested:?} {lines:?}"),
                found,
                expected,
            );
        }
    }
    assert!(changed.is_empty(), "{}", changed.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_fires_a_rule_a_line_holds_whole_beside_what_a_withdrawal_left() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    rows_a_release_leaves(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_a_rule_a_line_holds_whole_beside_what_a_withdrawal_left` pins
/// the same scenario on the browser's storage.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_a_rule_a_line_holds_whole_beside_what_a_withdrawal_left_on_the_filesystem()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    rows_a_release_leaves(&session, &peer).await
}

/// A line that names a rule and holds no body of it, beside one that holds
/// the body and does not name it, is what no release writes. The rule does
/// not fire: no line holds it whole. The commit lands, and the effect
/// beside it fires.
#[dialog_common::test]
async fn it_fires_no_rule_whose_name_and_body_stand_in_two_lines() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for tested in Tested::BOTH {
        for lines in [
            [Held::Named, Held::Withdrawn],
            [Held::Withdrawn, Held::Named],
        ] {
            let branch = over(&session, &peer, tested, &lines).await?;
            for name in ["Alice", "Bob"] {
                let found = fired(&branch, &session, name).await?;
                assert_eq!(found, Vec::<String>::new(), "{tested:?} {lines:?}");
            }
        }
    }
    Ok(())
}

/// A rule whose body a withdrawal left on the branch fires once it is
/// asserted again, on the branch, in a durable layer or in the session.
#[dialog_common::test]
async fn it_fires_a_withdrawn_rule_asserted_again_in_any_layer() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let layers = [None, Some("memory:layer-1".parse()?), Some(session_layer())];
    for layer in layers {
        let lines = [Held::Withdrawn, Held::Nothing];
        let branch = over(&session, &peer, Tested::Effect, &lines).await?;
        assert!(fired(&branch, &session, "Alice").await?.is_empty());
        let stack = branch.stack().perform(&session).await?;
        let rule = inducing(FIRED, "person/name")?;
        let transaction = match &layer {
            Some(layer) => stack.transaction().assert(rule.at(layer.clone())),
            None => stack.transaction().assert(rule),
        };
        transaction.commit().publish().perform(&session).await?;
        let mut write = Changes::new();
        the!("person/name")
            .of(Entity::new()?)
            .is("Bob".to_string())
            .assert(&mut write);
        stack.assert(write).perform(&session).await?;
        branch.refresh(&session).await?;
        let found = read(&branch, &session, FIRED).await?;
        assert!(found.contains(&"Bob".to_string()), "{layer:?}: {found:?}");
    }
    Ok(())
}

/// A rule held in an older format is withdrawn whole here once it is upgraded:
/// neither its body nor a row that names it is left, under either entity. The
/// upgrade puts the rule in force, so an effect fires on what came meanwhile.
#[dialog_common::test]
async fn it_withdraws_a_rule_held_in_an_older_format_whole() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for tested in Tested::BOTH {
        let branch = older(&session, &peer, tested).await?;
        let (_, entity, (earlier, _)) = tested.stored()?;
        // It is set aside until an upgrade stores it again.
        assert!(fired(&branch, &session, "Alice").await?.is_empty());
        let upgraded = branch.migrate().perform(&session).await?.rules;
        assert_eq!(upgraded.reinstalled, [(earlier.clone(), entity.clone())]);
        branch.refresh(&session).await?;
        // No earlier release ran its rules on this branch, so what the deduction
        // derives of what stands is new, and wakes the effect that reads it.
        let met: &[&str] = match tested {
            Tested::Effect => &["Bob"],
            Tested::Deduction => &["Alice", "Bob"],
        };
        assert_eq!(fired(&branch, &session, "Bob").await?, met, "{tested:?}");
        withdraw(&branch, &session, tested).await?;
        for rule in [&entity, &earlier] {
            assert_eq!(left(&branch, &session, rule).await?, 0, "{tested:?}");
        }
        assert_eq!(fired(&branch, &session, "Carol").await?, met, "{tested:?}");
    }
    Ok(())
}

/// A branch that holds `tested` as v0.5.0 stores it.
async fn older<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    tested: Tested,
) -> Result<Branch> {
    let branch = over(session, peer, tested, &[Held::Nothing]).await?;
    older_rows(&branch, session, tested).await?;
    Ok(branch)
}

/// Lands what v0.5.0 stores of `tested`, under the entity it gave it.
async fn older_rows<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    tested: Tested,
) -> Result<()> {
    let (rows, _, (earlier, body)) = tested.stored()?;
    let mut older = Changes::new();
    for row in rows.into_instructions() {
        if let Instruction::Assert(fact, cardinality) = row
            && fact.the != source_attr()
        {
            older.associate(fact.the, earlier.clone(), fact.is, cardinality);
        }
    }
    older.associate(source_attr(), earlier, body, Cardinality::Many);
    arrive(branch, session, older).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Withdraws `tested` from the branch, as an application does.
async fn withdraw<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    tested: Tested,
) -> Result<()> {
    let transaction = branch.transaction();
    let transaction = match tested {
        Tested::Effect => transaction.retract(inducing(FIRED, "person/name")?),
        Tested::Deduction => transaction.retract(deducing("person.display/name", "person/name")?),
    };
    transaction.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Pulls what `from` holds into `into`, and reads it there.
async fn pull<S: PeerSpace>(
    into: &Branch,
    from: &Branch,
    session: &Peer<S, Session>,
) -> Result<()> {
    into.pull(Download::MinimalRanges)
        .from(from)
        .perform(session)
        .await?;
    into.refresh(session).await?;
    Ok(())
}

/// One replica rewrites a rule in the current format while another
/// withdraws it. Once they have merged, both hold the rule's body and the
/// rows that name it together, and it fires on both.
#[dialog_common::test]
async fn it_leaves_a_rule_whole_where_an_upgrade_meets_a_withdrawal() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for tested in Tested::BOTH {
        let repo = test_repo(&session, &peer).await;
        let a = repo.branch("a").open().perform(&session).await?;
        let b = repo.branch("b").open().perform(&session).await?;
        let mut transaction = a.transaction().assert(inducing(OTHER, "person/name")?);
        if matches!(tested, Tested::Deduction) {
            transaction = transaction.assert(inducing(FIRED, "person.display/name")?);
        }
        transaction.commit().publish().perform(&session).await?;
        a.refresh(&session).await?;
        older_rows(&a, &session, tested).await?;
        let (_, entity, (earlier, _)) = tested.stored()?;
        pull(&b, &a, &session).await?;

        let upgraded = a.migrate().perform(&session).await?.rules;
        assert_eq!(
            upgraded.reinstalled,
            vec![(earlier.clone(), entity.clone())],
            "{tested:?}"
        );
        a.refresh(&session).await?;
        withdraw(&b, &session, tested).await?;
        for _ in 0..4 {
            pull(&a, &b, &session).await?;
            pull(&b, &a, &session).await?;
        }
        for branch in [&a, &b] {
            assert_eq!(bodies(branch, &session, &entity).await?.len(), 1);
            assert_eq!(fired(branch, &session, "Alice").await?, ["Alice"]);
        }
    }
    Ok(())
}
