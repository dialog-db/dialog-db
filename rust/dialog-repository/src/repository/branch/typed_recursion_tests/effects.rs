//! An effect whose head is derived by rules one of which is set aside: it
//! fires on the rows of the rules that answer, and on no row of the one
//! set aside, whether a commit wrote the fact behind the row or a pull
//! brought it in a layer. A pull that retracts what set a rule aside
//! brings its rows, which fire then, and so does one that retracts and
//! writes anew the rule closing the cycle. One that only writes that rule
//! again dates it no later, and brings nothing. All of it holds too where the
//! effect's layer does not read at the commit after that pull, and the effect
//! runs once it does.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_common::Blake3Hash;
use dialog_corpus::{
    Cardinality, Changes, Entity, Instruction, Statement as _, Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::InductiveRule;
use dialog_query::rule::canonical::Label;

use super::{Order, copy, plant, pull, read, set_aside};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Failing, Fault, arrive, test_repo};
use crate::placement::{branch_revision_attr, branch_tree_attr, revision_entity, tree_value};
use crate::rules::derives_attr;
use crate::{Branch, HeldCaches, LayerDeclaration, LayerType, Revision};

const NOTES: &str = "memory:notes";
const APART: &str = "memory:apart";

/// On `x/v`, whatever type it has, copies it into `log/seen` where it is not
/// there.
fn effect() -> Result<InductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let rule: InductiveRule = serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "seen": { "the": "log/seen", "cardinality": "many" } } },
        "when": [{
            "assert": { "with": { "value": { "the": "x/v" } } },
            "where": { "this": var("this"), "value": var("seen") }
        }],
        "unless": [{
            "assert": { "with": { "seen": { "the": "log/seen", "cardinality": "many" } } },
            "where": { "this": var("this"), "seen": var("seen") }
        }]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some("x/v".into()),
    })?)
}

/// `the` of `of` is `is`, and what every rule here asks of an entity.
fn fact(the: &str, of: &str, is: Value) -> Result<Changes> {
    let of: Entity = of.parse()?;
    let mut changes = Changes::new();
    changes.associate(the.parse()?, of.clone(), is, Cardinality::One);
    let ok = Value::Boolean(true);
    changes.associate("x/ok".parse()?, of, ok, Cardinality::One);
    Ok(changes)
}

fn number(of: &str, is: i128) -> Result<Changes> {
    fact("x/n", of, Value::SignedInt(is))
}

fn text(of: &str, is: &str) -> Result<Changes> {
    fact("x/s", of, Value::String(is.into()))
}

/// Commit something no rule reads, through the stack: what arrived before
/// it is reacted to.
async fn touch<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>, is: &str) -> Result<()> {
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let mut beside = Changes::new();
    let is = Value::String(is.into());
    beside.associate("x/w".parse()?, "id:w".parse()?, is, Cardinality::One);
    stack.assert(beside).perform(operator).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// Point `layer` at what `minted` stands at, as a pull does.
async fn point<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    layer: &str,
    minted: &Revision,
) -> Result<()> {
    let layer: Entity = layer.parse()?;
    let one = Cardinality::One;
    let mut pointer = Changes::new();
    let named = revision_entity(minted);
    pointer.associate(branch_revision_attr(), layer.clone(), named, one);
    pointer.associate(branch_tree_attr(), layer, tree_value(&minted.tree), one);
    let beside = Value::String("p".into());
    pointer.associate("x/w".parse()?, "id:p".parse()?, beside, one);
    arrive(branch, operator, pointer).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// What a pull does to the rule that closes the cycle.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Pulled {
    /// It is retracted, and the text rule answers.
    Retracted,
    /// It is retracted and written anew, which makes it the newest: it is
    /// set aside, and the text rule answers.
    Renewed,
    /// It is written again while it stands, which leaves its place and the
    /// text rule set aside.
    Rewritten,
    /// Its index row alone is written again, which does the same.
    Reindexed,
}

impl Pulled {
    /// Whether the text rule answers after it.
    fn opens(self) -> bool {
        matches!(self, Pulled::Retracted | Pulled::Renewed)
    }
}

async fn effect_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    for pulled in [
        Pulled::Retracted,
        Pulled::Renewed,
        Pulled::Rewritten,
        Pulled::Reindexed,
    ] {
        for saved in [false, true] {
            for late in [false, true] {
                pulled_scenario(operator, peer, order, pulled, saved, late).await?;
            }
        }
    }
    Ok(())
}

/// `saved` has the rule closing the cycle written a second time, after the
/// text rule, before anything is read: it counts from the first. `late` has
/// the effect in a layer that is away at the commit after that pull.
async fn pulled_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
    pulled: Pulled,
    saved: bool,
    late: bool,
) -> Result<()> {
    let case = format!("{pulled:?}, saved: {saved}, late: {late}");
    let repo = test_repo(operator, peer).await;
    let mut branch = repo.branch("main").open().perform(operator).await?;
    let integers = copy(order, "x/v", Some("integer:"), "x/n", Some("integer:"))?;
    let texts = copy(order, "x/v", Some("text:"), "x/s", Some("text:"))?;
    let closing = copy(order, "x/v", None, "x/v", None)?;
    for rule in [&integers, &closing, &texts] {
        plant(&branch, operator, &[rule]).await?;
    }
    if saved {
        plant(&branch, operator, &[&closing]).await?;
    }
    branch.refresh(operator).await?;
    let mut declared = Changes::new();
    LayerDeclaration::new(NOTES.parse()?, LayerType::Branch).assert(&mut declared);
    LayerDeclaration::new(APART.parse()?, LayerType::Branch).assert(&mut declared);
    let listening = repo.branch("listening").open().perform(operator).await?;
    let mut effects = Changes::new();
    effect()?.assert(&mut effects);
    arrive(&listening, operator, effects.clone()).await?;
    listening.refresh(operator).await?;
    let listening = listening.revision().expect("the effect's revision");
    if !late {
        declared.merge(effects);
    }
    let transaction = branch.transaction().assert(declared);
    transaction.commit().publish().perform(operator).await?;
    branch.refresh(operator).await?;
    if late {
        point(&branch, operator, APART, &listening).await?;
    }
    let aside =
        async |branch: &Branch| Ok::<_, anyhow::Error>(set_aside(branch, operator).await?.0);
    assert_eq!(aside(&branch).await?, [texts.this()]);

    // By a commit.
    let stack = branch.stack().perform(operator).await?;
    stack.assert(number("id:a", 1)?).perform(operator).await?;
    stack.assert(text("id:b", "b")?).perform(operator).await?;
    branch.refresh(operator).await?;
    let mut expected = vec!["id:a natural:1".to_string()];
    let seen = async |branch: &Branch| read(branch, operator, "log/seen", None).await;
    assert_eq!(seen(&branch).await?, expected, "a commit's facts");

    // By what a pull brought in a layer.
    let donor = repo.branch("donor").open().perform(operator).await?;
    arrive(&donor, operator, number("id:c", 3)?).await?;
    arrive(&donor, operator, text("id:d", "d")?).await?;
    donor.refresh(operator).await?;
    let minted = donor.revision().expect("the donor's revision");
    let other = repo.branch("other").open().perform(operator).await?;
    pull(&other, &branch, operator).await?;
    let one = Cardinality::One;
    point(&other, operator, NOTES, &minted).await?;
    pull(&branch, &other, operator).await?;
    touch(&branch, operator, "layer").await?;
    expected.push("id:c natural:3".to_string());
    assert_eq!(seen(&branch).await?, expected, "a layer's facts");

    // By a pull after which another rule is set aside, or none: the rows
    // of the text rule come to hold, and no other's.
    pull(&other, &branch, operator).await?;
    let mut opened = Changes::new();
    let mut again = Changes::new();
    closing.clone().assert(&mut again);
    match pulled {
        Pulled::Retracted => closing.clone().retract(&mut opened),
        Pulled::Renewed => {
            let mut gone = Changes::new();
            closing.clone().retract(&mut gone);
            arrive(&other, operator, gone).await?;
            opened = again;
        }
        Pulled::Rewritten => opened = again,
        Pulled::Reindexed => {
            for row in again.into_instructions() {
                if let Instruction::Assert(fact, _) = row
                    && fact.the == derives_attr()
                {
                    opened.associate(fact.the, fact.of, fact.is, Cardinality::Many);
                }
            }
        }
    }
    let beside = Value::String("q".into());
    opened.associate("x/w".parse()?, "id:p".parse()?, beside, one);
    arrive(&other, operator, opened).await?;
    pull(&branch, &other, operator).await?;
    if late {
        HeldCaches::of(operator).clear();
        let failing = Failing::new(operator.clone());
        failing.fault(Blake3Hash::from(*listening.tree.hash()), Fault::Away);
        let through = repo.branch("main").open().perform(&failing).await?;
        let stack = through.stack().perform(&failing).await?;
        let mut beside = Changes::new();
        let away = Value::String("away".into());
        beside.associate("x/w".parse()?, "id:w".parse()?, away, one);
        stack.assert(beside).perform(&failing).await?;
        assert!(failing.failed() > 0, "{case}: the commit asked for it");
        HeldCaches::of(operator).clear();
        branch = repo.branch("main").open().perform(operator).await?;
        assert_eq!(seen(&branch).await?, expected, "{case}: not yet");
    }
    touch(&branch, operator, "opened").await?;
    let left: Vec<Entity> = match pulled {
        Pulled::Retracted => Vec::new(),
        Pulled::Renewed => vec![closing.this()],
        Pulled::Rewritten | Pulled::Reindexed => vec![texts.this()],
    };
    assert_eq!(aside(&branch).await?, left, "{case}");
    if pulled.opens() {
        expected.insert(1, "id:b text:b".to_string());
        expected.push("id:d text:d".to_string());
    }
    assert_eq!(seen(&branch).await?, expected, "{case}");

    // By a pull that sets the rule closing the cycle aside: nothing comes
    // to hold, and every rule that answers goes on firing.
    if pulled == Pulled::Retracted {
        pull(&other, &branch, operator).await?;
        plant(&other, operator, &[&closing]).await?;
        pull(&branch, &other, operator).await?;
        touch(&branch, operator, "closed").await?;
    }
    let last = match pulled.opens() {
        true => closing.this(),
        false => texts.this(),
    };
    assert_eq!(aside(&branch).await?, [last]);
    assert_eq!(seen(&branch).await?, expected, "nothing came to hold");
    let stack = branch.stack().perform(operator).await?;
    stack.assert(number("id:e", 5)?).perform(operator).await?;
    stack.assert(text("id:f", "f")?).perform(operator).await?;
    branch.refresh(operator).await?;
    expected.push("id:e natural:5".to_string());
    if pulled.opens() {
        expected.push("id:f text:f".to_string());
    }
    assert_eq!(seen(&branch).await?, expected, "what answers");
    Ok(())
}

#[dialog_common::test]
async fn it_fires_an_effect_on_the_rows_of_the_rules_not_set_aside() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for order in Order::ALL {
        effect_scenario(&session, &peer, order).await?;
    }
    Ok(())
}

/// The volatile case above on the filesystem provider. In the browser a
/// replica is kept in IndexedDB and OPFS, and the web run of that case
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_an_effect_on_the_rows_of_the_rules_not_set_aside_on_a_filesystem_replica()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    for order in Order::ALL {
        effect_scenario(&session, &peer, order).await?;
    }
    Ok(())
}
