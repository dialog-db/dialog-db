//! What one commit says and takes back is stored in no layer, whatever rules
//! conclude (dialog-db/dialog-db#2743).
//!
//! A retraction of a fact that only a rule concludes is dropped, since there is
//! nothing to take. It was dropped too where the commit itself had just written
//! that fact into a layer, and the fact stayed there: it was still answered once
//! the rule concluded it no longer.
//!
//! What each case is expected to leave is what 0.5.1 leaves.

#![allow(deprecated)]

use anyhow::{Context as _, Result, ensure};
use dialog_corpus::{
    Cardinality, Changes, Entity, Statement as _, Update as _, Value, ValueDataType,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};
use dialog_query::{ConceptConclusion, ConceptQuery, Parameters, Term};
use dialog_repository::helpers::{Counting, Order};
use dialog_repository::{Branch, LayerDeclaration, LayerType, Stack};
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Value as Json, json};

#[path = "support/replicas.rs"]
mod replicas;
use replicas::Origin;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type Env = Peer<VolatileSpace, Session>;

/// The primary, a durable layer, and the session's.
const LAYERS: [&str; 3] = ["memory:", "memory:notes", "session:"];

/// The values a case writes, by the letter it names each with: a page, or the
/// number 4.
fn value(name: char) -> Result<Value> {
    Ok(match name {
        '4' => Value::UnsignedInt(4),
        _ => Value::Entity(format!("page:{name}").parse()?),
    })
}

fn page() -> Result<Entity> {
    Ok("page:start".parse()?)
}

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A premise that `this` has `is` under `the`.
fn has(the: &str, kind: &str, is: Json) -> Json {
    json!({
        "assert": { "with": { "is": { "the": the, "as": kind, "cardinality": "many" } } },
        "where": { "this": variable("this"), "is": is }
    })
}

/// The conclusion that `this` leads to `is`.
fn leads(cardinality: Cardinality, layer: Option<&str>) -> Json {
    let cardinality = match cardinality {
        Cardinality::One => "one",
        Cardinality::Many => "many",
    };
    let mut attribute = json!({ "the": "site/leads", "as": "entity:", "cardinality": cardinality });
    if let Some(layer) = layer {
        attribute["in"] = json!(layer);
    }
    json!([{ "attribute": attribute, "of": variable("this"), "is": variable("is") }])
}

/// A page leads to what it links to, while it is open.
fn rule(cardinality: Cardinality) -> Result<Changes> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": [has("site/link", "entity:", variable("is")), has("site/state", "text:", json!("open"))],
        "deduce": leads(cardinality, None)
    }))?;
    let mut changes = Changes::new();
    descriptor.compile()?.assert(&mut changes);
    Ok(changes)
}

/// Told to go, a page has that it leads to what it links to written into
/// `layer`, or taken out of it.
fn effect(layer: &str, sign: char) -> Result<Changes> {
    let polarity = if sign == '+' { "assert" } else { "retract" };
    let descriptor: InduceDescriptor = serde_json::from_value(json!({
        "when": [has("site/told", "text:", json!("go")), has("site/link", "entity:", variable("is"))],
        "induce": { polarity: leads(Cardinality::Many, Some(layer)) }
    }))?;
    let mut changes = Changes::new();
    descriptor.compile()?.assert(&mut changes);
    Ok(changes)
}

/// A fact of the start page in the primary.
fn fact(the: &str, is: Value) -> Result<Changes> {
    let mut changes = Changes::new();
    changes.associate(the.parse()?, page()?, is, Cardinality::Many);
    Ok(changes)
}

/// The writes `steps` spells into `layer`, in order: `+a -a` says that the
/// start page leads to `a`, and takes it back.
fn writes(steps: &str, cardinality: Cardinality, layer: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    let layer: Entity = layer.parse()?;
    for step in steps.split_whitespace() {
        let (sign, name) = step.split_at(1);
        let is = value(name.parse()?)?;
        let (the, of) = ("site/leads".parse()?, page()?);
        match sign {
            "+" => changes.associate_in(layer.clone(), the, of, is, cardinality),
            _ => changes.dissociate_in(layer.clone(), the, of, is),
        }
    }
    Ok(changes)
}

/// A branch that declares `memory:notes` and holds `written` and one open page
/// that links to `a`, and the stack over it.
async fn opened(written: Changes) -> Result<(Env, Branch, Stack)> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    let branch = repository.branch("main").open().perform(&session).await?;
    let mut changes = written;
    LayerDeclaration::new("memory:notes".parse()?, LayerType::Branch).assert(&mut changes);
    fact("site/link", value('a')?)?.assert(&mut changes);
    fact("site/state", Value::String("open".into()))?.assert(&mut changes);
    branch
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(&session)
        .await?;
    branch.refresh(&session).await?;
    let stack = branch.stack().perform(&session).await?;
    Ok((session, branch, stack))
}

async fn commit(stack: &Stack, session: &Env, changes: Changes) -> Result<()> {
    stack
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// Take the state away that the rule concludes by.
async fn close(stack: &Stack, session: &Env) -> Result<()> {
    let mut changes = Changes::new();
    let open = Value::String("open".into());
    changes.dissociate("site/state".parse()?, page()?, open);
    commit(stack, session, changes).await
}

/// What a read through `stack` finds under `the`, each value as it is spelled.
async fn found(stack: &Stack, session: &Env, (the, kind): (&str, &str)) -> Result<Vec<Value>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("is".into(), Term::var("is"));
    let query = ConceptQuery {
        predicate: serde_json::from_value(json!({
            "with": { "is": { "the": the, "as": kind, "cardinality": "many" } }
        }))?,
        terms,
    };
    let rows = stack
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    let value = |row: &ConceptConclusion| {
        let is = row.view("is").flatten().context("a value")?;
        Ok(is.to_value()?)
    };
    rows.iter().map(value).collect()
}

/// The letters of what the start page leads to.
async fn led(stack: &Stack, session: &Env) -> Result<String> {
    let values = found(stack, session, ("site/leads", "entity:")).await?;
    let mut names = String::new();
    for name in ['a', 'b', 'c'] {
        let is = value(name)?;
        if values.contains(&is) {
            names.push(name);
        }
    }
    ensure!(names.len() == values.len(), "{values:?}");
    Ok(names)
}

/// What a layer held before, what one commit writes into it, and what is left:
/// under cardinality many, and under one.
const CASES: [(&str, &str, &str, &str); 13] = [
    ("", "-a", "", ""),
    ("", "+a -a", "", ""),
    ("", "+a -a +a -a", "", ""),
    ("", "+b +a -a", "b", ""),
    ("", "+a -a +b", "b", "b"),
    // A number takes no page's place, under one either.
    ("", "+a +4 -a", "", ""),
    ("+c", "+a -a", "c", ""),
    ("+a", "-a", "", ""),
    ("+a", "+a -a", "", ""),
    // What is said last stays.
    ("", "-a +a", "a", "a"),
    ("", "+a -a +a", "a", "a"),
    ("+c", "-a +a", "ac", "a"),
    ("+a", "-a +a", "a", "a"),
];

#[dialog_common::test]
async fn it_keeps_nothing_that_the_commit_took_back() -> Result<()> {
    for layer in LAYERS {
        for (held, steps, many, one) in CASES {
            for (cardinality, left) in [(Cardinality::Many, many), (Cardinality::One, one)] {
                for ruled in [true, false] {
                    let case =
                        format!("{steps} over {held:?} in {layer}, {cardinality:?}, {ruled}");
                    let rules = if ruled {
                        rule(cardinality)?
                    } else {
                        Changes::new()
                    };
                    let (session, _branch, stack) = opened(rules).await?;
                    if !held.is_empty() {
                        commit(&stack, &session, writes(held, cardinality, layer)?).await?;
                    }
                    commit(&stack, &session, writes(steps, cardinality, layer)?).await?;
                    if ruled {
                        let now = led(&stack, &session).await?;
                        assert!(now.contains('a'), "{case}: the rule concludes it: {now}");
                        close(&stack, &session).await?;
                    }
                    assert_eq!(led(&stack, &session).await?, left, "{case}");
                }
            }
        }
    }
    Ok(())
}

/// Nothing is left of the retraction either: it would hide the same fact
/// written into the primary later.
#[dialog_common::test]
async fn it_hides_nothing_that_is_written_later() -> Result<()> {
    for layer in LAYERS {
        // The last three find nothing at their last retraction.
        for steps in ["+a -a", "+a -a +a -a", "-a +a -a", "+a -a -a", "-a"] {
            let (session, _branch, stack) = opened(rule(Cardinality::Many)?).await?;
            commit(&stack, &session, writes(steps, Cardinality::Many, layer)?).await?;
            close(&stack, &session).await?;
            assert_eq!(led(&stack, &session).await?, "", "{steps} in {layer}");
            let later = writes("+a", Cardinality::Many, "memory:")?;
            commit(&stack, &session, later).await?;
            assert_eq!(led(&stack, &session).await?, "a", "{steps} in {layer}");
        }
    }
    Ok(())
}

/// A session layer hides what it takes back of the layers beneath, also what the
/// same commit writes there, in either order: writes into two layers have none
/// among themselves. Taken back from any other layer, the fact stays where it
/// was written.
#[dialog_common::test]
async fn it_hides_in_the_session_what_the_commit_writes_beneath() -> Result<()> {
    for said in LAYERS {
        for taken in LAYERS.into_iter().filter(|layer| *layer != said) {
            for ruled in [true, false] {
                for (first, second) in
                    [(("+a", said), ("-a", taken)), (("-a", taken), ("+a", said))]
                {
                    let case = format!("{first:?}, {second:?}, {ruled}");
                    let many = Cardinality::Many;
                    let rules = if ruled { rule(many)? } else { Changes::new() };
                    let (session, _branch, stack) = opened(rules).await?;
                    let mut changes = writes(first.0, many, first.1)?;
                    writes(second.0, many, second.1)?.assert(&mut changes);
                    commit(&stack, &session, changes).await?;
                    close(&stack, &session).await?;
                    let left = if taken == "session:" { "" } else { "a" };
                    assert_eq!(led(&stack, &session).await?, left, "{case}");
                }
            }
        }
    }
    Ok(())
}

/// An effect runs after what the commit that sets it off wrote: what it takes
/// back goes, and what it says stays.
#[dialog_common::test]
async fn it_leaves_what_an_effect_does_after_the_commit() -> Result<()> {
    for layer in LAYERS {
        for ruled in [true, false] {
            for (steps, sign, left) in [("+a", '-', ""), ("-a", '+', "a"), ("+a -a", '+', "a")] {
                let case = format!("{steps}, then {sign}a by an effect, in {layer}, {ruled}");
                let mut rules = effect(layer, sign)?;
                if ruled {
                    rule(Cardinality::Many)?.assert(&mut rules);
                }
                let (session, _branch, stack) = opened(rules).await?;
                let mut changes = writes(steps, Cardinality::Many, layer)?;
                fact("site/told", Value::String("go".into()))?.assert(&mut changes);
                commit(&stack, &session, changes).await?;
                close(&stack, &session).await?;
                assert_eq!(led(&stack, &session).await?, left, "{case}");
            }
        }
    }
    Ok(())
}

/// A number is taken back as what it reads as: 4 said as a natural goes as the
/// integer 4.
#[dialog_common::test]
async fn it_takes_back_a_number_through_another_type() -> Result<()> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": [has("site/size", "natural:", variable("is")), has("site/state", "text:", json!("open"))],
        "deduce": [{
            "attribute": { "the": "site/count", "as": "natural:", "cardinality": "many" },
            "of": variable("this"),
            "is": variable("is")
        }]
    }))?;
    for layer in LAYERS {
        let mut written = fact("site/size", Value::UnsignedInt(4))?;
        descriptor.clone().compile()?.assert(&mut written);
        let (session, _branch, stack) = opened(written).await?;
        let (mut changes, into): (_, Entity) = (Changes::new(), layer.parse()?);
        let count = "site/count".parse::<dialog_corpus::Relation>()?;
        let many = Cardinality::Many;
        let four = Value::UnsignedInt(4);
        changes.associate_in(into.clone(), count.clone(), page()?, four, many);
        let integer = Some(ValueDataType::SignedInt);
        changes.dissociate_through_in(into, count, page()?, Value::SignedInt(4), many, integer);
        commit(&stack, &session, changes).await?;
        close(&stack, &session).await?;
        let left = found(&stack, &session, ("site/count", "natural:")).await?;
        assert_eq!(left, Vec::<Value>::new(), "in {layer}");
    }
    Ok(())
}

/// On a replica that holds none of the store, a commit that says a fact and
/// takes it back waits as often as one that only says it, or only takes it
/// back, and fetches as much as the two.
#[dialog_common::test]
async fn it_waits_for_no_more_than_saying_or_taking_back_alone() -> Result<()> {
    let origin = Origin::counting().await?;
    let mut held = rule(Cardinality::Many)?;
    LayerDeclaration::new("memory:notes".parse()?, LayerType::Branch).assert(&mut held);
    fact("site/link", value('a')?)?.assert(&mut held);
    fact("site/state", Value::String("open".into()))?.assert(&mut held);
    for at in 0..3000 {
        let of: Entity = format!("page:{at}").parse()?;
        let text = Value::String(format!("{at:0>200}"));
        held.associate("site/text".parse()?, of, text, Cardinality::Many);
    }
    (origin.branch.transaction().assert(held).commit().publish())
        .perform(&origin.writer)
        .await?;
    origin.branch.refresh(&origin.writer).await?;
    let mut notes = Changes::new();
    for at in 0..3000 {
        let of: Entity = format!("page:{at}").parse()?;
        let (the, is) = ("site/leads".parse()?, value('b')?);
        notes.associate_in("memory:notes".parse()?, the, of, is, Cardinality::Many);
    }
    let stack = origin.branch.stack().perform(&origin.writer).await?;
    commit(&stack, &origin.writer, notes).await?;
    origin.branch.refresh(&origin.writer).await?;

    for layer in LAYERS {
        let mut took = Vec::new();
        for steps in ["+a", "-a", "+a -a"] {
            let (session, branch) = origin.replica().await?;
            let env = Counting::new(session);
            let stack = branch.stack().perform(&env).await?;
            env.reset();
            let changes = writes(steps, Cardinality::Many, layer)?;
            let commit = stack.transaction().assert(changes).commit().publish();
            let (done, trips) = env.rounds(Order::Together, commit.perform(&env)).await;
            done?;
            took.push((trips.len(), trips.iter().sum::<usize>()));
        }
        let [said, taken, both] = took[..] else {
            anyhow::bail!("{took:?}")
        };
        assert!(
            both.0 <= said.0.max(taken.0),
            "round trips in {layer}: {took:?}"
        );
        assert!(both.1 <= said.1 + taken.1, "blocks in {layer}: {took:?}");
    }
    Ok(())
}
/// Prints, for shapes the cases above leave out, what is left where the steps
/// land in one commit and where each lands in its own.
#[dialog_common::test]
async fn zz_shapes() -> Result<()> {
    type Step = (char, &'static str, Value, Cardinality);
    let a = value('a')?;
    let b = value('b')?;
    let (one, many) = (Cardinality::One, Cardinality::Many);
    let number = Value::UnsignedInt(4);
    let text = Value::String("x".into());
    let mut shapes: Vec<(String, Vec<Step>)> = Vec::new();
    for layer in LAYERS {
        for other in [&number, &text] {
            shapes.push((
                format!("{layer} +a1 +{other:?}1 -a"),
                vec![
                    ('+', layer, a.clone(), one),
                    ('+', layer, other.clone(), one),
                    ('-', layer, a.clone(), one),
                ],
            ));
        }
        for (first, second) in [(many, one), (one, many), (many, many), (one, one)] {
            shapes.push((
                format!("{layer} +a{first:?} +b{second:?} -a"),
                vec![
                    ('+', layer, a.clone(), first),
                    ('+', layer, b.clone(), second),
                    ('-', layer, a.clone(), one),
                ],
            ));
        }
        for other in LAYERS {
            if other != layer {
                shapes.push((
                    format!("+a in {layer}, -a in {other}"),
                    vec![('+', layer, a.clone(), many), ('-', other, a.clone(), many)],
                ));
            }
        }
    }
    for (name, steps) in shapes {
        for ruled in [true, false] {
            let mut said = Vec::new();
            for together in [true, false] {
                let rules = if ruled { rule(many)? } else { Changes::new() };
                let (session, _branch, stack) = opened(rules).await?;
                let mut batch = Changes::new();
                for (sign, layer, is, cardinality) in &steps {
                    let (the, of) = ("site/leads".parse()?, page()?);
                    let into: Entity = layer.parse()?;
                    match sign {
                        '+' => batch.associate_in(into, the, of, is.clone(), *cardinality),
                        _ => batch.dissociate_in(into, the, of, is.clone()),
                    }
                    if !together {
                        commit(&stack, &session, std::mem::take(&mut batch)).await?;
                    }
                }
                if together {
                    commit(&stack, &session, batch).await?;
                }
                close(&stack, &session).await?;
                let left = led(&stack, &session).await?;
                // Whether a later write into the primary is hidden.
                commit(&stack, &session, writes("+a", many, "memory:")?).await?;
                let later = led(&stack, &session).await?;
                said.push(format!("{left:?} later {later:?}"));
            }
            let mark = if said[0] == said[1] { "  " } else { "!!" };
            println!(
                "{mark} {name} | rule {ruled} | one commit {} | apart {}",
                said[0], said[1]
            );
        }
    }
    Ok(())
}

/// Prints the round trips and blocks of a cold commit that says a fact in one
/// layer and takes it back in another, with the rule and without.
#[dialog_common::test]
async fn zz_cold_across() -> Result<()> {
    for ruled in [true, false] {
        let origin = Origin::counting().await?;
        let mut held = if ruled {
            rule(Cardinality::Many)?
        } else {
            Changes::new()
        };
        LayerDeclaration::new("memory:notes".parse()?, LayerType::Branch).assert(&mut held);
        fact("site/link", value('a')?)?.assert(&mut held);
        fact("site/state", Value::String("open".into()))?.assert(&mut held);
        for at in 0..3000 {
            let of: Entity = format!("page:{at}").parse()?;
            let text = Value::String(format!("{at:0>200}"));
            held.associate("site/text".parse()?, of, text, Cardinality::Many);
        }
        (origin.branch.transaction().assert(held).commit().publish())
            .perform(&origin.writer)
            .await?;
        origin.branch.refresh(&origin.writer).await?;
        let mut notes = Changes::new();
        for at in 0..3000 {
            let of: Entity = format!("page:{at}").parse()?;
            let (the, is) = ("site/leads".parse()?, value('b')?);
            notes.associate_in("memory:notes".parse()?, the, of, is, Cardinality::Many);
        }
        let stack = origin.branch.stack().perform(&origin.writer).await?;
        commit(&stack, &origin.writer, notes).await?;
        origin.branch.refresh(&origin.writer).await?;
        for said in LAYERS {
            for taken in LAYERS {
                let (session, branch) = origin.replica().await?;
                let env = Counting::new(session);
                let stack = branch.stack().perform(&env).await?;
                env.reset();
                let mut changes = writes("+a", Cardinality::Many, said)?;
                writes("-a", Cardinality::Many, taken)?.assert(&mut changes);
                let commit = stack.transaction().assert(changes).commit().publish();
                let (done, trips) = env.rounds(Order::Together, commit.perform(&env)).await;
                done?;
                println!(
                    "## rule {ruled}, +a {said}, -a {taken}: {} trips {} blocks",
                    trips.len(),
                    trips.iter().sum::<usize>()
                );
            }
        }
    }
    Ok(())
}
