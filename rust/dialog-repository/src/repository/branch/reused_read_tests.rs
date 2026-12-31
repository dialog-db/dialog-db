//! A recursion whose rule names a value reads what has it once and not for
//! each row a round found (#2630). What it keeps of that is no older than the
//! facts it answers for: asked anew and kept live, over three layers, as links
//! and values are written and taken back, each recursion here answers what a
//! plain reading of its rules does. So it is with room to keep what was read
//! and with next to none, where each stage goes on as it is planned.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};
use std::slice::from_ref;

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::{Seed, test_session_with_peer};
use dialog_query::concept::query::growth::Limits;
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{ConceptConclusion, ConceptQuery, Parameters, Term};
use serde_json::{Value as Json, json};

use super::cold_lookup_tests::{entity, fact, replica_of};
use crate::helpers::{Order, test_repo};
use crate::{LayerDeclaration, LayerType};

/// A premise: a relation, the variable of its subject, and its value, which is
/// a variable where it starts with `?`.
type Read = (&'static str, &'static str, &'static str);

/// What a rule concludes of `a` and `z`, from what, and unless what.
type Rule = (&'static str, Vec<Read>, Vec<Read>);

type Pair = (String, String);
type World = BTreeMap<&'static str, BTreeSet<Pair>>;

/// Chains of [`LONG`] things each, all but some of the kind the rules name.
const CHAINS: usize = 6;
const LONG: usize = 10;

fn thing(chain: usize, at: usize) -> String {
    format!("thing:{chain}-{at}")
}

/// The recursions, each of which has one rule that begins it and others that
/// go on with a thing of the kind.
fn recursions() -> Vec<(&'static str, Vec<Rule>)> {
    let begins: Rule = ("way/on", vec![("thing/up", "a", "?z")], vec![]);
    let also: Rule = ("way/by", vec![("thing/up", "a", "?z")], vec![]);
    let up: Read = ("thing/up", "a", "?y");
    let open: Read = ("thing/kind", "y", "open");
    let on: Read = ("way/on", "y", "?z");
    vec![
        (
            "the far end of the link",
            vec![begins.clone(), ("way/on", vec![up, open, on], vec![])],
        ),
        (
            "the near end of the link",
            vec![
                begins.clone(),
                ("way/on", vec![up, ("thing/kind", "a", "open"), on], vec![]),
            ],
        ),
        (
            "the recursion first",
            vec![
                begins.clone(),
                (
                    "way/on",
                    vec![
                        ("way/on", "a", "?y"),
                        ("thing/up", "y", "?z"),
                        ("thing/kind", "z", "open"),
                    ],
                    vec![],
                ),
            ],
        ),
        (
            "through what does not hold",
            vec![
                begins.clone(),
                (
                    "way/on",
                    vec![up, open, on],
                    vec![("thing/shut", "a", "yes")],
                ),
            ],
        ),
        (
            "two by each other",
            vec![
                begins,
                also,
                ("way/on", vec![up, open, ("way/by", "y", "?z")], vec![]),
                ("way/by", vec![up, open, on], vec![]),
            ],
        ),
    ]
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn spelled(&(the, of, is): &Read) -> Json {
    let is = match is.strip_prefix('?') {
        Some(name) => var(name),
        None => json!(is),
    };
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var(of), "is": is }
    })
}

fn stated((head, when, unless): &Rule) -> Result<DeduceDescriptor> {
    let mut rule = json!({
        "deduce": [{
            "attribute": { "the": head, "as": "entity:", "cardinality": "many" },
            "of": var("a"),
            "is": var("z")
        }],
        "when": when.iter().map(spelled).collect::<Vec<_>>()
    });
    if !unless.is_empty() {
        rule["unless"] = unless.iter().map(spelled).collect::<Vec<_>>().into();
    }
    Ok(serde_json::from_value(rule)?)
}

fn every() -> Result<ConceptQuery> {
    linked("way/on", None)
}

/// The things linked to `to`, or all that are linked, by `the`.
fn linked(the: &str, to: Option<&str>) -> Result<ConceptQuery> {
    let predicate = serde_json::from_value(json!({
        "with": { "on": { "the": the, "as": "entity:", "cardinality": "many" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    let on = match to {
        Some(to) => Term::Constant(Value::Entity(to.parse()?)),
        None => Term::var("on"),
    };
    terms.insert("on".into(), on);
    Ok(ConceptQuery { predicate, terms })
}

fn pairs(rows: &[ConceptConclusion]) -> BTreeSet<Pair> {
    let on = |row: &ConceptConclusion| match row.source().value_of("on") {
        Some(Value::Entity(on)) => on.to_string(),
        other => panic!("no entity: {other:?}"),
    };
    let pair = |row: &ConceptConclusion| (row.entity().to_string(), on(row));
    rows.iter().map(pair).collect()
}

type Bound = BTreeMap<&'static str, String>;

/// Each way `reads` hold in `world` with what is `bound`.
fn holds(world: &World, reads: &[Read], bound: &Bound, found: &mut dyn FnMut(&Bound)) {
    let Some(((the, of, is), rest)) = reads.split_first() else {
        return found(bound);
    };
    for (subject, value) in world.get(the).into_iter().flatten() {
        let mut next = bound.clone();
        if next.entry(of).or_insert_with(|| subject.clone()) != subject {
            continue;
        }
        let fits = match is.strip_prefix('?') {
            Some(name) => next.entry(name).or_insert_with(|| value.clone()) == value,
            None => is == value,
        };
        if fits {
            holds(world, rest, &next, found);
        }
    }
}

/// What `rules` conclude for `way/on` of `facts`, read again until nothing is
/// new.
fn by_hand(facts: &World, rules: &[Rule]) -> BTreeSet<Pair> {
    let mut world = facts.clone();
    loop {
        let mut new = Vec::new();
        for (head, when, unless) in rules {
            holds(&world, when, &Bound::new(), &mut |bound| {
                let mut left_out = false;
                for read in unless {
                    holds(&world, from_ref(read), bound, &mut |_| left_out = true);
                }
                if !left_out {
                    new.push((*head, (bound["a"].clone(), bound["z"].clone())));
                }
            });
        }
        let mut grew = false;
        for (the, pair) in new {
            grew |= world.entry(the).or_default().insert(pair);
        }
        if !grew {
            return world.remove("way/on").unwrap_or_default();
        }
    }
}

/// A fact, the layer it is written in, and whether it is written or taken back.
type Written = (usize, &'static str, Pair, bool);

/// The commits, one after another: the chains, then a link and a kind less and
/// more, in the layer that held it and in another.
fn commits() -> Vec<Vec<Written>> {
    let fact = |the, of: String, is: &str| (the, (of, is.to_string()));
    let mut first = Vec::new();
    for chain in 0..CHAINS {
        for at in 0..LONG {
            let kind = if at == 7 { "shut" } else { "open" };
            let (the, pair) = fact("thing/kind", thing(chain, at), kind);
            first.push((chain % 3, the, pair, true));
            if at > 0 {
                let (the, pair) = fact("thing/up", thing(chain, at), &thing(chain, at - 1));
                first.push((at % 3, the, pair, true));
            }
        }
    }
    let (kind, of_kind) = fact("thing/kind", thing(0, 4), "open");
    let (up, link) = fact("thing/up", thing(1, 5), &thing(1, 4));
    let (_, over) = fact("thing/up", thing(2, 0), &thing(3, 9));
    let (_, seventh) = fact("thing/kind", thing(3, 7), "open");
    let (shut, closed) = fact("thing/shut", thing(2, 3), "yes");
    vec![
        first,
        // Two chains made one, and the kind of the thing that divides one.
        vec![(0, up, over.clone(), true)],
        vec![(1, kind, seventh.clone(), true)],
        // A thing no longer of the kind, and of it again in another layer.
        vec![(0, kind, of_kind.clone(), false)],
        vec![(2, kind, of_kind.clone(), true)],
        // A link gone, which two layers held one after the other.
        vec![(0, up, link.clone(), true)],
        vec![(2, up, link.clone(), false)],
        vec![(0, up, link, false)],
        vec![(1, shut, closed.clone(), true)],
        // Several at once, each way.
        vec![
            (1, shut, closed, false),
            (0, up, over, false),
            (1, kind, seventh, false),
            (2, kind, of_kind, false),
        ],
    ]
}

async fn follows(name: &str, rules: &[Rule]) -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let layers: [Entity; 3] = [
        "memory:".parse()?,
        "memory:one".parse()?,
        "memory:two".parse()?,
    ];
    let mut written = Changes::new();
    for rule in rules {
        stated(rule)?.compile()?.assert(&mut written);
    }
    let mut declared = branch.transaction().integrate(written);
    for layer in &layers[1..] {
        declared = declared.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
    }
    declared.commit().publish().perform(&session).await?;
    let stack = branch.stack().perform(&session).await?;
    let mut live = stack.subscribe(every()?);
    let mut kept = BTreeSet::new();
    let mut held: [World; 3] = Default::default();

    for (at, commit) in commits().into_iter().enumerate() {
        let mut changes: [Changes; 3] = Default::default();
        for (layer, the, pair, added) in commit {
            let (of, is) = &pair;
            let is = match the {
                "thing/up" => Value::Entity(is.parse()?),
                _ => Value::String(is.clone()),
            };
            let (the_relation, of) = (the.parse()?, of.parse()?);
            let facts = held[layer].entry(the).or_default();
            if added {
                changes[layer].associate(the_relation, of, is, Cardinality::Many);
                facts.insert(pair);
            } else {
                changes[layer].dissociate(the_relation, of, is);
                facts.remove(&pair);
            }
        }
        let mut transaction = stack.transaction();
        for (layer, changes) in layers.iter().zip(changes) {
            transaction = transaction.assert(changes.at(layer.clone()));
        }
        transaction.commit().publish().perform(&session).await?;
        branch.refresh(&session).await?;

        let mut whole = World::new();
        for (the, facts) in held.iter().flatten() {
            whole.entry(the).or_default().extend(facts.iter().cloned());
        }
        let expected = by_hand(&whole, rules);
        assert!(expected.len() > 40, "{name}, commit {at}: a recursion");
        let reader = stack.query();
        let asked = reader.select(every()?).perform(&session);
        assert_eq!(
            pairs(&asked.try_vec().await?),
            expected,
            "{name}, commit {at}"
        );
        stack.settle(&session).await?;
        for delta in live.poll() {
            for gone in pairs(&delta.retracted) {
                kept.remove(&gone);
            }
            kept.extend(pairs(&delta.asserted));
        }
        assert_eq!(kept, expected, "{name}, commit {at}, kept live");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_answers_by_the_facts_there_are_with_what_it_read_once() -> Result<()> {
    for (name, rules) in recursions() {
        follows(name, &rules).await?;
    }
    Ok(())
}

/// With room for a few rows alone, where a stage that would keep more goes on
/// as it is planned. It refuses nothing.
#[dialog_common::test]
async fn it_answers_by_the_facts_there_are_with_no_room_to_keep_what_it_read() -> Result<()> {
    let released = Limits::RELEASED;
    let _set = Limits {
        joined: 64,
        ..released
    }
    .set();
    for (name, rules) in recursions() {
        follows(name, &rules).await?;
    }
    Ok(())
}

/// How many things there are.
const MANY: usize = 20_000;

/// The round trips a replica that holds none of the tree waits for, one after
/// another, and the blocks they bring, to go on from `begun` of [`MANY`] things to the one of `few` of the
/// kind that each is linked with: `from` it to that, or from that to it. It has
/// asked for `part` of the begun before, each by what links to it, so it holds a
/// part of what the short way from a row takes.
async fn trips(from: bool, few: usize, begun: usize, part: usize) -> Result<(usize, usize)> {
    let (this, link) = if from { ("y", "?z") } else { ("z", "?y") };
    let rules: [Rule; 2] = [
        ("way/on", vec![("thing/begun", "a", "?z")], vec![]),
        (
            "way/on",
            vec![
                ("way/on", "a", "?y"),
                ("thing/up", this, link),
                ("thing/kind", "z", "open"),
            ],
            vec![],
        ),
    ];
    let mut held = Changes::new();
    for rule in &rules {
        stated(rule)?.compile()?.assert(&mut held);
    }
    let hub = |at: usize| format!("hub:{at}");
    let mut facts = Vec::new();
    for at in 0..MANY {
        let (thing, hub) = (entity(at), hub(at % few));
        let (of, is) = if from { (thing, hub) } else { (hub, thing) };
        facts.push(fact("thing/up", &of, Value::Entity(is.parse()?))?);
    }
    for at in 0..begun {
        let on = Value::Entity(entity(at * 61).parse()?);
        facts.push(fact("thing/begun", &format!("begun:{at}"), on)?);
    }
    for at in 0..few {
        facts.push(fact("thing/kind", &hub(at), Value::String("open".into()))?);
    }
    let facts = facts.into_iter().collect::<Changes>();
    let (env, branch) = replica_of(&Seed::new(2630), async |upstream, operator| {
        let written = upstream.transaction().integrate(held).integrate(facts);
        written.commit().publish().perform(operator).await?;
        Ok(())
    })
    .await?;
    let source = branch.query();
    for at in 0..part {
        let held = linked("thing/up", Some(&entity(at * 61)))?;
        source.select(held).perform(&env).try_vec().await?;
    }
    let read = source.select(every()?).perform(&env).try_vec();
    let (rows, trips) = env.rounds(Order::Together, read).await;
    assert_eq!(rows?.len(), 2 * begun, "each begun, and what it leads to");
    Ok((trips.len(), trips.iter().sum()))
}

/// What is kept is read for no row in particular, and so may lie in blocks the
/// plan does not read for any: all that lead to a thing, where a row asks for
/// one. It is read only where the replica holds it, so a cold read waits for no
/// more round trips, and brings no more blocks, than when each row is read by
/// itself, which is what is counted here. So it is where the replica holds a
/// part of the index that the short way from a row takes (#2734): the rows it
/// lacks any of that for are read out of what is kept, or as planned. The limits
/// are the counts of the plan alone.
#[dialog_common::test]
async fn it_waits_for_no_block_that_the_rows_do_not_ask_for() -> Result<()> {
    for (from, few, begun, part, most) in [
        (true, 60, 300, 0, (26, 26)),
        (true, 1_000, 2, 0, (10, 12)),
        (false, 60, 300, 0, (37, 79)),
        (false, 1_000, 2, 0, (13, 75)),
        (false, 60, 300, 40, (24, 66)),
        (false, 1_000, 2, 1, (10, 72)),
        (false, 1_000, 5, 3, (11, 73)),
        (false, 60, 40, 12, (12, 58)),
        (false, 300, 20, 6, (12, 59)),
        (true, 1_000, 40, 6, (21, 23)),
    ] {
        let (trips, blocks) = trips(from, few, begun, part).await?;
        assert!(
            trips <= most.0 && blocks <= most.1,
            "{trips} trips and {blocks} blocks for {begun} to {few}, from them: {from}, \
             {part} of them held"
        );
    }
    Ok(())
}
