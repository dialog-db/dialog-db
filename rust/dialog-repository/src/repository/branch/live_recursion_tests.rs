//! A live query over a recursion, carried from change to change (#1335): it
//! answers what a query asked anew does, and handles what the change moved.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::concept::descriptor::{ConceptConclusion, ConceptDescriptor};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::types::Any;
use dialog_query::{Parameters, Term, Type};
use serde_json::{Value as Json, json};

use crate::helpers::{arrive, test_repo};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, of: &str, is: Json) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var(of), "is": is }
    })
}

/// `rule`, where no fact is as `premise` says.
fn unless(mut rule: Json, premise: Json) -> Json {
    rule["unless"] = json!([premise]);
    rule
}

/// `the` of `?a`, concluded as `?z` from `when`.
fn rule(the: &str, declared: Option<&str>, when: Vec<Json>) -> Json {
    let mut attribute = json!({ "the": the, "cardinality": "many" });
    if let Some(declared) = declared {
        attribute["as"] = declared.into();
    }
    json!({
        "deduce": [{ "attribute": attribute, "of": var("a"), "is": var("z") }],
        "when": when
    })
}

/// Every thing's `the`, read under `cardinality`, with the terms `this` and
/// `x` asks for.
fn asking(
    the: &str,
    declared: Option<&str>,
    cardinality: &str,
    this: Term<Any>,
    x: Term<Any>,
) -> Result<ConceptQuery> {
    let mut field = json!({ "the": the, "cardinality": cardinality });
    if let Some(declared) = declared {
        field["as"] = declared.into();
    }
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": { "x": field } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), this);
    terms.insert("x".into(), x);
    Ok(ConceptQuery { predicate, terms })
}

fn every(the: &str, cardinality: &str) -> Result<ConceptQuery> {
    asking(the, None, cardinality, Term::var("this"), Term::var("x"))
}

/// A concept that holds one `l/x` and one `l/y`.
fn pair() -> Json {
    json!({ "with": {
        "x": { "the": "l/x", "cardinality": "one" },
        "y": { "the": "l/y", "cardinality": "one" }
    } })
}

/// A [`pair`] whose fields are read in the primary layer alone.
fn placed() -> Json {
    let mut pair = pair();
    for field in ["x", "y"] {
        pair["with"][field]["in"] = "memory:".into();
    }
    pair
}

/// Every `pair`, with the term `this` asks for.
fn pairs(pair: Json, this: Term<Any>) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), this);
    terms.insert("x".into(), Term::var("x"));
    terms.insert("y".into(), Term::var("y"));
    let predicate = serde_json::from_value(pair)?;
    Ok(ConceptQuery { predicate, terms })
}

fn thing(at: usize) -> Entity {
    format!("t:{at}").parse().expect("an entity")
}

/// Rows with all they say, the standings of what they rest on too, sorted, an
/// equal row as often as it is answered.
fn whole(rows: &[ConceptConclusion]) -> Vec<String> {
    let mut whole: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
    whole.sort();
    whole
}

/// What each of `rows` is about and holds, which is what a change tells.
fn told(rows: &[ConceptConclusion]) -> Vec<String> {
    let held = |row: &ConceptConclusion| {
        // One number of several types is one fact, whichever it is told by.
        let held = ["x", "y"].map(|field| row.source().value_of(field).map(Value::identity_key));
        format!("{} {held:?}", row.entity())
    };
    let mut told: Vec<String> = rows.iter().map(held).collect();
    told.sort();
    told
}

/// Rules, the relations whose facts come and go with whether each holds a
/// number, and what is asked.
struct Program {
    name: &'static str,
    rules: Vec<Json>,
    facts: Vec<(&'static str, bool)>,
    asked: Vec<ConceptQuery>,
}

impl Program {
    /// How many runs to follow it for: the more, the fewer queries each asks
    /// anew after every change.
    fn runs(&self) -> u64 {
        (24 / self.asked.len() as u64).max(4)
    }
}

fn programs() -> Result<Vec<Program>> {
    let parent = |of: &str, is: &str| read("l/parent", of, var(is));
    let above = |of: &str, is: &str| read("l/above", of, var(is));
    let first = rule("l/above", None, vec![parent("a", "z")]);
    let asked = |the: &str| -> Result<Vec<ConceptQuery>> {
        Ok(vec![
            every(the, "many")?,
            every(the, "one")?,
            asking(
                the,
                None,
                "many",
                Term::Constant(Value::Entity(thing(0))),
                Term::var("x"),
            )?,
            asking(
                the,
                None,
                "many",
                Term::var("this"),
                Term::Constant(Value::Entity(thing(1))),
            )?,
            asking(the, None, "many", Term::var("this"), Term::var("this"))?,
        ])
    };
    let link = vec![("l/parent", false)];
    let mut programs = vec![
        Program {
            name: "the recursion first",
            rules: vec![
                first.clone(),
                rule("l/above", None, vec![above("a", "b"), parent("b", "z")]),
            ],
            facts: link.clone(),
            asked: asked("l/above")?,
        },
        Program {
            name: "the recursion last",
            rules: vec![
                first.clone(),
                rule("l/above", None, vec![parent("a", "b"), above("b", "z")]),
            ],
            facts: link.clone(),
            asked: asked("l/above")?,
        },
        Program {
            name: "joined with itself",
            rules: vec![
                first.clone(),
                rule("l/above", None, vec![above("a", "b"), above("b", "z")]),
            ],
            facts: link.clone(),
            asked: asked("l/above")?,
        },
        Program {
            name: "two facts between",
            rules: vec![
                first.clone(),
                rule(
                    "l/above",
                    None,
                    vec![
                        above("a", "b"),
                        read("l/through", "b", var("c")),
                        parent("c", "z"),
                    ],
                ),
            ],
            facts: vec![("l/parent", false), ("l/through", false)],
            asked: asked("l/above")?,
        },
        Program {
            name: "two relations of one cycle",
            rules: vec![
                rule(
                    "l/even",
                    None,
                    vec![parent("a", "b"), read("l/odd", "b", var("z"))],
                ),
                rule("l/odd", None, vec![parent("a", "z")]),
                rule(
                    "l/odd",
                    None,
                    vec![parent("a", "b"), read("l/even", "b", var("z"))],
                ),
            ],
            facts: link.clone(),
            asked: [asked("l/even")?, asked("l/odd")?].concat(),
        },
        Program {
            name: "what bars the way",
            rules: vec![
                first,
                unless(
                    rule("l/above", None, vec![above("a", "b"), parent("b", "z")]),
                    read("l/barred", "b", json!(1)),
                ),
            ],
            facts: vec![("l/parent", false), ("l/barred", true)],
            asked: asked("l/above")?,
        },
    ];
    // Each field of a pair is concluded from the other field of another pair,
    // so the one value a pair holds is elected among rows of its own cycle.
    let crossed = |pair: Json, the: &str, field: &str| {
        let mut held = json!({ "this": var("b") });
        held[field] = var("z");
        let other = json!({ "assert": pair, "where": held });
        rule(the, None, vec![parent("a", "b"), other])
    };
    programs.push(Program {
        name: "fields of one value on the cycle",
        rules: vec![crossed(pair(), "l/x", "y"), crossed(pair(), "l/y", "x")],
        facts: vec![("l/x", false), ("l/y", false), ("l/parent", false)],
        asked: vec![
            pairs(pair(), Term::var("this"))?,
            pairs(pair(), Term::Constant(Value::Entity(thing(0))))?,
            every("l/x", "one")?,
        ],
    });
    // The same, the pair read in the primary layer, with what one more rule
    // concludes beside it. A rule of the cycle reads that, and no field of the
    // pair does: it is no candidate for the field, however new.
    let mut aside = rule("l/x", None, vec![read("l/noted", "a", var("z"))]);
    aside["deduce"][0]["attribute"]["in"] = "session:".into();
    let noted = json!({ "the": "l/x", "cardinality": "many", "in": "session:" });
    let anywhere = json!({
        "assert": { "with": { "v": noted } },
        "where": { "this": var("b"), "v": var("z") }
    });
    let beside = rule("l/y", None, vec![parent("a", "b"), anywhere]);
    programs.push(Program {
        name: "fields of one value on the cycle, and a value aside",
        rules: vec![
            crossed(placed(), "l/x", "y"),
            crossed(placed(), "l/y", "x"),
            aside,
            beside,
        ],
        facts: vec![
            ("l/x", false),
            ("l/y", false),
            ("l/parent", false),
            ("l/noted", false),
        ],
        asked: vec![pairs(placed(), Term::var("this"))?],
    });
    // A concept concluded whole from itself, one field of which another rule
    // gives too: that field may come to stand by another fact while the row
    // stands as it did.
    for y in ["many", "one"] {
        let both = json!({ "with": {
            "x": { "the": "l/x", "cardinality": "many" },
            "y": { "the": "l/y", "cardinality": y }
        } });
        let further = json!({
            "assert": both,
            "where": { "this": var("b"), "x": var("x"), "y": var("y") }
        });
        programs.push(Program {
            name: "a concept concluded whole from itself",
            rules: vec![
                json!({
                    "deduce": [
                        { "attribute": both["with"]["x"], "of": var("a"), "is": var("x") },
                        { "attribute": both["with"]["y"], "of": var("a"), "is": var("y") }
                    ],
                    "when": [parent("a", "b"), further]
                }),
                rule("l/x", None, vec![read("l/also", "a", var("z"))]),
            ],
            facts: vec![
                ("l/x", false),
                ("l/y", false),
                ("l/also", false),
                ("l/parent", false),
            ],
            asked: vec![pairs(both, Term::var("this"))?],
        });
    }
    for declared in [None, Some("natural:"), Some("float:")] {
        let mut asked = Vec::new();
        for cardinality in ["many", "one"] {
            for x in [
                Term::var("x"),
                Term::Constant(Value::UnsignedInt(1)),
                Term::Constant(Value::Float(1.0)),
            ] {
                asked.push(asking(
                    "l/value",
                    declared,
                    cardinality,
                    Term::var("this"),
                    x,
                )?);
            }
        }
        programs.push(Program {
            name: "a number passed down",
            rules: vec![
                rule("l/value", declared, vec![read("l/own", "a", var("z"))]),
                rule(
                    "l/value",
                    declared,
                    vec![parent("a", "b"), read("l/value", "b", var("z"))],
                ),
            ],
            facts: vec![("l/parent", false), ("l/own", true)],
            asked,
        });
        programs.push(Program {
            name: "a number passed down where it is let",
            rules: vec![
                rule("l/value", declared, vec![read("l/own", "a", var("z"))]),
                rule(
                    "l/value",
                    declared,
                    vec![
                        read("l/value", "b", var("z")),
                        parent("a", "b"),
                        read("l/let", "a", var("z")),
                    ],
                ),
            ],
            facts: vec![("l/parent", false), ("l/own", true), ("l/let", true)],
            asked: vec![asking(
                "l/value",
                declared,
                "many",
                Term::var("this"),
                Term::var("x"),
            )?],
        });
    }
    // Stored claims the recursion does not hold, being older than another of
    // their cell, are candidates for a reader of their type alone (#1799).
    let typed = |of: Type| Term::typed_var("x", of.into());
    let one = |mut rule: Json| {
        rule["deduce"][0]["attribute"]["cardinality"] = "one".into();
        for premise in rule["when"].as_array_mut().into_iter().flatten() {
            premise["assert"]["cardinality"] = "one".into();
        }
        rule
    };
    programs.push(Program {
        name: "a value read by a type nothing declares",
        rules: vec![one(rule(
            "l/value",
            None,
            vec![parent("a", "b"), read("l/value", "b", var("z"))],
        ))],
        facts: vec![("l/value", true), ("l/value", true), ("l/parent", false)],
        asked: vec![
            asking(
                "l/value",
                None,
                "one",
                Term::var("this"),
                typed(Type::UnsignedInt),
            )?,
            asking(
                "l/value",
                None,
                "one",
                Term::var("this"),
                typed(Type::Float),
            )?,
            every("l/value", "one")?,
        ],
    });
    Ok(programs)
}

/// The value at `is` of those a fact holds: a thing, or a number, which a peer
/// may have written a word for.
fn value(number: bool, is: usize) -> Value {
    match (number, is) {
        (false, is) => Value::Entity(thing(is)),
        (true, 0) => Value::UnsignedInt(1),
        (true, 1) => Value::Float(1.0),
        (true, 2) => Value::Float(1.5),
        (true, 3) => Value::SignedInt(1),
        (true, 4) => Value::UnsignedInt(2),
        (true, _) => Value::String("two".into()),
    }
}

/// A few numbers to choose by, the same in every run.
struct Dice(u64);

impl Dice {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % bound
    }
}

/// Facts come and go at random, or are written again, a few in one change, committed and said in the
/// session alone, over things few enough that ways run in circles, rows hold
/// in several ways, and some hold by each other alone. After every change the
/// kept answer is the one of a query asked anew, and so is what the changes
/// told add up to.
///
/// With `apart` no fact is committed and said in the session both, and the
/// answers are compared with the standings and layers of what they rest on. A
/// kept recursion holds the place of a fact's older copy, which one evaluated
/// anew does not read, and of a number of several types either tells one.
async fn follow(program: &Program, seed: u64, steps: usize, apart: bool) -> Result<usize> {
    let whole_of = apart && !program.facts.iter().any(|(_, number)| *number);
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut rules = Changes::new();
    for rule in &program.rules {
        let rule = serde_json::from_value::<DeduceDescriptor>(rule.clone())?;
        rule.compile()?.assert(&mut rules);
    }
    arrive(&main, session, rules).await?;
    main.refresh(session).await?;

    let mut kept = Vec::new();
    for query in &program.asked {
        let mut subscription = main.subscribe(query.clone());
        let begun = subscription.poll(session).await?.expect("a first answer");
        kept.push((subscription, told(&begun.asserted)));
    }
    let mut dice = Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut held = BTreeSet::new();
    let mut said = BTreeSet::new();
    let mut moved = 0;
    for step in 0..steps {
        let (mut adds, mut takes) = (Changes::new(), Changes::new());
        let mut done = Vec::new();
        let alone = dice.below(4) == 0;
        for _ in 0..1 + dice.below(3) {
            let (the, number) = program.facts[dice.below(program.facts.len())];
            let of = dice.below(6);
            let is = dice.below(6);
            let value = value(number, is);
            let fact = (the, of, number, is);
            let (standing, other) = match alone {
                true => (&mut said, &held),
                false => (&mut held, &said),
            };
            if apart && other.contains(&fact) {
                continue;
            }
            if done.contains(&(the, of)) {
                continue;
            }
            done.push((the, of));
            // More go than come once there are many.
            let many = standing.len() > 9 && dice.below(2) == 0;
            let taken = match standing.contains(&fact) || many {
                true => standing.remove(&fact),
                false => {
                    standing.insert(fact);
                    adds.associate(
                        the.parse()?,
                        thing(of),
                        value,
                        dialog_corpus::Cardinality::Many,
                    );
                    continue;
                }
            };
            if taken {
                takes.dissociate(the.parse()?, thing(of), value);
            }
        }
        match alone {
            true => {
                main.overlay().assert(adds)?;
                main.overlay().assert(takes)?;
            }
            false => {
                main.transaction()
                    .assert(adds)
                    .assert(takes)
                    .commit()
                    .publish()
                    .perform(session)
                    .await?;
            }
        }
        // A fact taken back and written again before anyone looks: newer than
        // it was, as is all that rests on it.
        if !held.is_empty() && dice.below(3) == 0 {
            let (the, of, number, is) = *held.iter().nth(dice.below(held.len())).expect("one");
            let (mut takes, mut adds) = (Changes::new(), Changes::new());
            takes.dissociate(the.parse()?, thing(of), value(number, is));
            let many = dialog_corpus::Cardinality::Many;
            adds.associate(the.parse()?, thing(of), value(number, is), many);
            for change in [takes, adds] {
                let transaction = main.transaction().assert(change);
                transaction.commit().publish().perform(session).await?;
            }
        }
        for (at, (subscription, standing)) in kept.iter_mut().enumerate() {
            let delta = subscription.poll(session).await?;
            let anew = main
                .query()
                .select(program.asked[at].clone())
                .perform(session)
                .try_vec()
                .await?;
            let place = || format!("{}, query {at}, seed {seed}, step {step}", program.name);
            assert_eq!(told(subscription.results()), told(&anew), "{}", place());
            if whole_of {
                assert_eq!(whole(subscription.results()), whole(&anew), "{}", place());
            }
            if let Some(delta) = delta {
                for gone in told(&delta.retracted) {
                    let found = standing.iter().position(|row| *row == gone);
                    standing.remove(found.unwrap_or_else(|| panic!("{gone}: {}", place())));
                }
                standing.extend(told(&delta.asserted));
                standing.sort();
                moved += 1;
            }
            assert_eq!(*standing, told(&anew), "what was told: {}", place());
        }
    }
    Ok(moved)
}

/// Follows the program called `name`, the one at `nth` of those called so.
async fn follow_program(name: &str, nth: usize) -> Result<()> {
    let program = programs()?
        .into_iter()
        .filter(|it| it.name == name)
        .nth(nth);
    let program = program.expect("a program called so");
    let mut moved = 0;
    for seed in 1..=program.runs() {
        moved += follow(&program, seed, 24, seed % 2 == 0).await?;
    }
    assert!(moved > 0, "{name}, {nth}: nothing ever moved");
    Ok(())
}

/// A test for each program, as all of them in one take a browser too long, and
/// one that no program is left out.
macro_rules! answers_as_a_query_asked_anew_after_every_change {
    ($($test:ident: $name:literal, $nth:literal;)*) => {
        $(
            #[dialog_common::test]
            async fn $test() -> Result<()> {
                follow_program($name, $nth).await
            }
        )*

        #[dialog_common::test]
        fn it_follows_every_program() -> Result<()> {
            let programs = programs()?;
            let names: Vec<&str> = programs.iter().map(|program| program.name).collect();
            let before = |at: usize| names[..at].iter().filter(|it| **it == names[at]).count();
            let every: BTreeSet<_> = (0..names.len()).map(|at| (names[at], before(at))).collect();
            assert_eq!(every, BTreeSet::from([$(($name, $nth)),*]));
            Ok(())
        }
    };
}

answers_as_a_query_asked_anew_after_every_change! {
    it_follows_the_recursion_first: "the recursion first", 0;
    it_follows_the_recursion_last: "the recursion last", 0;
    it_follows_one_joined_with_itself: "joined with itself", 0;
    it_follows_two_facts_between: "two facts between", 0;
    it_follows_two_relations_of_one_cycle: "two relations of one cycle", 0;
    it_follows_what_bars_the_way: "what bars the way", 0;
    it_follows_fields_of_one_value: "fields of one value on the cycle", 0;
    it_follows_fields_of_one_value_and_a_value_aside:
        "fields of one value on the cycle, and a value aside", 0;
    it_follows_a_concept_of_many_values_from_itself: "a concept concluded whole from itself", 0;
    it_follows_a_concept_of_one_value_from_itself: "a concept concluded whole from itself", 1;
    it_follows_a_number_passed_down: "a number passed down", 0;
    it_follows_a_natural_passed_down: "a number passed down", 1;
    it_follows_a_float_passed_down: "a number passed down", 2;
    it_follows_a_number_passed_down_where_it_is_let: "a number passed down where it is let", 0;
    it_follows_a_natural_passed_down_where_it_is_let: "a number passed down where it is let", 1;
    it_follows_a_float_passed_down_where_it_is_let: "a number passed down where it is let", 2;
    it_follows_a_value_read_by_a_type_nothing_declares:
        "a value read by a type nothing declares", 0;
}

/// A main branch with `parents` in it, a recursion that follows them, and
/// every `l/above` asked for live.
macro_rules! following {
    ($repo:ident, $session:ident, $parents:expr) => {{
        let main = $repo.branch("main").open().perform($session).await?;
        let mut laid = Changes::new();
        let program = &programs()?[0];
        for rule in &program.rules {
            let rule = serde_json::from_value::<DeduceDescriptor>(rule.clone())?;
            rule.compile()?.assert(&mut laid);
        }
        for (of, is) in $parents {
            linked(&mut laid, of, is)?;
        }
        arrive(&main, $session, laid).await?;
        main.refresh($session).await?;
        main
    }};
}

fn linked(changes: &mut Changes, of: usize, is: usize) -> Result<()> {
    let many = dialog_corpus::Cardinality::Many;
    let is = Value::Entity(thing(is));
    changes.associate("l/parent".parse()?, thing(of), is, many);
    Ok(())
}

/// Taking in a change reads the kept rows of what it moved, however many are
/// kept: one link more and one fewer at the end of a chain, and one that
/// changes no row.
#[dialog_common::test]
async fn it_handles_what_a_change_moved_however_much_is_kept() -> Result<()> {
    let mut handled = Vec::new();
    for chains in [4, 120] {
        let (session, peer) = test_session_with_peer().await;
        let session = &session;
        let repo = test_repo(session, &peer).await;
        let links = (0..chains).flat_map(|chain| (1..8).map(move |at| (chain * 10 + at, at - 1)));
        let links = links.map(|(of, _)| (of, of - 1));
        let main = following!(repo, session, links);
        let mut live = main.subscribe(every("l/above", "many")?);
        live.poll(session).await?.expect("a first answer");
        assert_eq!(live.results().len(), chains * 28);

        let mut each = Vec::new();
        for (of, is, moved) in [(8, 7, 8), (6, 2, 0)] {
            for more in [true, false] {
                let mut change = Changes::new();
                match more {
                    true => linked(&mut change, of, is)?,
                    false => {
                        change.dissociate("l/parent".parse()?, thing(of), Value::Entity(thing(is)))
                    }
                }
                main.transaction()
                    .assert(change)
                    .commit()
                    .publish()
                    .perform(session)
                    .await?;
                let before = (live.kept_reads(), live.kept_comparisons());
                let delta = live.poll(session).await?;
                let told = delta.map_or(0, |delta| delta.asserted.len() + delta.retracted.len());
                assert_eq!(told, moved, "{of} above {is}, {more}");
                each.push((
                    live.kept_reads() - before.0,
                    live.kept_comparisons() - before.1,
                ));
            }
        }
        assert_eq!(live.recomputes(), 1, "never computed anew");
        handled.push(each);
    }
    assert_eq!(handled[0], handled[1], "of 112 rows and of 3,360");
    Ok(())
}

/// Rows that only hold each other up go when the fact that led into them
/// does, and so does what a root's many children take from it.
#[dialog_common::test]
async fn it_drops_rows_that_only_hold_each_other_up() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    // A ring of 1, 2 and 3 under 0, and forty things under the ring.
    let ring = [(1, 0), (1, 2), (2, 3), (3, 1)];
    let main = following!(
        repo,
        session,
        ring.into_iter().chain((10..50).map(|of| (of, 1)))
    );
    let mut live = main.subscribe(every("l/above", "many")?);
    live.poll(session).await?.expect("a first answer");
    assert_eq!(live.results().len(), 3 * 4 + 40 * 4);

    for (of, is, left) in [(1, 0, 3 * 3 + 40 * 3), (3, 1, 2 + 1 + 40 * 3)] {
        let mut gone = Changes::new();
        gone.dissociate("l/parent".parse()?, thing(of), Value::Entity(thing(is)));
        main.transaction()
            .assert(gone)
            .commit()
            .publish()
            .perform(session)
            .await?;
        live.poll(session).await?.expect("rows gone");
        assert_eq!(live.results().len(), left, "{of} no longer under {is}");
    }
    assert_eq!(live.recomputes(), 1, "never computed anew");
    Ok(())
}

/// The one value a field of a concept holds can change where every row of the
/// concept stays as it was: a value said twice loses the newer of the two, so
/// another value, said between them, is elected, while the row still stands by
/// a newer fact yet, of its other field.
#[dialog_common::test]
async fn it_elects_a_field_again_where_its_rows_stay() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let programs = programs()?;
    let program = programs
        .iter()
        .find(|program| program.name == "fields of one value on the cycle")
        .expect("the program of pairs");
    let mut rules = Changes::new();
    for rule in &program.rules {
        let rule = serde_json::from_value::<DeduceDescriptor>(rule.clone())?;
        rule.compile()?.assert(&mut rules);
    }
    arrive(&main, session, rules).await?;

    let pair = pairs(pair(), Term::Constant(Value::Entity(thing(0))))?;
    let mut live = main.subscribe(pair.clone());
    // Whatever is under 1 or 2 takes their `y`, which is 5, as its `x`, and
    // stands as new as all of the pair it took it from: 1 has said so before 0
    // holds a 7 of its own, and 2 after. Each `y` that 0 has, 8 and 9, is said
    // after all of these, so no row of 0 stands by its `x`.
    let said = [
        vec![("l/y", 1, 5), ("l/x", 1, 8), ("l/parent", 0, 1)],
        vec![("l/x", 0, 7)],
        vec![("l/y", 2, 5), ("l/x", 2, 8), ("l/parent", 0, 2)],
        vec![("l/y", 0, 8), ("l/y", 0, 9)],
    ];
    for facts in said {
        let mut more = Changes::new();
        for (the, of, is) in facts {
            let is = Value::Entity(thing(is));
            more.associate(
                the.parse()?,
                thing(of),
                is,
                dialog_corpus::Cardinality::Many,
            );
        }
        let edit = main.transaction().assert(more);
        edit.commit().publish().perform(session).await?;
        live.poll(session).await?;
    }
    let holds = |rows: &[ConceptConclusion]| -> Vec<Option<Value>> {
        rows.iter()
            .map(|row| row.source().value_of("x").cloned())
            .collect()
    };
    assert_eq!(holds(live.results()), [Some(Value::Entity(thing(5)))]);

    let mut gone = Changes::new();
    gone.dissociate("l/parent".parse()?, thing(0), Value::Entity(thing(2)));
    let edit = main.transaction().assert(gone);
    edit.commit().publish().perform(session).await?;
    live.poll(session).await?;
    let anew = main.query().select(pair).perform(session).try_vec().await?;
    assert_eq!(holds(&anew), [Some(Value::Entity(thing(7)))]);
    assert_eq!(told(live.results()), told(&anew));
    // The pair is stored as a read of each field, so a cycle through it goes
    // through two relations of one value, which is computed anew.
    assert_eq!(live.recomputes(), 5, "computed anew at each poll");
    Ok(())
}

/// What a recursion concludes is as new as the newest fact it rests on, live
/// as when asked anew: a link written again far down makes the value that
/// comes through it the newest of its thing, where the other was (#1848).
#[dialog_common::test]
async fn it_elects_by_the_newest_fact_a_change_wrote_again() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut laid = Changes::new();
    let link = |of: &str, is: &str| read("l/parent", of, var(is));
    for rule in [
        rule("l/above", None, vec![read("l/top", "a", var("z"))]),
        rule(
            "l/above",
            None,
            vec![link("a", "b"), read("l/above", "b", var("z"))],
        ),
    ] {
        serde_json::from_value::<DeduceDescriptor>(rule)?
            .compile()?
            .assert(&mut laid);
    }
    arrive(&main, session, laid).await?;
    main.refresh(session).await?;
    let change = |the: &str, of: usize, is: usize, held: bool| -> Result<Changes> {
        let (mut change, is) = (Changes::new(), Value::Entity(thing(is)));
        let many = dialog_corpus::Cardinality::Many;
        match held {
            true => change.associate(the.parse()?, thing(of), is, many),
            false => change.dissociate(the.parse()?, thing(of), is),
        }
        Ok(change)
    };
    // Two ways up from the first thing, each to another top.
    for (the, of, is) in [
        ("l/top", 3, 8),
        ("l/top", 4, 9),
        ("l/parent", 1, 3),
        ("l/parent", 2, 4),
        ("l/parent", 0, 1),
        ("l/parent", 0, 2),
    ] {
        let written = main.transaction().assert(change(the, of, is, true)?);
        written.commit().publish().perform(session).await?;
    }
    let mut live = main.subscribe(every("l/above", "one")?);
    live.poll(session).await?;
    let first = |rows: &[ConceptConclusion]| -> Option<Value> {
        let row = rows.iter().find(|row| *row.entity() == thing(0))?;
        row.source().value_of("x").cloned()
    };
    for (written, top) in [((3, 8), 8), ((4, 9), 9), ((3, 8), 8)] {
        for held in [false, true] {
            let change = change("l/top", written.0, written.1, held)?;
            let written = main.transaction().assert(change);
            written.commit().publish().perform(session).await?;
        }
        let recomputes = live.recomputes();
        live.poll(session).await?;
        assert_eq!(live.recomputes(), recomputes, "the table is carried on");
        let anew = main
            .query()
            .select(every("l/above", "one")?)
            .perform(session)
            .try_vec()
            .await?;
        assert_eq!(first(&anew), Some(Value::Entity(thing(top))));
        assert_eq!(whole(live.results()), whole(&anew));
    }
    Ok(())
}
